use std::io;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use clap::Parser;
use fast_logd::compress::CompressionKind;
use fast_logd::manager::SinkManager;
use fast_logd::server::run_server;
use fast_logd::writer::{parse_rotate_time, BackupNaming, WriterConfig};
use fast_logd_protocol::{
    remove_addr_file_if_matches, write_addr_file_atomic, Endpoint, DEFAULT_ADDR,
};
use tokio::net::TcpListener;
use tokio::sync::watch;

#[derive(Parser, Debug)]
#[command(
    name = "fast-logd",
    version,
    about = "Lock-free single-writer multi-sink async log aggregation daemon with safe rotation & async compression"
)]
struct Args {
    /// Listen endpoint: TCP `host:port` (e.g. `127.0.0.1:0`) or `unix:///path/to.sock`.
    #[arg(long, default_value = DEFAULT_ADDR, conflicts_with = "socket")]
    bind: String,

    /// Listen on a Unix Domain Socket path instead of TCP (Linux/macOS; zero TCP ports used).
    #[arg(long)]
    socket: Option<PathBuf>,

    /// Octal permissions for the Unix Domain Socket file (e.g. `0600` or `0660`).
    #[arg(long, default_value = "0600")]
    socket_mode: String,

    /// Atomically write the active bound endpoint to this file (useful with `--bind 127.0.0.1:0`).
    #[arg(long)]
    addr_file: Option<PathBuf>,

    /// Default output log file path for sink_id=0 (additional sinks are dynamically registered by clients).
    #[arg(short, long, default_value = "logs/app.log")]
    output: PathBuf,

    /// Default rotation size in MiB for sink_id=0 (0 disables size rotation).
    #[arg(long, default_value_t = 50)]
    max_size_mb: u64,

    /// Exact rotation threshold in bytes for sink_id=0 (overrides --max-size-mb).
    #[arg(long)]
    max_size_bytes: Option<u64>,

    /// Enable daily rotation for sink_id=0.
    #[arg(long, default_value_t = false)]
    rotate_daily: bool,

    /// Local time-of-day for daily rotation on sink_id=0 (e.g. "00:00", "12:30").
    #[arg(long)]
    rotate_at: Option<String>,

    /// Maximum number of rotated backup files to keep for sink_id=0.
    #[arg(long, default_value_t = 7)]
    max_backups: usize,

    /// Maximum age of rotated backup files in days for sink_id=0 (0 disables age pruning).
    #[arg(long, default_value_t = 0)]
    retention_days: u64,

    /// Backup filename style for sink_id=0: "date" or "number".
    #[arg(long, default_value = "date")]
    backup_naming: String,

    /// Async post-rotation compression for sink_id=0: "none", "gz", "zip", or "zst".
    #[arg(long, default_value = "none")]
    compression: String,

    /// Restrict dynamically registered sink paths to these directories (repeatable).
    #[arg(long = "allowed-dir")]
    allowed_dirs: Vec<PathBuf>,

    /// Periodic flush interval in milliseconds.
    #[arg(long, default_value_t = 50)]
    flush_ms: u64,

    /// Flush buffer immediately once accumulated bytes reach this KiB threshold.
    #[arg(long, default_value_t = 64)]
    flush_kb: usize,

    /// Bounded channel capacity per sink.
    #[arg(long, default_value_t = 4096)]
    queue_capacity: usize,
}

struct CleanupGuard {
    socket_path: Option<PathBuf>,
    addr_file: Option<(PathBuf, String)>,
}

impl Drop for CleanupGuard {
    fn drop(&mut self) {
        if let Some((path, expected)) = self.addr_file.take() {
            remove_addr_file_if_matches(&path, &expected);
        }
        #[cfg(unix)]
        if let Some(sock) = self.socket_path.take() {
            let _ = std::fs::remove_file(sock);
        }
        #[cfg(not(unix))]
        let _ = &self.socket_path;
    }
}

#[cfg(unix)]
fn parse_octal_mode(raw: &str) -> io::Result<u32> {
    let cleaned = raw
        .trim()
        .strip_prefix("0o")
        .or_else(|| raw.trim().strip_prefix("0O"))
        .unwrap_or_else(|| raw.trim());
    let mode = u32::from_str_radix(cleaned, 8).map_err(|e| {
        io::Error::new(
            io::ErrorKind::InvalidInput,
            format!("invalid octal --socket-mode '{raw}': {e}"),
        )
    })?;
    if mode > 0o7777 {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            format!("--socket-mode '{raw}' out of range (expected 0000..=7777)"),
        ));
    }
    Ok(mode)
}

#[cfg(unix)]
fn resolve_abs_path(path: &std::path::Path) -> PathBuf {
    std::path::absolute(path).unwrap_or_else(|_| path.to_path_buf())
}

enum BoundListener {
    Tcp(TcpListener),
    #[cfg(unix)]
    Unix(tokio::net::UnixListener),
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let args = Args::parse();
    let max_file_size = args
        .max_size_bytes
        .unwrap_or_else(|| args.max_size_mb.saturating_mul(1024 * 1024));
    let rotate_at = parse_rotate_time(args.rotate_at.as_deref());
    let compression = CompressionKind::parse(&args.compression);
    let backup_naming = BackupNaming::parse(&args.backup_naming);

    let endpoint = match &args.socket {
        Some(sock_path) => Endpoint::Unix(sock_path.clone()),
        None => match Endpoint::parse(&args.bind)? {
            Endpoint::AddrFile(_) => {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "--bind cannot be a file: pointer; use --addr-file to publish the bound address",
                )
                .into());
            }
            other => other,
        },
    };

    let (display_addr, bound_listener, sock_cleanup_path) = match endpoint {
        Endpoint::Tcp(bind_addr) => {
            let listener = TcpListener::bind(&bind_addr).await?;
            let local_addr = listener.local_addr()?;
            (local_addr.to_string(), BoundListener::Tcp(listener), None)
        }
        Endpoint::Unix(sock_path) => {
            #[cfg(unix)]
            {
                let mode = parse_octal_mode(&args.socket_mode)?;
                let abs_sock = resolve_abs_path(&sock_path);
                let listener = fast_logd::server::bind_unix_listener(&abs_sock, Some(mode))?;
                let display = fast_logd_protocol::format_unix_endpoint(&abs_sock);
                (display, BoundListener::Unix(listener), Some(abs_sock))
            }
            #[cfg(not(unix))]
            {
                let _ = &sock_path;
                return Err(io::Error::new(
                    io::ErrorKind::Unsupported,
                    "Unix Domain Sockets (--socket / unix://) are only supported on Linux/macOS; \
                     on Windows use `--bind 127.0.0.1:0 --addr-file <path>` instead",
                )
                .into());
            }
        }
        Endpoint::AddrFile(_) => unreachable!("rejected above"),
    };

    let mut guard = CleanupGuard {
        socket_path: sock_cleanup_path,
        addr_file: None,
    };

    if let Some(addr_file) = &args.addr_file {
        write_addr_file_atomic(addr_file, &display_addr)?;
        guard.addr_file = Some((addr_file.clone(), display_addr.clone()));
    }

    let manager = Arc::new(SinkManager::new(
        WriterConfig {
            path: args.output.clone(),
            max_file_size,
            rotate_daily: args.rotate_daily || rotate_at.is_some(),
            rotate_at,
            max_backups: args.max_backups,
            retention_days: args.retention_days,
            backup_naming,
            compression,
            flush_bytes: args.flush_kb * 1024,
            flush_interval: Duration::from_millis(args.flush_ms),
        },
        args.queue_capacity,
        args.allowed_dirs.clone(),
    )?);

    let addr_file_note = args
        .addr_file
        .as_ref()
        .map(|p| format!(", addr_file={}", p.display()))
        .unwrap_or_default();
    eprintln!(
        "[fast-logd] listening on {display_addr}{addr_file_note}, default_output={}, max_size={}B, daily={}, comp={:?}, allowed_dirs={}",
        args.output.display(),
        max_file_size,
        args.rotate_daily || rotate_at.is_some(),
        compression,
        args.allowed_dirs.len()
    );

    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let server_task = match bound_listener {
        BoundListener::Tcp(listener) => {
            tokio::spawn(run_server(listener, Arc::clone(&manager), shutdown_rx))
        }
        #[cfg(unix)]
        BoundListener::Unix(listener) => tokio::spawn(fast_logd::server::run_unix_server(
            listener,
            Arc::clone(&manager),
            shutdown_rx,
        )),
    };

    wait_for_shutdown_signal().await?;
    eprintln!("[fast-logd] shutting down gracefully...");
    let _ = shutdown_tx.send(true);

    if let Err(err) = server_task.await? {
        eprintln!("[fast-logd] server error during shutdown: {err}");
    }

    let stats = manager.shutdown_all();
    drop(guard);
    eprintln!(
        "[fast-logd] stopped. sinks={}, batches={}, bytes={}, rotations={}, errors={}",
        stats.sink_count,
        stats.total_batches,
        stats.total_bytes,
        stats.rotations,
        stats.write_errors,
    );
    Ok(())
}

async fn wait_for_shutdown_signal() -> std::io::Result<()> {
    #[cfg(unix)]
    {
        use tokio::signal::unix::{signal, SignalKind};
        let mut sigterm = signal(SignalKind::terminate())?;
        tokio::select! {
            res = tokio::signal::ctrl_c() => res,
            _ = sigterm.recv() => Ok(()),
        }
    }
    #[cfg(not(unix))]
    {
        tokio::signal::ctrl_c().await
    }
}
