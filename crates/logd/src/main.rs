use std::io;
#[cfg(unix)]
use std::path::Path;
use std::path::PathBuf;
use std::process::ExitCode;
use std::sync::Arc;
use std::time::Duration;

use clap::{Args as ClapArgs, Parser, Subcommand};
use fast_logd::compress::CompressionKind;
use fast_logd::manager::SinkManager;
use fast_logd::server::run_server;
use fast_logd::writer::{parse_rotate_time, BackupNaming, WriterConfig};
use fast_logd_protocol::{
    remove_addr_file_if_matches, write_addr_file_atomic, Endpoint, DEFAULT_ADDR,
};
use tokio::net::TcpListener;
use tokio::sync::watch;

#[derive(ClapArgs, Debug, Clone)]
struct DaemonOpts {
    /// Listen endpoint: TCP `host:port` (e.g. `127.0.0.1:0`) or `unix:///path/to.sock`.
    #[arg(long, conflicts_with = "socket")]
    bind: Option<String>,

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

    /// Automatically shut down gracefully once the given parent process PID exits.
    #[arg(long)]
    parent_pid: Option<u32>,
}

#[derive(ClapArgs, Debug)]
struct RunArgs {
    #[command(flatten)]
    daemon: DaemonOpts,

    /// Command and arguments to run with `FAST_LOGD_ADDR` injected (e.g. `-- uvicorn app:app`).
    #[arg(trailing_var_arg = true, allow_hyphen_values = true, required = true)]
    command: Vec<String>,
}

#[derive(Subcommand, Debug)]
enum Commands {
    /// Start an embedded `fast-logd`, inject `FAST_LOGD_ADDR`, run a child command, and shut down in order.
    Run(RunArgs),
}

#[derive(Parser, Debug)]
#[command(
    name = "fast-logd",
    version,
    about = "Lock-free single-writer multi-sink async log aggregation daemon with safe rotation & async compression"
)]
struct Cli {
    #[command(flatten)]
    daemon: DaemonOpts,

    #[command(subcommand)]
    command: Option<Commands>,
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

enum BoundListener {
    Tcp(TcpListener),
    #[cfg(unix)]
    Unix(tokio::net::UnixListener),
}

struct ActiveDaemon {
    display_addr: String,
    manager: Arc<SinkManager>,
    shutdown_tx: watch::Sender<bool>,
    server_task: tokio::task::JoinHandle<io::Result<()>>,
    guard: CleanupGuard,
}

impl ActiveDaemon {
    async fn shutdown(self, quiet: bool) {
        let _ = self.shutdown_tx.send(true);
        if let Err(err) = self
            .server_task
            .await
            .unwrap_or_else(|e| Err(io::Error::other(e)))
        {
            eprintln!("[fast-logd] server error during shutdown: {err}");
        }
        let stats = self.manager.shutdown_all();
        drop(self.guard);
        if !quiet {
            eprintln!(
                "[fast-logd] stopped. sinks={}, batches={}, bytes={}, rotations={}, errors={}",
                stats.sink_count,
                stats.total_batches,
                stats.total_bytes,
                stats.rotations,
                stats.write_errors,
            );
        }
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
fn resolve_abs_path(path: &Path) -> PathBuf {
    std::path::absolute(path).unwrap_or_else(|_| path.to_path_buf())
}

fn default_run_endpoint() -> Endpoint {
    #[cfg(unix)]
    {
        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.subsec_nanos())
            .unwrap_or(0);
        let sock = PathBuf::from(format!(
            "/tmp/fast-logd-{}-{nanos:08x}.sock",
            std::process::id()
        ));
        Endpoint::Unix(sock)
    }
    #[cfg(not(unix))]
    {
        Endpoint::Tcp("127.0.0.1:0".to_string())
    }
}

fn resolve_daemon_endpoint(opts: &DaemonOpts, is_run_mode: bool) -> io::Result<Endpoint> {
    if let Some(sock_path) = &opts.socket {
        return Ok(Endpoint::Unix(sock_path.clone()));
    }
    if let Some(bind) = &opts.bind {
        return match Endpoint::parse(bind)? {
            Endpoint::AddrFile(_) => Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "--bind cannot be a file: pointer; use --addr-file to publish the bound address",
            )),
            other => Ok(other),
        };
    }
    if is_run_mode {
        Ok(default_run_endpoint())
    } else {
        Ok(Endpoint::Tcp(DEFAULT_ADDR.to_string()))
    }
}

async fn start_daemon(
    opts: &DaemonOpts,
    is_run_mode: bool,
) -> Result<ActiveDaemon, Box<dyn std::error::Error>> {
    let max_file_size = opts
        .max_size_bytes
        .unwrap_or_else(|| opts.max_size_mb.saturating_mul(1024 * 1024));
    let rotate_at = parse_rotate_time(opts.rotate_at.as_deref());
    let compression = CompressionKind::parse(&opts.compression);
    let backup_naming = BackupNaming::parse(&opts.backup_naming);

    let endpoint = resolve_daemon_endpoint(opts, is_run_mode)?;

    let (display_addr, bound_listener, sock_cleanup_path) = match endpoint {
        Endpoint::Tcp(bind_addr) => {
            let listener = TcpListener::bind(&bind_addr).await?;
            let local_addr = listener.local_addr()?;
            (local_addr.to_string(), BoundListener::Tcp(listener), None)
        }
        Endpoint::Unix(sock_path) => {
            #[cfg(unix)]
            {
                let mode = parse_octal_mode(&opts.socket_mode)?;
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

    if let Some(addr_file) = &opts.addr_file {
        write_addr_file_atomic(addr_file, &display_addr)?;
        guard.addr_file = Some((addr_file.clone(), display_addr.clone()));
    }

    let manager = Arc::new(SinkManager::new(
        WriterConfig {
            path: opts.output.clone(),
            max_file_size,
            rotate_daily: opts.rotate_daily || rotate_at.is_some(),
            rotate_at,
            max_backups: opts.max_backups,
            retention_days: opts.retention_days,
            backup_naming,
            compression,
            flush_bytes: opts.flush_kb * 1024,
            flush_interval: Duration::from_millis(opts.flush_ms),
        },
        opts.queue_capacity,
        opts.allowed_dirs.clone(),
    )?);

    let addr_file_note = opts
        .addr_file
        .as_ref()
        .map(|p| format!(", addr_file={}", p.display()))
        .unwrap_or_default();
    let parent_note = opts
        .parent_pid
        .map(|p| format!(", parent_pid={p}"))
        .unwrap_or_default();
    eprintln!(
        "[fast-logd] listening on {display_addr}{addr_file_note}{parent_note}, default_output={}, max_size={}B, daily={}, comp={:?}, allowed_dirs={}",
        opts.output.display(),
        max_file_size,
        opts.rotate_daily || rotate_at.is_some(),
        compression,
        opts.allowed_dirs.len()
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

    Ok(ActiveDaemon {
        display_addr,
        manager,
        shutdown_tx,
        server_task,
        guard,
    })
}

async fn run_wrapped_command(run_args: RunArgs) -> Result<ExitCode, Box<dyn std::error::Error>> {
    let daemon = start_daemon(&run_args.daemon, true).await?;
    let program = &run_args.command[0];
    let args = &run_args.command[1..];

    let mut cmd = tokio::process::Command::new(program);
    cmd.args(args)
        .env("FAST_LOGD_ADDR", &daemon.display_addr)
        .stdin(std::process::Stdio::inherit())
        .stdout(std::process::Stdio::inherit())
        .stderr(std::process::Stdio::inherit());

    let mut child = match cmd.spawn() {
        Ok(c) => c,
        Err(err) => {
            eprintln!("[fast-logd] failed to spawn '{program}': {err}");
            daemon.shutdown(true).await;
            return Err(Box::new(err));
        }
    };

    let status = tokio::select! {
        res = child.wait() => res?,
        sig_res = wait_for_shutdown_signal() => {
            let reason = sig_res?;
            eprintln!("[fast-logd] signal received, stopping child process before flushing logs...");
            #[cfg(unix)]
            if matches!(reason, ShutdownReason::SigTerm) {
                if let Some(pid) = child.id() {
                    send_sigterm(pid);
                }
            }
            #[cfg(not(unix))]
            let _ = reason;
            match tokio::time::timeout(Duration::from_secs(15), child.wait()).await {
                Ok(res) => res?,
                Err(_) => {
                    eprintln!("[fast-logd] child did not exit within 15s, terminating...");
                    let _ = child.start_kill();
                    child.wait().await?
                }
            }
        }
    };

    daemon.shutdown(false).await;
    let code = status.code().unwrap_or(1).clamp(0, 255) as u8;
    Ok(ExitCode::from(code))
}

#[cfg(unix)]
fn send_sigterm(pid: u32) {
    const SIGTERM: i32 = 15;
    extern "C" {
        fn kill(pid: i32, sig: i32) -> i32;
    }
    // SAFETY: Calling POSIX `kill(pid, SIGTERM)` on our live child process.
    unsafe {
        let _ = kill(pid as i32, SIGTERM);
    }
}

#[cfg(unix)]
async fn wait_for_parent_exit(ppid: u32) {
    extern "C" {
        fn kill(pid: i32, sig: i32) -> i32;
    }
    const ESRCH: i32 = 3;
    loop {
        tokio::time::sleep(Duration::from_millis(500)).await;
        // SAFETY: Signal 0 performs an existence check only and sends no signal.
        let rc = unsafe { kill(ppid as i32, 0) };
        if rc != 0 && io::Error::last_os_error().raw_os_error() == Some(ESRCH) {
            return;
        }
    }
}

#[cfg(windows)]
async fn wait_for_parent_exit(ppid: u32) {
    let _ = tokio::task::spawn_blocking(move || {
        const SYNCHRONIZE: u32 = 0x0010_0000;
        const INFINITE: u32 = 0xFFFF_FFFF;
        extern "system" {
            fn OpenProcess(
                desired_access: u32,
                inherit_handle: i32,
                process_id: u32,
            ) -> *mut std::ffi::c_void;
            fn WaitForSingleObject(handle: *mut std::ffi::c_void, milliseconds: u32) -> u32;
            fn CloseHandle(handle: *mut std::ffi::c_void) -> i32;
        }
        // SAFETY: Standard Win32 process synchronization handle wait and immediate close.
        unsafe {
            let handle = OpenProcess(SYNCHRONIZE, 0, ppid);
            if handle.is_null() {
                return;
            }
            let _ = WaitForSingleObject(handle, INFINITE);
            let _ = CloseHandle(handle);
        }
    })
    .await;
}

enum ShutdownReason {
    SigInt,
    #[cfg(unix)]
    SigTerm,
}

async fn wait_for_shutdown_signal() -> io::Result<ShutdownReason> {
    #[cfg(unix)]
    {
        use tokio::signal::unix::{signal, SignalKind};
        let mut sigterm = signal(SignalKind::terminate())?;
        tokio::select! {
            res = tokio::signal::ctrl_c() => res.map(|()| ShutdownReason::SigInt),
            _ = sigterm.recv() => Ok(ShutdownReason::SigTerm),
        }
    }
    #[cfg(not(unix))]
    {
        tokio::signal::ctrl_c()
            .await
            .map(|()| ShutdownReason::SigInt)
    }
}

#[tokio::main]
async fn main() -> Result<ExitCode, Box<dyn std::error::Error>> {
    let cli = Cli::parse();
    if let Some(Commands::Run(run_args)) = cli.command {
        return run_wrapped_command(run_args).await;
    }

    let daemon = start_daemon(&cli.daemon, false).await?;
    if let Some(ppid) = cli.daemon.parent_pid.filter(|&p| p > 0) {
        tokio::select! {
            res = wait_for_shutdown_signal() => { res?; }
            _ = wait_for_parent_exit(ppid) => {
                eprintln!("[fast-logd] parent process {ppid} exited, shutting down gracefully...");
            }
        }
    } else {
        wait_for_shutdown_signal().await?;
    }

    eprintln!("[fast-logd] shutting down gracefully...");
    daemon.shutdown(false).await;
    Ok(ExitCode::SUCCESS)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cli_parses_standalone_and_run_subcommand() {
        let standalone = Cli::try_parse_from([
            "fast-logd",
            "--bind",
            "127.0.0.1:0",
            "--parent-pid",
            "1234",
            "--output",
            "logs/a.log",
        ])
        .unwrap();
        assert!(standalone.command.is_none());
        assert_eq!(standalone.daemon.bind.as_deref(), Some("127.0.0.1:0"));
        assert_eq!(standalone.daemon.parent_pid, Some(1234));

        let run_cli = Cli::try_parse_from([
            "fast-logd",
            "run",
            "--allowed-dir",
            "logs",
            "--",
            "uvicorn",
            "app:app",
            "--workers",
            "4",
            "--no-access-log",
        ])
        .unwrap();
        match run_cli.command {
            Some(Commands::Run(run_args)) => {
                assert_eq!(run_args.daemon.allowed_dirs, vec![PathBuf::from("logs")]);
                assert_eq!(
                    run_args.command,
                    vec!["uvicorn", "app:app", "--workers", "4", "--no-access-log"]
                );
            }
            None => panic!("expected Run subcommand"),
        }
    }
}
