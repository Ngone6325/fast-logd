use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use clap::Parser;
use fast_logd::compress::CompressionKind;
use fast_logd::manager::SinkManager;
use fast_logd::server::run_server;
use fast_logd::writer::{parse_rotate_time, BackupNaming, WriterConfig};
use fast_logd_protocol::DEFAULT_ADDR;
use tokio::net::TcpListener;
use tokio::sync::watch;

#[derive(Parser, Debug)]
#[command(
    name = "fast-logd",
    version,
    about = "Lock-free single-writer multi-sink async log aggregation daemon with safe rotation & async compression"
)]
struct Args {
    /// Local TCP address to listen on.
    #[arg(long, default_value = DEFAULT_ADDR)]
    bind: String,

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

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let args = Args::parse();
    let max_file_size = args
        .max_size_bytes
        .unwrap_or_else(|| args.max_size_mb.saturating_mul(1024 * 1024));
    let rotate_at = parse_rotate_time(args.rotate_at.as_deref());
    let compression = CompressionKind::parse(&args.compression);
    let backup_naming = BackupNaming::parse(&args.backup_naming);

    let listener = TcpListener::bind(&args.bind).await?;
    let local_addr = listener.local_addr()?;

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

    eprintln!(
        "[fast-logd] listening on {local_addr}, default_output={}, max_size={}B, daily={}, comp={:?}, allowed_dirs={}",
        args.output.display(),
        max_file_size,
        args.rotate_daily || rotate_at.is_some(),
        compression,
        args.allowed_dirs.len()
    );

    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let server_task = tokio::spawn(run_server(listener, Arc::clone(&manager), shutdown_rx));

    wait_for_shutdown_signal().await?;
    eprintln!("[fast-logd] shutting down gracefully...");
    let _ = shutdown_tx.send(true);

    if let Err(err) = server_task.await? {
        eprintln!("[fast-logd] server error during shutdown: {err}");
    }

    let stats = manager.shutdown_all();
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
