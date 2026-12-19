use std::fs::{self, File, OpenOptions};
use std::io::{self, BufWriter, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

use chrono::{DateTime, Local, NaiveDate, NaiveTime};
use crossbeam_channel::{Receiver, RecvTimeoutError, Sender};
use tokio::sync::oneshot;

use crate::compress::{CompressionKind, MaintMsg, PostRotateJob};

/// Backup file naming mode upon rotation.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BackupNaming {
    /// Date-stamped backups: `app.2026-12-18.log` / `app.2026-12-18_231500.log`.
    Date,
    /// Numbered backups: `app.log.1`, `app.log.2`, ...
    Number,
}

impl BackupNaming {
    pub fn parse(s: &str) -> Self {
        match s.trim().to_ascii_lowercase().as_str() {
            "number" | "num" | "index" => Self::Number,
            _ => Self::Date,
        }
    }
}

/// Configuration for a single-writer log file sink.
#[derive(Debug, Clone)]
pub struct WriterConfig {
    pub path: PathBuf,
    /// Rotate when active file size exceeds this byte limit (`0` disables size rotation).
    pub max_file_size: u64,
    /// Rotate automatically at daily rollover / scheduled `rotate_at` time.
    pub rotate_daily: bool,
    /// Optional local time-of-day rotation (`HH:MM`, default `00:00` when `rotate_daily` is true).
    pub rotate_at: Option<NaiveTime>,
    /// Maximum number of rotated backup files to retain (`0` disables count pruning).
    pub max_backups: usize,
    /// Maximum backup age in days (`0` disables age pruning).
    pub retention_days: u64,
    /// Backup naming mode (`Date` or `Number`).
    pub backup_naming: BackupNaming,
    /// Post-rotation async compression format.
    pub compression: CompressionKind,
    /// Flush `BufWriter` once accumulated unflushed bytes reach this threshold.
    pub flush_bytes: usize,
    /// Maximum delay before flushing buffered bytes to the OS.
    pub flush_interval: Duration,
}

impl Default for WriterConfig {
    fn default() -> Self {
        Self {
            path: PathBuf::from("logs/app.log"),
            max_file_size: 50 * 1024 * 1024,
            rotate_daily: false,
            rotate_at: None,
            max_backups: 7,
            retention_days: 0,
            backup_naming: BackupNaming::Date,
            compression: CompressionKind::None,
            flush_bytes: 64 * 1024,
            flush_interval: Duration::from_millis(50),
        }
    }
}

/// Parse `"HH:MM"` or `"HH:MM:SS"` rotation time string.
pub fn parse_rotate_time(s: Option<&str>) -> Option<NaiveTime> {
    let text = s?.trim();
    NaiveTime::parse_from_str(text, "%H:%M:%S")
        .or_else(|_| NaiveTime::parse_from_str(text, "%H:%M"))
        .ok()
}

/// Messages sent from Tokio connection tasks to a single file writer thread.
pub enum WriterMsg {
    Batch(Vec<u8>),
    Sync(oneshot::Sender<io::Result<()>>),
    Shutdown,
}

/// Lock-free runtime statistics for a single writer.
#[derive(Debug, Default)]
pub struct WriterStats {
    pub total_batches: AtomicU64,
    pub total_bytes: AtomicU64,
    pub rotations: AtomicU64,
    pub write_errors: AtomicU64,
}

/// Spawn a dedicated single-writer OS thread for one log file.
pub fn spawn_writer(
    config: WriterConfig,
    rx: Receiver<WriterMsg>,
    maint_tx: Option<Sender<MaintMsg>>,
    stats: Arc<WriterStats>,
) -> io::Result<JoinHandle<()>> {
    let (file, current_size) = open_log_file(&config.path)?;
    let thread_name = format!(
        "logd-writer-{}",
        config
            .path
            .file_name()
            .and_then(|n| n.to_str())
            .unwrap_or("sink")
    );
    let now = Local::now();
    let active_period = rotation_period_key(now, config.rotate_at);

    let handle = thread::Builder::new().name(thread_name).spawn(move || {
        let mut state = WriterState {
            config,
            writer: Some(BufWriter::with_capacity(128 * 1024, file)),
            current_size,
            active_period,
            unflushed_bytes: 0,
            last_flush: Instant::now(),
            maint_tx,
            stats,
        };
        state.run(rx);
    })?;
    Ok(handle)
}

fn rotation_period_key(now: DateTime<Local>, rotate_at: Option<NaiveTime>) -> NaiveDate {
    let cutoff = rotate_at.unwrap_or_else(|| NaiveTime::from_hms_opt(0, 0, 0).unwrap());
    if now.time() < cutoff {
        now.date_naive()
            .pred_opt()
            .unwrap_or_else(|| now.date_naive())
    } else {
        now.date_naive()
    }
}

struct WriterState {
    config: WriterConfig,
    writer: Option<BufWriter<File>>,
    current_size: u64,
    active_period: NaiveDate,
    unflushed_bytes: usize,
    last_flush: Instant,
    maint_tx: Option<Sender<MaintMsg>>,
    stats: Arc<WriterStats>,
}

impl WriterState {
    fn run(&mut self, rx: Receiver<WriterMsg>) {
        loop {
            let wait = if self.unflushed_bytes > 0 {
                self.config
                    .flush_interval
                    .saturating_sub(self.last_flush.elapsed())
            } else {
                self.config.flush_interval
            };

            match rx.recv_timeout(wait) {
                Ok(WriterMsg::Batch(data)) => {
                    if let Err(err) = self.write_batch(&data) {
                        self.stats.write_errors.fetch_add(1, Ordering::Relaxed);
                        eprintln!(
                            "[fast-logd] write error ({}): {err}",
                            self.config.path.display()
                        );
                    }
                    if self.unflushed_bytes >= self.config.flush_bytes
                        || self.last_flush.elapsed() >= self.config.flush_interval
                    {
                        if let Err(err) = self.flush_now() {
                            self.stats.write_errors.fetch_add(1, Ordering::Relaxed);
                            eprintln!("[fast-logd] flush error: {err}");
                        }
                    }
                }
                Ok(WriterMsg::Sync(ack)) => {
                    let res = self.flush_now();
                    if res.is_err() {
                        self.stats.write_errors.fetch_add(1, Ordering::Relaxed);
                    }
                    let _ = ack.send(res);
                }
                Ok(WriterMsg::Shutdown) => {
                    let _ = self.flush_now();
                    break;
                }
                Err(RecvTimeoutError::Timeout) => {
                    if self.unflushed_bytes > 0 {
                        if let Err(err) = self.flush_now() {
                            self.stats.write_errors.fetch_add(1, Ordering::Relaxed);
                            eprintln!("[fast-logd] periodic flush error: {err}");
                        }
                    }
                }
                Err(RecvTimeoutError::Disconnected) => {
                    let _ = self.flush_now();
                    break;
                }
            }
        }
    }

    fn write_batch(&mut self, data: &[u8]) -> io::Result<()> {
        if data.is_empty() {
            return Ok(());
        }

        self.rotate_if_needed(data.len() as u64)?;

        let writer = self.ensure_writer()?;
        writer.write_all(data)?;
        let len = data.len();
        self.current_size += len as u64;
        self.unflushed_bytes += len;

        self.stats.total_batches.fetch_add(1, Ordering::Relaxed);
        self.stats
            .total_bytes
            .fetch_add(len as u64, Ordering::Relaxed);
        Ok(())
    }

    fn flush_now(&mut self) -> io::Result<()> {
        if let Some(writer) = self.writer.as_mut() {
            writer.flush()?;
        }
        self.unflushed_bytes = 0;
        self.last_flush = Instant::now();
        Ok(())
    }

    fn ensure_writer(&mut self) -> io::Result<&mut BufWriter<File>> {
        if self.writer.is_none() {
            let (file, size) = open_log_file(&self.config.path)?;
            self.current_size = size;
            self.writer = Some(BufWriter::with_capacity(128 * 1024, file));
        }
        Ok(self.writer.as_mut().expect("writer initialized"))
    }

    fn rotate_if_needed(&mut self, incoming_len: u64) -> io::Result<()> {
        if self.current_size == 0 {
            return Ok(());
        }

        let size_exceeded = self.config.max_file_size > 0
            && self.current_size + incoming_len > self.config.max_file_size;

        let now = if self.config.rotate_daily {
            Some(Local::now())
        } else {
            None
        };
        let new_period = now.map(|t| rotation_period_key(t, self.config.rotate_at));
        let date_rolled = new_period.is_some_and(|p| p != self.active_period);

        if !size_exceeded && !date_rolled {
            return Ok(());
        }

        // Flush and drop file handle before renaming (mandatory on Windows).
        self.flush_now()?;
        self.writer.take();

        let rotated_target = match self.config.backup_naming {
            BackupNaming::Date => {
                let ts = now.unwrap_or_else(Local::now);
                let dst = next_date_backup_path(
                    &self.config.path,
                    ts,
                    date_rolled && !size_exceeded,
                    self.config.compression,
                );
                if self.config.path.exists() {
                    fs::rename(&self.config.path, &dst)?;
                    Some(dst)
                } else {
                    None
                }
            }
            BackupNaming::Number => self.rotate_numbered()?,
        };

        let (file, size) = open_log_file(&self.config.path)?;
        self.current_size = size;
        if let Some(p) = new_period {
            self.active_period = p;
        }
        self.writer = Some(BufWriter::with_capacity(128 * 1024, file));
        self.stats.rotations.fetch_add(1, Ordering::Relaxed);

        if let Some(rotated_path) = rotated_target {
            if let Some(maint_tx) = &self.maint_tx {
                let _ = maint_tx.try_send(MaintMsg::PostRotate(PostRotateJob {
                    rotated_path,
                    active_path: self.config.path.clone(),
                    compression: self.config.compression,
                    max_backups: self.config.max_backups,
                    retention_days: self.config.retention_days,
                }));
            }
        }
        Ok(())
    }

    fn rotate_numbered(&self) -> io::Result<Option<PathBuf>> {
        // When numbered backups are combined with async compression, ensure any prior
        // `app.log.1` compression finishes before shifting `.1` -> `.2` (prevents Windows
        // sharing violations and preserves every rotated archive under rapid burst rotation).
        if self.config.compression != CompressionKind::None {
            if let Some(maint_tx) = &self.maint_tx {
                let (ack_tx, ack_rx) = crossbeam_channel::bounded(1);
                if maint_tx.send(MaintMsg::Flush(ack_tx)).is_ok() {
                    let _ = ack_rx.recv_timeout(Duration::from_secs(10));
                }
            }
        }

        let max_backups = self.config.max_backups;
        if max_backups == 0 && self.config.retention_days == 0 {
            if self.config.path.exists() {
                fs::remove_file(&self.config.path)?;
            }
            return Ok(None);
        }

        let keep = max_backups.max(1);
        for ext_suffix in ["", ".gz", ".zip", ".zst"] {
            let oldest = with_suffix(&backup_path(&self.config.path, keep), ext_suffix);
            if oldest.exists() {
                let _ = fs::remove_file(&oldest);
            }
        }
        for idx in (1..keep).rev() {
            for ext_suffix in ["", ".gz", ".zip", ".zst"] {
                let src = with_suffix(&backup_path(&self.config.path, idx), ext_suffix);
                let dst = with_suffix(&backup_path(&self.config.path, idx + 1), ext_suffix);
                if src.exists() {
                    let _ = fs::rename(&src, &dst);
                }
            }
        }
        if self.config.path.exists() {
            let first = backup_path(&self.config.path, 1);
            fs::rename(&self.config.path, &first)?;
            return Ok(Some(first));
        }
        Ok(None)
    }
}

fn with_suffix(path: &Path, suffix: &str) -> PathBuf {
    if suffix.is_empty() {
        return path.to_path_buf();
    }
    let mut os = path.as_os_str().to_os_string();
    os.push(suffix);
    PathBuf::from(os)
}

fn next_date_backup_path(
    base: &Path,
    now: DateTime<Local>,
    prefer_date_only: bool,
    compression: CompressionKind,
) -> PathBuf {
    let parent = base.parent().unwrap_or_else(|| Path::new(""));
    let stem = base.file_stem().and_then(|s| s.to_str()).unwrap_or("app");
    let ext = base.extension().and_then(|e| e.to_str());
    let comp_ext = compression.extension();

    let exists_any = |candidate: &Path| -> bool {
        if candidate.exists() {
            return true;
        }
        if let Some(ce) = comp_ext {
            if with_suffix(candidate, &format!(".{ce}")).exists() {
                return true;
            }
        }
        false
    };

    let build = |tag: &str| -> PathBuf {
        let fname = match ext {
            Some(e) => format!("{stem}.{tag}.{e}"),
            None => format!("{stem}.{tag}"),
        };
        parent.join(fname)
    };

    if prefer_date_only {
        let day_tag = now.format("%Y-%m-%d").to_string();
        let candidate = build(&day_tag);
        if !exists_any(&candidate) {
            return candidate;
        }
    }

    let ts_tag = now.format("%Y-%m-%d_%H%M%S").to_string();
    let candidate = build(&ts_tag);
    if !exists_any(&candidate) {
        return candidate;
    }

    for seq in 1..100_000u32 {
        let seq_tag = format!("{ts_tag}.{seq}");
        let cand = build(&seq_tag);
        if !exists_any(&cand) {
            return cand;
        }
    }
    build(&format!("{ts_tag}.overflow"))
}

fn open_log_file(path: &Path) -> io::Result<(File, u64)> {
    if let Some(parent) = path.parent() {
        if !parent.as_os_str().is_empty() {
            fs::create_dir_all(parent)?;
        }
    }
    let file = OpenOptions::new().create(true).append(true).open(path)?;
    let size = file.metadata()?.len();
    Ok((file, size))
}

/// Build numbered backup path: `logs/app.log` + `1` -> `logs/app.log.1`.
pub fn backup_path(base: &Path, index: usize) -> PathBuf {
    let mut os = base.as_os_str().to_os_string();
    os.push(format!(".{index}"));
    PathBuf::from(os)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::compress::MaintenanceWorker;

    #[test]
    fn writer_date_rotation_async_gzip_and_retention() {
        let dir = std::env::temp_dir().join(format!(
            "fast_logd_writer_date_gz_test_{}",
            std::process::id()
        ));
        let _ = fs::remove_dir_all(&dir);
        let log_path = dir.join("app.log");

        let mut maint = MaintenanceWorker::spawn().unwrap();
        let (tx, rx) = crossbeam_channel::bounded(64);
        let stats = Arc::new(WriterStats::default());
        let handle = spawn_writer(
            WriterConfig {
                path: log_path.clone(),
                max_file_size: 40,
                rotate_daily: false,
                rotate_at: None,
                max_backups: 2,
                retention_days: 0,
                backup_naming: BackupNaming::Date,
                compression: CompressionKind::Gzip,
                flush_bytes: 1024,
                flush_interval: Duration::from_millis(20),
            },
            rx,
            Some(maint.sender()),
            Arc::clone(&stats),
        )
        .unwrap();

        for i in 0..8 {
            let line = format!("line-{i:02}-xxxxxxxxxxx\n");
            assert_eq!(line.len(), 20);
            tx.send(WriterMsg::Batch(line.into_bytes())).unwrap();
        }

        let (ack_tx, ack_rx) = oneshot::channel();
        tx.send(WriterMsg::Sync(ack_tx)).unwrap();
        ack_rx.blocking_recv().unwrap().unwrap();

        tx.send(WriterMsg::Shutdown).unwrap();
        handle.join().unwrap();
        maint.flush();
        maint.shutdown();

        assert!(log_path.exists());
        assert_eq!(stats.rotations.load(Ordering::Relaxed), 3);

        let gz_files: Vec<PathBuf> = fs::read_dir(&dir)
            .unwrap()
            .filter_map(|e| e.ok().map(|x| x.path()))
            .filter(|p| p.extension().and_then(|e| e.to_str()) == Some("gz"))
            .collect();
        assert_eq!(gz_files.len(), 2);

        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn writer_numbered_rotation_respects_max_backups() {
        let dir =
            std::env::temp_dir().join(format!("fast_logd_writer_num_test_{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        let log_path = dir.join("app.log");

        let (tx, rx) = crossbeam_channel::bounded(64);
        let stats = Arc::new(WriterStats::default());
        let handle = spawn_writer(
            WriterConfig {
                path: log_path.clone(),
                max_file_size: 40,
                rotate_daily: false,
                rotate_at: None,
                max_backups: 2,
                retention_days: 0,
                backup_naming: BackupNaming::Number,
                compression: CompressionKind::None,
                flush_bytes: 1024,
                flush_interval: Duration::from_millis(20),
            },
            rx,
            None,
            Arc::clone(&stats),
        )
        .unwrap();

        for i in 0..8 {
            let line = format!("line-{i:02}-xxxxxxxxxxx\n");
            tx.send(WriterMsg::Batch(line.into_bytes())).unwrap();
        }

        let (ack_tx, ack_rx) = oneshot::channel();
        tx.send(WriterMsg::Sync(ack_tx)).unwrap();
        ack_rx.blocking_recv().unwrap().unwrap();

        tx.send(WriterMsg::Shutdown).unwrap();
        handle.join().unwrap();

        assert!(log_path.exists());
        assert!(backup_path(&log_path, 1).exists());
        assert!(backup_path(&log_path, 2).exists());
        assert!(!backup_path(&log_path, 3).exists());

        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn parse_helpers_and_rotation_period_cutoff() {
        assert_eq!(BackupNaming::parse("number"), BackupNaming::Number);
        assert_eq!(BackupNaming::parse("NUM"), BackupNaming::Number);
        assert_eq!(BackupNaming::parse("index"), BackupNaming::Number);
        assert_eq!(BackupNaming::parse("date"), BackupNaming::Date);
        assert_eq!(BackupNaming::parse("other"), BackupNaming::Date);

        assert_eq!(
            parse_rotate_time(Some("04:30")),
            NaiveTime::from_hms_opt(4, 30, 0)
        );
        assert_eq!(
            parse_rotate_time(Some("23:59:59")),
            NaiveTime::from_hms_opt(23, 59, 59)
        );
        assert_eq!(parse_rotate_time(Some("99:99")), None);
        assert_eq!(parse_rotate_time(None), None);

        use chrono::TimeZone;
        let cutoff = NaiveTime::from_hms_opt(4, 0, 0);
        let before = Local
            .with_ymd_and_hms(2026, 12, 19, 3, 59, 59)
            .single()
            .unwrap();
        let after = Local
            .with_ymd_and_hms(2026, 12, 19, 4, 0, 0)
            .single()
            .unwrap();
        assert_eq!(
            rotation_period_key(before, cutoff),
            NaiveDate::from_ymd_opt(2026, 12, 18).unwrap()
        );
        assert_eq!(
            rotation_period_key(after, cutoff),
            NaiveDate::from_ymd_opt(2026, 12, 19).unwrap()
        );
    }

    #[test]
    fn next_date_backup_path_avoids_plain_and_compressed_collisions() {
        use chrono::TimeZone;
        let dir =
            std::env::temp_dir().join(format!("fast_logd_datepath_test_{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();

        let base = dir.join("app.log");
        let ts = Local
            .with_ymd_and_hms(2026, 12, 19, 10, 20, 30)
            .single()
            .unwrap();

        let p1 = next_date_backup_path(&base, ts, true, CompressionKind::Gzip);
        assert_eq!(p1.file_name().unwrap(), "app.2026-12-19.log");
        // Simulate already-compressed backup for that date.
        fs::write(dir.join("app.2026-12-19.log.gz"), b"gz").unwrap();

        let p2 = next_date_backup_path(&base, ts, true, CompressionKind::Gzip);
        assert_eq!(p2.file_name().unwrap(), "app.2026-12-19_102030.log");
        fs::write(&p2, b"plain").unwrap();

        let p3 = next_date_backup_path(&base, ts, true, CompressionKind::Gzip);
        assert_eq!(p3.file_name().unwrap(), "app.2026-12-19_102030.1.log");

        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn numbered_rotation_with_zero_backups_truncates_cleanly() {
        let dir =
            std::env::temp_dir().join(format!("fast_logd_zero_bak_test_{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        let log_path = dir.join("ephemeral.log");

        let (tx, rx) = crossbeam_channel::bounded(32);
        let stats = Arc::new(WriterStats::default());
        let handle = spawn_writer(
            WriterConfig {
                path: log_path.clone(),
                max_file_size: 25,
                rotate_daily: false,
                rotate_at: None,
                max_backups: 0,
                retention_days: 0,
                backup_naming: BackupNaming::Number,
                compression: CompressionKind::None,
                flush_bytes: 1024,
                flush_interval: Duration::from_millis(20),
            },
            rx,
            None,
            Arc::clone(&stats),
        )
        .unwrap();

        tx.send(WriterMsg::Batch(b"first-batch-20bytes\n".to_vec()))
            .unwrap();
        tx.send(WriterMsg::Batch(b"second-batch-20byte\n".to_vec()))
            .unwrap();
        tx.send(WriterMsg::Shutdown).unwrap();
        handle.join().unwrap();

        assert_eq!(stats.rotations.load(Ordering::Relaxed), 1);
        assert_eq!(
            fs::read_to_string(&log_path).unwrap(),
            "second-batch-20byte\n"
        );
        assert!(!backup_path(&log_path, 1).exists());

        let _ = fs::remove_dir_all(&dir);
    }
}
