use std::collections::HashMap;
use std::io;
use std::path::{Component, Path, PathBuf};
use std::sync::atomic::Ordering;
use std::sync::{Arc, Mutex};
use std::thread::JoinHandle;
use std::time::Duration;

use crossbeam_channel::Sender;
use fast_logd_protocol::RegisterSinkSpec;

use crate::compress::{CompressionKind, MaintenanceWorker};
use crate::writer::{
    parse_rotate_time, spawn_writer, BackupNaming, WriterConfig, WriterMsg, WriterStats,
};

/// Aggregated statistics returned when shutting down `SinkManager`.
#[derive(Debug, Default, Clone, Copy)]
pub struct ManagerStats {
    pub sink_count: usize,
    pub total_batches: u64,
    pub total_bytes: u64,
    pub rotations: u64,
    pub write_errors: u64,
}

struct SinkRecord {
    tx: Sender<WriterMsg>,
    handle: Option<JoinHandle<()>>,
    stats: Arc<WriterStats>,
}

/// Manages one exclusive single-writer thread per unique log file path, plus one
/// shared async compression/retention maintenance worker and optional `--allowed-dir` guard.
pub struct SinkManager {
    default_tx: Sender<WriterMsg>,
    flush_bytes: usize,
    flush_interval: Duration,
    queue_capacity: usize,
    allowed_dirs: Vec<String>,
    maint: Mutex<MaintenanceWorker>,
    sinks: Mutex<HashMap<String, SinkRecord>>,
}

impl SinkManager {
    pub fn new(
        default_config: WriterConfig,
        queue_capacity: usize,
        allowed_dirs: Vec<PathBuf>,
    ) -> io::Result<Self> {
        let flush_bytes = default_config.flush_bytes;
        let flush_interval = default_config.flush_interval;
        let cap = queue_capacity.max(64);
        let key = normalize_path_key(&default_config.path);
        let normalized_allowed: Vec<String> = allowed_dirs
            .iter()
            .map(|d| {
                let mut k = normalize_path_key(d);
                if !k.ends_with('/') {
                    k.push('/');
                }
                k
            })
            .collect();

        let maint = MaintenanceWorker::spawn()?;
        let maint_tx = maint.sender();

        let (tx, rx) = crossbeam_channel::bounded::<WriterMsg>(cap);
        let stats = Arc::new(WriterStats::default());
        let handle = spawn_writer(default_config, rx, Some(maint_tx), Arc::clone(&stats))?;

        let mut sinks = HashMap::new();
        sinks.insert(
            key,
            SinkRecord {
                tx: tx.clone(),
                handle: Some(handle),
                stats,
            },
        );

        Ok(Self {
            default_tx: tx,
            flush_bytes,
            flush_interval,
            queue_capacity: cap,
            allowed_dirs: normalized_allowed,
            maint: Mutex::new(maint),
            sinks: Mutex::new(sinks),
        })
    }

    pub fn default_sender(&self) -> Sender<WriterMsg> {
        self.default_tx.clone()
    }

    /// Look up or lazily spawn the exclusive writer for `spec.path`, enforcing `--allowed-dir` if set.
    pub fn get_or_create_sink(&self, spec: &RegisterSinkSpec) -> io::Result<Sender<WriterMsg>> {
        let path = PathBuf::from(&spec.path);
        let key = normalize_path_key(&path);

        if !self.allowed_dirs.is_empty()
            && !self.allowed_dirs.iter().any(|dir| key.starts_with(dir))
        {
            return Err(io::Error::new(
                io::ErrorKind::PermissionDenied,
                format!(
                    "sink path '{}' is outside configured --allowed-dir whitelist",
                    path.display()
                ),
            ));
        }

        let mut guard = self
            .sinks
            .lock()
            .map_err(|_| io::Error::other("sink manager mutex poisoned"))?;

        if let Some(existing) = guard.get(&key) {
            return Ok(existing.tx.clone());
        }

        let maint_tx = self
            .maint
            .lock()
            .map_err(|_| io::Error::other("maint mutex poisoned"))?
            .sender();

        let (tx, rx) = crossbeam_channel::bounded::<WriterMsg>(self.queue_capacity);
        let stats = Arc::new(WriterStats::default());
        let compression = CompressionKind::parse(&spec.compression);
        let backup_naming = BackupNaming::parse(&spec.backup_naming);
        let rotate_at = parse_rotate_time(spec.rotate_at.as_deref());

        let config = WriterConfig {
            path: path.clone(),
            max_file_size: spec.max_file_size,
            rotate_daily: spec.rotate_daily || rotate_at.is_some(),
            rotate_at,
            max_backups: spec.max_backups,
            retention_days: spec.retention_days,
            backup_naming,
            compression,
            flush_bytes: self.flush_bytes,
            flush_interval: self.flush_interval,
        };
        let handle = spawn_writer(config, rx, Some(maint_tx), Arc::clone(&stats))?;
        eprintln!(
            "[fast-logd] registered sink path={} (max_size={}B, daily={}, naming={:?}, comp={:?}, backups={}, days={})",
            path.display(),
            spec.max_file_size,
            spec.rotate_daily || rotate_at.is_some(),
            backup_naming,
            compression,
            spec.max_backups,
            spec.retention_days,
        );

        guard.insert(
            key,
            SinkRecord {
                tx: tx.clone(),
                handle: Some(handle),
                stats,
            },
        );
        Ok(tx)
    }

    /// Wait for any in-flight compression/retention jobs to complete.
    pub fn flush_maintenance(&self) {
        if let Ok(maint) = self.maint.lock() {
            maint.flush();
        }
    }

    /// Gracefully flush & join every writer thread, then finish all pending compression jobs.
    pub fn shutdown_all(&self) -> ManagerStats {
        let mut out = ManagerStats::default();
        if let Ok(mut guard) = self.sinks.lock() {
            out.sink_count = guard.len();
            for record in guard.values() {
                let _ = record.tx.send(WriterMsg::Shutdown);
            }
            for record in guard.values_mut() {
                if let Some(handle) = record.handle.take() {
                    let _ = handle.join();
                }
                out.total_batches += record.stats.total_batches.load(Ordering::Relaxed);
                out.total_bytes += record.stats.total_bytes.load(Ordering::Relaxed);
                out.rotations += record.stats.rotations.load(Ordering::Relaxed);
                out.write_errors += record.stats.write_errors.load(Ordering::Relaxed);
            }
        }
        if let Ok(mut maint) = self.maint.lock() {
            maint.shutdown();
        }
        out
    }
}

/// Normalize a path into a canonical deduplication key without requiring the file to exist yet.
fn normalize_path_key(path: &Path) -> String {
    let abs = if path.is_absolute() {
        path.to_path_buf()
    } else {
        std::env::current_dir()
            .unwrap_or_else(|_| PathBuf::from("."))
            .join(path)
    };

    let mut normalized = PathBuf::new();
    for comp in abs.components() {
        match comp {
            Component::CurDir => {}
            Component::ParentDir => {
                normalized.pop();
            }
            other => normalized.push(other.as_os_str()),
        }
    }

    let s = normalized.to_string_lossy().replace('\\', "/");
    #[cfg(windows)]
    {
        s.to_ascii_lowercase()
    }
    #[cfg(not(windows))]
    {
        s
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn allowed_dir_blocks_path_traversal() {
        let dir = std::env::temp_dir().join(format!("fast_logd_allow_test_{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();

        let mgr = SinkManager::new(
            WriterConfig {
                path: dir.join("default.log"),
                ..WriterConfig::default()
            },
            64,
            vec![dir.clone()],
        )
        .unwrap();

        let ok_spec = RegisterSinkSpec {
            sink_id: 1,
            path: dir.join("sub/app.log").to_string_lossy().to_string(),
            max_file_size: 0,
            rotate_daily: false,
            rotate_at: None,
            max_backups: 3,
            retention_days: 0,
            backup_naming: "date".to_string(),
            compression: String::new(),
        };
        assert!(mgr.get_or_create_sink(&ok_spec).is_ok());

        let evil_spec = RegisterSinkSpec {
            path: dir.join("../escaped.log").to_string_lossy().to_string(),
            ..ok_spec
        };
        let err = mgr.get_or_create_sink(&evil_spec).unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::PermissionDenied);

        mgr.shutdown_all();
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn deduplicates_equivalent_paths_and_supports_multiple_allowed_dirs() {
        let base =
            std::env::temp_dir().join(format!("fast_logd_dedup_test_{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&base);
        let dir_a = base.join("a");
        let dir_b = base.join("b");
        let dir_c = base.join("c");
        std::fs::create_dir_all(&dir_a).unwrap();
        std::fs::create_dir_all(&dir_b).unwrap();
        std::fs::create_dir_all(&dir_c).unwrap();

        let mgr = SinkManager::new(
            WriterConfig {
                path: dir_a.join("default.log"),
                ..WriterConfig::default()
            },
            64,
            vec![dir_a.clone(), dir_b.clone()],
        )
        .unwrap();

        let base_spec = RegisterSinkSpec {
            sink_id: 1,
            path: dir_a.join("shared.log").to_string_lossy().to_string(),
            max_file_size: 0,
            rotate_daily: false,
            rotate_at: None,
            max_backups: 3,
            retention_days: 0,
            backup_naming: "date".to_string(),
            compression: String::new(),
        };
        assert!(mgr.get_or_create_sink(&base_spec).is_ok());

        // Same file via `nested/../shared.log` must reuse the exact same writer.
        let alias_spec = RegisterSinkSpec {
            sink_id: 2,
            path: dir_a
                .join("nested/../shared.log")
                .to_string_lossy()
                .to_string(),
            ..base_spec.clone()
        };
        assert!(mgr.get_or_create_sink(&alias_spec).is_ok());

        // Second allowed dir succeeds; third unlisted dir is rejected.
        let dir_b_spec = RegisterSinkSpec {
            sink_id: 3,
            path: dir_b.join("other.log").to_string_lossy().to_string(),
            ..base_spec.clone()
        };
        assert!(mgr.get_or_create_sink(&dir_b_spec).is_ok());

        let dir_c_spec = RegisterSinkSpec {
            sink_id: 4,
            path: dir_c.join("denied.log").to_string_lossy().to_string(),
            ..base_spec
        };
        assert_eq!(
            mgr.get_or_create_sink(&dir_c_spec).unwrap_err().kind(),
            io::ErrorKind::PermissionDenied
        );

        let stats = mgr.shutdown_all();
        // default.log + shared.log (deduplicated!) + other.log = 3 sinks
        assert_eq!(stats.sink_count, 3);
        let _ = std::fs::remove_dir_all(&base);
    }
}
