use std::fs::{self, File};
use std::io::{self, BufReader, BufWriter, Write};
use std::path::{Path, PathBuf};
use std::thread::{self, JoinHandle};
use std::time::{Duration, SystemTime};

use crossbeam_channel::{Receiver, Sender};
use flate2::write::GzEncoder;
use flate2::Compression;
use zip::write::SimpleFileOptions;
use zip::{CompressionMethod, ZipWriter};

/// Supported post-rotation compression formats.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CompressionKind {
    None,
    Gzip,
    Zip,
    Zstd,
}

impl CompressionKind {
    pub fn parse(s: &str) -> Self {
        match s.trim().to_ascii_lowercase().as_str() {
            "gz" | "gzip" => Self::Gzip,
            "zip" => Self::Zip,
            "zst" | "zstd" => Self::Zstd,
            _ => Self::None,
        }
    }

    pub fn extension(self) -> Option<&'static str> {
        match self {
            Self::None => None,
            Self::Gzip => Some("gz"),
            Self::Zip => Some("zip"),
            Self::Zstd => Some("zst"),
        }
    }
}

/// Post-rotation background task (compression + retention cleanup).
pub struct PostRotateJob {
    pub rotated_path: PathBuf,
    pub active_path: PathBuf,
    pub compression: CompressionKind,
    pub max_backups: usize,
    pub retention_days: u64,
}

pub enum MaintMsg {
    PostRotate(PostRotateJob),
    Flush(Sender<()>),
    Shutdown,
}

/// Dedicated background worker for async compression & backup retention pruning.
///
/// Keeps heavy gzip/zip/zstd CPU & disk work completely off the single-writer hot path.
pub struct MaintenanceWorker {
    tx: Sender<MaintMsg>,
    handle: Option<JoinHandle<()>>,
}

impl MaintenanceWorker {
    pub fn spawn() -> io::Result<Self> {
        let (tx, rx) = crossbeam_channel::bounded::<MaintMsg>(256);
        let handle = thread::Builder::new()
            .name("fast-logd-compress".to_string())
            .spawn(move || run_maintenance(rx))?;
        Ok(Self {
            tx,
            handle: Some(handle),
        })
    }

    pub fn sender(&self) -> Sender<MaintMsg> {
        self.tx.clone()
    }

    /// Wait for all currently queued compression & retention jobs to finish.
    pub fn flush(&self) {
        let (ack_tx, ack_rx) = crossbeam_channel::bounded(1);
        if self.tx.send(MaintMsg::Flush(ack_tx)).is_ok() {
            let _ = ack_rx.recv_timeout(Duration::from_secs(30));
        }
    }

    pub fn shutdown(&mut self) {
        let _ = self.tx.send(MaintMsg::Shutdown);
        if let Some(h) = self.handle.take() {
            let _ = h.join();
        }
    }
}

fn run_maintenance(rx: Receiver<MaintMsg>) {
    while let Ok(msg) = rx.recv() {
        match msg {
            MaintMsg::PostRotate(job) => {
                if job.compression != CompressionKind::None {
                    if let Err(err) = compress_file(&job.rotated_path, job.compression) {
                        eprintln!(
                            "[fast-logd] compression error ({}): {err}",
                            job.rotated_path.display()
                        );
                    }
                }
                if let Err(err) =
                    prune_backups(&job.active_path, job.max_backups, job.retention_days)
                {
                    eprintln!(
                        "[fast-logd] retention cleanup error ({}): {err}",
                        job.active_path.display()
                    );
                }
            }
            MaintMsg::Flush(ack) => {
                let _ = ack.send(());
            }
            MaintMsg::Shutdown => break,
        }
    }
}

/// Compress `src` atomically into `<src>.<ext>` (via `.tmp` + rename) and remove `src`.
pub fn compress_file(src: &Path, kind: CompressionKind) -> io::Result<PathBuf> {
    let Some(ext) = kind.extension() else {
        return Ok(src.to_path_buf());
    };
    let mut dst_os = src.as_os_str().to_os_string();
    dst_os.push(".");
    dst_os.push(ext);
    let dst = PathBuf::from(dst_os);

    let mut tmp_os = dst.as_os_str().to_os_string();
    tmp_os.push(".tmp");
    let tmp = PathBuf::from(tmp_os);

    let res = match kind {
        CompressionKind::Gzip => compress_gzip(src, &tmp),
        CompressionKind::Zip => compress_zip(src, &tmp),
        CompressionKind::Zstd => compress_zstd(src, &tmp),
        CompressionKind::None => Ok(()),
    };

    if let Err(err) = res {
        let _ = fs::remove_file(&tmp);
        return Err(err);
    }

    if dst.exists() {
        let _ = fs::remove_file(&dst);
    }
    fs::rename(&tmp, &dst)?;
    fs::remove_file(src)?;
    Ok(dst)
}

fn compress_gzip(src: &Path, dst: &Path) -> io::Result<()> {
    let mut input = BufReader::new(File::open(src)?);
    let output = BufWriter::new(File::create(dst)?);
    let mut encoder = GzEncoder::new(output, Compression::default());
    io::copy(&mut input, &mut encoder)?;
    let mut inner = encoder.finish()?;
    inner.flush()?;
    Ok(())
}

fn compress_zip(src: &Path, dst: &Path) -> io::Result<()> {
    let mut input = BufReader::new(File::open(src)?);
    let output = BufWriter::new(File::create(dst)?);
    let mut zip = ZipWriter::new(output);
    let entry_name = src
        .file_name()
        .and_then(|n| n.to_str())
        .unwrap_or("app.log");
    let opts = SimpleFileOptions::default().compression_method(CompressionMethod::Deflated);
    zip.start_file(entry_name, opts).map_err(io::Error::other)?;
    io::copy(&mut input, &mut zip)?;
    let mut inner = zip.finish().map_err(io::Error::other)?;
    inner.flush()?;
    Ok(())
}

fn compress_zstd(src: &Path, dst: &Path) -> io::Result<()> {
    let mut input = BufReader::new(File::open(src)?);
    let mut output = BufWriter::new(File::create(dst)?);
    zstd::stream::copy_encode(&mut input, &mut output, 3)?;
    output.flush()?;
    Ok(())
}

/// Remove rotated backups for `active_path` that exceed `retention_days` or `max_backups`.
///
/// Matches both date-named backups (`app.2026-12-18*.log[.gz|.zip|.zst]`) and
/// numbered backups (`app.log.1[.gz|.zip|.zst]`), never touching `active_path`.
pub fn prune_backups(
    active_path: &Path,
    max_backups: usize,
    retention_days: u64,
) -> io::Result<()> {
    if max_backups == 0 && retention_days == 0 {
        return Ok(());
    }
    let Some(parent) = active_path.parent() else {
        return Ok(());
    };
    let dir = if parent.as_os_str().is_empty() {
        Path::new(".")
    } else {
        parent
    };
    let Some(active_name) = active_path.file_name().and_then(|n| n.to_str()) else {
        return Ok(());
    };
    let stem = active_path
        .file_stem()
        .and_then(|s| s.to_str())
        .unwrap_or(active_name);
    let ext = active_path.extension().and_then(|e| e.to_str());

    let now = SystemTime::now();
    let max_age = Duration::from_secs(retention_days.saturating_mul(86_400));

    let mut candidates: Vec<(SystemTime, String, PathBuf)> = Vec::new();
    for entry in fs::read_dir(dir)? {
        let entry = entry?;
        let path = entry.path();
        if !path.is_file() {
            continue;
        }
        let Some(fname) = path.file_name().and_then(|n| n.to_str()) else {
            continue;
        };
        if fname == active_name || fname.ends_with(".tmp") {
            continue;
        }
        if !is_backup_for(fname, active_name, stem, ext) {
            continue;
        }

        let mtime = entry
            .metadata()
            .and_then(|m| m.modified())
            .unwrap_or(SystemTime::UNIX_EPOCH);

        if retention_days > 0 {
            if let Ok(age) = now.duration_since(mtime) {
                if age > max_age {
                    let _ = fs::remove_file(&path);
                    continue;
                }
            }
        }
        candidates.push((mtime, fname.to_string(), path));
    }

    if max_backups > 0 && candidates.len() > max_backups {
        // Sort newest-first by `(mtime, filename)` so older backups are pruned first.
        candidates.sort_by(|a, b| b.0.cmp(&a.0).then_with(|| b.1.cmp(&a.1)));
        for (_, _, old_path) in candidates.into_iter().skip(max_backups) {
            let _ = fs::remove_file(old_path);
        }
    }

    Ok(())
}

/// Match rotated backup filenames belonging strictly to `active_name` (`app.log`),
/// without accidentally matching sibling sinks like `app_error.log`.
fn is_backup_for(candidate: &str, active_name: &str, stem: &str, ext: Option<&str>) -> bool {
    let base = candidate
        .strip_suffix(".gz")
        .or_else(|| candidate.strip_suffix(".zip"))
        .or_else(|| candidate.strip_suffix(".zst"))
        .unwrap_or(candidate);

    // 1. Numbered backup: `app.log.<digits>`
    if let Some(rest) = base.strip_prefix(active_name) {
        if let Some(num) = rest.strip_prefix('.') {
            if !num.is_empty() && num.chars().all(|c| c.is_ascii_digit()) {
                return true;
            }
        }
    }

    // 2. Date-named backup: `app.2026-12-18...log`
    if let Some(rest) = base.strip_prefix(stem) {
        if let Some(after_dot) = rest.strip_prefix('.') {
            let body = match ext {
                Some(e) => match after_dot.strip_suffix(&format!(".{e}")) {
                    Some(b) => b,
                    None => return false,
                },
                None => after_dot,
            };
            if body.len() >= 10
                && body.as_bytes()[0..4].iter().all(|b| b.is_ascii_digit())
                && body.as_bytes()[4] == b'-'
            {
                return true;
            }
        }
    }

    false
}

#[cfg(test)]
mod tests {
    use super::*;
    use flate2::read::GzDecoder;
    use std::io::Read;

    #[test]
    fn compresses_gzip_zip_and_zstd_cleanly() {
        let dir = std::env::temp_dir().join(format!("fast_logd_comp_test_{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();
        let payload = "hello compressed fast-logd line\n".repeat(100);

        // Gzip
        let gz_src = dir.join("app.2026-12-18.log");
        fs::write(&gz_src, &payload).unwrap();
        let gz_dst = compress_file(&gz_src, CompressionKind::Gzip).unwrap();
        assert!(!gz_src.exists() && gz_dst.exists());
        let mut gz_out = String::new();
        GzDecoder::new(File::open(&gz_dst).unwrap())
            .read_to_string(&mut gz_out)
            .unwrap();
        assert_eq!(gz_out, payload);

        // Zip
        let zip_src = dir.join("app.2026-12-19.log");
        fs::write(&zip_src, &payload).unwrap();
        let zip_dst = compress_file(&zip_src, CompressionKind::Zip).unwrap();
        assert!(!zip_src.exists() && zip_dst.exists());
        let mut archive = zip::ZipArchive::new(File::open(&zip_dst).unwrap()).unwrap();
        let mut zip_out = String::new();
        archive
            .by_index(0)
            .unwrap()
            .read_to_string(&mut zip_out)
            .unwrap();
        assert_eq!(zip_out, payload);

        // Zstd
        let zst_src = dir.join("app.2026-12-20.log");
        fs::write(&zst_src, &payload).unwrap();
        let zst_dst = compress_file(&zst_src, CompressionKind::Zstd).unwrap();
        assert!(!zst_src.exists() && zst_dst.exists());
        let zst_out = zstd::stream::decode_all(File::open(&zst_dst).unwrap()).unwrap();
        assert_eq!(String::from_utf8(zst_out).unwrap(), payload);

        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn backup_matcher_does_not_touch_sibling_sinks() {
        assert!(is_backup_for(
            "app.2026-12-18.log.gz",
            "app.log",
            "app",
            Some("log")
        ));
        assert!(is_backup_for(
            "app.2026-12-18_231500.1.log.zst",
            "app.log",
            "app",
            Some("log")
        ));
        assert!(is_backup_for(
            "app.log.3.zip",
            "app.log",
            "app",
            Some("log")
        ));
        assert!(!is_backup_for(
            "app_error.log",
            "app.log",
            "app",
            Some("log")
        ));
        assert!(!is_backup_for(
            "app_error.2026-12-18.log.gz",
            "app.log",
            "app",
            Some("log")
        ));
        assert!(!is_backup_for(
            "app.custom.log",
            "app.log",
            "app",
            Some("log")
        ));
    }

    #[test]
    fn compression_kind_parse_and_none_noop() {
        assert_eq!(CompressionKind::parse("GZ"), CompressionKind::Gzip);
        assert_eq!(CompressionKind::parse(" gzip "), CompressionKind::Gzip);
        assert_eq!(CompressionKind::parse("zip"), CompressionKind::Zip);
        assert_eq!(CompressionKind::parse("ZST"), CompressionKind::Zstd);
        assert_eq!(CompressionKind::parse("zstd"), CompressionKind::Zstd);
        assert_eq!(CompressionKind::parse(""), CompressionKind::None);
        assert_eq!(CompressionKind::parse("unknown"), CompressionKind::None);

        assert_eq!(CompressionKind::None.extension(), None);
        assert_eq!(CompressionKind::Gzip.extension(), Some("gz"));
        assert_eq!(CompressionKind::Zip.extension(), Some("zip"));
        assert_eq!(CompressionKind::Zstd.extension(), Some("zst"));

        let dir = std::env::temp_dir().join(format!("fast_logd_none_test_{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();
        let src = dir.join("raw.log");
        fs::write(&src, "plain").unwrap();
        let out = compress_file(&src, CompressionKind::None).unwrap();
        assert_eq!(out, src);
        assert!(src.exists());
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn prune_backups_keeps_newest_and_never_touches_active_tmp_or_sibling() {
        let dir = std::env::temp_dir().join(format!("fast_logd_prune_test_{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();

        let active = dir.join("app.log");
        let tmp = dir.join("app.2026-12-18.log.gz.tmp");
        let sibling = dir.join("app_error.2026-12-18.log.gz");
        fs::write(&active, "active").unwrap();
        fs::write(&tmp, "in-progress").unwrap();
        fs::write(&sibling, "sibling").unwrap();

        for name in [
            "app.2026-12-15.log.gz",
            "app.2026-12-16.log.gz",
            "app.2026-12-17.log.gz",
            "app.2026-12-18.log.gz",
        ] {
            fs::write(dir.join(name), name).unwrap();
        }

        prune_backups(&active, 2, 0).unwrap();

        assert!(active.exists());
        assert!(tmp.exists());
        assert!(sibling.exists());
        let remaining: Vec<String> = fs::read_dir(&dir)
            .unwrap()
            .filter_map(|e| e.ok())
            .filter_map(|e| e.file_name().into_string().ok())
            .filter(|n| n.starts_with("app.2026-") && n.ends_with(".gz"))
            .collect();
        assert_eq!(remaining.len(), 2);

        let _ = fs::remove_dir_all(&dir);
    }
}
