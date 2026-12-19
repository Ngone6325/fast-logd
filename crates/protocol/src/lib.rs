use std::io::{self, Read, Write};

use serde::{Deserialize, Serialize};

/// Default loopback TCP address for the local log aggregation daemon.
pub const DEFAULT_ADDR: &str = "127.0.0.1:19527";

/// Wire header size: 1-byte frame type + 4-byte big-endian payload length.
pub const HEADER_LEN: usize = 5;

/// Default sink ID (`0`) routes to the daemon's CLI `--output` file.
pub const DEFAULT_SINK_ID: u16 = 0;

/// Maximum allowed single frame payload size (16 MiB) to guard against malformed streams.
pub const MAX_FRAME_LEN: usize = 16 * 1024 * 1024;

/// Payload format: `[sink_id: u16 BE][newline-terminated UTF-8 log lines]`.
pub const FRAME_BATCH: u8 = 0x01;

/// Zero-length control frame requesting the daemon to flush all prior batches to disk.
pub const FRAME_SYNC_REQ: u8 = 0x02;

/// Zero-length control frame acknowledging that all prior batches have been flushed.
pub const FRAME_SYNC_ACK: u8 = 0x03;

/// JSON payload registering a connection-local `sink_id` to an exclusive target file path & rotation policy.
pub const FRAME_REGISTER_SINK: u8 = 0x04;

/// Sink registration payload sent by a worker when connecting/reconnecting to `fast-logd`.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct RegisterSinkSpec {
    /// Connection-local sink identifier (`1..=65535`; `0` is reserved for daemon default output).
    pub sink_id: u16,
    /// Target log file path (deduplicated inside `fast-logd` so all workers share one exclusive writer).
    pub path: String,
    /// Rotate when file size exceeds this byte limit (`0` disables size rotation).
    #[serde(default)]
    pub max_file_size: u64,
    /// Rotate automatically when the local calendar date or scheduled HH:MM time rolls over.
    #[serde(default)]
    pub rotate_daily: bool,
    /// Optional local time-of-day rotation schedule (`"HH:MM"`, e.g. `"00:00"` or `"12:00"`).
    #[serde(default)]
    pub rotate_at: Option<String>,
    /// Maximum number of rotated backup files to retain (`0` disables count limit unless `retention_days == 0`).
    #[serde(default = "default_max_backups")]
    pub max_backups: usize,
    /// Maximum age of rotated backup files in days (`0` disables age-based pruning).
    #[serde(default)]
    pub retention_days: u64,
    /// Backup filename convention: `"date"` (e.g. `app.2026-12-18.log`) or `"number"` (`app.log.1`).
    #[serde(default = "default_backup_naming")]
    pub backup_naming: String,
    /// Post-rotation async compression format: `""` / `"none"`, `"gz"` / `"gzip"`, `"zip"`, `"zst"` / `"zstd"`.
    #[serde(default)]
    pub compression: String,
}

fn default_max_backups() -> usize {
    7
}

fn default_backup_naming() -> String {
    "date".to_string()
}

/// Encode a 5-byte frame header `[frame_type: u8][payload_len: u32 BE]`.
#[inline]
pub fn encode_header(frame_type: u8, payload_len: usize) -> io::Result<[u8; HEADER_LEN]> {
    if payload_len > MAX_FRAME_LEN {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            format!("frame payload too large: {payload_len} > {MAX_FRAME_LEN}"),
        ));
    }
    let len_bytes = (payload_len as u32).to_be_bytes();
    Ok([
        frame_type,
        len_bytes[0],
        len_bytes[1],
        len_bytes[2],
        len_bytes[3],
    ])
}

/// Decode a 5-byte frame header into `(frame_type, payload_len)`.
#[inline]
pub fn decode_header(header: [u8; HEADER_LEN]) -> io::Result<(u8, usize)> {
    let frame_type = header[0];
    match frame_type {
        FRAME_BATCH | FRAME_SYNC_REQ | FRAME_SYNC_ACK | FRAME_REGISTER_SINK => {}
        other => {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!("unknown frame type: 0x{other:02x}"),
            ));
        }
    }

    let payload_len = u32::from_be_bytes([header[1], header[2], header[3], header[4]]) as usize;
    if payload_len > MAX_FRAME_LEN {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!("frame payload exceeds limit: {payload_len} > {MAX_FRAME_LEN}"),
        ));
    }
    if matches!(frame_type, FRAME_SYNC_REQ | FRAME_SYNC_ACK) && payload_len != 0 {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!("control frame 0x{frame_type:02x} must have empty payload, got {payload_len}"),
        ));
    }
    if frame_type == FRAME_BATCH && payload_len < 2 {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!("batch frame must carry at least 2-byte sink_id, got {payload_len}"),
        ));
    }

    Ok((frame_type, payload_len))
}

/// Write a framed `FRAME_BATCH` targeted at `sink_id` without copying the payload buffer.
pub fn write_batch_frame<W: Write>(
    writer: &mut W,
    sink_id: u16,
    batch_bytes: &[u8],
) -> io::Result<()> {
    let total_len = 2usize
        .checked_add(batch_bytes.len())
        .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "batch size overflow"))?;
    let header = encode_header(FRAME_BATCH, total_len)?;
    writer.write_all(&header)?;
    writer.write_all(&sink_id.to_be_bytes())?;
    if !batch_bytes.is_empty() {
        writer.write_all(batch_bytes)?;
    }
    Ok(())
}

/// Write a `FRAME_REGISTER_SINK` JSON frame synchronously.
pub fn write_register_sink_frame<W: Write>(
    writer: &mut W,
    spec: &RegisterSinkSpec,
) -> io::Result<()> {
    let payload =
        serde_json::to_vec(spec).map_err(|e| io::Error::new(io::ErrorKind::InvalidInput, e))?;
    write_frame(writer, FRAME_REGISTER_SINK, &payload)
}

/// Write a generic framed message synchronously.
pub fn write_frame<W: Write>(writer: &mut W, frame_type: u8, payload: &[u8]) -> io::Result<()> {
    let header = encode_header(frame_type, payload.len())?;
    writer.write_all(&header)?;
    if !payload.is_empty() {
        writer.write_all(payload)?;
    }
    Ok(())
}

/// Read a complete framed message synchronously.
/// Returns `Ok(None)` on clean EOF at a frame boundary.
pub fn read_frame<R: Read>(reader: &mut R) -> io::Result<Option<(u8, Vec<u8>)>> {
    let mut header = [0u8; HEADER_LEN];
    let mut read_so_far = 0;
    while read_so_far < HEADER_LEN {
        match reader.read(&mut header[read_so_far..]) {
            Ok(0) => {
                if read_so_far == 0 {
                    return Ok(None);
                }
                return Err(io::Error::new(
                    io::ErrorKind::UnexpectedEof,
                    "connection closed mid-header",
                ));
            }
            Ok(n) => read_so_far += n,
            Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
            Err(e) => return Err(e),
        }
    }

    let (frame_type, payload_len) = decode_header(header)?;
    let mut payload = vec![0u8; payload_len];
    if payload_len > 0 {
        reader.read_exact(&mut payload)?;
    }
    Ok(Some((frame_type, payload)))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Cursor;

    #[test]
    fn roundtrip_register_batch_and_sync_frames() {
        let mut buf = Vec::new();
        let spec = RegisterSinkSpec {
            sink_id: 2,
            path: "logs/error.log".to_string(),
            max_file_size: 1024 * 1024,
            rotate_daily: true,
            rotate_at: Some("00:00".to_string()),
            max_backups: 7,
            retention_days: 14,
            backup_naming: "date".to_string(),
            compression: "gz".to_string(),
        };
        let batch = b"{\"msg\":\"hello\"}\n{\"msg\":\"world\"}\n";

        write_register_sink_frame(&mut buf, &spec).unwrap();
        write_batch_frame(&mut buf, 2, batch).unwrap();
        write_frame(&mut buf, FRAME_SYNC_REQ, &[]).unwrap();
        write_frame(&mut buf, FRAME_SYNC_ACK, &[]).unwrap();

        let mut cursor = Cursor::new(buf);

        let (t0, p0) = read_frame(&mut cursor).unwrap().unwrap();
        assert_eq!(t0, FRAME_REGISTER_SINK);
        let decoded_spec: RegisterSinkSpec = serde_json::from_slice(&p0).unwrap();
        assert_eq!(decoded_spec, spec);

        let (t1, p1) = read_frame(&mut cursor).unwrap().unwrap();
        assert_eq!(t1, FRAME_BATCH);
        let sink_id = u16::from_be_bytes([p1[0], p1[1]]);
        assert_eq!(sink_id, 2);
        assert_eq!(&p1[2..], batch);

        let (t2, p2) = read_frame(&mut cursor).unwrap().unwrap();
        assert_eq!(t2, FRAME_SYNC_REQ);
        assert!(p2.is_empty());

        let (t3, p3) = read_frame(&mut cursor).unwrap().unwrap();
        assert_eq!(t3, FRAME_SYNC_ACK);
        assert!(p3.is_empty());

        assert!(read_frame(&mut cursor).unwrap().is_none());
    }

    #[test]
    fn rejects_invalid_and_short_frames() {
        assert_eq!(
            decode_header([0xFF, 0, 0, 0, 0]).unwrap_err().kind(),
            io::ErrorKind::InvalidData
        );
        assert_eq!(
            decode_header([FRAME_BATCH, 0, 0, 0, 1]).unwrap_err().kind(),
            io::ErrorKind::InvalidData
        );
        // Control frames must have zero-length payloads.
        assert_eq!(
            decode_header([FRAME_SYNC_REQ, 0, 0, 0, 1])
                .unwrap_err()
                .kind(),
            io::ErrorKind::InvalidData
        );
        assert_eq!(
            decode_header([FRAME_SYNC_ACK, 0, 0, 0, 4])
                .unwrap_err()
                .kind(),
            io::ErrorKind::InvalidData
        );
        // Oversized frame header is rejected.
        let too_big = ((MAX_FRAME_LEN + 1) as u32).to_be_bytes();
        assert_eq!(
            decode_header([FRAME_BATCH, too_big[0], too_big[1], too_big[2], too_big[3]])
                .unwrap_err()
                .kind(),
            io::ErrorKind::InvalidData
        );
        assert_eq!(
            encode_header(FRAME_BATCH, MAX_FRAME_LEN + 1)
                .unwrap_err()
                .kind(),
            io::ErrorKind::InvalidInput
        );
    }

    #[test]
    fn read_frame_detects_truncated_header_and_payload() {
        let mut mid_header = Cursor::new(vec![FRAME_BATCH, 0x00, 0x00]);
        assert_eq!(
            read_frame(&mut mid_header).unwrap_err().kind(),
            io::ErrorKind::UnexpectedEof
        );

        let mut mid_payload = Cursor::new(vec![FRAME_BATCH, 0, 0, 0, 10, 0, 1, b'h', b'i']);
        assert_eq!(
            read_frame(&mut mid_payload).unwrap_err().kind(),
            io::ErrorKind::UnexpectedEof
        );
    }

    #[test]
    fn register_sink_spec_defaults_and_empty_batch() {
        let spec: RegisterSinkSpec =
            serde_json::from_str(r#"{"sink_id":3,"path":"logs/a.log"}"#).unwrap();
        assert_eq!(spec.sink_id, 3);
        assert_eq!(spec.path, "logs/a.log");
        assert_eq!(spec.max_file_size, 0);
        assert!(!spec.rotate_daily);
        assert!(spec.rotate_at.is_none());
        assert_eq!(spec.max_backups, 7);
        assert_eq!(spec.retention_days, 0);
        assert_eq!(spec.backup_naming, "date");
        assert_eq!(spec.compression, "");

        let mut buf = Vec::new();
        write_batch_frame(&mut buf, 5, &[]).unwrap();
        let mut cursor = Cursor::new(buf);
        let (ft, payload) = read_frame(&mut cursor).unwrap().unwrap();
        assert_eq!(ft, FRAME_BATCH);
        assert_eq!(payload, 5u16.to_be_bytes());
    }
}
