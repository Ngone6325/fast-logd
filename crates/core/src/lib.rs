//! Pure-Rust core client for `fast-logd` (zero `pyo3` / Python dependency).
//!
//! Provides the background batch sender (`AsyncBatchSender`), per-sink level/prefix router,
//! Loguru-compatible template compiler, JSON/form/URL sensitive-data redactor, and fast
//! process-unique trace ID generator.

pub mod redact;
pub mod router;
pub mod sender;
pub mod template;

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::OnceLock;
use std::time::{SystemTime, UNIX_EPOCH};

pub use fast_logd_protocol::{Endpoint, RegisterSinkSpec, DEFAULT_ADDR, DEFAULT_SINK_ID};
pub use redact::{redact_json_bytes, redact_url_str};
pub use router::{parse_level_name, FilterIndex, FormatStyle, SinkRule, SinkTarget};
pub use sender::{
    now_millis, AsyncBatchSender, ClientMsg, ClientStats, EventLog, FieldValue, RecordLog,
    SenderConfig, StructuredLog,
};
pub use template::{CompiledTemplate, RenderContext};

static TRACE_PREFIX: OnceLock<String> = OnceLock::new();
static TRACE_SEQ: AtomicU64 = AtomicU64::new(1);

/// Generate a 32-char unique hex trace ID using a process-unique prefix + atomic counter.
#[inline]
pub fn next_trace_id() -> String {
    let prefix = TRACE_PREFIX.get_or_init(|| {
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| d.as_nanos() as u64)
            .unwrap_or(0);
        let pid = std::process::id();
        format!("{pid:08x}{:08x}", (nanos ^ (nanos >> 32)) as u32)
    });
    let seq = TRACE_SEQ.fetch_add(1, Ordering::Relaxed);
    format!("{prefix}{seq:016x}")
}
