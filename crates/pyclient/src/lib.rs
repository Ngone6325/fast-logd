mod frame;

use std::borrow::Cow;
use std::sync::atomic::Ordering;
use std::sync::{Arc, OnceLock, RwLock};
use std::time::Duration;

use fast_logd_core::redact::{redact_json_bytes, redact_url_str};
use fast_logd_core::router::{parse_level_name, FormatStyle, SinkTarget};
use fast_logd_core::sender::{
    now_millis, AsyncBatchSender, EventLog, FieldValue, RecordLog, SenderConfig, StructuredLog,
};
use fast_logd_core::template::CompiledTemplate;
use fast_logd_protocol::{RegisterSinkSpec, DEFAULT_SINK_ID};
use pyo3::exceptions::{PyRuntimeError, PyValueError};
use pyo3::prelude::*;
use pyo3::types::{PyBool, PyBytes, PyDict, PyFloat, PyInt, PyList, PyString, PyTuple};

use crate::frame::{caller_lineno, format_logging_message, read_contextvar_str};

/// Skip `py.detach()` below this byte length so GIL release/reacquire does not exceed scan time.
const REDACT_DETACH_THRESHOLD: usize = 512;

static EMPTY_REDACT_KEYS: OnceLock<Arc<[String]>> = OnceLock::new();
static DEFAULT_REDACT_MASK: OnceLock<Arc<str>> = OnceLock::new();

#[inline]
fn empty_redact_keys() -> Arc<[String]> {
    Arc::clone(EMPTY_REDACT_KEYS.get_or_init(|| Arc::from([])))
}

#[inline]
fn intern_mask(mask: &str) -> Arc<str> {
    if mask == "******" {
        Arc::clone(DEFAULT_REDACT_MASK.get_or_init(|| Arc::from("******")))
    } else {
        Arc::from(mask)
    }
}

#[inline]
fn normalize_redact_keys(keys: Vec<String>) -> Arc<[String]> {
    let mut normalized: Vec<String> = keys
        .into_iter()
        .filter_map(|mut k| {
            if k.is_empty() {
                None
            } else {
                k.make_ascii_lowercase();
                Some(k)
            }
        })
        .collect();
    if normalized.is_empty() {
        empty_redact_keys()
    } else {
        normalized.shrink_to_fit();
        Arc::from(normalized)
    }
}

#[inline]
fn intern_logger(name: &str) -> Cow<'static, str> {
    match name {
        "app" => Cow::Borrowed("app"),
        "asgi.access" => Cow::Borrowed("asgi.access"),
        "http.client" => Cow::Borrowed("http.client"),
        "httpx" => Cow::Borrowed("httpx"),
        "requests" => Cow::Borrowed("requests"),
        "aiohttp" => Cow::Borrowed("aiohttp"),
        other => Cow::Owned(other.to_string()),
    }
}

#[inline]
fn intern_event_key(key: &str) -> Cow<'static, str> {
    match key {
        "headers" => Cow::Borrowed("headers"),
        "body" => Cow::Borrowed("body"),
        "request_headers" => Cow::Borrowed("request_headers"),
        "response_headers" => Cow::Borrowed("response_headers"),
        "request_body" => Cow::Borrowed("request_body"),
        "response_body" => Cow::Borrowed("response_body"),
        "metadata" => Cow::Borrowed("metadata"),
        "payload" => Cow::Borrowed("payload"),
        other => Cow::Owned(other.to_string()),
    }
}

/// Reusable, pre-lowercased sensitive-data redactor for zero-alloc repeated calls across threads.
#[pyclass(frozen)]
#[derive(Clone)]
pub struct Redactor {
    keys: Arc<[String]>,
    mask: Arc<str>,
}

#[pymethods]
impl Redactor {
    #[new]
    #[pyo3(signature = (keys, mask = "******"))]
    fn new(keys: Vec<String>, mask: &str) -> Self {
        Self {
            keys: normalize_redact_keys(keys),
            mask: intern_mask(mask),
        }
    }

    #[getter]
    fn keys(&self) -> Vec<String> {
        self.keys.to_vec()
    }

    #[getter]
    fn mask(&self) -> &str {
        &self.mask
    }

    /// Redact URL userinfo passwords and sensitive query parameters using cached keys.
    fn redact_url(&self, py: Python<'_>, url: &str) -> String {
        if self.keys.is_empty() || url.is_empty() {
            return url.to_string();
        }
        if url.len() < REDACT_DETACH_THRESHOLD {
            redact_url_str(url, &self.keys, &self.mask)
        } else {
            let url_owned = url.to_string();
            let keys = Arc::clone(&self.keys);
            let mask = Arc::clone(&self.mask);
            py.detach(|| redact_url_str(&url_owned, &keys, &mask))
        }
    }

    /// Redact sensitive keys inside a JSON or form payload using cached keys.
    fn redact_json(&self, py: Python<'_>, payload: &Bound<'_, PyAny>) -> PyResult<String> {
        let raw = extract_bytes(payload)?;
        if self.keys.is_empty() {
            return Ok(String::from_utf8_lossy(&raw).into_owned());
        }
        if raw.len() < REDACT_DETACH_THRESHOLD {
            Ok(redact_json_bytes(&raw, &self.keys, &self.mask))
        } else {
            let keys = Arc::clone(&self.keys);
            let mask = Arc::clone(&self.mask);
            Ok(py.detach(|| redact_json_bytes(&raw, &keys, &mask)))
        }
    }
}

#[inline]
fn intern_level(level: &str) -> Cow<'static, str> {
    match level {
        "TRACE" => Cow::Borrowed("TRACE"),
        "DEBUG" => Cow::Borrowed("DEBUG"),
        "INFO" => Cow::Borrowed("INFO"),
        "SUCCESS" => Cow::Borrowed("SUCCESS"),
        "WARNING" => Cow::Borrowed("WARNING"),
        "ERROR" => Cow::Borrowed("ERROR"),
        "CRITICAL" => Cow::Borrowed("CRITICAL"),
        other => Cow::Owned(other.to_string()),
    }
}

/// Generate a 32-char unique hex trace ID using a process-unique prefix + atomic counter.
#[pyfunction]
fn next_trace_id() -> String {
    fast_logd_core::next_trace_id()
}

/// Redact sensitive keys inside a JSON (or `k=v&...` form) payload using Rust (`serde_json`),
/// releasing the GIL for payloads at or above `REDACT_DETACH_THRESHOLD`.
#[pyfunction]
#[pyo3(signature = (payload, keys, mask = "******"))]
fn redact_json(
    py: Python<'_>,
    payload: &Bound<'_, PyAny>,
    keys: Vec<String>,
    mask: &str,
) -> PyResult<String> {
    let raw = extract_bytes(payload)?;
    let keys_lower = normalize_redact_keys(keys);
    if raw.len() < REDACT_DETACH_THRESHOLD {
        Ok(redact_json_bytes(&raw, &keys_lower, mask))
    } else {
        let mask_owned = mask.to_string();
        Ok(py.detach(|| redact_json_bytes(&raw, &keys_lower, &mask_owned)))
    }
}

/// Redact URL userinfo passwords and sensitive query parameters (`?api_key=...&token=...`) in Rust,
/// releasing the GIL for URLs at or above `REDACT_DETACH_THRESHOLD`.
#[pyfunction]
#[pyo3(signature = (url, keys, mask = "******"))]
fn redact_url(py: Python<'_>, url: &str, keys: Vec<String>, mask: &str) -> String {
    if url.is_empty() || keys.is_empty() {
        return url.to_string();
    }
    let keys_lower = normalize_redact_keys(keys);
    if url.len() < REDACT_DETACH_THRESHOLD {
        redact_url_str(url, &keys_lower, mask)
    } else {
        let url_owned = url.to_string();
        let mask_owned = mask.to_string();
        py.detach(|| redact_url_str(&url_owned, &keys_lower, &mask_owned))
    }
}

/// High-performance, GIL-free multi-sink async batch logging client for `fast-logd`.
///
/// Declared `frozen` so free-threaded Python (`3.14t` / `3.15t`) threads call methods in true
/// parallelism without any runtime PyClass borrow lock.
#[pyclass(frozen)]
pub struct LogClient {
    inner: AsyncBatchSender,
    trace_id_var: RwLock<Option<Py<PyAny>>>,
    default_redact: RwLock<Option<Redactor>>,
}

#[pymethods]
impl LogClient {
    #[new]
    #[pyo3(signature = (
        addr = "127.0.0.1:19527",
        queue_capacity = 32768,
        batch_bytes = 32768,
        flush_ms = 10,
        connect_timeout_ms = 500,
        fallback_stderr_on_error = true
    ))]
    fn new(
        addr: &str,
        queue_capacity: usize,
        batch_bytes: usize,
        flush_ms: u64,
        connect_timeout_ms: u64,
        fallback_stderr_on_error: bool,
    ) -> PyResult<Self> {
        let config = SenderConfig {
            addr: addr.to_string(),
            queue_capacity,
            batch_bytes,
            flush_interval: Duration::from_millis(flush_ms.max(1)),
            connect_timeout: Duration::from_millis(connect_timeout_ms.max(10)),
            fallback_stderr_on_error,
        };
        let inner = AsyncBatchSender::spawn(config).map_err(|e| {
            PyRuntimeError::new_err(format!("failed to start fast-logd sender: {e}"))
        })?;

        Ok(Self {
            inner,
            trace_id_var: RwLock::new(None),
            default_redact: RwLock::new(None),
        })
    }

    /// Cache default pre-lowercased redaction keys and mask on this client so `emit_event()`
    /// (when `redactor=None` and `redact_keys=None`) and `client.redact_url()` avoid per-call
    /// allocation. Pass `keys=None` to clear the cached config.
    #[pyo3(signature = (keys, mask = "******"))]
    fn set_redact_config(&self, keys: Option<Vec<String>>, mask: &str) {
        if let Ok(mut guard) = self.default_redact.write() {
            *guard = keys.map(|k| Redactor::new(k, mask));
        }
    }

    /// Redact URL userinfo and sensitive query params using this client's cached redact config.
    fn redact_url(&self, py: Python<'_>, url: &str) -> String {
        if url.is_empty() {
            return String::new();
        }
        let cached = self.default_redact.read().ok().and_then(|g| g.clone());
        match cached {
            Some(red) => red.redact_url(py, url),
            None => url.to_string(),
        }
    }

    /// Bind a Python `contextvars.ContextVar` for direct C-API trace ID reads.
    fn set_trace_id_var(&self, ctx_var: Option<Py<PyAny>>) {
        if let Ok(mut guard) = self.trace_id_var.write() {
            *guard = ctx_var;
        }
    }

    /// Register a file sink handled exclusively by `fast-logd` with rotation, async compression,
    /// retention pruning, and optional precompiled Loguru-compatible custom `format` template.
    #[pyo3(signature = (
        path,
        level = "INFO",
        filters = None,
        max_file_size = 0,
        rotate_daily = false,
        rotate_at = None,
        max_backups = 7,
        retention_days = 0,
        backup_naming = "date",
        compression = "",
        serialize = false,
        format = None
    ))]
    #[allow(clippy::too_many_arguments)]
    fn add_file_sink(
        &self,
        path: &str,
        level: &str,
        filters: Option<Vec<String>>,
        max_file_size: u64,
        rotate_daily: bool,
        rotate_at: Option<String>,
        max_backups: usize,
        retention_days: u64,
        backup_naming: &str,
        compression: &str,
        serialize: bool,
        format: Option<&str>,
    ) -> u16 {
        let min_level = parse_level_name(level);
        let style = if serialize {
            FormatStyle::Json
        } else {
            FormatStyle::Text
        };
        let template = if !serialize {
            format.map(|f| CompiledTemplate::compile(f, false))
        } else {
            None
        };
        let spec = RegisterSinkSpec {
            sink_id: 0,
            path: path.to_string(),
            max_file_size,
            rotate_daily: rotate_daily || rotate_at.is_some(),
            rotate_at,
            max_backups,
            retention_days,
            backup_naming: backup_naming.to_string(),
            compression: compression.to_string(),
        };
        self.inner.add_sink(
            SinkTarget::DaemonFile(spec),
            min_level,
            filters.unwrap_or_default(),
            style,
            false,
            template,
        )
    }

    /// Register a batched non-blocking console sink (`"stdout"` or `"stderr"`) with optional
    /// precompiled Loguru `format` template and ANSI `colorize`.
    #[pyo3(signature = (
        stream = "stdout",
        level = "INFO",
        filters = None,
        serialize = false,
        format = None,
        colorize = false
    ))]
    fn add_console_sink(
        &self,
        stream: &str,
        level: &str,
        filters: Option<Vec<String>>,
        serialize: bool,
        format: Option<&str>,
        colorize: bool,
    ) -> PyResult<u16> {
        let target = match stream.to_ascii_lowercase().as_str() {
            "stdout" | "sys.stdout" => SinkTarget::Stdout,
            "stderr" | "sys.stderr" => SinkTarget::Stderr,
            other => {
                return Err(PyValueError::new_err(format!(
                    "invalid console stream '{other}', expected 'stdout' or 'stderr'"
                )));
            }
        };
        let min_level = parse_level_name(level);
        let style = if serialize {
            FormatStyle::Json
        } else {
            FormatStyle::Text
        };
        let template = if !serialize {
            format.map(|f| CompiledTemplate::compile(f, colorize))
        } else {
            None
        };
        Ok(self.inner.add_sink(
            target,
            min_level,
            filters.unwrap_or_default(),
            style,
            colorize,
            template,
        ))
    }

    fn min_level(&self) -> u8 {
        self.inner.min_level()
    }

    fn is_enabled(&self, levelno: u8, logger_name: &str) -> bool {
        self.inner.is_enabled(levelno, logger_name)
    }

    /// `True` when no sinks are registered yet (JSON fallback) or any sink uses `serialize=True`.
    #[getter]
    fn has_structured_sink(&self) -> bool {
        self.inner.has_structured_sink()
    }

    /// `True` when any sink can read `EventLog.fields` (JSON fallback, `serialize=True`, or a
    /// custom text template containing `{extra[...]}`).
    #[getter]
    fn needs_event_fields(&self) -> bool {
        self.inner.needs_event_fields()
    }

    #[pyo3(signature = (message, sink_id = DEFAULT_SINK_ID))]
    fn send_raw(&self, message: &str, sink_id: u16) -> bool {
        self.inner.try_enqueue_raw(sink_id, message.to_string())
    }

    /// Ultra-fast C-API stdlib logging entry point used by `FastLogger`.
    #[pyo3(signature = (
        levelno,
        levelname,
        logger_name,
        msg,
        args = None,
        trace_id = None,
        exc_text = None,
        skip_frames = 1
    ))]
    #[allow(clippy::too_many_arguments)]
    fn emit_fast(
        &self,
        py: Python<'_>,
        levelno: u8,
        levelname: &str,
        logger_name: &str,
        msg: &Bound<'_, PyAny>,
        args: Option<&Bound<'_, PyTuple>>,
        trace_id: Option<&str>,
        exc_text: Option<&str>,
        skip_frames: usize,
    ) -> PyResult<bool> {
        if !self.inner.is_enabled(levelno, logger_name) {
            self.inner.stats().filtered.fetch_add(1, Ordering::Relaxed);
            return Ok(false);
        }

        let lineno = caller_lineno(py, skip_frames);
        let message = format_logging_message(py, msg, args)?;
        let resolved_trace_id = match trace_id {
            Some(t) => t.to_string(),
            None => self.read_trace_id(py),
        };

        let entry = RecordLog {
            ts_millis: now_millis(),
            levelno,
            levelname: intern_level(levelname),
            logger_name: Cow::Owned(logger_name.to_string()),
            lineno,
            pid: self.inner.current_pid(),
            trace_id: resolved_trace_id,
            message,
            exc_text: exc_text.map(str::to_string),
        };
        Ok(self.inner.try_enqueue_record(entry))
    }

    #[pyo3(signature = (
        levelno,
        levelname,
        logger_name,
        lineno,
        message,
        trace_id = "",
        exc_text = None
    ))]
    #[allow(clippy::too_many_arguments)]
    fn emit_record(
        &self,
        levelno: u8,
        levelname: &str,
        logger_name: &str,
        lineno: u32,
        message: &str,
        trace_id: &str,
        exc_text: Option<&str>,
    ) -> bool {
        if !self.inner.is_enabled(levelno, logger_name) {
            self.inner.stats().filtered.fetch_add(1, Ordering::Relaxed);
            return false;
        }
        let entry = RecordLog {
            ts_millis: now_millis(),
            levelno,
            levelname: intern_level(levelname),
            logger_name: Cow::Owned(logger_name.to_string()),
            lineno,
            pid: self.inner.current_pid(),
            trace_id: trace_id.to_string(),
            message: message.to_string(),
            exc_text: exc_text.map(str::to_string),
        };
        self.inner.try_enqueue_record(entry)
    }

    /// Generic off-GIL structured event entry point supporting one or more raw key-value pair groups
    /// (e.g. request/response headers, gRPC metadata), one or more raw byte payloads
    /// (e.g. request/response JSON/form bodies), and URL/query field redaction completely off the GIL.
    #[pyo3(signature = (
        levelno,
        levelname,
        logger_name,
        message,
        *,
        trace_id = None,
        fields = None,
        include_fields_in_text = true,
        raw_pairs = None,
        raw_pairs_key = "headers",
        raw_payload = None,
        raw_payload_key = "body",
        max_payload_bytes = 0,
        extra_pairs = None,
        extra_payloads = None,
        max_payload_bytes_map = None,
        redact_url_fields = None,
        redact_keys = None,
        redact_mask = None,
        redactor = None,
        exc_text = None
    ))]
    #[allow(clippy::too_many_arguments)]
    fn emit_event(
        &self,
        py: Python<'_>,
        levelno: u8,
        levelname: &str,
        logger_name: &str,
        message: &str,
        trace_id: Option<&str>,
        fields: Option<&Bound<'_, PyDict>>,
        include_fields_in_text: bool,
        raw_pairs: Option<&Bound<'_, PyAny>>,
        raw_pairs_key: &str,
        raw_payload: Option<&Bound<'_, PyAny>>,
        raw_payload_key: &str,
        max_payload_bytes: usize,
        extra_pairs: Option<&Bound<'_, PyDict>>,
        extra_payloads: Option<&Bound<'_, PyDict>>,
        max_payload_bytes_map: Option<&Bound<'_, PyDict>>,
        redact_url_fields: Option<Vec<String>>,
        redact_keys: Option<Vec<String>>,
        redact_mask: Option<&str>,
        redactor: Option<&Redactor>,
        exc_text: Option<&str>,
    ) -> PyResult<bool> {
        if !self.inner.is_enabled(levelno, logger_name) {
            self.inner.stats().filtered.fetch_add(1, Ordering::Relaxed);
            return Ok(false);
        }

        let resolved_trace_id = match trace_id {
            Some(t) => t.to_string(),
            None => self.read_trace_id(py),
        };

        let extract_fields = include_fields_in_text || self.inner.needs_event_fields();
        let mut field_vec = if extract_fields {
            match fields {
                Some(dict) => Vec::with_capacity(dict.len()),
                None => Vec::new(),
            }
        } else {
            Vec::new()
        };
        if extract_fields {
            if let Some(dict) = fields {
                for (k, v) in dict.iter() {
                    let key = extract_py_str(&k)?;
                    let val = extract_field_value(&v)?;
                    field_vec.push((key, val));
                }
            }
        }

        let mut raw_pairs_groups = Vec::new();
        if let Some(obj) = raw_pairs {
            if !raw_pairs_key.is_empty() {
                let extracted = extract_raw_pairs(obj)?;
                if !extracted.is_empty() {
                    raw_pairs_groups.push((intern_event_key(raw_pairs_key), extracted));
                }
            }
        }
        if let Some(dict) = extra_pairs {
            for (k, v) in dict.iter() {
                if v.is_none() {
                    continue;
                }
                let key = extract_py_str(&k)?;
                if key.is_empty() {
                    continue;
                }
                let extracted = extract_raw_pairs(&v)?;
                if !extracted.is_empty() {
                    raw_pairs_groups.push((intern_event_key(&key), extracted));
                }
            }
        }

        let mut max_bytes_overrides: Vec<(String, usize)> = Vec::new();
        if let Some(dict) = max_payload_bytes_map {
            for (k, v) in dict.iter() {
                if v.is_none() {
                    continue;
                }
                let key = extract_py_str(&k)?;
                let limit = v.extract::<usize>()?;
                max_bytes_overrides.push((key, limit));
            }
        }

        let mut raw_payload_groups = Vec::new();
        if let Some(obj) = raw_payload {
            if !raw_payload_key.is_empty() {
                let extracted = extract_bytes(obj)?;
                if !extracted.is_empty() {
                    let cap = max_bytes_overrides
                        .iter()
                        .find(|(k, _)| k == raw_payload_key)
                        .map(|(_, limit)| *limit)
                        .unwrap_or(max_payload_bytes);
                    raw_payload_groups.push((intern_event_key(raw_payload_key), extracted, cap));
                }
            }
        }
        if let Some(dict) = extra_payloads {
            for (k, v) in dict.iter() {
                if v.is_none() {
                    continue;
                }
                let key = extract_py_str(&k)?;
                if key.is_empty() {
                    continue;
                }
                let extracted = extract_bytes(&v)?;
                if !extracted.is_empty() {
                    let cap = max_bytes_overrides
                        .iter()
                        .find(|(ok, _)| ok == &key)
                        .map(|(_, limit)| *limit)
                        .unwrap_or(max_payload_bytes);
                    raw_payload_groups.push((intern_event_key(&key), extracted, cap));
                }
            }
        }

        let needs_redact =
            extract_fields || !raw_pairs_groups.is_empty() || !raw_payload_groups.is_empty();
        let (resolved_keys, resolved_mask) = if !needs_redact {
            (empty_redact_keys(), intern_mask("******"))
        } else if let Some(red) = redactor {
            (
                Arc::clone(&red.keys),
                redact_mask
                    .map(intern_mask)
                    .unwrap_or_else(|| Arc::clone(&red.mask)),
            )
        } else if let Some(keys) = redact_keys {
            (
                normalize_redact_keys(keys),
                intern_mask(redact_mask.unwrap_or("******")),
            )
        } else if let Some(cached) = self.default_redact.read().ok().and_then(|g| g.clone()) {
            (
                cached.keys,
                redact_mask.map(intern_mask).unwrap_or(cached.mask),
            )
        } else {
            (
                empty_redact_keys(),
                intern_mask(redact_mask.unwrap_or("******")),
            )
        };

        let entry = EventLog {
            ts_millis: now_millis(),
            levelno,
            levelname: intern_level(levelname),
            logger_name: intern_logger(logger_name),
            pid: self.inner.current_pid(),
            trace_id: resolved_trace_id,
            message: message.to_string(),
            fields: field_vec,
            include_fields_in_text,
            raw_pairs_groups,
            raw_payload_groups,
            redact_url_fields: if extract_fields {
                redact_url_fields.unwrap_or_default()
            } else {
                Vec::new()
            },
            redact_keys: resolved_keys,
            redact_mask: resolved_mask,
            exc_text: exc_text.map(str::to_string),
        };
        Ok(self.inner.try_enqueue_event(entry))
    }

    #[pyo3(signature = (level, message, **kwargs))]
    fn log(
        &self,
        py: Python<'_>,
        level: &str,
        message: &str,
        kwargs: Option<&Bound<'_, PyDict>>,
    ) -> PyResult<bool> {
        self.enqueue_structured(py, level, message, kwargs)
    }

    #[pyo3(signature = (message, **kwargs))]
    fn trace(
        &self,
        py: Python<'_>,
        message: &str,
        kwargs: Option<&Bound<'_, PyDict>>,
    ) -> PyResult<bool> {
        self.enqueue_structured(py, "TRACE", message, kwargs)
    }

    #[pyo3(signature = (message, **kwargs))]
    fn debug(
        &self,
        py: Python<'_>,
        message: &str,
        kwargs: Option<&Bound<'_, PyDict>>,
    ) -> PyResult<bool> {
        self.enqueue_structured(py, "DEBUG", message, kwargs)
    }

    #[pyo3(signature = (message, **kwargs))]
    fn info(
        &self,
        py: Python<'_>,
        message: &str,
        kwargs: Option<&Bound<'_, PyDict>>,
    ) -> PyResult<bool> {
        self.enqueue_structured(py, "INFO", message, kwargs)
    }

    #[pyo3(signature = (message, **kwargs))]
    fn success(
        &self,
        py: Python<'_>,
        message: &str,
        kwargs: Option<&Bound<'_, PyDict>>,
    ) -> PyResult<bool> {
        self.enqueue_structured(py, "SUCCESS", message, kwargs)
    }

    #[pyo3(signature = (message, **kwargs))]
    fn warning(
        &self,
        py: Python<'_>,
        message: &str,
        kwargs: Option<&Bound<'_, PyDict>>,
    ) -> PyResult<bool> {
        self.enqueue_structured(py, "WARNING", message, kwargs)
    }

    #[pyo3(signature = (message, **kwargs))]
    fn error(
        &self,
        py: Python<'_>,
        message: &str,
        kwargs: Option<&Bound<'_, PyDict>>,
    ) -> PyResult<bool> {
        self.enqueue_structured(py, "ERROR", message, kwargs)
    }

    #[pyo3(signature = (message, **kwargs))]
    fn critical(
        &self,
        py: Python<'_>,
        message: &str,
        kwargs: Option<&Bound<'_, PyDict>>,
    ) -> PyResult<bool> {
        self.enqueue_structured(py, "CRITICAL", message, kwargs)
    }

    #[pyo3(signature = (timeout_ms = 2000))]
    fn flush(&self, py: Python<'_>, timeout_ms: u64) -> bool {
        py.detach(|| self.inner.flush(Duration::from_millis(timeout_ms)))
    }

    #[pyo3(signature = (timeout_ms = 2000))]
    fn close(&self, py: Python<'_>, timeout_ms: u64) -> bool {
        py.detach(|| self.inner.close(Duration::from_millis(timeout_ms)))
    }

    fn stats(&self, py: Python<'_>) -> PyResult<Py<PyDict>> {
        let s = self.inner.stats();
        let dict = PyDict::new(py);
        dict.set_item("enqueued", s.enqueued.load(Ordering::Relaxed))?;
        dict.set_item("filtered", s.filtered.load(Ordering::Relaxed))?;
        dict.set_item("dropped", s.dropped.load(Ordering::Relaxed))?;
        dict.set_item("sent_batches", s.sent_batches.load(Ordering::Relaxed))?;
        dict.set_item("sent_bytes", s.sent_bytes.load(Ordering::Relaxed))?;
        dict.set_item("reconnects", s.reconnects.load(Ordering::Relaxed))?;
        dict.set_item("send_errors", s.send_errors.load(Ordering::Relaxed))?;
        dict.set_item(
            "stderr_fallbacks",
            s.stderr_fallbacks.load(Ordering::Relaxed),
        )?;
        Ok(dict.unbind())
    }

    fn __enter__(slf: PyRef<'_, Self>) -> PyRef<'_, Self> {
        slf
    }

    fn __exit__(
        &self,
        py: Python<'_>,
        _exc_type: Option<&Bound<'_, PyAny>>,
        _exc_value: Option<&Bound<'_, PyAny>>,
        _traceback: Option<&Bound<'_, PyAny>>,
    ) -> bool {
        self.close(py, 2000);
        false
    }
}

impl LogClient {
    #[inline]
    fn read_trace_id(&self, py: Python<'_>) -> String {
        let var = self
            .trace_id_var
            .read()
            .ok()
            .and_then(|g| g.as_ref().map(|v| v.clone_ref(py)));
        read_contextvar_str(py, var.as_ref())
    }

    fn enqueue_structured(
        &self,
        py: Python<'_>,
        level: &str,
        message: &str,
        kwargs: Option<&Bound<'_, PyDict>>,
    ) -> PyResult<bool> {
        let levelno = parse_level_name(level);
        if levelno < self.inner.min_level() {
            self.inner.stats().filtered.fetch_add(1, Ordering::Relaxed);
            return Ok(false);
        }

        let mut fields = match kwargs {
            Some(dict) => Vec::with_capacity(dict.len()),
            None => Vec::new(),
        };
        let mut trace_id: Option<String> = None;
        let mut logger_name: Option<String> = None;

        if let Some(dict) = kwargs {
            // If any sink defines prefix filters, resolve `logger`/`logger_name` first so
            // filtered events skip extracting field values, reading ContextVar, and clock calls.
            if !self.inner.is_enabled(levelno, "app") {
                for (k, v) in dict.iter() {
                    if let Ok(key) = k.extract::<String>() {
                        if key == "logger_name" || key == "logger" {
                            if let Ok(s) = v.extract::<String>() {
                                logger_name = Some(s);
                            }
                        }
                    }
                }
                let check_name = logger_name.as_deref().unwrap_or("app");
                if !self.inner.is_enabled(levelno, check_name) {
                    self.inner.stats().filtered.fetch_add(1, Ordering::Relaxed);
                    return Ok(false);
                }
                logger_name = None;
            }

            for (k, v) in dict.iter() {
                let key = k.extract::<String>()?;
                if key == "trace_id" || key == "uid" {
                    if let Ok(s) = v.extract::<String>() {
                        trace_id = Some(s);
                        continue;
                    }
                } else if key == "logger_name" || key == "logger" {
                    if let Ok(s) = v.extract::<String>() {
                        logger_name = Some(s);
                        continue;
                    }
                }
                let val = extract_field_value(&v)?;
                fields.push((key, val));
            }
        }

        let resolved_logger = logger_name.unwrap_or_else(|| "app".to_string());
        if !self.inner.is_enabled(levelno, &resolved_logger) {
            self.inner.stats().filtered.fetch_add(1, Ordering::Relaxed);
            return Ok(false);
        }

        let resolved_trace_id = match trace_id {
            Some(t) => t,
            None => self.read_trace_id(py),
        };

        let entry = StructuredLog {
            ts_millis: now_millis(),
            levelno,
            level: intern_level(level),
            logger_name: Cow::Owned(resolved_logger),
            pid: self.inner.current_pid(),
            trace_id: resolved_trace_id,
            message: message.to_string(),
            fields,
        };
        Ok(self.inner.try_enqueue_structured(entry))
    }
}

fn extract_raw_pairs(obj: &Bound<'_, PyAny>) -> PyResult<Vec<(Vec<u8>, Vec<u8>)>> {
    if let Ok(list) = obj.cast::<PyList>() {
        let mut out = Vec::with_capacity(list.len());
        for item in list.iter() {
            if let Ok(tup) = item.cast::<PyTuple>() {
                if tup.len() == 2 {
                    let k = extract_bytes(&tup.get_item(0)?)?;
                    let v = extract_bytes(&tup.get_item(1)?)?;
                    out.push((k, v));
                }
            }
        }
        return Ok(out);
    }

    if let Ok(dict) = obj.cast::<PyDict>() {
        let mut out = Vec::with_capacity(dict.len());
        for (k, v) in dict.iter() {
            out.push((extract_bytes(&k)?, extract_bytes(&v)?));
        }
        return Ok(out);
    }

    let mut out = Vec::new();
    for item in obj.try_iter()? {
        let item = item?;
        if let Ok(tup) = item.cast::<PyTuple>() {
            if tup.len() == 2 {
                out.push((
                    extract_bytes(&tup.get_item(0)?)?,
                    extract_bytes(&tup.get_item(1)?)?,
                ));
            }
        }
    }
    Ok(out)
}

#[inline]
fn extract_py_str(val: &Bound<'_, PyAny>) -> PyResult<String> {
    if let Ok(s) = val.cast::<PyString>() {
        return Ok(s
            .to_str()
            .map(str::to_owned)
            .unwrap_or_else(|_| s.to_string_lossy().into_owned()));
    }
    val.extract::<String>()
}

#[inline]
fn extract_bytes(val: &Bound<'_, PyAny>) -> PyResult<Vec<u8>> {
    if let Ok(b) = val.cast::<PyBytes>() {
        return Ok(b.as_bytes().to_vec());
    }
    if let Ok(s) = val.cast::<PyString>() {
        let out = s
            .to_str()
            .map(|st| st.as_bytes().to_vec())
            .unwrap_or_else(|_| s.to_string_lossy().into_owned().into_bytes());
        return Ok(out);
    }
    Ok(val.str()?.to_string_lossy().into_owned().into_bytes())
}

#[inline]
fn extract_field_value(val: &Bound<'_, PyAny>) -> PyResult<FieldValue> {
    if val.is_none() {
        return Ok(FieldValue::Null);
    }
    if let Ok(s) = val.cast::<PyString>() {
        let owned = s
            .to_str()
            .map(str::to_owned)
            .unwrap_or_else(|_| s.to_string_lossy().into_owned());
        return Ok(FieldValue::Str(owned));
    }
    // `PyBool` is a subclass of `PyInt`, so check `PyBool` strictly before `PyInt`.
    if let Ok(b) = val.cast::<PyBool>() {
        return Ok(FieldValue::Bool(b.is_true()));
    }
    if val.is_instance_of::<PyInt>() {
        if let Ok(i) = val.extract::<i64>() {
            return Ok(FieldValue::Int(i));
        }
        return Ok(FieldValue::Str(val.str()?.to_string_lossy().into_owned()));
    }
    if let Ok(f) = val.cast::<PyFloat>() {
        return Ok(FieldValue::Float(f.value()));
    }
    Ok(FieldValue::Str(val.str()?.to_string_lossy().into_owned()))
}

#[pymodule(gil_used = false)]
fn _fast_logd(m: &Bound<'_, PyModule>) -> PyResult<()> {
    m.add_class::<LogClient>()?;
    m.add_class::<Redactor>()?;
    m.add_function(wrap_pyfunction!(next_trace_id, m)?)?;
    m.add_function(wrap_pyfunction!(redact_json, m)?)?;
    m.add_function(wrap_pyfunction!(redact_url, m)?)?;
    Ok(())
}
