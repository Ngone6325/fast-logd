use std::borrow::Cow;
use std::collections::HashMap;
use std::io::{self, Read, Write};
use std::net::{SocketAddr, TcpStream, ToSocketAddrs};
use std::sync::atomic::{AtomicU16, AtomicU32, AtomicU64, Ordering};
use std::sync::{Arc, RwLock};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use chrono::{DateTime, Local, SecondsFormat};
use crossbeam_channel::{Receiver, RecvTimeoutError, Sender, TrySendError};
use fast_logd_protocol::{
    read_frame, resolve_endpoint, write_batch_frame, write_frame, write_register_sink_frame,
    Endpoint, RegisterSinkSpec, DEFAULT_SINK_ID, FRAME_SYNC_ACK, FRAME_SYNC_REQ,
};

use crate::redact::{
    key_matches_redact, process_raw_payload, redact_raw_pairs, redact_url_str, ProcessedPayload,
};
use crate::router::{FilterIndex, FormatStyle, SinkRule, SinkTarget};
use crate::template::{CompiledTemplate, RenderContext};

/// Lightweight Rust representation of structured log field values extracted from Python kwargs.
#[derive(Debug, Clone)]
pub enum FieldValue {
    Str(String),
    Int(i64),
    Float(f64),
    Bool(bool),
    Null,
}

impl FieldValue {
    fn to_display_string(&self) -> String {
        match self {
            Self::Str(s) => s.clone(),
            Self::Int(i) => i.to_string(),
            Self::Float(f) => f.to_string(),
            Self::Bool(b) => if *b { "true" } else { "false" }.to_string(),
            Self::Null => "null".to_string(),
        }
    }
}

/// Structured log event from `client.info(...)` / `client.error(...)`.
#[derive(Debug, Clone)]
pub struct StructuredLog {
    pub ts_millis: i64,
    pub levelno: u8,
    pub level: Cow<'static, str>,
    pub logger_name: Cow<'static, str>,
    pub pid: u32,
    pub trace_id: String,
    pub message: String,
    pub fields: Vec<(String, FieldValue)>,
}

/// Intercepted standard-library `logging.LogRecord` event (formatted completely off the GIL).
#[derive(Debug, Clone)]
pub struct RecordLog {
    pub ts_millis: i64,
    pub levelno: u8,
    pub levelname: Cow<'static, str>,
    pub logger_name: Cow<'static, str>,
    pub lineno: u32,
    pub pid: u32,
    pub trace_id: String,
    pub message: String,
    pub exc_text: Option<String>,
}

/// Raw `(key_bytes, value_bytes)` pair list (e.g. HTTP headers or gRPC metadata).
pub type RawPairs = Vec<(Vec<u8>, Vec<u8>)>;

/// Generic off-GIL structured event supporting one or more raw key-value pair groups
/// (e.g. request/response headers, gRPC metadata), one or more raw byte payloads
/// (e.g. request/response JSON/form bodies), and URL/query field redaction completely off the GIL.
#[derive(Debug, Clone)]
pub struct EventLog {
    pub ts_millis: i64,
    pub levelno: u8,
    pub levelname: Cow<'static, str>,
    pub logger_name: Cow<'static, str>,
    pub pid: u32,
    pub trace_id: String,
    pub message: String,
    pub fields: Vec<(String, FieldValue)>,
    pub include_fields_in_text: bool,
    pub raw_pairs_groups: Vec<(Cow<'static, str>, RawPairs)>,
    pub raw_payload_groups: Vec<(Cow<'static, str>, Vec<u8>, usize)>,
    pub redact_url_fields: Vec<String>,
    pub redact_keys: Arc<[String]>,
    pub redact_mask: Arc<str>,
    pub exc_text: Option<String>,
}

/// Internal commands sent over the lock-free bounded channel to the Rust sender thread.
pub enum ClientMsg {
    RawLine { sink_id: u16, line: String },
    Structured(StructuredLog),
    Record(RecordLog),
    Event(EventLog),
    AddSink(SinkRule),
    Flush(Sender<bool>),
    Shutdown(Sender<bool>),
}

/// Configuration for the PyO3 client's background batch sender.
#[derive(Debug, Clone)]
pub struct SenderConfig {
    pub addr: String,
    pub queue_capacity: usize,
    pub batch_bytes: usize,
    pub flush_interval: Duration,
    pub connect_timeout: Duration,
    pub fallback_stderr_on_error: bool,
}

impl Default for SenderConfig {
    fn default() -> Self {
        Self {
            addr: fast_logd_protocol::DEFAULT_ADDR.to_string(),
            queue_capacity: 32_768,
            batch_bytes: 32 * 1024,
            flush_interval: Duration::from_millis(10),
            connect_timeout: Duration::from_millis(500),
            fallback_stderr_on_error: true,
        }
    }
}

/// Atomic runtime metrics exposed to Python via `client.stats()`.
#[derive(Debug, Default)]
pub struct ClientStats {
    pub enqueued: AtomicU64,
    pub filtered: AtomicU64,
    pub dropped: AtomicU64,
    pub sent_batches: AtomicU64,
    pub sent_bytes: AtomicU64,
    pub reconnects: AtomicU64,
    pub send_errors: AtomicU64,
    pub stderr_fallbacks: AtomicU64,
}

struct SenderRuntime {
    tx: Sender<ClientMsg>,
    handle: Option<JoinHandle<()>>,
}

/// Non-blocking, GIL-free async batch log sender backed by a dedicated pure-Rust thread.
///
/// Automatically detects Linux `fork()` via `owner_pid` check and respawns a healthy background
/// thread in the child process, replaying all registered sinks seamlessly.
pub struct AsyncBatchSender {
    config: SenderConfig,
    owner_pid: AtomicU32,
    runtime: RwLock<SenderRuntime>,
    stats: Arc<ClientStats>,
    filter_index: Arc<FilterIndex>,
    next_sink_id: AtomicU16,
}

impl AsyncBatchSender {
    pub fn spawn(config: SenderConfig) -> io::Result<Self> {
        let stats = Arc::new(ClientStats::default());
        let rt = spawn_runtime(config.clone(), Arc::clone(&stats), Vec::new())?;

        Ok(Self {
            config,
            owner_pid: AtomicU32::new(std::process::id()),
            runtime: RwLock::new(rt),
            stats,
            filter_index: Arc::new(FilterIndex::default()),
            next_sink_id: AtomicU16::new(1),
        })
    }

    /// Return current process ID, automatically re-spawning the Rust background thread after `fork()`.
    #[inline]
    pub fn current_pid(&self) -> u32 {
        let pid = std::process::id();
        if self.owner_pid.load(Ordering::Relaxed) != pid {
            self.reinit_after_fork(pid);
        }
        pid
    }

    #[cold]
    fn reinit_after_fork(&self, new_pid: u32) {
        if let Ok(mut rt) = self.runtime.write() {
            if self.owner_pid.load(Ordering::Relaxed) == new_pid {
                return;
            }
            // Drop the defunct parent JoinHandle without joining across fork boundary.
            rt.handle = None;
            let rules = self.filter_index.snapshot_rules();
            if let Ok(new_rt) = spawn_runtime(self.config.clone(), Arc::clone(&self.stats), rules) {
                *rt = new_rt;
                self.owner_pid.store(new_pid, Ordering::Release);
            }
        }
    }

    pub fn add_sink(
        &self,
        target: SinkTarget,
        min_level: u8,
        filters: Vec<String>,
        format: FormatStyle,
        colorize: bool,
        template: Option<CompiledTemplate>,
    ) -> u16 {
        let _ = self.current_pid();
        let sink_id = self.next_sink_id.fetch_add(1, Ordering::Relaxed);
        let target = match target {
            SinkTarget::DaemonFile(mut spec) => {
                spec.sink_id = sink_id;
                SinkTarget::DaemonFile(spec)
            }
            other => other,
        };
        let rule = SinkRule::new(
            sink_id, target, min_level, filters, format, colorize, template,
        );
        self.filter_index.add_rule(rule.clone());
        if let Ok(rt) = self.runtime.read() {
            let _ = rt.tx.send(ClientMsg::AddSink(rule));
        }
        sink_id
    }

    #[inline]
    pub fn min_level(&self) -> u8 {
        self.filter_index.min_level()
    }

    #[inline]
    pub fn is_enabled(&self, levelno: u8, logger_name: &str) -> bool {
        self.filter_index.accepts_any(levelno, logger_name)
    }

    #[inline]
    pub fn has_structured_sink(&self) -> bool {
        self.filter_index.has_structured_sink()
    }

    #[inline]
    pub fn needs_event_fields(&self) -> bool {
        self.filter_index.needs_event_fields()
    }

    #[inline]
    pub fn try_enqueue_raw(&self, sink_id: u16, line: String) -> bool {
        let _ = self.current_pid();
        self.try_send(ClientMsg::RawLine { sink_id, line }, 20)
    }

    #[inline]
    pub fn try_enqueue_structured(&self, entry: StructuredLog) -> bool {
        let _ = self.current_pid();
        if !self
            .filter_index
            .accepts_any(entry.levelno, &entry.logger_name)
        {
            self.stats.filtered.fetch_add(1, Ordering::Relaxed);
            return false;
        }
        let levelno = entry.levelno;
        self.try_send(ClientMsg::Structured(entry), levelno)
    }

    #[inline]
    pub fn try_enqueue_record(&self, entry: RecordLog) -> bool {
        let _ = self.current_pid();
        let levelno = entry.levelno;
        self.try_send(ClientMsg::Record(entry), levelno)
    }

    #[inline]
    pub fn try_enqueue_event(&self, entry: EventLog) -> bool {
        let _ = self.current_pid();
        let levelno = entry.levelno;
        self.try_send(ClientMsg::Event(entry), levelno)
    }

    /// Blocking backpressure variant of [`Self::try_enqueue_raw`]: waits when the queue is full
    /// instead of dropping messages (returns `false` only if the sender has already shut down).
    #[inline]
    pub fn enqueue_raw(&self, sink_id: u16, line: String) -> bool {
        let _ = self.current_pid();
        self.send_blocking(ClientMsg::RawLine { sink_id, line }, 20)
    }

    /// Blocking backpressure variant of [`Self::try_enqueue_structured`]: waits when the queue is
    /// full instead of dropping messages (still drops filtered events immediately).
    #[inline]
    pub fn enqueue_structured(&self, entry: StructuredLog) -> bool {
        let _ = self.current_pid();
        if !self
            .filter_index
            .accepts_any(entry.levelno, &entry.logger_name)
        {
            self.stats.filtered.fetch_add(1, Ordering::Relaxed);
            return false;
        }
        let levelno = entry.levelno;
        self.send_blocking(ClientMsg::Structured(entry), levelno)
    }

    /// Blocking backpressure variant of [`Self::try_enqueue_record`]: waits when the queue is full
    /// instead of dropping messages (ideal for pure-Rust batch jobs and multi-thread bursts).
    #[inline]
    pub fn enqueue_record(&self, entry: RecordLog) -> bool {
        let _ = self.current_pid();
        let levelno = entry.levelno;
        self.send_blocking(ClientMsg::Record(entry), levelno)
    }

    /// Blocking backpressure variant of [`Self::try_enqueue_event`]: waits when the queue is full
    /// instead of dropping messages.
    #[inline]
    pub fn enqueue_event(&self, entry: EventLog) -> bool {
        let _ = self.current_pid();
        let levelno = entry.levelno;
        self.send_blocking(ClientMsg::Event(entry), levelno)
    }

    #[inline]
    fn send_blocking(&self, msg: ClientMsg, levelno: u8) -> bool {
        // Clone the sender and release the RwLock before blocking so concurrent `close()` or
        // post-fork runtime replacement cannot deadlock against a full queue.
        let tx = match self.runtime.read() {
            Ok(rt) => rt.tx.clone(),
            Err(_) => return false,
        };
        match tx.send(msg) {
            Ok(()) => {
                self.stats.enqueued.fetch_add(1, Ordering::Relaxed);
                true
            }
            Err(crossbeam_channel::SendError(rejected)) => {
                self.stats.dropped.fetch_add(1, Ordering::Relaxed);
                if self.config.fallback_stderr_on_error && levelno >= 40 {
                    self.emit_error_fallback(&rejected);
                }
                false
            }
        }
    }

    #[inline]
    fn try_send(&self, msg: ClientMsg, levelno: u8) -> bool {
        let res = match self.runtime.read() {
            Ok(rt) => rt.tx.try_send(msg),
            Err(_) => return false,
        };
        match res {
            Ok(()) => {
                self.stats.enqueued.fetch_add(1, Ordering::Relaxed);
                true
            }
            Err(TrySendError::Full(rejected)) | Err(TrySendError::Disconnected(rejected)) => {
                self.stats.dropped.fetch_add(1, Ordering::Relaxed);
                if self.config.fallback_stderr_on_error && levelno >= 40 {
                    self.emit_error_fallback(&rejected);
                }
                false
            }
        }
    }

    #[cold]
    fn emit_error_fallback(&self, msg: &ClientMsg) {
        let mut buf = Vec::with_capacity(256);
        match msg {
            ClientMsg::Record(e) => format_record_text(e, false, &mut buf),
            ClientMsg::Structured(e) => format_structured_text(e, false, &mut buf),
            ClientMsg::Event(e) => {
                let prepared = PreparedEvent::from_entry(e);
                format_event_text(e, &prepared, false, &mut buf);
            }
            ClientMsg::RawLine { line, .. } => append_raw_line(line, &mut buf),
            _ => return,
        }
        if !buf.is_empty() {
            let mut err = io::stderr().lock();
            let _ = err.write_all(&buf);
            let _ = err.flush();
            self.stats.stderr_fallbacks.fetch_add(1, Ordering::Relaxed);
        }
    }

    pub fn flush(&self, timeout: Duration) -> bool {
        let _ = self.current_pid();
        let (ack_tx, ack_rx) = crossbeam_channel::bounded(1);
        let sent = match self.runtime.read() {
            Ok(rt) => rt
                .tx
                .send_timeout(ClientMsg::Flush(ack_tx), timeout)
                .is_ok(),
            Err(_) => false,
        };
        if !sent {
            return false;
        }
        ack_rx.recv_timeout(timeout).unwrap_or(false)
    }

    pub fn close(&self, timeout: Duration) -> bool {
        if self.owner_pid.load(Ordering::Relaxed) != std::process::id() {
            return true;
        }
        let (ack_tx, ack_rx) = crossbeam_channel::bounded(1);
        let ok = if let Ok(rt) = self.runtime.read() {
            if rt
                .tx
                .send_timeout(ClientMsg::Shutdown(ack_tx), timeout)
                .is_ok()
            {
                ack_rx.recv_timeout(timeout).unwrap_or(false)
            } else {
                false
            }
        } else {
            false
        };

        if let Ok(mut rt) = self.runtime.write() {
            if let Some(handle) = rt.handle.take() {
                let _ = handle.join();
            }
        }
        ok
    }

    pub fn stats(&self) -> &Arc<ClientStats> {
        &self.stats
    }
}

impl Drop for AsyncBatchSender {
    fn drop(&mut self) {
        let _ = self.close(Duration::from_millis(500));
    }
}

fn spawn_runtime(
    config: SenderConfig,
    stats: Arc<ClientStats>,
    initial_rules: Vec<SinkRule>,
) -> io::Result<SenderRuntime> {
    let capacity = config.queue_capacity.max(64);
    let (tx, rx) = crossbeam_channel::bounded::<ClientMsg>(capacity);
    let handle = thread::Builder::new()
        .name("fast-logd-sender".to_string())
        .spawn(move || {
            let mut worker = SenderWorker::new(config, stats, initial_rules);
            worker.run(rx);
        })?;
    Ok(SenderRuntime {
        tx,
        handle: Some(handle),
    })
}

#[inline]
pub fn now_millis() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0)
}

enum ClientStream {
    Tcp(TcpStream),
    #[cfg(unix)]
    Unix(std::os::unix::net::UnixStream),
}

impl Read for ClientStream {
    #[inline]
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        match self {
            Self::Tcp(s) => s.read(buf),
            #[cfg(unix)]
            Self::Unix(s) => s.read(buf),
        }
    }
}

impl Write for ClientStream {
    #[inline]
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        match self {
            Self::Tcp(s) => s.write(buf),
            #[cfg(unix)]
            Self::Unix(s) => s.write(buf),
        }
    }

    #[inline]
    fn flush(&mut self) -> io::Result<()> {
        match self {
            Self::Tcp(s) => s.flush(),
            #[cfg(unix)]
            Self::Unix(s) => s.flush(),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum TargetKind {
    DaemonFile,
    Stdout,
    Stderr,
}

impl TargetKind {
    #[inline]
    fn from_target(target: &SinkTarget) -> Self {
        match target {
            SinkTarget::DaemonFile(_) => Self::DaemonFile,
            SinkTarget::Stdout => Self::Stdout,
            SinkTarget::Stderr => Self::Stderr,
        }
    }
}

struct SenderWorker {
    config: SenderConfig,
    stats: Arc<ClientStats>,
    stream: Option<ClientStream>,
    sinks: Vec<SinkRule>,
    registered_specs: Vec<RegisterSinkSpec>,
    tcp_buffers: HashMap<u16, Vec<u8>>,
    tcp_error_fallback: HashMap<u16, Vec<u8>>,
    stdout_buf: Vec<u8>,
    stderr_buf: Vec<u8>,
    json_buf: Vec<u8>,
    plain_buf: Vec<u8>,
    color_buf: Vec<u8>,
    tpl_buf: Vec<u8>,
    total_buffered: usize,
    last_send: Instant,
    next_reconnect_at: Instant,
    backoff: Duration,
    has_connected_once: bool,
}

impl SenderWorker {
    fn new(config: SenderConfig, stats: Arc<ClientStats>, initial_rules: Vec<SinkRule>) -> Self {
        let now = Instant::now();
        let mut registered_specs = Vec::new();
        for rule in &initial_rules {
            if let SinkTarget::DaemonFile(spec) = &rule.target {
                registered_specs.push(spec.clone());
            }
        }
        Self {
            config,
            stats,
            stream: None,
            sinks: initial_rules,
            registered_specs,
            tcp_buffers: HashMap::new(),
            tcp_error_fallback: HashMap::new(),
            stdout_buf: Vec::new(),
            stderr_buf: Vec::new(),
            json_buf: Vec::with_capacity(512),
            plain_buf: Vec::with_capacity(512),
            color_buf: Vec::with_capacity(512),
            tpl_buf: Vec::with_capacity(512),
            total_buffered: 0,
            last_send: now,
            next_reconnect_at: now,
            backoff: Duration::from_millis(50),
            has_connected_once: false,
        }
    }

    fn run(&mut self, rx: Receiver<ClientMsg>) {
        // Connect lazily only when a TCP daemon file sink or default TCP batch is actually used,
        // so pure-console setups open zero sockets and start instantaneously.
        if !self.registered_specs.is_empty() {
            let _ = self.ensure_connected(false);
        }
        let burst_limit = self.config.batch_bytes.saturating_mul(8).max(256 * 1024);

        loop {
            let wait = if self.total_buffered > 0 {
                self.config
                    .flush_interval
                    .saturating_sub(self.last_send.elapsed())
            } else {
                self.config.flush_interval
            };

            match rx.recv_timeout(wait) {
                Ok(msg) => {
                    if self.handle_msg(msg, &rx) {
                        break;
                    }
                    // Flush at `batch_bytes` under normal load, but keep draining up to
                    // `burst_limit` while the queue is still non-empty to cut write syscalls.
                    while self.total_buffered < self.config.batch_bytes
                        || (self.total_buffered < burst_limit && !rx.is_empty())
                    {
                        match rx.try_recv() {
                            Ok(next) => {
                                if self.handle_msg(next, &rx) {
                                    return;
                                }
                            }
                            Err(_) => break,
                        }
                    }
                    if self.total_buffered >= self.config.batch_bytes
                        || self.last_send.elapsed() >= self.config.flush_interval
                    {
                        self.flush_all_buffers(false);
                    }
                }
                Err(RecvTimeoutError::Timeout) => {
                    if self.total_buffered > 0 {
                        self.flush_all_buffers(false);
                    }
                }
                Err(RecvTimeoutError::Disconnected) => {
                    self.flush_all_buffers(true);
                    break;
                }
            }
        }
    }

    fn handle_msg(&mut self, msg: ClientMsg, rx: &Receiver<ClientMsg>) -> bool {
        match msg {
            ClientMsg::RawLine { sink_id, line } => {
                let buf = self.tcp_buf_mut(sink_id);
                let before = buf.len();
                append_raw_line(&line, buf);
                self.total_buffered += buf.len() - before;
                false
            }
            ClientMsg::Structured(entry) => {
                self.route_structured(&entry);
                false
            }
            ClientMsg::Record(entry) => {
                self.route_record(&entry);
                false
            }
            ClientMsg::Event(entry) => {
                self.route_event(&entry);
                false
            }
            ClientMsg::AddSink(rule) => {
                if let SinkTarget::DaemonFile(spec) = &rule.target {
                    self.registered_specs.push(spec.clone());
                    if let Some(stream) = self.stream.as_mut() {
                        if write_register_sink_frame(stream, spec).is_err() {
                            self.stream = None;
                        }
                    }
                }
                self.sinks.push(rule);
                false
            }
            ClientMsg::Flush(ack) => {
                self.drain_ready(rx);
                let ok = self.flush_all_and_sync();
                let _ = ack.send(ok);
                false
            }
            ClientMsg::Shutdown(ack) => {
                self.drain_ready(rx);
                let ok = self.flush_all_and_sync();
                let _ = ack.send(ok);
                true
            }
        }
    }

    fn drain_ready(&mut self, rx: &Receiver<ClientMsg>) {
        while let Ok(msg) = rx.try_recv() {
            match msg {
                ClientMsg::RawLine { sink_id, line } => {
                    let buf = self.tcp_buf_mut(sink_id);
                    let before = buf.len();
                    append_raw_line(&line, buf);
                    self.total_buffered += buf.len() - before;
                }
                ClientMsg::Structured(entry) => self.route_structured(&entry),
                ClientMsg::Record(entry) => self.route_record(&entry),
                ClientMsg::Event(entry) => self.route_event(&entry),
                ClientMsg::AddSink(rule) => {
                    if let SinkTarget::DaemonFile(spec) = &rule.target {
                        self.registered_specs.push(spec.clone());
                        if let Some(stream) = self.stream.as_mut() {
                            if write_register_sink_frame(stream, spec).is_err() {
                                self.stream = None;
                            }
                        }
                    }
                    self.sinks.push(rule);
                }
                ClientMsg::Flush(ack) => {
                    let ok = self.flush_all_and_sync();
                    let _ = ack.send(ok);
                }
                ClientMsg::Shutdown(ack) => {
                    let ok = self.flush_all_and_sync();
                    let _ = ack.send(ok);
                    break;
                }
            }
            if self.total_buffered >= self.config.batch_bytes {
                self.flush_all_buffers(true);
            }
        }
    }

    fn tcp_buf_mut(&mut self, sink_id: u16) -> &mut Vec<u8> {
        let cap = self.config.batch_bytes.max(4096) + 2048;
        self.tcp_buffers
            .entry(sink_id)
            .or_insert_with(|| Vec::with_capacity(cap))
    }

    fn write_to_target(&mut self, kind: TargetKind, sink_id: u16, levelno: u8, bytes: &[u8]) {
        if bytes.is_empty() {
            return;
        }
        match kind {
            TargetKind::DaemonFile => {
                self.tcp_buf_mut(sink_id).extend_from_slice(bytes);
                if self.config.fallback_stderr_on_error && levelno >= 40 {
                    self.tcp_error_fallback
                        .entry(sink_id)
                        .or_default()
                        .extend_from_slice(bytes);
                }
            }
            TargetKind::Stdout => {
                self.stdout_buf.extend_from_slice(bytes);
            }
            TargetKind::Stderr => {
                self.stderr_buf.extend_from_slice(bytes);
            }
        }
        self.total_buffered += bytes.len();
    }

    fn route_structured(&mut self, entry: &StructuredLog) {
        if self.sinks.is_empty() {
            let mut buf = std::mem::take(&mut self.json_buf);
            buf.clear();
            format_structured_json(entry, &mut buf);
            self.write_to_target(TargetKind::DaemonFile, DEFAULT_SINK_ID, entry.levelno, &buf);
            self.json_buf = buf;
            return;
        }

        let mut json_ready = false;
        let mut plain_ready = false;
        let mut color_ready = false;
        let sink_count = self.sinks.len();

        let lookup = |key: &str| -> Option<String> {
            entry
                .fields
                .iter()
                .find(|(k, _)| k == key)
                .map(|(_, v)| v.to_display_string())
        };

        for i in 0..sink_count {
            if !self.sinks[i].matches(entry.levelno, &entry.logger_name) {
                continue;
            }
            let format = self.sinks[i].format;
            let colorize = self.sinks[i].colorize;
            let sink_id = self.sinks[i].sink_id;
            let kind = TargetKind::from_target(&self.sinks[i].target);

            match format {
                FormatStyle::Json => {
                    let mut buf = std::mem::take(&mut self.json_buf);
                    if !json_ready {
                        buf.clear();
                        format_structured_json(entry, &mut buf);
                        json_ready = true;
                    }
                    self.write_to_target(kind, sink_id, entry.levelno, &buf);
                    self.json_buf = buf;
                }
                FormatStyle::Text => {
                    if self.sinks[i].template.is_some() {
                        let mut buf = std::mem::take(&mut self.tpl_buf);
                        buf.clear();
                        if let Some(tpl) = self.sinks[i].template.as_ref() {
                            let ctx = RenderContext {
                                ts_millis: entry.ts_millis,
                                levelno: entry.levelno,
                                levelname: &entry.level,
                                logger_name: &entry.logger_name,
                                lineno: 0,
                                pid: entry.pid,
                                trace_id: &entry.trace_id,
                                message: &entry.message,
                                exc_text: None,
                                extra_lookup: Some(&lookup),
                            };
                            tpl.render_into(&ctx, &mut buf);
                        }
                        self.write_to_target(kind, sink_id, entry.levelno, &buf);
                        self.tpl_buf = buf;
                    } else if colorize {
                        let mut buf = std::mem::take(&mut self.color_buf);
                        if !color_ready {
                            buf.clear();
                            format_structured_text(entry, true, &mut buf);
                            color_ready = true;
                        }
                        self.write_to_target(kind, sink_id, entry.levelno, &buf);
                        self.color_buf = buf;
                    } else {
                        let mut buf = std::mem::take(&mut self.plain_buf);
                        if !plain_ready {
                            buf.clear();
                            format_structured_text(entry, false, &mut buf);
                            plain_ready = true;
                        }
                        self.write_to_target(kind, sink_id, entry.levelno, &buf);
                        self.plain_buf = buf;
                    }
                }
            }
        }
    }

    fn route_record(&mut self, entry: &RecordLog) {
        if self.sinks.is_empty() {
            let mut buf = std::mem::take(&mut self.plain_buf);
            buf.clear();
            format_record_text(entry, false, &mut buf);
            self.write_to_target(TargetKind::DaemonFile, DEFAULT_SINK_ID, entry.levelno, &buf);
            self.plain_buf = buf;
            return;
        }

        // Fast path for the common single-sink setup: format directly into the destination buffer
        // with zero intermediate buffer copy or sink target clone.
        if self.sinks.len() == 1 {
            let sink = &self.sinks[0];
            if !sink.matches(entry.levelno, &entry.logger_name) {
                return;
            }
            let sink_id = sink.sink_id;
            let format = sink.format;
            let colorize = sink.colorize;
            let kind = TargetKind::from_target(&sink.target);
            let needs_fallback = kind == TargetKind::DaemonFile
                && self.config.fallback_stderr_on_error
                && entry.levelno >= 40;
            let cap = self.config.batch_bytes.max(4096) + 2048;
            let dst = match kind {
                TargetKind::DaemonFile => self
                    .tcp_buffers
                    .entry(sink_id)
                    .or_insert_with(|| Vec::with_capacity(cap)),
                TargetKind::Stdout => &mut self.stdout_buf,
                TargetKind::Stderr => &mut self.stderr_buf,
            };
            let before = dst.len();
            match format {
                FormatStyle::Json => format_record_json(entry, dst),
                FormatStyle::Text => {
                    if let Some(tpl) = self.sinks[0].template.as_ref() {
                        let ctx = RenderContext {
                            ts_millis: entry.ts_millis,
                            levelno: entry.levelno,
                            levelname: &entry.levelname,
                            logger_name: &entry.logger_name,
                            lineno: entry.lineno,
                            pid: entry.pid,
                            trace_id: &entry.trace_id,
                            message: &entry.message,
                            exc_text: entry.exc_text.as_deref(),
                            extra_lookup: None,
                        };
                        tpl.render_into(&ctx, dst);
                    } else {
                        format_record_text(entry, colorize, dst);
                    }
                }
            }
            let written = dst.len() - before;
            if needs_fallback && written > 0 {
                let slice = &dst[before..];
                self.tcp_error_fallback
                    .entry(sink_id)
                    .or_default()
                    .extend_from_slice(slice);
            }
            self.total_buffered += written;
            return;
        }

        let mut json_ready = false;
        let mut plain_ready = false;
        let mut color_ready = false;
        let sink_count = self.sinks.len();

        for i in 0..sink_count {
            if !self.sinks[i].matches(entry.levelno, &entry.logger_name) {
                continue;
            }
            let format = self.sinks[i].format;
            let colorize = self.sinks[i].colorize;
            let sink_id = self.sinks[i].sink_id;
            let kind = TargetKind::from_target(&self.sinks[i].target);

            match format {
                FormatStyle::Json => {
                    let mut buf = std::mem::take(&mut self.json_buf);
                    if !json_ready {
                        buf.clear();
                        format_record_json(entry, &mut buf);
                        json_ready = true;
                    }
                    self.write_to_target(kind, sink_id, entry.levelno, &buf);
                    self.json_buf = buf;
                }
                FormatStyle::Text => {
                    if self.sinks[i].template.is_some() {
                        let mut buf = std::mem::take(&mut self.tpl_buf);
                        buf.clear();
                        if let Some(tpl) = self.sinks[i].template.as_ref() {
                            let ctx = RenderContext {
                                ts_millis: entry.ts_millis,
                                levelno: entry.levelno,
                                levelname: &entry.levelname,
                                logger_name: &entry.logger_name,
                                lineno: entry.lineno,
                                pid: entry.pid,
                                trace_id: &entry.trace_id,
                                message: &entry.message,
                                exc_text: entry.exc_text.as_deref(),
                                extra_lookup: None,
                            };
                            tpl.render_into(&ctx, &mut buf);
                        }
                        self.write_to_target(kind, sink_id, entry.levelno, &buf);
                        self.tpl_buf = buf;
                    } else if colorize {
                        let mut buf = std::mem::take(&mut self.color_buf);
                        if !color_ready {
                            buf.clear();
                            format_record_text(entry, true, &mut buf);
                            color_ready = true;
                        }
                        self.write_to_target(kind, sink_id, entry.levelno, &buf);
                        self.color_buf = buf;
                    } else {
                        let mut buf = std::mem::take(&mut self.plain_buf);
                        if !plain_ready {
                            buf.clear();
                            format_record_text(entry, false, &mut buf);
                            plain_ready = true;
                        }
                        self.write_to_target(kind, sink_id, entry.levelno, &buf);
                        self.plain_buf = buf;
                    }
                }
            }
        }
    }

    fn route_event(&mut self, entry: &EventLog) {
        let prepared = PreparedEvent::from_entry(entry);

        if self.sinks.is_empty() {
            let mut buf = std::mem::take(&mut self.json_buf);
            buf.clear();
            format_event_json(entry, &prepared, &mut buf);
            self.write_to_target(TargetKind::DaemonFile, DEFAULT_SINK_ID, entry.levelno, &buf);
            self.json_buf = buf;
            return;
        }

        let mut json_ready = false;
        let mut plain_ready = false;
        let mut color_ready = false;
        let mut display_msg_cache: Option<String> = None;
        let sink_count = self.sinks.len();

        let lookup = |key: &str| -> Option<String> {
            if let Some((_, _, pj)) = prepared.pairs_groups.iter().find(|(k, _, _)| k == key) {
                return Some(pj.clone());
            }
            if let Some((_, _, pc)) = prepared.payload_groups.iter().find(|(k, _, _)| k == key) {
                return Some(pc.clone());
            }
            prepared
                .fields
                .iter()
                .find(|(k, _)| k == key)
                .map(|(_, v)| v.to_display_string())
        };

        for i in 0..sink_count {
            if !self.sinks[i].matches(entry.levelno, &entry.logger_name) {
                continue;
            }
            let format = self.sinks[i].format;
            let colorize = self.sinks[i].colorize;
            let sink_id = self.sinks[i].sink_id;
            let kind = TargetKind::from_target(&self.sinks[i].target);

            match format {
                FormatStyle::Json => {
                    let mut buf = std::mem::take(&mut self.json_buf);
                    if !json_ready {
                        buf.clear();
                        format_event_json(entry, &prepared, &mut buf);
                        json_ready = true;
                    }
                    self.write_to_target(kind, sink_id, entry.levelno, &buf);
                    self.json_buf = buf;
                }
                FormatStyle::Text => {
                    if self.sinks[i].template.is_some() {
                        let msg = display_msg_cache
                            .get_or_insert_with(|| build_event_display_message(entry, &prepared));
                        let mut buf = std::mem::take(&mut self.tpl_buf);
                        buf.clear();
                        if let Some(tpl) = self.sinks[i].template.as_ref() {
                            let ctx = RenderContext {
                                ts_millis: entry.ts_millis,
                                levelno: entry.levelno,
                                levelname: &entry.levelname,
                                logger_name: &entry.logger_name,
                                lineno: 0,
                                pid: entry.pid,
                                trace_id: &entry.trace_id,
                                message: msg,
                                exc_text: entry.exc_text.as_deref(),
                                extra_lookup: Some(&lookup),
                            };
                            tpl.render_into(&ctx, &mut buf);
                        }
                        self.write_to_target(kind, sink_id, entry.levelno, &buf);
                        self.tpl_buf = buf;
                    } else if colorize {
                        let mut buf = std::mem::take(&mut self.color_buf);
                        if !color_ready {
                            buf.clear();
                            format_event_text(entry, &prepared, true, &mut buf);
                            color_ready = true;
                        }
                        self.write_to_target(kind, sink_id, entry.levelno, &buf);
                        self.color_buf = buf;
                    } else {
                        let mut buf = std::mem::take(&mut self.plain_buf);
                        if !plain_ready {
                            buf.clear();
                            format_event_text(entry, &prepared, false, &mut buf);
                            plain_ready = true;
                        }
                        self.write_to_target(kind, sink_id, entry.levelno, &buf);
                        self.plain_buf = buf;
                    }
                }
            }
        }
    }

    fn has_tcp_sinks(&self) -> bool {
        self.sinks.is_empty() || !self.registered_specs.is_empty()
    }

    fn ensure_connected(&mut self, force: bool) -> bool {
        if self.stream.is_some() {
            return true;
        }
        let now = Instant::now();
        if !force && now < self.next_reconnect_at {
            return false;
        }

        // Re-resolve on every connect/reconnect so `file:` addr-files track ephemeral port restarts.
        let endpoint = match resolve_endpoint(&self.config.addr) {
            Ok(ep) => ep,
            Err(_) => {
                self.schedule_backoff();
                return false;
            }
        };

        let mut stream = match endpoint {
            Endpoint::Tcp(addr_str) => {
                let resolved: Option<SocketAddr> =
                    addr_str.to_socket_addrs().ok().and_then(|mut it| it.next());
                let Some(sock_addr) = resolved else {
                    self.schedule_backoff();
                    return false;
                };
                match TcpStream::connect_timeout(&sock_addr, self.config.connect_timeout) {
                    Ok(tcp) => {
                        let _ = tcp.set_nodelay(true);
                        let _ = tcp.set_write_timeout(Some(Duration::from_secs(2)));
                        let _ = tcp.set_read_timeout(Some(Duration::from_secs(2)));
                        ClientStream::Tcp(tcp)
                    }
                    Err(_) => {
                        self.schedule_backoff();
                        return false;
                    }
                }
            }
            Endpoint::Unix(sock_path) => {
                #[cfg(unix)]
                {
                    match std::os::unix::net::UnixStream::connect(&sock_path) {
                        Ok(uds) => {
                            let _ = uds.set_write_timeout(Some(Duration::from_secs(2)));
                            let _ = uds.set_read_timeout(Some(Duration::from_secs(2)));
                            ClientStream::Unix(uds)
                        }
                        Err(_) => {
                            self.schedule_backoff();
                            return false;
                        }
                    }
                }
                #[cfg(not(unix))]
                {
                    let _ = sock_path;
                    self.schedule_backoff();
                    return false;
                }
            }
            Endpoint::AddrFile(_) => {
                self.schedule_backoff();
                return false;
            }
        };

        for spec in &self.registered_specs {
            if write_register_sink_frame(&mut stream, spec).is_err() {
                self.schedule_backoff();
                return false;
            }
        }

        if self.has_connected_once {
            self.stats.reconnects.fetch_add(1, Ordering::Relaxed);
        }
        self.has_connected_once = true;
        self.stream = Some(stream);
        self.backoff = Duration::from_millis(50);
        self.next_reconnect_at = now;
        true
    }

    fn schedule_backoff(&mut self) {
        self.next_reconnect_at = Instant::now() + self.backoff;
        self.backoff = (self.backoff * 2).min(Duration::from_secs(1));
    }

    fn flush_all_buffers(&mut self, force_connect: bool) -> bool {
        let mut all_ok = true;

        if !self.stdout_buf.is_empty() {
            let mut out = io::stdout().lock();
            if out.write_all(&self.stdout_buf).is_ok() {
                let _ = out.flush();
                self.stats.sent_batches.fetch_add(1, Ordering::Relaxed);
                self.stats
                    .sent_bytes
                    .fetch_add(self.stdout_buf.len() as u64, Ordering::Relaxed);
            } else {
                self.stats.send_errors.fetch_add(1, Ordering::Relaxed);
                all_ok = false;
            }
            self.stdout_buf.clear();
        }

        if !self.stderr_buf.is_empty() {
            let mut err = io::stderr().lock();
            if err.write_all(&self.stderr_buf).is_ok() {
                let _ = err.flush();
                self.stats.sent_batches.fetch_add(1, Ordering::Relaxed);
                self.stats
                    .sent_bytes
                    .fetch_add(self.stderr_buf.len() as u64, Ordering::Relaxed);
            } else {
                self.stats.send_errors.fetch_add(1, Ordering::Relaxed);
                all_ok = false;
            }
            self.stderr_buf.clear();
        }

        let sink_ids: Vec<u16> = self
            .tcp_buffers
            .iter()
            .filter_map(|(&id, b)| if b.is_empty() { None } else { Some(id) })
            .collect();

        let mut stderr_fallback_written = false;
        for sink_id in sink_ids {
            let payload = self.tcp_buffers.get_mut(&sink_id).map(std::mem::take);
            let err_backup = self
                .tcp_error_fallback
                .get_mut(&sink_id)
                .map(std::mem::take);
            if let Some(mut buf) = payload {
                let ok = self.send_tcp_batch_with_retry(sink_id, &buf, force_connect);
                if !ok {
                    all_ok = false;
                    if self.config.fallback_stderr_on_error && !stderr_fallback_written {
                        if let Some(err_bytes) = &err_backup {
                            if !err_bytes.is_empty() {
                                let mut err = io::stderr().lock();
                                let _ = err.write_all(err_bytes);
                                let _ = err.flush();
                                self.stats.stderr_fallbacks.fetch_add(1, Ordering::Relaxed);
                                stderr_fallback_written = true;
                            }
                        }
                    }
                }
                buf.clear();
                self.tcp_buffers.insert(sink_id, buf);
            }
            if let Some(mut eb) = err_backup {
                eb.clear();
                self.tcp_error_fallback.insert(sink_id, eb);
            }
        }

        self.total_buffered = 0;
        self.last_send = Instant::now();
        all_ok
    }

    fn flush_all_and_sync(&mut self) -> bool {
        let batches_ok = self.flush_all_buffers(true);
        if !self.has_tcp_sinks() {
            return batches_ok;
        }
        if !batches_ok || !self.ensure_connected(true) {
            return false;
        }
        let Some(stream) = self.stream.as_mut() else {
            return false;
        };
        if write_frame(stream, FRAME_SYNC_REQ, &[]).is_err() || stream.flush().is_err() {
            self.stream = None;
            self.stats.send_errors.fetch_add(1, Ordering::Relaxed);
            return false;
        }
        match read_frame(stream) {
            Ok(Some((FRAME_SYNC_ACK, _))) => true,
            _ => {
                self.stream = None;
                self.stats.send_errors.fetch_add(1, Ordering::Relaxed);
                false
            }
        }
    }

    fn send_tcp_batch_with_retry(
        &mut self,
        sink_id: u16,
        data: &[u8],
        force_connect: bool,
    ) -> bool {
        for attempt in 0..2 {
            if !self.ensure_connected(force_connect || attempt == 1) {
                self.stats.send_errors.fetch_add(1, Ordering::Relaxed);
                return false;
            }
            let Some(stream) = self.stream.as_mut() else {
                return false;
            };
            match write_batch_frame(stream, sink_id, data) {
                Ok(()) => {
                    self.stats.sent_batches.fetch_add(1, Ordering::Relaxed);
                    self.stats
                        .sent_bytes
                        .fetch_add(data.len() as u64, Ordering::Relaxed);
                    return true;
                }
                Err(_) => {
                    self.stream = None;
                    if attempt == 1 {
                        self.stats.send_errors.fetch_add(1, Ordering::Relaxed);
                    }
                }
            }
        }
        false
    }
}

fn append_raw_line(line: &str, buf: &mut Vec<u8>) {
    if line.is_empty() {
        return;
    }
    buf.extend_from_slice(line.as_bytes());
    if !line.ends_with('\n') {
        buf.push(b'\n');
    }
}

struct TsCache {
    human_sec: i64,
    human_prefix: [u8; 20],
    iso_sec: i64,
    iso_prefix: [u8; 20],
    iso_suffix: [u8; 8],
    iso_suffix_len: u8,
}

impl TsCache {
    const fn empty() -> Self {
        Self {
            human_sec: i64::MIN,
            human_prefix: *b"1970-01-01 00:00:00.",
            iso_sec: i64::MIN,
            iso_prefix: *b"1970-01-01T00:00:00.",
            iso_suffix: *b"Z\0\0\0\0\0\0\0",
            iso_suffix_len: 1,
        }
    }
}

thread_local! {
    static TS_CACHE: std::cell::RefCell<TsCache> =
        const { std::cell::RefCell::new(TsCache::empty()) };
}

#[inline]
fn push_u32(buf: &mut Vec<u8>, mut n: u32) {
    let mut tmp = [0u8; 10];
    let mut i = tmp.len();
    loop {
        i -= 1;
        tmp[i] = b'0' + (n % 10) as u8;
        n /= 10;
        if n == 0 {
            break;
        }
    }
    buf.extend_from_slice(&tmp[i..]);
}

#[inline]
fn push_i64(buf: &mut Vec<u8>, n: i64) {
    if n < 0 {
        buf.push(b'-');
    }
    let mut u = n.unsigned_abs();
    let mut tmp = [0u8; 20];
    let mut i = tmp.len();
    loop {
        i -= 1;
        tmp[i] = b'0' + (u % 10) as u8;
        u /= 10;
        if u == 0 {
            break;
        }
    }
    buf.extend_from_slice(&tmp[i..]);
}

#[inline]
fn push_level_padded(buf: &mut Vec<u8>, level: &str) {
    const SPACES: &[u8] = b"        ";
    buf.extend_from_slice(level.as_bytes());
    let char_len = if level.is_ascii() {
        level.len()
    } else {
        level.chars().count()
    };
    if char_len < 8 {
        buf.extend_from_slice(&SPACES[..8 - char_len]);
    }
}

#[inline]
fn push_millis3(buf: &mut Vec<u8>, ms: i64) {
    let m = ms as u32;
    let digits = [
        b'0' + (m / 100) as u8,
        b'0' + ((m / 10) % 10) as u8,
        b'0' + (m % 10) as u8,
    ];
    buf.extend_from_slice(&digits);
}

#[inline]
pub(crate) fn write_ts_iso(ts_millis: i64, buf: &mut Vec<u8>) {
    let sec = ts_millis.div_euclid(1000);
    let ms = ts_millis.rem_euclid(1000);
    TS_CACHE.with(|cell| {
        let mut cache = cell.borrow_mut();
        if cache.iso_sec != sec {
            if let Some(dt) = DateTime::from_timestamp(sec, 0) {
                let s = dt
                    .with_timezone(&Local)
                    .to_rfc3339_opts(SecondsFormat::Secs, true);
                let bytes = s.as_bytes();
                let suffix_len = bytes.len().saturating_sub(19);
                if bytes.len() >= 20 && suffix_len <= cache.iso_suffix.len() {
                    cache.iso_prefix[..19].copy_from_slice(&bytes[..19]);
                    cache.iso_prefix[19] = b'.';
                    cache.iso_suffix[..suffix_len].copy_from_slice(&bytes[19..]);
                    cache.iso_suffix_len = suffix_len as u8;
                    cache.iso_sec = sec;
                } else {
                    if let Some(dt_ms) = DateTime::from_timestamp_millis(ts_millis) {
                        buf.extend_from_slice(
                            dt_ms
                                .with_timezone(&Local)
                                .to_rfc3339_opts(SecondsFormat::Millis, true)
                                .as_bytes(),
                        );
                    } else {
                        buf.extend_from_slice(b"1970-01-01T00:00:00.000Z");
                    }
                    return;
                }
            } else {
                buf.extend_from_slice(b"1970-01-01T00:00:00.000Z");
                return;
            }
        }
        buf.extend_from_slice(&cache.iso_prefix);
        push_millis3(buf, ms);
        buf.extend_from_slice(&cache.iso_suffix[..cache.iso_suffix_len as usize]);
    });
}

#[inline]
pub(crate) fn write_ts_human(ts_millis: i64, buf: &mut Vec<u8>) {
    let sec = ts_millis.div_euclid(1000);
    let ms = ts_millis.rem_euclid(1000);
    TS_CACHE.with(|cell| {
        let mut cache = cell.borrow_mut();
        if cache.human_sec != sec {
            if let Some(dt) = DateTime::from_timestamp(sec, 0) {
                let s = dt
                    .with_timezone(&Local)
                    .format("%Y-%m-%d %H:%M:%S.")
                    .to_string();
                let bytes = s.as_bytes();
                if bytes.len() == 20 {
                    cache.human_prefix.copy_from_slice(bytes);
                    cache.human_sec = sec;
                } else {
                    buf.extend_from_slice(bytes);
                    push_millis3(buf, ms);
                    return;
                }
            } else {
                buf.extend_from_slice(b"1970-01-01 00:00:00.000");
                return;
            }
        }
        buf.extend_from_slice(&cache.human_prefix);
        push_millis3(buf, ms);
    });
}

pub fn format_structured_json(entry: &StructuredLog, buf: &mut Vec<u8>) {
    buf.extend_from_slice(b"{\"ts\":\"");
    write_ts_iso(entry.ts_millis, buf);
    buf.extend_from_slice(b"\",\"level\":");
    let _ = serde_json::to_writer(&mut *buf, &entry.level);
    let _ = write!(buf, ",\"pid\":{}", entry.pid);
    if !entry.trace_id.is_empty() {
        buf.extend_from_slice(b",\"trace_id\":");
        let _ = serde_json::to_writer(&mut *buf, &entry.trace_id);
    }
    buf.extend_from_slice(b",\"logger\":");
    let _ = serde_json::to_writer(&mut *buf, &entry.logger_name);
    buf.extend_from_slice(b",\"msg\":");
    let _ = serde_json::to_writer(&mut *buf, &entry.message);

    for (key, value) in &entry.fields {
        buf.push(b',');
        let _ = serde_json::to_writer(&mut *buf, key);
        buf.push(b':');
        match value {
            FieldValue::Str(s) => {
                let _ = serde_json::to_writer(&mut *buf, s);
            }
            FieldValue::Int(i) => {
                let _ = write!(buf, "{i}");
            }
            FieldValue::Float(f) => {
                if f.is_finite() {
                    let _ = serde_json::to_writer(&mut *buf, f);
                } else {
                    buf.extend_from_slice(b"null");
                }
            }
            FieldValue::Bool(b) => {
                buf.extend_from_slice(if *b { b"true" } else { b"false" });
            }
            FieldValue::Null => {
                buf.extend_from_slice(b"null");
            }
        }
    }
    buf.extend_from_slice(b"}\n");
}

#[inline]
fn level_ansi(levelno: u8) -> &'static str {
    match levelno {
        0..=9 => "\x1b[36m",
        10..=19 => "\x1b[34m",
        20..=24 => "\x1b[1m",
        25..=29 => "\x1b[32m",
        30..=39 => "\x1b[33m",
        40..=49 => "\x1b[31m",
        _ => "\x1b[1;31m",
    }
}

pub fn format_structured_text(entry: &StructuredLog, colorize: bool, buf: &mut Vec<u8>) {
    if colorize {
        let lc = level_ansi(entry.levelno).as_bytes();
        buf.extend_from_slice(b"\x1b[32m");
        write_ts_human(entry.ts_millis, buf);
        buf.extend_from_slice(b"\x1b[0m | ");
        buf.extend_from_slice(lc);
        push_level_padded(buf, &entry.level);
        buf.extend_from_slice(b"\x1b[0m | \x1b[2mpid=");
        push_u32(buf, entry.pid);
        buf.extend_from_slice(b"\x1b[0m | ");
        if !entry.trace_id.is_empty() {
            buf.extend_from_slice(b"\x1b[36mtrace=");
            buf.extend_from_slice(entry.trace_id.as_bytes());
            buf.extend_from_slice(b"\x1b[0m | ");
        }
        buf.extend_from_slice(b"\x1b[36m");
        buf.extend_from_slice(entry.logger_name.as_bytes());
        buf.extend_from_slice(b"\x1b[0m - ");
        buf.extend_from_slice(lc);
        buf.extend_from_slice(entry.message.as_bytes());
        buf.extend_from_slice(b"\x1b[0m");
    } else {
        write_ts_human(entry.ts_millis, buf);
        buf.extend_from_slice(b" | ");
        push_level_padded(buf, &entry.level);
        buf.extend_from_slice(b" | pid=");
        push_u32(buf, entry.pid);
        buf.extend_from_slice(b" | ");
        if !entry.trace_id.is_empty() {
            buf.extend_from_slice(b"trace=");
            buf.extend_from_slice(entry.trace_id.as_bytes());
            buf.extend_from_slice(b" | ");
        }
        buf.extend_from_slice(entry.logger_name.as_bytes());
        buf.extend_from_slice(b" - ");
        buf.extend_from_slice(entry.message.as_bytes());
    }
    for (k, v) in &entry.fields {
        buf.push(b' ');
        buf.extend_from_slice(k.as_bytes());
        buf.push(b'=');
        match v {
            FieldValue::Str(s) => buf.extend_from_slice(s.as_bytes()),
            FieldValue::Int(i) => push_i64(buf, *i),
            FieldValue::Float(f) => {
                let _ = write!(buf, "{f}");
            }
            FieldValue::Bool(b) => {
                buf.extend_from_slice(if *b { b"true" } else { b"false" });
            }
            FieldValue::Null => buf.extend_from_slice(b"null"),
        }
    }
    buf.push(b'\n');
}

pub fn format_record_text(entry: &RecordLog, colorize: bool, buf: &mut Vec<u8>) {
    let msg = if entry.exc_text.is_some() {
        entry.message.trim_end_matches(['\r', '\n'])
    } else {
        entry.message.as_str()
    };
    if colorize {
        let lc = level_ansi(entry.levelno).as_bytes();
        buf.extend_from_slice(b"\x1b[32m");
        write_ts_human(entry.ts_millis, buf);
        buf.extend_from_slice(b"\x1b[0m | ");
        buf.extend_from_slice(lc);
        push_level_padded(buf, &entry.levelname);
        buf.extend_from_slice(b"\x1b[0m | \x1b[2mpid=");
        push_u32(buf, entry.pid);
        buf.extend_from_slice(b"\x1b[0m | ");
        if !entry.trace_id.is_empty() {
            buf.extend_from_slice(b"\x1b[36mtrace=");
            buf.extend_from_slice(entry.trace_id.as_bytes());
            buf.extend_from_slice(b"\x1b[0m | ");
        }
        buf.extend_from_slice(b"\x1b[36m");
        buf.extend_from_slice(entry.logger_name.as_bytes());
        if entry.lineno > 0 {
            buf.push(b':');
            push_u32(buf, entry.lineno);
        }
        buf.extend_from_slice(b"\x1b[0m - ");
        buf.extend_from_slice(lc);
        buf.extend_from_slice(msg.as_bytes());
        buf.extend_from_slice(b"\x1b[0m");
    } else {
        write_ts_human(entry.ts_millis, buf);
        buf.extend_from_slice(b" | ");
        push_level_padded(buf, &entry.levelname);
        buf.extend_from_slice(b" | pid=");
        push_u32(buf, entry.pid);
        buf.extend_from_slice(b" | ");
        if !entry.trace_id.is_empty() {
            buf.extend_from_slice(b"trace=");
            buf.extend_from_slice(entry.trace_id.as_bytes());
            buf.extend_from_slice(b" | ");
        }
        buf.extend_from_slice(entry.logger_name.as_bytes());
        if entry.lineno > 0 {
            buf.push(b':');
            push_u32(buf, entry.lineno);
        }
        buf.extend_from_slice(b" - ");
        buf.extend_from_slice(msg.as_bytes());
    }
    if let Some(exc) = &entry.exc_text {
        if !exc.is_empty() {
            buf.push(b'\n');
            buf.extend_from_slice(exc.as_bytes());
        }
    }
    if !buf.ends_with(b"\n") {
        buf.push(b'\n');
    }
}

pub fn format_record_json(entry: &RecordLog, buf: &mut Vec<u8>) {
    buf.extend_from_slice(b"{\"ts\":\"");
    write_ts_iso(entry.ts_millis, buf);
    buf.extend_from_slice(b"\",\"level\":");
    let _ = serde_json::to_writer(&mut *buf, &entry.levelname);
    let _ = write!(buf, ",\"pid\":{}", entry.pid);
    if !entry.trace_id.is_empty() {
        buf.extend_from_slice(b",\"trace_id\":");
        let _ = serde_json::to_writer(&mut *buf, &entry.trace_id);
    }
    buf.extend_from_slice(b",\"logger\":");
    let _ = serde_json::to_writer(&mut *buf, &entry.logger_name);
    let _ = write!(buf, ",\"line\":{},\"msg\":", entry.lineno);
    let _ = serde_json::to_writer(&mut *buf, &entry.message);
    if let Some(exc) = &entry.exc_text {
        if !exc.is_empty() {
            buf.extend_from_slice(b",\"exc\":");
            let _ = serde_json::to_writer(&mut *buf, exc);
        }
    }
    buf.extend_from_slice(b"}\n");
}

type PreparedPairsGroup = (String, Vec<(String, String)>, String);
type PreparedPayloadGroup = (String, ProcessedPayload, String);

struct PreparedEvent {
    fields: Vec<(String, FieldValue)>,
    pairs_groups: Vec<PreparedPairsGroup>,
    payload_groups: Vec<PreparedPayloadGroup>,
}

impl PreparedEvent {
    fn from_entry(entry: &EventLog) -> Self {
        let fields = entry
            .fields
            .iter()
            .map(|(k, v)| {
                if key_matches_redact(k, &entry.redact_keys) {
                    (k.clone(), FieldValue::Str(entry.redact_mask.to_string()))
                } else if !entry.redact_keys.is_empty()
                    && entry.redact_url_fields.iter().any(|uf| uf == k)
                {
                    if let FieldValue::Str(s) = v {
                        (
                            k.clone(),
                            FieldValue::Str(redact_url_str(
                                s,
                                &entry.redact_keys,
                                &entry.redact_mask,
                            )),
                        )
                    } else {
                        (k.clone(), v.clone())
                    }
                } else {
                    (k.clone(), v.clone())
                }
            })
            .collect();

        let mut pairs_groups = Vec::with_capacity(entry.raw_pairs_groups.len());
        for (key, raw_pairs) in &entry.raw_pairs_groups {
            if key.is_empty() || raw_pairs.is_empty() {
                continue;
            }
            let masked = redact_raw_pairs(raw_pairs, &entry.redact_keys, &entry.redact_mask);
            let mut out = Vec::with_capacity(masked.len() * 32);
            write_pairs_json_object(&masked, &mut out);
            let compact = String::from_utf8(out).unwrap_or_default();
            pairs_groups.push((key.as_ref().to_string(), masked, compact));
        }

        let mut payload_groups = Vec::with_capacity(entry.raw_payload_groups.len());
        for (key, raw_bytes, max_bytes) in &entry.raw_payload_groups {
            if key.is_empty() || raw_bytes.is_empty() {
                continue;
            }
            let processed = process_raw_payload(
                raw_bytes,
                *max_bytes,
                &entry.redact_keys,
                &entry.redact_mask,
            );
            let compact = processed.to_compact_string();
            payload_groups.push((key.as_ref().to_string(), processed, compact));
        }

        Self {
            fields,
            pairs_groups,
            payload_groups,
        }
    }
}

fn write_pairs_json_object(items: &[(String, String)], buf: &mut Vec<u8>) {
    buf.push(b'{');
    for (idx, (k, v)) in items.iter().enumerate() {
        if idx > 0 {
            buf.push(b',');
        }
        let _ = serde_json::to_writer(&mut *buf, k);
        buf.push(b':');
        let _ = serde_json::to_writer(&mut *buf, v);
    }
    buf.push(b'}');
}

fn build_event_display_message(entry: &EventLog, prepared: &PreparedEvent) -> String {
    let mut out = if entry.exc_text.is_some() {
        entry.message.trim_end_matches(['\r', '\n']).to_string()
    } else {
        entry.message.clone()
    };
    if entry.include_fields_in_text {
        for (k, v) in &prepared.fields {
            out.push(' ');
            out.push_str(k);
            out.push('=');
            out.push_str(&v.to_display_string());
        }
    }
    for (key, _, pj) in &prepared.pairs_groups {
        out.push(' ');
        out.push_str(key);
        out.push('=');
        out.push_str(pj);
    }
    for (key, _, pc) in &prepared.payload_groups {
        out.push(' ');
        out.push_str(key);
        out.push('=');
        out.push_str(pc);
    }
    out
}

fn format_event_text(
    entry: &EventLog,
    prepared: &PreparedEvent,
    colorize: bool,
    buf: &mut Vec<u8>,
) {
    let display_msg = build_event_display_message(entry, prepared);
    if colorize {
        let lc = level_ansi(entry.levelno);
        buf.extend_from_slice(b"\x1b[32m");
        write_ts_human(entry.ts_millis, buf);
        let _ = write!(
            buf,
            "\x1b[0m | {lc}{:<8}\x1b[0m | \x1b[2mpid={}\x1b[0m | ",
            entry.levelname, entry.pid
        );
        if !entry.trace_id.is_empty() {
            let _ = write!(buf, "\x1b[36mtrace={}\x1b[0m | ", entry.trace_id);
        }
        let _ = write!(
            buf,
            "\x1b[36m{}\x1b[0m - {lc}{display_msg}\x1b[0m",
            entry.logger_name
        );
    } else {
        write_ts_human(entry.ts_millis, buf);
        let _ = write!(buf, " | {:<8} | pid={} | ", entry.levelname, entry.pid);
        if !entry.trace_id.is_empty() {
            let _ = write!(buf, "trace={} | ", entry.trace_id);
        }
        let _ = write!(buf, "{} - {display_msg}", entry.logger_name);
    }
    if let Some(exc) = &entry.exc_text {
        if !exc.is_empty() {
            buf.push(b'\n');
            buf.extend_from_slice(exc.as_bytes());
        }
    }
    if !buf.ends_with(b"\n") {
        buf.push(b'\n');
    }
}

fn format_event_json(entry: &EventLog, prepared: &PreparedEvent, buf: &mut Vec<u8>) {
    buf.extend_from_slice(b"{\"ts\":\"");
    write_ts_iso(entry.ts_millis, buf);
    buf.extend_from_slice(b"\",\"level\":");
    let _ = serde_json::to_writer(&mut *buf, &entry.levelname);
    let _ = write!(buf, ",\"pid\":{}", entry.pid);
    if !entry.trace_id.is_empty() {
        buf.extend_from_slice(b",\"trace_id\":");
        let _ = serde_json::to_writer(&mut *buf, &entry.trace_id);
    }
    buf.extend_from_slice(b",\"logger\":");
    let _ = serde_json::to_writer(&mut *buf, &entry.logger_name);
    buf.extend_from_slice(b",\"msg\":");
    let _ = serde_json::to_writer(&mut *buf, &entry.message);

    for (key, value) in &prepared.fields {
        buf.push(b',');
        let _ = serde_json::to_writer(&mut *buf, key);
        buf.push(b':');
        match value {
            FieldValue::Str(s) => {
                let _ = serde_json::to_writer(&mut *buf, s);
            }
            FieldValue::Int(i) => {
                let _ = write!(buf, "{i}");
            }
            FieldValue::Float(f) => {
                if f.is_finite() {
                    let _ = serde_json::to_writer(&mut *buf, f);
                } else {
                    buf.extend_from_slice(b"null");
                }
            }
            FieldValue::Bool(b) => {
                buf.extend_from_slice(if *b { b"true" } else { b"false" });
            }
            FieldValue::Null => {
                buf.extend_from_slice(b"null");
            }
        }
    }

    for (key, items, _) in &prepared.pairs_groups {
        buf.push(b',');
        let _ = serde_json::to_writer(&mut *buf, key);
        buf.push(b':');
        write_pairs_json_object(items, buf);
    }

    for (key, payload, _) in &prepared.payload_groups {
        buf.push(b',');
        let _ = serde_json::to_writer(&mut *buf, key);
        buf.push(b':');
        match payload {
            ProcessedPayload::Json(v) => {
                let _ = serde_json::to_writer(&mut *buf, v);
            }
            ProcessedPayload::Text(s) => {
                let _ = serde_json::to_writer(&mut *buf, s);
            }
        }
    }

    if let Some(exc) = &entry.exc_text {
        if !exc.is_empty() {
            buf.extend_from_slice(b",\"exc\":");
            let _ = serde_json::to_writer(&mut *buf, exc);
        }
    }
    buf.extend_from_slice(b"}\n");
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn format_record_text_handles_trace_lineno_colorize_and_exception() {
        let entry = RecordLog {
            ts_millis: 1_766_000_000_123,
            levelno: 40,
            levelname: "ERROR".into(),
            logger_name: "app.api".into(),
            lineno: 0,
            pid: 777,
            trace_id: "tx-abc".to_string(),
            message: "boom\r\n".to_string(),
            exc_text: Some("ValueError: bad".to_string()),
        };

        let mut plain = Vec::new();
        format_record_text(&entry, false, &mut plain);
        let plain_s = String::from_utf8(plain).unwrap();
        assert!(plain_s
            .contains("| ERROR    | pid=777 | trace=tx-abc | app.api - boom\nValueError: bad\n"));
        assert!(!plain_s.contains("app.api:0"));
        assert!(!plain_s.contains("\x1b["));

        let mut colored = Vec::new();
        format_record_text(&entry, true, &mut colored);
        let colored_s = String::from_utf8(colored).unwrap();
        assert!(colored_s.contains("\x1b[31m"));
        assert!(colored_s.contains("pid=777\x1b[0m | \x1b[36mtrace=tx-abc"));
    }

    #[test]
    fn format_record_and_structured_json_produce_valid_jsonl() {
        let rec = RecordLog {
            ts_millis: 1_766_000_000_000,
            levelno: 20,
            levelname: "INFO".into(),
            logger_name: "svc.core".into(),
            lineno: 55,
            pid: 12,
            trace_id: String::new(),
            message: "hello \"json\"".to_string(),
            exc_text: None,
        };
        let mut rbuf = Vec::new();
        format_record_json(&rec, &mut rbuf);
        let rv: serde_json::Value = serde_json::from_slice(&rbuf).unwrap();
        assert_eq!(rv["level"], "INFO");
        assert_eq!(rv["logger"], "svc.core");
        assert_eq!(rv["line"], 55);
        assert_eq!(rv["msg"], "hello \"json\"");
        assert!(rv.get("trace_id").is_none());

        let st = StructuredLog {
            ts_millis: 1_766_000_000_000,
            levelno: 20,
            level: "INFO".into(),
            logger_name: "svc.pay".into(),
            pid: 12,
            trace_id: "tr-1".to_string(),
            message: "paid".to_string(),
            fields: vec![
                ("amount".to_string(), FieldValue::Float(19.99)),
                ("nan_val".to_string(), FieldValue::Float(f64::NAN)),
                ("retries".to_string(), FieldValue::Int(2)),
                ("ok".to_string(), FieldValue::Bool(true)),
                ("note".to_string(), FieldValue::Null),
            ],
        };
        let mut sbuf = Vec::new();
        format_structured_json(&st, &mut sbuf);
        let sv: serde_json::Value = serde_json::from_slice(&sbuf).unwrap();
        assert_eq!(sv["trace_id"], "tr-1");
        assert_eq!(sv["amount"], 19.99);
        assert!(sv["nan_val"].is_null());
        assert_eq!(sv["retries"], 2);
        assert_eq!(sv["ok"], true);
        assert!(sv["note"].is_null());
    }

    #[test]
    fn format_event_redacts_fields_pairs_and_payload_in_json_and_text() {
        let ev = EventLog {
            ts_millis: 1_766_000_000_123,
            levelno: 20,
            levelname: "INFO".into(),
            logger_name: "asgi.access".into(),
            pid: 99,
            trace_id: "req-42".to_string(),
            message: "POST /login 200 1.50ms".to_string(),
            fields: vec![
                ("status".to_string(), FieldValue::Int(200)),
                (
                    "api_key".to_string(),
                    FieldValue::Str("secret-k".to_string()),
                ),
                (
                    "url".to_string(),
                    FieldValue::Str(
                        "https://api.example.com/pay?api_key=sk_123&order=7".to_string(),
                    ),
                ),
            ],
            include_fields_in_text: false,
            raw_pairs_groups: vec![
                (
                    "headers".into(),
                    vec![
                        (b"authorization".to_vec(), b"Bearer xyz".to_vec()),
                        (b"user-agent".to_vec(), b"pytest".to_vec()),
                    ],
                ),
                (
                    "response_headers".into(),
                    vec![(b"set-cookie".to_vec(), b"sid=secret".to_vec())],
                ),
            ],
            raw_payload_groups: vec![
                (
                    "body".into(),
                    br#"{"user":"alice","password":"p@ss"}"#.to_vec(),
                    0,
                ),
                (
                    "response_body".into(),
                    br#"{"ok":true,"access_token":"tok-999"}"#.to_vec(),
                    0,
                ),
            ],
            redact_url_fields: vec!["url".to_string()],
            redact_keys: Arc::from([
                "authorization".to_string(),
                "password".to_string(),
                "api_key".to_string(),
                "cookie".to_string(),
                "token".to_string(),
            ]),
            redact_mask: Arc::from("******"),
            exc_text: None,
        };
        let prep = PreparedEvent::from_entry(&ev);

        let mut jbuf = Vec::new();
        format_event_json(&ev, &prep, &mut jbuf);
        let jv: serde_json::Value = serde_json::from_slice(&jbuf).unwrap();
        assert_eq!(jv["status"], 200);
        assert_eq!(jv["api_key"], "******");
        assert_eq!(
            jv["url"],
            "https://api.example.com/pay?api_key=******&order=7"
        );
        assert_eq!(jv["headers"]["authorization"], "******");
        assert_eq!(jv["headers"]["user-agent"], "pytest");
        assert_eq!(jv["response_headers"]["set-cookie"], "******");
        assert_eq!(jv["body"]["user"], "alice");
        assert_eq!(jv["body"]["password"], "******");
        assert_eq!(jv["response_body"]["ok"], true);
        assert_eq!(jv["response_body"]["access_token"], "******");

        let mut tbuf = Vec::new();
        format_event_text(&ev, &prep, false, &mut tbuf);
        let ts = String::from_utf8(tbuf).unwrap();
        assert!(ts
            .contains("| INFO     | pid=99 | trace=req-42 | asgi.access - POST /login 200 1.50ms"));
        assert!(!ts.contains("Bearer xyz"));
        assert!(!ts.contains("p@ss"));
        assert!(!ts.contains("tok-999"));
        assert!(!ts.contains("sid=secret"));
        assert!(ts.contains("headers={\"authorization\":\"******\",\"user-agent\":\"pytest\"}"));
        assert!(ts.contains("response_headers={\"set-cookie\":\"******\"}"));
        assert!(
            ts.contains("body={\"password\":\"******\",\"user\":\"alice\"}")
                || ts.contains("body={\"user\":\"alice\",\"password\":\"******\"}")
        );
        assert!(
            ts.contains("response_body={\"access_token\":\"******\",\"ok\":true}")
                || ts.contains("response_body={\"ok\":true,\"access_token\":\"******\"}")
        );
    }

    #[test]
    fn ts_cache_matches_chrono_across_seconds_and_millis() {
        let base_ms = 1_797_644_926_000i64;
        let samples = [
            base_ms,
            base_ms + 7,
            base_ms + 123,
            base_ms + 999,
            base_ms + 1000,
            base_ms + 1005,
            base_ms - 1,
            -1,
            -1001,
        ];
        for ts_ms in samples {
            let expected_dt = DateTime::from_timestamp_millis(ts_ms)
                .unwrap()
                .with_timezone(&Local);
            let expected_human = expected_dt.format("%Y-%m-%d %H:%M:%S%.3f").to_string();
            let expected_iso = expected_dt.to_rfc3339_opts(SecondsFormat::Millis, true);

            let mut hbuf = Vec::new();
            write_ts_human(ts_ms, &mut hbuf);
            assert_eq!(
                String::from_utf8(hbuf).unwrap(),
                expected_human,
                "human mismatch at {ts_ms}"
            );

            let mut ibuf = Vec::new();
            write_ts_iso(ts_ms, &mut ibuf);
            assert_eq!(
                String::from_utf8(ibuf).unwrap(),
                expected_iso,
                "iso mismatch at {ts_ms}"
            );
        }
    }

    #[test]
    fn blocking_enqueue_record_delivers_all_messages_under_small_queue() {
        let sender = AsyncBatchSender::spawn(SenderConfig {
            addr: "127.0.0.1:1".to_string(),
            queue_capacity: 64,
            batch_bytes: 4096,
            flush_interval: Duration::from_millis(5),
            connect_timeout: Duration::from_millis(100),
            fallback_stderr_on_error: false,
        })
        .unwrap();
        // Register an INFO stdout sink so DEBUG records exercise full routing without printing or connecting.
        sender.add_sink(
            SinkTarget::Stdout,
            20,
            vec![],
            FormatStyle::Text,
            false,
            None,
        );
        let total = 2_000u64;
        for i in 0..total {
            assert!(sender.enqueue_record(RecordLog {
                ts_millis: now_millis(),
                levelno: 10,
                levelname: "DEBUG".into(),
                logger_name: "bp.test".into(),
                lineno: i as u32,
                pid: std::process::id(),
                trace_id: String::new(),
                message: format!("msg={i}"),
                exc_text: None,
            }));
        }
        assert!(sender.close(Duration::from_secs(5)));
        assert_eq!(sender.stats().enqueued.load(Ordering::Relaxed), total);
        assert_eq!(sender.stats().dropped.load(Ordering::Relaxed), 0);
    }
}
