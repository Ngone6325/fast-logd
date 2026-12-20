use std::collections::HashSet;
use std::sync::atomic::{AtomicBool, AtomicU8, Ordering};
use std::sync::RwLock;

use fast_logd_protocol::RegisterSinkSpec;

use crate::template::CompiledTemplate;

/// Output serialization format for a sink.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FormatStyle {
    /// Human-readable single-line format (default or precompiled custom `format` template).
    Text,
    /// Structured JSON Lines (JSONL).
    Json,
}

/// Destination target for a configured sink rule.
#[derive(Debug, Clone)]
pub enum SinkTarget {
    /// Routed over TCP to `fast-logd`'s exclusive single-writer for `spec.path`.
    DaemonFile(RegisterSinkSpec),
    /// Batched non-blocking write to stdout on the Rust background thread.
    Stdout,
    /// Batched non-blocking write to stderr on the Rust background thread.
    Stderr,
}

/// Per-sink filtering & formatting rule evaluated off the GIL (with fast-path pre-check on caller thread).
#[derive(Debug, Clone)]
pub struct SinkRule {
    pub sink_id: u16,
    pub target: SinkTarget,
    pub min_level: u8,
    pub excluded_exact: HashSet<String>,
    pub excluded_prefixes: Vec<String>,
    pub format: FormatStyle,
    pub colorize: bool,
    pub template: Option<CompiledTemplate>,
}

impl SinkRule {
    pub fn new(
        sink_id: u16,
        target: SinkTarget,
        min_level: u8,
        filters: Vec<String>,
        format: FormatStyle,
        colorize: bool,
        template: Option<CompiledTemplate>,
    ) -> Self {
        let mut excluded_exact = HashSet::with_capacity(filters.len());
        let mut excluded_prefixes = Vec::with_capacity(filters.len());
        for f in filters {
            if f.is_empty() {
                continue;
            }
            excluded_prefixes.push(format!("{f}."));
            excluded_exact.insert(f);
        }
        Self {
            sink_id,
            target,
            min_level,
            excluded_exact,
            excluded_prefixes,
            format,
            colorize,
            template,
        }
    }

    #[inline]
    pub fn matches(&self, levelno: u8, logger_name: &str) -> bool {
        if levelno < self.min_level {
            return false;
        }
        if self.excluded_exact.is_empty() {
            return true;
        }
        if self.excluded_exact.contains(logger_name) {
            return false;
        }
        for prefix in &self.excluded_prefixes {
            if logger_name.starts_with(prefix.as_str()) {
                return false;
            }
        }
        true
    }
}

/// Shared fast-path filter table checked on the Python caller thread before queueing.
pub struct FilterIndex {
    min_level: AtomicU8,
    has_custom_sinks: AtomicBool,
    has_filters: AtomicBool,
    has_json_sink: AtomicBool,
    needs_event_fields: AtomicBool,
    rules: RwLock<Vec<SinkRule>>,
}

impl Default for FilterIndex {
    fn default() -> Self {
        Self {
            min_level: AtomicU8::new(0),
            has_custom_sinks: AtomicBool::new(false),
            has_filters: AtomicBool::new(false),
            has_json_sink: AtomicBool::new(false),
            needs_event_fields: AtomicBool::new(false),
            rules: RwLock::new(Vec::new()),
        }
    }
}

impl FilterIndex {
    pub fn add_rule(&self, rule: SinkRule) {
        if let Ok(mut guard) = self.rules.write() {
            if !rule.excluded_exact.is_empty() {
                self.has_filters.store(true, Ordering::Relaxed);
            }
            if rule.format == FormatStyle::Json {
                self.has_json_sink.store(true, Ordering::Release);
                self.needs_event_fields.store(true, Ordering::Release);
            } else if rule
                .template
                .as_ref()
                .is_some_and(CompiledTemplate::uses_extra)
            {
                self.needs_event_fields.store(true, Ordering::Release);
            }
            guard.push(rule);
            let min = guard.iter().map(|r| r.min_level).min().unwrap_or(0);
            self.min_level.store(min, Ordering::Relaxed);
            self.has_custom_sinks.store(true, Ordering::Release);
        }
    }

    /// Return `true` if no sinks are registered yet (default falls back to JSON) or any sink is JSONL.
    #[inline]
    pub fn has_structured_sink(&self) -> bool {
        !self.has_custom_sinks.load(Ordering::Acquire) || self.has_json_sink.load(Ordering::Acquire)
    }

    /// Return `true` if any sink may inspect `EventLog.fields` (default JSON fallback, JSONL sink,
    /// or custom text template referencing `{extra[...]}`).
    #[inline]
    pub fn needs_event_fields(&self) -> bool {
        !self.has_custom_sinks.load(Ordering::Acquire)
            || self.needs_event_fields.load(Ordering::Acquire)
    }

    /// Clone all registered rules (used to replay sink setup after a Linux `fork()`).
    pub fn snapshot_rules(&self) -> Vec<SinkRule> {
        self.rules.read().map(|g| g.clone()).unwrap_or_default()
    }

    #[inline]
    pub fn min_level(&self) -> u8 {
        self.min_level.load(Ordering::Relaxed)
    }

    #[inline]
    pub fn accepts_any(&self, levelno: u8, logger_name: &str) -> bool {
        if levelno < self.min_level.load(Ordering::Relaxed) {
            return false;
        }
        if !self.has_custom_sinks.load(Ordering::Acquire) {
            return true;
        }
        if !self.has_filters.load(Ordering::Relaxed) {
            return true;
        }
        if let Ok(guard) = self.rules.read() {
            return guard.iter().any(|r| r.matches(levelno, logger_name));
        }
        true
    }
}

/// Convert Python / Loguru level name to standard numeric level.
pub fn parse_level_name(level: &str) -> u8 {
    match level.trim().to_ascii_uppercase().as_str() {
        "TRACE" => 5,
        "DEBUG" => 10,
        "INFO" => 20,
        "SUCCESS" => 25,
        "WARN" | "WARNING" => 30,
        "ERROR" => 40,
        "CRITICAL" | "FATAL" => 50,
        other => other.parse::<u8>().unwrap_or(20),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sink_rule_filters_exact_and_prefix_children() {
        let rule = SinkRule::new(
            1,
            SinkTarget::Stdout,
            20,
            vec![
                "sqlalchemy.engine".to_string(),
                "uvicorn.access".to_string(),
            ],
            FormatStyle::Text,
            false,
            None,
        );
        assert!(!rule.matches(10, "app.orders"));
        assert!(rule.matches(20, "app.orders"));
        assert!(!rule.matches(20, "sqlalchemy.engine"));
        assert!(!rule.matches(40, "sqlalchemy.engine.Engine"));
        assert!(!rule.matches(20, "uvicorn.access"));
        assert!(rule.matches(20, "uvicorn.error"));
    }

    #[test]
    fn parse_level_name_covers_aliases_and_numeric_values() {
        assert_eq!(parse_level_name("trace"), 5);
        assert_eq!(parse_level_name("DEBUG"), 10);
        assert_eq!(parse_level_name("info"), 20);
        assert_eq!(parse_level_name("SUCCESS"), 25);
        assert_eq!(parse_level_name("warn"), 30);
        assert_eq!(parse_level_name("WARNING"), 30);
        assert_eq!(parse_level_name("ERROR"), 40);
        assert_eq!(parse_level_name("fatal"), 50);
        assert_eq!(parse_level_name("CRITICAL"), 50);
        assert_eq!(parse_level_name("35"), 35);
        assert_eq!(parse_level_name("unknown"), 20);
    }

    #[test]
    fn filter_index_combines_min_level_and_per_sink_exclusions() {
        let index = FilterIndex::default();
        // Before any sink is registered, everything passes.
        assert!(index.accepts_any(10, "any.logger"));

        index.add_rule(SinkRule::new(
            1,
            SinkTarget::Stdout,
            20,
            vec!["sqlalchemy.engine".to_string()],
            FormatStyle::Text,
            false,
            None,
        ));
        index.add_rule(SinkRule::new(
            2,
            SinkTarget::Stderr,
            40,
            vec![],
            FormatStyle::Text,
            false,
            None,
        ));

        assert_eq!(index.min_level(), 20);
        assert!(!index.accepts_any(10, "app.orders"));
        assert!(index.accepts_any(20, "app.orders"));
        // Excluded by INFO sink, below ERROR sink -> rejected.
        assert!(!index.accepts_any(20, "sqlalchemy.engine.Engine"));
        // Accepted by ERROR sink -> passes!
        assert!(index.accepts_any(40, "sqlalchemy.engine.Engine"));
        assert_eq!(index.snapshot_rules().len(), 2);
    }

    #[test]
    fn filter_index_tracks_structured_sink_and_extra_template_fields() {
        let index = FilterIndex::default();
        // Zero sinks falls back to JSON formatting, so both flags must be true.
        assert!(index.has_structured_sink());
        assert!(index.needs_event_fields());

        // Plain text sink needs neither JSON nor extra fields.
        index.add_rule(SinkRule::new(
            1,
            SinkTarget::Stdout,
            20,
            vec![],
            FormatStyle::Text,
            false,
            None,
        ));
        assert!(!index.has_structured_sink());
        assert!(!index.needs_event_fields());

        // Custom text template without `{extra[...]}` still needs neither.
        index.add_rule(SinkRule::new(
            2,
            SinkTarget::Stdout,
            20,
            vec![],
            FormatStyle::Text,
            false,
            Some(CompiledTemplate::compile("{level} - {message}", false)),
        ));
        assert!(!index.has_structured_sink());
        assert!(!index.needs_event_fields());

        // Custom text template referencing `{extra[...]}` flips `needs_event_fields` only.
        index.add_rule(SinkRule::new(
            3,
            SinkTarget::Stdout,
            20,
            vec![],
            FormatStyle::Text,
            false,
            Some(CompiledTemplate::compile(
                "{level} {extra[method]} - {message}",
                false,
            )),
        ));
        assert!(!index.has_structured_sink());
        assert!(index.needs_event_fields());

        // Adding a JSON sink flips `has_structured_sink` too.
        index.add_rule(SinkRule::new(
            4,
            SinkTarget::Stdout,
            20,
            vec![],
            FormatStyle::Json,
            false,
            None,
        ));
        assert!(index.has_structured_sink());
        assert!(index.needs_event_fields());
    }
}
