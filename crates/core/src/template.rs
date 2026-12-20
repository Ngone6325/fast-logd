use std::io::Write;

use chrono::{DateTime, Local};

/// Alignment specification parsed from `{field:<8}`, `{field: <8}`, `{field:>6}`, `{field:^10}`.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct AlignSpec {
    pub align: Align,
    pub width: usize,
    pub fill: char,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum Align {
    #[default]
    None,
    Left,
    Right,
    Center,
}

/// ANSI style codes corresponding to Loguru markup tags (`<green>`, `<level>`, `</...>`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AnsiStyle {
    Reset,
    Bold,
    Dim,
    Black,
    Red,
    Green,
    Yellow,
    Blue,
    Magenta,
    Cyan,
    White,
    LevelColor,
}

impl AnsiStyle {
    fn as_bytes(self, levelno: u8) -> &'static [u8] {
        match self {
            Self::Reset => b"\x1b[0m",
            Self::Bold => b"\x1b[1m",
            Self::Dim => b"\x1b[2m",
            Self::Black => b"\x1b[30m",
            Self::Red => b"\x1b[31m",
            Self::Green => b"\x1b[32m",
            Self::Yellow => b"\x1b[33m",
            Self::Blue => b"\x1b[34m",
            Self::Magenta => b"\x1b[35m",
            Self::Cyan => b"\x1b[36m",
            Self::White => b"\x1b[37m",
            Self::LevelColor => match levelno {
                0..=9 => b"\x1b[36m",   // TRACE: cyan
                10..=19 => b"\x1b[34m", // DEBUG: blue
                20..=24 => b"\x1b[1m",  // INFO: bold
                25..=29 => b"\x1b[32m", // SUCCESS: green
                30..=39 => b"\x1b[33m", // WARNING: yellow
                40..=49 => b"\x1b[31m", // ERROR: red
                _ => b"\x1b[1;31m",     // CRITICAL: bold red
            },
        }
    }
}

/// Single precompiled instruction in a log format template.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TemplateToken {
    Literal(String),
    Ansi(AnsiStyle),
    Time(String),
    Level(AlignSpec),
    LevelNo(AlignSpec),
    Message(AlignSpec),
    LoggerName(AlignSpec),
    Line(AlignSpec),
    Pid(AlignSpec),
    TraceId(AlignSpec),
    Extra(String, AlignSpec),
}

/// Zero-overhead precompiled Loguru-compatible format template.
#[derive(Debug, Clone)]
pub struct CompiledTemplate {
    tokens: Vec<TemplateToken>,
    colorize: bool,
}

/// Optional callback to resolve dynamic `{extra[key]}` fields during rendering.
pub type ExtraLookup<'a> = &'a dyn Fn(&str) -> Option<String>;

/// Borrowed view of log fields passed to `CompiledTemplate::render_into`.
pub struct RenderContext<'a> {
    pub ts_millis: i64,
    pub levelno: u8,
    pub levelname: &'a str,
    pub logger_name: &'a str,
    pub lineno: u32,
    pub pid: u32,
    pub trace_id: &'a str,
    pub message: &'a str,
    pub exc_text: Option<&'a str>,
    pub extra_lookup: Option<ExtraLookup<'a>>,
}

impl CompiledTemplate {
    /// Compile a Loguru-style format string once at sink registration time.
    pub fn compile(format_str: &str, colorize: bool) -> Self {
        let mut tokens = Vec::new();
        let mut lit = String::new();
        let bytes = format_str.as_bytes();
        let mut i = 0;

        while i < bytes.len() {
            match bytes[i] {
                b'\\' if i + 1 < bytes.len() && bytes[i + 1] == b'<' => {
                    lit.push('<');
                    i += 2;
                }
                b'{' => {
                    if i + 1 < bytes.len() && bytes[i + 1] == b'{' {
                        lit.push('{');
                        i += 2;
                        continue;
                    }
                    if let Some(close) = find_closing_brace(format_str, i + 1) {
                        flush_lit(&mut lit, &mut tokens);
                        let expr = &format_str[i + 1..close];
                        if let Some(tok) = parse_placeholder(expr) {
                            tokens.push(tok);
                        } else {
                            lit.push('{');
                            lit.push_str(expr);
                            lit.push('}');
                        }
                        i = close + 1;
                    } else {
                        lit.push('{');
                        i += 1;
                    }
                }
                b'}' => {
                    if i + 1 < bytes.len() && bytes[i + 1] == b'}' {
                        lit.push('}');
                        i += 2;
                    } else {
                        lit.push('}');
                        i += 1;
                    }
                }
                b'<' => {
                    if let Some(close) = format_str[i + 1..].find('>') {
                        let tag = &format_str[i + 1..i + 1 + close];
                        if let Some(style) = parse_loguru_tag(tag) {
                            if colorize {
                                flush_lit(&mut lit, &mut tokens);
                                tokens.push(TemplateToken::Ansi(style));
                            }
                            i = i + 1 + close + 1;
                            continue;
                        }
                    }
                    lit.push('<');
                    i += 1;
                }
                _ => {
                    let ch = format_str[i..].chars().next().unwrap();
                    lit.push(ch);
                    i += ch.len_utf8();
                }
            }
        }
        flush_lit(&mut lit, &mut tokens);
        Self { tokens, colorize }
    }

    /// Return `true` if this template references any `{extra[...]}` field.
    #[inline]
    pub fn uses_extra(&self) -> bool {
        self.tokens
            .iter()
            .any(|t| matches!(t, TemplateToken::Extra(_, _)))
    }

    /// Render a single log event directly into `buf` (always newline-terminated).
    pub fn render_into(&self, ctx: &RenderContext<'_>, buf: &mut Vec<u8>) {
        let mut dt_cache: Option<DateTime<Local>> = None;
        let mut used_ansi = false;
        let len = self.tokens.len();

        for idx in 0..len {
            let tok = &self.tokens[idx];
            // Omit trailing `:0` when an entry has no source line number.
            if ctx.lineno == 0
                && idx + 1 < len
                && matches!(self.tokens[idx + 1], TemplateToken::Line(_))
            {
                if let TemplateToken::Literal(s) = tok {
                    if let Some(stripped) = s.strip_suffix(':') {
                        buf.extend_from_slice(stripped.as_bytes());
                        continue;
                    }
                }
            }

            match tok {
                TemplateToken::Literal(s) => buf.extend_from_slice(s.as_bytes()),
                TemplateToken::Ansi(style) => {
                    if self.colorize {
                        buf.extend_from_slice(style.as_bytes(ctx.levelno));
                        used_ansi = !matches!(style, AnsiStyle::Reset);
                    }
                }
                TemplateToken::Time(fmt) => {
                    if fmt == "%Y-%m-%d %H:%M:%S%.3f" {
                        crate::sender::write_ts_human(ctx.ts_millis, buf);
                    } else {
                        let dt = *dt_cache.get_or_insert_with(|| {
                            DateTime::from_timestamp_millis(ctx.ts_millis)
                                .map(|d| d.with_timezone(&Local))
                                .unwrap_or_else(Local::now)
                        });
                        let _ = write!(buf, "{}", dt.format(fmt));
                    }
                }
                TemplateToken::Level(align) => write_aligned(buf, ctx.levelname, *align),
                TemplateToken::LevelNo(align) => {
                    let s = ctx.levelno.to_string();
                    write_aligned(buf, &s, *align);
                }
                TemplateToken::Message(align) => {
                    let msg = if ctx.exc_text.is_some() {
                        ctx.message.trim_end_matches(['\r', '\n'])
                    } else {
                        ctx.message
                    };
                    write_aligned(buf, msg, *align);
                }
                TemplateToken::LoggerName(align) => write_aligned(buf, ctx.logger_name, *align),
                TemplateToken::Line(align) => {
                    if ctx.lineno == 0
                        && idx > 0
                        && matches!(&self.tokens[idx - 1], TemplateToken::Literal(s) if s.ends_with(':'))
                    {
                        continue;
                    }
                    let s = ctx.lineno.to_string();
                    write_aligned(buf, &s, *align);
                }
                TemplateToken::Pid(align) => {
                    let s = ctx.pid.to_string();
                    write_aligned(buf, &s, *align);
                }
                TemplateToken::TraceId(align) => write_aligned(buf, ctx.trace_id, *align),
                TemplateToken::Extra(key, align) => {
                    let val = ctx.extra_lookup.and_then(|f| f(key)).unwrap_or_default();
                    write_aligned(buf, &val, *align);
                }
            }
        }

        if used_ansi {
            buf.extend_from_slice(b"\x1b[0m");
        }

        if let Some(exc) = ctx.exc_text {
            if !exc.is_empty() {
                buf.push(b'\n');
                buf.extend_from_slice(exc.as_bytes());
            }
        }

        if !buf.ends_with(b"\n") {
            buf.push(b'\n');
        }
    }
}

fn flush_lit(lit: &mut String, tokens: &mut Vec<TemplateToken>) {
    if !lit.is_empty() {
        tokens.push(TemplateToken::Literal(std::mem::take(lit)));
    }
}

fn find_closing_brace(s: &str, start: usize) -> Option<usize> {
    let bytes = s.as_bytes();
    let mut i = start;
    while i < bytes.len() {
        if bytes[i] == b'}' {
            return Some(i);
        }
        if bytes[i] == b'{' {
            return None;
        }
        i += 1;
    }
    None
}

fn parse_placeholder(expr: &str) -> Option<TemplateToken> {
    let (field_raw, spec_raw) = match expr.split_once(':') {
        Some((f, s)) => (f.trim(), Some(s)),
        None => (expr.trim(), None),
    };

    if field_raw == "time" {
        let chrono_fmt = match spec_raw {
            Some(spec) if !spec.trim().is_empty() => loguru_time_to_chrono(spec),
            _ => "%Y-%m-%d %H:%M:%S%.3f".to_string(),
        };
        return Some(TemplateToken::Time(chrono_fmt));
    }

    let align = spec_raw.map(parse_align_spec).unwrap_or_default();

    match field_raw {
        "level" | "level.name" => Some(TemplateToken::Level(align)),
        "level.no" => Some(TemplateToken::LevelNo(align)),
        "message" | "msg" => Some(TemplateToken::Message(align)),
        "name" | "logger" | "module" | "extra[name]" | "extra['name']" | "extra[\"name\"]" => {
            Some(TemplateToken::LoggerName(align))
        }
        "line" | "lineno" | "extra[line]" | "extra['line']" | "extra[\"line\"]" => {
            Some(TemplateToken::Line(align))
        }
        "pid" | "process" | "process.id" | "extra[pid]" | "extra['pid']" | "extra[\"pid\"]" => {
            Some(TemplateToken::Pid(align))
        }
        "trace_id"
        | "uid"
        | "extra[trace_id]"
        | "extra['trace_id']"
        | "extra[\"trace_id\"]"
        | "extra[uid]"
        | "extra['uid']"
        | "extra[\"uid\"]" => Some(TemplateToken::TraceId(align)),
        other => {
            if let Some(inner) = other
                .strip_prefix("extra[")
                .and_then(|s| s.strip_suffix(']'))
            {
                let key = inner.trim().trim_matches('\'').trim_matches('"');
                return Some(TemplateToken::Extra(key.to_string(), align));
            }
            None
        }
    }
}

/// Convert Loguru datetime format tokens (`YYYY-MM-DD HH:mm:ss.SSS`) to `chrono` strftime syntax.
pub fn loguru_time_to_chrono(spec: &str) -> String {
    if spec.contains('%') {
        return spec.to_string();
    }
    let mut out = String::with_capacity(spec.len() + 8);
    let mut rest = spec;
    while !rest.is_empty() {
        let matched = [
            ("YYYY", "%Y"),
            ("YY", "%y"),
            ("MM", "%m"),
            ("DD", "%d"),
            ("HH", "%H"),
            ("mm", "%M"),
            ("ss", "%S"),
            ("SSSSSS", "%6f"),
            ("SSS", "%3f"),
            ("ZZ", "%z"),
            ("Z", "%:z"),
        ]
        .into_iter()
        .find(|(pat, _)| rest.starts_with(pat));

        if let Some((pat, rep)) = matched {
            out.push_str(rep);
            rest = &rest[pat.len()..];
        } else {
            let ch = rest.chars().next().unwrap();
            out.push(ch);
            rest = &rest[ch.len_utf8()..];
        }
    }
    out
}

fn parse_align_spec(spec: &str) -> AlignSpec {
    let chars: Vec<char> = spec.chars().collect();
    if chars.is_empty() {
        return AlignSpec::default();
    }
    let (fill, align, width_start) = if chars.len() >= 2 && matches!(chars[1], '<' | '>' | '^') {
        (chars[0], char_to_align(chars[1]), 2)
    } else if matches!(chars[0], '<' | '>' | '^') {
        (' ', char_to_align(chars[0]), 1)
    } else {
        (' ', Align::None, 0)
    };
    let width_str: String = chars[width_start..].iter().collect();
    let width = width_str.trim().parse::<usize>().unwrap_or(0);
    AlignSpec { align, width, fill }
}

fn char_to_align(c: char) -> Align {
    match c {
        '<' => Align::Left,
        '>' => Align::Right,
        '^' => Align::Center,
        _ => Align::None,
    }
}

fn write_aligned(buf: &mut Vec<u8>, value: &str, spec: AlignSpec) {
    if spec.width == 0 {
        buf.extend_from_slice(value.as_bytes());
        return;
    }
    let char_len = value.chars().count();
    if char_len >= spec.width {
        buf.extend_from_slice(value.as_bytes());
        return;
    }
    let pad = spec.width - char_len;
    let mut fill_bytes = [0u8; 4];
    let fill_slice = spec.fill.encode_utf8(&mut fill_bytes).as_bytes();
    match spec.align {
        Align::Left | Align::None => {
            buf.extend_from_slice(value.as_bytes());
            for _ in 0..pad {
                buf.extend_from_slice(fill_slice);
            }
        }
        Align::Right => {
            for _ in 0..pad {
                buf.extend_from_slice(fill_slice);
            }
            buf.extend_from_slice(value.as_bytes());
        }
        Align::Center => {
            let left = pad / 2;
            let right = pad - left;
            for _ in 0..left {
                buf.extend_from_slice(fill_slice);
            }
            buf.extend_from_slice(value.as_bytes());
            for _ in 0..right {
                buf.extend_from_slice(fill_slice);
            }
        }
    }
}

fn parse_loguru_tag(tag: &str) -> Option<AnsiStyle> {
    let t = tag.trim().to_ascii_lowercase();
    if t.is_empty() {
        return None;
    }
    if t == "/" || t.starts_with('/') {
        let inner = t.trim_start_matches('/').trim();
        if inner.is_empty() || parse_loguru_open_tag(inner).is_some() {
            return Some(AnsiStyle::Reset);
        }
        return None;
    }
    parse_loguru_open_tag(&t)
}

fn parse_loguru_open_tag(tag: &str) -> Option<AnsiStyle> {
    let clean = tag.strip_prefix("light-").unwrap_or(tag);
    match clean {
        "level" | "lvl" => Some(AnsiStyle::LevelColor),
        "bold" | "b" => Some(AnsiStyle::Bold),
        "dim" | "d" => Some(AnsiStyle::Dim),
        "black" | "k" => Some(AnsiStyle::Black),
        "red" | "r" => Some(AnsiStyle::Red),
        "green" | "g" => Some(AnsiStyle::Green),
        "yellow" | "y" => Some(AnsiStyle::Yellow),
        "blue" | "e" => Some(AnsiStyle::Blue),
        "magenta" | "m" => Some(AnsiStyle::Magenta),
        "cyan" | "c" => Some(AnsiStyle::Cyan),
        "white" | "w" => Some(AnsiStyle::White),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn compiles_and_renders_loguru_format_with_and_without_colorize() {
        let fmt = "<green>{time:YYYY-MM-DD HH:mm:ss.SSS}</green> | <level>{level: <8}</level> | <cyan>{trace_id}</cyan> | {pid} | {name}:{line} - <level>{message}</level>";
        let plain = CompiledTemplate::compile(fmt, false);
        let colored = CompiledTemplate::compile(fmt, true);

        let ctx = RenderContext {
            ts_millis: 1_766_000_000_123,
            levelno: 20,
            levelname: "INFO",
            logger_name: "app.orders",
            lineno: 88,
            pid: 9999,
            trace_id: "tx-123",
            message: "order ok",
            exc_text: None,
            extra_lookup: None,
        };

        let mut out_plain = Vec::new();
        plain.render_into(&ctx, &mut out_plain);
        let plain_str = String::from_utf8(out_plain).unwrap();
        assert!(!plain_str.contains("<green>"));
        assert!(!plain_str.contains("\x1b["));
        assert!(plain_str.contains("| INFO     | tx-123 | 9999 | app.orders:88 - order ok\n"));

        let mut out_color = Vec::new();
        colored.render_into(&ctx, &mut out_color);
        let color_str = String::from_utf8(out_color).unwrap();
        assert!(color_str.contains("\x1b[32m"));
        assert!(color_str.contains("\x1b[36m"));
        assert!(color_str.contains("\x1b[0m"));
    }

    #[test]
    fn loguru_time_to_chrono_converts_tokens_and_preserves_strftime() {
        assert_eq!(
            loguru_time_to_chrono("YYYY-MM-DD HH:mm:ss.SSS"),
            "%Y-%m-%d %H:%M:%S.%3f"
        );
        assert_eq!(
            loguru_time_to_chrono("YY/MM/DD HH:mm:ss.SSSSSS ZZ Z"),
            "%y/%m/%d %H:%M:%S.%6f %z %:z"
        );
        assert_eq!(loguru_time_to_chrono("%Y-%m-%d %H:%M"), "%Y-%m-%d %H:%M");
    }

    #[test]
    fn renders_alignment_escapes_extra_fields_and_trace_aliases() {
        let fmt =
            "{{literal}} \\<tag> | {level.no:>3} | {level:^7} | {uid} | {extra[user]} | {msg}";
        let tpl = CompiledTemplate::compile(fmt, false);
        let lookup = |k: &str| match k {
            "user" => Some("alice".to_string()),
            _ => None,
        };
        let ctx = RenderContext {
            ts_millis: 1_766_000_000_000,
            levelno: 20,
            levelname: "INFO",
            logger_name: "app",
            lineno: 12,
            pid: 42,
            trace_id: "tr-9",
            message: "ok",
            exc_text: None,
            extra_lookup: Some(&lookup),
        };
        let mut out = Vec::new();
        tpl.render_into(&ctx, &mut out);
        let s = String::from_utf8(out).unwrap();
        assert_eq!(s, "{literal} <tag> |  20 |  INFO   | tr-9 | alice | ok\n");
    }

    #[test]
    fn omits_colon_zero_and_trims_trailing_newline_before_exception() {
        let fmt = "{name}:{line} - {message}";
        let tpl = CompiledTemplate::compile(fmt, false);
        let ctx = RenderContext {
            ts_millis: 1_766_000_000_000,
            levelno: 40,
            levelname: "ERROR",
            logger_name: "uvicorn.error",
            lineno: 0,
            pid: 100,
            trace_id: "",
            message: "Exception in ASGI application\n",
            exc_text: Some("Traceback (most recent call last):\nValueError: boom"),
            extra_lookup: None,
        };
        let mut out = Vec::new();
        tpl.render_into(&ctx, &mut out);
        let s = String::from_utf8(out).unwrap();
        assert_eq!(
            s,
            "uvicorn.error - Exception in ASGI application\nTraceback (most recent call last):\nValueError: boom\n"
        );
    }
}
