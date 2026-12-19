use std::borrow::Cow;

use serde_json::Value;

#[inline]
fn contains_ascii_icase(haystack: &[u8], needle_lower: &[u8]) -> bool {
    let n = needle_lower.len();
    if n == 0 || haystack.len() < n {
        return false;
    }
    let first = needle_lower[0];
    let last_start = haystack.len() - n;
    let mut i = 0;
    while i <= last_start {
        if haystack[i].to_ascii_lowercase() == first {
            let mut matched = true;
            let mut j = 1;
            while j < n {
                if haystack[i + j].to_ascii_lowercase() != needle_lower[j] {
                    matched = false;
                    break;
                }
                j += 1;
            }
            if matched {
                return true;
            }
        }
        i += 1;
    }
    false
}

/// Check whether a field/header/JSON key matches any configured case-insensitive redaction needle.
#[inline]
pub fn key_matches_redact(key: &str, redact_keys_lower: &[String]) -> bool {
    if redact_keys_lower.is_empty() {
        return false;
    }
    let hay = key.as_bytes();
    redact_keys_lower
        .iter()
        .any(|needle| !needle.is_empty() && contains_ascii_icase(hay, needle.as_bytes()))
}

/// Recursively mask sensitive keys inside a `serde_json::Value` tree in place.
pub fn redact_json_value(value: &mut Value, redact_keys_lower: &[String], mask: &str) {
    if redact_keys_lower.is_empty() {
        return;
    }
    match value {
        Value::Object(map) => {
            for (k, v) in map.iter_mut() {
                if key_matches_redact(k, redact_keys_lower) {
                    *v = Value::String(mask.to_string());
                } else {
                    redact_json_value(v, redact_keys_lower, mask);
                }
            }
        }
        Value::Array(items) => {
            for item in items.iter_mut() {
                redact_json_value(item, redact_keys_lower, mask);
            }
        }
        _ => {}
    }
}

/// Truncate a UTF-8 string safely at a character boundary if it exceeds `max_bytes`.
pub fn truncate_utf8(s: &str, max_bytes: usize) -> Cow<'_, str> {
    if max_bytes == 0 || s.len() <= max_bytes {
        return Cow::Borrowed(s);
    }
    let mut end = max_bytes;
    while end > 0 && !s.is_char_boundary(end) {
        end -= 1;
    }
    let mut out = String::with_capacity(end + 16);
    out.push_str(&s[..end]);
    out.push_str("...(truncated)");
    Cow::Owned(out)
}

/// Convert raw key-value byte pairs (e.g. ASGI headers or gRPC metadata) into UTF-8 pairs,
/// masking sensitive values off the GIL.
pub fn redact_raw_pairs(
    pairs: &[(Vec<u8>, Vec<u8>)],
    redact_keys_lower: &[String],
    mask: &str,
) -> Vec<(String, String)> {
    let mut out = Vec::with_capacity(pairs.len());
    for (k_raw, v_raw) in pairs {
        let key = String::from_utf8_lossy(k_raw).into_owned();
        let val = if key_matches_redact(&key, redact_keys_lower) {
            mask.to_string()
        } else {
            String::from_utf8_lossy(v_raw).into_owned()
        };
        out.push((key, val));
    }
    out
}

/// Output of off-GIL payload redaction and optional truncation.
#[derive(Debug, Clone, PartialEq)]
pub enum ProcessedPayload {
    /// Valid JSON value (already redacted if `redact_keys` were provided) fitting within size limit.
    Json(Value),
    /// Plain UTF-8 text, form-redacted text, or a redacted-and-truncated JSON string.
    Text(String),
}

impl ProcessedPayload {
    /// Render compact representation for text logs.
    pub fn to_compact_string(&self) -> String {
        match self {
            Self::Json(v) => serde_json::to_string(v).unwrap_or_default(),
            Self::Text(s) => s.clone(),
        }
    }
}

/// Parse, redact (always BEFORE truncating so secrets cannot leak on truncation), and optionally
/// truncate raw payload bytes off the GIL.
pub fn process_raw_payload(
    raw: &[u8],
    max_bytes: usize,
    redact_keys_lower: &[String],
    mask: &str,
) -> ProcessedPayload {
    // 1. Try JSON first so nested keys are masked cleanly BEFORE any length truncation.
    if let Ok(mut parsed) = serde_json::from_slice::<Value>(raw) {
        if !redact_keys_lower.is_empty() {
            redact_json_value(&mut parsed, redact_keys_lower, mask);
        }
        if max_bytes > 0 {
            let serialized = serde_json::to_string(&parsed).unwrap_or_default();
            if serialized.len() > max_bytes {
                return ProcessedPayload::Text(truncate_utf8(&serialized, max_bytes).into_owned());
            }
        }
        return ProcessedPayload::Json(parsed);
    }

    // 2. Non-JSON UTF-8 payload: handle simple `k=v&k2=v2` form payloads if redaction is enabled.
    let raw_text = String::from_utf8_lossy(raw);
    if !redact_keys_lower.is_empty() && looks_like_form_urlencoded(&raw_text) {
        let redacted = redact_form_urlencoded(&raw_text, redact_keys_lower, mask);
        return ProcessedPayload::Text(truncate_utf8(&redacted, max_bytes).into_owned());
    }

    ProcessedPayload::Text(truncate_utf8(&raw_text, max_bytes).into_owned())
}

/// Redact a JSON payload (bytes or UTF-8 string) and return a compact JSON string.
/// Falls back to UTF-8 text (with form redaction if applicable) when input is not valid JSON.
pub fn redact_json_bytes(raw: &[u8], redact_keys_lower: &[String], mask: &str) -> String {
    process_raw_payload(raw, 0, redact_keys_lower, mask).to_compact_string()
}

/// Redact credentials (`user:pass@host`) and sensitive query parameters inside a full URL,
/// relative target (`/path?token=...`), or bare query string (`token=...&a=1`).
pub fn redact_url_str(url: &str, redact_keys_lower: &[String], mask: &str) -> String {
    if redact_keys_lower.is_empty() || url.is_empty() {
        return url.to_string();
    }

    let (without_frag, frag_opt) = match url.split_once('#') {
        Some((before, frag)) => (before, Some(frag)),
        None => (url, None),
    };

    let (base, query_opt) = match without_frag.split_once('?') {
        Some((b, q)) => (b, Some(q)),
        None => (without_frag, None),
    };

    if query_opt.is_none()
        && !base.contains("://")
        && !base.starts_with('/')
        && looks_like_form_urlencoded(base)
    {
        let mut out = redact_form_urlencoded(base, redact_keys_lower, mask);
        if let Some(frag) = frag_opt {
            out.push('#');
            out.push_str(frag);
        }
        return out;
    }

    let redacted_base = redact_url_userinfo(base, mask);
    let mut out = String::with_capacity(url.len() + 16);
    out.push_str(&redacted_base);
    if let Some(query) = query_opt {
        out.push('?');
        out.push_str(&redact_form_urlencoded(query, redact_keys_lower, mask));
    }
    if let Some(frag) = frag_opt {
        out.push('#');
        out.push_str(frag);
    }
    out
}

fn redact_url_userinfo<'a>(base: &'a str, mask: &str) -> Cow<'a, str> {
    let Some(scheme_pos) = base.find("://") else {
        return Cow::Borrowed(base);
    };
    let auth_start = scheme_pos + 3;
    let auth_end = base[auth_start..]
        .find('/')
        .map(|offset| auth_start + offset)
        .unwrap_or(base.len());
    let authority = &base[auth_start..auth_end];
    let Some(at_pos) = authority.rfind('@') else {
        return Cow::Borrowed(base);
    };

    let userinfo = &authority[..at_pos];
    let host_part = &authority[at_pos + 1..];
    let mut out = String::with_capacity(base.len() + mask.len());
    out.push_str(&base[..auth_start]);
    if let Some((user, _pass)) = userinfo.split_once(':') {
        out.push_str(user);
        out.push(':');
        out.push_str(mask);
    } else {
        out.push_str(mask);
    }
    out.push('@');
    out.push_str(host_part);
    out.push_str(&base[auth_end..]);
    Cow::Owned(out)
}

fn looks_like_form_urlencoded(s: &str) -> bool {
    let trimmed = s.trim();
    if trimmed.is_empty() || trimmed.starts_with('{') || trimmed.starts_with('[') {
        return false;
    }
    trimmed.contains('=') && !trimmed.contains('\n')
}

fn redact_form_urlencoded(s: &str, redact_keys_lower: &[String], mask: &str) -> String {
    let mut out = String::with_capacity(s.len() + 16);
    for (idx, part) in s.split('&').enumerate() {
        if idx > 0 {
            out.push('&');
        }
        match part.split_once('=') {
            Some((k, _)) if key_matches_redact(k, redact_keys_lower) => {
                out.push_str(k);
                out.push('=');
                out.push_str(mask);
            }
            _ => out.push_str(part),
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn redacts_nested_json_objects_and_arrays_case_insensitively() {
        let keys: Vec<String> = ["password", "secret", "api_key"]
            .into_iter()
            .map(String::from)
            .collect();
        let raw = br#"{"user":"alice","userPassword":"123","nested":{"Client_Secret":"abc","items":[{"x_api_key":"k1","ok":true}]}}"#;

        let out = process_raw_payload(raw, 0, &keys, "***");
        let ProcessedPayload::Json(v) = out else {
            panic!("expected JSON payload");
        };
        assert_eq!(v["user"], "alice");
        assert_eq!(v["userPassword"], "***");
        assert_eq!(v["nested"]["Client_Secret"], "***");
        assert_eq!(v["nested"]["items"][0]["x_api_key"], "***");
        assert_eq!(v["nested"]["items"][0]["ok"], true);
    }

    #[test]
    fn redacts_before_truncating_on_utf8_boundary() {
        let keys = vec!["password".to_string()];
        let raw =
            "{\"password\":\"super-secret-value\",\"z_note\":\"你好世界你好世界\"}".as_bytes();
        let out = process_raw_payload(raw, 36, &keys, "******");
        let text = out.to_compact_string();
        assert!(!text.contains("super-secret-value"));
        assert!(text.contains("******"));
        assert!(text.ends_with("...(truncated)"));
    }

    #[test]
    fn redacts_raw_pairs_and_form_urlencoded_payloads() {
        let keys = vec!["authorization".to_string(), "pwd".to_string()];
        let pairs = vec![
            (b"Authorization".to_vec(), b"Bearer topsecret".to_vec()),
            (b"User-Agent".to_vec(), b"httpx/0.27".to_vec()),
        ];
        let masked = redact_raw_pairs(&pairs, &keys, "******");
        assert_eq!(
            masked,
            vec![
                ("Authorization".to_string(), "******".to_string()),
                ("User-Agent".to_string(), "httpx/0.27".to_string()),
            ]
        );

        let form = b"user=bob&user_pwd=hunter2&remember=1";
        let form_out = process_raw_payload(form, 0, &keys, "******").to_compact_string();
        assert_eq!(form_out, "user=bob&user_pwd=******&remember=1");
    }

    #[test]
    fn redacts_urls_userinfo_and_query_strings() {
        let keys = vec![
            "api_key".to_string(),
            "token".to_string(),
            "password".to_string(),
        ];

        assert_eq!(
            redact_url_str(
                "https://admin:hunter2@api.example.com:8443/v1/pay?api_key=sk_123&order=42&access_token=abc#done",
                &keys,
                "******"
            ),
            "https://admin:******@api.example.com:8443/v1/pay?api_key=******&order=42&access_token=******#done"
        );
        assert_eq!(
            redact_url_str("https://ghp_secret@github.com/org/repo", &keys, "***"),
            "https://***@github.com/org/repo"
        );
        assert_eq!(
            redact_url_str("/orders?verbose&token=xyz&page=2", &keys, "******"),
            "/orders?verbose&token=******&page=2"
        );
        assert_eq!(
            redact_url_str("api_key=sk_999&limit=10", &keys, "******"),
            "api_key=******&limit=10"
        );
        assert_eq!(
            redact_url_str("https://api.example.com/health", &keys, "******"),
            "https://api.example.com/health"
        );
    }
}
