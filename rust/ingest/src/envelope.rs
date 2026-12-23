//! Port of `EnvelopeReader` and `SourcePath`: NDJSON body -> validated envelopes. One bad line rejects the
//! whole request before anything is published. Messages carry line numbers and field names only.

use std::sync::OnceLock;

use regex::Regex;
use serde_json::Value;

use crate::error::Rejected;
use oht_core::time::{parse_offset_date_time, Instant};

pub struct Envelope {
    pub device_id: String,
    /// Path relative to the mount root, starting at the run folder.
    pub source: String,
    pub offset: i64,
    pub collected_at: Instant,
    /// Decoded raw line (Fluent Bit escapes non-ASCII as \uXXXX; decoding restores the file line).
    pub raw: String,
}

pub struct EnvelopeReader {
    root: String,
    max_raw_bytes: usize,
}

impl EnvelopeReader {
    pub fn new(root: &str, max_raw_bytes: usize) -> EnvelopeReader {
        let r = root.strip_suffix('/').unwrap_or(root);
        assert!(r.starts_with('/') && r.len() >= 2, "source root must be an absolute container path");
        EnvelopeReader { root: r.to_string(), max_raw_bytes }
    }

    pub fn read(&self, body: &[u8]) -> Result<Vec<Envelope>, Rejected> {
        let mut out = Vec::new();
        let mut line_no = 0;
        for line in body.split(|&c| c == b'\n') {
            line_no += 1;
            let line = line.strip_suffix(b"\r").unwrap_or(line);
            if line.iter().all(|&c| c == b' ' || c == b'\t' || c == b'\r') {
                continue;
            }
            out.push(self.read_line(line_no, line)?);
        }
        if out.is_empty() {
            return Err(Rejected::bad_request("EMPTY_BODY", "request has no envelope lines".into()));
        }
        Ok(out)
    }

    fn read_line(&self, line_no: usize, line: &[u8]) -> Result<Envelope, Rejected> {
        let node: Value = serde_json::from_slice(line).map_err(|_| bad(line_no, "malformed envelope JSON"))?;
        let Value::Object(node) = node else {
            return Err(bad(line_no, "envelope is not a JSON object"));
        };
        let device_id = text(&node, "device_id", line_no)?;
        if !device_id_ok(device_id) {
            return Err(bad(line_no, "device_id has unexpected characters or length"));
        }
        let source = self
            .canonicalize(text(&node, "source", line_no)?)
            .ok_or_else(|| bad(line_no, "source is outside the allowed root or not canonical"))?;
        let offset = match node.get("offset") {
            Some(Value::Number(n)) => n.as_i64().filter(|v| *v >= 0),
            _ => None,
        }
        .ok_or_else(|| bad(line_no, "offset must be a non-negative integer"))?;
        let collected_at = parse_offset_date_time(text(&node, "collected_at", line_no)?)
            .ok_or_else(|| bad(line_no, "collected_at must be ISO 8601 with offset"))?;
        let raw = text(&node, "raw", line_no)?;
        if raw.len() > self.max_raw_bytes {
            return Err(Rejected::too_large(
                "RAW_TOO_LARGE",
                format!("line {line_no}: raw exceeds {} bytes", self.max_raw_bytes),
            ));
        }
        Ok(Envelope { device_id: device_id.to_string(), source, offset, collected_at, raw: raw.to_string() })
    }

    /// Empty for paths outside the root, path tricks, or a path without a run folder.
    pub fn canonicalize(&self, source: &str) -> Option<String> {
        if source.contains('\\') || source.contains('\0') {
            return None;
        }
        let relative = source.strip_prefix(&self.root)?.strip_prefix('/')?;
        let segments: Vec<&str> = relative.split('/').collect();
        if segments.len() < 2 || segments.iter().any(|s| s.is_empty() || *s == "." || *s == "..") {
            return None;
        }
        Some(relative.to_string())
    }
}

fn bad(line_no: usize, reason: &str) -> Rejected {
    Rejected::bad_request("INVALID_ENVELOPE", format!("line {line_no}: {reason}"))
}

fn text<'a>(node: &'a serde_json::Map<String, Value>, field: &str, line_no: usize) -> Result<&'a str, Rejected> {
    match node.get(field) {
        Some(Value::String(s)) => Ok(s),
        _ => Err(bad(line_no, &format!("{field} must be a string"))),
    }
}

/// `^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$`
fn device_id_ok(s: &str) -> bool {
    let b = s.as_bytes();
    !b.is_empty()
        && b.len() <= 64
        && b[0].is_ascii_alphanumeric()
        && b[1..].iter().all(|&c| c.is_ascii_alphanumeric() || c == b'.' || c == b'_' || c == b'-')
}

pub const UNKNOWN: &str = "UNKNOWN";

/// Family and file type from `<run>/<device>/<family>/...`. Unknown layouts are kept as UNKNOWN, not rejected.
/// The family folder name is not checked: depth and file-name shape decide (no real folder names in code).
pub fn classify(relative: &str) -> (String, String) {
    static PREFIX_FILE: OnceLock<Regex> = OnceLock::new();
    static FOLDER_FILE: OnceLock<Regex> = OnceLock::new();
    // [0-9], not \d: Java's \d is ASCII-only, Rust's is Unicode.
    let prefix = PREFIX_FILE.get_or_init(|| Regex::new(r"^([A-Z][A-Z0-9_]*?)_[0-9]{8}_[0-9]{2}\.jsonl$").unwrap());
    let folder = FOLDER_FILE.get_or_init(|| Regex::new(r"^[0-9]{8}_[0-9]{2}_([A-Z][A-Z0-9_]*)\.jsonl$").unwrap());
    let s: Vec<&str> = relative.split('/').collect();
    if s.len() == 5 {
        if let Some(m) = folder.captures(s[4]) {
            if &m[1] == s[3] {
                return (s[2].to_string(), s[3].to_string());
            }
        }
    }
    if s.len() == 4 {
        if let Some(m) = prefix.captures(s[3]) {
            return (s[2].to_string(), m[1].to_string());
        }
    }
    let family = if s.len() >= 4 { s[2] } else { UNKNOWN };
    (family.to_string(), UNKNOWN.to_string())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn envelope(source: &str, offset: &str, raw_escaped: &str) -> String {
        format!(r#"{{"collected_at":"2030-01-01T00:00:00.949004Z","source":"{source}","offset":{offset},"raw":"{raw_escaped}","device_id":"TEST-0001"}}"#)
    }

    fn reader() -> EnvelopeReader {
        EnvelopeReader::new("/logs", 64)
    }

    #[test]
    fn fluent_bit_shape_restores_raw() {
        let escaped = r#"{\"time\":\"2030-01-01T00:00:00.001Z\",\"data\":{\"mth\":\"합성  x\"}}"#;
        let decoded = r#"{"time":"2030-01-01T00:00:00.001Z","data":{"mth":"합성  x"}}"#;
        let body = envelope("/logs/run-a/TEST-0001/SideLogger/SIDEA_20300101_00.jsonl", "0", escaped) + "\n"
            + &envelope("/logs/run-a/TEST-0001/SideLogger/SIDEA_20300101_00.jsonl", "142", "{broken") + "\n";
        let out = EnvelopeReader::new("/logs", 1024).read(body.as_bytes()).unwrap();
        assert_eq!(out.len(), 2);
        assert_eq!(out[0].device_id, "TEST-0001");
        assert_eq!(out[0].source, "run-a/TEST-0001/SideLogger/SIDEA_20300101_00.jsonl");
        assert_eq!(out[0].offset, 0);
        assert_eq!(out[0].collected_at.iso(), "2030-01-01T00:00:00.949004Z");
        assert_eq!(out[0].raw, decoded);
        assert_eq!((out[1].offset, out[1].raw.as_str()), (142, "{broken"));
    }

    #[test]
    fn line_separators() {
        let body = envelope("/logs/r/a.jsonl", "0", "x") + "\r\n\r\n   \n" + &envelope("/logs/r/a.jsonl", "3", "y")
            + "\r\n" + &envelope("/logs/r/a.jsonl", "5", "z");
        let raws: Vec<String> = reader().read(body.as_bytes()).unwrap().into_iter().map(|e| e.raw).collect();
        assert_eq!(raws, ["x", "y", "z"]);
    }

    #[test]
    fn raw_trailing_cr_is_content() {
        let body = envelope("/logs/r/a.jsonl", "0", r"synthetic-invalid-line\r") + "\r\n"
            + &envelope("/logs/r/a.jsonl", "24", r"a\r\r") + "\n"
            + &envelope("/logs/r/a.jsonl", "28", r"\rb \t") + "\r\n";
        let raws: Vec<String> = reader().read(body.as_bytes()).unwrap().into_iter().map(|e| e.raw).collect();
        assert_eq!(raws, ["synthetic-invalid-line\r", "a\r\r", "\rb \t"]);
    }

    #[test]
    fn broken_envelope_rejects_request_with_line_number() {
        let bads = [
            "{not json",
            "[1]",
            r#"{"collected_at":"2030-01-01T00:00:00Z","source":"/logs/r/a.jsonl","offset":0,"raw":"x"}"#,
            r#"{"collected_at":"2030-01-01T00:00:00Z","source":"/logs/r/a.jsonl","offset":0,"raw":"x","device_id":"bad id"}"#,
            r#"{"collected_at":"2030-01-01T00:00:00Z","source":"/etc/r/a.jsonl","offset":0,"raw":"x","device_id":"T"}"#,
            r#"{"collected_at":"2030-01-01T00:00:00Z","source":"/logs/r/../a.jsonl","offset":0,"raw":"x","device_id":"T"}"#,
            r#"{"collected_at":"2030-01-01T00:00:00Z","source":"/logs/r/a.jsonl","offset":-1,"raw":"x","device_id":"T"}"#,
            r#"{"collected_at":"2030-01-01T00:00:00Z","source":"/logs/r/a.jsonl","offset":1.5,"raw":"x","device_id":"T"}"#,
            r#"{"collected_at":"2030-01-01T00:00:00Z","source":"/logs/r/a.jsonl","offset":"7","raw":"x","device_id":"T"}"#,
            r#"{"collected_at":"2030-01-01 00:00:00","source":"/logs/r/a.jsonl","offset":0,"raw":"x","device_id":"T"}"#,
            r#"{"collected_at":"2030-01-01T00:00:00Z","source":"/logs/r/a.jsonl","offset":0,"raw":5,"device_id":"T"}"#,
            r#"{"collected_at":"2030-01-01T00:00:00Z","source":"/logs/r/a.jsonl","offset":0,"raw":"x","device_id":"T"} {}"#,
        ];
        for b in bads {
            let body = envelope("/logs/r/a.jsonl", "0", "ok") + "\n" + b + "\n";
            let e = reader().read(body.as_bytes()).err().unwrap_or_else(|| panic!("accepted {b}"));
            assert_eq!(e.status, 400, "{b}");
            assert!(e.message.starts_with("line 2:"), "{b} -> {}", e.message);
        }
    }

    #[test]
    fn message_has_no_content_and_empty_body_is_400() {
        let e = reader().read(br#"{"secret-looking-token": ["#).err().unwrap();
        assert!(!e.message.contains("secret-looking-token"));
        assert_eq!(reader().read(b"\n \n").err().unwrap().status, 400);
    }

    #[test]
    fn raw_limit_counts_utf8_bytes() {
        let exactly = "가".repeat(21) + "x";
        assert_eq!(reader().read(envelope("/logs/r/a.jsonl", "0", &exactly).as_bytes()).unwrap().len(), 1);
        let over = "가".repeat(22);
        assert_eq!(reader().read(envelope("/logs/r/a.jsonl", "0", &over).as_bytes()).err().unwrap().status, 413);
    }

    #[test]
    fn canonical_source() {
        let r = reader();
        assert_eq!(r.canonicalize("/logs/run-a/TEST-0001/SideLogger/SIDEA_20300101_00.jsonl").as_deref(),
                   Some("run-a/TEST-0001/SideLogger/SIDEA_20300101_00.jsonl"));
        assert_eq!(EnvelopeReader::new("/logs/", 1).canonicalize("/logs/run-b/x.jsonl").as_deref(), Some("run-b/x.jsonl"));
        for bad in ["/other/run-a/TEST-0001/SideLogger/SIDEA_20300101_00.jsonl", "/logs2/run-a/x.jsonl", "/logs/x.jsonl",
                    "/logs/", "/logs", "logs/run-a/x.jsonl", "/logs/run-a/../etc/passwd", "/logs/../run-a/x.jsonl",
                    "/logs/run-a/./x.jsonl", "/logs/run-a//x.jsonl", "/logs/run-a/x.jsonl/", "/logs/run-a\\x.jsonl", ""] {
            assert!(r.canonicalize(bad).is_none(), "{bad}");
        }
    }

    #[test]
    fn classify_nine_types_and_unknown() {
        for t in ["MAIN_A", "MAIN_B", "MAIN_C", "MAIN_D"] {
            assert_eq!(classify(&format!("r/TEST-0001/MainLogger/{t}/20300101_00_{t}.jsonl")),
                       ("MainLogger".into(), t.into()));
        }
        for t in ["SIDEA", "SIDEB", "SIDEC", "SIDED", "SIDEE"] {
            assert_eq!(classify(&format!("r/TEST-0001/SideLogger/{t}_20300101_00.jsonl")), ("SideLogger".into(), t.into()));
        }
        assert_eq!(classify("r/TEST-0001/NewLogger/a.jsonl"), ("NewLogger".into(), UNKNOWN.into()));
        assert_eq!(classify("r/a.jsonl"), (UNKNOWN.into(), UNKNOWN.into()));
        assert_eq!(classify("r/TEST-0001/MainLogger/MAIN_D/20300101_00_MAIN_A.jsonl").1, UNKNOWN);
    }
}
