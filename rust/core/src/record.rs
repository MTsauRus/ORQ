//! Port of `RecordDecoder` (BUF-303): Kafka value bytes -> `LogEvent` v1, or an envelope defect that a retry can
//! never fix. A raw line that is not normalized is *not* a defect: ingest already marked it INVALID.
//!
//! Reasons are codes only; record content never reaches health, logs or quarantine headers.

use serde_json::{Map, Value};

use crate::time::{parse_instant, Instant};

pub const SCHEMA_VERSION: i32 = 1;

/// Message v1. Optional text fields keep JSON `null` as `None` (the Java record keeps `null`).
#[derive(Clone, Debug, PartialEq)]
pub struct LogEvent {
    pub schema_version: i32,
    pub device_id: String,
    pub source: String,
    pub offset: i64,
    pub log_family: Option<String>,
    pub log_type: Option<String>,
    pub collected_at: Instant,
    pub received_at: Instant,
    pub event_time: Instant,
    pub event_time_source: Option<String>,
    pub level: Option<String>,
    pub event_group: Option<String>,
    pub event_name: Option<String>,
    pub data_json: Option<String>,
    pub parse_status: Option<String>,
    pub parse_error: Option<String>,
    pub raw: String,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DefectReason {
    NullValue,
    MalformedJson,
    NotObject,
    MissingSchemaVersion,
    UnsupportedSchemaVersion,
    InvalidDeviceId,
    InvalidSource,
    InvalidOffset,
    InvalidRaw,
    InvalidCollectedAt,
    InvalidReceivedAt,
    InvalidEventTime,
    InvalidField,
}

impl DefectReason {
    /// The Java enum name: metrics tag, quarantine header and health text.
    pub fn name(self) -> &'static str {
        match self {
            DefectReason::NullValue => "NULL_VALUE",
            DefectReason::MalformedJson => "MALFORMED_JSON",
            DefectReason::NotObject => "NOT_OBJECT",
            DefectReason::MissingSchemaVersion => "MISSING_SCHEMA_VERSION",
            DefectReason::UnsupportedSchemaVersion => "UNSUPPORTED_SCHEMA_VERSION",
            DefectReason::InvalidDeviceId => "INVALID_DEVICE_ID",
            DefectReason::InvalidSource => "INVALID_SOURCE",
            DefectReason::InvalidOffset => "INVALID_OFFSET",
            DefectReason::InvalidRaw => "INVALID_RAW",
            DefectReason::InvalidCollectedAt => "INVALID_COLLECTED_AT",
            DefectReason::InvalidReceivedAt => "INVALID_RECEIVED_AT",
            DefectReason::InvalidEventTime => "INVALID_EVENT_TIME",
            DefectReason::InvalidField => "INVALID_FIELD",
        }
    }
}

#[derive(Debug, PartialEq)]
pub enum Decoded {
    Valid(LogEvent),
    /// `schema_version` is kept when it was read (quarantine header), `None` when decoding failed before it.
    Defect { reason: DefectReason, schema_version: Option<i32> },
}

pub fn decode(value: Option<&[u8]>) -> Decoded {
    let defect = |reason, schema_version| Decoded::Defect { reason, schema_version };
    let Some(value) = value else {
        return defect(DefectReason::NullValue, None);
    };
    // serde_json rejects trailing tokens and invalid UTF-8, like FAIL_ON_TRAILING_TOKENS on a byte source.
    let node: Value = match serde_json::from_slice(value) {
        Ok(v) => v,
        Err(_) => return defect(DefectReason::MalformedJson, None),
    };
    let Value::Object(node) = node else {
        return defect(DefectReason::NotObject, None);
    };
    let Some(v) = node.get("schema_version").and_then(int32) else {
        return defect(DefectReason::MissingSchemaVersion, None);
    };
    if v != SCHEMA_VERSION {
        return defect(DefectReason::UnsupportedSchemaVersion, Some(v));
    }
    if let Some(reason) = first_invalid_required_field(&node) {
        return defect(reason, Some(v));
    }
    match to_event(&node) {
        Some(event) => Decoded::Valid(event),
        // Required fields are fine but an optional field has an unusable type (e.g. `level` is an object).
        None => defect(DefectReason::InvalidField, Some(v)),
    }
}

fn first_invalid_required_field(node: &Map<String, Value>) -> Option<DefectReason> {
    if !non_empty_string(node, "device_id") {
        return Some(DefectReason::InvalidDeviceId);
    }
    if !non_empty_string(node, "source") {
        return Some(DefectReason::InvalidSource);
    }
    if node.get("offset").and_then(int64).is_none_or(|o| o < 0) {
        return Some(DefectReason::InvalidOffset);
    }
    // An empty raw ("") may be an empty file line; ingest allows it too.
    if !matches!(node.get("raw"), Some(Value::String(_))) {
        return Some(DefectReason::InvalidRaw);
    }
    for (field, reason) in [
        ("collected_at", DefectReason::InvalidCollectedAt),
        ("received_at", DefectReason::InvalidReceivedAt),
        ("event_time", DefectReason::InvalidEventTime),
    ] {
        if instant(node, field).is_none() {
            return Some(reason);
        }
    }
    None
}

fn to_event(node: &Map<String, Value>) -> Option<LogEvent> {
    let text = |field: &str| optional_text(node.get(field));
    Some(LogEvent {
        schema_version: SCHEMA_VERSION,
        device_id: node["device_id"].as_str()?.to_string(),
        source: node["source"].as_str()?.to_string(),
        offset: int64(&node["offset"])?,
        log_family: text("log_family")?,
        log_type: text("log_type")?,
        collected_at: instant(node, "collected_at")?,
        received_at: instant(node, "received_at")?,
        event_time: instant(node, "event_time")?,
        event_time_source: text("event_time_source")?,
        level: text("level")?,
        event_group: text("event_group")?,
        event_name: text("event_name")?,
        data_json: text("data_json")?,
        parse_status: text("parse_status")?,
        parse_error: text("parse_error")?,
        raw: node["raw"].as_str()?.to_string(),
    })
}

/// Jackson's String property: string as is, null stays null, scalars are coerced to their text, containers fail.
/// Integer and boolean text matches Jackson; a float keeps its JSON spelling (Jackson would print `Double.toString`).
fn optional_text(v: Option<&Value>) -> Option<Option<String>> {
    match v {
        None | Some(Value::Null) => Some(None),
        Some(Value::String(s)) => Some(Some(s.clone())),
        Some(Value::Bool(b)) => Some(Some(b.to_string())),
        Some(Value::Number(n)) => Some(Some(n.to_string())),
        Some(Value::Array(_) | Value::Object(_)) => None,
    }
}

fn non_empty_string(node: &Map<String, Value>, field: &str) -> bool {
    matches!(node.get(field), Some(Value::String(s)) if !s.is_empty())
}

fn instant(node: &Map<String, Value>, field: &str) -> Option<Instant> {
    parse_instant(node.get(field)?.as_str()?)
}

/// `isIntegralNumber() && canConvertToInt()`: an integer token (no fraction or exponent) within Int32.
fn int32(v: &Value) -> Option<i32> {
    int64(v).and_then(|n| i32::try_from(n).ok())
}

/// `isIntegralNumber() && canConvertToLong()`.
fn int64(v: &Value) -> Option<i64> {
    let Value::Number(n) = v else { return None };
    let text = n.as_str();
    if text.contains(['.', 'e', 'E']) {
        return None;
    }
    text.parse().ok()
}

#[cfg(test)]
mod tests {
    use super::*;

    const OK: &str = r#"{"schema_version":1,"device_id":"TEST-0001","source":"r/TEST-0001/SideLogger/SIDEA_20300101_00.jsonl","offset":7,"log_family":"SideLogger","log_type":"SIDEA","collected_at":"2030-01-01T00:00:00.949004Z","received_at":"2030-01-01T00:00:01Z","event_time":"2030-01-01T00:00:00.007Z","event_time_source":"raw","level":"INFO","event_group":"DEV","event_name":"NOTES","data_json":"{}","parse_status":"VALID","parse_error":"","raw":"x","unknown_extra":[1]}"#;

    fn reason(value: &str) -> DefectReason {
        match decode(Some(value.as_bytes())) {
            Decoded::Defect { reason, .. } => reason,
            Decoded::Valid(_) => panic!("valid: {value}"),
        }
    }

    fn with(field: &str, json_value: &str) -> String {
        let mut v: Value = serde_json::from_str(OK).unwrap();
        if json_value == "<remove>" {
            v.as_object_mut().unwrap().shift_remove(field);
        } else {
            v[field] = serde_json::from_str(json_value).unwrap();
        }
        v.to_string()
    }

    #[test]
    fn valid_message_and_unknown_fields() {
        let Decoded::Valid(e) = decode(Some(OK.as_bytes())) else { panic!() };
        assert_eq!((e.device_id.as_str(), e.offset, e.raw.as_str()), ("TEST-0001", 7, "x"));
        assert_eq!(e.collected_at.iso(), "2030-01-01T00:00:00.949004Z");
        assert_eq!(e.level.as_deref(), Some("INFO"));
    }

    #[test]
    fn defects_in_java_order() {
        assert_eq!(decode(None), Decoded::Defect { reason: DefectReason::NullValue, schema_version: None });
        assert_eq!(reason("{bad"), DefectReason::MalformedJson);
        assert_eq!(reason(&(OK.to_string() + " {}")), DefectReason::MalformedJson);
        assert_eq!(reason(""), DefectReason::MalformedJson);
        assert_eq!(reason("[1]"), DefectReason::NotObject);
        assert_eq!(reason("null"), DefectReason::NotObject);
        assert_eq!(reason(&with("schema_version", "<remove>")), DefectReason::MissingSchemaVersion);
        assert_eq!(reason(&with("schema_version", "1.0")), DefectReason::MissingSchemaVersion);
        assert_eq!(decode(Some(with("schema_version", "2").as_bytes())),
                   Decoded::Defect { reason: DefectReason::UnsupportedSchemaVersion, schema_version: Some(2) });
        assert_eq!(reason(&with("device_id", "\"\"")), DefectReason::InvalidDeviceId);
        assert_eq!(reason(&with("source", "1")), DefectReason::InvalidSource);
        assert_eq!(reason(&with("offset", "-1")), DefectReason::InvalidOffset);
        assert_eq!(reason(&with("offset", "1.5")), DefectReason::InvalidOffset);
        assert_eq!(reason(&with("offset", "\"7\"")), DefectReason::InvalidOffset);
        assert_eq!(reason(&with("raw", "null")), DefectReason::InvalidRaw);
        assert_eq!(reason(&with("collected_at", "\"2030-01-01\"")), DefectReason::InvalidCollectedAt);
        assert_eq!(reason(&with("received_at", "\"2030-01-01T00:00Z\"")), DefectReason::InvalidReceivedAt);
        assert_eq!(reason(&with("event_time", "1")), DefectReason::InvalidEventTime);
        assert_eq!(reason(&with("level", "{}")), DefectReason::InvalidField);
    }

    #[test]
    fn empty_raw_and_null_optionals_are_valid() {
        let Decoded::Valid(e) = decode(Some(with("raw", "\"\"").as_bytes())) else { panic!() };
        assert_eq!(e.raw, "");
        let Decoded::Valid(e) = decode(Some(with("level", "null").as_bytes())) else { panic!() };
        assert_eq!(e.level, None);
        let Decoded::Valid(e) = decode(Some(with("level", "5").as_bytes())) else { panic!() };
        assert_eq!(e.level.as_deref(), Some("5"));
    }
}
