//! Kafka value of topic `oht.logs.v1` (schema_version 1): the same JSON fields, order and Instant text as the
//! Spring `LogEvent` record so the existing store worker (`RecordDecoder`) reads it unchanged.

use serde::Serialize;

use crate::envelope::{classify, Envelope};
use oht_core::line;
use oht_core::time::Instant;

pub const SCHEMA_VERSION: i32 = 1;

#[derive(Serialize)]
pub struct LogEvent<'a> {
    pub schema_version: i32,
    pub device_id: &'a str,
    pub source: &'a str,
    pub offset: i64,
    pub log_family: String,
    pub log_type: String,
    pub collected_at: String,
    pub received_at: &'a str,
    pub event_time: String,
    pub event_time_source: &'static str,
    pub level: String,
    pub event_group: String,
    pub event_name: String,
    pub data_json: &'a str,
    pub parse_status: &'static str,
    pub parse_error: String,
    pub raw: &'a str,
}

/// Envelope + parsed raw + path classification, like `LogEventFactory.create`. Returns the event, the VALID flag
/// and the event time as an instant (SRV-220 live tap picks each device's latest line by it).
pub fn build<'a>(envelope: &'a Envelope, received_at: &'a str) -> (LogEvent<'a>, bool, Instant) {
    let parsed = line::parse(&envelope.raw);
    let (family, file_type) = classify(&envelope.source);
    let (event_time, source) = match parsed.event_time {
        Some(t) => (t, "raw"),
        None => (envelope.collected_at, "collected_at"),
    };
    let valid = parsed.valid;
    (
        LogEvent {
            schema_version: SCHEMA_VERSION,
            device_id: &envelope.device_id,
            source: &envelope.source,
            offset: envelope.offset,
            log_family: family,
            log_type: file_type,
            collected_at: envelope.collected_at.iso(),
            received_at,
            event_time: event_time.iso(),
            event_time_source: source,
            level: parsed.level,
            event_group: parsed.group,
            event_name: parsed.name,
            data_json: parsed.data_json,
            parse_status: if valid { "VALID" } else { "INVALID" },
            parse_error: parsed.parse_error,
            raw: &envelope.raw,
        },
        valid,
        event_time,
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use oht_core::time::parse_offset_date_time;

    #[test]
    fn json_matches_spring_field_order() {
        let e = Envelope {
            device_id: "TEST-0001".into(),
            source: "run-a/TEST-0001/SideLogger/SIDEA_20300101_00.jsonl".into(),
            offset: 7,
            collected_at: parse_offset_date_time("2030-01-01T00:00:00.949004Z").unwrap(),
            raw: r#"{"time":"2030-01-02T03:04:05.678Z","lvl":"INFO","grp":"G","ev":"E","data":{"a":"합성"}}"#.into(),
        };
        let (event, valid, _) = build(&e, "2030-01-01T00:00:01.5Z");
        assert!(valid);
        assert_eq!(serde_json::to_string(&event).unwrap(), concat!(
            r#"{"schema_version":1,"device_id":"TEST-0001","source":"run-a/TEST-0001/SideLogger/SIDEA_20300101_00.jsonl","#,
            r#""offset":7,"log_family":"SideLogger","log_type":"SIDEA","collected_at":"2030-01-01T00:00:00.949004Z","#,
            r#""received_at":"2030-01-01T00:00:01.5Z","event_time":"2030-01-02T03:04:05.678Z","event_time_source":"raw","#,
            r#""level":"INFO","event_group":"G","event_name":"E","data_json":"{\"a\":\"합성\"}","parse_status":"VALID","#,
            r#""parse_error":"","raw":"{\"time\":\"2030-01-02T03:04:05.678Z\",\"lvl\":\"INFO\",\"grp\":\"G\",\"ev\":\"E\",\"data\":{\"a\":\"합성\"}}"}"#));
    }

    #[test]
    fn invalid_raw_falls_back_to_collected_at() {
        let e = Envelope {
            device_id: "T".into(),
            source: "r/a.jsonl".into(),
            offset: 0,
            collected_at: parse_offset_date_time("2030-01-01T00:00:00Z").unwrap(),
            raw: "{broken".into(),
        };
        let (event, valid, _) = build(&e, "x");
        assert!(!valid);
        assert_eq!((event.event_time.as_str(), event.event_time_source), ("2030-01-01T00:00:00Z", "collected_at"));
        assert_eq!((event.log_family.as_str(), event.log_type.as_str()), ("UNKNOWN", "UNKNOWN"));
        assert_eq!(event.parse_error, "MALFORMED_JSON");
    }
}
