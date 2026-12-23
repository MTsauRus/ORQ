//! Columns that `002-native-search.sql` computes with MATERIALIZED expressions over `data_input`, `raw_input` and
//! `source`. The store worker already holds the parsed data, so it sends them; migration 004 turns these columns
//! into DEFAULT so rows that omit them (Java store worker) are still computed by ClickHouse.
//!
//! Each function mirrors one ClickHouse expression on rows that passed `codec::encode` (no duplicate keys,
//! promoted values are strings / Int32 / null). `alarm_code` stays computed by ClickHouse.

use std::sync::OnceLock;

use regex::Regex;
use serde_json::{Map, Value};

use crate::record::LogEvent;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Promoted {
    /// `length(raw_input)`: UTF-8 bytes.
    pub raw_bytes: u64,
    pub logger: String,
    /// `concat(event_group, '/', event_name)`
    pub r#type: String,
    /// `JSONExtractString(data_input, 'mth')`: '' when missing or null.
    pub method: String,
    pub result: Option<String>,
    /// `level IN ('ERROR','FATAL') OR JSONExtractString(data_input,'result') = 'fail'`
    pub is_error: u8,
    pub err_text: Option<String>,
    pub reason: Option<String>,
    /// `coalesce(carrier_id, carrier)`
    pub carrier_id: Option<String>,
    pub port_id: Option<String>,
    pub node: Option<i32>,
    pub alarm_name: Option<String>,
    pub search_text: String,
}

pub fn promoted(event: &LogEvent, data: &Map<String, Value>) -> Promoted {
    let string = |key: &str| match data.get(key) {
        Some(Value::String(s)) => Some(s.clone()),
        _ => None,
    };
    let level = event.level.as_deref().unwrap_or("");
    let result = string("result");
    Promoted {
        raw_bytes: event.raw.len() as u64,
        logger: logger(&event.source),
        r#type: format!("{}/{}", event.event_group.as_deref().unwrap_or(""), event.event_name.as_deref().unwrap_or("")),
        method: string("mth").unwrap_or_default(),
        is_error: u8::from(level == "ERROR" || level == "FATAL" || result.as_deref() == Some("fail")),
        result,
        err_text: string("err"),
        reason: string("reason"),
        carrier_id: string("carrier_id").or_else(|| string("carrier")),
        port_id: string("port_id"),
        node: match data.get("node") {
            Some(Value::Number(n)) => n.to_string().parse().ok(),
            _ => None,
        },
        alarm_name: string("name"),
        search_text: search_text(event.data_json.as_deref().unwrap_or("")),
    }
}

/// `if(match(basename(source), '^[A-Z][A-Z0-9_]*_[0-9]{8}_[0-9]{2}\\.jsonl$'), splitByChar('_', basename(source))[1], splitByChar('/', source)[-2])`
/// The family folder name is not checked: a file named `<TYPE>_<YYYYMMDD>_<HH>.jsonl` takes its type from the name.
pub fn logger(source: &str) -> String {
    static PREFIX_FILE: OnceLock<Regex> = OnceLock::new();
    let prefix = PREFIX_FILE.get_or_init(|| Regex::new(r"^[A-Z][A-Z0-9_]*_[0-9]{8}_[0-9]{2}\.jsonl$").expect("logger regex"));
    let base = source.rsplit(['/', '\\']).next().unwrap_or("");
    if prefix.is_match(base) {
        base.split('_').next().unwrap_or("").to_string()
    } else {
        let parts: Vec<&str> = source.split('/').collect();
        if parts.len() >= 2 { parts[parts.len() - 2].to_string() } else { String::new() }
    }
}

/// `arrayStringConcat(arrayMap(x -> JSONExtractString(concat('"', x, '"')),
///      extractAll(data_input, '"((?:[^"\\]|\\.)*)"\s*[,}\]]')), ' ')`
/// String values only (a key is followed by ':'), JSON escapes decoded. RE2 `\s` is `[\t\n\f\r ]`.
pub fn search_text(data_json: &str) -> String {
    static RE: OnceLock<Regex> = OnceLock::new();
    let re = RE.get_or_init(|| Regex::new(r#""((?:[^"\\]|\\.)*)"[\t\n\x0C\r ]*[,}\]]"#).expect("search regex"));
    let mut out = String::new();
    for (i, m) in re.captures_iter(data_json).enumerate() {
        if i > 0 {
            out.push(' ');
        }
        let quoted = format!("\"{}\"", &m[1]);
        // JSONExtractString yields '' for a string it cannot decode.
        out.push_str(&serde_json::from_str::<String>(&quoted).unwrap_or_default());
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::time::parse_instant;

    fn event(level: &str, source: &str, data_json: &str) -> LogEvent {
        let t = parse_instant("2030-01-01T00:00:00Z").unwrap();
        LogEvent {
            schema_version: 1,
            device_id: "D".into(),
            source: source.into(),
            offset: 0,
            log_family: None,
            log_type: None,
            collected_at: t,
            received_at: t,
            event_time: t,
            event_time_source: None,
            level: Some(level.into()),
            event_group: Some("ALM".into()),
            event_name: Some("ALARM".into()),
            data_json: Some(data_json.into()),
            parse_status: Some("VALID".into()),
            parse_error: Some(String::new()),
            raw: "합성x".into(),
        }
    }

    #[test]
    fn promoted_values_follow_the_sql() {
        let data_json = r#"{"mth":"m","result":"fail","err":null,"carrier":"C1","node":7,"name":"n","msg":"a b","arr":["x",{"y":"z"}],"n":1}"#;
        let data: Map<String, Value> = serde_json::from_str(data_json).unwrap();
        let p = promoted(&event("INFO", "r/D/MainLogger/MAIN_A/20300101_00_MAIN_A.jsonl", data_json), &data);
        assert_eq!(p.raw_bytes, 7);
        assert_eq!(p.logger, "MAIN_A");
        assert_eq!(p.r#type, "ALM/ALARM");
        assert_eq!((p.method.as_str(), p.result.as_deref(), p.is_error), ("m", Some("fail"), 1));
        assert_eq!((p.err_text, p.reason, p.carrier_id.as_deref()), (None, None, Some("C1")));
        assert_eq!((p.node, p.alarm_name.as_deref()), (Some(7), Some("n")));
        assert_eq!(p.search_text, "m fail C1 n a b x z");
    }

    #[test]
    fn missing_values_and_error_level() {
        let data: Map<String, Value> = serde_json::from_str("{}").unwrap();
        let p = promoted(&event("FATAL", "r/D/SideLogger/SIDEA_20300101_00.jsonl", "{}"), &data);
        assert_eq!((p.method.as_str(), p.result, p.is_error, p.logger.as_str()), ("", None, 1, "SIDEA"));
        assert_eq!(p.search_text, "");
    }

    #[test]
    fn search_text_decodes_escapes_and_skips_keys() {
        let data = concat!("{\"k\":\"a", "\\", "\"b\", \"u\":\"", "\\", "u0041", "\\", "n\" }");
        assert_eq!(search_text(data), "a\"b A\n");
        assert_eq!(search_text(r#"{"key":1,"x":[ "p" , "q"]}"#), "p q");
    }
}
