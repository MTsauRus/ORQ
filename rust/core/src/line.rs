//! Port of `NormalizedLineParser`: copy `time · lvl · grp · ev` and slice the original `data` object out of a
//! normalized JSONL line. The raw line is never rewritten. Malformed lines become INVALID with error codes only.
//!
//! Jackson 3.1 limits are mirrored where they change the outcome: nesting depth 500 and number length 1000.
//! Unpaired UTF-16 surrogate escapes are accepted like Jackson (masked with a same-length escape).

use std::borrow::Cow;
use std::fmt;

use serde::de::{Deserialize, Deserializer, IgnoredAny, MapAccess, Visitor};
use serde_json::value::RawValue;

use crate::time::{parse_offset_date_time, Instant};

const MAX_DEPTH: usize = 500;
const MAX_NUMBER_LEN: usize = 1000;

#[derive(Debug, PartialEq, Eq)]
pub struct ParsedLine<'a> {
    pub valid: bool,
    /// Original `time`; `None` when missing or unparsable (the caller falls back to `collected_at`).
    pub event_time: Option<Instant>,
    pub level: String,
    pub group: String,
    pub name: String,
    /// Exact slice of the original raw line.
    pub data_json: &'a str,
    /// Comma-joined error codes. Never contains line content.
    pub parse_error: String,
}

impl ParsedLine<'_> {
    fn malformed(code: &str) -> ParsedLine<'static> {
        ParsedLine {
            valid: false,
            event_time: None,
            level: String::new(),
            group: String::new(),
            name: String::new(),
            data_json: "",
            parse_error: code.to_string(),
        }
    }
}

pub fn parse(raw: &str) -> ParsedLine<'_> {
    // Same-length masking keeps every position, so the data slice is taken from the original raw.
    let masked = crate::codec::mask_lone_surrogates(raw);
    let p = parse_inner(&masked);
    let data_json = if p.data_json.is_empty() {
        ""
    } else {
        let at = p.data_json.as_ptr() as usize - masked.as_ptr() as usize;
        &raw[at..at + p.data_json.len()]
    };
    ParsedLine {
        valid: p.valid,
        event_time: p.event_time,
        level: p.level,
        group: p.group,
        name: p.name,
        data_json,
        parse_error: p.parse_error,
    }
}

fn parse_inner(raw: &str) -> ParsedLine<'_> {
    let rest = raw.trim_start_matches(is_json_ws);
    if rest.is_empty() || rest.starts_with('[') {
        return ParsedLine::malformed("NOT_OBJECT");
    }
    if !rest.starts_with('{') {
        // Jackson reads only the first token before deciding NOT_OBJECT; a broken first token is malformed.
        return if first_value_is_valid(rest) {
            ParsedLine::malformed("NOT_OBJECT")
        } else {
            ParsedLine::malformed("MALFORMED_JSON")
        };
    }
    if exceeds_jackson_limits(rest.as_bytes()) {
        return ParsedLine::malformed("MALFORMED_JSON");
    }
    let mut de = serde_json::Deserializer::from_str(raw);
    de.disable_recursion_limit();
    let mut stream = de.into_iter::<Top>();
    let top = match stream.next() {
        Some(Ok(top)) => top,
        _ => return ParsedLine::malformed("MALFORMED_JSON"),
    };
    let after = raw[stream.byte_offset()..].trim_start_matches(is_json_ws);
    if !after.is_empty() {
        return if after.starts_with('{') || after.starts_with('[') || first_value_is_valid(after) {
            ParsedLine::malformed("TRAILING_CONTENT")
        } else {
            ParsedLine::malformed("MALFORMED_JSON")
        };
    }
    finish(top)
}

fn finish(top: Top<'_>) -> ParsedLine<'_> {
    let mut errors = top.errors;
    let mut event_time = None;
    match &top.time {
        None => add_missing(&mut errors, "TIME"),
        Some(t) => match parse_offset_date_time(t) {
            Some(i) => event_time = Some(i),
            None => errors.push("INVALID_TIME".to_string()),
        },
    }
    if top.lvl.is_none() {
        add_missing(&mut errors, "LVL");
    }
    if top.grp.is_none() {
        add_missing(&mut errors, "GRP");
    }
    if top.ev.is_none() {
        add_missing(&mut errors, "EV");
    }
    if top.data.is_none() && !errors.iter().any(|e| e == "DATA_NOT_OBJECT") {
        errors.push("MISSING_DATA".to_string());
    }
    ParsedLine {
        valid: errors.is_empty(),
        event_time,
        level: top.lvl.unwrap_or_default(),
        group: top.grp.unwrap_or_default(),
        name: top.ev.unwrap_or_default(),
        data_json: top.data.unwrap_or(""),
        parse_error: errors.join(","),
    }
}

fn add_missing(errors: &mut Vec<String>, name: &str) {
    let not_string = format!("NOT_STRING_{name}");
    if !errors.iter().any(|e| *e == not_string) {
        errors.push(format!("MISSING_{name}"));
    }
}

fn is_json_ws(c: char) -> bool {
    matches!(c, ' ' | '\t' | '\n' | '\r')
}

fn first_value_is_valid(s: &str) -> bool {
    let mut de = serde_json::Deserializer::from_str(s);
    de.disable_recursion_limit();
    matches!(de.into_iter::<IgnoredAny>().next(), Some(Ok(_)))
}

/// Nesting deeper than 500 or a number longer than 1000 characters fails in Jackson 3.1 (StreamReadConstraints).
/// Scans only the root object: Jackson stops at the first token after it.
fn exceeds_jackson_limits(b: &[u8]) -> bool {
    let (mut depth, mut in_string, mut escaped, mut number) = (0usize, false, false, 0usize);
    for &c in b {
        if in_string {
            if escaped {
                escaped = false;
            } else if c == b'\\' {
                escaped = true;
            } else if c == b'"' {
                in_string = false;
            }
            continue;
        }
        if c.is_ascii_digit() {
            number += 1;
            if number > MAX_NUMBER_LEN {
                return true;
            }
            continue;
        }
        number = 0;
        match c {
            b'"' => in_string = true,
            b'{' | b'[' => {
                depth += 1;
                if depth > MAX_DEPTH {
                    return true;
                }
            }
            b'}' | b']' => {
                depth = depth.saturating_sub(1);
                if depth == 0 {
                    return false;
                }
            }
            _ => {}
        }
    }
    false
}

/// Top-level object, read in order like Jackson's token loop. Repeated keys overwrite; errors accumulate.
#[derive(Default)]
struct Top<'a> {
    time: Option<String>,
    lvl: Option<String>,
    grp: Option<String>,
    ev: Option<String>,
    data: Option<&'a str>,
    errors: Vec<String>,
}

impl<'de> Deserialize<'de> for Top<'de> {
    fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        d.deserialize_map(TopVisitor)
    }
}

struct TopVisitor;

impl<'de> Visitor<'de> for TopVisitor {
    type Value = Top<'de>;

    fn expecting(&self, f: &mut fmt::Formatter) -> fmt::Result {
        f.write_str("a JSON object")
    }

    fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<Top<'de>, A::Error> {
        let mut top = Top::default();
        while let Some(key) = map.next_key::<Cow<'de, str>>()? {
            match key.as_ref() {
                "time" | "lvl" | "grp" | "ev" => {
                    let value: &'de RawValue = map.next_value()?;
                    let text = value.get();
                    let parsed = if text.starts_with('"') {
                        Some(serde_json::from_str::<String>(text).map_err(serde::de::Error::custom)?)
                    } else {
                        top.errors.push(format!("NOT_STRING_{}", key.to_ascii_uppercase()));
                        None
                    };
                    match key.as_ref() {
                        "time" => top.time = parsed,
                        "lvl" => top.lvl = parsed,
                        "grp" => top.grp = parsed,
                        _ => top.ev = parsed,
                    }
                }
                "data" => {
                    let value: &'de RawValue = map.next_value()?;
                    if value.get().starts_with('{') {
                        top.data = Some(value.get());
                    } else {
                        top.errors.push("DATA_NOT_OBJECT".to_string());
                    }
                }
                _ => {
                    map.next_value::<IgnoredAny>()?;
                }
            }
        }
        Ok(top)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn valid_line_slices_data_unchanged() {
        let data = r#"{"mth":"합성 시험","n":2.50,"big":12345678901234567890,"nested":{"k":[1, 2 ,null]}}"#;
        let raw = format!(r#"{{"time":"2030-01-02T03:04:05.678Z","lvl":"WARN","grp":"MOT","ev":"GATE_CHECK","data":{data}}}"#);
        let p = parse(&raw);
        assert!(p.valid);
        assert_eq!(p.event_time.unwrap().iso(), "2030-01-02T03:04:05.678Z");
        assert_eq!((p.level.as_str(), p.group.as_str(), p.name.as_str()), ("WARN", "MOT", "GATE_CHECK"));
        assert_eq!(p.data_json, data);
        assert_eq!(p.parse_error, "");
    }

    #[test]
    fn unknown_fields_and_whitespace_stay_valid() {
        let raw = r#"{ "time" : "2030-01-02T03:04:05.000Z", "lvl":"INFO","grp":"NEWGRP","ev":"NEW_EV","data": {"mth":"m","future_key":"값"}, "extra":{"a":1}}"#;
        let p = parse(raw);
        assert!(p.valid);
        assert_eq!(p.group, "NEWGRP");
        assert_eq!(p.data_json, r#"{"mth":"m","future_key":"값"}"#);
    }

    #[test]
    fn invalid_lines_carry_codes() {
        let cases = [
            ("{broken", "MALFORMED_JSON"),
            ("", "NOT_OBJECT"),
            ("[1,2]", "NOT_OBJECT"),
            (r#"{"time":"2030-01-02T03:04:05.000Z"} {}"#, "TRAILING_CONTENT"),
            (r#"{"lvl":"INFO","grp":"G","ev":"E","data":{}}"#, "MISSING_TIME"),
            (r#"{"time":"2030-01-02 03:04:05","lvl":"INFO","grp":"G","ev":"E","data":{}}"#, "INVALID_TIME"),
            (r#"{"time":"2030-01-02T03:04:05","lvl":"INFO","grp":"G","ev":"E","data":{}}"#, "INVALID_TIME"),
            (r#"{"time":123,"lvl":"INFO","grp":"G","ev":"E","data":{}}"#, "NOT_STRING_TIME"),
            (r#"{"time":"2030-01-02T03:04:05.000Z","grp":"G","ev":"E","data":{}}"#, "MISSING_LVL"),
            (r#"{"time":"2030-01-02T03:04:05.000Z","lvl":"INFO","grp":"G","ev":"E","data":[1]}"#, "DATA_NOT_OBJECT"),
            (r#"{"time":"2030-01-02T03:04:05.000Z","lvl":"INFO","grp":"G","ev":"E"}"#, "MISSING_DATA"),
            ("123", "NOT_OBJECT"),
            ("tru", "MALFORMED_JSON"),
            (r#"{"a":1} x"#, "MALFORMED_JSON"),
            (r#"{"a":1} 5"#, "TRAILING_CONTENT"),
        ];
        for (raw, code) in cases {
            let p = parse(raw);
            assert!(!p.valid, "{raw}");
            assert!(p.parse_error.split(',').any(|c| c == code), "{raw} -> {}", p.parse_error);
        }
    }

    #[test]
    fn missing_time_keeps_other_values() {
        let p = parse(r#"{"lvl":"ERROR","grp":"ALM","ev":"ALARM","data":{"mth":"m"}}"#);
        assert!(!p.valid);
        assert!(p.event_time.is_none());
        assert_eq!(p.level, "ERROR");
        assert_eq!(p.data_json, r#"{"mth":"m"}"#);
    }

    #[test]
    fn repeated_keys_follow_jackson_order() {
        // A later non-string time clears the earlier string; a later non-object data keeps the earlier object.
        let p = parse(r#"{"time":"2030-01-02T03:04:05Z","time":1,"lvl":"I","grp":"G","ev":"E","data":{"a":1},"data":2}"#);
        assert_eq!(p.parse_error, "NOT_STRING_TIME,DATA_NOT_OBJECT");
        assert_eq!(p.data_json, r#"{"a":1}"#);
    }

    #[test]
    fn unpaired_surrogates_are_accepted_like_jackson() {
        let raw = concat!(r#"{"time":"2030-01-02T03:04:05.678Z","lvl":"I","grp":"G","ev":"E","data":{"k":"a"#,
                          "\\", "ud800b\",\"p\":\"", "\\", "ud83d", "\\", r#"ude00"}}"#);
        let p = parse(raw);
        assert!(p.valid, "{}", p.parse_error);
        assert!(p.data_json.starts_with(r#"{"k":"a"#) && p.data_json.contains("ud800b"), "{}", p.data_json);
        assert_eq!(&raw[raw.find("\"data\":").unwrap() + 7..raw.len() - 1], p.data_json);
    }

    #[test]
    fn jackson_limits() {
        let deep = format!(r#"{{"time":"2030-01-02T03:04:05Z","lvl":"I","grp":"G","ev":"E","data":{}}}"#,
                           "[".repeat(499) + &"]".repeat(499));
        assert_eq!(parse(&deep).parse_error, "DATA_NOT_OBJECT");
        // Jackson decides NOT_OBJECT from the first token, before reaching the depth limit.
        assert_eq!(parse(&("[".repeat(501) + &"]".repeat(501))).parse_error, "NOT_OBJECT");
        let too_deep = format!(r#"{{"a":{}}}"#, "[".repeat(500) + &"]".repeat(500));
        assert_eq!(parse(&too_deep).parse_error, "MALFORMED_JSON");
        let long_number = format!(r#"{{"n":{}}}"#, "1".repeat(1001));
        assert_eq!(parse(&long_number).parse_error, "MALFORMED_JSON");
    }
}
