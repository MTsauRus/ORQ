//! Request validation: ports of `api/LogQuery`, `LogSearch`, `SearchCursor`, `LogContextQuery`,
//! `DocumentedLogQuery`, `LogSearchQuery` and `LogCursorCodec`. Checks run in the Java order with the Java messages.

use std::sync::OnceLock;

use oht_core::time::{parse_offset_date_time_parts, Instant};
use regex::Regex;
use serde::Serialize;
use serde_json::{Map, Value};
use sha2::{Digest, Sha256};

use crate::java::{self, DAY_NANOS, HOUR_NANOS};
use crate::json::{self, Field, Inst};
use crate::noise::NoiseFilter;

/// `BadQueryException` (400 INVALID_QUERY) or a body that does not bind (`HttpMessageNotReadableException`).
#[derive(Clone, Debug, PartialEq)]
pub enum Invalid {
    Query(String),
    Body,
}

pub type V<T> = Result<T, Invalid>;

fn bad<T>(message: impl Into<String>) -> V<T> {
    Err(Invalid::Query(message.into()))
}

pub fn device_id_ok(s: &str) -> bool {
    static RE: OnceLock<Regex> = OnceLock::new();
    RE.get_or_init(|| Regex::new("^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$").unwrap()).is_match(s)
}

fn value_ok(s: &str) -> bool {
    static RE: OnceLock<Regex> = OnceLock::new();
    RE.get_or_init(|| Regex::new("^[A-Za-z0-9][A-Za-z0-9._/-]{0,63}$").unwrap()).is_match(s)
}

/// `OffsetDateTime.parse(value)` plus its offset.
fn offset_date_time(value: &str) -> Option<(Instant, i64)> {
    parse_offset_date_time_parts(value)
}

// ---------- LogQuery (GET /api/v1/logs, /summary, /noise) ----------

pub const MAX_LIMIT: i32 = 500;

#[derive(Clone, Debug, PartialEq)]
pub struct LogQuery {
    pub device_id: Option<String>,
    pub from: Instant,
    pub to: Instant,
    pub limit: i32,
}

/// `LogQuery.utc`.
pub fn utc(name: &str, value: Option<&str>) -> V<Instant> {
    let Some(value) = value.filter(|v| !java::is_blank(v)) else {
        return bad(format!("{name} is required (ISO 8601 UTC, e.g. 2026-10-19T06:00:00Z)"));
    };
    let Some((t, offset)) = offset_date_time(value) else {
        return bad(format!("{name} must be ISO 8601 UTC, e.g. 2026-10-19T06:00:00Z"));
    };
    if offset != 0 {
        return bad(format!("{name} must be in UTC (Z)"));
    }
    Ok(t)
}

pub fn limit(value: Option<&str>) -> V<i32> {
    let Some(value) = value.filter(|v| !java::is_blank(v)) else { return Ok(100) };
    match java::parse_int(java::trim(value)) {
        Some(n) if (1..=MAX_LIMIT).contains(&n) => Ok(n),
        _ => bad(format!("limit must be an integer between 1 and {MAX_LIMIT}")),
    }
}

/// `LogQuery.noise`.
pub fn noise(value: Option<&str>) -> V<NoiseFilter> {
    let Some(value) = value.filter(|v| !java::is_blank(v)) else { return Ok(NoiseFilter::Include) };
    NoiseFilter::from_value(java::trim(value)).ok_or(Invalid::Query("noise must be one of include, exclude, only".into()))
}

impl LogQuery {
    pub fn of(device_id: Option<&str>, from: Option<&str>, to: Option<&str>, limit_value: Option<&str>) -> V<LogQuery> {
        let device_id = device_id.filter(|d| !java::is_blank(d));
        if let Some(d) = device_id {
            if !device_id_ok(d) {
                return bad("deviceId has unexpected characters or length");
            }
        }
        let f = utc("from", from)?;
        let t = utc("to", to)?;
        if !java::before(f, t) {
            return bad("from must be earlier than to");
        }
        if java::between_nanos(f, t) > DAY_NANOS {
            return bad("time window must be at most 24 hours");
        }
        Ok(LogQuery { device_id: device_id.map(str::to_string), from: f, to: t, limit: limit(limit_value)? })
    }
}

// ---------- SearchCursor / LogSearch (GET /api/v1/logs/search) ----------

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Position {
    pub event_time: Instant,
    pub device_id: String,
    pub source: String,
    pub offset: i64,
}

pub mod search_cursor {
    use super::*;

    pub fn encode(descending: bool, p: &Position) -> String {
        let body = ["1", if descending { "d" } else { "a" }, &java::epoch_millis(p.event_time).to_string(),
            &p.offset.to_string(), &p.device_id, &p.source]
        .join("\n");
        java::base64_url_encode(body.as_bytes())
    }

    fn invalid<T>() -> V<T> {
        bad("cursor is malformed; pass nextCursor from the previous response unchanged")
    }

    pub fn decode(cursor: &str) -> V<(bool, Position)> {
        let Some(bytes) = java::base64_url_decode(cursor) else { return invalid() };
        let text = String::from_utf8_lossy(&bytes);
        let f: Vec<&str> = text.splitn(6, '\n').collect();
        if f.len() != 6 || f[0] != "1" || !(f[1] == "d" || f[1] == "a") || !device_id_ok(f[4]) || f[5].is_empty() {
            return invalid();
        }
        let Some(offset) = java::parse_long(f[3]) else { return invalid() };
        if offset < 0 {
            return invalid();
        }
        let Some(ms) = java::parse_long(f[2]) else { return invalid() };
        Ok((f[1] == "d", Position { event_time: java::of_epoch_millis(ms), device_id: f[4].into(), source: f[5].into(), offset }))
    }
}

pub const MAX_DEVICES: usize = 50;
const MAX_VALUES: usize = 20;

#[derive(Clone, Debug, PartialEq)]
pub struct Criteria {
    pub device_ids: Vec<String>,
    pub from: Instant,
    pub to: Instant,
    pub log_families: Vec<String>,
    pub log_types: Vec<String>,
    pub levels: Vec<String>,
    pub descending: bool,
    pub limit: i32,
    pub after: Option<Position>,
}

#[derive(Clone, Debug, PartialEq)]
pub struct LogSearch {
    pub device_ids: Vec<String>,
    pub from: Instant,
    pub to: Instant,
    pub log_families: Vec<String>,
    pub log_types: Vec<String>,
    pub levels: Vec<String>,
    pub descending: bool,
    pub limit: i32,
    pub after: Option<Position>,
}

/// Repeated (`a=1&a=2`) and comma separated (`a=1,2`) values; blanks dropped, trimmed, first occurrence kept.
pub fn distinct(raw: &[String]) -> Vec<String> {
    let mut out: Vec<String> = Vec::new();
    for r in raw {
        for s in java_split_comma(r) {
            if !java::is_blank(s) {
                let t = java::trim(s).to_string();
                if !out.contains(&t) {
                    out.push(t);
                }
            }
        }
    }
    out
}

/// `String.split(",")`: trailing empty strings are removed.
fn java_split_comma(s: &str) -> Vec<&str> {
    let mut parts: Vec<&str> = s.split(',').collect();
    while parts.len() > 1 && parts.last() == Some(&"") {
        parts.pop();
    }
    if parts == [""] && !s.is_empty() {
        parts.clear();
    }
    parts
}

fn search_values(name: &str, raw: &[String]) -> V<Vec<String>> {
    let v = distinct(raw);
    if v.len() > MAX_VALUES {
        return bad(format!("{name} must have at most {MAX_VALUES} values"));
    }
    if v.iter().any(|s| !value_ok(s)) {
        return bad(format!("{name} has unexpected characters or length"));
    }
    Ok(v)
}

pub struct LogSearchParams<'a> {
    pub device_ids: &'a [String],
    pub from: Option<&'a str>,
    pub to: Option<&'a str>,
    pub log_families: &'a [String],
    pub log_types: &'a [String],
    pub levels: &'a [String],
    pub order: Option<&'a str>,
    pub limit: Option<&'a str>,
    pub cursor: Option<&'a str>,
    /// Removed page-number mode: only checked so a client still sending them gets a clear 400.
    pub page: Option<&'a str>,
    pub as_of: Option<&'a str>,
}

pub const PAGE_MODE_REMOVED: &str = "page mode was removed; use cursor (nextCursor)";

impl LogSearch {
    pub fn of(p: &LogSearchParams) -> V<LogSearch> {
        // DSH-501: cursor only. LIMIT/OFFSET pages and their asOf snapshot are gone.
        if p.page.is_some_and(|v| !java::is_blank(v)) || p.as_of.is_some_and(|v| !java::is_blank(v)) {
            return bad(PAGE_MODE_REMOVED);
        }
        let devices = distinct(p.device_ids);
        if devices.len() > MAX_DEVICES {
            return bad(format!("deviceIds must have at most {MAX_DEVICES} devices"));
        }
        if devices.iter().any(|d| !device_id_ok(d)) {
            return bad("deviceIds has unexpected characters or length");
        }
        let f = utc("from", p.from)?;
        let t = utc("to", p.to)?;
        if !java::before(f, t) {
            return bad("from must be earlier than to");
        }
        let window = java::between_nanos(f, t);
        if window > DAY_NANOS {
            return bad("time window must be at most 24 hours");
        }
        if devices.is_empty() && window > HOUR_NANOS {
            return bad("without deviceIds (all devices) the time window must be at most 1 hour");
        }
        let descending = match p.order {
            None => true,
            Some(o) if java::is_blank(o) || java::trim(o).eq_ignore_ascii_case("desc") => true,
            Some(o) if java::trim(o).eq_ignore_ascii_case("asc") => false,
            Some(_) => return bad("order must be desc or asc"),
        };
        let mut after = None;
        if let Some(c) = p.cursor.filter(|c| !java::is_blank(c)) {
            let (desc, pos) = search_cursor::decode(java::trim(c))?;
            if desc != descending
                || (!devices.is_empty() && !devices.contains(&pos.device_id))
                || java::before(pos.event_time, f)
                || !java::before(pos.event_time, t)
            {
                return bad("cursor does not belong to this query; send the same conditions as before");
            }
            after = Some(pos);
        }
        let size = limit(p.limit)?;
        Ok(LogSearch {
            device_ids: devices,
            from: f,
            to: t,
            log_families: search_values("logFamilies", p.log_families)?,
            log_types: search_values("logTypes", p.log_types)?,
            levels: search_values("levels", p.levels)?,
            descending,
            limit: size,
            after,
        })
    }

    pub fn criteria(&self) -> Criteria {
        Criteria {
            device_ids: self.device_ids.clone(),
            from: self.from,
            to: self.to,
            log_families: self.log_families.clone(),
            log_types: self.log_types.clone(),
            levels: self.levels.clone(),
            descending: self.descending,
            limit: self.limit,
            after: self.after.clone(),
        }
    }
}

// ---------- LogContextQuery ----------

pub const CONTEXT_WINDOW_MS: i64 = 24 * 3_600_000;

#[derive(Clone, Debug, PartialEq)]
pub struct LogContextQuery {
    pub device_id: String,
    pub source: String,
    pub offset: i64,
    pub before: i32,
    pub after: i32,
}

impl LogContextQuery {
    pub fn of(device_id: Option<&str>, source: Option<&str>, offset: Option<&str>, before: Option<&str>, after: Option<&str>) -> V<LogContextQuery> {
        let Some(device) = device_id.filter(|d| device_id_ok(d)) else {
            return bad("deviceId is required and must be a valid device id");
        };
        let Some(source) = source.filter(|s| !s.is_empty() && java::len16(s) <= 1024) else {
            return bad("source is required (at most 1024 characters)");
        };
        let o = match java::parse_long(java::trim(offset.unwrap_or(""))) {
            Some(o) if o >= 0 => o,
            _ => return bad("offset is required and must be a non-negative integer"),
        };
        let size = |name: &str, value: Option<&str>| -> V<i32> {
            let Some(v) = value.filter(|v| !java::is_blank(v)) else { return Ok(50) };
            match java::parse_int(java::trim(v)) {
                Some(n) if (0..=200).contains(&n) => Ok(n),
                _ => bad(format!("{name} must be an integer between 0 and 200")),
            }
        };
        Ok(LogContextQuery { device_id: device.into(), source: source.into(), offset: o, before: size("before", before)?, after: size("after", after)? })
    }
}

// ---------- JSON bodies ----------

fn object(body: &[u8]) -> V<Map<String, Value>> {
    match json::read_tree_bytes(body) {
        Some(Value::Object(m)) => Ok(m),
        _ => Err(Invalid::Body),
    }
}

fn field<T>(r: Result<T, ()>) -> V<T> {
    r.map_err(|_| Invalid::Body)
}

/// `LogSearchQuery.utc` (also used by DocumentedLogQuery).
pub fn utc_millis(name: &str, value: &str) -> V<Instant> {
    let Some((t, offset)) = offset_date_time(value) else { return bad(format!("{name} must be ISO 8601 UTC")) };
    if offset != 0 || t.nanos % 1_000_000 != 0 {
        return bad(format!("{name} must be UTC with at most millisecond precision"));
    }
    Ok(t)
}

fn search_text(value: Option<&str>) -> V<()> {
    if let Some(v) = value {
        if java::is_blank(v) || java::len16(v) > 256 {
            return bad("search text must contain 1 to 256 characters");
        }
    }
    Ok(())
}

fn is_json_scalar_for_data(v: &Option<Value>) -> bool {
    matches!(v, Some(Value::String(_) | Value::Number(_) | Value::Bool(_)))
}

fn number_out_of_safe_range(n: &serde_json::Number) -> bool {
    let d = json::as_double(n);
    !d.is_finite() || d.abs() > 9007199254740991f64
}

#[derive(Clone, Debug, Default, PartialEq)]
pub struct IdMatch {
    pub value: Option<String>,
    pub r#match: Option<String>,
}

#[derive(Clone, Debug, Default, PartialEq)]
pub struct DataCondition {
    pub path: Option<String>,
    pub op: Option<String>,
    pub value: Option<Value>,
}

#[derive(Clone, Debug, Default, PartialEq)]
pub struct DocCursor {
    pub event_time: Option<String>,
    pub device_id: Option<String>,
    pub source: Option<String>,
    pub offset: Option<i64>,
}

/// `DocumentedLogQuery.Request` (snake_case contract).
#[derive(Clone, Debug, Default, PartialEq)]
pub struct DocRequest {
    pub from: Option<String>,
    pub to: Option<String>,
    pub device_ids: Option<Vec<Option<String>>>,
    pub loggers: Option<Vec<Option<String>>>,
    pub levels: Option<Vec<Option<String>>>,
    pub groups: Option<Vec<Option<String>>>,
    pub types: Option<Vec<Option<String>>>,
    pub method: Option<String>,
    pub only_errors: Option<bool>,
    pub text: Option<String>,
    pub message: Option<String>,
    pub carrier_id: Option<IdMatch>,
    pub port_id: Option<IdMatch>,
    pub node: Option<i64>,
    pub alarm_code: Option<i64>,
    pub data: Option<Vec<Option<DataCondition>>>,
    pub limit: Option<i32>,
    pub cursor: Option<DocCursor>,
    pub noise: Option<String>,
}

fn id_match(v: &Value) -> V<Option<IdMatch>> {
    let Some(m) = field(Field::object(v))? else { return Ok(None) };
    let mut out = IdMatch::default();
    for (k, v) in m {
        match k.as_str() {
            "value" => out.value = field(Field::string(v))?,
            "match" => out.r#match = field(Field::string(v))?,
            _ => {} // nested records ignore unknown properties (Spring Boot FAIL_ON_UNKNOWN_PROPERTIES=false)
        }
    }
    Ok(Some(out))
}

fn data_conditions(v: &Value) -> V<Option<Vec<Option<DataCondition>>>> {
    match v {
        Value::Null => Ok(None),
        Value::Array(items) => {
            let mut out = Vec::new();
            for item in items {
                let Some(m) = field(Field::object(item))? else {
                    out.push(None);
                    continue;
                };
                let mut c = DataCondition::default();
                for (k, v) in m {
                    match k.as_str() {
                        "path" => c.path = field(Field::string(v))?,
                        "op" => c.op = field(Field::string(v))?,
                        "value" => c.value = Field::node(v),
                        _ => {}
                    }
                }
                out.push(Some(c));
            }
            Ok(Some(out))
        }
        _ => Err(Invalid::Body),
    }
}

impl DocRequest {
    pub fn parse(body: &[u8]) -> V<DocRequest> {
        let m = object(body)?;
        let mut r = DocRequest::default();
        for (k, v) in &m {
            match k.as_str() {
                "from" => r.from = field(Field::string(v))?,
                "to" => r.to = field(Field::string(v))?,
                "device_ids" => r.device_ids = field(Field::string_list(v))?,
                "loggers" => r.loggers = field(Field::string_list(v))?,
                "levels" => r.levels = field(Field::string_list(v))?,
                "groups" => r.groups = field(Field::string_list(v))?,
                "types" => r.types = field(Field::string_list(v))?,
                "method" => r.method = field(Field::string(v))?,
                "only_errors" => r.only_errors = field(Field::boolean(v))?,
                "text" => r.text = field(Field::string(v))?,
                "message" => r.message = field(Field::string(v))?,
                "carrier_id" => r.carrier_id = id_match(v)?,
                "port_id" => r.port_id = id_match(v)?,
                "node" => r.node = field(Field::long(v))?,
                "alarm_code" => r.alarm_code = field(Field::long(v))?,
                "data" => r.data = data_conditions(v)?,
                "limit" => r.limit = field(Field::int(v))?,
                "cursor" => {
                    r.cursor = match field(Field::object(v))? {
                        None => None,
                        Some(c) => {
                            let mut out = DocCursor::default();
                            for (k, v) in c {
                                match k.as_str() {
                                    "event_time" => out.event_time = field(Field::string(v))?,
                                    "device_id" => out.device_id = field(Field::string(v))?,
                                    "source" => out.source = field(Field::string(v))?,
                                    "offset" => out.offset = field(Field::long(v))?,
                                    _ => {}
                                }
                            }
                            Some(out)
                        }
                    }
                }
                "noise" => r.noise = field(Field::string(v))?,
                // @JsonAnySetter throws: "unknown search field".
                _ => return Err(Invalid::Body),
            }
        }
        Ok(r)
    }
}

pub fn data_paths() -> &'static std::collections::HashSet<String> {
    static PATHS: OnceLock<std::collections::HashSet<String>> = OnceLock::new();
    PATHS.get_or_init(|| {
        let text = oht_core::schema::read("log-data-paths.json", include_str!("../resources/log-data-paths.json"));
        let v = json::read_tree(&text).expect("log-data-paths.json");
        v.as_array().expect("array").iter().map(|p| p.as_str().unwrap_or_default().to_string()).collect()
    })
}

#[derive(Clone, Debug, PartialEq)]
pub struct DocumentedLogQuery {
    pub from: Instant,
    pub to: Instant,
    pub request: DocRequest,
    pub limit: i32,
    pub noise: NoiseFilter,
}

impl DocumentedLogQuery {
    pub fn of(r: DocRequest, now: Instant) -> V<DocumentedLogQuery> {
        let to = match &r.to {
            None => java::truncate_millis(now),
            Some(t) => utc_millis("to", t)?,
        };
        let from = match &r.from {
            None => java::plus_millis(to, -86_400_000),
            Some(f) => utc_millis("from", f)?,
        };
        if !java::before(from, to) || java::between_nanos(from, to) > 7 * DAY_NANOS {
            return bad("search window must be positive and at most 7 days");
        }
        let values = |list: &Option<Vec<Option<String>>>, max: usize, device: bool| -> V<()> {
            let Some(values) = list else { return Ok(()) };
            if values.is_empty() || values.len() > max {
                return bad("invalid filter size");
            }
            for value in values {
                search_text(value.as_deref())?;
                match value {
                    Some(v) if java::len16(v) <= 128 && (!device || device_id_ok(v)) => {}
                    _ => return bad("invalid filter value"),
                }
            }
            Ok(())
        };
        values(&r.device_ids, 100, true)?;
        values(&r.loggers, 32, false)?;
        values(&r.levels, 16, false)?;
        values(&r.groups, 32, false)?;
        values(&r.types, 100, false)?;
        search_text(r.method.as_deref())?;
        search_text(r.text.as_deref())?;
        search_text(r.message.as_deref())?;
        for id in [&r.carrier_id, &r.port_id].into_iter().flatten() {
            search_text(id.value.as_deref())?;
            if id.value.is_none() || !matches!(id.r#match.as_deref(), Some("exact" | "prefix")) {
                return bad("identifier match must be exact or prefix");
            }
        }
        let int32 = |v: i64| (i32::MIN as i64..=i32::MAX as i64).contains(&v);
        if r.node.is_some_and(|n| !int32(n)) {
            return bad("node must fit Int32");
        }
        if r.alarm_code.is_some_and(|n| !int32(n)) {
            return bad("alarm_code must fit Int32");
        }
        let limit = r.limit.unwrap_or(100);
        if !(1..=500).contains(&limit) {
            return bad("limit must be between 1 and 500");
        }
        if let Some(data) = &r.data {
            if data.len() > 10 {
                return bad("at most 10 data conditions are allowed");
            }
            static PATH_RE: OnceLock<Regex> = OnceLock::new();
            let path_re = PATH_RE.get_or_init(|| Regex::new("^[A-Za-z_][A-Za-z0-9_]*(\\.[A-Za-z_][A-Za-z0-9_]*)*$").unwrap());
            for c in data {
                let ok = c.as_ref().is_some_and(|c| {
                    c.path.as_ref().is_some_and(|p| java::len16(p) <= 128 && data_paths().contains(p) && path_re.is_match(p))
                        && c.op.as_deref().is_some_and(|op| ["=", "!=", ">", ">=", "<", "<="].contains(&op))
                });
                if !ok {
                    return bad("invalid data path or operator");
                }
                let c = c.as_ref().expect("checked");
                if !is_json_scalar_for_data(&c.value) {
                    return bad("data value must be a string, number or boolean");
                }
                let v = c.value.as_ref().expect("checked");
                if !["=", "!="].contains(&c.op.as_deref().unwrap_or_default()) && !v.is_number() {
                    return bad("ordered data comparison requires a number");
                }
                if let Value::String(s) = v {
                    search_text(Some(s))?;
                }
                if let Value::Number(n) = v {
                    if number_out_of_safe_range(n) {
                        return bad("numeric data conditions exceed safe number range");
                    }
                }
            }
        }
        if let Some(c) = &r.cursor {
            let Some(et) = &c.event_time else { return bad("cursor.event_time is required") };
            let time = utc_millis("cursor.event_time", et)?;
            let ok = !java::before(time, from)
                && java::before(time, to)
                && c.device_id.as_deref().is_some_and(device_id_ok)
                && c.source.as_deref().is_some_and(|s| !java::is_blank(s) && java::len16(s) <= 2048)
                && c.offset.is_some_and(|o| (0..=9007199254740991).contains(&o));
            if !ok {
                return bad("invalid cursor");
            }
        }
        let noise = match &r.noise {
            None => NoiseFilter::Include,
            Some(n) => match NoiseFilter::from_value(n) {
                Some(f) => f,
                None => return bad("noise must be include, exclude or only"),
            },
        };
        Ok(DocumentedLogQuery { from, to, request: r, limit, noise })
    }
}

// ---------- LogSearchQuery (POST /api/v1/logs/search/legacy) ----------

/// Sample schema names; with the real schema `names.json` turns them into the names the logs use.
const LEGACY_DATA_PATHS: [&str; 14] =
    ["seq", "core_heat", "carrier_id", "carrier", "port_id", "node", "code", "result", "mth", "message", "err", "reason", "phase", "radio_db"];

#[derive(Clone, Debug, Default, PartialEq)]
pub struct LegacyRequest {
    pub from: Option<String>,
    pub to: Option<String>,
    pub device_ids: Option<Vec<Option<String>>>,
    pub log_types: Option<Vec<Option<String>>>,
    pub levels: Option<Vec<Option<String>>>,
    pub only_errors: Option<bool>,
    pub text: Option<String>,
    pub text_mode: Option<String>,
    pub data_conditions: Option<Vec<Option<DataCondition>>>,
    pub limit: Option<i32>,
    pub cursor: Option<String>,
}

impl LegacyRequest {
    pub fn parse(body: &[u8]) -> V<LegacyRequest> {
        let m = object(body)?;
        let mut r = LegacyRequest::default();
        for (k, v) in &m {
            match k.as_str() {
                "from" => r.from = field(Field::string(v))?,
                "to" => r.to = field(Field::string(v))?,
                "deviceIds" => r.device_ids = field(Field::string_list(v))?,
                "logTypes" => r.log_types = field(Field::string_list(v))?,
                "levels" => r.levels = field(Field::string_list(v))?,
                "onlyErrors" => r.only_errors = field(Field::boolean(v))?,
                "text" => r.text = field(Field::string(v))?,
                "textMode" => r.text_mode = field(Field::string(v))?,
                "dataConditions" => r.data_conditions = data_conditions(v)?,
                "limit" => r.limit = field(Field::int(v))?,
                "cursor" => r.cursor = field(Field::string(v))?,
                _ => return Err(Invalid::Body),
            }
        }
        Ok(r)
    }
}

/// A validated data condition: path, op and value are present.
#[derive(Clone, Debug, PartialEq, Serialize)]
pub struct Condition {
    pub path: String,
    pub op: String,
    pub value: Value,
}

/// Field order is the Java record order: the cursor fingerprint is the SHA-256 of this JSON.
#[derive(Clone, Debug, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct LogSearchQuery {
    pub from: Inst,
    pub to: Inst,
    pub device_ids: Vec<String>,
    pub log_types: Vec<String>,
    pub levels: Vec<String>,
    pub only_errors: bool,
    pub text: Option<String>,
    pub text_mode: String,
    pub tokens: Vec<String>,
    pub data_conditions: Vec<Condition>,
    pub limit: i32,
    pub cursor: Option<String>,
}

fn legacy_values(name: &str, values: &Option<Vec<Option<String>>>, max: usize, device: bool) -> V<Vec<String>> {
    let Some(values) = values else { return Ok(Vec::new()) };
    if values.is_empty() || values.len() > max {
        return bad(format!("{name} has invalid size"));
    }
    let mut out: Vec<String> = Vec::new();
    for value in values {
        match value {
            Some(v) if !java::is_blank(v) && java::len16(v) <= 64 && (!device || device_id_ok(v)) => {
                if !out.contains(v) {
                    out.push(v.clone());
                }
            }
            _ => return bad(format!("invalid {name} value")),
        }
    }
    out.sort_by(|a, b| java::compare(a, b));
    Ok(out)
}

impl LogSearchQuery {
    pub fn of(r: LegacyRequest, now: Instant) -> V<LogSearchQuery> {
        let to = match &r.to {
            None => java::truncate_millis(now),
            Some(t) => utc_millis("to", t)?,
        };
        let from = match &r.from {
            None => java::plus_millis(to, -86_400_000),
            Some(f) => utc_millis("from", f)?,
        };
        if !java::before(from, to) || java::between_nanos(from, to) > 7 * DAY_NANOS {
            return bad("search window must be positive and at most 7 days");
        }
        let devices = legacy_values("deviceIds", &r.device_ids, 100, true)?;
        let types = legacy_values("logTypes", &r.log_types, 32, false)?;
        let levels = legacy_values("levels", &r.levels, 16, false)?;
        let mode = r.text_mode.clone().unwrap_or_else(|| "tokens".into());
        if mode != "tokens" && mode != "contains" {
            return bad("textMode must be tokens or contains");
        }
        if let Some(t) = &r.text {
            if java::is_blank(t) || java::len16(t) > 256 {
                return bad("text must contain 1 to 256 characters");
            }
        }
        let mut tokens: Vec<String> = Vec::new();
        if let (Some(t), "tokens") = (&r.text, mode.as_str()) {
            static TOKEN: OnceLock<Regex> = OnceLock::new();
            for m in TOKEN.get_or_init(|| Regex::new(r"[\p{L}\p{N}_]+").unwrap()).find_iter(t) {
                if !tokens.iter().any(|x| x == m.as_str()) {
                    tokens.push(m.as_str().to_string());
                }
            }
            if tokens.is_empty() || tokens.len() > 32 {
                return bad("text must contain 1 to 32 letter, number or underscore tokens");
            }
        }
        if r.text.is_some() && mode == "contains" && (devices.is_empty() || java::between_nanos(from, to) > DAY_NANOS) {
            return bad("contains search requires deviceIds and at most 24 hours");
        }
        let limit = r.limit.unwrap_or(100);
        if !(1..=500).contains(&limit) {
            return bad("limit must be between 1 and 500");
        }
        let conditions = r.data_conditions.clone().unwrap_or_default();
        if conditions.len() > 10 {
            return bad("at most 10 dataConditions are allowed");
        }
        let mut validated = Vec::new();
        for c in &conditions {
            let ok = c.as_ref().is_some_and(|c| {
                c.path.as_deref().is_some_and(|p| LEGACY_DATA_PATHS.iter().any(|s| oht_core::schema::field(s) == p))
                    && c.op.as_deref().is_some_and(|op| ["eq", "gte", "lte"].contains(&op))
            });
            if !ok {
                return bad("unsupported data path or operator");
            }
            let c = c.as_ref().expect("checked");
            if !is_json_scalar_for_data(&c.value) {
                return bad("data value must be a string, number or boolean");
            }
            let v = c.value.clone().expect("checked");
            if c.op.as_deref() != Some("eq") && !v.is_number() {
                return bad("gte and lte require a number");
            }
            if let Value::String(s) = &v {
                if java::len16(s) > 256 {
                    return bad("data string value is too long");
                }
            }
            if let Value::Number(n) = &v {
                if number_out_of_safe_range(n) {
                    return bad("numeric data conditions must be within the safe integer magnitude");
                }
            }
            validated.push(Condition { path: c.path.clone().expect("checked"), op: c.op.clone().expect("checked"), value: v });
        }
        if let Some(c) = &r.cursor {
            if java::is_blank(c) || java::len16(c) > 4096 {
                return bad("invalid cursor");
            }
        }
        Ok(LogSearchQuery {
            from: Inst(from),
            to: Inst(to),
            device_ids: devices,
            log_types: types,
            levels,
            only_errors: r.only_errors == Some(true),
            text: r.text.clone(),
            text_mode: mode,
            tokens,
            data_conditions: validated,
            limit,
            cursor: r.cursor.clone(),
        })
    }
}

/// `LogCursorCodec.Cursor`.
#[derive(Clone, Debug, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ContentCursor {
    pub version: i32,
    pub query: Option<String>,
    pub event_millis: i64,
    pub device_id: Option<String>,
    pub source: Option<String>,
    pub offset: i64,
}

pub mod content_cursor {
    use super::*;

    pub fn fingerprint(q: &LogSearchQuery) -> String {
        let without = LogSearchQuery { cursor: None, ..q.clone() };
        let digest = Sha256::digest(json::to_vec(&without));
        digest.iter().map(|b| format!("{b:02x}")).collect()
    }

    pub fn encode(q: &LogSearchQuery, event_time: Instant, device_id: &str, source: &str, offset: i64) -> String {
        let c = ContentCursor {
            version: 1,
            query: Some(fingerprint(q)),
            event_millis: java::epoch_millis(event_time),
            device_id: Some(device_id.into()),
            source: Some(source.into()),
            offset,
        };
        java::base64_url_encode(&json::to_vec(&c))
    }

    fn parse(bytes: &[u8]) -> Option<ContentCursor> {
        let Some(Value::Object(m)) = json::read_tree_bytes(bytes) else { return None };
        // Primitive components must be present and non-null (FAIL_ON_NULL_FOR_PRIMITIVES).
        let prim = |k: &str| m.get(k).filter(|v| !v.is_null());
        Some(ContentCursor {
            version: Field::int(prim("version")?).ok()??,
            query: m.get("query").map(Field::string).transpose().ok()?.flatten(),
            event_millis: Field::long(prim("eventMillis")?).ok()??,
            device_id: m.get("deviceId").map(Field::string).transpose().ok()?.flatten(),
            source: m.get("source").map(Field::string).transpose().ok()?.flatten(),
            offset: Field::long(prim("offset")?).ok()??,
        })
    }

    pub fn decode(q: &LogSearchQuery) -> V<Option<ContentCursor>> {
        let Some(cursor) = &q.cursor else { return Ok(None) };
        let fail = || Invalid::Query("invalid cursor or changed search conditions".into());
        let c = java::base64_url_decode(cursor).and_then(|b| parse(&b)).ok_or_else(fail)?;
        let ok = c.version == 1
            && c.query.as_deref() == Some(fingerprint(q).as_str())
            && c.offset >= 0
            && c.device_id.as_deref().is_some_and(device_id_ok)
            && c.source.as_deref().is_some_and(|s| !s.is_empty() && java::len16(s) <= 1024)
            && c.event_millis >= java::epoch_millis(q.from.0)
            && c.event_millis < java::epoch_millis(q.to.0);
        if !ok {
            return Err(fail());
        }
        Ok(Some(c))
    }
}

#[cfg(test)]
mod tests;
