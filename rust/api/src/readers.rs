//! Ports of the read side of `store/`: `LogReader`, `DocumentedLogReader`, `LogSearchReader` (QueryDSL SQL),
//! `LogContentSearchReader`, `NoiseReader` and `QueryGate`. SQL text, parameters, FINAL usage, ordering and limits
//! follow the Java code; comments name the Java method each function mirrors.

use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::Arc;

use oht_core::codec::{self, StoredColumns};
use oht_core::time::Instant;
use serde::Serialize;
use serde_json::{Map, Number, Value};

use crate::ch::{cell_long, cell_string, Cell, ChError, Client, Mode, Params, Row};
use crate::java;
use crate::json::{self, Inst};
use crate::noise::{self, NoiseFilter, NoiseRules};
use crate::query::{Criteria, DocumentedLogQuery, LogSearchQuery, Position};
use crate::summary;

/// How a reader call failed: `StoreException` (503 STORE_UNAVAILABLE) or an uncaught runtime exception (500).
#[derive(Clone, Debug, PartialEq)]
pub enum Failure {
    Store(String),
    /// e.g. `LogBodyCodec` CodecFailure, `Instant.parse` of a cursor time without seconds.
    Internal(&'static str),
}

pub type R<T> = Result<T, Failure>;

fn store_err(action: &str, e: &ChError) -> Failure {
    Failure::Store(format!("{action} failed: {}", e.describe()))
}

/// `QueryGate`: at most `limit` concurrent calls; the next one is rejected at once.
pub struct QueryGate {
    limit: usize,
    inflight: Arc<AtomicUsize>,
    pub rejected: Arc<AtomicU64>,
}

pub struct GateSlot<'a>(&'a QueryGate);

impl Drop for GateSlot<'_> {
    fn drop(&mut self) {
        self.0.inflight.fetch_sub(1, Ordering::AcqRel);
    }
}

impl QueryGate {
    pub fn new(limit: usize) -> QueryGate {
        QueryGate { limit, inflight: Arc::new(AtomicUsize::new(0)), rejected: Arc::new(AtomicU64::new(0)) }
    }

    /// SRV-216: a gate with the Java `QueryGate` meters (`oht_query_inflight` · `_inflight_limit` · `oht_query_rejected_total`)
    /// under `reader` (documented · content_search).
    pub fn metered(reader: &str, limit: usize) -> QueryGate {
        let gate = QueryGate::new(limit);
        let inflight = gate.inflight.clone();
        oht_metrics::gauge("oht_query_inflight", "search requests running now", &["reader"])
            .with_fn(&[reader], move || inflight.load(Ordering::Acquire) as f64);
        oht_metrics::gauge("oht_query_inflight_limit", "configured max concurrent search requests", &["reader"])
            .with_fn(&[reader], move || limit as f64);
        let rejected = gate.rejected.clone();
        oht_metrics::counter("oht_query_rejected", "search requests rejected by the concurrency limit", &["reader"])
            .with_fn(&[reader], move || rejected.load(Ordering::Relaxed));
        gate
    }

    pub fn acquire(&self) -> R<GateSlot<'_>> {
        let mut current = self.inflight.load(Ordering::Acquire);
        loop {
            if current >= self.limit {
                self.rejected.fetch_add(1, Ordering::Relaxed);
                return Err(Failure::Store("search concurrency limit reached".into()));
            }
            match self.inflight.compare_exchange(current, current + 1, Ordering::AcqRel, Ordering::Acquire) {
                Ok(_) => return Ok(GateSlot(self)),
                Err(now) => current = now,
            }
        }
    }

    pub fn inflight(&self) -> usize {
        self.inflight.load(Ordering::Acquire)
    }
}

/// `UUID.randomUUID().toString()`.
pub fn random_uuid() -> String {
    use std::hash::{BuildHasher, Hasher};
    static COUNTER: AtomicU64 = AtomicU64::new(0);
    let mut bytes = [0u8; 16];
    for half in 0..2 {
        let mut h = std::collections::hash_map::RandomState::new().build_hasher();
        h.write_u64(COUNTER.fetch_add(1, Ordering::Relaxed));
        let now = Instant::now();
        h.write_i64(now.secs);
        h.write_u32(now.nanos);
        bytes[half * 8..half * 8 + 8].copy_from_slice(&h.finish().to_le_bytes());
    }
    bytes[6] = (bytes[6] & 0x0f) | 0x40;
    bytes[8] = (bytes[8] & 0x3f) | 0x80;
    let hex: String = bytes.iter().map(|b| format!("{b:02x}")).collect();
    format!("{}-{}-{}-{}-{}", &hex[0..8], &hex[8..12], &hex[12..16], &hex[16..20], &hex[20..32])
}

fn opt(v: Option<String>) -> Value {
    v.map(Value::String).unwrap_or(Value::Null)
}

fn num(v: i64) -> Value {
    Value::Number(Number::from(v))
}

fn iso(i: Instant) -> Value {
    Value::String(i.iso())
}

/// `LogReader.StoredLog`.
#[derive(Clone, Debug, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct StoredLog {
    pub device_id: Option<String>,
    pub source: Option<String>,
    pub offset: i64,
    pub log_family: Option<String>,
    pub log_type: Option<String>,
    pub event_time: Inst,
    pub event_time_source: Option<String>,
    pub level: Option<String>,
    pub event_group: Option<String>,
    pub event_name: Option<String>,
    pub parse_status: Option<String>,
    pub parse_error: Option<String>,
    pub collected_at: Inst,
    pub stored_at: Inst,
    pub data_json: Option<Value>,
    pub raw: Option<String>,
    pub noise_class: Option<String>,
}

/// `LogReader.LogSummary` fields used by the controller.
pub struct LogSummary {
    pub total: i64,
    pub by_parse_status: Map<String, Value>,
    pub by_noise_class: Map<String, Value>,
    pub noise_rules: String,
    /// DSH-524 레벨별 건수(레벨 없는 줄은 NONE) — 합은 total
    pub by_level: Map<String, Value>,
}

/// `NoiseReader.NoiseGroup`.
#[derive(Clone, Debug, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct NoiseGroup {
    pub noise_class: Option<String>,
    pub event_group: Option<String>,
    pub event_name: Option<String>,
    pub level: Option<String>,
    pub count: i64,
    pub raw_bytes: i64,
    pub first_event_time: Inst,
    pub last_event_time: Inst,
    pub episodes: Option<i64>,
    pub longest_episode_ms: Option<i64>,
}

pub struct NoiseSummary {
    pub noise_rules: String,
    pub total: i64,
    pub hidden: i64,
    pub groups: Vec<NoiseGroup>,
}

/// `LogSearchReader.ListItem`.
#[derive(Clone, Debug, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ListItem {
    pub device_id: Option<String>,
    pub source: Option<String>,
    pub offset: i64,
    pub event_time: Inst,
    pub event_time_source: Option<String>,
    pub log_family: Option<String>,
    pub log_type: Option<String>,
    pub level: Option<String>,
    pub event_group: Option<String>,
    pub event_name: Option<String>,
    pub parse_status: Option<String>,
    pub parse_error: Option<String>,
    pub summary: String,
}

pub struct SearchPage {
    pub items: Vec<ListItem>,
    pub next: Option<Position>,
}

/// `LogSearchReader.Detail`.
pub struct Detail {
    pub item: ListItem,
    pub collected_at: Instant,
    pub received_at: Instant,
    pub stored_at: Instant,
    pub data_json: Option<String>,
    pub raw: Option<String>,
}

pub struct Context {
    pub anchor: Detail,
    pub before: Vec<ListItem>,
    pub after: Vec<ListItem>,
    pub more_before: bool,
    pub more_after: bool,
}

/// `DocumentedLogQuery.Cursor` (the next page of the documented search).
#[derive(Clone, Debug, PartialEq, Serialize)]
pub struct DocNext {
    pub event_time: String,
    pub device_id: Option<String>,
    pub source: Option<String>,
    pub offset: i64,
}

#[derive(Serialize)]
pub struct DocPage {
    pub rows: Vec<Map<String, Value>>,
    pub next_cursor: Option<DocNext>,
}

const BODY_COLUMNS: &str =
    "shape, toJSONString(data) AS remaining_json, method, result, err_text, reason, carrier_id, port_id, node, alarm_name";

const WHERE: &str = "WHERE ({allDevices:UInt8} = 1 OR device_id = {deviceId:String})
  AND event_time >= fromUnixTimestamp64Milli({fromMs:Int64}, 'UTC')
  AND event_time <  fromUnixTimestamp64Milli({toMs:Int64}, 'UTC')
";

const DOC_COLUMNS: &str = "device_id, source, toInt64(`offset`) AS offset_value,
toUnixTimestamp64Milli(event_time) AS event_ms,
toUnixTimestamp64Micro(collected_at) AS collected_us,
toUnixTimestamp64Milli(received_at) AS received_ms,
toUnixTimestamp64Milli(stored_at) AS stored_ms,
log_family, log_type, event_time_source, parse_status, parse_error,
logger, level, event_group, event_name, grp, type, method, result, is_error,
err_text, reason, carrier_id, port_id, node, alarm_code, alarm_name, search_text
";
const CANDIDATE_COLUMNS: &str =
    "device_id, source, toInt64(`offset`) AS offset_value, toUnixTimestamp64Milli(event_time) AS event_ms";
pub const PROMOTED: [&str; 9] = ["mth", "result", "err", "reason", "carrier_id", "carrier", "port_id", "node", "name"];
const MAX_RESULT_BYTES: usize = 8 * 1024 * 1024;
// Four bindings per normal candidate (device, time, source, offset), three per failure candidate: verify at most 128
// per query (HTTP form field limit), so limit 500 takes 4.
const CANDIDATE_BATCH_SIZE: usize = 128;
/// `DocumentedLogReader.ONE_PER_LINE` (decision 0055): stage 2 and lists read without FINAL; physical copies of one
/// line (device_id, source, offset) share the sort key, so they sit together in ORDER BY and stored_at picks the
/// latest stored copy.
pub const ONE_PER_LINE: &str = ", stored_at DESC LIMIT 1 BY device_id, source, `offset`";
/// `DocumentedLogReader.BY_IDENTITY`: one line by identity without a time (detail): the latest stored copy, no FINAL.
pub const BY_IDENTITY: &str =
    " WHERE device_id={device:String} AND source={source:String} AND `offset`={offset:UInt64} ORDER BY stored_at DESC LIMIT 1";
/// DSH-501: first stage-1 time slice; later slices double.
const FIRST_SLICE_MILLIS: i64 = 5 * 60 * 1000;
/// Decision 0046 (DSH-501 follow-up, S15P31A508-166), same as `DocumentedLogReader.VERIFY_SETTINGS`: only the normal
/// table's stage 2 (full rows by the candidates' sort keys) skips the search_text text index. The candidate keys
/// already narrow the primary key range, so the index skips no granule and only adds posting-list reads (external SSD,
/// 19 B rows: same rows 2-5x faster). LIKE is still evaluated, so results are the same. Stage 1 keeps the index.
pub const VERIFY_SETTINGS: &str = " SETTINGS ignore_data_skipping_indices = 'st_ng2'";

/// Monotonic clock for the whole-request search deadline (DSH-508); tests replace it.
pub type Clock = Arc<dyn Fn() -> std::time::Duration + Send + Sync>;

fn system_clock() -> Clock {
    let start = std::time::Instant::now();
    Arc::new(move || start.elapsed())
}

/// Everything the api role reads, sharing one ClickHouse client.
pub struct Store {
    pub ch: Arc<Client>,
    table: String,
    database: String,
    rules: NoiseRules,
    noise_column: String,
    failure_noise_column: String,
    find_sql: HashMap<&'static str, String>,
    summary_sql: String,
    groups_sql: String,
    episode_sql: Vec<String>,
    content_columns: String,
    pub documented_gate: QueryGate,
    pub content_gate: QueryGate,
    clock: Clock,
}

/// `DocumentedLogReader.escapeLike`.
pub fn escape_like(text: &str) -> String {
    text.replace('\\', "\\\\").replace('%', "\\%").replace('_', "\\_")
}

fn window(device_id: Option<&str>, from: Instant, to: Instant) -> Params {
    let mut p = Params::new();
    p.put("deviceId", device_id.unwrap_or(""));
    p.put("allDevices", if device_id.is_none() { 1i64 } else { 0 });
    p.put("fromMs", java::epoch_millis(from));
    p.put("toMs", java::epoch_millis(to));
    p
}

fn codec_columns(row: &Row) -> StoredColumns {
    StoredColumns {
        event_time: java::of_epoch_millis(row.long("event_ms")),
        level: row.string("level"),
        event_group: row.string("event_group"),
        event_name: row.string("event_name"),
        method: row.string("method"),
        result: row.string("result"),
        err_text: row.string("err_text"),
        reason: row.string("reason"),
        carrier_id: row.string("carrier_id"),
        port_id: row.string("port_id"),
        alarm_name: row.string("alarm_name"),
        node: row.opt_long("node").map(|n| n as i32),
    }
}

fn decode_body(row: &Row) -> R<codec::Restored> {
    let shape = row.string("shape").unwrap_or_default();
    let remaining = row.string("remaining_json");
    let Some(remaining) = remaining else { return Err(Failure::Internal("INVALID_STORED_LOG")) };
    codec::decode(&shape, &remaining, &codec_columns(row)).map_err(Failure::Internal)
}

impl Store {
    pub fn new(ch: Arc<Client>, rules: NoiseRules) -> Store {
        let cfg = ch.config().clone();
        let table = cfg.table.clone();
        let noise_column = format!("{} AS noise_class", rules.class_expression(true));
        let failure_noise_column = format!("{} AS noise_class", rules.class_expression(false));
        let mut find_sql = HashMap::new();
        for f in NoiseFilter::ALL {
            find_sql.insert(
                f.value(),
                format!(
                    "SELECT device_id, source, toInt64(`offset`) AS offset_value, log_family, log_type,
       toUnixTimestamp64Milli(event_time) AS event_ms, event_time_source,
       level, event_group, event_name, parse_status, parse_error,
       toUnixTimestamp64Micro(collected_at) AS collected_us,
       toUnixTimestamp64Milli(stored_at) AS stored_ms,
       '' AS data_json, '' AS raw, {noise_column}, {BODY_COLUMNS}
FROM {table}
{WHERE}{}
ORDER BY event_time, device_id, source, `offset`
LIMIT {{limit:UInt32}}
",
                    noise::filter_condition(f, "noise_class")
                ),
            );
        }
        // `LogReader.SUMMARY` (decision 0055, replaces 0050): physical rows counted as-is, no FINAL, no per-line grouping.
        let summary_sql = format!(
            "SELECT parse_status, level, noise_class, count() AS n
FROM (
    SELECT parse_status, level, {noise_column}
    FROM {table}
{WHERE})
GROUP BY parse_status, level, noise_class
ORDER BY parse_status, level, noise_class
"
        );
        let class = rules.class_expression(true);
        // `NoiseReader.GROUPS` (decision 0055, replaces 0050): physical rows counted as-is.
        let groups_sql = format!(
            "SELECT noise_class, g, e, l, count() AS n, sum(bytes) AS raw_bytes,
       toUnixTimestamp64Milli(min(t)) AS first_ms, toUnixTimestamp64Milli(max(t)) AS last_ms
FROM (
    SELECT {class} AS noise_class,
           if(noise_class = 'none', '', toString(event_group)) AS g,
           if(noise_class = 'none', '', toString(event_name)) AS e,
           if(noise_class = 'none', '', toString(level)) AS l,
           raw_bytes AS bytes, event_time AS t
    FROM {table}
{WHERE})
GROUP BY noise_class, g, e, l
ORDER BY noise_class, n DESC, g, e, l
"
        );
        let episode_sql = rules
            .episode_rules()
            .map(|r| {
                let ep = r.episode.as_ref().expect("episode rule");
                format!(
                    "SELECT g, e, l, sum(length(segs)) AS episodes,
       max(arrayMax(arrayMap(s -> s[-1] - s[1], segs))) AS longest_ms
FROM (
    SELECT g, e, l, arraySplit((x, d) -> d > {gap}, ts, arrayDifference(ts)) AS segs
    FROM (
        SELECT device_id, toString(event_group) AS g, toString(event_name) AS e, toString(level) AS l,
               JSONExtractRaw(data_json, '{key}') AS episode_key,
               arraySort(groupArray(toUnixTimestamp64Milli(event_time))) AS ts
        FROM {table}
{WHERE}          AND {class} = '{cls}' AND {cond}
        GROUP BY device_id, g, e, l, episode_key
    )
)
GROUP BY g, e, l
",
                    gap = ep.max_gap_ms,
                    key = ep.key,
                    cls = r.noise_class,
                    cond = r.condition(true)
                )
            })
            .collect();
        let content_columns = format!(
            "SELECT device_id, source, toInt64(`offset`) AS offset_value, log_family, log_type,
       toUnixTimestamp64Milli(event_time) AS event_ms, event_time_source,
       level, event_group, event_name, parse_status, parse_error,
       toUnixTimestamp64Micro(collected_at) AS collected_us,
       toUnixTimestamp64Milli(stored_at) AS stored_ms, '' AS data_json, '' AS raw, {noise_column}, {BODY_COLUMNS}
FROM {table}
"
        );
        Store {
            ch,
            database: cfg.database,
            table,
            rules,
            noise_column,
            failure_noise_column,
            find_sql,
            summary_sql,
            groups_sql,
            episode_sql,
            content_columns,
            documented_gate: QueryGate::metered("documented", 4),
            content_gate: QueryGate::metered("content_search", 4),
            clock: system_clock(),
        }
    }

    pub fn noise_rules_version(&self) -> &str {
        &self.rules.version
    }

    fn noise_column(&self, failures: bool) -> &str {
        if failures {
            &self.failure_noise_column
        } else {
            &self.noise_column
        }
    }

    /// `LogReader.query`.
    async fn query(&self, sql: &str, params: &Params, query_id: Option<&str>) -> R<Vec<Row>> {
        self.ch.query(sql, params, query_id, Mode::Reader).await.map_err(|e| store_err("query", &e))
    }

    /// `LogReader.query(..., timeout)` with the time left before `deadline` (`DocumentedLogReader.remaining`):
    /// none left means the query is not sent and the search fails.
    async fn query_before(&self, sql: &str, params: &Params, query_id: Option<&str>, deadline: std::time::Duration) -> R<Vec<Row>> {
        let left = deadline.saturating_sub((self.clock)());
        if left.is_zero() {
            return Err(Failure::Store("search time limit reached".into()));
        }
        self.ch.query_within(sql, params, query_id, Mode::Reader, left).await.map_err(|e| store_err("query", &e))
    }

    // ---------- LogReader ----------

    /// `LogReader.toStoredLog`.
    pub fn to_stored_log(&self, r: &Row) -> R<StoredLog> {
        let shape = r.string("shape");
        let (data, raw) = if shape.as_deref().is_none_or(java::is_blank) {
            (parse_data(r.string("data_json").as_deref())?, r.string("raw"))
        } else {
            let d = decode_body(r)?;
            (Some(Value::Object(d.data)), Some(d.raw))
        };
        Ok(StoredLog {
            device_id: r.string("device_id"),
            source: r.string("source"),
            offset: r.long("offset_value"),
            log_family: r.string("log_family"),
            log_type: r.string("log_type"),
            event_time: Inst(java::of_epoch_millis(r.long("event_ms"))),
            event_time_source: r.string("event_time_source"),
            level: r.string("level"),
            event_group: r.string("event_group"),
            event_name: r.string("event_name"),
            parse_status: r.string("parse_status"),
            parse_error: r.string("parse_error"),
            collected_at: Inst(java::of_epoch_micros(r.long("collected_us"))),
            stored_at: Inst(java::of_epoch_millis(r.long("stored_ms"))),
            data_json: data,
            raw,
            noise_class: r.string("noise_class"),
        })
    }

    pub async fn find(&self, device_id: Option<&str>, from: Instant, to: Instant, limit: i32, noise: NoiseFilter) -> R<Vec<StoredLog>> {
        let mut p = window(device_id, from, to);
        let need = limit.max(0) as usize;
        let mut fetch = need;
        // Decision 0055: no FINAL; copies of one line are kept once in the app (`one_per_line`).
        let rows = loop {
            p.put("limit", fetch as i64);
            let raw = self.query(&self.find_sql[noise.value()], &p, None).await?;
            match one_per_line(raw, need, fetch, |r| (r.string("device_id").unwrap_or_default(), r.string("source").unwrap_or_default(), r.long("offset_value"))) {
                Ok(rows) => break rows,
                Err(more) => fetch = more,
            }
        };
        rows.iter().map(|r| self.to_stored_log(r)).collect()
    }

    pub async fn summarize(&self, device_id: Option<&str>, from: Instant, to: Instant) -> R<LogSummary> {
        let mut by_status = Map::new();
        let mut by_noise = Map::new();
        let mut by_level = Map::new();
        for k in [noise::NONE, noise::PERIODIC, noise::REPEAT] {
            by_noise.insert(k.into(), num(0));
        }
        let mut total = 0i64;
        let merge = |m: &mut Map<String, Value>, k: Option<String>, n: i64| {
            let k = k.unwrap_or_else(|| "null".into());
            let old = m.get(&k).and_then(Value::as_i64).unwrap_or(0);
            m.insert(k, num(old + n));
        };
        for r in self.query(&self.summary_sql, &window(device_id, from, to), None).await? {
            let n = r.long("n");
            merge(&mut by_status, r.string("parse_status"), n);
            merge(&mut by_noise, r.string("noise_class"), n);
            // 레벨 없는 줄(형식 오류 등)은 NONE — Java LogReader.levelKey 와 같은 규칙
            let level = r.string("level").filter(|l| !l.trim().is_empty()).unwrap_or_else(|| "NONE".into());
            merge(&mut by_level, Some(level), n);
            total += n;
        }
        Ok(LogSummary { total, by_parse_status: by_status, by_noise_class: by_noise, noise_rules: self.rules.version.clone(), by_level })
    }

    /// `LogReader.detailBody`.
    async fn detail_body(&self, device: &str, source: &str, offset: i64) -> R<Option<codec::Restored>> {
        let sql = format!(
            "SELECT toUnixTimestamp64Milli(event_time) AS event_ms, level, event_group, event_name, {BODY_COLUMNS} FROM {}{BY_IDENTITY}",
            self.table
        );
        let rows = self.query(&sql, &identity(device, source, offset), None).await?;
        rows.first().map(decode_body).transpose()
    }

    // ---------- NoiseReader ----------

    pub async fn noise_summary(&self, device_id: Option<&str>, from: Instant, to: Instant) -> R<NoiseSummary> {
        let params = window(device_id, from, to);
        let key = |g: &Option<String>, e: &Option<String>, l: &Option<String>| {
            format!("{}/{}/{}", g.as_deref().unwrap_or("null"), e.as_deref().unwrap_or("null"), l.as_deref().unwrap_or("null"))
        };
        let mut episodes: HashMap<String, (i64, i64)> = HashMap::new();
        for sql in &self.episode_sql {
            for r in self.query(sql, &params, None).await? {
                episodes.insert(key(&r.string("g"), &r.string("e"), &r.string("l")), (r.long("episodes"), r.long("longest_ms")));
            }
        }
        let (mut total, mut signal) = (0i64, 0i64);
        let mut groups = Vec::new();
        for r in self.query(&self.groups_sql, &params, None).await? {
            let n = r.long("n");
            total += n;
            let cls = r.string("noise_class");
            if cls.as_deref() == Some(noise::NONE) {
                signal += n;
                continue;
            }
            let (g, e, l) = (r.string("g"), r.string("e"), r.string("l"));
            let ep = episodes.get(&key(&g, &e, &l)).copied();
            groups.push(NoiseGroup {
                noise_class: cls,
                event_group: g,
                event_name: e,
                level: l,
                count: n,
                raw_bytes: r.long("raw_bytes"),
                first_event_time: Inst(java::of_epoch_millis(r.long("first_ms"))),
                last_event_time: Inst(java::of_epoch_millis(r.long("last_ms"))),
                episodes: ep.map(|x| x.0),
                longest_episode_ms: ep.map(|x| x.1),
            });
        }
        Ok(NoiseSummary { noise_rules: self.rules.version.clone(), total, hidden: total - signal, groups })
    }

    // ---------- DocumentedLogReader ----------

    pub async fn documented_search(&self, q: &DocumentedLogQuery, failures: bool) -> R<DocPage> {
        let _slot = self.documented_gate.acquire()?;
        let found = self.documented_rows(q, failures).await?;
        let limit = q.limit as usize;
        let more = found.len() > limit;
        let rows: Vec<Map<String, Value>> = if more { found[..limit].to_vec() } else { found };
        let next = if more {
            let last = rows.last().expect("limit >= 1");
            Some(DocNext {
                event_time: last.get("event_time").and_then(Value::as_str).unwrap_or_default().to_string(),
                device_id: last.get("device_id").and_then(Value::as_str).map(str::to_string),
                source: last.get("source").and_then(Value::as_str).map(str::to_string),
                offset: last.get("offset").and_then(Value::as_i64).unwrap_or_default(),
            })
        } else {
            None
        };
        let mut bytes = json::to_vec(&next).len() + 32;
        for row in &rows {
            bytes += json::to_vec(row).len() + 1;
        }
        if bytes > MAX_RESULT_BYTES {
            return Err(Failure::Store("search result byte limit reached".into()));
        }
        Ok(DocPage { rows, next_cursor: next })
    }

    /// `DocumentedLogReader.searchRows`: stage 1 finds candidate sort keys with light columns, stage 2 reads full rows
    /// for those keys only (decision 0055: no FINAL), with the same filters again, the four-value sort-key tuple in the
    /// normal table ((device_id, source, offset) in the failure table) and `ONE_PER_LINE` for copies. Candidates are
    /// kept once per line before stage 2 and `seen` drops copies across chunks. If a chunk read every candidate down
    /// to its last 4-key L, [L, previous upper) holds every matching row; short pages continue below L, so copies and
    /// equal-time ties never truncate a page.
    /// DSH-508: however many rounds run, the whole request stays inside query-timeout. Each query gets only the time
    /// left; when it is used up the collected rows are dropped and the search fails (no partial 200).
    async fn documented_rows(&self, q: &DocumentedLogQuery, failures: bool) -> R<Vec<Map<String, Value>>> {
        let fetch = q.limit as usize + 1;
        let mut found = Vec::with_capacity(fetch);
        let mut seen: std::collections::HashSet<(String, String, i64)> = std::collections::HashSet::new();
        let mut bytes = 0usize;
        let search_id = random_uuid();
        let deadline = (self.clock)() + self.ch.config().query_timeout;
        let mut upper: Option<SearchKey> = None;
        while found.len() < fetch {
            // DSH-501: one stage-1 scan finds the page's limit + 1 physical candidates (it used to re-scan the same
            // time range 128 at a time, up to 4 times per page). Only verification is split, for the binding limit.
            let candidates = self.documented_candidates(q, failures, upper.as_ref(), fetch, &search_id, deadline).await?;
            if candidates.is_empty() {
                break;
            }
            let mut chunk_upper = upper.clone();
            for chunk in candidates.chunks(CANDIDATE_BATCH_SIZE) {
                if found.len() >= fetch {
                    break;
                }
                // Last key and size of the physical chunk before de-duplication: [lower, chunk_upper) is complete.
                let lower = SearchKey::of(chunk.last().expect("non-empty"));
                // Physical copies of one line are kept once in the app first (LIMIT = number of distinct lines). A LIMIT
                // of only the remaining count would let a line seen in an earlier chunk hide a valid row.
                let keys = distinct_lines(chunk, failures);
                let vq = self.build(q, failures, true, chunk_upper.as_ref(), Some(&lower), Some(&keys), keys.len() as i32, Some(&search_id), None)?;
                for row in self.query_before(&vq.sql, &vq.params, vq.query_id.as_deref(), deadline).await? {
                    let key = SearchKey::of(&row);
                    if seen.insert((key.device.clone().unwrap_or_default(), key.source.clone().unwrap_or_default(), key.offset)) {
                        let value = doc_summary(&row, failures);
                        bytes += json::to_vec(&value).len() + 1;
                        if bytes > MAX_RESULT_BYTES {
                            return Err(Failure::Store("search result byte limit reached".into()));
                        }
                        found.push(value);
                    }
                    if found.len() == fetch {
                        break;
                    }
                }
                chunk_upper = Some(lower);
            }
            if candidates.len() < fetch {
                break;
            }
            upper = Some(SearchKey::of(candidates.last().expect("non-empty")));
        }
        Ok(found)
    }

    /// `DocumentedLogReader.candidates` (DSH-501): stage-1 physical candidates, newest slice first. From the upper bound
    /// (cursor, previous round or `to`) slices of 5, 10, 20, ... minutes are read until `need` rows are found or `from`
    /// is reached. The slices do not overlap and go down, so the concatenation equals the first `need` rows of one
    /// whole-window read. Each slice uses the time left before the request deadline (DSH-508).
    async fn documented_candidates(
        &self,
        q: &DocumentedLogQuery,
        failures: bool,
        upper: Option<&SearchKey>,
        need: usize,
        search_id: &str,
        deadline: std::time::Duration,
    ) -> R<Vec<Row>> {
        let from = java::epoch_millis(q.from);
        let mut hi = java::epoch_millis(q.to);
        if let Some(c) = &q.request.cursor {
            // Instant.parse: a time without seconds passed OffsetDateTime.parse but fails here (uncaught → 500).
            let t = oht_core::time::parse_instant(c.event_time.as_deref().unwrap_or_default())
                .ok_or(Failure::Internal("DateTimeParseException"))?;
            hi = hi.min(java::epoch_millis(t) + 1);
        }
        if let Some(k) = upper {
            hi = hi.min(k.time + 1);
        }
        let mut out = Vec::with_capacity(need);
        let mut length = FIRST_SLICE_MILLIS;
        while hi > from && out.len() < need {
            let lo = from.max(hi.saturating_sub(length));
            let sq = self.build(q, failures, false, upper, None, None, (need - out.len()) as i32, Some(search_id), Some((lo, hi)))?;
            out.extend(self.query_before(&sq.sql, &sq.params, sq.query_id.as_deref(), deadline).await?);
            hi = lo;
            length = length.saturating_mul(2);
        }
        Ok(out)
    }

    /// `DocumentedLogReader.build` (public for tests: the final single-step form).
    pub fn build_final(&self, q: &DocumentedLogQuery, failures: bool) -> R<BuiltQuery> {
        self.build(q, failures, true, None, None, None, q.limit + 1, None, None)
    }

    #[allow(clippy::too_many_arguments)]
    fn build(
        &self,
        q: &DocumentedLogQuery,
        failures: bool,
        full_rows: bool,
        upper: Option<&SearchKey>,
        lower: Option<&SearchKey>,
        candidates: Option<&[SearchKey]>,
        fetch: i32,
        search_id: Option<&str>,
        // Stage-1 time slice [from, to) in milliseconds; None reads the whole request window.
        slice: Option<(i64, i64)>,
    ) -> R<BuiltQuery> {
        let r = &q.request;
        let mut p = Params::new();
        let (from, to) = slice.unwrap_or((java::epoch_millis(q.from), java::epoch_millis(q.to)));
        p.put("from", from);
        p.put("to", to);
        p.put("limit", fetch);
        let stage = if !full_rows {
            "/* sto403_candidates */ "
        } else if candidates.is_some() {
            "/* sto403_verified */ "
        } else {
            ""
        };
        let mut sql = String::from("SELECT ");
        sql.push_str(stage);
        if let Some(id) = search_id {
            sql.push_str(&format!("/* sto403_search={id} */ "));
        }
        sql.push_str(if full_rows { DOC_COLUMNS } else { CANDIDATE_COLUMNS });
        // Stage-1 candidates need identity and time only; the noise class (reads JSON values per row) only when filtering.
        if full_rows || !matches!(q.noise, NoiseFilter::Include) {
            sql.push_str(", ");
            sql.push_str(self.noise_column(failures));
        }
        if full_rows && failures {
            sql.push_str(", failure_reason");
        }
        sql.push_str(" FROM ");
        sql.push_str(if failures { "log_failures" } else { &self.table });
        sql.push_str(" WHERE event_time >= fromUnixTimestamp64Milli({from:Int64}, 'UTC')");
        sql.push_str(" AND event_time < fromUnixTimestamp64Milli({to:Int64}, 'UTC')");
        let in_list = |sql: &mut String, p: &mut Params, column: &str, values: &Option<Vec<Option<String>>>| {
            let Some(values) = values.as_ref().filter(|v| !v.is_empty()) else { return };
            let keys: Vec<String> = values
                .iter()
                .enumerate()
                .map(|(i, v)| {
                    let key = format!("{column}{i}");
                    p.put(key.clone(), v.clone().unwrap_or_default());
                    format!("{{{key}:String}}")
                })
                .collect();
            sql.push_str(&format!(" AND {column} IN [{}]", keys.join(",")));
        };
        in_list(&mut sql, &mut p, "device_id", &r.device_ids);
        in_list(&mut sql, &mut p, "logger", &r.loggers);
        in_list(&mut sql, &mut p, "level", &r.levels);
        in_list(&mut sql, &mut p, "grp", &r.groups);
        in_list(&mut sql, &mut p, "type", &r.types);
        if let Some(m) = &r.method {
            p.put("method", m.clone());
            sql.push_str(" AND method = {method:String}");
        }
        if let Some(n) = r.node {
            p.put("node", n);
            sql.push_str(" AND node = {node:Int32}");
        }
        if let Some(n) = r.alarm_code {
            p.put("alarm_code", n);
            sql.push_str(" AND alarm_code = {alarm_code:Int32}");
        }
        if r.only_errors == Some(true) || error_levels_only(&r.levels) {
            // DSH-501: level has no index (before 008 level_set). Asking only for ERROR/FATAL lets the is_error minmax
            // index (= level IN ('ERROR','FATAL'); the failure table also counts result='fail') skip granules without
            // errors. The level condition stays, so the result is the same.
            sql.push_str(" AND is_error = 1");
        }
        if let Some(t) = &r.text {
            p.put("text", format!("%{}%", escape_like(t)));
            sql.push_str(" AND search_text LIKE {text:String}");
        }
        if let Some(m) = &r.message {
            p.put("message", format!("%{}%", escape_like(m)));
            sql.push_str(" AND (err_text LIKE {message:String} OR reason LIKE {message:String})");
        }
        for (key, m) in [("carrier_id", &r.carrier_id), ("port_id", &r.port_id)] {
            let Some(m) = m else { continue };
            let value = m.value.clone().unwrap_or_default();
            if m.r#match.as_deref() == Some("exact") {
                p.put(key, value);
                sql.push_str(&format!(" AND {key} = {{{key}:String}}"));
            } else {
                p.put(key, format!("{}%", escape_like(&value)));
                sql.push_str(&format!(" AND {key} LIKE {{{key}:String}}"));
            }
        }
        if let Some(data) = &r.data {
            for (i, c) in data.iter().enumerate() {
                let c = c.as_ref().expect("validated");
                let path: Vec<&str> = c.path.as_deref().unwrap_or_default().split('.').collect();
                let name = format!("value{i}");
                let value = c.value.as_ref().expect("validated");
                let kind = match value {
                    Value::String(_) => "String",
                    Value::Bool(_) => "UInt8",
                    _ => "Float64",
                };
                let expression = if failures {
                    let keys: Vec<String> = path
                        .iter()
                        .enumerate()
                        .map(|(j, part)| {
                            let key = format!("path{i}_{j}");
                            p.put(key.clone(), *part);
                            format!("{{{key}:String}}")
                        })
                        .collect();
                    let args = format!("failure_data, {}", keys.join(", "));
                    let types = match value {
                        Value::String(_) => "('String')",
                        Value::Bool(_) => "('Bool')",
                        _ => "('Int64','UInt64','Double')",
                    };
                    sql.push_str(&format!(" AND JSONType({args}) IN {types}"));
                    match value {
                        Value::String(_) => format!("JSONExtractString({args})"),
                        Value::Bool(_) => format!("JSONExtractBool({args})"),
                        _ => format!("JSONExtractFloat({args})"),
                    }
                } else {
                    let sub = format!("data.`{}`", path.join("`.`"));
                    match value {
                        Value::String(_) => format!("dynamicElement({sub}, 'String')"),
                        Value::Bool(_) => format!("dynamicElement({sub}, 'Bool')"),
                        _ => format!(
                            "coalesce(toFloat64(dynamicElement({sub}, 'Int64')), toFloat64(dynamicElement({sub}, 'UInt64')), dynamicElement({sub}, 'Float64'))"
                        ),
                    }
                };
                match value {
                    Value::String(s) => p.put(name.clone(), s.clone()),
                    Value::Bool(b) => p.put(name.clone(), i64::from(*b)),
                    Value::Number(n) => p.put(name.clone(), json::as_double(n)),
                    _ => {}
                }
                sql.push_str(&format!(" AND {expression} {} {{{name}:{kind}}}", c.op.as_deref().unwrap_or_default()));
            }
        }
        sql.push_str(&noise::filter_condition(q.noise, "noise_class"));
        if let Some(c) = &r.cursor {
            // Instant.parse: a time without seconds passed OffsetDateTime.parse but fails here (uncaught → 500).
            let t = oht_core::time::parse_instant(c.event_time.as_deref().unwrap_or_default())
                .ok_or(Failure::Internal("DateTimeParseException"))?;
            p.put("cursor_time", java::epoch_millis(t));
            p.put("cursor_device", c.device_id.clone().unwrap_or_default());
            p.put("cursor_source", c.source.clone().unwrap_or_default());
            p.put("cursor_offset", c.offset.unwrap_or_default());
            sql.push_str(" AND event_time <= fromUnixTimestamp64Milli({cursor_time:Int64}, 'UTC')");
            sql.push_str(" AND (event_time, device_id, source, `offset`) < (fromUnixTimestamp64Milli({cursor_time:Int64}, 'UTC'), {cursor_device:String}, {cursor_source:String}, {cursor_offset:UInt64})");
        }
        if let Some(k) = upper {
            bound(&mut sql, &mut p, "scan_upper", k, false);
        }
        if let Some(k) = lower {
            bound(&mut sql, &mut p, "scan_lower", k, true);
        }
        if let Some(keys) = candidates {
            // Decision 0055: candidates by sort-key tuple (normal = the four primary-key values, so only their granules
            // are read). The filters are applied again to every copy.
            let tuples: Vec<String> = keys
                .iter()
                .enumerate()
                .map(|(index, k)| {
                    let prefix = format!("candidate{index}");
                    p.put(format!("{prefix}_device"), k.device.clone().unwrap_or_default());
                    if !failures {
                        p.put(format!("{prefix}_time"), k.time);
                    }
                    p.put(format!("{prefix}_source"), k.source.clone().unwrap_or_default());
                    p.put(format!("{prefix}_offset"), k.offset);
                    let time = if failures { String::new() } else { format!("fromUnixTimestamp64Milli({{{prefix}_time:Int64}}, 'UTC'),") };
                    format!("({{{prefix}_device:String}},{time}{{{prefix}_source:String}},{{{prefix}_offset:UInt64}})")
                })
                .collect();
            let key = if failures { "(device_id, source, `offset`)" } else { "(device_id, event_time, source, `offset`)" };
            sql.push_str(&format!(" AND {key} IN ({})", tuples.join(",")));
        }
        sql.push_str(" ORDER BY event_time DESC, device_id DESC, source DESC, `offset` DESC");
        if full_rows {
            sql.push_str(ONE_PER_LINE);
        }
        sql.push_str(" LIMIT {limit:UInt32}");
        if candidates.is_some() && !failures {
            sql.push_str(VERIFY_SETTINGS);
        }
        let query_id = search_id.map(|id| {
            format!("sto403-search-{id}-{}-{}", if full_rows { "verified" } else { "candidates" }, random_uuid())
        });
        Ok(BuiltQuery { sql, params: p, query_id })
    }

    /// `DocumentedLogReader.detail`.
    pub async fn documented_detail(&self, device: &str, source: &str, offset: i64, storage: Option<&str>) -> R<Option<Map<String, Value>>> {
        let p = identity(device, source, offset);
        let where_ = BY_IDENTITY;
        let normal = if storage == Some("failed") {
            Vec::new()
        } else {
            let sql = format!("SELECT {DOC_COLUMNS}, {}, shape, toJSONString(data) AS remaining_json FROM {}{where_}", self.noise_column, self.table);
            self.query(&sql, &p, None).await?
        };
        let failed = if storage == Some("stored") {
            Vec::new()
        } else {
            let sql = format!("SELECT {DOC_COLUMNS}, {}, failure_reason, data_json, raw FROM log_failures{where_}", self.failure_noise_column);
            self.query(&sql, &p, None).await?
        };
        if normal.is_empty() && failed.is_empty() {
            return Ok(None);
        }
        let failure = normal.is_empty() || (!failed.is_empty() && failed[0].long("stored_ms") >= normal[0].long("stored_ms"));
        let row = if failure { &failed[0] } else { &normal[0] };
        let mut result = doc_summary(row, failure);
        let data = if failure {
            result.insert("raw".into(), opt(row.string("raw")));
            row.string("data_json").filter(|j| !java::is_blank(j)).and_then(|j| json::read_tree(&j))
        } else {
            let d = decode_body(row)?;
            result.insert("raw".into(), Value::String(d.raw));
            Some(Value::Object(d.data))
        };
        match data {
            Some(Value::Object(mut m)) => {
                for k in PROMOTED {
                    m.shift_remove(k);
                }
                result.insert("data".into(), Value::Object(m));
            }
            _ => {
                result.insert("data".into(), Value::Null);
            }
        }
        Ok(Some(result))
    }

    // ---------- LogSearchReader (QueryDSL over JDBC) ----------

    fn jdbc_table(&self) -> String {
        format!("`{}`.`{}` `logs`", self.database, self.table)
    }

    fn timeout_clause(&self) -> String {
        format!("\nSETTINGS max_execution_time = {}", self.ch.config().query_timeout.as_secs().max(1))
    }

    async fn jdbc(&self, sql: &str, params: &Params) -> R<Vec<Row>> {
        self.ch
            .query(sql, params, None, Mode::Jdbc)
            .await
            .map_err(|e| Failure::Store(format!("query failed: {}", e.describe_jdbc())))
    }

    /// `LogSearchReader.conditions`.
    fn conditions(&self, c: &Criteria, with_cursor: bool, b: &mut Binder) -> String {
        let mut parts = Vec::new();
        if !c.device_ids.is_empty() {
            parts.push(b.in_list("`logs`.`device_id`", &c.device_ids));
        }
        parts.push(format!("`logs`.`event_time` >= fromUnixTimestamp64Milli({}, 'UTC')", b.int(java::epoch_millis(c.from))));
        parts.push(format!("`logs`.`event_time` < fromUnixTimestamp64Milli({}, 'UTC')", b.int(java::epoch_millis(c.to))));
        if !c.log_families.is_empty() {
            parts.push(b.in_list("`logs`.`log_family`", &c.log_families));
        }
        if !c.log_types.is_empty() {
            parts.push(b.in_list("`logs`.`log_type`", &c.log_types));
        }
        if !c.levels.is_empty() {
            parts.push(b.in_list("`logs`.`level`", &c.levels));
        }
        if let (true, Some(p)) = (with_cursor, &c.after) {
            let ms = java::epoch_millis(p.event_time);
            let (cmp, tuple) = if c.descending { ("<=", "<") } else { (">=", ">") };
            parts.push(format!(
                "(`logs`.`event_time` {cmp} fromUnixTimestamp64Milli({}, 'UTC') and (`logs`.`event_time`, `logs`.`device_id`, `logs`.`source`, `logs`.`offset`) {tuple} (fromUnixTimestamp64Milli({}, 'UTC'), {}, {}, {}))",
                b.int(ms),
                b.int(ms),
                b.str(&p.device_id),
                b.str(&p.source),
                b.uint(p.offset)
            ));
        }
        parts.join(" and ")
    }

    /// `LogSearchReader.query(Criteria)`.
    pub fn list_query(&self, c: &Criteria) -> (String, Params) {
        let mut b = Binder::default();
        let dir = if c.descending { "desc" } else { "asc" };
        let where_ = self.conditions(c, true, &mut b);
        let mut sql = format!(
            "select `logs`.`device_id`, `logs`.`source`, `logs`.`offset`, toUnixTimestamp64Milli(`logs`.`event_time`), `logs`.`event_time_source`, `logs`.`log_family`, `logs`.`log_type`, `logs`.`level`, `logs`.`event_group`, `logs`.`event_name`, `logs`.`parse_status`, `logs`.`parse_error`\nfrom {}\nwhere {where_}\norder by `logs`.`event_time` {dir}, `logs`.`device_id` {dir}, `logs`.`source` {dir}, `logs`.`offset` {dir}\nlimit {}",
            self.jdbc_table(),
            b.uint(c.limit as i64 + 1)
        );
        sql.push_str(&self.timeout_clause());
        (sql, b.params)
    }

    /// `LogSearchReader.dataJsonQuery`: page rows by the four sort-key values (no FINAL; copies of a line are equal and
    /// collapse in the map).
    pub fn data_json_query(&self, items: &[ListItem]) -> (String, Params) {
        let mut b = Binder::default();
        let tuples: Vec<String> = items
            .iter()
            .map(|i| {
                format!(
                    "({}, fromUnixTimestamp64Milli({}, 'UTC'), {}, {})",
                    b.str(i.device_id.as_deref().unwrap_or_default()),
                    b.int(java::epoch_millis(i.event_time.0)),
                    b.str(i.source.as_deref().unwrap_or_default()),
                    b.uint(i.offset)
                )
            })
            .collect();
        let sql = format!(
            "select `logs`.`device_id`, `logs`.`source`, `logs`.`offset`, `logs`.`data_json`\nfrom {}\nwhere (`logs`.`device_id`, `logs`.`event_time`, `logs`.`source`, `logs`.`offset`) in ({}){}",
            self.jdbc_table(),
            tuples.join(", "),
            self.timeout_clause()
        );
        (sql, b.params)
    }

    /// `LogSearchReader.anchorQuery`.
    pub fn anchor_query(&self, device: &str, source: &str, offset: i64) -> (String, Params) {
        let mut b = Binder::default();
        let sql = format!(
            "select `logs`.`device_id`, `logs`.`source`, `logs`.`offset`, toUnixTimestamp64Milli(`logs`.`event_time`), `logs`.`event_time_source`, `logs`.`log_family`, `logs`.`log_type`, `logs`.`level`, `logs`.`event_group`, `logs`.`event_name`, `logs`.`parse_status`, `logs`.`parse_error`, toUnixTimestamp64Micro(`logs`.`collected_at`), toUnixTimestamp64Milli(`logs`.`received_at`), toUnixTimestamp64Milli(`logs`.`stored_at`), `logs`.`data_json`, `logs`.`raw`\nfrom {}\nwhere `logs`.`device_id` = {} and `logs`.`source` = {} and `logs`.`offset` = {}\norder by `logs`.`stored_at` desc\nlimit {}{}",
            self.jdbc_table(),
            b.str(device),
            b.str(source),
            b.uint(offset),
            b.uint(1),
            self.timeout_clause()
        );
        (sql, b.params)
    }

    fn to_item(t: &Row) -> ListItem {
        let s = |i| cell_string(t.at(i));
        ListItem {
            device_id: s(0),
            source: s(1),
            offset: cell_long(t.at(2)),
            event_time: Inst(java::of_epoch_millis(cell_long(t.at(3)))),
            event_time_source: s(4),
            log_family: s(5),
            log_type: s(6),
            level: s(7),
            event_group: s(8),
            event_name: s(9),
            parse_status: s(10),
            parse_error: s(11),
            summary: String::new(),
        }
    }

    pub async fn search(&self, c: &Criteria) -> R<SearchPage> {
        // Decision 0055: no FINAL; copies of one line are kept once in the app (`one_per_line`).
        let need = c.limit as usize + 1;
        let mut fetch = need;
        let rows = loop {
            let (sql, params) = self.list_query(&Criteria { limit: fetch as i32 - 1, ..c.clone() });
            let raw = self.jdbc(&sql, &params).await?;
            match one_per_line(raw, need, fetch, |t| (cell_string(t.at(0)).unwrap_or_default(), cell_string(t.at(1)).unwrap_or_default(), cell_long(t.at(2)))) {
                Ok(rows) => break rows,
                Err(more) => fetch = more,
            }
        };
        let items: Vec<ListItem> = rows.iter().take(c.limit as usize).map(Store::to_item).collect();
        let next = if rows.len() > c.limit as usize { items.last().map(position) } else { None };
        Ok(SearchPage { items: self.with_summaries(items).await?, next })
    }

    async fn with_summaries(&self, items: Vec<ListItem>) -> R<Vec<ListItem>> {
        if items.is_empty() {
            return Ok(items);
        }
        let (sql, params) = self.data_json_query(&items);
        let mut data: HashMap<(String, String, i64), Option<String>> = HashMap::new();
        for t in self.jdbc(&sql, &params).await? {
            data.insert(
                (cell_string(t.at(0)).unwrap_or_default(), cell_string(t.at(1)).unwrap_or_default(), cell_long(t.at(2))),
                cell_string(t.at(3)),
            );
        }
        Ok(items
            .into_iter()
            .map(|mut i| {
                let key = (i.device_id.clone().unwrap_or_default(), i.source.clone().unwrap_or_default(), i.offset);
                let dj = data.get(&key).cloned().flatten();
                i.summary = summary::of(i.event_group.as_deref(), i.event_name.as_deref(), dj.as_deref());
                i
            })
            .collect())
    }

    /// `LogSearchReader.anchor`.
    async fn anchor(&self, device: &str, source: &str, offset: i64) -> R<Option<Detail>> {
        let (sql, params) = self.anchor_query(device, source, offset);
        let rows = self.jdbc(&sql, &params).await?;
        let Some(t) = rows.first() else { return Ok(None) };
        let mut item = Store::to_item(t);
        let data_json = cell_string(t.at(15));
        let body = self.detail_body(device, source, offset).await?;
        item.summary = summary::of(item.event_group.as_deref(), item.event_name.as_deref(), data_json.as_deref());
        let (dj, raw) = match body {
            None => (data_json, cell_string(t.at(16))),
            Some(b) => (Some(json::to_string(&Value::Object(b.data))), Some(b.raw)),
        };
        Ok(Some(Detail {
            item,
            collected_at: java::of_epoch_micros(cell_long(t.at(12))),
            received_at: java::of_epoch_millis(cell_long(t.at(13))),
            stored_at: java::of_epoch_millis(cell_long(t.at(14))),
            data_json: dj,
            raw,
        }))
    }

    /// `LogSearchReader.context`.
    pub async fn context(&self, device: &str, source: &str, offset: i64, before: i32, after: i32, window_ms: i64) -> R<Option<Context>> {
        let Some(anchor) = self.anchor(device, source, offset).await? else { return Ok(None) };
        let a = &anchor.item;
        let at = position(a);
        let t = a.event_time.0;
        let criteria = |from, to, descending, limit| Criteria {
            device_ids: vec![device.to_string()],
            from,
            to,
            log_families: vec![],
            log_types: vec![],
            levels: vec![],
            descending,
            limit,
            after: Some(at.clone()),
        };
        let older = if before == 0 {
            SearchPage { items: vec![], next: None }
        } else {
            self.search(&criteria(java::plus_millis(t, -window_ms), java::plus_millis(t, 1), true, before)).await?
        };
        let newer = if after == 0 {
            SearchPage { items: vec![], next: None }
        } else {
            self.search(&criteria(t, java::plus_millis(t, window_ms), false, after)).await?
        };
        let mut older_items = older.items;
        older_items.reverse();
        Ok(Some(Context { anchor, before: older_items, after: newer.items, more_before: older.next.is_some(), more_after: newer.next.is_some() }))
    }

    // ---------- LogContentSearchReader ----------

    /// `LogContentSearchReader.search`.
    pub async fn content_search(&self, q: &LogSearchQuery, cursor: Option<(i64, String, String, i64)>) -> R<Vec<StoredLog>> {
        if !q.data_conditions.iter().any(|c| PROMOTED.contains(&c.path.as_str())) {
            return self.content_batch(q, cursor.as_ref()).await;
        }
        let deadline = std::time::Instant::now() + self.ch.config().query_timeout;
        let mut found = Vec::new();
        let mut after = cursor;
        loop {
            let batch = self.content_batch(q, after.as_ref()).await?;
            for row in &batch {
                if matches_original_data(row, q) {
                    found.push(row.clone());
                }
                if found.len() > q.limit as usize {
                    return Ok(found);
                }
            }
            if batch.len() < q.limit as usize + 1 {
                return Ok(found);
            }
            let last = batch.last().expect("non-empty");
            after = Some((
                java::epoch_millis(last.event_time.0),
                last.device_id.clone().unwrap_or_default(),
                last.source.clone().unwrap_or_default(),
                last.offset,
            ));
            if std::time::Instant::now() >= deadline {
                return Err(Failure::Store("legacy search candidate scan timed out".into()));
            }
        }
    }

    pub fn content_sql(&self, q: &LogSearchQuery, cursor: Option<&(i64, String, String, i64)>) -> (String, Params) {
        let mut p = Params::new();
        p.put("fromMs", java::epoch_millis(q.from.0));
        p.put("toMs", java::epoch_millis(q.to.0));
        p.put("limit", q.limit + 1);
        // Keep the source column when JSON predicates use it; an empty alias would shadow it in WHERE.
        let mut sql = if q.data_conditions.is_empty() {
            self.content_columns.clone()
        } else {
            self.content_columns.replace("'' AS data_json", "data_json")
        };
        sql.push_str(
            "WHERE event_time >= fromUnixTimestamp64Milli({fromMs:Int64}, 'UTC')
  AND event_time < fromUnixTimestamp64Milli({toMs:Int64}, 'UTC')
",
        );
        let string_array = |p: &mut Params, name: &str, values: &[String]| {
            let keys: Vec<String> = values
                .iter()
                .enumerate()
                .map(|(i, v)| {
                    let key = format!("{name}{i}");
                    p.put(key.clone(), v.clone());
                    format!("{{{key}:String}}")
                })
                .collect();
            format!("[{}]", keys.join(","))
        };
        for (column, name, values) in [("device_id", "devices", &q.device_ids), ("log_type", "types", &q.log_types), ("level", "levels", &q.levels)] {
            if !values.is_empty() {
                let arr = string_array(&mut p, name, values);
                sql.push_str(&format!(" AND {column} IN {arr}"));
            }
        }
        if q.only_errors {
            sql.push_str(" AND is_error = 1");
        }
        if let Some(text) = &q.text {
            if q.text_mode == "contains" {
                p.put("text", format!("%{}%", escape_like(text)));
                sql.push_str(" AND search_text LIKE {text:String}");
            } else {
                p.put("tokenPattern", "[\\p{L}\\p{N}_]+");
                let arr = string_array(&mut p, "token", &q.tokens);
                sql.push_str(&format!(" AND hasAll(extractAll(search_text, {{tokenPattern:String}}), {arr})"));
            }
        }
        for (i, c) in q.data_conditions.iter().enumerate() {
            let path = format!("{{path{i}:String}}");
            let value = format!("value{i}");
            p.put(format!("path{i}"), c.path.clone());
            let op = match c.op.as_str() {
                "gte" => ">=",
                "lte" => "<=",
                _ => "=",
            };
            match &c.value {
                Value::String(s) => {
                    p.put(value.clone(), s.clone());
                    sql.push_str(&format!(
                        " AND JSONType(data_json, {path}) = 'String' AND JSONExtractString(data_json, {path}) = {{{value}:String}}"
                    ));
                }
                Value::Bool(b) => {
                    p.put(value.clone(), i64::from(*b));
                    sql.push_str(&format!(
                        " AND JSONType(data_json, {path}) = 'Bool' AND JSONExtractBool(data_json, {path}) = {{{value}:UInt8}}"
                    ));
                }
                Value::Number(n) => {
                    p.put(value.clone(), json::as_double(n));
                    sql.push_str(&format!(
                        " AND JSONType(data_json, {path}) IN ('Int64', 'UInt64', 'Double') AND JSONExtractFloat(data_json, {path}) {op} {{{value}:Float64}}"
                    ));
                }
                _ => {}
            }
        }
        if let Some((ms, device, source, offset)) = cursor {
            p.put("cursorTime", *ms);
            p.put("cursorDevice", device.clone());
            p.put("cursorSource", source.clone());
            p.put("cursorOffset", *offset);
            sql.push_str(
                " AND event_time <= fromUnixTimestamp64Milli({cursorTime:Int64}, 'UTC')
 AND (event_time, device_id, source, `offset`) <
     (fromUnixTimestamp64Milli({cursorTime:Int64}, 'UTC'), {cursorDevice:String},
      {cursorSource:String}, {cursorOffset:UInt64})
",
            );
        }
        sql.push_str(" ORDER BY event_time DESC, device_id DESC, source DESC, `offset` DESC LIMIT {limit:UInt32}");
        (sql, p)
    }

    async fn content_batch(&self, q: &LogSearchQuery, cursor: Option<&(i64, String, String, i64)>) -> R<Vec<StoredLog>> {
        let (sql, mut p) = self.content_sql(q, cursor);
        // Decision 0055: no FINAL; copies of one line are kept once in the app (`one_per_line`).
        let need = q.limit as usize + 1;
        let mut fetch = need;
        loop {
            p.put("limit", fetch as i64);
            let raw = self.content_execute(&sql, &p).await?;
            match one_per_line(raw, need, fetch, |s| (s.device_id.clone().unwrap_or_default(), s.source.clone().unwrap_or_default(), s.offset)) {
                Ok(rows) => return Ok(rows),
                Err(more) => fetch = more,
            }
        }
    }

    /// `LogContentSearchReader.recent` (SSE live tail).
    pub async fn recent(&self, device_id: Option<&str>, since: Instant, limit: i32) -> R<Vec<StoredLog>> {
        let mut p = Params::new();
        p.put("since", java::epoch_millis(since));
        p.put("limit", limit);
        // `LogContentSearchReader.recent`: live tail without FINAL; the stream drops copies of the same line.
        let columns = &self.content_columns;
        let mut sql = format!("{columns} WHERE stored_at >= fromUnixTimestamp64Milli({{since:Int64}}, 'UTC')");
        if let Some(d) = device_id {
            sql.push_str(" AND device_id = {device:String}");
            p.put("device", d);
        }
        sql.push_str(" ORDER BY stored_at, device_id, source, `offset` LIMIT {limit:UInt32}");
        self.content_execute(&sql, &p).await
    }

    async fn content_execute(&self, sql: &str, p: &Params) -> R<Vec<StoredLog>> {
        let _slot = self.content_gate.acquire()?;
        let rows = self.query(sql, p, None).await?;
        rows.iter().map(|r| self.to_stored_log(r)).collect()
    }

    /// `ClickHouseHealthIndicator`: physical rows of the target table (no FINAL).
    pub async fn health(&self) -> Result<i64, ChError> {
        let rows = self.ch.query(&format!("SELECT count() AS n FROM {}", self.table), &Params::new(), None, Mode::Plain).await?;
        Ok(rows.first().map(|r| r.long("n")).unwrap_or(0))
    }

    pub fn table_name(&self) -> String {
        format!("{}.{}", self.database, self.table)
    }
}

fn identity(device: &str, source: &str, offset: i64) -> Params {
    let mut p = Params::new();
    p.put("device", device);
    p.put("source", source);
    p.put("offset", offset);
    p
}

/// `LogReader.parseData`.
fn parse_data(json_text: Option<&str>) -> R<Option<Value>> {
    let Some(text) = json_text.filter(|t| !java::is_blank(t)) else { return Ok(None) };
    match json::read_tree(text) {
        Some(v @ Value::Object(_)) => Ok(Some(v)),
        Some(_) => Err(Failure::Store("stored data_json must be an object".into())),
        None => Err(Failure::Store("decode stored data_json failed: StreamReadException".into())),
    }
}

/// `LogContentSearchReader.matchesOriginalData`.
pub fn matches_original_data(row: &StoredLog, q: &LogSearchQuery) -> bool {
    for c in &q.data_conditions {
        let value = row.data_json.as_ref().and_then(|d| d.get(&c.path));
        let Some(value) = value.filter(|v| !v.is_null()) else { return false };
        match &c.value {
            Value::String(e) => {
                if value.as_str() != Some(e.as_str()) {
                    return false;
                }
            }
            Value::Bool(e) => {
                if value.as_bool() != Some(*e) {
                    return false;
                }
            }
            Value::Number(e) => {
                let Value::Number(v) = value else { return false };
                // Double.compare: -0.0 < 0.0, NaN is largest.
                let cmp = java_double_compare(json::as_double(v), json::as_double(e));
                let fails = (c.op == "eq" && cmp != std::cmp::Ordering::Equal)
                    || (c.op == "gte" && cmp == std::cmp::Ordering::Less)
                    || (c.op == "lte" && cmp == std::cmp::Ordering::Greater);
                if fails {
                    return false;
                }
            }
            _ => {}
        }
    }
    true
}

fn java_double_compare(a: f64, b: f64) -> std::cmp::Ordering {
    let key = |d: f64| {
        let bits = if d.is_nan() { 0x7ff8_0000_0000_0000u64 as i64 } else { d.to_bits() as i64 };
        bits ^ (((bits >> 63) as u64) >> 1) as i64
    };
    key(a).cmp(&key(b))
}

fn position(i: &ListItem) -> Position {
    Position { event_time: i.event_time.0, device_id: i.device_id.clone().unwrap_or_default(), source: i.source.clone().unwrap_or_default(), offset: i.offset }
}

#[derive(Clone, Debug)]
struct SearchKey {
    time: i64,
    device: Option<String>,
    source: Option<String>,
    offset: i64,
}

impl SearchKey {
    fn of(row: &Row) -> SearchKey {
        SearchKey { time: row.long("event_ms"), device: row.string("device_id"), source: row.string("source"), offset: row.long("offset_value") }
    }
}

/// `LogReader.onePerLine` (decision 0055), one step: lists read the top `fetch` rows without FINAL; copies of one line
/// (device_id, source, offset) share the sort key, so they come out together. Keeps each line once up to `need`.
/// `Ok` when done; `Err(larger fetch)` when copies left the page short and more rows exist (re-read the same query
/// with that LIMIT; the order is the same, so the prefix is the same). SQL `LIMIT 1 BY` would disable the top-N sort
/// and sort the whole window (demo, 1 h, all devices: over 2 GiB), so this is done in the app.
pub fn one_per_line<T>(raw: Vec<T>, need: usize, fetch: usize, line: impl Fn(&T) -> (String, String, i64)) -> Result<Vec<T>, usize> {
    let full = raw.len() >= fetch;
    let mut seen = std::collections::HashSet::new();
    let mut out = Vec::with_capacity(need.min(raw.len()));
    for row in raw {
        if out.len() == need {
            break;
        }
        if seen.insert(line(&row)) {
            out.push(row);
        }
    }
    if out.len() < need && full {
        Err(fetch + need - out.len())
    } else {
        Ok(out)
    }
}

/// `DocumentedLogReader.distinctLines` (decision 0055): keep each line once before stage 2 (first = newest in order).
/// In the normal table the four sort-key values identify a line (event_time is the raw time, so copies share it,
/// decision 0049); the failure table's sort key is (device_id, source, offset).
fn distinct_lines(chunk: &[Row], failures: bool) -> Vec<SearchKey> {
    let mut seen = std::collections::HashSet::new();
    chunk
        .iter()
        .map(SearchKey::of)
        .filter(|k| seen.insert((if failures { 0 } else { k.time }, k.device.clone(), k.source.clone(), k.offset)))
        .collect()
}

/// `DocumentedLogReader.errorLevelsOnly`.
fn error_levels_only(levels: &Option<Vec<Option<String>>>) -> bool {
    levels.as_ref().is_some_and(|l| !l.is_empty() && l.iter().all(|v| matches!(v.as_deref(), Some("ERROR" | "FATAL"))))
}

fn bound(sql: &mut String, p: &mut Params, prefix: &str, key: &SearchKey, lower: bool) {
    p.put(format!("{prefix}_time"), key.time);
    p.put(format!("{prefix}_device"), key.device.clone().unwrap_or_default());
    p.put(format!("{prefix}_source"), key.source.clone().unwrap_or_default());
    p.put(format!("{prefix}_offset"), key.offset);
    let time = format!("fromUnixTimestamp64Milli({{{prefix}_time:Int64}}, 'UTC')");
    sql.push_str(&format!(
        " AND event_time {}{time} AND (event_time, device_id, source, `offset`) {}{time}, {{{prefix}_device:String}}, {{{prefix}_source:String}}, {{{prefix}_offset:UInt64}})",
        if lower { ">= " } else { "<= " },
        if lower { ">= (" } else { "< (" }
    ));
}

/// `DocumentedLogReader.summary`.
fn doc_summary(row: &Row, failure: bool) -> Map<String, Value> {
    let mut m = Map::new();
    for key in [
        "device_id", "source", "log_family", "log_type", "event_time_source", "parse_status", "parse_error", "logger", "level", "grp", "type",
        "method", "result", "err_text", "reason", "carrier_id", "port_id", "alarm_name", "search_text", "noise_class",
    ] {
        m.insert(key.into(), opt(row.string(key)));
    }
    m.insert("offset".into(), num(row.long("offset_value")));
    m.insert("event_time".into(), iso(java::of_epoch_millis(row.long("event_ms"))));
    m.insert("collected_at".into(), iso(java::of_epoch_micros(row.long("collected_us"))));
    m.insert("received_at".into(), iso(java::of_epoch_millis(row.long("received_ms"))));
    m.insert("stored_at".into(), iso(java::of_epoch_millis(row.long("stored_ms"))));
    for key in ["node", "alarm_code"] {
        m.insert(key.into(), row.opt_long(key).map(num).unwrap_or(Value::Null));
    }
    m.insert("is_error".into(), match row.cell("is_error") {
        Cell::Null => Value::Null,
        c => num(cell_long(c)),
    });
    m.insert("storage_status".into(), Value::String(if failure { "failed" } else { "stored" }.into()));
    if failure {
        m.insert("failure_reason".into(), opt(row.string("failure_reason")));
    }
    m
}

#[derive(Clone, Debug)]
pub struct BuiltQuery {
    pub sql: String,
    pub params: Params,
    pub query_id: Option<String>,
}

/// QueryDSL `?` bindings as numbered ClickHouse parameters (same values, same positions).
#[derive(Default)]
struct Binder {
    params: Params,
}

impl Binder {
    fn next(&mut self, kind: &str, value: crate::ch::Param) -> String {
        let name = format!("p{}", self.params.len());
        self.params.0.push((name.clone(), value));
        format!("{{{name}:{kind}}}")
    }
    fn str(&mut self, v: &str) -> String {
        self.next("String", v.into())
    }
    fn int(&mut self, v: i64) -> String {
        self.next("Int64", v.into())
    }
    fn uint(&mut self, v: i64) -> String {
        self.next("UInt64", v.into())
    }
    fn in_list(&mut self, column: &str, values: &[String]) -> String {
        if values.len() == 1 {
            return format!("{column} = {}", self.str(&values[0]));
        }
        let keys: Vec<String> = values.iter().map(|v| self.str(v)).collect();
        format!("{column} in ({})", keys.join(", "))
    }
}

#[cfg(test)]
mod tests;
