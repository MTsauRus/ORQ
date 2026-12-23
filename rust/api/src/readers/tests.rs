//! Ports of DocumentedLogReaderTest, LogSearchReaderTest (SQL shape), NoiseQueryTest and QueryGateTest. The
//! candidate-loop cases run against a small mock ClickHouse HTTP server that replays RowBinary replies.

use std::sync::Mutex;

use super::*;
use crate::config::ChConfig;
use crate::query::{DocRequest, DocumentedLogQuery};
use oht_core::time::parse_instant;

fn t(s: &str) -> Instant {
    parse_instant(s).unwrap()
}

fn store_at(url: &str, table: &str) -> Store {
    let cfg = ChConfig { url: url.into(), table: table.into(), query_timeout: std::time::Duration::from_secs(7), ..ChConfig::defaults() };
    Store::new(Arc::new(Client::new(cfg)), NoiseRules::load().unwrap())
}

fn parse(json: &str) -> DocumentedLogQuery {
    DocumentedLogQuery::of(DocRequest::parse(json.as_bytes()).unwrap(), t("2030-01-02T00:00:00Z")).unwrap()
}

fn param<'a>(p: &'a Params, k: &str) -> &'a crate::ch::Param {
    p.get(k).unwrap_or_else(|| panic!("missing {k}"))
}

use crate::ch::Param;

#[test]
fn light_list_uses_literal_substring_and_four_part_time_bounded_cursor() {
    let s = store_at("http://x", "logs_v2");
    let q = parse(
        r#"{"from":"2030-01-01T00:00:00Z","to":"2030-01-02T00:00:00Z","device_ids":["OHT-TEST"],"text":"a%_\\b","limit":50,
            "cursor":{"event_time":"2030-01-01T12:00:00Z","device_id":"OHT-TEST","source":"synthetic.jsonl","offset":12}}"#,
    );
    let built = s.build_final(&q, false).unwrap();
    // The Java test mocks the noise column as 'none'; the real rules mention POS/OFFSET_CALC.
    let built = BuiltQuery { sql: built.sql.replace(s.rules.class_expression(true), "'none'"), ..built };
    for part in ["search_text LIKE {text:String}", "event_time <=", "(event_time, device_id, source, `offset`) <",
        "ORDER BY event_time DESC, device_id DESC, source DESC, `offset` DESC"] {
        assert!(built.sql.contains(part), "{part}");
    }
    for absent in ["raw", "data_json", "toJSONString(data)", "position(", "OFFSET"] {
        assert!(!built.sql.contains(absent), "{absent}");
    }
    assert_eq!(param(&built.params, "text"), &Param::Str("%a\\%\\_\\\\b%".into()));
    assert_eq!(param(&built.params, "limit"), &Param::I64(51));
}

#[test]
fn native_data_and_separate_columns_use_typed_conditions() {
    let s = store_at("http://x", "logs_v2");
    let built = s
        .build_final(
            &parse(r#"{"only_errors":true,"method":"SyntheticMethod","carrier_id":{"value":"C_%","match":"prefix"},
                "data":[{"path":"core_heat","op":">=","value":70}]}"#),
            false,
        )
        .unwrap();
    for part in ["is_error = 1", "method = {method:String}", "carrier_id LIKE", "dynamicElement(data.`core_heat`", ">= {value0:Float64}"] {
        assert!(built.sql.contains(part), "{part}");
    }
    assert_eq!(param(&built.params, "carrier_id"), &Param::Str("C\\_\\%%".into()));
    assert_eq!(param(&built.params, "value0"), &Param::F64(70.0));
}

#[test]
fn failure_search_uses_separate_table_without_raw_substring_search() {
    let s = store_at("http://x", "logs_v2");
    let built = s.build_final(&parse(r#"{"text":"synthetic","data":[{"path":"phase","op":"=","value":"end"}]}"#), true).unwrap();
    for part in ["FROM log_failures WHERE", "failure_reason", "JSONType(failure_data", ", stored_at DESC LIMIT 1 BY device_id, source, `offset` LIMIT {limit:UInt32}"] {
        assert!(built.sql.contains(part), "{part}");
    }
    assert!(!built.sql.contains("raw LIKE") && !built.sql.contains("dynamicElement") && !built.sql.contains("FINAL"));
}

#[test]
fn boolean_parameters_stay_integer_for_both_tables() {
    let s = store_at("http://x", "logs_v2");
    for failures in [false, true] {
        for value in [false, true] {
            let built = s.build_final(&parse(&format!(r#"{{"data":[{{"path":"phase","op":"=","value":{value}}}]}}"#)), failures).unwrap();
            assert_eq!(param(&built.params, "value0"), &Param::I64(i64::from(value)));
            assert!(built.sql.contains("{value0:UInt8}"));
        }
    }
}

#[test]
fn cursor_time_without_seconds_is_an_uncaught_instant_parse_error() {
    let s = store_at("http://x", "logs_v2");
    let q = parse(r#"{"cursor":{"event_time":"2030-01-01T12:00Z","device_id":"OHT-TEST","source":"s","offset":1}}"#);
    assert!(matches!(s.build_final(&q, false), Err(Failure::Internal(_))));
}

// ---------- LogSearchReaderTest ----------

fn criteria(levels: &[&str], desc: bool, after: Option<Position>) -> Criteria {
    Criteria {
        device_ids: vec!["TEST-0001".into(), "TEST-0002".into()],
        from: t("2030-01-01T00:00:00Z"),
        to: t("2030-01-01T01:00:00Z"),
        log_families: vec![],
        log_types: vec![],
        levels: levels.iter().map(|s| s.to_string()).collect(),
        descending: desc,
        limit: 100,
        after,
    }
}

#[test]
fn list_query_without_conditions_reads_no_raw() {
    let s = store_at("http://x", "logs");
    let (sql, params) = s.list_query(&criteria(&[], true, None));
    assert_eq!(
        sql,
        "select `logs`.`device_id`, `logs`.`source`, `logs`.`offset`, toUnixTimestamp64Milli(`logs`.`event_time`), \
`logs`.`event_time_source`, `logs`.`log_family`, `logs`.`log_type`, `logs`.`level`, `logs`.`event_group`, \
`logs`.`event_name`, `logs`.`parse_status`, `logs`.`parse_error`
from `oht`.`logs` `logs`
where `logs`.`device_id` in ({p0:String}, {p1:String}) and `logs`.`event_time` >= fromUnixTimestamp64Milli({p2:Int64}, 'UTC') \
and `logs`.`event_time` < fromUnixTimestamp64Milli({p3:Int64}, 'UTC')
order by `logs`.`event_time` desc, `logs`.`device_id` desc, `logs`.`source` desc, `logs`.`offset` desc
limit {p4:UInt64}
SETTINGS max_execution_time = 7"
    );
    let values: Vec<&Param> = params.0.iter().map(|(_, v)| v).collect();
    assert_eq!(
        values,
        [&Param::Str("TEST-0001".into()), &Param::Str("TEST-0002".into()), &Param::I64(1893456000000), &Param::I64(1893459600000), &Param::I64(101)]
    );
}

#[test]
fn only_chosen_conditions_are_added() {
    let s = store_at("http://x", "logs");
    let c = Criteria {
        device_ids: vec!["TEST-0001".into()],
        log_families: vec!["SideLogger".into()],
        log_types: vec!["SIDEA".into(), "SEQ".into()],
        ..criteria(&["ERROR"], true, None)
    };
    let (sql, _) = s.list_query(&c);
    for part in ["`logs`.`device_id` = {p0:String}", "`logs`.`log_family` = ", "`logs`.`log_type` in (", "`logs`.`level` = "] {
        assert!(sql.contains(part), "{part}");
    }
    let all = Criteria { device_ids: vec![], ..criteria(&[], true, None) };
    assert!(s.list_query(&all).0.contains("where `logs`.`event_time` >= "));
}

#[test]
fn cursor_continues_with_time_bound_and_four_value_tuple() {
    let s = store_at("http://x", "logs");
    let p = Position { event_time: t("2030-01-01T00:30:00Z"), device_id: "TEST-0002".into(), source: "a/b.jsonl".into(), offset: 42 };
    let (desc, params) = s.list_query(&criteria(&[], true, Some(p.clone())));
    assert!(desc.contains(
        "and (`logs`.`event_time` <= fromUnixTimestamp64Milli({p4:Int64}, 'UTC') and (`logs`.`event_time`, `logs`.`device_id`, `logs`.`source`, `logs`.`offset`) < (fromUnixTimestamp64Milli({p5:Int64}, 'UTC'), {p6:String}, {p7:String}, {p8:UInt64}))"
    ));
    assert_eq!(param(&params, "p8"), &Param::I64(42));
    let (asc, _) = s.list_query(&criteria(&[], false, Some(p)));
    assert!(asc.contains("(`logs`.`event_time` >= fromUnixTimestamp64Milli(") && asc.contains(") > (fromUnixTimestamp64Milli("));
    assert!(asc.contains("order by `logs`.`event_time` asc, `logs`.`device_id` asc"));
}

#[test]
fn anchor_and_data_json_queries_use_the_sort_key() {
    let s = store_at("http://x", "logs");
    let (sql, params) = s.anchor_query("TEST-0001", "a/b.jsonl", 42);
    assert!(sql.contains("toUnixTimestamp64Micro(`logs`.`collected_at`)") && sql.contains("`logs`.`raw`"));
    assert!(sql.contains("`logs` `logs`\nwhere `logs`.`device_id` = {p0:String} and `logs`.`source` = {p1:String} and `logs`.`offset` = {p2:UInt64}\norder by `logs`.`stored_at` desc\nlimit {p3:UInt64}") && !sql.contains("FINAL"));
    assert_eq!(params.len(), 4);
    let item = |d: &str, s: &str, o| ListItem {
        device_id: Some(d.into()), source: Some(s.into()), offset: o, event_time: Inst(t("2030-01-01T00:00:00Z")),
        event_time_source: None, log_family: None, log_type: None, level: None, event_group: None, event_name: None,
        parse_status: None, parse_error: None, summary: String::new(),
    };
    let (sql, params) = s.data_json_query(&[item("TEST-0001", "a/b.jsonl", 1), item("TEST-0002", "a/c.jsonl", 2)]);
    assert_eq!(
        sql,
        "select `logs`.`device_id`, `logs`.`source`, `logs`.`offset`, `logs`.`data_json`
from `oht`.`logs` `logs`
where (`logs`.`device_id`, `logs`.`event_time`, `logs`.`source`, `logs`.`offset`) in (({p0:String}, fromUnixTimestamp64Milli({p1:Int64}, 'UTC'), {p2:String}, {p3:UInt64}), ({p4:String}, fromUnixTimestamp64Milli({p5:Int64}, 'UTC'), {p6:String}, {p7:UInt64}))
SETTINGS max_execution_time = 7"
    );
    assert_eq!(params.len(), 8);
}

#[test]
fn list_query_has_no_page_offset_or_snapshot_condition() {
    // DSH-501: page mode (LIMIT/OFFSET, count query, stored_at <= asOf) was removed; the list is cursor only.
    let s = store_at("http://x", "logs");
    let p = Position { event_time: t("2030-01-01T00:30:00Z"), device_id: "TEST-0001".into(), source: "a".into(), offset: 1 };
    for c in [criteria(&["ERROR"], true, None), criteria(&[], false, Some(p))] {
        let (sql, _) = s.list_query(&c);
        assert!(!sql.contains("stored_at") && !sql.contains("\noffset") && !sql.contains("count("), "{sql}");
    }
}

// ---------- NoiseQueryTest (SQL) ----------

#[test]
fn list_sql_carries_the_class_expression_and_noise_condition() {
    let s = store_at("http://x", "logs");
    let class = s.rules.class_expression(true).to_string();
    for (f, cond) in [(NoiseFilter::Include, None), (NoiseFilter::Exclude, Some("AND noise_class = 'none'")), (NoiseFilter::Only, Some("AND noise_class != 'none'"))] {
        let sql = &s.find_sql[f.value()];
        assert!(sql.contains("FROM logs\n") && !sql.contains("FINAL") && sql.contains(&format!("{class} AS noise_class")));
        // Decision 0055: no LIMIT BY in lists (it disables the top-N sort); `one_per_line` drops copies in the app.
        assert!(!sql.contains("LIMIT 1 BY"));
        match cond {
            Some(c) => assert!(sql.contains(c)),
            None => assert!(!sql.contains("AND noise_class")),
        }
    }
    assert!(s.summary_sql.contains("GROUP BY parse_status, level, noise_class"));
    // Decision 0055 (replaces 0050): physical rows counted as-is, no FINAL, no per-line grouping or any()
    for sql in [&s.summary_sql, &s.groups_sql] {
        for absent in ["FINAL", "any(", "GROUP BY device_id", "optimize_aggregation_in_order"] {
            assert!(!sql.contains(absent), "{absent}");
        }
        assert_eq!(sql.matches("GROUP BY").count(), 1);
    }
    assert!(!s.content_columns.contains("FINAL"));
    assert!(s.groups_sql.contains("sum(bytes) AS raw_bytes") && s.groups_sql.contains("GROUP BY noise_class, g, e, l"));
    assert!(!s.episode_sql[0].contains("FINAL"));
    let ep = &s.episode_sql[0];
    assert!(ep.contains("arraySplit((x, d) -> d > 1000"));
    assert!(ep.contains("JSONExtractRaw(data_json, 'node')"));
    assert!(ep.contains(&format!("{class} = 'repeat'")));
    assert!(ep.contains("dynamicElement(data.`gate`, 'String') = 'blocked'"));
}

#[test]
fn legacy_json_condition_keeps_source_column() {
    let s = store_at("http://x", "logs");
    for (body, filtered) in [(r#"{}"#, false), (r#"{"dataConditions":[{"path":"message","op":"eq","value":"synthetic"}]}"#, true)] {
        let request = crate::query::LegacyRequest::parse(body.as_bytes()).unwrap();
        let q = LogSearchQuery::of(request, t("2030-01-02T00:00:00Z")).unwrap();
        let (sql, _) = s.content_sql(&q, None);
        assert_eq!(sql.contains("'' AS data_json"), !filtered);
        if filtered {
            assert!(sql.contains("JSONExtractString(data_json, {path0:String})"));
        }
    }
}

/// Decision 0055 (`LogReader.onePerLine`): copies of one line are kept once; a page left short re-reads with a larger LIMIT.
#[test]
fn one_per_line_keeps_each_line_once_and_asks_for_more_when_short() {
    let line = |x: &i64| (String::new(), String::new(), *x);
    let physical = [1i64, 2, 2, 3, 4, 5];
    let top = |n: usize| physical[..n.min(physical.len())].to_vec();
    assert_eq!(one_per_line(top(3), 3, 3, line), Err(4));
    assert_eq!(one_per_line(top(4), 3, 4, line), Ok(vec![1, 2, 3]));
    assert_eq!(one_per_line(top(9), 9, 9, line), Ok(vec![1, 2, 3, 4, 5]));
    assert_eq!(one_per_line(top(1), 1, 1, line), Ok(vec![1]));
    assert_eq!(one_per_line(top(0), 0, 0, line), Ok(vec![]));
}

#[test]
fn query_gate_rejects_beyond_limit_and_releases() {
    let gate = QueryGate::new(2);
    let a = gate.acquire().unwrap();
    let _b = gate.acquire().unwrap();
    assert_eq!(gate.acquire().err(), Some(Failure::Store("search concurrency limit reached".into())));
    assert_eq!(gate.rejected.load(Ordering::Relaxed), 1);
    drop(a);
    assert!(gate.acquire().is_ok());
    assert_eq!(gate.inflight(), 1);
}

#[test]
fn escape_like_and_original_data_match() {
    assert_eq!(escape_like("a%_\\b"), "a\\%\\_\\\\b");
    assert_eq!(java_double_compare(-0.0, 0.0), std::cmp::Ordering::Less);
    assert_eq!(java_double_compare(f64::NAN, f64::INFINITY), std::cmp::Ordering::Greater);
}

// ---------- candidate + FINAL loop against a fake ClickHouse ----------

/// Rows are timed relative to 23:59:00 on the last day of the default one-day window (clock 2030-01-02T00:00Z).
const T0: i64 = 1893542340000;
const TO_MS: i64 = 1893542400000;
const FROM_MS: i64 = 1893456000000;

/// (offset, seconds from T0) of a fake row for one device and source.
type Rec = (i64, i32);

fn ms(r: &Rec) -> i64 {
    T0 + r.1 as i64 * 1000
}

/// Sort key of a fake row (one device and source, so time then offset).
fn key(r: &Rec) -> (i64, i64) {
    (ms(r), r.0)
}

fn rb(rows: &[Rec]) -> Vec<u8> {
    let s = |out: &mut Vec<u8>, v: &str| {
        out.push(v.len() as u8);
        out.extend_from_slice(v.as_bytes());
    };
    let mut b = vec![4];
    for n in ["device_id", "source", "offset_value", "event_ms"] {
        s(&mut b, n);
    }
    for ty in ["LowCardinality(String)", "String", "Int64", "Int64"] {
        s(&mut b, ty);
    }
    for r in rows {
        s(&mut b, "OHT-TEST");
        s(&mut b, "synthetic.jsonl");
        b.extend_from_slice(&r.0.to_le_bytes());
        b.extend_from_slice(&ms(r).to_le_bytes());
    }
    b
}

/// Fake ClickHouse (DocumentedLogReaderTest.Fake): `physical` (all stored versions) answers the candidate stage inside
/// the slice [from, to) below scan_upper, newest first, with LIMIT; `finals` (the FINAL view) answers the verified stage
/// for the bound identities inside [scan_lower, scan_upper). Records every request (query string, SQL).
#[derive(Default)]
struct Mock {
    physical: Vec<Rec>,
    finals: Vec<Rec>,
    /// The request with this index (0-based) answers a server error instead.
    fail_at: Option<usize>,
    /// Advances `clock` by this much on every request (a query that takes that long).
    tick: Option<(Arc<AtomicU64>, std::time::Duration)>,
    seen: Mutex<Vec<(String, String)>>,
}

impl Mock {
    fn answer(&self, q: &str, sql: &str) -> Vec<Rec> {
        let n = |name: &str| query_param(q, &format!("param_{name}")).map(|v| v.parse::<i64>().unwrap());
        let mut pool: Vec<Rec> = if sql.contains("sto403_candidates") {
            let (from, to) = (n("from").unwrap(), n("to").unwrap());
            self.physical.iter().copied().filter(|r| ms(r) >= from && ms(r) < to).collect()
        } else {
            let ids: Vec<i64> = form_urlencoded::parse(q.as_bytes())
                .filter(|(k, _)| k.starts_with("param_candidate") && k.ends_with("_offset"))
                .map(|(_, v)| v.parse().unwrap())
                .collect();
            self.finals.iter().copied().filter(|r| ids.contains(&r.0)).collect()
        };
        if let (Some(t), Some(o)) = (n("scan_upper_time"), n("scan_upper_offset")) {
            pool.retain(|r| key(r) < (t, o));
        }
        if let (Some(t), Some(o)) = (n("scan_lower_time"), n("scan_lower_offset")) {
            pool.retain(|r| key(r) >= (t, o));
        }
        pool.sort_by_key(|r| std::cmp::Reverse(key(r)));
        pool.truncate(n("limit").unwrap() as usize);
        pool
    }

    fn statements(&self, stage: &str) -> Vec<String> {
        self.seen.lock().unwrap().iter().filter(|(_, sql)| sql.contains(stage)).map(|(q, _)| q.clone()).collect()
    }
}

async fn serve(m: Mock) -> (String, Arc<Mock>) {
    use axum::extract::{RawQuery, State};
    let m = Arc::new(m);
    let app = axum::Router::new()
        .route(
            "/",
            axum::routing::post(|State(m): State<Arc<Mock>>, RawQuery(q): RawQuery, body: String| async move {
                let q = q.unwrap_or_default();
                if let Some((clock, step)) = &m.tick {
                    clock.fetch_add(step.as_nanos() as u64, Ordering::SeqCst);
                }
                let index = {
                    let mut seen = m.seen.lock().unwrap();
                    seen.push((q.clone(), body.clone()));
                    seen.len() - 1
                };
                if m.fail_at == Some(index) {
                    return (axum::http::StatusCode::INTERNAL_SERVER_ERROR, b"Code: 999. DB::Exception: synthetic".to_vec());
                }
                (axum::http::StatusCode::OK, rb(&m.answer(&q, &body)))
            }),
        )
        .with_state(m.clone());
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    (format!("http://{addr}"), m)
}

async fn fake(physical: &[Rec], finals: &[Rec]) -> (Store, Arc<Mock>) {
    let (url, m) = serve(Mock { physical: physical.to_vec(), finals: finals.to_vec(), ..Mock::default() }).await;
    (store_at(&url, "logs_v2"), m)
}

fn query_param(q: &str, name: &str) -> Option<String> {
    form_urlencoded::parse(q.as_bytes()).find(|(k, _)| k == name).map(|(_, v)| v.into_owned())
}

fn num_param(q: &str, name: &str) -> i64 {
    query_param(q, name).unwrap_or_else(|| panic!("missing {name}")).parse().unwrap()
}

fn offsets(page: &DocPage) -> Vec<i64> {
    page.rows.iter().map(|r| r["offset"].as_i64().unwrap()).collect()
}

#[tokio::test]
async fn rejected_candidates_do_not_truncate_the_page() {
    let (old, a, b, c) = ((1, 9), (2, 7), (3, 6), (4, 5));
    let (s, m) = fake(&[old, a, b, c], &[a, b, c]).await; // the latest version of 1 no longer matches
    let page = s.documented_search(&parse(r#"{"limit":2,"text":"needle"}"#), false).await.unwrap();
    assert_eq!(offsets(&page), [2, 3]);
    assert_eq!(page.next_cursor.as_ref().unwrap().offset, 3);
    let seen = m.seen.lock().unwrap();
    assert!(seen[0].1.contains("sto403_candidates") && seen[0].1.contains("search_text LIKE") && !seen[0].1.contains(" FINAL"));
    assert!(seen[1].1.contains("sto403_verified") && !seen[1].1.contains("FINAL") && seen[1].1.contains("search_text LIKE"));
    assert!(seen[1].1.contains("scan_lower") && seen[1].1.contains(" AND (device_id, event_time, source, `offset`) IN ("));
    assert!(seen[1].1.contains("fromUnixTimestamp64Milli({candidate0_time:Int64}, 'UTC')") && seen[1].1.contains(crate::readers::ONE_PER_LINE));
    // Round 2 continues below the last candidate of round 1.
    assert!(seen[2].1.contains("sto403_candidates"));
    assert_eq!(query_param(&seen[2].0, "param_scan_upper_offset").as_deref(), Some("3"));
    assert!(query_param(&seen[0].0, "query_id").unwrap().starts_with("sto403-search-"));
    assert_eq!(query_param(&seen[0].0, "max_execution_time").as_deref(), Some("7"));
    assert_eq!(query_param(&seen[0].0, "max_result_bytes").as_deref(), Some("8388608"));
}

/// Decision 0055: physical copies of one line are kept once before stage 2; LIMIT is the number of distinct lines.
#[tokio::test]
async fn physical_copies_are_deduped_before_stage_two() {
    let (a, b, c) = ((1, 9), (2, 8), (3, 7));
    let (s, m) = fake(&[a, a, b, c], &[a, b, c]).await;
    let page = s.documented_search(&parse(r#"{"limit":2}"#), false).await.unwrap();
    assert_eq!(offsets(&page), [1, 2]);
    assert_eq!(page.next_cursor.as_ref().unwrap().offset, 2);
    let first = &m.statements("sto403_verified")[0];
    assert_eq!(num_param(first, "param_limit"), 2);
    assert!(query_param(first, "param_candidate1_time").is_some() && query_param(first, "param_candidate2_offset").is_none());
    // The failure table looks candidates up by its sort key (device_id, source, offset).
    let (s, m) = fake(&[a, a, b, c], &[a, b, c]).await;
    s.documented_search(&parse(r#"{"limit":2}"#), true).await.unwrap();
    let seen = m.seen.lock().unwrap().clone();
    let (q, sql) = seen.iter().find(|(_, sql)| sql.contains("sto403_verified")).unwrap();
    assert!(sql.contains(" AND (device_id, source, `offset`) IN (") && sql.contains(crate::readers::ONE_PER_LINE) && !sql.contains("FINAL"));
    assert!(query_param(q, "param_candidate0_time").is_none());
}

#[tokio::test]
async fn only_normal_verified_stage_skips_search_text_index() {
    let (s, m) = fake(&[(1, 9), (2, 8)], &[(1, 9), (2, 8)]).await;
    s.documented_search(&parse(r#"{"limit":1,"text":"needle"}"#), false).await.unwrap();
    let seen = m.seen.lock().unwrap().clone();
    assert!(seen.iter().any(|(_, sql)| sql.contains("sto403_verified")));
    for (_, sql) in &seen {
        if sql.contains("sto403_verified") {
            assert!(sql.ends_with(crate::readers::VERIFY_SETTINGS), "{sql}");
        } else {
            assert!(!sql.contains("ignore_data_skipping_indices"), "{sql}");
        }
    }
    let (s, m) = fake(&[(1, 9), (2, 8)], &[(1, 9), (2, 8)]).await;
    s.documented_search(&parse(r#"{"limit":1,"text":"needle"}"#), true).await.unwrap();
    assert!(m.seen.lock().unwrap().iter().all(|(_, sql)| !sql.contains("ignore_data_skipping_indices")));
    assert!(!s.build_final(&parse(r#"{"text":"needle"}"#), false).unwrap().sql.contains("ignore_data_skipping_indices"));
}

#[tokio::test]
async fn concurrent_reparse_cannot_duplicate_identity_or_hide_remaining_candidate() {
    let (first, old, changed, b, c) = ((1, 9), (2, 8), (1, 7), (3, 6), (4, 5));
    let (s, m) = fake(&[first, old, changed, b, c], &[changed, b, c]).await;
    let page = s.documented_search(&parse(r#"{"limit":2}"#), false).await.unwrap();
    assert_eq!(offsets(&page), [1, 3]);
    assert_eq!(page.next_cursor.as_ref().unwrap().offset, 3);
    // Every round asks for limit + 1 candidates; later slices of a round only for what is still missing.
    let candidates = m.statements("sto403_candidates");
    let round2 = candidates.iter().position(|q| query_param(q, "param_scan_upper_offset").is_some()).unwrap();
    assert_eq!(query_param(&candidates[0], "param_limit").as_deref(), Some("3"));
    assert_eq!(query_param(&candidates[round2], "param_limit").as_deref(), Some("3"));
    assert_eq!(query_param(&candidates[round2], "param_scan_upper_offset").as_deref(), Some("1"));
    assert!(candidates.iter().all(|q| num_param(q, "param_limit") <= 3));
}

#[tokio::test]
async fn exhausted_physical_range_returns_null_cursor_after_final_rejection() {
    let (s, m) = fake(&[(1, 9), (2, 8)], &[(2, 8)]).await;
    let page = s.documented_search(&parse(r#"{"limit":2}"#), true).await.unwrap();
    assert_eq!(offsets(&page), [2]);
    assert!(page.next_cursor.is_none());
    assert_eq!(page.rows[0]["storage_status"], "failed");
    assert_eq!(m.statements("sto403_verified").len(), 1);
    assert_eq!(num_param(m.statements("sto403_candidates").last().unwrap(), "param_from"), FROM_MS);
}

#[tokio::test]
async fn query_failure_after_some_matches_never_returns_partial_success_and_releases_the_gate() {
    let (first, old, next) = ((1, 9), (2, 8), (3, 7));
    // candidates [1, 2, 2] → verified [1] → candidates [3] → the second verify fails.
    let (url, _m) = serve(Mock { physical: vec![first, old, old, next], finals: vec![first, next], fail_at: Some(3), ..Mock::default() }).await;
    let s = store_at(&url, "logs_v2");
    let err = s.documented_search(&parse(r#"{"limit":2}"#), false).await.err().unwrap();
    assert_eq!(err, Failure::Store("query failed: ServerException(code=999)".into()));
    assert_eq!(s.documented_gate.inflight(), 0);
}

#[tokio::test]
async fn five_hundred_rows_use_one_candidate_scan_and_bounded_verify_bindings() {
    let all: Vec<Rec> = (1..=501).rev().map(|i| (i, 9)).collect();
    let (s, m) = fake(&all, &all).await;
    let page = s.documented_search(&parse(r#"{"limit":500}"#), false).await.unwrap();
    assert_eq!(page.rows.len(), 500);
    assert_eq!(page.rows[0]["offset"], 501);
    assert_eq!(page.rows[499]["offset"], 2);
    assert_eq!(page.next_cursor.as_ref().unwrap().offset, 2);
    // DSH-501: one candidate scan for the whole page (all rows are in the newest 5-minute slice); verify in 128s.
    let candidates = m.statements("sto403_candidates");
    assert_eq!(candidates.len(), 1);
    assert_eq!(query_param(&candidates[0], "param_limit").as_deref(), Some("501"));
    let verified = m.statements("sto403_verified");
    assert_eq!(verified.len(), 4);
    for q in &verified {
        assert!(num_param(q, "param_limit") <= CANDIDATE_BATCH_SIZE as i64);
        assert!(form_urlencoded::parse(q.as_bytes()).filter(|(k, _)| k.starts_with("param_")).count() < 1000);
    }
    // Each chunk is bounded by [its last key, the previous chunk's lower).
    assert!(query_param(&verified[0], "param_scan_upper_offset").is_none());
    for i in 1..verified.len() {
        assert_eq!(query_param(&verified[i], "param_scan_upper_offset"), query_param(&verified[i - 1], "param_scan_lower_offset"));
    }
}

#[tokio::test]
async fn candidates_are_sliced_newest_first_and_widen_without_gaps() {
    let (recent, older) = ((2, 50), (1, -3 * 3600)); // 23:59:50 and about three hours earlier
    let (s, m) = fake(&[recent, older], &[recent, older]).await;
    let page = s.documented_search(&parse(r#"{"limit":5}"#), false).await.unwrap();
    assert_eq!(offsets(&page), [2, 1]);
    let slices: Vec<(i64, i64)> =
        m.statements("sto403_candidates").iter().map(|q| (num_param(q, "param_from"), num_param(q, "param_to"))).collect();
    assert_eq!(slices[0], (TO_MS - FIRST_SLICE_MILLIS, TO_MS));
    for i in 1..slices.len() {
        assert_eq!(slices[i].1, slices[i - 1].0, "no gap or overlap");
        assert!(slices[i].1 - slices[i].0 <= 2 * (slices[i - 1].1 - slices[i - 1].0));
    }
    assert_eq!(slices.last().unwrap().0, FROM_MS);
    // LIMIT is what is still missing; the verified stage keeps the whole request window.
    let candidates = m.statements("sto403_candidates");
    assert_eq!(query_param(&candidates[0], "param_limit").as_deref(), Some("6"));
    assert_eq!(query_param(&candidates[1], "param_limit").as_deref(), Some("5"));
    let verified = m.statements("sto403_verified");
    assert_eq!((num_param(&verified[0], "param_from"), num_param(&verified[0], "param_to")), (FROM_MS, TO_MS));
}

#[tokio::test]
async fn plentiful_matches_stop_at_the_first_slice() {
    let all: Vec<Rec> = (1..=60).rev().map(|i| (i, i as i32)).collect(); // one per second in the newest minute
    let (s, m) = fake(&all, &all).await;
    s.documented_search(&parse(r#"{"limit":10}"#), false).await.unwrap();
    assert_eq!(m.statements("sto403_candidates").len(), 1);
}

#[tokio::test]
async fn cursor_page_starts_slicing_at_the_cursor() {
    let (a, b, c) = ((3, 30), (2, 20), (1, 10));
    let (s, m) = fake(&[a, b, c], &[a, b, c]).await;
    s.documented_search(
        &parse(r#"{"limit":1,"cursor":{"event_time":"2030-01-01T23:59:30Z","device_id":"OHT-TEST","source":"synthetic.jsonl","offset":3}}"#),
        false,
    )
    .await
    .unwrap();
    let first = &m.statements("sto403_candidates")[0];
    assert_eq!(num_param(first, "param_to"), java::epoch_millis(t("2030-01-01T23:59:30Z")) + 1);
    assert!(m.seen.lock().unwrap()[0].1.contains("cursor_time"));
}

#[test]
fn error_levels_use_the_is_error_index_and_other_levels_do_not() {
    let s = store_at("http://x", "logs_v2");
    let sql = |json: &str, failures| s.build_final(&parse(json), failures).unwrap().sql;
    let both = sql(r#"{"levels":["ERROR","FATAL"]}"#, false);
    assert!(both.contains("is_error = 1") && both.contains("level IN"));
    assert!(sql(r#"{"levels":["FATAL"]}"#, true).contains("is_error = 1"));
    assert!(!sql(r#"{"levels":["ERROR","WARN"]}"#, false).contains("is_error = 1"));
    assert!(!sql(r#"{"levels":["INFO"]}"#, false).contains("is_error = 1"));
    assert!(!sql(r#"{}"#, false).contains("is_error = 1"));
}

#[test]
fn window_longer_than_seven_days_is_still_rejected() {
    let r = DocumentedLogQuery::of(DocRequest::parse(br#"{"from":"2029-12-01T00:00:00Z"}"#).unwrap(), t("2030-01-02T00:00:00Z"));
    assert_eq!(r, Err(crate::query::Invalid::Query("search window must be positive and at most 7 days".into())));
}

/// A store with query-timeout 10 s whose deadline clock is advanced by the fake (`step` per query).
async fn timed(physical: &[Rec], step: std::time::Duration) -> (Store, Arc<Mock>) {
    let clock = Arc::new(AtomicU64::new(0));
    let m = Mock { physical: physical.to_vec(), finals: physical.to_vec(), tick: Some((clock.clone(), step)), ..Mock::default() };
    let (url, m) = serve(m).await;
    let cfg = ChConfig { url, table: "logs_v2".into(), query_timeout: std::time::Duration::from_secs(10), ..ChConfig::defaults() };
    let mut s = Store::new(Arc::new(Client::new(cfg)), NoiseRules::load().unwrap());
    s.clock = Arc::new(move || std::time::Duration::from_nanos(clock.load(Ordering::SeqCst)));
    (s, m)
}

/// DSH-508: the whole request stays inside query-timeout (10 s here); each query gets only the time left.
#[tokio::test]
async fn each_query_gets_only_the_time_left_and_the_request_fails_instead_of_returning_partial_rows() {
    let all: Vec<Rec> = (1..=501).rev().map(|i| (i, 9)).collect();
    let (s, m) = timed(&all, std::time::Duration::from_secs(3)).await; // 3 s per query
    let err = s.documented_search(&parse(r#"{"limit":500}"#), false).await.err().unwrap();
    assert_eq!(err, Failure::Store("search time limit reached".into()));
    // One candidate scan + 4 verify chunks are needed; the 5th query would start after 12 s and is never sent.
    let limits: Vec<String> = m.seen.lock().unwrap().iter().map(|(q, _)| query_param(q, "max_execution_time").unwrap()).collect();
    assert_eq!(limits, ["10", "7", "4", "1"]);
    assert_eq!(s.documented_gate.inflight(), 0);
}

#[tokio::test]
async fn search_within_the_deadline_is_unchanged() {
    let all: Vec<Rec> = (1..=501).rev().map(|i| (i, 9)).collect();
    let (s, m) = timed(&all, std::time::Duration::from_millis(1200)).await; // 5 queries x 1.2 s = 6 s
    assert_eq!(s.documented_search(&parse(r#"{"limit":500}"#), false).await.unwrap().rows.len(), 500);
    let limits: Vec<String> = m.seen.lock().unwrap().iter().map(|(q, _)| query_param(q, "max_execution_time").unwrap()).collect();
    assert_eq!(limits, ["10", "9", "8", "7", "6"]); // 10, 8.8, 7.6, 6.4, 5.2 s rounded up
}

#[tokio::test]
async fn documented_row_json_has_the_java_key_order() {
    let (s, _m) = fake(&[(7, 1)], &[(7, 1)]).await;
    let page = s.documented_search(&parse(r#"{"limit":1}"#), false).await.unwrap();
    let keys: Vec<&str> = page.rows[0].keys().map(String::as_str).collect();
    assert_eq!(
        keys,
        ["device_id", "source", "log_family", "log_type", "event_time_source", "parse_status", "parse_error", "logger", "level", "grp",
            "type", "method", "result", "err_text", "reason", "carrier_id", "port_id", "alarm_name", "search_text", "noise_class",
            "offset", "event_time", "collected_at", "received_at", "stored_at", "node", "alarm_code", "is_error", "storage_status"]
    );
    assert_eq!(page.rows[0]["event_time"], "2030-01-01T23:59:01Z");
    assert!(page.next_cursor.is_none());
}
