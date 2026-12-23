//! Ports of the Java validation tests: SearchCursorTest, LogContextQueryTest, LogSearchTest, LogContentSearchTest,
//! the validation half of LogQueryControllerTest and DocumentedLogReaderTest. Inputs are synthetic.

use super::*;
use oht_core::time::parse_instant;

fn t(s: &str) -> Instant {
    parse_instant(s).unwrap()
}

fn msg<T: std::fmt::Debug>(r: V<T>) -> String {
    match r {
        Err(Invalid::Query(m)) => m,
        other => panic!("expected BadQueryException, got {other:?}"),
    }
}

// ---------- SearchCursorTest ----------

#[test]
fn search_cursor_round_trips_paths_with_separators() {
    let p = Position {
        event_time: t("2030-01-01T00:00:00.007Z"),
        device_id: "TEST-0001".into(),
        source: "run-a/TEST-0001/한글 폴더/a\nb|c.jsonl".into(),
        offset: 123_456_789_012,
    };
    let cursor = search_cursor::encode(false, &p);
    assert!(cursor.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-'));
    assert_eq!(search_cursor::decode(&cursor).unwrap(), (false, p));
}

#[test]
fn broken_or_changed_search_cursor_is_400() {
    for body in ["!!!", "", "MQ", "2\nd\n1\n0\nTEST-0001\na", "1\nx\n1\n0\nTEST-0001\na", "1\nd\n1\n-1\nTEST-0001\na",
        "1\nd\nnope\n0\nTEST-0001\na", "1\nd\n1\n0\nbad id\na", "1\nd\n1\n0\nTEST-0001\n"]
    {
        let cursor = if body == "!!!" { body.to_string() } else { java::base64_url_encode(body.as_bytes()) };
        assert!(msg(search_cursor::decode(&cursor)).contains("cursor is malformed"), "{body:?}");
    }
}

// ---------- LogContextQueryTest ----------

#[test]
fn context_sizes_default_to_50_and_allow_0() {
    let q = LogContextQuery::of(Some("TEST-0001"), Some("run-a/x.jsonl"), Some("4096"), None, Some("0")).unwrap();
    assert_eq!((q.offset, q.before, q.after), (4096, 50, 0));
}

#[test]
fn context_rejects_bad_input() {
    let cases: [(Option<&str>, Option<&str>, &str, &str, &str, &str); 6] = [
        (None, Some("a.jsonl"), "1", "1", "1", "deviceId is required"),
        (Some("TEST-0001"), None, "1", "1", "1", "source is required"),
        (Some("TEST-0001"), Some("a.jsonl"), "-1", "1", "1", "offset is required"),
        (Some("TEST-0001"), Some("a.jsonl"), "x", "1", "1", "offset is required"),
        (Some("TEST-0001"), Some("a.jsonl"), "1", "201", "1", "before must be"),
        (Some("TEST-0001"), Some("a.jsonl"), "1", "1", "-1", "after must be"),
    ];
    for (d, s, o, b, a, m) in cases {
        assert!(msg(LogContextQuery::of(d, s, Some(o), Some(b), Some(a))).contains(m), "{m}");
    }
    let long = "a".repeat(1025);
    assert!(msg(LogContextQuery::of(Some("TEST-0001"), Some(&long), Some("1"), None, None)).contains("at most 1024"));
}

// ---------- LogQueryControllerTest (validation) ----------

#[test]
fn log_query_rejects_out_of_range_conditions() {
    let cases: [(Option<&str>, Option<&str>, &str, &str); 10] = [
        (Some("bad id"), Some("2030-01-01T00:00:00Z"), "2030-01-01T01:00:00Z", "10"),
        (Some("TEST-0001"), None, "2030-01-01T01:00:00Z", "10"),
        (Some("TEST-0001"), Some("2030-01-01T00:00:00"), "2030-01-01T01:00:00Z", "10"),
        (Some("TEST-0001"), Some("2030-01-01T09:00:00+09:00"), "2030-01-01T01:00:00Z", "10"),
        (Some("TEST-0001"), Some("2030-01-01T01:00:00Z"), "2030-01-01T01:00:00Z", "10"),
        (Some("TEST-0001"), Some("2030-01-01T02:00:00Z"), "2030-01-01T01:00:00Z", "10"),
        (Some("TEST-0001"), Some("2030-01-01T00:00:00Z"), "2030-01-02T00:00:01Z", "10"),
        (Some("TEST-0001"), Some("2030-01-01T00:00:00Z"), "2030-01-01T01:00:00Z", "0"),
        (Some("TEST-0001"), Some("2030-01-01T00:00:00Z"), "2030-01-01T01:00:00Z", "501"),
        (Some("TEST-0001"), Some("2030-01-01T00:00:00Z"), "2030-01-01T01:00:00Z", "ten"),
    ];
    for (d, f, to, l) in cases {
        assert!(LogQuery::of(d, f, Some(to), Some(l)).is_err(), "{d:?} {f:?} {to} {l}");
    }
    assert_eq!(msg(LogQuery::of(None, None, Some("x"), None)), "from is required (ISO 8601 UTC, e.g. 2026-10-19T06:00:00Z)");
    assert_eq!(msg(LogQuery::of(None, Some("2030-01-01T00:00:00+09:00"), Some("x"), None)), "from must be in UTC (Z)");
    // +00:00 is ZoneOffset.UTC.
    assert!(LogQuery::of(None, Some("2030-01-01T00:00:00+00:00"), Some("2030-01-01T01:00:00Z"), None).is_ok());
}

#[test]
fn log_query_accepts_exactly_24_hours_and_limit_500_and_blank_device() {
    let q = LogQuery::of(Some(" "), Some("2030-01-01T00:00:00Z"), Some("2030-01-02T00:00:00Z"), Some(" 500 ")).unwrap();
    assert_eq!((q.device_id, q.limit), (None, 500));
}

#[test]
fn noise_values() {
    assert_eq!(noise(Some(" exclude ")).unwrap(), NoiseFilter::Exclude);
    assert_eq!(noise(None).unwrap(), NoiseFilter::Include);
    for bad in ["EXCLUDE", "hide", "none", "true"] {
        assert_eq!(msg(noise(Some(bad))), "noise must be one of include, exclude, only");
    }
}

// ---------- LogSearchTest ----------

const FROM: &str = "2030-01-01T00:00:00Z";
const TO: &str = "2030-01-01T01:00:00Z";

fn strings(v: &[&str]) -> Vec<String> {
    v.iter().map(|s| s.to_string()).collect()
}

fn search(devices: &[&str], from: &str, to: &str, order: Option<&str>, cursor: Option<&str>) -> V<LogSearch> {
    paged_full(&strings(devices), from, to, &[], &[], order, None, cursor, None, None)
}

#[allow(clippy::too_many_arguments)]
fn paged_full(devices: &[String], from: &str, to: &str, types: &[String], levels: &[String], order: Option<&str>,
              limit: Option<&str>, cursor: Option<&str>, page: Option<&str>, as_of: Option<&str>) -> V<LogSearch> {
    LogSearch::of(&LogSearchParams { device_ids: devices, from: Some(from), to: Some(to), log_families: &[], log_types: types, levels,
        order, limit, cursor, page, as_of })
}

#[test]
fn repeated_and_comma_values_are_deduplicated_defaults_desc_100() {
    let q = paged_full(&strings(&["TEST-0001,TEST-0002", "TEST-0001"]), FROM, TO, &[], &strings(&["ERROR", "WARN", "ERROR"]),
        None, None, None, None, None).unwrap();
    assert_eq!(q.device_ids, ["TEST-0001", "TEST-0002"]);
    assert_eq!(q.levels, ["ERROR", "WARN"]);
    assert!(q.log_types.is_empty() && q.descending && q.after.is_none());
    assert_eq!(q.limit, 100);
}

#[test]
fn device_and_window_rules() {
    for (device, from, to, m) in [
        ("", "2030-01-01T00:00:00Z", "2030-01-01T01:00:00.001Z", "at most 1 hour"),
        ("bad id", FROM, TO, "unexpected characters"),
        ("TEST-0001", "2030-01-01T01:00:00Z", "2030-01-01T01:00:00Z", "earlier than to"),
        ("TEST-0001", FROM, "2030-01-02T00:00:01Z", "at most 24 hours"),
        ("TEST-0001", "2030-01-01T09:00:00+09:00", "2030-01-01T10:00:00Z", "UTC"),
    ] {
        assert!(msg(search(&[device], from, to, None, None)).contains(m), "{m}");
    }
}

#[test]
fn all_devices_up_to_one_hour_and_cursor_device_not_checked() {
    assert!(search(&[], FROM, TO, None, None).unwrap().device_ids.is_empty());
    let p = Position { event_time: t("2030-01-01T00:30:00Z"), device_id: "TEST-0009".into(), source: "a/b.jsonl".into(), offset: 10 };
    let c = search_cursor::encode(true, &p);
    assert_eq!(search(&[], FROM, TO, Some("desc"), Some(&c)).unwrap().after, Some(p));
}

#[test]
fn limits_on_devices_values_and_order() {
    let devices: Vec<String> = (0..51).map(|i| format!("TEST-{i:04}")).collect();
    assert!(msg(paged_full(&devices, FROM, TO, &[], &[], None, None, None, None, None)).contains("at most 50"));
    let types: Vec<String> = (0..21).map(|i| format!("T{i}")).collect();
    assert!(msg(paged_full(&strings(&["TEST-0001"]), FROM, TO, &types, &[], None, None, None, None, None)).contains("at most 20"));
    assert!(msg(paged_full(&strings(&["TEST-0001"]), FROM, TO, &[], &strings(&["ERROR' OR 1"]), None, None, None, None, None))
        .contains("levels has unexpected"));
    assert!(msg(search(&["TEST-0001"], FROM, TO, Some("newest"), None)).contains("desc or asc"));
}

#[test]
fn cursor_belongs_to_the_same_direction_window_and_devices() {
    let inside = Position { event_time: t("2030-01-01T00:30:00Z"), device_id: "TEST-0001".into(), source: "a/b.jsonl".into(), offset: 10 };
    let desc = search_cursor::encode(true, &inside);
    assert_eq!(search(&["TEST-0001"], FROM, TO, Some("desc"), Some(&desc)).unwrap().after, Some(inside.clone()));
    assert!(msg(search(&["TEST-0001"], FROM, TO, Some("asc"), Some(&desc))).contains("does not belong"));
    assert!(msg(search(&["TEST-0002"], FROM, TO, Some("desc"), Some(&desc))).contains("does not belong"));
    let outside = Position { event_time: t("2030-01-01T01:00:00Z"), ..inside };
    assert!(msg(search(&["TEST-0001"], FROM, TO, Some("desc"), Some(&search_cursor::encode(true, &outside)))).contains("does not belong"));
}

fn paged(page: Option<&str>, limit: Option<&str>, cursor: Option<&str>, as_of: Option<&str>) -> V<LogSearch> {
    paged_full(&strings(&["TEST-0001"]), FROM, TO, &[], &[], None, limit, cursor, page, as_of)
}

#[test]
fn page_mode_was_removed_and_page_or_as_of_is_rejected() {
    let removed = "page mode was removed; use cursor (nextCursor)";
    let c = search_cursor::encode(true, &Position { event_time: t("2030-01-01T00:30:00Z"), device_id: "TEST-0001".into(), source: "a".into(), offset: 1 });
    for (page, cursor, as_of) in [
        (Some("1"), None, None),
        (Some("x"), None, None),
        (Some("2"), Some(c.as_str()), None),
        (None, None, Some("2030-01-01T01:30:00Z")),
        (Some("1"), None, Some("yesterday")),
    ] {
        assert_eq!(paged(page, None, cursor, as_of), Err(Invalid::Query(removed.into())), "{page:?} {as_of:?}");
    }
    // Checked before every other rule, like the Java LogSearch.
    assert_eq!(paged_full(&strings(&["bad id"]), "x", TO, &[], &[], None, None, None, Some("1"), None), Err(Invalid::Query(removed.into())));
    // Blank values are treated as absent; the cursor path is unchanged.
    let q = paged(Some(" "), None, Some(&c), Some("")).unwrap();
    assert_eq!(q.after.as_ref().map(|p| p.offset), Some(1));
    assert_eq!(q.criteria().after, q.after);
}

// ---------- LogContentSearchTest ----------

fn now2() -> Instant {
    t("2030-01-02T00:00:00Z")
}

fn legacy(json: &str) -> V<LogSearchQuery> {
    LogSearchQuery::of(LegacyRequest::parse(json.as_bytes())?, now2())
}

#[test]
fn legacy_defaults_to_all_devices_last_day() {
    let q = legacy("{}").unwrap();
    assert!(q.device_ids.is_empty());
    assert_eq!(q.from.0, t("2030-01-01T00:00:00Z"));
    assert_eq!(q.to.0, now2());
    assert_eq!(q.limit, 100);
}

#[test]
fn legacy_rejects_risky_ranges_and_unsupported_conditions() {
    for json in [
        r#"{"from":"2029-12-25T00:00:00Z"}"#,
        r#"{"from":"2030-01-02T00:00:00Z"}"#,
        r#"{"from":"2030-01-01T00:00:00+09:00"}"#,
        r#"{"from":"2030-01-01T00:00:00.000001Z"}"#,
        r#"{"deviceIds":[]}"#,
        r#"{"deviceIds":["bad id"]}"#,
        r#"{"limit":501}"#,
        r#"{"text":"---"}"#,
        r#"{"text":"a","textMode":"regex"}"#,
        r#"{"text":"a","textMode":"contains"}"#,
        r#"{"dataConditions":[{"path":"raw","op":"eq","value":"secret"}]}"#,
        r#"{"dataConditions":[{"path":"core_heat","op":"gte","value":"80"}]}"#,
        r#"{"dataConditions":[{"path":"seq","op":"eq","value":9007199254740992}]}"#,
    ] {
        assert!(matches!(legacy(json), Err(Invalid::Query(_))), "{json}");
    }
}

#[test]
fn tokens_keep_unicode_and_underscore_and_drop_duplicates() {
    assert_eq!(legacy(r#"{"text":"한글 SAMPLE_CLAW_TIMEOUT 한글"}"#).unwrap().tokens, ["한글", "SAMPLE_CLAW_TIMEOUT"]);
}

#[test]
fn unknown_search_fields_are_not_ignored() {
    assert_eq!(legacy(r#"{"raw":"needle"}"#), Err(Invalid::Body));
    assert_eq!(legacy("[]"), Err(Invalid::Body));
    assert_eq!(legacy(r#"{"limit":"x"}"#), Err(Invalid::Body));
}

#[test]
fn content_cursor_is_bound_to_conditions() {
    let q = legacy(r#"{"limit":2}"#).unwrap();
    let cursor = content_cursor::encode(&q, t("2030-01-01T00:00:01Z"), "TEST-A", "same/source.jsonl", 42);
    let decoded = content_cursor::decode(&legacy(&format!(r#"{{"limit":2,"cursor":"{cursor}"}}"#)).unwrap()).unwrap().unwrap();
    assert_eq!(decoded.source.as_deref(), Some("same/source.jsonl"));
    assert_eq!(decoded.offset, 42);
    let changed = legacy(&format!(r#"{{"limit":3,"cursor":"{cursor}"}}"#)).unwrap();
    assert_eq!(msg(content_cursor::decode(&changed)), "invalid cursor or changed search conditions");
    assert!(content_cursor::decode(&legacy(r#"{"cursor":"invalid"}"#).unwrap()).is_err());
}

#[test]
fn content_cursor_fingerprint_is_the_jackson_record_json() {
    let q = legacy(r#"{"deviceIds":["B-1","A-1","B-1"],"levels":["WARN"],"dataConditions":[{"path":"core_heat","op":"gte","value":1E2}],"text":"x y"}"#).unwrap();
    let without = LogSearchQuery { cursor: None, ..q.clone() };
    assert_eq!(
        json::to_string(&without),
        r#"{"from":"2030-01-01T00:00:00Z","to":"2030-01-02T00:00:00Z","deviceIds":["A-1","B-1"],"logTypes":[],"levels":["WARN"],"onlyErrors":false,"text":"x y","textMode":"tokens","tokens":["x","y"],"dataConditions":[{"path":"core_heat","op":"gte","value":100.0}],"limit":100,"cursor":null}"#
    );
    assert_eq!(content_cursor::fingerprint(&q).len(), 64);
}

// ---------- DocumentedLogReaderTest (validation) ----------

fn documented(json: &str) -> V<DocumentedLogQuery> {
    DocumentedLogQuery::of(DocRequest::parse(json.as_bytes())?, now2())
}

#[test]
fn documented_paths_unknown_fields_and_time_bounds_are_rejected() {
    for json in [
        r#"{"data":[{"path":"loggers.logger","op":"=","value":"SIDEA"}]}"#,
        r#"{"data":[{"path":"carrier","op":"=","value":"x"}]}"#,
        r#"{"data":[{"path":"not_in_contract","op":"=","value":1}]}"#,
        r#"{"data":[{"path":"core_heat` OR 1","op":"=","value":1}]}"#,
        r#"{"from":"2029-12-01T00:00:00Z"}"#,
        r#"{"limit":501}"#,
    ] {
        assert!(matches!(documented(json), Err(Invalid::Query(_))), "{json}");
    }
    assert_eq!(documented(r#"{"deviceIds":["wrong-contract"]}"#), Err(Invalid::Body));
}

#[test]
fn documented_validation_order_and_messages() {
    assert_eq!(msg(documented(r#"{"data":[{"path":"core_heat","op":">","value":"x"}]}"#)), "ordered data comparison requires a number");
    assert_eq!(msg(documented(r#"{"data":[{"path":"core_heat","op":"=","value":null}]}"#)), "data value must be a string, number or boolean");
    assert_eq!(msg(documented(r#"{"data":[null]}"#)), "invalid data path or operator");
    assert_eq!(msg(documented(r#"{"node":3000000000}"#)), "node must fit Int32");
    assert_eq!(msg(documented(r#"{"carrier_id":{"value":"C1","match":"regex"}}"#)), "identifier match must be exact or prefix");
    assert_eq!(msg(documented(r#"{"device_ids":[" "]}"#)), "search text must contain 1 to 256 characters");
    assert_eq!(msg(documented(r#"{"device_ids":[]}"#)), "invalid filter size");
    assert_eq!(msg(documented(r#"{"device_ids":["bad id"]}"#)), "invalid filter value");
    assert_eq!(msg(documented(r#"{"noise":"EXCLUDE"}"#)), "noise must be include, exclude or only");
    assert_eq!(msg(documented(r#"{"to":"2030-01-01T00:00:00.0001Z"}"#)), "to must be UTC with at most millisecond precision");
    assert_eq!(msg(documented(r#"{"to":"yesterday"}"#)), "to must be ISO 8601 UTC");
    assert_eq!(msg(documented(r#"{"cursor":{"device_id":"X"}}"#)), "cursor.event_time is required");
    assert_eq!(msg(documented(r#"{"cursor":{"event_time":"2030-01-01T12:00:00Z","device_id":"X","source":"s","offset":-1}}"#)), "invalid cursor");
    // nested records ignore unknown properties
    assert!(documented(r#"{"carrier_id":{"value":"C1","match":"exact","extra":1}}"#).is_ok());
}
