//! Cases ported from the Java `LogBodyCodecTest` (encode side). All inputs are synthetic.

use super::*;
use crate::line;
use crate::time::parse_instant;

fn from_raw(raw: &str) -> LogEvent {
    let p = line::parse(raw);
    let t = parse_instant("2030-01-01T00:00:00.007Z").unwrap();
    LogEvent {
        schema_version: 1,
        device_id: "TEST-DEVICE".into(),
        source: "TEST-DEVICE/SideLogger/SIDEA_test.jsonl".into(),
        offset: 0,
        log_family: Some("SideLogger".into()),
        log_type: Some("SIDEA".into()),
        collected_at: t,
        received_at: t,
        event_time: p.event_time.unwrap_or(t),
        event_time_source: Some("raw".into()),
        level: Some(p.level.clone()),
        event_group: Some(p.group.clone()),
        event_name: Some(p.name.clone()),
        data_json: Some(p.data_json.to_string()),
        parse_status: Some(if p.valid { "VALID" } else { "INVALID" }.into()),
        parse_error: Some(p.parse_error.clone()),
        raw: raw.to_string(),
    }
}

fn raw_with(data: &str) -> String {
    format!(r#"{{"time":"2030-01-01T00:00:00.007Z","lvl":"INFO","grp":"DEV","ev":"NOTES","data":{data}}}"#)
}

fn event(data: &str) -> LogEvent {
    from_raw(&raw_with(data))
}

fn with_data(source: &LogEvent, data: &str) -> LogEvent {
    LogEvent { data_json: Some(data.to_string()), ..source.clone() }
}

fn ok(e: &LogEvent) -> String {
    match encode(e) {
        Ok(enc) => enc.shape,
        Err(reason) => panic!("failed {reason} for {}", e.raw),
    }
}

fn reason(e: &LogEvent) -> Failure {
    match encode(e) {
        Ok(enc) => panic!("accepted with shape {}", enc.shape),
        Err(r) => r,
    }
}

fn assert_failure(data: &str, expected: Failure) {
    assert_eq!(reason(&event(data)), expected, "{data}");
}

#[test]
fn shape_contains_only_structure() {
    let data = r#"{"mth":"Load","result":"fail","err":"SYNTHETIC_ERROR","reason":"synthetic reason","carrier_id":"TEST-C","carrier":"TEST-C","port_id":"TEST-P","node":17,"name":"synthetic alarm","phase":"end"}"#;
    let shape = ok(&event(data));
    assert_eq!(shape, concat!(r#"{"time":,"lvl":,"grp":,"ev":,"data":{"mth":,"result":,"err":,"reason":,"carrier_id":,"carrier":,"#,
                              r#""port_id":,"node":I,"name":,"phase":}}"#));
    for secret in ["SYNTHETIC_ERROR", "TEST-C", "synthetic alarm"] {
        assert!(!shape.contains(secret));
    }
}

#[test]
fn float_spelling_negative_zero_and_integers() {
    ok(&event("{\"values\":[3758140109,1.0,-0.0,0.0001,1e-05,10000000.0,1.5e+16,5e-324]}"));
}

#[test]
fn escaped_quotes_backslashes_controls_and_unicode() {
    let data = concat!("{\"message\":\"한글 😀 / ", "\\\"quote\\\" ", "\\\\path", "\\n\\t", "\\u001b\",",
                       "\"key", "\\\"", "quoted\":\"value\",\"literal\":\"-0\"}");
    ok(&event(data));
}

#[test]
fn empty_containers_string_arrays_nested_mixed() {
    ok(&event(r#"{"emptyArray":[],"emptyObject":{},"single":[""],"strings":["a","b"],"nested":[{"a":null},["x",2,true,false],[]],"nil":null}"#));
    ok(&event(r#"{"numeric":[1,true,false],"strings":["x",true,false]}"#));
    ok(&event(concat!("{\"v\":[-0.0,-0.0],\"message\":\"", "\\\"-0\\\"", "\\\\-0\"}")));
}

#[test]
fn null_missing_and_empty_objects() {
    ok(&event(r#"{"mth":null,"result":null,"node":null,"carrier":null,"carrier_id":"TEST-C","nil":null,"empty":{},"array":[]}"#));
}

#[test]
fn source_key_order_and_spelling_retained() {
    let raw = r#"{ "data":{"z":1,"a":"ok"},"ev":"NOTES","grp":"DEV","lvl":"INFO","time":"2030-01-01T00:00:00.007Z"}"#;
    ok(&from_raw(raw));
}

#[test]
fn integer_limits_and_loss_prone_arrays() {
    ok(&event(r#"{"min":-9223372036854775808,"max":18446744073709551615}"#));
    assert_failure(r#"{"x":18446744073709551616}"#, "UNSUPPORTED_INTEGER_RANGE");
    assert_failure(r#"{"x":-9223372036854775809}"#, "UNSUPPORTED_INTEGER_RANGE");
    assert_failure(r#"{"x":[9007199254740993,1.0]}"#, "UNSAFE_MIXED_NUMERIC_ARRAY");
    assert_failure(r#"{"x":[[9007199254740993],[1.5]]}"#, "UNSAFE_MIXED_NUMERIC_ARRAY");
    ok(&event(r#"{"x":[{"n":9007199254740993},{"n":1.5}]}"#));
}

#[test]
fn conflicting_promoted_keys_and_wrong_types() {
    assert_failure(r#"{"carrier":"a","carrier_id":"b"}"#, "CONFLICTING_CARRIER_KEYS");
    assert_failure(r#"{"node":2147483648}"#, "INVALID_PROMOTED_NODE");
    assert_failure(r#"{"node":1.0}"#, "INVALID_PROMOTED_NODE");
    assert_failure(r#"{"mth":123}"#, "INVALID_PROMOTED_STRING");
    assert_failure(r#"{"result":false}"#, "INVALID_PROMOTED_STRING");
}

#[test]
fn unsupported_lexical_representations_are_not_normalized() {
    for data in ["{\"x\":1.00}", "{\"x\":1E-5}", "{\"x\":-0}", "{\"x\":\"\\u0061\"}", "{\"x\":\"\\/\"}"] {
        assert_failure(data, "UNSUPPORTED_RAW_FORMAT");
    }
}

#[test]
fn malformed_duplicate_and_unknown_keys() {
    assert_eq!(reason(&from_raw("{broken synthetic secret")), "INVALID_LOG");
    assert_eq!(reason(&from_raw(&raw_with("{}").replace("\"data\":{}", "\"data\":[]"))), "INVALID_LOG");
    assert_eq!(reason(&from_raw(&raw_with("{}").replace("\"data\":{}", "\"extra\":\"secret\",\"data\":{}"))),
               "UNSUPPORTED_LOG_OBJECT");
    assert_failure(r#"{"x":1,"x":2}"#, "DUPLICATE_JSON_KEY");
    assert_failure(r#"{"a.b":1}"#, "UNSUPPORTED_JSON_KEY");
    ok(&event(r#"{"":1}"#));
    assert_failure(concat!("{\"", "\\", "ud800\":1}"), "INVALID_UNICODE");
    assert_failure(concat!("{\"k\":\"", "\\", "udc00\"}"), "INVALID_UNICODE");
    // A valid surrogate pair is an ordinary character.
    assert_failure(concat!("{\"k\":\"", "\\", "ud83d", "\\", "ude00\"}"), "UNSUPPORTED_RAW_FORMAT");
}

#[test]
fn payload_and_metadata_mismatch_fail_the_round_trip() {
    let source = event(r#"{"message":"original synthetic"}"#);
    assert_eq!(reason(&with_data(&source, "{}")), "DATA_MISMATCH");
    assert_eq!(reason(&with_data(&source, "")), "DATA_MISMATCH");
    let non_canonical = from_raw(&source.raw.replace(".007Z", ".007000Z"));
    assert_eq!(reason(&non_canonical), "UNSUPPORTED_RAW_FORMAT");
    let other_level = LogEvent { level: Some("WARN".into()), ..source.clone() };
    assert_eq!(reason(&other_level), "UNSUPPORTED_RAW_FORMAT");
}

#[test]
fn equivalent_but_not_identical_data_uses_semantic_check() {
    let original = event(r#"{"a":1,"b":"synthetic"}"#);
    let reordered = with_data(&original, r#"{ "b": "synthetic", "a": 1 }"#);
    assert_eq!(ok(&reordered), ok(&original));
    assert_eq!(reason(&with_data(&original, r#"{"a":2,"b":"synthetic"}"#)), "DATA_MISMATCH");
    // 1 (IntNode) and 1.0 (DoubleNode) are different Jackson nodes.
    assert_eq!(reason(&with_data(&original, r#"{"a":1.0,"b":"synthetic"}"#)), "DATA_MISMATCH");
    assert_eq!(reason(&with_data(&event(r#"{"x":1,"x":2}"#), "{}")), "DATA_MISMATCH");
}

#[test]
fn integer_fast_path_bounds() {
    for value in [i64::MIN, i64::MAX, i32::MIN as i64, i32::MAX as i64, -9_007_199_254_740_992, 9_007_199_254_740_991, 0] {
        ok(&event(&format!("{{\"number\":{value}}}")));
    }
    ok(&event(r#"{"v":[-9007199254740991,1.5]}"#));
    assert_failure(r#"{"v":[-9007199254740992,1.5]}"#, "UNSAFE_MIXED_NUMERIC_ARRAY");
}

#[test]
fn nesting_limit_is_128_below_the_root() {
    // data is depth 1; 127 more arrays put the innermost value at depth 128 (allowed), one more fails.
    let ok_data = format!("{{\"a\":{}1{}}}", "[".repeat(126), "]".repeat(126));
    ok(&event(&ok_data));
    let deep = format!("{{\"a\":{}1{}}}", "[".repeat(128), "]".repeat(128));
    assert_failure(&deep, "NESTING_TOO_DEEP");
}

#[test]
fn python_float_repr() {
    let cases = [
        (1.0, "1.0"), (-0.0, "-0.0"), (0.0, "0.0"), (0.0001, "0.0001"), (1e-5, "1e-05"), (10000000.0, "10000000.0"),
        (1.5e16, "1.5e+16"), (5e-324, "5e-324"), (0.1, "0.1"), (123.456, "123.456"), (1e16, "1e+16"),
        (9999999999999998.0, "9999999999999998.0"), (1.7976931348623157e308, "1.7976931348623157e+308"),
        (-2.5e-7, "-2.5e-07"), (3.0e-4, "0.0003"), (2.0 / 3.0, "0.6666666666666666"), (1e22, "1e+22"),
    ];
    for (value, text) in cases {
        assert_eq!(python_float(value).unwrap(), text, "{value:e}");
    }
    assert_eq!(python_float(f64::INFINITY), Err("UNSUPPORTED_FLOAT_RANGE"));
}

#[test]
fn masking_keeps_positions_and_pairs() {
    let pair = concat!("\"", "\\", "ud83d", "\\", "ude00", "\"");
    assert!(matches!(mask_lone_surrogates(pair), Cow::Borrowed(_)));
    let lone = concat!("\"a", "\\", "ud800", "b\"");
    let masked = mask_lone_surrogates(lone);
    assert_eq!(masked.len(), lone.len());
    assert_eq!(masked, concat!("\"a", "\\", "uffff", "b\""));
    let escaped_backslash = concat!("\"", "\\\\", "ud800\"");
    assert!(matches!(mask_lone_surrogates(escaped_backslash), Cow::Borrowed(_)));
}

/// Detail-read side (`LogBodyCodec.decode`): native JSON without promoted keys + promoted columns rebuild the line.
fn stored(e: &LogEvent, data: &Map<String, Value>) -> StoredColumns {
    let p = crate::columns::promoted(e, data);
    StoredColumns {
        event_time: e.event_time,
        level: e.level.clone(),
        event_group: e.event_group.clone(),
        event_name: e.event_name.clone(),
        method: Some(p.method),
        result: p.result,
        err_text: p.err_text,
        reason: p.reason,
        carrier_id: p.carrier_id,
        port_id: p.port_id,
        alarm_name: p.alarm_name,
        node: p.node,
    }
}

#[test]
fn decode_rebuilds_raw_from_shape_native_json_and_columns() {
    let e = event(r#"{"mth":"FakeMethod","node":101,"carrier":"C1","x":-0.0,"y":[1,2.5],"z":{"k":"v"}}"#);
    let enc = encode(&e).unwrap();
    let mut remaining = enc.data.clone();
    for key in PROMOTED_KEYS {
        remaining.shift_remove(key);
    }
    // ClickHouse prints the Float64 -0.0 as -0.
    let native = serde_json::to_string(&remaining).unwrap().replace("-0.0", "-0");
    let restored = decode(&enc.shape, &native, &stored(&e, &enc.data)).unwrap();
    assert_eq!(restored.raw, e.raw);
    assert_eq!(restored.data.keys().collect::<Vec<_>>(), ["mth", "node", "carrier", "x", "y", "z"]);
    assert_eq!(decode(&enc.shape, "", &stored(&e, &enc.data)).unwrap_err(), "INVALID_STORED_DATA");
    assert_eq!(decode(&enc.shape, "[1]", &stored(&e, &enc.data)).unwrap_err(), "INVALID_STORED_DATA");
    assert_eq!(decode(&enc.shape, "{", &stored(&e, &enc.data)).unwrap_err(), "INVALID_STORED_LOG");
    let missing = decode(&enc.shape, r#"{"x":-0,"y":[1,2.5]}"#, &stored(&e, &enc.data)).unwrap_err();
    assert_eq!(missing, "MISSING_STRING_VALUE");
}
