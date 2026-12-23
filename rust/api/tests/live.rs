//! DSH-516 live position API: hub atomicity and ordering (LiveHubTest), the shared contract vectors
//! (LiveContractVectorsTest) and the HTTP contract (LiveControllerTest). Inputs are synthetic.

use std::net::SocketAddr;
use std::time::Duration;

use bytes::Bytes;
use http_body_util::{BodyExt, Empty};
use hyper_util::client::legacy::Client;
use hyper_util::rt::TokioExecutor;
use oht_api::live::hub::{snapshot_json, SnapshotCopy};
use oht_api::live::state::LiveState;
use oht_api::live::{links, LiveApi, LiveHub, LiveProperties, Source};
use oht_core::record::LogEvent;
use oht_core::time::{parse_instant, Instant};
use serde_json::Value;
use tokio::sync::broadcast::error::{RecvError, TryRecvError};
use tokio::sync::watch;

const T0: i64 = 1_900_000_000_000;
const SRC_SIDEA: &str = "run-x/OHT-0001/SideLogger/SIDEA_20300101_00.jsonl";

fn at(ms: i64) -> Instant {
    Instant { secs: ms.div_euclid(1000), nanos: (ms.rem_euclid(1000) * 1_000_000) as u32 }
}

fn log(device: &str, source: &str, offset: i64, t: Instant, log_type: &str, grp: &str, ev: &str, data: Option<String>) -> LogEvent {
    LogEvent {
        schema_version: 1,
        device_id: device.into(),
        source: source.into(),
        offset,
        log_family: Some("normalized".into()),
        log_type: Some(log_type.into()),
        collected_at: t,
        received_at: t,
        event_time: t,
        event_time_source: Some("raw".into()),
        level: Some("INFO".into()),
        event_group: Some(grp.into()),
        event_name: Some(ev.into()),
        data_json: data,
        parse_status: Some("VALID".into()),
        parse_error: None,
        raw: "{}".into(),
    }
}

/// `LiveTestEvents.status`.
fn status(device: &str, offset: i64, t: i64, cur: i32, next: i32, remain: i32, vel: i32) -> LogEvent {
    let data = format!(r#"{{"at_point":{cur},"ahead_point":{next},"gap_mm":{remain},"vel":{vel},"goal_point":null}}"#);
    log(device, SRC_SIDEA, offset, at(t), "SIDEA", "COM", "UNIT_REPORT", Some(data))
}

fn props() -> LiveProperties {
    LiveProperties {
        delta_interval: Duration::from_secs(3600),
        heartbeat_interval: Duration::from_secs(3600),
        ..LiveProperties::default()
    }
}

fn start(p: &LiveProperties) -> LiveHub {
    LiveHub::start(p, watch::channel(None).1)
}

/// `event:<name>\ndata:<json>\n\n` -> (name, json).
fn parse_frame(f: &[u8]) -> (String, Value) {
    let s = std::str::from_utf8(f).unwrap();
    let rest = s.strip_prefix("event:").unwrap();
    let (name, rest) = rest.split_once("\ndata:").unwrap();
    let json = rest.strip_suffix("\n\n").unwrap();
    assert!(!json.contains('\n'));
    (name.to_string(), serde_json::from_str(json).unwrap())
}

#[tokio::test]
async fn heartbeat_first_and_warming_up() {
    let hub = start(&props());
    let sub = hub.subscribe().await.unwrap();
    let (name, hb) = parse_frame(&sub.first);
    assert_eq!(name, "heartbeat");
    assert_eq!(hb["type"], "heartbeat");
    assert_eq!(hb["streamId"], hub.stream_id());
    assert_eq!(hb["streamSeq"], 0);
    assert_eq!(hub.source(), Source::WarmingUp);
    hub.shutdown();
}

#[tokio::test]
async fn deltas_follow_stream_seq_and_snapshot_matches_the_last_delta() {
    let hub = start(&props());
    // Before ready: state only, no delta.
    assert!(hub.offer(vec![status("OHT-0001", 1, T0, 1, 2, 10, 10)]).await);
    hub.mark_ready();
    hub.flush_now().await;
    let mut sub = hub.subscribe().await.unwrap();
    assert_eq!(hub.stream_seq(), 0);
    assert_eq!(sub.frames.try_recv().unwrap_err(), TryRecvError::Empty);

    hub.offer(vec![status("OHT-0001", 2, T0 + 1, 1, 2, 9, 10), status("OHT-0002", 1, T0 + 1, 5, 6, 9, 10)]).await;
    hub.flush_now().await;
    hub.offer(vec![status("OHT-0001", 3, T0 + 2, 1, 2, 8, 10)]).await;
    hub.flush_now().await;
    hub.flush_now().await;
    let (n1, d1) = parse_frame(&sub.frames.try_recv().unwrap());
    let (n2, d2) = parse_frame(&sub.frames.try_recv().unwrap());
    assert_eq!(sub.frames.try_recv().unwrap_err(), TryRecvError::Empty, "an empty flush publishes nothing");
    assert_eq!((n1.as_str(), n2.as_str()), ("delta", "delta"));
    assert_eq!((d1["streamSeq"].as_i64(), d2["streamSeq"].as_i64()), (Some(1), Some(2)));
    assert_eq!(d1["events"].as_array().unwrap().len(), 2);
    assert_eq!(d1["events"][0]["seq"], 2, "events before ready used seq too");
    assert_eq!(d1["events"][1]["seq"], 1);
    assert_eq!(d2["events"][0]["nextNode"], 2);

    let copy = hub.snapshot().await.unwrap();
    let snap: Value = serde_json::from_slice(&snapshot_json(hub.stream_id(), &copy)).unwrap();
    assert_eq!((snap["type"].as_str(), snap["streamId"].as_str(), snap["streamSeq"].as_i64()), (Some("snapshot"), Some(hub.stream_id()), Some(2)));
    let vehicles = snap["vehicles"].as_array().unwrap();
    let mut ids: Vec<&str> = vehicles.iter().map(|v| v["deviceId"].as_str().unwrap()).collect();
    ids.sort();
    assert_eq!(ids, ["OHT-0001", "OHT-0002"]);
    let first = &vehicles[0]["events"][0];
    assert!(first.as_object().unwrap().contains_key("destNode") && first["destNode"].is_null(), "explicit null field");
    hub.shutdown();
}

#[tokio::test]
async fn a_slow_receiver_lags_without_resync_and_others_keep_receiving() {
    let hub = start(&LiveProperties { client_queue_size: 2, ..props() });
    hub.mark_ready();
    let mut slow = hub.subscribe().await.unwrap();
    let mut ok = hub.subscribe().await.unwrap();
    let mut deltas = 0;
    for i in 0..3 {
        hub.offer(vec![status("OHT-0001", 10 + i, T0 + i, 1, 2, 10, 10)]).await;
        hub.flush_now().await;
        while let Ok(f) = ok.frames.try_recv() {
            assert_eq!(parse_frame(&f).0, "delta");
            deltas += 1;
        }
    }
    assert_eq!(deltas, 3);
    // The connection ends on Lagged (counted as oht_live_overflow_closed); nothing like resync-required is sent.
    assert!(matches!(slow.frames.recv().await, Err(RecvError::Lagged(1))));
    hub.shutdown();
}

#[tokio::test]
async fn consumption_stalled_then_recovered() {
    let hub = start(&props());
    hub.mark_ready();
    hub.drain().await;
    assert_eq!(hub.source(), Source::Ready);
    hub.source_healthy(false);
    assert_eq!(hub.source(), Source::Down);
    hub.source_healthy(true);
    assert_eq!(hub.source(), Source::Ready);
    assert_eq!(hub.snapshot().await.unwrap().stream_seq, 0);
    // Before ready a health report changes nothing.
    let warming = start(&props());
    warming.source_healthy(false);
    assert_eq!(warming.source(), Source::WarmingUp);
    hub.shutdown();
    warming.shutdown();
}

#[tokio::test]
async fn stream_ids_differ_and_shutdown_ends_streams() {
    let a = start(&props());
    let b = start(&props());
    assert_ne!(a.stream_id(), b.stream_id());
    assert!(a.stream_id().starts_with("live-"));
    let id = regex::Regex::new(r"^live-[0-9a-f]{8}-\d{8}T\d{6}Z$").unwrap();
    assert!(id.is_match(a.stream_id()), "{}", a.stream_id());
    let mut sub = a.subscribe().await.unwrap();
    a.shutdown();
    assert!(matches!(sub.frames.recv().await, Err(RecvError::Closed)));
    assert!(a.subscribe().await.is_none());
    b.shutdown();
}

// ---------- shared contract vectors (frontend/scripts/fixtures/live-contract-vectors.json) ----------

/// `LiveContractVectorsTest.canonical`: sorted keys, integral numbers as i64.
fn canonical(v: &Value) -> Value {
    match v {
        Value::Object(m) => {
            let mut keys: Vec<&String> = m.keys().collect();
            keys.sort();
            Value::Object(keys.into_iter().map(|k| (k.clone(), canonical(&m[k]))).collect())
        }
        Value::Array(a) => Value::Array(a.iter().map(canonical).collect()),
        Value::Number(n) => {
            let d: f64 = n.as_str().parse().unwrap();
            if d.fract() == 0.0 {
                serde_json::json!(d as i64)
            } else {
                serde_json::json!(d)
            }
        }
        other => other.clone(),
    }
}

fn vector_line(line: &Value) -> LogEvent {
    let t = parse_instant(line["event_time"].as_str().unwrap()).unwrap();
    let data = match &line["data"] {
        Value::Null => None,
        d => Some(oht_api::json::to_string(d)),
    };
    log(
        line["device_id"].as_str().unwrap(),
        line["source"].as_str().unwrap(),
        line["offset"].as_i64().unwrap(),
        t,
        line["log_type"].as_str().unwrap(),
        line["event_group"].as_str().unwrap(),
        line["event_name"].as_str().unwrap(),
        data,
    )
}

#[test]
fn shared_contract_vectors() {
    let path = concat!(env!("CARGO_MANIFEST_DIR"), "/../../frontend/scripts/fixtures/live-contract-vectors.json");
    let Ok(text) = std::fs::read_to_string(path) else {
        eprintln!("skipped: no shared vectors at {path}");
        return;
    };
    let root: Value = serde_json::from_str(&text).unwrap();
    let table = links::of(root["map"]["links"].as_array().unwrap().iter().map(|l| {
        (l["from"].as_i64().unwrap() as i32, l["to"].as_i64().unwrap() as i32, l["lengthMm"].as_i64().unwrap() as i32)
    }));
    // The vectors' baseline: no heard merging.
    let baseline = LiveProperties { heard_interval: Duration::ZERO, ..LiveProperties::default() };
    let mut ran = 0;
    for c in root["cases"].as_array().unwrap() {
        let id = c["id"].as_str().unwrap();
        for v in c["tracker"].as_array().into_iter().flatten() {
            if v["role"] != "contract" || !v["convert"].is_null() {
                continue;
            }
            let mut state = LiveState::new(&baseline, table.clone());
            let actual: Vec<Value> = v["input"]["lines"]
                .as_array()
                .unwrap()
                .iter()
                .map(|line| match state.apply(&vector_line(line), 0) {
                    Some(e) => canonical(&serde_json::from_slice(e.wire_json()).unwrap()),
                    None => Value::String("dropped".into()),
                })
                .collect();
            let expected: Vec<Value> = v["expected"]["contract"]["results"]
                .as_array()
                .unwrap()
                .iter()
                .map(|r| r.get("sent").map(canonical).unwrap_or_else(|| Value::String("dropped".into())))
                .collect();
            assert_eq!(actual, expected, "{id} · {}", v["name"]);
            ran += 1;
        }
        for v in c["snapshot"].as_array().into_iter().flatten() {
            if v["role"] != "contract" || v["rule"] != "v0.3-draft" {
                continue;
            }
            let mut state = LiveState::new(&baseline, table.clone());
            let mut last = i64::MIN;
            for line in v["input"]["lines"].as_array().unwrap() {
                let l = vector_line(line);
                last = last.max(oht_api::java::epoch_millis(l.event_time));
                state.apply(&l, 0);
            }
            let vehicles = state.snapshot_vehicles(last);
            assert_eq!(vehicles.len(), 1);
            let snap: Value =
                serde_json::from_slice(&snapshot_json("s", &SnapshotCopy { stream_seq: 0, server_time: last, vehicles })).unwrap();
            assert_eq!(canonical(&snap["vehicles"][0]), canonical(&v["expected"]["contract"]["snapshotVehicle"]), "{id} · Snapshot · {}", v["name"]);
            ran += 1;
        }
    }
    assert!(ran > 0, "no contract variant — did the file format change?");
}

// ---------- HTTP (LiveControllerTest) ----------

async fn serve(api: std::sync::Arc<LiveApi>) -> SocketAddr {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let app = oht_api::web::finish(oht_api::live::http::router(api));
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    addr
}

async fn get(addr: SocketAddr, path: &str) -> hyper::Response<hyper::body::Incoming> {
    let client = Client::builder(TokioExecutor::new()).build_http::<Empty<Bytes>>();
    client.get(format!("http://{addr}{path}").parse().unwrap()).await.unwrap()
}

fn header<'a>(r: &'a hyper::Response<hyper::body::Incoming>, name: &str) -> Option<&'a str> {
    r.headers().get(name).map(|v| v.to_str().unwrap())
}

async fn body(r: hyper::Response<hyper::body::Incoming>) -> Vec<u8> {
    r.into_body().collect().await.unwrap().to_bytes().to_vec()
}

#[tokio::test]
async fn http_contract() {
    let p = LiveProperties { max_connections: 1, ..props() };
    let hub = start(&p);
    let addr = serve(LiveApi::new(hub.clone(), &p)).await;

    let r = get(addr, "/api/v1/live/snapshot").await;
    assert_eq!(r.status(), 503);
    assert_eq!((header(&r, "retry-after"), header(&r, "content-type")), (Some("2"), Some("application/json")));
    assert_eq!(
        String::from_utf8(body(r).await).unwrap(),
        r#"{"error":"LIVE_WARMING_UP","message":"live state is being rebuilt from Kafka; retry shortly"}"#
    );

    hub.mark_ready();
    hub.offer(vec![log(
        "OHT-0001",
        "run/OHT-0001/SideLogger/SIDEA_20300101_00.jsonl",
        10,
        at(T0),
        "SIDEA",
        "COM",
        "UNIT_REPORT",
        Some(r#"{"at_point":1,"ahead_point":2,"gap_mm":10,"vel":5}"#.into()),
    )])
    .await;
    hub.flush_now().await;
    let r = get(addr, "/api/v1/live/snapshot").await;
    assert_eq!(r.status(), 200);
    assert_eq!((header(&r, "cache-control"), header(&r, "content-type")), (Some("no-store"), Some("application/json")));
    let text = String::from_utf8(body(r).await).unwrap();
    let prefix = format!(r#"{{"type":"snapshot","streamId":"{}","streamSeq":1,"serverTime":"#, hub.stream_id());
    assert!(text.starts_with(&prefix), "{text}");
    assert!(
        text.ends_with(r#","vehicles":[{"deviceId":"OHT-0001","seq":1,"lastEventTime":1900000000000,"events":[{"eventId":"OHT-0001|run/OHT-0001/SideLogger/SIDEA_20300101_00.jsonl|10","deviceId":"OHT-0001","seq":1,"eventTime":1900000000000,"source":"SIDEA","kind":"status","curNode":1,"nextNode":2,"remainMm":10,"speedMmS":5,"destNode":null}]}]}"#),
        "{text}"
    );

    let open = get(addr, "/api/v1/live/stream").await;
    assert_eq!(open.status(), 200);
    assert_eq!(header(&open, "content-type"), Some("text/event-stream"));
    assert_eq!(header(&open, "cache-control"), Some("no-cache, no-transform"));
    assert_eq!(header(&open, "x-accel-buffering"), Some("no"));
    let mut stream = open.into_body();
    let mut first = Vec::new();
    while !first.ends_with(b"\n\n") {
        let f = tokio::time::timeout(Duration::from_secs(5), stream.frame()).await.unwrap().unwrap().unwrap();
        first.extend_from_slice(f.data_ref().unwrap());
    }
    let expected = regex::Regex::new(&format!(
        r#"^event:heartbeat\ndata:\{{"type":"heartbeat","streamId":"{}","streamSeq":1,"serverTime":\d+\}}\n\n$"#,
        regex::escape(hub.stream_id())
    ))
    .unwrap();
    assert!(expected.is_match(std::str::from_utf8(&first).unwrap()), "{:?}", String::from_utf8_lossy(&first));

    // The next delta reaches the open stream as the same bytes the hub built.
    hub.offer(vec![status("OHT-0001", 11, T0 + 1, 1, 2, 9, 10)]).await;
    hub.flush_now().await;
    let mut next = Vec::new();
    while !next.ends_with(b"\n\n") {
        let f = tokio::time::timeout(Duration::from_secs(5), stream.frame()).await.unwrap().unwrap().unwrap();
        next.extend_from_slice(f.data_ref().unwrap());
    }
    let (name, d) = parse_frame(&next);
    assert_eq!((name.as_str(), d["streamSeq"].as_i64(), d["events"][0]["seq"].as_i64()), ("delta", Some(2), Some(2)));

    let r = get(addr, "/api/v1/live/stream").await;
    assert_eq!(r.status(), 503);
    assert_eq!(header(&r, "retry-after"), Some("5"));
    assert_eq!(String::from_utf8(body(r).await).unwrap(), r#"{"error":"LIVE_BUSY","message":"live stream connection limit reached"}"#);

    // Shutdown ends the open stream.
    hub.shutdown();
    let end = tokio::time::timeout(Duration::from_secs(5), async {
        while let Some(f) = stream.frame().await {
            if f.is_err() {
                break;
            }
        }
    })
    .await;
    assert!(end.is_ok(), "stream did not end on shutdown");
    let r = get(addr, "/api/v1/live/stream").await;
    assert_eq!(r.status(), 503, "slot freed, hub gone");
    assert_eq!(header(&r, "retry-after"), None);
    assert_eq!(String::from_utf8(body(r).await).unwrap(), r#"{"error":"LIVE_UNAVAILABLE","message":"live stream is shutting down"}"#);
}

#[tokio::test]
async fn disabled_instance_answers_unavailable_without_retry_after() {
    let p = LiveProperties { enabled: false, ..props() };
    let hub = start(&p);
    assert_eq!(hub.source(), Source::Disabled);
    let addr = serve(LiveApi::new(hub.clone(), &p)).await;
    let r = get(addr, "/api/v1/live/snapshot").await;
    assert_eq!(r.status(), 503);
    assert_eq!(header(&r, "retry-after"), None);
    let v: Value = serde_json::from_slice(&body(r).await).unwrap();
    assert_eq!(v["error"], "LIVE_UNAVAILABLE");
    assert_eq!(v["message"], "live position API is disabled on this instance (oht.live.enabled=false)");
    // The stream still opens (heartbeats only), like Java.
    let r = get(addr, "/api/v1/live/stream").await;
    assert_eq!(r.status(), 200);
    hub.shutdown();
}
