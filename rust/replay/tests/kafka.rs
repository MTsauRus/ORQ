//! Replay against a real Kafka 4 broker (topic auto-creation off, like every project compose file).
//! Skipped unless `OHT_REPLAY_TEST_BOOTSTRAP` names a throwaway broker. All records are synthetic.
//!
//!   docker network create oht-replay-it
//!   docker run -d --name oht-replay-kafka --network oht-replay-it -e KAFKA_NODE_ID=1 ... apache/kafka:4.3.1
//!   docker run --rm --network oht-replay-it -e OHT_REPLAY_TEST_BOOTSTRAP=oht-replay-kafka:9092 ... cargo test -p oht-replay

use std::collections::BTreeMap;
use std::process::Command;
use std::sync::atomic::{AtomicU32, Ordering};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use oht_replay::config::Settings;
use oht_replay::kafka::{replay, Failure};
use oht_replay::select::Outcome;
use rdkafka::admin::{AdminClient, AdminOptions, NewTopic, TopicReplication};
use rdkafka::client::DefaultClientContext;
use rdkafka::config::ClientConfig;
use rdkafka::consumer::{BaseConsumer, Consumer};
use rdkafka::message::{Header, Headers, Message, OwnedHeaders};
use rdkafka::producer::{FutureProducer, FutureRecord};
use rdkafka::{Offset, TopicPartitionList};

const T: Duration = Duration::from_secs(10);

fn bootstrap() -> Option<String> {
    let b = std::env::var("OHT_REPLAY_TEST_BOOTSTRAP").ok().filter(|b| !b.is_empty());
    if b.is_none() {
        eprintln!("OHT_REPLAY_TEST_BOOTSTRAP not set: Kafka integration test skipped");
    }
    b
}

/// Unique topic and group names per test.
fn names(test: &str) -> (String, String, String) {
    static N: AtomicU32 = AtomicU32::new(0);
    let id = format!(
        "{}-{}-{}",
        test,
        SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_millis(),
        N.fetch_add(1, Ordering::Relaxed)
    );
    (format!("it.main.{id}"), format!("it.quarantine.{id}"), format!("it.replay.{id}"))
}

fn settings(bootstrap: &str, main: &str, quarantine: &str, group: &str, max_poll_records: i32) -> Settings {
    Settings {
        bootstrap: bootstrap.into(),
        topic: main.into(),
        quarantine_topic: quarantine.into(),
        group: group.into(),
        max_poll_records,
        quarantine_max_message_bytes: 4_194_304 + 65_536,
    }
}

async fn create_topics(bootstrap: &str, topics: &[(&str, i32)]) {
    let admin: AdminClient<DefaultClientContext> =
        ClientConfig::new().set("bootstrap.servers", bootstrap).create().unwrap();
    let new: Vec<NewTopic<'_>> = topics.iter().map(|(n, p)| NewTopic::new(n, *p, TopicReplication::Fixed(1))).collect();
    for r in admin.create_topics(&new, &AdminOptions::new()).await.unwrap() {
        r.unwrap();
    }
}

async fn delete_before(bootstrap: &str, topic: &str, partition: i32, offset: i64) {
    let admin: AdminClient<DefaultClientContext> =
        ClientConfig::new().set("bootstrap.servers", bootstrap).create().unwrap();
    let mut tpl = TopicPartitionList::new();
    tpl.add_partition_offset(topic, partition, Offset::Offset(offset)).unwrap();
    admin.delete_records(&tpl, &AdminOptions::new()).await.unwrap();
}

type Hs<'a> = Vec<(&'a str, Option<&'a [u8]>)>;

/// One quarantine record as written by the store worker (or a crafted one).
struct Q<'a> {
    partition: i32,
    key: Option<&'a [u8]>,
    value: Option<&'a [u8]>,
    headers: Hs<'a>,
}

async fn write(bootstrap: &str, topic: &str, records: &[Q<'_>]) {
    let p: FutureProducer = ClientConfig::new().set("bootstrap.servers", bootstrap).create().unwrap();
    for r in records {
        let mut headers = OwnedHeaders::new();
        for (k, v) in &r.headers {
            headers = headers.insert(Header { key: k, value: *v });
        }
        let mut rec: FutureRecord<'_, [u8], [u8]> = FutureRecord::to(topic).partition(r.partition).headers(headers);
        if let Some(k) = r.key {
            rec = rec.key(k);
        }
        if let Some(v) = r.value {
            rec = rec.payload(v);
        }
        p.send(rec, T).await.map_err(|(e, _)| e).unwrap();
    }
}

/// Store-worker style headers for a record from `main` partition/offset.
fn qh<'a>(main: &'a str, reason: &'a str, partition: &'a str, offset: &'a str) -> Hs<'a> {
    vec![
        ("trace", Some(b"t-1".as_slice())),
        ("oht.q.reason", Some(reason.as_bytes())),
        ("oht.q.source.topic", Some(main.as_bytes())),
        ("oht.q.source.partition", Some(partition.as_bytes())),
        ("oht.q.source.offset", Some(offset.as_bytes())),
        ("oht.q.source.timestamp", Some(b"1893456000000".as_slice())),
        ("oht.q.schema-version", Some(b"2".as_slice())),
        ("oht.q.quarantined-at", Some(b"2030-01-01T00:00:00Z".as_slice())),
        ("oht.q.worker", Some(b"it-host/worker-0".as_slice())),
        ("oht.q.replays", Some(b"0".as_slice())),
    ]
}

#[derive(Debug, PartialEq)]
struct Read {
    partition: i32,
    offset: i64,
    key: Option<Vec<u8>>,
    value: Option<Vec<u8>>,
    headers: Vec<(String, Option<Vec<u8>>)>,
}

/// Every record of every partition of `topic`, in partition then offset order.
fn read_all(bootstrap: &str, topic: &str) -> Vec<Read> {
    let c: BaseConsumer = ClientConfig::new()
        .set("bootstrap.servers", bootstrap)
        .set("group.id", "it-reader")
        .set("enable.auto.commit", "false")
        .create()
        .unwrap();
    let md = c.fetch_metadata(Some(topic), T).unwrap();
    let mut expected = 0;
    let mut tpl = TopicPartitionList::new();
    for p in md.topics()[0].partitions() {
        let (low, high) = watermarks(&c, topic, p.id());
        expected += high - low;
        tpl.add_partition_offset(topic, p.id(), Offset::Beginning).unwrap();
    }
    c.assign(&tpl).unwrap();
    let mut out = Vec::new();
    let deadline = std::time::Instant::now() + T;
    while (out.len() as i64) < expected && std::time::Instant::now() < deadline {
        if let Some(Ok(m)) = c.poll(Duration::from_millis(200)) {
            let headers = m
                .headers()
                .map(|h| h.iter().map(|x| (x.key.to_string(), x.value.map(<[u8]>::to_vec))).collect())
                .unwrap_or_default();
            out.push(Read {
                partition: m.partition(),
                offset: m.offset(),
                key: m.key().map(<[u8]>::to_vec),
                value: m.payload().map(<[u8]>::to_vec),
                headers,
            });
        }
    }
    assert_eq!(out.len() as i64, expected, "read all of {topic}");
    out.sort_by_key(|r| (r.partition, r.offset));
    out
}

fn end_total(bootstrap: &str, topic: &str) -> i64 {
    let c: BaseConsumer = ClientConfig::new().set("bootstrap.servers", bootstrap).create().unwrap();
    let md = c.fetch_metadata(Some(topic), T).unwrap();
    md.topics()[0].partitions().iter().map(|p| watermarks(&c, topic, p.id()).1).sum()
}

fn committed(bootstrap: &str, group: &str, topic: &str, partitions: i32) -> BTreeMap<i32, Option<i64>> {
    let c: BaseConsumer = ClientConfig::new().set("bootstrap.servers", bootstrap).set("group.id", group).create().unwrap();
    let mut tpl = TopicPartitionList::new();
    for p in 0..partitions {
        tpl.add_partition(topic, p);
    }
    let got = c.committed_offsets(tpl, T).unwrap();
    got.elements()
        .iter()
        .map(|e| (e.partition(), if let Offset::Offset(o) = e.offset() { Some(o) } else { None }))
        .collect()
}

fn hdr(k: &str, v: &str) -> (String, Option<Vec<u8>>) {
    (k.to_string(), Some(v.as_bytes().to_vec()))
}

/// QuarantineFlowTest "재투입" plus every selection rule: dry run counts only, the run sends each source once
/// with original key/value bytes to the key's partition, a second run finds nothing, retention loss is counted.
#[tokio::test]
async fn replays_like_the_java_job() {
    let Some(b) = bootstrap() else { return };
    let (main, q, group) = names("flow");
    // 24 partitions like oht.logs.v1. Java murmur2 % 24: TEST-NEW -> 9, TEST-0001 -> 21, "" -> 9.
    create_topics(&b, &[(&main, 24), (&q, 1)]).await;
    let mut stale = qh(&main, "INVALID_JSON", "21", "50");
    stale.insert(0, ("oht.q.replays", Some(b"1".as_slice())));
    stale.insert(1, ("x-null", None));
    stale.insert(2, ("oht.q.replayed-from", Some(b"old-0@3".as_slice())));
    stale.insert(3, ("x-empty", Some(b"".as_slice())));
    stale.retain(|(k, v)| !(*k == "oht.q.replays" && *v == Some(b"0".as_slice())));
    stale.push(("oht.q.replays", Some(b"2".as_slice())));
    let mut no_reason = qh(&main, "-", "10", "7");
    no_reason.retain(|(k, _)| *k != "oht.q.reason");
    no_reason.push(("oht.q.replays", Some(b"abc".as_slice())));
    let records = [
        // 0: TEST-NEW defect, 1: the same source again (quarantine write retried)
        Q { partition: 0, key: Some(b"TEST-NEW"), value: Some(b"{\"v\":0}"), headers: qh(&main, "UNSUPPORTED_SCHEMA_VERSION", "9", "0") },
        Q { partition: 0, key: Some(b"TEST-NEW"), value: Some(b"{\"v\":0}"), headers: qh(&main, "UNSUPPORTED_SCHEMA_VERSION", "9", "0") },
        // 2: replayed twice before, stale replayed-from, null/empty headers, empty value
        Q { partition: 0, key: Some(b"TEST-0001"), value: Some(b""), headers: stale },
        // 3: no source headers
        Q { partition: 0, key: Some(b"TEST-0001"), value: Some(b"x"), headers: vec![("oht.q.reason", Some(b"NOT_AN_OBJECT".as_slice()))] },
        // 4: foreign source topic
        Q { partition: 0, key: Some(b"TEST-0001"), value: Some(b"x"), headers: qh("other.topic", "INVALID_JSON", "0", "1") },
        // 5: null key, null value, no reason, unparsable replay count
        Q { partition: 0, key: None, value: None, headers: no_reason },
        // 6: negative source offset
        Q { partition: 0, key: Some(b"TEST-0001"), value: Some(b"x"), headers: qh(&main, "INVALID_JSON", "0", "-1") },
        // 7: same source as 2, written as "+21" / fullwidth "50"
        Q { partition: 0, key: Some(b"TEST-0001"), value: Some(b""), headers: qh(&main, "INVALID_JSON", "+21", "\u{FF15}\u{FF10}") },
        // 8: empty (not null) key
        Q { partition: 0, key: Some(b""), value: Some(b"{\"v\":8}"), headers: qh(&main, "INVALID_JSON", "9", "3") },
    ];
    write(&b, &q, &records).await;

    let s = settings(&b, &main, &q, &group, 3000);
    let expected = |dry_run| Outcome {
        dry_run,
        read: 9,
        replayed: 4,
        duplicates: 2,
        skipped_no_source: 2,
        skipped_foreign_topic: 1,
        expired_before_replay: 0,
        by_reason: BTreeMap::from([
            ("INVALID_JSON".into(), 5),
            ("NOT_AN_OBJECT".into(), 1),
            ("UNKNOWN".into(), 1),
            ("UNSUPPORTED_SCHEMA_VERSION".into(), 2),
        ]),
        by_replays: BTreeMap::from([(0, 8), (2, 1)]),
        from_offsets: BTreeMap::from([(0, 0)]),
        to_offsets: BTreeMap::from([(0, 9)]),
    };

    // Dry run: counts, sends nothing, commits nothing.
    let dry = replay(&s, true).await.unwrap();
    assert_eq!(dry, expected(true));
    assert_eq!(end_total(&b, &main), 0);
    assert_eq!(committed(&b, &group, &q, 1), BTreeMap::from([(0, None)]));

    // Real run, two records per poll so several commits happen.
    let run = replay(&settings(&b, &main, &q, &group, 2), false).await.unwrap();
    assert_eq!(run, expected(false));
    assert_eq!(committed(&b, &group, &q, 1), BTreeMap::from([(0, Some(9))]));

    let mut back = read_all(&b, &main);
    assert_eq!(back.len(), 4);
    let tombstone_at = back.iter().position(|r| r.key.is_none()).expect("null-key record");
    let tombstone = back.remove(tombstone_at);
    assert_eq!(tombstone.value, None, "null value stays null");
    assert_eq!(tombstone.headers, vec![hdr("trace", "t-1"), hdr("oht.q.replays", "1"), hdr("oht.q.replayed-from", &format!("{q}-0@5"))]);
    let by_source: Vec<(i32, Option<&[u8]>, Option<&[u8]>)> =
        back.iter().map(|r| (r.partition, r.key.as_deref(), r.value.as_deref())).collect();
    assert_eq!(
        by_source,
        vec![
            (9, Some(b"TEST-NEW".as_slice()), Some(b"{\"v\":0}".as_slice())),
            (9, Some(b"".as_slice()), Some(b"{\"v\":8}".as_slice())),
            (21, Some(b"TEST-0001".as_slice()), Some(b"".as_slice())),
        ]
    );
    assert_eq!(back[0].headers, vec![hdr("trace", "t-1"), hdr("oht.q.replays", "1"), hdr("oht.q.replayed-from", &format!("{q}-0@0"))]);
    assert_eq!(back[1].headers, vec![hdr("trace", "t-1"), hdr("oht.q.replays", "1"), hdr("oht.q.replayed-from", &format!("{q}-0@8"))]);
    assert_eq!(
        back[2].headers,
        vec![
            ("x-null".to_string(), None),
            hdr("x-empty", ""),
            hdr("trace", "t-1"),
            hdr("oht.q.replays", "3"),
            hdr("oht.q.replayed-from", &format!("{q}-0@2")),
        ]
    );

    // Nothing new: nothing read.
    let again = replay(&s, false).await.unwrap();
    assert_eq!((again.read, again.from_offsets.clone(), again.to_offsets.clone()), (0, BTreeMap::from([(0, 9)]), BTreeMap::from([(0, 9)])));

    // Two new defects; retention removes the first before the next run: counted as lost, the second replayed.
    write(&b, &q, &[
        Q { partition: 0, key: Some(b"TEST-NEW"), value: Some(b"{\"v\":100}"), headers: qh(&main, "UNSUPPORTED_SCHEMA_VERSION", "9", "100") },
        Q { partition: 0, key: Some(b"TEST-NEW"), value: Some(b"{\"v\":101}"), headers: qh(&main, "UNSUPPORTED_SCHEMA_VERSION", "9", "101") },
    ]).await;
    delete_before(&b, &q, 0, 10).await;
    let later = replay(&s, false).await.unwrap();
    assert_eq!((later.read, later.replayed, later.expired_before_replay), (1, 1, 1));
    assert_eq!((later.from_offsets[&0], later.to_offsets[&0]), (10, 11));
    assert_eq!(read_all(&b, &main).iter().filter(|r| r.value.as_deref() == Some(b"{\"v\":101}".as_slice())).count(), 1);
}

/// Several quarantine partitions: an empty one is never polled (and never committed), duplicates are
/// found across partitions, and records quarantined after the start wait for the next run.
#[tokio::test]
async fn several_partitions_and_end_snapshot() {
    let Some(b) = bootstrap() else { return };
    let (main, q, group) = names("parts");
    create_topics(&b, &[(&main, 24), (&q, 3)]).await;
    write(&b, &q, &[
        Q { partition: 0, key: Some(b"TEST-NEW"), value: Some(b"a"), headers: qh(&main, "INVALID_JSON", "9", "1") },
        Q { partition: 0, key: Some(b"TEST-NEW"), value: Some(b"b"), headers: qh(&main, "INVALID_JSON", "9", "2") },
        Q { partition: 2, key: Some(b"TEST-NEW"), value: Some(b"a"), headers: qh(&main, "INVALID_JSON", "9", "1") },
    ]).await;
    let s = settings(&b, &main, &q, &group, 3000);
    let run = replay(&s, false).await.unwrap();
    assert_eq!((run.read, run.replayed, run.duplicates), (3, 2, 1));
    assert_eq!(run.from_offsets, BTreeMap::from([(0, 0), (1, 0), (2, 0)]));
    assert_eq!(run.to_offsets, BTreeMap::from([(0, 2), (1, 0), (2, 1)]));
    assert_eq!(committed(&b, &group, &q, 3), BTreeMap::from([(0, Some(2)), (1, None), (2, Some(1))]));
    assert!(read_all(&b, &main).iter().all(|r| r.partition == 9));

    // The seen set lives for one run only: a copy quarantined later is sent again (the store folds it).
    write(&b, &q, &[Q { partition: 1, key: Some(b"TEST-NEW"), value: Some(b"a"), headers: qh(&main, "INVALID_JSON", "9", "1") }]).await;
    let next = replay(&s, false).await.unwrap();
    assert_eq!((next.read, next.replayed), (1, 1));
    assert_eq!(next.from_offsets, BTreeMap::from([(0, 2), (1, 0), (2, 1)]));
    assert_eq!(committed(&b, &group, &q, 3), BTreeMap::from([(0, Some(2)), (1, Some(1)), (2, Some(1))]));
    assert_eq!(end_total(&b, &main), 3);
}

#[tokio::test]
async fn missing_quarantine_topic_fails_like_java() {
    let Some(b) = bootstrap() else { return };
    let (main, q, group) = names("missing");
    create_topics(&b, &[(&main, 1)]).await;
    let err = replay(&settings(&b, &main, &q, &group, 3000), true).await.unwrap_err();
    assert!(matches!(err, Failure::IllegalState(_)), "{err}");
    assert_eq!(err.describe(), "IllegalStateException");
}

/// The binary: same env names, result line on stdout, exit 0 / 1.
#[tokio::test]
async fn binary_exit_codes_and_result_line() {
    let bin = env!("CARGO_BIN_EXE_oht-replay");
    // Rejected settings never reach Kafka.
    let bad = Command::new(bin)
        .env("OHT_PIPELINE_TOPIC", "same")
        .env("OHT_PIPELINE_QUARANTINE_TOPIC", "same")
        .output()
        .unwrap();
    assert_eq!(bad.status.code(), Some(1));
    assert!(String::from_utf8_lossy(&bad.stderr).contains("quarantine.topic must differ from topic"));

    let Some(b) = bootstrap() else { return };
    let (main, q, group) = names("bin");
    create_topics(&b, &[(&main, 24), (&q, 1)]).await;
    write(&b, &q, &[Q { partition: 0, key: Some(b"TEST-NEW"), value: Some(b"a"), headers: qh(&main, "INVALID_JSON", "9", "1") }]).await;
    let run = |dry: &str, quarantine: &str| {
        Command::new(bin)
            .env("SPRING_KAFKA_BOOTSTRAP_SERVERS", &b)
            .env("OHT_PIPELINE_TOPIC", &main)
            .env("OHT_PIPELINE_QUARANTINE_TOPIC", quarantine)
            .env("OHT_PIPELINE_QUARANTINE_REPLAY_GROUP", &group)
            .env("OHT_PIPELINE_QUARANTINE_REPLAY_DRY_RUN", dry)
            .output()
            .unwrap()
    };
    let dry = run("true", &q);
    assert_eq!(dry.status.code(), Some(0), "{}", String::from_utf8_lossy(&dry.stderr));
    assert_eq!(
        String::from_utf8_lossy(&dry.stdout).trim(),
        "quarantine replay dry-run: Result[dryRun=true, read=1, replayed=1, duplicates=0, skippedNoSource=0, \
         skippedForeignTopic=0, expiredBeforeReplay=0, byReason={INVALID_JSON=1}, byReplays={0=1}, \
         fromOffsets={0=0}, toOffsets={0=1}]"
    );
    let done = run("false", &q);
    assert_eq!(done.status.code(), Some(0));
    assert!(String::from_utf8_lossy(&done.stdout).starts_with("quarantine replay done: Result[dryRun=false, read=1, replayed=1"));
    assert_eq!(end_total(&b, &main), 1);

    let missing = run("false", &format!("{q}.missing"));
    assert_eq!(missing.status.code(), Some(1));
    assert_eq!(String::from_utf8_lossy(&missing.stderr).trim(), "quarantine replay failed: IllegalStateException");
}

/// Watermarks of a freshly created topic: retried while its leaders are still being elected.
fn watermarks(c: &BaseConsumer, topic: &str, partition: i32) -> (i64, i64) {
    let deadline = std::time::Instant::now() + T;
    loop {
        match c.fetch_watermarks(topic, partition, T) {
            Ok(w) => return w,
            Err(e) if std::time::Instant::now() < deadline => {
                eprintln!("watermarks {topic}-{partition}: {e}; retrying");
                std::thread::sleep(Duration::from_millis(200));
            }
            Err(e) => panic!("watermarks {topic}-{partition}: {e}"),
        }
    }
}
