//! SRV-220 live position topic copy, the Rust twin of the Spring `LiveTap` (SRV-215, decision 0028). So that the
//! live position api does not read the whole pipeline topic, ingest writes a second, small copy per request:
//!
//! - position-related lines and DSH-524 status signals (`oht_core::live::is_live_copied` — main state changes · alarms):
//!   the same key and the same bytes as the pipeline topic;
//! - every other line: one **heard summary** per device when the request ends — the envelope of that request's line
//!   with the latest event time (on a tie the later line), with `raw` `""` and `parse_error` `null`. DSH-524: its
//!   `data_json` carries how many of that request's summarized lines there were and how many were ERROR · FATAL
//!   (`{"heard_lines":N,"heard_errors":E}`) so the api can judge a vehicle's recent error ratio without the store.
//!   The api opens it like any envelope and treats it as a line unrelated to position (heard · last receive time).
//!
//! Best effort: a separate producer (its own buffer, so a slow copy topic never blocks the pipeline send), no ACK
//! wait, a full local queue drops the copy instead of waiting (Java `max.block.ms=0`). Failures are only counted
//! (`oht_live_tap_records_total{kind,result}`, a warning at most once a minute); the ingest 200 still depends on the
//! pipeline topic ACKs alone.
//!
//! Like Spring, the copy goes to the same Kafka as the pipeline topic (with a Kafka cluster that is the cluster
//! address, so the api reads every partition of the one copy topic).

use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use oht_core::live::is_live_copied;
use oht_core::spring::{parse_bool, parse_duration};
use oht_core::time::Instant;
use oht_metrics::Counter;
use rdkafka::admin::{AdminClient, AdminOptions, NewTopic, TopicReplication};
use rdkafka::client::{ClientContext, DefaultClientContext};
use rdkafka::config::ClientConfig;
use rdkafka::error::{KafkaError, RDKafkaErrorCode};
use rdkafka::message::DeliveryResult;
use rdkafka::producer::{BaseRecord, Producer, ProducerContext, ThreadedProducer};
use serde::Serialize;

use crate::event::LogEvent;

const WARN_EVERY_SECS: u64 = 60;
/// Same message size limit as the pipeline topic (`oht.pipeline.max-message-bytes`).
const MAX_MESSAGE_BYTES: &str = "4194304";

/// `oht.live.tap.*` (Spring `LiveTapProperties`), switched by `oht.live.enabled`.
#[derive(Clone, Debug, PartialEq)]
pub struct TapConfig {
    pub topic: String,
    /// Always the pipeline Kafka (`SPRING_KAFKA_BOOTSTRAP_SERVERS`), like Spring's copy.
    pub bootstrap: String,
    pub partitions: i32,
    pub retention: Duration,
    pub segment: Duration,
    /// Copy producer batching wait (`linger.ms`). 20 ms: fewer, larger copy batches.
    /// The live screen sends deltas every 200 ms, so 20 ms more on the copy is not visible.
    pub linger: Duration,
    /// Copy producer `compression.type` (the pipeline producer uses zstd).
    pub compression: String,
    /// Copied from the pipeline topic settings (`OHT_PIPELINE_REPLICATION_FACTOR` · `_MIN_INSYNC_REPLICAS`).
    pub replication: i32,
    pub min_insync: String,
}

impl TapConfig {
    /// `Ok(None)` when the copy is off. `Err` carries the property message; start-up fails like Spring's binder.
    pub fn from_env(pipeline_topic: &str, pipeline_bootstrap: &str) -> Result<Option<TapConfig>, String> {
        Self::from_lookup(|k| std::env::var(k).ok(), pipeline_topic, pipeline_bootstrap)
    }

    /// Blank values count as unset (compose passes `KEY:` without a value as an empty string).
    pub fn from_lookup(
        lookup: impl Fn(&str) -> Option<String>,
        pipeline_topic: &str,
        pipeline_bootstrap: &str,
    ) -> Result<Option<TapConfig>, String> {
        let get = |k: &str| lookup(k).map(|v| v.trim().to_string()).filter(|v| !v.is_empty());
        let flag = |k: &str| -> Result<Option<bool>, String> {
            get(k).map(|v| parse_bool(&v).ok_or_else(|| format!("{k}: invalid boolean '{v}'"))).transpose()
        };
        let number = |k: &str, default: i32| -> Result<i32, String> {
            get(k).map_or(Ok(default), |v| v.parse().map_err(|_| format!("{k}: invalid number '{v}'")))
        };
        let duration = |k: &str, default: Duration| -> Result<Duration, String> {
            get(k).map_or(Ok(default), |v| parse_duration(&v).ok_or_else(|| format!("{k}: invalid duration '{v}'")))
        };

        let live = flag("OHT_LIVE_ENABLED")?.unwrap_or(true);
        if !flag("OHT_LIVE_TAP_ENABLED")?.unwrap_or(live) {
            return Ok(None);
        }
        let cfg = TapConfig {
            topic: get("OHT_LIVE_TAP_TOPIC").unwrap_or_else(|| "oht.live.v1".into()),
            bootstrap: pipeline_bootstrap.to_string(),
            partitions: number("OHT_LIVE_TAP_PARTITIONS", 6)?,
            retention: duration("OHT_LIVE_TAP_RETENTION", Duration::from_secs(30 * 60))?,
            segment: duration("OHT_LIVE_TAP_SEGMENT", Duration::from_secs(5 * 60))?,
            linger: duration("OHT_LIVE_TAP_LINGER", Duration::from_millis(20))?,
            compression: get("OHT_LIVE_TAP_COMPRESSION").unwrap_or_else(|| "zstd".into()).to_ascii_lowercase(),
            replication: number("OHT_PIPELINE_REPLICATION_FACTOR", 1)?,
            min_insync: get("OHT_PIPELINE_MIN_INSYNC_REPLICAS").unwrap_or_else(|| "1".into()),
        };
        if !matches!(cfg.compression.as_str(), "none" | "gzip" | "snappy" | "lz4" | "zstd") {
            return Err(format!("oht.live.tap.compression must be none, gzip, snappy, lz4 or zstd: {}", cfg.compression));
        }
        if cfg.partitions < 1 {
            return Err("oht.live.tap.partitions must be >= 1".into());
        }
        if cfg.retention.is_zero() {
            return Err("oht.live.tap.retention must be positive".into());
        }
        if cfg.segment.is_zero() || cfg.segment > cfg.retention {
            return Err("oht.live.tap.segment must be positive and <= retention".into());
        }
        // Java refuses the same topic too: the store would read every copy twice.
        if cfg.topic == pipeline_topic {
            return Err(format!("oht.live.tap.topic must differ from oht.pipeline.topic: {pipeline_topic}"));
        }
        Ok(Some(cfg))
    }
}

/// What a copy record is, the `kind` label of `oht_live_tap_records_total`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Kind {
    Event = 0,
    Heard = 1,
}

/// Where copies go. The Kafka producer in production; a recorder in tests. Must not block or fail the request.
pub trait Sink {
    fn send(&self, kind: Kind, key: &str, payload: &[u8]);
}

/// The copy of one ingest request: call [`Batch::offer`] for every line right after its pipeline send, then
/// [`Batch::finish`] once after all sends (before waiting for the pipeline ACKs).
pub struct Batch<'s, 'a, S: Sink + ?Sized> {
    sink: &'s S,
    /// Per device, the latest line unrelated to position seen so far in this request, and how many such lines
    /// (all · ERROR or FATAL) the request had.
    latest: HashMap<&'a str, Kept<'a>>,
}

impl<'s, 'a, S: Sink + ?Sized> Batch<'s, 'a, S> {
    pub fn new(sink: &'s S) -> Self {
        Batch { sink, latest: HashMap::new() }
    }

    /// `payload` is the pipeline topic value of `event` (position-related lines and DSH-524 status signals are copied as they are).
    pub fn offer(&mut self, event: LogEvent<'a>, payload: &[u8], event_time: Instant) {
        if is_live_copied(Some(&event.event_group), Some(&event.event_name)) {
            self.sink.send(Kind::Event, event.device_id, payload);
            return;
        }
        let error = is_error_level(&event.level) as u32;
        match self.latest.get_mut(event.device_id) {
            Some(kept) => {
                kept.lines += 1;
                kept.errors += error;
                // Keep the earlier-seen line only when it is strictly later (Java: `next.isBefore(kept) ? kept : next`).
                if !before(event_time, kept.at) {
                    kept.at = event_time;
                    kept.event = event;
                }
            }
            None => {
                self.latest.insert(event.device_id, Kept { at: event_time, event, lines: 1, errors: error });
            }
        }
    }

    /// Sends one heard summary per device.
    pub fn finish(self) {
        let mut buf = Vec::with_capacity(512);
        let mut counts = String::with_capacity(48);
        for (device, kept) in &self.latest {
            buf.clear();
            counts.clear();
            use std::fmt::Write as _;
            let _ = write!(counts, r#"{{"heard_lines":{},"heard_errors":{}}}"#, kept.lines, kept.errors);
            serde_json::to_writer(&mut buf, &Summary::of(&kept.event, &counts)).expect("summary serializes");
            self.sink.send(Kind::Heard, device, &buf);
        }
    }
}

struct Kept<'a> {
    at: Instant,
    event: LogEvent<'a>,
    lines: u32,
    errors: u32,
}

/// ERROR · FATAL (case-insensitive), like the store's error count and Java `LiveTap.isErrorLevel`.
pub fn is_error_level(level: &str) -> bool {
    level.eq_ignore_ascii_case("ERROR") || level.eq_ignore_ascii_case("FATAL")
}

fn before(a: Instant, b: Instant) -> bool {
    (a.secs, a.nanos) < (b.secs, b.nanos)
}

/// Heard summary envelope: identity, times and kind as they are; raw `""`, error text `null`, data the request's
/// line counts (Spring `LiveTap.summary`). Same field order as [`LogEvent`].
#[derive(Serialize)]
struct Summary<'e> {
    schema_version: i32,
    device_id: &'e str,
    source: &'e str,
    offset: i64,
    log_family: &'e str,
    log_type: &'e str,
    collected_at: &'e str,
    received_at: &'e str,
    event_time: &'e str,
    event_time_source: &'e str,
    level: &'e str,
    event_group: &'e str,
    event_name: &'e str,
    data_json: Option<&'e str>,
    parse_status: &'e str,
    parse_error: Option<&'e str>,
    raw: &'e str,
}

impl<'e> Summary<'e> {
    fn of(e: &'e LogEvent<'_>, counts: &'e str) -> Summary<'e> {
        Summary {
            schema_version: e.schema_version,
            device_id: e.device_id,
            source: e.source,
            offset: e.offset,
            log_family: &e.log_family,
            log_type: &e.log_type,
            collected_at: &e.collected_at,
            received_at: e.received_at,
            event_time: &e.event_time,
            event_time_source: e.event_time_source,
            level: &e.level,
            event_group: &e.event_group,
            event_name: &e.event_name,
            data_json: Some(counts),
            parse_status: e.parse_status,
            parse_error: None,
            raw: "",
        }
    }
}

/// Counts deliveries by kind; the delivery opaque is `Kind as usize`.
pub struct TapContext {
    topic: String,
    sent: [Counter; 2],
    failed: [Counter; 2],
    /// Epoch seconds of the last warning (0 = never).
    last_warn: AtomicU64,
}

impl TapContext {
    fn new(topic: &str) -> TapContext {
        let records = oht_metrics::counter(
            "oht_live_tap_records",
            "live position topic copy (SRV-215 / SRV-220) by kind and delivery result",
            &["kind", "result"],
        );
        TapContext {
            topic: topic.to_string(),
            sent: [records.with(&["event", "sent"]), records.with(&["heard", "sent"])],
            failed: [records.with(&["event", "failed"]), records.with(&["heard", "failed"])],
            last_warn: AtomicU64::new(0),
        }
    }

    fn failed(&self, kind: usize, err: &KafkaError) {
        self.failed[kind].inc();
        let now = SystemTime::now().duration_since(UNIX_EPOCH).map_or(0, |d| d.as_secs());
        let last = self.last_warn.load(Ordering::Relaxed);
        if (last == 0 || now >= last + WARN_EVERY_SECS)
            && self.last_warn.compare_exchange(last, now, Ordering::Relaxed, Ordering::Relaxed).is_ok()
        {
            oht_metrics::warn!(
                "live tap copy to {} failed ({}); dropping — ingest is not affected",
                self.topic,
                crate::describe(err)
            );
        }
    }
}

impl ClientContext for TapContext {}

impl ProducerContext for TapContext {
    type DeliveryOpaque = usize;

    fn delivery(&self, result: &DeliveryResult<'_>, kind: usize) {
        match result {
            Ok(_) => self.sent[kind].inc(),
            Err((err, _)) => self.failed(kind, err),
        }
    }
}

/// The Kafka sink. Its own background thread polls delivery reports.
pub struct LiveTap {
    producer: ThreadedProducer<TapContext>,
    topic: String,
}

impl LiveTap {
    pub fn new(cfg: &TapConfig) -> LiveTap {
        let producer = ClientConfig::new()
            .set("bootstrap.servers", &cfg.bootstrap)
            .set("client.id", "oht-live-tap")
            // Same delivery guarantees as the pipeline producer (Spring's copy inherits the Boot producer settings).
            .set("acks", "all")
            .set("enable.idempotence", "true")
            .set("compression.type", &cfg.compression)
            .set("partitioner", "murmur2_random")
            .set("linger.ms", cfg.linger.as_millis().to_string())
            .set("request.timeout.ms", "10000")
            .set("message.timeout.ms", "15000")
            .set("message.max.bytes", MAX_MESSAGE_BYTES)
            // A small buffer of its own: when it is full the copy is dropped, never waited for.
            .set("queue.buffering.max.kbytes", "16384")
            .set("queue.buffering.max.messages", "100000")
            .create_with_context(TapContext::new(&cfg.topic))
            .expect("live tap producer config");
        LiveTap { producer, topic: cfg.topic.clone() }
    }

    pub fn begin(&self) -> Batch<'_, '_, LiveTap> {
        Batch::new(self)
    }

    /// Best-effort flush on shutdown.
    pub fn flush(&self, timeout: Duration) {
        let _ = self.producer.flush(timeout);
    }
}

impl Sink for LiveTap {
    fn send(&self, kind: Kind, key: &str, payload: &[u8]) {
        let k = kind as usize;
        let record: BaseRecord<'_, str, [u8], usize> = BaseRecord::with_opaque_to(&self.topic, k).key(key).payload(payload);
        if let Err((err, _)) = self.producer.send(record) {
            self.producer.context().failed(k, &err);
        }
    }
}

/// How often the copy topic is checked again once it exists. Kafka can be reset while this ingest keeps running (its
/// volume is cleared between runs); without a re-check the copies would fail until this ingest restarts, because
/// brokers do not auto-create topics.
const TOPIC_RECHECK: Duration = Duration::from_secs(30);
const TOPIC_RETRY: Duration = Duration::from_secs(5);

/// Keeps the copy topic present (the writer owns it, like Spring's `KafkaAdmin.NewTopics`). An existing topic is left
/// as it is. Runs for the life of the process in the background: creates the topic at start, retries every 5 s
/// while Kafka does not answer, then checks again every 30 s and re-creates it when it has disappeared. Until then
/// copies fail and are counted; ingest goes on.
pub async fn ensure_topic(cfg: TapConfig) {
    let admin: AdminClient<DefaultClientContext> =
        match ClientConfig::new().set("bootstrap.servers", &cfg.bootstrap).create() {
            Ok(a) => a,
            Err(e) => {
                oht_metrics::error!("live tap topic {}: admin client not created: {:?}", cfg.topic, e.rdkafka_error_code());
                return;
            }
        };
    let retention = cfg.retention.as_millis().to_string();
    let segment = cfg.segment.as_millis().to_string();
    let topic = NewTopic::new(&cfg.topic, cfg.partitions, TopicReplication::Fixed(cfg.replication))
        .set("max.message.bytes", MAX_MESSAGE_BYTES)
        .set("min.insync.replicas", &cfg.min_insync)
        .set("retention.ms", &retention)
        .set("segment.ms", &segment)
        .set("retention.bytes", "-1")
        .set("unclean.leader.election.enable", "false");
    let mut failures = 0u32;
    let mut seen = false;
    loop {
        let failure = match admin.create_topics([&topic], &AdminOptions::new()).await {
            Ok(results) => match results.into_iter().next() {
                Some(Ok(name)) => {
                    oht_metrics::info!(
                        "live tap: {} topic {name} on {}",
                        if seen { "re-created (it had disappeared)" } else { "created" },
                        cfg.bootstrap
                    );
                    None
                }
                Some(Err((_, RDKafkaErrorCode::TopicAlreadyExists))) => {
                    if !seen {
                        oht_metrics::info!("live tap: topic {} exists on {}", cfg.topic, cfg.bootstrap);
                    }
                    None
                }
                Some(Err((_, code))) => Some(format!("{code:?}")),
                None => Some("no result".to_string()),
            },
            Err(e) => Some(format!("{:?}", e.rdkafka_error_code())),
        };
        match failure {
            None => {
                seen = true;
                failures = 0;
                tokio::time::sleep(TOPIC_RECHECK).await;
            }
            Some(outcome) => {
                // First failure, then once a minute: an unreachable copy Kafka must not flood the log.
                if failures % 12 == 0 {
                    oht_metrics::warn!("live tap: topic {} not ready on {} ({outcome}); retrying", cfg.topic, cfg.bootstrap);
                }
                failures += 1;
                tokio::time::sleep(TOPIC_RETRY).await;
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::cell::RefCell;

    use super::*;
    use crate::envelope::Envelope;
    use crate::event::build;
    use oht_core::time::parse_offset_date_time;

    #[derive(Default)]
    struct Recorder(RefCell<Vec<(Kind, String, Vec<u8>)>>);

    impl Sink for Recorder {
        fn send(&self, kind: Kind, key: &str, payload: &[u8]) {
            self.0.borrow_mut().push((kind, key.to_string(), payload.to_vec()));
        }
    }

    fn envelope(device: &str, offset: i64, time: &str, grp: Option<&str>, ev: &str) -> Envelope {
        leveled(device, offset, time, grp, ev, "INFO")
    }

    fn leveled(device: &str, offset: i64, time: &str, grp: Option<&str>, ev: &str, lvl: &str) -> Envelope {
        let raw = match grp {
            Some(g) => format!(r#"{{"time":"{time}","lvl":"{lvl}","grp":"{g}","ev":"{ev}","data":{{"at_point":1,"cpu":2}}}}"#),
            None => "{broken".to_string(),
        };
        Envelope {
            device_id: device.into(),
            source: format!("run-x/{device}/SideLogger/SIDEA_20300101_00.jsonl"),
            offset,
            collected_at: parse_offset_date_time("2030-01-01T00:00:00Z").unwrap(),
            raw,
        }
    }

    /// Runs one request through the batch like `publish_all` does.
    fn copy(envelopes: &[Envelope]) -> Vec<(Kind, String, Vec<u8>)> {
        let sink = Recorder::default();
        let mut batch = Batch::new(&sink);
        for e in envelopes {
            let (event, _, at) = build(e, "2030-01-01T00:00:01Z");
            let payload = serde_json::to_vec(&event).unwrap();
            batch.offer(event, &payload, at);
        }
        batch.finish();
        sink.0.into_inner()
    }

    fn value(bytes: &[u8]) -> serde_json::Value {
        serde_json::from_slice(bytes).unwrap()
    }

    #[test]
    fn position_lines_are_copied_at_once_with_the_same_key_and_bytes() {
        let e = envelope("OHT-0001", 7, "2030-01-01T00:00:01Z", Some("COM"), "UNIT_REPORT");
        let sink = Recorder::default();
        let mut batch = Batch::new(&sink);
        let (event, _, at) = build(&e, "2030-01-01T00:00:01Z");
        let payload = serde_json::to_vec(&event).unwrap();
        batch.offer(event, &payload, at);
        assert_eq!(sink.0.borrow().len(), 1, "sent before the request ends");
        batch.finish();
        let sent = sink.0.into_inner();
        assert_eq!(sent, vec![(Kind::Event, "OHT-0001".to_string(), payload)]);
    }

    #[test]
    fn status_signals_are_copied_as_they_are_not_summarized() {
        // DSH-524: main state changes and alarms reach the api line by line (alarm stop · waiting for a command)
        let sent = copy(&[
            envelope("OHT-0001", 1, "2030-01-01T00:00:01Z", Some("SEQ"), "PHASE_SHIFT"),
            envelope("OHT-0001", 2, "2030-01-01T00:00:02Z", Some("ALM"), "ALARM"),
            envelope("OHT-0001", 3, "2030-01-01T00:00:03Z", Some("HTH"), "VITALS"),
        ]);
        let events: Vec<_> = sent.iter().filter(|s| s.0 == Kind::Event).map(|s| value(&s.2)["event_name"].clone()).collect();
        assert_eq!(events, vec![serde_json::json!("PHASE_SHIFT"), serde_json::json!("ALARM")]);
        let heard: Vec<_> = sent.iter().filter(|s| s.0 == Kind::Heard).collect();
        assert_eq!(heard.len(), 1, "only the unrelated line is summarized");
        assert_eq!(value(&heard[0].2)["event_name"], "VITALS");
    }

    #[test]
    fn summary_counts_the_requests_unrelated_lines_and_errors() {
        // DSH-524 error ratio: copied lines (position · status) are counted by the api itself, not here
        let sent = copy(&[
            leveled("OHT-0001", 1, "2030-01-01T00:00:01Z", Some("HTH"), "VITALS", "ERROR"),
            leveled("OHT-0001", 2, "2030-01-01T00:00:02Z", Some("HTH"), "VITALS", "fatal"),
            leveled("OHT-0001", 3, "2030-01-01T00:00:03Z", Some("HTH"), "VITALS", "WARN"),
            leveled("OHT-0001", 4, "2030-01-01T00:00:04Z", Some("COM"), "UNIT_REPORT", "ERROR"),
            leveled("OHT-0002", 5, "2030-01-01T00:00:01Z", Some("HTH"), "VITALS", "DEBUG"),
        ]);
        let heard: HashMap<String, serde_json::Value> =
            sent.iter().filter(|s| s.0 == Kind::Heard).map(|s| (s.1.clone(), value(&s.2))).collect();
        let counts = |d: &str| value(heard[d]["data_json"].as_str().unwrap().as_bytes());
        assert_eq!(counts("OHT-0001"), serde_json::json!({"heard_lines": 3, "heard_errors": 2}));
        assert_eq!(counts("OHT-0002"), serde_json::json!({"heard_lines": 1, "heard_errors": 0}));
        assert!(is_error_level("Error") && !is_error_level("WARN") && !is_error_level(""));
    }

    #[test]
    fn other_lines_become_one_summary_per_device_with_the_latest_event_time() {
        let sent = copy(&[
            envelope("OHT-0001", 1, "2030-01-01T00:00:03Z", Some("HTH"), "VITALS"),
            envelope("OHT-0001", 2, "2030-01-01T00:00:05Z", Some("HTH"), "VITALS"),
            // A late line of another file: earlier event time, not chosen.
            envelope("OHT-0001", 3, "2030-01-01T00:00:04Z", Some("HTH"), "VITALS"),
            // Equal event times: the later line wins.
            envelope("OHT-0002", 10, "2030-01-01T00:00:02Z", Some("HTH"), "VITALS"),
            envelope("OHT-0002", 11, "2030-01-01T00:00:02Z", Some("HTH"), "VITALS"),
            envelope("OHT-0002", 12, "2030-01-01T00:00:02.500Z", Some("MOT"), "REACHED"),
        ]);
        let events: Vec<_> = sent.iter().filter(|s| s.0 == Kind::Event).collect();
        assert_eq!(events.len(), 1, "the position line is not summarized");
        let mut heard: HashMap<String, serde_json::Value> =
            sent.iter().filter(|s| s.0 == Kind::Heard).map(|s| (s.1.clone(), value(&s.2))).collect();
        assert_eq!(heard.len(), 2);
        let one = heard.remove("OHT-0001").unwrap();
        assert_eq!(one["offset"], 2);
        assert_eq!(one["event_time"], "2030-01-01T00:00:05Z");
        assert_eq!(one["event_name"], "VITALS", "the kind stays");
        assert_eq!(heard["OHT-0002"]["offset"], 11);
        // The next request starts empty.
        assert!(copy(&[]).is_empty());
    }

    #[test]
    fn summary_empties_raw_and_error_carries_counts_and_keeps_the_field_order() {
        let e = envelope("OHT-0001", 1, "2030-01-01T00:00:03Z", Some("HTH"), "VITALS");
        let sent = copy(std::slice::from_ref(&e));
        assert_eq!(sent.len(), 1);
        assert_eq!(sent[0].0, Kind::Heard);
        assert_eq!(sent[0].1, "OHT-0001");
        assert_eq!(String::from_utf8(sent[0].2.clone()).unwrap(), concat!(
            r#"{"schema_version":1,"device_id":"OHT-0001","source":"run-x/OHT-0001/SideLogger/SIDEA_20300101_00.jsonl","#,
            r#""offset":1,"log_family":"SideLogger","log_type":"SIDEA","collected_at":"2030-01-01T00:00:00Z","#,
            r#""received_at":"2030-01-01T00:00:01Z","event_time":"2030-01-01T00:00:03Z","event_time_source":"raw","#,
            r#""level":"INFO","event_group":"HTH","event_name":"VITALS","#,
            r#""data_json":"{\"heard_lines\":1,\"heard_errors\":0}","parse_status":"VALID","#,
            r#""parse_error":null,"raw":""}"#));
        // Same keys in the same order as the pipeline value.
        let (event, _, _) = build(&e, "2030-01-01T00:00:01Z");
        let full: Vec<String> = match serde_json::to_value(&event).unwrap() {
            serde_json::Value::Object(m) => m.keys().cloned().collect(),
            _ => unreachable!(),
        };
        let summary: Vec<String> = match value(&sent[0].2) {
            serde_json::Value::Object(m) => m.keys().cloned().collect(),
            _ => unreachable!(),
        };
        assert_eq!(full, summary);
    }

    #[test]
    fn parse_failures_go_to_the_summary() {
        let sent = copy(&[envelope("OHT-0001", 1, "", None, "")]);
        assert_eq!(sent.len(), 1);
        assert_eq!(sent[0].0, Kind::Heard);
        let v = value(&sent[0].2);
        assert_eq!(v["parse_status"], "INVALID");
        assert_eq!(v["event_time_source"], "collected_at");
        assert_eq!(v["parse_error"], serde_json::Value::Null);
        assert_eq!(v["raw"], "");
    }

    fn config(vars: &[(&str, &str)]) -> Result<Option<TapConfig>, String> {
        let map: HashMap<String, String> = vars.iter().map(|(k, v)| (k.to_string(), v.to_string())).collect();
        TapConfig::from_lookup(|k| map.get(k).cloned(), "oht.logs.v1", "kafka:9092")
    }

    #[test]
    fn defaults_follow_spring() {
        let c = config(&[]).unwrap().unwrap();
        assert_eq!(c.topic, "oht.live.v1");
        assert_eq!(c.bootstrap, "kafka:9092", "always the pipeline Kafka");
        assert_eq!((c.partitions, c.retention, c.segment), (6, Duration::from_secs(1800), Duration::from_secs(300)));
        assert_eq!((c.replication, c.min_insync.as_str()), (1, "1"));
        assert_eq!((c.linger, c.compression.as_str()), (Duration::from_millis(20), "zstd"));
        // Blank values (compose `KEY:`) are unset.
        assert_eq!(config(&[("OHT_LIVE_TAP_ENABLED", ""), ("OHT_LIVE_TAP_TOPIC", " ")]).unwrap(), Some(c));
    }

    #[test]
    fn switches() {
        assert_eq!(config(&[("OHT_LIVE_ENABLED", "false")]).unwrap(), None, "the live switch turns the copy off");
        assert_eq!(config(&[("OHT_LIVE_TAP_ENABLED", "false")]).unwrap(), None);
        assert!(config(&[("OHT_LIVE_ENABLED", "false"), ("OHT_LIVE_TAP_ENABLED", "true")]).unwrap().is_some());
        assert!(config(&[("OHT_LIVE_TAP_ENABLED", "maybe")]).is_err());
    }

    #[test]
    fn invalid_settings_stop_the_start() {
        assert!(config(&[("OHT_LIVE_TAP_TOPIC", "oht.logs.v1")]).unwrap_err().contains("must differ"));
        assert!(config(&[("OHT_LIVE_TAP_RETENTION", "5m"), ("OHT_LIVE_TAP_SEGMENT", "30m")]).is_err());
        assert!(config(&[("OHT_LIVE_TAP_SEGMENT", "0s")]).is_err());
        assert!(config(&[("OHT_LIVE_TAP_PARTITIONS", "0")]).is_err());
        assert!(config(&[("OHT_LIVE_TAP_RETENTION", "soon")]).is_err());
        assert!(config(&[("OHT_LIVE_TAP_COMPRESSION", "brotli")]).is_err());
        assert_eq!(config(&[("OHT_LIVE_TAP_COMPRESSION", "LZ4")]).unwrap().unwrap().compression, "lz4");
    }
}
