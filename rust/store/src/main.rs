//! SRV-214 store worker. Same contract as the Spring `store` role (`LogBatchListener` + `LogWriter`):
//!
//! 1. Writers combine whole Kafka fetch batches into one INSERT per table. Each contributing worker commits
//!    only after every record in the combined jobs is stored or quarantined (BUF-303); failures retry the jobs.
//! 2. Each record is decoded (`RecordDecoder`); envelope defects go to the quarantine topic after the INSERT.
//! 3. VALID raw lines are re-encoded by `LogBodyCodec` and rebuilt byte-for-byte before the raw is dropped; a
//!    row that cannot be rebuilt (or an INVALID line) goes to `log_failures` with its raw and reason.
//! 4. Normal rows carry the 13 precomputed columns (migration 004) and no raw text, as RowBinary + LZ4.
//!
//! SRV-216: `/actuator/prometheus` with the Spring names (`oht_pipeline_*`, `oht_store_*`, `oht_queue_*`) and the
//! consumer figures the 04 board reads from the Java Kafka client (`kafka_consumer_*`), measured here directly.

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant as StdInstant};

use axum::extract::State;
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use axum::routing::get;
use axum::{Json, Router};
use clickhouse::Row;
use futures::FutureExt;
use oht_core::codec;
use oht_core::columns::{promoted, Promoted};
use oht_core::record::{decode, Decoded, DefectReason, LogEvent};
use chrono::{DateTime, Utc};
use oht_core::time::Instant;
use oht_metrics::{Counter, CounterFamily, Histogram, Summary};
use rdkafka::admin::{AdminClient, AdminOptions, NewTopic, ResourceSpecifier, TopicReplication};
use rdkafka::client::DefaultClientContext;
use rdkafka::config::ClientConfig;
use rdkafka::error::RDKafkaErrorCode;
use rdkafka::consumer::{BaseConsumer, CommitMode, Consumer, ConsumerContext, Rebalance, StreamConsumer};
use rdkafka::message::{BorrowedMessage, Header, Headers, Message, OwnedHeaders};
use rdkafka::producer::{FutureProducer, FutureRecord};
use rdkafka::{ClientContext, Offset, Timestamp, TopicPartitionList};
use serde::Serialize;
use serde_json::json;
use tokio::sync::{mpsc, oneshot};

#[global_allocator]
static ALLOC: mimalloc::MiMalloc = mimalloc::MiMalloc;

const QUARANTINE_HEADERS: [&str; 8] = [
    "oht.q.reason",
    "oht.q.source.topic",
    "oht.q.source.partition",
    "oht.q.source.offset",
    "oht.q.source.timestamp",
    "oht.q.schema-version",
    "oht.q.quarantined-at",
    "oht.q.worker",
];

struct Config {
    port: u16,
    bootstrap: String,
    topic: String,
    group: String,
    concurrency: usize,
    max_poll_records: usize,
    fetch_min_bytes: String,
    fetch_max_wait_ms: String,
    quarantine_enabled: bool,
    quarantine_topic: String,
    quarantine_replay_group: String,
    quarantine_timeout: Duration,
    ch_url: String,
    ch_user: String,
    ch_password: String,
    ch_database: String,
    table: String,
    failure_table: String,
    insert_timeout: Duration,
    retry_interval: Duration,
    writers: usize,
    insert_rows: usize,
    insert_linger: Duration,
    // SRV-217: librdkafka prefetch per consumer instance (shared queue; the byte cap wins over the message floor).
    fetch_queue_kbytes: u64,
    fetch_queue_messages: u64,
    // SRV-217: fetch response sizes (compressed on the wire; librdkafka inflates them on receipt, see FETCH_EXPANSION).
    fetch_partition_bytes: u64,
    fetch_max_bytes: u64,
    // SRV-217: 0 = only log the estimated peak; > 0 = refuse to start when the estimate exceeds this many MiB.
    mem_budget_mib: u64,
    partitions: i32,
    replication: i32,
    min_insync: String,
}

/// Spring Boot env names, so the same compose environment drives both store workers.
impl Config {
    fn validate(&self) -> Result<(), &'static str> {
        validate_worker_limits(self.concurrency, self.max_poll_records, self.writers, self.insert_rows)?;
        validate_fetch_queue(self.fetch_queue_kbytes, self.fetch_queue_messages)?;
        if self.fetch_partition_bytes == 0 {
            return Err("OHT_STORE_FETCH_PARTITION_BYTES");
        }
        if self.fetch_max_bytes == 0 {
            return Err("OHT_STORE_FETCH_MAX_BYTES");
        }
        Ok(())
    }

    fn from_env() -> Config {
        fn var(name: &str, default: &str) -> String {
            match std::env::var(name) {
                Ok(v) if !v.trim().is_empty() => v.trim().to_string(),
                _ => default.to_string(),
            }
        }
        fn num<T: std::str::FromStr>(name: &str, default: &str) -> T {
            var(name, default).parse().unwrap_or_else(|_| panic!("{name} has an invalid value"))
        }
        // Spring DataSize / Duration spellings: "4194304B", "2000ms".
        let size = |name: &str, default: &str| var(name, default).trim_end_matches('B').to_string();
        let millis = |name: &str, default: &str| var(name, default).trim_end_matches("ms").to_string();
        Config {
            port: num("SERVER_PORT", "8080"),
            bootstrap: var("SPRING_KAFKA_BOOTSTRAP_SERVERS", "localhost:19092"),
            topic: var("OHT_PIPELINE_TOPIC", "oht.logs.v1"),
            group: var("SPRING_KAFKA_CONSUMER_GROUP_ID", "oht-store-v1"),
            concurrency: num("OHT_PIPELINE_CONCURRENCY", "1"),
            max_poll_records: num("SPRING_KAFKA_CONSUMER_MAX_POLL_RECORDS", "500"),
            fetch_min_bytes: size("SPRING_KAFKA_CONSUMER_FETCH_MIN_SIZE", "1"),
            fetch_max_wait_ms: millis("SPRING_KAFKA_CONSUMER_FETCH_MAX_WAIT", "500"),
            quarantine_enabled: var("OHT_PIPELINE_QUARANTINE_ENABLED", "true") == "true",
            quarantine_topic: var("OHT_PIPELINE_QUARANTINE_TOPIC", "oht.logs.quarantine.v1"),
            quarantine_replay_group: var("OHT_PIPELINE_QUARANTINE_REPLAY_GROUP", "oht-quarantine-replay-v1"),
            quarantine_timeout: Duration::from_secs(20),
            ch_url: var("OHT_STORE_CLICKHOUSE_URL", "http://localhost:18123"),
            ch_user: var("OHT_STORE_CLICKHOUSE_USER", "oht"),
            ch_password: var("OHT_STORE_CLICKHOUSE_PASSWORD", "oht_local_dev"),
            ch_database: var("OHT_STORE_CLICKHOUSE_DATABASE", "oht"),
            table: var("OHT_STORE_CLICKHOUSE_TABLE", "logs_v2"),
            failure_table: "log_failures".to_string(),
            insert_timeout: Duration::from_secs(num("OHT_STORE_INSERT_TIMEOUT_SECONDS", "30")),
            // SRV-214 B: merge several workers' poll batches into one INSERT (fewer, larger parts).
            writers: num("OHT_STORE_WRITERS", "4"),
            insert_rows: num("OHT_STORE_INSERT_ROWS", "25000"),
            insert_linger: Duration::from_millis(num("OHT_STORE_INSERT_LINGER_MS", "0")),
            retry_interval: Duration::from_secs(2),
            fetch_queue_kbytes: num("OHT_STORE_FETCH_QUEUE_KBYTES", "16384"),
            fetch_queue_messages: num("OHT_STORE_FETCH_QUEUE_MESSAGES", "10000"),
            // SRV-217: fetch sizes are compressed bytes; librdkafka inflates every partition's response on receipt
            // (zstd batches from ingest expand many times), so large fetches can reach the container limit.
            fetch_partition_bytes: num("OHT_STORE_FETCH_PARTITION_BYTES", "262144"),
            fetch_max_bytes: num("OHT_STORE_FETCH_MAX_BYTES", "8388608"),
            mem_budget_mib: num("OHT_STORE_MEM_BUDGET_MIB", "0"),
            partitions: num("OHT_PIPELINE_PARTITIONS", "24"),
            replication: num("OHT_PIPELINE_REPLICATION_FACTOR", "1"),
            min_insync: var("OHT_PIPELINE_MIN_INSYNC_REPLICAS", "1"),
        }
    }
}

fn validate_worker_limits(consumers: usize, poll_rows: usize, writers: usize, insert_rows: usize) -> Result<(), &'static str> {
    for (value, name) in [
        (consumers, "OHT_PIPELINE_CONCURRENCY"),
        (poll_rows, "SPRING_KAFKA_CONSUMER_MAX_POLL_RECORDS"),
        (writers, "OHT_STORE_WRITERS"),
        (insert_rows, "OHT_STORE_INSERT_ROWS"),
    ] {
        if value == 0 { return Err(name); }
    }
    Ok(())
}

/// SRV-217: prefetch limits must be positive (0 would hand librdkafka its own default or stop fetching).
fn validate_fetch_queue(kbytes: u64, messages: u64) -> Result<(), &'static str> {
    if kbytes == 0 {
        return Err("OHT_STORE_FETCH_QUEUE_KBYTES");
    }
    if messages == 0 {
        return Err("OHT_STORE_FETCH_QUEUE_MESSAGES");
    }
    Ok(())
}

/// SRV-217: decoded `Prepared` rows plus the poll payload still alive while a batch is decoded (an estimate for the
/// start-up budget check, re-measured in docs/impl/SRV-217_Rust_store_메모리_상한/result.md).
const ESTIMATED_BYTES_PER_ROW: u64 = 6 * 1024;
/// SRV-217: how much an inflated partition fetch can outgrow its compressed size. The estimate is kept on the
/// conservative side.
const FETCH_EXPANSION: u64 = 24;

/// SRV-217: rough peak this process holds at once, in MiB. Decoded rows are bounded by consumers × poll because every
/// worker waits for its batch to be stored before polling again; the rest is librdkafka prefetch (per consumer) and
/// in-flight fetch responses (per partition). `None` when the arithmetic overflows (an obviously wrong setting).
fn estimated_peak_mib(consumers: usize, poll_rows: usize, fetch_queue_kbytes: u64, fetch_partition_bytes: u64, partitions: i32) -> Option<u64> {
    let rows = (consumers as u64).checked_mul(poll_rows as u64)?;
    let decoded = rows.checked_mul(ESTIMATED_BYTES_PER_ROW)?;
    let prefetch = (consumers as u64).checked_mul(fetch_queue_kbytes)?.checked_mul(1024)?;
    let fetching = (partitions.max(0) as u64).checked_mul(fetch_partition_bytes)?.checked_mul(FETCH_EXPANSION)?;
    Some(decoded.checked_add(prefetch)?.checked_add(fetching)? / (1024 * 1024))
}

#[cfg(test)]
mod config_tests {
    use super::{estimated_peak_mib, validate_fetch_queue, validate_worker_limits};

    #[test]
    fn accepts_positive_worker_limits() {
        assert_eq!(validate_worker_limits(12, 25_000, 4, 25_000), Ok(()));
    }

    #[test]
    fn rejects_zero_worker_limits_before_startup() {
        assert_eq!(validate_worker_limits(12, 25_000, 0, 25_000), Err("OHT_STORE_WRITERS"));
        assert_eq!(validate_worker_limits(0, 25_000, 4, 25_000), Err("OHT_PIPELINE_CONCURRENCY"));
        assert_eq!(validate_worker_limits(12, 0, 4, 25_000), Err("SPRING_KAFKA_CONSUMER_MAX_POLL_RECORDS"));
        assert_eq!(validate_worker_limits(12, 25_000, 4, 0), Err("OHT_STORE_INSERT_ROWS"));
    }

    #[test]
    fn rejects_zero_fetch_queue_limits() {
        assert_eq!(validate_fetch_queue(16_384, 10_000), Ok(()));
        assert_eq!(validate_fetch_queue(0, 10_000), Err("OHT_STORE_FETCH_QUEUE_KBYTES"));
        assert_eq!(validate_fetch_queue(16_384, 0), Err("OHT_STORE_FETCH_QUEUE_MESSAGES"));
    }

    #[test]
    fn estimates_peak_from_rows_prefetch_and_fetch() {
        // 12 × 3,000 rows × 6 KiB ≈ 211 MiB + prefetch 12 × 16 MiB + fetch 24 × 256 KiB × 24 = 144 MiB → 546 MiB
        assert_eq!(estimated_peak_mib(12, 3_000, 16_384, 262_144, 24), Some(546));
        // Large partition fetches are refused by a budget.
        assert_eq!(estimated_peak_mib(12, 3_000, 65_536, 4_194_304, 24), Some(3_282));
        assert_eq!(estimated_peak_mib(usize::MAX, 2, 1, 1, 24), None);
    }
}

// ---------- rows (explicit columns, RowBinary) ----------

/// logs_v2 normal row. `raw_input` is not sent: `raw_bytes` is given, so no raw text crosses the network.
#[derive(Row, Serialize)]
struct NormalRow<'a> {
    schema_version: u8,
    device_id: &'a str,
    source: &'a str,
    offset: u64,
    log_family: &'a str,
    log_type: &'a str,
    #[serde(with = "clickhouse::serde::chrono::datetime64::micros")]
    collected_at: DateTime<Utc>,
    #[serde(with = "clickhouse::serde::chrono::datetime64::millis")]
    received_at: DateTime<Utc>,
    #[serde(with = "clickhouse::serde::chrono::datetime64::millis")]
    event_time: DateTime<Utc>,
    event_time_source: &'a str,
    level: &'a str,
    event_group: &'a str,
    event_name: &'a str,
    data_input: &'a str,
    parse_status: &'a str,
    parse_error: &'a str,
    /// EPHEMERAL without a default, so the schema check requires it; empty because raw_bytes is sent instead.
    raw_input: &'a str,
    shape: &'a str,
    raw_bytes: u64,
    logger: &'a str,
    r#type: &'a str,
    method: &'a str,
    result: Option<&'a str>,
    is_error: u8,
    err_text: Option<&'a str>,
    reason: Option<&'a str>,
    carrier_id: Option<&'a str>,
    port_id: Option<&'a str>,
    node: Option<i32>,
    alarm_name: Option<&'a str>,
    search_text: &'a str,
}

#[derive(Row, Serialize)]
struct FailureRow<'a> {
    schema_version: u8,
    device_id: &'a str,
    source: &'a str,
    offset: u64,
    log_family: &'a str,
    log_type: &'a str,
    #[serde(with = "clickhouse::serde::chrono::datetime64::micros")]
    collected_at: DateTime<Utc>,
    #[serde(with = "clickhouse::serde::chrono::datetime64::millis")]
    received_at: DateTime<Utc>,
    #[serde(with = "clickhouse::serde::chrono::datetime64::millis")]
    event_time: DateTime<Utc>,
    event_time_source: &'a str,
    level: &'a str,
    event_group: &'a str,
    event_name: &'a str,
    data_json: &'a str,
    parse_status: &'a str,
    parse_error: &'a str,
    raw: &'a str,
    failure_reason: &'a str,
}

/// DateTime64 ticks are truncated by the serde adapter (micros / millis), like Java's RowBinaryOutput.
fn utc(i: Instant) -> DateTime<Utc> {
    DateTime::from_timestamp(i.secs, i.nanos).expect("instant in range")
}

fn s(v: &Option<String>) -> &str {
    v.as_deref().unwrap_or("")
}

struct Prepared {
    event: LogEvent,
    outcome: Result<(String, Promoted), &'static str>,
}

impl Prepared {
    fn new(event: LogEvent) -> Prepared {
        let outcome = codec::encode(&event).map(|enc| {
            let p = promoted(&event, &enc.data);
            (enc.shape, p)
        });
        Prepared { event, outcome }
    }

    fn normal(&self) -> Option<NormalRow<'_>> {
        let (shape, p) = self.outcome.as_ref().ok()?;
        let e = &self.event;
        Some(NormalRow {
            schema_version: e.schema_version as u8,
            device_id: &e.device_id,
            source: &e.source,
            offset: e.offset as u64,
            log_family: s(&e.log_family),
            log_type: s(&e.log_type),
            collected_at: utc(e.collected_at),
            received_at: utc(e.received_at),
            event_time: utc(e.event_time),
            event_time_source: s(&e.event_time_source),
            level: s(&e.level),
            event_group: s(&e.event_group),
            event_name: s(&e.event_name),
            data_input: s(&e.data_json),
            parse_status: s(&e.parse_status),
            parse_error: s(&e.parse_error),
            raw_input: "",
            shape,
            raw_bytes: p.raw_bytes,
            logger: &p.logger,
            r#type: &p.r#type,
            method: &p.method,
            result: p.result.as_deref(),
            is_error: p.is_error,
            err_text: p.err_text.as_deref(),
            reason: p.reason.as_deref(),
            carrier_id: p.carrier_id.as_deref(),
            port_id: p.port_id.as_deref(),
            node: p.node,
            alarm_name: p.alarm_name.as_deref(),
            search_text: &p.search_text,
        })
    }

    fn failure(&self) -> Option<FailureRow<'_>> {
        let reason = *self.outcome.as_ref().err()?;
        let e = &self.event;
        Some(FailureRow {
            schema_version: e.schema_version as u8,
            device_id: &e.device_id,
            source: &e.source,
            offset: e.offset as u64,
            log_family: s(&e.log_family),
            log_type: s(&e.log_type),
            collected_at: utc(e.collected_at),
            received_at: utc(e.received_at),
            event_time: utc(e.event_time),
            event_time_source: s(&e.event_time_source),
            level: s(&e.level),
            event_group: s(&e.event_group),
            event_name: s(&e.event_name),
            data_json: s(&e.data_json),
            parse_status: s(&e.parse_status),
            parse_error: s(&e.parse_error),
            raw: &e.raw,
            failure_reason: reason,
        })
    }
}

struct Defect {
    key: Option<Vec<u8>>,
    value: Option<Vec<u8>>,
    headers: Vec<(String, Option<Vec<u8>>)>,
    partition: i32,
    offset: i64,
    timestamp: i64,
    reason: DefectReason,
    schema_version: Option<i32>,
}

// ---------- metrics (SRV-216) ----------

/// Micrometer names of `LogBatchListener` · `LogWriter` · `StoreWorkerConfig`.
struct Meters {
    records: Counter,
    batches_stored: Counter,
    batches_store_failed: Counter,
    batches_quarantine_failed: Counter,
    quarantined: CounterFamily,
    stage_decode: Summary,
    stage_store: Summary,
    stage_quarantine: Summary,
    // SRV-218: the synchronous offset commit (a Kafka round trip). Inside `batch` for this store, unlike Spring where
    // the container commits after the listener returns; a worker stuck here is "busy" without touching ClickHouse.
    stage_commit: Summary,
    stage_batch: Summary,
    insert_ok: Histogram,
    insert_failed: Histogram,
    // SRV-218: one INSERT attempt split in two — `write` = serialize + send the rows (LZ4 chunks), `end` = wait for
    // the ClickHouse response. Tells "sending is slow (client / network)" from "the server is slow" without query_log.
    insert_phase_write: Histogram,
    insert_phase_end: Histogram,
    // SRV-218: writers inside an INSERT attempt right now (capacity = oht_store_insert_capacity).
    writers_busy: Arc<AtomicUsize>,
    batch_rows: Summary,
    // SRV-219: per INSERT set, the time spent waiting for more jobs after the first one (linger) and why it closed.
    gather_seconds: Summary,
    gather_closed: CounterFamily,
    rebalances: CounterFamily,
}

impl Meters {
    fn new(cfg: &Config) -> Meters {
        let batches = oht_metrics::counter("oht_pipeline_batches", "poll batches by result", &["result"]);
        let stage = oht_metrics::summary("oht_pipeline_stage_seconds", "store worker time per poll batch by stage", &["stage"]);
        let insert = oht_metrics::histogram("oht_store_insert_seconds", "INSERT attempt duration including early rejection",
                                            &["result"], &oht_metrics::SECONDS_TO_60);
        // Registered at 0: the clickhouse crate gives no written_rows summary, so there is no check (plan §2).
        let anomaly = oht_metrics::counter("oht_store_insert_written_rows_anomaly",
                                           "INSERT responses whose written_rows was missing or differed (not checked by the Rust store)", &["check"]);
        anomaly.with(&["mismatch"]);
        anomaly.with(&["missing"]);
        let workers = cfg.concurrency as f64;
        oht_metrics::gauge("oht_pipeline_workers", "configured store worker threads (this process)", &[]).with_fn(&[], move || workers);
        let poll = cfg.max_poll_records as f64;
        oht_metrics::gauge("oht_pipeline_max_poll_records", "configured max records per poll batch", &[]).with_fn(&[], move || poll);
        let capacity = cfg.writers as f64;
        oht_metrics::gauge("oht_store_insert_capacity", "writers", &[]).with_fn(&[], move || capacity);
        let phase = oht_metrics::histogram("oht_store_insert_phase_seconds",
                                           "successful INSERT attempt split: write = serialize + send rows, end = wait for the ClickHouse response",
                                           &["phase"], &oht_metrics::SECONDS_TO_60);
        let writers_busy = Arc::new(AtomicUsize::new(0));
        let busy_gauge = Arc::clone(&writers_busy);
        oht_metrics::gauge("oht_store_writers_busy", "writers currently inside an INSERT attempt", &[])
            .with_fn(&[], move || busy_gauge.load(Ordering::Relaxed) as f64);
        oht_metrics::gauge("oht_store_insert_rowbinary", "1 when INSERTs are RowBinary", &[]).with_fn(&[], || 1.0);
        let gather_closed = oht_metrics::counter("oht_store_gather_closed", "INSERT sets by why gathering stopped", &["reason"]);
        for reason in [GatherClose::Rows, GatherClose::Linger, GatherClose::Drained, GatherClose::Closed] {
            gather_closed.with(&[reason.label()]);
        }
        Meters {
            records: oht_metrics::counter("oht_pipeline_records", "records stored (VALID decoded events)", &[]).with(&[]),
            batches_stored: batches.with(&["stored"]),
            batches_store_failed: batches.with(&["store_failed"]),
            batches_quarantine_failed: batches.with(&["quarantine_failed"]),
            quarantined: oht_metrics::counter("oht_pipeline_quarantined", "records sent to the quarantine topic by reason", &["reason"]),
            stage_decode: stage.with(&["decode"]),
            stage_store: stage.with(&["store"]),
            stage_quarantine: stage.with(&["quarantine"]),
            stage_commit: stage.with(&["commit"]),
            stage_batch: stage.with(&["batch"]),
            insert_ok: insert.with(&["ok"]),
            insert_failed: insert.with(&["failed"]),
            insert_phase_write: phase.with(&["write"]),
            insert_phase_end: phase.with(&["end"]),
            writers_busy,
            batch_rows: oht_metrics::summary("oht_store_batch_rows", "rows per INSERT attempt", &[]).with(&[]),
            gather_seconds: oht_metrics::summary("oht_store_gather_seconds",
                                                 "per INSERT set: time from the first queued job to the close (OHT_STORE_INSERT_LINGER_MS)", &[]).with(&[]),
            gather_closed,
            rebalances: oht_metrics::counter("kafka_consumer_coordinator_rebalance", "successful rebalances (assignments) per consumer", &["client_id"]),
        }
    }
}

/// Per-consumer figures the 04 board reads from the Java Kafka client; `monitor` turns the cumulative values into
/// the windowed gauges every 5 s (`kafka_consumer_poll_idle_ratio_avg` · `kafka_consumer_coordinator_commit_latency_*`).
#[derive(Default)]
struct WorkerStats {
    idle_ns: AtomicU64,
    busy_ns: AtomicU64,
    commit_ns: AtomicU64,
    commits: AtomicU64,
    commit_max_ns: AtomicU64,
    assigned: AtomicUsize,
}

struct WorkerGauges {
    idle_ratio: oht_metrics::Gauge,
    commit_avg_ms: oht_metrics::Gauge,
    commit_max_ms: oht_metrics::Gauge,
    last: Mutex<(u64, u64, u64, u64)>,
}

fn client_id(worker: usize) -> String {
    format!("oht-store-worker-{worker}")
}

fn worker_gauges(worker: usize, stats: &Arc<WorkerStats>) -> WorkerGauges {
    let id = client_id(worker);
    let s = stats.clone();
    oht_metrics::gauge("kafka_consumer_coordinator_assigned_partitions", "partitions assigned to this consumer", &["client_id"])
        .with_fn(&[&id], move || s.assigned.load(Ordering::Relaxed) as f64);
    let g = WorkerGauges {
        idle_ratio: oht_metrics::gauge("kafka_consumer_poll_idle_ratio_avg",
                                       "fraction of time waiting in poll (1 - busy), averaged over the last monitor interval", &["client_id"]).with(&[&id]),
        commit_avg_ms: oht_metrics::gauge("kafka_consumer_coordinator_commit_latency_avg", "average commit time in ms over the last monitor interval", &["client_id"]).with(&[&id]),
        commit_max_ms: oht_metrics::gauge("kafka_consumer_coordinator_commit_latency_max", "max commit time in ms over the last monitor interval", &["client_id"]).with(&[&id]),
        last: Mutex::new((0, 0, 0, 0)),
    };
    g.idle_ratio.set(1.0);
    g.commit_avg_ms.set(f64::NAN);
    g.commit_max_ms.set(f64::NAN);
    g
}

fn update_worker_gauges(stats: &WorkerStats, g: &WorkerGauges) {
    let idle = stats.idle_ns.load(Ordering::Relaxed);
    let busy = stats.busy_ns.load(Ordering::Relaxed);
    let commit_ns = stats.commit_ns.load(Ordering::Relaxed);
    let commits = stats.commits.load(Ordering::Relaxed);
    let max_ns = stats.commit_max_ns.swap(0, Ordering::Relaxed);
    let mut last = g.last.lock().unwrap();
    let (d_idle, d_busy) = (idle - last.0, busy - last.1);
    if d_idle + d_busy > 0 {
        g.idle_ratio.set(d_idle as f64 / (d_idle + d_busy) as f64);
    }
    let (d_commit_ns, d_commits) = (commit_ns - last.2, commits - last.3);
    if d_commits > 0 {
        g.commit_avg_ms.set(d_commit_ns as f64 / d_commits as f64 / 1e6);
        g.commit_max_ms.set(max_ns as f64 / 1e6);
    } else {
        g.commit_avg_ms.set(f64::NAN);
        g.commit_max_ms.set(f64::NAN);
    }
    *last = (idle, busy, commit_ns, commits);
}

/// Counts assignments (`kafka_consumer_coordinator_rebalance_total`) and keeps the partition count current.
struct WorkerContext {
    rebalances: Counter,
    stats: Arc<WorkerStats>,
}

impl ClientContext for WorkerContext {}

impl ConsumerContext for WorkerContext {
    fn post_rebalance<'a>(&self, _consumer: &BaseConsumer<Self>, rebalance: &Rebalance<'a>) {
        if let Rebalance::Assign(tpl) = rebalance {
            self.rebalances.inc();
            self.stats.assigned.fetch_add(tpl.count(), Ordering::Relaxed);
        }
        if let Rebalance::Revoke(tpl) = rebalance {
            let n = tpl.count();
            let _ = self.stats.assigned.fetch_update(Ordering::Relaxed, Ordering::Relaxed, |v| Some(v.saturating_sub(n)));
        }
    }
}

/// The Java `QueueSnapshot` figures the `oht_queue_*` gauges read (NaN until the first successful sample).
#[derive(Clone, Default)]
struct QueueSample {
    lag: i64,
    lag_max: i64,
    oldest_unprocessed: Option<f64>,
    consumers: usize,
    under_min_isr: usize,
    under_replicated: usize,
    offline: usize,
    /// None when quarantine is off or its topic could not be read.
    quarantine_unresolved: Option<i64>,
}

// ---------- shared state for health ----------

#[derive(Default)]
struct Status {
    assignments: Mutex<BTreeMap<usize, Vec<i32>>>,
    failing: AtomicUsize,
    stopped: AtomicBool,
    queue: Mutex<serde_json::Value>,
    queue_sample: Mutex<Option<QueueSample>>,
    retention_lost: AtomicU64,
    shutting_down: AtomicBool,
    wake: tokio::sync::Notify,
}

struct App {
    cfg: Config,
    ch: clickhouse::Client,
    quarantine: FutureProducer,
    status: Status,
    meters: Meters,
}

#[tokio::main]
async fn main() {
    let cfg = Config::from_env();
    if let Err(name) = cfg.validate() {
        eprintln!("{name} must be greater than zero");
        std::process::exit(2);
    }
    // SRV-217: a setting mistake (huge poll × consumers, or a budget below the estimate) stops the process here
    // instead of letting the container run into its memory limit.
    let Some(estimated_peak_mib) = estimated_peak_mib(cfg.concurrency, cfg.max_poll_records, cfg.fetch_queue_kbytes, cfg.fetch_partition_bytes, cfg.partitions) else {
        eprintln!("OHT_PIPELINE_CONCURRENCY x SPRING_KAFKA_CONSUMER_MAX_POLL_RECORDS / OHT_STORE_FETCH_* overflows");
        std::process::exit(2);
    };
    if cfg.mem_budget_mib > 0 && estimated_peak_mib > cfg.mem_budget_mib {
        eprintln!("estimated peak {estimated_peak_mib} MiB exceeds OHT_STORE_MEM_BUDGET_MIB {} (consumers x poll x 6 KiB + prefetch + partitions x fetch x 24)", cfg.mem_budget_mib);
        std::process::exit(2);
    }
    oht_metrics::http::init();
    oht_metrics::process::init();
    oht_metrics::log::init();
    if std::env::args().any(|a| a == "--check-insert") {
        check_insert(&cfg).await;
        return;
    }
    let ch = clickhouse::Client::default()
        .with_url(&cfg.ch_url)
        .with_user(&cfg.ch_user)
        .with_password(&cfg.ch_password)
        .with_database(&cfg.ch_database)
        .with_compression(clickhouse::Compression::Lz4)
        // Explicit success semantics, like Java LogWriter.insertSettings().
        .with_setting("async_insert", "0")
        .with_setting("input_format_allow_errors_num", "0")
        .with_setting("input_format_allow_errors_ratio", "0")
        .with_setting("input_format_skip_unknown_fields", "0")
        .with_setting("optimize_on_insert", "0")
        .with_setting("max_dynamic_subcolumns_in_json_type_parsing", "64");
    let quarantine: FutureProducer = ClientConfig::new()
        .set("bootstrap.servers", &cfg.bootstrap)
        .set("acks", "all")
        .set("enable.idempotence", "true")
        .set("compression.type", "zstd")
        .set("message.timeout.ms", "15000")
        .set("message.max.bytes", "4194304")
        .create()
        .expect("quarantine producer");
    ensure_topics(&cfg).await;
    let meters = Meters::new(&cfg);
    let app = Arc::new(App { cfg, ch, quarantine, status: Status::default(), meters });
    register_queue_gauges(&app);

    let mut workers = Vec::new();
    let mut worker_stats = Vec::new();
    let (jobs_tx, jobs_rx) = mpsc::channel::<Job>(app.cfg.concurrency.max(1));
    for worker in 0..app.cfg.concurrency {
        let stats = Arc::new(WorkerStats::default());
        let consumer = new_consumer(&app, worker, &stats);
        // bench/store/single_node_stack.py greps these stdout lines to confirm every consumer's fetch settings.
        println!(
            "worker {worker}: fetch.min.bytes = {} fetch.max.wait.ms = {} max.poll.records = {} queued.max.messages.kbytes = {} queued.min.messages = {} max.partition.fetch.bytes = {} fetch.max.bytes = {}",
            app.cfg.fetch_min_bytes, app.cfg.fetch_max_wait_ms, app.cfg.max_poll_records, app.cfg.fetch_queue_kbytes, app.cfg.fetch_queue_messages, app.cfg.fetch_partition_bytes, app.cfg.fetch_max_bytes
        );
        worker_stats.push((stats.clone(), worker_gauges(worker, &stats)));
        workers.push(tokio::spawn(run_worker(app.clone(), worker, consumer, stats, jobs_tx.clone())));
    }
    drop(jobs_tx);
    let queue = Arc::new(tokio::sync::Mutex::new(jobs_rx));
    for writer in 0..app.cfg.writers {
        tokio::spawn(run_writer(app.clone(), writer, queue.clone()));
    }
    // SRV-218: a writer can only gather what the consumers hold, so the real INSERT ceiling is consumers × poll rows.
    oht_metrics::info!("oht-store writers={} insert_rows={} insert_linger_ms={} in_flight_rows_max={} (consumers x poll)",
                       app.cfg.writers, app.cfg.insert_rows, app.cfg.insert_linger.as_millis(),
                       app.cfg.concurrency.saturating_mul(app.cfg.max_poll_records));
    // SRV-217: the same estimate the start-up check used, for the run record (plan §3-3).
    oht_metrics::info!("oht-store estimated peak {estimated_peak_mib} MiB = {} consumers x {} rows x 6 KiB + prefetch {} KiB each + {} partitions x {} B fetch x 24 inflation (budget {} MiB, 0 = log only)",
                       app.cfg.concurrency, app.cfg.max_poll_records, app.cfg.fetch_queue_kbytes, app.cfg.partitions, app.cfg.fetch_partition_bytes, app.cfg.mem_budget_mib);
    tokio::spawn(monitor(app.clone(), worker_stats));

    let router = Router::new()
        .route("/actuator/health/liveness", get(|| async { Json(json!({"status": "UP"})) }))
        .route("/actuator/health/readiness", get(readiness))
        .route("/actuator/health", get(health))
        .route("/actuator/prometheus", get(oht_metrics::http::prometheus))
        .layer(axum::middleware::from_fn(oht_metrics::http::track))
        .with_state(app.clone());
    let listener = tokio::net::TcpListener::bind(("0.0.0.0", app.cfg.port)).await.expect("bind");
    oht_metrics::info!("oht-store topic={} group={} workers={}", app.cfg.topic, app.cfg.group, app.cfg.concurrency);
    let stopping = app.clone();
    axum::serve(listener, router)
        .with_graceful_shutdown(async move {
            shutdown_signal().await;
            stopping.status.shutting_down.store(true, Ordering::Release);
            stopping.status.wake.notify_waiters();
        })
        .await
        .expect("server");
    // A batch in progress finishes (stored + committed) or is left uncommitted for redelivery.
    let _ = tokio::time::timeout(Duration::from_secs(25), futures::future::join_all(workers)).await;
    oht_metrics::info!("oht-store stopped");
}

/// SIGTERM (docker stop) or Ctrl-C. PID 1 ignores SIGTERM unless it is handled, so docker would wait and kill.
async fn shutdown_signal() {
    let ctrl_c = async {
        let _ = tokio::signal::ctrl_c().await;
    };
    #[cfg(unix)]
    let term = async {
        if let Ok(mut s) = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()) {
            s.recv().await;
        }
    };
    #[cfg(not(unix))]
    let term = std::future::pending::<()>();
    tokio::select! { _ = ctrl_c => {}, _ = term => {} }
}

/// Like the Spring store role (PipelineConfig / StoreWorkerConfig): create both topics when missing.
/// Existing topics are left as they are (Spring also realigns their configs; here that stays manual).
async fn ensure_topics(cfg: &Config) {
    let admin: AdminClient<DefaultClientContext> =
        ClientConfig::new().set("bootstrap.servers", &cfg.bootstrap).create().expect("admin client");
    let logs_max = "4194304".to_string();
    let quarantine_max = (4_194_304 + 64 * 1024).to_string();
    // BUF-313 · decision 0040: 1 day (was 7). Same as Spring oht.pipeline.retention. Quarantine stays 30 days (>= logs).
    let one_day = (24u64 * 3600 * 1000).to_string();
    let thirty_days = (30u64 * 24 * 3600 * 1000).to_string();
    let logs = NewTopic::new(&cfg.topic, cfg.partitions, TopicReplication::Fixed(cfg.replication))
        .set("max.message.bytes", &logs_max)
        .set("min.insync.replicas", &cfg.min_insync)
        .set("retention.ms", &one_day)
        .set("retention.bytes", "-1")
        .set("unclean.leader.election.enable", "false");
    let mut topics = vec![logs];
    if cfg.quarantine_enabled {
        topics.push(NewTopic::new(&cfg.quarantine_topic, 1, TopicReplication::Fixed(cfg.replication))
            .set("max.message.bytes", &quarantine_max)
            .set("min.insync.replicas", &cfg.min_insync)
            .set("retention.ms", &thirty_days)
            .set("retention.bytes", "-1")
            .set("unclean.leader.election.enable", "false"));
    }
    loop {
        match admin.create_topics(&topics, &AdminOptions::new()).await {
            Ok(results) => {
                let mut ok = true;
                for r in results {
                    match r {
                        Ok(name) => oht_metrics::info!("created topic {name}"),
                        Err((_, RDKafkaErrorCode::TopicAlreadyExists)) => {}
                        Err((name, code)) => {
                            oht_metrics::error!("topic {name} not created: {code:?}");
                            ok = false;
                        }
                    }
                }
                if ok {
                    return;
                }
            }
            Err(e) => oht_metrics::error!("topic creation failed: {:?}", e.rdkafka_error_code()),
        }
        tokio::time::sleep(Duration::from_secs(2)).await;
    }
}

/// `--check-insert`: insert one synthetic normal row and one failure row with schema validation on, then exit.
async fn check_insert(cfg: &Config) {
    let t = oht_core::time::parse_instant("2030-01-01T00:00:00.007Z").unwrap();
    let raw = r#"{"time":"2030-01-01T00:00:00.007Z","lvl":"INFO","grp":"DEV","ev":"NOTES","data":{"mth":"m","node":3}}"#;
    let event = LogEvent {
        schema_version: 1,
        device_id: "SRV213-CHECK".into(),
        source: "check/SRV213-CHECK/SideLogger/SIDEA_20300101_00.jsonl".into(),
        offset: 0,
        log_family: Some("SideLogger".into()),
        log_type: Some("SIDEA".into()),
        collected_at: t,
        received_at: t,
        event_time: t,
        event_time_source: Some("raw".into()),
        level: Some("INFO".into()),
        event_group: Some("DEV".into()),
        event_name: Some("NOTES".into()),
        data_json: Some(r#"{"mth":"m","node":3}"#.into()),
        parse_status: Some("VALID".into()),
        parse_error: Some(String::new()),
        raw: raw.into(),
    };
    let ok = Prepared::new(event.clone());
    let bad = Prepared::new(LogEvent { offset: 1, parse_status: Some("INVALID".into()), ..event });
    let app = App {
        ch: clickhouse::Client::default().with_url(&cfg.ch_url).with_user(&cfg.ch_user)
            .with_password(&cfg.ch_password).with_database(&cfg.ch_database),
        quarantine: ClientConfig::new().set("bootstrap.servers", "127.0.0.1:1").create().expect("producer"),
        status: Status::default(),
        meters: Meters::new(cfg),
        cfg: Config::from_env(),
    };
    let normal = [ok.normal().expect("normal row")];
    let failure = [bad.failure().expect("failure row")];
    let a = insert::<NormalRow<'static>>(&app, &app.cfg.table, &normal, None).await;
    let b = insert::<FailureRow<'static>>(&app, &app.cfg.failure_table, &failure, None).await;
    println!("normal insert: {a:?}
failure insert: {b:?}");
}

fn kafka_consumer_config(cfg: &Config) -> ClientConfig {
    let mut c = ClientConfig::new();
    c.set("bootstrap.servers", &cfg.bootstrap)
        .set("group.id", &cfg.group)
        .set("enable.auto.commit", "false")
        .set("auto.offset.reset", "earliest")
        .set("fetch.min.bytes", &cfg.fetch_min_bytes)
        .set("fetch.wait.max.ms", &cfg.fetch_max_wait_ms)
        .set("max.partition.fetch.bytes", cfg.fetch_partition_bytes.to_string())
        .set("fetch.max.bytes", cfg.fetch_max_bytes.to_string())
        // SRV-217: cap what librdkafka holds per consumer instance. The partition fetch size decides the peak because every
        // fetched zstd batch is inflated on receipt; the prefetch queue cap matters much less. Both stay configurable.
        .set("queued.max.messages.kbytes", cfg.fetch_queue_kbytes.to_string())
        .set("queued.min.messages", cfg.fetch_queue_messages.to_string())
        .set("partition.assignment.strategy", "cooperative-sticky");
    c
}

fn new_consumer(app: &App, worker: usize, stats: &Arc<WorkerStats>) -> StreamConsumer<WorkerContext> {
    let ctx = WorkerContext { rebalances: app.meters.rebalances.with(&[&client_id(worker)]), stats: stats.clone() };
    let consumer: StreamConsumer<WorkerContext> =
        kafka_consumer_config(&app.cfg).set("client.id", client_id(worker)).create_with_context(ctx).expect("consumer");
    consumer.subscribe(&[&app.cfg.topic]).expect("subscribe");
    consumer
}

/// One poll batch: wait for the first record, then take what is already fetched, up to max.poll.records.
async fn next_batch(consumer: &StreamConsumer<WorkerContext>, max: usize) -> Vec<BorrowedMessage<'_>> {
    let mut batch = Vec::new();
    loop {
        match tokio::time::timeout(Duration::from_secs(1), consumer.recv()).await {
            Ok(Ok(m)) => {
                batch.push(m);
                break;
            }
            Ok(Err(e)) => oht_metrics::warn!("consumer error: {e}"),
            Err(_) => return batch,
        }
    }
    while batch.len() < max {
        match consumer.recv().now_or_never() {
            Some(Ok(m)) => batch.push(m),
            Some(Err(e)) => {
                oht_metrics::warn!("consumer error: {e}");
                break;
            }
            None => break,
        }
    }
    batch
}

/// One poll batch of one worker, prepared and waiting to be stored.
struct Job {
    events: Vec<Prepared>,
    defects: Vec<Defect>,
    /// Kafka position of the batch, for the INSERT dedup token (STO-402).
    ranges: Vec<OffsetRange>,
    done: oneshot::Sender<()>,
}

/// First/last offset and record count of one topic-partition inside a poll batch.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
struct OffsetRange {
    topic: String,
    partition: i32,
    first: i64,
    last: i64,
    count: u64,
}

/// STO-402: `insert_deduplication_token` base for one store attempt. Built from the Kafka positions of all gathered
/// jobs (sorted, so job order does not matter) and reduced with SHA-256. A retry stores the same jobs, so it sends the
/// same token and ClickHouse drops blocks it already has (`non_replicated_deduplication_window`, migration 007).
/// After a restart or rebalance the batch edges differ and so does the token; merges and FINAL fold those duplicates.
/// Never build it from row content: a re-parse of the same lines has the same identity but must not be dropped.
fn dedup_token<'a>(ranges: impl Iterator<Item = &'a OffsetRange>) -> String {
    use sha2::{Digest, Sha256};
    use std::fmt::Write as _;
    let mut sorted: Vec<&OffsetRange> = ranges.collect();
    sorted.sort();
    let mut key = String::from("v1");
    for r in sorted {
        let _ = write!(key, "|{}\u{0}{}:{}-{}:{}", r.topic, r.partition, r.first, r.last, r.count);
    }
    let digest = Sha256::digest(key.as_bytes());
    let mut token = String::from("oht-store-");
    for b in digest {
        let _ = write!(token, "{b:02x}");
    }
    token
}

/// Which phase of a combined store attempt failed (`oht_pipeline_batches_total{result}`).
enum StoreFailure {
    Insert(String),
    Quarantine(String),
}

/// SRV-219: why one INSERT set stopped gathering (`oht_store_gather_closed_total{reason}`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum GatherClose {
    /// Reached `insert_rows`.
    Rows,
    /// `insert_linger` ran out before `insert_rows`.
    Linger,
    /// linger 0: nothing more was queued at that moment.
    Drained,
    /// The workers are gone (shutting down); the set is stored as it is.
    Closed,
}

impl GatherClose {
    fn label(self) -> &'static str {
        match self {
            GatherClose::Rows => "rows",
            GatherClose::Linger => "linger",
            GatherClose::Drained => "drained",
            GatherClose::Closed => "closed",
        }
    }
}

/// One INSERT set taken from the job queue.
struct Gathered<T> {
    jobs: Vec<T>,
    rows: usize,
    closed: GatherClose,
    /// From the first job to the close: how long this set waited for more jobs (0 when linger is 0).
    lingered: Duration,
}

/// Waits for the first job, then takes more until `max_rows` is reached or `linger` runs out (linger 0: only what is
/// already queued). `None` when the queue closed before a first job. One writer gathers at a time (the queue lock);
/// the other writers keep inserting their own sets meanwhile, so gathering one by one costs no INSERT concurrency.
async fn gather<T>(rx: &mut mpsc::Receiver<T>, rows_of: impl Fn(&T) -> usize, max_rows: usize, linger: Duration) -> Option<Gathered<T>> {
    let first = rx.recv().await?;
    let started = tokio::time::Instant::now();
    let deadline = started + linger;
    let mut rows = rows_of(&first);
    let mut jobs = vec![first];
    let closed = loop {
        if rows >= max_rows {
            break GatherClose::Rows;
        }
        let next = if linger.is_zero() {
            match rx.try_recv() {
                Ok(job) => job,
                Err(mpsc::error::TryRecvError::Empty) => break GatherClose::Drained,
                Err(mpsc::error::TryRecvError::Disconnected) => break GatherClose::Closed,
            }
        } else {
            match tokio::time::timeout_at(deadline, rx.recv()).await {
                Ok(Some(job)) => job,
                Ok(None) => break GatherClose::Closed,
                Err(_) => break GatherClose::Linger,
            }
        };
        rows += rows_of(&next);
        jobs.push(next);
    };
    Some(Gathered { jobs, rows, closed, lingered: started.elapsed() })
}

#[cfg(test)]
mod gather_tests {
    use super::{gather, GatherClose};
    use std::time::Duration;
    use tokio::sync::mpsc;

    // A job here is just its row count.
    fn rows(n: &usize) -> usize {
        *n
    }

    #[tokio::test(start_paused = true)]
    async fn linger_zero_takes_only_what_is_queued() {
        let (tx, mut rx) = mpsc::channel(8);
        for n in [100, 200, 300] {
            tx.send(n).await.unwrap();
        }
        let set = gather(&mut rx, rows, 25_000, Duration::ZERO).await.unwrap();
        assert_eq!((set.jobs, set.rows, set.closed, set.lingered), (vec![100, 200, 300], 600, GatherClose::Drained, Duration::ZERO));
    }

    #[tokio::test(start_paused = true)]
    async fn closes_at_max_rows_without_waiting_for_linger() {
        let (tx, mut rx) = mpsc::channel(8);
        for n in [6_000, 6_000, 6_000, 6_000] {
            tx.send(n).await.unwrap();
        }
        let set = gather(&mut rx, rows, 10_000, Duration::from_millis(200)).await.unwrap();
        assert_eq!((set.rows, set.closed, set.lingered), (12_000, GatherClose::Rows, Duration::ZERO));
        // The rest stays queued for the next set.
        assert_eq!(rx.try_recv().unwrap(), 6_000);
    }

    #[tokio::test(start_paused = true)]
    async fn linger_collects_jobs_that_arrive_in_time_then_closes_at_the_deadline() {
        let (tx, mut rx) = mpsc::channel(8);
        tokio::spawn(async move {
            tx.send(1_000).await.unwrap();
            tokio::time::sleep(Duration::from_millis(60)).await;
            tx.send(2_000).await.unwrap();
            tokio::time::sleep(Duration::from_millis(60)).await; // 120 ms after the first: past a 100 ms linger
            tx.send(4_000).await.unwrap();
            tokio::time::sleep(Duration::from_secs(1)).await;
        });
        let set = gather(&mut rx, rows, 25_000, Duration::from_millis(100)).await.unwrap();
        assert_eq!((set.jobs, set.closed, set.lingered), (vec![1_000, 2_000], GatherClose::Linger, Duration::from_millis(100)));
        let next = gather(&mut rx, rows, 25_000, Duration::from_millis(100)).await.unwrap();
        assert_eq!((next.jobs, next.closed), (vec![4_000], GatherClose::Linger));
    }

    #[tokio::test(start_paused = true)]
    async fn linger_starts_at_the_first_job_not_at_the_call() {
        let (tx, mut rx) = mpsc::channel(8);
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_secs(5)).await; // an idle queue is not lingering
            tx.send(500).await.unwrap();
            tokio::time::sleep(Duration::from_secs(1)).await;
        });
        let set = gather(&mut rx, rows, 25_000, Duration::from_millis(100)).await.unwrap();
        assert_eq!((set.rows, set.closed, set.lingered), (500, GatherClose::Linger, Duration::from_millis(100)));
    }

    #[tokio::test(start_paused = true)]
    async fn closed_queue_stores_what_it_has_and_then_ends() {
        let (tx, mut rx) = mpsc::channel(8);
        tx.send(700).await.unwrap();
        drop(tx);
        let set = gather(&mut rx, rows, 25_000, Duration::from_millis(100)).await.unwrap();
        assert_eq!((set.rows, set.closed, set.lingered), (700, GatherClose::Closed, Duration::ZERO));
        assert!(gather(&mut rx, rows, 25_000, Duration::from_millis(100)).await.is_none());
        let (tx, mut rx) = mpsc::channel(8);
        tx.send(700).await.unwrap();
        drop(tx);
        assert_eq!(gather(&mut rx, rows, 25_000, Duration::ZERO).await.unwrap().closed, GatherClose::Closed);
    }
}

/// Writers gather queued jobs up to `insert_rows` (waiting at most `insert_linger` for more), store them with one
/// INSERT per table, retry the same set until it succeeds, then release every contributing worker to commit.
/// While one writer gathers, the others insert, so INSERTs stay large without serializing the store.
async fn run_writer(app: Arc<App>, writer: usize, queue: Arc<tokio::sync::Mutex<mpsc::Receiver<Job>>>) {
    loop {
        let set = {
            let mut rx = queue.lock().await;
            let rows_of = |job: &Job| job.events.len() + job.defects.len();
            let Some(set) = gather(&mut rx, rows_of, app.cfg.insert_rows, app.cfg.insert_linger).await else { return };
            set
        };
        app.meters.gather_closed.inc(&[set.closed.label()]);
        app.meters.gather_seconds.record(set.lingered.as_secs_f64());
        let Gathered { jobs: gathered, rows, .. } = set;
        let mut attempt = 0u64;
        loop {
            match store(&app, &gathered).await {
                Ok(()) => break,
                Err(failure) => {
                    let why = match &failure {
                        StoreFailure::Insert(why) => {
                            app.meters.batches_store_failed.inc();
                            why
                        }
                        StoreFailure::Quarantine(why) => {
                            app.meters.batches_quarantine_failed.inc();
                            why
                        }
                    };
                    if app.status.shutting_down.load(Ordering::Acquire) {
                        // Dropping the jobs tells their workers not to commit.
                        if attempt > 0 {
                            app.status.failing.fetch_sub(1, Ordering::AcqRel);
                        }
                        return;
                    }
                    if attempt == 0 {
                        app.status.failing.fetch_add(1, Ordering::AcqRel);
                    }
                    attempt += 1;
                    oht_metrics::error!("writer {writer}: {rows} records from {} batch(es) not stored ({why}); retry {attempt}", gathered.len());
                    tokio::time::sleep(app.cfg.retry_interval).await;
                }
            }
        }
        if attempt > 0 {
            app.status.failing.fetch_sub(1, Ordering::AcqRel);
        }
        for Job { events, defects, done, .. } in gathered {
            // SRV-217: free the rows before releasing the worker, so its next decode never overlaps these in memory.
            drop(events);
            drop(defects);
            let _ = done.send(());
        }
    }
}

async fn run_worker(app: Arc<App>, worker: usize, consumer: StreamConsumer<WorkerContext>, stats: Arc<WorkerStats>, jobs: mpsc::Sender<Job>) {
    loop {
        if app.status.shutting_down.load(Ordering::Acquire) {
            return;
        }
        if let Ok(tpl) = consumer.assignment() {
            let parts: Vec<i32> = tpl.elements().iter().map(|e| e.partition()).collect();
            stats.assigned.store(parts.len(), Ordering::Relaxed);
            app.status.assignments.lock().unwrap().insert(worker, parts);
        }
        let waiting = StdInstant::now();
        let batch = tokio::select! {
            b = next_batch(&consumer, app.cfg.max_poll_records) => b,
            _ = app.status.wake.notified() => return,
        };
        stats.idle_ns.fetch_add(waiting.elapsed().as_nanos() as u64, Ordering::Relaxed);
        if batch.is_empty() {
            continue;
        }
        let started = StdInstant::now();
        let mut events = Vec::with_capacity(batch.len());
        let mut defects = Vec::new();
        let mut last: BTreeMap<i32, i64> = BTreeMap::new();
        let mut ranges: BTreeMap<(&str, i32), (i64, i64, u64)> = BTreeMap::new();
        for m in &batch {
            let e = last.entry(m.partition()).or_insert(m.offset());
            *e = (*e).max(m.offset());
            let r = ranges.entry((m.topic(), m.partition())).or_insert((m.offset(), m.offset(), 0));
            r.0 = r.0.min(m.offset());
            r.1 = r.1.max(m.offset());
            r.2 += 1;
            match decode(m.payload()) {
                Decoded::Valid(event) => events.push(Prepared::new(event)),
                Decoded::Defect { reason, schema_version } => {
                    if !app.cfg.quarantine_enabled {
                        // Like Java: stop the worker, never skip or commit an undecodable record.
                        oht_metrics::error!("undecodable record ({}) at {}-{}@{}; quarantine disabled, worker {worker} stopped",
                                            reason.name(), m.topic(), m.partition(), m.offset());
                        app.status.stopped.store(true, Ordering::Release);
                        return;
                    }
                    defects.push(defect_of(m, reason, schema_version));
                }
            }
        }
        let ranges: Vec<OffsetRange> = ranges.into_iter()
            .map(|((topic, partition), (first, last, count))| OffsetRange { topic: topic.to_owned(), partition, first, last, count })
            .collect();
        drop(batch);
        app.meters.stage_decode.record(started.elapsed().as_secs_f64());
        let stored_events = events.len() as u64;
        // Hand the prepared batch to a writer, which may merge it with other workers' batches into one INSERT.
        // This worker commits only after the writer reports its records stored (or quarantined).
        let (done, stored) = oneshot::channel();
        if jobs.send(Job { events, defects, ranges, done }).await.is_err() || stored.await.is_err() {
            // Not stored (shutting down): leave the offsets uncommitted so the next owner re-reads the batch.
            oht_metrics::warn!("worker {worker}: stopping with an unstored batch; it will be redelivered");
            stats.busy_ns.fetch_add(started.elapsed().as_nanos() as u64, Ordering::Relaxed);
            return;
        }
        app.meters.batches_stored.inc();
        app.meters.records.add(stored_events);
        let mut tpl = TopicPartitionList::new();
        for (partition, offset) in &last {
            tpl.add_partition_offset(&app.cfg.topic, *partition, Offset::Offset(offset + 1)).expect("tpl");
        }
        let committing = StdInstant::now();
        if let Err(e) = consumer.commit(&tpl, CommitMode::Sync) {
            // Rebalanced while storing: the new owner re-reads from the last commit (at-least-once, FINAL dedups).
            oht_metrics::warn!("worker {worker}: commit failed after store ({e}); records will be redelivered");
        }
        let commit_ns = committing.elapsed().as_nanos() as u64;
        app.meters.stage_commit.record(committing.elapsed().as_secs_f64());
        stats.commit_ns.fetch_add(commit_ns, Ordering::Relaxed);
        stats.commits.fetch_add(1, Ordering::Relaxed);
        stats.commit_max_ns.fetch_max(commit_ns, Ordering::Relaxed);
        let batch_ns = started.elapsed();
        app.meters.stage_batch.record(batch_ns.as_secs_f64());
        stats.busy_ns.fetch_add(batch_ns.as_nanos() as u64, Ordering::Relaxed);
    }
}

fn defect_of(m: &BorrowedMessage<'_>, reason: DefectReason, schema_version: Option<i32>) -> Defect {
    let mut headers = Vec::new();
    if let Some(h) = m.headers() {
        for header in h.iter() {
            if !QUARANTINE_HEADERS.contains(&header.key) {
                headers.push((header.key.to_string(), header.value.map(|v| v.to_vec())));
            }
        }
    }
    Defect {
        key: m.key().map(|k| k.to_vec()),
        value: m.payload().map(|v| v.to_vec()),
        headers,
        partition: m.partition(),
        offset: m.offset(),
        timestamp: m.timestamp().to_millis().unwrap_or(-1),
        reason,
        schema_version,
    }
}

/// Normal rows, then failure rows, then quarantine: all must succeed before the caller commits.
async fn store(app: &App, jobs: &[Job]) -> Result<(), StoreFailure> {
    let events = || jobs.iter().flat_map(|j| j.events.iter());
    let storing = StdInstant::now();
    let token = dedup_token(jobs.iter().flat_map(|j| j.ranges.iter()));
    let normal: Vec<NormalRow<'_>> = events().filter_map(Prepared::normal).collect();
    let mut inserted = Ok(());
    if !normal.is_empty() {
        inserted = insert::<NormalRow<'static>>(app, &app.cfg.table, &normal, Some(&token)).await;
    }
    if inserted.is_ok() {
        let failures: Vec<FailureRow<'_>> = events().filter_map(Prepared::failure).collect();
        if !failures.is_empty() {
            inserted = insert::<FailureRow<'static>>(app, &app.cfg.failure_table, &failures, Some(&token)).await;
        }
    }
    app.meters.stage_store.record(storing.elapsed().as_secs_f64());
    inserted.map_err(StoreFailure::Insert)?;
    let defects: Vec<&Defect> = jobs.iter().flat_map(|j| j.defects.iter()).collect();
    if !defects.is_empty() {
        let quarantining = StdInstant::now();
        let r = quarantine(app, &defects).await;
        app.meters.stage_quarantine.record(quarantining.elapsed().as_secs_f64());
        r.map_err(StoreFailure::Quarantine)?;
        for d in &defects {
            app.meters.quarantined.inc(&[d.reason.name()]);
        }
    }
    Ok(())
}

async fn insert<T: clickhouse::RowWrite>(app: &App, table: &str, rows: &[T::Value<'_>], token: Option<&str>)
    -> Result<(), String> {
    // One token per table: a retry after only the first table succeeded drops just that table's blocks.
    let tokened;
    let ch = match token {
        Some(t) => {
            tokened = app.ch.clone().with_setting("insert_deduplication_token", format!("{t}:{table}"));
            &tokened
        }
        None => &app.ch,
    };
    let t0 = StdInstant::now();
    app.meters.batch_rows.record(rows.len() as f64);
    app.meters.writers_busy.fetch_add(1, Ordering::AcqRel);
    // `written` = when the last row left the client buffer (serialize + send); the rest of the attempt is `end()`,
    // i.e. the ClickHouse response (SRV-218 phase split). Both are seconds since t0.
    let work = async {
        let mut insert = ch.insert::<T>(table).await.map_err(|e| kind(&e))?;
        for row in rows {
            insert.write(row).await.map_err(|e| kind(&e))?;
        }
        let written = t0.elapsed();
        insert.end().await.map_err(|e| kind(&e))?;
        Ok::<Duration, String>(written)
    };
    let outcome = match tokio::time::timeout(app.cfg.insert_timeout, work).await {
        Ok(r) => r,
        Err(_) => Err(format!("insert into {table} exceeded {}s", app.cfg.insert_timeout.as_secs())),
    };
    app.meters.writers_busy.fetch_sub(1, Ordering::AcqRel);
    let total = t0.elapsed();
    match outcome {
        Ok(written) => {
            app.meters.insert_ok.observe(total.as_secs_f64());
            app.meters.insert_phase_write.observe(written.as_secs_f64());
            app.meters.insert_phase_end.observe(total.saturating_sub(written).as_secs_f64());
            Ok(())
        }
        Err(why) => {
            app.meters.insert_failed.observe(total.as_secs_f64());
            Err(why)
        }
    }
}

/// Error kind only: ClickHouse error text can quote row content.
fn kind(e: &clickhouse::error::Error) -> String {
    match e {
        clickhouse::error::Error::BadResponse(text) => {
            text.split(". DB::Exception").next().unwrap_or("BadResponse").chars().take(40).collect()
        }
        // Client-side validation names fields and types only, never row values.
        clickhouse::error::Error::SchemaMismatch(text) => format!("SchemaMismatch: {}", text.chars().take(300).collect::<String>()),
        other => format!("{other:?}").chars().take(40).collect(),
    }
}

async fn quarantine(app: &App, defects: &[&Defect]) -> Result<(), String> {
    let at = Instant::now().iso();
    let host = std::env::var("HOSTNAME").unwrap_or_else(|_| "oht-store".into());
    let mut acks = Vec::with_capacity(defects.len());
    for d in defects {
        let mut headers = OwnedHeaders::new();
        for (k, v) in &d.headers {
            headers = headers.insert(Header { key: k, value: v.as_deref() });
        }
        let fields = [
            ("oht.q.reason", d.reason.name().to_string()),
            ("oht.q.source.topic", app.cfg.topic.clone()),
            ("oht.q.source.partition", d.partition.to_string()),
            ("oht.q.source.offset", d.offset.to_string()),
            ("oht.q.source.timestamp", d.timestamp.to_string()),
        ];
        for (k, v) in &fields {
            headers = headers.insert(Header { key: k, value: Some(v.as_bytes()) });
        }
        if let Some(v) = d.schema_version {
            let v = v.to_string();
            headers = headers.insert(Header { key: "oht.q.schema-version", value: Some(v.as_bytes()) });
        }
        headers = headers.insert(Header { key: "oht.q.quarantined-at", value: Some(at.as_bytes()) });
        let worker = format!("{host}/rust-store");
        headers = headers.insert(Header { key: "oht.q.worker", value: Some(worker.as_bytes()) });
        if !d.headers.iter().any(|(k, _)| k == "oht.q.replays") {
            headers = headers.insert(Header { key: "oht.q.replays", value: Some(b"0") });
        }
        let mut record: FutureRecord<'_, [u8], [u8]> = FutureRecord::to(&app.cfg.quarantine_topic).headers(headers);
        if let Some(k) = &d.key {
            record = record.key(k.as_slice());
        }
        if let Some(v) = &d.value {
            record = record.payload(v.as_slice());
        }
        match app.quarantine.send_result(record) {
            Ok(ack) => acks.push(ack),
            Err((e, _)) => return Err(format!("quarantine send failed: {:?}", e.rdkafka_error_code())),
        }
    }
    let results = tokio::time::timeout(app.cfg.quarantine_timeout, futures::future::join_all(acks))
        .await
        .map_err(|_| format!("quarantine ACK timeout after {} ms", app.cfg.quarantine_timeout.as_millis()))?;
    for r in results {
        match r {
            Ok(Ok(_)) => {}
            Ok(Err((e, _))) => return Err(format!("quarantine send failed: {:?}", e.rdkafka_error_code())),
            Err(_) => return Err("quarantine send failed: Canceled".into()),
        }
    }
    oht_metrics::warn!("quarantined {} record(s) to {} (last reason {})", defects.len(), app.cfg.quarantine_topic,
                       defects.last().map(|d| d.reason.name()).unwrap_or(""));
    Ok(())
}

// ---------- queue monitor (health JSON read by bench/store/profile_single_node.py; oht_queue_* gauges) ----------

/// `oht_queue_*` like the Java `QueueMonitor` meters: NaN until a sample succeeded (the dashboards drop NaN with
/// `x == x`), quarantine only when it is on.
fn register_queue_gauges(app: &Arc<App>) {
    fn sample_gauge(app: &Arc<App>, name: &str, help: &str, f: impl Fn(&QueueSample) -> f64 + Send + Sync + 'static) {
        let a = app.clone();
        oht_metrics::gauge(name, help, &[]).with_fn(&[], move || {
            a.status.queue_sample.lock().unwrap().as_ref().map(&f).unwrap_or(f64::NAN)
        });
    }
    sample_gauge(app, "oht_queue_lag", "records not yet stored (committed), all partitions", |s| s.lag as f64);
    sample_gauge(app, "oht_queue_lag_max", "largest per-partition lag", |s| s.lag_max as f64);
    sample_gauge(app, "oht_queue_partitions_under_min_isr", "partitions that reject writes (ISR < min ISR)", |s| s.under_min_isr as f64);
    sample_gauge(app, "oht_queue_partitions_under_replicated", "partitions with ISR < replicas", |s| s.under_replicated as f64);
    sample_gauge(app, "oht_queue_partitions_offline", "partitions without a leader", |s| s.offline as f64);
    sample_gauge(app, "oht_queue_consumers", "members of the store consumer group", |s| s.consumers as f64);
    sample_gauge(app, "oht_queue_oldest_unprocessed_seconds", "age of the oldest record not yet stored", |s| s.oldest_unprocessed.unwrap_or(0.0));
    if app.cfg.quarantine_enabled {
        sample_gauge(app, "oht_queue_quarantine_unresolved", "quarantined records not yet replayed (upper bound)",
                     |s| s.quarantine_unresolved.map(|v| v as f64).unwrap_or(f64::NAN));
    }
    let a = app.clone();
    oht_metrics::counter("oht_queue_retention_lost", "records deleted by retention before they were stored", &[])
        .with_fn(&[], move || a.status.retention_lost.load(Ordering::Relaxed));
}

/// Read-only probes: the store group's committed offsets (`group.id` = store group, assign only, no commit) and the
/// replay group's for the quarantine topic. Small fetches: one record per partition is enough for the oldest age.
fn probe_config(cfg: &Config, group: &str, client_id: &str) -> ClientConfig {
    let mut c = kafka_consumer_config(cfg);
    c.set("group.id", group)
        .set("client.id", client_id)
        .set("max.partition.fetch.bytes", "65536")
        .set("fetch.max.bytes", "1048576")
        .set("fetch.wait.max.ms", "100");
    c
}

/// Every 5s: like the Spring QueueMonitor sample, plus the per-worker consumer gauges.
async fn monitor(app: Arc<App>, workers: Vec<(Arc<WorkerStats>, WorkerGauges)>) {
    let probe: Arc<BaseConsumer> = Arc::new(probe_config(&app.cfg, &app.cfg.group, "oht-queue-monitor-probe").create().expect("monitor consumer"));
    let replay_probe: Arc<BaseConsumer> =
        Arc::new(probe_config(&app.cfg, &app.cfg.quarantine_replay_group, "oht-queue-monitor-replay").create().expect("replay probe"));
    let admin: Arc<AdminClient<DefaultClientContext>> =
        Arc::new(ClientConfig::new().set("bootstrap.servers", &app.cfg.bootstrap).create().expect("admin client"));
    let mut lost_counted_until: BTreeMap<i32, i64> = BTreeMap::new();
    let mut failing = false;
    loop {
        let min_isr = min_insync_replicas(&admin, &app.cfg.topic).await.unwrap_or(1);
        let (p, r, a) = (probe.clone(), replay_probe.clone(), app.clone());
        let mut counted = std::mem::take(&mut lost_counted_until);
        let result = tokio::task::spawn_blocking(move || {
            let r = queue_snapshot(&p, &r, &a, min_isr, &mut counted);
            (r, counted)
        })
        .await;
        match result {
            Ok((Some((json, sample)), counted)) => {
                lost_counted_until = counted;
                *app.status.queue.lock().unwrap() = json;
                *app.status.queue_sample.lock().unwrap() = Some(sample);
                if failing {
                    oht_metrics::info!("queue monitor recovered");
                    failing = false;
                }
            }
            Ok((None, counted)) => {
                lost_counted_until = counted;
                if !failing {
                    oht_metrics::warn!("queue monitor sample failed");
                    failing = true;
                }
            }
            Err(_) => {}
        }
        for (stats, gauges) in &workers {
            update_worker_gauges(stats, gauges);
        }
        tokio::time::sleep(Duration::from_secs(5)).await;
    }
}

async fn min_insync_replicas(admin: &AdminClient<DefaultClientContext>, topic: &str) -> Option<i32> {
    let configs = admin.describe_configs(&[ResourceSpecifier::Topic(topic)], &AdminOptions::new()).await.ok()?;
    let resource = configs.into_iter().next()?.ok()?;
    resource.get("min.insync.replicas").and_then(|e| e.value.as_deref()).and_then(|v| v.parse().ok())
}

/// Java `QueueMonitor.countRetentionLoss`: commit < start means [commit, start) was deleted before it was stored.
fn count_retention_loss(app: &App, counted: &mut BTreeMap<i32, i64>, partition: i32, commit: i64, start: i64, end: i64) {
    if let Some(c) = counted.get(&partition).copied() {
        if end < c {
            // The topic was recreated and offsets restarted.
            counted.remove(&partition);
        }
    }
    let from = counted.get(&partition).map_or(commit, |c| commit.max(*c));
    if start > from {
        let n = (start - from) as u64;
        app.status.retention_lost.fetch_add(n, Ordering::Relaxed);
        counted.insert(partition, start);
        oht_metrics::error!("retention deleted {n} record(s) of {}-{partition} at offsets [{from}, {start}) before they were stored", app.cfg.topic);
    }
}

fn queue_snapshot(
    probe: &BaseConsumer,
    replay_probe: &BaseConsumer,
    app: &App,
    min_isr: i32,
    lost_counted_until: &mut BTreeMap<i32, i64>,
) -> Option<(serde_json::Value, QueueSample)> {
    let cfg = &app.cfg;
    let timeout = Duration::from_secs(5);
    let meta = probe.fetch_metadata(Some(&cfg.topic), timeout).ok()?;
    let topic = meta.topics().iter().find(|t| t.name() == cfg.topic)?;
    let mut tpl = TopicPartitionList::new();
    for p in topic.partitions() {
        tpl.add_partition(&cfg.topic, p.id());
    }
    let committed = probe.committed_offsets(tpl, timeout).ok()?;
    let mut states = Vec::new();
    let mut sample = QueueSample::default();
    let mut unprocessed_from: Vec<(i32, i64)> = Vec::new();
    let mut per_partition: Vec<(i32, i64, i64, Option<i64>, i64)> = Vec::new();
    for e in committed.elements() {
        let (low, high) = probe.fetch_watermarks(&cfg.topic, e.partition(), timeout).ok()?;
        let commit = match e.offset() {
            Offset::Offset(o) => Some(o),
            _ => None,
        };
        if let Some(c) = commit {
            count_retention_loss(app, lost_counted_until, e.partition(), c, low, high);
        }
        let from = commit.map_or(low, |c| c.max(low));
        let lag = (high - from).max(0);
        if lag > 0 {
            unprocessed_from.push((e.partition(), from));
        }
        sample.lag += lag;
        sample.lag_max = sample.lag_max.max(lag);
        per_partition.push((e.partition(), low, high, commit, lag));
    }
    let first_timestamps = first_timestamps(probe, &cfg.topic, &unprocessed_from);
    let now_ms = { let t = Instant::now(); t.secs * 1000 + (t.nanos / 1_000_000) as i64 };
    for (partition, low, high, commit, lag) in per_partition {
        let age = if lag > 0 {
            first_timestamps.get(&partition).map(|ts| (now_ms - ts).max(0) as f64 / 1000.0)
        } else {
            None
        };
        if let Some(a) = age {
            sample.oldest_unprocessed = Some(sample.oldest_unprocessed.map_or(a, |o| o.max(a)));
        }
        states.push(json!({"partition": partition, "start": low, "end": high, "committed": commit, "lag": lag, "ageSeconds": age}));
    }
    for p in topic.partitions() {
        let replicas = p.replicas().len() as i32;
        let isr = p.isr().len() as i32;
        if isr < replicas {
            sample.under_replicated += 1;
        }
        // The broker applies min ISR capped by the replica count (replication 1 · min ISR 2 still accepts writes).
        if isr < min_isr.min(replicas) {
            sample.under_min_isr += 1;
        }
        if p.leader() < 0 {
            sample.offline += 1;
        }
    }
    sample.consumers = probe
        .client()
        .fetch_group_list(Some(&cfg.group), timeout)
        .ok()
        .and_then(|l| l.groups().iter().find(|g| g.name() == cfg.group).map(|g| g.members().len()))
        .unwrap_or(0);
    let mut quarantine = serde_json::Value::Null;
    if cfg.quarantine_enabled {
        match quarantine_unresolved(replay_probe, cfg) {
            Some((records, unresolved)) => {
                sample.quarantine_unresolved = Some(unresolved);
                quarantine = json!({"topic": cfg.quarantine_topic, "replayGroup": cfg.quarantine_replay_group,
                                    "records": records, "unresolved": unresolved});
            }
            None => quarantine = json!({"topic": cfg.quarantine_topic, "error": "not readable"}),
        }
    }
    let json = json!({
        "lag": sample.lag, "maxPartitionLag": sample.lag_max, "oldestUnprocessedSeconds": sample.oldest_unprocessed,
        "members": sample.consumers, "underReplicated": sample.under_replicated, "underMinIsr": sample.under_min_isr,
        "offline": sample.offline, "retentionLost": app.status.retention_lost.load(Ordering::Relaxed),
        "partitionStates": states, "quarantine": quarantine, "sampledAt": Instant::now().iso()
    });
    Some((json, sample))
}

/// Kafka timestamp (ms) of the first record at `from` per partition, read with a short assign + poll like Java's
/// `firstTimestamps`; partitions not read within 2 s are left out (their age is unknown this round).
fn first_timestamps(probe: &BaseConsumer, topic: &str, from: &[(i32, i64)]) -> BTreeMap<i32, i64> {
    let mut out = BTreeMap::new();
    if from.is_empty() {
        return out;
    }
    let mut tpl = TopicPartitionList::new();
    for (p, offset) in from {
        let _ = tpl.add_partition_offset(topic, *p, Offset::Offset(*offset));
    }
    if probe.assign(&tpl).is_err() {
        return out;
    }
    let deadline = StdInstant::now() + Duration::from_secs(2);
    while out.len() < from.len() && StdInstant::now() < deadline {
        match probe.poll(Duration::from_millis(200)) {
            Some(Ok(m)) => {
                if let Timestamp::CreateTime(ms) | Timestamp::LogAppendTime(ms) = m.timestamp() {
                    out.entry(m.partition()).or_insert(ms);
                }
            }
            Some(Err(_)) => break,
            None => {}
        }
    }
    let _ = probe.unassign();
    out
}

/// Java `sampleQuarantine`: unresolved = end − max(replay commit, start) over the quarantine topic.
fn quarantine_unresolved(replay_probe: &BaseConsumer, cfg: &Config) -> Option<(i64, i64)> {
    let timeout = Duration::from_secs(5);
    let meta = replay_probe.fetch_metadata(Some(&cfg.quarantine_topic), timeout).ok()?;
    let topic = meta.topics().iter().find(|t| t.name() == cfg.quarantine_topic && t.error().is_none())?;
    let mut tpl = TopicPartitionList::new();
    for p in topic.partitions() {
        tpl.add_partition(&cfg.quarantine_topic, p.id());
    }
    let committed = replay_probe.committed_offsets(tpl, timeout).ok()?;
    let (mut records, mut unresolved) = (0i64, 0i64);
    for e in committed.elements() {
        let (start, end) = replay_probe.fetch_watermarks(&cfg.quarantine_topic, e.partition(), timeout).ok()?;
        let done = match e.offset() {
            Offset::Offset(o) => o.max(start).min(end),
            _ => start,
        };
        records += end - start;
        unresolved += end - done;
    }
    Some((records, unresolved))
}

// ---------- health (shape read by bench/store/profile_single_node.py) ----------

fn health_body(app: &App) -> (bool, serde_json::Value) {
    let assignments = app.status.assignments.lock().unwrap().clone();
    let consumers: Vec<usize> = assignments.iter().filter(|(_, p)| !p.is_empty()).map(|(w, _)| *w).collect();
    let assigned: usize = assignments.values().map(Vec::len).sum();
    let queue = app.status.queue.lock().unwrap().clone();
    let mut queue_details = queue.clone();
    if let Some(obj) = queue_details.as_object_mut() {
        obj.insert("consumers".into(), json!(consumers));
    }
    let failing = app.status.failing.load(Ordering::Acquire);
    let up = !app.status.stopped.load(Ordering::Acquire) && failing == 0 && !queue.is_null();
    let status = |ok: bool| if ok { "UP" } else { "DOWN" };
    let body = json!({
        "status": status(up),
        "components": {
            "queue": {"status": status(!queue.is_null()), "details": queue_details},
            "pipeline": {"status": status(failing == 0 && !app.status.stopped.load(Ordering::Acquire)),
                         "details": {"assignedPartitions": assigned, "failingBatches": failing}}
        }
    });
    (up, body)
}

async fn health(State(app): State<Arc<App>>) -> Response {
    let (up, body) = health_body(&app);
    let code = if up { StatusCode::OK } else { StatusCode::SERVICE_UNAVAILABLE };
    (code, Json(body)).into_response()
}

async fn readiness(State(app): State<Arc<App>>) -> Response {
    let (up, _) = health_body(&app);
    if up {
        Json(json!({"status": "UP"})).into_response()
    } else {
        (StatusCode::SERVICE_UNAVAILABLE, Json(json!({"status": "DOWN"}))).into_response()
    }
}

#[cfg(test)]
mod dedup_token_tests {
    use super::{dedup_token, OffsetRange};

    fn r(topic: &str, partition: i32, first: i64, last: i64, count: u64) -> OffsetRange {
        OffsetRange { topic: topic.to_owned(), partition, first, last, count }
    }

    #[test]
    fn same_ranges_in_any_order_give_the_same_token() {
        let a = [r("oht.logs.v1", 0, 100, 102, 3), r("oht.logs.v1", 2, 7, 8, 2)];
        let b = [a[1].clone(), a[0].clone()];
        let token = dedup_token(a.iter());
        assert_eq!(token, dedup_token(b.iter()));
        assert!(token.starts_with("oht-store-"));
        assert_eq!(token.len(), "oht-store-".len() + 64);
    }

    #[test]
    fn any_position_change_gives_a_different_token() {
        let base = dedup_token([r("oht.logs.v1", 0, 100, 102, 3)].iter());
        for other in [r("oht.logs.v1", 0, 100, 103, 4), r("oht.logs.v1", 1, 100, 102, 3),
                      r("oht.logs.v1", 0, 101, 102, 2), r("oht.logs.v1", 0, 100, 102, 2), r("other", 0, 100, 102, 3)] {
            assert_ne!(base, dedup_token([other].iter()));
        }
        assert_ne!(base, dedup_token([r("oht.logs.v1", 0, 100, 102, 3), r("oht.logs.v1", 1, 5, 5, 1)].iter()));
    }
}
