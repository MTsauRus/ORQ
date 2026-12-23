//! SRV-214 ingest gateway. Same contract as the Spring `ingest` role (`IngestController`):
//!
//! 1. Pick the body decoder from `Content-Encoding` (identity · gzip) and check the declared length. 415 · 413.
//! 2. Take an admission slot or answer 503 INGEST_BUSY (SRV-201).
//! 3. Read the body (inflate gzip), validate every envelope first. Any error: 4xx and nothing is published.
//! 4. Parse each raw line (malformed stays INVALID) and send one Kafka record per line, key = device_id.
//! 5. After every ACK (acks=all): 200 `{"accepted":N}`. Kafka failure or timeout: 503 KAFKA_UNAVAILABLE.
//!
//! SRV-216: `/actuator/prometheus` with the Spring metric names (`oht_ingest_*`, `http_server_requests_*`).
//! SRV-220: best-effort copy to the live position topic (`live_tap`, Spring `LiveTap`); it never changes the response.

mod envelope;
mod error;
mod event;
mod live_tap;

use std::io::Read;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;

use axum::body::Body;
use axum::extract::State;
use axum::http::{header, HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use futures::StreamExt;
use oht_metrics::{Counter, CounterFamily, Summary};
use rdkafka::config::ClientConfig;
use rdkafka::error::{KafkaError, RDKafkaErrorCode};
use rdkafka::producer::{FutureProducer, FutureRecord, Producer};
use serde_json::json;
use tokio::sync::{OwnedSemaphorePermit, Semaphore};

use envelope::EnvelopeReader;
use oht_core::time;
use error::Rejected;
use live_tap::{LiveTap, TapConfig};

#[global_allocator]
static ALLOC: mimalloc::MiMalloc = mimalloc::MiMalloc;

const NDJSON: &str = "application/x-ndjson";
/// Java `max.block.ms`: how long a send may wait for local queue space before the request fails.
const MAX_BLOCK: Duration = Duration::from_secs(5);

struct Config {
    port: u16,
    bootstrap: String,
    topic: String,
    source_root: String,
    max_body_bytes: u64,
    max_inflated_bytes: u64,
    max_raw_bytes: usize,
    max_concurrent: usize,
    max_in_flight_bytes: u64,
    publish_timeout: Duration,
    /// BUF-313: librdkafka producer queue (records waiting for their ACK). When a broker dies suddenly the controller
    /// needs about 9 s (broker.session.timeout.ms) to move its partitions; records for them wait here. Too small and
    /// every request answers 503 within a second (QueueFull / admission bytes). Defaults keep the old 64 MiB · 1M.
    kafka_queue_kbytes: u64,
    kafka_queue_messages: u64,
    /// SRV-220 live position topic copy; `None` when off.
    tap: Option<TapConfig>,
}

impl Config {
    fn from_env() -> Config {
        fn var<T: std::str::FromStr>(name: &str, default: T) -> T {
            match std::env::var(name) {
                Ok(v) if !v.trim().is_empty() => {
                    v.trim().parse().unwrap_or_else(|_| panic!("{name} has an invalid value"))
                }
                _ => default,
            }
        }
        let bootstrap = var("SPRING_KAFKA_BOOTSTRAP_SERVERS", "localhost:19092".to_string());
        let topic = var("OHT_PIPELINE_TOPIC", "oht.logs.v1".to_string());
        let tap = TapConfig::from_env(&topic, &bootstrap).unwrap_or_else(|e| panic!("{e}"));
        Config {
            tap,
            port: var("SERVER_PORT", 8080),
            bootstrap,
            topic,
            source_root: var("OHT_INGEST_SOURCE_ROOT", "/logs".to_string()),
            max_body_bytes: var("OHT_INGEST_MAX_BODY_BYTES", 8_388_608),
            max_inflated_bytes: var("OHT_INGEST_MAX_INFLATED_BYTES", 8_388_608),
            max_raw_bytes: var("OHT_INGEST_MAX_RAW_BYTES", 262_144),
            max_concurrent: var("OHT_INGEST_MAX_CONCURRENT_REQUESTS", 32),
            max_in_flight_bytes: var("OHT_INGEST_MAX_IN_FLIGHT_BYTES", 67_108_864),
            publish_timeout: Duration::from_millis(var("OHT_INGEST_PUBLISH_TIMEOUT_MS", 20_000)),
            kafka_queue_kbytes: var("OHT_INGEST_KAFKA_QUEUE_KBYTES", 65_536),
            kafka_queue_messages: var("OHT_INGEST_KAFKA_QUEUE_MESSAGES", 1_000_000),
        }
    }
}

/// Micrometer names of `IngestController` · `AdmissionLimiter` (OPS-806 03 entry board).
struct Meters {
    requests: CounterFamily,
    accepted: Counter,
    rejected_busy: Counter,
    kafka_unavailable: Counter,
    empty_body: Counter,
    records_valid: Counter,
    records_invalid: Counter,
    body_identity: Summary,
    body_gzip: Summary,
    inflated_identity: Summary,
    inflated_gzip: Summary,
}

impl Meters {
    fn new(admission: &Arc<Admission>) -> Meters {
        let requests = oht_metrics::counter("oht_ingest_requests", "ingest requests by result", &["result"]);
        let records = oht_metrics::counter("oht_ingest_records", "records in accepted requests by parse status", &["parse_status"]);
        let body = oht_metrics::summary("oht_ingest_body_bytes", "request body bytes on the wire", &["encoding"]);
        let inflated = oht_metrics::summary("oht_ingest_inflated_bytes", "request body bytes after decompression", &["encoding"]);
        let a = admission.clone();
        oht_metrics::gauge("oht_ingest_inflight_requests", "ingest requests currently admitted (this process)", &[])
            .with_fn(&[], move || (a.max_concurrent - a.slots.available_permits()) as f64);
        let a = admission.clone();
        oht_metrics::gauge("oht_ingest_inflight_bytes", "decompressed body bytes reserved by admitted requests (this process)", &[])
            .with_fn(&[], move || a.bytes.load(Ordering::Relaxed) as f64);
        let a = admission.clone();
        oht_metrics::gauge("oht_ingest_inflight_limit_requests", "configured max concurrent ingest requests (this process)", &[])
            .with_fn(&[], move || a.max_concurrent as f64);
        let a = admission.clone();
        oht_metrics::gauge("oht_ingest_inflight_limit_bytes", "configured max in-flight decompressed bytes (this process)", &[])
            .with_fn(&[], move || a.max_bytes as f64);
        Meters {
            accepted: requests.with(&["accepted"]),
            rejected_busy: requests.with(&["rejected_busy"]),
            kafka_unavailable: requests.with(&["kafka_unavailable"]),
            empty_body: requests.with(&["empty_body"]),
            requests,
            records_valid: records.with(&["VALID"]),
            records_invalid: records.with(&["INVALID"]),
            body_identity: body.with(&["identity"]),
            body_gzip: body.with(&["gzip"]),
            inflated_identity: inflated.with(&["identity"]),
            inflated_gzip: inflated.with(&["gzip"]),
        }
    }

    /// Java `rejectedResult`: EMPTY_BODY apart (no records are dropped), the rest by status.
    fn rejected(&self, e: &Rejected) {
        match e.code {
            "INGEST_BUSY" => self.rejected_busy.inc(),
            "KAFKA_UNAVAILABLE" => self.kafka_unavailable.inc(),
            "EMPTY_BODY" => self.empty_body.inc(),
            _ => self.requests.inc(&[&format!("rejected_{}", e.status)]),
        }
    }
}

struct App {
    cfg: Config,
    reader: EnvelopeReader,
    producer: FutureProducer,
    /// SRV-220: separate producer for the live position copy (best effort, never blocks the pipeline send).
    tap: Option<LiveTap>,
    admission: Arc<Admission>,
    kafka_ready: AtomicBool,
    meters: Meters,
}

/// Concurrent requests and decompressed bytes in flight. Over either limit: reject now, never wait.
struct Admission {
    slots: Arc<Semaphore>,
    max_concurrent: usize,
    bytes: AtomicU64,
    max_bytes: u64,
    /// `oht_ingest_busy_total{limit=requests|bytes}`
    busy_requests: Counter,
    busy_bytes: Counter,
}

struct Permit {
    admission: Arc<Admission>,
    reserved: u64,
    _slot: OwnedSemaphorePermit,
}

impl Admission {
    fn new(max_concurrent: usize, max_bytes: u64) -> Arc<Admission> {
        let busy = oht_metrics::counter("oht_ingest_busy", "ingest requests rejected with 503 by this admission limit (this process)", &["limit"]);
        Arc::new(Admission {
            slots: Arc::new(Semaphore::new(max_concurrent)),
            max_concurrent,
            bytes: AtomicU64::new(0),
            max_bytes,
            busy_requests: busy.with(&["requests"]),
            busy_bytes: busy.with(&["bytes"]),
        })
    }

    fn acquire(self: &Arc<Self>) -> Result<Permit, Rejected> {
        let slot = self.slots.clone().try_acquire_owned().map_err(|_| {
            self.busy_requests.inc();
            Rejected::busy(format!("too many concurrent ingest requests (max {})", self.max_concurrent))
        })?;
        Ok(Permit { admission: self.clone(), reserved: 0, _slot: slot })
    }
}

impl Permit {
    /// Grow this request's reservation to `total` bytes while reading, so small gzip bodies that inflate at the
    /// same moment still respect the limit.
    fn ensure(&mut self, total: u64) -> Result<(), Rejected> {
        if total <= self.reserved {
            return Ok(());
        }
        let extra = total - self.reserved;
        let a = &self.admission;
        if a.bytes.fetch_add(extra, Ordering::AcqRel) + extra > a.max_bytes {
            a.bytes.fetch_sub(extra, Ordering::AcqRel);
            a.busy_bytes.inc();
            return Err(Rejected::busy(format!("ingest in-flight bytes over limit (max {})", a.max_bytes)));
        }
        self.reserved = total;
        Ok(())
    }
}

impl Drop for Permit {
    fn drop(&mut self) {
        self.admission.bytes.fetch_sub(self.reserved, Ordering::AcqRel);
    }
}

#[tokio::main]
async fn main() {
    let cfg = Config::from_env();
    oht_metrics::http::init();
    oht_metrics::process::init();
    oht_metrics::log::init();
    let producer: FutureProducer = ClientConfig::new()
        .set("bootstrap.servers", &cfg.bootstrap)
        .set("acks", "all")
        .set("enable.idempotence", "true")
        .set("compression.type", "zstd")
        // Java's default keyed partitioner is murmur2: keep every device on the same partition as before.
        .set("partitioner", "murmur2_random")
        .set("linger.ms", "5")
        .set("request.timeout.ms", "10000")
        // Java delivery.timeout.ms (15s) < publish timeout (20s): a 503'd request is not retried later by the client.
        .set("message.timeout.ms", "15000")
        .set("message.max.bytes", "4194304")
        .set("queue.buffering.max.kbytes", cfg.kafka_queue_kbytes.to_string())
        .set("queue.buffering.max.messages", cfg.kafka_queue_messages.to_string())
        .create()
        .expect("Kafka producer config");
    oht_metrics::info!(
        "kafka producer queue: {} KiB, {} messages; admission in-flight {} bytes",
        cfg.kafka_queue_kbytes, cfg.kafka_queue_messages, cfg.max_in_flight_bytes
    );
    let tap = cfg.tap.as_ref().map(|t| {
        // The writer creates the copy topic; it never gates readiness (the copy is best effort).
        tokio::spawn(live_tap::ensure_topic(t.clone()));
        oht_metrics::info!("live tap on: {} via {}", t.topic, t.bootstrap);
        LiveTap::new(t)
    });
    if tap.is_none() {
        oht_metrics::info!("live tap off");
    }
    let admission = Admission::new(cfg.max_concurrent, cfg.max_in_flight_bytes);
    let app = Arc::new(App {
        reader: EnvelopeReader::new(&cfg.source_root, cfg.max_raw_bytes),
        meters: Meters::new(&admission),
        admission,
        producer,
        tap,
        kafka_ready: AtomicBool::new(false),
        cfg,
    });
    tokio::spawn(watch_kafka(app.clone()));

    let router = Router::new()
        .route("/api/v1/logs", post(ingest))
        .route("/actuator/health/liveness", get(|| async { Json(json!({"status": "UP"})) }))
        .route("/actuator/health/readiness", get(readiness))
        .route("/actuator/health", get(readiness))
        .route("/actuator/prometheus", get(oht_metrics::http::prometheus))
        .layer(axum::middleware::from_fn(oht_metrics::http::track))
        .with_state(app.clone());
    let listener = tokio::net::TcpListener::bind(("0.0.0.0", app.cfg.port)).await.expect("bind");
    oht_metrics::info!("oht-ingest listening on :{} topic={} root={}", app.cfg.port, app.cfg.topic, app.cfg.source_root);
    axum::serve(listener, router).with_graceful_shutdown(shutdown()).await.expect("server");
    let _ = app.producer.flush(Duration::from_secs(10));
    if let Some(tap) = &app.tap {
        tap.flush(Duration::from_secs(2));
    }
}

async fn shutdown() {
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

/// Ready when the topic's metadata (with partitions) is reachable. The store role creates the topic.
async fn watch_kafka(app: Arc<App>) {
    loop {
        let probe = app.clone();
        let ok = tokio::task::spawn_blocking(move || {
            probe
                .producer
                .client()
                .fetch_metadata(Some(&probe.cfg.topic), Duration::from_secs(5))
                .map(|m| m.topics().iter().any(|t| t.error().is_none() && !t.partitions().is_empty()))
                .unwrap_or(false)
        })
        .await
        .unwrap_or(false);
        app.kafka_ready.store(ok, Ordering::Release);
        tokio::time::sleep(Duration::from_secs(5)).await;
    }
}

async fn readiness(State(app): State<Arc<App>>) -> Response {
    if app.kafka_ready.load(Ordering::Acquire) {
        Json(json!({"status": "UP"})).into_response()
    } else {
        (StatusCode::SERVICE_UNAVAILABLE, Json(json!({"status": "DOWN"}))).into_response()
    }
}

async fn ingest(State(app): State<Arc<App>>, headers: HeaderMap, body: Body) -> Response {
    let received_at = time::Instant::now().iso();
    match handle(&app, &headers, body, &received_at).await {
        Ok(accepted) => {
            app.meters.accepted.inc();
            Json(json!({"accepted": accepted})).into_response()
        }
        Err(e) => {
            app.meters.rejected(&e);
            // Busy is per request under overload: counted, not logged (like Java's debug level).
            if e.code != "INGEST_BUSY" {
                oht_metrics::warn!("ingest rejected status={} code={} reason={}", e.status, e.code, e.message);
            }
            e.into_response()
        }
    }
}

async fn handle(app: &App, headers: &HeaderMap, body: Body, received_at: &str) -> Result<usize, Rejected> {
    let content_type = headers.get(header::CONTENT_TYPE).and_then(|v| v.to_str().ok()).unwrap_or("");
    let media = content_type.split(';').next().unwrap_or("").trim();
    if !media.eq_ignore_ascii_case(NDJSON) {
        return Err(Rejected::unsupported("UNSUPPORTED_MEDIA_TYPE", format!("Content-Type must be {NDJSON}")));
    }
    let gzip = match headers.get(header::CONTENT_ENCODING).map(|v| v.to_str().unwrap_or("?").trim().to_ascii_lowercase()) {
        None => false,
        Some(v) if v.is_empty() || v == "identity" => false,
        Some(v) if v == "gzip" || v == "x-gzip" => true,
        Some(_) => {
            return Err(Rejected::unsupported("UNSUPPORTED_ENCODING", "Content-Encoding must be identity or gzip".into()))
        }
    };
    let declared = headers
        .get(header::CONTENT_LENGTH)
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.trim().parse::<u64>().ok());
    if declared.is_some_and(|n| n > app.cfg.max_body_bytes) {
        return Err(body_too_large(app));
    }
    let mut permit = app.admission.acquire()?;
    let (bytes, wire_len) = read_body(app, body, gzip, &mut permit).await?;
    let envelopes = app.reader.read(&bytes)?;
    let inflated_len = bytes.len();
    drop(bytes);
    let (valid, invalid) = publish_all(app, &envelopes, received_at).await?;
    // Like IngestController: only accepted requests count records and body sizes.
    let m = &app.meters;
    m.records_valid.add(valid);
    m.records_invalid.add(invalid);
    let (body_s, inflated_s) = if gzip { (&m.body_gzip, &m.inflated_gzip) } else { (&m.body_identity, &m.inflated_identity) };
    body_s.record(wire_len as f64);
    inflated_s.record(inflated_len as f64);
    Ok(envelopes.len())
}

fn body_too_large(app: &App) -> Rejected {
    Rejected::too_large("BODY_TOO_LARGE", format!("request body exceeds {} bytes", app.cfg.max_body_bytes))
}

/// Wire bytes up to the body limit; identity bodies reserve admission bytes while reading, gzip bodies while
/// inflating (the decompressed size is what is held in memory). Returns the body and the wire length.
async fn read_body(app: &App, body: Body, gzip: bool, permit: &mut Permit) -> Result<(Vec<u8>, usize), Rejected> {
    let mut wire = Vec::new();
    let mut stream = body.into_data_stream();
    while let Some(chunk) = stream.next().await {
        let chunk = chunk.map_err(|_| Rejected::bad_request("BODY_READ_FAILED", "request body could not be read".into()))?;
        wire.extend_from_slice(&chunk);
        if wire.len() as u64 > app.cfg.max_body_bytes {
            return Err(body_too_large(app));
        }
        if !gzip {
            permit.ensure(wire.len() as u64)?;
        }
    }
    let wire_len = wire.len();
    if !gzip {
        return Ok((wire, wire_len));
    }
    let max = app.cfg.max_inflated_bytes;
    let mut decoder = flate2::read::MultiGzDecoder::new(&wire[..]);
    let mut out = Vec::new();
    let mut buf = vec![0u8; 64 * 1024];
    loop {
        let n = decoder.read(&mut buf).map_err(|_| {
            Rejected::bad_request("MALFORMED_ENCODING", "body is not a valid gzip stream".into())
        })?;
        if n == 0 {
            break;
        }
        out.extend_from_slice(&buf[..n]);
        if out.len() as u64 > max {
            return Err(Rejected::too_large("INFLATED_TOO_LARGE", format!("decompressed body exceeds {max} bytes")));
        }
        permit.ensure(out.len() as u64)?;
    }
    Ok((out, wire_len))
}

/// Every record is sent, then all ACKs are awaited together within the publish timeout.
/// Returns the VALID · INVALID line counts of the published records.
///
/// SRV-220: like Spring's `LogPublisher`, each line is offered to the live tap right after its pipeline send and the
/// heard summaries go out after the last send, before the ACK wait. The copy never changes the response.
async fn publish_all(app: &App, envelopes: &[envelope::Envelope], received_at: &str) -> Result<(u64, u64), Rejected> {
    let mut acks = Vec::with_capacity(envelopes.len());
    let mut payload = Vec::with_capacity(1024);
    let (mut valid, mut invalid) = (0u64, 0u64);
    let mut copy = app.tap.as_ref().map(LiveTap::begin);
    for e in envelopes {
        let (event, is_valid, event_time) = event::build(e, received_at);
        if is_valid { valid += 1 } else { invalid += 1 }
        payload.clear();
        serde_json::to_writer(&mut payload, &event).expect("event serializes");
        let blocked_since = tokio::time::Instant::now();
        loop {
            let record = FutureRecord::to(&app.cfg.topic).key(e.device_id.as_bytes()).payload(&payload[..]);
            match app.producer.send_result(record) {
                Ok(ack) => {
                    acks.push(ack);
                    break;
                }
                Err((KafkaError::MessageProduction(RDKafkaErrorCode::QueueFull), _))
                    if blocked_since.elapsed() < MAX_BLOCK =>
                {
                    tokio::time::sleep(Duration::from_millis(2)).await;
                }
                Err((err, _)) => return Err(Rejected::kafka(format!("Kafka send failed: {}", describe(&err)))),
            }
        }
        if let Some(c) = copy.as_mut() {
            c.offer(event, &payload, event_time);
        }
    }
    if let Some(c) = copy {
        c.finish();
    }
    let timeout = app.cfg.publish_timeout;
    let results = tokio::time::timeout(timeout, futures::future::join_all(acks))
        .await
        .map_err(|_| Rejected::kafka(format!("Kafka ACK timeout after {} ms", timeout.as_millis())))?;
    for r in results {
        match r {
            Ok(Ok(_)) => {}
            Ok(Err((err, _))) => return Err(Rejected::kafka(format!("Kafka send failed: {}", describe(&err)))),
            Err(_) => return Err(Rejected::kafka("Kafka send failed: Canceled".into())),
        }
    }
    Ok((valid, invalid))
}

/// Error kind only; Kafka error text never includes record content but keep the message short and stable.
pub(crate) fn describe(err: &KafkaError) -> String {
    match err.rdkafka_error_code() {
        Some(code) => format!("{code:?}"),
        None => "KafkaError".to_string(),
    }
}
