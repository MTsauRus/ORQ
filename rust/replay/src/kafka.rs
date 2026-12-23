//! The Kafka side of `QuarantineReplayer.replay`: snapshot the end offsets, read from the replay group's commit,
//! send each selected record back to the main topic, and commit a poll only after every ACK of it.

use std::borrow::Cow;
use std::collections::{BTreeMap, HashSet};
use std::ffi::{c_char, c_void, CStr};
use std::fmt;
use std::time::{Duration, Instant};

use rdkafka::bindings as rdsys;
use rdkafka::config::ClientConfig;
use rdkafka::consumer::{BaseConsumer, CommitMode, Consumer};
use rdkafka::error::{KafkaError, RDKafkaErrorCode};
use rdkafka::message::{BorrowedMessage, Header, Message, OwnedHeaders};
use rdkafka::producer::{DeliveryFuture, FutureProducer, FutureRecord, Producer};
use rdkafka::util::Timeout;
use rdkafka::{Offset, TopicPartitionList};

use crate::config::Settings;
use crate::select::{handle, position_after, start_position, unfinished, Hdr, Outcome, Quarantined};

/// `client.id` of both clients, like the Java job.
pub const CLIENT_ID: &str = "oht-quarantine-replay";
const CALL_TIMEOUT: Duration = Duration::from_secs(30);
const POLL: Duration = Duration::from_millis(500);
/// Consecutive empty polls while records are still expected before the run gives up (retention deleting, ...).
const MAX_EMPTY_POLLS: u32 = 60;
/// Java producer `max.block.ms` (application.yaml): how long a send may wait for queue space.
const MAX_BLOCK: Duration = Duration::from_millis(5000);

/// Why a run failed. `describe` prints what the Java job logs (`QueueMonitor.describe`: class names only).
#[derive(Debug)]
pub enum Failure {
    /// `IllegalStateException`: topic missing, or no progress before the end snapshot.
    IllegalState(&'static str),
    /// Waiting for one ACK took longer than 30 s (`java.util.concurrent.TimeoutException`).
    AckTimeout,
    /// Client configuration rejected before anything was read (`ConfigException`).
    Config(String),
    Kafka(KafkaError),
}

impl Failure {
    pub fn describe(&self) -> String {
        match self {
            Failure::IllegalState(_) => "IllegalStateException".to_string(),
            // QueueMonitor.describe prints its own 5 s call timeout for every TimeoutException.
            Failure::AckTimeout => "TimeoutException(5000ms)".to_string(),
            Failure::Config(_) => "ConfigException".to_string(),
            Failure::Kafka(e) => format!("KafkaException({})", kafka_code(e)),
        }
    }
}

impl fmt::Display for Failure {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Failure::IllegalState(why) => write!(f, "IllegalStateException: {why}"),
            Failure::AckTimeout => write!(f, "TimeoutException: no ACK within {} ms", CALL_TIMEOUT.as_millis()),
            Failure::Config(why) => write!(f, "ConfigException: {why}"),
            Failure::Kafka(e) => write!(f, "KafkaException: {e}"),
        }
    }
}

/// Error code only: never a broker message that could quote record content.
fn kafka_code(e: &KafkaError) -> String {
    match e.rdkafka_error_code() {
        Some(code) => format!("{code:?}"),
        None => format!("{e:?}").chars().take(60).collect(),
    }
}

impl From<KafkaError> for Failure {
    fn from(e: KafkaError) -> Failure {
        Failure::Kafka(e)
    }
}

/// Java consumer: Boot consumer properties with the replay group, no auto commit, earliest, byte arrays,
/// `max.partition.fetch.bytes` = quarantine limit. `read_uncommitted` and topic auto-creation on metadata
/// requests are the Java client's defaults (librdkafka's differ).
pub fn consumer_config(s: &Settings) -> ClientConfig {
    let mut c = ClientConfig::new();
    c.set("bootstrap.servers", &s.bootstrap)
        .set("group.id", &s.group)
        .set("client.id", CLIENT_ID)
        .set("enable.auto.commit", "false")
        .set("enable.auto.offset.store", "false")
        .set("auto.offset.reset", "earliest")
        .set("max.partition.fetch.bytes", s.quarantine_max_message_bytes.to_string())
        .set("isolation.level", "read_uncommitted")
        .set("allow.auto.create.topics", "true");
    c
}

/// Java producer: application.yaml producer settings (acks=all, idempotent, zstd, request 10 s, delivery 15 s)
/// with `max.request.size` = quarantine limit, and the Java keyed partitioner (murmur2) so a record goes back
/// to the partition its key came from.
pub fn producer_config(s: &Settings) -> ClientConfig {
    let mut c = ClientConfig::new();
    c.set("bootstrap.servers", &s.bootstrap)
        .set("client.id", CLIENT_ID)
        .set("acks", "all")
        .set("enable.idempotence", "true")
        .set("compression.type", "zstd")
        .set("request.timeout.ms", "10000")
        .set("message.timeout.ms", "15000")
        .set("message.max.bytes", s.quarantine_max_message_bytes.to_string())
        .set("partitioner", "murmur2_random");
    c
}

/// One run. `dry_run`: count only; nothing is sent or committed (no producer is created).
pub async fn replay(s: &Settings, dry_run: bool) -> Result<Outcome, Failure> {
    if s.max_poll_records < 1 {
        return Err(Failure::Config("max.poll.records must be >= 1".into()));
    }
    let consumer: BaseConsumer = consumer_config(s).create()?;
    let producer: Option<FutureProducer> = if dry_run { None } else { Some(producer_config(s).create()?) };
    let result = run(s, &consumer, producer.as_ref(), dry_run).await;
    if let Some(p) = &producer {
        // Java closes the producer, which waits for every record already sent (also after a failure).
        let _ = p.flush(Timeout::Never);
    }
    result
}

async fn run(
    s: &Settings,
    consumer: &BaseConsumer,
    producer: Option<&FutureProducer>,
    dry_run: bool,
) -> Result<Outcome, Failure> {
    let qt = s.quarantine_topic.as_str();
    let mut counts = Outcome { dry_run, ..Outcome::default() };
    let metadata = consumer.fetch_metadata(Some(qt), CALL_TIMEOUT)?;
    let mut partitions: Vec<i32> = metadata
        .topics()
        .iter()
        .filter(|t| t.name() == qt)
        .flat_map(|t| t.partitions().iter().map(|p| p.id()))
        .collect();
    partitions.sort_unstable();
    if partitions.is_empty() {
        return Err(Failure::IllegalState("quarantine topic not found"));
    }
    // Same order as Java: end offsets, then log starts, then the group's commits.
    let mut ends = BTreeMap::new();
    for &p in &partitions {
        ends.insert(p, retrying(|t| consumer.fetch_watermarks(qt, p, t))?.1);
    }
    let mut starts = BTreeMap::new();
    for &p in &partitions {
        starts.insert(p, retrying(|t| consumer.fetch_watermarks(qt, p, t))?.0);
    }
    let mut ask = TopicPartitionList::new();
    for &p in &partitions {
        ask.add_partition(qt, p);
    }
    let committed = retrying(|t| consumer.committed_offsets(ask.clone(), t))?;

    let mut next = BTreeMap::new();
    let mut assignment = TopicPartitionList::new();
    for &p in &partitions {
        let commit = committed.find_partition(qt, p).and_then(|e| match e.offset() {
            Offset::Offset(o) => Some(o),
            _ => None,
        });
        let (from, expired) = start_position(commit, starts[&p]);
        counts.expired_before_replay += expired;
        if from < ends[&p] {
            assignment.add_partition_offset(qt, p, Offset::Offset(from))?;
        }
        next.insert(p, from);
        counts.from_offsets.insert(p, from);
        counts.to_offsets.insert(p, ends[&p]);
    }
    consumer.assign(&assignment)?;

    let mut seen = HashSet::new();
    let mut empty_polls = 0;
    while unfinished(&next, &ends) {
        let batch = poll_batch(consumer, s.max_poll_records as usize, |p| next.get(&p).zip(ends.get(&p)).is_none_or(|(n, e)| n >= e));
        if batch.is_empty() {
            empty_polls += 1;
            if empty_polls > MAX_EMPTY_POLLS {
                return Err(Failure::IllegalState("quarantine replay stalled before reaching the end offsets"));
            }
            continue;
        }
        empty_polls = 0;
        let mut by_partition: Vec<(i32, Vec<&BorrowedMessage<'_>>)> = Vec::new();
        for m in &batch {
            match by_partition.iter_mut().find(|(p, _)| *p == m.partition()) {
                Some((_, list)) => list.push(m),
                None => by_partition.push((m.partition(), vec![m])),
            }
        }
        let mut acks = Vec::new();
        let mut commit = TopicPartitionList::new();
        for (p, records) in &by_partition {
            let end = ends[p];
            for m in records {
                if m.offset() >= end {
                    break;
                }
                let headers = headers_of(m);
                let q = Quarantined { topic: m.topic(), partition: m.partition(), offset: m.offset(), headers: &headers };
                if let (Some(out), Some(producer)) = (handle(&q, &s.topic, &mut counts, &mut seen), producer) {
                    acks.push(send(producer, &out.topic, m, &out.headers));
                }
            }
            let position = position_after(records.last().map_or(-1, |m| m.offset()), end);
            next.insert(*p, position);
            commit.add_partition_offset(qt, *p, Offset::Offset(position))?;
            if position >= end {
                let mut done = TopicPartitionList::new();
                done.add_partition(qt, *p);
                consumer.pause(&done)?;
            }
        }
        if producer.is_some() {
            for ack in acks {
                match tokio::time::timeout(CALL_TIMEOUT, ack?).await {
                    Err(_) => return Err(Failure::AckTimeout),
                    Ok(Err(_)) => return Err(Failure::Kafka(KafkaError::Canceled)),
                    Ok(Ok(Err((e, _)))) => return Err(Failure::Kafka(e)),
                    Ok(Ok(Ok(_))) => {}
                }
            }
            retrying(|_| consumer.commit(&commit, CommitMode::Sync))?;
        }
    }
    Ok(counts)
}

/// Errors the Java client retries inside one call (coordinator moving or loading, leader election, transport).
fn retriable(e: &KafkaError) -> bool {
    use RDKafkaErrorCode::*;
    matches!(
        e.rdkafka_error_code(),
        Some(
            NotCoordinator
                | CoordinatorLoadInProgress
                | CoordinatorNotAvailable
                | LeaderNotAvailable
                | NotLeaderForPartition
                | RequestTimedOut
                | BrokerTransportFailure
                | NetworkException
                | RebalanceInProgress
        )
    )
}

/// Like a Java `committed` / `endOffsets` / `commitSync` call with a 30 s timeout: retriable errors are retried
/// until the timeout, then the last error is returned. `call` gets the time left.
fn retrying<T>(mut call: impl FnMut(Duration) -> Result<T, KafkaError>) -> Result<T, KafkaError> {
    let deadline = Instant::now() + CALL_TIMEOUT;
    loop {
        let left = deadline.saturating_duration_since(Instant::now());
        match call(left.max(Duration::from_millis(1))) {
            Err(e) if retriable(&e) && Instant::now() + Duration::from_millis(100) < deadline => {
                std::thread::sleep(Duration::from_millis(100));
            }
            result => return result,
        }
    }
}

/// Java `poll(500 ms)`: wait up to 500 ms for the first record, then take what is already fetched, up to
/// `max.poll.records`. Records of partitions that already reached their end are not returned (paused in Java).
fn poll_batch(consumer: &BaseConsumer, max: usize, finished: impl Fn(i32) -> bool) -> Vec<BorrowedMessage<'_>> {
    let deadline = Instant::now() + POLL;
    let mut batch = Vec::new();
    while batch.len() < max {
        let wait = if batch.is_empty() { deadline.saturating_duration_since(Instant::now()) } else { Duration::ZERO };
        match consumer.poll(wait) {
            Some(Ok(m)) => {
                if !finished(m.partition()) {
                    batch.push(m);
                }
            }
            Some(Err(e)) => eprintln!("quarantine replay: consumer error {}", kafka_code(&e)),
            None => break,
        }
        if batch.is_empty() && Instant::now() >= deadline {
            break;
        }
    }
    batch
}

/// Headers of a consumed record, read like the Java client: keys decoded as UTF-8 with U+FFFD for malformed
/// bytes (rdkafka's safe accessor panics on them), null values kept as null.
fn headers_of<'m>(m: &'m BorrowedMessage<'_>) -> Vec<Hdr<'m>> {
    let mut out = Vec::new();
    // SAFETY: the header list and every name/value pointer belong to the message, which outlives 'm.
    unsafe {
        let mut hdrs: *mut rdsys::rd_kafka_headers_t = std::ptr::null_mut();
        if rdsys::rd_kafka_message_headers(m.ptr(), &mut hdrs) != rdsys::rd_kafka_resp_err_t::RD_KAFKA_RESP_ERR_NO_ERROR {
            return out;
        }
        for idx in 0..rdsys::rd_kafka_header_cnt(hdrs) {
            let mut name: *const c_char = std::ptr::null();
            let mut value: *const c_void = std::ptr::null();
            let mut size = 0usize;
            let err = rdsys::rd_kafka_header_get_all(hdrs, idx, &mut name, &mut value, &mut size);
            if err != rdsys::rd_kafka_resp_err_t::RD_KAFKA_RESP_ERR_NO_ERROR {
                break;
            }
            let key: Cow<'m, str> = String::from_utf8_lossy(CStr::from_ptr(name).to_bytes());
            let value = (!value.is_null()).then(|| Cow::Borrowed(std::slice::from_raw_parts(value as *const u8, size)));
            out.push(Hdr { key, value });
        }
    }
    out
}

/// Original key and value bytes (null stays null), new headers, no partition and no timestamp: the partitioner
/// hashes the key back to its original partition and the producer stamps the replay time.
fn send(producer: &FutureProducer, topic: &str, m: &BorrowedMessage<'_>, headers: &[Hdr<'_>]) -> Result<DeliveryFuture, KafkaError> {
    let mut owned = OwnedHeaders::new_with_capacity(headers.len());
    for h in headers {
        owned = owned.insert(Header { key: h.key.as_ref(), value: h.value.as_deref() });
    }
    let mut record: FutureRecord<'_, [u8], [u8]> = FutureRecord::to(topic).headers(owned);
    if let Some(k) = m.key() {
        record = record.key(k);
    }
    if let Some(v) = m.payload() {
        record = record.payload(v);
    }
    let give_up = Instant::now() + MAX_BLOCK;
    loop {
        match producer.send_result(record) {
            Ok(ack) => return Ok(ack),
            Err((KafkaError::MessageProduction(RDKafkaErrorCode::QueueFull), back)) if Instant::now() < give_up => {
                record = back;
                std::thread::sleep(Duration::from_millis(10));
            }
            // Like a failed Java send future: kept in order and reported when its ACK is awaited.
            Err((e, _)) => return Err(e),
        }
    }
}
