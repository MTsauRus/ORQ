//! `LiveKafkaSource` (§6-2): reads the topic without group semantics. All partitions are assigned and nothing is
//! committed, so the store group's assignment, commits and lag are untouched.
//!
//! At start each partition is positioned with `offsetsForTimes(now - replay)` (end if none, or replay 0) to
//! rebuild the state from the recent past (§6-6); once every partition passed the end offset seen at start the hub
//! becomes READY. Setup failures retry with a 1 s -> x2 -> 10 s backoff.
//!
//! librdkafka needs a `group.id` for `assign()` and the consumer queue, so a unique one (`oht-live-<streamId>`)
//! is set; it never joins (no subscribe) and never commits (auto commit and offset store off).

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::thread::JoinHandle;
use std::time::Duration;

use oht_core::record::{decode, Decoded, LogEvent};
use rdkafka::config::ClientConfig;
use rdkafka::consumer::{BaseConsumer, Consumer};
use rdkafka::error::{KafkaError, RDKafkaErrorCode};
use rdkafka::message::Message;
use rdkafka::{Offset, TopicPartitionList};
use tokio::runtime::Handle;

use super::config::LiveProperties;
use super::hub::LiveHub;
use crate::java;

const META_TIMEOUT: Duration = Duration::from_secs(10);

pub struct LiveKafkaSource {
    running: Arc<AtomicBool>,
    thread: Option<JoinHandle<()>>,
}

impl LiveKafkaSource {
    /// Starts the consumer thread (`props.enabled` is checked by the caller).
    pub fn start(props: LiveProperties, hub: LiveHub, runtime: Handle) -> LiveKafkaSource {
        let running = Arc::new(AtomicBool::new(true));
        let r = running.clone();
        let thread = std::thread::Builder::new()
            .name("live-kafka".into())
            .spawn(move || run(&props, &hub, &runtime, &r))
            .expect("live-kafka thread");
        LiveKafkaSource { running, thread: Some(thread) }
    }

    /// Stops polling; the thread ends within one poll timeout (not joined: called from async shutdown).
    pub fn stop(&mut self) {
        self.running.store(false, Ordering::Release);
        self.thread.take();
    }
}

struct Session {
    consumer: BaseConsumer,
    /// Per index into `partitions`: end offset at start, next offset to read, end reached (partition EOF).
    partitions: Vec<i32>,
    end_at_start: Vec<i64>,
    next: Vec<i64>,
    eof: Vec<bool>,
}

impl Session {
    fn caught_up(&self) -> bool {
        (0..self.next.len()).all(|i| self.eof[i] || self.next[i] >= self.end_at_start[i])
    }
}

fn run(props: &LiveProperties, hub: &LiveHub, rt: &Handle, running: &AtomicBool) {
    let mut backoff = Duration::from_secs(1);
    let mut ready = false;
    while running.load(Ordering::Acquire) {
        let err = match open(props, hub) {
            Ok(mut s) => {
                backoff = Duration::from_secs(1);
                // Nothing to replay: ready at once.
                if !ready && s.caught_up() {
                    ready = true;
                    hub.mark_ready();
                }
                match consume(props, hub, rt, running, &mut s, &mut ready) {
                    Ok(()) => break,
                    Err(e) => e,
                }
            }
            Err(e) => e,
        };
        hub.source_healthy(false);
        oht_metrics::warn!("live consumer failed ({err}); retrying in {} ms", backoff.as_millis());
        let until = std::time::Instant::now() + backoff;
        while running.load(Ordering::Acquire) && std::time::Instant::now() < until {
            std::thread::sleep(Duration::from_millis(100));
        }
        backoff = (backoff * 2).min(Duration::from_secs(10));
    }
    oht_metrics::info!("live consumer stopped");
}

fn consumer_config(props: &LiveProperties, hub: &LiveHub) -> ClientConfig {
    let id = format!("oht-live-{}", hub.stream_id());
    let mut c = ClientConfig::new();
    c.set("bootstrap.servers", &props.bootstrap_servers)
        .set("client.id", &id)
        .set("group.id", &id)
        .set("enable.auto.commit", "false")
        .set("enable.auto.offset.store", "false")
        // The writer (ingest) creates the topic with its settings; a consumer must not auto-create it.
        .set("allow.auto.create.topics", "false")
        .set("enable.partition.eof", "true")
        .set("auto.offset.reset", "latest");
    c
}

/// Assigns every partition at the replay start; returns the session with the end offsets seen now.
fn open(props: &LiveProperties, hub: &LiveHub) -> Result<Session, String> {
    let consumer: BaseConsumer = consumer_config(props, hub).create().map_err(|e| format!("create: {e}"))?;
    let topic = props.topic.as_str();
    let meta = consumer.fetch_metadata(Some(topic), META_TIMEOUT).map_err(|e| format!("metadata: {e}"))?;
    let partitions: Vec<i32> = meta
        .topics()
        .iter()
        .filter(|t| t.name() == topic && t.error().is_none())
        .flat_map(|t| t.partitions().iter().map(|p| p.id()))
        .collect();
    if partitions.is_empty() {
        return Err(format!("topic has no partitions yet: {topic}"));
    }
    let mut ends = Vec::with_capacity(partitions.len());
    for &p in &partitions {
        let (_, high) = consumer.fetch_watermarks(topic, p, META_TIMEOUT).map_err(|e| format!("watermarks: {e}"))?;
        ends.push(high);
    }
    let mut start = ends.clone();
    if !props.replay.is_zero() {
        let from = java::epoch_millis(oht_core::time::Instant::now()) - props.replay.as_millis() as i64;
        let mut query = TopicPartitionList::new();
        for &p in &partitions {
            query.add_partition_offset(topic, p, Offset::Offset(from)).map_err(|e| format!("offsets: {e}"))?;
        }
        let found = consumer.offsets_for_times(query, META_TIMEOUT).map_err(|e| format!("offsetsForTimes: {e}"))?;
        for (i, &p) in partitions.iter().enumerate() {
            // A partition without a record after that time starts at its end.
            if let Some(Offset::Offset(o)) = found.find_partition(topic, p).map(|e| e.offset()) {
                start[i] = o;
            }
        }
    }
    let mut assign = TopicPartitionList::new();
    for (i, &p) in partitions.iter().enumerate() {
        assign.add_partition_offset(topic, p, Offset::Offset(start[i])).map_err(|e| format!("assign: {e}"))?;
    }
    consumer.assign(&assign).map_err(|e| format!("assign: {e}"))?;
    let behind: i64 = (0..partitions.len()).map(|i| (ends[i] - start[i]).max(0)).sum();
    oht_metrics::info!(
        "live consumer assigned {} partitions of {topic}; replay={}s records behind={behind}",
        partitions.len(),
        props.replay.as_secs()
    );
    let eof = vec![false; partitions.len()];
    Ok(Session { consumer, partitions, end_at_start: ends, next: start, eof })
}

/// Poll loop. `Ok` = stopped (or the hub is gone); `Err` = restart with backoff.
fn consume(
    props: &LiveProperties,
    hub: &LiveHub,
    rt: &Handle,
    running: &AtomicBool,
    s: &mut Session,
    ready: &mut bool,
) -> Result<(), String> {
    let mut last_poll_error: Option<String> = None;
    while running.load(Ordering::Acquire) {
        let mut batch: Vec<LogEvent> = Vec::new();
        let mut timeout = props.poll_timeout;
        while batch.len() < props.max_poll_records {
            let Some(r) = s.consumer.poll(timeout) else { break };
            timeout = Duration::ZERO;
            match r {
                Ok(m) => {
                    if let Some(i) = s.partitions.iter().position(|&p| p == m.partition()) {
                        s.next[i] = m.offset() + 1;
                    }
                    // Envelope defects are skipped (the store worker quarantines them).
                    if let Decoded::Valid(e) = decode(m.payload()) {
                        batch.push(e);
                    }
                }
                Err(KafkaError::PartitionEOF(p)) => {
                    if let Some(i) = s.partitions.iter().position(|&x| x == p) {
                        s.eof[i] = true;
                    }
                }
                Err(e) => {
                    if e.rdkafka_error_code() == Some(RDKafkaErrorCode::Fatal) {
                        return Err(format!("poll: {e}"));
                    }
                    // Like the Java consumer, a broker outage is retried inside the client, not a source failure.
                    let text = e.to_string();
                    if last_poll_error.as_deref() != Some(text.as_str()) {
                        oht_metrics::warn!("live consumer poll: {text}");
                    }
                    last_poll_error = Some(text);
                    break;
                }
            }
        }
        hub.source_healthy(true);
        if !batch.is_empty() {
            if !rt.block_on(hub.offer(batch)) {
                return Ok(());
            }
        }
        if !*ready && s.caught_up() {
            *ready = true;
            hub.mark_ready();
        }
    }
    Ok(())
}
