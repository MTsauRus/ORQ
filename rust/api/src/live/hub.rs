//! `LiveHub` (§5-3 atomicity): one tokio task exclusively owns [`LiveState`]. State apply, `streamSeq` +1, delta
//! publish, snapshot copy and subscriber registration all happen on that task, in the order the messages arrived,
//! so a snapshot is always "the state up to some delta boundary" and a new subscriber misses no later delta.
//!
//! - Delta: every `deltaInterval`, if events were collected: streamSeq +1, serialize once into a complete SSE event
//!   (`Bytes`), publish on a `broadcast` channel. Every connection writes the same buffer (refcount, no copy).
//! - Heartbeat: every `heartbeatInterval` while someone listens, with the last published delta number.
//! - Before ready (replaying) the state is built but no delta is published; the snapshot is 503 LIVE_WARMING_UP.
//! - A receiver more than `clientQueueSize` frames behind (`RecvError::Lagged`) is closed by its connection
//!   without a resync event (§4-6), like a full Java client queue.

use std::sync::atomic::{AtomicU64, AtomicU8, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use oht_core::record::LogEvent;
use tokio::sync::{broadcast, mpsc, oneshot, watch, OwnedSemaphorePermit, Semaphore};
use tokio::time::{interval_at, Instant as TokioInstant, MissedTickBehavior};

use super::body::{self, LiveEvent};
use super::config::LiveProperties;
use super::links::Links;
use super::state::LiveState;
use super::vehicle::VehicleSnapshot;
use crate::java;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u8)]
pub enum Source {
    /// Consumer off (`oht.live.enabled=false`).
    Disabled = 0,
    /// Starting or replaying.
    WarmingUp = 1,
    /// Live.
    Ready = 2,
    /// Consumption stopped after ready; the state is not trustworthy.
    Down = 3,
}

impl Source {
    fn of(v: u8) -> Source {
        match v {
            0 => Source::Disabled,
            1 => Source::WarmingUp,
            2 => Source::Ready,
            _ => Source::Down,
        }
    }
}

/// Values readable off the hub task (HTTP checks, gauges, the consumer's health transitions).
pub struct HubShared {
    pub stream_id: String,
    source: AtomicU8,
    stream_seq: AtomicU64,
    pub overflow_closed: AtomicU64,
    pub connections: AtomicUsize,
    vehicles: AtomicU64,
    received: AtomicU64,
    duplicates: AtomicU64,
    invalid: AtomicU64,
    unsupported: AtomicU64,
    suppressed_waits: AtomicU64,
}

impl HubShared {
    pub fn source(&self) -> Source {
        Source::of(self.source.load(Ordering::Acquire))
    }

    pub fn stream_seq(&self) -> u64 {
        self.stream_seq.load(Ordering::Acquire)
    }

    /// `sourceHealthy`: DOWN -> READY when healthy, READY -> DOWN when not; WARMING_UP and DISABLED stay.
    pub fn source_healthy(&self, healthy: bool) {
        let (from, to) = if healthy { (Source::Down, Source::Ready) } else { (Source::Ready, Source::Down) };
        if self.source.compare_exchange(from as u8, to as u8, Ordering::AcqRel, Ordering::Acquire).is_ok() {
            if healthy {
                oht_metrics::info!("live source recovered: streamId={}", self.stream_id);
            } else {
                oht_metrics::warn!("live source down: streamId={}", self.stream_id);
            }
        }
    }
}

/// The state copied on the hub task for one snapshot response; serialized by the request.
pub struct SnapshotCopy {
    pub stream_seq: u64,
    pub server_time: i64,
    pub vehicles: Vec<VehicleSnapshot>,
}

/// A new stream: its receiver and the first heartbeat, made in the same hub step.
pub struct Subscription {
    pub first: Bytes,
    pub frames: broadcast::Receiver<Bytes>,
}

enum Msg {
    Batch(Vec<LogEvent>, OwnedSemaphorePermit),
    Ready,
    Subscribe(oneshot::Sender<Subscription>),
    Snapshot(oneshot::Sender<SnapshotCopy>),
    Flush(oneshot::Sender<()>),
    Drain(oneshot::Sender<()>),
    Shutdown,
}

/// Handle to the hub task. Cheap to clone.
#[derive(Clone)]
pub struct LiveHub {
    pub shared: Arc<HubShared>,
    tx: mpsc::UnboundedSender<Msg>,
    handoff: Arc<Semaphore>,
}

/// `live-<8 hex>-<yyyyMMdd'T'HHmmss'Z'>` (UTC).
fn new_stream_id() -> String {
    use std::hash::{BuildHasher, Hasher};
    let now = oht_core::time::Instant::now();
    let mut h = std::collections::hash_map::RandomState::new().build_hasher();
    h.write_i64(now.secs);
    h.write_u32(now.nanos);
    let rnd = h.finish() as u32;
    let dt = chrono::DateTime::from_timestamp(now.secs, 0).expect("now");
    format!("live-{rnd:08x}-{}", dt.format("%Y%m%dT%H%M%SZ"))
}

fn now_ms() -> i64 {
    java::epoch_millis(oht_core::time::Instant::now())
}

impl LiveHub {
    /// Starts the hub task on the current runtime. `links` is read at start and whenever it changes.
    pub fn start(props: &LiveProperties, links: watch::Receiver<Links>) -> LiveHub {
        let shared = Arc::new(HubShared {
            stream_id: new_stream_id(),
            source: AtomicU8::new(if props.enabled { Source::WarmingUp } else { Source::Disabled } as u8),
            stream_seq: AtomicU64::new(0),
            overflow_closed: AtomicU64::new(0),
            connections: AtomicUsize::new(0),
            vehicles: AtomicU64::new(0),
            received: AtomicU64::new(0),
            duplicates: AtomicU64::new(0),
            invalid: AtomicU64::new(0),
            unsupported: AtomicU64::new(0),
            suppressed_waits: AtomicU64::new(0),
        });
        let (tx, rx) = mpsc::unbounded_channel();
        // tokio rounds the ring up to a power of two (256 stays 256).
        let (frames, _) = broadcast::channel(props.client_queue_size);
        let state = LiveState::new(props, links.borrow().clone());
        let task = HubTask { shared: shared.clone(), state, links, pending: Vec::new(), frames };
        tokio::spawn(task.run(rx, props.delta_interval, props.heartbeat_interval));
        oht_metrics::info!("live hub started: streamId={} source={:?}", shared.stream_id, shared.source());
        LiveHub { shared, tx, handoff: Arc::new(Semaphore::new(props.handoff_batches)) }
    }

    pub fn stream_id(&self) -> &str {
        &self.shared.stream_id
    }

    pub fn source(&self) -> Source {
        self.shared.source()
    }

    pub fn stream_seq(&self) -> u64 {
        self.shared.stream_seq()
    }

    /// Hands a batch to the hub; waits while `handoffBatches` batches are queued (consumer backpressure).
    /// `false` when the hub is gone.
    pub async fn offer(&self, batch: Vec<LogEvent>) -> bool {
        if batch.is_empty() {
            return !self.tx.is_closed();
        }
        let Ok(permit) = self.handoff.clone().acquire_owned().await else {
            return false;
        };
        self.tx.send(Msg::Batch(batch, permit)).is_ok()
    }

    /// Replay caught up; becomes READY after every batch offered before it is applied.
    pub fn mark_ready(&self) {
        let _ = self.tx.send(Msg::Ready);
    }

    pub fn source_healthy(&self, healthy: bool) {
        self.shared.source_healthy(healthy);
    }

    /// Registers a stream on the hub task; `None` when the hub is shutting down.
    pub async fn subscribe(&self) -> Option<Subscription> {
        let (tx, rx) = oneshot::channel();
        self.tx.send(Msg::Subscribe(tx)).ok()?;
        rx.await.ok()
    }

    /// The state copy for a snapshot; the caller checks [`Source`] first. `None` when shutting down.
    pub async fn snapshot(&self) -> Option<SnapshotCopy> {
        let (tx, rx) = oneshot::channel();
        self.tx.send(Msg::Snapshot(tx)).ok()?;
        rx.await.ok()
    }

    /// Tests and diagnostics: publishes the pending delta now.
    pub async fn flush_now(&self) {
        let (tx, rx) = oneshot::channel();
        if self.tx.send(Msg::Flush(tx)).is_ok() {
            let _ = rx.await;
        }
    }

    /// Tests and diagnostics: waits until every earlier message was handled.
    pub async fn drain(&self) {
        let (tx, rx) = oneshot::channel();
        if self.tx.send(Msg::Drain(tx)).is_ok() {
            let _ = rx.await;
        }
    }

    /// Stops the hub task: the broadcast sender drops, so every stream ends (server shutdown).
    pub fn shutdown(&self) {
        let _ = self.tx.send(Msg::Shutdown);
        self.handoff.close();
    }

    /// `oht.live.*` Micrometer gauges under their Prometheus names.
    pub fn register_metrics(&self) {
        let g = |name: &str, help: &str, f: fn(&HubShared) -> f64| {
            let s = self.shared.clone();
            oht_metrics::gauge(name, help, &[]).with_fn(&[], move || f(&s));
        };
        g("oht_live_vehicles", "vehicles known to the live hub", |s| s.vehicles.load(Ordering::Relaxed) as f64);
        g("oht_live_connections", "live position stream connections", |s| s.connections.load(Ordering::Relaxed) as f64);
        g("oht_live_stream_seq", "last published live delta number", |s| s.stream_seq.load(Ordering::Relaxed) as f64);
        g("oht_live_received", "records applied by the live hub", |s| s.received.load(Ordering::Relaxed) as f64);
        g("oht_live_duplicates", "retransmitted records dropped by identity", |s| s.duplicates.load(Ordering::Relaxed) as f64);
        g("oht_live_invalid", "position records with a required field defect", |s| s.invalid.load(Ordering::Relaxed) as f64);
        g("oht_live_unsupported", "out-of-contract kinds not sent (MOT/HALT)", |s| s.unsupported.load(Ordering::Relaxed) as f64);
        g("oht_live_suppressed_waits", "old pass-waits dropped by D3", |s| s.suppressed_waits.load(Ordering::Relaxed) as f64);
        g("oht_live_overflow_closed", "slow live streams closed on queue overflow", |s| s.overflow_closed.load(Ordering::Relaxed) as f64);
    }
}

struct HubTask {
    shared: Arc<HubShared>,
    state: LiveState,
    links: watch::Receiver<Links>,
    pending: Vec<Arc<LiveEvent>>,
    frames: broadcast::Sender<Bytes>,
}

impl HubTask {
    async fn run(mut self, mut rx: mpsc::UnboundedReceiver<Msg>, delta: Duration, heartbeat: Duration) {
        let start = TokioInstant::now();
        let mut delta_tick = interval_at(start + delta, delta);
        delta_tick.set_missed_tick_behavior(MissedTickBehavior::Delay);
        let mut heartbeat_tick = interval_at(start + heartbeat, heartbeat);
        heartbeat_tick.set_missed_tick_behavior(MissedTickBehavior::Delay);
        loop {
            tokio::select! {
                msg = rx.recv() => match msg {
                    None | Some(Msg::Shutdown) => break,
                    Some(m) => self.handle(m),
                },
                _ = delta_tick.tick() => self.flush(),
                _ = heartbeat_tick.tick() => {
                    if self.frames.receiver_count() > 0 {
                        let _ = self.frames.send(self.heartbeat());
                    }
                }
            }
        }
        oht_metrics::info!("live hub stopped: streamId={}", self.shared.stream_id);
    }

    fn handle(&mut self, msg: Msg) {
        match msg {
            Msg::Batch(batch, permit) => {
                self.apply(&batch);
                drop(permit);
            }
            Msg::Ready => {
                if self.shared.source() != Source::Ready {
                    self.shared.source.store(Source::Ready as u8, Ordering::Release);
                    let s = &self.state;
                    oht_metrics::info!(
                        "live hub ready: streamId={} vehicles={} received={} duplicates={} invalid={} suppressedWaits={}",
                        self.shared.stream_id, s.vehicle_count(), s.received, s.duplicates, s.invalid, s.suppressed_waits
                    );
                }
            }
            Msg::Subscribe(reply) => {
                let frames = self.frames.subscribe();
                let _ = reply.send(Subscription { first: self.heartbeat(), frames });
            }
            Msg::Snapshot(reply) => {
                let now = now_ms();
                let _ = reply.send(SnapshotCopy {
                    stream_seq: self.shared.stream_seq(),
                    server_time: now,
                    vehicles: self.state.snapshot_vehicles(now),
                });
            }
            Msg::Flush(reply) => {
                self.flush();
                let _ = reply.send(());
            }
            Msg::Drain(reply) => {
                let _ = reply.send(());
            }
            Msg::Shutdown => {}
        }
    }

    fn apply(&mut self, batch: &[LogEvent]) {
        if self.links.has_changed().unwrap_or(false) {
            self.state.links = self.links.borrow_and_update().clone();
        }
        let now = now_ms();
        let publish = matches!(self.shared.source(), Source::Ready | Source::Down);
        for log in batch {
            if let Some(e) = self.state.apply(log, now) {
                if publish {
                    self.pending.push(e);
                }
            }
        }
        let s = &self.state;
        let sh = &self.shared;
        sh.vehicles.store(s.vehicle_count() as u64, Ordering::Relaxed);
        sh.received.store(s.received, Ordering::Relaxed);
        sh.duplicates.store(s.duplicates, Ordering::Relaxed);
        sh.invalid.store(s.invalid, Ordering::Relaxed);
        sh.unsupported.store(s.unsupported, Ordering::Relaxed);
        sh.suppressed_waits.store(s.suppressed_waits, Ordering::Relaxed);
    }

    fn flush(&mut self) {
        if self.pending.is_empty() {
            return;
        }
        let cap = self.pending.len().min(4096);
        let events = std::mem::replace(&mut self.pending, Vec::with_capacity(cap));
        let seq = self.shared.stream_seq.fetch_add(1, Ordering::AcqRel) + 1;
        let size: usize = events.iter().map(|e| e.wire_json().len() + 1).sum();
        let mut out = Vec::with_capacity(size + 160);
        out.extend_from_slice(b"event:delta\ndata:");
        self.head(&mut out, "delta", seq, now_ms());
        out.extend_from_slice(b",\"events\":[");
        for (i, e) in events.iter().enumerate() {
            if i > 0 {
                out.push(b',');
            }
            out.extend_from_slice(e.wire_json());
        }
        out.extend_from_slice(b"]}\n\n");
        // No receiver is fine: the number is used anyway, like Java.
        let _ = self.frames.send(Bytes::from(out));
    }

    fn heartbeat(&self) -> Bytes {
        let mut out = Vec::with_capacity(128);
        out.extend_from_slice(b"event:heartbeat\ndata:");
        self.head(&mut out, "heartbeat", self.shared.stream_seq(), now_ms());
        out.extend_from_slice(b"}\n\n");
        Bytes::from(out)
    }

    /// `{"type":..,"streamId":..,"streamSeq":..,"serverTime":..` (object left open).
    fn head(&self, out: &mut Vec<u8>, kind: &str, seq: u64, server_time: i64) {
        out.extend_from_slice(b"{\"type\":");
        body::write_str(out, kind);
        body::field_str(out, "streamId", Some(&self.shared.stream_id));
        body::field_i64(out, "streamSeq", seq as i64);
        body::field_i64(out, "serverTime", server_time);
    }
}

/// Snapshot JSON (`{"type":"snapshot",...,"vehicles":[LiveWireVehicle...]}`).
pub fn snapshot_json(stream_id: &str, copy: &SnapshotCopy) -> Vec<u8> {
    let mut out = Vec::with_capacity(256 + copy.vehicles.len() * 512);
    out.extend_from_slice(b"{\"type\":\"snapshot\"");
    body::field_str(&mut out, "streamId", Some(stream_id));
    body::field_i64(&mut out, "streamSeq", copy.stream_seq as i64);
    body::field_i64(&mut out, "serverTime", copy.server_time);
    out.extend_from_slice(b",\"vehicles\":[");
    for (i, v) in copy.vehicles.iter().enumerate() {
        if i > 0 {
            out.push(b',');
        }
        out.extend_from_slice(b"{\"deviceId\":");
        body::write_str(&mut out, &v.device_id);
        body::field_i64(&mut out, "seq", v.seq);
        body::field_i64(&mut out, "lastEventTime", v.last_event_time);
        out.extend_from_slice(b",\"events\":[");
        for (j, e) in v.events.iter().enumerate() {
            if j > 0 {
                out.push(b',');
            }
            out.extend_from_slice(e.wire_json());
        }
        out.extend_from_slice(b"]}");
    }
    out.extend_from_slice(b"]}");
    out
}
