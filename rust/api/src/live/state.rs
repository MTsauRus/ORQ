//! `LiveState`: every vehicle's initial state plus conversion, dedup and sequencing. Hub task only.
//!
//! Per record (same order as the shared vectors' reference `toWire.ts`):
//! 1. the same source line (device_id, source, offset) again is not sent (§6-3);
//! 2. normalize; defects and out-of-contract kinds (MOT/HALT) are not sent (D4) but count as heard;
//! 3. unrelated records and status without a position become `heard`, merged to one per vehicle per
//!    `heardInterval` (0 = no merging, the vectors' baseline);
//! 4. D3: an old wait after a pass-ok on the same node is not sent;
//! 5. only sent events take a per-vehicle seq.
//!
//! Vehicles are never removed within a streamId (§5-2 8b); only a restart (new streamId) clears them.

use std::collections::HashMap;
use std::sync::Arc;

use oht_core::record::LogEvent;

use super::body::{LiveBody, LiveEvent};
use super::config::LiveProperties;
use super::links::Links;
use super::normalize::{normalize, Normalized};
use super::vehicle::{VehicleSnapshot, VehicleState};
use crate::java;

pub struct LiveState {
    go_keep: usize,
    dedupe_ring: usize,
    heard_interval_ms: i64,
    command_valid_ms: i64,
    pub links: Links,
    index: HashMap<String, usize>,
    /// Insertion order (snapshot order; Java uses HashMap order, which the contract leaves open).
    vehicles: Vec<VehicleState>,
    pub received: u64,
    pub duplicates: u64,
    pub invalid: u64,
    /// Out-of-contract kinds not sent (MOT/HALT).
    pub unsupported: u64,
    /// Old waits dropped by D3.
    pub suppressed_waits: u64,
}

impl LiveState {
    pub fn new(props: &LiveProperties, links: Links) -> LiveState {
        LiveState {
            go_keep: props.go_keep,
            dedupe_ring: props.dedupe_ring,
            heard_interval_ms: props.heard_interval.as_millis() as i64,
            command_valid_ms: props.command_valid.as_millis() as i64,
            links,
            index: HashMap::new(),
            vehicles: Vec::new(),
            received: 0,
            duplicates: 0,
            invalid: 0,
            unsupported: 0,
            suppressed_waits: 0,
        }
    }

    pub fn vehicle_count(&self) -> usize {
        self.vehicles.len()
    }

    fn vehicle(&mut self, device_id: &str) -> usize {
        if let Some(&i) = self.index.get(device_id) {
            return i;
        }
        let i = self.vehicles.len();
        self.vehicles.push(VehicleState::new(Arc::from(device_id), self.go_keep, self.dedupe_ring));
        self.index.insert(device_id.to_string(), i);
        i
    }

    /// Applies one record; returns the event to stream, or `None` (duplicate, defect, out of contract, D3,
    /// merged heard, unrelated). `now_ms` is the server time used for heard merging.
    pub fn apply(&mut self, log: &LogEvent, now_ms: i64) -> Option<Arc<LiveEvent>> {
        self.received += 1;
        let at = self.vehicle(&log.device_id);
        let t = java::epoch_millis(log.event_time);
        let v = &mut self.vehicles[at];
        if v.seen(&log.source, log.offset) {
            self.duplicates += 1;
            v.heard(t);
            return None;
        }
        match normalize(log.event_group.as_deref(), log.event_name.as_deref(), log.data_json.as_deref()) {
            Normalized::Invalid(_) => {
                self.invalid += 1;
                v.heard(t);
                None
            }
            Normalized::Event(body) if !body.sendable() => {
                self.unsupported += 1;
                v.heard(t);
                None
            }
            Normalized::Event(body) => {
                if v.suppressed(&body, t) {
                    self.suppressed_waits += 1;
                    v.heard(t);
                    return None;
                }
                let e = v.accept(event_id(log), t, log.log_type.clone(), body, &self.links);
                v.last_sent_wall_ms = now_ms;
                Some(e)
            }
            Normalized::Heard | Normalized::Unrelated => {
                v.heard(t);
                let interval = self.heard_interval_ms;
                let due = interval <= 0 || v.last_sent_wall_ms == i64::MIN || now_ms - v.last_sent_wall_ms >= interval;
                if !due {
                    return None;
                }
                let e = v.accept(event_id(log), t, log.log_type.clone(), LiveBody::Heard, &self.links);
                v.last_sent_wall_ms = now_ms;
                Some(e)
            }
        }
    }

    /// Snapshot `vehicles` (vehicles that sent at least one event).
    pub fn snapshot_vehicles(&self, server_time: i64) -> Vec<VehicleSnapshot> {
        self.vehicles.iter().filter(|v| v.seq > 0).map(|v| v.snapshot(server_time, self.command_valid_ms)).collect()
    }
}

pub fn event_id(log: &LogEvent) -> String {
    let mut s = String::with_capacity(log.device_id.len() + log.source.len() + 22);
    s.push_str(&log.device_id);
    s.push('|');
    s.push_str(&log.source);
    s.push('|');
    s.push_str(&log.offset.to_string());
    s
}
