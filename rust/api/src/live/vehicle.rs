//! `VehicleState`: one vehicle's initial state (for the snapshot) and its sequence. Hub task only.
//!
//! Snapshot events (§3-4): last status, the last position observation after it (through, arrival, at-node), the open
//! pass-wait, go commands of branches not yet used (last N, within the validity window) and the last path (within
//! the window), in (eventTime, seq) order. Closing waits and dropping go commands follows the front-end calculator.
//! - D1: the go from node X is dropped only when the vehicle leaves X (`through.fromNode = X`, or a status on a link
//!   leaving X: `nextNode != curNode = X` and `0 <= remainMm <= link length`; without a map, "remainMm present").
//! - D3: a pass-wait at or before the time of an earlier pass-ok on the same node is not sent; reaching or passing
//!   the node clears that memory.

use std::sync::Arc;

use super::body::{LiveBody, LiveEvent};
use super::dedup::LiveDedup;
use super::links::{self, Links};

pub struct VehicleState {
    pub device_id: Arc<str>,
    go_keep: usize,
    dedup: LiveDedup,
    pub seq: i64,
    /// Last log event time (heard and unsent records included).
    pub last_event_time: i64,
    /// Server wall time of the last sent event (heard included): heard merging.
    pub last_sent_wall_ms: i64,
    last_status: Option<Arc<LiveEvent>>,
    last_pos: Option<Arc<LiveEvent>>,
    open_wait: Option<(i32, Arc<LiveEvent>)>,
    last_path: Option<Arc<LiveEvent>>,
    /// From node -> go, oldest first.
    go_by_from: Vec<(i32, Arc<LiveEvent>)>,
    /// D3: node -> event time of the last pass-ok sent.
    pass_ok_at: Vec<(i32, i64)>,
}

/// A copy of one vehicle for the snapshot (made on the hub task, serialized by the request).
pub struct VehicleSnapshot {
    pub device_id: Arc<str>,
    pub seq: i64,
    pub last_event_time: i64,
    pub events: Vec<Arc<LiveEvent>>,
}

impl VehicleState {
    pub fn new(device_id: Arc<str>, go_keep: usize, dedupe_ring: usize) -> VehicleState {
        VehicleState {
            device_id,
            go_keep,
            dedup: LiveDedup::new(dedupe_ring),
            seq: 0,
            last_event_time: i64::MIN,
            last_sent_wall_ms: i64::MIN,
            last_status: None,
            last_pos: None,
            open_wait: None,
            last_path: None,
            go_by_from: Vec::new(),
            pass_ok_at: Vec::new(),
        }
    }

    pub fn seen(&mut self, source: &str, offset: i64) -> bool {
        self.dedup.seen(source, offset)
    }

    pub fn heard(&mut self, event_time: i64) {
        if event_time > self.last_event_time {
            self.last_event_time = event_time;
        }
    }

    /// D3: true if this event must not be sent (an old wait after a pass-ok on the same node).
    pub fn suppressed(&self, body: &LiveBody, event_time: i64) -> bool {
        match body {
            LiveBody::PassWait { node, .. } => self.pass_ok_at.iter().any(|(n, ok)| n == node && event_time <= *ok),
            _ => false,
        }
    }

    /// Takes the next sequence number and updates the initial state.
    pub fn accept(&mut self, event_id: String, event_time: i64, source: Option<String>, body: LiveBody, links: &Links) -> Arc<LiveEvent> {
        self.seq += 1;
        let e = Arc::new(LiveEvent::new(event_id, self.device_id.clone(), self.seq, event_time, source, body));
        self.heard(event_time);
        match &e.body {
            LiveBody::Status { at_point, ahead_point, remain_mm, .. } => {
                self.last_status = Some(e.clone());
                self.last_pos = None;
                if on_link_from_cur(*at_point, *ahead_point, *remain_mm, links) {
                    self.remove_go(*at_point);
                }
                self.close_wait_if(*at_point);
                self.clear_pass_ok(*at_point);
            }
            LiveBody::Through { src_point, dst_point, .. } => {
                self.last_pos = Some(e.clone());
                self.remove_go(*src_point);
                self.close_wait_if(*dst_point);
                self.close_wait_if(*src_point);
                self.clear_pass_ok(*dst_point);
            }
            LiveBody::Arrival { node } | LiveBody::AtNode { node } => {
                self.last_pos = Some(e.clone());
                self.close_wait_if(*node);
                self.clear_pass_ok(*node);
            }
            LiveBody::PassWait { node, .. } => self.open_wait = Some((*node, e.clone())),
            LiveBody::PassOk { node, .. } => {
                match self.pass_ok_at.iter_mut().find(|(n, _)| n == node) {
                    Some(slot) => slot.1 = event_time,
                    None => self.pass_ok_at.push((*node, event_time)),
                }
                self.close_wait_if(*node);
            }
            LiveBody::Go { src_point, .. } => {
                self.remove_go(*src_point);
                self.go_by_from.push((*src_point, e.clone()));
                if self.go_by_from.len() > self.go_keep {
                    self.go_by_from.remove(0);
                }
            }
            LiveBody::Path { .. } => self.last_path = Some(e.clone()),
            // Unsent kinds never get here; heard is a receive record only.
            LiveBody::Pause { .. } | LiveBody::Heard => {}
        }
        e
    }

    fn remove_go(&mut self, from: i32) {
        self.go_by_from.retain(|(f, _)| *f != from);
    }

    fn close_wait_if(&mut self, node: i32) {
        if self.open_wait.as_ref().is_some_and(|(n, _)| *n == node) {
            self.open_wait = None;
        }
    }

    fn clear_pass_ok(&mut self, node: i32) {
        self.pass_ok_at.retain(|(n, _)| *n != node);
    }

    /// The snapshot copy of this vehicle (`LiveWireVehicle`): go and path outside the validity window are left out.
    pub fn snapshot(&self, server_time: i64, command_valid_ms: i64) -> VehicleSnapshot {
        let mut picked: Vec<Arc<LiveEvent>> = Vec::with_capacity(self.go_by_from.len() + 4);
        for (_, g) in &self.go_by_from {
            if server_time - g.event_time <= command_valid_ms {
                picked.push(g.clone());
            }
        }
        if let Some(p) = &self.last_path {
            if server_time - p.event_time <= command_valid_ms {
                picked.push(p.clone());
            }
        }
        picked.extend(self.last_status.iter().cloned());
        picked.extend(self.last_pos.iter().cloned());
        picked.extend(self.open_wait.iter().map(|(_, e)| e.clone()));
        picked.sort_by_key(|e| (e.event_time, e.seq));
        VehicleSnapshot {
            device_id: self.device_id.clone(),
            seq: self.seq,
            last_event_time: if self.last_event_time == i64::MIN { 0 } else { self.last_event_time },
            events: picked,
        }
    }
}

/// D1: a status on a link leaving `cur` (front-end placeOf). Without a map only `remainMm` is checked.
fn on_link_from_cur(cur: i32, next: Option<i32>, remain: Option<f64>, links: &Links) -> bool {
    let (Some(next), Some(remain)) = (next, remain) else {
        return false;
    };
    if next == cur || remain < 0.0 {
        return false;
    }
    match links {
        None => true,
        Some(table) => match table.get(&links::key(cur, next)) {
            Some(&len) => len >= 0 && remain <= len as f64,
            None => false,
        },
    }
}
