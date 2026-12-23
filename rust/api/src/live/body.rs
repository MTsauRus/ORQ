//! `LiveBody` / `LiveEvent` (contract v0.2 `LiveWireEvent`) and a small JSON writer that produces the bytes Jackson
//! writes for the Java `LinkedHashMap` wire shapes: field order as put, explicit nulls, `LiveBody.num` numbers.

use std::io::Write as _;
use std::sync::{Arc, OnceLock};

use crate::java;

/// Kind-specific fields (contract v0.2 §2-2). Nulls that belong to a kind are written as `null`.
#[derive(Clone, Debug, PartialEq)]
pub enum LiveBody {
    Status { at_point: i32, ahead_point: Option<i32>, remain_mm: Option<f64>, speed_mm_s: Option<f64>, goal_point: Option<i32> },
    Through { edge_id: i32, src_point: i32, dst_point: i32 },
    Arrival { node: i32 },
    AtNode { node: i32 },
    Go { src_point: i32, dst_point: i32, stop_node: Option<i32> },
    Path { nodes: Vec<i32> },
    PassWait { edge_id: i32, node: i32, by: String, holder: Option<String>, zcu: Option<String> },
    PassOk { edge_id: i32, node: i32, held_ms: Option<f64> },
    /// MOT/HALT: not sent (the front-end calculator does not use it); kept for the conversion parity check.
    Pause { phase: String, reason: Option<String> },
    /// A record without position (no-receive detection); merged per vehicle by the server.
    Heard,
}

impl LiveBody {
    pub fn kind(&self) -> &'static str {
        match self {
            LiveBody::Status { .. } => "status",
            LiveBody::Through { .. } => "through",
            LiveBody::Arrival { .. } => "arrival",
            LiveBody::AtNode { .. } => "at-node",
            LiveBody::Go { .. } => "go",
            LiveBody::Path { .. } => "path",
            LiveBody::PassWait { .. } => "pass-wait",
            LiveBody::PassOk { .. } => "pass-ok",
            LiveBody::Pause { .. } => "pause",
            LiveBody::Heard => "heard",
        }
    }

    /// False for pause and heard (`LiveBody.sendable()`).
    pub fn sendable(&self) -> bool {
        !matches!(self, LiveBody::Pause { .. } | LiveBody::Heard)
    }

    /// `body.writeTo(out)`: `,"field":value` for each kind field, in Java put order.
    fn write_fields(&self, out: &mut Vec<u8>) {
        match self {
            LiveBody::Status { at_point, ahead_point, remain_mm, speed_mm_s, goal_point } => {
                field_int(out, "curNode", Some(*at_point));
                field_int(out, "nextNode", *ahead_point);
                field_num(out, "remainMm", *remain_mm);
                field_num(out, "speedMmS", *speed_mm_s);
                field_int(out, "destNode", *goal_point);
            }
            LiveBody::Through { edge_id, src_point, dst_point } => {
                field_int(out, "linkId", Some(*edge_id));
                field_int(out, "fromNode", Some(*src_point));
                field_int(out, "toNode", Some(*dst_point));
            }
            LiveBody::Arrival { node } | LiveBody::AtNode { node } => field_int(out, "node", Some(*node)),
            LiveBody::Go { src_point, dst_point, stop_node } => {
                field_int(out, "fromNode", Some(*src_point));
                field_int(out, "toNode", Some(*dst_point));
                field_int(out, "stopNode", *stop_node);
            }
            LiveBody::Path { nodes } => {
                key(out, "nodes");
                out.push(b'[');
                for (i, n) in nodes.iter().enumerate() {
                    if i > 0 {
                        out.push(b',');
                    }
                    write_i64(out, *n as i64);
                }
                out.push(b']');
            }
            LiveBody::PassWait { edge_id, node, by, holder, zcu } => {
                field_int(out, "linkId", Some(*edge_id));
                field_int(out, "node", Some(*node));
                field_str(out, "by", Some(by));
                field_str(out, "holder", holder.as_deref());
                field_str(out, "zcu", zcu.as_deref());
            }
            LiveBody::PassOk { edge_id, node, held_ms } => {
                field_int(out, "linkId", Some(*edge_id));
                field_int(out, "node", Some(*node));
                field_num(out, "waitMs", *held_ms);
            }
            LiveBody::Pause { phase, reason } => {
                field_str(out, "phase", Some(phase));
                field_str(out, "reason", reason.as_deref());
            }
            LiveBody::Heard => {}
        }
    }
}

/// One stream / snapshot event. The wire JSON is built at most once and shared by every delta and snapshot.
#[derive(Debug)]
pub struct LiveEvent {
    /// Source identity `device_id|source|offset` (Q8).
    pub event_id: String,
    pub device_id: Arc<str>,
    /// Per-vehicle sequence, 1.. without gaps within a streamId (sent events only).
    pub seq: i64,
    /// Log event time, UTC epoch ms.
    pub event_time: i64,
    /// `log_type` (SIDEA, SIDEB ...).
    pub source: Option<String>,
    pub body: LiveBody,
    json: OnceLock<Box<[u8]>>,
}

impl LiveEvent {
    pub fn new(event_id: String, device_id: Arc<str>, seq: i64, event_time: i64, source: Option<String>, body: LiveBody) -> LiveEvent {
        LiveEvent { event_id, device_id, seq, event_time, source, body, json: OnceLock::new() }
    }

    pub fn kind(&self) -> &'static str {
        self.body.kind()
    }

    /// `mapper.writeValueAsString(e.wire())`.
    pub fn wire_json(&self) -> &[u8] {
        self.json.get_or_init(|| {
            let mut out = Vec::with_capacity(192);
            out.extend_from_slice(b"{\"eventId\":");
            write_str(&mut out, &self.event_id);
            field_str(&mut out, "deviceId", Some(&self.device_id));
            field_i64(&mut out, "seq", self.seq);
            field_i64(&mut out, "eventTime", self.event_time);
            field_str(&mut out, "source", self.source.as_deref());
            field_str(&mut out, "kind", Some(self.body.kind()));
            self.body.write_fields(&mut out);
            out.push(b'}');
            out.into_boxed_slice()
        })
    }
}

// ---------- JSON writer (Jackson default output) ----------

const HEX: &[u8; 16] = b"0123456789ABCDEF";

/// A JSON string as Jackson writes it: `"` and `\` escaped, `\b \t \n \f \r`, other control characters as
/// `\u00XX` (upper-case hex); `/`, DEL and non-ASCII (U+2028 included) stay raw UTF-8.
pub fn write_str(out: &mut Vec<u8>, s: &str) {
    out.push(b'"');
    let bytes = s.as_bytes();
    let mut start = 0;
    for (i, &b) in bytes.iter().enumerate() {
        let esc: &[u8] = match b {
            b'"' => b"\\\"",
            b'\\' => b"\\\\",
            0x08 => b"\\b",
            0x09 => b"\\t",
            0x0A => b"\\n",
            0x0C => b"\\f",
            0x0D => b"\\r",
            0x00..=0x1F => {
                out.extend_from_slice(&bytes[start..i]);
                out.extend_from_slice(&[b'\\', b'u', b'0', b'0', HEX[(b >> 4) as usize], HEX[(b & 15) as usize]]);
                start = i + 1;
                continue;
            }
            _ => continue,
        };
        out.extend_from_slice(&bytes[start..i]);
        out.extend_from_slice(esc);
        start = i + 1;
    }
    out.extend_from_slice(&bytes[start..]);
    out.push(b'"');
}

pub fn write_i64(out: &mut Vec<u8>, v: i64) {
    let _ = write!(out, "{v}");
}

/// `LiveBody.num`: an integral value below 9e15 is written as a long, anything else as `Double.toString`.
pub fn write_num(out: &mut Vec<u8>, v: f64) {
    if v.fract() == 0.0 && v.abs() < 9.0e15 {
        write_i64(out, v as i64);
    } else {
        out.extend_from_slice(java::double_to_string(v).as_bytes());
    }
}

/// `,"name":`
pub fn key(out: &mut Vec<u8>, name: &str) {
    out.extend_from_slice(b",\"");
    out.extend_from_slice(name.as_bytes());
    out.extend_from_slice(b"\":");
}

pub fn field_i64(out: &mut Vec<u8>, name: &str, v: i64) {
    key(out, name);
    write_i64(out, v);
}

fn field_int(out: &mut Vec<u8>, name: &str, v: Option<i32>) {
    key(out, name);
    match v {
        Some(v) => write_i64(out, v as i64),
        None => out.extend_from_slice(b"null"),
    }
}

fn field_num(out: &mut Vec<u8>, name: &str, v: Option<f64>) {
    key(out, name);
    match v {
        Some(v) => write_num(out, v),
        None => out.extend_from_slice(b"null"),
    }
}

pub fn field_str(out: &mut Vec<u8>, name: &str, v: Option<&str>) {
    key(out, name);
    match v {
        Some(s) => write_str(out, s),
        None => out.extend_from_slice(b"null"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn s(v: &str) -> String {
        let mut out = Vec::new();
        write_str(&mut out, v);
        String::from_utf8(out).unwrap()
    }

    #[test]
    fn strings_escape_like_jackson_3() {
        // Same input as a Jackson 3.1.5 JsonMapper run: "a/b\"c\\d\n\t\b\f\r\u0001\u001f\u007f한 😀</".
        assert_eq!(
            s("a/b\"c\\d\n\t\u{8}\u{c}\r\u{1}\u{1f}\u{7f}한\u{2028}😀</"),
            "\"a/b\\\"c\\\\d\\n\\t\\b\\f\\r\\u0001\\u001F\u{7f}한\u{2028}😀</\""
        );
    }

    #[test]
    fn numbers_follow_live_body_num() {
        let n = |v: f64| {
            let mut out = Vec::new();
            write_num(&mut out, v);
            String::from_utf8(out).unwrap()
        };
        assert_eq!(n(812.0), "812");
        assert_eq!(n(-0.0), "0");
        assert_eq!(n(12.5), "12.5");
        assert_eq!(n(9.0e15), "9.0E15");
        assert_eq!(n(1.0e20), "1.0E20");
        assert_eq!(n(1e-5), "1.0E-5");
    }

    #[test]
    fn event_wire_order_and_nulls() {
        let e = LiveEvent::new(
            "OHT-0001|run/a.jsonl|10".into(),
            "OHT-0001".into(),
            1,
            1_900_000_000_000,
            Some("SIDEA".into()),
            LiveBody::Status { at_point: 1, ahead_point: Some(2), remain_mm: Some(10.0), speed_mm_s: Some(0.5), goal_point: None },
        );
        assert_eq!(
            std::str::from_utf8(e.wire_json()).unwrap(),
            r#"{"eventId":"OHT-0001|run/a.jsonl|10","deviceId":"OHT-0001","seq":1,"eventTime":1900000000000,"source":"SIDEA","kind":"status","curNode":1,"nextNode":2,"remainMm":10,"speedMmS":0.5,"destNode":null}"#
        );
        let h = LiveEvent::new("x|y|1".into(), "x".into(), 2, 5, None, LiveBody::Heard);
        assert_eq!(
            std::str::from_utf8(h.wire_json()).unwrap(),
            r#"{"eventId":"x|y|1","deviceId":"x","seq":2,"eventTime":5,"source":null,"kind":"heard"}"#
        );
    }
}
