//! `LiveNormalizer`: one log record (event_group, event_name, data_json) -> position event. The rule source is the
//! front-end `normalize.ts` `normalizeRecord`; `backend/src/test/resources/live/normalize-cases.json` checks parity.
//!
//! Node and link numbers are positive integers only (0, negatives, fractions and strings are absent values).

use serde_json::{Map, Value};

use super::body::LiveBody;
use crate::json;
use oht_core::schema;

#[derive(Clone, Debug, PartialEq)]
pub enum Normalized {
    /// Position, command or status event (pause included; whether it is sent is `LiveBody::sendable`).
    Event(LiveBody),
    /// Position-related event without a position (receive only).
    Heard,
    /// Not position-related.
    Unrelated,
    /// Position-related event with a required field defect; the reason is the field name.
    Invalid(&'static str),
}

/// The seven position-related kinds; everything else is `Unrelated` without looking at data (SRV-215 tap filter).
/// Shared with the ingest live tap (SRV-220).
pub use oht_core::live::is_positional;

pub fn normalize(event_group: Option<&str>, event_name: Option<&str>, data_json: Option<&str>) -> Normalized {
    if !is_positional(event_group, event_name) {
        return Normalized::Unrelated;
    }
    let parsed = data(data_json);
    let empty = Map::new();
    let d = match &parsed {
        Some(Value::Object(m)) => m,
        _ => &empty,
    };
    let group = event_group.unwrap_or_default();
    match convert(group, schema::event_name(group, event_name.unwrap_or_default()), d) {
        Ok(r) => r,
        Err(field) => Normalized::Invalid(field),
    }
}

fn convert(group: &str, name: &str, d: &Map<String, Value>) -> Result<Normalized, &'static str> {
    Ok(match (group, name) {
        ("COM", "UNIT_REPORT") => match integer(d, "at_point") {
            None => Normalized::Heard,
            Some(cur) => Normalized::Event(LiveBody::Status {
                at_point: cur,
                ahead_point: integer(d, "ahead_point"),
                remain_mm: number(d, "gap_mm"),
                speed_mm_s: number(d, "vel"),
                goal_point: integer(d, "goal_point"),
            }),
        },
        ("MOT", "GATE_CHECK") => {
            let pc = text(d, "gate");
            let link = need(integer(d, "edge_id"), "edge_id")?;
            match pc {
                Some("through") => Normalized::Event(LiveBody::Through {
                    edge_id: link,
                    src_point: need(integer(d, "src_point"), "src_point")?,
                    dst_point: need(integer(d, "dst_point"), "dst_point")?,
                }),
                Some("blocked") => {
                    let node = need(integer(d, "node"), "node")?;
                    Normalized::Event(LiveBody::PassWait {
                        edge_id: link,
                        node,
                        by: string(d, "by").unwrap_or("unknown").to_string(),
                        holder: string(d, "holder").map(str::to_string),
                        zcu: string(d, "zcu").map(str::to_string),
                    })
                }
                Some("approved") => Normalized::Event(LiveBody::PassOk {
                    edge_id: link,
                    node: need(integer(d, "node"), "node")?,
                    held_ms: number(d, "held_ms"),
                }),
                _ => Normalized::Heard,
            }
        }
        ("MOT", "REACHED") => Normalized::Event(LiveBody::Arrival { node: need(integer(d, "node"), "node")? }),
        ("SEQ", "LOCATE") => {
            let node = integer(d, "node");
            match node {
                Some(node) if text(d, "phase") == Some("end") && text(d, "result") == Some("ok") => {
                    Normalized::Event(LiveBody::AtNode { node })
                }
                _ => Normalized::Heard,
            }
        }
        ("MOT", "HALT") => {
            let phase = text(d, "phase");
            match phase {
                Some(p @ ("start" | "end")) => {
                    Normalized::Event(LiveBody::Pause { phase: p.to_string(), reason: string(d, "reason").map(str::to_string) })
                }
                _ => Normalized::Invalid("phase"),
            }
        }
        ("MOT", "MOVE_ORDER") => Normalized::Event(LiveBody::Go {
            src_point: need(integer(d, "src_point"), "src_point")?,
            dst_point: need(integer(d, "dst_point"), "dst_point")?,
            stop_node: integer(d, "halt_point"),
        }),
        ("MOT", "ROUTE_PLAN") => {
            let Some(Value::Array(path)) = d.get(schema::field("path")) else {
                return Ok(Normalized::Heard);
            };
            let mut nodes = Vec::with_capacity(path.len());
            for n in path {
                match integer_of(Some(n)) {
                    Some(v) => nodes.push(v),
                    None => return Ok(Normalized::Invalid("path")),
                }
            }
            if nodes.len() < 2 {
                return Ok(Normalized::Invalid("path"));
            }
            Normalized::Event(LiveBody::Path { nodes })
        }
        _ => Normalized::Unrelated,
    })
}

/// Missing, unreadable or non-object data is an empty object (front-end `r.data ?? {}`).
fn data(data_json: Option<&str>) -> Option<Value> {
    match data_json {
        None | Some("") => None,
        Some(s) => json::read_tree(s),
    }
}

/// Front-end `int`: a finite integral number in 1..=i32::MAX (`7.0` counts as 7, like JS).
pub fn integer(d: &Map<String, Value>, field: &str) -> Option<i32> {
    integer_of(d.get(schema::field(field)))
}

fn integer_of(v: Option<&Value>) -> Option<i32> {
    let Some(Value::Number(n)) = v else {
        return None;
    };
    let x = json::as_double(n);
    if !x.is_finite() || x.fract() != 0.0 || x <= 0.0 || x > i32::MAX as f64 {
        return None;
    }
    Some(x as i32)
}

/// Front-end `num`: a finite number.
fn number(d: &Map<String, Value>, field: &str) -> Option<f64> {
    let Some(Value::Number(n)) = d.get(schema::field(field)) else {
        return None;
    };
    let x = json::as_double(n);
    x.is_finite().then_some(x)
}

/// Front-end `str`: a non-empty string.
fn string<'a>(d: &'a Map<String, Value>, field: &str) -> Option<&'a str> {
    text(d, field).filter(|s| !s.is_empty())
}

/// A string for comparison (empty kept).
fn text<'a>(d: &'a Map<String, Value>, field: &str) -> Option<&'a str> {
    match d.get(schema::field(field)) {
        Some(Value::String(s)) => Some(s),
        _ => None,
    }
}

fn need(v: Option<i32>, field: &'static str) -> Result<i32, &'static str> {
    v.ok_or(field)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    /// `LiveNormalizerTest.canonical`: integers as i64, integral doubles as i64, other numbers as f64.
    fn canonical(v: &Value) -> Value {
        match v {
            Value::Object(m) => Value::Object(m.iter().map(|(k, v)| (k.clone(), canonical(v))).collect()),
            Value::Array(a) => Value::Array(a.iter().map(canonical).collect()),
            Value::Number(n) => {
                let d = json::as_double(n);
                if d.fract() == 0.0 {
                    json!(d as i64)
                } else {
                    json!(d)
                }
            }
            other => other.clone(),
        }
    }

    fn num(v: Option<f64>) -> Value {
        match v {
            None => Value::Null,
            Some(d) if d.fract() == 0.0 && d.abs() < 9.0e15 => json!(d as i64),
            Some(d) => json!(d),
        }
    }

    /// `LiveNormalizerTest.frontShape`.
    fn front_shape(r: &Normalized) -> Value {
        match r {
            Normalized::Invalid(reason) => json!({"ok": false, "reason": reason}),
            Normalized::Unrelated => json!({"ok": true, "body": null}),
            Normalized::Heard => json!({"ok": true, "body": {"k": "heard"}}),
            Normalized::Event(b) => {
                let body = match b {
                    LiveBody::Status { at_point, ahead_point, remain_mm, speed_mm_s, goal_point } => json!({
                        "k": "status", "cur": at_point, "next": ahead_point, "dest": goal_point, "vel": num(*speed_mm_s), "remain": num(*remain_mm)
                    }),
                    LiveBody::Through { edge_id, src_point, dst_point } => {
                        json!({"k": "through", "link": edge_id, "from": src_point, "to": dst_point})
                    }
                    LiveBody::Arrival { node } => json!({"k": "arrival", "node": node}),
                    LiveBody::AtNode { node } => json!({"k": "at-node", "node": node, "via": "find-node"}),
                    LiveBody::PassWait { edge_id, node, by, holder, zcu } => {
                        json!({"k": "pass-wait", "link": edge_id, "node": node, "by": by, "holder": holder, "zcu": zcu})
                    }
                    LiveBody::PassOk { edge_id, node, held_ms } => {
                        json!({"k": "pass-ok", "link": edge_id, "node": node, "waitMs": num(*held_ms)})
                    }
                    LiveBody::Pause { phase, reason } => json!({"k": "pause", "phase": phase, "reason": reason}),
                    LiveBody::Go { src_point, dst_point, stop_node } => json!({"k": "go", "from": src_point, "to": dst_point, "stop": stop_node}),
                    LiveBody::Path { nodes } => json!({"k": "path", "nodes": nodes}),
                    LiveBody::Heard => json!({"k": "heard"}),
                };
                json!({"ok": true, "body": body})
            }
        }
    }

    /// Shared fixture with the Java `LiveNormalizerTest` and the front-end check script (read in place, not copied).
    #[test]
    fn shared_normalize_cases_match_the_front_end() {
        let path = concat!(env!("CARGO_MANIFEST_DIR"), "/../../backend/src/test/resources/live/normalize-cases.json");
        let text = std::fs::read_to_string(path).unwrap_or_else(|e| panic!("fixture {path}: {e}"));
        let file: Value = serde_json::from_str(&text).unwrap();
        let cases = file["cases"].as_array().unwrap();
        assert!(cases.len() > 40);
        for c in cases {
            let data = match &c["data"] {
                Value::Null => None,
                d => Some(crate::json::to_string(d)),
            };
            let r = normalize(c["grp"].as_str(), c["ev"].as_str(), data.as_deref());
            assert_eq!(canonical(&front_shape(&r)), canonical(&c["expected"]), "case {}", c["name"]);
        }
    }

    #[test]
    fn unrelated_without_reading_data() {
        assert_eq!(normalize(Some("HTH"), Some("DIAG"), Some("{")), Normalized::Unrelated);
        assert_eq!(normalize(None, Some("REACHED"), None), Normalized::Unrelated);
        assert_eq!(normalize(Some("MOT"), Some("REACHED"), Some("[1]")), Normalized::Invalid("node"));
    }
}
