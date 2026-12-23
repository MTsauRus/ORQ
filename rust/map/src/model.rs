//! `RailMap` (Java record `ssafy.a508.logcollector.map.RailMap`). Field order is the record component order,
//! which is the order Jackson writes; `None` is written as `null` like Jackson's default inclusion.

use oht_core::time::Instant;

use crate::json::Json;

pub const SCHEMA_VERSION: i32 = 1;
pub const UNIT: &str = "mm";

#[derive(Clone, Debug, PartialEq)]
pub struct RailMap {
    pub schema_version: i32,
    pub unit: String,
    pub source: Option<Source>,
    pub bounds: Option<Bounds>,
    pub id_rules: IdRules,
    pub nodes: Vec<Node>,
    pub links: Vec<Link>,
    pub bays: Vec<Bay>,
    pub equipment: Vec<Equipment>,
    pub ports: Vec<Port>,
    pub zcus: Vec<Zcu>,
    pub vehicle_types: Vec<VehicleType>,
    pub assumptions: Vec<String>,
    pub warnings: Vec<Warning>,
}

/// Which file and converter produced the map. The server path is never included.
#[derive(Clone, Debug, PartialEq)]
pub struct Source {
    pub format: String,
    pub converter: String,
    pub file_name: String,
    pub file_bytes: i64,
    pub modified_at: Instant,
    /// first 16 hex chars of the file's SHA-256
    pub sha256: String,
    pub loaded_at: Instant,
}

#[derive(Clone, Copy, Debug, PartialEq)]
pub struct Bounds {
    pub min_x: f64,
    pub min_y: f64,
    pub max_x: f64,
    pub max_y: f64,
}

#[derive(Clone, Debug, PartialEq)]
pub struct IdRules {
    pub node: String,
    pub link: String,
}

#[derive(Clone, Debug, PartialEq)]
pub struct Node {
    pub id: i32,
    pub name: String,
    pub x: f64,
    pub y: f64,
    pub zcu: Option<String>,
    pub zcu_role: String,
}

#[derive(Clone, Debug, PartialEq)]
pub struct Link {
    pub id: i32,
    pub name: String,
    pub from: i32,
    pub to: i32,
    pub bay: Option<String>,
    pub length: i32,
    pub curve: bool,
}

#[derive(Clone, Debug, PartialEq)]
pub struct Bay {
    pub id: String,
    pub kind: String,
    pub neighbors: Vec<String>,
    pub bounds: Option<Bounds>,
}

#[derive(Clone, Debug, PartialEq)]
pub struct Equipment {
    pub id: String,
    pub tool_group: Option<String>,
    pub bay: Option<String>,
    pub x: f64,
    pub y: f64,
    pub width: f64,
    pub height: f64,
}

#[derive(Clone, Debug, PartialEq)]
pub struct Port {
    pub id: String,
    pub port_type: Option<String>,
    pub equipment: Option<String>,
    pub link: i32,
    pub distance: f64,
    pub x: f64,
    pub y: f64,
    pub basis: String,
    pub estimated: bool,
}

#[derive(Clone, Debug, PartialEq)]
pub struct Zcu {
    pub id: String,
    pub nodes: Vec<i32>,
    pub stop_nodes: Vec<i32>,
    pub reset_nodes: Vec<i32>,
}

#[derive(Clone, Debug, PartialEq)]
pub struct VehicleType {
    pub id: String,
    pub size: Option<f64>,
    pub max_speed: Option<f64>,
    pub acceleration: Option<f64>,
    pub deceleration: Option<f64>,
    pub min_distance: Option<f64>,
}

#[derive(Clone, Debug, PartialEq)]
pub struct Warning {
    pub code: String,
    pub sheet: String,
    pub row: Option<i32>,
    pub count: i32,
    pub message: String,
}

impl RailMap {
    /// The bytes Jackson writes for this record (compact).
    pub fn to_json(&self) -> String {
        let mut j = Json::new();
        self.write(&mut j);
        j.finish()
    }

    pub fn write(&self, j: &mut Json) {
        j.begin_obj();
        j.key("schemaVersion");
        j.int(self.schema_version as i64);
        j.key("unit");
        j.str(&self.unit);
        j.key("source");
        match &self.source {
            Some(s) => s.write(j),
            None => j.null(),
        }
        j.key("bounds");
        write_bounds(j, self.bounds.as_ref());
        j.key("idRules");
        j.begin_obj();
        j.key("node");
        j.str(&self.id_rules.node);
        j.key("link");
        j.str(&self.id_rules.link);
        j.end_obj();

        j.key("nodes");
        j.begin_arr();
        for n in &self.nodes {
            j.begin_obj();
            j.key("id");
            j.int(n.id as i64);
            j.key("name");
            j.str(&n.name);
            j.key("x");
            j.f64(n.x);
            j.key("y");
            j.f64(n.y);
            j.key("zcu");
            j.opt_str(n.zcu.as_deref());
            j.key("zcuRole");
            j.str(&n.zcu_role);
            j.end_obj();
        }
        j.end_arr();

        j.key("links");
        j.begin_arr();
        for l in &self.links {
            j.begin_obj();
            j.key("id");
            j.int(l.id as i64);
            j.key("name");
            j.str(&l.name);
            j.key("from");
            j.int(l.from as i64);
            j.key("to");
            j.int(l.to as i64);
            j.key("bay");
            j.opt_str(l.bay.as_deref());
            j.key("length");
            j.int(l.length as i64);
            j.key("curve");
            j.bool(l.curve);
            j.end_obj();
        }
        j.end_arr();

        j.key("bays");
        j.begin_arr();
        for b in &self.bays {
            j.begin_obj();
            j.key("id");
            j.str(&b.id);
            j.key("kind");
            j.str(&b.kind);
            j.key("neighbors");
            j.begin_arr();
            for n in &b.neighbors {
                j.str(n);
            }
            j.end_arr();
            j.key("bounds");
            write_bounds(j, b.bounds.as_ref());
            j.end_obj();
        }
        j.end_arr();

        j.key("equipment");
        j.begin_arr();
        for e in &self.equipment {
            j.begin_obj();
            j.key("id");
            j.str(&e.id);
            j.key("toolGroup");
            j.opt_str(e.tool_group.as_deref());
            j.key("bay");
            j.opt_str(e.bay.as_deref());
            j.key("x");
            j.f64(e.x);
            j.key("y");
            j.f64(e.y);
            j.key("width");
            j.f64(e.width);
            j.key("height");
            j.f64(e.height);
            j.end_obj();
        }
        j.end_arr();

        j.key("ports");
        j.begin_arr();
        for p in &self.ports {
            j.begin_obj();
            j.key("id");
            j.str(&p.id);
            j.key("type");
            j.opt_str(p.port_type.as_deref());
            j.key("equipment");
            j.opt_str(p.equipment.as_deref());
            j.key("link");
            j.int(p.link as i64);
            j.key("distance");
            j.f64(p.distance);
            j.key("x");
            j.f64(p.x);
            j.key("y");
            j.f64(p.y);
            j.key("basis");
            j.str(&p.basis);
            j.key("estimated");
            j.bool(p.estimated);
            j.end_obj();
        }
        j.end_arr();

        j.key("zcus");
        j.begin_arr();
        for z in &self.zcus {
            j.begin_obj();
            j.key("id");
            j.str(&z.id);
            for (k, list) in [("nodes", &z.nodes), ("stopNodes", &z.stop_nodes), ("resetNodes", &z.reset_nodes)] {
                j.key(k);
                j.begin_arr();
                for &n in list {
                    j.int(n as i64);
                }
                j.end_arr();
            }
            j.end_obj();
        }
        j.end_arr();

        j.key("vehicleTypes");
        j.begin_arr();
        for v in &self.vehicle_types {
            j.begin_obj();
            j.key("id");
            j.str(&v.id);
            j.key("size");
            j.opt_f64(v.size);
            j.key("maxSpeed");
            j.opt_f64(v.max_speed);
            j.key("acceleration");
            j.opt_f64(v.acceleration);
            j.key("deceleration");
            j.opt_f64(v.deceleration);
            j.key("minDistance");
            j.opt_f64(v.min_distance);
            j.end_obj();
        }
        j.end_arr();

        j.key("assumptions");
        j.begin_arr();
        for a in &self.assumptions {
            j.str(a);
        }
        j.end_arr();

        j.key("warnings");
        j.begin_arr();
        for w in &self.warnings {
            j.begin_obj();
            j.key("code");
            j.str(&w.code);
            j.key("sheet");
            j.str(&w.sheet);
            j.key("row");
            j.opt_int(w.row.map(|r| r as i64));
            j.key("count");
            j.int(w.count as i64);
            j.key("message");
            j.str(&w.message);
            j.end_obj();
        }
        j.end_arr();
        j.end_obj();
    }
}

impl Source {
    fn write(&self, j: &mut Json) {
        j.begin_obj();
        j.key("format");
        j.str(&self.format);
        j.key("converter");
        j.str(&self.converter);
        j.key("fileName");
        j.str(&self.file_name);
        j.key("fileBytes");
        j.int(self.file_bytes);
        j.key("modifiedAt");
        j.str(&self.modified_at.iso());
        j.key("sha256");
        j.str(&self.sha256);
        j.key("loadedAt");
        j.str(&self.loaded_at.iso());
        j.end_obj();
    }
}

fn write_bounds(j: &mut Json, b: Option<&Bounds>) {
    match b {
        None => j.null(),
        Some(b) => {
            j.begin_obj();
            j.key("minX");
            j.f64(b.min_x);
            j.key("minY");
            j.f64(b.min_y);
            j.key("maxX");
            j.f64(b.max_x);
            j.key("maxY");
            j.f64(b.max_y);
            j.end_obj();
        }
    }
}

/// `MapExceptionHandler.MapError` body: `{"error": code, "message": text}`.
pub fn error_json(code: &str, message: &str) -> String {
    let mut j = Json::new();
    j.begin_obj();
    j.key("error");
    j.str(code);
    j.key("message");
    j.str(message);
    j.end_obj();
    j.finish()
}
