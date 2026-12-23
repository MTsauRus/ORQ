//! `Smat2022Converter` (converter id `smat2022@2`). Numbering:
//!
//! * node id: Address sheet data row order (from 1)
//! * link id: 300001 + Rail sheet data row order (from 0)
//! * link length: straight distance between the two nodes, rounded half to even (minimum 1)
//!
//! Nodes and links must match the log numbers, so any error there stops the conversion (MAP_INVALID).
//! Bays, equipment, ports and ZCUs are display aids: bad rows are skipped and counted in warnings.

use std::collections::{HashMap, HashSet};
use std::path::Path;

use crate::java;
use crate::model::{
    Bay, Bounds, Equipment, IdRules, Link, Node, Port, RailMap, VehicleType, Warning, Zcu, SCHEMA_VERSION, UNIT,
};
use crate::xlsx::{Row, Sheet, Workbook, XlsxError};
use crate::{ConvertError, MapConverter};

pub const FORMAT: &str = "smat2022";
pub const LINK_ID_BASE: i32 = 300_001;

const SHEETS: [&str; 7] = ["Address", "Rail", "Bay", "Equipment", "Port", "ZCU", "VehicleType"];

pub const ASSUMPTIONS: [&str; 6] = [
    "좌표 · 길이 단위는 mm이고 높이(Z)는 원본에 없다. 3D 높이는 화면에서 가정값으로 둔다.",
    "쉼표만 적힌 EQP_NAME · ZCU_NAME은 '없음'으로 본다(원본 표기 관례). 그런 노드는 어떤 ZCU에도 속하지 않는다.",
    "노드 번호 = Address 시트 데이터 행 순서(1부터), 링크 번호 = 300001 + Rail 시트 데이터 행 순서. \
     실차 로그의 번호 규칙은 확인하지 않았다.",
    "링크 길이는 두 노드 사이 직선 거리(반올림)다. 곡선 링크의 실제 형상(반지름 · 중심)은 \
     원본에 없어 정하지 않았고, 곡선 길이는 실제 궤적보다 짧다.",
    "포트 DISTANCE는 링크 출발 노드에서 잰 거리로 보고 두 노드를 잇는 직선 위에 놓았다. \
     곡선 링크 위 포트와 거리가 링크를 벗어난 포트는 estimated다.",
    "설비 POSITION_X · Y의 기준점(중심 · 모서리)과 WIDTH · HEIGHT의 축은 원본에 정의가 없어 \
     평면 가로 · 세로로 본다.",
];

#[derive(Clone, Copy, Debug, Default)]
pub struct Smat2022Converter;

impl MapConverter for Smat2022Converter {
    fn format(&self) -> &str {
        FORMAT
    }

    fn version(&self) -> String {
        format!("{FORMAT}@2")
    }

    fn convert(&self, file: &Path, max_entry_bytes: u64) -> Result<RailMap, ConvertError> {
        let wb = Workbook::read(file, &SHEETS, max_entry_bytes).map_err(|e| match e {
            XlsxError::Format(m) => ConvertError::Format(m),
            XlsxError::Io(e) => ConvertError::Io(e),
            XlsxError::Runtime(m) => ConvertError::Runtime(m.to_string()),
        })?;
        Conversion { wb: &wb, warnings: Vec::new(), warning_index: HashMap::new() }.run()
    }
}

struct Conversion<'w> {
    wb: &'w Workbook,
    /// insertion order of `code|sheet` keys (Java `LinkedHashMap`)
    warnings: Vec<Warning>,
    warning_index: HashMap<String, usize>,
}

type Fail = ConvertError;

fn invalid(sheet: &Sheet, r: &Row, what: &str) -> Fail {
    ConvertError::Format(format!("{} row {}: {}", sheet.name, r.number, what))
}

impl<'w> Conversion<'w> {
    fn run(mut self) -> Result<RailMap, Fail> {
        let address = self.required("Address", &["NAME", "POSITION_X", "POSITION_Y"])?;
        let rail = self.required("Rail", &["NAME", "FROM_NODE", "TO_NODE"])?;

        let nodes = self.nodes(address)?;
        let mut node_by_name: HashMap<&str, usize> = HashMap::new();
        for (i, n) in nodes.iter().enumerate() {
            node_by_name.insert(n.name.as_str(), i);
        }
        let links = self.links(rail, &nodes, &node_by_name)?;
        // node ids are 1..=n in order, so the id -> node map is the index id - 1
        let mut link_by_name: HashMap<&str, usize> = HashMap::new();
        for (i, l) in links.iter().enumerate() {
            link_by_name.insert(l.name.as_str(), i);
        }

        let equipment = self.equipment();
        let bays = self.bays(&links, &nodes, &equipment);
        let ports = self.ports(&links, &link_by_name, &nodes, &equipment);
        let zcus = self.zcus(&nodes);
        let vehicle_types = self.vehicle_types();

        let bounds = bounds(&nodes, &equipment);
        Ok(RailMap {
            schema_version: SCHEMA_VERSION,
            unit: UNIT.to_string(),
            source: None,
            bounds,
            id_rules: IdRules {
                node: "Address 시트 데이터 행 순서(1부터)".to_string(),
                link: "300001 + Rail 시트 데이터 행 순서(0부터)".to_string(),
            },
            nodes,
            links,
            bays,
            equipment,
            ports,
            zcus,
            vehicle_types,
            assumptions: ASSUMPTIONS.iter().map(|s| s.to_string()).collect(),
            warnings: self.warnings,
        })
    }

    fn nodes(&mut self, sheet: &Sheet) -> Result<Vec<Node>, Fail> {
        let has_zcu = sheet.has_column("ZCU_NAME");
        let mut out = Vec::with_capacity(sheet.rows.len());
        let mut seen: HashSet<String> = HashSet::new();
        let mut id = 1;
        for r in &sheet.rows {
            let Some(name) = text(sheet.get(r, "NAME")) else {
                return Err(invalid(sheet, r, "NAME is empty"));
            };
            if !seen.insert(name.to_string()) {
                return Err(invalid(sheet, r, "NAME is duplicated"));
            }
            let x = number(sheet, r, "POSITION_X")?;
            let y = number(sheet, r, "POSITION_Y")?;
            let zcu = if has_zcu { placeholder_to_null(text(sheet.get(r, "ZCU_NAME"))) } else { None };
            let mut role = self.zcu_role(sheet, r);
            if zcu.is_none() && role != "none" {
                self.warn(
                    "ZCU_ROLE_WITHOUT_ZONE",
                    &sheet.name,
                    Some(r.number),
                    "ZCU_TYPE is STOP/RESET but ZCU_NAME is empty; treated as none",
                );
                role = "none".to_string();
            }
            out.push(Node {
                id,
                name: name.to_string(),
                x,
                y,
                zcu: zcu.map(str::to_string),
                zcu_role: role,
            });
            id += 1;
        }
        if out.is_empty() {
            return Err(ConvertError::Format("Address sheet has no nodes".into()));
        }
        Ok(out)
    }

    fn zcu_role(&mut self, sheet: &Sheet, r: &Row) -> String {
        let t = text(sheet.get(r, "ZCU_TYPE"));
        match t {
            None => "none".to_string(),
            Some(t) if java::equals_ignore_case(t, "NONE") => "none".to_string(),
            Some(t) if java::equals_ignore_case(t, "STOP") || java::equals_ignore_case(t, "RESET") => {
                java::to_lower_root(t)
            }
            Some(_) => {
                self.warn(
                    "UNKNOWN_ZCU_TYPE",
                    &sheet.name,
                    Some(r.number),
                    "ZCU_TYPE is not STOP/RESET/NONE; treated as none",
                );
                "none".to_string()
            }
        }
    }

    fn links(&mut self, sheet: &Sheet, nodes: &[Node], node_by_name: &HashMap<&str, usize>) -> Result<Vec<Link>, Fail> {
        let has_bay = sheet.has_column("BAY_NAME");
        let has_curve = sheet.has_column("CURVE");
        let mut out = Vec::with_capacity(sheet.rows.len());
        let mut seen: HashSet<String> = HashSet::new();
        let mut index = 0;
        for r in &sheet.rows {
            let Some(name) = text(sheet.get(r, "NAME")) else {
                return Err(invalid(sheet, r, "NAME is empty"));
            };
            if !seen.insert(name.to_string()) {
                return Err(invalid(sheet, r, "NAME is duplicated"));
            }
            let Some(&from) = text(sheet.get(r, "FROM_NODE")).and_then(|n| node_by_name.get(n)) else {
                return Err(invalid(sheet, r, "FROM_NODE does not match any Address NAME"));
            };
            let Some(&to) = text(sheet.get(r, "TO_NODE")).and_then(|n| node_by_name.get(n)) else {
                return Err(invalid(sheet, r, "TO_NODE does not match any Address NAME"));
            };
            let (from, to) = (&nodes[from], &nodes[to]);
            // Round half to even; Math.round would be 1 mm off at .5
            let length = java::d2i(java::max(1.0, java::rint(java::hypot(to.x - from.x, to.y - from.y))));
            let bay = if has_bay { text(sheet.get(r, "BAY_NAME")).map(str::to_string) } else { None };
            let curve = has_curve && self.flag(sheet, r, "CURVE");
            out.push(Link { id: LINK_ID_BASE + index, name: name.to_string(), from: from.id, to: to.id, bay, length, curve });
            index += 1;
        }
        if out.is_empty() {
            return Err(ConvertError::Format("Rail sheet has no links".into()));
        }
        Ok(out)
    }

    fn equipment(&mut self) -> Vec<Equipment> {
        let Some(sheet) = self.optional("Equipment", &["NAME", "POSITION_X", "POSITION_Y"]) else {
            return Vec::new();
        };
        let mut out = Vec::new();
        for r in &sheet.rows {
            let name = text(sheet.get(r, "NAME"));
            let x = optional_number(sheet, r, "POSITION_X");
            let y = optional_number(sheet, r, "POSITION_Y");
            let w = optional_number(sheet, r, "WIDTH");
            let h = optional_number(sheet, r, "HEIGHT");
            let (Some(name), Some(x), Some(y)) = (name, x, y) else {
                self.warn("SKIPPED_EQUIPMENT", &sheet.name, Some(r.number), "NAME or POSITION is empty or not a number");
                continue;
            };
            out.push(Equipment {
                id: name.to_string(),
                tool_group: text(sheet.get(r, "TOOL_GROUP")).map(str::to_string),
                bay: text(sheet.get(r, "BAY")).map(str::to_string),
                x,
                y,
                width: w.unwrap_or(0.0),
                height: h.unwrap_or(0.0),
            });
        }
        out
    }

    fn bays(&mut self, links: &[Link], nodes: &[Node], equipment: &[Equipment]) -> Vec<Bay> {
        let mut extent: HashMap<&str, [f64; 4]> = HashMap::new();
        for l in links {
            if let Some(bay) = &l.bay {
                for n in [l.from, l.to] {
                    let node = &nodes[(n - 1) as usize];
                    extend(extent.entry(bay.as_str()).or_insert_with(empty), node.x, node.y);
                }
            }
        }
        let mut out: Vec<Bay> = Vec::new();
        let mut index: HashSet<String> = HashSet::new();
        if let Some(sheet) = self.optional("Bay", &["NAME"]) {
            for r in &sheet.rows {
                let name = text(sheet.get(r, "NAME"));
                let Some(name) = name.filter(|n| !index.contains(*n)) else {
                    self.warn("SKIPPED_BAY", &sheet.name, Some(r.number), "NAME is empty or duplicated");
                    continue;
                };
                let kind = text(sheet.get(r, "TYPE"));
                index.insert(name.to_string());
                out.push(Bay {
                    id: name.to_string(),
                    kind: kind.map_or_else(|| "unknown".to_string(), java::to_lower_root),
                    neighbors: split(sheet.get(r, "NEIGHBOR_BAY")),
                    bounds: to_bounds(extent.get(name)),
                });
            }
        }
        // LinkedHashSet of Rail bays then Equipment bays (null included, then skipped)
        let mut referenced: Vec<Option<&str>> = Vec::new();
        let mut seen_ref: HashSet<Option<&str>> = HashSet::new();
        for b in links.iter().map(|l| l.bay.as_deref()).chain(equipment.iter().map(|e| e.bay.as_deref())) {
            if seen_ref.insert(b) {
                referenced.push(b);
            }
        }
        for name in referenced.into_iter().flatten() {
            if !index.contains(name) {
                self.warn("BAY_NOT_IN_SHEET", "Bay", None, "a bay used by Rail or Equipment is not in the Bay sheet");
                index.insert(name.to_string());
                out.push(Bay { id: name.to_string(), kind: "unknown".to_string(), neighbors: Vec::new(), bounds: to_bounds(extent.get(name)) });
            }
        }
        out
    }

    fn ports(&mut self, links: &[Link], link_by_name: &HashMap<&str, usize>, nodes: &[Node], equipment: &[Equipment]) -> Vec<Port> {
        let Some(sheet) = self.optional("Port", &["NAME", "RAILLINE_NAME", "DISTANCE"]) else {
            return Vec::new();
        };
        let equipment_names: HashSet<&str> = equipment.iter().map(|e| e.id.as_str()).collect();
        let mut out = Vec::new();
        for r in &sheet.rows {
            let name = text(sheet.get(r, "NAME"));
            let link = text(sheet.get(r, "RAILLINE_NAME")).and_then(|n| link_by_name.get(n)).map(|&i| &links[i]);
            let distance = optional_number(sheet, r, "DISTANCE");
            let (Some(name), Some(link), Some(distance)) = (name, link, distance) else {
                self.warn(
                    "SKIPPED_PORT",
                    &sheet.name,
                    Some(r.number),
                    "NAME is empty, RAILLINE_NAME does not match any Rail NAME, or DISTANCE is not a number",
                );
                continue;
            };
            let eqp = placeholder_to_null(text(sheet.get(r, "EQP_NAME")));
            if let Some(e) = eqp {
                if !equipment_names.contains(e) {
                    self.warn(
                        "UNKNOWN_PORT_EQUIPMENT",
                        &sheet.name,
                        Some(r.number),
                        "EQP_NAME does not match any Equipment NAME; kept as text",
                    );
                }
            }
            let a = &nodes[(link.from - 1) as usize];
            let b = &nodes[(link.to - 1) as usize];
            let chord = java::hypot(b.x - a.x, b.y - a.y);
            let mut along = distance;
            let mut basis = if link.curve { "curve-chord" } else { "straight" };
            if along < 0.0 || along > chord {
                along = java::max(0.0, java::min(chord, along));
                basis = "clamped";
                self.warn("PORT_DISTANCE_CLAMPED", &sheet.name, Some(r.number), "DISTANCE is outside the link; clamped");
            }
            let t = if chord == 0.0 { 0.0 } else { along / chord };
            out.push(Port {
                id: name.to_string(),
                port_type: text(sheet.get(r, "PORT_TYPE")).map(str::to_string),
                equipment: eqp.map(str::to_string),
                link: link.id,
                distance,
                x: a.x + (b.x - a.x) * t,
                y: a.y + (b.y - a.y) * t,
                basis: basis.to_string(),
                estimated: basis != "straight",
            });
        }
        out
    }

    fn zcus(&mut self, nodes: &[Node]) -> Vec<Zcu> {
        // LinkedHashMap name -> (nodes, stop, reset)
        let mut by_name: Vec<(String, [Vec<i32>; 3])> = Vec::new();
        let mut position: HashMap<String, usize> = HashMap::new();
        let sheet = self.optional("ZCU", &["NAME"]);
        let mut listed: HashSet<String> = HashSet::new();
        if let Some(sheet) = sheet {
            for r in &sheet.rows {
                if let Some(name) = placeholder_to_null(text(sheet.get(r, "NAME"))) {
                    if listed.insert(name.to_string()) {
                        position.insert(name.to_string(), by_name.len());
                        by_name.push((name.to_string(), Default::default()));
                    }
                }
            }
        }
        for n in nodes {
            let Some(zcu) = &n.zcu else { continue };
            if sheet.is_some() && !listed.contains(zcu) {
                self.warn(
                    "ZCU_NOT_IN_SHEET",
                    "Address",
                    None,
                    "nodes whose ZCU_NAME is not in the ZCU sheet (zone kept from Address)",
                );
            }
            let i = *position.entry(zcu.clone()).or_insert_with(|| {
                by_name.push((zcu.clone(), Default::default()));
                by_name.len() - 1
            });
            let lists = &mut by_name[i].1;
            lists[0].push(n.id);
            if n.zcu_role == "stop" {
                lists[1].push(n.id);
            } else if n.zcu_role == "reset" {
                lists[2].push(n.id);
            }
        }
        let mut out = Vec::with_capacity(by_name.len());
        for (id, [all, stop, reset]) in by_name {
            if all.is_empty() {
                self.warn("ZCU_WITHOUT_NODES", "ZCU", None, "a ZCU has no nodes in the Address sheet");
            }
            out.push(Zcu { id, nodes: all, stop_nodes: stop, reset_nodes: reset });
        }
        out
    }

    fn vehicle_types(&mut self) -> Vec<VehicleType> {
        let Some(sheet) = self.optional("VehicleType", &["NAME"]) else {
            return Vec::new();
        };
        let mut out = Vec::new();
        for r in &sheet.rows {
            let Some(name) = text(sheet.get(r, "NAME")) else {
                self.warn("SKIPPED_VEHICLE_TYPE", &sheet.name, Some(r.number), "NAME is empty");
                continue;
            };
            out.push(VehicleType {
                id: name.to_string(),
                size: optional_number(sheet, r, "SIZE"),
                max_speed: optional_number(sheet, r, "MAX_SPEED"),
                acceleration: optional_number(sheet, r, "ACCELERATION"),
                deceleration: optional_number(sheet, r, "DECELERATION"),
                min_distance: optional_number(sheet, r, "MIN_DISTANCE"),
            });
        }
        out
    }

    // ------------------------------------------------------------------------------------- read helpers

    fn required(&self, name: &str, columns: &[&str]) -> Result<&'w Sheet, Fail> {
        let Some(sheet) = self.wb.sheet(name) else {
            return Err(ConvertError::Format(format!("missing sheet {name}")));
        };
        for c in columns {
            if !sheet.has_column(c) {
                return Err(ConvertError::Format(format!("{name} sheet is missing column {c}")));
            }
        }
        Ok(sheet)
    }

    fn optional(&mut self, name: &str, columns: &[&str]) -> Option<&'w Sheet> {
        let wb = self.wb;
        let Some(sheet) = wb.sheet(name) else {
            self.warn("MISSING_SHEET", name, None, "optional sheet is missing; left empty");
            return None;
        };
        for c in columns {
            if !sheet.has_column(c) {
                self.warn("MISSING_COLUMN", name, None, &format!("column {c} is missing; sheet ignored"));
                return None;
            }
        }
        Some(sheet)
    }

    fn flag(&mut self, sheet: &Sheet, r: &Row, column: &str) -> bool {
        match text(sheet.get(r, column)) {
            None => false,
            Some(s) if s == "0" || java::equals_ignore_case(s, "FALSE") => false,
            Some(s) if s == "1" || java::equals_ignore_case(s, "TRUE") => true,
            Some(_) => {
                self.warn("UNKNOWN_FLAG", &sheet.name, Some(r.number), &format!("{column} is not 0/1; treated as 0"));
                false
            }
        }
    }

    /// Same code and sheet collapse into one entry with the first row number and a count.
    fn warn(&mut self, code: &str, sheet: &str, row: Option<i32>, message: &str) {
        let key = format!("{code}|{sheet}");
        match self.warning_index.get(&key) {
            Some(&i) => self.warnings[i].count += 1,
            None => {
                self.warning_index.insert(key, self.warnings.len());
                self.warnings.push(Warning {
                    code: code.to_string(),
                    sheet: sheet.to_string(),
                    row,
                    count: 1,
                    message: message.to_string(),
                });
            }
        }
    }
}

fn number(sheet: &Sheet, r: &Row, column: &str) -> Result<f64, Fail> {
    optional_number(sheet, r, column).ok_or_else(|| invalid(sheet, r, &format!("{column} is empty or not a number")))
}

fn optional_number(sheet: &Sheet, r: &Row, column: &str) -> Option<f64> {
    let s = text(sheet.get(r, column))?;
    java::parse_double(s).filter(|v| v.is_finite())
}

/// Trimmed (Java `trim`), empty is `None`.
fn text(s: Option<&str>) -> Option<&str> {
    let t = java::trim(s?);
    if t.is_empty() {
        None
    } else {
        Some(t)
    }
}

/// The source writes "none" as `,` (EQP_NAME of a port without equipment, ZCU_NAME outside a zone).
fn placeholder_to_null(s: Option<&str>) -> Option<&str> {
    let s = s?;
    if java::is_blank(&s.replace(',', "")) {
        None
    } else {
        Some(s)
    }
}

fn split(s: Option<&str>) -> Vec<String> {
    let Some(t) = text(s) else {
        return Vec::new();
    };
    t.split(',').filter(|p| !java::is_blank(p)).map(|p| java::trim(p).to_string()).collect()
}

fn empty() -> [f64; 4] {
    [f64::INFINITY, f64::INFINITY, f64::NEG_INFINITY, f64::NEG_INFINITY]
}

fn extend(e: &mut [f64; 4], x: f64, y: f64) {
    e[0] = java::min(e[0], x);
    e[1] = java::min(e[1], y);
    e[2] = java::max(e[2], x);
    e[3] = java::max(e[3], y);
}

fn to_bounds(e: Option<&[f64; 4]>) -> Option<Bounds> {
    let e = e?;
    if e[0] > e[2] {
        return None;
    }
    Some(Bounds { min_x: e[0], min_y: e[1], max_x: e[2], max_y: e[3] })
}

fn bounds(nodes: &[Node], equipment: &[Equipment]) -> Option<Bounds> {
    let mut e = empty();
    for n in nodes {
        extend(&mut e, n.x, n.y);
    }
    for q in equipment {
        extend(&mut e, q.x, q.y);
    }
    to_bounds(Some(&e))
}
