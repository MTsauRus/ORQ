//! Port of Java `Smat2022ConverterTest` plus reader edge cases. All inputs are made up.

mod common;

use std::collections::HashMap;
use std::path::Path;

use common::{n, raw_workbook, write_zip, TempDir, TestXlsx, C, SHEET_END, SHEET_NS};
use oht_map::model::{Bounds, RailMap};
use oht_map::{ConvertError, MapConverter, Smat2022Converter};

const LIMIT: u64 = 16 * 1024 * 1024;

fn convert_file(file: &Path) -> Result<RailMap, ConvertError> {
    Smat2022Converter.convert(file, LIMIT)
}

fn convert(dir: &TempDir, x: &TestXlsx) -> Result<RailMap, ConvertError> {
    convert_file(&x.write(&dir.join("map.xlsx")))
}

fn ok(dir: &TempDir, x: &TestXlsx) -> RailMap {
    convert(dir, x).expect("conversion")
}

fn format_error(r: Result<RailMap, ConvertError>) -> String {
    match r {
        Err(ConvertError::Format(m)) => m,
        other => panic!("expected a format error, got {other:?}"),
    }
}

fn warning_counts(m: &RailMap) -> HashMap<String, i32> {
    m.warnings.iter().map(|w| (w.code.clone(), w.count)).collect()
}

#[test]
fn numbering() {
    let dir = TempDir::new();
    let m = ok(&dir, &TestXlsx::sample());
    let ids: Vec<(i32, &str)> = m.nodes.iter().map(|n| (n.id, n.name.as_str())).collect();
    assert_eq!(ids, vec![(1, "n_A"), (2, "n_B"), (3, "n_C"), (4, "n_D")]);
    let links: Vec<i32> = m.links.iter().map(|l| l.id).collect();
    assert_eq!(links, vec![300001, 300002, 300003, 300004, 300005]);
    for l in &m.links {
        assert!(m.nodes.iter().any(|n| n.id == l.from) && m.nodes.iter().any(|n| n.id == l.to));
    }
    let bc = &m.links[1];
    assert_eq!((bc.from, bc.to, bc.curve), (2, 3, true));
    assert!(!m.links[0].curve);
}

#[test]
fn coordinates_and_length() {
    let dir = TempDir::new();
    let m = ok(&dir, &TestXlsx::sample());
    assert_eq!(m.unit, "mm");
    assert_eq!(m.schema_version, 1);
    assert_eq!((m.nodes[2].x, m.nodes[2].y), (3000.0, 4000.0));
    let lengths: Vec<i32> = m.links.iter().map(|l| l.length).collect();
    assert_eq!(lengths, vec![3000, 4000, 3000, 4000, 5000]);
    assert_eq!(m.bounds, Some(Bounds { min_x: 0.0, min_y: -1000.0, max_x: 3000.0, max_y: 4000.0 }));
    assert!(m.id_rules.node.contains("Address"));
    assert!(m.assumptions.iter().any(|a| a.contains("곡선")));
}

#[test]
fn port_positions() {
    let dir = TempDir::new();
    let m = ok(&dir, &TestXlsx::sample());
    let ports: HashMap<&str, _> = m.ports.iter().map(|p| (p.id.as_str(), p)).collect();
    let mut keys: Vec<&str> = ports.keys().copied().collect();
    keys.sort();
    assert_eq!(keys, vec!["P1", "P2", "P3", "P4"]);
    let p1 = ports["P1"];
    assert_eq!((p1.x, p1.y, p1.link), (1000.0, 0.0, 300001));
    assert_eq!((p1.basis.as_str(), p1.estimated, p1.equipment.as_deref()), ("straight", false, None));
    assert_eq!(ports["P2"].equipment.as_deref(), Some("EQ1"));
    let p3 = ports["P3"];
    assert_eq!((p3.x, p3.y, p3.basis.as_str(), p3.estimated), (3000.0, 2000.0, "curve-chord", true));
    let p4 = ports["P4"];
    assert_eq!((p4.x, p4.y, p4.distance), (0.0, 4000.0, 5000.0));
    assert_eq!((p4.basis.as_str(), p4.estimated), ("clamped", true));
    let codes: Vec<&str> = m.warnings.iter().map(|w| w.code.as_str()).collect();
    assert!(codes.contains(&"SKIPPED_PORT") && codes.contains(&"PORT_DISTANCE_CLAMPED"));
}

#[test]
fn auxiliary_sheets() {
    let dir = TempDir::new();
    let m = ok(&dir, &TestXlsx::sample());
    let bays: Vec<&str> = m.bays.iter().map(|b| b.id.as_str()).collect();
    assert_eq!(bays, vec!["BAY1", "BAY2", "INTER"]);
    assert_eq!(m.bays[0].kind, "intrabay");
    assert_eq!(m.bays[0].neighbors, vec!["BAY2"]);
    assert_eq!(m.bays[0].bounds, Some(Bounds { min_x: 0.0, min_y: 0.0, max_x: 3000.0, max_y: 4000.0 }));
    assert_eq!(m.bays[2].kind, "unknown");

    assert_eq!(m.equipment.len(), 1);
    let e = &m.equipment[0];
    assert_eq!((e.id.as_str(), e.width, e.height), ("EQ1", 1000.0, 800.0));

    let zcus: Vec<&str> = m.zcus.iter().map(|z| z.id.as_str()).collect();
    assert_eq!(zcus, vec!["Z1", "Z2", "Z3"]);
    assert_eq!(m.zcus[0].nodes, vec![1, 2]);
    assert_eq!(m.zcus[0].stop_nodes, vec![1]);
    assert_eq!(m.zcus[0].reset_nodes, vec![2]);
    assert_eq!(m.nodes[2].zcu, None);
    assert_eq!(m.nodes[2].zcu_role, "none");

    assert_eq!(m.vehicle_types.len(), 1);
    assert_eq!(m.vehicle_types[0].size, Some(700.0));

    let counts = warning_counts(&m);
    for (code, count) in [("SKIPPED_EQUIPMENT", 1), ("BAY_NOT_IN_SHEET", 1), ("ZCU_WITHOUT_NODES", 1), ("SKIPPED_PORT", 1)] {
        assert_eq!(counts.get(code), Some(&count), "{code}");
    }
    // warning messages never hold cell values (names, coordinates)
    for w in &m.warnings {
        assert!(!w.message.contains("r_XX") && !w.message.contains("not-a-number"));
    }
}

#[test]
fn inline_strings_give_the_same_map() {
    let dir = TempDir::new();
    let shared = ok(&dir, &TestXlsx::sample());
    let inline = convert_file(&TestXlsx::sample().inline_strings().write(&dir.join("inline.xlsx"))).unwrap();
    assert_eq!(inline, shared);
    let stored = convert_file(&TestXlsx::sample().stored().write(&dir.join("stored.xlsx"))).unwrap();
    assert_eq!(stored, shared);
}

#[test]
fn blank_styled_row_counts_as_a_row() {
    let dir = TempDir::new();
    let x = TestXlsx::sample().sheet(
        "Address",
        vec![
            row!["NAME", "FAB_NAME", "POSITION_X", "POSITION_Y"],
            row!["n_A", "TFAB", 0, 0],
            row![C::Blank],
            row!["n_B", "TFAB", 3000, 0],
        ],
    );
    assert_eq!(format_error(convert(&dir, &x)), "Address row 3: NAME is empty");
}

#[test]
fn row_without_cells_is_not_counted() {
    let dir = TempDir::new();
    let x = TestXlsx::sample().sheet(
        "Address",
        vec![
            row!["NAME", "FAB_NAME", "POSITION_X", "POSITION_Y"],
            row!["n_A", "TFAB", 0, 0],
            row![],
            row!["n_B", "TFAB", 3000, 0],
            row!["n_C", "TFAB", 3000, 4000],
            row!["n_D", "TFAB", 0, 4000],
        ],
    );
    let ids: Vec<i32> = ok(&dir, &x).nodes.iter().map(|n| n.id).collect();
    assert_eq!(ids, vec![1, 2, 3, 4]);
}

#[test]
fn broken_link_stops_with_sheet_and_row_only() {
    let dir = TempDir::new();
    let x = TestXlsx::sample().sheet(
        "Rail",
        vec![
            row!["NAME", "BAY_NAME", "FROM_NODE", "TO_NODE", "CURVE"],
            row!["r_AB", "BAY1", "n_A", "n_B", 0],
            row!["r_BZ", "BAY1", "n_B", "n_Z", 0],
        ],
    );
    assert_eq!(format_error(convert(&dir, &x)), "Rail row 3: TO_NODE does not match any Address NAME");
}

#[test]
fn format_errors() {
    let dir = TempDir::new();
    let only_rail = TestXlsx::new().sheet("Rail", vec![row!["NAME"]]);
    assert_eq!(format_error(convert(&dir, &only_rail)), "missing sheet Address");

    let no_column = TestXlsx::sample().sheet("Rail", vec![row!["NAME", "FROM_NODE"], row!["r", "n_A"]]);
    assert_eq!(format_error(convert(&dir, &no_column)), "Rail sheet is missing column TO_NODE");

    let bad_x =
        TestXlsx::sample().sheet("Address", vec![row!["NAME", "POSITION_X", "POSITION_Y"], row!["n_A", "left", 0]]);
    assert_eq!(format_error(convert(&dir, &bad_x)), "Address row 2: POSITION_X is empty or not a number");

    let dup = TestXlsx::sample()
        .sheet("Address", vec![row!["NAME", "POSITION_X", "POSITION_Y"], row!["n_A", 0, 0], row!["n_A", 1, 1]]);
    assert_eq!(format_error(convert(&dir, &dup)), "Address row 3: NAME is duplicated");

    let no_rows = TestXlsx::sample().sheet("Rail", vec![row!["NAME", "FROM_NODE", "TO_NODE"]]);
    assert_eq!(format_error(convert(&dir, &no_rows)), "Rail sheet has no links");
}

#[test]
fn zcu_names() {
    let dir = TempDir::new();
    let x = TestXlsx::sample()
        .sheet(
            "Address",
            vec![
                row!["NAME", "POSITION_X", "POSITION_Y", "ZCU_NAME", "ZCU_TYPE"],
                row!["n_A", 0, 0, ",", "NONE"],
                row!["n_B", 3000, 0, "Z9", "STOP"],
                row!["n_C", 3000, 4000, "Z1", "RESET"],
                row!["n_D", 0, 4000, ",,", "STOP"],
            ],
        )
        .sheet("ZCU", vec![row!["NAME"], row!["Z1"], row![","], row!["Z2"], row!["Z3"]]);
    let m = ok(&dir, &x);
    let zones: Vec<Option<&str>> = m.nodes.iter().map(|n| n.zcu.as_deref()).collect();
    assert_eq!(zones, vec![None, Some("Z9"), Some("Z1"), None]);
    let zcus: Vec<&str> = m.zcus.iter().map(|z| z.id.as_str()).collect();
    assert_eq!(zcus, vec!["Z1", "Z2", "Z3", "Z9"]);
    let not_in_sheet: Vec<_> = m.warnings.iter().filter(|w| w.code == "ZCU_NOT_IN_SHEET").collect();
    assert_eq!(not_in_sheet.len(), 1);
    assert_eq!(not_in_sheet[0].count, 1);
    // STOP without a zone: no role and a warning
    assert_eq!(m.nodes[3].zcu_role, "none");
    let without_zone: Vec<_> = m.warnings.iter().filter(|w| w.code == "ZCU_ROLE_WITHOUT_ZONE").collect();
    assert_eq!(without_zone.len(), 1);
    assert_eq!(without_zone[0].row, Some(5));
}

#[test]
fn length_rounds_half_to_even() {
    let dir = TempDir::new();
    let x = TestXlsx::new()
        .sheet(
            "Address",
            vec![
                row!["NAME", "POSITION_X", "POSITION_Y"],
                row!["a", 0, 0],
                row!["b", n("2.5"), 0],
                row!["c", 6, 0],
                row!["d", n("6.4"), 0],
            ],
        )
        .sheet("Rail", vec![row!["NAME", "FROM_NODE", "TO_NODE"], row!["ab", "a", "b"], row!["bc", "b", "c"], row!["cd", "c", "d"]]);
    let lengths: Vec<i32> = ok(&dir, &x).links.iter().map(|l| l.length).collect();
    assert_eq!(lengths, vec![2, 4, 1]);
}

#[test]
fn column_beyond_xfd() {
    let dir = TempDir::new();
    let file = dir.join("wide.xlsx");
    raw_workbook(
        &file,
        &[(
            "Address",
            "worksheets/a.xml",
            &format!("{SHEET_NS}<row r=\"1\"><c r=\"ZZZZZZ1\" t=\"inlineStr\"><is><t>NAME</t></is></c></row>{SHEET_END}"),
        )],
    );
    assert_eq!(format_error(convert_file(&file)), "cell reference beyond column XFD");
}

#[test]
fn optional_sheets_missing() {
    let dir = TempDir::new();
    let x = TestXlsx::new()
        .sheet("Address", vec![row!["NAME", "POSITION_X", "POSITION_Y"], row!["a", 0, 0], row!["b", 10, 0]])
        .sheet("Rail", vec![row!["NAME", "FROM_NODE", "TO_NODE"], row!["ab", "a", "b"]]);
    let m = ok(&dir, &x);
    assert_eq!(m.links.len(), 1);
    assert_eq!((m.links[0].length, m.links[0].bay.as_deref(), m.links[0].curve), (10, None, false));
    assert!(m.ports.is_empty());
    assert!(m.warnings.iter().all(|w| w.code == "MISSING_SHEET"));
    assert_eq!(m.warnings.len(), 5);
}

#[test]
fn bad_files() {
    let dir = TempDir::new();
    let text = dir.join("text.xlsx");
    std::fs::write(&text, "not a workbook").unwrap();
    assert_eq!(format_error(convert_file(&text)), "not a zip (xlsx) file");

    let xxe = dir.join("xxe.xlsx");
    write_zip(
        &xxe,
        &[
            ("xl/_rels/workbook.xml.rels", b"<Relationships/>"),
            (
                "xl/workbook.xml",
                b"<?xml version=\"1.0\"?><!DOCTYPE w [<!ENTITY e SYSTEM \"file:///etc/hostname\">]><workbook><sheets>&e;</sheets></workbook>",
            ),
        ],
        true,
    );
    assert_eq!(format_error(convert_file(&xxe)), "malformed workbook XML");

    let big = TestXlsx::sample().write(&dir.join("big.xlsx"));
    match Smat2022Converter.convert(&big, 64) {
        Err(ConvertError::Format(m)) => assert_eq!(m, "workbook part exceeds oht.map.max-entry-bytes"),
        other => panic!("{other:?}"),
    }
    let big_stored = TestXlsx::sample().stored().write(&dir.join("big-stored.xlsx"));
    match Smat2022Converter.convert(&big_stored, 64) {
        Err(ConvertError::Format(m)) => assert_eq!(m, "workbook part exceeds oht.map.max-entry-bytes"),
        other => panic!("{other:?}"),
    }
}

#[test]
fn cells_without_reference_take_the_next_column() {
    let dir = TempDir::new();
    let file = dir.join("noref.xlsx");
    let a = format!(
        "{SHEET_NS}<row><c t=\"inlineStr\"><is><t>NAME</t></is></c><c t=\"inlineStr\"><is><t>POSITION_X</t></is></c>\
         <c t=\"inlineStr\"><is><t>POSITION_Y</t></is></c></row>\
         <row><c t=\"inlineStr\"><is><t>a</t></is></c><c><v>0</v></c><c><v>0</v></c></row>\
         <row><c t=\"inlineStr\"><is><r><t>b</t></r></is></c><c><v>7</v></c><c><v>0</v></c></row>{SHEET_END}"
    );
    let b = format!(
        "{SHEET_NS}<row><c t=\"str\"><v>NAME</v></c><c t=\"str\"><v>FROM_NODE</v></c><c t=\"str\"><v>TO_NODE</v></c></row>\
         <row><c t=\"str\"><v>ab</v></c><c t=\"str\"><v>a</v></c><c t=\"str\"><v>b</v></c></row>{SHEET_END}"
    );
    raw_workbook(&file, &[("Address", "/xl/worksheets/a.xml", &a), ("Rail", "worksheets/b.xml", &b)]);
    let m = convert_file(&file).unwrap();
    let xs: Vec<f64> = m.nodes.iter().map(|n| n.x).collect();
    assert_eq!(xs, vec![0.0, 7.0]);
    assert_eq!(m.links.len(), 1);
    assert_eq!(m.links[0].length, 7);
}

// ------------------------------------------------------------------------------ reader edge cases (Rust only)

fn two_sheets(dir: &TempDir, address_rows: &str, rail_rows: &str) -> std::path::PathBuf {
    let file = dir.join("edge.xlsx");
    raw_workbook(
        &file,
        &[
            ("Address", "worksheets/a.xml", &format!("{SHEET_NS}{address_rows}{SHEET_END}")),
            ("Rail", "worksheets/b.xml", &format!("{SHEET_NS}{rail_rows}{SHEET_END}")),
        ],
    );
    file
}

const RAIL_AB: &str = "<row><c t=\"str\"><v>NAME</v></c><c t=\"str\"><v>FROM_NODE</v></c><c t=\"str\"><v>TO_NODE</v></c></row>\
                       <row><c t=\"str\"><v>ab</v></c><c t=\"str\"><v>a</v></c><c t=\"str\"><v>b</v></c></row>";

#[test]
fn java_number_text_is_accepted() {
    let dir = TempDir::new();
    // parseDouble accepts a type suffix, hex floats and surrounding control chars; trailing junk is not a number
    let address = "<row><c t=\"str\"><v>NAME</v></c><c t=\"str\"><v>POSITION_X</v></c><c t=\"str\"><v>POSITION_Y</v></c></row>\
                   <row><c t=\"str\"><v>a</v></c><c><v>1.5d</v></c><c><v>0x1p3</v></c></row>\
                   <row><c t=\"str\"><v>b</v></c><c><v> 1e-4 </v></c><c><v>-0</v></c></row>";
    let m = convert_file(&two_sheets(&dir, address, RAIL_AB)).unwrap();
    assert_eq!((m.nodes[0].x, m.nodes[0].y), (1.5, 8.0));
    assert_eq!(m.nodes[1].x, 1.0e-4);
    assert!(m.nodes[1].y == 0.0 && m.nodes[1].y.is_sign_negative());
    let json = m.to_json();
    assert!(json.contains("\"x\":1.0E-4,\"y\":-0.0"), "{json}");
    assert!(json.contains("\"bounds\":{\"minX\":1.0E-4,\"minY\":-0.0,\"maxX\":1.5,\"maxY\":8.0}"), "{json}");
}

#[test]
fn bad_row_number_and_shared_index() {
    let dir = TempDir::new();
    let bad_row = "<row r=\"x\"><c t=\"str\"><v>NAME</v></c></row>";
    assert_eq!(format_error(convert_file(&two_sheets(&dir, bad_row, RAIL_AB))), "bad number in workbook structure");
    let bad_index = "<row><c t=\"s\"><v>3</v></c></row>";
    assert_eq!(
        format_error(convert_file(&two_sheets(&dir, bad_index, RAIL_AB))),
        "shared string index out of range in sheet Address"
    );
    let bad_ref = "<row><c r=\"1A\"><v>1</v></c></row>";
    assert_eq!(format_error(convert_file(&two_sheets(&dir, bad_ref, RAIL_AB))), "bad cell reference");
}

#[test]
fn sheet_without_name_is_a_runtime_failure() {
    let dir = TempDir::new();
    let file = dir.join("noname.xlsx");
    write_zip(
        &file,
        &[
            (
                "xl/workbook.xml",
                b"<workbook xmlns:r=\"http://schemas.openxmlformats.org/officeDocument/2006/relationships\"><sheets>\
                  <sheet r:id=\"rId1\"/></sheets></workbook>",
            ),
            ("xl/_rels/workbook.xml.rels", b"<Relationships><Relationship Id=\"rId1\" Target=\"worksheets/a.xml\"/></Relationships>"),
        ],
        true,
    );
    assert!(matches!(convert_file(&file), Err(ConvertError::Runtime(_))));
}

#[test]
fn missing_parts_and_relationships() {
    let dir = TempDir::new();
    let file = dir.join("norel.xlsx");
    write_zip(&file, &[("xl/workbook.xml", b"<workbook/>")], true);
    assert_eq!(format_error(convert_file(&file)), "missing workbook part xl/_rels/workbook.xml.rels");

    write_zip(
        &file,
        &[
            ("xl/_rels/workbook.xml.rels", b"<Relationships/>"),
            (
                "xl/workbook.xml",
                b"<workbook xmlns:r=\"http://schemas.openxmlformats.org/officeDocument/2006/relationships\"><sheets>\
                  <sheet name=\"Other\" r:id=\"rId9\"/></sheets></workbook>",
            ),
        ],
        true,
    );
    assert_eq!(format_error(convert_file(&file)), "sheet relationship missing");

    write_zip(
        &file,
        &[
            ("xl/_rels/workbook.xml.rels", b"<Relationships><Relationship Id=\"rId1\" Target=\"worksheets/gone.xml\"/></Relationships>"),
            (
                "xl/workbook.xml",
                b"<workbook xmlns:r=\"http://schemas.openxmlformats.org/officeDocument/2006/relationships\"><sheets>\
                  <sheet name=\"Rail\" r:id=\"rId1\"/></sheets></workbook>",
            ),
        ],
        true,
    );
    assert_eq!(format_error(convert_file(&file)), "missing workbook part xl/worksheets/gone.xml");
}

#[test]
fn json_is_stable_for_the_sample() {
    let dir = TempDir::new();
    let m = ok(&dir, &TestXlsx::sample());
    let expected = include_str!("fixtures/rail-map-contract.after-source.txt");
    assert_eq!(m.to_json(), format!("{{\"schemaVersion\":1,\"unit\":\"mm\",\"source\":null{expected}"));
}
