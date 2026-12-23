//! Test xlsx files built in the test (port of Java `TestXlsx`). All values are made up: the confidential
//! site map is never used in tests. Strings go to sharedStrings (default) or inlineStr, numbers to `<v>`.
#![allow(dead_code)]

use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};

use flate2::write::DeflateEncoder;
use flate2::{Compression, Crc};

/// A cell of a test row.
#[derive(Clone, Debug)]
pub enum C {
    /// string
    S(String),
    /// number, written as this text (Java `Number.toString`: `0`, `3000.0`, `2.5`)
    N(String),
    /// a styled cell without a value
    Blank,
    /// no cell at all
    Skip,
}

pub fn s(v: &str) -> C {
    C::S(v.to_string())
}

pub fn n(v: &str) -> C {
    C::N(v.to_string())
}

#[macro_export]
macro_rules! row {
    ($($c:expr),* $(,)?) => { vec![$($crate::common::IntoC::into_c($c)),*] };
}

pub trait IntoC {
    fn into_c(self) -> C;
}

impl IntoC for C {
    fn into_c(self) -> C {
        self
    }
}

impl IntoC for &str {
    fn into_c(self) -> C {
        s(self)
    }
}

impl IntoC for i64 {
    fn into_c(self) -> C {
        C::N(self.to_string())
    }
}

impl IntoC for i32 {
    fn into_c(self) -> C {
        C::N(self.to_string())
    }
}

pub type Rows = Vec<Vec<C>>;

#[derive(Clone, Default)]
pub struct TestXlsx {
    sheets: Vec<(String, Rows)>,
    inline: bool,
    stored: bool,
}

impl TestXlsx {
    pub fn new() -> TestXlsx {
        TestXlsx::default()
    }

    /// Adds or replaces a sheet (a replaced sheet keeps its position, like `LinkedHashMap.put`).
    pub fn sheet(mut self, name: &str, rows: Rows) -> TestXlsx {
        match self.sheets.iter_mut().find(|(n, _)| n == name) {
            Some(e) => e.1 = rows,
            None => self.sheets.push((name.to_string(), rows)),
        }
        self
    }

    pub fn inline_strings(mut self) -> TestXlsx {
        self.inline = true;
        self
    }

    /// Writes STORED zip entries instead of DEFLATED.
    pub fn stored(mut self) -> TestXlsx {
        self.stored = true;
        self
    }

    pub fn write(&self, file: &Path) -> PathBuf {
        let mut shared: Vec<String> = Vec::new();
        let mut wb = String::from(
            "<workbook xmlns=\"http://schemas.openxmlformats.org/spreadsheetml/2006/main\" \
             xmlns:r=\"http://schemas.openxmlformats.org/officeDocument/2006/relationships\"><sheets>",
        );
        let mut rels =
            String::from("<Relationships xmlns=\"http://schemas.openxmlformats.org/package/2006/relationships\">");
        let mut entries: Vec<(String, Vec<u8>)> = Vec::new();
        for (i, (name, rows)) in self.sheets.iter().enumerate() {
            let i = i + 1;
            wb.push_str(&format!("<sheet name=\"{name}\" sheetId=\"{i}\" r:id=\"rId{i}\"/>"));
            rels.push_str(&format!(
                "<Relationship Id=\"rId{i}\" Target=\"worksheets/sheet{i}.xml\" \
                 Type=\"http://schemas.openxmlformats.org/officeDocument/2006/relationships/worksheet\"/>"
            ));
            entries.push((format!("xl/worksheets/sheet{i}.xml"), self.sheet_xml(rows, &mut shared).into_bytes()));
        }
        wb.push_str("</sheets></workbook>");
        rels.push_str("</Relationships>");
        entries.push(("xl/workbook.xml".into(), wb.into_bytes()));
        entries.push(("xl/_rels/workbook.xml.rels".into(), rels.into_bytes()));
        if !shared.is_empty() {
            let mut sst = String::from("<sst xmlns=\"http://schemas.openxmlformats.org/spreadsheetml/2006/main\">");
            for s in &shared {
                sst.push_str(&format!("<si><t>{}</t></si>", escape(s)));
            }
            sst.push_str("</sst>");
            entries.push(("xl/sharedStrings.xml".into(), sst.into_bytes()));
        }
        let refs: Vec<(&str, &[u8])> = entries.iter().map(|(n, b)| (n.as_str(), b.as_slice())).collect();
        write_zip(file, &refs, !self.stored);
        file.to_path_buf()
    }

    fn sheet_xml(&self, rows: &Rows, shared: &mut Vec<String>) -> String {
        let mut sb =
            String::from("<worksheet xmlns=\"http://schemas.openxmlformats.org/spreadsheetml/2006/main\"><sheetData>");
        for (r, row) in rows.iter().enumerate() {
            sb.push_str(&format!("<row r=\"{}\">", r + 1));
            for (c, v) in row.iter().enumerate() {
                let reference = format!("{}{}", col(c), r + 1);
                match v {
                    C::Skip => {}
                    C::Blank => sb.push_str(&format!("<c r=\"{reference}\" s=\"1\"/>")),
                    C::N(n) => sb.push_str(&format!("<c r=\"{reference}\"><v>{n}</v></c>")),
                    C::S(s) if self.inline => sb.push_str(&format!(
                        "<c r=\"{reference}\" t=\"inlineStr\"><is><t>{}</t></is></c>",
                        escape(s)
                    )),
                    C::S(s) => {
                        let idx = match shared.iter().position(|x| x == s) {
                            Some(i) => i,
                            None => {
                                shared.push(s.clone());
                                shared.len() - 1
                            }
                        };
                        sb.push_str(&format!("<c r=\"{reference}\" t=\"s\"><v>{idx}</v></c>"));
                    }
                }
            }
            sb.push_str("</row>");
        }
        sb.push_str("</sheetData></worksheet>");
        sb
    }

    /// Made-up small map: a 3 m x 4 m loop plus a diagonal shortcut.
    ///
    /// ```text
    ///   D(0,4000) <-- C(3000,4000)
    ///     |   ^ (AC curve)  ^ (BC curve)
    ///     v                 |
    ///   A(0,0)  -->  B(3000,0)
    /// ```
    pub fn sample() -> TestXlsx {
        TestXlsx::new()
            .sheet(
                "Address",
                vec![
                    row!["NAME", "FAB_NAME", "POSITION_X", "POSITION_Y", "ZCU_NAME", "ZCU_TYPE"],
                    row!["n_A", "TFAB", 0, 0, "Z1", "STOP"],
                    row!["n_B", "TFAB", 3000, 0, "Z1", "RESET"],
                    row!["n_C", "TFAB", n("3000.0"), n("4000.0"), ",", "NONE"],
                    row!["n_D", "TFAB", 0, 4000, "Z2", "STOP"],
                ],
            )
            .sheet(
                "ZCU",
                vec![row!["NAME", "FAB_NAME"], row!["Z1", "TFAB"], row!["Z2", "TFAB"], row!["Z3", "TFAB"]],
            )
            .sheet(
                "Rail",
                vec![
                    row!["NAME", "FAB_NAME", "BAY_NAME", "FROM_NODE", "TO_NODE", "MAX_SPEED", "CURVE"],
                    row!["r_AB", "TFAB", "BAY1", "n_A", "n_B", 1, 0],
                    row!["r_BC", "TFAB", "BAY1", "n_B", "n_C", 1, 1],
                    row!["r_CD", "TFAB", "BAY2", "n_C", "n_D", 1, 0],
                    row!["r_DA", "TFAB", "BAY2", "n_D", "n_A", 1, 0],
                    row!["r_AC", "TFAB", "INTER", "n_A", "n_C", 1, 1],
                ],
            )
            .sheet(
                "Bay",
                vec![
                    row!["NAME", "FAB_NAME", "TYPE", "RETICLE", "NEIGHBOR_BAY"],
                    row!["BAY1", "TFAB", "INTRABAY", 0, "BAY2"],
                    row!["BAY2", "TFAB", "INTRABAY", 0, "BAY1"],
                ],
            )
            .sheet(
                "Equipment",
                vec![
                    row!["NAME", "TOOL_GROUP", "BAY", "WIDTH", "HEIGHT", "POSITION_X", "POSITION_Y"],
                    row!["EQ1", "TG", "BAY1", 1000, 800, 1500, -1000],
                    row!["EQ2", "TG", "BAY2", 1000, 800, "not-a-number", 5000],
                ],
            )
            .sheet(
                "Port",
                vec![
                    row!["NAME", "FAB_NAME", "PORT_TYPE", "EQP_NAME", "RAILLINE_NAME", "DISTANCE"],
                    row!["P1", "TFAB", "LSTB", ",", "r_AB", 1000],
                    row!["P2", "TFAB", "EQPPort", "EQ1", "r_AB", 1500],
                    row!["P3", "TFAB", "UTB", ",", "r_BC", 2000],
                    row!["P4", "TFAB", "RSTB", ",", "r_CD", 5000],
                    row!["P5", "TFAB", "RSTB", ",", "r_XX", 100],
                ],
            )
            .sheet(
                "VehicleType",
                vec![
                    row!["NAME", "SIZE", "MAX_SPEED", "ACCELERATION", "DECELERATION", "MIN_DISTANCE"],
                    row!["V0", 700, 1200, 2000, 3000, 100],
                ],
            )
    }
}

/// `A`, `B`, ..., `Z`, `AA`, ...
pub fn col(c: usize) -> String {
    let mut out = Vec::new();
    let mut n = c + 1;
    while n > 0 {
        out.push(b'A' + ((n - 1) % 26) as u8);
        n = (n - 1) / 26;
    }
    out.reverse();
    String::from_utf8(out).unwrap()
}

fn escape(s: &str) -> String {
    s.replace('&', "&amp;").replace('<', "&lt;").replace('>', "&gt;")
}

/// A minimal zip writer (local headers, central directory, end record), DEFLATED or STORED.
pub fn write_zip(file: &Path, entries: &[(&str, &[u8])], deflate: bool) {
    let mut out: Vec<u8> = Vec::new();
    let mut central: Vec<u8> = Vec::new();
    for (name, body) in entries {
        let mut crc = Crc::new();
        crc.update(body);
        let (method, data): (u16, Vec<u8>) = if deflate {
            let mut e = DeflateEncoder::new(Vec::new(), Compression::default());
            e.write_all(body).unwrap();
            (8, e.finish().unwrap())
        } else {
            (0, body.to_vec())
        };
        let offset = out.len() as u32;
        let mut h = Vec::new();
        h.extend_from_slice(&20u16.to_le_bytes()); // version needed
        h.extend_from_slice(&0x0800u16.to_le_bytes()); // UTF-8 names
        h.extend_from_slice(&method.to_le_bytes());
        h.extend_from_slice(&0u16.to_le_bytes()); // time
        h.extend_from_slice(&0x21u16.to_le_bytes()); // date 1980-01-01
        h.extend_from_slice(&crc.sum().to_le_bytes());
        h.extend_from_slice(&(data.len() as u32).to_le_bytes());
        h.extend_from_slice(&(body.len() as u32).to_le_bytes());
        h.extend_from_slice(&(name.len() as u16).to_le_bytes());
        h.extend_from_slice(&0u16.to_le_bytes()); // extra
        out.extend_from_slice(&0x0403_4b50u32.to_le_bytes());
        out.extend_from_slice(&h);
        out.extend_from_slice(name.as_bytes());
        out.extend_from_slice(&data);
        central.extend_from_slice(&0x0201_4b50u32.to_le_bytes());
        central.extend_from_slice(&20u16.to_le_bytes()); // version made by
        central.extend_from_slice(&h);
        central.extend_from_slice(&0u16.to_le_bytes()); // comment
        central.extend_from_slice(&0u16.to_le_bytes()); // disk
        central.extend_from_slice(&0u16.to_le_bytes()); // internal attrs
        central.extend_from_slice(&0u32.to_le_bytes()); // external attrs
        central.extend_from_slice(&offset.to_le_bytes());
        central.extend_from_slice(name.as_bytes());
    }
    let cd_offset = out.len() as u32;
    out.extend_from_slice(&central);
    out.extend_from_slice(&0x0605_4b50u32.to_le_bytes());
    out.extend_from_slice(&0u16.to_le_bytes());
    out.extend_from_slice(&0u16.to_le_bytes());
    out.extend_from_slice(&(entries.len() as u16).to_le_bytes());
    out.extend_from_slice(&(entries.len() as u16).to_le_bytes());
    out.extend_from_slice(&(central.len() as u32).to_le_bytes());
    out.extend_from_slice(&cd_offset.to_le_bytes());
    out.extend_from_slice(&0u16.to_le_bytes());
    std::fs::write(file, out).unwrap();
}

/// Workbook + rels for the given (sheet name, target) pairs, and the sheet parts, written as one zip.
pub fn raw_workbook(file: &Path, sheets: &[(&str, &str, &str)]) {
    let mut wb = String::from(
        "<workbook xmlns=\"http://schemas.openxmlformats.org/spreadsheetml/2006/main\" \
         xmlns:r=\"http://schemas.openxmlformats.org/officeDocument/2006/relationships\"><sheets>",
    );
    let mut rels =
        String::from("<Relationships xmlns=\"http://schemas.openxmlformats.org/package/2006/relationships\">");
    for (i, (name, target, _)) in sheets.iter().enumerate() {
        wb.push_str(&format!("<sheet name=\"{name}\" sheetId=\"{}\" r:id=\"rId{}\"/>", i + 1, i + 1));
        rels.push_str(&format!("<Relationship Id=\"rId{}\" Target=\"{target}\"/>", i + 1));
    }
    wb.push_str("</sheets></workbook>");
    rels.push_str("</Relationships>");
    let mut entries: Vec<(String, Vec<u8>)> =
        vec![("xl/workbook.xml".into(), wb.into_bytes()), ("xl/_rels/workbook.xml.rels".into(), rels.into_bytes())];
    for (_, target, body) in sheets {
        let path = target.strip_prefix('/').unwrap_or(target);
        let path = if path.starts_with("xl/") { path.to_string() } else { format!("xl/{path}") };
        entries.push((path, body.as_bytes().to_vec()));
    }
    let refs: Vec<(&str, &[u8])> = entries.iter().map(|(n, b)| (n.as_str(), b.as_slice())).collect();
    write_zip(file, &refs, true);
}

/// A temporary directory removed on drop.
pub struct TempDir(PathBuf);

impl TempDir {
    pub fn new() -> TempDir {
        static N: AtomicUsize = AtomicUsize::new(0);
        let p = std::env::temp_dir()
            .join(format!("oht-map-test-{}-{}", std::process::id(), N.fetch_add(1, Ordering::Relaxed)));
        std::fs::create_dir_all(&p).unwrap();
        TempDir(p)
    }

    pub fn path(&self) -> &Path {
        &self.0
    }

    pub fn join(&self, name: &str) -> PathBuf {
        self.0.join(name)
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

pub const SHEET_NS: &str = "<worksheet xmlns=\"http://schemas.openxmlformats.org/spreadsheetml/2006/main\"><sheetData>";
pub const SHEET_END: &str = "</sheetData></worksheet>";
