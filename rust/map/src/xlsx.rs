//! `XlsxWorkbook`: reads xlsx sheets as "header -> value" rows with zip + a pull XML parser (no formatting,
//! no formula evaluation). Same row rule as the Java reader: only a `<row>`
//! with at least one `<c>` counts, the first counted row is the header. Node and link numbers come from row
//! order, so this rule must not change.
//!
//! Like Java's `ZipFile`: entries are found by exact name (or name + "/"), only STORED and DEFLATED parts are
//! read, CRCs are not checked, and each part's inflated size is counted against `max_entry_bytes`.

use std::collections::{BTreeMap, HashMap};
use std::fs::File;
use std::io::{BufReader, Read};
use std::path::Path;

use zip::result::ZipError;
use zip::{CompressionMethod, ZipArchive};

use crate::java;
use crate::xml::{decode, Ev, Stax, XmlError};

const MAIN_NS: &str = "http://schemas.openxmlformats.org/spreadsheetml/2006/main";
const REL_NS: &str = "http://schemas.openxmlformats.org/officeDocument/2006/relationships";
const MAX_ENTRIES: usize = 2_000;
/// Excel's last column (XFD). A header cell beyond it is a format error, so no huge header is built.
const MAX_COLUMN: i32 = 16_383;

const NOT_A_ZIP: &str = "not a zip (xlsx) file";
const MALFORMED: &str = "malformed workbook XML";
const OVER_LIMIT: &str = "workbook part exceeds oht.map.max-entry-bytes";

#[derive(Debug)]
pub enum XlsxError {
    /// `XlsxFormatException`: the content is not a usable xlsx (same file, same result).
    Format(String),
    /// `IOException`: reading the file failed (may be temporary).
    Io(std::io::Error),
    /// An unchecked Java exception (e.g. a `<sheet>` without `name` hits `Set.of(..).contains(null)`).
    Runtime(&'static str),
}

fn format(msg: impl Into<String>) -> XlsxError {
    XlsxError::Format(msg.into())
}

/// One sheet: the header and data rows. Values are the stored cell strings (numbers too); empty is `None`.
#[derive(Debug)]
pub struct Sheet {
    pub name: String,
    pub header: Vec<Option<String>>,
    pub rows: Vec<Row>,
    /// header name -> value slot (a duplicated name keeps the last column, like `HashMap.put`)
    slots: HashMap<String, usize>,
}

#[derive(Debug)]
pub struct Row {
    /// Excel row number (for messages, from 1)
    pub number: i32,
    values: Vec<Option<String>>,
}

impl Sheet {
    /// `Row.get(column)`.
    pub fn get<'r>(&self, row: &'r Row, column: &str) -> Option<&'r str> {
        self.slots.get(column).and_then(|&s| row.values[s].as_deref())
    }

    /// `header().contains(column)`.
    pub fn has_column(&self, column: &str) -> bool {
        self.header.iter().any(|h| h.as_deref() == Some(column))
    }
}

pub struct Workbook {
    sheets: Vec<Sheet>,
}

impl Workbook {
    pub fn sheet(&self, name: &str) -> Option<&Sheet> {
        self.sheets.iter().find(|s| s.name == name)
    }

    pub fn has(&self, name: &str) -> bool {
        self.sheet(name).is_some()
    }

    /// `XlsxWorkbook.read(file, wanted, maxEntryBytes)`. Sheets not in `wanted` are skipped.
    pub fn read(file: &Path, wanted: &[&str], max_entry_bytes: u64) -> Result<Workbook, XlsxError> {
        let f = File::open(file).map_err(XlsxError::Io)?;
        let archive = ZipArchive::new(BufReader::new(f)).map_err(|e| match e {
            ZipError::Io(io) if io.kind() != std::io::ErrorKind::UnexpectedEof => XlsxError::Io(io),
            _ => format(NOT_A_ZIP),
        })?;
        if archive.len() > MAX_ENTRIES {
            return Err(format("too many zip entries"));
        }
        let mut r = Reader { zip: archive, limit: max_entry_bytes };
        let shared = r.shared_strings()?;
        let targets = r.sheet_targets()?;
        let mut sheets = Vec::new();
        for (name, target) in &targets {
            let name = name.as_deref().ok_or(XlsxError::Runtime("sheet without a name"))?;
            if wanted.contains(&name) {
                sheets.push(r.sheet(name, target, &shared)?);
            }
        }
        Ok(Workbook { sheets })
    }
}

/// How a part's bytes ended.
#[derive(Clone, Copy, PartialEq)]
enum Tail {
    Complete,
    /// more than the limit: only the bytes Java's parser gets before its read crosses the limit are kept
    OverLimit,
    /// the compressed data broke off (Java's inflater throws inside the XML parser)
    Corrupt,
}

struct Part {
    data: Vec<u8>,
    tail: Tail,
}

impl Part {
    /// A part longer than `limit` (`data` holds at least its first `limit` bytes).
    fn over_limit(mut data: Vec<u8>, limit: u64) -> Part {
        data.truncate(limit as usize);
        let visible = java_visible(&data, limit);
        data.truncate(visible);
        Part { data, tail: Tail::OverLimit }
    }

    /// The error Java reports when the XML parser fails on this part.
    fn xml_error(&self) -> XlsxError {
        format(if self.tail == Tail::OverLimit { OVER_LIMIT } else { MALFORMED })
    }
}

struct Reader {
    zip: ZipArchive<BufReader<File>>,
    limit: u64,
}

impl Reader {
    /// `ZipFile.getEntry`: the exact name, else the name with a trailing slash.
    fn find(&self, name: &str) -> Option<usize> {
        self.zip.index_for_name(name).or_else(|| {
            if name.ends_with('/') {
                None
            } else {
                self.zip.index_for_name(&format!("{name}/"))
            }
        })
    }

    fn required(&self, name: &str) -> Result<usize, XlsxError> {
        self.find(name).ok_or_else(|| format(format!("missing workbook part {name}")))
    }

    fn open(&mut self, index: usize) -> Result<Part, XlsxError> {
        let limit = self.limit;
        let mut f = self.zip.by_index_raw(index).map_err(|_| format(MALFORMED))?;
        let method = f.compression();
        if method == CompressionMethod::STORE {
            let mut data = Vec::new();
            match f.by_ref().take(limit.saturating_add(1)).read_to_end(&mut data) {
                Ok(_) => {
                    if data.len() as u64 > limit {
                        Ok(Part::over_limit(data, limit))
                    } else {
                        Ok(Part { data, tail: Tail::Complete })
                    }
                }
                Err(_) => Ok(Part { data, tail: Tail::Corrupt }),
            }
        } else if method == CompressionMethod::DEFLATE {
            // a read failure leaves the deflate stream short, which `inflate` reports as corrupt
            let mut raw = Vec::new();
            let _ = f.read_to_end(&mut raw);
            Ok(inflate(&raw, limit))
        } else {
            Err(format(NOT_A_ZIP))
        }
    }

    fn parse<T>(
        &mut self,
        index: usize,
        body: impl FnOnce(&mut Stax<'_>) -> Result<T, Failure>,
    ) -> Result<T, XlsxError> {
        let part = self.open(index)?;
        let complete = part.tail == Tail::Complete;
        let data = decode(&part.data, complete).map_err(|_| format(MALFORMED))?;
        let mut stax = Stax::new(&data, complete);
        let out = body(&mut stax).map_err(|f| match f {
            Failure::Xml(XmlError::Malformed) => format(MALFORMED),
            Failure::Xml(XmlError::Truncated) => part.xml_error(),
            Failure::Format(m) => format(m),
        })?;
        if !complete {
            // Java's stream fails once the parser reads past the part's valid bytes.
            return Err(part.xml_error());
        }
        Ok(out)
    }

    fn shared_strings(&mut self) -> Result<Vec<String>, XlsxError> {
        let Some(index) = self.find("xl/sharedStrings.xml") else {
            return Ok(Vec::new());
        };
        self.parse(index, |r| {
            let mut out = Vec::new();
            let mut sb: Option<String> = None;
            while let Some(ev) = r.next()? {
                match ev {
                    Ev::Start(s) if s.local == "si" => sb = Some(String::new()),
                    Ev::Start(s) if s.local == "t" && sb.is_some() => {
                        let t = r.element_text()?;
                        sb.as_mut().unwrap().push_str(&t);
                    }
                    Ev::End { local, .. } if local == "si" && sb.is_some() => out.push(sb.take().unwrap()),
                    _ => {}
                }
            }
            Ok(out)
        })
    }

    /// Sheet name -> path inside the zip, in workbook order (a repeated name keeps its first position and
    /// the last target, like `LinkedHashMap.put`).
    fn sheet_targets(&mut self) -> Result<Vec<(Option<String>, String)>, XlsxError> {
        let rels_index = self.required("xl/_rels/workbook.xml.rels")?;
        let rels: HashMap<Option<String>, Option<String>> = self.parse(rels_index, |r| {
            let mut rels = HashMap::new();
            while let Some(ev) = r.next()? {
                if let Ev::Start(s) = ev {
                    if s.local == "Relationship" {
                        rels.insert(s.attr("Id").map(str::to_string), s.attr("Target").map(str::to_string));
                    }
                }
            }
            Ok(rels)
        })?;
        let wb_index = self.required("xl/workbook.xml")?;
        self.parse(wb_index, |r| {
            let mut out: Vec<(Option<String>, String)> = Vec::new();
            while let Some(ev) = r.next()? {
                if let Ev::Start(s) = ev {
                    if s.local == "sheet" {
                        let id = s.attr_ns(REL_NS, "id").map(str::to_string);
                        let target = rels
                            .get(&id)
                            .cloned()
                            .flatten()
                            .ok_or_else(|| Failure::Format("sheet relationship missing".into()))?;
                        let target = target.strip_prefix('/').unwrap_or(&target);
                        let target =
                            if target.starts_with("xl/") { target.to_string() } else { format!("xl/{target}") };
                        let name = s.attr("name").map(str::to_string);
                        match out.iter_mut().find(|(n, _)| *n == name) {
                            Some(e) => e.1 = target,
                            None => out.push((name, target)),
                        }
                    }
                }
            }
            Ok(out)
        })
    }

    fn sheet(&mut self, name: &str, target: &str, shared: &[String]) -> Result<Sheet, XlsxError> {
        let index = self.required(target)?;
        let (raw, numbers) = self.parse(index, |r| {
            let mut raw: Vec<BTreeMap<i32, Option<String>>> = Vec::new();
            let mut numbers: Vec<i32> = Vec::new();
            let mut row: Option<BTreeMap<i32, Option<String>>> = None;
            let mut row_number: i32 = 0;
            while let Some(ev) = r.next()? {
                match ev {
                    Ev::Start(s) if s.local == "row" => {
                        row = Some(BTreeMap::new());
                        row_number = match s.attr("r") {
                            None => row_number.wrapping_add(1),
                            Some(n) => parse_int(n)?,
                        };
                    }
                    Ev::Start(s) if s.local == "c" => {
                        let Some(cells) = row.as_mut() else {
                            return Err(Failure::Format(format!("cell outside a row in sheet {name}")));
                        };
                        let col = column(s.attr("r"), cells)?;
                        let value = cell(r, s.attr("t"), shared, name)?;
                        cells.insert(col, value);
                    }
                    Ev::End { local, .. } if local == "row" && row.is_some() => {
                        let cells = row.take().unwrap();
                        if !cells.is_empty() {
                            raw.push(cells);
                            numbers.push(row_number);
                        }
                    }
                    _ => {}
                }
            }
            Ok((raw, numbers))
        })?;
        if raw.is_empty() {
            return Ok(Sheet { name: name.to_string(), header: Vec::new(), rows: Vec::new(), slots: HashMap::new() });
        }
        let head = &raw[0];
        let last = *head.keys().next_back().unwrap();
        let header: Vec<Option<String>> = (0..=last).map(|i| head.get(&i).cloned().flatten()).collect();
        let mut slots: HashMap<String, usize> = HashMap::new();
        let mut slot_column: Vec<i32> = Vec::new();
        for (c, h) in header.iter().enumerate() {
            if let Some(h) = h {
                match slots.get(h) {
                    Some(&s) => slot_column[s] = c as i32,
                    None => {
                        slots.insert(h.clone(), slot_column.len());
                        slot_column.push(c as i32);
                    }
                }
            }
        }
        let rows = raw
            .iter()
            .zip(numbers.iter())
            .skip(1)
            .map(|(cells, &number)| Row {
                number,
                values: slot_column.iter().map(|c| cells.get(c).cloned().flatten()).collect(),
            })
            .collect();
        Ok(Sheet { name: name.to_string(), header, rows, slots })
    }
}

/// Failure inside a part's parse: XML-level (mapped by how the part ended) or a format error with a message.
enum Failure {
    Xml(XmlError),
    Format(String),
}

impl From<XmlError> for Failure {
    fn from(e: XmlError) -> Self {
        Failure::Xml(e)
    }
}

/// One cell's value. The parser is after `<c>`; on return it is after the matching `</c>` of the main
/// namespace (a `</c>` in another namespace does not end the cell, exactly like the Java loop).
fn cell(r: &mut Stax<'_>, cell_type: Option<&str>, shared: &[String], sheet: &str) -> Result<Option<String>, Failure> {
    let mut value: Option<String> = None;
    let mut inline: Option<String> = None;
    while let Some(ev) = r.next()? {
        match ev {
            Ev::Start(s) if s.local == "v" => value = Some(r.element_text()?),
            Ev::Start(s) if s.local == "is" => inline = Some(String::new()),
            Ev::Start(s) if s.local == "t" && inline.is_some() => {
                let t = r.element_text()?;
                inline.as_mut().unwrap().push_str(&t);
            }
            Ev::End { local, ns } if local == "c" && ns.as_deref() == Some(MAIN_NS) => break,
            _ => {}
        }
    }
    match cell_type {
        Some("inlineStr") => Ok(inline),
        Some("s") => match value {
            None => Ok(None),
            Some(v) => {
                let idx = parse_int(java::trim(&v))?;
                if idx < 0 || idx as usize >= shared.len() {
                    return Err(Failure::Format(format!("shared string index out of range in sheet {sheet}")));
                }
                Ok(Some(shared[idx as usize].clone()))
            }
        },
        Some("b") if value.is_some() => {
            Ok(Some(if java::trim(value.as_deref().unwrap()) == "1" { "TRUE" } else { "FALSE" }.to_string()))
        }
        _ => Ok(value),
    }
}

/// `"AB12"` -> 27. Without a reference: the column after the row's last cell.
fn column(reference: Option<&str>, row: &BTreeMap<i32, Option<String>>) -> Result<i32, Failure> {
    let Some(reference) = reference else {
        return Ok(row.keys().next_back().map_or(0, |&k| k.wrapping_add(1)));
    };
    let mut n: i32 = 0;
    let mut i = 0;
    for u in reference.encode_utf16() {
        if !java::is_letter_unit(u) {
            break;
        }
        n = n * 26 + (java::to_upper_unit(u) - 'A' as i32 + 1);
        i += 1;
        if n - 1 > MAX_COLUMN {
            return Err(Failure::Format("cell reference beyond column XFD".into()));
        }
    }
    if i == 0 {
        return Err(Failure::Format("bad cell reference".into()));
    }
    Ok(n - 1)
}

fn parse_int(s: &str) -> Result<i32, Failure> {
    java::parse_int(s).ok_or_else(|| Failure::Format("bad number in workbook structure".into()))
}

/// How many leading bytes of a part longer than `limit` the JDK StAX parser sees before `LimitedInputStream`
/// fails the read that crosses the limit. Measured on JDK 21: four 1-byte reads, one 28-byte read, then 1-byte
/// reads to the end of a leading XML declaration, then 8192-byte reads. (`ZipFile`'s inflater can return
/// shorter reads for parts over 64 KiB; those are not modeled.)
fn java_visible(data: &[u8], limit: u64) -> usize {
    let limit = limit as usize;
    if limit < 4 {
        return limit;
    }
    if limit < 32 {
        return 4;
    }
    let mut p = 32;
    let start = if data.starts_with(&[0xEF, 0xBB, 0xBF]) { 3 } else { 0 };
    if data[start..].starts_with(b"<?xml") {
        let decl_end = data[start..].windows(2).position(|w| w == b"?>").map_or(usize::MAX, |e| start + e + 2);
        if decl_end > limit {
            return limit;
        }
        p = p.max(decl_end);
    }
    p + (limit - p) / 8192 * 8192
}

/// Raw DEFLATE like `ZipFile`'s inflater stream: stops at the end of the deflate stream (trailing bytes are
/// ignored), counts output against `limit`, and treats corrupt or truncated data as a read failure.
fn inflate(raw: &[u8], limit: u64) -> Part {
    use flate2::{Decompress, FlushDecompress, Status};
    let mut d = Decompress::new(false);
    let mut out: Vec<u8> = Vec::new();
    let mut buf = vec![0u8; 64 * 1024];
    loop {
        let before_in = d.total_in();
        let before_out = d.total_out();
        let input = &raw[(before_in as usize).min(raw.len())..];
        let status = d.decompress(input, &mut buf, FlushDecompress::None);
        let produced = (d.total_out() - before_out) as usize;
        out.extend_from_slice(&buf[..produced]);
        if out.len() as u64 > limit {
            return Part::over_limit(out, limit);
        }
        match status {
            Ok(Status::StreamEnd) => return Part { data: out, tail: Tail::Complete },
            // no progress: the input ran out before the end of the stream
            Ok(_) if d.total_in() == before_in && produced == 0 => return Part { data: out, tail: Tail::Corrupt },
            Ok(_) => {}
            Err(_) => return Part { data: out, tail: Tail::Corrupt },
        }
    }
}
