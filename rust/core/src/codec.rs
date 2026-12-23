//! Port of `LogBodyCodec.encode`: the value-free shape of a normalized raw line. A normal row keeps shape,
//! promoted columns and native JSON instead of the raw text, so every accepted row is rebuilt and compared
//! byte-for-byte before the raw may be discarded. Anything not reproducible goes to the failure table.
//!
//! Jackson semantics that the restore check depends on are reproduced explicitly:
//! * number nodes: integer tokens are Int/Long/BigInteger by range, others Double (`serde_json`
//!   `arbitrary_precision` keeps the token text); node equality compares kind and value, objects ignore order;
//! * object keys: last duplicate wins at the first position (`preserve_order`);
//! * unpaired UTF-16 surrogate escapes, which Jackson accepts and serde_json rejects, are masked with a
//!   same-length `￿` escape before parsing; a masked string fails as INVALID_UNICODE where Java would.

use std::borrow::Cow;
use std::collections::HashSet;

use serde_json::{Map, Number, Value};

use crate::record::LogEvent;
use crate::time::format_millis;

const MAX_DEPTH: usize = 128;
const ROOT_KEYS: [&str; 5] = ["time", "lvl", "grp", "ev", "data"];
/// Java `Map.of` key order as declared. Java's iteration order of that map is unspecified, so when several
/// promoted keys are invalid at once the Java reason may differ run to run; this port checks in this order.
pub const PROMOTED_KEYS: [&str; 9] = ["mth", "result", "err", "reason", "carrier_id", "carrier", "port_id", "node", "name"];
const SAFE_DOUBLE_INT: i64 = 9_007_199_254_740_991;
const MARKER: char = '\u{FFFF}';

pub type Failure = &'static str;

/// Result of encoding one VALID event: the shape and the parsed data tree (used for promoted columns).
pub struct Encoded {
    pub shape: String,
    pub data: Map<String, Value>,
}

pub fn encode(event: &LogEvent) -> Result<Encoded, Failure> {
    if event.parse_status.as_deref() != Some("VALID") {
        return Err("INVALID_LOG");
    }
    let raw = mask_lone_surrogates(&event.raw);
    let masked = matches!(raw, Cow::Owned(_));
    let root: Value = parse(&raw).ok_or("INVALID_JSON_OR_VALUE")?;
    let Value::Object(mut root) = root else { return Err("UNSUPPORTED_LOG_OBJECT") };
    if root.len() != ROOT_KEYS.len() || !matches!(root.get("data"), Some(Value::Object(_))) {
        return Err("UNSUPPORTED_LOG_OBJECT");
    }
    let mut encoder = ShapeEncoder::new(&raw);
    let shape = encoder.encode();
    let Some(Value::Object(root_data)) = root.remove("data") else { unreachable!("checked object") };
    drop(root);
    let data_json = event.data_json.as_deref().unwrap_or("");
    let data_json = mask_lone_surrogates(data_json);
    // Ingest keeps the exact source slice; only a byte-identical slice reuses the parsed tree (moved, not copied:
    // the same text yields the same tree, so Java's equality check holds trivially).
    let data = if shape.is_ok() && encoder.matches_data(&data_json) {
        root_data
    } else if data_json.trim_matches(is_ws).is_empty() {
        return Err("DATA_MISMATCH"); // Jackson readTree("") is a MissingNode, not an object.
    } else {
        let parsed = match parse(&data_json).ok_or("INVALID_JSON_OR_VALUE")? {
            Value::Object(d) => d,
            _ => return Err("DATA_MISMATCH"),
        };
        if !object_eq(&parsed, &root_data) {
            return Err("DATA_MISMATCH");
        }
        parsed
    };
    validate_data(&data, masked)?;
    let shape = shape?;
    let (rebuilt, data) = restore(&shape, event, data, masked, raw.len());
    if rebuilt? != *raw {
        return Err("UNSUPPORTED_RAW_FORMAT");
    }
    Ok(Encoded { shape, data })
}

fn parse(text: &str) -> Option<Value> {
    let mut de = serde_json::Deserializer::from_str(text);
    de.disable_recursion_limit();
    let v = serde::Deserialize::deserialize(&mut de).ok()?;
    de.end().ok()?;
    Some(v)
}

fn is_ws(c: char) -> bool {
    matches!(c, ' ' | '\t' | '\r' | '\n')
}

/// Replace `\uD800`-`\uDFFF` escapes that do not form a valid pair with `￿` (same byte length, so every
/// position stays the same). Only escapes inside JSON strings are considered.
pub fn mask_lone_surrogates(s: &str) -> Cow<'_, str> {
    if !s.contains("\\u") && !s.contains("\\U") {
        return Cow::Borrowed(s);
    }
    let b = s.as_bytes();
    let hex = |i: usize| -> Option<u32> {
        let h = b.get(i..i + 4)?;
        u32::from_str_radix(std::str::from_utf8(h).ok()?, 16).ok()
    };
    let unicode_escape = |i: usize| -> Option<u32> {
        (b.get(i) == Some(&b'\\') && b.get(i + 1) == Some(&b'u')).then(|| hex(i + 2)).flatten()
    };
    let mut lone = Vec::new();
    let (mut i, mut in_string) = (0usize, false);
    while i < b.len() {
        let c = b[i];
        if !in_string {
            if c == b'"' {
                in_string = true;
            }
            i += 1;
            continue;
        }
        match c {
            b'"' => {
                in_string = false;
                i += 1;
            }
            b'\\' => match unicode_escape(i) {
                Some(cp @ 0xD800..=0xDBFF) => match unicode_escape(i + 6) {
                    Some(0xDC00..=0xDFFF) => i += 12,
                    _ => {
                        lone.push(i);
                        i += 6;
                        let _ = cp;
                    }
                },
                Some(0xDC00..=0xDFFF) => {
                    lone.push(i);
                    i += 6;
                }
                Some(_) => i += 6,
                None => i += 2,
            },
            _ => i += 1,
        }
    }
    if lone.is_empty() {
        return Cow::Borrowed(s);
    }
    let mut out = s.as_bytes().to_vec();
    for at in lone {
        out[at..at + 6].copy_from_slice(b"\\uffff");
    }
    Cow::Owned(String::from_utf8(out).expect("ASCII replacement keeps UTF-8"))
}

// ---------- Jackson node semantics ----------

#[derive(Debug, PartialEq)]
pub enum Num {
    Int(i64), // IntNode or LongNode; `int_kind` keeps them apart for equality
    Big(String),
    Double(f64),
}

/// Jackson number node for a JSON number token.
pub fn num(n: &Number) -> Num {
    // arbitrary_precision keeps the token text; borrowing it avoids a String per number.
    let text = n.as_str();
    if text.contains(['.', 'e', 'E']) {
        Num::Double(text.parse().unwrap_or(f64::NAN))
    } else if let Ok(v) = text.parse::<i64>() {
        Num::Int(v)
    } else {
        Num::Big(text.to_string())
    }
}

fn number_eq(a: &Number, b: &Number) -> bool {
    match (num(a), num(b)) {
        // IntNode vs LongNode are different classes even for the same value.
        (Num::Int(x), Num::Int(y)) => x == y && i32::try_from(x).is_ok() == i32::try_from(y).is_ok(),
        (Num::Big(x), Num::Big(y)) => x == y,
        // DoubleNode.equals uses Double.compare: 0.0 != -0.0, NaN == NaN.
        (Num::Double(x), Num::Double(y)) => x.to_bits() == y.to_bits() || (x.is_nan() && y.is_nan()),
        _ => false,
    }
}

fn value_eq(a: &Value, b: &Value) -> bool {
    match (a, b) {
        (Value::Null, Value::Null) => true,
        (Value::Bool(x), Value::Bool(y)) => x == y,
        (Value::String(x), Value::String(y)) => x == y,
        (Value::Number(x), Value::Number(y)) => number_eq(x, y),
        (Value::Array(x), Value::Array(y)) => x.len() == y.len() && x.iter().zip(y).all(|(p, q)| value_eq(p, q)),
        (Value::Object(x), Value::Object(y)) => object_eq(x, y),
        _ => false,
    }
}

fn object_eq(a: &Map<String, Value>, b: &Map<String, Value>) -> bool {
    a.len() == b.len() && a.iter().all(|(k, v)| b.get(k).is_some_and(|w| value_eq(v, w)))
}

fn as_double(n: &Number) -> f64 {
    match num(n) {
        Num::Int(v) => v as f64,
        Num::Big(t) => t.parse().unwrap_or(f64::NAN),
        Num::Double(d) => d,
    }
}

// ---------- validation (validateData / validateNativeValue) ----------

fn validate_data(data: &Map<String, Value>, masked: bool) -> Result<(), Failure> {
    for key in PROMOTED_KEYS {
        match data.get(key) {
            None | Some(Value::Null) => {}
            Some(v) if key == "node" => {
                let ok = matches!(v, Value::Number(n) if matches!(num(n), Num::Int(i) if i32::try_from(i).is_ok()));
                if !ok {
                    return Err("INVALID_PROMOTED_NODE");
                }
            }
            Some(Value::String(_)) => {}
            Some(_) => return Err("INVALID_PROMOTED_STRING"),
        }
    }
    if let (Some(c), Some(id)) = (data.get("carrier"), data.get("carrier_id")) {
        if !c.is_null() && !id.is_null() && !value_eq(c, id) {
            return Err("CONFLICTING_CARRIER_KEYS");
        }
    }
    validate_object(data, 0, masked).map(|_| ())
}

fn validate_object(map: &Map<String, Value>, depth: usize, masked: bool) -> Result<u8, Failure> {
    if depth > MAX_DEPTH {
        return Err("NESTING_TOO_DEEP");
    }
    for (key, value) in map {
        // Native JSON reads dots as path separators, unlike the literal keys of a JSON object.
        if key.contains('.') {
            return Err("UNSUPPORTED_JSON_KEY");
        }
        if masked && key.contains(MARKER) {
            return Err("INVALID_UNICODE");
        }
        validate_value(value, depth + 1, masked)?;
    }
    Ok(0)
}

/// Numeric kinds: 1 = float, 2 = integer outside ±(2^53-1). Flags propagate through nested arrays and stop at
/// object boundaries; an array holding both would lose precision in native JSON.
fn validate_value(value: &Value, depth: usize, masked: bool) -> Result<u8, Failure> {
    if depth > MAX_DEPTH {
        return Err("NESTING_TOO_DEEP");
    }
    match value {
        Value::Object(m) => validate_object(m, depth, masked),
        Value::Array(items) => {
            let mut kinds = 0;
            for child in items {
                kinds |= validate_value(child, depth + 1, masked)?;
            }
            if kinds == 3 {
                return Err("UNSAFE_MIXED_NUMERIC_ARRAY");
            }
            Ok(kinds)
        }
        Value::Number(n) => match num(n) {
            Num::Int(i) => Ok(if !(-SAFE_DOUBLE_INT..=SAFE_DOUBLE_INT).contains(&i) { 2 } else { 0 }),
            Num::Big(t) => {
                let negative = t.starts_with('-');
                let fits_u64 = !negative && t.parse::<u64>().is_ok();
                if !fits_u64 {
                    // Below Long.MIN_VALUE (it would have parsed as i64 otherwise) or above 2^64-1.
                    return Err("UNSUPPORTED_INTEGER_RANGE");
                }
                Ok(2)
            }
            Num::Double(d) => {
                if !d.is_finite() {
                    return Err("UNSUPPORTED_FLOAT_RANGE");
                }
                Ok(1)
            }
        },
        _ => Ok(0),
    }
}

// ---------- shape scanning ----------

struct Scanner<'a> {
    input: &'a str,
    bytes: &'a [u8],
    out: String,
    pos: usize,
}

impl<'a> Scanner<'a> {
    fn new(input: &'a str) -> Scanner<'a> {
        Self::with_capacity(input, input.len().min(512))
    }

    fn with_capacity(input: &'a str, capacity: usize) -> Scanner<'a> {
        Scanner { input, bytes: input.as_bytes(), out: String::with_capacity(capacity), pos: 0 }
    }

    fn peek(&self) -> u8 {
        self.bytes.get(self.pos).copied().unwrap_or(0)
    }

    fn whitespace(&mut self) {
        let start = self.pos;
        while matches!(self.peek(), b' ' | b'\t' | b'\r' | b'\n') {
            self.pos += 1;
        }
        self.out.push_str(&self.input[start..self.pos]);
    }

    fn punctuation(&mut self, expected: u8) -> Result<(), Failure> {
        if self.peek() != expected {
            return Err("INVALID_SHAPE_SYNTAX");
        }
        self.out.push(expected as char);
        self.pos += 1;
        Ok(())
    }

    fn skip_string(&mut self) -> Result<(), Failure> {
        if self.peek() != b'"' {
            return Err("INVALID_SHAPE_SYNTAX");
        }
        self.pos += 1;
        while self.pos < self.bytes.len() {
            let c = self.bytes[self.pos];
            self.pos += 1;
            if c == b'\\' {
                if self.pos >= self.bytes.len() {
                    return Err("INVALID_SHAPE_SYNTAX");
                }
                self.pos += 1;
            } else if c == b'"' {
                return Ok(());
            }
        }
        Err("INVALID_SHAPE_SYNTAX")
    }

    fn key(&mut self, seen: &mut HashSet<String>, root: bool) -> Result<String, Failure> {
        self.whitespace();
        let from = self.pos;
        self.skip_string()?;
        let token = &self.input[from..self.pos];
        let name = if token.contains('\\') {
            serde_json::from_str::<String>(token).map_err(|_| "INVALID_STORED_LOG")?
        } else {
            token[1..token.len() - 1].to_string()
        };
        if !seen.insert(name.clone()) {
            return Err("DUPLICATE_JSON_KEY");
        }
        if root && !ROOT_KEYS.contains(&name.as_str()) {
            return Err("UNSUPPORTED_ROOT_KEY");
        }
        self.out.push_str(token);
        self.whitespace();
        self.punctuation(b':')?;
        Ok(name)
    }

    fn finish(&mut self) -> Result<(), Failure> {
        self.whitespace();
        if self.pos != self.bytes.len() {
            return Err("INVALID_SHAPE_SYNTAX");
        }
        Ok(())
    }
}

struct ShapeEncoder<'a> {
    s: Scanner<'a>,
    data_start: Option<usize>,
    data_end: Option<usize>,
}

impl<'a> ShapeEncoder<'a> {
    fn new(input: &'a str) -> ShapeEncoder<'a> {
        ShapeEncoder { s: Scanner::new(input), data_start: None, data_end: None }
    }

    fn matches_data(&self, data: &str) -> bool {
        match (self.data_start, self.data_end) {
            (Some(a), Some(b)) => &self.s.input[a..b] == data,
            _ => false,
        }
    }

    fn encode(&mut self) -> Result<String, Failure> {
        self.value(0)?;
        self.s.finish()?;
        Ok(std::mem::take(&mut self.s.out))
    }

    fn value(&mut self, depth: usize) -> Result<(), Failure> {
        if depth > MAX_DEPTH {
            return Err("NESTING_TOO_DEEP");
        }
        let s = &mut self.s;
        s.whitespace();
        match s.peek() {
            b'{' => {
                s.punctuation(b'{')?;
                s.whitespace();
                let mut seen = HashSet::new();
                if self.s.peek() != b'}' {
                    loop {
                        let name = self.s.key(&mut seen, depth == 0)?;
                        let root_data = depth == 0 && name == "data";
                        if root_data {
                            self.s.whitespace();
                            self.data_start = Some(self.s.pos);
                        }
                        self.value(depth + 1)?;
                        if root_data {
                            self.data_end = Some(self.s.pos);
                        }
                        self.s.whitespace();
                        if self.s.peek() != b',' {
                            break;
                        }
                        self.s.punctuation(b',')?;
                    }
                }
                self.s.punctuation(b'}')
            }
            b'[' => {
                s.punctuation(b'[')?;
                s.whitespace();
                if self.s.peek() != b']' {
                    loop {
                        self.value(depth + 1)?;
                        self.s.whitespace();
                        if self.s.peek() != b',' {
                            break;
                        }
                        self.s.punctuation(b',')?;
                    }
                }
                self.s.punctuation(b']')
            }
            b'"' => s.skip_string(),
            _ => {
                let start = s.pos;
                while s.pos < s.bytes.len() && !matches!(s.bytes[s.pos], b',' | b']' | b'}' | b' ' | b'\t' | b'\r' | b'\n') {
                    s.pos += 1;
                }
                let token = &s.input[start..s.pos];
                if token.is_empty() {
                    return Err("INVALID_SHAPE_SYNTAX");
                }
                let kind = match token {
                    "null" => "null",
                    "true" | "false" => "B",
                    t if t.contains(['.', 'e', 'E']) => "F",
                    _ => "I",
                };
                s.out.push_str(kind);
                Ok(())
            }
        }
    }
}

/// Rebuild the raw line from shape + stored values: time from `event_time` (millisecond pattern), lvl/grp/ev
/// from the event, data from the data tree. Promoted keys are restored from the same values they came from.
/// The data tree is moved into the restore values and handed back afterwards (no deep copy).
fn restore(
    shape: &str,
    event: &LogEvent,
    data: Map<String, Value>,
    masked: bool,
    raw_len: usize,
) -> (Result<String, Failure>, Map<String, Value>) {
    let text = |v: &Option<String>| v.clone().map(Value::String).unwrap_or(Value::Null);
    let mut values = Map::with_capacity(ROOT_KEYS.len());
    values.insert("time".into(), Value::String(format_millis(event.event_time)));
    values.insert("lvl".into(), text(&event.level));
    values.insert("grp".into(), text(&event.event_group));
    values.insert("ev".into(), text(&event.event_name));
    values.insert("data".into(), Value::Object(data));
    let root = Value::Object(values);
    let mut d = ShapeDecoder { s: Scanner::with_capacity(shape, raw_len), masked };
    let rebuilt = d.value(Some(&root), 0).and_then(|_| d.s.finish()).map(|_| std::mem::take(&mut d.s.out));
    let Value::Object(mut values) = root else { unreachable!("object") };
    let Some(Value::Object(data)) = values.remove("data") else { unreachable!("data object") };
    (rebuilt, data)
}

/// Stored columns that `LogBodyCodec.decode` reads back (Java `DocumentedLogReader.codecColumns`). `None` is a SQL
/// NULL, which Java turns into a `NullNode`.
#[derive(Clone, Debug)]
pub struct StoredColumns {
    pub event_time: crate::time::Instant,
    pub level: Option<String>,
    pub event_group: Option<String>,
    pub event_name: Option<String>,
    pub method: Option<String>,
    pub result: Option<String>,
    pub err_text: Option<String>,
    pub reason: Option<String>,
    pub carrier_id: Option<String>,
    pub port_id: Option<String>,
    pub alarm_name: Option<String>,
    pub node: Option<i32>,
}

/// Java `LogBodyCodec.Decoded`: the rebuilt raw line and its full `data` object (re-read from that raw line).
#[derive(Debug)]
pub struct Restored {
    pub raw: String,
    pub data: Map<String, Value>,
}

/// Port of `LogBodyCodec.decode(shape, remainingDataJson, columns)`: native JSON without the promoted keys
/// (`toJSONString(data)`) plus the promoted columns are put back into the shape. Error codes are the Java ones.
pub fn decode(shape: &str, remaining_json: &str, columns: &StoredColumns) -> Result<Restored, Failure> {
    let remaining = preserve_negative_zero(remaining_json)?;
    // Jackson readTree("") is a MissingNode (not an object); malformed JSON is a JacksonException.
    let mut data = if remaining.trim_matches(is_ws).is_empty() {
        return Err("INVALID_STORED_DATA");
    } else {
        match parse(&remaining).ok_or("INVALID_STORED_LOG")? {
            Value::Object(m) => m,
            _ => return Err("INVALID_STORED_DATA"),
        }
    };
    let text = |v: &Option<String>| v.clone().map(Value::String).unwrap_or(Value::Null);
    let promoted = [
        ("mth", text(&columns.method)),
        ("result", text(&columns.result)),
        ("err", text(&columns.err_text)),
        ("reason", text(&columns.reason)),
        ("carrier_id", text(&columns.carrier_id)),
        ("carrier", text(&columns.carrier_id)),
        ("port_id", text(&columns.port_id)),
        ("node", columns.node.map(|n| Value::Number(n.into())).unwrap_or(Value::Null)),
        ("name", text(&columns.alarm_name)),
    ];
    for (key, value) in promoted {
        data.insert(key.to_string(), value);
    }
    let mut values = Map::with_capacity(ROOT_KEYS.len());
    values.insert("time".into(), Value::String(format_millis(columns.event_time)));
    values.insert("lvl".into(), text(&columns.level));
    values.insert("grp".into(), text(&columns.event_group));
    values.insert("ev".into(), text(&columns.event_name));
    values.insert("data".into(), Value::Object(data));
    let root = Value::Object(values);
    let mut d = ShapeDecoder { s: Scanner::with_capacity(shape, shape.len() + remaining.len()), masked: false };
    d.value(Some(&root), 0)?;
    d.s.finish()?;
    let raw = std::mem::take(&mut d.s.out);
    match parse(&raw).ok_or("INVALID_STORED_LOG")? {
        Value::Object(mut full) => match full.shift_remove("data") {
            Some(Value::Object(data)) => Ok(Restored { raw, data }),
            _ => Err("INVALID_STORED_SHAPE"),
        },
        _ => Err("INVALID_STORED_SHAPE"),
    }
}

/// Java `preserveNegativeZero`: ClickHouse writes a Float64 `-0.0` as the integer-looking token `-0`.
fn preserve_negative_zero(json: &str) -> Result<Cow<'_, str>, Failure> {
    let b = json.as_bytes();
    let mut out: Option<String> = None;
    let (mut copied, mut string, mut i) = (0usize, false, 0usize);
    while i < b.len() {
        let ch = b[i];
        if string && ch == b'\\' {
            i += 1;
            if i >= b.len() {
                return Err("INVALID_STORED_DATA");
            }
        } else if ch == b'"' {
            string = !string;
        } else if !string
            && ch == b'-'
            && b.get(i + 1) == Some(&b'0')
            && (i + 2 == b.len() || b",]} \t\r\n".contains(&b[i + 2]))
        {
            let o = out.get_or_insert_with(|| String::with_capacity(json.len() + 8));
            o.push_str(&json[copied..i]);
            o.push_str("-0.0");
            i += 1;
            copied = i + 1;
        }
        i += 1;
    }
    Ok(match out {
        None => Cow::Borrowed(json),
        Some(mut o) => {
            o.push_str(&json[copied..]);
            Cow::Owned(o)
        }
    })
}

struct ShapeDecoder<'a> {
    s: Scanner<'a>,
    masked: bool,
}

impl ShapeDecoder<'_> {
    fn value(&mut self, stored: Option<&Value>, depth: usize) -> Result<(), Failure> {
        if depth > MAX_DEPTH {
            return Err("NESTING_TOO_DEEP");
        }
        self.s.whitespace();
        match self.s.peek() {
            b'{' => {
                self.s.punctuation(b'{')?;
                self.s.whitespace();
                let mut seen = HashSet::new();
                if self.s.peek() != b'}' {
                    loop {
                        let name = self.s.key(&mut seen, depth == 0)?;
                        let child = stored.and_then(|v| v.as_object()).and_then(|m| m.get(&name));
                        self.value(child, depth + 1)?;
                        self.s.whitespace();
                        if self.s.peek() != b',' {
                            break;
                        }
                        self.s.punctuation(b',')?;
                    }
                }
                self.s.punctuation(b'}')
            }
            b'[' => {
                self.s.punctuation(b'[')?;
                self.s.whitespace();
                let array = stored.and_then(|v| v.as_array());
                // A single string element leaves `[]` in the shape; the stored array supplies the length.
                if self.s.peek() != b']' || array.is_some_and(|a| !a.is_empty()) {
                    let mut index = 0;
                    loop {
                        let child = array.and_then(|a| a.get(index));
                        index += 1;
                        self.value(child, depth + 1)?;
                        self.s.whitespace();
                        if self.s.peek() != b',' {
                            break;
                        }
                        self.s.punctuation(b',')?;
                    }
                    if array.is_none_or(|a| a.len() != index) {
                        return Err("ARRAY_LENGTH_MISMATCH");
                    }
                }
                self.s.punctuation(b']')
            }
            b'n' => {
                if !self.s.input[self.s.pos..].starts_with("null") {
                    return Err("INVALID_SHAPE_SYNTAX");
                }
                self.s.pos += 4;
                self.s.out.push_str("null");
                Ok(())
            }
            b'I' => {
                self.s.pos += 1;
                let Some(Value::Number(n)) = stored else { return Err("MISSING_NUMERIC_VALUE") };
                let text = match num(n) {
                    Num::Int(v) => v.to_string(),
                    Num::Big(t) => t,
                    // new BigDecimal(Double.toString(d)).toBigIntegerExact(): exact for integral doubles.
                    Num::Double(d) if d.is_finite() && d.fract() == 0.0 => format!("{d:.0}"),
                    Num::Double(_) => return Err("INVALID_STORED_LOG"),
                };
                self.s.out.push_str(&text);
                Ok(())
            }
            b'F' => {
                self.s.pos += 1;
                let Some(Value::Number(n)) = stored else { return Err("MISSING_NUMERIC_VALUE") };
                let text = python_float(as_double(n))?;
                self.s.out.push_str(&text);
                Ok(())
            }
            b'B' => {
                self.s.pos += 1;
                let text = match stored {
                    Some(Value::Bool(b)) => b.to_string(),
                    // Native JSON promotes [1,true] to Array(Int64); the shape keeps the boolean kind.
                    Some(Value::Number(n)) if as_double(n) == 0.0 || as_double(n) == 1.0 => (as_double(n) == 1.0).to_string(),
                    // ["x",true] is promoted to Array(String).
                    Some(Value::String(s)) if s == "true" || s == "false" => s.clone(),
                    _ => return Err("MISSING_BOOLEAN_VALUE"),
                };
                self.s.out.push_str(&text);
                Ok(())
            }
            c => {
                if !matches!(c, b',' | b'}' | b']') {
                    return Err("INVALID_SHAPE_SYNTAX");
                }
                let Some(Value::String(s)) = stored else { return Err("MISSING_STRING_VALUE") };
                if self.masked && s.contains(MARKER) {
                    return Err("INVALID_UNICODE");
                }
                quote(&mut self.s.out, s);
                Ok(())
            }
        }
    }
}

/// Java `quote`: only `\" \\ \b \f \n \r \t` and lowercase `\u00xx` for other controls; everything else as is.
fn quote(out: &mut String, value: &str) {
    out.push('"');
    for ch in value.chars() {
        match ch {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\u{8}' => out.push_str("\\b"),
            '\u{c}' => out.push_str("\\f"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            c if (c as u32) < 0x20 => out.push_str(&format!("\\u00{:02x}", c as u32)),
            c => out.push(c),
        }
    }
    out.push('"');
}

/// Python `repr(float)`: shortest round-trip digits; positional for 1e-4 <= |x| < 1e16, else `d.ddde±XX`.
pub fn python_float(number: f64) -> Result<String, Failure> {
    if !number.is_finite() {
        return Err("UNSUPPORTED_FLOAT_RANGE");
    }
    if number == 0.0 {
        return Ok(if number.is_sign_negative() { "-0.0" } else { "0.0" }.to_string());
    }
    // Rust's `{:e}` prints the shortest digits that round-trip, e.g. "1.5e16", "5e-324", "-1.2345e-5".
    let sci = format!("{:e}", number.abs());
    let (mantissa, exponent) = sci.split_once('e').expect("exponent form");
    let exponent: i32 = exponent.parse().expect("exponent");
    let digits: String = mantissa.chars().filter(|c| *c != '.').collect();
    let sign = if number < 0.0 { "-" } else { "" };
    let absolute = number.abs();
    if (1e-4..1e16).contains(&absolute) {
        let point = exponent + 1; // digits before the decimal point
        let body = if point <= 0 {
            format!("0.{}{}", "0".repeat((-point) as usize), digits)
        } else if point as usize >= digits.len() {
            format!("{}{}.0", digits, "0".repeat(point as usize - digits.len()))
        } else {
            format!("{}.{}", &digits[..point as usize], &digits[point as usize..])
        };
        return Ok(format!("{sign}{body}"));
    }
    let mantissa = if digits.len() == 1 { digits.clone() } else { format!("{}.{}", &digits[..1], &digits[1..]) };
    Ok(format!("{sign}{mantissa}e{}{:02}", if exponent < 0 { "-" } else { "+" }, exponent.abs()))
}

#[cfg(test)]
mod tests;
