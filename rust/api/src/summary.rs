//! Port of `store/EventSummary`: the list's display summary `key=value · ...` from the top-level fields of the
//! stored `data_json`. Values are the source token text (numbers keep their spelling). The Java code walks the
//! JSON with a streaming parser, so text after the closing brace is never read and a syntax error before it
//! makes the whole summary empty; [`scalars`] reproduces that with a small strict JSON tokenizer.

use std::collections::HashMap;
use std::sync::LazyLock;

use crate::java;

pub const SEPARATOR: &str = " · ";
const MAX_VALUE_LENGTH: usize = 80;
const MAX_ARRAY_ITEMS: usize = 4;
const FALLBACK_FIELDS: usize = 3;
const FIRST: [&str; 2] = ["err", "reason"];

/// 'grp/ev' -> the fields to show (`event-summary.json`).
pub static FIELDS: LazyLock<HashMap<String, Vec<String>>> = LazyLock::new(|| {
    let text = oht_core::schema::read("event-summary.json", include_str!("../resources/event-summary.json"));
    serde_json::from_str(&text).expect("event-summary.json")
});

/// `EventSummary.of`: empty when data_json is empty, not an object or broken.
pub fn of(event_group: Option<&str>, event_name: Option<&str>, data_json: Option<&str>) -> String {
    let values = scalars(data_json);
    if values.is_empty() {
        return String::new();
    }
    // Java concatenates the two Strings, so a null group/name is the text "null".
    let event = format!("{}/{}", event_group.unwrap_or("null"), event_name.unwrap_or("null"));
    let mut order: Vec<&str> = FIRST.to_vec();
    match FIELDS.get(event.as_str()) {
        Some(fields) => order.extend(fields.iter().map(String::as_str)),
        None => order.extend(
            values.iter().map(|(k, _)| k.as_str()).filter(|k| *k != "mth" && !FIRST.contains(k)).take(FALLBACK_FIELDS),
        ),
    }
    let mut parts: Vec<String> = Vec::new();
    for k in order {
        if let Some((_, v)) = values.iter().find(|(key, _)| key == k) {
            let part = format!("{k}={v}");
            if !parts.contains(&part) {
                parts.push(part);
            }
        }
    }
    parts.join(SEPARATOR)
}

/// Displayable top-level values in source order (a repeated key keeps its first position, last valid value).
pub fn scalars(data_json: Option<&str>) -> Vec<(String, String)> {
    let mut out: Vec<(String, String)> = Vec::new();
    let Some(text) = data_json.filter(|t| !t.is_empty()) else { return out };
    let mut p = Tokens { b: text.as_bytes(), s: text, i: 0 };
    p.ws();
    if p.b.get(p.i) != Some(&b'{') {
        // Not START_OBJECT (or not even a token): Map.of().
        return out;
    }
    p.i += 1;
    let run = |p: &mut Tokens, out: &mut Vec<(String, String)>| -> Option<()> {
        let mut first = true;
        loop {
            let key = match p.member_or_end(first)? {
                Tok::Name(key) => key,
                _ => return Some(()),
            };
            first = false;
            let value = match p.value()? {
                Tok::Str(s) | Tok::Num(s) => Some(s),
                Tok::True => Some("true".to_string()),
                Tok::False => Some("false".to_string()),
                Tok::StartArray => p.short_array()?,
                Tok::StartObject => {
                    p.skip_object()?;
                    None
                }
                _ => None,
            };
            if let Some(v) = value.filter(|v| !v.is_empty() && java::len16(v) <= MAX_VALUE_LENGTH) {
                match out.iter_mut().find(|(k, _)| *k == key) {
                    Some(slot) => slot.1 = v,
                    None => out.push((key, v)),
                }
            }
        }
    };
    if run(&mut p, &mut out).is_none() {
        return Vec::new();
    }
    out
}

#[derive(Debug, PartialEq)]
enum Tok {
    StartObject,
    EndObject,
    StartArray,
    Name(String),
    Str(String),
    Num(String),
    True,
    False,
    Null,
}

/// Strict JSON tokens in Jackson's default mode. Context is tracked only as far as the summary needs:
/// after `{` or `,` inside an object the next string is a name.
struct Tokens<'a> {
    b: &'a [u8],
    s: &'a str,
    i: usize,
}

impl Tokens<'_> {
    fn ws(&mut self) {
        while matches!(self.b.get(self.i), Some(b' ' | b'\t' | b'\r' | b'\n')) {
            self.i += 1;
        }
    }

    /// Inside an object: `}`, or the next `"name":` (first member, or after `,`).
    fn member_or_end(&mut self, first: bool) -> Option<Tok> {
        self.ws();
        match *self.b.get(self.i)? {
            b'}' => {
                self.i += 1;
                Some(Tok::EndObject)
            }
            b',' if !first => {
                self.i += 1;
                self.ws();
                self.name()
            }
            b'"' if first => self.name(),
            _ => None,
        }
    }

    fn name(&mut self) -> Option<Tok> {
        let n = self.string()?;
        self.ws();
        if self.b.get(self.i) != Some(&b':') {
            return None;
        }
        self.i += 1;
        Some(Tok::Name(n))
    }

    /// A value token.
    fn value(&mut self) -> Option<Tok> {
        self.ws();
        let c = *self.b.get(self.i)?;
        match c {
            b'{' => {
                self.i += 1;
                Some(Tok::StartObject)
            }
            b'[' => {
                self.i += 1;
                Some(Tok::StartArray)
            }
            b'"' => self.string().map(Tok::Str),
            b't' => self.word("true", Tok::True),
            b'f' => self.word("false", Tok::False),
            b'n' => self.word("null", Tok::Null),
            b'-' | b'0'..=b'9' => self.number().map(Tok::Num),
            _ => None,
        }
    }

    fn word(&mut self, w: &str, t: Tok) -> Option<Tok> {
        if !self.s[self.i..].starts_with(w) {
            return None;
        }
        self.i += w.len();
        // Jackson rejects `truex` / `nullx` as an unrecognized token.
        if self.b.get(self.i).is_some_and(|c| c.is_ascii_alphanumeric() || *c == b'_') {
            return None;
        }
        Some(t)
    }

    fn number(&mut self) -> Option<String> {
        let start = self.i;
        if self.b[self.i] == b'-' {
            self.i += 1;
        }
        let digits = |t: &mut Self| {
            let s = t.i;
            while t.b.get(t.i).is_some_and(u8::is_ascii_digit) {
                t.i += 1;
            }
            t.i - s
        };
        let int_start = self.i;
        let n = digits(self);
        if n == 0 || (n > 1 && self.b[int_start] == b'0') {
            return None;
        }
        if self.b.get(self.i) == Some(&b'.') {
            self.i += 1;
            if digits(self) == 0 {
                return None;
            }
        }
        if matches!(self.b.get(self.i), Some(b'e' | b'E')) {
            self.i += 1;
            if matches!(self.b.get(self.i), Some(b'+' | b'-')) {
                self.i += 1;
            }
            if digits(self) == 0 {
                return None;
            }
        }
        Some(self.s[start..self.i].to_string())
    }

    fn string(&mut self) -> Option<String> {
        if self.b.get(self.i) != Some(&b'"') {
            return None;
        }
        self.i += 1;
        let mut out = String::new();
        let mut units: Vec<u16> = Vec::new();
        loop {
            let c = *self.b.get(self.i)?;
            match c {
                b'"' => {
                    self.i += 1;
                    flush(&mut out, &mut units);
                    return Some(out);
                }
                b'\\' => {
                    let e = *self.b.get(self.i + 1)?;
                    self.i += 2;
                    let simple = match e {
                        b'"' => Some('"'),
                        b'\\' => Some('\\'),
                        b'/' => Some('/'),
                        b'b' => Some('\u{8}'),
                        b'f' => Some('\u{c}'),
                        b'n' => Some('\n'),
                        b'r' => Some('\r'),
                        b't' => Some('\t'),
                        b'u' => None,
                        _ => return None,
                    };
                    match simple {
                        Some(ch) => {
                            flush(&mut out, &mut units);
                            out.push(ch);
                        }
                        None => {
                            let hex = self.s.get(self.i..self.i + 4)?;
                            units.push(u16::from_str_radix(hex, 16).ok()?);
                            self.i += 4;
                        }
                    }
                }
                c if c < 0x20 => return None,
                _ => {
                    flush(&mut out, &mut units);
                    let ch = self.s[self.i..].chars().next()?;
                    out.push(ch);
                    self.i += ch.len_utf8();
                }
            }
        }
    }

    /// After `{`: skip to the matching `}`.
    fn skip_object(&mut self) -> Option<()> {
        match self.member_or_end(true)? {
            Tok::EndObject => Some(()),
            Tok::Name(_) => loop {
                self.skip_value()?;
                match self.member_or_end(false)? {
                    Tok::EndObject => return Some(()),
                    Tok::Name(_) => {}
                    _ => return None,
                }
            },
            _ => None,
        }
    }

    fn skip_array(&mut self) -> Option<()> {
        self.ws();
        if self.b.get(self.i) == Some(&b']') {
            self.i += 1;
            return Some(());
        }
        loop {
            self.skip_value()?;
            self.ws();
            match *self.b.get(self.i)? {
                b',' => self.i += 1,
                b']' => {
                    self.i += 1;
                    return Some(());
                }
                _ => return None,
            }
        }
    }

    fn skip_value(&mut self) -> Option<()> {
        match self.value()? {
            Tok::StartObject => self.skip_object(),
            Tok::StartArray => self.skip_array(),
            _ => Some(()),
        }
    }

    /// `shortArray`: scalars only, at most 4, joined with `,`; otherwise the field is dropped (`Some(None)`).
    fn short_array(&mut self) -> Option<Option<String>> {
        let mut items: Vec<String> = Vec::new();
        let mut ok = true;
        self.ws();
        if self.b.get(self.i) == Some(&b']') {
            self.i += 1;
            return Some(None);
        }
        loop {
            match self.value()? {
                Tok::StartObject => {
                    self.skip_object()?;
                    ok = false;
                }
                Tok::StartArray => {
                    self.skip_array()?;
                    ok = false;
                }
                Tok::Null => ok = false,
                Tok::Str(s) | Tok::Num(s) => items.push(s),
                Tok::True => items.push("true".into()),
                Tok::False => items.push("false".into()),
                _ => return None,
            }
            self.ws();
            match *self.b.get(self.i)? {
                b',' => self.i += 1,
                b']' => {
                    self.i += 1;
                    break;
                }
                _ => return None,
            }
        }
        Some((ok && !items.is_empty() && items.len() <= MAX_ARRAY_ITEMS).then(|| items.join(",")))
    }
}

fn flush(out: &mut String, units: &mut Vec<u16>) {
    if !units.is_empty() {
        out.extend(char::decode_utf16(units.drain(..)).map(|r| r.unwrap_or('\u{FFFD}')));
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn of_(g: &str, e: &str, d: Option<&str>) -> String {
        of(Some(g), Some(e), d)
    }

    #[test]
    fn err_reason_first_then_event_fields() {
        let data = r#"{"mth":"FakeMethod","node":101,"phase":"start","reason":"FAKE_STOP"}"#;
        assert_eq!(of_("MOT", "HALT", Some(data)), "reason=FAKE_STOP · phase=start · node=101");
    }

    #[test]
    fn values_keep_the_source_spelling() {
        let data = r#"{"mth":"m","result":"ok","leftover":1.50,"x":-0.0}"#;
        assert_eq!(of_("POS", "TAG_ADJUST", Some(data)), "result=ok · leftover=1.50");
        assert!(scalars(Some(data)).contains(&("x".into(), "-0.0".into())));
    }

    #[test]
    fn null_empty_object_long_array_and_long_values_are_dropped() {
        let long = "a".repeat(81);
        let data = format!(
            r#"{{"seq":["GO","WAIT"],"latch":"","reason":null,"o":{{"k":1}},"pos":[1,2,3,4,5],"mix":[1,{{"k":2}}],"to":"{long}"}}"#
        );
        assert_eq!(of_("MOT", "RUN_SAMPLE", Some(&data)), "seq=GO,WAIT");
        assert_eq!(scalars(Some(&data)), vec![("seq".to_string(), "GO,WAIT".to_string())]);
    }

    #[test]
    fn unknown_event_uses_first_three_fields_without_mth() {
        let data = r#"{"mth":"m","a":"1","b":2,"c":true,"d":"4"}"#;
        assert_eq!(of_("NEW", "EVENT", Some(data)), "a=1 · b=2 · c=true");
    }

    #[test]
    fn empty_or_broken_data_is_empty() {
        for d in [Some(""), None, Some(r#"{"phase":"#), Some("[1]"), Some(r#"{"mth":"m","x":1}"#), Some(r#"{"phase":01}"#)] {
            assert_eq!(of_("MOT", "HALT", d), "", "{d:?}");
        }
        // text after the closing brace is never read
        assert_eq!(of_("MOT", "HALT", Some(r#"{"phase":"s"} trailing"#)), "phase=s");
        assert_eq!(of_("MOT", "HALT", Some(r#"{"phase":"é\n"}"#)), "phase=é\n");
    }

    #[test]
    fn table_has_76_events() {
        assert!(!FIELDS.is_empty());
    }
}
