//! Jackson output and input rules.
//!
//! Output: Spring writes records in component order and keeps nulls. Jackson escapes control characters as
//! `\u00XX` with upper-case hex (serde_json uses lower case), and number nodes are re-printed by kind: an integer
//! token becomes Int/Long (`-0` prints `0`), a token with `.`/`e`/`E` becomes a Double printed by `Double.toString`
//! (`1e+16` prints `1.0E16`). [`JacksonFormatter`] applies both to every `serde_json::Value` number.
//!
//! Input: request records are bound with Jackson's default scalar coercions (see [`Field`]).

use std::io;

use oht_core::time::Instant;
use serde::{Serialize, Serializer};
use serde_json::ser::{CharEscape, Formatter};
use serde_json::{Map, Number, Value};

use crate::java;

pub struct JacksonFormatter;

const HEX: &[u8; 16] = b"0123456789ABCDEF";

impl Formatter for JacksonFormatter {
    fn write_char_escape<W: ?Sized + io::Write>(&mut self, w: &mut W, escape: CharEscape) -> io::Result<()> {
        let s: &[u8] = match escape {
            CharEscape::Quote => b"\\\"",
            CharEscape::ReverseSolidus => b"\\\\",
            CharEscape::Solidus => b"\\/",
            CharEscape::Backspace => b"\\b",
            CharEscape::FormFeed => b"\\f",
            CharEscape::LineFeed => b"\\n",
            CharEscape::CarriageReturn => b"\\r",
            CharEscape::Tab => b"\\t",
            CharEscape::AsciiControl(b) => {
                return w.write_all(&[b'\\', b'u', b'0', b'0', HEX[(b >> 4) as usize], HEX[(b & 15) as usize]]);
            }
        };
        w.write_all(s)
    }

    fn write_number_str<W: ?Sized + io::Write>(&mut self, w: &mut W, value: &str) -> io::Result<()> {
        w.write_all(canonical_number(value).as_bytes())
    }

    fn write_f64<W: ?Sized + io::Write>(&mut self, w: &mut W, value: f64) -> io::Result<()> {
        w.write_all(java::double_to_string(value).as_bytes())
    }

    fn write_f32<W: ?Sized + io::Write>(&mut self, w: &mut W, value: f32) -> io::Result<()> {
        w.write_all(java::double_to_string(value as f64).as_bytes())
    }
}

/// The text Jackson writes for the number node read from `token`.
pub fn canonical_number(token: &str) -> String {
    if token.contains(['.', 'e', 'E']) {
        java::double_to_string(token.parse().unwrap_or(f64::NAN))
    } else if let Ok(v) = token.parse::<i64>() {
        v.to_string()
    } else {
        token.to_string()
    }
}

pub fn to_vec<T: Serialize + ?Sized>(value: &T) -> Vec<u8> {
    let mut out = Vec::with_capacity(256);
    let mut ser = serde_json::Serializer::with_formatter(&mut out, JacksonFormatter);
    value.serialize(&mut ser).expect("serializing to memory");
    out
}

pub fn to_string<T: Serialize + ?Sized>(value: &T) -> String {
    String::from_utf8(to_vec(value)).expect("JSON is UTF-8")
}

/// `java.time.Instant` as Jackson writes it (ISO_INSTANT).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Inst(pub Instant);

impl Serialize for Inst {
    fn serialize<S: Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        s.serialize_str(&self.0.iso())
    }
}

/// `ObjectMapper.readTree`: strict JSON (unbounded depth, last duplicate key wins at its first position).
pub fn read_tree(text: &str) -> Option<Value> {
    read_tree_bytes(text.as_bytes())
}

pub fn read_tree_bytes(bytes: &[u8]) -> Option<Value> {
    let bytes = bytes.strip_prefix(b"\xEF\xBB\xBF").unwrap_or(bytes);
    let mut de = serde_json::Deserializer::from_slice(bytes);
    de.disable_recursion_limit();
    let v = serde::Deserialize::deserialize(&mut de).ok()?;
    de.end().ok()?;
    Some(v)
}

/// Jackson number node kinds.
pub fn is_integral(n: &Number) -> bool {
    !n.as_str().contains(['.', 'e', 'E'])
}

/// `JsonNode.asDouble()` of a number node.
pub fn as_double(n: &Number) -> f64 {
    n.as_str().parse().unwrap_or(f64::NAN)
}

/// Field binding with Jackson's default coercions. `Err(())` is a mapping failure (HttpMessageNotReadable → 400).
pub struct Field;

impl Field {
    /// `String`: strings as is, numbers by their token text, booleans as `true`/`false`; arrays/objects fail.
    pub fn string(v: &Value) -> Result<Option<String>, ()> {
        match v {
            Value::Null => Ok(None),
            Value::String(s) => Ok(Some(s.clone())),
            Value::Number(n) => Ok(Some(n.as_str().to_string())),
            Value::Bool(b) => Ok(Some(b.to_string())),
            _ => Err(()),
        }
    }

    /// `List<String>`: a JSON array; elements bound like [`Field::string`] (null elements stay null).
    pub fn string_list(v: &Value) -> Result<Option<Vec<Option<String>>>, ()> {
        match v {
            Value::Null => Ok(None),
            Value::Array(items) => items.iter().map(Field::string).collect::<Result<Vec<_>, _>>().map(Some),
            _ => Err(()),
        }
    }

    fn integral(v: &Value, min: i64, max: i64) -> Result<Option<i64>, ()> {
        let ranged = |x: i64| if (min..=max).contains(&x) { Ok(Some(x)) } else { Err(()) };
        match v {
            Value::Null => Ok(None),
            Value::Number(n) if is_integral(n) => n.as_str().parse::<i64>().map_err(|_| ()).and_then(ranged),
            // ACCEPT_FLOAT_AS_INT: truncated toward zero, out-of-range fails.
            Value::Number(n) => {
                let d = as_double(n);
                if !d.is_finite() || d < min as f64 || d > max as f64 {
                    return Err(());
                }
                ranged(d.trunc() as i64)
            }
            Value::String(s) => {
                let t = java::trim(s);
                if t.is_empty() || t == "null" {
                    return Ok(None);
                }
                java::parse_long(t).ok_or(()).and_then(ranged)
            }
            _ => Err(()),
        }
    }

    pub fn int(v: &Value) -> Result<Option<i32>, ()> {
        Field::integral(v, i32::MIN as i64, i32::MAX as i64).map(|o| o.map(|x| x as i32))
    }

    pub fn long(v: &Value) -> Result<Option<i64>, ()> {
        Field::integral(v, i64::MIN, i64::MAX)
    }

    /// `Boolean`: true/false; integers (0 is false); "true"/"True"/"TRUE" and the false forms; "" and "null" null.
    pub fn boolean(v: &Value) -> Result<Option<bool>, ()> {
        match v {
            Value::Null => Ok(None),
            Value::Bool(b) => Ok(Some(*b)),
            Value::Number(n) if is_integral(n) => Ok(Some(n.as_str() != "0")),
            Value::String(s) => match java::trim(s) {
                "true" | "True" | "TRUE" => Ok(Some(true)),
                "false" | "False" | "FALSE" => Ok(Some(false)),
                "" | "null" => Ok(None),
                _ => Err(()),
            },
            _ => Err(()),
        }
    }

    /// A nested record: an object, or null.
    pub fn object(v: &Value) -> Result<Option<&Map<String, Value>>, ()> {
        match v {
            Value::Null => Ok(None),
            Value::Object(m) => Ok(Some(m)),
            _ => Err(()),
        }
    }

    /// A `JsonNode` component: JSON null is a NullNode, which every caller treats like a missing value.
    pub fn node(v: &Value) -> Option<Value> {
        (!v.is_null()).then(|| v.clone())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn jackson_numbers_and_escapes() {
        let v = read_tree(r#"{"a":-0,"b":1e+16,"c":1.50,"d":12345678901234567890,"e":"\u001f\n\u007f","f":1E2}"#).unwrap();
        assert_eq!(to_string(&v), r#"{"a":0,"b":1.0E16,"c":1.5,"d":12345678901234567890,"e":"\u001F\n"#.to_string() + "\u{7f}\",\"f\":100.0}");
    }

    #[test]
    fn duplicate_keys_keep_first_position_last_value() {
        let v = read_tree(r#"{"a":1,"b":2,"a":3}"#).unwrap();
        assert_eq!(to_string(&v), r#"{"a":3,"b":2}"#);
    }

    #[test]
    fn coercions() {
        assert_eq!(Field::int(&serde_json::json!(10.9)), Ok(Some(10)));
        assert_eq!(Field::int(&serde_json::json!("12")), Ok(Some(12)));
        assert_eq!(Field::int(&serde_json::json!(3_000_000_000i64)), Err(()));
        assert_eq!(Field::string(&serde_json::json!(true)), Ok(Some("true".into())));
        assert_eq!(Field::boolean(&serde_json::json!("TRUE")), Ok(Some(true)));
        assert_eq!(Field::string_list(&serde_json::json!("a")), Err(()));
    }
}
