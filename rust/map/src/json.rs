//! Compact JSON written the way Spring's default Jackson 3 `JsonMapper` writes it: no spaces, `"` `\` and
//! control chars escaped (`\b \t \n \f \r`, others `\u00XX` upper-case hex), everything else raw UTF-8,
//! doubles as `Double.toString` and NaN / infinities as quoted strings (`WRITE_NAN_AS_STRINGS`).

use crate::java::double_to_string;

pub struct Json {
    out: String,
    /// One entry per open container: whether something was already written in it.
    written: Vec<bool>,
    /// A key was just written, so the next value takes no separator.
    after_key: bool,
}

impl Default for Json {
    fn default() -> Self {
        Self::new()
    }
}

impl Json {
    pub fn new() -> Json {
        Json { out: String::with_capacity(4096), written: Vec::new(), after_key: false }
    }

    pub fn finish(self) -> String {
        self.out
    }

    fn sep(&mut self) {
        if self.after_key {
            self.after_key = false;
            return;
        }
        if let Some(w) = self.written.last_mut() {
            if *w {
                self.out.push(',');
            }
            *w = true;
        }
    }

    pub fn begin_obj(&mut self) {
        self.sep();
        self.out.push('{');
        self.written.push(false);
    }

    pub fn end_obj(&mut self) {
        self.written.pop();
        self.out.push('}');
    }

    pub fn begin_arr(&mut self) {
        self.sep();
        self.out.push('[');
        self.written.push(false);
    }

    pub fn end_arr(&mut self) {
        self.written.pop();
        self.out.push(']');
    }

    /// Field name; the next value belongs to it.
    pub fn key(&mut self, k: &str) {
        self.sep();
        escape_into(&mut self.out, k);
        self.out.push(':');
        self.after_key = true;
    }

    pub fn str(&mut self, s: &str) {
        self.sep();
        escape_into(&mut self.out, s);
    }

    pub fn opt_str(&mut self, s: Option<&str>) {
        match s {
            Some(s) => self.str(s),
            None => self.null(),
        }
    }

    pub fn null(&mut self) {
        self.sep();
        self.out.push_str("null");
    }

    pub fn bool(&mut self, b: bool) {
        self.sep();
        self.out.push_str(if b { "true" } else { "false" });
    }

    pub fn int(&mut self, v: i64) {
        self.sep();
        self.out.push_str(&v.to_string());
    }

    pub fn opt_int(&mut self, v: Option<i64>) {
        match v {
            Some(v) => self.int(v),
            None => self.null(),
        }
    }

    pub fn f64(&mut self, v: f64) {
        self.sep();
        if v.is_finite() {
            self.out.push_str(&double_to_string(v));
        } else {
            self.out.push('"');
            self.out.push_str(&double_to_string(v));
            self.out.push('"');
        }
    }

    pub fn opt_f64(&mut self, v: Option<f64>) {
        match v {
            Some(v) => self.f64(v),
            None => self.null(),
        }
    }

    /// Already-serialized JSON value (e.g. a nested document).
    pub fn raw(&mut self, json: &str) {
        self.sep();
        self.out.push_str(json);
    }
}

/// A JSON string literal, Jackson escaping.
pub fn escape_into(out: &mut String, s: &str) {
    const HEX: &[u8; 16] = b"0123456789ABCDEF";
    out.push('"');
    let mut start = 0;
    for (i, b) in s.bytes().enumerate() {
        let esc: Option<&str> = match b {
            b'"' => Some("\\\""),
            b'\\' => Some("\\\\"),
            0x08 => Some("\\b"),
            0x09 => Some("\\t"),
            0x0A => Some("\\n"),
            0x0C => Some("\\f"),
            0x0D => Some("\\r"),
            0x00..=0x1F => None,
            _ => continue,
        };
        out.push_str(&s[start..i]);
        match esc {
            Some(e) => out.push_str(e),
            None => {
                out.push_str("\\u00");
                out.push(HEX[(b >> 4) as usize] as char);
                out.push(HEX[(b & 0xF) as usize] as char);
            }
        }
        start = i + 1;
    }
    out.push_str(&s[start..]);
    out.push('"');
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn escapes_like_jackson() {
        let mut s = String::new();
        escape_into(&mut s, "a\"b\\c\n\t\u{1}\u{1f}\u{7f}/한");
        assert_eq!(s, "\"a\\\"b\\\\c\\n\\t\\u0001\\u001F\u{7f}/한\"");
    }

    #[test]
    fn nesting() {
        let mut j = Json::new();
        j.begin_obj();
        j.key("a");
        j.begin_arr();
        j.int(1);
        j.f64(f64::NAN);
        j.begin_arr();
        j.end_arr();
        j.end_arr();
        j.key("b");
        j.opt_str(None);
        j.end_obj();
        assert_eq!(j.finish(), "{\"a\":[1,\"NaN\",[]],\"b\":null}");
    }
}
