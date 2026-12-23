//! A small StAX-like pull parser over quick-xml with the behavior `XlsxWorkbook` gets from the JDK's
//! `XMLStreamReader` (namespace aware, coalescing, DTD unsupported, external entities off):
//!
//! * events are start / end / text only (comments, PIs and the DOCTYPE are skipped);
//! * text is unescaped, line ends normalized (`\r\n`, `\r` -> `\n`); attribute values are normalized too
//!   (literal tab / newline -> space); only the five predefined entities and char refs exist, any other
//!   entity reference is an error (JDK: "EntityNotDeclared" when DTD support is off);
//! * namespace declarations are not attributes; an unbound prefix is an error;
//! * well-formedness errors surface when the parser reaches them (streaming), so a semantic error found
//!   earlier in the same part wins, as in Java.

use std::borrow::Cow;

use quick_xml::events::{BytesStart, Event};
use quick_xml::name::ResolveResult;
use quick_xml::NsReader;

/// An XML-level failure (Java `XMLStreamException`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum XmlError {
    /// not well-formed within the bytes the parser has
    Malformed,
    /// the bytes of an incomplete part ran out (Java's next read would fail: size limit or corrupt data)
    Truncated,
}

use XmlError::Malformed;

#[derive(Debug)]
pub struct Attr {
    pub ns: Option<String>,
    pub local: String,
    pub value: String,
}

#[derive(Debug)]
pub struct Start {
    pub local: String,
    pub attrs: Vec<Attr>,
}

impl Start {
    /// `getAttributeValue(null, local)`: the first attribute with that local name, any namespace.
    pub fn attr(&self, local: &str) -> Option<&str> {
        self.attrs.iter().find(|a| a.local == local).map(|a| a.value.as_str())
    }

    /// `getAttributeValue(ns, local)`.
    pub fn attr_ns(&self, ns: &str, local: &str) -> Option<&str> {
        self.attrs
            .iter()
            .find(|a| a.local == local && a.ns.as_deref() == Some(ns))
            .map(|a| a.value.as_str())
    }
}

#[derive(Debug)]
pub enum Ev {
    Start(Start),
    End { local: String, ns: Option<String> },
    Text(String),
}

/// Turns a part's bytes into UTF-8: strips a UTF-8 BOM, decodes UTF-16 (BOM) and ISO-8859-1 / US-ASCII
/// declarations. Other declared encodings are rejected. `complete` is false when the bytes were cut short
/// (size limit or corrupt compressed data); then a split trailing UTF-8 sequence is dropped.
pub fn decode(bytes: &[u8], complete: bool) -> Result<Cow<'_, [u8]>, XmlError> {
    if let Some(rest) = bytes.strip_prefix(&[0xEF, 0xBB, 0xBF]) {
        return Ok(Cow::Borrowed(trim_partial_utf8(rest, complete)));
    }
    if bytes.starts_with(&[0xFE, 0xFF]) || bytes.starts_with(&[0xFF, 0xFE]) {
        let be = bytes[0] == 0xFE;
        let mut body = &bytes[2..];
        if !complete && body.len() % 2 == 1 {
            body = &body[..body.len() - 1];
        }
        if body.len() % 2 == 1 {
            return Err(Malformed);
        }
        let units: Vec<u16> = body
            .chunks_exact(2)
            .map(|c| if be { u16::from_be_bytes([c[0], c[1]]) } else { u16::from_le_bytes([c[0], c[1]]) })
            .collect();
        let s = String::from_utf16(&units).map_err(|_| Malformed)?;
        return Ok(Cow::Owned(s.into_bytes()));
    }
    match declared_encoding(bytes).map(|e| e.to_ascii_lowercase()) {
        None => Ok(Cow::Borrowed(trim_partial_utf8(bytes, complete))),
        Some(e) if e == "utf-8" || e == "utf8" => Ok(Cow::Borrowed(trim_partial_utf8(bytes, complete))),
        Some(e) if e == "us-ascii" || e == "ascii" => {
            if bytes.iter().all(|b| b.is_ascii()) {
                Ok(Cow::Borrowed(bytes))
            } else {
                Err(Malformed)
            }
        }
        Some(e) if e == "iso-8859-1" || e == "latin1" || e == "iso_8859-1" || e == "l1" => {
            Ok(Cow::Owned(bytes.iter().map(|&b| b as char).collect::<String>().into_bytes()))
        }
        Some(_) => Err(Malformed),
    }
}

fn trim_partial_utf8(b: &[u8], complete: bool) -> &[u8] {
    if complete {
        return b;
    }
    match std::str::from_utf8(b) {
        Ok(_) => b,
        Err(e) if e.error_len().is_none() => &b[..e.valid_up_to()],
        Err(_) => b,
    }
}

/// `encoding="..."` of a leading XML declaration.
fn declared_encoding(b: &[u8]) -> Option<String> {
    if !b.starts_with(b"<?xml") {
        return None;
    }
    let end = b.windows(2).take(1024).position(|w| w == b"?>")?;
    let decl = std::str::from_utf8(&b[..end]).ok()?;
    let p = decl.find("encoding")?;
    let rest = decl[p + "encoding".len()..].trim_start();
    let rest = rest.strip_prefix('=')?.trim_start();
    let q = rest.chars().next()?;
    if q != '"' && q != '\'' {
        return None;
    }
    let rest = &rest[1..];
    Some(rest[..rest.find(q)?].to_string())
}

pub struct Stax<'a> {
    r: NsReader<&'a [u8]>,
    data: &'a [u8],
    /// false: `data` is only a prefix of the part (see [`XmlError::Truncated`])
    complete: bool,
    depth: usize,
    seen_root: bool,
    root_closed: bool,
    seen_doctype: bool,
    events: usize,
    done: bool,
}

impl<'a> Stax<'a> {
    pub fn new(data: &'a [u8], complete: bool) -> Stax<'a> {
        let mut r = NsReader::from_reader(data);
        let c = r.config_mut();
        c.expand_empty_elements = true;
        c.check_end_names = true;
        c.check_comments = true;
        c.trim_text_start = false;
        c.trim_text_end = false;
        Stax { r, data, complete, depth: 0, seen_root: false, root_closed: false, seen_doctype: false, events: 0, done: false }
    }

    /// Next event, `None` at the end of the document (and after).
    pub fn next(&mut self) -> Result<Option<Ev>, XmlError> {
        loop {
            if self.done {
                return Ok(None);
            }
            let (res, ev) = match self.r.read_resolved_event() {
                Ok(e) => e,
                // an unclosed construct at the end of a prefix: Java would still be reading it
                Err(quick_xml::Error::Syntax(_)) if !self.complete => {
                    let at = (self.r.error_position() as usize).min(self.data.len());
                    return Err(self.cut_at(at));
                }
                Err(_) => return Err(Malformed),
            };
            let first = self.events == 0;
            self.events += 1;
            match ev {
                Event::Decl(d) => {
                    if !first {
                        return Err(Malformed);
                    }
                    check_chars(&d)?;
                }
                Event::PI(p) => {
                    if p.target().eq_ignore_ascii_case(b"xml") {
                        return Err(Malformed);
                    }
                    check_chars(&p)?;
                }
                Event::DocType(d) => {
                    if self.seen_root || self.seen_doctype {
                        return Err(Malformed);
                    }
                    self.seen_doctype = true;
                    check_chars(&d)?;
                }
                Event::Comment(c) => check_chars(&c)?,
                Event::Start(e) | Event::Empty(e) => {
                    if self.root_closed {
                        return Err(Malformed);
                    }
                    self.seen_root = true;
                    self.depth += 1;
                    // the element namespace is not used by the readers, but an unbound prefix is an error
                    namespace(&res)?;
                    return Ok(Some(Ev::Start(self.start(&e)?)));
                }
                Event::End(e) => {
                    self.depth = self.depth.checked_sub(1).ok_or(Malformed)?;
                    if self.depth == 0 {
                        self.root_closed = true;
                    }
                    let ns = namespace(&res)?;
                    let local = utf8(e.local_name().as_ref())?.to_string();
                    return Ok(Some(Ev::End { local, ns }));
                }
                Event::Text(t) => {
                    let raw = utf8(&t)?;
                    check_chars(raw.as_bytes())?;
                    if !self.complete && self.r.buffer_position() as usize >= self.data.len() {
                        return Err(XmlError::Truncated);
                    }
                    if self.depth == 0 {
                        if raw.chars().all(|c| matches!(c, ' ' | '\t' | '\r' | '\n')) {
                            continue;
                        }
                        return Err(Malformed);
                    }
                    return Ok(Some(Ev::Text(unescape_text(raw)?)));
                }
                Event::CData(c) => {
                    if self.depth == 0 {
                        return Err(Malformed);
                    }
                    let raw = utf8(&c)?;
                    check_chars(raw.as_bytes())?;
                    return Ok(Some(Ev::Text(normalize_newlines(raw).into_owned())));
                }
                Event::Eof => {
                    if !self.complete {
                        return Err(XmlError::Truncated);
                    }
                    if !self.seen_root || self.depth > 0 {
                        return Err(Malformed);
                    }
                    self.done = true;
                    return Ok(None);
                }
            }
        }
    }

    /// Error for a prefix cut inside the markup starting at `at`: what Java saw of it may already be invalid.
    fn cut_at(&self, at: usize) -> XmlError {
        match std::str::from_utf8(&self.data[at..]) {
            Ok(tail) if tail.chars().all(is_xml_char) => XmlError::Truncated,
            _ => Malformed,
        }
    }

    /// `getElementText()` right after a start event: the text up to the matching end; a child element or
    /// the end of the document is an error.
    pub fn element_text(&mut self) -> Result<String, XmlError> {
        let mut s = String::new();
        loop {
            match self.next()? {
                Some(Ev::Text(t)) => s.push_str(&t),
                Some(Ev::End { .. }) => return Ok(s),
                Some(Ev::Start(_)) | None => return Err(Malformed),
            }
        }
    }

    fn start(&self, e: &BytesStart<'_>) -> Result<Start, XmlError> {
        check_chars(e)?;
        let local = utf8(e.local_name().as_ref())?.to_string();
        let mut attrs: Vec<Attr> = Vec::new();
        for a in e.attributes() {
            let a = a.map_err(|_| Malformed)?;
            let key = a.key;
            if key.as_ref() == b"xmlns" || key.as_ref().starts_with(b"xmlns:") {
                continue;
            }
            let (res, local) = self.r.resolve_attribute(key);
            let ns = namespace(&res)?;
            let local = utf8(local.as_ref())?.to_string();
            if attrs.iter().any(|x| x.local == local && x.ns == ns) {
                return Err(Malformed);
            }
            let value = unescape_attr(utf8(&a.value)?)?;
            attrs.push(Attr { ns, local, value });
        }
        Ok(Start { local, attrs })
    }
}

fn namespace(res: &ResolveResult<'_>) -> Result<Option<String>, XmlError> {
    match res {
        ResolveResult::Unbound => Ok(None),
        ResolveResult::Bound(ns) => Ok(Some(utf8(ns.as_ref())?.to_string())),
        ResolveResult::Unknown(_) => Err(Malformed),
    }
}

fn utf8(b: &[u8]) -> Result<&str, XmlError> {
    std::str::from_utf8(b).map_err(|_| Malformed)
}

/// XML 1.0 `Char`: tab, LF, CR, U+0020.., minus U+FFFE / U+FFFF (surrogates cannot occur in UTF-8).
fn is_xml_char(c: char) -> bool {
    !(c < '\u{20}' && !matches!(c, '\t' | '\n' | '\r')) && c != '\u{FFFE}' && c != '\u{FFFF}'
}

fn check_chars(b: &[u8]) -> Result<(), XmlError> {
    let s = utf8(b)?;
    if s.chars().all(is_xml_char) {
        Ok(())
    } else {
        Err(Malformed)
    }
}

fn normalize_newlines(s: &str) -> Cow<'_, str> {
    if s.contains('\r') {
        Cow::Owned(s.replace("\r\n", "\n").replace('\r', "\n"))
    } else {
        Cow::Borrowed(s)
    }
}

fn unescape_text(raw: &str) -> Result<String, XmlError> {
    if raw.contains("]]>") {
        return Err(Malformed);
    }
    resolve_refs(&normalize_newlines(raw))
}

fn unescape_attr(raw: &str) -> Result<String, XmlError> {
    if raw.contains('<') {
        return Err(Malformed);
    }
    let n = normalize_newlines(raw);
    let n = if n.contains(['\t', '\n']) { Cow::Owned(n.replace(['\t', '\n'], " ")) } else { n };
    resolve_refs(&n)
}

fn resolve_refs(s: &str) -> Result<String, XmlError> {
    if !s.contains('&') {
        return Ok(s.to_string());
    }
    let mut out = String::with_capacity(s.len());
    let mut rest = s;
    while let Some(p) = rest.find('&') {
        out.push_str(&rest[..p]);
        let after = &rest[p + 1..];
        let end = after.find(';').ok_or(Malformed)?;
        let name = &after[..end];
        let c = match name {
            "lt" => '<',
            "gt" => '>',
            "amp" => '&',
            "apos" => '\'',
            "quot" => '"',
            _ => {
                let code = if let Some(h) = name.strip_prefix("#x") {
                    if h.is_empty() || !h.bytes().all(|b| b.is_ascii_hexdigit()) {
                        return Err(Malformed);
                    }
                    u32::from_str_radix(h, 16).map_err(|_| Malformed)?
                } else if let Some(d) = name.strip_prefix('#') {
                    if d.is_empty() || !d.bytes().all(|b| b.is_ascii_digit()) {
                        return Err(Malformed);
                    }
                    d.parse::<u32>().map_err(|_| Malformed)?
                } else {
                    return Err(Malformed);
                };
                let c = char::from_u32(code).ok_or(Malformed)?;
                if !is_xml_char(c) {
                    return Err(Malformed);
                }
                c
            }
        };
        out.push(c);
        rest = &after[end + 1..];
    }
    out.push_str(rest);
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn events(xml: &str) -> Result<Vec<String>, XmlError> {
        let mut s = Stax::new(xml.as_bytes(), true);
        let mut out = Vec::new();
        while let Some(e) = s.next()? {
            out.push(match e {
                Ev::Start(st) => format!("<{}>", st.local),
                Ev::End { local, .. } => format!("</{local}>"),
                Ev::Text(t) => format!("[{t}]"),
            });
        }
        Ok(out)
    }

    #[test]
    fn text_and_namespaces() {
        let ev = events("<?xml version=\"1.0\"?><a xmlns=\"u\"><b>x&amp;&#x41;<![CDATA[<y>]]>\r\nz</b><c/></a>").unwrap();
        assert_eq!(ev, vec!["<a>", "<b>", "[x&A]", "[<y>]", "[\nz]", "</b>", "<c>", "</c>", "</a>"]);
    }

    #[test]
    fn malformed() {
        for bad in [
            "",
            "<a>",
            "<a></b>",
            "<a/><b/>",
            "<a>&e;</a>",
            "<a>&#0;</a>",
            "<a x=\"1\" x=\"2\"/>",
            "<p:a/>",
            "<a>]]></a>",
            " <?xml version=\"1.0\"?><a/>",
            "<a/>text",
            "<!DOCTYPE a [<!ENTITY e SYSTEM \"file:///etc/hostname\">]><a>&e;</a>",
        ] {
            assert!(events(bad).is_err(), "{bad}");
        }
    }

    #[test]
    fn attributes() {
        let mut s = Stax::new(b"<a xmlns:r=\"R\" r:id=\"1\" r=\"\t2\r\n&#9;\"/>", true);
        match s.next().unwrap() {
            Some(Ev::Start(st)) => {
                assert_eq!(st.attr("r"), Some(" 2 \t"));
                assert_eq!(st.attr_ns("R", "id"), Some("1"));
                assert_eq!(st.attr("id"), Some("1"));
                assert_eq!(st.attrs.len(), 2);
            }
            e => panic!("{e:?}"),
        }
    }
}
