//! java.lang / java.util behaviors the Spring validation code relies on: `String.isBlank` / `trim` / `length`
//! (UTF-16 units), `Integer.parseInt`, `Base64.getUrlDecoder`, `Double.toString` and `Instant` arithmetic.

use std::cmp::Ordering;

use oht_core::time::Instant;

/// `Character.isWhitespace(int)`: Unicode space separators except the no-break ones, plus `\t \n \u000B \f \r`
/// and the four information separators `\u001C`..`\u001F` (unlike Rust's `char::is_whitespace`).
pub fn is_whitespace(c: char) -> bool {
    matches!(c,
        '\t' | '\n' | '\u{0B}' | '\u{0C}' | '\r' | '\u{1C}'..='\u{1F}' | ' ' | '\u{1680}' | '\u{2000}'..='\u{2006}'
        | '\u{2008}'..='\u{200A}' | '\u{2028}' | '\u{2029}' | '\u{205F}' | '\u{3000}')
}

/// `String.isBlank()`.
pub fn is_blank(s: &str) -> bool {
    s.chars().all(is_whitespace)
}

/// `String.trim()`: strips code points `<= U+0020` from both ends.
pub fn trim(s: &str) -> &str {
    s.trim_matches(|c: char| c <= ' ')
}

/// `String.length()`: UTF-16 code units.
pub fn len16(s: &str) -> usize {
    s.chars().map(char::len_utf16).sum()
}

/// `String.compareTo`: lexicographic over UTF-16 code units.
pub fn compare(a: &str, b: &str) -> Ordering {
    a.encode_utf16().cmp(b.encode_utf16())
}

/// `Long.parseLong(s)`: optional sign, then digits; anything else (or overflow) is a NumberFormatException.
/// Java also accepts non-ASCII Unicode decimal digits; this port accepts ASCII digits only.
pub fn parse_long(s: &str) -> Option<i64> {
    let digits = s.strip_prefix(['+', '-']).unwrap_or(s);
    if digits.is_empty() || !digits.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    s.parse::<i64>().ok()
}

/// `Integer.parseInt(s)`.
pub fn parse_int(s: &str) -> Option<i32> {
    parse_long(s).and_then(|v| i32::try_from(v).ok())
}

const URL_ALPHABET: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_";

/// `Base64.getUrlEncoder().withoutPadding().encodeToString(bytes)`.
pub fn base64_url_encode(bytes: &[u8]) -> String {
    let mut out = String::with_capacity(bytes.len().div_ceil(3) * 4);
    for chunk in bytes.chunks(3) {
        let n = (chunk[0] as u32) << 16 | (*chunk.get(1).unwrap_or(&0) as u32) << 8 | *chunk.get(2).unwrap_or(&0) as u32;
        let emit = chunk.len() + 1;
        for i in 0..emit {
            out.push(URL_ALPHABET[(n >> (18 - 6 * i) & 63) as usize] as char);
        }
    }
    out
}

/// `Base64.getUrlDecoder().decode(String)`: padding is optional but must be well-formed, unused trailing bits are
/// ignored, `+` `/` and any other byte is illegal. The String is read as ISO-8859-1 (other chars become `?`).
pub fn base64_url_decode(s: &str) -> Option<Vec<u8>> {
    let src: Vec<u8> = s.chars().map(|c| if (c as u32) < 256 { c as u8 } else { b'?' }).collect();
    let value = |b: u8| URL_ALPHABET.iter().position(|&a| a == b).map(|p| p as u32);
    let mut out = Vec::with_capacity(src.len() * 3 / 4);
    let (mut bits, mut shift, mut sp) = (0u32, 18i32, 0usize);
    while sp < src.len() {
        let b = src[sp];
        sp += 1;
        if b == b'=' {
            if (shift == 6 && (sp == src.len() || {
                let next = src[sp];
                sp += 1;
                next != b'='
            })) || shift == 18
            {
                return None;
            }
            break;
        }
        bits |= value(b)? << shift;
        shift -= 6;
        if shift < 0 {
            out.extend_from_slice(&[(bits >> 16) as u8, (bits >> 8) as u8, bits as u8]);
            shift = 18;
            bits = 0;
        }
    }
    match shift {
        6 => out.push((bits >> 16) as u8),
        0 => out.extend_from_slice(&[(bits >> 16) as u8, (bits >> 8) as u8]),
        12 => return None,
        _ => {}
    }
    if sp < src.len() {
        return None;
    }
    Some(out)
}

/// `Double.toString(d)` (JDK 19+): the shortest decimal that rounds to `d` (at least two digits, the closest one),
/// plain for `1e-3 <= |d| < 1e7`, otherwise computerized scientific notation (`1.0E10`, `4.9E-324`).
pub fn double_to_string(d: f64) -> String {
    if d.is_nan() {
        return "NaN".into();
    }
    if d.is_infinite() {
        return if d > 0.0 { "Infinity" } else { "-Infinity" }.into();
    }
    if d == 0.0 {
        return if d.is_sign_negative() { "-0.0" } else { "0.0" }.into();
    }
    let a = d.abs();
    let split = |sci: &str| -> (String, i32) {
        let (m, e) = sci.split_once('e').expect("exponent form");
        (m.chars().filter(|c| *c != '.').collect(), e.parse().expect("exponent"))
    };
    let (mut digits, mut exp) = split(&format!("{a:e}"));
    if digits.len() == 1 {
        // Among the two-digit decimals that round to d, Java takes the closest one (e.g. 4.9E-324, not 5E-324).
        let two = format!("{a:.1e}");
        if two.parse::<f64>() == Ok(a) {
            let (d2, e2) = split(&two);
            digits = d2.trim_end_matches('0').to_string();
            if digits.is_empty() {
                digits.push('0');
            }
            exp = e2;
        }
    }
    let sign = if d < 0.0 { "-" } else { "" };
    if (1e-3..1e7).contains(&a) {
        let body = if exp >= 0 {
            let int_len = exp as usize + 1;
            if digits.len() <= int_len {
                format!("{digits}{}.0", "0".repeat(int_len - digits.len()))
            } else {
                format!("{}.{}", &digits[..int_len], &digits[int_len..])
            }
        } else {
            format!("0.{}{digits}", "0".repeat((-exp - 1) as usize))
        };
        return format!("{sign}{body}");
    }
    let rest = if digits.len() > 1 { &digits[1..] } else { "0" };
    format!("{sign}{}.{rest}E{exp}", &digits[..1])
}

pub fn epoch_millis(i: Instant) -> i64 {
    i.secs * 1000 + (i.nanos / 1_000_000) as i64
}

pub fn of_epoch_millis(ms: i64) -> Instant {
    Instant { secs: ms.div_euclid(1000), nanos: (ms.rem_euclid(1000) * 1_000_000) as u32 }
}

pub fn of_epoch_micros(us: i64) -> Instant {
    Instant { secs: us.div_euclid(1_000_000), nanos: (us.rem_euclid(1_000_000) * 1000) as u32 }
}

pub fn plus_millis(i: Instant, ms: i64) -> Instant {
    let total = i.secs as i128 * 1_000_000_000 + i.nanos as i128 + ms as i128 * 1_000_000;
    Instant { secs: total.div_euclid(1_000_000_000) as i64, nanos: total.rem_euclid(1_000_000_000) as u32 }
}

/// Signed difference `to - from` in nanoseconds (`Duration.between`).
pub fn between_nanos(from: Instant, to: Instant) -> i128 {
    (to.secs as i128 - from.secs as i128) * 1_000_000_000 + to.nanos as i128 - from.nanos as i128
}

pub fn before(a: Instant, b: Instant) -> bool {
    (a.secs, a.nanos) < (b.secs, b.nanos)
}

/// `Clock.systemUTC().instant()`; the JVM on Linux reports microseconds.
pub fn now() -> Instant {
    let n = Instant::now();
    Instant { secs: n.secs, nanos: n.nanos / 1000 * 1000 }
}

/// `instant.truncatedTo(ChronoUnit.MILLIS)`.
pub fn truncate_millis(i: Instant) -> Instant {
    Instant { secs: i.secs, nanos: i.nanos / 1_000_000 * 1_000_000 }
}

pub const HOUR_NANOS: i128 = 3_600_000_000_000;
pub const DAY_NANOS: i128 = 24 * HOUR_NANOS;

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn java_double_to_string() {
        let cases = [
            (1.0, "1.0"), (-0.0, "-0.0"), (100.0, "100.0"), (0.001, "0.001"), (0.0001, "1.0E-4"),
            (1e7, "1.0E7"), (9999999.0, "9999999.0"), (1e10, "1.0E10"), (33.5, "33.5"), (0.1, "0.1"),
            (1.7976931348623157e308, "1.7976931348623157E308"), (5e-324, "4.9E-324"), (2e-323, "2.0E-323"),
            (123456789.125, "1.23456789125E8"), (-2.5e-7, "-2.5E-7"), (2.0 / 3.0, "0.6666666666666666"),
        ];
        for (value, text) in cases {
            assert_eq!(double_to_string(value), text, "{value:e}");
        }
    }

    #[test]
    fn java_base64_url() {
        assert_eq!(base64_url_encode(b"1"), "MQ");
        assert_eq!(base64_url_encode(b"\xfb\xff"), "-_8");
        assert_eq!(base64_url_decode("MQ").unwrap(), b"1");
        assert_eq!(base64_url_decode("MQ==").unwrap(), b"1");
        assert_eq!(base64_url_decode("MR").unwrap(), b"1"); // unused bits are ignored
        assert_eq!(base64_url_decode("").unwrap(), b"");
        for bad in ["!!!", "M", "MQ=", "MQ=x", "=", "MQ+/", "MQ==x", "한"] {
            assert!(base64_url_decode(bad).is_none(), "{bad}");
        }
    }

    #[test]
    fn java_strings() {
        assert!(is_blank(" \t\u{1C}\u{3000}"));
        assert!(!is_blank("\u{A0}"));
        assert_eq!(trim("\u{1F} a \u{0}"), "a");
        assert_eq!(trim("\u{3000}a"), "\u{3000}a");
        assert_eq!(len16("a😀"), 3);
        assert_eq!(parse_int("+5"), Some(5));
        assert_eq!(parse_int("-0"), Some(0));
        assert_eq!(parse_int("2147483648"), None);
        assert_eq!(parse_int("1 "), None);
        assert_eq!(parse_long("+"), None);
    }
}
