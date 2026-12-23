//! The few `java.lang` / Spring conversion rules the replay job depends on, so numbers in headers and in the
//! environment are accepted or rejected exactly like the Spring Boot job does.

/// First code unit of every decimal digit run `Character.digit(char, 10)` accepts (Java 21, BMP only:
/// `Long.parseLong` reads UTF-16 `char`s, so supplementary-plane digits are never digits there).
const DIGIT_ZEROS: [u16; 37] = [
    0x30, 0x660, 0x6F0, 0x7C0, 0x966, 0x9E6, 0xA66, 0xAE6, 0xB66, 0xBE6, 0xC66, 0xCE6, 0xD66, 0xDE6, 0xE50,
    0xED0, 0xF20, 0x1040, 0x1090, 0x17E0, 0x1810, 0x1946, 0x19D0, 0x1A80, 0x1A90, 0x1B50, 0x1BB0, 0x1C40,
    0x1C50, 0xA620, 0xA8D0, 0xA900, 0xA9D0, 0xA9F0, 0xAA50, 0xABF0, 0xFF10,
];

/// `Character.digit(char, radix)` for radix 10 and 16.
fn digit(u: u16, radix: u32) -> Option<i64> {
    if let Some(z) = DIGIT_ZEROS.iter().find(|&&z| u >= z && u < z + 10) {
        return Some(i64::from(u - z));
    }
    if radix == 16 {
        for base in [0x41u16, 0x61, 0xFF21, 0xFF41] {
            if u >= base && u < base + 6 {
                return Some(i64::from(u - base) + 10);
            }
        }
    }
    None
}

/// `Long.parseLong(s, radix)` restricted to `[min, max]` (`Integer.parseInt` = i32 bounds). None = NumberFormatException.
pub fn parse_integer(s: &str, radix: u32, min: i64, max: i64) -> Option<i64> {
    let units: Vec<u16> = s.encode_utf16().collect();
    let first = *units.first()?;
    let mut i = 0;
    let mut negative = false;
    let mut limit = -max;
    if first < u16::from(b'0') {
        if first == u16::from(b'-') {
            negative = true;
            limit = min;
        } else if first != u16::from(b'+') {
            return None;
        }
        if units.len() == 1 {
            return None;
        }
        i = 1;
    }
    let radix_i = i64::from(radix);
    let multmin = limit / radix_i;
    let mut result = 0i64;
    while i < units.len() {
        let d = digit(units[i], radix)?;
        i += 1;
        if result < multmin {
            return None;
        }
        result *= radix_i;
        if result < limit + d {
            return None;
        }
        result -= d;
    }
    Some(if negative { result } else { -result })
}

/// `Long.parseLong(s)`.
pub fn parse_long(s: &str) -> Option<i64> {
    parse_integer(s, 10, i64::MIN, i64::MAX)
}

/// `Character.isWhitespace`.
fn is_java_whitespace(c: char) -> bool {
    match c {
        '\t' | '\n' | '\u{B}' | '\u{C}' | '\r' | '\u{1C}'..='\u{1F}' => true,
        ' ' | '\u{1680}' | '\u{2000}'..='\u{2006}' | '\u{2008}'..='\u{200A}' | '\u{2028}' | '\u{2029}'
        | '\u{205F}' | '\u{3000}' => true,
        _ => false,
    }
}

/// Spring `NumberUtils.parseNumber(text, Integer/Long/Short)`: all whitespace removed, `0x`/`#` hex via `decode`.
pub fn spring_integer(text: &str, min: i64, max: i64) -> Option<i64> {
    let t: String = text.chars().filter(|c| !is_java_whitespace(*c)).collect();
    let (sign, rest) = match t.strip_prefix('-') {
        Some(r) => ("-", r),
        None => ("", t.as_str()),
    };
    let hex = rest.strip_prefix("0x").or_else(|| rest.strip_prefix("0X")).or_else(|| rest.strip_prefix('#'));
    match hex {
        // Integer.decode: '+' allowed only before the prefix, never after it.
        Some(h) if h.starts_with('-') || h.starts_with('+') => None,
        Some(h) => parse_integer(&format!("{sign}{h}"), 16, min, max),
        None => parse_integer(&t, 10, min, max),
    }
}

/// Spring `StringToBooleanConverter` (empty = not set).
pub fn spring_bool(text: &str) -> Result<Option<bool>, ()> {
    let v = text.trim_matches(|c: char| c <= ' ').to_ascii_lowercase();
    match v.as_str() {
        "" => Ok(None),
        "true" | "on" | "yes" | "1" => Ok(Some(true)),
        "false" | "off" | "no" | "0" => Ok(Some(false)),
        _ => Err(()),
    }
}

/// Signed nanoseconds; wide enough for any `java.time.Duration` the job compares.
pub type Nanos = i128;

const NANOS_PER_SECOND: Nanos = 1_000_000_000;

/// Spring `DurationStyle.detectAndParse(value)` with the default unit milliseconds: `10s`, `7d`, `500` or ISO `PT30S`.
pub fn spring_duration(text: &str) -> Option<Nanos> {
    simple_duration(text).unwrap_or_else(|| iso_duration(text))
}

/// `^([+-]?\d+)([a-zA-Z]{0,2})$`. Outer None = not this style, inner None = this style but invalid.
fn simple_duration(text: &str) -> Option<Option<Nanos>> {
    let digits_at = usize::from(text.starts_with('+') || text.starts_with('-'));
    let body = &text[digits_at..];
    let n_digits = body.bytes().take_while(u8::is_ascii_digit).count();
    let suffix = &body[n_digits..];
    if n_digits == 0 || suffix.len() > 2 || !suffix.bytes().all(|b| b.is_ascii_alphabetic()) {
        return None;
    }
    let amount = match parse_long(&text[..digits_at + n_digits]) {
        Some(a) => a as Nanos,
        None => return Some(None),
    };
    let unit: Nanos = match suffix.to_ascii_lowercase().as_str() {
        "ns" => 1,
        "us" => 1_000,
        "" | "ms" => 1_000_000,
        "s" => NANOS_PER_SECOND,
        "m" => 60 * NANOS_PER_SECOND,
        "h" => 3_600 * NANOS_PER_SECOND,
        "d" => 86_400 * NANOS_PER_SECOND,
        _ => return Some(None),
    };
    let nanos = amount * unit;
    // java.time.Duration holds seconds as a long.
    let max_seconds = i64::MAX as Nanos;
    Some((nanos / NANOS_PER_SECOND).abs().le(&max_seconds).then_some(nanos))
}

/// `java.time.Duration.parse`: `[-+]P[nD][T[nH][nM][n[.f]S]]`, case-insensitive.
fn iso_duration(text: &str) -> Option<Nanos> {
    let upper = text.to_ascii_uppercase();
    let (negate, rest) = match upper.as_bytes().first()? {
        b'-' => (true, &upper[1..]),
        b'+' => (false, &upper[1..]),
        _ => (false, upper.as_str()),
    };
    let rest = rest.strip_prefix('P')?;
    let (day_part, time_part) = match rest.find('T') {
        Some(t) => (&rest[..t], Some(&rest[t + 1..])),
        None => (rest, None),
    };
    let signed_number = |s: &str| -> Option<i64> {
        let body = s.strip_prefix(['+', '-']).unwrap_or(s);
        (!body.is_empty() && body.bytes().all(|b| b.is_ascii_digit())).then(|| parse_long(s)).flatten()
    };
    let mut total: Nanos = 0;
    let mut any = false;
    if !day_part.is_empty() {
        let days = signed_number(day_part.strip_suffix('D')?)?;
        total += days as Nanos * 86_400 * NANOS_PER_SECOND;
        any = true;
    }
    if let Some(mut t) = time_part {
        if t.is_empty() {
            return None;
        }
        for (unit, scale) in [('H', 3_600), ('M', 60)] {
            if let Some(i) = t.find(unit) {
                let n = signed_number(&t[..i])?;
                total += n as Nanos * scale * NANOS_PER_SECOND;
                t = &t[i + 1..];
                any = true;
            }
        }
        if !t.is_empty() {
            let s = t.strip_suffix('S')?;
            let (whole, frac) = match s.find(['.', ',']) {
                Some(i) => (&s[..i], Some(&s[i + 1..])),
                None => (s, None),
            };
            let secs = signed_number(whole)?;
            let mut nanos: Nanos = 0;
            if let Some(f) = frac {
                if f.len() > 9 || !f.bytes().all(|b| b.is_ascii_digit()) {
                    return None;
                }
                nanos = format!("{f:0<9}").parse::<Nanos>().ok()?;
                if whole.starts_with('-') {
                    nanos = -nanos;
                }
            }
            total += secs as Nanos * NANOS_PER_SECOND + nanos;
            any = true;
        }
    }
    any.then_some(if negate { -total } else { total })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parse_long_follows_java() {
        assert_eq!(parse_long("0"), Some(0));
        assert_eq!(parse_long("+5"), Some(5));
        assert_eq!(parse_long("-12"), Some(-12));
        assert_eq!(parse_long("9223372036854775807"), Some(i64::MAX));
        assert_eq!(parse_long("-9223372036854775808"), Some(i64::MIN));
        assert_eq!(parse_long("9223372036854775808"), None);
        assert_eq!(parse_long(""), None);
        assert_eq!(parse_long("+"), None);
        assert_eq!(parse_long("-"), None);
        assert_eq!(parse_long(" 5"), None);
        assert_eq!(parse_long("5 "), None);
        assert_eq!(parse_long("1_0"), None);
        assert_eq!(parse_long("0x10"), None);
        assert_eq!(parse_long("++1"), None);
        // Character.digit accepts BMP decimal digits of any script (fullwidth, Arabic-Indic, Devanagari).
        assert_eq!(parse_long("\u{FF15}\u{FF10}"), Some(50));
        assert_eq!(parse_long("\u{0663}"), Some(3));
        assert_eq!(parse_long("-\u{096F}"), Some(-9));
        // ...but not supplementary-plane digits (two surrogate chars).
        assert_eq!(parse_long("\u{1D7CE}"), None);
    }

    #[test]
    fn spring_numbers_strip_whitespace_and_accept_hex() {
        let int = |s| spring_integer(s, i32::MIN as i64, i32::MAX as i64);
        assert_eq!(int(" 1 000 "), Some(1000));
        assert_eq!(int("0x10"), Some(16));
        assert_eq!(int("-#ff"), Some(-255));
        assert_eq!(int("010"), Some(10));
        assert_eq!(int("0x-1"), None);
        assert_eq!(int("2147483648"), None);
        assert_eq!(int("1\u{00A0}0"), None);
    }

    #[test]
    fn spring_bools() {
        assert_eq!(spring_bool("TRUE"), Ok(Some(true)));
        assert_eq!(spring_bool(" yes "), Ok(Some(true)));
        assert_eq!(spring_bool("0"), Ok(Some(false)));
        assert_eq!(spring_bool(""), Ok(None));
        assert_eq!(spring_bool("maybe"), Err(()));
    }

    #[test]
    fn spring_durations() {
        let s = NANOS_PER_SECOND;
        assert_eq!(spring_duration("7d"), Some(7 * 86_400 * s));
        assert_eq!(spring_duration("30D"), Some(30 * 86_400 * s));
        assert_eq!(spring_duration("500"), Some(500_000_000));
        assert_eq!(spring_duration("0s"), Some(0));
        assert_eq!(spring_duration("-1ms"), Some(-1_000_000));
        assert_eq!(spring_duration("2x"), None);
        assert_eq!(spring_duration("PT20S"), Some(20 * s));
        assert_eq!(spring_duration("P7D"), Some(7 * 86_400 * s));
        assert_eq!(spring_duration("pt1h30m"), Some(5_400 * s));
        assert_eq!(spring_duration("PT1.5S"), Some(1_500_000_000));
        assert_eq!(spring_duration("-PT1S"), Some(-s));
        assert_eq!(spring_duration("PT"), None);
        assert_eq!(spring_duration("P"), None);
        assert_eq!(spring_duration("7 days"), None);
    }
}
