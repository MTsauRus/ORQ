//! java.time compatible instants: `OffsetDateTime.parse` (ISO_OFFSET_DATE_TIME, STRICT) and Jackson's `Instant`
//! output (ISO_INSTANT: fraction printed in 0/3/6/9 digits).

use chrono::{DateTime, NaiveDate, NaiveTime};

/// Seconds since the epoch and nanoseconds, like `java.time.Instant`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Instant {
    pub secs: i64,
    pub nanos: u32,
}

impl Instant {
    pub fn now() -> Instant {
        let d = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .expect("clock before 1970");
        Instant { secs: d.as_secs() as i64, nanos: d.subsec_nanos() }
    }

    /// `2030-01-02T03:04:05.678Z`, the same text Jackson writes for `java.time.Instant`.
    pub fn write_iso(&self, out: &mut String) {
        let dt = DateTime::from_timestamp(self.secs, 0).expect("instant out of range");
        out.push_str(&dt.format("%Y-%m-%dT%H:%M:%S").to_string());
        let n = self.nanos;
        if n != 0 {
            if n % 1_000_000 == 0 {
                out.push_str(&format!(".{:03}", n / 1_000_000));
            } else if n % 1_000 == 0 {
                out.push_str(&format!(".{:06}", n / 1_000));
            } else {
                out.push_str(&format!(".{:09}", n));
            }
        }
        out.push('Z');
    }

    pub fn iso(&self) -> String {
        let mut s = String::with_capacity(32);
        self.write_iso(&mut s);
        s
    }
}

/// `Instant.parse(s)` (ISO_INSTANT): like [`parse_offset_date_time`] but seconds are required.
pub fn parse_instant(s: &str) -> Option<Instant> {
    let b = s.as_bytes();
    // yyyy-MM-ddTHH:mm:ss -> the ':' before seconds is at index 16.
    if b.len() < 20 || b[16] != b':' {
        return None;
    }
    parse_offset_date_time(s)
}

/// `"2030-01-02T03:04:05.678Z"`: LogBodyCodec's restore pattern `uuuu-MM-dd'T'HH:mm:ss.SSS'Z'` (always 3 digits).
pub fn format_millis(i: Instant) -> String {
    let dt = DateTime::from_timestamp(i.secs, 0).expect("instant out of range");
    format!("{}.{:03}Z", dt.format("%Y-%m-%dT%H:%M:%S"), i.nanos / 1_000_000)
}

/// RowBinary DateTime64(scale) ticks, truncating like Java `epochSecond * factor + nano / (1e9 / factor)`.
pub fn ticks(i: Instant, scale: u32) -> i64 {
    let factor = 10i64.pow(scale);
    i.secs * factor + (i.nanos as i64) / (1_000_000_000 / factor)
}

/// `OffsetDateTime.parse(s).toInstant()`: `yyyy-MM-dd'T'HH:mm[:ss[.fraction]]` + `Z` or `+HH:MM[:SS]`.
/// The date separator and `Z` are case-insensitive, fields are range-checked like ResolverStyle.STRICT.
/// Signed years beyond 9999 are not accepted here (Java accepts `+10000-...`); no such log time is expected.
pub fn parse_offset_date_time(s: &str) -> Option<Instant> {
    parse_offset_date_time_parts(s).map(|(instant, _)| instant)
}

/// [`parse_offset_date_time`] that also returns the parsed offset in seconds (`OffsetDateTime.getOffset()`),
/// so a caller can reproduce `getOffset().equals(ZoneOffset.UTC)` (`Z`, `+00:00` and `-00:00` are all UTC).
pub fn parse_offset_date_time_parts(s: &str) -> Option<(Instant, i64)> {
    let b = s.as_bytes();
    let mut p = Parser { b, i: 0 };
    let year = p.digits(4)? as i32;
    p.expect(b'-')?;
    let month = p.digits(2)?;
    p.expect(b'-')?;
    let day = p.digits(2)?;
    match p.next()? {
        b'T' | b't' => {}
        _ => return None,
    }
    let hour = p.digits(2)?;
    p.expect(b':')?;
    let minute = p.digits(2)?;
    let mut second = 0;
    let mut nanos = 0u32;
    if p.peek() == Some(b':') {
        p.i += 1;
        second = p.digits(2)?;
        if p.peek() == Some(b'.') {
            p.i += 1;
            let start = p.i;
            while p.i < b.len() && b[p.i].is_ascii_digit() && p.i - start < 9 {
                p.i += 1;
            }
            let len = p.i - start;
            if len == 0 {
                return None;
            }
            let mut v: u32 = std::str::from_utf8(&b[start..p.i]).ok()?.parse().ok()?;
            for _ in len..9 {
                v *= 10;
            }
            nanos = v;
        }
    }
    let offset = match p.next()? {
        b'Z' | b'z' => 0i64,
        sign @ (b'+' | b'-') => {
            let h = p.digits(2)? as i64;
            p.expect(b':')?;
            let m = p.digits(2)? as i64;
            let mut sec = 0i64;
            if p.peek() == Some(b':') {
                p.i += 1;
                sec = p.digits(2)? as i64;
            }
            if h > 18 || m > 59 || sec > 59 {
                return None;
            }
            let total = h * 3600 + m * 60 + sec;
            if total > 18 * 3600 {
                return None;
            }
            if sign == b'-' { -total } else { total }
        }
        _ => return None,
    };
    if p.i != b.len() {
        return None;
    }
    let date = NaiveDate::from_ymd_opt(year, month, day)?;
    let time = NaiveTime::from_hms_nano_opt(hour, minute, second, nanos)?;
    if second > 59 {
        return None;
    }
    let local = date.and_time(time).and_utc().timestamp();
    Some((Instant { secs: local - offset, nanos }, offset))
}

struct Parser<'a> {
    b: &'a [u8],
    i: usize,
}

impl Parser<'_> {
    fn next(&mut self) -> Option<u8> {
        let c = *self.b.get(self.i)?;
        self.i += 1;
        Some(c)
    }
    fn peek(&self) -> Option<u8> {
        self.b.get(self.i).copied()
    }
    fn expect(&mut self, c: u8) -> Option<()> {
        (self.next()? == c).then_some(())
    }
    fn digits(&mut self, n: usize) -> Option<u32> {
        let mut v = 0u32;
        for _ in 0..n {
            let c = self.next()?;
            if !c.is_ascii_digit() {
                return None;
            }
            v = v * 10 + (c - b'0') as u32;
        }
        Some(v)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn utc_and_offset_are_the_same_instant() {
        let utc = parse_offset_date_time("2030-01-02T03:04:05.678Z").unwrap();
        let kst = parse_offset_date_time("2030-01-02T12:04:05.678+09:00").unwrap();
        assert_eq!(utc, kst);
        assert_eq!(utc.iso(), "2030-01-02T03:04:05.678Z");
    }

    #[test]
    fn java_accepted_shapes() {
        assert!(parse_offset_date_time("2030-01-02T03:04Z").is_some());
        assert!(parse_offset_date_time("2030-01-02t03:04:05z").is_some());
        assert_eq!(parse_offset_date_time("2030-01-01T00:00:00.949004Z").unwrap().iso(), "2030-01-01T00:00:00.949004Z");
        assert_eq!(parse_offset_date_time("2030-01-01T00:00:00.1Z").unwrap().iso(), "2030-01-01T00:00:00.100Z");
        assert_eq!(parse_offset_date_time("2030-01-01T00:00:00.000000001Z").unwrap().iso(), "2030-01-01T00:00:00.000000001Z");
        assert_eq!(parse_offset_date_time("2030-01-01T00:00:00.000Z").unwrap().iso(), "2030-01-01T00:00:00Z");
    }

    #[test]
    fn instant_parse_requires_seconds_and_formats() {
        assert!(parse_instant("2030-01-02T03:04Z").is_none());
        let i = parse_instant("2030-01-02T03:04:05.6789Z").unwrap();
        assert_eq!(format_millis(i), "2030-01-02T03:04:05.678Z");
        assert_eq!(ticks(i, 3), 1893553445678);
        assert_eq!(ticks(i, 6), 1893553445678900);
    }

    #[test]
    fn java_rejected_shapes() {
        for bad in ["2030-01-02 03:04:05Z", "2030-01-02T03:04:05", "2030-02-30T00:00:00Z", "2030-01-02T24:00:00Z",
                    "2030-01-02T03:04:60Z", "2030-01-02T03:04:05+19:00", "2030-01-02T03:04:05.Z",
                    "2030-01-02T03:04:05.1234567890Z", "2030-1-02T03:04:05Z", "2030-01-02T03:04:05+0900", ""] {
            assert!(parse_offset_date_time(bad).is_none(), "{bad}");
        }
    }
}
