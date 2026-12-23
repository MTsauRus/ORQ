//! The few `java.lang` behaviors the map converter depends on, reproduced exactly so the Rust output matches
//! the Spring one byte for byte: `Double.parseDouble`, `Double.toString` (JDK 19+, what Jackson writes),
//! `StrictMath.hypot` (fdlibm, what `Math.hypot` calls), `Math.min/max/rint`, and `String` helpers
//! (`trim`, `isBlank`, `equalsIgnoreCase`, `Integer.parseInt`).

// ------------------------------------------------------------------------------------------------- strings

/// `String.trim()`: strips leading and trailing chars `<= U+0020` (not Unicode whitespace).
pub fn trim(s: &str) -> &str {
    s.trim_matches(|c: char| c <= '\u{20}')
}

/// `Character.isWhitespace(int)` (JDK 21, Unicode 15).
pub fn is_whitespace(c: char) -> bool {
    matches!(c,
        '\u{9}'..='\u{d}' | '\u{1c}'..='\u{20}'
        | '\u{1680}' | '\u{2000}'..='\u{2006}' | '\u{2008}'..='\u{200a}'
        | '\u{2028}' | '\u{2029}' | '\u{205f}' | '\u{3000}')
}

/// `String.isBlank()`.
pub fn is_blank(s: &str) -> bool {
    s.chars().all(is_whitespace)
}

/// `Character.toUpperCase(char)` for one UTF-16 unit (simple case mapping; surrogates unchanged).
fn upper_unit(u: u16) -> u16 {
    if u < 0x80 {
        return (u as u8).to_ascii_uppercase() as u16;
    }
    match char::from_u32(u as u32) {
        Some(c) => {
            let mut m = c.to_uppercase();
            match (m.next(), m.next()) {
                (Some(x), None) if (x as u32) <= 0xFFFF => x as u32 as u16,
                _ => u,
            }
        }
        None => u,
    }
}

/// `Character.toLowerCase(char)` for one UTF-16 unit (simple case mapping).
fn lower_unit(u: u16) -> u16 {
    if u < 0x80 {
        return (u as u8).to_ascii_lowercase() as u16;
    }
    if u == 0x0130 {
        // LATIN CAPITAL LETTER I WITH DOT ABOVE: simple lowercase is 'i' (the full mapping has two chars).
        return 0x69;
    }
    match char::from_u32(u as u32) {
        Some(c) => {
            let mut m = c.to_lowercase();
            match (m.next(), m.next()) {
                (Some(x), None) if (x as u32) <= 0xFFFF => x as u32 as u16,
                _ => u,
            }
        }
        None => u,
    }
}

/// `String.equalsIgnoreCase` (compares UTF-16 units through upper- then lower-case, like `String.regionMatches`).
pub fn equals_ignore_case(a: &str, b: &str) -> bool {
    let a: Vec<u16> = a.encode_utf16().collect();
    let b: Vec<u16> = b.encode_utf16().collect();
    if a.len() != b.len() {
        return false;
    }
    a.iter().zip(b.iter()).all(|(&x, &y)| {
        if x == y {
            return true;
        }
        let (ux, uy) = (upper_unit(x), upper_unit(y));
        ux == uy || lower_unit(ux) == lower_unit(uy)
    })
}

/// `String.toLowerCase(Locale.ROOT)`.
pub fn to_lower_root(s: &str) -> String {
    s.to_lowercase()
}

/// `Character.isLetter(char)` for one UTF-16 unit (surrogates are not letters).
pub fn is_letter_unit(u: u16) -> bool {
    if u < 0x80 {
        return (u as u8).is_ascii_alphabetic();
    }
    match char::from_u32(u as u32) {
        // Alphabetic minus letter numbers (Nl) is the closest std has to the L* general categories.
        Some(c) => c.is_alphabetic() && !c.is_numeric(),
        None => false,
    }
}

/// `Character.toUpperCase(char)` as an int.
pub fn to_upper_unit(u: u16) -> i32 {
    upper_unit(u) as i32
}

/// `Integer.parseInt(s)` (decimal, optional sign, no whitespace). `None` is a `NumberFormatException`.
pub fn parse_int(s: &str) -> Option<i32> {
    let b = s.as_bytes();
    let (neg, digits) = match b.first() {
        Some(b'-') => (true, &b[1..]),
        Some(b'+') => (false, &b[1..]),
        Some(_) => (false, b),
        None => return None,
    };
    if digits.is_empty() || !digits.iter().all(u8::is_ascii_digit) {
        return None;
    }
    let mut v: i64 = 0;
    for &d in digits {
        v = v * 10 + (d - b'0') as i64;
        if v > i32::MAX as i64 + 1 {
            return None;
        }
    }
    let v = if neg { -v } else { v };
    if v < i32::MIN as i64 || v > i32::MAX as i64 {
        return None;
    }
    Some(v as i32)
}

// ------------------------------------------------------------------------------------------------- Math

/// `Math.min(double, double)` (NaN wins, -0.0 is smaller than 0.0).
pub fn min(a: f64, b: f64) -> f64 {
    if a.is_nan() {
        return a;
    }
    if a == 0.0 && b == 0.0 && b.to_bits() == (-0.0f64).to_bits() {
        return b;
    }
    if a <= b {
        a
    } else {
        b
    }
}

/// `Math.max(double, double)`.
pub fn max(a: f64, b: f64) -> f64 {
    if a.is_nan() {
        return a;
    }
    if a == 0.0 && b == 0.0 && a.to_bits() == (-0.0f64).to_bits() {
        return b;
    }
    if a >= b {
        a
    } else {
        b
    }
}

/// `Math.rint`: round half to even.
pub fn rint(a: f64) -> f64 {
    a.round_ties_even()
}

/// `(int) d`: saturating, NaN is 0. Rust `as` has the same rules.
pub fn d2i(d: f64) -> i32 {
    d as i32
}

fn hi(d: f64) -> i32 {
    (d.to_bits() >> 32) as i32
}

fn with_hi(h: i32) -> f64 {
    f64::from_bits((h as u32 as u64) << 32)
}

/// `Math.hypot` = `StrictMath.hypot` = JDK 21 `FdLibm.Hypot.compute` (not correctly rounded, so the
/// platform `hypot` can differ in the last bit).
pub fn hypot(x: f64, y: f64) -> f64 {
    const TWO_MINUS_600: f64 = f64::from_bits(0x1A70_0000_0000_0000);
    const TWO_PLUS_600: f64 = f64::from_bits(0x6570_0000_0000_0000);
    let mut a = x.abs();
    let mut b = y.abs();
    if !a.is_finite() || !b.is_finite() {
        if a == f64::INFINITY || b == f64::INFINITY {
            return f64::INFINITY;
        }
        return a + b;
    }
    if b > a {
        std::mem::swap(&mut a, &mut b);
    }
    let mut ha = hi(a);
    let mut hb = hi(b);
    if ha.wrapping_sub(hb) > 0x3c0_0000 {
        return a + b;
    }
    let mut k: i32 = 0;
    if a > f64::from_bits(0x5F30_0000_FFFF_FFFF) {
        ha -= 0x2580_0000;
        hb -= 0x2580_0000;
        a *= TWO_MINUS_600;
        b *= TWO_MINUS_600;
        k += 600;
    }
    if b < f64::from_bits(0x20B0_0000_0000_0000) {
        if b < f64::MIN_POSITIVE {
            if b == 0.0 {
                return a;
            }
            let t1 = f64::from_bits(0x7FD0_0000_0000_0000);
            b *= t1;
            a *= t1;
            k -= 1022;
        } else {
            ha += 0x2580_0000;
            hb += 0x2580_0000;
            a *= TWO_PLUS_600;
            b *= TWO_PLUS_600;
            k -= 600;
        }
    }
    let mut w = a - b;
    if w > b {
        let t1 = with_hi(ha);
        let t2 = a - t1;
        w = (t1 * t1 - (b * (-b) - t2 * (a + t1))).sqrt();
    } else {
        a = a + a;
        let y1 = with_hi(hb);
        let y2 = b - y1;
        let t1 = with_hi(ha + 0x0010_0000);
        let t2 = a - t1;
        w = (t1 * y1 - (w * (-w) - (t1 * y2 + t2 * b))).sqrt();
    }
    if k != 0 {
        f64::from_bits(((k + 1023) as u64) << 52) * w
    } else {
        w
    }
}

// ------------------------------------------------------------------------------------------------- Double

/// `Double.parseDouble(s)`. `None` is a `NumberFormatException`. Accepts what Java accepts: surrounding
/// chars `<= ' '`, sign, `NaN`, `Infinity`, `1.`, `.5`, exponents, one trailing `f/F/d/D`, hex `0x1.8p3`.
pub fn parse_double(s: &str) -> Option<f64> {
    let s = trim(s);
    let b = s.as_bytes();
    let mut i = 0;
    let mut neg = false;
    match b.first()? {
        b'-' => {
            neg = true;
            i = 1;
        }
        b'+' => i = 1,
        _ => {}
    }
    let rest = &s[i..];
    match b.get(i) {
        Some(b'N') => return if rest == "NaN" { Some(f64::NAN) } else { None },
        Some(b'I') => {
            return if rest == "Infinity" {
                Some(if neg { f64::NEG_INFINITY } else { f64::INFINITY })
            } else {
                None
            };
        }
        Some(b'0') if matches!(b.get(i + 1), Some(b'x' | b'X')) => return parse_hex(neg, &b[i + 2..]),
        _ => {}
    }
    // decimal: digits [. digits] [eE [+-] digits] [fFdD]
    let start = i;
    let mut digits = 0;
    while i < b.len() && b[i].is_ascii_digit() {
        i += 1;
        digits += 1;
    }
    if i < b.len() && b[i] == b'.' {
        i += 1;
        while i < b.len() && b[i].is_ascii_digit() {
            i += 1;
            digits += 1;
        }
    }
    if digits == 0 {
        return None;
    }
    if i < b.len() && (b[i] == b'e' || b[i] == b'E') {
        i += 1;
        if i < b.len() && (b[i] == b'+' || b[i] == b'-') {
            i += 1;
        }
        let exp_at = i;
        while i < b.len() && b[i].is_ascii_digit() {
            i += 1;
        }
        if i == exp_at {
            return None;
        }
    }
    let end = i;
    if i < b.len() && !(i == b.len() - 1 && matches!(b[i], b'f' | b'F' | b'd' | b'D')) {
        return None;
    }
    let v: f64 = s[start..end].parse().ok()?;
    Some(if neg { -v } else { v })
}

/// The part after `0x`: `(hex+ .? | hex* . hex+) [pP] [+-]? digit+ [fFdD]?`, correctly rounded.
fn parse_hex(neg: bool, b: &[u8]) -> Option<f64> {
    let mut i = 0;
    let mut all: Vec<u8> = Vec::new();
    let mut frac_len: i64 = 0;
    while i < b.len() && b[i].is_ascii_hexdigit() {
        all.push(b[i]);
        i += 1;
    }
    let int_len = all.len();
    if i < b.len() && b[i] == b'.' {
        i += 1;
        while i < b.len() && b[i].is_ascii_hexdigit() {
            all.push(b[i]);
            i += 1;
            frac_len += 1;
        }
    }
    if int_len == 0 && frac_len == 0 {
        return None;
    }
    if i >= b.len() || !(b[i] == b'p' || b[i] == b'P') {
        return None;
    }
    i += 1;
    let mut exp_neg = false;
    if i < b.len() && (b[i] == b'+' || b[i] == b'-') {
        exp_neg = b[i] == b'-';
        i += 1;
    }
    let exp_at = i;
    let mut pexp: i64 = 0;
    while i < b.len() && b[i].is_ascii_digit() {
        pexp = (pexp * 10 + (b[i] - b'0') as i64).min(1 << 40);
        i += 1;
    }
    if i == exp_at {
        return None;
    }
    if i < b.len() && !(i == b.len() - 1 && matches!(b[i], b'f' | b'F' | b'd' | b'D')) {
        return None;
    }
    if exp_neg {
        pexp = -pexp;
    }
    // value = 0x<all> * 2^(pexp - 4 * frac_len)
    let mut m: u64 = 0;
    let mut taken = 0;
    let mut dropped: i64 = 0;
    let mut sticky = false;
    for &d in all.iter().skip_while(|&&d| d == b'0') {
        let v = (d as char).to_digit(16).unwrap() as u64;
        if taken < 15 {
            m = (m << 4) | v;
            taken += 1;
        } else {
            dropped += 1;
            if v != 0 {
                sticky = true;
            }
        }
    }
    let v = if m == 0 { 0.0 } else { compose(m, sticky, pexp - 4 * frac_len + 4 * dropped) };
    Some(if neg { -v } else { v })
}

/// Round `m * 2^e2` (+ a nonzero tail below `m`'s last bit if `sticky`) to the nearest double, ties to even.
fn compose(m: u64, sticky: bool, e2: i64) -> f64 {
    let n = 64 - m.leading_zeros() as i64; // bit length
    let exp = n - 1 + e2; // exponent of the leading bit
    if exp > 1023 {
        return f64::INFINITY;
    }
    let keep = if exp >= -1022 { 53 } else { exp + 1075 };
    if keep < 0 {
        return 0.0;
    }
    let drop = n - keep;
    let m = m as u128;
    let mut mant: u128;
    if drop <= 0 {
        mant = m << (-drop);
    } else {
        mant = m >> drop;
        let rem = m & ((1u128 << drop) - 1);
        let half = 1u128 << (drop - 1);
        if rem > half || (rem == half && (sticky || mant & 1 == 1)) {
            mant += 1;
        }
    }
    if exp >= -1022 {
        let mut exp = exp;
        if mant == 1u128 << 53 {
            mant >>= 1;
            exp += 1;
            if exp > 1023 {
                return f64::INFINITY;
            }
        }
        f64::from_bits((((exp + 1023) as u64) << 52) | (mant as u64 & ((1u64 << 52) - 1)))
    } else {
        // subnormal: value = mant * 2^-1074 (a carry into bit 52 is the smallest normal, same bits)
        f64::from_bits(mant as u64)
    }
}

/// `Double.toString(d)` as JDK 19+ prints it (and Jackson writes it): the shortest decimal that rounds to `d`
/// (closest of those; with one significant digit the closest of the one- and two-digit ones), in plain form
/// for `1e-3 <= |d| < 1e7` (`100.0`, `0.001`) and computerized scientific otherwise (`1.0E-4`, `1.2345E10`).
pub fn double_to_string(v: f64) -> String {
    if v.is_nan() {
        return "NaN".into();
    }
    if v.is_infinite() {
        return if v > 0.0 { "Infinity".into() } else { "-Infinity".into() };
    }
    if v == 0.0 {
        return if v.is_sign_negative() { "-0.0".into() } else { "0.0".into() };
    }
    let a = v.abs();
    let (mut digits, mut e) = shortest(a);
    if digits.len() == 1 && a < f64::MIN_POSITIVE {
        (digits, e) = two_digit_closest(a, digits, e);
    }
    let mut out = String::with_capacity(26);
    if v < 0.0 {
        out.push('-');
    }
    let len = digits.len() as i32;
    if 0 < e && e <= 7 {
        if len <= e {
            out.push_str(&digits);
            for _ in 0..(e - len) {
                out.push('0');
            }
            out.push_str(".0");
        } else {
            out.push_str(&digits[..e as usize]);
            out.push('.');
            out.push_str(&digits[e as usize..]);
        }
    } else if -3 < e && e <= 0 {
        out.push_str("0.");
        for _ in 0..(-e) {
            out.push('0');
        }
        out.push_str(&digits);
    } else {
        out.push_str(&digits[..1]);
        out.push('.');
        if len > 1 {
            out.push_str(&digits[1..]);
        } else {
            out.push('0');
        }
        out.push('E');
        out.push_str(&(e - 1).to_string());
    }
    out
}

/// Shortest round-trip digits of a positive finite `a` (ryu): `a = 0.<digits> * 10^e`, no leading or trailing zeros.
fn shortest(a: f64) -> (String, i32) {
    let mut buf = ryu::Buffer::new();
    let s = buf.format_finite(a);
    let (mant, exp) = match s.find(['e', 'E']) {
        Some(p) => (&s[..p], s[p + 1..].parse::<i32>().expect("ryu exponent")),
        None => (s, 0),
    };
    let (int_part, frac_part) = match mant.find('.') {
        Some(p) => (&mant[..p], &mant[p + 1..]),
        None => (mant, ""),
    };
    let all: String = format!("{int_part}{frac_part}");
    let lead = all.bytes().take_while(|&c| c == b'0').count();
    let digits = all[lead..].trim_end_matches('0').to_string();
    let e = int_part.len() as i32 - lead as i32 + exp;
    (digits, e)
}

/// JDK rule for a one-digit shortest decimal: choose the closest among all one- or two-digit decimals that
/// round to `a`. Only reachable for tiny subnormals (`Double.MIN_VALUE` is `4.9E-324`, not `5E-324`).
fn two_digit_closest(a: f64, digits: String, e: i32) -> (String, i32) {
    // a ~= X * 10^(e10 - 35) with X a 36-digit integer (exact digits of a, correctly rounded at the 36th).
    let s = format!("{a:.35e}");
    let p = s.find('e').unwrap();
    let e10: i32 = s[p + 1..].parse().unwrap();
    let x: u128 = s[..p].replace('.', "").parse().unwrap();
    let mut best: Option<(u128, u32, i32)> = None; // (distance, significand, exponent of last digit)
    for k in -1..=1 {
        // significand s of two digits at last-digit exponent q = e10 - 1 + k, in units of 10^(e10 - 35)
        let q = e10 - 1 + k;
        let scale = 10u128.pow((34 + k) as u32);
        for sig in 10u32..=99 {
            let cand: f64 = match format!("{sig}e{q}").parse() {
                Ok(c) => c,
                Err(_) => continue,
            };
            if cand != a {
                continue;
            }
            let c = sig as u128 * scale;
            let d = c.abs_diff(x);
            let better = match best {
                None => true,
                Some((bd, bs, _)) => d < bd || (d == bd && sig % 2 == 0 && bs % 2 == 1),
            };
            if better {
                best = Some((d, sig, q));
            }
        }
    }
    match best {
        Some((_, sig, q)) => {
            let t = sig.to_string();
            let t = t.trim_end_matches('0').to_string();
            (t, q + 2)
        }
        None => (digits, e),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parse_int_like_java() {
        assert_eq!(parse_int("12"), Some(12));
        assert_eq!(parse_int("+7"), Some(7));
        assert_eq!(parse_int("-2147483648"), Some(i32::MIN));
        assert_eq!(parse_int("2147483648"), None);
        assert_eq!(parse_int(""), None);
        assert_eq!(parse_int("-"), None);
        assert_eq!(parse_int(" 1"), None);
        assert_eq!(parse_int("1.0"), None);
    }

    /// Lines `T <bits> <Double.toString>`, `H <x> <y> <Math.hypot>`, `P <text> <bits|NFE>` as JDK 21 printed them.
    fn check_reference(text: &str) -> usize {
        let bits = |h: &str| f64::from_bits(u64::from_str_radix(h, 16).unwrap());
        let mut n = 0;
        for line in text.lines() {
            let f: Vec<&str> = line.split(' ').collect();
            match f[0] {
                "T" => assert_eq!(double_to_string(bits(f[1])), f[2], "toString {}", f[1]),
                "H" => assert_eq!(hypot(bits(f[1]), bits(f[2])).to_bits(), bits(f[3]).to_bits(), "hypot {line}"),
                "P" => {
                    let got = parse_double(f[1]).map(|v| format!("{:x}", v.to_bits()));
                    assert_eq!(got.as_deref().unwrap_or("NFE"), f[2], "parseDouble {}", f[1]);
                }
                _ => continue,
            }
            n += 1;
        }
        n
    }

    #[test]
    fn numbers_like_jdk21() {
        let reference = "\
T 3ff0000000000000 1.0
T 3f50624dd2f1a9fc 0.001
T 3f1a36e2eb1c432d 1.0E-4
T 416312d000000000 1.0E7
T 416312cfe0000000 9999999.0
T 419d6f3454000000 1.23456789E8
T 444b1ae4d6e2ef50 1.0E21
T 8000000000000000 -0.0
T 1 4.9E-324
T 2 9.9E-324
T 3 1.5E-323
T 7fefffffffffffff 1.7976931348623157E308
H 40a7700000000000 40af400000000000 40b3880000000000
P 1.5d 3ff8000000000000
P 0x1p3 4020000000000000
P 0x.8p1 3ff0000000000000
P 0x1.fffffffffffff8p1023 7ff0000000000000
P 0x1.0000000000000801p0 3ff0000000000001
P 0x1p-1075 0
P 0x1.1p-1075 1
P 0x3p-1076 1
P 1e400 7ff0000000000000
P +.5e-1f 3fa999999999999a
P 1e NFE
P 0x1 NFE
P 0x1.p1 4000000000000000
P 0X.P1 NFE
P infinity NFE
P 1.0e+10D 4202a05f20000000
P 2.4703282292062328e-324 1
P 2.4703282292062327e-324 0
P 1ee1 NFE
P 0x1.fffffffffffff7ffp1023 7fefffffffffffff";
        assert_eq!(check_reference(reference), 33);
    }

    /// Differential check against a full JDK 21 dump: `OHT_MAP_JAVA_REF=<file> cargo test -- --ignored`.
    #[test]
    #[ignore]
    fn numbers_like_jdk21_reference_file() {
        let path = std::env::var("OHT_MAP_JAVA_REF").expect("OHT_MAP_JAVA_REF");
        let n = check_reference(&std::fs::read_to_string(path).unwrap());
        eprintln!("{n} reference values match");
    }

    #[test]
    fn strings_like_java() {
        assert_eq!(trim("\u{1} a \u{20}"), "a");
        assert_eq!(trim("\u{a0}a"), "\u{a0}a");
        assert!(is_blank(" \u{3000}\t"));
        assert!(!is_blank("\u{a0}"));
        assert!(equals_ignore_case("stop", "STOP"));
        assert!(equals_ignore_case("\u{17f}top", "STOP")); // long s uppercases to S
        assert!(equals_ignore_case("\u{131}", "I"));
        assert!(equals_ignore_case("\u{130}", "i"));
        assert!(!equals_ignore_case("STOPS", "STOP"));
        assert!(!equals_ignore_case("\u{df}", "SS"));
    }
}
