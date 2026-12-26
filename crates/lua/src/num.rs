//! Number text the way C writes and reads it.

/// `%.{prec}g`, with `alt` for the `#` flag.
pub(crate) fn fmt_g(x: f64, prec: usize, alt: bool) -> String {
    if !x.is_finite() {
        return non_finite(x).into();
    }
    let p = prec.max(1);
    let e = format!("{:.*e}", p - 1, x);
    let (mant, exp) = e.split_once('e').unwrap_or((&e, "0"));
    let exp: i32 = exp.parse().unwrap_or(0);
    let strip = |s: &str| {
        if alt || !s.contains('.') { s.to_string() } else { s.trim_end_matches('0').trim_end_matches('.').to_string() }
    };
    if exp < -4 || exp >= p as i32 {
        return format!("{}e{}{:02}", strip(mant), if exp < 0 { '-' } else { '+' }, exp.abs());
    }
    strip(&format!("{:.*}", (p as i32 - 1 - exp) as usize, x))
}

pub(crate) fn non_finite(x: f64) -> &'static str {
    match (x.is_nan(), x.is_sign_negative()) {
        (true, true) => "-nan",
        (true, false) => "nan",
        (false, true) => "-inf",
        (false, false) => "inf",
    }
}

/// `%.{prec}e`: C writes at least two exponent digits.
pub(crate) fn fmt_e(x: f64, prec: usize) -> String {
    if !x.is_finite() {
        return non_finite(x).into();
    }
    let e = format!("{x:.prec$e}");
    let (mant, exp) = e.split_once('e').unwrap_or((&e, "0"));
    let exp: i32 = exp.parse().unwrap_or(0);
    format!("{}e{}{:02}", mant, if exp < 0 { '-' } else { '+' }, exp.abs())
}

/// `%.14g`, the text Lua gives a number.
pub(crate) fn push_num(out: &mut Vec<u8>, x: f64) {
    let i = x as i64;
    if i as f64 == x && i.unsigned_abs() < 100_000_000_000_000 && (i != 0 || x.is_sign_positive()) {
        let mut buf = [0u8; 20];
        let (mut n, mut at) = (i.unsigned_abs(), buf.len());
        loop {
            at -= 1;
            buf[at] = b'0' + (n % 10) as u8;
            n /= 10;
            if n == 0 {
                break;
            }
        }
        if i < 0 {
            out.push(b'-');
        }
        out.extend_from_slice(&buf[at..]);
        return;
    }
    out.extend_from_slice(fmt_g(x, 14, false).as_bytes());
}

pub(crate) fn is_space(c: u8) -> bool {
    matches!(c, b' ' | 9..=13)
}

/// `strtod` on the longest valid prefix: the value and how many bytes it took.
pub(crate) fn strtod(s: &[u8]) -> Option<(f64, usize)> {
    let mut i = s.iter().take_while(|c| is_space(**c)).count();
    let neg = s.get(i) == Some(&b'-');
    if matches!(s.get(i), Some(b'-' | b'+')) {
        i += 1;
    }
    let sign = |v: f64| if neg { -v } else { v };
    let word = |w: &[u8]| s.len() >= i + w.len() && s[i..i + w.len()].eq_ignore_ascii_case(w);
    for (w, v) in [(&b"infinity"[..], f64::INFINITY), (b"inf", f64::INFINITY), (b"nan", f64::NAN)] {
        if word(w) {
            return Some((sign(v), i + w.len()));
        }
    }
    if word(b"0x") && s.get(i + 2).is_some_and(|c| c.is_ascii_hexdigit() || *c == b'.') {
        let (mut m, mut e, mut digits, mut dot) = (0f64, 0i32, 0, false);
        let mut j = i + 2;
        while let Some(&c) = s.get(j) {
            if let Some(d) = (c as char).to_digit(16) {
                m = m * 16.0 + f64::from(d);
                digits += 1;
                e -= if dot { 4 } else { 0 };
            } else if c == b'.' && !dot {
                dot = true;
            } else {
                break;
            }
            j += 1;
        }
        if digits > 0 {
            if matches!(s.get(j), Some(b'p' | b'P')) {
                let (v, n) = exponent(&s[j + 1..]);
                if n > 0 {
                    e = e.saturating_add(v);
                    j += 1 + n;
                }
            }
            return Some((sign(m * 2f64.powi(e)), j));
        }
    }
    let start = i;
    let run = |from: usize| s[from..].iter().take_while(|c| c.is_ascii_digit()).count();
    let int = run(i);
    i += int;
    let mut frac = 0;
    if s.get(i) == Some(&b'.') {
        frac = run(i + 1);
        if int + frac > 0 {
            i += 1 + frac;
        }
    }
    if int + frac == 0 {
        return None;
    }
    if matches!(s.get(i), Some(b'e' | b'E')) {
        let (_, n) = exponent(&s[i + 1..]);
        if n > 0 {
            i += 1 + n;
        }
    }
    let v: f64 = std::str::from_utf8(&s[start..i]).ok()?.parse().ok()?;
    Some((sign(v), i))
}

fn exponent(s: &[u8]) -> (i32, usize) {
    let signed = usize::from(matches!(s.first(), Some(b'-' | b'+')));
    let n = s[signed..].iter().take_while(|c| c.is_ascii_digit()).count();
    if n == 0 {
        return (0, 0);
    }
    let v = s[signed..signed + n].iter().fold(0i32, |a, c| a.saturating_mul(10).saturating_add(i32::from(c - b'0')));
    (if s[0] == b'-' { -v } else { v }, signed + n)
}

/// `luaO_str2d`: the whole text must be one number. C stops reading at a NUL.
pub(crate) fn str2d(s: &[u8]) -> Option<f64> {
    let s = s.split(|c| *c == 0).next().unwrap_or_default();
    let (v, n) = strtod(s)?;
    s[n..].iter().all(|c| is_space(*c)).then_some(v)
}

/// A C cast from double to a 64 bit integer: out of range gives the smallest one.
pub(crate) fn to_i64(x: f64) -> i64 {
    if (-9_223_372_036_854_775_808.0..9_223_372_036_854_775_808.0).contains(&x) { x as i64 } else { i64::MIN }
}
