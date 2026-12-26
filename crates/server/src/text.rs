//! Numbers as text, and patterns, exactly as clients of Redis know them.
use densor_store::bytes::{IntText, parse_i64};

/// A whole number in its only valid form: no spaces, no `+`, no leading zeros.
pub fn int(b: &[u8]) -> Option<i64> {
    parse_i64(b)
}
/// A number with a fraction. The whole text has to be one.
pub fn float(b: &[u8]) -> Option<f64> {
    if b.len() > 400 {
        return None;
    }
    let s = std::str::from_utf8(b).ok()?;
    let v: f64 = s.parse().ok()?;
    let word = s.trim_start_matches(['+', '-']).starts_with(['i', 'I']);
    (!v.is_nan() && (v.is_finite() || word)).then_some(v)
}
/// Shortest text that reads back as the same number.
pub fn show(o: &mut Vec<u8>, v: f64) {
    if v.is_nan() {
        return o.extend_from_slice(b"nan");
    }
    if v.is_infinite() {
        return o.extend_from_slice(if v > 0.0 { b"inf" } else { b"-inf" });
    }
    if v == 0.0 {
        return o.extend_from_slice(if v.is_sign_negative() { b"-0" } else { b"0" });
    }
    if v.fract() == 0.0 && v.abs() < 4503599627370496.0 {
        return o.extend_from_slice(&IntText::new(v as i64));
    }
    if v < 0.0 {
        o.push(b'-');
    }
    let t = format!("{:e}", v.abs());
    let (m, e) = t.split_once('e').unwrap();
    let digits: Vec<u8> = m.bytes().filter(|c| *c != b'.').collect();
    let n = digits.len() as i32;
    let k = e.parse::<i32>().unwrap() - n + 1;
    let exp = (k + n - 1).abs();
    if k >= 0 && exp < n + 7 {
        o.extend_from_slice(&digits);
        o.resize(o.len() + k as usize, b'0');
    } else if k < 0 && (k > -7 || exp < 4) {
        let whole = n + k;
        if whole <= 0 {
            o.extend_from_slice(b"0.");
            o.resize(o.len() + (-whole) as usize, b'0');
            o.extend_from_slice(&digits);
        } else {
            o.extend_from_slice(&digits[..whole as usize]);
            o.push(b'.');
            o.extend_from_slice(&digits[whole as usize..]);
        }
    } else {
        o.push(digits[0]);
        if n > 1 {
            o.push(b'.');
            o.extend_from_slice(&digits[1..]);
        }
        o.extend_from_slice(format!("e{}{exp}", if k + n - 1 < 0 { '-' } else { '+' }).as_bytes());
    }
}
pub fn show_text(v: f64) -> Vec<u8> {
    let mut o = vec![];
    show(&mut o, v);
    o
}

const DEC: i128 = 100_000_000_000_000_000; // 17 places
/// A decimal number without rounding: 17 places behind the point.
fn decimal(b: &[u8]) -> Option<i128> {
    let (neg, b) = match b.first()? {
        b'-' => (true, &b[1..]),
        b'+' => (false, &b[1..]),
        _ => (false, b),
    };
    let cut = b.iter().position(|c| *c == b'.').unwrap_or(b.len());
    let (whole, part) = (&b[..cut], b.get(cut + 1..).unwrap_or(&[]));
    if whole.len() + part.len() == 0 || whole.len() > 20 || part.len() > 17 {
        return None;
    }
    let digits = |x: &[u8]| x.iter().try_fold(0i128, |n, c| c.is_ascii_digit().then(|| n * 10 + (*c - b'0') as i128));
    let v = digits(whole)? * DEC + digits(part)? * 10i128.pow(17 - part.len() as u32);
    Some(if neg { -v } else { v })
}
/// `a + b` as text, exact as long as both are decimal numbers of usual size. None when the sum is not a number.
pub fn add(a: &[u8], b: &[u8]) -> Option<Vec<u8>> {
    if let (Some(x), Some(y)) = (decimal(a), decimal(b)) {
        let v = x + y;
        let mut t = format!("{}.{:017}", v.unsigned_abs() / DEC as u128, v.unsigned_abs() % DEC as u128);
        t.truncate(t.trim_end_matches('0').trim_end_matches('.').len());
        if v < 0 {
            t.insert(0, '-');
        }
        return Some(t.into_bytes());
    }
    let v = float(a)? + float(b)?;
    v.is_finite().then(|| human(v))
}
/// Like `%.17f` without the zeros at the end.
pub fn human(v: f64) -> Vec<u8> {
    let mut t = format!("{v:.17}");
    t.truncate(t.trim_end_matches('0').trim_end_matches('.').len());
    if t == "-0" { b"0".to_vec() } else { t.into_bytes() }
}

/// A size such as `100mb`.
pub fn memory(b: &[u8]) -> Option<i64> {
    let s = std::str::from_utf8(b).ok()?.trim();
    let cut = s.find(|c: char| !c.is_ascii_digit() && c != '-').unwrap_or(s.len());
    let unit = match s[cut..].to_ascii_lowercase().as_str() {
        "" | "b" => 1,
        "k" => 1000,
        "kb" => 1 << 10,
        "m" => 1_000_000,
        "mb" => 1 << 20,
        "g" => 1_000_000_000,
        "gb" => 1 << 30,
        "t" => 1_000_000_000_000,
        "tb" => 1i64 << 40,
        _ => return None,
    };
    let n: i128 = s[..cut].parse().ok()?;
    i64::try_from(n * unit as i128).ok()
}
pub fn human_size(n: u64) -> String {
    let f = n as f64;
    match n {
        0..1024 => format!("{n}B"),
        1024..1048576 => format!("{:.2}K", f / 1024.0),
        1048576..1073741824 => format!("{:.2}M", f / 1048576.0),
        1073741824..1099511627776 => format!("{:.2}G", f / 1073741824.0),
        _ => format!("{:.2}T", f / 1099511627776.0),
    }
}

/// Patterns of KEYS, SCAN, PSUBSCRIBE and ACL. Works through both texts once, with one place to go back to.
pub fn glob(p: &[u8], s: &[u8], nocase: bool) -> bool {
    let same = |a: u8, b: u8| if nocase { a.eq_ignore_ascii_case(&b) } else { a == b };
    let (mut i, mut j, mut back, mut stars) = (0, 0, None, 0);
    loop {
        let ok = match p.get(i) {
            Some(b'*') => {
                while p.get(i) == Some(&b'*') {
                    i += 1;
                }
                // The limit clients know from Valkey.
                stars += 1;
                if stars > 1000 {
                    return false;
                }
                if i == p.len() {
                    return true;
                }
                back = Some((i, j));
                continue;
            }
            None if j == s.len() => return true,
            None => false,
            Some(_) if j == s.len() => return false,
            Some(b'?') => {
                i += 1;
                true
            }
            Some(b'[') => {
                let (hit, end) = class(p, i + 1, s[j], nocase);
                i = end;
                hit
            }
            Some(b'\\') if i + 1 < p.len() => {
                i += 2;
                same(p[i - 1], s[j])
            }
            Some(&c) => {
                i += 1;
                same(c, s[j])
            }
        };
        if ok {
            j += 1;
        } else {
            let Some((pi, sj)) = back else { return false };
            if sj >= s.len() {
                return false;
            }
            (i, j) = (pi, sj + 1);
            back = Some((pi, sj + 1));
        }
    }
}
/// `[a-z]` from behind the bracket on: whether `c` is in it, and where the pattern goes on.
fn class(p: &[u8], mut i: usize, c: u8, nocase: bool) -> (bool, usize) {
    let low = |x: u8| if nocase { x.to_ascii_lowercase() } else { x };
    let not = p.get(i) == Some(&b'^');
    i += not as usize;
    let mut hit = false;
    loop {
        match p.get(i) {
            Some(b'\\') if i + 1 < p.len() => {
                hit |= low(p[i + 1]) == low(c);
                i += 2;
            }
            Some(b']') => {
                i += 1;
                break;
            }
            None => break,
            Some(&a) if p.get(i + 1) == Some(&b'-') && i + 2 < p.len() => {
                let (a, b) = (low(a), low(p[i + 2]));
                hit |= (a.min(b)..=a.max(b)).contains(&low(c));
                i += 3;
            }
            Some(&a) => {
                hit |= low(a) == low(c);
                i += 1;
            }
        }
    }
    (hit != not, i)
}
/// Splits a line like a shell does, with quotes and escapes. None when quotes are not closed.
pub fn words(line: &[u8]) -> Option<Vec<Vec<u8>>> {
    let (mut out, mut i) = (vec![], 0);
    let space = |c: u8| c.is_ascii_whitespace() || c == 0 || c == 11;
    loop {
        while i < line.len() && space(line[i]) {
            i += 1;
        }
        if i >= line.len() {
            return Some(out);
        }
        let (mut w, mut quote) = (vec![], 0u8);
        loop {
            let c = match line.get(i) {
                None if quote != 0 => return None,
                None => break,
                Some(&c) => c,
            };
            let next = line.get(i + 1).copied();
            if quote == b'"' && c == b'\\' && next.is_some() {
                let hex = |x: Option<&u8>| x.and_then(|c| (*c as char).to_digit(16));
                if next == Some(b'x')
                    && let (Some(a), Some(b)) = (hex(line.get(i + 2)), hex(line.get(i + 3)))
                {
                    w.push((a * 16 + b) as u8);
                    i += 4;
                    continue;
                }
                w.push(match next.unwrap() {
                    b'n' => b'\n',
                    b'r' => b'\r',
                    b't' => b'\t',
                    b'b' => 8,
                    b'a' => 7,
                    x => x,
                });
                i += 2;
            } else if quote == b'\'' && c == b'\\' && next == Some(b'\'') {
                w.push(b'\'');
                i += 2;
            } else if quote != 0 && c == quote {
                // Behind a closing quote there is a space or nothing.
                if next.is_some_and(|n| !space(n)) {
                    return None;
                }
                i += 1;
                break;
            } else if quote == 0 && space(c) {
                break;
            } else if quote == 0 && (c == b'"' || c == b'\'') {
                quote = c;
                i += 1;
            } else {
                w.push(c);
                i += 1;
            }
        }
        out.push(w);
    }
}
/// Text for logs: everything that is not printable is escaped.
pub fn quoted(b: &[u8]) -> String {
    let mut o = String::from("\"");
    for &c in b {
        match c {
            b'\\' | b'"' => o.extend(['\\', c as char]),
            b'\n' => o.push_str("\\n"),
            b'\r' => o.push_str("\\r"),
            b'\t' => o.push_str("\\t"),
            7 => o.push_str("\\a"),
            8 => o.push_str("\\b"),
            32..127 => o.push(c as char),
            _ => o.push_str(&format!("\\x{c:02x}")),
        }
    }
    o.push('"');
    o
}
/// What the system says went wrong, without its number.
pub fn os(e: &std::io::Error) -> String {
    let t = e.to_string();
    t.split(" (os error").next().unwrap_or_default().into()
}
pub fn lossy(b: &[u8]) -> String {
    String::from_utf8_lossy(b).into_owned()
}
pub fn hex(b: &[u8]) -> String {
    b.iter().map(|x| format!("{x:02x}")).collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn numbers() {
        for (v, t) in [
            (1.0, "1"),
            (-3.5, "-3.5"),
            (0.1, "0.1"),
            (3.0e-5, "0.00003"),
            (1e-9, "1e-9"),
            (1.5e300, "1.5e+300"),
            (1e20, "1e+20"),
            (1e21, "1e+21"),
            (123456789.123, "123456789.123"),
            (5e-324, "5e-324"),
            (-0.0, "-0"),
            (f64::INFINITY, "inf"),
        ] {
            assert_eq!(String::from_utf8(show_text(v)).unwrap(), t);
        }
        let sum = |a: &str, b: &str| String::from_utf8(add(a.as_bytes(), b.as_bytes()).unwrap()).unwrap();
        assert_eq!(sum("0.1", "0.2"), "0.3");
        assert_eq!(sum("10.5", "-10.5"), "0");
        assert_eq!(sum("3", "1.10"), "4.1");
        assert_eq!(sum("5.0e3", "200"), "5200");
        assert_eq!(sum("-0.5", "0.25"), "-0.25");
        assert_eq!(add(b"1", b"x"), None);
        assert_eq!((float(b"1e400"), float(b"inf"), float(b" 1"), float(b"")), (None, Some(f64::INFINITY), None, None));
        assert_eq!((memory(b"1gb"), memory(b"10k"), memory(b"x")), (Some(1 << 30), Some(10_000), None));
    }
    #[test]
    fn patterns() {
        for (p, s, want) in [
            ("*", "", true),
            ("h?llo", "hello", true),
            ("h[^e]llo", "hello", false),
            ("h[a-e]llo", "hello", true),
            ("a*b*c", "aXXbYYc", true),
            ("a*b*c", "aXXbYY", false),
            ("a\\*", "a*", true),
            ("a\\*", "ab", false),
            ("*a*a*a*a*a*a*a*a*b", &"a".repeat(3000), false),
            ("[abc", "a", true),
            ("", "a", false),
        ] {
            assert_eq!(glob(p.as_bytes(), s.as_bytes(), false), want, "{p} {}", s.len());
        }
        assert!(glob(b"HE*", b"hello", true));
        let w = |s: &str| words(s.as_bytes()).map(|v| v.iter().map(|x| lossy(x)).collect::<Vec<_>>());
        assert_eq!(w("set  \"a\\x41 b\" 'it\\'s'").unwrap(), ["set", "aA b", "it's"]);
        assert_eq!((w("a \"b"), w("\"a\"b"), w("").unwrap().len()), (None, None, 0));
    }
}
