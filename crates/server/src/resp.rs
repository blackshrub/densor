//! The wire protocol, versions 2 and 3.
use crate::text;
use densor_store::bytes::{IntText, Item};

/// A reply that is being written.
#[derive(Default)]
pub struct Out {
    pub b: Vec<u8>,
    pub v3: bool,
}
impl Out {
    pub fn new(v3: bool) -> Out {
        Out { b: vec![], v3 }
    }
    #[inline]
    fn head(&mut self, c: u8, n: i64) {
        if (0..10).contains(&n) {
            return self.b.extend_from_slice(&[c, b'0' + n as u8, b'\r', b'\n']);
        }
        self.b.push(c);
        self.b.extend_from_slice(&IntText::new(n));
        self.b.extend_from_slice(b"\r\n");
    }
    pub fn raw(&mut self, b: &[u8]) {
        self.b.extend_from_slice(b)
    }
    pub fn ok(&mut self) {
        self.raw(b"+OK\r\n")
    }
    pub fn status(&mut self, s: &str) {
        self.b.push(b'+');
        self.raw(s.as_bytes());
        self.raw(b"\r\n")
    }
    /// `s` starts with its code, such as `ERR`.
    pub fn error(&mut self, s: &str) {
        self.b.push(b'-');
        self.b.extend(s.bytes().map(|c| if c == b'\r' || c == b'\n' { b' ' } else { c }));
        self.raw(b"\r\n")
    }
    #[inline]
    pub fn int(&mut self, n: i64) {
        self.head(b':', n)
    }
    pub fn count(&mut self, n: usize) {
        self.head(b':', n as i64)
    }
    #[inline]
    pub fn bulk(&mut self, b: &[u8]) {
        self.b.reserve(b.len() + 16);
        self.head(b'$', b.len() as i64);
        self.raw(b);
        self.raw(b"\r\n")
    }
    pub fn text(&mut self, s: &str) {
        self.bulk(s.as_bytes())
    }
    #[inline]
    pub fn item(&mut self, i: Item) {
        i.with(|b| self.bulk(b))
    }
    pub fn nil(&mut self) {
        self.raw(if self.v3 { b"_\r\n" } else { b"$-1\r\n" })
    }
    pub fn nil_array(&mut self) {
        self.raw(if self.v3 { b"_\r\n" } else { b"*-1\r\n" })
    }
    pub fn array(&mut self, n: usize) {
        self.head(b'*', n as i64)
    }
    /// `n` pairs follow.
    pub fn map(&mut self, n: usize) {
        if self.v3 { self.head(b'%', n as i64) } else { self.head(b'*', n as i64 * 2) }
    }
    pub fn set(&mut self, n: usize) {
        self.head(if self.v3 { b'~' } else { b'*' }, n as i64)
    }
    pub fn push(&mut self, n: usize) {
        self.head(if self.v3 { b'>' } else { b'*' }, n as i64)
    }
    pub fn attribute(&mut self, n: usize) {
        self.head(b'|', n as i64)
    }
    pub fn double(&mut self, v: f64) {
        let t = text::show_text(v);
        if self.v3 {
            self.b.push(b',');
            self.raw(&t);
            self.raw(b"\r\n")
        } else {
            self.bulk(&t)
        }
    }
    /// A number that is text already, with all its digits.
    pub fn precise(&mut self, t: &[u8]) {
        if !self.v3 {
            return self.bulk(t);
        }
        self.b.push(b',');
        self.raw(t);
        self.raw(b"\r\n")
    }
    pub fn bool(&mut self, v: bool) {
        match (self.v3, v) {
            (true, true) => self.raw(b"#t\r\n"),
            (true, false) => self.raw(b"#f\r\n"),
            (false, v) => self.int(v as i64),
        }
    }
    pub fn big_number(&mut self, b: &[u8]) {
        if !self.v3 {
            return self.bulk(b);
        }
        self.b.push(b'(');
        self.raw(b);
        self.raw(b"\r\n")
    }
    /// Text for people. `format` has three letters, such as `txt`.
    pub fn verbatim(&mut self, format: &str, s: &[u8]) {
        if !self.v3 {
            return self.bulk(s);
        }
        self.head(b'=', s.len() as i64 + 4);
        self.raw(format.as_bytes());
        self.b.push(b':');
        self.raw(s);
        self.raw(b"\r\n")
    }
    pub fn texts<S: AsRef<[u8]>>(&mut self, v: &[S]) {
        self.array(v.len());
        v.iter().for_each(|s| self.bulk(s.as_ref()))
    }
    pub fn at(&self) -> usize {
        self.b.len()
    }
    /// Puts the head of a list in front of what was written since `at`, for replies whose length is known at the end.
    pub fn close(&mut self, at: usize, f: impl FnOnce(&mut Out)) {
        let mut h = Out::new(self.v3);
        f(&mut h);
        self.b.splice(at..at, h.b);
    }
}
/// A command in the form in which it goes into the log and to replicas.
pub fn encode(o: &mut Vec<u8>, args: &[&[u8]]) {
    let mut w = Out { b: std::mem::take(o), v3: false };
    w.array(args.len());
    args.iter().for_each(|a| w.bulk(a));
    *o = w.b;
}

/// What the parser says about the bytes it saw.
#[derive(Debug, PartialEq)]
pub enum Parsed {
    /// A whole request ends here. Its arguments are in `args`.
    Done(usize),
    /// A line without the array form. It starts and ends here.
    Line(usize, usize),
    /// At least this many bytes are needed from the start of the request on.
    More(usize),
    Bad(String),
}
pub struct Limits {
    pub bulk: usize,
    pub line: usize,
    /// Clients that did not log in yet may send small requests only.
    pub trusted: bool,
}
const NO_CRLF: &str = "invalid CRLF in request";
/// The number behind a type byte. None: the line is not complete. Err: what is wrong with it, or nothing for the
/// number itself.
#[inline(always)]
fn number(b: &[u8], mut i: usize) -> Option<Result<(i64, usize), Option<&'static str>>> {
    let (from, neg) = (i, b.get(i) == Some(&b'-'));
    i += neg as usize;
    let mut n = 0i64;
    loop {
        let c = *b.get(i)?;
        if c == b'\r' {
            if i + 1 >= b.len() {
                return None;
            }
            return Some(match () {
                _ if i == from + neg as usize => Err(None),
                _ if b[i + 1] != b'\n' => Err(Some(NO_CRLF)),
                _ => Ok((if neg { -n } else { n }, i + 2)),
            });
        }
        if !c.is_ascii_digit() || i - from > 18 {
            // Wait for the end of the line before calling it wrong.
            return b[i..].iter().take(1 << 16).any(|c| *c == b'\r').then_some(Err(None));
        }
        n = n * 10 + (c - b'0') as i64;
        i += 1;
    }
}
/// Finds one request at `at` and adds its arguments, as places in `b`, to `args`. Without a whole request, `args` may
/// hold a part of one.
#[inline]
pub fn parse(b: &[u8], at: usize, args: &mut Vec<(u32, u32)>, lim: &Limits) -> Parsed {
    let bad = |s: &str| Parsed::Bad(format!("Protocol error: {s}"));
    let left = b.len() - at;
    if left == 0 {
        return Parsed::More(1);
    }
    if b[at] != b'*' {
        // A zero hides the end of the line, as it does in the servers clients know.
        let end = b[at..].iter().position(|c| *c == b'\n' || *c == 0).filter(|n| b[at + n] != 0);
        return match end {
            Some(n) if n <= lim.line => {
                let end = if n > 0 && b[at + n - 1] == b'\r' { at + n - 1 } else { at + n };
                args.push((at as u32, end as u32));
                Parsed::Line(end, at + n + 1)
            }
            None if left <= lim.line => Parsed::More(left + 1),
            _ => bad("too big inline request"),
        };
    }
    let long = "too big mbulk count string";
    let (n, mut i) = match number(b, at + 1) {
        None if left > lim.line => return bad(long),
        None => return Parsed::More(left + 1),
        Some(Err(e)) => return bad(e.unwrap_or("invalid multibulk length")),
        Some(Ok(x)) => x,
    };
    if n > i32::MAX as i64 {
        return bad("invalid multibulk length");
    }
    if n > 10 && !lim.trusted {
        return bad("unauthenticated multibulk length");
    }
    for k in 0..n.max(0) {
        match b.get(i) {
            None => return Parsed::More(left + 1 + 4 * (n - k) as usize),
            Some(b'$') => {}
            Some(c) => return bad(&format!("expected '$', got '{}'", *c as char)),
        }
        let (len, j) = match number(b, i + 1) {
            None if b.len() - i > lim.line => return bad("too big bulk count string"),
            None => return Parsed::More(left + 1),
            Some(Ok((len, j))) if len >= 0 && len <= lim.bulk as i64 => (len as usize, j),
            Some(Err(Some(e))) => return bad(e),
            Some(_) => return bad("invalid bulk length"),
        };
        if len > 16384 && !lim.trusted {
            return bad("unauthenticated bulk length");
        }
        if j + len + 2 > b.len() {
            return Parsed::More(j + len + 2 - at);
        }
        if b[j + len..j + len + 2] != *b"\r\n" {
            return bad(NO_CRLF);
        }
        args.push((j as u32, (j + len) as u32));
        i = j + len + 2;
    }
    Parsed::Done(i)
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn requests() {
        let lim = Limits { bulk: 1 << 20, line: 100, trusted: true };
        let (b, mut a) = (b"*2\r\n$3\r\nGET\r\n$1\r\nk\r\nPING\r\n*1\r\n$4\r\nPI", vec![]);
        assert_eq!(parse(b, 0, &mut a, &lim), Parsed::Done(20));
        assert_eq!(a.iter().map(|&(x, y)| &b[x as usize..y as usize]).collect::<Vec<_>>(), [b"GET" as &[u8], b"k"]);
        a.clear();
        assert_eq!(parse(b, 20, &mut a, &lim), Parsed::Line(24, 26));
        assert_eq!(parse(b, 26, &mut a, &lim), Parsed::More(14));
        // Every cut of a request asks for more, and never for more than there is.
        for n in 0..20 {
            let Parsed::More(m) = parse(&b[..n], 0, &mut a, &lim) else { panic!("{n}") };
            assert!(m > n && m <= 20, "{n} {m}");
        }
        for x in ["*x\r\n", "*1\r\n+3\r\n", "*1\r\n$-1\r\n", "*1\r\n$2000000\r\n", "*\r\n", "*1\rx", "*1\r\n$1\r\nabc"]
        {
            assert!(matches!(parse(x.as_bytes(), 0, &mut a, &lim), Parsed::Bad(_)), "{x}");
        }
        assert_eq!(parse(b"\0a\nPING\r\n", 0, &mut a, &lim), Parsed::More(10));
        assert_eq!(parse(b"*0\r\n", 0, &mut a, &lim), Parsed::Done(4));
        assert_eq!(parse(b"*-1\r\n", 0, &mut a, &lim), Parsed::Done(5));
    }
}
