//! The wire protocol, versions 2 and 3.
use crate::flow::Source;
use crate::text;
use densor_store::bytes::{IntText, Item};

/// Writes a type byte, a number and the end of the line.
#[inline]
pub fn head(o: &mut Vec<u8>, c: u8, n: i64) {
    if !(0..10_000).contains(&n) {
        o.push(c);
        o.extend_from_slice(&IntText::new(n));
        return o.extend_from_slice(b"\r\n");
    }
    // The four digits at once, one in each byte, the first one lowest.
    let n = n as u32;
    let pairs = n / 100 | (n % 100) << 16;
    let tens = pairs * 103 >> 10 & 0x000F_000F;
    let digits = tens | (pairs - tens * 10) << 8;
    // Bits of the zeros in front.
    let skip = (digits | 1 << 24).trailing_zeros() & !7;
    let digits = ((digits | 0x3030_3030) >> skip) as u64;
    let line = c as u64 | digits << 8 | (u16::from_le_bytes(*b"\r\n") as u64) << (40 - skip);
    o.reserve(8);
    // SAFETY: the room is there.
    unsafe {
        (o.as_mut_ptr().add(o.len()) as *mut u64).write_unaligned(line.to_le());
        o.set_len(o.len() + 7 - skip as usize / 8);
    }
}
/// A reply that is being written.
pub struct Out {
    /// The end of it, or all of it.
    pub b: Vec<u8>,
    pub v3: bool,
    /// The rest of the reply may be made while its begin is sent, see `flow`.
    pub flows: bool,
    /// When `b` would get longer than this, the reply goes on in another page. `usize::MAX`: it stays in one piece.
    pub turn: usize,
    /// What was written before `b`, and what follows it.
    pub more: Option<Box<More>>,
}
#[derive(Default)]
pub struct More {
    /// Pages that are full. The first one also has what was there before the reply began.
    pub pages: Vec<Vec<u8>>,
    /// Bytes in them.
    pub len: usize,
    /// Makes the rest.
    pub source: Option<Box<dyn Source>>,
}
/// Room of a page. The last bytes are for what follows a text.
pub const PAGE: usize = 64 << 10;
pub const TURN: usize = PAGE - 64;
/// A page that is made while others wait is over after so many bytes.
pub const FULL: usize = PAGE / 2;
/// A text of up to this length stays in one piece. Others wait for 0.2 ms at most, and somebody who sends requests
/// without reading the replies gets output that waits, as with other servers.
pub const PIECE: usize = (1 << 20) + PAGE;
impl Default for Out {
    fn default() -> Out {
        Out::new(false)
    }
}
impl Out {
    pub fn new(v3: bool) -> Out {
        Out { b: vec![], v3, flows: false, turn: usize::MAX, more: None }
    }
    /// The page is full: the reply goes on in a new one with this much room.
    #[cold]
    fn turn_page(&mut self, room: usize) {
        let full = std::mem::replace(&mut self.b, Vec::with_capacity(room));
        let x = self.more.get_or_insert_default();
        x.len += full.len();
        x.pages.push(full);
        self.turn = TURN;
    }
    /// A text that does not fit into this page.
    #[cold]
    fn long(&mut self, b: &[u8]) {
        let whole = b.len() <= PIECE;
        let room = if whole { PAGE.max(b.len() + 64) } else { PAGE };
        // What was there before the reply began does not count.
        if self.b.len() > self.turn - (TURN - FULL) {
            self.turn_page(room);
        } else {
            self.b.reserve(room);
        }
        self.head(b'$', b.len() as i64);
        let mut rest = b;
        while !rest.is_empty() {
            let room = if whole { b.len() } else { self.turn.saturating_sub(self.b.len()) };
            if room == 0 {
                self.turn_page(PAGE);
                continue;
            }
            let (now, later) = rest.split_at(room.min(rest.len()));
            self.raw(now);
            rest = later;
        }
        self.raw(b"\r\n")
    }
    #[inline]
    fn head(&mut self, c: u8, n: i64) {
        head(&mut self.b, c, n)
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
        if self.b.len() + b.len() > self.turn {
            return self.long(b);
        }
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
    /// Bytes so far, also those of what was there before.
    pub fn at(&self) -> usize {
        self.b.len() + self.more.as_ref().map_or(0, |x| x.len)
    }
    /// Puts the head of a list in front of what was written since `at`, for replies whose length is known at the end.
    pub fn close(&mut self, at: usize, f: impl FnOnce(&mut Out)) {
        let mut h = Out::new(self.v3);
        f(&mut h);
        let Some(x) = &mut self.more else {
            self.b.splice(at..at, h.b);
            return;
        };
        let mut at = at;
        for p in &mut x.pages {
            if at <= p.len() {
                x.len += h.b.len();
                p.splice(at..at, h.b);
                return;
            }
            at -= p.len();
        }
        self.b.splice(at..at, h.b);
    }
    /// Takes back what was written since `at`.
    pub fn truncate(&mut self, at: usize) {
        while let Some(x) = &mut self.more {
            x.source = None;
            if at >= x.len {
                return self.b.truncate(at - x.len);
            }
            self.b = x.pages.pop().unwrap();
            x.len -= self.b.len();
            if x.pages.is_empty() {
                self.more = None;
            }
        }
        self.b.truncate(at)
    }
}
/// A command in the form in which it goes into the log and to replicas.
pub fn encode(o: &mut Vec<u8>, args: &[&[u8]]) {
    let mut w = Out { b: std::mem::take(o), ..Out::new(false) };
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
pub fn parse(b: &[u8], at: usize, args: &mut Vec<(u32, u32)>, lim: &Limits) -> Parsed {
    request(b, at, args, lim, |from, to| (from as u32, to as u32))
}
/// The same, with `arg` to make an argument from its place.
#[inline(always)]
pub fn request<T: Copy>(
    b: &[u8],
    at: usize,
    args: &mut Vec<T>,
    lim: &Limits,
    arg: impl Fn(usize, usize) -> T,
) -> Parsed {
    match if lim.trusted { usual(b, at, args, lim.bulk, &arg) } else { None } {
        Some(end) => Parsed::Done(end),
        None => any(b, at, args, lim, arg),
    }
}
/// The number in a line of a type byte and one digit.
#[inline(always)]
fn digit(b: &[u8], i: usize, c: u8) -> Option<usize> {
    let w = u32::from_le_bytes(b.get(i..i + 4)?.try_into().unwrap()) ^ u32::from_le_bytes([c, b'0', b'\r', b'\n']);
    (w & 0xFF == 0 && w >> 8 <= 9).then_some((w >> 8) as usize)
}
/// The second word of what a client sent, mostly a key. A guess for what can be fetched ahead, so little is checked.
pub fn second(b: &[u8]) -> Option<&[u8]> {
    if b.first() != Some(&b'*') {
        let from = b.iter().take(16).position(|c| *c == b' ')? + 1;
        let n = b[from..].iter().take(256).position(|c| *c <= b' ')?;
        return b.get(from..from + n);
    }
    let word = |i: usize| match digit(b, i, b'$') {
        Some(n) => b.get(i + 4..i + 4 + n),
        None => {
            let w = b.get(i + 1..i + 6)?;
            let k = w.iter().take_while(|c| c.is_ascii_digit()).count();
            let n = w[..k].iter().fold(0, |n, c| n * 10 + (c - b'0') as usize);
            b.get(i + k + 3..i + k + 3 + n)
        }
    };
    digit(b, 0, b'*')?;
    let first = word(4)?;
    word(first.as_ptr() as usize - b.as_ptr() as usize + first.len() + 2)
}
/// The short way for a whole request with less than ten arguments, each below 100,000 bytes. None: `any` finds out.
#[inline(always)]
fn usual<T: Copy>(
    b: &[u8],
    at: usize,
    args: &mut Vec<T>,
    most: usize,
    arg: &impl Fn(usize, usize) -> T,
) -> Option<usize> {
    let n = digit(b, at, b'*')?;
    let mut i = at + 4;
    args.reserve(n);
    let known = args.len();
    for k in 0..n {
        let (len, from) = match digit(b, i, b'$') {
            Some(n) => (n, i + 4),
            None => {
                let w = u64::from_le_bytes(b.get(i..i + 8)?.try_into().unwrap());
                let digit = |k: usize| ((w >> (8 * k)) as u8).wrapping_sub(b'0') as usize;
                let (mut n, mut k) = (digit(1), 2);
                while k < 6 && digit(k) < 10 {
                    n = n * 10 + digit(k);
                    k += 1;
                }
                if w as u8 != b'$' || digit(1) > 9 || (w >> (8 * k)) as u16 != u16::from_le_bytes(*b"\r\n") {
                    return None;
                }
                (n, i + k + 2)
            }
        };
        let to = from + len;
        if b.get(to..to + 2)? != b"\r\n" || len > most {
            return None;
        }
        // SAFETY: the room is there.
        unsafe { args.as_mut_ptr().add(known + k).write(arg(from, to)) };
        i = to + 2;
    }
    // SAFETY: all of them are written.
    unsafe { args.set_len(known + n) };
    Some(i)
}
#[inline(never)]
fn any<T>(b: &[u8], at: usize, args: &mut Vec<T>, lim: &Limits, arg: impl Fn(usize, usize) -> T) -> Parsed {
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
                args.push(arg(at, end));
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
        args.push(arg(j, j + len));
        i = j + len + 2;
    }
    Parsed::Done(i)
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn the_second_word() {
        let long = [&b"*3\r\n$3\r\nset\r\n$120\r\n"[..], &[b'k'; 120], b"\r\n$1\r\nv\r\n"].concat();
        for (b, w) in [
            (&b"*2\r\n$3\r\nget\r\n$5\r\nkey:1\r\n"[..], Some(&b"key:1"[..])),
            (b"*2\r\n$12\r\nincrbyfloatx\r\n$0\r\n\r\n", Some(b"")),
            (b"get key:1\r\n", Some(b"key:1")),
            (b"set key:1 0 0 3\r\nabc\r\n", Some(b"key:1")),
            (&long, Some(&[b'k'; 120])),
            (b"ping\r\n", None),
            (b"*1\r\n$4\r\nping\r\n", None),
            (b"*2\r\n$3\r\nget\r\n$99999\r\nkey", None),
            (b"*2\r\n$\r\n\r\n", None),
            (b"*", None),
            (b"", None),
        ] {
            assert_eq!(second(b), w, "{}", String::from_utf8_lossy(b));
        }
        // Whatever comes, it only looks.
        for n in 0..long.len() {
            second(&long[..n]);
            second(&long[n..]);
        }
    }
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
    /// The short way must give what the long one gives, or leave it to that one.
    #[test]
    fn both_ways() {
        let lim = Limits { bulk: 20_000, line: 100, trusted: true };
        let mut r = 1u64;
        let mut below = |n: usize| {
            r = r.wrapping_mul(0x5851_F42D_4C95_7F2D).wrapping_add(1);
            (r >> 33) as usize % n
        };
        let mut short = 0;
        for _ in 0..200_000 {
            let mut b = vec![b'x'; below(3)];
            let at = b.len();
            let n = below(12);
            head(&mut b, b'*', n as i64);
            for _ in 0..n {
                let len = [below(12), below(120), below(1200), 19_990 + below(20)]
                    [below(40).min(3 + below(20)) % 4 * (below(9) == 0) as usize];
                head(&mut b, b'$', len as i64);
                b.resize(b.len() + len, b'v');
                b.extend_from_slice(b"\r\n");
            }
            match below(4) {
                0 => b.truncate(at + below(b.len() - at + 1)),
                1 => {
                    let i = at + below((b.len() - at).min(40));
                    b[i] = b"\r\n$*0123456789-+ x\0"[below(19)];
                }
                2 => b.extend_from_slice(&b"*1\r\n$4\r\nPING\r\n"[..below(15)]),
                _ => {}
            }
            let place = |from: usize, to: usize| (from, to);
            let (mut one, mut two) = (vec![(7, 7)], vec![(7, 7)]);
            if let Some(end) = usual(&b, at, &mut one, lim.bulk, &place) {
                short += 1;
                assert_eq!(any(&b, at, &mut two, &lim, place), Parsed::Done(end), "{:?}", text::quoted(&b));
                assert_eq!(one, two);
            } else {
                assert_eq!(one, [(7, 7)]);
            }
        }
        assert!(short > 80_000, "{short}");
    }
    #[test]
    fn lines() {
        let around = |n: i64| n - 3..n + 3;
        for n in (0..12_000).chain(around(100_000)).chain(around(0)).chain([i64::MIN, i64::MAX]) {
            let mut b = b"ab".to_vec();
            head(&mut b, b':', n);
            assert_eq!(b, format!("ab:{n}\r\n").as_bytes());
        }
    }
}
