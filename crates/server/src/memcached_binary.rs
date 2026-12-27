//! Memcached's binary protocol, which many older clients speak. A request becomes one of the commands for the text
//! protocol, and what that command writes is written once more in the binary form.
use crate::memcached::VERSION;
use std::borrow::Cow;

/// The first byte of a request. No text begins with it.
pub const REQUEST: u8 = 0x80;
const ANSWER: u8 = 0x81;
const HEAD: usize = 24;

const MISS: u16 = 1;
const EXISTS: u16 = 2;
const TOO_LARGE: u16 = 3;
const INVALID: u16 = 4;
const NOT_STORED: u16 = 5;
const NO_NUMBER: u16 = 6;
const NO_LOGIN: u16 = 0x20;
const UNKNOWN: u16 = 0x81;
const NO_MEMORY: u16 = 0x82;
const FAILED: u16 = 0x84;

#[derive(Clone, Copy, Debug, PartialEq)]
enum Kind {
    Get,
    Touch,
    /// With the letter that `ms` has for it.
    Store(u8),
    Delete,
    Count(u8),
    Flush,
    Stats,
    Mechanisms,
    Login,
    Version,
    Nothing,
    Quit,
    /// Not a request that can be answered: why, and whether that ends the connection.
    Wrong(u16, bool),
}
use Kind::*;

#[derive(Debug)]
pub struct Request<'a> {
    kind: Kind,
    op: u8,
    opaque: [u8; 4],
    /// The number that the value has to have. 0: any.
    cas: u64,
    extras: &'a [u8],
    key: &'a [u8],
    value: &'a [u8],
    /// All its bytes.
    pub len: usize,
}
fn int<const N: usize>(b: &[u8], at: usize) -> u64 {
    b[at..at + N].iter().fold(0, |n, b| n << 8 | *b as u64)
}
/// Reads a request. An error says how many bytes are needed for that.
pub fn read(b: &[u8], limit: usize) -> Result<Request<'_>, usize> {
    if b.len() < HEAD {
        return Err(HEAD);
    }
    let (op, key, extras, body) = (b[1], int::<2>(b, 2) as usize, b[4] as usize, int::<4>(b, 8) as usize);
    let mut r = Request {
        kind: Wrong(INVALID, true),
        op,
        opaque: b[12..16].try_into().unwrap(),
        cas: int::<8>(b, 16),
        extras: &[],
        key: &[],
        value: &[],
        len: HEAD,
    };
    if key + extras > body {
        r.kind = Wrong(UNKNOWN, true);
    } else if body > limit.saturating_add(300) {
        r.kind = Wrong(TOO_LARGE, true);
    } else if key <= 250 {
        if b.len() < HEAD + body {
            return Err(HEAD + body);
        }
        let (more, rest) = b[HEAD..HEAD + body].split_at(extras);
        (r.extras, (r.key, r.value), r.len) = (more, rest.split_at(key), HEAD + body);
        let (kind, extras, key, value) = match op {
            0x00 | 0x09 | 0x0c | 0x0d => (Get, 0, true, false),
            0x1c..=0x1e | 0x23 | 0x24 => (Touch, 4, true, false),
            0x01 | 0x11 => (Store(b'S'), 8, true, true),
            0x02 | 0x12 => (Store(b'E'), 8, true, true),
            0x03 | 0x13 => (Store(b'R'), 8, true, true),
            0x0e | 0x19 => (Store(b'A'), 0, true, true),
            0x0f | 0x1a => (Store(b'P'), 0, true, true),
            0x04 | 0x14 => (Delete, 0, true, false),
            0x05 | 0x15 => (Count(b'I'), 20, true, false),
            0x06 | 0x16 => (Count(b'D'), 20, true, false),
            0x08 | 0x18 => (Flush, more.len() & 4, false, false),
            0x10 => (Stats, 0, !r.key.is_empty(), true),
            0x21 | 0x22 => (Login, 0, true, true),
            0x07 | 0x17 => (Quit, 0, false, false),
            0x0a => (Nothing, 0, false, false),
            0x0b => (Version, 0, false, false),
            0x20 => (Mechanisms, 0, false, false),
            _ => (Wrong(UNKNOWN, false), more.len(), !r.key.is_empty(), true),
        };
        if more.len() == extras && !r.key.is_empty() == key && (value || r.value.is_empty()) {
            r.kind = kind;
        }
    }
    Ok(r)
}
impl<'a> Request<'a> {
    /// The words of the command that does it. None: it is known already what to say.
    pub fn words(&self) -> Vec<Cow<'a, [u8]>> {
        let is = |w: &'static str| Cow::Borrowed(w.as_bytes());
        let number = |l: &str, n: u64| Cow::Owned(format!("{l}{n}").into_bytes());
        let (key, value) = (Cow::Borrowed(self.key), Cow::Borrowed(self.value));
        let mut w = match self.kind {
            Get => return vec![is("mc.get"), key, is("cas")],
            Touch => return vec![is("mc.gat"), key, number("", int::<4>(self.extras, 0)), is("cas")],
            Store(mode) => {
                // Who names a number wants to change the value that has it.
                let mode = if self.cas != 0 && mode != b'A' && mode != b'P' { b'S' } else { mode };
                let mut w = vec![is("mc.ms"), key, value, is("c"), Cow::Owned(vec![b'M', mode])];
                if !self.extras.is_empty() {
                    w.push(number("F", int::<4>(self.extras, 0)));
                    w.push(number("T", int::<4>(self.extras, 4)));
                }
                w
            }
            Delete => vec![is("mc.md"), key],
            Count(mode) => {
                let [by, first] = [0, 8].map(|at| int::<8>(self.extras, at));
                let mut w = vec![is("mc.ma"), key, is("v"), is("c"), Cow::Owned(vec![b'M', mode]), number("D", by)];
                let expiry = int::<4>(self.extras, 16);
                if expiry != u32::MAX as u64 {
                    w.append(&mut vec![number("J", first), number("N", expiry)]);
                }
                w
            }
            Flush if self.extras.iter().all(|b| *b == 0) => return vec![is("flushdb"), is("async")],
            Stats if self.key == b"reset" => return vec![is("config"), is("resetstat")],
            Stats if self.key.is_empty() => return vec![is("mc.stats")],
            Stats => return vec![is("mc.stats"), key],
            Login if self.key == b"PLAIN" => {
                // Somebody to act for, user, password.
                let mut l = self.value.split(|b| *b == 0).skip(1);
                let (user, password) = (l.next().unwrap_or_default(), l.next().unwrap_or_default());
                let user = if user.is_empty() { b"default" } else { user };
                return vec![is("auth"), user.into(), password.into()];
            }
            _ => return vec![],
        };
        if self.cas != 0 {
            w.push(number("C", self.cas));
        }
        w
    }
    /// Whether the connection ends with the answer.
    pub fn ends(&self) -> bool {
        matches!(self.kind, Quit | Wrong(_, true))
    }
    /// Whether clients that did not log in may ask this.
    pub fn is_open(&self) -> bool {
        self.is_login() || self.kind == Version
    }
    pub fn is_login(&self) -> bool {
        matches!(self.kind, Login | Mechanisms)
    }
    /// Nobody has to log in here. A Memcached without passwords does not know such requests, and its clients go on then.
    pub fn has_no_use(&mut self) {
        self.kind = Wrong(UNKNOWN, false);
    }
    fn is_quiet(&self) -> bool {
        matches!(self.op, 0x09 | 0x0d | 0x11..=0x1a | 0x1e | 0x24)
    }
    fn frame(&self, out: &mut Vec<u8>, status: u16, cas: u64, extras: &[u8], key: &[u8], value: &[u8]) {
        out.extend([ANSWER, self.op]);
        out.extend((key.len() as u16).to_be_bytes());
        out.extend([extras.len() as u8, 0]);
        out.extend(status.to_be_bytes());
        out.extend(((extras.len() + key.len() + value.len()) as u32).to_be_bytes());
        out.extend(self.opaque);
        out.extend(cas.to_be_bytes());
        [extras, key, value].into_iter().for_each(|b| out.extend_from_slice(b));
    }
    fn refuse(&self, out: &mut Vec<u8>, status: u16) {
        let text = match status {
            MISS => "Not found",
            EXISTS => "Data exists for key.",
            TOO_LARGE => "Too large.",
            INVALID => "Invalid arguments",
            NOT_STORED => "Not stored.",
            NO_NUMBER => "Non-numeric server-side value for incr or decr",
            NO_LOGIN => "Auth failure.",
            NO_MEMORY => "Out of memory",
            _ => "Unknown command",
        };
        self.frame(out, status, 0, &[], &[], text.as_bytes());
    }
    /// `text`: what the command wrote. None: this client has to log in first.
    pub fn answer(&self, text: Option<&[u8]>, out: &mut Vec<u8>) {
        let done = |out: &mut Vec<u8>, cas, value: &[u8]| {
            if !self.is_quiet() {
                self.frame(out, 0, cas, &[], &[], value);
            }
        };
        let Some(text) = text else { return self.refuse(out, NO_LOGIN) };
        for (begins, status) in [
            (&b"CLIENT_ERROR unauth"[..], NO_LOGIN),
            (b"CLIENT_ERROR auth", NO_LOGIN),
            (b"SERVER_ERROR out of memory", NO_MEMORY),
            (b"CLIENT_ERROR cannot inc", NO_NUMBER),
            (b"CLIENT_ERROR", INVALID),
        ] {
            if text.starts_with(begins) {
                return self.refuse(out, status);
            }
        }
        if let Some(e) = text.strip_prefix(b"SERVER_ERROR ") {
            return self.frame(out, FAILED, 0, &[], &[], e.trim_ascii_end());
        }
        // A line of words, and a value for some.
        let (line, value) = match text.iter().position(|b| *b == b'\n') {
            // The key may hold anything.
            _ if matches!(self.kind, Get | Touch) && !text.is_empty() => {
                let rest = &text[b"VALUE  ".len() + self.key.len()..];
                let end = rest.iter().position(|b| *b == b'\n').unwrap_or(0);
                (&rest[..end], &rest[end + 1..])
            }
            Some(end) => (&text[..end], &text[end + 1..]),
            None => (text, &b""[..]),
        };
        let value = value.strip_suffix(b"\r\n").unwrap_or(value);
        let words: Vec<&str> = str::from_utf8(line).unwrap_or_default().split_ascii_whitespace().collect();
        let number = || words.iter().find_map(|w| w.strip_prefix('c')?.parse().ok()).unwrap_or(0);
        let key = if matches!(self.op, 0x0c | 0x0d | 0x23 | 0x24) { self.key } else { &[] };
        match (self.kind, words.first().copied().unwrap_or_default()) {
            (Get | Touch, "") if self.is_quiet() => {}
            (Get | Touch, "") if !key.is_empty() => self.frame(out, MISS, 0, &[], key, &[]),
            (Get | Touch, "") => self.refuse(out, MISS),
            (Get | Touch, flags) => {
                let flags = flags.parse().unwrap_or(0u32).to_be_bytes();
                let cas = words.get(2).and_then(|n| n.parse().ok()).unwrap_or(0);
                self.frame(out, 0, cas, &flags, key, if self.op == 0x1c { &[] } else { value });
            }
            (Count(_), "VA") => {
                let n: u64 = str::from_utf8(value).ok().and_then(|n| n.parse().ok()).unwrap_or(0);
                done(out, number(), &n.to_be_bytes());
            }
            (_, "HD") => done(out, number(), &[]),
            (_, "NF") => self.refuse(out, MISS),
            (_, "EX") => self.refuse(out, EXISTS),
            (Store(b'E'), "NS") => self.refuse(out, EXISTS),
            (Store(b'R'), "NS") => self.refuse(out, MISS),
            (_, "NS") => self.refuse(out, NOT_STORED),
            (Stats, "ERROR") => self.refuse(out, MISS),
            (Stats, _) => {
                for l in text.split(|b| *b == b'\n').filter_map(|l| l.strip_prefix(b"STAT ")) {
                    let at = l.iter().position(|b| *b == b' ').unwrap_or(l.len() - 1);
                    self.frame(out, 0, 0, &[], &l[..at], l[at + 1..].trim_ascii_end());
                }
                self.frame(out, 0, 0, &[], &[], &[]);
            }
            (Login, "+OK") => done(out, 0, b"Authenticated"),
            (Login, _) => self.refuse(out, NO_LOGIN),
            (Mechanisms, _) => done(out, 0, b"PLAIN"),
            (Version, _) => done(out, 0, VERSION.as_bytes()),
            (Flush, "") => self.refuse(out, INVALID),
            (Wrong(status, _), _) => self.refuse(out, status),
            _ => done(out, 0, &[]),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn request(op: u8, cas: u64, extras: &[u8], key: &str, value: &str) -> Vec<u8> {
        let r = Request { kind: Nothing, op, opaque: *b"abcd", cas, extras: &[], key: &[], value: &[], len: 0 };
        let mut b = vec![];
        r.frame(&mut b, 0, cas, extras, key.as_bytes(), value.as_bytes());
        b[0] = REQUEST;
        b
    }
    #[test]
    fn memcached_binary_requests_become_commands() {
        let four = |n: u32| n.to_be_bytes().to_vec();
        let count = [&5u64.to_be_bytes()[..], &7u64.to_be_bytes(), &four(60)].concat();
        let none = [&5u64.to_be_bytes()[..], &7u64.to_be_bytes(), &four(u32::MAX)].concat();
        for (op, cas, extras, key, value, want) in [
            (0x00, 0, vec![], "k", "", "mc.get k cas"),
            (0x24, 0, four(9), "k", "", "mc.gat k 9 cas"),
            (0x01, 0, [four(3), four(9)].concat(), "k", "v", "mc.ms k v c MS F3 T9"),
            (0x12, 0, [four(3), four(0)].concat(), "k", "", "mc.ms k  c ME F3 T0"),
            (0x02, 8, [four(3), four(0)].concat(), "k", "v", "mc.ms k v c MS F3 T0 C8"),
            (0x0e, 8, vec![], "k", "v", "mc.ms k v c MA C8"),
            (0x04, 0, vec![], "k", "", "mc.md k"),
            (0x05, 0, count, "k", "", "mc.ma k v c MI D5 J7 N60"),
            (0x06, 2, none, "k", "", "mc.ma k v c MD D5 C2"),
            (0x08, 0, vec![], "", "", "flushdb async"),
            (0x08, 0, four(5), "", "", ""),
            (0x10, 0, vec![], "settings", "", "mc.stats settings"),
            (0x21, 0, vec![], "PLAIN", "\0me\0word", "auth me word"),
            (0x21, 0, vec![], "OTHER", "\0me\0word", ""),
            (0x0a, 0, vec![], "", "", ""),
        ] {
            let b = request(op, cas, &extras, key, value);
            assert!((HEAD..b.len()).all(|n| read(&b[..n], 100).err() == Some(b.len())));
            let r = read(&b, 100).unwrap();
            let words: Vec<String> = r.words().iter().map(|w| String::from_utf8_lossy(w).into_owned()).collect();
            assert_eq!((words.join(" ").as_str(), r.len, r.ends()), (want, b.len(), false), "{op}");
        }
        for (b, want) in [
            (request(0x00, 0, b"1", "k", ""), Wrong(INVALID, true)),
            (request(0x00, 0, b"", "", ""), Wrong(INVALID, true)),
            (request(0x00, 0, b"", &"k".repeat(251), ""), Wrong(INVALID, true)),
            (request(0x01, 0, &[0; 8], "k", &"v".repeat(500)), Wrong(TOO_LARGE, true)),
            (request(0x55, 0, b"", "k", "v"), Wrong(UNKNOWN, false)),
        ] {
            assert_eq!(read(&b, 100).unwrap().kind, want);
        }
    }
    #[test]
    fn memcached_binary_answers() {
        let answer = |op, key, text: &str| {
            let b = request(op, 0, &[0; 8][..if matches!(op, 1 | 0x11) { 8 } else { 0 }], key, "");
            let mut out = vec![];
            read(&b, 100).unwrap().answer(Some(text.as_bytes()), &mut out);
            out
        };
        let frame = |op, status: u16, cas: u64, extras: &[u8], key, value| {
            let mut b = request(op, cas, extras, key, value);
            b[0] = ANSWER;
            b[6..8].copy_from_slice(&status.to_be_bytes());
            b
        };
        for (got, want) in [
            (answer(0x00, "a b", "VALUE a b 5 3 77\r\nx\r\n\r\n"), frame(0x00, 0, 77, &[0, 0, 0, 5], "", "x\r\n")),
            (answer(0x0c, "k", "VALUE k 0 0 7\r\n\r\n"), frame(0x0c, 0, 7, &[0; 4], "k", "")),
            (answer(0x0c, "k", ""), frame(0x0c, 1, 0, &[], "k", "")),
            (answer(0x00, "k", ""), frame(0x00, 1, 0, &[], "", "Not found")),
            (answer(0x09, "k", ""), vec![]),
            (answer(0x01, "k", "HD c9\r\n"), frame(0x01, 0, 9, &[], "", "")),
            (answer(0x11, "k", "HD c9\r\n"), vec![]),
            (answer(0x11, "k", "EX\r\n"), frame(0x11, 2, 0, &[], "", "Data exists for key.")),
            (answer(0x00, "k", "SERVER_ERROR no\r\n"), frame(0x00, FAILED, 0, &[], "", "no")),
        ] {
            assert_eq!(got, want);
        }
        let stats = answer(0x10, "", "STAT a 1\r\nSTAT b x y\r\nEND\r\n");
        assert_eq!(stats, [("a", "1"), ("b", "x y"), ("", "")].map(|(k, v)| frame(0x10, 0, 0, &[], k, v)).concat());
    }
}
