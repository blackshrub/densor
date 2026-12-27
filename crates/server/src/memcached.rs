//! Memcached's text protocol: what a request means, and how a value keeps its flags.
use std::borrow::Cow;

#[derive(Debug, PartialEq)]
pub enum Parsed<'a> {
    /// At least this many bytes are needed from the start of the request on.
    More(usize),
    /// This text is the whole answer. The next request begins at `end`.
    Say { text: &'static str, end: usize, close: bool },
    /// `mc.get` for each key, then `END`.
    Get { keys: Vec<&'a [u8]>, cas: bool, end: usize },
    /// A web browser was tricked into talking to us.
    Web,
    /// A command of `cmd/memcached.rs`. `quiet`: the client does not wait for an answer.
    Run { words: Vec<&'a [u8]>, quiet: bool, end: usize },
}
const BAD: &str = "CLIENT_ERROR bad command line format\r\n";
/// Finds the first request in `b`. `limit`: the longest value.
pub fn parse(b: &[u8], limit: usize) -> Parsed<'_> {
    let most = if b.starts_with(b"get ") || b.starts_with(b"gets ") { 64 << 10 } else { 2048 };
    let Some(n) = b[..b.len().min(most)].iter().position(|c| *c == b'\n') else {
        if b.len() < most {
            return Parsed::More(b.len() + 1);
        }
        return Parsed::Say { text: "CLIENT_ERROR line too long\r\n", end: b.len(), close: true };
    };
    let line = b[..n].strip_suffix(b"\r").unwrap_or(&b[..n]);
    let words: Vec<&[u8]> = line.split(|c| *c == b' ').filter(|w| !w.is_empty()).collect();
    let (end, quiet) = (n + 1, words.last().is_some_and(|w| *w == b"noreply"));
    let say = |text| Parsed::Say { text, end, close: false };
    // Who does not wait for an answer would take an error for the answer to the next request.
    let refuse = |text, end, close| Parsed::Say { text: if quiet { "" } else { text }, end, close };
    match &words[..] {
        [name @ (b"get" | b"gets"), keys @ ..] if !keys.is_empty() => {
            if keys.iter().all(|k| is_key(k)) {
                Parsed::Get { keys: keys.to_vec(), cas: name.len() == 4, end }
            } else {
                say(BAD)
            }
        }
        [how @ (b"set" | b"add" | b"replace"), key, flags, exptime, size, more @ ..] if more.len() < 2 => {
            let Some(size) = number::<u32>(size).map(|n| n as usize) else { return refuse(BAD, end, false) };
            if size > limit {
                return refuse("SERVER_ERROR object too large for cache\r\n", end, true);
            }
            let next = end + size + 2;
            if b.len() < next {
                return Parsed::More(next);
            }
            if !b[..next].ends_with(b"\r\n") {
                return refuse("CLIENT_ERROR bad data chunk\r\n", next, false);
            }
            // Only here, so that the value of a refused request is never taken for a request.
            if !is_key(key) || number::<u32>(flags).is_none() || number::<i64>(exptime).is_none() {
                return refuse(BAD, next, false);
            }
            let words = vec![b"mc.store", *key, how, flags, exptime, &b[end..end + size]];
            Parsed::Run { words, quiet, end: next }
        }
        [b"delete", key, more @ ..] if more.len() < 3 => match more {
            [] | [b"0"] | [b"noreply"] | [b"0", b"noreply"] if is_key(key) => {
                Parsed::Run { words: vec![b"mc.delete", key], quiet, end }
            }
            _ => refuse(BAD, end, false),
        },
        [b"touch", key, exptime, more @ ..] if more.len() < 2 => {
            if !is_key(key) {
                refuse(BAD, end, false)
            } else if number::<i64>(exptime).is_none() {
                refuse("CLIENT_ERROR invalid exptime argument\r\n", end, false)
            } else {
                Parsed::Run { words: vec![b"mc.touch", key, exptime], quiet, end }
            }
        }
        [b"version", ..] => say("VERSION 1.6.41-densor\r\n"),
        [b"verbosity", _, ..] => refuse("OK\r\n", end, false),
        [b"quit", ..] => Parsed::Say { text: "", end, close: true },
        [w, ..] if w.eq_ignore_ascii_case(b"post") || w.eq_ignore_ascii_case(b"host:") => Parsed::Web,
        _ => say("ERROR\r\n"),
    }
}
fn is_key(k: &[u8]) -> bool {
    k.len() <= 250 && !k.iter().any(u8::is_ascii_control)
}
pub fn number<T: std::str::FromStr>(w: &[u8]) -> Option<T> {
    std::str::from_utf8(w).ok()?.parse().ok()
}
/// The moment in milliseconds that an expiry means. 0: never.
pub fn moment(exptime: i64, now: u64) -> u64 {
    match exptime {
        0 => 0,
        ..0 => now,
        1..=2_592_000 => now + exptime as u64 * 1000,
        _ => exptime.saturating_mul(1000) as u64,
    }
}

/// Stands in front of a value that has flags, and of one that begins like this itself.
const MARK: &[u8] = b"\0mc";
/// The value as it is stored. Without flags it stays as it came, so that all other clients see it plain.
pub fn pack(flags: u32, v: &[u8]) -> Cow<'_, [u8]> {
    if flags == 0 && !v.starts_with(MARK) {
        return v.into();
    }
    [MARK, &flags.to_be_bytes(), v].concat().into()
}
/// The flags and the value of what is stored.
pub fn unpack(v: &[u8]) -> (u32, &[u8]) {
    let parts = v.strip_prefix(MARK).and_then(|v| v.split_first_chunk());
    parts.map_or((0, v), |(flags, v)| (u32::from_be_bytes(*flags), v))
}
/// The number that `gets` gives a value. It follows from what is stored, so nothing has to be kept for it.
pub fn cas(stored: &[u8]) -> u64 {
    let d = aws_lc_rs::digest::digest(&aws_lc_rs::digest::SHA256, stored);
    u64::from_be_bytes(d.as_ref()[..8].try_into().unwrap()).max(1)
}
/// One of our errors, as Memcached would say it.
pub fn error(e: &[u8]) -> Vec<u8> {
    let at = e.iter().position(|b| *b == b' ').unwrap_or(0);
    match &e[..at] {
        b"-NOAUTH" => b"CLIENT_ERROR unauthenticated\r\n".to_vec(),
        b"-OOM" => b"SERVER_ERROR out of memory storing object\r\n".to_vec(),
        _ => [b"SERVER_ERROR ", &e[at + 1..]].concat(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn memcached_requests_are_read() {
        let bytes = |w: &[&'static str]| w.iter().map(|w| w.as_bytes()).collect::<Vec<_>>();
        let get = |keys: &[&'static str], cas, end| Parsed::Get { keys: bytes(keys), cas, end };
        let run = |words: &[&'static str], quiet, end| Parsed::Run { words: bytes(words), quiet, end };
        let say = |text, end, close| Parsed::Say { text, end, close };
        for (b, want) in [
            ("ge", Parsed::More(3)),
            ("get a  b\r\nget c\r\n", get(&["a", "b"], false, 10)),
            ("gets a\n", get(&["a"], true, 7)),
            ("get a\tb\r\n", say(BAD, 9, false)),
            ("set k 1 2 3\r\nabc\r", Parsed::More(18)),
            ("set k 1 2 3\r\nabc\r\nget", run(&["mc.store", "k", "set", "1", "2", "abc"], false, 18)),
            ("add k 1 -2 0 noreply\r\n\r\n", run(&["mc.store", "k", "add", "1", "-2", ""], true, 24)),
            ("set k 1 2 3\r\nabcde", say("CLIENT_ERROR bad data chunk\r\n", 18, false)),
            ("set k x 2 3\r\nabc\r\n", say(BAD, 18, false)),
            ("set k x 2 3 noreply\r\nabc\r\n", say("", 26, false)),
            ("set k 0 0 101\r\n", say("SERVER_ERROR object too large for cache\r\n", 15, true)),
            ("delete k 0 noreply\r\n", run(&["mc.delete", "k"], true, 20)),
            ("delete k 1\r\n", say(BAD, 12, false)),
            ("quit\r\n", say("", 6, true)),
            ("GET / HTTP/1.1\r\n", say("ERROR\r\n", 16, false)),
            ("Host: localhost:11211\r\n", Parsed::Web),
            ("POST / HTTP/1.1\r\n", Parsed::Web),
            ("\r\n", say("ERROR\r\n", 2, false)),
        ] {
            assert_eq!(parse(b.as_bytes(), 100), want, "{b:?}");
        }
        assert_eq!(parse(&[b'x'; 2047], 100), Parsed::More(2048));
        assert_eq!(parse(&[b'x'; 2048], 100), say("CLIENT_ERROR line too long\r\n", 2048, true));
        assert_eq!(parse(&[b"get ", &[b'x'; 2048][..]].concat(), 100), Parsed::More(2053));
    }
    #[test]
    fn memcached_flags_come_back() {
        let all: [(u32, &[u8], bool); 5] = [
            (0, b"abc", true),
            (7, b"abc", false),
            (0, b"\0mc", false),
            (0, b"\0mc12345", false),
            (u32::MAX, b"", false),
        ];
        for (flags, v, plain) in all {
            let p = pack(flags, v);
            assert_eq!((unpack(&p), *p == *v), ((flags, v), plain));
        }
        // Another client stored this.
        assert_eq!(unpack(b"\0mcabc"), (0, &b"\0mcabc"[..]));
    }
    #[test]
    fn memcached_times_and_errors() {
        let at = [0, -1, 5, 2_592_000, 2_592_001, i64::MAX].map(|t| moment(t, 9));
        assert_eq!(at, [0, 9, 5009, 2_592_000_009, 2_592_001_000, i64::MAX as u64]);
        assert_eq!(error(b"-NOAUTH Authentication required.\r\n"), b"CLIENT_ERROR unauthenticated\r\n");
        assert_eq!(error(b"-ERR a b\r\n"), b"SERVER_ERROR a b\r\n");
        assert_eq!(error(b"-ERR\r\n"), b"SERVER_ERROR ERR\r\n");
    }
}
