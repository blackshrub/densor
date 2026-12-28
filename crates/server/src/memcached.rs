//! Memcached's text protocol: what a request means, and what a value has to remember for it.
use densor_crc64::crc64;
use std::borrow::Cow;

#[derive(Debug, PartialEq)]
pub enum Parsed<'a> {
    /// At least this many bytes are needed from the start of the request on.
    More(usize),
    /// This text is the whole answer. The next request begins at `end`.
    Say { text: &'static str, end: usize, close: bool },
    /// `mc.get` for each key, or `mc.gat` when there is an expiry, then `END`.
    Get { keys: Vec<&'a [u8]>, cas: bool, exptime: Option<&'a [u8]>, end: usize },
    /// A web browser was tricked into talking to us.
    Web,
    /// A command. `says`: the answer when all went well, if it is not what the command itself replies. `quiet`: the
    /// client does not wait for an answer.
    Run { words: Vec<&'a [u8]>, says: &'static str, quiet: bool, end: usize },
    /// A meta command. Its flags say what the client wants to hear.
    Meta { words: Vec<&'a [u8]>, end: usize },
}
pub const BAD: &str = "CLIENT_ERROR bad command line format\r\n";
const TOO_LARGE: &str = "SERVER_ERROR object too large for cache\r\n";
/// Finds the first request in `b`. `limit`: the longest value. What is wrong is refused as Memcached refuses it.
pub fn parse<'a>(b: &'a [u8], limit: usize) -> Parsed<'a> {
    let Some(n) = b.iter().position(|c| *c == b'\n') else {
        let many = [&b"get "[..], b"gets ", b"gat ", b"gats "].iter().any(|w| b.starts_with(w));
        if b.len() < if many { 64 << 10 } else { 2048 } {
            return Parsed::More(b.len() + 1);
        }
        return Parsed::Say { text: "CLIENT_ERROR line too long\r\n", end: b.len(), close: true };
    };
    let (line, end) = (b[..n].strip_suffix(b"\r").unwrap_or(&b[..n]), n + 1);
    let say = |text| Parsed::Say { text, end, close: false };
    if line.len() < 2 {
        return say(BAD);
    }
    let words: Vec<&'a [u8]> = line.split(|c| *c == b' ').filter(|w| !w.is_empty()).collect();
    let quiet = words.last().is_some_and(|w| *w == b"noreply");
    // Who does not wait for an answer would take an error for the answer to the next request.
    let refuse = |text, end| Parsed::Say { text: if quiet { "" } else { text }, end, close: false };
    let run = |words: Vec<&'a [u8]>, says, end| Parsed::Run { words, says, quiet, end };
    // The value behind the line, or what to do instead.
    let value = |size: &[u8]| {
        // Nobody knows where the next request begins.
        let stop = |text| Err(Parsed::Say { text, end, close: true });
        let Some(size) = number::<i32>(size).and_then(|n| usize::try_from(n).ok()) else { return stop(BAD) };
        if size > limit {
            return stop(TOO_LARGE);
        }
        let next = end + size + 2;
        if b.len() < next { Err(Parsed::More(next)) } else { Ok((&b[end..end + size], &b[next - 2..next], next)) }
    };
    const NO_CHUNK: &str = "CLIENT_ERROR bad data chunk\r\n";
    let is_key = |k: &[u8]| k.len() <= 250;
    let get = |keys: &[&'a [u8]], cas, exptime| {
        if keys.iter().all(|k| is_key(k)) { Parsed::Get { keys: keys.to_vec(), cas, exptime, end } } else { say(BAD) }
    };
    let time = |w: &[u8]| number::<i64>(w).is_some();
    const NO_TIME: &str = "CLIENT_ERROR invalid exptime argument\r\n";
    let first = if line[0] == b' ' { &b""[..] } else { words[0] };
    match (first, &words[1.min(words.len())..]) {
        (b"get" | b"gets", keys @ [_, ..]) => get(keys, first.len() == 4, None),
        (b"gat" | b"gats", [exptime, keys @ ..]) if !keys.is_empty() => match time(exptime) {
            true => get(keys, first.len() == 4, Some(exptime)),
            false => say(NO_TIME),
        },
        (b"set" | b"add" | b"replace" | b"append" | b"prepend" | b"cas", [key, flags, exptime, size, more @ ..]) => {
            let (data, tail, next) = match value(size) {
                Ok(v) => v,
                Err(say) => return say,
            };
            let unique = if first == b"cas" { &more[..more.len().min(1)] } else { &[] };
            // Only here, so that the value of a refused request is never taken for a request.
            let right = is_key(key) && number::<u64>(flags).is_some() && time(exptime);
            if !right || first == b"cas" && !unique.iter().any(|n| number::<u64>(n).is_some()) {
                return refuse(BAD, next);
            }
            if tail != b"\r\n" {
                return refuse(NO_CHUNK, next);
            }
            run([&[b"mc.store", *key, first, flags, exptime, data], unique].concat(), "", next)
        }
        (b"incr" | b"decr" | b"touch", [key, _, ..]) if !is_key(key) => refuse(BAD, end),
        (b"incr" | b"decr", [key, delta, ..]) => match number::<u64>(delta) {
            Some(_) => run(vec![b"mc.incr", key, first, delta], "", end),
            None => refuse("CLIENT_ERROR invalid numeric delta argument\r\n", end),
        },
        (b"touch", [key, exptime, ..]) => match time(exptime) {
            true => run(vec![b"mc.touch", key, exptime], "", end),
            false => refuse(NO_TIME, end),
        },
        (b"delete", [key, ..]) => {
            if is_key(key) {
                run(vec![b"mc.delete", key], "", end)
            } else {
                refuse(BAD, end)
            }
        }
        (b"mn", _) => say("MN\r\n"),
        (b"ms", [key, size, flags @ ..]) => match value(size) {
            Ok((data, tail, end)) => match (is_key(key), tail) {
                (true, b"\r\n") => Parsed::Meta { words: [&[b"mc.ms", *key, data], flags].concat(), end },
                (ok, _) => Parsed::Say { text: if ok { NO_CHUNK } else { BAD }, end, close: false },
            },
            Err(say) => say,
        },
        (b"mg" | b"md" | b"ma" | b"me", [key, flags @ ..]) if is_key(key) => {
            let name: &[u8] = match first[1] {
                // An expiry changes the key in any case. Whether anything else does is seen when it is read.
                b'g' if flags.iter().any(|f| f[0] == b'T') => b"mc.mgw",
                b'g' => b"mc.mg",
                b'd' => b"mc.md",
                b'a' => b"mc.ma",
                _ => b"mc.me",
            };
            Parsed::Meta { words: [&[name, *key], flags].concat(), end }
        }
        (b"flush_all", more) => match more {
            [n, ..] if (*n != b"noreply" || more.len() > 1) && !time(n) => refuse(NO_TIME, end),
            [n, ..] if number::<i64>(n).is_some_and(|n| n > 0) => {
                refuse("SERVER_ERROR flush_all with a delay is not supported\r\n", end)
            }
            _ => run(vec![b"flushdb", b"async"], "OK\r\n", end),
        },
        (b"stats", [b"reset", ..]) => run(vec![b"config", b"resetstat"], "RESET\r\n", end),
        (b"stats", what) => Parsed::Run { words: [&[&b"mc.stats"[..]], what].concat(), says: "", quiet: false, end },
        // For tools that copy the keys to another server.
        (b"lru_crawler", [b"metadump", b"all" | b"hash", ..]) => run(vec![b"mc.keys"], "", end),
        (b"version", _) => Parsed::Say { text: VERSION_LINE, end, close: false },
        (b"verbosity", [level, ..]) if number::<u32>(level).is_some() => refuse("OK\r\n", end),
        (b"verbosity", _) => refuse(BAD, end),
        (b"quit", _) => Parsed::Say { text: "", end, close: true },
        (
            b"get" | b"gets" | b"gat" | b"gats" | b"set" | b"add" | b"replace" | b"append" | b"prepend" | b"cas"
            | b"incr" | b"decr" | b"touch" | b"delete" | b"mg" | b"ms" | b"md" | b"ma" | b"me",
            _,
        ) => say(BAD),
        _ if words.last().is_some_and(|w| w.starts_with(b"HTTP/")) => Parsed::Web,
        _ => refuse("ERROR\r\n", end),
    }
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

/// The version of Memcached whose answers these are. Some clients fail at anything but three numbers.
pub const VERSION: &str = "1.6.47";
const VERSION_LINE: &str = "VERSION 1.6.47\r\n";
pub const OPAQUE: &str = "CLIENT_ERROR opaque token too long\r\n";
/// The flags of a meta command in their order: each a letter, some with a word behind it.
pub struct Flags<'a>(&'a [&'a [u8]]);
impl<'a> Flags<'a> {
    pub fn read(words: &'a [&'a [u8]]) -> Result<Self, &'static str> {
        const TOKEN: &str = "CLIENT_ERROR bad token in command line format\r\n";
        let (mut seen, mut wrong) = (0u128, None);
        for w in words {
            let (l, n) = (w[0], &w[1..]);
            if l >= 127 || seen >> l & 1 == 1 {
                return Err("CLIENT_ERROR duplicate flag\r\n");
            }
            seen |= 1 << l;
            wrong = match l {
                b'N' | b'T' | b'R' if number::<i64>(n).is_none() => Some(TOKEN),
                b'C' | b'E' if number::<u64>(n).is_none() => Some(TOKEN),
                b'F' if number::<u32>(n).is_none() => wrong.or(Some(BAD)),
                b'J' if number::<u64>(n).is_none() => Some("CLIENT_ERROR invalid numeric initial value\r\n"),
                b'D' if number::<u64>(n).is_none() => Some("CLIENT_ERROR invalid numeric delta value\r\n"),
                _ if b"NTRCEFJDOPLbkstcfvhluqxMI".contains(&l) => wrong,
                _ => return Err("CLIENT_ERROR invalid flag\r\n"),
            };
        }
        let long = words.iter().any(|w| w[0] == b'O' && w.len() > 32);
        wrong.or(long.then_some(OPAQUE)).map_or(Ok(Flags(words)), Err)
    }
    /// What stands behind the letter of a flag.
    pub fn text(&self, letter: u8) -> Option<&'a [u8]> {
        self.0.iter().find(|w| w[0] == letter).map(|w| &w[1..])
    }
    pub fn has(&self, letter: u8) -> bool {
        self.text(letter).is_some()
    }
    pub fn number<T: std::str::FromStr>(&self, letter: u8) -> Option<T> {
        self.text(letter).and_then(number)
    }
    pub fn place(&self, letter: u8) -> Option<usize> {
        self.0.iter().position(|w| w[0] == letter)
    }
    /// The number that the client wants the new value to have.
    pub fn chosen(&self) -> Option<(u64, bool)> {
        self.number(b'E').map(|n| (n, true))
    }
    /// The flags as they came.
    pub fn words(&self) -> &'a [&'a [u8]] {
        self.0
    }
}

/// What a key holds for Memcached's clients.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct Item<'a> {
    pub flags: u32,
    /// Somebody said that the value is out of date. It is still given, with a word about that.
    pub stale: bool,
    /// One client was told to bring a new value.
    pub sent: bool,
    /// The number of the value, when it does not follow from the value. True: a client chose it.
    pub own: Option<(u64, bool)>,
    pub data: Cow<'a, [u8]>,
}
/// Stands in front of a value with more to remember than its bytes, and of one that begins like this itself.
const MARK: &[u8] = b"\0mc";
const STALE: u8 = 1;
const SENT: u8 = 2;
const OWN: u8 = 4;
const CHOSEN: u8 = 8;
impl<'a> Item<'a> {
    pub fn new(flags: u32, data: &'a [u8]) -> Self {
        Item { flags, data: data.into(), ..Item::default() }
    }
    /// What lies in the store: the mark, a byte of bits, the flags and perhaps a number before the value. A value
    /// without any of them stays as it came, so that all other clients see it plain.
    pub fn stored(&self) -> Cow<'_, [u8]> {
        let bit = |on: bool, bit: u8| if on { bit } else { 0 };
        let chosen = self.own.is_some_and(|n| n.1);
        let bits = bit(self.stale, STALE) | bit(self.sent, SENT) | bit(self.own.is_some(), OWN) | bit(chosen, CHOSEN);
        if bits == 0 && self.flags == 0 && !self.data.starts_with(MARK) {
            return Cow::Borrowed(&self.data);
        }
        let number = self.own.map(|n| n.0.to_be_bytes());
        let number = number.as_ref().map_or(&[][..], |n| n);
        [MARK, &[bits], &self.flags.to_be_bytes(), number, &self.data].concat().into()
    }
    pub fn read(stored: &'a [u8]) -> Self {
        Item::marked(stored).unwrap_or(Item::new(0, stored))
    }
    fn marked(stored: &'a [u8]) -> Option<Self> {
        let (bits, rest) = stored.strip_prefix(MARK)?.split_first()?;
        let (flags, mut data) = rest.split_first_chunk()?;
        let is = |bit| bits & bit != 0;
        let mut own = None;
        if is(OWN) {
            let (n, rest) = data.split_first_chunk()?;
            (own, data) = (Some((u64::from_be_bytes(*n), is(CHOSEN))), rest);
        }
        let known = bits & !(STALE | SENT | OWN | CHOSEN) == 0;
        known.then(|| Item {
            flags: u32::from_be_bytes(*flags),
            stale: is(STALE),
            sent: is(SENT),
            own,
            data: data.into(),
        })
    }
    pub fn into_owned(self) -> Item<'static> {
        Item { data: self.data.into_owned().into(), ..self }
    }
    /// The number that `gets` gives. It follows from the value, so nothing has to be kept for it, and it stays right after
    /// a restart. 63 bits, because some clients read it as a signed number.
    pub fn number(&self) -> u64 {
        if let Some((n, _)) = self.own {
            return n;
        }
        let mut head = [1 + self.stale as u8; 9];
        head[1..5].copy_from_slice(&self.flags.to_be_bytes());
        head[5..].copy_from_slice(&(self.data.len() as u32).to_be_bytes());
        let n = crc64(crc64(0, &head), &self.data);
        ((n ^ n >> 63) & i64::MAX as u64).max(1)
    }
    /// Whether `n` was the number of an earlier value. Numbers that no client chose have no order: any other one came
    /// before this one.
    pub fn is_after(&self, n: u64) -> bool {
        match self.own {
            Some((own, true)) => n < own,
            _ => n != self.number(),
        }
    }
}
/// One of our errors, as Memcached would say it.
pub fn error(e: &[u8]) -> Vec<u8> {
    let at = e.iter().position(|b| *b == b' ').unwrap_or(0);
    match &e[..at] {
        b"-NOAUTH" => b"CLIENT_ERROR unauthenticated\r\n".to_vec(),
        b"-WRONGPASS" => b"CLIENT_ERROR authentication failure\r\n".to_vec(),
        b"-OOM" => b"SERVER_ERROR out of memory storing object\r\n".to_vec(),
        b"-MOVED" => b"SERVER_ERROR another server has the data\r\n".to_vec(),
        _ => [b"SERVER_ERROR ", &e[at + 1..]].concat(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn memcached_requests_are_read() {
        let bytes = |w: &[&'static str]| w.iter().map(|w| w.as_bytes()).collect::<Vec<_>>();
        let get = |keys: &[&'static str], cas, end| Parsed::Get { keys: bytes(keys), cas, exptime: None, end };
        let run = |words: &[&'static str], quiet, end| Parsed::Run { words: bytes(words), says: "", quiet, end };
        let meta = |words: &[&'static str], end| Parsed::Meta { words: bytes(words), end };
        let say = |text, end, close| Parsed::Say { text, end, close };
        let mut wrong = vec![];
        for (b, want) in [
            ("ge", Parsed::More(3)),
            ("get a  b\r\nget c\r\n", get(&["a", "b"], false, 10)),
            ("gets a\n", get(&["a"], true, 7)),
            ("get a\tb\r\n", get(&["a\tb"], false, 9)),
            ("set k 1 2 3\r\nabc\r", Parsed::More(18)),
            ("set k 1 2 3\r\nabc\r\nget", run(&["mc.store", "k", "set", "1", "2", "abc"], false, 18)),
            ("add k 1 -2 0 noreply\r\n\r\n", run(&["mc.store", "k", "add", "1", "-2", ""], true, 24)),
            ("set k 1 2 3\r\nabcde", say("CLIENT_ERROR bad data chunk\r\n", 18, false)),
            ("set k x 2 3\r\nabc\r\n", say(BAD, 18, false)),
            ("set k x 2 3 noreply\r\nabc\r\n", say("", 26, false)),
            ("set k 1 2 3 x y\r\nabc\r\n", run(&["mc.store", "k", "set", "1", "2", "abc"], false, 22)),
            ("set k 0 0 x\r\n", say(BAD, 13, true)),
            ("set k 0 0 101\r\n", say("SERVER_ERROR object too large for cache\r\n", 15, true)),
            ("delete k 0 noreply\r\n", run(&["mc.delete", "k"], true, 20)),
            ("delete k 1\r\n", run(&["mc.delete", "k"], false, 12)),
            ("append k 1 2 1\r\na\r\n", run(&["mc.store", "k", "append", "1", "2", "a"], false, 19)),
            ("cas k 1 2 1 77\r\na\r\n", run(&["mc.store", "k", "cas", "1", "2", "a", "77"], false, 19)),
            ("cas k 1 2 1 x noreply\r\na\r\n", say("", 26, false)),
            ("incr k 5 noreply\r\n", run(&["mc.incr", "k", "incr", "5"], true, 18)),
            ("decr k -5\r\n", say("CLIENT_ERROR invalid numeric delta argument\r\n", 11, false)),
            ("mg k v T5\r\n", meta(&["mc.mgw", "k", "v", "T5"], 11)),
            ("mg k\r\n", meta(&["mc.mg", "k"], 6)),
            ("ms k 2 T5\r\nab\r", Parsed::More(15)),
            ("ms k 2 T5\r\nab\r\nmn", meta(&["mc.ms", "k", "ab", "T5"], 15)),
            ("md\r\n", say(BAD, 4, false)),
            ("quit\r\n", say("", 6, true)),
            ("GET / HTTP/1.1\r\n", Parsed::Web),
            ("POST / HTTP/1.1\r\n", Parsed::Web),
            ("\r\n", say(BAD, 2, false)),
        ] {
            let got = parse(b.as_bytes(), 100);
            if got != want {
                wrong.push(format!("{b:?}: {got:?}"));
            }
        }
        assert!(wrong.is_empty(), "{wrong:#?}");
        assert_eq!(parse(&[b'x'; 2047], 100), Parsed::More(2048));
        assert_eq!(parse(&[b'x'; 2048], 100), say("CLIENT_ERROR line too long\r\n", 2048, true));
        assert_eq!(parse(&[b"get ", &[b'x'; 2048][..]].concat(), 100), Parsed::More(2053));
    }
    #[test]
    fn memcached_items_come_back() {
        let plain = |v| Item::new(0, v);
        for (item, len) in [
            (plain(b"abc"), 3),
            (Item::new(7, b"abc"), 11),
            (plain(b"\0mc"), 11),
            (plain(b"\0mc12345678901234567890"), 31),
            (Item::new(u32::MAX, b""), 8),
            (Item { stale: true, sent: true, ..plain(b"x") }, 9),
            (Item { own: Some((u64::MAX, true)), ..plain(b"x") }, 17),
            (Item { own: Some((5, false)), stale: true, ..Item::new(1, b"") }, 16),
        ] {
            let stored = item.stored().into_owned();
            assert_eq!((Item::read(&stored), stored.len()), (item.clone(), len));
        }
        // Another client stored these.
        for v in [&b"\0mcabc"[..], b"\0mc\x10abcdefgh", b"\0mc\x04abcdefgh"] {
            assert_eq!(Item::read(v), plain(v));
        }
    }
    #[test]
    fn memcached_numbers_follow_the_value() {
        let n = |flags, v: &[u8]| Item::new(flags, v).number();
        let all = [n(0, b""), n(0, b"\0"), n(0, b"\0\0"), n(0, b"a"), n(1, b"a"), n(0, b"b"), n(0, b"\0a")];
        for (i, a) in all.iter().enumerate() {
            assert!(*a > 0 && *a <= i64::MAX as u64 && !all[..i].contains(a), "{all:?}");
        }
        let mut item = Item::new(0, b"a");
        // Who asked first changes nothing. An old value has a number of its own.
        item.sent = true;
        assert_eq!(item.number(), all[3]);
        item.stale = true;
        assert_ne!(item.number(), all[3]);
        assert!(item.is_after(all[3]) && !item.is_after(item.number()));
        item.own = Some((10, true));
        assert_eq!((item.number(), item.is_after(9), item.is_after(10), item.is_after(11)), (10, true, false, false));
    }
    #[test]
    fn memcached_meta_flags_are_read() {
        let read = |line: &str| {
            let words: Vec<&[u8]> = line.split(' ').map(str::as_bytes).collect();
            Flags::read(&words).err().map(|e| e.trim_end().trim_start_matches("CLIENT_ERROR ").to_string())
        };
        assert_eq!(read("v t k O12 q T-1 N30 R5 C18446744073709551615"), None);
        for (line, want) in [
            ("v v", "duplicate flag"),
            ("T1 T2", "duplicate flag"),
            ("é", "duplicate flag"),
            ("Q", "invalid flag"),
            ("T", "bad token in command line format"),
            ("C-1", "bad token in command line format"),
            ("Fx", "bad command line format"),
            ("Jx", "invalid numeric initial value"),
            ("D", "invalid numeric delta value"),
            ("O12345678901234567890123456789012", "opaque token too long"),
        ] {
            assert_eq!(read(line).as_deref(), Some(want), "{line}");
        }
    }
    #[test]
    fn memcached_times_and_errors() {
        let at = [0, -1, 5, 2_592_000, 2_592_001, i64::MAX].map(|t| moment(t, 9));
        assert_eq!(at, [0, 9, 5009, 2_592_000_009, 2_592_001_000, i64::MAX as u64]);
        assert_eq!(error(b"-NOAUTH Authentication required.\r\n"), b"CLIENT_ERROR unauthenticated\r\n");
        assert_eq!(error(b"-WRONGPASS no\r\n"), b"CLIENT_ERROR authentication failure\r\n");
        assert_eq!(error(b"-ERR a b\r\n"), b"SERVER_ERROR a b\r\n");
        assert_eq!(error(b"-ERR\r\n"), b"SERVER_ERROR ERR\r\n");
    }
}
