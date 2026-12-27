//! Small parts that every measurement needs: arguments, random numbers, a histogram, requests and replies.
use std::str::FromStr;

/// The words of the command line: `--name value`, or `--name` alone.
pub struct Options(Vec<String>);
impl Options {
    pub fn new(words: Vec<String>) -> Options {
        Options(words)
    }
    pub fn has(&self, name: &str) -> bool {
        self.0.iter().any(|w| w == name)
    }
    pub fn text(&self, name: &str) -> Option<&str> {
        let i = self.0.iter().position(|w| w == name)?;
        self.0.get(i + 1).map(|w| &w[..])
    }
    pub fn get<T: FromStr>(&self, name: &str, or: T) -> T {
        match self.text(name) {
            None => or,
            Some(w) => w.parse().unwrap_or_else(|_| panic!("{name} {w}: this is not what it takes")),
        }
    }
}

/// Random numbers, fast and good enough to choose keys.
pub struct Random(u64);
impl Random {
    pub fn new(seed: u64) -> Random {
        Random(seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1)
    }
    pub fn next(&mut self) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0.wrapping_mul(0x2545_F491_4F6C_DD1D)
    }
    pub fn below(&mut self, n: u64) -> u64 {
        ((u128::from(self.next()) * u128::from(n)) >> 64) as u64
    }
    /// From 0 to 1.
    pub fn part(&mut self) -> f64 {
        (self.next() >> 11) as f64 / (1u64 << 53) as f64
    }
}

/// Some keys are asked for far more often than others: number `i` with a weight of `1 / i^theta`. The method of Gray
/// and others (SIGMOD 1994), as in YCSB.
#[derive(Clone, Copy)]
pub struct Zipf {
    n: f64,
    theta: f64,
    alpha: f64,
    zeta: f64,
    eta: f64,
}
impl Zipf {
    pub fn new(n: u64, theta: f64) -> Zipf {
        let sum = |n: u64| (1..=n).map(|i| (i as f64).powf(-theta)).sum::<f64>();
        let zeta = sum(n);
        let eta = (1.0 - (2.0 / n as f64).powf(1.0 - theta)) / (1.0 - sum(2) / zeta);
        Zipf { n: n as f64, theta, alpha: 1.0 / (1.0 - theta), zeta, eta }
    }
    pub fn pick(&self, r: &mut Random) -> u64 {
        let u = r.part();
        let x = u * self.zeta;
        let rank = match () {
            _ if x < 1.0 => 0.0,
            _ if x < 1.0 + 0.5f64.powf(self.theta) => 1.0,
            _ => self.n * (self.eta * u - self.eta + 1.0).powf(self.alpha),
        };
        // The popular ones lie anywhere among the keys.
        (rank as u64).wrapping_mul(0x9E37_79B9_7F4A_7C15) % self.n as u64
    }
}

/// Counts times in steps of 3%, from nanoseconds to minutes.
#[derive(Clone)]
pub struct Histogram {
    counts: Vec<u64>,
    pub most: u64,
}
impl Histogram {
    pub fn new() -> Histogram {
        Histogram { counts: vec![0; 64 * 32], most: 0 }
    }
    pub fn add(&mut self, ns: u64) {
        let ns = ns.max(1);
        let e = 63 - ns.leading_zeros() as usize;
        let i = if e < 5 { ns as usize } else { (e - 4) * 32 + (ns >> (e - 5)) as usize % 32 };
        self.counts[i] += 1;
        self.most = self.most.max(ns);
    }
    pub fn join(&mut self, other: &Histogram) {
        self.counts.iter_mut().zip(&other.counts).for_each(|(a, b)| *a += b);
        self.most = self.most.max(other.most);
    }
    /// The time in milliseconds that `share` of all were not slower than.
    pub fn at(&self, share: f64) -> f64 {
        let goal = (self.counts.iter().sum::<u64>() as f64 * share).ceil() as u64;
        let mut sum = 0;
        for (i, n) in self.counts.iter().enumerate() {
            sum += n;
            if sum >= goal.max(1) {
                let ns = if i < 32 { i as f64 } else { (32.5 + (i % 32) as f64) * 2f64.powi(i as i32 / 32 - 1) };
                return ns.min(self.most as f64) / 1e6;
            }
        }
        0.0
    }
}

/// How requests look to the server.
#[derive(Clone, Copy, PartialEq)]
pub enum Words {
    Redis,
    Memcached,
}
impl Words {
    pub fn get(self, b: &mut Vec<u8>, key: &[u8]) {
        match self {
            Words::Redis => {
                b.extend_from_slice(b"*2\r\n$3\r\nGET\r\n$");
                number(b, key.len());
                b.extend_from_slice(b"\r\n");
            }
            Words::Memcached => b.extend_from_slice(b"get "),
        }
        b.extend_from_slice(key);
        b.extend_from_slice(b"\r\n");
    }
    pub fn set(self, b: &mut Vec<u8>, key: &[u8], value: &[u8]) {
        match self {
            Words::Redis => {
                b.extend_from_slice(b"*3\r\n$3\r\nSET\r\n$");
                number(b, key.len());
                b.extend_from_slice(b"\r\n");
                b.extend_from_slice(key);
                b.extend_from_slice(b"\r\n$");
            }
            Words::Memcached => {
                b.extend_from_slice(b"set ");
                b.extend_from_slice(key);
                b.extend_from_slice(b" 0 0 ");
            }
        }
        number(b, value.len());
        b.extend_from_slice(b"\r\n");
        b.extend_from_slice(value);
        b.extend_from_slice(b"\r\n");
    }
}
fn number(b: &mut Vec<u8>, n: usize) {
    let (mut digits, mut at, mut n) = ([0; 20], 20, n);
    loop {
        at -= 1;
        digits[at] = b'0' + (n % 10) as u8;
        n /= 10;
        if n == 0 {
            break;
        }
    }
    b.extend_from_slice(&digits[at..]);
}

/// What a reply says.
#[derive(Clone, Copy, PartialEq, Debug)]
pub enum Reply {
    Value,
    /// There is no such key.
    None,
    Ok,
    Number(i64),
    Error,
}
/// Finds the ends of replies in what comes in, piece by piece.
#[derive(Default)]
pub struct Replies {
    /// Bytes of a value that are still to come.
    skip: usize,
    /// The start of a line that did not come whole.
    line: Vec<u8>,
    /// A value of memcached is followed by one more line.
    found: bool,
}
impl Replies {
    pub fn read(&mut self, mut b: &[u8], mut each: impl FnMut(Reply)) {
        loop {
            if self.skip > 0 {
                let n = self.skip.min(b.len());
                self.skip -= n;
                b = &b[n..];
                if self.skip > 0 {
                    return;
                }
                if !self.found {
                    each(Reply::Value);
                }
            }
            let Some(end) = b.iter().position(|&c| c == b'\n') else {
                self.line.extend_from_slice(b);
                return;
            };
            self.line.extend_from_slice(&b[..end]);
            b = &b[end + 1..];
            let number = |b: &[u8]| std::str::from_utf8(b).ok().and_then(|t| t.trim().parse::<i64>().ok());
            match self.line.first() {
                Some(b'$') => match number(&self.line[1..]) {
                    Some(n) if n >= 0 => self.skip = n as usize + 2,
                    _ => each(Reply::None),
                },
                Some(b'V') => {
                    let n = self.line.rsplit(|&c| c == b' ').next().and_then(number);
                    self.skip = n.expect("a length at the end of the line") as usize + 2;
                    self.found = true;
                }
                Some(b'E') if self.line.starts_with(b"END") => {
                    each(if std::mem::take(&mut self.found) { Reply::Value } else { Reply::None });
                }
                Some(b'_') => each(Reply::None),
                Some(b':') => each(Reply::Number(number(&self.line[1..]).unwrap_or(0))),
                Some(b'+' | b'S') => each(Reply::Ok),
                _ => each(Reply::Error),
            }
            self.line.clear();
        }
    }
}

/// Fills `room` with bytes that nobody can make smaller, also not with what other values look like.
pub fn noise<'a>(r: &mut Random, size: usize, room: &'a mut Vec<u8>) -> &'a [u8] {
    room.resize(size, 0);
    let mut parts = room.chunks_exact_mut(8);
    parts.by_ref().for_each(|b| b.copy_from_slice(&r.next().to_le_bytes()));
    parts.into_remainder().iter_mut().for_each(|b| *b = r.next() as u8);
    room
}

#[test]
fn replies_in_pieces() {
    let all =
        b"$5\r\nhe\nlo\r\n+OK\r\n$-1\r\n-ERR no\r\nVALUE k 0 3\r\nabc\r\nEND\r\nEND\r\nSTORED\r\n$0\r\n\r\n:7\r\n";
    use Reply::*;
    let want = [Value, Ok, None, Error, Value, None, Ok, Value, Number(7)];
    for size in 1..all.len() {
        let (mut r, mut got) = (Replies::default(), vec![]);
        all.chunks(size).for_each(|b| r.read(b, |x| got.push(x)));
        assert_eq!(got, want, "in pieces of {size}");
    }
}
#[test]
fn times_come_back() {
    for ns in [1u64, 31, 32, 1000, 123_456, 9_999_999, 60_000_000_000] {
        let mut h = Histogram::new();
        h.add(ns);
        h.add(ns * 100);
        let ms = h.at(0.5);
        assert!((ms * 1e6 / ns as f64 - 1.0).abs() < 0.04, "{ns} came back as {ms} ms");
        assert_eq!(h.at(1.0), h.at(0.999));
    }
}
