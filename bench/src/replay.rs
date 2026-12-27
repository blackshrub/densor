//! What a server that is full keeps. The requests of a real cache, one after the other: each key is read, and written
//! when it is not there.
use crate::load::connect;
use crate::tools::*;
use std::collections::HashSet;
use std::io::{Read, Write};
use std::net::TcpStream;
use std::sync::mpsc::{channel, sync_channel};
use std::thread::{scope, sleep};
use std::time::{Duration, Instant};

pub const HELP: &str = "\
zstd -dc TRACE | densor-bench replay --port PORT
  a trace in the form `oracleGeneral` of github.com/cacheMon/cache_dataset: 24 bytes a request
  --conns 8        connections, each with keys of its own
  --pipe 32        reads that go out at once on a connection
  --window 4096    requests that may be out of order with each other
  --max N          stops after so many requests
  --rate N         requests a second at most
  --lines FILE     values are made of the lines of this file, else of bytes that cannot be made smaller
  --memcached      speaks the text protocol of memcached

prints: requests, share of misses of all and of the second half, errors, seconds, requests a second";

struct Conn {
    s: TcpStream,
    replies: Replies,
    words: Words,
    b: Vec<u8>,
    buf: Vec<u8>,
    /// Where a value is put together.
    room: Vec<u8>,
}
impl Conn {
    fn exchange(&mut self, n: usize) -> Vec<Reply> {
        self.s.write_all(&self.b).expect("the server takes requests");
        self.b.clear();
        let mut got = Vec::with_capacity(n);
        while got.len() < n {
            let n = self.s.read(&mut self.buf).unwrap();
            assert!(n > 0, "the server closed a connection");
            self.replies.read(&self.buf[..n], |x| got.push(x));
        }
        got
    }
    /// How many of the keys were not there, and how many writes were refused.
    fn serve(&mut self, all: &[(u64, u32)], pipe: usize, text: &[u8]) -> (u64, u64) {
        let (mut misses, mut errors) = (0, 0);
        for part in all.chunks(pipe) {
            for (id, _) in part {
                self.words.get(&mut self.b, format!("{id:016x}").as_bytes());
            }
            let there = self.exchange(part.len());
            let mut new = HashSet::new();
            for ((id, size), r) in part.iter().zip(there) {
                errors += u64::from(r == Reply::Error);
                // Asked for twice in a batch: the second time it would be there.
                if r != Reply::Value && new.insert(*id) {
                    let (n, mut r) = ((*size as usize).saturating_sub(16).max(1), Random::new(*id));
                    let value = match text.len() {
                        0 => noise(&mut r, n, &mut self.room),
                        all => {
                            let n = n.min(all / 2);
                            let at = r.below((all - n) as u64) as usize;
                            &text[at..at + n]
                        }
                    };
                    self.words.set(&mut self.b, format!("{id:016x}").as_bytes(), value);
                }
            }
            misses += new.len() as u64;
            errors += self.exchange(new.len()).iter().filter(|r| **r != Reply::Ok).count() as u64;
        }
        (misses, errors)
    }
}
pub fn replay(o: &Options) {
    let port = o.get("--port", 6379);
    let words = if o.has("--memcached") { Words::Memcached } else { Words::Redis };
    let (conns, pipe, window) = (o.get("--conns", 8), o.get("--pipe", 32), o.get("--window", 4096));
    let (max, rate) = (o.get("--max", u64::MAX), o.get("--rate", 0.0));
    let text = match o.text("--lines") {
        Some(f) => std::fs::read(f).unwrap_or_else(|e| panic!("{f}: {e}")),
        None => vec![],
    };
    let mut input = std::io::BufReader::with_capacity(1 << 20, std::io::stdin().lock());
    let (mut done, mut errors) = (0, 0);
    // Requests and misses at the end of each window.
    let mut points = vec![(0u64, 0u64)];
    let since = Instant::now();
    scope(|t| {
        let (back, answers) = channel();
        let lanes: Vec<_> = (0..conns)
            .map(|_| {
                let (lane, work) = sync_channel::<Vec<(u64, u32)>>(1);
                let (back, text) = (back.clone(), &text);
                t.spawn(move || {
                    let s = connect(port);
                    let mut c =
                        Conn { s, replies: Replies::default(), words, b: vec![], buf: vec![0; 1 << 18], room: vec![] };
                    for all in work {
                        back.send(c.serve(&all, pipe, text)).unwrap();
                    }
                });
                lane
            })
            .collect();
        loop {
            let mut parts = vec![vec![]; conns];
            let mut n = 0;
            let mut b = [0; 24];
            while n < window.min(max - done) && input.read_exact(&mut b).is_ok() {
                let id = u64::from_le_bytes(b[4..12].try_into().unwrap());
                let size = u32::from_le_bytes(b[12..16].try_into().unwrap());
                parts[(id.wrapping_mul(0x9E37_79B9_7F4A_7C15) >> 40) as usize % conns].push((id, size));
                n += 1;
            }
            if n == 0 {
                break;
            }
            lanes.iter().zip(parts).for_each(|(l, p)| l.send(p).expect("the thread is there"));
            let mut misses = points.last().unwrap().1;
            for _ in 0..conns {
                let (m, e) = answers.recv().unwrap();
                (misses, errors) = (misses + m, errors + e);
            }
            done += n;
            points.push((done, misses));
            if rate > 0.0 {
                sleep(Duration::from_secs_f64(done as f64 / rate).saturating_sub(since.elapsed()));
            }
        }
    });
    let (end, half) = (points[points.len() - 1], points[points.len() / 2]);
    let share = |a: (u64, u64), b: (u64, u64)| (b.1 - a.1) as f64 / (b.0 - a.0).max(1) as f64;
    let secs = since.elapsed().as_secs_f64();
    println!(
        "requests={done} misses={:.5} second_half={:.5} errors={errors} secs={secs:.1} ops={:.0}",
        share((0, 0), end),
        share(half, end),
        done as f64 / secs
    );
}
