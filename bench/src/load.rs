//! As many requests as the server takes, or a steady number of them each second.
use crate::tools::*;
use std::io::{Read, Write};
use std::net::TcpStream;
use std::os::fd::AsRawFd;
use std::sync::atomic::{AtomicBool, Ordering::Relaxed};
use std::thread::{scope, sleep};
use std::time::{Duration, Instant};

pub const HELP: &str = "\
densor-bench load --port PORT
  --threads 8      threads that send
  --conns 16       connections of each thread
  --pipe 1         requests that go out at once on a connection
  --secs 5         how long
  --keys 1000000   user:00000000000 and so on
  --size 100       bytes of a value, which cannot be made smaller. 50-150: another length each time
  --lines FILE     values are the lines of this file, for each key always the same one
  --any-line       another line for each write
  --write 10       writes in 100 requests
  --zipf 0.99      some keys are asked for far more often than others
  --one-key        all requests ask for the same key
  --rate N         requests a second. The time of each one counts from when it was due, so a pause is not hidden
  --warm 0.5       seconds before the measurement begins
  --wait N         after the writes that went out at once, WAIT asks that N other servers confirm them. The time of a request
                   then ends with this answer. It is an error when fewer confirm within a second
  --late MS        also prints when requests took longer than this, and on which connections (their local ports)
  --memcached      speaks the text protocol of memcached
densor-bench fill  writes every key once: --port --threads --keys --size --lines --memcached

prints: requests a second, milliseconds (median, 99%, 99.9%, longest), misses, errors. The longest time also counts for
requests without a reply at the end. SIGINT ends a load early.";

struct Plan {
    port: u16,
    words: Words,
    threads: usize,
    conns: usize,
    pipe: usize,
    keys: u64,
    size: (u64, u64),
    write: f64,
    one: bool,
    zipf: Option<Zipf>,
    rate: f64,
    /// Requests that take longer are noted one by one.
    late: Duration,
    /// So many servers have to confirm each write.
    wait: i64,
    lines: Vec<Vec<u8>>,
    any: bool,
}
impl Plan {
    fn new(o: &Options) -> Plan {
        let keys = o.get("--keys", 1_000_000);
        let lines = o.text("--lines").map_or(vec![], |f| {
            let b = std::fs::read(f).unwrap_or_else(|e| panic!("{f}: {e}"));
            b.split(|&c| c == b'\n').filter(|l| !l.is_empty()).map(<[u8]>::to_vec).collect()
        });
        let size = o.text("--size").unwrap_or("100");
        let (from, to) = size.split_once('-').unwrap_or((size, size));
        let number = |t: &str| t.parse().unwrap_or_else(|_| panic!("--size {size}: not a number"));
        Plan {
            port: o.get("--port", 6379),
            words: if o.has("--memcached") { Words::Memcached } else { Words::Redis },
            threads: o.get("--threads", 8),
            conns: o.get("--conns", 16),
            pipe: o.get("--pipe", 1),
            keys,
            size: (number(from), number(to)),
            write: o.get("--write", 10.0) / 100.0,
            one: o.has("--one-key"),
            zipf: o.text("--zipf").map(|_| Zipf::new(keys, o.get("--zipf", 0.99))),
            rate: o.get("--rate", 0.0),
            late: o.text("--late").map_or(Duration::MAX, |_| Duration::from_secs_f64(o.get("--late", 0.0) / 1000.0)),
            wait: o.get("--wait", 0),
            lines,
            any: o.has("--any-line"),
        }
    }
    fn key(n: u64) -> [u8; 16] {
        let mut k = *b"user:00000000000";
        let mut n = n;
        for c in k.iter_mut().rev() {
            if n == 0 {
                break;
            }
            *c = b'0' + (n % 10) as u8;
            n /= 10;
        }
        k
    }
    fn value<'a>(&'a self, key: u64, r: &mut Random, room: &'a mut Vec<u8>) -> &'a [u8] {
        match self.lines.len() {
            0 => {
                let more = if self.size.0 < self.size.1 { r.below(self.size.1 - self.size.0 + 1) } else { 0 };
                noise(r, (self.size.0 + more) as usize, room)
            }
            n if self.any => &self.lines[r.below(n as u64) as usize],
            n => &self.lines[key as usize % n],
        }
    }
    /// Writes the next requests of a connection. Says if a WAIT stands behind them.
    fn requests(&self, b: &mut Vec<u8>, r: &mut Random, room: &mut Vec<u8>) -> bool {
        b.clear();
        let mut writes = false;
        for _ in 0..self.pipe {
            let n = match &self.zipf {
                _ if self.one => 0,
                Some(z) => z.pick(r),
                None => r.below(self.keys),
            };
            if r.part() < self.write {
                self.words.set(b, &Plan::key(n), self.value(n, r, room));
                writes = true;
            } else {
                self.words.get(b, &Plan::key(n));
            }
        }
        let waits = writes && self.wait > 0;
        if waits {
            let n = self.wait.to_string();
            b.extend_from_slice(format!("*3\r\n$4\r\nWAIT\r\n${}\r\n{n}\r\n$4\r\n1000\r\n", n.len()).as_bytes());
        }
        waits
    }
}
struct Counts {
    times: Histogram,
    done: u64,
    misses: u64,
    errors: u64,
    late: Vec<Late>,
}
/// A request that took too long.
struct Late {
    /// When its reply came, from the beginning of the load.
    at: Duration,
    took: Duration,
    port: u16,
}
struct Conn {
    s: TcpStream,
    replies: Replies,
    b: Vec<u8>,
    /// Requests without a reply so far, and if the last one is a WAIT.
    open: usize,
    waits: bool,
    /// When they were sent, or should have been.
    since: Instant,
}

pub fn connect(port: u16) -> TcpStream {
    let s = TcpStream::connect(("127.0.0.1", port)).unwrap_or_else(|e| panic!("port {port}: {e}"));
    s.set_nodelay(true).unwrap();
    s
}

static ENOUGH: AtomicBool = AtomicBool::new(false);
extern "C" fn enough(_: i32) {
    ENOUGH.store(true, Relaxed);
}

pub fn load(o: &Options) {
    let p = Plan::new(o);
    // SAFETY: the function only writes a flag.
    unsafe { libc::signal(libc::SIGINT, enough as extern "C" fn(i32) as libc::sighandler_t) };
    let (secs, warm) = (Duration::from_secs_f64(o.get("--secs", 5.0)), Duration::from_secs_f64(o.get("--warm", 0.5)));
    let (counts, stop) = (AtomicBool::new(false), AtomicBool::new(false));
    let (all, took) = scope(|t| {
        let threads: Vec<_> = (0..p.threads)
            .map(|i| {
                let (p, counts, stop) = (&p, &counts, &stop);
                t.spawn(move || one_thread(p, i, counts, stop))
            })
            .collect();
        sleep(warm);
        counts.store(true, Relaxed);
        let since = Instant::now();
        while !ENOUGH.load(Relaxed) && since.elapsed() < secs {
            sleep(Duration::from_millis(10).min(secs - since.elapsed().min(secs)));
        }
        stop.store(true, Relaxed);
        let took = since.elapsed();
        (threads.into_iter().map(|t| t.join().expect("a thread that sends")).collect::<Vec<_>>(), took)
    });
    let mut sum = Counts { times: Histogram::new(), done: 0, misses: 0, errors: 0, late: vec![] };
    for c in &all {
        sum.times.join(&c.times);
        (sum.done, sum.misses, sum.errors) = (sum.done + c.done, sum.misses + c.misses, sum.errors + c.errors);
    }
    print_late(all.into_iter().flat_map(|c| c.late).collect(), warm);
    print(&sum, took);
}
/// One line for each twentieth of a second that had late requests.
fn print_late(all: Vec<Late>, warm: Duration) {
    let mut parts = std::collections::BTreeMap::<u128, Vec<Late>>::new();
    all.into_iter().for_each(|l| parts.entry(l.at.as_millis() / 50).or_default().push(l));
    for (part, l) in parts {
        let mut ports: Vec<_> = l.iter().map(|l| l.port).collect();
        ports.sort_unstable();
        ports.dedup();
        println!(
            "late at {:.2} s: requests={} longest={:.1} connections={} ports={}",
            part as f64 / 20.0 - warm.as_secs_f64(),
            l.len(),
            l.iter().map(|l| l.took).max().unwrap_or_default().as_secs_f64() * 1000.0,
            ports.len(),
            ports.iter().take(64).map(u16::to_string).collect::<Vec<_>>().join(",")
        );
    }
}
fn print(c: &Counts, took: Duration) {
    let t = &c.times;
    println!(
        "ops={:.0} p50={:.3} p99={:.3} p99.9={:.3} max={:.3} misses={} errors={}",
        c.done as f64 / took.as_secs_f64(),
        t.at(0.5),
        t.at(0.99),
        t.at(0.999),
        t.most as f64 / 1e6,
        c.misses,
        c.errors
    );
}
fn one_thread(p: &Plan, id: usize, counts: &AtomicBool, stop: &AtomicBool) -> Counts {
    let mut r = Random::new(id as u64 + 1);
    let mut c = Counts { times: Histogram::new(), done: 0, misses: 0, errors: 0, late: vec![] };
    // SAFETY: plain system calls. The structures live as long as they are used.
    let poll = unsafe { libc::epoll_create1(0) };
    let now = Instant::now();
    // At a steady rate the connections take turns, and each has this much time for its requests.
    let gap = Duration::from_secs_f64(match p.rate {
        0.0 => 0.0,
        rate => (p.threads * p.conns * p.pipe) as f64 / rate,
    });
    let mut conns: Vec<Conn> = (0..p.conns)
        .map(|i| {
            let s = connect(p.port);
            s.set_nonblocking(true).unwrap();
            let mut e = libc::epoll_event { events: libc::EPOLLIN as u32, u64: i as u64 };
            unsafe { libc::epoll_ctl(poll, libc::EPOLL_CTL_ADD, s.as_raw_fd(), &mut e) };
            let turn = (i * p.threads + id) as f64 / (p.conns * p.threads) as f64;
            Conn { s, replies: Replies::default(), b: vec![], open: 0, waits: false, since: now + gap.mul_f64(turn) }
        })
        .collect();
    let mut room = vec![];
    let mut send = |c: &mut Conn, r: &mut Random| {
        c.waits = p.requests(&mut c.b, r, &mut room);
        c.open = p.pipe + usize::from(c.waits);
        let mut b = &c.b[..];
        while !b.is_empty() {
            match c.s.write(b) {
                Ok(n) => b = &b[n..],
                // The server takes nothing before its replies are read: this cannot last, they fit into its buffers.
                Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => std::thread::yield_now(),
                Err(e) => panic!("the server takes no more: {e}"),
            }
        }
    };
    if p.rate == 0.0 {
        for c in &mut conns {
            c.since = Instant::now();
            send(c, &mut r);
        }
    }
    let mut buf = vec![0; 1 << 18];
    let mut events = vec![libc::epoll_event { events: 0, u64: 0 }; p.conns];
    while !stop.load(Relaxed) {
        if p.rate > 0.0 {
            let now = Instant::now();
            conns.iter_mut().filter(|c| c.open == 0 && c.since <= now).for_each(|c| send(c, &mut r));
        }
        let wait = if p.rate > 0.0 { 0 } else { 100 };
        let n = unsafe { libc::epoll_wait(poll, events.as_mut_ptr(), p.conns as i32, wait) };
        for e in &events[..n.max(0) as usize] {
            let conn = &mut conns[e.u64 as usize];
            let n = match conn.s.read(&mut buf) {
                Ok(0) => panic!("the server closed a connection"),
                Ok(n) => n,
                Err(_) => continue,
            };
            let on = counts.load(Relaxed);
            let (open, waits, c) = (&mut conn.open, conn.waits, &mut c);
            conn.replies.read(&buf[..n], |x| {
                *open = open.checked_sub(1).expect("not more replies than requests");
                if waits && *open == 0 {
                    let enough = matches!(x, Reply::Number(n) if n >= p.wait);
                    c.errors += u64::from(on && !enough);
                } else if on {
                    c.done += 1;
                    c.misses += u64::from(x == Reply::None);
                    c.errors += u64::from(x == Reply::Error);
                }
            });
            if conn.open == 0 {
                let done = Instant::now();
                let took = done - conn.since;
                if on {
                    c.times.add(took.as_nanos() as u64);
                }
                if took > p.late {
                    c.late.push(Late { at: done - now, took, port: conn.s.local_addr().map_or(0, |a| a.port()) });
                }
                if p.rate > 0.0 {
                    conn.since += gap;
                } else {
                    conn.since = done;
                    send(conn, &mut r);
                }
            }
        }
    }
    let now = Instant::now();
    for open in conns.iter().filter(|c| c.open > 0 && counts.load(Relaxed)) {
        c.times.most = c.times.most.max((now - open.since).as_nanos() as u64);
    }
    c
}

/// Writes every key once, in batches of 64.
pub fn fill(o: &Options) {
    let p = Plan::new(o);
    let since = Instant::now();
    scope(|t| {
        for i in 0..p.threads as u64 {
            let p = &p;
            t.spawn(move || {
                let (mut s, mut replies, mut r) = (connect(p.port), Replies::default(), Random::new(i + 1));
                let (mut b, mut buf, mut room) = (vec![], vec![0; 1 << 16], vec![]);
                let all: Vec<u64> = (p.keys * i / p.threads as u64..p.keys * (i + 1) / p.threads as u64).collect();
                for part in all.chunks(64) {
                    b.clear();
                    part.iter().for_each(|&n| p.words.set(&mut b, &Plan::key(n), p.value(n, &mut r, &mut room)));
                    s.write_all(&b).unwrap();
                    let mut open = part.len();
                    while open > 0 {
                        let n = s.read(&mut buf).unwrap();
                        assert!(n > 0, "the server closed a connection");
                        replies.read(&buf[..n], |x| {
                            assert_eq!(x, Reply::Ok, "a key was not written");
                            open -= 1;
                        });
                    }
                }
            });
        }
    });
    println!("keys={} secs={:.2}", p.keys, since.elapsed().as_secs_f64());
}
