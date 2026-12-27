//! Bad days: servers die, stand still and lose their network while clients go on. Afterwards every answer is compared
//! with what is there.
use crate::tools::{Options, Random};
use std::collections::{HashMap, HashSet};
use std::io::{BufRead, BufReader, Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::process::Command;
use std::sync::Mutex;
use std::sync::atomic::{AtomicBool, Ordering::*};
use std::thread::{scope, sleep};
use std::time::{Duration, Instant};

pub const HELP: &str = "densor-bench faults --servers A,B,C --do SCRIPT [--seconds 60] [--clients 16] [--faults kill,stop,cut]
    [--seed 1] [--wait N] [--pause MICROSECONDS] [--readers N] [--timeout MS] [--name NAME] [--sentinels PORT] [--inside A,B,C]
    [--timeline FILE]


    Clients count in keys that they share, read them, and add their own numbers to lists. Meanwhile one server after the
    other is killed (kill -9), stands still or loses its network: `SCRIPT kill|start|stop|cont|cut|heal NUMBER` does it.
    More faults: `mute` and `deaf` (it is cut in one direction), and `all` (all servers are killed at once).
    Then: which answered changes are gone, which answers were older than others that came before them, and how long nobody
    got an answer. `--wait N`: a change counts as answered when `WAIT N 400` says so. `--readers N`: more clients that only read, and
        go from server to server all the time. They find one that still answers after another one took its place.
    Clients try one server after the other until one takes their changes. With `--sentinels PORT` they ask the Sentinels that listen
    there on each server, all of them and all the time, and move to the leader with the highest epoch at once. `--inside`: the
        addresses that the servers use among themselves, when those differ. `--timeline FILE`: the faults, and for each tenth of a
    second how many numbers were added with an answer and how many of those are gone.";

/// Counters that all clients share.
const SHARED: u64 = 4;
/// Instead of the number of a server.
const ALL: usize = usize::MAX;

#[derive(Debug, PartialEq)]
enum Answer {
    Number(i64),
    Text(Vec<u8>),
    Nothing,
    Several(Vec<Answer>),
    /// The server says that it did nothing.
    Error(String),
}
struct Conn(BufReader<TcpStream>);
impl Conn {
    fn to(a: &SocketAddr, patience: u64) -> Option<Conn> {
        let c = TcpStream::connect_timeout(a, Duration::from_millis(300)).ok()?;
        c.set_nodelay(true).ok()?;
        c.set_read_timeout(Some(Duration::from_millis(patience))).ok()?;
        Some(Conn(BufReader::new(c)))
    }
    fn send(&mut self, words: &[&str]) -> Option<()> {
        let mut b = format!("*{}\r\n", words.len());
        words.iter().for_each(|w| b.push_str(&format!("${}\r\n{w}\r\n", w.len())));
        self.0.get_mut().write_all(b.as_bytes()).ok()
    }
    fn answer(&mut self) -> Option<Answer> {
        let mut l = String::new();
        self.0.read_line(&mut l).ok().filter(|n| *n > 2)?;
        let rest = l[1..].trim_end();
        Some(match l.as_bytes()[0] {
            b':' => Answer::Number(rest.parse().ok()?),
            b'+' => Answer::Text(rest.into()),
            b'-' => Answer::Error(rest.into()),
            b'$' | b'*' if rest == "-1" => Answer::Nothing,
            b'$' => {
                let mut b = vec![0; rest.parse::<usize>().ok()? + 2];
                self.0.read_exact(&mut b).ok()?;
                b.truncate(b.len() - 2);
                Answer::Text(b)
            }
            b'*' => Answer::Several((0..rest.parse::<usize>().ok()?).map(|_| self.answer()).collect::<Option<_>>()?),
            _ => return None,
        })
    }
    /// None: nobody knows what happened.
    fn ask(&mut self, words: &[&str]) -> Option<Answer> {
        self.send(words)?;
        self.answer()
    }
}
/// One look at a shared counter. Times are nanoseconds since the start.
struct Look {
    from: u64,
    to: u64,
    key: u64,
    value: i64,
    adds: bool,
}
#[derive(Default)]
struct Story {
    looks: Vec<Look>,
    /// Numbers that the client added to its list: answered with the time of the answer, refused, and those where nobody
    /// knows.
    yes: Vec<(u64, u64)>,
    no: Vec<u64>,
    open: u64,
    /// When changes were answered.
    times: Vec<u64>,
}
struct Plan {
    servers: Vec<SocketAddr>,
    start: Instant,
    wait: u64,
    pause: Duration,
    /// Milliseconds for an answer: enough for a server that works, and little enough to see how long a fault lasts.
    timeout: u64,
    seed: u64,
    /// The addresses as the servers know them, and the port of the Sentinels when clients ask those.
    inside: Vec<String>,
    sentinels: Option<u16>,
    /// What each Sentinel said last: the epoch and the number of the leader.
    said: Mutex<Vec<(u64, usize)>>,
}
impl Plan {
    fn now(&self) -> u64 {
        self.start.elapsed().as_nanos() as u64
    }
    /// Asks the Sentinel of a server who leads.
    fn hears(&self, c: &mut Conn) -> Option<(u64, usize)> {
        let Answer::Several(a) = c.ask(&["SENTINEL", "GET-MASTER-ADDR-BY-NAME", "mymaster"])? else { return None };
        let Answer::Several(about) = c.ask(&["SENTINEL", "MASTER", "mymaster"])? else { return None };
        let text =
            |a: &Answer| if let Answer::Text(b) = a { String::from_utf8_lossy(b).into_owned() } else { String::new() };
        let address = a.iter().map(text).collect::<Vec<_>>().join(":");
        let epoch = about.chunks(2).find(|x| text(&x[0]) == "config-epoch").and_then(|x| text(x.get(1)?).parse().ok());
        Some((epoch?, self.inside.iter().position(|a| *a == address)?))
    }
    fn sentinel(&self, i: usize) -> Option<Conn> {
        Conn::to(&SocketAddr::new(self.servers[i].ip(), self.sentinels?), 300)
    }
    /// Asks one Sentinel again and again.
    fn listen(&self, i: usize, stop: &AtomicBool) {
        let mut conn = None;
        while !stop.load(Relaxed) {
            match conn.as_mut().and_then(|c| self.hears(c)) {
                Some(x) => self.said.lock().unwrap()[i] = x,
                None => conn = self.sentinel(i),
            }
            sleep(Duration::from_millis(10));
        }
    }
    /// The leader that the newest word names.
    fn named(l: &[(u64, usize)]) -> Option<usize> {
        l.iter().filter(|x| x.1 != ALL).max_by_key(|x| x.0).map(|x| x.1)
    }
    fn client(&self, id: usize, reads: bool, stop: &AtomicBool) -> Story {
        let (mut s, mut r) = (Story::default(), Random::new(self.seed ^ (id as u64 + 1) << 20));
        let (mut at, mut conn, mut n, mut asked) = (id % self.servers.len(), None, 0, 0);
        let other =
            |at: usize, r: &mut Random| (at + 1 + r.below(self.servers.len() as u64 - 1) as usize) % self.servers.len();
        let list = format!("list:{id}");
        while !stop.load(Relaxed) {
            if self.sentinels.is_some()
                && let Some(i) = Plan::named(&self.said.lock().unwrap()).filter(|i| *i != at)
            {
                (conn, at) = (None, i);
            }
            let Some(c) = &mut conn else {
                conn = Conn::to(&self.servers[at], self.timeout);
                if conn.is_none() {
                    at = other(at, &mut r);
                    sleep(Duration::from_millis(5));
                }
                continue;
            };
            let what = if reads { 2 } else { r.below(4) };
            let key = r.below(SHARED);
            let (name, from) = (format!("count:{key}"), self.now());
            let mut a = match what {
                0 | 1 => c.ask(&["INCR", &name]),
                // A read that only the server answers that takes changes, too.
                2 => c.ask(&["GETEX", &name]),
                _ => {
                    n += 1;
                    c.ask(&["RPUSH", &list, &n.to_string()])
                }
            };
            let done = !matches!(a, None | Some(Answer::Error(_)));
            if self.wait > 0 && done && what != 2 {
                let enough = |x: &Answer| matches!(x, Answer::Number(n) if *n >= self.wait as i64);
                let w = c.ask(&["WAIT", &self.wait.to_string(), "400"]);
                a = a.filter(|_| w.as_ref().is_some_and(enough));
            }
            let to = self.now();
            match &a {
                Some(Answer::Error(_)) => {
                    if what == 3 {
                        s.no.push(n);
                    }
                    (conn, at) = (None, other(at, &mut r));
                    sleep(Duration::from_millis(5));
                }
                None => {
                    s.open += (what != 2) as u64;
                    (conn, at) = (None, other(at, &mut r));
                }
                Some(a) => {
                    let value = match a {
                        Answer::Number(n) => *n,
                        Answer::Text(b) => String::from_utf8_lossy(b).parse().unwrap_or(-1),
                        _ => 0,
                    };
                    if what == 3 {
                        s.yes.push((n, to));
                    } else {
                        s.looks.push(Look { from, to, key, value, adds: what < 2 });
                    }
                    if what != 2 {
                        s.times.push(to);
                    }
                }
            }
            asked += 1;
            if reads && asked % 100 == 0 {
                (conn, at) = (None, other(at, &mut r));
            }
            if !self.pause.is_zero() && !reads {
                sleep(self.pause);
            }
        }
        s
    }
    /// The server that takes changes now.
    fn leader(&self) -> Option<usize> {
        let takes = |a: &SocketAddr| {
            let a = Conn::to(a, 300).and_then(|mut c| c.ask(&["GETEX", "count:0"]));
            matches!(a, Some(Answer::Text(_) | Answer::Nothing))
        };
        if self.sentinels.is_none() {
            return self.servers.iter().position(takes);
        }
        let ask = |i| self.sentinel(i).and_then(|mut c| self.hears(&mut c)).unwrap_or((0, ALL));
        let l: Vec<_> = (0..self.servers.len()).map(ask).collect();
        Plan::named(&l).filter(|i| takes(&self.servers[*i]))
    }
    fn wait_for_leader(&self) -> usize {
        let from = Instant::now();
        loop {
            if let Some(i) = self.leader() {
                return i;
            }
            if from.elapsed() > Duration::from_secs(120) {
                eprintln!("No server takes changes.");
                std::process::exit(3);
            }
            sleep(Duration::from_millis(50));
        }
    }
    /// Waits until all servers have the same data, for so many tenths of a second.
    fn agree(&self, clients: usize, most: usize) -> Option<(Vec<Vec<u64>>, Vec<i64>)> {
        for n in 0..most {
            if n % 10 == 0
                && let Some(mut c) = self.leader().and_then(|i| Conn::to(&self.servers[i], 500))
            {
                c.ask(&["INCRBY", "count:0", "0"]);
            }
            let l: Vec<_> = (0..self.servers.len()).map(|i| self.all(i, clients)).collect();
            if l[0].is_some() && l.iter().all(|x| *x == l[0]) && l[0].as_ref().is_some_and(|x| x.0.len() == clients) {
                return l.into_iter().next().flatten();
            }
            sleep(Duration::from_millis(100));
        }
        None
    }
    /// What a server has: the lists of all clients, and the shared counters.
    fn all(&self, i: usize, clients: usize) -> Option<(Vec<Vec<u64>>, Vec<i64>)> {
        let mut c = Conn::to(&self.servers[i], 20_000)?;
        // Replicas of a cluster answer only who says this.
        c.ask(&["READONLY"])?;
        let text = |a: Answer| match a {
            Answer::Text(b) => String::from_utf8_lossy(&b).parse::<u64>().ok(),
            Answer::Nothing => Some(0),
            _ => None,
        };
        let mut lists = vec![];
        for id in 0..clients {
            let Answer::Several(l) = c.ask(&["LRANGE", &format!("list:{id}"), "0", "-1"])? else { return None };
            lists.push(l.into_iter().map(text).collect::<Option<_>>()?);
        }
        let one = |k| c.ask(&["GET", &format!("count:{k}")]).and_then(text).map(|n| n as i64);
        Some((lists, (0..SHARED).map(one).collect::<Option<_>>()?))
    }
}
/// A counter only grows, so whoever asks after an answer has come gets no smaller number. Numbers that two clients got
/// for changes of theirs, and answers that are older than others that came before they were asked for.
fn check(mut l: Vec<Look>, faults: &[Fault]) -> (u64, u64) {
    let (mut twice, mut old, mut told) = (0, 0, 0);
    let mut seen = HashMap::new();
    let ago = |t: u64| {
        let f = faults.iter().rev().find(|f| f.from <= t);
        f.map_or(String::new(), |f| {
            format!(" ({} ms after {} {})", (t - f.from) / 1_000_000, f.kind, f.server.wrapping_add(1))
        })
    };
    for x in l.iter().filter(|x| x.adds) {
        if let Some(before) = seen.insert((x.key, x.value), x.to) {
            twice += 1;
            if twice <= 3 {
                eprintln!(
                    "count:{} was {} twice: answered at {}{} and at {}{}",
                    x.key,
                    x.value,
                    before,
                    ago(before),
                    x.to,
                    ago(x.to)
                );
            }
        }
    }
    for key in 0..SHARED {
        // What was answered, in the order of the answers, and the highest of that so far.
        let mut ends: Vec<(u64, i64, bool)> =
            l.iter().filter(|x| x.key == key).map(|x| (x.to, x.value, x.adds)).collect();
        ends.sort_unstable();
        l.sort_unstable_by_key(|x| x.from);
        let (mut i, mut most) = (0, (0, 0));
        for x in l.iter().filter(|x| x.key == key) {
            while i < ends.len() && ends[i].0 < x.from {
                most = most.max((ends[i].1, ends[i].0));
                i += 1;
            }
            if x.value < most.0 + x.adds as i64 {
                old += 1;
                if told < 3 {
                    told += 1;
                    let what = if x.adds { "a change" } else { "a read" };
                    eprintln!(
                        "count:{key}: {what} gave {} at {}{}, but {} was answered at {}{}",
                        x.value,
                        x.from,
                        ago(x.from),
                        most.0,
                        most.1,
                        ago(most.1)
                    );
                }
            }
        }
    }
    (twice, old)
}
struct Fault {
    kind: String,
    server: usize,
    led: bool,
    from: u64,
    to: u64,
}
pub fn faults(o: &Options) {
    let servers = o.text("--servers").expect("--servers");
    let inside: Vec<_> = o.text("--inside").unwrap_or(servers).split(',').map(String::from).collect();
    let p = Plan {
        servers: servers.split(',').map(|a| a.parse().expect("an address")).collect(),
        said: vec![(0, ALL); inside.len()].into(),
        inside,
        sentinels: o.text("--sentinels").map(|p| p.parse().expect("a port")),
        start: Instant::now(),
        wait: o.get("--wait", 0),
        pause: Duration::from_micros(o.get("--pause", 200)),
        timeout: o.get("--timeout", 500),
        seed: o.get("--seed", 1),
    };
    let readers: usize = o.get("--readers", 0);
    let (clients, seconds, script) = (o.get("--clients", 16), o.get("--seconds", 60), o.text("--do").expect("--do"));
    let kinds: Vec<&str> = o.text("--faults").unwrap_or("kill,stop,cut").split(',').filter(|k| !k.is_empty()).collect();
    let act = |verb: &str, i: usize| {
        let who = if i == ALL { "all".into() } else { (i + 1).to_string() };
        let ok = Command::new(script).args([verb, &who]).status().is_ok_and(|s| s.success());
        assert!(ok, "{script} {verb} {who} failed");
    };
    let (stop, mut r, mut faults) = (AtomicBool::new(false), Random::new(p.seed), vec![]);
    p.wait_for_leader();
    // A day begins with servers that follow each other.
    p.agree(1, 600).expect("three servers with the same data");
    let stories: Vec<Story> = scope(|t| {
        for i in (0..p.servers.len()).filter(|_| p.sentinels.is_some()) {
            let (p, stop) = (&p, &stop);
            t.spawn(move || p.listen(i, stop));
        }
        let all: Vec<_> = (0..clients + readers)
            .map(|id| {
                t.spawn({
                    let (p, stop) = (&p, &stop);
                    move || p.client(id, id >= clients, stop)
                })
            })
            .collect();
        let end = Duration::from_secs(seconds);
        loop {
            sleep(Duration::from_millis(1500 + r.below(2500)));
            if p.start.elapsed() >= end {
                break;
            }
            let leader = p.leader();
            let i = leader.filter(|_| r.part() < 0.7).unwrap_or(r.below(p.servers.len() as u64) as usize);
            let kind = kinds[r.below(kinds.len() as u64) as usize];
            let from = p.now();
            let (verb, i) = if kind == "all" { ("kill", ALL) } else { (kind, i) };
            act(verb, i);
            sleep(Duration::from_millis(300 + r.below(5000)));
            act(
                match verb {
                    "kill" => "start",
                    "stop" => "cont",
                    _ => "heal",
                },
                i,
            );
            faults.push(Fault { kind: kind.into(), server: i, led: leader == Some(i) || i == ALL, from, to: p.now() });
        }
        // The last one gets time to heal too.
        p.wait_for_leader();
        sleep(Duration::from_secs(1));
        stop.store(true, SeqCst);
        all.into_iter().map(|c| c.join().unwrap()).collect()
    });

    let leader = p.wait_for_leader();
    let (lists, counts) = p.all(leader, clients).expect("the data of the server that leads");
    let (mut lost, mut again, mut lies) = (0, 0, 0);
    // For each tenth of a second: numbers that were answered, and those of them that are gone.
    let mut tenths: Vec<(u64, u64)> = vec![];
    for (id, s) in stories.iter().enumerate().take(clients) {
        let there: HashSet<u64> = lists[id].iter().copied().collect();
        again += lists[id].len() - there.len();
        for (n, at) in &s.yes {
            let t = (at / 100_000_000) as usize;
            tenths.resize(tenths.len().max(t + 1), (0, 0));
            tenths[t].0 += 1;
            tenths[t].1 += !there.contains(n) as u64;
        }
        let gone: Vec<_> = s.yes.iter().map(|x| x.0).filter(|n| !there.contains(n)).collect();
        if !gone.is_empty() {
            eprintln!("client {id}: {} answered numbers are gone, the first is {}", gone.len(), gone[0]);
        }
        lost += gone.len();
        lies += s.no.iter().filter(|n| there.contains(n)).count();
    }
    let same = p.agree(clients, 300).is_some_and(|x| x == (lists, counts.clone()));
    let mut times: Vec<u64> = stories.iter().flat_map(|s| s.times.iter().copied()).collect();
    times.sort_unstable();
    // The longest time without an answer that began or went on during the fault.
    let gap = |f: &Fault| {
        let a = times.partition_point(|t| *t < f.from).saturating_sub(1);
        times[a..].windows(2).take_while(|w| w[0] <= f.to).map(|w| (w[1] - w[0]) / 1_000_000).max().unwrap_or(0)
    };
    let mut gaps: Vec<u64> = faults.iter().filter(|f| f.led).map(gap).collect();
    gaps.sort_unstable();
    let (answered, open) = (times.len(), stories.iter().map(|s| s.open).sum::<u64>());
    let looks: Vec<Look> = stories.into_iter().flat_map(|s| s.looks).collect();
    let reads = looks.iter().filter(|x| !x.adds).count();
    let high = (0..SHARED).map(|k| looks.iter().filter(|x| x.key == k).map(|x| x.value).max().unwrap_or(0));
    let low: i64 = high.zip(&counts).map(|(h, c)| (h - c).max(0)).sum();
    let (twice, old) = check(looks, &faults);
    for f in &faults {
        let led = if f.led { ", the leader" } else { "" };
        eprintln!(
            "{:>7} ms: {} {}{led} for {} ms, longest wait {} ms",
            f.from / 1_000_000,
            f.kind,
            f.server.wrapping_add(1),
            (f.to - f.from) / 1_000_000,
            gap(f)
        );
    }
    if let Some(file) = o.text("--timeline") {
        let mut t = String::from("what\tfrom_ms\tto_ms\tanswered\tgone\n");
        for f in &faults {
            let who = if f.led { "leader" } else { "follower" };
            t += &format!("{} {who}\t{}\t{}\t\t\n", f.kind, f.from / 1_000_000, f.to / 1_000_000);
        }
        for (i, (a, g)) in tenths.iter().enumerate() {
            t += &format!("answers\t{}\t{}\t{a}\t{g}\n", i * 100, i * 100 + 100);
        }
        std::fs::write(file, t).expect("the file for the timeline");
    }
    let name = o.text("--name").unwrap_or("-");
    println!(
        "server\tfaults\tof_leader\tanswered\tunknown\treads\tlost\ttwice\told_answers\tcounter_lost\trefused_but_there\tsame_everywhere\tmedian_gap_ms\tlongest_gap_ms"
    );
    println!(
        "{name}\t{}\t{}\t{answered}\t{open}\t{reads}\t{lost}\t{}\t{old}\t{low}\t{lies}\t{}\t{}\t{}",
        faults.len(),
        gaps.len(),
        twice + again as u64,
        if same { "yes" } else { "no" },
        gaps.get(gaps.len() / 2).copied().unwrap_or(0),
        gaps.last().copied().unwrap_or(0)
    );
    let bad = lost + again > 0 || twice + old > 0 || low > 0 || !same;
    std::process::exit(bad as i32);
}
