//! Bad days for a group: servers that die with their memory, stand still or lose their disk, clocks that run at different
//! speeds, and a network that cuts, delays and mixes up. The rules of the crate have to hold in every one of them:
//! nothing that was confirmed is ever missing from a leader, and nobody answers from old data.
//!
//! `SEED=7` plays one day again and tells what happens. `DAYS=100000` plays more of them.
use densor_group::*;
use std::cell::RefCell;
use std::collections::{BTreeMap, HashSet};
use std::rc::Rc;

type Key = u8;
/// Every entry has the length 1, so places are positions in the log.
#[derive(Clone, Debug, PartialEq)]
enum Entry {
    Term(u64),
    /// A new value, whatever was there.
    Put(Key, u64),
    /// A value made from the old one.
    Add(Key, u64),
    Copy(Key, Key),
    /// The leader puts the whole value of a key into the stream, for a server that repairs itself.
    State(Key, Option<u64>),
    Clear,
}
type Data = BTreeMap<Key, u64>;
fn mix(a: u64, b: u64) -> u64 {
    (a ^ b.rotate_left(23)).wrapping_mul(0x9E37_79B9_7F4A_7C15).rotate_left(31)
}
fn apply(d: &mut Data, e: &Entry) {
    match *e {
        Entry::Term(_) => {}
        Entry::Put(k, v) | Entry::State(k, Some(v)) => _ = d.insert(k, v),
        Entry::Add(k, v) => {
            let old = d.get(&k).copied().unwrap_or(0);
            d.insert(k, mix(old, v));
        }
        Entry::Copy(a, b) => match d.get(&a).copied() {
            Some(v) => _ = d.insert(b, v),
            None => _ = d.remove(&b),
        },
        Entry::State(k, None) => _ = d.remove(&k),
        Entry::Clear => d.clear(),
    }
}
/// All keys, those that change, and whether they get values that do not depend on what was here.
fn keys(e: &Entry) -> (Vec<Key>, Vec<Key>, bool) {
    match *e {
        Entry::Term(_) | Entry::Clear => (vec![], vec![], false),
        Entry::Put(k, _) | Entry::State(k, _) => (vec![k], vec![k], true),
        Entry::Add(k, _) => (vec![k], vec![k], false),
        Entry::Copy(a, b) => (vec![a, b], vec![b], false),
    }
}

struct Random(u64);
impl Random {
    fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let x = (self.0 ^ self.0 >> 30).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        let x = (x ^ x >> 27).wrapping_mul(0x94D0_49BB_1331_11EB);
        x ^ x >> 31
    }
    fn below(&mut self, n: u64) -> u64 {
        self.next() % n.max(1)
    }
    fn once_in(&mut self, n: u64) -> bool {
        self.below(n) == 0
    }
}

#[derive(Clone, Debug)]
enum Packet {
    Say(Message),
    /// A follower wants the stream: its run, its history and its end.
    Sync {
        run: u64,
        term: u64,
        past: Past,
        end: u64,
    },
    /// The stream goes on from here. Who is further has to come back.
    From {
        at: u64,
    },
    Whole {
        log: Vec<Entry>,
        past: Past,
        data: Data,
    },
    Stream {
        at: u64,
        entries: Vec<Entry>,
    },
    Ack {
        at: u64,
    },
    /// The other side is gone.
    End,
    /// The leader shall send the values of these keys.
    Keys(Vec<Key>),
}
/// A connection that carries the stream. What goes in comes out in this order, up to a certain point.
struct Link {
    leader: usize,
    follower: usize,
    /// Does the leader still listen to it, and the follower?
    open: [bool; 2],
    /// Nothing gets through any more, and nobody knows it yet.
    broken: bool,
    /// The run and the term of the follower, once it asked.
    run: u64,
    term: u64,
    sent: Option<u64>,
    /// The stream comes later than all other news.
    stalls: u64,
    /// When the last packet for each side arrives.
    arrives: [u64; 2],
}
#[derive(Clone, Copy, PartialEq, Debug)]
enum Disk {
    None,
    /// What the disk has is somewhat behind.
    Soon,
    /// Nothing is confirmed before the disk has it.
    Always,
}
struct Server {
    up: bool,
    /// It stands still until then.
    sleeps: u64,
    /// Its clock: where it began, and how fast it runs, in thousandths.
    clock: (u64, u64),
    group: Group,
    log: Vec<Entry>,
    past: Past,
    data: Data,
    /// It has changes that the group does not have. What the leader sends is collected here together with the values of the
    /// keys that are wrong. Then it all changes at once: until then this server has its own history in good order.
    repair: Option<(Repair<Key>, u64, Vec<Entry>)>,
    /// Too much is wrong for that.
    wants_all: bool,
    link: Option<usize>,
    /// The leader has told from where the stream goes on. Before that this server must not say how much it has: its places
    /// can be those of another history.
    linked: bool,
    /// What has arrived and was not looked at.
    inbox: Vec<(usize, usize, Option<usize>, Packet)>,
    /// Follows whom, and when it tries again to get a link.
    follows: Option<(usize, u64)>,
    disk: Disk,
    /// The log on the disk. It is the same as the one in memory up to `kept`, and can have an older history after that.
    on_disk: Vec<Entry>,
    kept: usize,
    /// So long is the whole copy that this server got. The old log stays on the disk until the new one has all of that.
    copied: usize,
    saved: Option<(u64, Option<usize>)>,
    /// All that it ever confirmed is in its memory, or on its disk while it is down.
    holds: bool,
    /// The disk alone has all that.
    disk_holds: bool,
}
/// Something bad that is going to happen.
enum Blow {
    Dies(usize),
    Starts(usize),
    /// The server that leads by then is gone in one way or another.
    NoLeader,
    /// Everybody reaches everybody again, but for the one that was the leader.
    Meet,
}
struct World {
    now: u64,
    random: Random,
    servers: Vec<Server>,
    links: Vec<Link>,
    /// Packets by the time when they arrive. The link they belong to, if they belong to one.
    way: BTreeMap<(u64, u64), (usize, usize, Option<usize>, Packet)>,
    count: u64,
    /// Which pairs cannot reach each other, and how bad the network is.
    cut: HashSet<(usize, usize)>,
    slow: u64,
    lossy: u64,
    /// Nothing goes wrong any more.
    calm: bool,
    /// One of so many steps has a change of a client.
    rate: u64,
    /// The next trouble comes then.
    trouble: u64,
    /// What an attacker does next, and when. The last one comes first.
    plan: Vec<(u64, Blow)>,
    /// What the clients were told to be safe.
    confirmed: Vec<Entry>,
    /// Which leader confirmed how much: its term, and how long the list was then.
    reigns: Vec<(u64, usize)>,
    times: Times,
    tells: bool,
    facts: Rc<RefCell<BTreeMap<&'static str, u64>>>,
}

impl World {
    fn new(seed: u64, facts: Rc<RefCell<BTreeMap<&'static str, u64>>>) -> World {
        let mut random = Random(seed);
        let times = Times { patience: 1000, beat: 100 };
        let count = [3, 3, 3, 5, 1, 2][random.below(6) as usize];
        let disk = [Disk::None, Disk::Soon, Disk::Always][random.below(3) as usize];
        let mut w = World {
            now: 1_000_000,
            servers: vec![],
            links: vec![],
            way: BTreeMap::new(),
            count: 0,
            cut: HashSet::new(),
            slow: 5,
            lossy: 0,
            calm: false,
            rate: [2, 3, 30, 300][random.below(4) as usize],
            trouble: 0,
            plan: vec![],

            confirmed: vec![],
            reigns: vec![],
            times,
            tells: std::env::var("SEED").is_ok(),
            random,
            facts,
        };
        for me in 0..count {
            // An eighth is what the rules allow for clocks. Two of them differ by less here.
            let clock = (w.random.below(1_000_000), 1000 + w.random.below(100));
            let saved = Some((0, None));
            let run = w.random.next();
            let mut s = Server {
                up: true,
                sleeps: 0,
                clock,
                group: Group::new(me, count, run, times, saved, true, 0),
                log: vec![],
                past: Past::default(),
                data: Data::new(),
                repair: None,
                wants_all: false,
                link: None,
                linked: false,
                inbox: vec![],
                follows: None,
                disk,
                on_disk: vec![],
                copied: 0,

                kept: 0,
                saved,
                holds: true,
                disk_holds: disk == Disk::Always,
            };
            s.group = Group::new(me, count, run, times, saved, true, clock.0 + w.now * clock.1 / 1000);
            w.servers.push(s);
        }
        w
    }
    fn fact(&self, name: &'static str) {
        *self.facts.borrow_mut().entry(name).or_default() += 1;
    }
    fn tell(&self, f: impl FnOnce() -> String) {
        if self.tells {
            println!("{:>9} {}", self.now, f());
        }
    }
    fn clock(&self, i: usize) -> u64 {
        let (first, speed) = self.servers[i].clock;
        first + self.now * speed / 1000
    }
    fn send(&mut self, from: usize, to: usize, link: Option<usize>, p: Packet) {
        let mut at = self.now + 1 + self.random.below(self.slow);
        let lost = self.cut.contains(&(from, to)) || self.lossy > 0 && self.random.once_in(self.lossy);
        if let Some(l) = link {
            let side = usize::from(self.links[l].follower == to);
            if self.links[l].broken {
                return;
            }
            if lost {
                self.links[l].broken = true;
                for side in 0..2 {
                    let at = self.now + self.random.below(3000);
                    self.on_its_way(at.max(self.links[l].arrives[side] + 1), l, side, Packet::End);
                }
                return;
            }
            at = at.max(self.links[l].arrives[side] + 1);
            self.links[l].arrives[side] = at;
        } else if lost {
            return;
        }
        self.count += 1;
        self.way.insert((at, self.count), (from, to, link, p));
    }
    fn on_its_way(&mut self, at: u64, l: usize, side: usize, p: Packet) {
        let ends = [self.links[l].leader, self.links[l].follower];
        self.count += 1;
        self.way.insert((at, self.count), (ends[1 - side], ends[side], Some(l), p));
    }
    /// This side does not listen any more. The other one hears of it in time, what was sent before still arrives.
    fn end_link(&mut self, l: usize, i: usize) {
        let side = usize::from(self.links[l].follower == i);
        if !std::mem::take(&mut self.links[l].open[side]) {
            return;
        }
        let s = &mut self.servers[i];
        if side == 1 && s.link == Some(l) {
            (s.link, s.linked, s.repair) = (None, false, None);
        }
        if self.links[l].open[1 - side] {
            let at = self.now + if self.random.once_in(4) { self.random.below(3000) } else { 1 };
            self.on_its_way(at.max(self.links[l].arrives[1 - side] + 1), l, 1 - side, Packet::End);
        }
    }

    // ---- one server

    fn place(&self, i: usize) -> Place {
        let s = &self.servers[i];
        Place { term: s.past.term(), at: s.log.len() as u64 }
    }
    /// Up to where this server can say that it has everything.
    fn own(&self, i: usize) -> u64 {
        let s = &self.servers[i];
        if s.disk == Disk::Always { s.kept as u64 } else { s.log.len() as u64 }
    }
    /// Runs the rules, then does what they say. A server can die in the middle of that.
    fn rules(&mut self, i: usize, f: impl FnOnce(&mut Group, u64, Place, &mut Vec<Do>)) {
        let (now, log) = (self.clock(i), self.place(i));
        let mut out = vec![];
        let s = &mut self.servers[i];

        f(&mut s.group, now, log, &mut out);
        for d in out {
            if !self.calm && self.random.once_in(2000) && self.may_die(i) {
                self.fact("died between two steps");
                return self.crash(i);
            }
            match d {
                Do::Save => {
                    let s = &mut self.servers[i];
                    s.saved = Some((s.group.term(), s.group.vote()));
                }
                Do::Send(to, m) => self.send(i, to, None, Packet::Say(m)),
                Do::Lead => self.lead(i),
                Do::Follow(leader) => {
                    self.tell(|| format!("{i} follows {leader}"));
                    self.unlink(i);
                    self.servers[i].follows = Some((leader, self.now));
                }
                Do::Wait => {
                    self.unlink(i);
                    self.servers[i].follows = None;
                }
            }
        }
        self.servers[i].holds |= self.servers[i].group.whole();
        self.confirm(i, i, 0, 0);
    }
    fn unlink(&mut self, i: usize) {
        for l in 0..self.links.len() {
            if self.links[l].follower == i || self.links[l].leader == i {
                self.end_link(l, i);
            }
        }
    }
    fn empty(&mut self, i: usize) {
        let s = &mut self.servers[i];
        (s.log, s.past, s.data, s.wants_all, s.kept) = (vec![], Past::default(), Data::new(), false, 0);
        s.copied = 0;
    }
    /// The disk gets the log up to `to`.
    fn sync(&mut self, i: usize, to: usize) {
        let s = &mut self.servers[i];
        if to < s.copied {
            return;
        }
        s.copied = 0;
        s.on_disk.truncate(s.kept);

        s.on_disk.extend_from_slice(&s.log[s.kept..to]);
        s.kept = to;
        s.disk_holds |= s.disk == Disk::Always && s.group.whole() && to == s.log.len();
    }
    fn lead(&mut self, i: usize) {
        self.fact("leaders");
        if self.random.once_in(4) {
            // The first moments are the hardest.
            self.trouble = self.now + self.random.below(60);
        }
        self.unlink(i);
        self.servers[i].follows = None;
        self.check(i, "leads", true);
        let s = &mut self.servers[i];
        let (term, at) = (s.group.term(), s.log.len() as u64);
        self.tell(|| format!("{i} leads in {term} from {at}"));
        self.servers[i].past.add(term, at);
        self.write(i, Entry::Term(term));
        self.servers[i].group.begun(at + 1);
    }
    /// Everything that was ever confirmed is here. `all`: looks at every change, not only at the last ones.
    fn check(&self, i: usize, what: &str, all: bool) {
        let (s, mut n) = (&self.servers[i], self.confirmed.len());
        if what == "leads" {
            // A vote can come so late that others have had later leaders meanwhile. Then nobody listens to this one.
            n = self.reigns.iter().rev().find(|r| r.0 < s.group.term()).map_or(0, |r| r.1);
        }
        let from = if all { 0 } else { n.saturating_sub(40) };
        let same = s.log.len() >= n && s.log[from..n] == self.confirmed[from..n];
        assert!(same, "{i} {what} without {n} confirmed changes");
        if all {
            let mut d = Data::new();
            s.log.iter().for_each(|e| apply(&mut d, e));
            assert!(d == s.data, "{i} {what} with wrong data");
        }
    }
    /// The leader changes something.
    fn write(&mut self, i: usize, e: Entry) {
        let s = &mut self.servers[i];
        apply(&mut s.data, &e);
        s.log.push(e);
    }
    /// `from` has the stream of `i` up to `at`. What is safe now is what the clients hear.
    fn confirm(&mut self, i: usize, from: usize, term: u64, at: u64) {
        let own = self.own(i);
        let s = &mut self.servers[i];
        let term = if i == from { s.group.term() } else { term };
        if !s.group.held(from, term, at, own) {
            return;
        }
        let safe = s.group.safe() as usize;
        assert!(safe <= s.log.len());
        let known = self.confirmed.len().min(safe);
        let from = if self.random.once_in(100) { 0 } else { known.saturating_sub(40) };
        assert!(s.log[from..known] == self.confirmed[from..known], "{i} confirms another history");
        if safe > known {
            self.confirmed.extend_from_slice(&s.log[known..safe]);
            let term = s.group.term();
            if self.reigns.last().is_none_or(|r| r.0 != term) {
                assert!(self.reigns.last().is_none_or(|r| r.0 < term), "{i} confirms after a later leader did");
                self.reigns.push((term, 0));
            }
            self.reigns.last_mut().unwrap().1 = safe;
            self.fact("confirmed");
        }
    }
    /// This server may lose what it has: the others still hold everything that was confirmed.
    fn may_lose(&self, i: usize) -> bool {
        let gone = (0..self.servers.len()).filter(|j| *j == i || !self.servers[*j].holds).count();
        gone <= (self.servers.len() - 1) / 2
    }
    fn may_die(&self, i: usize) -> bool {
        self.servers[i].disk == Disk::Always || self.may_lose(i)
    }
    /// Its memory is gone.
    fn crash(&mut self, i: usize) {
        if !self.servers[i].up {
            return;
        }
        self.tell(|| format!("{i} dies"));
        self.fact("deaths");
        self.unlink(i);
        self.empty(i);
        let s = &mut self.servers[i];
        (s.up, s.follows, s.holds) = (false, None, s.disk_holds);
        s.inbox.clear();
        for (n, e) in s.on_disk.iter().enumerate() {
            if let Entry::Term(t) = e {
                s.past.add(*t, n as u64);
            }
            apply(&mut s.data, e);
        }
        (s.log, s.kept) = (s.on_disk.clone(), s.on_disk.len());
    }
    /// Stops as somebody ordered it. The disk gets everything.
    fn stop(&mut self, i: usize) -> bool {
        let s = &self.servers[i];
        if !s.up || s.disk == Disk::None || !s.group.whole() {
            return false;
        }
        self.sync(i, s.log.len());
        self.unlink(i);
        let s = &mut self.servers[i];
        (s.up, s.follows) = (false, None);
        s.inbox.clear();
        self.fact("clean stops");
        self.tell(|| format!("{i} stops"));
        true
    }
    fn start(&mut self, i: usize, clean: bool) {
        if self.servers[i].up {
            return;
        }
        if self.random.once_in(8) && !clean && self.may_lose(i) {
            self.empty(i);
            let s = &mut self.servers[i];
            (s.saved, s.holds, s.disk_holds, s.on_disk) = (None, false, false, vec![]);
            self.fact("new disks");
        }
        self.servers[i].clock.0 = self.random.below(1_000_000);
        let (now, run, count) = (self.clock(i), self.random.next(), self.servers.len());
        let s = &mut self.servers[i];
        let whole = s.holds && (clean || s.disk == Disk::Always);
        s.group = Group::new(i, count, run, self.times, s.saved, whole, now);
        (s.up, s.sleeps) = (true, 0);
        self.tell(|| format!("{i} starts"));
    }
    /// The follower asks for the stream.
    fn ask(&mut self, i: usize) {
        let Some((leader, when)) = self.servers[i].follows else { return };
        if self.now < when || self.servers[i].link.is_some() {
            return;
        }
        self.servers[i].follows = Some((leader, self.now + 50 + self.random.below(200)));
        let s = &self.servers[i];
        let (run, term) = (s.group.run(), s.group.term());
        let past = if s.wants_all { Past::default() } else { s.past.clone() };
        let p = Packet::Sync { run, term, past, end: s.log.len() as u64 };
        let stalls = if self.random.once_in(8) { self.now + self.random.below(3000) } else { 0 };
        self.links.push(Link {
            leader,
            follower: i,
            open: [true; 2],
            broken: false,
            run,
            term,
            sent: None,
            stalls,
            arrives: [0; 2],
        });
        let l = self.links.len() - 1;
        self.servers[i].link = Some(l);
        self.send(i, leader, Some(l), p);
    }

    fn arrives(&mut self, from: usize, i: usize, link: Option<usize>, p: Packet) {
        if let Some(l) = link
            && !self.links[l].open[usize::from(self.links[l].follower == i)]
            && !matches!(p, Packet::Ack { .. })
        {
            // Only acknowledgements can come so late that the link is no longer in use.
            return;
        }
        let often = |m: &Message| matches!(m.say, Say::Beat { .. } | Say::Heard { .. });
        let much = matches!(&p, Packet::Stream { .. } | Packet::Ack { .. } | Packet::Whole { .. });
        if !much && !matches!(&p, Packet::Say(m) if often(m)) {
            self.tell(|| format!("{from} to {i}, which is at {:?}: {p:?}", self.place(i)));
        }
        match p {
            Packet::End => self.end_link(link.unwrap(), i),
            Packet::Say(m) => self.rules(i, |g, now, log, out| g.hear(from, &m, now, log, out)),
            Packet::Sync { run, term, past, end } => {
                let l = link.unwrap();
                let s = &self.servers[i];
                if !s.group.leads() || s.group.term() != term {
                    return self.end_link(l, i);
                }
                (self.links[l].run, self.links[l].term) = (run, term);
                let common = s.past.common(s.log.len() as u64, &past, end);
                // What is long ago is not kept.
                let long_ago = (s.log.len() as u64).saturating_sub(300);
                let sent = match common {
                    Some(at) if at >= long_ago => {
                        self.send(i, from, link, Packet::From { at });
                        at
                    }
                    _ => {
                        self.fact("whole copies");
                        let p = Packet::Whole { log: s.log.clone(), past: s.past.clone(), data: s.data.clone() };
                        let at = s.log.len() as u64;
                        self.send(i, from, link, p);
                        at
                    }
                };
                self.links[l].sent = Some(sent);
            }
            Packet::From { at } => {
                let s = &mut self.servers[i];
                s.linked = true;
                assert!(at <= s.log.len() as u64);
                if at < s.log.len() as u64 {
                    assert!(s.group.safe() <= at, "something safe goes back");
                    let gone = &s.log[at as usize..];
                    if gone.contains(&Entry::Clear) {
                        s.wants_all = true;
                        return self.end_link(link.unwrap(), i);
                    }
                    let wrong: HashSet<Key> = gone.iter().flat_map(|e| keys(e).1).collect();
                    s.repair = Some((Repair::new(wrong.clone()), at, vec![]));
                    self.send(i, from, link, Packet::Keys(wrong.into_iter().collect()));
                    self.repaired(i);
                }
                self.acknowledge(i, from, link);
            }
            Packet::Whole { log, past, data } => {
                // As long as this server has something that others may need, the copy goes to the disk first.
                let holds = self.servers[i].holds;
                if holds && (!self.may_lose(i) || self.random.once_in(2)) {
                    let s = &mut self.servers[i];
                    (s.log, s.past, s.data, s.wants_all, s.kept) = (log, past, data, false, 0);
                    s.copied = s.log.len();

                    self.fact("whole copies beside the old data");
                } else {
                    let run = self.random.next();
                    self.empty(i);
                    self.servers[i].group.lost(run);
                    self.servers[i].holds = false;
                    if self.random.once_in(3) {
                        // It is cut in the middle, and the next one takes its time.
                        self.fact("half copies");
                        self.end_link(link.unwrap(), i);
                        let later = self.now + self.random.below(3000);
                        self.servers[i].follows.iter_mut().for_each(|f| f.1 = later);
                        return;
                    }
                    let s = &mut self.servers[i];
                    (s.log, s.past, s.data) = (log, past, data);
                    s.copied = s.log.len();

                    self.links[link.unwrap()].run = run;
                }
                self.servers[i].linked = true;
                self.acknowledge(i, from, link);
            }
            Packet::Stream { at, entries } => {
                let s = &mut self.servers[i];
                let mut more = vec![];
                if let Some((r, first, l)) = &mut s.repair {
                    assert_eq!(at, *first + l.len() as u64);
                    for e in entries {
                        let (all, writes, sets) = keys(&e);
                        more.extend(r.passes(&all, &writes, sets));
                        if e == Entry::Clear {
                            r.map(|_| None);
                        }
                        l.push(e);
                    }
                } else {
                    assert_eq!(at, s.log.len() as u64);
                    entries.into_iter().for_each(|e| self.take(i, e));
                }
                if !more.is_empty() {
                    self.send(i, from, link, Packet::Keys(more));
                }
                self.repaired(i);
                self.acknowledge(i, from, link);
            }
            Packet::Ack { at } => {
                let term = self.links[link.unwrap()].term;

                if self.servers[i].group.leads() {
                    self.confirm(i, from, term, at);
                }
            }
            Packet::Keys(l) => {
                for k in l {
                    let v = self.servers[i].data.get(&k).copied();
                    self.write(i, Entry::State(k, v));
                }
            }
        }
    }
    /// One change of the leader.
    fn take(&mut self, i: usize, e: Entry) {
        let s = &mut self.servers[i];
        if let Entry::Term(t) = e {
            s.past.add(t, s.log.len() as u64);
        }
        apply(&mut s.data, &e);
        s.log.push(e);
    }
    /// All values are here that this server needs to come back into the history of the group.
    fn repaired(&mut self, i: usize) {
        let s = &mut self.servers[i];
        if s.repair.as_ref().is_some_and(|r| r.0.done()) {
            let (_, at, l) = s.repair.take().unwrap();
            s.log.truncate(at as usize);
            s.past.cut(at);
            s.kept = s.kept.min(at as usize);
            l.into_iter().for_each(|e| self.take(i, e));
            self.fact("went back");
        }
    }
    fn acknowledge(&mut self, i: usize, to: usize, link: Option<usize>) {
        if self.servers[i].repair.is_none() && self.servers[i].linked {
            let at = self.own(i);
            self.send(i, to, link, Packet::Ack { at });
        }
    }

    // ---- the day

    fn step(&mut self, clients: bool) {
        self.now += 1 + self.random.below(5);
        while let Some(e) = self.way.first_entry()
            && e.key().0 <= self.now
        {
            // Who stands still gets it later, in this order: it waits in the buffers of the kernel.
            let p = e.remove();
            self.servers[p.1].inbox.push(p);
        }
        for i in 0..self.servers.len() {
            if self.servers[i].sleeps > self.now {
                continue;
            }
            for (from, to, link, p) in std::mem::take(&mut self.servers[i].inbox) {
                if self.servers[i].up {
                    self.arrives(from, to, link, p);
                } else if let Some(l) = link {
                    self.end_link(l, i);
                }
            }
        }
        for i in 0..self.servers.len() {
            if !self.servers[i].up || self.servers[i].sleeps > self.now {
                continue;
            }
            if self.clock(i) >= self.servers[i].group.next() {
                self.rules(i, |g, now, log, out| g.tick(now, log, out));
            }
            self.ask(i);
            self.work(i, clients);
        }
    }
    fn work(&mut self, i: usize, clients: bool) {
        let len = self.servers[i].log.len();
        if self.servers[i].disk != Disk::None && self.random.once_in(4) {
            let to = len - self.random.below((len - self.servers[i].kept + 1) as u64) as usize;
            self.sync(i, to);
            if self.servers[i].group.leads() {
                self.confirm(i, i, 0, 0);
            } else if let Some(l) = self.servers[i].link
                && self.servers[i].disk == Disk::Always
            {
                self.acknowledge(i, self.links[l].leader, Some(l));
            }
        }
        if !self.servers[i].up || !self.servers[i].group.leads() {
            return;
        }
        if self.clock(i) < self.servers[i].group.lease() {
            // It may answer questions.
            let all = self.random.once_in(100);
            self.check(i, "answers", all);
            self.fact("answers");
        }
        if clients && self.random.once_in(if self.calm { 3 } else { self.rate }) {
            let (a, b, v) = (self.random.below(20) as Key, self.random.below(20) as Key, self.random.next());
            let e = match self.random.below(200) {
                0 => Entry::Clear,
                1..80 => Entry::Put(a, v),
                80..160 => Entry::Add(a, v),
                _ => Entry::Copy(a, b),
            };
            self.write(i, e);
            self.confirm(i, i, 0, 0);
        }
        for l in 0..self.links.len() {
            let link = &self.links[l];
            let Some(sent) = link.sent.filter(|_| link.open[0] && link.leader == i && link.stalls <= self.now) else {
                continue;
            };
            let len = self.servers[i].log.len() as u64;
            if sent < len && !self.random.once_in(3) {
                let to = sent + 1 + self.random.below(len - sent);
                let entries = self.servers[i].log[sent as usize..to as usize].to_vec();
                self.links[l].sent = Some(to);
                let follower = self.links[l].follower;
                self.send(i, follower, Some(l), Packet::Stream { at: sent, entries });
            }
        }
        if self.random.once_in(5000) && self.servers.len() > 1 {
            // Somebody wants another leader. The old one has stopped, and the other one has everything.
            let to = (i + 1 + self.random.below(self.servers.len() as u64 - 1) as usize) % self.servers.len();
            if self.servers[i].group.contact(to).1 == self.servers[i].log.len() as u64 {
                self.fact("handed over");
                self.rules(i, |g, now, _, out| g.give(to, now, out));
            }
        }
    }
    /// Something goes wrong.
    /// Not by chance: what somebody would do who wants a confirmed change to get lost.
    fn attack(&mut self) {
        let n = self.servers.len();
        let Some(l) = self.leader().filter(|_| n > 2 && self.plan.is_empty()) else { return };
        let mut order: Vec<usize> = (0..n).filter(|i| *i != l).collect();
        for i in 1..order.len() {
            order.swap(i, self.random.below(i as u64 + 1) as usize);
        }
        if self.random.once_in(2) {
            self.slow = 1 + self.random.below(400);
        }
        let mut at = self.now;
        let mut next = |w: &mut World, most: u64, b: Blow| {
            at += w.random.below(most);
            w.plan.insert(0, (at, b));
        };
        if n > 3 && self.random.once_in(2) {
            self.fact("attacks on a leader with few others");
            for (i, j) in order[1..].iter().flat_map(|i| [(*i, l), (*i, order[0])]) {
                self.cut.extend([(i, j), (j, i)]);
            }
            next(self, 4000, Blow::Meet);
        } else {
            self.fact("attacks on who has more than another");
            for i in &order[..(n - 1) / 2] {
                self.cut.extend([(l, *i), (*i, l)]);
            }
            for i in &order[(n - 1) / 2..] {
                next(self, 400, Blow::Dies(*i));
                next(self, 60, Blow::Starts(*i));
            }
        }
        next(self, 600, Blow::NoLeader);
        next(self, 60, Blow::Meet);
    }
    fn leader(&self) -> Option<usize> {
        self.servers.iter().position(|s| s.up && s.group.leads())
    }
    fn blow(&mut self, b: Blow) {
        match b {
            Blow::Dies(i) if self.may_die(i) => self.crash(i),
            Blow::Starts(i) => self.start(i, false),
            Blow::NoLeader => {
                let Some(l) = self.leader() else { return };
                match self.random.below(3) {
                    0 if self.may_die(l) => self.crash(l),
                    1 => self.servers[l].sleeps = self.now + self.random.below(3000),
                    _ => self.cut.extend((0..self.servers.len()).flat_map(|j| [(l, j), (j, l)])),
                }
            }
            Blow::Meet => {
                let l = self.leader();
                self.cut.retain(|c| l.is_some_and(|l| c.0 == l || c.1 == l));
            }
            _ => {}
        }
    }
    fn trouble(&mut self) {
        let n = self.servers.len();
        if self.random.once_in(4) {
            return self.attack();
        }
        let leader = self.leader();

        let any = self.random.below(n as u64) as usize;
        let i = leader.filter(|_| self.random.once_in(2)).unwrap_or(any);
        match self.random.below(16) {
            0..4 if self.may_die(i) => {
                self.crash(i);
                if self.random.once_in(3) {
                    // Somebody watches over it.
                    self.now += self.random.below(200);
                    self.start(i, false);
                }
            }
            4 => {
                if self.stop(i) && self.random.once_in(2) {
                    self.start(i, true);
                }
            }
            5 | 6 => {
                let until = self.now + self.random.below(3000);
                self.servers[i].sleeps = self.servers[i].sleeps.max(until);
                self.fact("stood still");
            }
            7..10 => {
                // One server alone.
                for j in (0..n).filter(|j| *j != i) {
                    self.cut.extend([(i, j), (j, i)]);
                }
            }
            10 => _ = self.cut.insert((i, self.random.below(n as u64) as usize)),
            11 => {
                let j = self.random.below(n as u64) as usize;
                self.cut.extend([(i, j), (j, i)]);
            }
            12 => (self.slow, self.lossy) = (1 + self.random.below(400), self.random.below(20)),
            13 => self.slow = 1 + self.random.below(4000),
            _ => {
                self.cut.clear();
                (self.slow, self.lossy) = (5, 0);
            }
        }
        let i = self.random.below(n as u64) as usize;
        if self.random.once_in(2) {
            self.start(i, false);
        }
    }
}

fn day(seed: u64, facts: &Rc<RefCell<BTreeMap<&'static str, u64>>>) {
    let mut w = World::new(seed, facts.clone());
    let often = 50 + w.random.below(1500);
    for _ in 0..6000 {
        w.step(true);
        if w.random.once_in(often) || w.trouble > 0 && w.trouble <= w.now {
            w.trouble = 0;
            w.trouble();
        }
        while w.plan.last().is_some_and(|p| p.0 <= w.now) {
            let b = w.plan.pop().unwrap().1;
            w.blow(b);
        }
    }
    // Then everything is well again, and the group has to be so too, soon.
    w.cut.clear();
    (w.slow, w.lossy, w.calm) = (5, 0, true);
    for i in 0..w.servers.len() {
        w.start(i, false);
    }
    let before = w.confirmed.len();
    let end = w.servers.iter().fold(w.now, |t, s| t.max(s.sleeps)) + 20_000;
    let mut clients = true;
    loop {
        w.step(clients);
        clients &= w.confirmed.len() <= before + 50;
        let leader = w.servers.iter().position(|s| s.group.leads() && s.group.safe() == s.log.len() as u64);
        if !clients
            && let Some(l) = leader
            && w.servers.iter().all(|s| s.group.whole() && s.log == w.servers[l].log && s.data == w.servers[l].data)
        {
            break;
        }
        if w.now >= end {
            for (i, s) in w.servers.iter().enumerate() {
                w.tell(|| {
                    let (g, l) = (&s.group, s.log.len());
                    format!(
                        "{i} up {} run {} term {} leads {} whole {} holds {} leader {:?} follows {:?} link {:?} log {l} past {:?} safe {} wants {} repair {:?}",
                        s.up, g.run() % 1000, g.term(), g.leads(), g.whole(), s.holds, g.leader(), s.follows, s.link, s.past, g.safe(), s.wants_all,
                        s.repair.as_ref().map(|r| (r.0.wrong().len(), r.1, r.2.len()))
                    )
                });
            }
            panic!("the group does not come back");
        }
    }
}

#[test]
fn nothing_confirmed_is_ever_lost() {
    let facts = Rc::new(RefCell::new(BTreeMap::new()));
    let number = |name: &str| std::env::var(name).ok().and_then(|v| v.parse::<u64>().ok());
    if let Some(seed) = number("SEED") {
        return day(seed, &facts);
    }
    let (first, days) = (number("FIRST").unwrap_or(0), number("DAYS").unwrap_or(400));
    for seed in first..first + days {
        let played = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| day(seed, &facts)));
        assert!(played.is_ok(), "SEED={seed} shows what happened");
    }
    println!("{days} days: {:?}", facts.borrow());
}
