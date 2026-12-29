//! A group: servers that agree which of them leads. A change counts once more than half of them have it, nobody sees it
//! before that, and when the leader goes another one takes its place with everything that counted.
//!
//! The rules are in the crate `densor-group`. Here is what they need to live: a clock, messages to the others, a file, and
//! the roles of this server. The thread `group` does all of that, in order. Other threads only tell what they have.
//! Nobody stops the other threads while it holds the rules, because workers ask for them inside of a turn.
use crate::client::Info;
use crate::cluster::{self, Address};
use crate::exec::{Args, Ctx, Res, Thread};
use crate::migrate::{Answer, Wire};
use crate::resp::encode;
use crate::server::{gate, helper, random_name, srv};
use crate::{clock, config, feed, link, log, memory, mirror, net, repl, save, text};
use densor_group::{Do, Group, Message, Past, Place, Say, Times};
use std::collections::VecDeque;
use std::net::{ToSocketAddrs, UdpSocket};
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicU8, AtomicU32, AtomicU64, AtomicUsize, Ordering::*};
use std::sync::{Condvar, Mutex, MutexGuard};
use std::time::Duration;

/// What survives of the changes that this server confirms: nothing, the end of the process, the end of the machine.
const MEMORY: u8 = 0;
const WRITTEN: u8 = 1;
const DISK: u8 = 2;
/// Messages that may wait for a member. The oldest go first: they mean nothing any more.
const WAITS: usize = 16;
/// Milliseconds between two messages that tell the others what is safe now.
const QUICK: u64 = 2;

/// Somebody leads.
pub const LED: u8 = 0;
/// Nobody does at the moment. Who needs the leader waits for it.
pub const SOON: u8 = 1;
/// Nobody does for so long that waiting makes no sense any more.
pub const NONE: u8 = 2;

#[derive(Default)]
struct Member {
    host: String,
    port: u16,
    out: Mutex<VecDeque<Message>>,
    bell: Condvar,
    /// Where clients reach it, as it says itself.
    told: Mutex<Option<Address>>,
}
/// A server of the group, as clients have to know it.
pub struct Seat {
    pub host: String,
    pub port: u16,
    pub told: Option<Address>,
    pub me: bool,
    /// It leads, or it was the last one that did.
    pub leads: bool,
    /// The leader hears it.
    pub alive: bool,
    /// How much of the stream it has, as far as this server knows.
    pub at: u64,
}
impl Member {
    fn name(&self) -> String {
        format!("{}:{}", self.host, self.port)
    }
    /// Where it is, without its state.
    fn seat(&self) -> Seat {
        let told = self.told.lock().unwrap().clone();
        Seat { host: self.host.clone(), port: self.port, told, me: false, leads: false, alive: false, at: 0 }
    }
}
/// A member that wants the stream of this leader: its number, the term, and whose changes it has.
#[derive(Clone)]
pub struct Guest {
    pub number: usize,
    term: u64,
    past: Past,
}
#[derive(Default)]
struct Rules {
    /// None: the data is not here yet, or this server does not know yet which of the members it is.
    group: Option<Group>,
    me: usize,
    /// The leaders that wrote the stream of this server.
    past: Past,
    /// From whom, what, and the members that the sender hears if it leads.
    news: VecDeque<(usize, Message, Option<Extra>)>,
    /// The version of the link that copies from a leader, the term of that one, and its number.
    link: (u64, u64, usize),
    /// The servers that the file names as members: those of the setting once they had a leader, before that the ones of
    /// the last group.
    known: Vec<String>,
}
impl Rules {
    /// What this server has.
    fn log(&self) -> Place {
        Place { term: self.past.term(), at: srv().feed.position() }
    }
    /// The link with this version copies from the leader of today.
    fn counts(&self, version: u64) -> bool {
        let (v, term, leader) = self.link;
        v == version && self.group.as_ref().is_some_and(|g| g.term() == term && g.leader() == Some(leader))
    }
}
pub struct State {
    on: bool,
    /// In the same order on all servers.
    members: Vec<Member>,
    /// A short name of that list. Servers with different ones must not decide anything together.
    list: String,
    patience: u64,
    rules: Mutex<Rules>,
    /// What the workers need for each reply: up to where changes are safe, and until when that counts here.
    safe: AtomicU64,
    lease: AtomicU64,
    /// Up to where this server confirmed changes itself.
    told: AtomicU64,
    /// How well it keeps what it confirms from now on, and what the file says about that.
    level: AtomicU8,
    said: AtomicU8,
    /// Changes when replies that wait are lost, because their changes may be.
    era: AtomicU64,
    /// The others shall hear soon what is safe.
    news: AtomicBool,
    file: Mutex<()>,
    /// The file could not be written, and the operator knows it.
    fails: AtomicBool,
    /// Whether somebody leads: `LED`, `SOON` or `NONE`. It changes only while all other threads are stopped, and then who
    /// waits tries again.
    lack: AtomicU8,
    /// When the leader came or went.
    turned: AtomicU64,
    /// The number of the last leader that this server knew, plus one.
    last: AtomicUsize,
    /// A bit for each member that the leader hears.
    alive: AtomicU32,

    /// The number, plus one, of a member with other data than ours in a group that never had a leader, and when the log
    /// said so.
    strange: AtomicUsize,
    warned: AtomicU64,
    /// Whose data this server loaded: a name that is the same where the data is the same.
    brought: Mutex<String>,
    /// Files with that data that have another name now.
    aside: Mutex<Vec<String>>,
    /// The end of the server: `OPEN`, `CLOSES` or `CLOSED`.
    ends: AtomicU8,
    /// The thread of the group is there.
    runs: AtomicBool,
}
const OPEN: u8 = 0;
/// What stands behind a sign of life: whom that leader hears, and what it knows about its mirror.
type Extra = (u32, Option<Vec<u8>>);
const CLOSES: u8 = 1;
const CLOSED: u8 = 2;
/// The word of a server without data.
const NOTHING: &str = "-";
fn random() -> u64 {
    u64::from_str_radix(&random_name(16), 16).unwrap_or(1)
}
/// The first entry of a leader in its stream. A server that knows nothing of groups takes it for a sign of life.
const ENTRY: &str = "densor-term-";
fn entry(term: u64) -> Vec<u8> {
    let mut b = vec![];
    encode(&mut b, &[b"PING", format!("{ENTRY}{term}").as_bytes()]);
    b
}
/// The term that begins with the command at these places.
pub fn term_of(b: &[u8], places: &[(u32, u32)]) -> Option<u64> {
    let &[(from, to), (start, end)] = places else { return None };
    let word = b[start as usize..end as usize].strip_prefix(ENTRY.as_bytes())?;
    if !b[from as usize..to as usize].eq_ignore_ascii_case(b"ping") {
        return None;
    }
    std::str::from_utf8(word).ok()?.parse().ok()
}
/// The name of the terms in the head of a file, and the beginning of the line about them in a log.
pub const HEAD: &str = "densor-terms";
const LINE: &str = "#TERMS:";

impl State {
    pub fn new(list: &str, patience: i64) -> Result<State, String> {
        let one = |x: &str| {
            let (host, port) = x.rsplit_once(':')?;
            let host = host.trim_matches(['[', ']']);
            let port = port.parse().ok().filter(|p| *p != 0)?;
            (!host.is_empty()).then(|| Member { host: host.to_ascii_lowercase(), port, ..Default::default() })
        };
        let words = list.split([' ', ',']).filter(|x| !x.is_empty());
        let mut members = words
            .map(|x| one(x).ok_or_else(|| format!("group: '{x}' is not an address of the form host:port")))
            .collect::<Result<Vec<_>, _>>()?;
        members.sort_by_key(Member::name);
        if members.windows(2).any(|w| w[0].name() == w[1].name()) {
            return Err("group: an address is there twice".into());
        }
        if members.len() == 1 || members.len() > 9 {
            return Err("group: a group has two to nine servers, best are three or five".into());
        }
        let all = members.iter().map(Member::name).collect::<Vec<_>>().join(" ");
        let d = aws_lc_rs::digest::digest(&aws_lc_rs::digest::SHA256, all.as_bytes());
        Ok(State {
            on: !members.is_empty(),

            list: text::hex(&d.as_ref()[..8]),
            patience: patience as u64,
            rules: Default::default(),
            safe: 0.into(),
            lease: u64::MAX.into(),
            told: 0.into(),
            level: MEMORY.into(),
            said: MEMORY.into(),
            era: 1.into(),
            news: false.into(),
            file: Default::default(),
            fails: false.into(),
            lack: if members.is_empty() { LED } else { SOON }.into(),
            turned: 0.into(),
            last: 0.into(),
            alive: 0.into(),

            strange: 0.into(),
            warned: 0.into(),
            brought: Mutex::new(NOTHING.into()),
            aside: Default::default(),
            ends: OPEN.into(),
            runs: false.into(),
            members,
        })
    }
    /// This server belongs to a group.
    #[inline(always)]
    pub fn on(&self) -> bool {
        self.on
    }
    fn rules(&self) -> MutexGuard<'_, Rules> {
        self.rules.lock().unwrap()
    }
    /// Lets the thread `group` look around.
    pub fn call(&self) {
        let sv = srv();
        sv.mail[sv.workers + helper::GROUP].call();
    }
    /// The log is off, and the file has to say so before this server confirms more.
    pub fn log_is_off(&self) {
        if self.on {
            self.call();
        }
    }
    /// The disk has to have what this server confirms.
    pub fn asks_disk(&self) -> bool {
        self.level.load(SeqCst) == DISK
    }
    fn names(&self) -> Vec<String> {
        self.members.iter().map(Member::name).collect()
    }
    /// The answers that still wait are lost: nobody knows whether their changes will count. All other threads are stopped.
    fn new_era(&self) {
        let sv = srv();
        self.era.fetch_add(1, SeqCst);
        sv.mail[..sv.workers].iter().for_each(|m| m.call());
    }

    // ---- what clients want to know

    /// Whether somebody leads, as far as this server knows.
    #[inline(always)]
    pub fn lacks(&self) -> u8 {
        self.lack.load(SeqCst)
    }
    /// This server leads, and nobody else can.
    pub fn leads(&self) -> bool {
        !srv().has(gate::REPLICA) && (!self.on || clock::alive_ms() < self.lease.load(SeqCst))
    }
    pub fn term(&self) -> u64 {
        self.rules().group.as_ref().map_or(0, |g| g.term())
    }
    /// Without a leader nobody can tell whether all that is here counts, unless it did before.
    pub fn unsure(&self) -> bool {
        !config::REPLICA_STALE.on() || self.safe.load(SeqCst) < srv().feed.position()
    }
    /// All servers, the leader first.
    pub fn seats(&self) -> Vec<Seat> {
        let here = srv().feed.position();
        let (last, alive) = (self.last.load(SeqCst), self.alive.load(SeqCst));
        let mut l: Vec<_> = self.members.iter().map(Member::seat).collect();
        {
            let r = self.rules();
            for (i, s) in l.iter_mut().enumerate() {
                s.me = r.group.is_some() && i == r.me;
                s.leads = i + 1 == last;
                s.alive = s.me || alive >> i & 1 != 0;
                s.at = match &r.group {
                    Some(g) if g.leads() && !s.me => g.contact(i).1,
                    _ if s.alive => here,
                    _ => 0,
                };
            }
        }
        l.iter_mut().filter(|s| s.me).for_each(|s| s.told = Some(Address::own()));
        l.sort_by_key(|s| !s.leads);
        l
    }
    /// One name for all servers together, which stays the same.
    pub fn name(&self) -> String {
        cluster::id_of(&self.list, 0)
    }
    /// The name of a member as the setting has it, and whether that is this address.
    pub fn name_of(&self, i: usize) -> String {
        self.members[i].name()
    }
    pub fn is_at(&self, i: usize, host: &str, port: u16) -> bool {
        self.members[i].port == port && self.members[i].host.eq_ignore_ascii_case(host)
    }
    /// The member that clients of a cluster know under this name.
    pub fn number_of(&self, id: &str) -> Option<usize> {
        self.members.iter().position(|m| cluster::id_of(&m.host, m.port) == id)
    }
    /// So long, in milliseconds, a leader may be silent.
    pub fn patience(&self) -> u64 {
        self.patience
    }
    /// So long, in milliseconds, it is as it is: led, or not.
    pub fn since(&self) -> u64 {
        clock::alive_ms().saturating_sub(self.turned.load(SeqCst))
    }
    /// Tells those who listen as they would listen to a Sentinel.
    fn event(&self, t: &mut Thread, channel: &str, what: impl Fn(&str) -> String) {
        t.sync_clock();
        for name in srv().config.text("group-name").split_whitespace() {
            crate::cmd::pubsub::publish(t, channel.as_bytes(), what(name).as_bytes(), false);
        }
    }
    /// This one leads from now on. The number of the one before, plus one.
    fn led_by(&self, i: usize) -> usize {
        self.strange.store(0, SeqCst);
        self.alive.fetch_or(1 << i, SeqCst);
        let was = self.last.swap(i + 1, SeqCst);
        self.turned.store(clock::alive_ms(), SeqCst);
        self.lack.store(LED, SeqCst);
        was
    }
    /// There is a leader again. Who waited for one tries again.
    fn goes_on(&self, t: &mut Thread, was: usize) {
        srv().failover.done(t);
        net::resume();
        let is = self.last.load(SeqCst);
        if was != 0 && was != is {
            let (old, new) =
                (cluster::outside(&self.members[was - 1].seat()), cluster::outside(&self.members[is - 1].seat()));
            self.event(t, "+switch-master", |name| format!("{name} {} {} {} {}", old.0, old.1, new.0, new.1));
        }
    }
    /// The leader hears these members.
    fn sees(&self, t: &mut Thread, bits: u32) {
        let (was, last) = (self.alive.swap(bits, SeqCst), self.last.load(SeqCst));
        if was == bits || last == 0 {
            return;
        }
        let lead = cluster::outside(&self.members[last - 1].seat());
        for (i, m) in self.members.iter().enumerate().filter(|(i, _)| i + 1 != last && (was ^ bits) >> i & 1 != 0) {
            let (ip, port) = cluster::outside(&m.seat());
            let channel = if bits >> i & 1 != 0 { "-sdown" } else { "+sdown" };
            self.event(t, channel, |name| format!("slave {ip}:{port} {ip} {port} @ {name} {} {}", lead.0, lead.1));
        }
    }

    // ---- what the replies need

    /// Replies to what is before this place may go out. A leader that the others may have replaced says nothing.
    pub fn safe(&self) -> u64 {
        let until = self.lease.load(SeqCst);
        if until != u64::MAX && clock::alive_ms() >= until {
            return 0;
        }
        self.safe.load(SeqCst)
    }
    /// Whether most servers have what is before this place, also when nobody leads at the moment.
    pub fn has_safe(&self, at: u64) -> bool {
        self.safe.load(SeqCst) >= at
    }
    #[inline(always)]
    pub fn era(&self) -> u64 {
        self.era.load(SeqCst)
    }
    /// Tells the workers what the rules say now, and calls them when more may go.
    fn show(&self, r: &Rules) {
        let Some(g) = &r.group else { return };
        self.safe.store(g.safe(), SeqCst);
        // Between the end of its time and `wait` nothing goes out: those are answers of a leader.
        let ends = if g.leads() || !srv().has(gate::REPLICA) { g.lease() } else { u64::MAX };
        self.lease.store(ends, SeqCst);
        // Also when only the lease is new: it may have been over when they looked.
        srv().log.call();
        mirror::wake();
    }
    /// Up to where this server confirms changes itself.
    fn own(&self) -> u64 {
        let (sv, at) = (srv(), srv().feed.position());
        match self.level.load(SeqCst) {
            MEMORY => at,
            // The log is gone. The file has to say so before this server confirms more.
            _ if !sv.log.whole() => self.told.load(SeqCst).min(at),
            WRITTEN => sv.log.safe().min(at),
            _ => sv.log.synced().min(at),
        }
    }
    /// The log of this server may have more now.
    pub fn look_at_own(&self) {
        // What is only in memory is there when others confirm it.
        if self.level.load(SeqCst) == MEMORY || srv().has(gate::REPLICA) {
            return;
        }
        let own = self.own();
        if own <= self.told.load(SeqCst) {
            return;
        }
        let mut r = self.rules();
        let me = r.me;
        if let Some(g) = &mut r.group {
            let term = g.term();
            self.told.fetch_max(own, SeqCst);
            if g.held(me, term, 0, own) {
                self.show(&r);
                self.tell_soon();
            }
        }
    }
    fn tell_soon(&self) {
        if !self.news.swap(true, SeqCst) {
            self.call();
        }
    }

    // ---- the side of the leader

    /// What a member says before it asks for the stream.
    pub fn meets(&self, v: &[u8]) -> Result<Guest, String> {
        let l = text::lossy(v);
        let w: Vec<&str> = l.split(' ').collect();
        let &[list, number, term, past] = &w[..] else {
            return Err("ERR Invalid words in REPLCONF densor-group".into());
        };
        if !self.on || list != self.list {
            return Err("ERR The setting 'group' differs between these servers".into());
        }
        let (Ok(number), Ok(term), Some(past)) = (number.parse(), term.parse(), Past::from_text(past)) else {
            return Err("ERR Invalid words in REPLCONF densor-group".into());
        };
        let r = self.rules();
        if number >= self.members.len() || number == r.me {
            return Err("ERR The setting 'group' differs between these servers".into());
        }
        // It leads as soon as its stream has the entry of its term.
        if srv().has(gate::REPLICA) || !r.group.as_ref().is_some_and(|g| g.leads() && g.term() == term) {
            return Err("ERR This server does not lead the group in that term".into());
        }
        Ok(Guest { number, term, past })
    }
    /// Whether everything that this member has, up to `end`, is in our stream as well. None: the names of the history have
    /// to tell it.
    pub fn same(&self, m: &Guest, end: u64) -> Option<bool> {
        if end == 0 {
            return Some(true);
        }
        if m.past.term() == 0 {
            return None;
        }
        Some(self.rules().past.common(srv().feed.position(), &m.past, end) == Some(end))
    }
    /// This member confirms our stream up to `at`.
    pub fn held(&self, m: &Guest, at: u64) {
        let at = at.min(srv().feed.position());
        let mut r = self.rules();
        let Some(g) = &mut r.group else { return };
        let own = self.own();
        self.told.fetch_max(own, SeqCst);
        if g.held(m.number, m.term, at, own) {
            self.show(&r);
            drop(r);
            self.tell_soon();
        }
    }

    // ---- the side of the others

    /// What the link says to the leader before it asks for the stream. None: that one does not lead any more.
    pub fn hello(&self, version: u64) -> Option<String> {
        let r = self.rules();
        r.counts(version).then(|| format!("{} {} {} {}", self.list, r.me, r.link.1, r.past.text()))
    }
    /// The place that the link may confirm to its leader. A vote for another one comes either before this, then there is no
    /// answer here, or behind it, then the vote knows this place.
    pub fn confirms(&self, version: u64) -> Option<u64> {
        let r = self.rules();
        let own = r.counts(version).then(|| self.own())?;
        self.told.fetch_max(own, SeqCst);
        Some(own)
    }
    /// The stream has the first entry of a leader at this place, and it is here now.
    pub fn begins(&self, term: u64, at: u64) {
        let mut r = self.rules();
        if term > r.past.term() {
            r.past.add(term, at);
        }
    }
    /// A copy of the leader's data takes the place of ours. False when that is not right any more, or when the disk does
    /// not take it that this server knows nothing from now on.
    pub fn loses(&self, version: u64) -> bool {
        {
            let mut r = self.rules();
            if !r.counts(version) {
                return false;
            }
            let g = r.group.as_mut().expect("it counts");
            g.lost(random());
            g.set_fit(false);
            self.level.store(MEMORY, SeqCst);
            self.said.store(MEMORY, SeqCst);
        }
        self.save(None)
    }
    /// Our data is gone. All other threads are stopped, there is no log, and nobody reads the stream.
    pub fn empty(&self) {
        srv().feed.restart(0);
        self.rules().past = Past::default();
        self.told.store(0, SeqCst);
        self.new_era();
    }
    /// All of the leader's data is here. All other threads are stopped.
    pub fn moved(&self, terms: Past) {
        let mut r = self.rules();
        r.past = terms;
        if let Some(g) = &mut r.group {
            g.set_fit(true);
        }
        self.call();
    }

    // ---- files with data

    /// What a file with data says about the leaders. It holds everything before today's place, and all other threads are
    /// stopped.
    pub fn head(&self) -> Option<(&'static str, String)> {
        self.on.then(|| (HEAD, self.rules().past.text()))
    }
    /// The same for a log. After a time in a group it says that what follows is not the work of its leaders.
    pub fn line(&self) -> String {
        let (term, text) = {
            let r = self.rules();
            (r.past.term(), r.past.text())
        };
        match (self.on, term) {
            (true, _) => format!("{LINE}{text}\r\n"),
            (false, 0) => String::new(),
            _ => format!("{LINE}\r\n"),
        }
    }
    /// The data has the changes of these leaders.
    fn read(&self, past: Past) {
        self.rules().past = past;
    }

    // ---- the thread

    fn begin(&self, t: &mut Thread, me: usize) {
        let sv = srv();
        let f = self.load();
        let (now, at) = (clock::alive_ms(), sv.feed.position());
        // A log can be deleted or come from a backup while the file stays.
        let logs = config::APPEND_ONLY.on() && sv.log.whole() && self.rules().past.term() > 0;
        // What the last run of this server confirmed is here when its log was on the disk, when it was in a file and the
        // machine is still the same, or when it ended in order at the place that was loaded now.
        let whole = f.as_ref().is_some_and(|f| match f.level {
            _ if at < f.told => false,
            _ if f.end == Some(at) => true,
            DISK => logs,
            WRITTEN => logs && f.boot == boot(),
            _ => false,
        });
        let known = f.as_ref().map_or_else(|| self.names(), |f| f.members.clone());
        let new = f.is_none() && self.rules().past.term() == 0;
        let saved = f.map(|f| (f.term, f.vote));
        {
            let _alone = sv.store.epochs.stop_world(t.id);
            link::goes_along();
            let mut r = self.rules();
            r.group = Some(self.new_rules(me, saved, whole));
            self.turned.store(now, SeqCst);
            (r.me, r.known) = (me, known);
        }
        self.save(None);
        let how = match (whole, new) {
            (true, _) => "",
            (_, true) => " It is new there. All servers have to come before the first of them can lead.",
            _ => " It has to hear from the others what it may have confirmed before.",
        };
        log::note(&format!("This server is {} in a group of {}.{how}", self.members[me].name(), self.members.len()));
    }
    fn lead(&self, t: &mut Thread) {
        let sv = srv();
        let (term, was);
        {
            let _alone = sv.store.epochs.stop_world(t.id);
            link::leave();
            let at = sv.feed.position();
            {
                let mut r = self.rules();
                term = r.group.as_ref().map_or(0, |g| g.term());
                r.past.add(term, at);
            }
            repl::rename(random_name(40));
            sv.feed.want(feed::RAW, false);
            let end = sv.feed.push_plain(t.id, &entry(term));
            {
                let mut r = self.rules();
                if let Some(g) = &mut r.group {
                    g.begun(end);
                }
                was = self.led_by(r.me);
            }
            mirror::leads(t.id);
            sv.gate(gate::REPLICA, false);
            // They come back at once, and hear the new name.
            repl::part_with_all();
        }
        repl::alone_since_now();
        link::changed_roles();
        repl::wake();
        self.goes_on(t, was);
        self.settle();
        log::warn(&format!("This server leads the group now, in term {term}."));
    }

    /// The members of the setting work together.
    fn settle(&self) {
        let names = self.names();
        if self.rules().known != names {
            self.rules().known = names;
            self.save(None);
        }
    }
    fn follow(&self, t: &mut Thread, i: usize) {
        let m = &self.members[i];
        {
            // Nobody else changes the link in a group.
            let mut r = self.rules();
            let term = r.group.as_ref().map_or(0, |g| g.term());
            r.link = (link::next_version(), term, i);
        }
        link::copy_from(t, &m.host, m.port);
        let was = self.led_by(i);
        self.goes_on(t, was);
        self.settle();
        log::note(&format!("{} leads the group. This server follows it.", m.name()));
    }
    /// Nobody leads. True when the clients of this server have to look for the next leader.
    fn wait(&self, t: &mut Thread) -> bool {
        let led = self.rest(t, |_| {});
        if led {
            log::warn("This server does not lead the group any more.");
        } else if let Some(i) = self.last.load(SeqCst).checked_sub(1) {
            self.alive.fetch_and(!(1 << i), SeqCst);
        }
        led && !config::CLUSTER.on()
    }
    /// Follows nobody and does not lead. True when this server led until now.
    fn rest(&self, t: &mut Thread, f: impl FnOnce(&mut Rules)) -> bool {
        let sv = srv();
        let led = !sv.has(gate::REPLICA);
        {
            let _alone = sv.store.epochs.stop_world(t.id);
            link::rest(t);
            repl::part_with_all();
            if self.lack.swap(SOON, SeqCst) == LED {
                self.turned.store(clock::alive_ms(), SeqCst);
            }
            if led {
                self.new_era();
            }
            f(&mut self.rules());
        }
        self.show(&self.rules());
        if led {
            sv.failover.lost_role(t);
            link::unblock(t);
        }
        link::changed_roles();
        led
    }

    // ---- the end of the server

    /// From here on nothing changes in this server, and the others hear nothing from it any more. False when that cannot
    /// be said for sure.
    pub fn close(&self) -> bool {
        if !self.runs.load(SeqCst) {
            return false;
        }
        self.ends.store(CLOSES, SeqCst);
        self.call();
        let until = clock::mono_ms() + 2000;
        while self.ends.load(SeqCst) != CLOSED {
            if clock::mono_ms() > until {
                return false;
            }
            std::thread::sleep(Duration::from_millis(1));
        }
        true
    }
    /// The server goes on after all.
    pub fn reopen(&self) {
        self.ends.store(OPEN, SeqCst);
    }
    /// The data on the disk ends at this place, and with it everything that this server ever confirmed. So after the next
    /// start it can tell for sure what counted.
    pub fn ended(&self, at: u64) {
        self.save(Some(at));
    }
    /// What the thread of the group does while the server ends.
    fn look_at_end(&self, t: &mut Thread) {
        if self.ends.load(SeqCst) != CLOSES {
            return;
        }
        // The rules begin like those of a server that has just started, with everything that is here.
        self.rest(t, |r| {
            r.news.clear();
            if let Some(g) = &r.group {
                let (term, vote, whole) = (g.term(), g.vote(), g.whole());
                r.group = Some(self.new_rules(r.me, Some((term, vote)), whole));
            }
        });
        let _ = self.ends.compare_exchange(CLOSES, CLOSED, SeqCst, SeqCst);
        while self.ends.load(SeqCst) == CLOSED {
            std::thread::sleep(Duration::from_millis(5));
        }
    }
    fn new_rules(&self, me: usize, saved: Option<(u64, Option<usize>)>, whole: bool) -> Group {
        let times = Times { patience: self.patience, beat: (self.patience / 10).max(1) };
        Group::new(me, self.members.len(), random(), times, saved, whole, clock::alive_ms())
    }

    // ---- data from before the group

    /// This server loaded data. `id`: whose history that is, if the data says so.
    pub fn brings(&self, id: Option<&str>) {
        // Files that are the same end with the same sum.
        let sum = || {
            use std::io::{Read, Seek, SeekFrom};
            let mut b = [0; 8];
            let mut f = std::fs::File::open(save::paths().0).ok().filter(|_| !config::APPEND_ONLY.on())?;
            f.seek(SeekFrom::End(-8)).and_then(|_| f.read_exact(&mut b)).ok()?;
            (b != [0; 8]).then(|| text::hex(&b))
        };
        let name = id.map(String::from).or_else(sum).unwrap_or_else(|| random_name(40));
        *self.brought.lock().unwrap() = name;
    }
    /// The first leader decides which data the group has. So nobody votes while two servers bring different data.
    fn agrees(&self, from: usize, theirs: &str) -> bool {
        let mine = self.brought.lock().unwrap().clone();
        if self.rules().past.term() > 0 || mine == NOTHING || mine == theirs {
            return true;
        }
        if theirs != NOTHING {
            self.strange.store(from + 1, SeqCst);
            let now = clock::alive_ms();
            let before = self.warned.load(SeqCst);
            if before == 0 || now > before + 60_000 {
                self.warned.store(now, SeqCst);
                log::warn(&format!(
                    "{} has other data than this server, so nobody can lead this new group yet. Decide whose data it \
                     shall have, and start the other servers without data.",
                    self.members[from].name()
                ));
            }
        }
        false
    }
    /// The data of the leader takes the place of data that this server had before it came to the group. Those files stay,
    /// under another name.
    pub fn puts_aside(&self, name: &str) {
        let own = *self.brought.lock().unwrap() != NOTHING;
        let mut aside = self.aside.lock().unwrap();
        let done = aside.iter().any(|n| n == name);
        if !self.on || !own || done || self.rules().past.term() > 0 || !PathBuf::from(name).exists() {
            return;
        }
        aside.push(name.into());
        let to = format!("{name}.before-group-{}", clock::now_ms());
        match std::fs::rename(name, &to) {
            Ok(()) => log::warn(&format!("The data that this server had before it came to the group is in {to} now.")),
            Err(e) => log::warn(&format!("Cannot give {name} the name {to}: {}", text::os(&e))),
        }
    }

    /// When nobody leads for too long, those who wait hear that, and whoever comes hears it at once.
    fn look_at_leader(&self, t: &mut Thread) {
        if self.lacks() != SOON || clock::alive_ms() < self.turned.load(SeqCst) + 2 * self.patience {
            return;
        }
        {
            let _alone = srv().store.epochs.stop_world(t.id);
            self.lack.store(NONE, SeqCst);
            self.new_era();
        }
        srv().failover.done(t);
        net::resume();
        log::warn(
            "Nobody leads the group: more than half of its servers have to agree. Until then requests get an error.",
        );
    }
    /// This member has everything, and nobody writes any more: it gets the role of this leader. Only the thread of the
    /// group may do that.
    pub fn give(&self, t: &mut Thread, to: usize) {
        // The answers to the last changes go out before.
        net::all_sent(20);
        let mut out = vec![];
        if let Some(g) = &mut self.rules().group {
            g.give(to, clock::alive_ms(), &mut out);
        }
        self.carry_out(t, out);
    }
    /// Whether this thread is the one of the group.
    pub fn is_its(&self, t: &Thread) -> bool {
        t.id == srv().workers + helper::GROUP
    }
    /// The members that this leader hears.
    fn look_at_members(&self, t: &mut Thread) {
        let (now, new) = (clock::alive_ms(), self.turned.load(SeqCst) + self.patience);
        let was = self.alive.load(SeqCst);
        let bits = {
            let r = self.rules();
            let Some(g) = r.group.as_ref().filter(|g| g.leads()) else { return };
            let hears = |i: usize| match g.contact(i).0 {
                // It did not have the time to answer yet.
                0 => now < new && was >> i & 1 != 0,
                stamp => now.saturating_sub(stamp) <= self.patience,
            };
            (0..self.members.len()).filter(|i| *i == r.me || hears(*i)).fold(0, |b, i| b | 1 << i)
        };
        self.sees(t, bits);
    }
    fn carry_out(&self, t: &mut Thread, l: Vec<Do>) {
        let (mut said, mut parts) = (true, false);
        for x in l {
            match x {
                Do::Save => said = self.save(None),
                // A promise that is not on the disk must not go out.
                Do::Send(to, m) if said => {
                    let to = &self.members[to];
                    let mut l = to.out.lock().unwrap();
                    if l.len() == WAITS {
                        l.pop_front();
                    }
                    l.push_back(m);
                    to.bell.notify_one();
                }
                Do::Send(..) => {}
                Do::Lead => self.lead(t),
                Do::Follow(i) => self.follow(t, i),
                Do::Wait => parts |= self.wait(t),
            }
        }
        // The others do not have to wait for this.
        if parts {
            part_with_clients();
        }
    }
    /// Whether what this server confirms survives its end can change with the settings. The file says less before the
    /// server confirms less, and it says more only when everything that was confirmed is kept that well.
    fn look_at_level(&self) {
        let sv = srv();
        let may = match sv.log.whole() {
            true if sv.log.strict() => DISK,
            true => WRITTEN,
            false => MEMORY,
        };
        let (level, said) = (self.level.load(SeqCst), self.said.load(SeqCst));
        if may < said {
            self.said.store(may, SeqCst);
            if !self.save(None) {
                return self.said.store(said, SeqCst);
            }
        }
        if may != level {
            self.level.store(may, SeqCst);
            self.look_at_own();
            sv.log.call();
        }
        let whole = || self.rules().group.as_ref().is_some_and(|g| g.whole());
        if may > self.said.load(SeqCst) && self.own() >= self.told.load(SeqCst) && whole() {
            self.said.store(may, SeqCst);
            if !self.save(None) {
                self.said.store(said, SeqCst);
            }
        }
    }

    // ---- the file

    fn save(&self, end: Option<u64>) -> bool {
        let _one = self.file.lock().unwrap();
        let (term, vote, known) = {
            let r = self.rules();
            let Some(g) = &r.group else { return false };
            (g.term(), g.vote().map_or("-".into(), |i| self.members[i].name()), r.known.join(" "))
        };
        let (level, told, boot) = (self.said.load(SeqCst), self.told.load(SeqCst), boot());
        let mut b = format!("term {term}\nvote {vote}\nmembers {known}\nlevel {level}\ntold {told}\nboot {boot}\n");
        if let Some(at) = end {
            b += &format!("end {at}\n");
        }
        let to = PathBuf::from(FILE);
        let r = save::replace(&to, &PathBuf::from(format!("temp-{FILE}")), |f| {
            f.add(b.as_bytes()).map_err(|e| text::os(&e))
        });
        if self.fails.swap(r.is_err(), SeqCst) != r.is_err() {
            match &r {
                Ok(()) => log::note(&format!("The file {FILE} can be written again.")),
                Err(e) => log::warn(&format!("Cannot write the file {FILE}, so this server cannot vote: {e}")),
            }
        }
        r.is_ok()
    }
    fn load(&self) -> Option<Saved> {
        let l = std::fs::read_to_string(FILE).ok()?;
        let get = |name: &str| l.lines().find_map(|l| l.strip_prefix(name)?.strip_prefix(' '));
        let vote = get("vote").and_then(|v| self.members.iter().position(|m| m.name() == v));
        Some(Saved {
            term: get("term")?.parse().ok()?,
            vote,
            members: get("members")?.split(' ').map(String::from).collect(),
            level: get("level")?.parse().ok()?,
            told: get("told")?.parse().ok()?,
            boot: get("boot")?.into(),
            end: get("end").and_then(|x| x.parse().ok()),
        })
    }
}
const FILE: &str = "densor-group";
struct Saved {
    term: u64,
    vote: Option<usize>,
    members: Vec<String>,
    level: u8,
    /// This much was confirmed for sure when the file was written.
    told: u64,
    boot: String,
    /// The server ended in order, with everything up to this place on its disk.
    end: Option<u64>,
}
/// Another one after each start of the machine.
fn boot() -> String {
    std::fs::read_to_string("/proc/sys/kernel/random/boot_id").map_or("?".into(), |s| s.trim().into())
}

/// Who spoke to the leader would get older data here from now on, and nothing would tell: see `Hold::touch`. Those who are
/// quiet hear at once that they have to come back. Who waits with a command gets an answer to it, and who listens for
/// the next leader hears about it.
fn part_with_clients() {
    let sv = srv();
    let listens = crate::cmd::pubsub::readers(b"+switch-master");
    let other = |i: &Info| match i.cmd.load(Relaxed) {
        0 => true,
        n => sv.table.all[n as usize - 1].name != "group|hear",
    };
    let goes = |i: &Info| other(i) && !i.paused.load(SeqCst) && !listens.contains(&i.id);
    sv.all_clients().iter().filter(|i| goes(i)).for_each(|i| repl::end(i));
}
/// What the head of a file with data says about the leaders that wrote it.
pub fn of_head(k: &[u8], v: &[u8]) -> Option<Past> {
    (k == HEAD.as_bytes()).then(|| std::str::from_utf8(v).ok().and_then(Past::from_text)).flatten()
}
/// The data that is loaded belongs to such a file, or follows such a line in a log.
pub fn read_head(k: &[u8], v: &[u8]) {
    if let Some(p) = of_head(k, v) {
        srv().group.read(p);
    }
}
pub fn read_line(l: &[u8]) {
    if let Some(x) = l.strip_prefix(LINE.as_bytes()) {
        let past = std::str::from_utf8(x).ok().and_then(|x| Past::from_text(x.trim()));
        srv().group.read(past.unwrap_or_default());
    }
}

// ---- the start

/// Servers may join and leave between two starts, as long as any two halves of the groups before and after have a server
/// in common that knows all changes.
fn fits(before: &[String], now: &[String]) -> bool {
    let most = |n: usize| n / 2 + 1;
    let gone = before.iter().filter(|m| !now.contains(m)).count();
    most(before.len()) + most(now.len()) > before.len() && gone < most(before.len())
}
/// Nothing is loaded yet.
pub fn at_start() -> Result<(), String> {
    let sv = srv();
    if !sv.group.on {
        return Ok(());
    }
    for name in ["replicaof", "takeover"] {
        if !sv.config.text(name).is_empty() {
            return Err(format!("a server in a group cannot have the setting '{name}'"));
        }
    }
    if let Some(f) = sv.group.load()
        && !fits(&f.members, &sv.group.names())
    {
        return Err(format!(
            "the group had the servers {} until now. With this many changes at once it could lose data: add, remove or \
             replace one server, start the group, and then the next one. If the data here is of no use any more, delete \
             the file {FILE} and the data.",
            f.members.join(" ")
        ));
    }
    // Until the group has a leader nobody can write here.
    sv.gate(gate::REPLICA, true);
    Ok(())
}
/// The data is here.
pub fn start() {
    if srv().group.on {
        memory::thread("group", work);
    }
}
/// Which of the members this server is.
fn find() -> Option<usize> {
    let sv = srv();
    let l = &sv.group.members;
    let (ip, port) = link::announced();
    if let Some(i) = l.iter().position(|m| m.port == port && m.host.eq_ignore_ascii_case(&ip)) {
        return Some(i);
    }
    let ports = [port, sv.config.num("port") as u16, sv.config.num("tls-port") as u16];
    // Only an address of this machine can be used here.
    let here = |m: &Member| {
        let mut l = (&m.host[..], m.port).to_socket_addrs().into_iter().flatten();
        l.any(|a| UdpSocket::bind((a.ip(), 0)).is_ok())
    };
    let mut l = l.iter().enumerate().filter(|(_, m)| ports.contains(&m.port) && here(m)).map(|x| x.0);
    l.next().filter(|_| l.next().is_none())
}
fn work() {
    let sv = srv();
    let (g, me) = (&sv.group, sv.workers + helper::GROUP);
    let mail = &sv.mail[me];
    let mut t = Thread::new(me);
    t.quiet = true;
    g.turned.store(clock::alive_ms(), SeqCst);
    g.runs.store(true, SeqCst);
    let mut tries = 0;
    let number = loop {
        if let Some(i) = find() {
            break i;
        }
        if tries % 60 == 4 {
            log::warn(
                "This server does not find itself among the addresses in the setting 'group'. If they are right, give its \
                 own with replica-announce-ip and replica-announce-port.",
            );
        }
        tries += 1;
        g.look_at_leader(&mut t);
        for _ in 0..50 {
            g.look_at_end(&mut t);
            std::thread::sleep(Duration::from_millis(10));
        }
    };
    g.begin(&mut t, number);
    for i in (0..g.members.len()).filter(|i| *i != number) {
        memory::thread(&format!("group-{i}"), move || sends(i));
    }
    // When the others last heard what is safe.
    let mut beat = 0;
    loop {
        // One message after the other, each with all that follows from it.
        loop {
            let (mut out, mut sees) = (vec![], None);
            {
                let mut r = g.rules();
                let Some((from, m, extra)) = r.news.pop_front() else { break };
                let (log, now) = (r.log(), clock::alive_ms());
                let x = r.group.as_mut().expect("the rules");
                x.hear(from, &m, now, log, &mut out);
                if x.leader() == Some(from) && x.term() == m.term {
                    sees = extra;
                }
                g.show(&r);
            }
            g.carry_out(&mut t, out);
            if let Some((alive, word)) = sees {
                g.sees(&mut t, alive);
                word.iter().for_each(|w| mirror::hears(w));
            }
        }
        let (mut out, next) = (vec![], {
            let r = g.rules();
            r.group.as_ref().map_or(0, |g| g.next())
        });
        let now = clock::alive_ms();
        let soon = g.news.load(SeqCst);
        if now >= next || soon && now >= beat + QUICK {
            g.news.store(false, SeqCst);
            beat = now;
            let mut r = g.rules();
            let log = r.log();
            let x = r.group.as_mut().expect("the rules");
            if soon {
                x.soon(now);
            }
            x.tick(now, log, &mut out);
            g.show(&r);
        }
        g.carry_out(&mut t, out);
        g.look_at_end(&mut t);
        g.look_at_members(&mut t);
        g.look_at_leader(&mut t);
        sv.failover.look(&mut t);
        g.look_at_level();
        let next = g.rules().group.as_ref().map_or(0, |g| g.next());
        let next = if g.news.load(SeqCst) { next.min(beat + QUICK) } else { next };
        mail.poll(-1, 0, next.saturating_sub(clock::alive_ms()).min(100) as i32);
        mail.take();
    }
}

// ---- messages

/// The common message can be decoded without the sender's local state.
fn fields(m: &Message) -> Vec<String> {
    let n = |b: bool| (b as u8).to_string();
    let mut words = Vec::with_capacity(9);
    words.extend([m.term, m.from_run, m.to_run].map(|x| x.to_string()));
    match &m.say {
        Say::Ask { trial, order, last } => {
            words.extend(["ask".into(), n(*trial), n(*order), last.term.to_string(), last.at.to_string()]);
        }
        Say::Vote { trial, yes, whole } => words.extend(["vote".into(), n(*trial), n(*yes), n(*whole)]),
        Say::Beat { stamp, at, safe } => {
            words.extend(["beat".into(), stamp.to_string(), at.to_string(), safe.to_string()]);
        }
        Say::Heard { stamp } => words.extend(["heard".into(), stamp.to_string()]),
        Say::Yield => words.push("yield".into()),
        Say::Hello => words.push("hello".into()),
    }
    words
}
fn words(m: &Message) -> Vec<String> {
    let mut words = fields(m);
    match m.say {
        Say::Ask { .. } => words.push(srv().group.brought.lock().unwrap().clone()),
        Say::Beat { .. } => {
            words.push(srv().group.alive.load(SeqCst).to_string());
            words.extend(mirror::word());
        }
        _ => {}
    }
    words
}
fn message(a: Args) -> Option<Message> {
    let n = |i: usize| std::str::from_utf8(a.get(i)?).ok()?.parse::<u64>().ok();
    let yes = |i: usize| n(i).map(|x| x != 0);
    let say = match *a.get(3)? {
        b"ask" => Say::Ask { trial: yes(4)?, order: yes(5)?, last: Place { term: n(6)?, at: n(7)? } },
        b"vote" => Say::Vote { trial: yes(4)?, yes: yes(5)?, whole: yes(6)? },
        b"beat" => Say::Beat { stamp: n(4)?, at: n(5)?, safe: n(6)? },
        b"heard" => Say::Heard { stamp: n(4)? },
        b"yield" => Say::Yield,
        b"hello" => Say::Hello,
        _ => return None,
    };
    Some(Message { term: n(0)?, from_run: n(1)?, to_run: n(2)?, say })
}
/// Sends messages to one member, for ever.
fn sends(i: usize) {
    let sv = srv();
    let (g, m) = (&sv.group, &sv.group.members[i]);
    let me = g.rules().me.to_string();
    let wait = Duration::from_millis(g.patience);
    let (mut wire, mut told): (Option<Wire>, String) = (None, String::new());
    // The address for clients that the other one knows, and when to look again whether it is still the same.
    let (mut said, mut again) = (String::new(), 0);
    loop {
        let l: Vec<Message> = {
            let l = m.out.lock().unwrap();
            m.bell.wait_while(l, |l| l.is_empty()).unwrap().drain(..).collect()
        };
        let (mut b, mut n) = (vec![], l.len());
        let mut put = |w: &[String]| {
            let head = [&b"GROUP"[..], b"HEAR", g.list.as_bytes(), me.as_bytes()];
            encode(&mut b, &head.into_iter().chain(w.iter().map(|w| w.as_bytes())).collect::<Vec<_>>());
        };
        l.iter().for_each(|x| put(&words(x)));
        let now = clock::alive_ms();
        if wire.is_none() || now >= again {
            again = now + 1000;
            let own = Address::for_primary();
            if wire.is_none() || own != said {
                put(&["address".into(), own.clone()]);
                (said, n) = (own, n + 1);
            }
        }
        let used = wire.is_some();
        let mut r = go(&mut wire, m, &b, n, wait);
        if r.is_err() && used {
            // The connection may have ended long ago, and there may be a new server at the other end.
            (said, again) = (String::new(), 0);
            r = go(&mut wire, m, &b, n, wait);
        }
        let e = r.err().unwrap_or_default();
        if e != told {
            match e.is_empty() {
                true => log::note(&format!("The group reaches {} again.", m.name())),
                false => log::warn(&format!("The group does not reach {}: {e}", m.name())),
            }
            told = e;
        }
        if wire.is_none() {
            std::thread::sleep(Duration::from_millis(20));
        }
    }
}
fn go(wire: &mut Option<Wire>, m: &Member, b: &[u8], n: usize, wait: Duration) -> Result<(), String> {
    let sv = srv();
    let mut w = match wire.take() {
        Some(w) => w,
        None => {
            let tls = sv.config.on("tls-replication");
            let mut w = Wire::to(&m.host, m.port, wait, tls).map_err(|e| text::os(&e))?;
            let (user, password) = (sv.config.text("primaryuser"), sv.config.text("primaryauth"));
            if !password.is_empty() {
                let mut b = vec![];
                match user.is_empty() {
                    true => encode(&mut b, &[b"AUTH", password.as_bytes()]),
                    false => encode(&mut b, &[b"AUTH", user.as_bytes(), password.as_bytes()]),
                }
                answers(&mut w, &b, 1, wait)?;
            }
            w
        }
    };
    let r = answers(&mut w, b, n, wait);
    if r.is_ok() {
        *wire = Some(w);
    }
    r
}
fn answers(w: &mut Wire, b: &[u8], n: usize, wait: Duration) -> Result<(), String> {
    w.send(b, wait).map_err(|e| text::os(&e))?;
    let mut r = Ok(());
    for _ in 0..n {
        if let Answer::Error(e) = w.answer().map_err(|e| text::os(&e))? {
            r = Err(e);
        }
    }
    r
}
/// GROUP HEAR: another member says something.
pub fn hear(c: &mut Ctx, a: Args) -> Res {
    let g = &c.sv.group;
    if !g.on || a[2] != g.list.as_bytes() {
        return Err("ERR The setting 'group' differs between these servers".into());
    }
    let from = text::int(a[3]).and_then(|n| usize::try_from(n).ok()).filter(|n| *n < g.members.len());
    const ODD: &str = "ERR Invalid message in GROUP HEAR";
    let from = from.ok_or(ODD)?;
    if a[4] == b"address" {
        *g.members[from].told.lock().unwrap() = Some(a.get(5).and_then(|l| Address::read(l)).ok_or(ODD)?);
        c.out.ok();
        return Ok(());
    }
    let m = message(&a[4..]).ok_or(ODD)?;
    if let Say::Ask { last, .. } = &m.say
        && last.term == 0
        && !g.agrees(from, a.get(12).and_then(|b| std::str::from_utf8(b).ok()).ok_or(ODD)?)
    {
        // As if the question never came.
        c.out.ok();
        return Ok(());
    }
    let alive = a.get(11).filter(|_| matches!(m.say, Say::Beat { .. })).and_then(|b| text::int(b));
    let extra = alive.map(|n| (n as u32, a.get(12).map(|b| b.to_vec())));
    {
        let mut r = g.rules();
        // Until the data is here there is nobody who could answer.
        if r.group.is_some() {
            if r.news.len() == WAITS * g.members.len() {
                r.news.pop_front();
            }
            r.news.push_back((from, m, extra));
        }
    }
    g.call();
    c.out.ok();
    Ok(())
}
/// GROUP INFO.
pub fn info() -> Vec<(String, String)> {
    let g = &srv().group;
    let mut l = vec![];
    let mut f = |k: &str, v: String| l.push((k.to_string(), v));
    f("group_enabled", (g.on as u8).to_string());
    if !g.on {
        return l;
    }
    let (r, now) = (g.rules(), clock::alive_ms());
    f("group_members", g.members.len().to_string());
    let Some(x) = &r.group else {
        f("group_role", "loading".into());
        return l;
    };
    let role = match x.leader() {
        _ if x.leads() => "leader",
        Some(_) => "follower",
        None => "waits",
    };
    f("group_role", role.into());
    f("group_self", g.members[r.me].name());
    f("group_leader", x.leader().map_or(String::new(), |i| g.members[i].name()));
    f("group_term", x.term().to_string());
    f("group_whole", (x.whole() as u8).to_string());
    f("group_offset", srv().feed.position().to_string());
    f("group_safe_offset", x.safe().to_string());
    let level = ["memory", "file", "disk"][g.level.load(SeqCst).min(DISK) as usize];
    f("group_confirms_from", level.into());
    f("group_patience", g.patience.to_string());
    if let Some(i) = g.strange.load(SeqCst).checked_sub(1) {
        f("group_other_data_at", g.members[i].name());
    }
    if x.leads() {
        f("group_lease_ms", x.lease().saturating_sub(now).to_string());
        for (i, m) in g.members.iter().enumerate().filter(|m| m.0 != r.me) {
            let (stamp, held) = x.contact(i);
            let ago = if stamp == 0 { -1 } else { now.saturating_sub(stamp) as i64 };
            f(&format!("group_member{i}"), format!("name={},offset={held},heard_ms_ago={ago}", m.name()));
        }
    }
    l
}

/// A receiver reads every field of an election message, including offsets above the signed range.
#[test]
fn group_message_fields_round_trip() {
    let mut seed = 991_757u64;
    let mut next = || {
        seed = seed.wrapping_mul(6364136223846793005).wrapping_add(1);
        seed
    };
    for term in [0, 1, i64::MAX as u64, u64::MAX].into_iter().chain((0..512).map(|_| next())) {
        let (from_run, to_run) = (term.rotate_left(17), term.rotate_right(11));
        let last = Place { term: from_run, at: to_run };
        let trial = term & 1 != 0;
        let order = term & 2 != 0;
        for say in [
            Say::Ask { trial, order, last },
            Say::Vote { trial, yes: order, whole: term & 4 != 0 },
            Say::Beat { stamp: from_run, at: to_run, safe: term },
            Say::Heard { stamp: to_run },
            Say::Hello,
            Say::Yield,
        ] {
            let m = Message { term, from_run, to_run, say };
            let fields = fields(&m);
            let args: Vec<_> = fields.iter().map(String::as_bytes).collect();
            for n in 0..args.len() {
                assert!(message(&args[..n]).is_none());
            }
            assert_eq!(message(&args).as_ref(), Some(&m));
        }
    }
}
