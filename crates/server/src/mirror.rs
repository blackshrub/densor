//! Mirror Back: after a move the servers that this one came from, one or all primaries of a cluster, get every change, so
//! that the way back is a change of the address. A thread reads the stream of changes and passes each command on as it is.
//! Whenever that could go wrong (a connection that broke, an error for an answer, keys in two slots, a server that is too
//! slow) it only notes the names of the keys, and sends later what they are then: the whole value, or UNLINK. So nothing
//! is lost and nothing counts twice.
use crate::command::{Command, Place, flag};
use crate::exec::{Args, Thread};
use crate::feed::{self, Bell, Reader};
use crate::migrate::{Answer, Wire};
use crate::resp::{Limits, Parsed, encode, parse};
use crate::server::{gate, helper, srv};
use crate::takeover::{self, Address, Parts};
use crate::{clock, cmd, log, memory, repl, rewrite, script, text};
use densor_store::db::slot;
use densor_store::value::View;
use std::collections::{BTreeSet, HashMap, HashSet, VecDeque};
use std::io::{Error, ErrorKind};
use std::ops::Bound::{Excluded, Unbounded};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering::*};
use std::sync::mpsc::{Receiver, Sender, channel};
use std::sync::{Arc, Condvar, LazyLock, Mutex};
use std::time::{Duration, Instant};

/// Commands go on as they are until so many bytes wait for one server. What changes after that goes whole, and once.
const WINDOW: usize = 4 << 20;
/// So many bytes of whole values are made before the server wants them.
const AHEAD: usize = 1 << 20;
/// So much is sent before its answers are read.
const PART: usize = 1 << 20;
/// Bytes of the stream that are looked at in one round, and how far this may fall behind before it starts afresh.
const CHUNK: usize = 256 << 10;
const FAR: u64 = 256 << 20;
/// Keys of a copy that wait for one server.
const LISTED: usize = 4096;
/// Names that wait for one server, in bytes. When there are more, all its keys go there again. What one takes besides
/// its letters.
const NAMES: usize = 64 << 20;
const NAME: usize = 64;
/// In its last seconds a key goes whole when a command reads it for another one or makes it live longer: that may arrive
/// there when the key is gone. What takes longer than half of this counts as too late.
const LAST: u64 = 10_000;
const SECOND: Duration = Duration::from_secs(1);

/// Number of the database, and key.
type Name = (usize, Vec<u8>);

/// Rings when the stream has something new, or another thread of this file.
static BELL: LazyLock<Bell> = LazyLock::new(Bell::default);
static NEWS: AtomicBool = AtomicBool::new(false);
/// The thread is there.
static RUNS: AtomicBool = AtomicBool::new(false);
/// The servers of the cluster, for the case that those of the setting are gone.
static KNOWN: Mutex<Vec<Address>> = Mutex::new(vec![]);
/// Keys that the take-over brings right now: they are there already.
static COMING: LazyLock<Mutex<HashSet<Name>>> = LazyLock::new(Default::default);
/// Keys in their last seconds, when they end, and how many these are.
static ENDING: LazyLock<Mutex<HashMap<Name, u64>>> = LazyLock::new(Default::default);
static ENDINGS: AtomicUsize = AtomicUsize::new(0);
/// By how much the clock of a server there is ahead of this one.
static CLOCK: AtomicU64 = AtomicU64::new(0);
static SHOWN: Mutex<Shown> =
    Mutex::new(Shown { state: "connecting", waiting: 0, refused: 0, trouble: String::new(), reader: None });

/// What INFO tells.
struct Shown {
    state: &'static str,
    waiting: u64,
    refused: u64,
    trouble: String,
    reader: Option<Arc<Reader>>,
}

// ---- what the others call

pub fn addresses(v: &str) -> Result<Vec<Address>, String> {
    takeover::addresses(v).ok_or_else(|| "it has the form HOST:PORT, or HOST:PORT,HOST:PORT for a cluster".into())
}
/// The data is loaded, and no client was served yet: whatever changes from here on is in the stream.
pub fn start() -> Result<(), String> {
    let sv = srv();
    let to = sv.config.text("mirror");
    if to.is_empty() {
        return Ok(());
    }
    addresses(&to)?;
    RUNS.store(true, SeqCst);
    let first = (!sv.has(gate::REPLICA)).then(|| reader(sv.workers + helper::MIRROR));
    drop(memory::thread("mirror", || run(first)));
    Ok(())
}
/// The setting has another value.
pub fn adjust() -> Result<(), String> {
    let to = srv().config.text("mirror");
    if !to.is_empty() {
        addresses(&to)?;
        if !RUNS.swap(true, SeqCst) {
            drop(memory::thread("mirror", || run(None)));
        }
    }
    Ok(())
}
#[inline]
pub fn on() -> bool {
    srv().feed.wanted(feed::MIRROR)
}
/// Something new is in the stream.
#[inline]
pub fn wake() {
    if on() {
        BELL.ring();
    }
}
/// The take-over is about to put this key into its place. Its lock is held.
pub fn comes(db: usize, key: &[u8]) {
    if on() {
        COMING.lock().unwrap().insert((db, key.to_vec()));
    }
}
/// Whether a command may read a key for another one, or make it live longer. Those below do neither.
pub fn careful(c: &Command) -> bool {
    const HARMLESS: [&str; 20] = [
        "set", "setex", "psetex", "incr", "incrby", "decr", "decrby", "append", "hset", "hincrby", "hdel", "lpush",
        "rpush", "lpop", "rpop", "sadd", "srem", "zadd", "zincrby", "zrem",
    ];
    !HARMLESS.contains(&c.real())
}
/// Such a command is about to use a key that ends then. Its lock is held.
pub fn last_seconds(db: usize, key: &[u8], end: u64, now: u64) {
    if end != 0 && end < now + LAST + CLOCK.load(Relaxed) {
        let mut l = ENDING.lock().unwrap();
        l.insert((db, key.to_vec()), end);
        ENDINGS.store(l.len(), SeqCst);
    }
}
/// State, keys that did not arrive yet, keys that were refused, and what was last in the way.
pub fn info() -> Option<(&'static str, u64, u64, String)> {
    if srv().config.text("mirror").is_empty() {
        return None;
    }
    let s = SHOWN.lock().unwrap();
    // The place of the reader moves after the number of keys was written down.
    let behind = s.reader.as_ref().is_some_and(|r| r.at() < srv().feed.position());
    Some((s.state, s.waiting + behind as u64, s.refused, s.trouble.clone()))
}
/// Changes are on their way, and will arrive soon.
pub fn behind() -> bool {
    info().is_some_and(|x| x.0 == "following" && x.1 > 0)
}

// ---- one server

/// Commands that belong together.
struct Sent {
    /// The keys, those that change first, and how many these are.
    names: Vec<Name>,
    writes: usize,
    answers: u32,
    /// How it looks when it goes on as it is. None: a whole value.
    form: Option<Form>,
}
#[derive(Clone, Copy, PartialEq, Eq, Hash)]
struct Form {
    name: &'static str,
    args: usize,
    /// It reads one key for another one, or makes a key live longer: it has to be in time, and come after all others.
    careful: bool,
}
impl Sent {
    fn changed(mut self) -> Vec<Name> {
        self.names.truncate(self.writes);
        self.names
    }
}
#[derive(Default)]
struct Batch {
    bytes: Vec<u8>,
    list: Vec<Sent>,
    /// Lengths of parts that are sent one after the other, and how many answers each has.
    parts: Vec<(usize, u32)>,
    /// Its commands are not older than this.
    since: u64,
    /// So many messages of this server were known when it was made.
    heard: u64,
}
impl Batch {
    /// Another command or more ends at the end of the bytes, which began at `from`.
    fn part(&mut self, from: usize, answers: u32) {
        let len = self.bytes.len() - from;
        match self.parts.last_mut() {
            Some(p) if p.0 + len <= PART => *p = (p.0 + len, p.1 + answers),
            _ => self.parts.push((len, answers)),
        }
    }
    fn add(&mut self, b: Batch) {
        if self.list.is_empty() {
            *self = b;
            return;
        }
        self.bytes.extend_from_slice(&b.bytes);
        self.list.extend(b.list);
        self.parts.extend(b.parts);
    }
    fn lost(self) -> Lost {
        self.list.into_iter().collect()
    }
}
/// Keys nobody knows about, and whether that is true for all of the server.
#[derive(Default)]
struct Lost {
    names: Vec<Name>,
    all: bool,
}
impl FromIterator<Sent> for Lost {
    fn from_iter<T: IntoIterator<Item = Sent>>(l: T) -> Lost {
        let mut o = Lost::default();
        for s in l {
            o.all |= s.names.is_empty();
            o.names.extend(s.changed());
        }
        o
    }
}
#[derive(Default)]
struct Work {
    /// Another one with every connection.
    turn: u64,
    next: Batch,
    /// So many are under way.
    busy: usize,
    /// The connection shall begin anew.
    again: bool,
    end: bool,
}
enum News {
    /// The server answers: the number of the connection, how many databases it has, which run of it this is, its keys.
    Up {
        turn: u64,
        dbs: usize,
        run: String,
        keys: u64,
    },
    /// It does not any more, and why.
    Down(String, Lost),
    Refused(Sent, String),
    /// These may be wrong now.
    Spoiled(Vec<Name>),
    /// Keys that it has.
    There(Vec<Name>),
    /// That was all of them, or why not.
    Seen(Result<(), String>),
    /// The servers of the cluster. None: it is one server.
    Map(Result<Option<Parts>, String>),
}
type Tell = Sender<(u64, News)>;
fn tell(to: &Tell, id: u64, n: News) {
    let _ = to.send((id, n));
    NEWS.store(true, SeqCst);
    BELL.ring();
}
/// What the thread that reads the stream and the one that talks to a server have in common.
struct Line {
    id: u64,
    to: Address,
    tell: Tell,
    work: Mutex<Work>,
    bell: Condvar,
}
/// Keys that are wrong there until their value comes, and the number of the message that told so.
type Bad = HashMap<Name, u64>;
impl Line {
    fn ended(&self) -> bool {
        self.work.lock().unwrap().end
    }
    fn ask(&self, f: impl FnOnce(&mut Work)) {
        f(&mut self.work.lock().unwrap());
        self.bell.notify_all();
    }
    fn news(&self, n: News) {
        tell(&self.tell, self.id, n);
    }
    fn run(&self) {
        let (mut had, mut pause) = ((String::new(), 0), SECOND / 100);
        loop {
            let start = Instant::now();
            let (why, mut lost) = match self.open(&mut had) {
                Ok((w, up)) => {
                    self.news(up);
                    self.serve(w)
                }
                Err(e) => (e.to_string(), Lost::default()),
            };
            // One that worked for a while is tried again at once, others after longer and longer pauses.
            pause = if start.elapsed() > SECOND { SECOND / 100 } else { (pause * 2).min(SECOND) };
            let mut w = self.work.lock().unwrap();
            w.turn += 1;
            let rest = std::mem::take(&mut w.next).lost();
            lost.names.extend(rest.names);
            lost.all |= rest.all;
            // Whoever counts what is on its way finds these keys in one place or the other.
            self.news(News::Down(why, lost));
            (w.busy, w.again) = (0, false);
            if self.bell.wait_timeout_while(w, pause, |w| !w.end).unwrap().0.end {
                return;
            }
        }
    }
    /// `had`: which run of the server the last connection went to, and its number there.
    fn open(&self, had: &mut (String, i64)) -> Result<(Wire, News), Error> {
        let mut w = takeover::open_one(&self.to)?;
        let Answer::Bulk(b) = takeover::ask(&mut w, &[b"INFO"])? else { return Err(ErrorKind::InvalidData.into()) };
        let (mut run, mut keys) = (String::new(), 0);
        for l in text::lossy(&b).lines() {
            match l.trim().split_once(':') {
                // It would look as if it had no keys.
                Some(("loading" | "async_loading", "1")) => return Err(Error::other("it still loads its data")),
                Some(("role", "slave")) => return Err(Error::other("it follows another server")),
                Some(("run_id", v)) if v == srv().run_id => return Err(Error::other("it is this server")),
                Some(("run_id", v)) => run = v.into(),
                Some((n, v)) if n.starts_with("db") => {
                    let n = v.strip_prefix("keys=").and_then(|v| v.split(',').next());
                    keys += n.and_then(|n| n.parse::<u64>().ok()).unwrap_or(0);
                }
                _ => {}
            }
        }
        // What the last connection sent may still wait there. It must not run after what comes now.
        let id = had.1.to_string();
        if had.1 > 0 && had.0 == run && !run.is_empty() {
            match takeover::ask(&mut w, &[b"CLIENT", b"KILL", b"ID", id.as_bytes()]) {
                Err(e) if e.kind() != ErrorKind::Other => return Err(e),
                _ => {}
            }
        }
        *had = (run.clone(), if let Ok(Answer::Int(n)) = takeover::ask(&mut w, &[b"CLIENT", b"ID"]) { n } else { 0 });
        // A command for a database that is not there would go to the one before.
        let (mut dbs, mut most) = (1, srv().store.dbs());
        while dbs < most {
            let n = (dbs + most) / 2;
            match takeover::ask(&mut w, &[b"SELECT", n.to_string().as_bytes()]) {
                Ok(_) => dbs = n + 1,
                Err(e) if e.kind() == ErrorKind::Other => most = n,
                Err(e) => return Err(e),
            }
        }
        takeover::ask(&mut w, &[b"SELECT", b"0"])?;
        if let Ok(Answer::List(l)) = takeover::ask(&mut w, &[b"TIME"])
            && let Some(Answer::Bulk(s)) = l.first()
        {
            let there = text::int(s).unwrap_or(0) as u64 * 1000 + 1000;
            CLOCK.fetch_max(there.saturating_sub(clock::now_ms()), Relaxed);
        }
        let turn = self.work.lock().unwrap().turn;
        Ok((w, News::Up { turn, dbs, run, keys }))
    }
    /// Sends what comes, one batch after the other. Returns why it ended, and the keys nobody knows about.
    fn serve(&self, mut w: Wire) -> (String, Lost) {
        let (mut bad, mut told) = (Bad::new(), 0);
        loop {
            let idle = |x: &mut Work| x.next.list.is_empty() && !x.end && !x.again;
            let mut x = self.bell.wait_timeout_while(self.work.lock().unwrap(), SECOND, idle).unwrap().0;
            if x.end || x.again {
                return (String::new(), Lost::default());
            }
            let b = std::mem::take(&mut x.next);
            x.busy = b.list.len();
            drop(x);
            if b.list.is_empty() {
                // One that is gone is noticed before somebody needs it.
                if let Err(e) = takeover::ask(&mut w, &[b"PING"]) {
                    return (e.to_string(), Lost::default());
                }
                continue;
            }
            bad.retain(|_, n| *n > b.heard);
            if let Err((e, lost)) = self.batch(&mut w, b, &mut bad, &mut told) {
                return (e.to_string(), lost);
            }
            self.work.lock().unwrap().busy = 0;
            NEWS.store(true, SeqCst);
            BELL.ring();
        }
    }
    fn batch(&self, w: &mut Wire, b: Batch, bad: &mut Bad, told: &mut u64) -> Result<(), (Error, Lost)> {
        let (mut at, mut left) = (0, b.list.into_iter());
        let mut one = left.next();
        let (mut open, mut why) = (one.as_ref().map_or(0, |s| s.answers), None);
        for (len, answers) in b.parts {
            let mut r = w.send(&b.bytes[at..at + len], takeover::wait());
            at += len;
            for _ in 0..answers {
                match r.and_then(|()| w.answer()) {
                    Ok(Answer::Error(e)) => why = why.or(Some(e)),
                    Ok(_) => {}
                    Err(e) => return Err((e, one.into_iter().chain(left).collect())),
                }
                r = Ok(());
                open -= 1;
                if open > 0 {
                    continue;
                }
                let s = one.take().unwrap();
                let careful = s.form.is_some_and(|f| f.careful);
                let spoiled = || careful && s.names.iter().any(|k| bad.contains_key(k));
                // It may have found keys gone that were still there when it ran here.
                let late = || careful && clock::mono_ms() > b.since + LAST / 2;
                if why.is_some() || spoiled() || late() {
                    *told += 1;
                    bad.extend(s.names[..s.writes].iter().map(|k| (k.clone(), *told)));
                    self.news(match why.take() {
                        Some(e) => News::Refused(s, e),
                        None => News::Spoiled(s.changed()),
                    });
                }
                one = left.next();
                open = one.as_ref().map_or(0, |s| s.answers);
            }
        }
        Ok(())
    }
    /// Tells the names of all its keys, not faster than somebody listens.
    fn list(&self, dbs: usize, unread: &AtomicUsize) -> Result<(), Error> {
        let mut w = takeover::open_one(&self.to)?;
        for db in 0..dbs {
            takeover::ask(&mut w, &[b"SELECT", db.to_string().as_bytes()])?;
            let mut cursor = b"0".to_vec();
            loop {
                let Answer::List(mut l) = takeover::ask(&mut w, &[b"SCAN", &cursor, b"COUNT", b"1000"])? else {
                    return Err(ErrorKind::InvalidData.into());
                };
                let (Some(Answer::List(keys)), Some(Answer::Bulk(next))) = (l.pop(), l.pop()) else {
                    return Err(ErrorKind::InvalidData.into());
                };
                let name = |k| if let Answer::Bulk(k) = k { Some((db, k)) } else { None };
                unread.fetch_add(1, SeqCst);
                self.news(News::There(keys.into_iter().filter_map(name).collect()));
                while unread.load(SeqCst) > 4 && !self.ended() {
                    std::thread::sleep(Duration::from_millis(1));
                }
                if self.ended() || next == b"0" {
                    break;
                }
                cursor = next;
            }
        }
        Ok(())
    }
}

#[derive(PartialEq, Clone, Copy)]
enum Copy {
    /// It has everything, except for the keys that are noted.
    No,
    /// All keys go there as soon as that is possible, and what is only there goes away.
    Wanted,
    /// First it tells what it has. A key that is not here goes away before one of that name can come.
    Lists,
    Runs,
}
/// One server as the thread sees it that reads the stream.
struct Node {
    line: Arc<Line>,
    up: bool,
    turn: u64,
    run: String,
    keys: u64,
    dbs: usize,
    copy: Copy,
    /// It started again, or something else did at its address: that shows in the names of its keys.
    doubt: bool,
    /// Keys that go whole, in the order of their names: everyone has its turn.
    noted: BTreeSet<Name>,
    last: Option<Name>,
    bytes: usize,
    /// What this round adds, and the database of its last command.
    out: Batch,
    db: usize,
    /// So many bytes were waiting at the last look, and so many commands had no answer.
    ahead: usize,
    open: usize,
    /// Nothing goes there before this time.
    rest: u64,
    /// So many messages came from there.
    heard: u64,
    /// How often it refused commands of a form.
    foreign: HashMap<Form, u32>,
    /// Its keys are being listed: parts that nobody looked at yet.
    seen: Option<Arc<AtomicUsize>>,
}
impl Node {
    fn name(&self) -> String {
        format!("{}:{}", self.line.to.0, self.line.to.1)
    }
    fn note(&mut self, name: Name) {
        let size = name.1.len() + NAME;
        if self.noted.insert(name) {
            self.bytes += size;
        }
    }
    /// All its data goes there again, and why.
    fn again(&mut self, why: &str) {
        if self.copy != Copy::Wanted {
            log::note(&format!("{} needs all data: {why}", self.name()));
        }
        self.copy = Copy::Wanted;
        self.noted.clear();
        self.bytes = 0;
    }
    fn next(&mut self) -> Option<Name> {
        let after = self.last.as_ref().and_then(|l| self.noted.range::<Name, _>((Excluded(l), Unbounded)).next());
        let x = after.or_else(|| self.noted.first())?.clone();
        self.noted.remove(&x);
        self.bytes -= x.1.len() + NAME;
        self.last = Some(x.clone());
        Some(x)
    }
    /// Whether it takes commands now.
    fn ready(&self, now: u64) -> bool {
        self.up && self.copy != Copy::Wanted && now >= self.rest
    }
    /// Adds commands: where each ends in `b`.
    fn put(&mut self, db: usize, sent: Sent, b: &[u8], ends: &[usize], since: u64) {
        let o = &mut self.out;
        if o.list.is_empty() {
            (o.since, o.heard) = (since, self.heard);
        }
        let mut sent = sent;
        if self.db != db {
            let from = o.bytes.len();
            encode(&mut o.bytes, &[b"SELECT", db.to_string().as_bytes()]);
            o.part(from, 1);
            sent.answers += 1;
            self.db = db;
        }
        let mut at = 0;
        for end in ends {
            let from = o.bytes.len();
            o.bytes.extend_from_slice(&b[at..*end]);
            o.part(from, 1);
            at = *end;
        }
        o.list.push(sent);
    }
}

// ---- the thread that reads the stream

/// A new reader of the stream from here on. `me` is the thread that calls, or one that is not there yet.
fn reader(me: usize) -> Arc<Reader> {
    let sv = srv();
    let _alone = sv.store.epochs.stop_world(me);
    repl::want(feed::MIRROR);
    sv.feed.reader(None).expect("the place is the next one")
}
fn end_reader(me: usize, r: &Arc<Reader>) {
    let sv = srv();
    SHOWN.lock().unwrap().reader = None;
    sv.feed.end_reader(r);
    let _alone = sv.store.epochs.stop_world(me);
    repl::no_more(feed::MIRROR);
    COMING.lock().unwrap().clear();
    ENDING.lock().unwrap().clear();
    ENDINGS.store(0, SeqCst);
}
/// `first`: a reader from before the first change.
fn run(mut first: Option<Arc<Reader>>) {
    let sv = srv();
    let mut t = Thread::new(sv.workers + helper::MIRROR);
    loop {
        let to = sv.config.text("mirror");
        if to.is_empty() || sv.has(gate::REPLICA) {
            if let Some(r) = first.take() {
                end_reader(t.id, &r);
            }
        }
        if to.is_empty() {
            RUNS.store(false, SeqCst);
            // Somebody may have set it before that and found the thread still there.
            if sv.config.text("mirror").is_empty() || RUNS.swap(true, SeqCst) {
                return;
            }
        } else if sv.has(gate::REPLICA | gate::LOADING) {
            // Another server has the changes, or there are none yet.
            SHOWN.lock().unwrap().state = "waiting";
            std::thread::sleep(Duration::from_millis(10));
        } else if let Ok(l) = addresses(&to) {
            Mirror::begin(&mut t, to, l, first.take()).run();
        }
    }
}
/// Why a key is not right there, besides those that a server has noted.
#[derive(Clone, Copy, PartialEq)]
enum Odd {
    /// No known server has its slot.
    Homeless,
    /// It is tried again then.
    Later(u64),
    Refused,
}
/// A copy of everything.
struct Walk {
    /// The servers that get it.
    ids: Vec<u64>,
    /// Database and cursor of the next step, and where the stream was at the end of the last one.
    next: (usize, u64),
    at: u64,
    /// All changes were read up to the moment when it came to this place.
    settled: (usize, u64),
    /// So many keys were there.
    seen: u64,
}
struct Mirror<'a> {
    t: &'a mut Thread,
    /// The setting, and its servers.
    to: String,
    first: Vec<Address>,
    reader: Arc<Reader>,
    /// The stream was read up to here. `b` holds what of it is not passed on, and `at` is where a command begins.
    read: u64,
    b: Vec<u8>,
    at: u64,
    /// The database of the stream.
    db: usize,
    /// When everything was read last, and what follows is not older than that.
    since: u64,
    nodes: Vec<Node>,
    next: u64,
    /// First and last slot, and the place of their server in `nodes`. None: there is one server.
    slots: Option<Vec<(u16, u16, usize)>>,
    odd: HashMap<Name, Odd>,
    /// So many of them wait for something, and when to look at them again.
    waits: usize,
    look: u64,
    /// Whole values that were read ahead of the stream, and from which place on it has more about them.
    fresh: HashMap<Name, u64>,
    order: VecDeque<(u64, Name)>,
    tell: Tell,
    news: Receiver<(u64, News)>,
    /// Ask who has which slot, and not before this time.
    old: bool,
    asking: bool,
    ask: u64,
    /// The old servers still give their data to this one.
    moves: bool,
    /// They have nothing but what came from here, or went here.
    owned: bool,
    /// They had the same data when the stream began, so nothing but what follows has to go there.
    complete: bool,
    /// Changes may go there.
    open: bool,
    walk: Option<Walk>,
    /// Keys in their last seconds go away from the list once the stream was read up to a place.
    ending: Option<(u64, u64)>,
    /// What is in the way, and what the log knows of that.
    trouble: String,
    logged: String,
}
impl Drop for Mirror<'_> {
    fn drop(&mut self) {
        self.nodes.iter().for_each(|n| n.line.ask(|w| w.end = true));
        end_reader(self.t.id, &self.reader);
    }
}
impl<'a> Mirror<'a> {
    fn begin(t: &'a mut Thread, to: String, first: Vec<Address>, from: Option<Arc<Reader>>) -> Mirror<'a> {
        let sv = srv();
        let moves = sv.has(gate::TAKEOVER) && sv.config.text("takeover") == to;
        let complete = moves && from.is_some();
        let reader = from.unwrap_or_else(|| reader(t.id));
        let (at, (tell, news)) = (reader.at(), channel());
        *SHOWN.lock().unwrap() =
            Shown { state: "connecting", waiting: 0, refused: 0, trouble: String::new(), reader: Some(reader.clone()) };
        KNOWN.lock().unwrap().clear();
        log::note(&format!("Every change goes to {to} as well"));
        Mirror {
            t,
            to,
            first,
            reader,
            read: at,
            b: vec![],
            at,
            db: 0,
            since: clock::mono_ms(),
            nodes: vec![],
            next: 0,
            slots: None,
            odd: HashMap::new(),
            waits: 0,
            look: 0,
            fresh: HashMap::new(),
            order: VecDeque::new(),
            tell,
            news,
            old: true,
            asking: false,
            ask: 0,
            moves,
            owned: moves,
            complete,
            open: false,
            walk: None,
            ending: None,
            trouble: String::new(),
            logged: String::new(),
        }
    }
    fn run(&mut self) {
        let sv = srv();
        while sv.config.text("mirror") == self.to && !sv.has(gate::REPLICA) {
            let now = clock::mono_ms();
            self.look(now);
            let mut did = self.news(now);
            self.open = self.may();
            match self.read(now) {
                Some(more) => did |= more,
                // The data is another one: everything begins again.
                None => return,
            }
            for n in 0..self.nodes.len() {
                did |= self.open && self.send(n, now);
            }
            did |= self.open && self.walk();
            self.hand_over();
            self.show();
            self.reader.go_to(self.read);
            if !did {
                BELL.sleep(Duration::from_millis(50), || NEWS.load(SeqCst) || sv.feed.done() > self.read);
            }
        }
    }
    /// Whether the servers may get something now.
    fn may(&mut self) -> bool {
        let sv = srv();
        if self.moves && !sv.has(gate::TAKEOVER) {
            self.moves = false;
            if !takeover::complete() {
                // They have keys that never came here.
                self.owned = false;
                self.all_again("the move was not complete");
            }
        }
        if !self.owned && !self.nodes.is_empty() && self.nodes.iter().all(|n| n.up) {
            let there: u64 = self.nodes.iter().map(|n| n.keys).sum();
            // A server that lost its data must not take that of others away as well.
            let empty = keys() == 0;
            self.owned = there == 0 || sv.config.on("mirror-overwrite") && !empty;
            if !self.owned {
                let what = if empty { "this server is empty" } else { "set mirror-overwrite if they may go" };
                self.trouble(format!("{there} keys are there that did not come from here: {what}"));
            }
        }
        self.owned && !self.moves && !self.nodes.is_empty()
    }
    fn trouble(&mut self, e: String) {
        if !e.is_empty() && self.logged != e {
            log::warn(&format!("Mirror to {}: {e}", self.to));
            self.logged.clone_from(&e);
        }
        self.trouble = e;
    }
    /// Where a key goes.
    fn place(&self, name: &Name) -> Option<usize> {
        let Some(l) = &self.slots else { return (!self.nodes.is_empty()).then_some(0) };
        let slot = slot(&name.1);
        let x = l[..l.partition_point(|x| x.0 <= slot)].last()?;
        (slot <= x.1).then_some(x.2)
    }
    /// The key goes whole, when its server has time.
    fn note(&mut self, name: Name) {
        // Its last commands are in the value already.
        self.fresh.remove(&name);
        self.forget(&name);
        match self.place(&name) {
            Some(n) if self.nodes[n].copy == Copy::Wanted => {}
            Some(n) => {
                self.nodes[n].note(name);
                if self.nodes[n].bytes > NAMES {
                    self.nodes[n].again("too many keys wait for it");
                }
            }
            // All keys are still to come.
            None if self.nodes.is_empty() && !self.complete => {}
            None => {
                self.old = true;
                self.odd(name, Odd::Homeless);
            }
        }
    }
    fn odd(&mut self, name: Name, why: Odd) {
        self.waits += (why != Odd::Refused) as usize;
        self.odd.insert(name, why);
        if self.waits > NAMES / NAME / 2 {
            self.all_again("too many keys have no server");
        }
    }
    fn forget(&mut self, name: &Name) {
        if !self.odd.is_empty()
            && let Some(why) = self.odd.remove(name)
        {
            self.waits -= (why != Odd::Refused) as usize;
        }
    }
    fn all_again(&mut self, why: &str) {
        self.nodes.iter_mut().for_each(|x| x.again(why));
        self.odd.clear();
        (self.waits, self.complete) = (0, false);
    }

    // ---- what others tell

    /// Asks for what is needed at this time.
    fn look(&mut self, now: u64) {
        if self.old && !self.asking && now >= self.ask {
            (self.asking, self.ask) = (true, now + 1000);
            let (all, to) = (self.first.clone(), self.tell.clone());
            let ask = move || {
                let r = takeover::reach(&all, &KNOWN).map(|x| x.1).map_err(|e| e.to_string());
                tell(&to, u64::MAX, News::Map(r));
            };
            drop(memory::thread("mirror-map", ask));
        }
        if !self.owned && now >= self.ask + 1000 {
            // Somebody may have emptied it.
            self.ask = now;
            self.nodes.iter().for_each(|x| x.line.ask(|w| w.again = true));
        }
        if self.waits > 0 && now >= self.look {
            self.look = now + 100;
            let homeless = !self.old;
            let ready = self.odd.iter().filter(|x| match x.1 {
                Odd::Homeless => homeless,
                Odd::Later(at) => *at <= now,
                Odd::Refused => false,
            });
            let ready: Vec<Name> = ready.map(|x| x.0.clone()).collect();
            ready.into_iter().for_each(|k| self.note(k));
        }
        for x in &mut self.nodes {
            let w = x.line.work.lock().unwrap();
            (x.ahead, x.open) = (w.next.bytes.len(), w.next.list.len() + w.busy);
        }
    }
    fn news(&mut self, now: u64) -> bool {
        NEWS.store(false, SeqCst);
        let mut did = false;
        while let Ok((id, news)) = self.news.try_recv() {
            did = true;
            if let News::Map(r) = news {
                self.asking = false;
                match r {
                    Ok(p) => self.mapped(p),
                    Err(e) => self.trouble(e),
                }
                continue;
            }
            // Whoever is not in the list any more had its keys taken away.
            let Some(n) = self.nodes.iter().position(|x| x.line.id == id) else { continue };
            self.told(n, news, now);
        }
        did
    }
    fn told(&mut self, n: usize, news: News, now: u64) {
        let x = &mut self.nodes[n];
        let host = x.name();
        match news {
            News::Up { turn, dbs, run, keys } => {
                let run = if run.is_empty() { "?".into() } else { run };
                if !x.run.is_empty() && x.run != run {
                    // It started again, and may have lost what it had answered.
                    x.again("it started again");
                    x.doubt = keys > 0;
                }
                (x.up, x.turn, x.dbs, x.keys, x.db, x.heard, x.run) = (true, turn, dbs, keys, 0, 0, run);
                x.foreign.clear();
                self.trouble(String::new());
            }
            News::Down(why, lost) => {
                x.up = false;
                if lost.all {
                    x.again("it was cut off while a database was emptied");
                }
                lost.names.into_iter().for_each(|k| self.note(k));
                if !why.is_empty() {
                    self.trouble(format!("{host}: {why}"));
                }
                // Another one may have its slots by now.
                self.old |= self.slots.is_some();
            }
            News::Refused(sent, why) => {
                x.heard += 1;
                self.refused(n, sent, why, now);
            }
            News::Spoiled(names) => {
                x.heard += 1;
                names.into_iter().for_each(|k| self.note(k));
            }
            News::There(names) => self.there(n, names),
            News::Seen(r) => {
                (x.seen, x.doubt) = (None, false);
                if let Err(e) = r {
                    x.again("nobody knows which keys it has");
                    self.trouble(format!("{host}: {e}"));
                }
            }
            News::Map(_) => {}
        }
    }
    /// Keys that a server has. Those that are not here go away.
    fn there(&mut self, n: usize, names: Vec<Name>) {
        if let Some(unread) = &self.nodes[n].seen {
            unread.fetch_sub(1, SeqCst);
        }
        let (s, ms, all) = (&srv().store, clock::now_ms(), names.len());
        s.epochs.enter(self.t.id);
        let here = |(db, k): &Name| s.db(*db).head(s, &s.key(k), ms, false).is_some();
        let gone: Vec<Name> = names.into_iter().filter(|k| !here(k)).collect();
        s.epochs.leave(self.t.id);
        if self.nodes[n].doubt && all > 9 {
            self.nodes[n].doubt = false;
            if gone.len() * 2 > all {
                let e =
                    format!("{} has other data than before: set mirror-overwrite if it may go", self.nodes[n].name());
                self.owned = srv().config.on("mirror-overwrite");
                if !self.owned {
                    self.trouble(e);
                    self.all_again("it has other data than before");
                }
            }
        }
        if self.nodes[n].copy == Copy::Lists {
            gone.into_iter().for_each(|k| self.note(k));
        }
    }
    fn refused(&mut self, n: usize, sent: Sent, why: String, now: u64) {
        let (x, word) = (&mut self.nodes[n], why.split(' ').next().unwrap_or(""));
        let (host, form) = (x.name(), sent.form);
        match word {
            "MOVED" => self.old = true,
            // The slot is on its way to another server, and its keys can wait for that.
            "ASK" | "TRYAGAIN" => {
                self.old = true;
                for k in sent.changed() {
                    self.forget(&k);
                    self.fresh.remove(&k);
                    self.odd(k, Odd::Later(now + 200));
                }
                return;
            }
            // These are no matter of the key.
            "LOADING" | "BUSY" | "CLUSTERDOWN" | "MASTERDOWN" | "READONLY" | "OOM" | "MISCONF" | "NOREPLICAS"
            | "NOAUTH" | "NOPERM" => {
                x.rest = now + 1000;
                self.old |= self.slots.is_some();
                self.trouble(format!("{host}: {why}"));
                if sent.names.is_empty() {
                    self.nodes[n].again("it did not empty a database");
                }
            }
            _ if sent.names.is_empty() => {
                if form.is_some_and(|f| f.name.starts_with("flush")) {
                    x.again("it did not empty a database");
                }
                self.trouble(format!("{host}: {why}"));
            }
            _ => match form {
                Some(f) => *x.foreign.entry(f).or_default() += 1,
                None => {
                    let key = text::lossy(&sent.names[0].1);
                    self.trouble(format!("{host} does not take the key '{key}': {why}"));
                    return sent.changed().into_iter().for_each(|k| {
                        self.forget(&k);
                        self.odd(k, Odd::Refused);
                    });
                }
            },
        }
        sent.changed().into_iter().for_each(|k| self.note(k));
    }
    /// Another list of servers.
    fn mapped(&mut self, p: Option<Parts>) {
        let (slots, all) = p.map_or((None, self.first[..1].to_vec()), |p| (Some(p.slots), p.all));
        let had: Vec<_> = self.slots.take().unwrap_or_default();
        let had: Vec<_> = had.into_iter().map(|x| (x.0, x.1, self.nodes[x.2].line.to.clone())).collect();
        let first = self.nodes.is_empty();
        let mut old = std::mem::take(&mut self.nodes);
        for to in &all {
            let n = old.iter().position(|x| x.line.to == *to);
            let x = n.map(|n| old.swap_remove(n)).unwrap_or_else(|| {
                // A cluster hands the keys over to a new server with their slots.
                self.connect(to.clone(), if first && !self.complete { Copy::Wanted } else { Copy::No })
            });
            self.nodes.push(x);
        }
        let mut left: Vec<Name> = vec![];
        for x in old {
            x.line.ask(|w| w.end = true);
            // What it did not answer comes again: nobody reads its last message.
            let w = std::mem::take(&mut x.line.work.lock().unwrap().next);
            left.extend(x.noted.into_iter().chain(x.out.lost().names).chain(w.lost().names));
        }
        // Names that are noted for a server that has their slot no more.
        for x in &mut self.nodes {
            left.extend(std::mem::take(&mut x.noted));
            x.bytes = 0;
        }
        (self.slots, self.old) = (slots, false);
        // A primary that is gone may not have told its replica about the last changes that it had answered.
        for (from, to, n) in self.slots.clone().unwrap_or_default() {
            if had.iter().any(|x| x.0 <= to && from <= x.1 && !all.contains(&x.2)) {
                self.nodes[n].again("another server lost its slots");
            }
        }
        let homeless = self.odd.iter().filter(|x| *x.1 == Odd::Homeless).map(|x| x.0.clone());
        left.extend(homeless.collect::<Vec<_>>());
        left.into_iter().for_each(|k| self.note(k));
        self.complete = false;
    }
    fn connect(&mut self, to: Address, copy: Copy) -> Node {
        self.next += 1;
        let line = Line { id: self.next, to, tell: self.tell.clone(), work: Default::default(), bell: Condvar::new() };
        let line = Arc::new(line);
        let l = line.clone();
        drop(memory::thread("mirror-to", move || l.run()));
        Node {
            line,
            up: false,
            turn: 0,
            run: String::new(),
            keys: 0,
            dbs: 1,
            copy,
            doubt: false,
            noted: BTreeSet::new(),
            last: None,
            bytes: 0,
            out: Batch::default(),
            db: 0,
            ahead: 0,
            open: 0,
            rest: 0,
            heard: 0,
            foreign: HashMap::new(),
            seen: None,
        }
    }

    // ---- the stream

    /// Takes the next part of the stream. None: it goes on at another place, with other data.
    fn read(&mut self, now: u64) -> Option<bool> {
        let sv = srv();
        // Nobody can start it at another place during a turn.
        sv.store.epochs.enter(self.t.id);
        let same = self.reader.at() == self.read;
        let done = sv.feed.done();
        if same {
            // What is on its way into the stream lies between its end and the place where all of it is there.
            let to = done.clamp(self.read, self.read + CHUNK as u64);
            sv.feed.pieces(self.read, to).for_each(|p| self.b.extend_from_slice(p));
            self.read = to;
        }
        sv.store.epochs.leave(self.t.id);
        if !same {
            return None;
        }
        if done.saturating_sub(self.read) > FAR {
            self.jump();
            return Some(true);
        }
        let (b, mut at, mut places) = (std::mem::take(&mut self.b), 0, vec![]);
        let from = self.read - b.len() as u64;
        let lim = Limits { bulk: u32::MAX as usize, line: 64 << 10, trusted: true };
        loop {
            places.clear();
            self.at = from + at as u64;
            let Parsed::Done(end) = parse(&b, at, &mut places, &lim) else { break };
            let a: Vec<&[u8]> = places.iter().map(|p| &b[p.0 as usize..p.1 as usize]).collect();
            if !a.is_empty() {
                self.one(&a, &b[at..end], now);
            }
            at = end;
        }
        self.b = b;
        self.b.drain(..at);
        while self.order.front().is_some_and(|x| x.0 <= self.at) {
            let (place, name) = self.order.pop_front().unwrap();
            if self.fresh.get(&name) == Some(&place) {
                self.fresh.remove(&name);
            }
        }
        if self.read >= done && self.b.is_empty() {
            self.since = now;
        }
        self.no_longer_ending();
        Some(at > 0)
    }
    /// Too much comes to look at each command. All keys go there again, from the changes on that come now.
    fn jump(&mut self) {
        let sv = srv();
        let _alone = sv.store.epochs.stop_world(self.t.id);
        sv.feed.name_db();
        self.read = sv.feed.position();
        (self.at, self.since) = (self.read, clock::mono_ms());
        self.reader.go_to(self.read);
        self.b.clear();
        self.fresh.clear();
        self.order.clear();
        COMING.lock().unwrap().clear();
        self.all_again("more changed than it can take");
    }
    /// Forgets keys whose time is over, when all commands were read that ran before that.
    fn no_longer_ending(&mut self) {
        if ENDINGS.load(SeqCst) == 0 {
            return;
        }
        match self.ending {
            None => {
                let time = clock::now_ms();
                self.ending = Some((srv().feed.position(), time));
            }
            Some((at, time)) if self.at >= at => {
                let mut l = ENDING.lock().unwrap();
                l.retain(|_, end| *end + LAST >= time);
                ENDINGS.store(l.len(), SeqCst);
                self.ending = None;
            }
            Some(_) => {}
        }
    }
    /// One command of the stream.
    fn one(&mut self, a: Args, raw: &[u8], now: u64) {
        let Some(cmd) = srv().table.find(a[0]) else { return };
        let name = cmd.real();
        match name {
            "select" => self.db = a.get(1).and_then(|n| text::int(n)).unwrap_or(0) as usize,
            "flushall" => self.flushed(None, name, a.len(), raw),
            "flushdb" => self.flushed(Some(self.db), name, a.len(), raw),
            "swapdb" => self.all_again("databases changed their places"),
            "function" => {
                let form = Form { name, args: a.len(), careful: false };
                for x in self.nodes.iter_mut().filter(|x| self.open && x.ready(now)) {
                    let sent = Sent { names: vec![], writes: 0, answers: 1, form: Some(form) };
                    x.put(0, sent, raw, &[raw.len()], self.since);
                }
            }
            _ if cmd.subs.is_empty() => self.pass(cmd, a, raw, now),
            _ => {
                if let Some(cmd) = a.get(1).and_then(|n| srv().table.sub(cmd, n)) {
                    self.pass(cmd, a, raw, now);
                }
            }
        }
    }
    fn pass(&mut self, cmd: &'static Command, a: Args, raw: &[u8], now: u64) {
        let mut places: Vec<Place> = vec![];
        if cmd.keys(a, &mut places).is_err() || places.is_empty() {
            return;
        }
        let part = |w: bool| places.iter().filter(move |p| p.write == w).map(|p| (self.db, a[p.at].to_vec()));
        let mut names: Vec<Name> = part(true).collect();
        if cmd.has(flag::OTHER_DB)
            && let Some((n, k)) = cmd::keys::other_db(cmd, a)
        {
            names.push((n, k.to_vec()));
        }
        let writes = names.len();
        names.extend(part(false));
        if writes == 0 {
            return;
        }
        if cmd.real() == "restore" && COMING.lock().unwrap().remove(&names[0]) {
            return;
        }
        let covered = |k: &Name| self.fresh.get(k).is_some_and(|p| *p > self.at);
        let ahead = !self.fresh.is_empty() && names.iter().any(covered);
        if !ahead && self.goes(cmd, a, &names, now) {
            let extends = matches!(cmd.real(), "pexpireat" | "persist" | "expire" | "pexpire" | "expireat");
            let careful = extends || names.len() > 1 && places.iter().any(|p| p.read);
            let form = Form { name: &cmd.name, args: a.len(), careful };
            let n = self.place(&names[0]).unwrap();
            let x = &mut self.nodes[n];
            if x.foreign.get(&form).is_none_or(|n| *n < 3) {
                let sent = Sent { names, writes, answers: 1, form: Some(form) };
                return x.put(self.db, sent, raw, &[raw.len()], self.since);
            }
        }
        names.truncate(writes);
        if ahead {
            names.retain(|k| self.fresh.get(k).is_none_or(|p| *p <= self.at));
        }
        names.into_iter().for_each(|k| self.note(k));
    }
    /// Whether a command does there what it did here.
    fn goes(&self, cmd: &Command, a: Args, names: &[Name], now: u64) -> bool {
        let Some(n) = self.place(&names[0]).filter(|_| self.open) else { return false };
        let x = &self.nodes[n];
        let home = slot(&names[0].1);
        x.ready(now)
            && !x.doubt
            && x.ahead + x.out.bytes.len() < WINDOW
            && names.iter().all(|k| self.settled(x, k))
            && (self.slots.is_none() || names[1..].iter().all(|k| slot(&k.1) == home))
            && names.iter().all(|k| k.0 < x.dbs && !x.noted.contains(k))
            && (self.odd.is_empty() || !names.iter().any(|k| self.odd.contains_key(k)))
            && !(cmd.has(flag::SORT) && cmd::sort::looks_elsewhere(a))
            // The field may be gone there already.
            && !matches!(cmd.real(), "hpersist" | "hpexpireat")
            && !(ENDINGS.load(SeqCst) > 0 && {
                let l = ENDING.lock().unwrap();
                names.iter().any(|k| l.contains_key(k))
            })
    }
    /// Everything went away, or one database.
    fn flushed(&mut self, db: Option<usize>, name: &'static str, args: usize, raw: &[u8]) {
        let hit = |k: &Name| db.is_none_or(|d| d == k.0);
        // These were read after it.
        let again = self.fresh.iter().filter(|(k, at)| hit(k) && **at > self.at).map(|x| x.0.clone());
        let again: Vec<Name> = again.collect();
        self.odd.retain(|k, _| !hit(k));
        self.waits = self.odd.values().filter(|x| **x != Odd::Refused).count();
        let now = clock::mono_ms();
        for x in &mut self.nodes {
            if x.copy == Copy::Wanted || db.is_some_and(|d| d >= x.dbs && x.up) {
                continue;
            }
            x.noted.retain(|k| !hit(k));
            x.bytes = x.noted.iter().map(|k| k.1.len() + NAME).sum();
            if self.open && x.ready(now) {
                let form = Form { name, args, careful: false };
                let sent = Sent { names: vec![], writes: 0, answers: 1, form: Some(form) };
                x.put(db.unwrap_or(0), sent, raw, &[raw.len()], self.since);
            } else {
                x.again("a database was emptied");
            }
        }
        again.into_iter().for_each(|k| self.note(k));
    }

    // ---- whole values

    /// Makes the values of noted keys ready for a server.
    fn send(&mut self, n: usize, now: u64) -> bool {
        let mut did = false;
        while self.nodes[n].ready(now)
            && !self.nodes[n].doubt
            && self.nodes[n].ahead + self.nodes[n].out.bytes.len() < AHEAD
            && let Some(name) = self.nodes[n].next()
        {
            did = true;
            if name.0 < self.nodes[n].dbs {
                self.whole(n, name);
            } else {
                let e = format!("{} has {} databases only", self.nodes[n].name(), self.nodes[n].dbs);
                self.trouble(e);
                self.odd(name, Odd::Refused);
            }
        }
        did
    }
    fn whole(&mut self, n: usize, name: Name) {
        let (b, at) = self.value(&name);
        if at > self.at {
            self.fresh.insert(name.clone(), at);
            self.order.push_back((at, name.clone()));
        }
        let ends = ends(&b);
        let sent = Sent { names: vec![name], writes: 1, answers: ends.len() as u32, form: None };
        let db = sent.names[0].0;
        self.nodes[n].put(db, sent, &b, &ends, self.since);
    }
    /// The commands that make a key there what it is here, and the place in the stream from which on more follows.
    fn value(&mut self, (db, key): &Name) -> (Vec<u8>, u64) {
        let (sv, ms) = (srv(), clock::now_ms());
        let (s, d) = (&sv.store, sv.store.db(*db));
        s.epochs.enter(self.t.id);
        let (k, mut tmp) = (s.key(key), vec![]);
        let g = d.seg(k.h);
        g.lock_shared();
        // Whoever changes the key tells the stream before it lets go of the lock.
        let at = sv.feed.position();
        let rec = d.find(s, &k).map(|h| h.rec).filter(|r| !r.expired(ms));
        let hold = rec.as_ref().and_then(|r| d.hold(r));
        let b = match (&rec, &hold) {
            (None, _) => {
                g.unlock_shared();
                let mut b = vec![];
                encode(&mut b, &[b"UNLINK", key]);
                b
            }
            (Some(r), None) => {
                let b = rewrite::whole(key, r.exp, r.small(&mut tmp));
                g.unlock_shared();
                b
            }
            (Some(r), Some(_)) => {
                let (kind, heap, exp) = (r.kind(), r.heap(), r.exp);
                g.unlock_shared();
                // SAFETY: the hold keeps the value alive, and nobody changes one that somebody else holds.
                rewrite::whole(key, exp, unsafe { View::large(kind, heap, &mut tmp) })
            }
        };
        s.epochs.leave(self.t.id);
        if let Some(v) = hold {
            s.let_loose(v);
        }
        (b, at)
    }
    /// One step of a copy of everything.
    fn walk(&mut self) -> bool {
        let sv = srv();
        let Some(mut w) = self.walk.take() else { return self.begin_walk() };
        let mine = |x: &Node| x.copy == Copy::Runs && w.ids.contains(&x.line.id);
        // What the stream said before that has to be read first.
        if self.at < w.at || self.nodes.iter().any(|x| mine(x) && x.noted.len() >= LISTED) {
            self.walk = Some(w);
            return false;
        }
        w.settled = w.next;
        let (db, cursor) = w.next;
        if db == sv.store.dbs() {
            for x in self.nodes.iter_mut().filter(|x| mine(x)) {
                x.copy = Copy::No;
                log::note(&format!("{} has all data", x.name()));
            }
            return true;
        }
        let (mut l, mut next): (Vec<Name>, _) = (vec![], 0);
        if let Some(d) = sv.store.db_if(db) {
            sv.store.epochs.enter(self.t.id);
            next = d.scan(&sv.store, cursor, 1000, |r| {
                let mut k = vec![];
                r.put_key(&mut k);
                l.push((db, k));
            });
            sv.store.epochs.leave(self.t.id);
        }
        w.at = sv.feed.position();
        w.next = (db + (next == 0) as usize, next);
        w.seen += l.len() as u64;
        l.retain(|k| self.place(k).is_some_and(|n| mine(&self.nodes[n])));
        l.into_iter().for_each(|k| self.note(k));
        self.walk = Some(w);
        true
    }
    /// Whether a server has a key as it was here at this place of the stream. While a copy runs that is known for those
    /// that the walk has passed: a list that is empty here since then may have more entries there.
    fn settled(&self, x: &Node, (db, key): &Name) -> bool {
        let s = &srv().store;
        match &self.walk {
            _ if x.copy == Copy::No => true,
            Some(w) if x.copy == Copy::Runs && w.ids.contains(&x.line.id) => {
                let (at, cursor) = w.settled;
                *db < at || *db == at && s.db_if(at).is_some_and(|d| d.passed(cursor, s.key(key).h))
            }
            _ => false,
        }
    }
    /// Asks servers that need everything for what they have, and begins to copy to those that told it.
    fn begin_walk(&mut self) -> bool {
        let (now, since) = (clock::mono_ms(), self.since);
        // What was sent before has to be done there, or its keys would come after the list.
        let ready = |x: &&mut Node| {
            x.copy == Copy::Wanted && x.up && now >= x.rest && x.seen.is_none() && x.open == 0 && x.out.list.is_empty()
        };
        for x in self.nodes.iter_mut().filter(ready) {
            x.copy = Copy::Lists;
            let unread = Arc::new(AtomicUsize::new(0));
            x.seen = Some(unread.clone());
            let (l, dbs) = (x.line.clone(), x.dbs);
            let list = move || l.news(News::Seen(l.list(dbs, &unread).map_err(|e| e.to_string())));
            drop(memory::thread("mirror-list", list));
            for code in script::libraries() {
                let mut b = vec![];
                encode(&mut b, &[b"FUNCTION", b"LOAD", b"REPLACE", &code]);
                let form = Some(Form { name: "function", args: 4, careful: false });
                x.put(0, Sent { names: vec![], writes: 0, answers: 1, form }, &b, &[b.len()], since);
            }
        }
        let mut ids = vec![];
        for x in self.nodes.iter_mut().filter(|x| x.copy == Copy::Lists && x.seen.is_none()) {
            x.copy = Copy::Runs;
            ids.push(x.line.id);
            log::note(&format!("All data goes to {}", x.name()));
        }
        if ids.is_empty() {
            return false;
        }
        self.walk = Some(Walk { ids, next: (0, 0), at: 0, settled: (0, 0), seen: 0 });
        true
    }

    // ---- at the end of each round

    fn hand_over(&mut self) {
        for n in 0..self.nodes.len() {
            let x = &mut self.nodes[n];
            if x.out.list.is_empty() {
                continue;
            }
            let out = std::mem::take(&mut x.out);
            let mut w = x.line.work.lock().unwrap();
            if w.turn == x.turn && x.up {
                x.open += out.list.len();
                w.next.add(out);
                drop(w);
                x.line.bell.notify_all();
            } else {
                // The connection is another one meanwhile.
                drop(w);
                let lost = out.lost();
                if lost.all {
                    x.again("it was cut off while a database was emptied");
                }
                lost.names.into_iter().for_each(|k| self.note(k));
            }
        }
    }
    fn show(&mut self) {
        let all = |f: fn(&Node) -> bool| self.nodes.iter().all(f);
        let copied = all(|x| x.copy == Copy::No);
        let state = match () {
            _ if self.moves => "waiting",
            _ if self.nodes.is_empty() || !all(|x| x.up) => "connecting",
            _ if !self.owned => "refused",
            _ if !copied => "copying",
            _ => "following",
        };
        let seen = self.walk.as_ref().map_or(0, |w| w.seen);
        let rest = if copied { 0 } else { keys().saturating_sub(seen).max(1) };
        let mut s = SHOWN.lock().unwrap();
        s.state = state;
        s.waiting = rest + self.waits as u64 + self.nodes.iter().map(|x| (x.noted.len() + x.open) as u64).sum::<u64>();
        s.refused = (self.odd.len() - self.waits) as u64;
        s.trouble.clone_from(&self.trouble);
        if state == "following" && s.waiting == 0 {
            self.logged.clear();
        }
    }
}
fn keys() -> u64 {
    let s = &srv().store;
    (0..s.dbs()).filter_map(|n| s.db_if(n)).map(|d| d.len() as u64).sum()
}
/// Where each command ends.
fn ends(b: &[u8]) -> Vec<usize> {
    let lim = Limits { bulk: u32::MAX as usize, line: 64 << 10, trusted: true };
    let (mut o, mut at, mut places) = (vec![], 0, vec![]);
    while let Parsed::Done(end) = parse(b, at, &mut places, &lim) {
        places.clear();
        o.push(end);
        at = end;
    }
    o
}
