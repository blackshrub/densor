//! Replication, the side that others copy from. Replicas speak the protocol of Redis and Valkey: a copy of all data,
//! then the stream of changes, and they tell from time to time how far they are.
//!
//! One worker serves all replicas, so they cost the others nothing. It sends the stream from where it lies in memory.
use crate::client::{Client, Info, state};
use crate::cluster::Address;
use crate::exec::{Ctx, Res, Thread, Why};
use crate::feed::{self, Reader};
use crate::files::{self, Nameless};
use crate::interest::Waiter;
use crate::link::{self, linked};
use crate::net::{self, Mail};
use crate::resp::Out;
use crate::server::{gate, helper, random_name, srv};
use densor_rdb::Target;

use crate::{clock, config, log, memory, save, script, text};
use std::collections::{HashMap, VecDeque};
use std::fs::File;
use std::sync::atomic::{AtomicBool, AtomicU8, AtomicU16, AtomicU64, AtomicUsize, Ordering::*, fence};
use std::sync::{Arc, Mutex, Once, OnceLock};

/// The names of the history of changes, each 40 letters and digits.
#[derive(Clone, Debug, PartialEq)]
pub struct Names {
    pub id: String,
    /// The name it had before, and the first place (counted from 1) where the two are not the same any more.
    pub old: String,
    pub until: i64,
    /// Names from before that one, with their ends.
    older: Vec<(String, i64)>,
}
impl Names {
    const NONE: &str = "0000000000000000000000000000000000000000";
    pub fn new() -> Names {
        Names::of(random_name(40))
    }
    /// A history that starts with this name.
    pub fn of(id: String) -> Names {
        Names { id, old: Names::NONE.into(), until: -1, older: vec![] }
    }
    /// The history goes on under another name behind `at`.
    pub fn go_on_as(&mut self, id: String, at: u64) {
        let before = std::mem::replace(&mut self.old, std::mem::replace(&mut self.id, id));
        let end = std::mem::replace(&mut self.until, at as i64 + 1);
        if end > 0 {
            self.older.insert(0, (before, end));
            self.older.truncate(16);
        }
    }
    /// Whoever has the changes of the history `id` before the place `at` (counted from 1) has the same as this server.
    fn same(&self, id: &[u8], at: i64) -> bool {
        let ends = |n: &str, end: i64| id == n.as_bytes() && at <= end;
        id == self.id.as_bytes() || ends(&self.old, self.until) || self.older.iter().any(|o| ends(&o.0, o.1))
    }
}
/// Whose changes some data has, and up to where.
#[derive(Clone, Debug, PartialEq)]
pub struct Past {
    pub id: String,
    pub at: u64,
    /// The database of the last change. What follows may count on it.
    pub db: usize,
}
fn is_name(id: &str) -> bool {
    id.len() == 40 && id.bytes().all(|b| b.is_ascii_alphanumeric())
}
impl Past {
    /// From what the head of a file with data says.
    pub fn of_head(head: &[(Vec<u8>, Vec<u8>)]) -> Option<Past> {
        let get = |name: &str| head.iter().find(|h| h.0 == name.as_bytes()).map(|h| text::lossy(&h.1));
        let (id, at, db) = (get("repl-id")?, get("repl-offset")?.parse().ok()?, get("repl-stream-db")?.parse().ok()?);
        (is_name(&id) && db < srv().store.dbs()).then_some(Past { id, at, db })
    }
    /// The line about it in a log. Servers that do not know it pass over it.
    pub fn line(id: &str, at: u64) -> String {
        format!("#ID:{id}:{at}\r\n")
    }
    pub fn of_line(l: &[u8]) -> Option<Past> {
        let l = std::str::from_utf8(l).ok()?.trim_end().strip_prefix("#ID:")?;
        let (id, at) = l.split_once(':')?;
        Some(Past { id: is_name(id).then(|| id.into())?, at: at.parse().ok()?, db: 0 })
    }
}
pub struct Repl {
    pub names: Mutex<Names>,
    list: Mutex<Vec<Arc<Copy>>>,
    /// Clients in WAIT and WAITAOF.
    waiters: Mutex<Vec<Arc<Waiter>>>,
    /// Replicas that are close behind.
    good: AtomicUsize,
    /// Some replica gets every change as soon as it is there.
    hungry: AtomicBool,
    /// Where the last request for an answer lies in the stream, and the last one for an answer from the disk.
    asked: AtomicU64,
    asked_disk: AtomicU64,
    /// Since when no replica is there, in milliseconds since 1970. 0: there is one.
    lonely: AtomicU64,
    /// The copy that runs shall end.
    stop: AtomicBool,
    /// The second in which the regular work was done last.
    second: AtomicU64,
    copies: AtomicU64,
    /// Full copies, continued ones, and requests to continue that were refused.
    syncs: [AtomicU64; 3],
    pub bytes_in: AtomicU64,
    bytes_out: AtomicU64,
    /// Errors that went to another server.
    pub odd: AtomicU64,
    /// Replicas that got a whole copy and left without a word, and which files they get next.
    left: Mutex<HashMap<(String, u16), Target>>,
}
impl Default for Repl {
    fn default() -> Repl {
        Repl {
            names: Mutex::new(Names::new()),
            list: Default::default(),
            waiters: Default::default(),
            good: Default::default(),
            hungry: Default::default(),
            asked: Default::default(),
            asked_disk: Default::default(),
            lonely: AtomicU64::new(clock::now_ms()),
            stop: Default::default(),
            second: Default::default(),
            copies: Default::default(),
            syncs: Default::default(),
            bytes_in: Default::default(),
            bytes_out: Default::default(),
            odd: Default::default(),
            left: Default::default(),
        }
    }
}

/// What a client told about itself, and what it gets once it is a replica.
#[derive(Default)]
pub struct Side {
    /// Where the replica listens itself.
    pub port: u16,
    pub ip: String,
    /// It reads data whose length nobody knows yet.
    pub eof: bool,
    /// It knows that the history can get another name.
    pub psync2: bool,
    /// It wants a copy and nothing that follows, or a copy where something is missing.
    pub copy_only: bool,
    pub no_data: bool,
    pub no_functions: bool,
    /// It says which version it has, or it is KeyDB, which reads files only up to those of Redis 6.2.
    pub known: bool,
    pub keydb: bool,
    /// What it said about its address, and what it heard about ours. Empty: it did not ask.
    pub address: Option<Address>,
    pub told: String,
    /// It belongs to the group that this server leads.
    pub member: Option<crate::group::Guest>,
    pub copy: Option<Arc<Copy>>,
    /// The piece that is on its way, and how much of it is gone.
    piece: Option<Piece>,
    at: u64,
}
/// Waits for a copy of all data to begin.
const WAITS: u8 = 0;
/// The copy is being made. It may go out at the same time.
const COPIES: u8 = 1;
/// A file with the copy is on its way.
const SENDS: u8 = 2;
/// Gets the stream.
const ONLINE: u8 = 3;
const GONE: u8 = 4;
/// A replica, as all threads see it.
pub struct Copy {
    info: Arc<Info>,
    /// 0: it has none, or did not say it.
    port: AtomicU16,
    ip: String,
    eof: bool,
    /// It asked with SYNC: it knows no names and no places, and never answers.
    old: bool,
    copy_only: bool,
    no_data: bool,
    no_functions: bool,
    /// It never says whether it can read a file.
    silent: bool,
    /// The files it gets, when they have to be older than today's.
    files: Option<Target>,
    state: AtomicU8,
    since: u64,
    /// The copy goes out while it is made, so its length is not known, and it ends with a mark.
    mark: AtomicBool,
    /// Up to where it has the changes, and has them on its disk.
    pub ack: AtomicU64,
    pub disk: AtomicU64,
    /// When it answered last, and since when pieces wait for the connection.
    heard: AtomicU64,
    stuck: AtomicU64,
    /// The copy of all data, in pieces that are ready to go, and the bytes in them.
    pieces: Mutex<VecDeque<Piece>>,
    queued: AtomicU64,
    /// The stream may follow.
    streams: AtomicBool,
    reader: OnceLock<Arc<Reader>>,
    pub address: Mutex<Option<Address>>,
    told: String,
    pub member: Option<crate::group::Guest>,
}
impl Side {
    /// Something came from it, if only an empty line while it loads.
    pub fn heard(&self) {
        if let Some(r) = &self.copy {
            r.heard.store(clock::now_ms(), Relaxed);
        }
    }
}
#[derive(Clone)]
enum Piece {
    Bytes(Arc<[u8]>),
    File(Arc<Nameless>, u64),
    /// Nothing is missing any more.
    End,
    Failed,
}
impl Copy {
    fn new(c: &Client, side: &Side, old: bool) -> Copy {
        let now = clock::now_ms();
        Copy {
            info: c.info.clone(),
            port: side.port.into(),
            ip: side.ip.clone(),
            eof: side.eof,
            old,
            copy_only: side.copy_only,
            no_data: side.no_data,
            no_functions: side.no_functions,
            silent: !side.known && !side.keydb,
            files: side.keydb.then_some(Target::Redis5),
            state: WAITS.into(),
            since: now,
            mark: false.into(),
            ack: 0.into(),
            disk: 0.into(),
            heard: now.into(),
            stuck: now.into(),
            pieces: Default::default(),
            queued: 0.into(),
            streams: false.into(),
            reader: OnceLock::new(),
            address: Mutex::new(side.address.clone()),
            told: side.told.clone(),
            member: side.member.clone(),
        }
    }
    fn state(&self) -> u8 {
        self.state.load(SeqCst)
    }
    fn there(&self) -> bool {
        self.state() != GONE
    }
    fn online(&self) -> bool {
        self.state() == ONLINE
    }
    /// Where it listens.
    pub fn place(&self) -> (String, u16) {
        (self.ip(), self.port())
    }
    pub fn port(&self) -> u16 {
        self.port.load(Relaxed)
    }
    /// It says where clients find it. A replica that had no port when it came can have one now.
    pub fn moved(&self, to: Option<Address>) {
        if let (0, Some(a)) = (self.port(), &to) {
            self.port.store(a.port(self.info.tls), Relaxed);
        }
        *self.address.lock().unwrap() = to;
    }
    /// Ends its connection.
    pub fn end(&self) {
        end(&self.info);
    }
    fn ip(&self) -> String {
        if !self.ip.is_empty() {
            return self.ip.clone();
        }
        self.info.addr.rsplit_once(':').map_or("", |x| x.0).trim_matches(['[', ']']).into()
    }
    /// The name of a replica in messages.
    fn name(&self) -> String {
        match (self.ip(), self.port()) {
            (ip, _) if ip.is_empty() => format!("client id #{}", self.info.id),
            (ip, 0) => format!("{ip}:<unknown-replica-port>"),
            (ip, p) => format!("{ip}:{p}"),
        }
    }
    fn give(&self, p: Piece) {
        if let Piece::Bytes(b) = &p
            && self.queued.fetch_add(b.len() as u64, SeqCst) == 0
        {
            self.stuck.store(clock::now_ms(), Relaxed);
        }
        if matches!(p, Piece::File(..)) {
            let _ = self.state.compare_exchange(COPIES, SENDS, SeqCst, SeqCst);
        }
        self.pieces.lock().unwrap().push_back(p);
    }
    /// Seconds since the last answer.
    fn lag(&self, now: u64) -> u64 {
        now.saturating_sub(self.heard.load(Relaxed)) / 1000
    }
    fn word(&self) -> &'static str {
        match self.state() {
            ONLINE => "online",
            SENDS => "send_bulk",
            _ => "wait_bgsave",
        }
    }
}
fn all() -> Vec<Arc<Copy>> {
    srv().repl.list.lock().unwrap().clone()
}
/// Ends the connection of a client at once.
pub fn end(i: &Info) {
    i.dead.store(true, SeqCst);
    i.hang_up();
    srv().mail[i.thread()].put(Mail::Kill { id: i.id });
}
/// Ends the connections of all replicas. They come back and ask under the name that counts then.
pub fn part_with_all() {
    all().iter().for_each(|r| end(&r.info));
}
pub fn count() -> usize {
    srv().repl.list.lock().unwrap().len()
}

// ---- the names and the stream

/// Somebody wants the stream from now on. All other threads are stopped. When nobody wanted it before, changes were
/// not counted, so the history gets a new name.
pub fn want(who: u8) {
    let sv = srv();
    if !sv.feed.wanted(feed::ANY) {
        *sv.repl.names.lock().unwrap() = Names::new();
    }
    let new = who & feed::NAMED != 0 && !sv.feed.wanted(feed::NAMED);
    sv.feed.want(who, true);
    keep();
    if new {
        note();
    }
}
/// Whether somebody needs to know whose history the changes belong to, also after a restart.
pub fn is_named() -> bool {
    srv().feed.wanted(feed::NAMED) || crate::changes::size() > 0
}
/// Sets how much of the stream stays in memory behind those who read it all the time.
pub fn keep() {
    let f = &srv().feed;
    f.keep(if f.wanted(feed::COPY) { past_kept() } else { crate::changes::memory() });
}
/// The same while the data is loaded, when it is not known yet who wants it.
pub fn past_kept() -> u64 {
    backlog().max(crate::changes::memory())
}
/// The log remembers whose history follows from here on. All other threads are stopped.
fn note() {
    let sv = srv();
    if sv.feed.wanted(feed::NAMED) {
        sv.log.note(sv.feed.position());
    }
}
/// The time until the backlog goes away begins now, if no replica is there.
pub fn alone_since_now() {
    let sv = srv();
    sv.repl.lonely.store(if count() == 0 { clock::now_ms() } else { 0 }, SeqCst);
}
/// The history goes on under another name. All other threads are stopped.
pub fn rename(id: String) {
    let sv = srv();
    sv.repl.names.lock().unwrap().go_on_as(id, sv.feed.position());
    note();
}
/// How much of the stream stays for replicas that come back.
pub fn backlog() -> u64 {
    (config::BACKLOG.size() as u64).max(16 << 10)
}
/// This server has the data of another one, up to the place `p`, and follows the stream from there. All other threads
/// are stopped, and there is no log.
pub fn move_to(p: &Past) {
    let sv = srv();
    *sv.repl.names.lock().unwrap() = Names::of(p.id.clone());
    sv.feed.restart(p.at);
    sv.feed.want(feed::COPY | feed::RAW, true);
    keep();
    sv.repl.asked.store(0, SeqCst);
    sv.repl.asked_disk.store(0, SeqCst);
}
/// The server has its data from the disk now. `past`: whose history that is, and our stream goes on there already. The
/// log is not on yet. False: the stream has nothing to do with what the files say about changes before.
pub fn begin(t: &mut Thread, past: Option<&Past>) -> bool {
    let sv = srv();
    let _alone = sv.store.epochs.stop_world(t.id);
    let follows = sv.has(gate::REPLICA);
    // Nobody heard which keys had to go while the data was loaded: who has them still gets everything again.
    let past = past.filter(|_| follows || sv.sum(|s| &s.evicted) == 0);
    if sv.group.on() && sv.store.keys() > 0 {
        sv.group.brings(past.map(|p| &p.id[..]));
    }
    if let Some(p) = past {
        let mut n = Names::of(p.id.clone());
        if !follows {
            // What this server lost at its end may be on others, so what comes now is another history.
            n.go_on_as(random_name(40), p.at);
        }
        *sv.repl.names.lock().unwrap() = n;
        sv.feed.want(feed::COPY, true);
        keep();
        sv.repl.lonely.store(clock::now_ms(), SeqCst);
    } else {
        // What was told while the data was loaded is of no use to anybody.
        no_more(feed::COPY);
        if sv.group.on() && sv.feed.position() == 0 && sv.store.keys() > 0 {
            // Whoever has nothing yet stands at the start of the stream. It has to see that this is another place.
            sv.feed.restart(1);
        }
    }
    if follows {
        link::resume(past);
    }
    past.is_some()
}
/// Nobody names the history while nobody counts the changes.
fn forget_past() {
    if !srv().feed.wanted(feed::ANY) {
        *srv().repl.names.lock().unwrap() = Names::new();
    }
}
/// The other way. The world is stopped here too.
pub fn no_more(who: u8) {
    let f = &srv().feed;
    f.want(who, false);
    keep();
    f.trim();
}
/// Settings changed.
pub fn adjust() {
    let sv = srv();
    keep();
    let needs = config::MIN_REPLICAS.get() > 0 && config::MIN_LAG.get() > 0 && !sv.has(gate::REPLICA);
    sv.gate(gate::MIN_REPLICAS, needs);
}
/// Adds a command to the stream that is not a change. The thread is not in a turn. None: nobody reads it, or this server
/// follows another one.
pub fn say(me: usize, b: &[u8]) -> Option<u64> {
    let sv = srv();
    sv.store.epochs.enter(me);
    let on = sv.feed.wanted(feed::COPY) && !sv.feed.wanted(feed::RAW);
    let at = on.then(|| sv.feed.push_plain(me, b));
    sv.store.epochs.leave(me);
    wake();
    at
}
const PING: &[u8] = b"*1\r\n$4\r\nPING\r\n";
const GETACK: &[u8] = b"*3\r\n$8\r\nREPLCONF\r\n$6\r\nGETACK\r\n$1\r\n*\r\n";
/// The same, and the replica shall bring what it has to its disk first. Others take it for the one above.
const GETACK_DISK: &[u8] = b"*3\r\n$8\r\nREPLCONF\r\n$6\r\nGETACK\r\n$1\r\n!\r\n";
/// Asks all replicas how far they are, unless they were asked behind this place already. The thread is in a turn.
fn ask(t: &mut Thread, place: u64, disk: bool) {
    let sv = srv();
    let before = if disk { &sv.repl.asked_disk } else { &sv.repl.asked };
    // A replica that is about to take over must not find more in the stream.
    if (before.load(SeqCst) < place || place == 0) && !sv.failover.runs() {
        put_question(t, disk);
    }
}
pub fn ask_now(t: &mut Thread) {
    put_question(t, false);
}
fn put_question(t: &mut Thread, disk: bool) {
    let sv = srv();
    if !sv.feed.wanted(feed::COPY) || sv.feed.wanted(feed::RAW) {
        return;
    }
    let at = sv.feed.push_plain(t.id, if disk { GETACK_DISK } else { GETACK }) - GETACK.len() as u64;
    sv.repl.asked.store(at, SeqCst);
    if disk {
        sv.repl.asked_disk.store(at, SeqCst);
    }
    t.pushed = true;
}
/// Up to where a replica has to be to have every change. A request for an answer at the end is none.
pub fn needed() -> u64 {
    let (at, asked) = (srv().feed.position(), srv().repl.asked.load(SeqCst));
    if asked + GETACK.len() as u64 == at { asked } else { at }
}

// ---- the worker of the replicas

/// Something new is in the stream.
#[inline]
pub fn wake() {
    let sv = srv();
    fence(SeqCst);
    crate::mirror::wake();
    crate::changes::wake();
    if sv.repl.hungry.load(Relaxed) {
        sv.mail[sv.workers + helper::COPY].nudge();
    }
}
pub fn is_hungry() -> bool {
    srv().repl.hungry.load(SeqCst)
}
/// Some replica waits for changes, or none does.
pub fn hungry(on: bool) {
    let h = &srv().repl.hungry;
    if h.load(Relaxed) != on {
        h.store(on, SeqCst);
    }
}
pub fn start_worker() {
    static ONE: Once = Once::new();
    ONE.call_once(|| {
        memory::thread("copy", || net::Worker::new(srv().workers + helper::COPY).run());
    });
}
/// How it went to send a replica what is there for it.
pub enum Pour {
    Done,
    /// Others also want their turn.
    More,
    /// The connection takes no more for now.
    Full,
    Gone,
}
/// Bytes for one replica before others get their turn.
const TURN: u64 = 1 << 20;
/// Sends what follows the replies: the copy of all data, then the stream.
pub fn pour(c: &mut Client) -> Pour {
    let sv = srv();
    let Some(x) = &mut c.copy else { return Pour::Done };
    let Some(r) = &x.copy else { return Pour::Done };
    if r.info.dead.load(SeqCst) {
        // The stream may be another one already.
        return Pour::Gone;
    }
    let mut left = TURN;
    while r.state() != ONLINE {
        if x.piece.is_none() {
            (x.piece, x.at) = (r.pieces.lock().unwrap().pop_front(), 0);
        }
        let (sent, size) = match &x.piece {
            None => return Pour::Done,
            Some(Piece::Bytes(b)) => (net::send(&mut c.net, &b[x.at as usize..]), b.len() as u64),
            Some(Piece::File(f, size)) => (net::send_file(&mut c.net, f, x.at, *size, TURN), *size),
            Some(Piece::Failed) => return Pour::Gone,
            Some(Piece::End) => {
                x.piece = None;
                if r.copy_only {
                    let n = r.name();
                    log::note(&format!("RDB transfer completed, rdb only replica ({n}) should be disconnected asap"));
                    return Pour::Gone;
                }
                r.heard.store(clock::now_ms(), Relaxed);
                // Who reads up to a mark must not get more before it says that it saw the mark.
                let mark = r.mark.load(SeqCst);
                r.streams.store(!mark, SeqCst);
                r.state.store(ONLINE, SeqCst);
                log::note(&if mark {
                    format!(
                        "Streamed replica synchronization with replica {} complete. Waiting for REPLCONF ACK from \
                         replica to enable streaming...",
                        r.name()
                    )
                } else {
                    format!("Synchronization with replica {} succeeded", r.name())
                });
                look_at_good();
                break;
            }
        };
        let Some(n) = sent else { return Pour::Gone };
        let n = n as u64;
        x.at += n;
        if matches!(x.piece, Some(Piece::Bytes(_))) {
            r.queued.fetch_sub(n, SeqCst);
        }
        sv.repl.bytes_out.fetch_add(n, Relaxed);
        if n > 0 {
            r.stuck.store(clock::now_ms(), Relaxed);
        }
        let all = matches!(x.piece, Some(Piece::File(..))) && n == TURN;
        if x.at < size && !all {
            return Pour::Full;
        }
        if x.at == size {
            x.piece = None;
        }
        left = left.saturating_sub(n);
        if left == 0 {
            return Pour::More;
        }
    }
    let Some(reader) = r.reader.get().filter(|_| r.streams.load(SeqCst)) else { return Pour::Done };
    let (from, done) = (reader.at(), sv.feed.done());
    let mut at = from;
    let mut end = Pour::Done;
    for p in sv.feed.pieces(from, done.min(from + left)) {
        match net::send(&mut c.net, p) {
            None => return Pour::Gone,
            Some(n) => {
                at += n as u64;
                if n < p.len() {
                    end = Pour::Full;
                    break;
                }
            }
        }
    }
    reader.go_to(at);
    sv.repl.bytes_out.fetch_add(at - from, Relaxed);
    if matches!(end, Pour::Done) && at < done { Pour::More } else { end }
}
/// The replica gets every change as soon as it is there.
pub fn streams(c: &Client) -> bool {
    c.copy.as_ref().and_then(|x| x.copy.as_ref()).is_some_and(|r| r.online() && r.streams.load(SeqCst))
}
/// Bytes that wait for a replica.
pub fn waiting(c: &Client) -> usize {
    let Some(r) = c.copy.as_ref().and_then(|x| x.copy.as_ref()) else { return 0 };
    let behind = r.reader.get().map_or(0, |x| srv().feed.position().saturating_sub(x.at()));
    (r.queued.load(SeqCst) + behind) as usize
}
/// A replica that waits for data hears once in a second that we are still there. True: it does so now.
pub fn keep_alive(c: &mut Client) -> bool {
    let Some(r) = c.copy.as_ref().and_then(|x| x.copy.as_ref()) else { return false };
    let waits = r.state() == WAITS || (r.state() == COPIES && !r.mark.load(SeqCst));
    let quiet = c.copy.as_ref().unwrap().piece.is_none() && r.pieces.lock().unwrap().is_empty();
    if waits && quiet {
        c.out.raw(b"\n");
    }
    waits && quiet
}
/// Some server copies from this one.
pub fn copied() -> bool {
    !srv().repl.list.lock().unwrap().is_empty()
}
/// Waits a moment for replicas whose connections were ended, so that the memory they needed is free.
pub fn wait_until_gone(ids: &[u64]) {
    let (begin, mut n) = (clock::mono_ms(), 0);
    while srv().repl.list.lock().unwrap().iter().any(|r| ids.contains(&r.info.id)) && clock::mono_ms() - begin < 10 {
        densor_store::epoch::wait(&mut n);
    }
    srv().feed.trim();
}
/// The connection of a client is closed.
pub fn gone(c: &mut Client) {
    let Some(r) = c.copy.take().and_then(|x| x.copy) else { return };
    let sv = srv();
    let was = r.state.swap(GONE, SeqCst);
    if let Some(x) = r.reader.get() {
        sv.feed.end_reader(x);
    }
    log::note(&format!("Connection with replica {} lost.", r.name()));
    // Before it leaves the list: who sees that it is gone may come for the next copy at once.
    if r.silent && !r.copy_only && was == ONLINE && !r.old {
        older_files(&r);
    }
    {
        let mut l = sv.repl.list.lock().unwrap();
        l.retain(|x| !Arc::ptr_eq(x, &r));
        if l.is_empty() {
            sv.repl.lonely.store(clock::now_ms(), SeqCst);
        }
    }
    look_at_good();
}
/// A server that cannot read the copy says nothing: it leaves, and asks again. So it gets older files the next time, first
/// those of Redis 7.0, then those of Redis 6.2, as long as nothing is lost by it.
fn older_files(r: &Copy) {
    let mut left = srv().repl.left.lock().unwrap();
    let who = (r.ip(), r.port());
    if r.ack.load(SeqCst) > 0 || srv().config.text("rdb-save-version") != "auto" {
        left.remove(&who);
        return;
    }
    let (next, name) = match r.files {
        None => (Target::Redis70, "Redis 7.0"),
        Some(Target::Redis70) if script::libraries().is_empty() => (Target::Redis5, "Redis 6.2"),
        _ => {
            left.remove(&who);
            return;
        }
    };
    if save::fields_expire() {
        return;
    }
    log::note(&format!("Replica {} left after the copy. It gets the next one as {name} writes files.", r.name()));
    // Nobody makes this list long by asking from many ports.
    if left.len() >= 1000 {
        left.clear();
    }
    left.insert(who, next);
}

// ---- requests of replicas

/// SYNC, and PSYNC with a name and a place.
pub fn sync(c: &mut Ctx, from: Option<(&[u8], &[u8])>) -> Res {
    if c.me.flags & state::REPLICA != 0 {
        return Ok(());
    }
    // Who was here and lost the link may come back: this server may be waiting for exactly that one.
    let roles_change = || Err("NOMASTERLINK Can't SYNC while failing over".into());
    if c.sv.failover.goes() {
        return roles_change();
    }
    if c.sv.has(gate::REPLICA) && !linked() {
        return Err("NOMASTERLINK Can't SYNC while not connected with my master".into());
    }
    if c.out.b.len() > c.me.net.written || c.me.net.flies != 0 {
        return Err("ERR SYNC and PSYNC are invalid with pending output".into());
    }
    let side = c.me.copy.take().unwrap_or_default();
    let mut r = Copy::new(c.me, &side, from.is_none());
    // What the setting says counts more than what happened before.
    if r.files.is_none() && c.sv.config.text("rdb-save-version") == "auto" {
        r.files = c.sv.repl.left.lock().unwrap().get(&(r.ip(), r.port())).copied();
    }
    let r = Arc::new(r);
    c.me.copy = Some(side);
    if (r.no_data || r.no_functions) && !r.eof {
        return Err("ERR Filtered replica requires EOF capability".into());
    }
    log::note(&format!("Replica {} asks for synchronization", r.name()));
    if let Some((id, at)) = from {
        let Some(at) = text::int(at) else {
            log::warn(&format!("Replica {} asks for synchronization but with a wrong offset", r.name()));
            return Err(crate::exec::NOT_INT);
        };
        if go_on(c, &r, id, at) {
            return Ok(());
        }
    }
    // Writes would wait for the whole copy.
    if c.sv.failover.runs() {
        return roles_change();
    }
    c.sv.repl.syncs[0].fetch_add(1, Relaxed);
    enlist(c, r);
    start(true);
    Ok(())
}
/// The client is a replica from now on.
fn enlist(c: &mut Ctx, r: Arc<Copy>) {
    crate::cmd::pubsub::leave_all(c.me);
    c.sv.tracking.forget(c.me);
    c.me.end_multi();
    c.me.flags |= state::REPLICA;
    c.me.copy.as_mut().unwrap().copy = Some(r.clone());
    c.me.regate();
    let mut l = c.sv.repl.list.lock().unwrap();
    l.push(r);
    c.sv.repl.lonely.store(0, SeqCst);
}
/// Goes on with the stream where the replica left it. False when that is not possible.
fn go_on(c: &mut Ctx, r: &Arc<Copy>, id: &[u8], at: i64) -> bool {
    let sv = c.sv;
    let n = sv.repl.names.lock().unwrap().clone();
    // A member of the group also says who wrote what it has.
    let same = r.member.as_ref().and_then(|m| sv.group.same(m, (at - 1).max(0) as u64));
    if same == Some(false) {
        log::note(&format!("{} has changes that did not count. It gets all data again.", r.name()));
        sv.repl.syncs[2].fetch_add(1, Relaxed);
        return false;
    }
    if same.is_none() && !n.same(id, at) {
        if id == b"?" {
            log::note(&format!("Full resync requested by replica {}", r.name()));
            return false;
        }
        if id != n.old.as_bytes() {
            log::note(&format!(
                "Partial resynchronization not accepted: Replication ID mismatch (Replica asked for '{}', my \
                 replication IDs are '{}' and '{}')",
                text::lossy(id),
                n.id,
                n.old
            ));
        } else {
            log::note(&format!(
                "Partial resynchronization not accepted: Requested offset for second ID was {at}, but I can reply up \
                 to {}",
                n.until
            ));
        }
        sv.repl.syncs[2].fetch_add(1, Relaxed);
        return false;
    }
    let on = sv.feed.wanted(feed::COPY);
    sv.feed.trim();
    let Some(reader) = u64::try_from(at - 1).ok().filter(|_| on).and_then(|n| sv.feed.reader(Some(n))) else {
        log::note(&format!(
            "Unable to partial resync with replica {} for lack of backlog (Replica request was: {at}).",
            r.name()
        ));
        if at > sv.feed.position() as i64 + 1 {
            log::warn(&format!(
                "Warning: replica {} tried to PSYNC with an offset that is greater than the master replication offset.",
                r.name()
            ));
        }
        sv.repl.syncs[2].fetch_add(1, Relaxed);
        return false;
    };
    let psync2 = c.me.copy.as_ref().unwrap().psync2;
    c.out.raw(if psync2 { format!("+CONTINUE {}\r\n", n.id) } else { "+CONTINUE\r\n".into() }.as_bytes());
    log::note(&format!(
        "Partial resynchronization request from {} accepted. Sending {} bytes of backlog starting from offset {at}.",
        r.name(),
        sv.feed.position() - reader.at()
    ));
    let _ = r.reader.set(reader);
    r.state.store(ONLINE, SeqCst);
    r.streams.store(true, SeqCst);
    sv.repl.syncs[1].fetch_add(1, Relaxed);
    enlist(c, r.clone());
    look_at_good();
    true
}
/// A replica tells how far it is.
/// `held`: what a member of the group confirms, once it has the stream of this leader.
pub fn answered(c: &mut Ctx, at: i64, disk: Option<i64>, held: Option<i64>) {
    let Some(r) = c.me.copy.as_ref().and_then(|x| x.copy.clone()) else { return };
    if let (Some(m), Some(at)) = (&r.member, held) {
        c.sv.group.held(m, at.max(0) as u64);
    }
    r.ack.fetch_max(at.max(0) as u64, SeqCst);
    r.disk.fetch_max(disk.unwrap_or(0).max(0) as u64, SeqCst);
    r.heard.store(clock::now_ms(), Relaxed);
    if r.online() {
        r.streams.store(true, SeqCst);
    }
    look_at_good();
    serve_waiters();
    c.sv.failover.look(c.t);
}

// ---- the copy of all data

/// Bytes of a copy that may wait for the slowest of its replicas.
const AHEAD: u64 = 32 << 20;
/// Starts a copy for replicas that wait for one, when it is time. `asked`: one of them came just now.
fn start(asked: bool) {
    let (sv, now) = (srv(), clock::now_ms());
    let list = sv.repl.list.lock().unwrap();
    let Some(first) = list.iter().find(|r| r.state() == WAITS) else { return };
    let direct = first.eof && sv.config.on("repl-diskless-sync");
    let wish = |r: &Copy| (r.no_data, r.no_functions, r.files);
    let same = |r: &&Arc<Copy>| r.state() == WAITS && wish(r) == wish(first) && (r.eof || !direct);
    let same: Vec<Arc<Copy>> = list.iter().filter(same).cloned().collect();
    if direct {
        let (delay, most) =
            (sv.config.num("repl-diskless-sync-delay"), sv.config.num("repl-diskless-sync-max-replicas"));
        let longest = same.iter().map(|r| now.saturating_sub(r.since)).max().unwrap_or(0);
        // A member of the group is missed until it has everything.
        let member = same.iter().any(|r| r.member.is_some());
        if longest < delay as u64 * 1000 && !member && !(most > 0 && same.len() as i64 >= most) {
            if asked {
                log::note("Delay next BGSAVE for diskless SYNC");
            }
            return;
        }
    }
    if !sv.save.begin(save::COPY) {
        if asked {
            log::note(match sv.save.job() {
                save::SAVE => "Can't attach the replica to the current BGSAVE. Waiting for next BGSAVE for SYNC",
                save::COPY => "Current BGSAVE has socket target. Waiting for next BGSAVE for SYNC",
                _ => "No BGSAVE in progress, but another BG operation is active. BGSAVE for replication delayed",
            });
        }
        return;
    }
    for r in &same {
        r.mark.store(direct, SeqCst);
        let _ = r.state.compare_exchange(WAITS, COPIES, SeqCst, SeqCst);
    }
    drop(list);
    let to = if direct { "replicas sockets" } else { "disk" };
    log::note(&format!("Starting BGSAVE for SYNC with target: {to}"));
    sv.repl.stop.store(false, SeqCst);
    sv.save.since.store(now, Relaxed);
    memory::thread("copy-data", move || {
        let begun = clock::mono_ms();
        let r = copy(&same, direct);
        sv.repl.copies.fetch_add(1, Relaxed);
        sv.save.took.store(((clock::mono_ms() - begun) / 1000) as i64, Relaxed);
        match &r {
            Ok(()) if direct => {
                let up = same.iter().filter(|r| r.there()).count();
                log::note(&format!("Diskless rdb transfer, done reading from pipe, {up} replicas still up."));
                log::note("Background RDB transfer terminated with success");
            }
            Ok(()) => log::note("Background saving terminated with success"),
            Err(e) => {
                log::warn(&format!("SYNC failed. BGSAVE for replication failed: {e}"));
                log::warn(if direct { "Background transfer error" } else { "Background saving error" });
            }
        }
        let last = if r.is_ok() { Piece::End } else { Piece::Failed };
        same.iter().for_each(|r| r.give(last.clone()));
        sv.save.end();
        sv.mail[sv.workers + helper::COPY].call();
        start(false);
    });
}
/// Gives the replicas a snapshot of all data. Their stream goes on where it was taken.
fn copy(list: &[Arc<Copy>], direct: bool) -> Result<(), String> {
    let (sv, me) = (srv(), srv().workers + helper::SAVE);
    let begin = || {
        let new = !sv.feed.wanted(feed::ANY);
        want(feed::COPY);
        let (at, n) = (sv.feed.position(), sv.repl.names.lock().unwrap().clone());
        for r in list.iter().filter(|r| !r.copy_only && r.there()) {
            let _ = r.reader.set(sv.feed.reader(Some(at)).expect("the place is the next one"));
        }
        (new, at, n, script::libraries(), file_head(at))
    };
    let start = clock::ticks();
    let (snap, (new, at, names, libs, head)) = sv.store.snapshot(me, begin).ok_or("another snapshot is running")?;
    crate::latency::since("fork", start);
    if new {
        let (a, b) = (&names.id, &names.old);
        log::note(&format!("Replication backlog created, my new replication IDs are '{a}' and '{b}'"));
    }
    let bell = &sv.mail[sv.workers + helper::COPY];
    let give = |p: Piece| {
        list.iter().filter(|r| r.there()).for_each(|r| r.give(p.clone()));
        bell.call();
    };
    let hello = format!("+FULLRESYNC {} {at}\r\n", names.id);
    list.iter().filter(|r| !r.old).for_each(|r| r.give(Piece::Bytes(hello.as_bytes().into())));
    bell.call();
    let pid = std::process::id();
    log::note(&format!("Background {} started by pid {pid}", if direct { "RDB transfer" } else { "saving" }));
    let alone = || {
        let alone = !list.iter().any(|r| r.there());
        if alone && !sv.repl.stop.swap(true, SeqCst) {
            log::note(match direct {
                true => "Diskless rdb transfer, last replica dropped, killing fork child.",
                false => "Killing the save for replicas: none of them is there any more.",
            });
        }
        alone || sv.repl.stop.load(SeqCst)
    };
    let libs = if list[0].no_functions { vec![] } else { libs };
    let mut opt = save::leaving();
    if let Some(older) = list[0].files {
        opt.target = older;
    }
    let write = |put: save::Put| match list[0].no_data {
        true => save::write_head(&head, &libs, opt, put),
        false => {
            let to = save::To::Stream(put);
            save::write_snapshot(&snap, &head, &libs, &sv.repl.stop, opt, save::helpers(), to)
        }
    };
    let r = if direct {
        let mark = random_name(40);
        give(Piece::Bytes(format!("$EOF:{mark}\r\n").into_bytes().into()));
        let r = write(&mut |b| {
            give(Piece::Bytes(b.into()));
            while !alone() && list.iter().any(|r| r.there() && r.queued.load(SeqCst) > AHEAD) {
                std::thread::sleep(std::time::Duration::from_micros(200));
            }
            Ok(())
        });
        r.map(|()| give(Piece::Bytes(mark.into_bytes().into())))
    } else {
        file_copy(&write, &alone).map(|(f, size)| {
            give(Piece::Bytes(format!("${size}\r\n").into_bytes().into()));
            give(Piece::File(Arc::new(Nameless::new(f)), size));
        })
    };
    sv.store.end_snapshot(me, snap);
    r
}
/// Writes the data to a file without a name, which is gone when nobody reads it any more.
fn file_copy(
    write: &dyn Fn(save::Put) -> Result<(), String>,
    alone: &(dyn Fn() -> bool + Sync),
) -> Result<(File, u64), String> {
    let name = format!("temp-{}.copy.rdb", std::process::id());
    let why = |e: std::io::Error| text::os(&e);
    let f = File::options().read(true).write(true).create(true).truncate(true).open(&name).map_err(why)?;
    std::fs::remove_file(&name).map_err(why)?;
    let mut size = 0;
    write(&mut |b| {
        alone();
        size += b.len() as u64;
        files::write(&f, b, size - b.len() as u64)
    })?;
    Ok((f, size))
}
/// Ends the copy that runs, and waits for that.
pub fn stop() {
    let sv = srv();
    while sv.save.job() == save::COPY {
        sv.repl.stop.store(true, SeqCst);
        std::thread::sleep(std::time::Duration::from_micros(200));
    }
}
/// What a file says about the place of its data in the stream of changes. All other threads are stopped.
pub fn file_head(at: u64) -> save::Head {
    let sv = srv();
    if !is_named() {
        return vec![];
    }
    let id = sv.repl.names.lock().unwrap().id.clone();
    // A replica that goes on from here gets a change of database with the first change, unless we follow others too.
    let db = if sv.feed.wanted(feed::RAW) { sv.link.db() } else { 0 };
    let mut l = vec![("repl-stream-db", db.to_string()), ("repl-id", id), ("repl-offset", at.to_string())];
    l.extend(sv.group.head());
    l.extend(crate::mirror::head());
    l.extend(crate::changes::head());
    l
}
/// A save in the background ended.
pub fn saved(_: bool) {
    start(false);
}
/// Copies made so far.
pub fn copies() -> u64 {
    srv().repl.copies.load(Relaxed)
}

// ---- how far the others are

fn look_at_good() {
    let (sv, now) = (srv(), clock::now_ms());
    let most = config::MIN_LAG.get().max(0) as u64;
    let n = sv.repl.list.lock().unwrap().iter().filter(|r| r.online() && r.lag(now) <= most).count();
    sv.repl.good.store(n, Relaxed);
}
/// Enough replicas are close behind for a change to be safe.
pub fn enough_replicas() -> bool {
    let least = config::MIN_REPLICAS.get();
    least <= 0 || config::MIN_LAG.get() <= 0 || srv().repl.good.load(Relaxed) as i64 >= least
}
/// Replicas that have everything up to a place, in memory or on disk.
fn have(at: u64, disk: bool) -> i64 {
    let l = srv().repl.list.lock().unwrap();
    l.iter().filter(|r| r.online() && if disk { &r.disk } else { &r.ack }.load(SeqCst) >= at).count() as i64
}
/// Whether this server has everything up to a place on its disk. A log that has no base yet does not.
fn here(at: u64) -> bool {
    srv().log.whole() && srv().log.synced() >= at
}
fn enough(w: &Why) -> bool {
    match *w {
        Why::Copies(n, None, at) => have(at, false) >= n,
        Why::Copies(n, Some(least), at) => have(at, true) >= n && here(at) as i64 >= least,
        _ => false,
    }
}
/// The answer of WAIT and WAITAOF.
pub fn count_copies(o: &mut Out, w: &Why) {
    match *w {
        Why::Copies(_, Some(_), at) => {
            o.array(2);
            o.int(here(at) as i64);
            o.int(have(at, true));
        }
        Why::Copies(_, None, at) => o.int(have(at, false)),
        _ => {}
    }
}
/// WAIT and WAITAOF: `n` replicas and, for the second one, this server on its disk.
pub fn wait(c: &mut Ctx, n: i64, local: Option<i64>, until: u64) {
    // The history may be another one since the last change of this client.
    let at = c.me.sent.min(c.sv.feed.position());
    let why = Why::Copies(n, local, at);
    if enough(&why) || !c.may_block() {
        return count_copies(&mut c.out, &why);
    }
    ask(c.t, at, local.is_some());
    if local.is_some() {
        c.sv.log.sync_soon(at);
    }
    c.wait_for(&[], until, crate::exec::Nil::Bulk, why);
}
/// A client waits now. What it waits for may have come just before.
pub fn waits(w: &Arc<Waiter>) {
    srv().repl.waiters.lock().unwrap().push(w.clone());
    serve_waiters();
}
pub const NO_LOG: &str = "ERR WAITAOF cannot be used when numlocal is set but appendonly is disabled.";
/// Answers those who waited long enough.
pub fn serve_waiters() {
    let sv = srv();
    let mut l = sv.repl.waiters.lock().unwrap();
    l.retain(|w| {
        if w.over() {
            return false;
        }
        let off = matches!(w.why, Why::Copies(_, Some(1..), _)) && !config::APPEND_ONLY.on();
        if !(off || enough(&w.why)) || !w.cancel() {
            return true;
        }
        let b = w.answer(off.then_some(NO_LOG));
        sv.mail[w.info.thread()].put(Mail::Woken { id: w.info.id, b, sent: 0 });
        false
    });
}
/// Replicas that do not have every change yet.
pub fn behind() -> usize {
    let at = needed();
    srv().repl.list.lock().unwrap().iter().filter(|r| r.ack.load(SeqCst) < at).count()
}
/// The server is about to end: asks the replicas how far they are.
pub fn ask_all(me: usize) {
    if let Some(at) = say(me, GETACK) {
        srv().repl.asked.store(at - GETACK.len() as u64, SeqCst);
    }
}
/// Tells in the log which replicas miss something at the end.
pub fn last_words() {
    let (l, at, now) = (all(), needed(), clock::now_ms());
    let mut late = 0;
    for r in l.iter().filter(|r| r.ack.load(SeqCst) < at) {
        late += 1;
        let lag = if r.online() { r.lag(now) } else { 0 };
        log::note(&format!(
            "Lagging replica {} reported offset {} behind master, lag={lag}, state={}.",
            r.name(),
            at - r.ack.load(SeqCst),
            r.word()
        ));
    }
    if !l.is_empty() {
        log::note(&format!("{} of {} replicas are in sync when shutting down.", l.len() - late, l.len()));
    }
}

// ---- regular work

/// Ten times in a second.
pub fn cron() {
    static LOOPS: AtomicU64 = AtomicU64::new(1);
    let (sv, now) = (srv(), clock::now_ms());
    let me = sv.workers + helper::MAIN;
    start(false);
    serve_waiters();
    if sv.feed.wanted(feed::NAMED) {
        sv.feed.trim();
    }
    if sv.repl.second.swap(now / 1000, SeqCst) == now / 1000 {
        return;
    }
    sv.feed.rest();
    let list = all();
    let every = config::REPL_PING.get().max(1) as u64;
    let alive = LOOPS.fetch_add(1, Relaxed) % every == 0 && !list.is_empty();
    if alive && !sv.has(gate::REPLICA) && !sv.failover.runs() {
        say(me, PING);
    }
    let most = config::REPL_TIMEOUT.get().max(1) as u64 * 1000;
    for r in &list {
        let what = match r.state() {
            ONLINE if !r.old && now.saturating_sub(r.heard.load(Relaxed)) > most => "streaming",
            COPIES if r.queued.load(SeqCst) > 0 && now.saturating_sub(r.stuck.load(Relaxed)) > most => "full",
            _ => continue,
        };
        log::warn(&format!("Disconnecting timedout replica ({what} sync): {}", r.name()));
        end(&r.info);
    }
    // What they heard about this server is not true any more. They come back and ask again.
    if list.iter().any(|r| !r.told.is_empty()) {
        let own = Address::own().line();
        list.iter().filter(|r| r.online() && !r.told.is_empty() && r.told != own).for_each(|r| end(&r.info));
    }
    look_at_good();
    let (ttl, lonely) = (sv.config.num("repl-backlog-ttl") as u64, sv.repl.lonely.load(SeqCst));
    let over = ttl != 0 && lonely != 0 && now.saturating_sub(lonely) > ttl * 1000;
    if over && list.is_empty() && !sv.has(gate::REPLICA) && sv.feed.wanted(feed::COPY) && !sv.save.busy() {
        let _alone = sv.store.epochs.stop_world(me);
        if count() == 0 {
            no_more(feed::COPY);
            forget_past();
            log::note(&format!("Replication backlog freed after {ttl} seconds without connected replicas."));
        }
    }
}

// ---- what others ask

/// A server that copies from this one.
pub struct Replica {
    pub ip: String,
    pub port: u16,
    pub tls: bool,
    pub offset: u64,
    pub online: bool,
    pub address: Option<Address>,
    pub state: &'static str,
    /// How many seconds ago it confirmed something.
    pub lag: u64,
    /// Its number in the group.
    pub member: Option<usize>,
}
pub fn replicas() -> Vec<Replica> {
    let now = clock::now_ms();
    let one = |r: &Arc<Copy>| {
        let online = r.online();
        Replica {
            ip: r.ip(),
            port: r.port(),
            tls: r.info.tls,
            offset: r.ack.load(SeqCst),
            online,
            address: r.address.lock().unwrap().clone(),
            state: r.word(),
            lag: if online { r.lag(now) } else { 0 },
            member: r.member.as_ref().map(|m| m.number),
        }
    };
    all().iter().map(one).collect()
}

/// Bytes copied in and out.
pub fn bytes() -> (u64, u64) {
    let r = &srv().repl;
    (r.bytes_in.load(Relaxed), r.bytes_out.load(Relaxed))
}
pub fn syncs() -> [u64; 3] {
    std::array::from_fn(|i| srv().repl.syncs[i].load(Relaxed))
}
/// DEBUG CHANGE-REPL-ID.
pub fn new_id() {
    *srv().repl.names.lock().unwrap() = Names::new();
    note();
}
/// Sets the counters back.
pub fn forget() {
    let r = &srv().repl;
    r.syncs.iter().chain([&r.bytes_in, &r.bytes_out]).for_each(|c| c.store(0, Relaxed));
}
/// The fields of INFO about replication.
pub fn info(f: &mut dyn FnMut(&str, String)) {
    let sv = srv();
    link::info(f);
    let list = replicas();
    f("connected_slaves", list.len().to_string());
    if config::MIN_REPLICAS.get() > 0 && config::MIN_LAG.get() > 0 {
        f("min_slaves_good_slaves", sv.repl.good.load(Relaxed).to_string());
    }
    for (i, Replica { ip, port, offset, state, lag, .. }) in list.iter().enumerate() {
        f(&format!("slave{i}"), format!("ip={ip},port={port},state={state},offset={offset},lag={lag}"));
    }
    if let Some((state, [keys, refused], trouble)) = crate::takeover::info() {
        f("takeover_state", state.into());
        f("takeover_keys", keys.to_string());
        f("takeover_keys_refused", refused.to_string());
        f("takeover_last_error", trouble);
    }
    if let Some((state, waiting, refused, trouble)) = crate::mirror::info() {
        f("mirror_state", state.into());
        f("mirror_keys_waiting", waiting.to_string());
        f("mirror_keys_refused", refused.to_string());
        f("mirror_last_error", trouble);
    }
    f("master_failover_state", sv.failover.word().into());
    let n = sv.repl.names.lock().unwrap().clone();
    f("master_replid", n.id);
    f("master_replid2", n.old);
    sv.feed.trim();
    let (on, tail, at) = (sv.feed.wanted(feed::COPY), sv.feed.tail(), sv.feed.position());
    f("master_repl_offset", at.to_string());
    f("second_repl_offset", n.until.to_string());
    f("repl_backlog_active", (on as u8).to_string());
    f("repl_backlog_size", sv.config.num("repl-backlog-size").to_string());
    f("repl_backlog_first_byte_offset", if on { tail + 1 } else { 0 }.to_string());
    f("repl_backlog_histlen", if on { at - tail } else { 0 }.to_string());
}
