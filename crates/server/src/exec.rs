//! Runs one command: checks, locks, the handler, then what others must learn from it.
//!
//! A command that reads one key takes no lock. Every other one locks the segments of all its keys first, in order.
//! EXEC and scripts hold the locks of all keys they name. A script that touches another key gets its lock on the way
//! if nobody has it, and otherwise stops all other threads. Only one such script runs at a time, so two of them never
//! wait for each other. What works on whole databases runs while all other threads are stopped.
use crate::client::{Client, Gate, Queued, state};
use crate::command::{Command, Place, flag};
use crate::interest::Waiter;
use crate::resp::Out;
use crate::server::{Server, Stats, gate, srv};
use crate::{clock, config, entries, notify};
use densor_store::db::{Db, Edit, Key, Local, Store};
use densor_store::epoch::{self, Stopped};
use densor_store::list::ListRef;
use densor_store::map::{HashRef, SetRef};
use densor_store::record::{HEAP, Kind, Rec};
use densor_store::stream::Stream;
use densor_store::tidy::Gone;
use densor_store::value::{Typed, Value, View};
use densor_store::zset::ZSetRef;
use std::borrow::Cow;
use std::cell::{Cell, RefCell};
use std::collections::VecDeque;
use std::sync::Arc;
use std::sync::atomic::Ordering::*;

pub type Args<'a> = &'a [&'a [u8]];
pub type Handler = fn(&mut Ctx, Args) -> Res;
pub type Res<T = ()> = Result<T, Fail>;

/// An error reply. The text starts with its code, such as `ERR`.
#[derive(Debug, Clone, PartialEq)]
pub struct Fail(pub Cow<'static, str>);
impl From<&'static str> for Fail {
    fn from(s: &'static str) -> Fail {
        Fail(Cow::Borrowed(s))
    }
}
impl From<String> for Fail {
    fn from(s: String) -> Fail {
        Fail(Cow::Owned(s))
    }
}
pub const WRONG_TYPE: Fail = Fail(Cow::Borrowed("WRONGTYPE Operation against a key holding the wrong kind of value"));
pub const SYNTAX: Fail = Fail(Cow::Borrowed("ERR syntax error"));
pub const NOT_INT: Fail = Fail(Cow::Borrowed("ERR value is not an integer or out of range"));
pub const NOT_FLOAT: Fail = Fail(Cow::Borrowed("ERR value is not a valid float"));
pub const NO_KEY: Fail = Fail(Cow::Borrowed("ERR no such key"));

/// Commands for the log and for replicas, with the database each belongs to.
#[derive(Default)]
pub struct Effects {
    pub buf: Vec<u8>,
    pub parts: Vec<(u32, usize)>,
}
impl Effects {
    pub fn is_empty(&self) -> bool {
        self.parts.is_empty()
    }
    pub fn add(&mut self, db: usize, args: &[&[u8]]) {
        crate::resp::encode(&mut self.buf, args);
        self.parts.push((db as u32, self.buf.len()));
    }
    /// The same for something that nobody asked for. Readers of the change stream see the reason.
    pub fn add_for(&mut self, reason: &[u8], db: usize, args: &[&[u8]]) {
        if srv().feed.wanted(crate::feed::STREAM) {
            crate::resp::encode(&mut self.buf, &[b"PING", reason]);
        }
        self.add(db, args);
    }
    pub fn clear(&mut self) {
        self.buf.clear();
        self.parts.clear();
        if self.buf.capacity() > 1 << 20 {
            *self = Effects::default();
        }
    }
}

/// What one thread needs to run commands.
pub struct Thread {
    pub id: usize,
    pub l: Local,
    /// Wall clock in milliseconds, refreshed for each command. It stands still in scripts and transactions.
    pub now: u64,
    /// The same in ticks.
    pub at: u64,
    /// Wall clock in microseconds and ticks at one moment of the last millisecond.
    mark: (u64, u64),
    /// So many ticks after the mark `now` is over.
    until: u64,
    pub st: &'static Stats,
    pub fx: Effects,
    /// Changes go to the log or to replicas.
    pub feeding: bool,
    /// What this thread runs comes from a stream or a file already, so it never goes to ours.
    pub quiet: bool,
    /// Changes went to the stream in this turn.
    pub pushed: bool,
    /// Commands inside EXEC or a script.
    pub depth: u32,
    /// All other threads are stopped, by this one.
    world: Option<Stopped<'static>>,
    /// Database number and segment of every lock. Sorted until a script asks for more.
    locks: Vec<(u32, u32)>,
    held: Held,
    writes: bool,
    /// Whoever reads without a lock waits until they are given back.
    hides: bool,
    pub places: Vec<Place>,
    /// Keys that changed and that a client waits for.
    pub ready: VecDeque<(u32, Vec<u8>)>,
    serving: bool,
    pub lua: Option<Box<crate::script::Lua>>,
    /// Keys that changed, for clients that cache them.
    pub changes: crate::tracking::Changes,
    /// The client whose command runs here in its place, and the news it gets after the reply.
    pub serves: u64,
    pub later: Vec<(usize, crate::net::Mail)>,
    /// Mail of this thread for its own clients.
    pub own: Vec<crate::net::Mail>,
    /// The limit for memory was reached when the command started.
    pub full: bool,
    /// What this thread used when it last looked at the limit, see `evict::make_room`.
    pub looked: i64,
    pub picks: densor_store::evict::Picks,
    /// Memory was over the limit when this thread last looked, and there will be more room in a moment.
    pub room_comes: bool,
    /// Keys that a command found expired and could not remove at once.
    over: Vec<(u32, Vec<u8>)>,
    /// The reply has to wait until no other thread works with the rules that were true before.
    pub settle: bool,
    /// Commands run so far.
    pub ran: u64,
    /// When the last command of a row ended, in ticks: the next one starts then. 0 outside of a row.
    pub last: u64,
    /// The hash of the first key of the command that runs: address and length of the key, hash.
    pub known: (usize, usize, u64),
    /// This one only answers clients while another on the same thread is in the middle of something. It takes no
    /// locks, and runs only what is allowed while a script is slow.
    pub aside: bool,
    /// This one runs requests while another on the same thread waits, or works for long. That one may hold locks, so
    /// this one never waits for a lock: a request that does not get its locks at once comes again later.
    pub open: bool,
    /// Only what does not take long, please.
    pub quick: bool,
    /// The next request of the client that is served is for the same key.
    pub again: bool,
    /// The lock of a request like that, which stays for the next one: when it was taken, in ticks. 0 for none.
    kept: u64,
    /// A part of the data is still on the disk.
    pub start: Option<std::sync::Arc<crate::frames::Start>>,
    /// Set only during a password reply, once per worker instead of once per connection.
    pub password: Option<Box<crate::acl::password::Answer>>,
}
thread_local! {
    static ID: Cell<usize> = const { Cell::new(usize::MAX) };
    /// What the store's own work tells about keys goes through here: the thread itself is busy then.
    static SIDE: RefCell<Option<Box<Thread>>> = const { RefCell::new(None) };
    /// Ticks that went to requests in the middle of another one. That one did not take them.
    static LENT: Cell<u64> = const { Cell::new(0) };
}
pub fn lent() -> u64 {
    LENT.get()
}
pub fn set_lent(ticks: u64) {
    LENT.set(ticks)
}
impl Thread {
    /// Others have to hear of something that it did.
    fn told(&self) -> bool {
        !self.own.is_empty() || !self.changes.is_empty()
    }
    pub fn new(id: usize) -> Thread {
        let sv = srv();
        ID.set(id);
        Thread {
            id,
            l: sv.store.local(id),
            now: clock::now_ms(),
            at: 0,
            until: 0,
            mark: (clock::now_us(), clock::ticks()),
            st: &sv.stats[id],
            fx: Effects::default(),
            feeding: false,
            quiet: false,
            pushed: false,
            depth: 0,
            world: None,
            locks: vec![],
            held: Held::default(),
            writes: false,
            hides: false,
            places: vec![],
            ready: VecDeque::new(),
            serving: false,
            lua: None,
            changes: Default::default(),
            serves: 0,
            later: vec![],
            own: vec![],
            full: false,
            looked: 0,
            room_comes: false,
            picks: Default::default(),
            over: vec![],
            settle: false,
            ran: 0,
            last: 0,
            known: (0, 0, 0),
            aside: false,
            open: false,
            quick: false,
            again: false,
            kept: 0,
            start: None,
            password: None,
        }
    }
    /// Gives back a lock that stayed for the next request.
    #[inline(always)]
    pub fn let_go(&mut self) {
        if self.kept != 0 {
            self.kept = 0;
            srv().store.unlock_all(&self.locks, true, self.hides);
            self.locks.clear();
        }
    }
    /// Whether the lock may stay after a command that began at `start`: nothing is left to do that needs other locks, and
    /// it was not taken long ago.
    #[inline(always)]
    fn may_keep(&self, start: u64) -> bool {
        /// Microseconds.
        const LONG: f64 = 10.0;
        let nothing = self.ready.is_empty() && self.over.is_empty() && !self.settle && self.held.noted == 0;
        nothing && (self.kept == 0 || (start.wrapping_sub(self.kept)) as f64 * srv().us_per_tick < LONG)
    }
    /// Start of a turn: reads the clock, unless that was less than a millisecond ago.
    pub fn sync_clock(&mut self) {
        let ticks = clock::ticks();
        if ticks.wrapping_sub(self.mark.1) as f64 * srv().us_per_tick >= 1000.0 {
            self.mark = (clock::now_us(), ticks);
            self.until = 0;
        }
        self.tick(ticks);
        self.look_at_feed();
    }
    /// Somebody may want changes since the last look. The answer holds as long as this thread does not wait for others.
    #[inline(always)]
    pub fn look_at_feed(&mut self) {
        self.feeding = !self.quiet && srv().feed.on();
    }
    #[inline(always)]
    fn tick(&mut self, ticks: u64) {
        self.at = ticks;
        if ticks.saturating_sub(self.mark.1) >= self.until {
            self.next_ms();
        }
    }
    fn next_ms(&mut self) {
        self.now = self.now_us() / 1000;
        self.l.now = self.now;
        self.until = (((self.now + 1) * 1000 - self.mark.0) as f64 / srv().us_per_tick) as u64;
    }
    fn us(&self, ticks: u64) -> u64 {
        self.mark.0 + (ticks.saturating_sub(self.mark.1) as f64 * srv().us_per_tick) as u64
    }
    /// The time of `now` in microseconds.
    pub fn now_us(&self) -> u64 {
        self.us(self.at)
    }
    /// This very moment, also in the middle of a script.
    pub fn moment(&self) -> u64 {
        self.us(clock::ticks())
    }
    #[inline(always)]
    fn key<'k>(&self, s: &Store, b: &'k [u8]) -> Key<'k> {
        let (at, len, h) = self.known;
        if (b.as_ptr() as usize, b.len()) == (at, len) { Key { b, h } } else { s.key(b) }
    }
    /// The memory is over its limit.
    pub fn full(&self) -> bool {
        self.full && srv().has(gate::MEMORY)
    }
    /// All other threads are stopped.
    #[inline(always)]
    pub fn alone(&self) -> bool {
        self.world.is_some()
    }
}

/// A command that has to wait.
pub struct Block {
    pub keys: Vec<Vec<u8>>,
    /// Milliseconds since 1970, 0 for no end.
    pub until: u64,
    /// The reply when the time is over.
    pub nil: Nil,
    pub why: Why,
    /// The command to run later, when it differs from the one that was sent.
    pub args: Option<Vec<Vec<u8>>>,
}
#[derive(Clone, Copy, PartialEq, Debug)]
pub enum Nil {
    Array,
    Bulk,
}
#[derive(Clone, Copy, PartialEq, Debug)]
pub enum Why {
    /// Takes elements away, so nobody else can be served once the key is gone.
    Pop(Kind),
    Read,
    /// Reads for a group: also ends when the stream or its group goes away.
    Group,
    /// WAIT and WAITAOF: so many replicas have everything up to a place, the last number. With the second number they
    /// have it on their disk, and so does this server if it is 1.
    Copies(i64, Option<i64>, u64),
    /// FLUSHALL and FLUSHDB: the memory of so many emptied databases.
    Free(u64),
    /// SHUTDOWN: the end of the server.
    End(crate::cron::Ending),
    /// The password check must finish before this request can run.
    Password,
    /// MIGRATE: another thread hands keys over.
    Move,
    /// Reads the change stream: another thread finds the entries.
    Changes,
}

/// A value that may be looked at next to others, while the locks of the command are held.
pub struct Opened {
    v: View<'static>,
    _tmp: Box<Vec<u8>>,
}
impl Opened {
    pub fn view(&self) -> &View<'_> {
        &self.v
    }
}

/// What a command saw of its keys before it gave their locks back, see `Ctx::apart`.
pub struct Apart {
    seen: Vec<(usize, u64)>,
    /// Holds on the large values.
    held: Vec<Value>,
}

pub struct Ctx<'a> {
    pub t: &'a mut Thread,
    pub me: &'a mut Client,
    pub cmd: &'static Command,
    pub out: Out,
    pub sv: &'static Server,
    pub s: &'static Store,
    pub db: &'static Db,
    pub now: u64,
    /// The moment that decides whether a key is expired. 0 for commands of a primary: it decides itself.
    pub at: u64,
    /// The locks of all keys are held.
    pub held: bool,
    pub dirty: u64,
    /// The handler said what goes to the log.
    custom: bool,
    pub block: Option<Box<Block>>,
}

macro_rules! looks {
    ($($name:ident $kind:ident $t:ty;)*) => { $(
        /// Reads a value of one type. Another type is an error.
        #[inline]
        pub fn $name<R>(&mut self, key: &[u8], f: impl FnOnce(&mut Out, Option<$t>) -> R) -> Res<R> {
            self.look(key, |out, v| match v {
                None => Ok(f(out, None)),
                Some(View::$kind(x)) => Ok(f(out, Some(x))),
                _ => Err(WRONG_TYPE),
            })
        }
    )* };
}
impl Ctx<'_> {
    #[inline(always)]
    pub fn key<'k>(&self, b: &'k [u8]) -> Key<'k> {
        self.t.key(self.s, b)
    }
    /// Reads any value.
    #[inline]
    pub fn look<R>(&mut self, key: &[u8], f: impl FnOnce(&mut Out, Option<View>) -> R) -> R {
        let k = self.key(key);
        let (out, mut hit) = (&mut self.out, false);
        let r = self.db.read(self.s, &k, self.at, self.held, |v| {
            hit = v.is_some();
            f(out, v.map(|v| v.0))
        });
        self.seen(&k, hit);
        r
    }
    /// Reads a string together with its expiry, 0 for none. `count`: this is a lookup of the client's.
    #[inline]
    pub fn text_until<R>(
        &mut self,
        key: &[u8],
        count: bool,
        f: impl FnOnce(&mut Out, Option<(&[u8], u64)>) -> R,
    ) -> Res<R> {
        let k = self.key(key);
        let (out, mut hit) = (&mut self.out, false);
        let r = self.db.read(self.s, &k, self.at, self.held, |v| {
            hit = v.is_some();
            match v {
                None => Ok(f(out, None)),
                Some((View::Str(v), exp)) => Ok(f(out, Some((v, exp)))),
                _ => Err(WRONG_TYPE),
            }
        });
        if count {
            self.seen(&k, hit);
        }
        r
    }
    looks! {
        text Str &[u8];
        list List ListRef;
        hash Hash HashRef;
        members Set SetRef;
        zset ZSet ZSetRef;
        stream Stream &Stream;
    }
    /// Opens a value for commands with several keys. It must not be used after the key was changed.
    pub fn open(&mut self, key: &[u8]) -> Option<Opened> {
        debug_assert!(self.held || self.t.alone());
        let k = self.key(key);
        let r = self.db.head(self.s, &k, self.at, self.held);
        self.seen(&k, r.is_some());
        let r = r?;
        r.seen();
        let mut tmp = Box::new(vec![]);
        // SAFETY: the locks keep the value alive and unchanged, and the turn keeps the record. `tmp` does not move.
        let v = unsafe {
            let into: &'static mut Vec<u8> = &mut *(&mut *tmp as *mut Vec<u8>);
            if r.has(HEAP) {
                View::large(r.kind(), r.heap(), into)
            } else {
                std::mem::transmute::<View<'_>, View<'static>>(r.small(into))
            }
        };
        Some(Opened { v, _tmp: tmp })
    }
    /// Gives back the locks of all keys, when the command needs them no more.
    pub fn release(&mut self) {
        let t = &mut *self.t;
        if self.held && t.depth == 0 && !t.open && !t.alone() {
            self.s.unlock_all(&t.locks, t.writes, t.hides);
            t.locks.clear();
            self.held = false;
        }
    }
    /// Which record a key has, and which large value. Nothing when the key is not there.
    fn traces(&self, keys: Args) -> Vec<(usize, u64)> {
        let one = |r: Rec| (r.p as usize, if r.has(HEAP) { r.heap() } else { 0 });
        keys.iter().map(|k| self.db.head(self.s, &self.key(k), self.at, true).map_or((0, 0), one)).collect()
    }
    /// Gives the locks back for the time of a long calculation with values that were opened. They stay as they are now:
    /// whoever wants to change a large one makes a copy of what changes, and small ones are never changed in place.
    /// `size`: elements of all of them. Nothing happens when there are few, or in a transaction. See `again`.
    pub fn apart(&mut self, keys: Args, size: usize) -> Option<Apart> {
        const MANY: usize = 10_000;
        let t = &*self.t;
        if size < MANY || !self.held || t.depth > 0 || t.open || t.alone() {
            return None;
        }
        let seen = self.traces(keys);
        let one = |k: &&[u8]| self.db.hold(&self.db.head(self.s, &self.key(k), self.at, true)?);
        let held = keys.iter().filter_map(one).collect();
        self.s.unlock_all(&t.locks, t.writes, t.hides);
        self.held = false;
        Some(Apart { seen, held })
    }
    /// The calculation is over, and nothing uses the opened values any more. A command that writes has its locks again
    /// then. True when a key has changed meanwhile, so that the result cannot be written down.
    pub fn again(&mut self, keys: Args, x: Option<Apart>) -> bool {
        let Some(x) = x else { return false };
        let t = &mut *self.t;
        if !t.writes {
            t.locks.clear();
        } else {
            self.s.lock_all(t.id, &t.locks, true, t.hides);
            t.look_at_feed();
            // Another database may have this number now.
            self.db = self.s.db(self.me.db);
            self.held = true;
        }
        let same = !self.held || self.traces(keys) == x.seen;
        x.held.into_iter().for_each(|v| self.s.let_loose(v));
        !same
    }
    /// Counts a lookup, and removes a key that was found expired.
    pub fn seen(&mut self, k: &Key, hit: bool) {
        if hit {
            return self.t.st.hits.add(1);
        }
        self.t.st.misses.add(1);
        if self.db.timed_ever() && self.db.head(self.s, k, 0, self.held).is_some() {
            self.over(k.b);
        }
        if config::NOTIFY.on() {
            notify::event(self.t, self.me.db, notify::MISS, "keymiss", k.b);
        }
    }
    /// A key was found expired. It goes as soon as this thread holds no lock.
    pub fn over(&mut self, key: &[u8]) {
        if self.at != 0 && self.sv.may_expire() {
            self.t.over.push((self.me.db as u32, key.to_vec()));
        }
    }
    pub fn exists(&mut self, key: &[u8]) -> bool {
        self.kind(key).is_some()
    }
    pub fn kind(&mut self, key: &[u8]) -> Option<Kind> {
        self.db.head(self.s, &self.key(key), self.at, self.held).map(|r| r.kind())
    }
    /// Expiry of a key in milliseconds since 1970, 0 for none.
    pub fn expiry(&mut self, key: &[u8]) -> Option<u64> {
        self.db.head(self.s, &self.key(key), self.at, self.held).map(|r| r.exp)
    }
    /// Err when the key exists and holds another type.
    pub fn check_kind(&mut self, key: &[u8], kind: Kind) -> Res<bool> {
        match self.kind(key) {
            None => Ok(false),
            Some(k) if k == kind => Ok(true),
            _ => Err(WRONG_TYPE),
        }
    }
    /// Changes a value of one type, see `Db::update`.
    #[inline]
    pub fn edit<T: Typed, R>(&mut self, key: &[u8], f: impl FnOnce(&mut Out, &mut T, &mut Edit) -> R) -> Res<R> {
        debug_assert!(self.held || self.t.alone(), "a change needs a lock");
        let (k, before) = (self.key(key), self.t.l.born);
        let (out, l) = (&mut self.out, &mut self.t.l);
        let r = self.db.update::<T, R>(self.s, l, &k, self.at, |v, e| f(out, v, e)).or(Err(WRONG_TYPE));
        self.born(key, before);
        r
    }
    pub fn set(&mut self, key: &[u8], val: &[u8], exp: u64) {
        let (k, before) = (self.key(key), self.t.l.born);
        self.db.set(self.s, &mut self.t.l, &k, val, exp);
        self.born(key, before);
    }
    pub fn put(&mut self, key: &[u8], v: densor_store::value::Value, exp: u64) {
        let (k, before) = (self.key(key), self.t.l.born);
        self.db.put(self.s, &mut self.t.l, &k, v, exp);
        self.born(key, before);
    }
    /// Sends the event for a key that was not there before.
    #[inline(always)]
    fn born(&mut self, key: &[u8], before: u64) {
        if self.t.l.born != before && config::NOTIFY.get() & notify::NEW != 0 {
            notify::event(self.t, self.db.number.load(Relaxed) as usize, notify::NEW, "new", key);
        }
    }
    pub fn remove(&mut self, key: &[u8]) -> bool {
        let k = self.key(key);
        self.db.remove(self.s, &mut self.t.l, &k)
    }

    // ---- what others learn

    /// A key changed: counts the change, tells those who watch, wait for or cache the key, and sends the event.
    pub fn changed(&mut self, class: i64, event: &str, key: &[u8]) {
        self.dirty += 1;
        self.touched(self.me.db, key);
        self.event(class, event, key);
    }
    #[inline(always)]
    pub fn touched(&mut self, db: usize, key: &[u8]) {
        touched(self.t, db, key, if self.me.flags & state::NO_LOOP != 0 { self.me.id } else { 0 })
    }
    #[inline(always)]
    pub fn event(&mut self, class: i64, event: &str, key: &[u8]) {
        if config::NOTIFY.get() & class != 0 {
            notify::event(self.t, self.me.db, class, event, key);
        }
    }
    /// Sends this to the log and to replicas instead of the command itself. May be called several times.
    pub fn send(&mut self, args: &[&[u8]]) {
        self.send_to(self.me.db, args)
    }
    pub fn send_to(&mut self, db: usize, args: &[&[u8]]) {
        self.custom = true;
        if self.t.feeding {
            self.t.fx.add(db, args);
        }
    }
    /// Nothing goes to the log for this command.
    pub fn send_nothing(&mut self) {
        self.custom = true;
    }
    /// Whether the client may be made to wait.
    pub fn may_block(&self) -> bool {
        self.t.depth == 0 && self.me.flags & state::NO_BLOCK == 0
    }
    /// Now or later, for a timeout in seconds as a client writes it. Err when it makes no sense.
    pub fn deadline(&self, b: &[u8], ms: bool) -> Res<u64> {
        let hex = || u64::from_str_radix(std::str::from_utf8(b.strip_prefix(b"0x")?).ok()?, 16).ok().map(|n| n as f64);
        let v = match ms {
            true => crate::text::int(b).map(|n| n as f64),
            false => crate::text::float(b).or_else(hex).map(|s| s * 1000.0),
        };
        let what = if ms {
            "ERR timeout is not an integer or out of range"
        } else {
            "ERR timeout is not a float or out of range"
        };
        let v = v.ok_or(what)?;
        if v < 0.0 {
            return Err("ERR timeout is negative".into());
        }
        if v > (i64::MAX as u64 - self.now) as f64 {
            return Err("ERR timeout is out of range".into());
        }
        Ok(if v == 0.0 { 0 } else { self.now + v.ceil() as u64 })
    }
    pub fn wait_for(&mut self, keys: &[&[u8]], until: u64, nil: Nil, why: Why) {
        let keys = keys.iter().map(|k| k.to_vec()).collect();
        self.block = Some(Box::new(Block { keys, until, nil, why, args: None }));
    }
    /// For commands that run alone: takes the lock of a key before they change it, as the store expects.
    pub fn own<R>(&mut self, key: &[u8], f: impl FnOnce(&mut Self) -> R) -> R {
        if self.held {
            return f(self);
        }
        let k = self.key(key);
        let seg = [(self.me.db as u32, self.db.seg_of(k.h) as u32)];
        self.s.lock_all(self.t.id, &seg, true, false);
        self.held = true;
        if self.db.timed_ever() && self.at != 0 && self.sv.may_expire() {
            purge(self.t, self.db, &k, self.at);
        }
        let r = f(self);
        self.held = false;
        self.s.unlock_all(&seg, true, false);
        r
    }
    /// An event and a mark for a key of another database.
    pub fn changed_in(&mut self, db: usize, class: i64, event: &str, key: &[u8]) {
        self.dirty += 1;
        self.touched(db, key);
        if config::NOTIFY.get() & class != 0 {
            notify::event(self.t, db, class, event, key);
        }
    }
}
/// Tells those who watch, wait for or cache a key that it changed. `by`: the client that does it, if it does not want to
/// hear of what it changes itself.
#[inline(always)]
pub fn touched(t: &mut Thread, db: usize, key: &[u8], by: u64) {
    let sv = srv();
    if sv.interest.active() {
        sv.interest.touch(db as u32, key, false, &mut t.ready);
    }
    if sv.tracking.active() {
        sv.tracking.changed(t, key, by);
    }
}
/// Removes a key whose time is over. The lock is held.
pub fn purge(t: &mut Thread, db: &Db, k: &Key, now: u64) -> bool {
    let s = &srv().store;
    if !db.find(s, k).is_some_and(|h| h.rec.expired(now)) {
        return false;
    }
    db.remove(s, &mut t.l, k);
    t.st.expired.add(1);
    key_gone(t, db.number.load(Relaxed) as usize, k.b, true);
    true
}
/// Tells others that the server removed a key by itself: its time was over, or its room was needed.
pub fn key_gone(t: &mut Thread, n: usize, key: &[u8], over: bool) {
    let sv = srv();
    if t.feeding {
        let lazy = if over { sv.lazy_expire() } else { sv.config.on("lazyfree-lazy-eviction") };
        let reason = if over { entries::EXPIRED } else { entries::EVICTED };
        t.fx.add_for(reason, n, &[if lazy { b"UNLINK" } else { b"DEL" }, key]);
    }
    if sv.interest.active() {
        sv.interest.touch(n as u32, key, over, &mut t.ready);
    }
    if sv.tracking.active() {
        sv.tracking.changed(t, key, 0);
    }
    if config::NOTIFY.on() {
        let (class, event) = if over { (notify::EXPIRED, "expired") } else { (notify::EVICTED, "evicted") };
        notify::event(t, n, class, event, key);
    }
}
/// What the store removed by itself. It holds the lock of the key.
pub fn gone(db: &Db, g: Gone) {
    SIDE.with_borrow_mut(|side| {
        let t = side.get_or_insert_with(|| Box::new(Thread::new(ID.get())));
        t.feeding = srv().feed.on();
        let n = db.number.load(Relaxed) as usize;
        match g {
            Gone::Expired(k) => key_gone(t, n, k, true),
            Gone::Evicted(k) => key_gone(t, n, k, false),
            Gone::Fields(k, names, whole) => fields_gone(t, n, k, names, whole),
        }
        commit(t);
    })
}
/// Whether `gone` told something on this thread, which serves clients and has not passed it on yet.
pub fn has_gone() -> bool {
    SIDE.with_borrow(|side| side.as_ref().is_some_and(|x| x.pushed || !x.ready.is_empty() || x.told()))
}
/// Passes on what `gone` told on a thread that serves clients: whom to serve, and what to send.
pub fn take_gone(t: &mut Thread) {
    SIDE.with_borrow_mut(|side| {
        let Some(x) = side.as_mut() else { return };
        crate::tracking::broadcast(x);
        t.pushed |= std::mem::take(&mut x.pushed);
        t.ready.append(&mut x.ready);
        t.own.append(&mut x.own);
    });
    serve(t);
}
/// Serves the clients that waited for a key which `gone` told about. The thread is not in a turn.
pub fn after_gone() {
    SIDE.with_borrow_mut(|side| {
        let Some(t) = side.as_mut() else { return };
        if std::mem::take(&mut t.pushed) {
            crate::repl::wake();
        }
        if !t.ready.is_empty() {
            let e = &srv().store.epochs;
            e.enter(t.id);
            t.sync_clock();
            serve(t);
            e.leave(t.id);
        }
    })
}
/// Removes the expired keys that commands came across.
#[cold]
fn sweep(t: &mut Thread) {
    let now = t.now;
    for (n, key) in std::mem::take(&mut t.over) {
        let k = srv().store.key(&key);
        let f = |t: &mut Thread, db: &Db| {
            purge(t, db, &k, now);
            commit(t);
        };
        if t.open {
            // If it stays, the next one comes across it.
            try_locked(t, n as usize, &k, f);
        } else {
            locked(t, n as usize, &k, f);
        }
    }
}
/// Tells others that fields of a hash are over, and whether the hash went with them.
pub fn fields_gone(t: &mut Thread, n: usize, key: &[u8], names: &[Vec<u8>], whole: bool) {
    if t.feeding {
        let mut v: Vec<&[u8]> = vec![b"HDEL", key];
        v.extend(names.iter().map(|x| &x[..]));
        t.fx.add_for(entries::EXPIRED, n, &v);
    }
    touched(t, n, key, 0);
    notify::event(t, n, notify::HASH, "hexpired", key);
    if whole {
        notify::event(t, n, notify::GENERIC, "del", key);
    }
}
/// Runs `f` with the lock of a key, for a thread that holds no other.
pub fn locked<R>(t: &mut Thread, n: usize, k: &Key, f: impl FnOnce(&mut Thread, &Db) -> R) -> R {
    let s = &srv().store;
    let seg = [(n as u32, s.db(n).seg_of(k.h) as u32)];
    s.lock_all(t.id, &seg, true, false);
    t.look_at_feed();
    let r = f(t, s.db(n));
    s.unlock_all(&seg, true, false);
    r
}
/// The same without waiting. None when another thread has the lock.
pub fn try_locked<R>(t: &mut Thread, n: usize, k: &Key, f: impl FnOnce(&mut Thread, &Db) -> R) -> Option<R> {
    let s = &srv().store;
    let db = s.db(n);
    let seg = db.seg_of(k.h);
    if !db.try_lock(s, seg, false, false) {
        return None;
    }
    t.look_at_feed();
    let r = f(t, db);
    db.segments()[seg].unlock(false);
    Some(r)
}
/// Hands the collected changes to the log and to replicas. The locks of the keys are still held.
pub fn commit(t: &mut Thread) -> u64 {
    if t.changes.new() {
        crate::tracking::look(t);
    }
    if t.depth > 0 || t.fx.is_empty() {
        return 0;
    }
    let at = srv().feed.push(t.id, &t.fx, t.now);
    t.fx.clear();
    t.pushed = true;
    at
}

/// Which locks a command needs.
#[derive(PartialEq, Clone, Copy)]
enum Need {
    Nothing,
    Shared,
    Writer,
    World,
}

/// Notes the segments of the keys of a command in `t.locks`.
fn note(t: &mut Thread, db: usize, cmd: &'static Command, a: Args) {
    let s = &srv().store;
    let mut places = std::mem::take(&mut t.places);
    if cmd.keys(a, &mut places).is_ok() {
        let d = s.db(db);
        t.locks.extend(places.iter().map(|p| (db as u32, d.seg_of(s.key(a[p.at]).h) as u32)));
    }
    t.places = places;
    if cmd.has(flag::OTHER_DB)
        && let Some((n, key)) = crate::cmd::keys::other_db(cmd, a).filter(|x| x.0 < s.dbs())
    {
        t.locks.push((n as u32, s.db(n).seg_of(s.key(key).h) as u32));
    }
}
/// A client changed keys of a replica. The primary will not tell when their time is over.
#[cold]
fn note_own(t: &mut Thread, db: usize, cmd: &'static Command, a: Args) {
    let sv = srv();
    let look = |n: usize, key: &[u8]| {
        if let Some(h) = sv.store.db(n).find(&sv.store, &sv.store.key(key)).filter(|h| h.rec.exp != 0) {
            sv.link.note_own(h.rec.exp, n, key);
        }
    };
    let mut places = std::mem::take(&mut t.places);
    if cmd.keys(a, &mut places).is_ok() {
        places.iter().for_each(|p| look(db, a[p.at]));
    }
    t.places = places;
    if cmd.has(flag::OTHER_DB)
        && let Some((n, key)) = crate::cmd::keys::other_db(cmd, a).filter(|x| x.0 < sv.store.dbs())
    {
        look(n, key);
    }
}
/// Whether a command looks at keys that its arguments do not name.
fn roams(cmd: &Command, a: Args) -> bool {
    cmd.has(flag::ALONE | flag::WALKS) || (cmd.has(flag::SORT) && crate::cmd::sort::looks_elsewhere(a))
}
fn plan(t: &mut Thread, me: &Client, cmd: &'static Command, a: Args) -> Need {
    t.locks.clear();
    if t.aside {
        return Need::Nothing;
    }
    let s = &srv().store;
    if cmd.has(flag::ALONE) {
        return Need::World;
    }
    let write = cmd.has(flag::WRITE);
    // Who reads without a lock waits for a moment when somebody changes the key.
    if cmd.span == (1, 1, 1) && a.len() > 1 {
        if !write && !cmd.has(flag::BLOCKING) && !t.open {
            return Need::Nothing;
        }
        t.locks.push((me.db as u32, s.db(me.db).seg_of(s.key(a[1]).h) as u32));
        return if write { Need::Writer } else { Need::Shared };
    }
    if cmd.has(flag::SINGLE) && a.len() == 2 && !t.open {
        return Need::Nothing;
    }
    if cmd.has(flag::EXEC) {
        return plan_exec(t, me, cmd, a);
    }
    if cmd.specs.is_empty() {
        return Need::Nothing;
    }
    if cmd.has(flag::SORT) && crate::cmd::sort::looks_elsewhere(a) {
        return Need::World;
    }
    note(t, me.db, cmd, a);
    t.locks.sort_unstable();
    t.locks.dedup();
    let writes = if cmd.has(flag::SCRIPT) { crate::script::writes(cmd, a) } else { write };
    if writes { Need::Writer } else { Need::Shared }
}
/// EXEC locks what its commands and its conditions need, and what the client watches.
fn plan_exec(t: &mut Thread, me: &Client, cmd: &'static Command, a: Args) -> Need {
    let s = &srv().store;
    let (mut db, mut writes) = (me.db, false);
    note(t, db, cmd, a);
    for q in me.multi.as_ref().map_or(&[][..], |m| &m.queue) {
        let a: Vec<&[u8]> = q.args.iter().map(|x| &x[..]).collect();
        if roams(q.cmd, &a) || q.cmd.has(flag::SCRIPT) {
            return Need::World;
        }
        if q.cmd.name == "select" {
            db = crate::text::int(a[1]).and_then(|n| crate::cmd::keys::selected(me, n)).unwrap_or(db);
        }
        writes |= q.cmd.has(flag::WRITE);
        note(t, db, q.cmd, &a);
    }
    for w in &me.watch {
        t.locks.push((w.db, s.db(w.db as usize).seg_of(s.key(&w.key).h) as u32));
    }
    t.locks.sort_unstable();
    t.locks.dedup();
    if writes { Need::Writer } else { Need::Shared }
}
/// Which locks a thread holds, for scripts that touch many keys they did not name: a bit per segment.
#[derive(Default)]
struct Held {
    maps: Vec<(u32, Vec<u64>)>,
    /// So many of the thread's locks are noted here.
    noted: usize,
}
impl Held {
    fn word(&mut self, (db, seg): (u32, u32)) -> &mut u64 {
        let i = self.maps.iter().position(|m| m.0 == db).unwrap_or_else(|| {
            self.maps.push((db, vec![0; srv().store.db(db as usize).segments().len().div_ceil(64)]));
            self.maps.len() - 1
        });
        &mut self.maps[i].1[seg as usize / 64]
    }
    fn has(&mut self, locks: &[(u32, u32)], x: (u32, u32)) -> bool {
        for &x in &locks[self.noted..] {
            *self.word(x) |= 1 << (x.1 % 64);
        }
        self.noted = locks.len();
        *self.word(x) >> (x.1 % 64) & 1 != 0
    }
    /// The locks are given back.
    fn clear(&mut self, locks: &mut Vec<(u32, u32)>) {
        for &x in &locks[..std::mem::take(&mut self.noted)] {
            *self.word(x) = 0;
        }
        locks.clear();
        densor_store::db::give_back(locks);
    }
}
/// Inside a script: gets the locks of the keys of this command as well, or stops all other threads.
fn claim(t: &mut Thread, me: &Client, cmd: &'static Command, a: Args) {
    if cmd.specs.is_empty() && !roams(cmd, a) {
        return;
    }
    let s = &srv().store;
    let mut n = t.locks.len();
    let mut ok = !roams(cmd, a);
    if ok {
        note(t, me.db, cmd, a);
    }
    for i in n..t.locks.len() {
        let x = t.locks[i];
        if !t.held.has(&t.locks[..n], x) {
            let db = s.db(x.0 as usize);
            ok = if t.writes {
                db.try_lock(s, x.1 as usize, true, false)
            } else {
                db.segments()[x.1 as usize].try_lock_shared()
            };
            if !ok {
                break;
            }
            t.locks[n] = x;
            n += 1;
        }
    }
    t.locks.truncate(n);
    if !ok {
        // Nobody else runs from here on. Commands take their own locks again, so all of ours can go.
        t.world = Some(s.epochs.stop_world_holding(t.id));
        s.unlock_all(&t.locks, t.writes, true);
        t.held.clear(&mut t.locks);
    }
}

/// Whether a request may run in the middle of another one, see `Thread::open`.
fn fits(t: &Thread, me: &Client, cmd: &'static Command) -> bool {
    /// Microseconds that a command took so far on average, if it counts as quick.
    const LIGHT: f64 = 50.0;
    let light = |c: &Command| {
        c.has(flag::QUICK) || c.specs.is_empty() || {
            let st = t.st.per(c.id);
            let (n, ticks) = (st.calls.get(), st.ticks.get());
            n >= 16 && ticks as f64 * srv().us_per_tick < n as f64 * LIGHT
        }
    };
    let ok = |c: &Command| !c.has(flag::ALONE | flag::WALKS | flag::SCRIPT | flag::WAITS) && (!t.quick || light(c));
    match &me.multi {
        Some(m) if cmd.has(flag::EXEC) => (!t.quick || m.queue.len() <= 64) && m.queue.iter().all(|q| ok(q.cmd)),
        _ => ok(cmd),
    }
}
/// The request runs when the one below it is over, or at the next try.
#[cold]
fn later(t: &mut Thread, me: &mut Client) -> bool {
    t.locks.clear();
    me.flags |= state::LATER;
    false
}
/// Runs a command that passed all checks. False when it failed.
pub fn call(t: &mut Thread, me: &mut Client, cmd: &'static Command, a: Args) -> bool {
    const ODD: u32 = state::PRIMARY | state::NO_TOUCH | state::TRACKING;
    if t.open && t.depth == 0 && !fits(t, me, cmd) {
        return later(t, me);
    }
    let usual = !t.open && !t.aside && t.depth == 0 && !t.alone();
    if cmd.has(flag::ONE) && me.flags & ODD == 0 && a.len() > 1 && usual {
        run::<true>(t, me, cmd, a)
    } else {
        t.let_go();
        run::<false>(t, me, cmd, a)
    }
}
/// `ONE`: a command with one key, by itself, for a client without anything special.
#[inline(always)]
fn run<const ONE: bool>(t: &mut Thread, me: &mut Client, cmd: &'static Command, a: Args) -> bool {
    let sv = srv();
    let nested = !ONE && t.depth > 0;
    let start = if nested || t.last == 0 { clock::ticks() } else { t.last };
    let lent = LENT.get();
    // Time stands still inside a script and EXEC.
    if !nested {
        t.tick(start);
        me.cmd = cmd.id as u32 + 1;
        t.ran += 1;
    }
    if nested && !t.alone() {
        claim(t, me, cmd, a);
    }
    // Inside a script or EXEC the locks are there already, or are not needed any more.
    let inside = nested && !t.alone();
    let several = !ONE && cmd.has(flag::EXEC | flag::SCRIPT);
    let kept = ONE && t.kept != 0;
    let need = if kept {
        Need::Writer
    } else if ONE {
        t.locks.clear();
        if cmd.has(flag::WRITE) {
            t.locks.push((me.db as u32, sv.store.db(me.db).seg_of(t.key(&sv.store, a[1]).h) as u32));
            Need::Writer
        } else {
            Need::Nothing
        }
    } else {
        match if inside { Need::Nothing } else { plan(t, me, cmd, a) } {
            // The commands in a transaction or script take their own locks then.
            n if t.alone() && (several || n == Need::World) => Need::Nothing,
            n => n,
        }
    };
    let hide = if kept {
        t.hides
    } else {
        !ONE && (several || t.locks.len() > 1) || need == Need::Writer && sv.hides.load(Relaxed)
    };
    if sv.group.on() && cmd.has(flag::LOOKS) {
        me.net.hold.touch(sv.group.era(), !sv.has(gate::REPLICA));
    }
    if !ONE && t.open && !nested && need != Need::Nothing {
        let free = need != Need::World && sv.store.try_lock_all(&t.locks, need == Need::Writer, hide);
        if !free {
            t.ran -= 1;
            return later(t, me);
        }
    }
    let token = !ONE && cmd.has(flag::SCRIPT) && matches!(need, Need::Shared | Need::Writer);
    if token && !sv.take_token(t.id, me.flags & state::PRIMARY != 0) {
        reject(t, me, Some(cmd), crate::gate::busy());
        return false;
    }
    match need {
        Need::Nothing => {}
        _ if kept => {}
        Need::World => t.world = Some(sv.store.epochs.stop_world(t.id)),
        _ => {
            (t.writes, t.hides) = (need == Need::Writer, hide);
            if ONE || !t.open {
                sv.store.lock_all(t.id, &t.locks, t.writes, hide);
            }
        }
    }
    if !nested {
        // While this thread waited, a snapshot may have been taken that does not hold what comes now.
        t.look_at_feed();
    }
    let db = sv.store.db(me.db);
    let at = if !ONE && me.flags & state::PRIMARY != 0 { 0 } else { t.now };
    let held = inside || matches!(need, Need::Shared | Need::Writer);
    if held && at != 0 && cmd.has(flag::WRITE) && db.timed_ever() && !sv.has(gate::PAUSED | gate::LOADING) {
        purge_all(t, cmd, a, db, at);
    }
    densor_store::steps::runs(&cmd.name);
    let v3 = me.out.v3;
    let out = std::mem::replace(&mut me.out, Out { v3, ..Out::default() });
    let mark = out.at();
    let now = t.now;
    let quiet = !ONE && me.flags & state::NO_TOUCH != 0 && cmd.has(flag::READONLY) && cmd.name != "touch";
    let reads = if quiet { reads(t, cmd, a, db, held) } else { vec![] };
    if !ONE && me.flags & state::TRACKING != 0 && cmd.has(flag::READONLY) {
        crate::tracking::reads(t, me, cmd, a);
    }
    let mut c = Ctx { t, me, cmd, out, sv, s: &sv.store, db, now, at, held, dirty: 0, custom: false, block: None };
    let closed = !ONE && cmd.has(flag::CLOSED);
    let open = closed && epoch::open(false);
    let r = (cmd.run)(&mut c, a);
    if closed {
        epoch::open(open);
    }
    let Ctx { dirty, custom, block, mut out, held, .. } = c;
    for (i, n) in reads {
        db.head(&sv.store, &sv.store.key(a[i]), 0, held).inspect(|r| r.set_reads(n));
    }
    if let Err(e) = &r {
        out.truncate(mark);
        out.error(&e.0);
        sv.failed(&e.0);
    }
    me.out = out;
    if dirty > 0 {
        t.st.dirty.add(dirty);
        if t.feeding && !custom {
            t.fx.add(me.db, a);
        }
        if sv.has(gate::REPLICA) && me.flags & state::PRIMARY == 0 {
            note_own(t, me.db, cmd, a);
        }
    }
    if t.feeding || t.changes.new() {
        let at = commit(t);
        if at != 0 {
            me.sent = at;
        }
    }
    let waits = block.map(|b| crate::interest::wait(t, me, cmd, a, *b));
    if !ONE && !nested && t.world.take().is_some() {
        t.locks.clear();
    } else if ONE && t.again && need == Need::Writer && waits.is_none() && t.may_keep(start) {
        // Others do not get the lock between two requests for one key. They would only hand it back and forth.
        t.kept = if kept { t.kept } else { start };
    } else if matches!(need, Need::Shared | Need::Writer) && !t.locks.is_empty() {
        t.kept = 0;
        sv.store.unlock_all(&t.locks, need == Need::Writer, hide);
        if t.held.noted > 0 {
            t.held.clear(&mut t.locks);
        }
    }
    if token {
        sv.give_token();
    }
    if !nested && std::mem::take(&mut t.settle) {
        sv.store.epochs.settle(t.id);
    }
    let end = clock::ticks();
    if !nested && t.last != 0 {
        t.last = end;
    }
    let took = end.wrapping_sub(start).saturating_sub(LENT.get().wrapping_sub(lent));
    let st = t.st.per(cmd.id);
    // A command that waits counts when it is served, with the time it took so far.
    if let Some(w) = &waits {
        w.ticks.fetch_add(took, Relaxed);
    } else {
        st.ticks.add(took);
        st.calls.add(1);
        if r.is_err() {
            st.failed.add(1);
        }
        if took >= sv.slow_ticks.load(Relaxed) {
            crate::server::slow(t, me, cmd, a, took);
        }
        if config::LATENCY_TRACKING.on() {
            st.note(took);
        }
    }
    if sv.gates.load(Relaxed) & gate::MONITOR != 0
        && me.flags & state::STAND_IN == 0
        && !waits.as_ref().is_some_and(|w| w.why == Why::Password)
    {
        crate::cmd::admin::monitor(t, me, cmd, a);
    }
    if let Some(w) = waits {
        crate::interest::settle(me, w);
    }
    if !nested && !t.over.is_empty() {
        sweep(t);
    }
    if !nested && !t.ready.is_empty() && !t.serving {
        serve(t);
    }
    r.is_ok()
}
/// How often each key of a command was read so far, for a client whose reads do not count.
fn reads(t: &mut Thread, cmd: &'static Command, a: Args, db: &'static Db, held: bool) -> Vec<(usize, u8)> {
    let s = &srv().store;
    let mut places = std::mem::take(&mut t.places);
    let mut l = vec![];
    if cmd.keys(a, &mut places).is_ok() {
        l.extend(places.iter().filter_map(|p| Some((p.at, db.head(s, &s.key(a[p.at]), 0, held)?.reads()))));
    }
    t.places = places;
    l
}
/// Removes the expired keys among those a command is about to change.
fn purge_all(t: &mut Thread, cmd: &'static Command, a: Args, db: &'static Db, now: u64) {
    let s = &srv().store;
    let last = crate::mirror::sends() && crate::mirror::careful(cmd);
    let one = |t: &mut Thread, k: &Key| {
        if !purge(t, db, k, now)
            && last
            && let Some(h) = db.find(s, k)
        {
            crate::mirror::last_seconds(db.number.load(Relaxed) as usize, k.b, h.rec.exp, now);
        }
    };
    if cmd.span == (1, 1, 1) && !last {
        if a.len() > 1 {
            let k = t.key(s, a[1]);
            one(t, &k);
        }
        return;
    }
    let mut places = std::mem::take(&mut t.places);
    if cmd.keys(a, &mut places).is_ok() {
        for p in &places {
            one(t, &s.key(a[p.at]));
        }
    }
    t.places = places;
}

/// Runs the commands of clients that wait for keys that changed.
pub fn serve(t: &mut Thread) {
    t.serving = true;
    // Keys whose clients have to wait until this thread may take any lock.
    let mut rest = vec![];
    while let Some((db, key)) = t.ready.pop_front() {
        let mut left = false;
        for w in srv().interest.waiters(db, &key) {
            let (kind, any) = match w.why {
                Why::Pop(k) => (k, false),
                Why::Read => (Kind::Stream, false),
                _ => (Kind::Stream, true),
            };
            // Another type under this name is no reason to wake up.
            let there = |t: &Thread| kind_now(t, db as usize, &key);
            let Ok(now) = there(t) else {
                left = true;
                break;
            };
            if (!any && now != Some(kind)) || !w.take() {
                continue;
            }
            loop {
                match serve_one(t, &w) {
                    Some(true) => {
                        w.finish();
                        break;
                    }
                    Some(false) => {}
                    None => left = true,
                }
                if w.release() {
                    break;
                }
            }
            if left || matches!(w.why, Why::Pop(_)) && there(t) == Ok(None) {
                break;
            }
        }
        if left {
            rest.push((db, key));
        }
    }
    t.ready.extend(rest);
    t.serving = false;
}
/// What a key holds. An error when this thread must not wait until it can tell.
fn kind_now(t: &Thread, db: usize, key: &[u8]) -> Result<Option<Kind>, ()> {
    let s = &srv().store;
    let (db, k) = (s.db(db), s.key(key));
    let kind = |held| db.head(s, &k, t.now, held).map(|r| r.kind());
    if !t.open {
        return Ok(kind(false));
    }
    let seg = &db.segments()[db.seg_of(k.h)];
    if !seg.try_lock_shared() {
        return Err(());
    }
    let r = kind(true);
    seg.unlock_shared();
    Ok(r)
}
/// Whether the client has its reply now. None: this thread could not try.
fn serve_one(t: &mut Thread, w: &Arc<Waiter>) -> Option<bool> {
    let mut me = w.stand_in();
    let a: Vec<&[u8]> = w.args.iter().map(|x| &x[..]).collect();
    t.serves = me.id;
    if me.flags & state::CLOSING != 0 {
        reject(t, &mut me, Some(w.cmd), "NOPERM The user of this client does not exist any more");
    } else if me.gate.0 & Gate::RULES != 0
        && let Err(e) = crate::acl::check(&me, w.cmd, &a)
    {
        let e = crate::acl::denied(t.now, &me, w.cmd, &a, e, "toplevel");
        reject(t, &mut me, Some(w.cmd), &e);
    } else {
        call(t, &mut me, w.cmd, &a);
        if me.flags & state::LATER != 0 {
            crate::tracking::served(t, w, false);
            return None;
        }
        if me.flags & state::BLOCKED == 0 {
            t.st.per(w.cmd.id).ticks.add(w.ticks.load(Relaxed));
        }
    }
    let done = me.flags & state::BLOCKED == 0;
    if done {
        w.reply(t, std::mem::take(&mut me.out.b), me.sent);
    }
    crate::tracking::served(t, w, done);
    Some(done)
}

/// The same on a thread for one kind of work, which is in no turn and has claimed the client. False: it waits again.
pub fn serve_here(t: &mut Thread, w: &Arc<Waiter>) -> bool {
    let e = &srv().store.epochs;
    e.enter(t.id);
    t.sync_clock();
    let done = serve_one(t, w) == Some(true);
    if done {
        w.finish();
    } else {
        while !w.release() {}
    }
    serve(t);
    e.leave(t.id);
    if std::mem::take(&mut t.pushed) {
        crate::repl::wake();
    }
    done
}

/// Entry for requests of clients. `cmd` is known when the caller looked it up already.
pub fn request(t: &mut Thread, me: &mut Client, cmd: Option<&'static Command>, a: Args) {
    let sv = srv();
    let mut cmd = match cmd.or_else(|| sv.table.find(a[0])) {
        Some(c) => c,
        None => return unknown(t, me, a),
    };
    if !cmd.subs.is_empty() && a.len() > 1 {
        match sv.table.sub(cmd, a[1]) {
            Some(c) => cmd = c,
            None => {
                let s = String::from_utf8_lossy(&a[1][..a[1].len().min(128)]).into_owned();
                let e = format!("ERR unknown subcommand '{s}'. Try {} HELP.", cmd.name.to_uppercase());
                return if gated(me, sv) && !me.authed {
                    reject(t, me, Some(cmd), NO_AUTH)
                } else {
                    reject(t, me, Some(cmd), &e)
                };
            }
        }
    }
    // Administrative commands always go there: the audit file has to see them.
    if gated(me, sv) || t.aside || cmd.has(flag::PROTECTED | flag::ADMIN) {
        t.let_go();
        if !crate::gate::pass(t, me, cmd, a) {
            return;
        }
        if t.last != 0 {
            // That may have taken a while.
            t.last = clock::ticks();
        }
    } else if !cmd.arity_ok(a.len()) {
        return reject(t, me, Some(cmd), &wrong_arity(cmd));
    }
    call(t, me, cmd, a);
}
#[inline(always)]
fn gated(me: &Client, sv: &Server) -> bool {
    me.gate.0 != 0 || sv.gates.load(Acquire) & !gate::MONITOR != 0
}
pub const NO_AUTH: &str = "NOAUTH Authentication required.";
pub fn wrong_arity(cmd: &Command) -> String {
    format!("ERR wrong number of arguments for '{}' command", cmd.name)
}
/// An error before the command ran. It spoils an open transaction.
pub fn reject(t: &mut Thread, me: &mut Client, cmd: Option<&Command>, e: &str) {
    if let Some(m) = &mut me.multi {
        m.broken = true;
    }
    if let Some(c) = cmd {
        t.st.per(c.id).rejected.add(1);
        if c.has(flag::EXEC) {
            // An EXEC that cannot run ends its transaction.
            me.end_multi();
            let e = format!("EXECABORT Transaction discarded because of: {e}");
            srv().failed(&e);
            return me.out.error(&e);
        }
    }
    srv().failed(e);
    me.out.error(e);
}
#[cold]
fn unknown(t: &mut Thread, me: &mut Client, a: Args) {
    if !me.authed {
        return reject(t, me, None, NO_AUTH);
    }
    let cut = |b: &[u8], n: usize| String::from_utf8_lossy(&b[..b.len().min(n)]).into_owned();
    let mut args = String::new();
    for x in &a[1..] {
        if args.len() >= 128 {
            break;
        }
        args.push_str(&format!("'{}' ", cut(x, 128 - args.len())));
    }
    reject(t, me, None, &format!("ERR unknown command '{}', with args beginning with: {args}", cut(a[0], 128)));
}
/// Puts a command into the open transaction.
pub fn queue(me: &mut Client, cmd: &'static Command, a: Args) {
    let q = Queued { cmd, args: a.iter().map(|x| x.to_vec()).collect() };
    let db = a.get(1).and_then(|n| crate::text::int(n)).and_then(|n| crate::cmd::keys::selected(me, n));
    let m = me.multi.as_mut().unwrap();
    if cmd.real() == "select"
        && let Some(n) = db
    {
        m.db = Some(n);
    }
    m.queue.push(q);
    me.out.raw(b"+QUEUED\r\n");
}
impl Gate {
    pub fn set(&mut self, bit: u32, on: bool) {
        self.0 = if on { self.0 | bit } else { self.0 & !bit };
    }
}
