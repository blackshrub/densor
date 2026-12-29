//! Databases: numbered, each with its own segments, over one log.
use crate::arena::{Arena, BLOCK, Zeros};
use crate::bytes::{Rng, hash, random, seed};
use crate::chunk::Chunk;
use crate::epoch::{Epochs, wait_holding, wait_open, worked};
use crate::index::{self, HEAPED, Hit, Segment, TAG_BITS, prefetch};
use crate::marks::Marks;
use crate::pack;
use crate::record::{
    EDITED, EXP, HEAP, Head, KeyCode, Kind, PACKED, Rec, SEEN, SEEN_ONE, Shapes, flags, racy_copy, write,
};
use crate::snap::Snapshots;
use crate::value::{Form, Text, Typed, Value, View};
use std::cell::Cell;
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicPtr, AtomicU32, AtomicU64, AtomicUsize, Ordering::*};
use std::sync::{Arc, Mutex, RwLock};

/// Longest key.
pub const KEY_MOST: usize = 1 << 20;
const OWNERS: usize = 4096;

/// What `Db::update` tells a command about a key, and what the command may change.
pub struct Edit {
    /// Milliseconds since 1970, 0 for none.
    pub exp: u64,
    pub found: bool,
    /// Set by the command when it left the value as it was: nothing is written.
    pub same: bool,
    /// Set by the commands that change a string in place.
    pub edited: bool,
}
#[derive(Clone, Copy)]
pub struct Key<'a> {
    pub b: &'a [u8],
    pub h: u64,
}

/// A large value that a thread reads with no other lock than that of its key.
struct Reading {
    seg: *const Segment,
    kind: Kind,
    heap: u64,
    /// Keeps the value alive since the lock was given back.
    hold: Cell<Option<Value>>,
    /// The same of the request that waits for the end of this one.
    below: *const Reading,
}
thread_local! {
    static READS: Cell<*const Reading> = const { Cell::new(std::ptr::null()) };
}
/// Gives back the lock of the large value that this thread reads right now, if there is one. The reader goes on with the
/// value as it is at this moment, and whoever wants to change it makes a copy of what changes.
pub fn let_go() {
    // SAFETY: it lies on the stack of `Db::read_large`, which has not returned yet.
    let Some(r) = (unsafe { READS.get().as_ref() }) else { return };
    let mut hold = r.hold.take();
    if hold.is_none() {
        // SAFETY: the lock is still held, so the object is there. The record keeps its own hold.
        hold = std::mem::ManuallyDrop::new(unsafe { Value::large(r.kind, r.heap) }).hold();
        unsafe { &*r.seg }.unlock_shared();
    }
    r.hold.set(hold);
}
/// A hold of one's own on the large value that this thread reads right now, if it is this one, to go on with it after the
/// read. `let_loose` takes it back.
pub fn keep(v: &View) -> Option<Value> {
    // SAFETY: as above. The value is there until the read is over.
    let r = unsafe { READS.get().as_ref() }?;
    let x = std::mem::ManuallyDrop::new(unsafe { Value::large(r.kind, r.heap) });
    if x.view().is(v) { x.hold() } else { None }
}

#[repr(align(64))]
#[derive(Default)]
struct Counts {
    keys: AtomicI64,
    timed: AtomicI64,
    live: AtomicI64,
    /// Segments that hold something.
    busy: AtomicI64,
}
pub struct Db {
    /// Names the owner of blocks. Changes when a database is flushed.
    pub id: u32,
    /// The number clients know it by.
    pub number: AtomicU32,
    bits: u32,
    segs: Zeros<Segment>,
    /// One bit for every segment that holds something: small databases are walked quickly.
    busy: Box<[AtomicU64]>,
    counts: Box<[Counts]>,
    /// Some key had an expiry once.
    ever_timed: AtomicBool,
}

/// How the segment of a key is found. A saved file names it, so that another process finds the keys in the file.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Rule {
    /// Whoever knows it can make keys that all land in one segment.
    pub seed: u64,
    /// There are two to the power of this many segments.
    pub bits: u32,
    /// The keys of a cluster slot are next to each other.
    pub cluster: bool,
}
impl Rule {
    #[inline(always)]
    fn hash(&self, key: &[u8]) -> u64 {
        let h = hash(self.seed, key);
        if self.cluster { (slot(key) as u64) << 50 | h >> 14 } else { h }
    }
    pub fn segment(&self, key: &[u8]) -> usize {
        (self.hash(key) >> (64 - self.bits)) as usize
    }
}
pub struct Store {
    pub arena: Arena,
    pub epochs: Epochs,
    dbs: Box<[AtomicPtr<Db>]>,
    owners: Box<[AtomicPtr<Db>]>,
    pub rule: Rule,
    pub snaps: Snapshots,
    /// What needs no look at the server that this one takes over from.
    pub marks: Marks,
    next_id: AtomicU32,
    /// Values that a background thread frees.
    pub lazy: Mutex<Vec<Value>>,
    pub lazy_count: AtomicU64,
    /// Values that were freed this way so far.
    pub lazy_done: AtomicU64,
    /// Databases that were emptied and still use memory, and how many there were so far.
    pub(crate) flushed: Mutex<Vec<Arc<Dead>>>,
    pub flushes: AtomicU64,
    pub tidy: crate::tidy::State,
    pub evict: crate::evict::State,
}

/// Held by a thread that adds something up over all databases, for which it needs no turn.
static SUMS: RwLock<()> = RwLock::new(());
impl Drop for Db {
    /// It is in no list any more. Whoever found it there before is still in the middle of a sum.
    fn drop(&mut self) {
        drop(SUMS.write());
    }
}
fn sum(l: &[AtomicPtr<Db>], f: impl Fn(&Db) -> u64) -> u64 {
    let _g = SUMS.read();
    // SAFETY: see `Drop`.
    l.iter().filter_map(|p| unsafe { p.load(Acquire).as_ref() }).map(f).sum()
}
/// A database that was emptied. Threads free it next to each other, a few segments at a time.
pub(crate) struct Dead {
    /// Counts them.
    pub no: u64,
    /// The epoch of that moment.
    pub since: u64,
    pub db: Box<Db>,
    /// The next segment to clear, and how many are not cleared yet.
    pub at: AtomicUsize,
    pub left: AtomicUsize,
}
struct Open {
    db: u32,
    kept: u32,
    /// It is for records that this thread moves, not for what is new.
    moved: bool,
    block: u32,
    /// The number that the block got when this thread opened it.
    seq: u64,
    at: usize,
    end: usize,
}
/// What one thread owns: blocks it appends to, and memory that waits until nobody reads it any more.
pub struct Local {
    pub id: usize,
    open: Vec<Open>,
    tables: Vec<(u64, u64)>,
    pub blocks: Vec<(u64, u32)>,
    pub rng: Rng,
    /// Large values that changed, for the background pass.
    pub(crate) asked: Vec<(u32, u64)>,
    /// The time in milliseconds, kept up to date by the owner.
    pub now: u64,
    /// Bytes of records and segments this thread added, less those it removed.
    pub grown: std::cell::Cell<i64>,
    /// Keys this thread added.
    pub born: u64,
    /// What this thread adds is part of the numbers already, see `Db::expect`.
    pub counted: bool,
    /// The block whose records are being moved: whether an eviction has seen them, and their age.
    pub(crate) moving: Option<(u32, u64)>,
    shapes: Shapes,
    /// Work on a block that this thread does in between, a few records at a time.
    pub(crate) task: Option<crate::tidy::Task>,
}
/// Frees most of the room of a list that was long for once.
pub fn give_back<T>(v: &mut Vec<T>) {
    if v.capacity() * size_of::<T>() > 32 << 10 && v.len() < v.capacity() / 8 {
        v.shrink_to(v.len() * 2);
    }
}

/// CRC16 of the part of a key that decides its cluster slot.
pub fn slot(key: &[u8]) -> u16 {
    let mut k = key;
    if let Some(a) = key.iter().position(|&c| c == b'{')
        && let Some(n) = key[a + 1..].iter().position(|&c| c == b'}')
        && n > 0
    {
        k = &key[a + 1..a + 1 + n];
    }
    const TABLE: [u16; 256] = {
        let (mut t, mut i) = ([0u16; 256], 0);
        while i < 256 {
            let (mut c, mut j) = ((i as u16) << 8, 0);
            while j < 8 {
                c = if c & 0x8000 != 0 { c << 1 ^ 0x1021 } else { c << 1 };
                j += 1;
            }
            t[i] = c;
            i += 1;
        }
        t
    };
    k.iter().fold(0u16, |c, &b| c << 8 ^ TABLE[((c >> 8) as u8 ^ b) as usize]) & 16383
}

impl Store {
    /// `memory` is what the machine has, or the limit that was set.
    pub fn new(threads: usize, dbs: usize, memory: u64, cluster: bool) -> Store {
        let bits = (memory / (1600 << 10)).clamp(1024, 65536).next_power_of_two().trailing_zeros().min(16);
        let bits = if cluster { bits.max(14) } else { bits };
        let null = |n| (0..n).map(|_| AtomicPtr::default()).collect::<Box<[_]>>();
        Store {
            arena: Arena::new(),
            epochs: Epochs::new(threads),
            dbs: null(2 * dbs),
            owners: null(OWNERS),
            rule: Rule { seed: random(), bits, cluster },
            snaps: Snapshots::default(),
            marks: Marks::new(dbs * 2),
            next_id: AtomicU32::new(0),
            lazy: Mutex::new(vec![]),
            lazy_count: AtomicU64::new(0),
            lazy_done: AtomicU64::new(0),
            flushed: Mutex::new(vec![]),
            flushes: AtomicU64::new(0),
            tidy: Default::default(),
            evict: Default::default(),
        }
    }
    /// The keys come from a file that was written with this seed. Then those that are next to each other there are next
    /// to each other here.
    pub fn with_seed(mut self, seed: Option<u64>) -> Store {
        self.rule.seed = seed.unwrap_or(self.rule.seed);
        self
    }
    pub fn local(&self, id: usize) -> Local {
        assert!(id < self.epochs.threads());
        let rng = Rng::new(hash(seed(), &(id as u64).to_le_bytes()));
        Local {
            id,
            open: vec![],
            tables: vec![],
            blocks: vec![],
            rng,
            asked: vec![],
            now: 0,
            grown: Default::default(),
            born: 0,
            counted: false,
            moving: None,
            shapes: Shapes::default(),
            task: None,
        }
    }
    #[inline(always)]
    pub fn key<'a>(&self, b: &'a [u8]) -> Key<'a> {
        Key { b, h: self.rule.hash(b) }
    }
    pub fn dbs(&self) -> usize {
        self.dbs.len() / 2
    }
    /// Every database has another one behind it that no client sees. New data can be loaded there, and then the two
    /// are swapped.
    pub fn hidden(&self, n: usize) -> usize {
        n + self.dbs()
    }
    #[inline(always)]
    pub fn db(&self, n: usize) -> &Db {
        debug_assert!(self.epochs.may_look(), "a database outside of a turn");
        let p = self.dbs[n].load(Acquire);
        // SAFETY: a database is freed only after every thread has started a newer turn.
        if p.is_null() { self.make_db(n) } else { unsafe { &*p } }
    }
    /// The database if anything was ever stored in it.
    pub fn db_if(&self, n: usize) -> Option<&Db> {
        debug_assert!(self.epochs.may_look(), "a database outside of a turn");
        // SAFETY: as above.
        unsafe { self.dbs[n].load(Acquire).as_ref() }
    }
    /// Numbers of databases that existed are not used again: an old number never names a new database.
    fn new_db(&self, number: usize) -> *mut Db {
        let p = Box::into_raw(Box::new(Db {
            id: 0,
            number: AtomicU32::new(number as u32),
            bits: self.rule.bits,
            segs: Zeros::new(1 << self.rule.bits),
            busy: (0..(1usize << self.rule.bits) / 64).map(|_| AtomicU64::new(0)).collect(),
            counts: (0..self.epochs.threads()).map(|_| Counts::default()).collect(),
            ever_timed: AtomicBool::new(false),
        }));
        loop {
            let id = self.next_id.fetch_add(1, Relaxed);
            let o = &self.owners[id as usize % OWNERS];
            if o.load(Relaxed).is_null() {
                // SAFETY: nobody else knows it yet.
                unsafe { (*p).id = id };
                if o.compare_exchange(std::ptr::null_mut(), p, AcqRel, Relaxed).is_ok() {
                    return p;
                }
            }
        }
    }
    #[cold]
    fn make_db(&self, n: usize) -> &Db {
        let p = self.new_db(n);
        let r = self.dbs[n].compare_exchange(std::ptr::null_mut(), p, AcqRel, Acquire);
        // SAFETY: either ours or the one another thread made first. Nothing was stored in ours, so nobody asks for it.
        unsafe {
            match r {
                Ok(_) => &*p,
                Err(other) => {
                    self.owners[(*p).id as usize % OWNERS].store(std::ptr::null_mut(), Release);
                    drop(Box::from_raw(p));
                    &*other
                }
            }
        }
    }
    pub fn owner(&self, id: u32) -> Option<&Db> {
        debug_assert!(self.epochs.may_look(), "a database outside of a turn");
        // SAFETY: as in `db`.
        unsafe { self.owners[id as usize % OWNERS].load(Acquire).as_ref() }.filter(|d| d.id == id)
    }
    /// Swaps two databases. All other threads are stopped.
    pub fn swap(&self, a: usize, b: usize) {
        let (x, y) = (self.db(a), self.db(b));
        x.number.store(b as u32, Relaxed);
        y.number.store(a as u32, Relaxed);
        self.dbs[a].store(y as *const _ as *mut _, Release);
        self.dbs[b].store(x as *const _ as *mut _, Release);
    }
    /// Empties a database in a moment. The memory goes later. All other threads are stopped.
    pub fn flush(&self, n: usize) -> usize {
        let Some(len) = self.db_if(n).map(|d| d.len()).filter(|n| *n > 0) else { return 0 };
        self.leave(self.dbs[n].swap(self.new_db(n), AcqRel));
        len
    }
    /// Gives up what is in the hidden databases. All other threads are stopped.
    pub fn discard(&self) {
        for d in &self.dbs[self.dbs()..] {
            let old = d.swap(std::ptr::null_mut(), AcqRel);
            if !old.is_null() {
                self.leave(old);
            }
        }
    }
    fn leave(&self, old: *mut Db) {
        // SAFETY: it was made by `new_db`, and other threads give up their references with their turn.
        let old = unsafe { Box::from_raw(old) };
        // The background pass loses it at once, together with its blocks.
        self.owners[old.id as usize % OWNERS].store(std::ptr::null_mut(), Release);
        let mut f = self.flushed.lock().unwrap();
        let no = self.flushes.fetch_add(1, Relaxed) + 1;
        let (at, left) = (AtomicUsize::new(0), AtomicUsize::new(old.segs.len()));
        f.push(Arc::new(Dead { no, since: self.epochs.retire(), db: old, at, left }));
        drop(f);
        self.tidy.wake();
    }
    /// Whether the memory of the databases that were emptied first is free again, `n` of them. What a snapshot still
    /// needs does not count.
    pub fn is_free(&self, n: u64) -> bool {
        let pinned = self.epochs.pinned();
        !self.flushed.lock().unwrap().iter().any(|d| d.no <= n && d.since < pinned)
    }
    /// Some memory is about to be free.
    pub fn is_freeing(&self) -> bool {
        self.lazy_count.load(Relaxed) > 0 || !self.is_free(u64::MAX)
    }
    /// Bytes of the segments of all databases, which the allocator does not know.
    pub fn touched(&self) -> u64 {
        sum(&self.dbs, |d| d.touched() as u64)
    }
    pub fn live(&self) -> u64 {
        sum(&self.owners, Db::live)
    }
    /// The sum over the databases that clients see. Who asks needs no turn.
    pub fn sum(&self, f: impl Fn(&Db) -> u64) -> u64 {
        sum(&self.dbs[..self.dbs()], f)
    }
    pub fn keys(&self) -> u64 {
        self.sum(|d| d.len() as u64)
    }
    /// Keys of each database, and how many of them end by themselves. Who asks needs no turn.
    pub fn sizes(&self) -> Vec<[u64; 2]> {
        (0..self.dbs())
            .map(|n| {
                let one = &self.dbs[n..=n];
                [sum(one, |d| d.len() as u64), sum(one, |d| d.timed() as u64)]
            })
            .collect()
    }
    /// Whether a walk through a database that has come to this place has seen the whole segment of a key.
    pub fn passed(&self, cursor: u64, h: u64) -> bool {
        h >> (64 - self.rule.bits) < cursor >> (31 - self.rule.bits)
    }

    // ---- locks

    /// Takes the locks of some segments, named by database and segment, in order and without repeats. While it waits
    /// it holds none of them, so another thread may stop the world: then it starts again with the databases of then.
    pub fn lock_all(&self, me: usize, locks: &[(u32, u32)], write: bool, hide: bool) {
        let mut n = 0;
        'again: loop {
            for (i, &(db, seg)) in locks.iter().enumerate() {
                let (db, seg) = (self.db(db as usize), seg as usize);
                while !if write { db.try_lock(self, seg, hide, true) } else { db.segs[seg].try_lock_shared() } {
                    if self.epochs.stopping() {
                        // The databases may change their places now, and then nobody comes for this lock again.
                        if write {
                            db.segs[seg].waits_no_more();
                        }
                        self.unlock_all(&locks[..i], write, hide);
                        self.epochs.step_aside(me);
                        continue 'again;
                    }
                    if i == 0 { wait_open(&mut n) } else { wait_holding(&mut n) }
                }
            }
            return;
        }
    }
    /// The same for a request in the middle of another one, which may hold some of these locks: soon gives all back
    /// instead of waiting for one.
    pub fn try_lock_all(&self, locks: &[(u32, u32)], write: bool, hide: bool) -> bool {
        for (i, &(db, seg)) in locks.iter().enumerate() {
            let (db, seg, mut n) = (self.db(db as usize), seg as usize, 0);
            while !if write { db.try_lock(self, seg, hide, false) } else { db.segs[seg].try_lock_shared() } {
                n += 1;
                if n == 64 {
                    self.unlock_all(&locks[..i], write, hide);
                    return false;
                }
                std::hint::spin_loop();
            }
        }
        true
    }
    pub fn unlock_all(&self, locks: &[(u32, u32)], write: bool, hidden: bool) {
        for &(db, seg) in locks {
            let g = &self.db(db as usize).segs[seg as usize];
            if write { g.unlock(hidden) } else { g.unlock_shared() }
        }
    }

    // ---- log

    fn append(
        &self,
        l: &mut Local,
        db: &Db,
        flag: u8,
        code: &KeyCode,
        key: &[u8],
        exp: u64,
        val: &[&[u8]],
        due: u64,
    ) -> u64 {
        let head = Head::new(flag, code, exp != 0, val.iter().map(|v| v.len()).sum());
        let n = head.room();
        if !head.is_shaped() {
            l.shapes.look(&head, self.arena.top());
        }
        let (moved, (kept, age)) = (l.moving.is_some(), l.moving.unwrap_or((0, l.now)));
        let i = match l.open.iter().position(|o| o.db == db.id && o.kept == kept && o.moved == moved) {
            Some(i) => i,
            None => {
                l.open.retain(|o| self.owner(o.db).is_some());
                l.open.push(Open { db: db.id, kept, moved, block: 0, seq: 0, at: 0, end: 0 });
                l.open.len() - 1
            }
        };
        let o = &mut l.open[i];
        if o.at + n > o.end || !self.is_open(o) {
            self.next_block(o, age);
        }
        let m = self.arena.meta(o.block);
        // SAFETY: the room behind `at` belongs to this thread alone.
        let w = unsafe { write(self.arena.at(o.at), &head, flag, code, key, exp, val) };
        debug_assert_eq!(w, n);
        let loc = (o.at / 2) as u64;
        let age = if !moved {
            age
        } else {
            // What comes from several blocks has an age between theirs.
            let (was, here) = (m.age.load(Relaxed) as i64, o.at - o.block as usize * BLOCK);
            (was + (age as i64 - was) * n as i64 / (here + n) as i64) as u64
        };
        m.age.store(age, Relaxed);
        l.grown.set(l.grown.get() + n as i64);
        o.at += n;
        m.live.fetch_add(n as u32, Relaxed);
        m.used.store((o.at - o.block as usize * BLOCK) as u32, Release);
        let due = if exp != 0 { due.min(exp) } else { due };
        if exp != 0 && !db.timed_ever() {
            db.ever_timed.store(true, Relaxed);
        }
        if due < m.min_exp.load(Relaxed) {
            m.min_exp.fetch_min(due, Relaxed);
        }
        db.counts[l.id].live.fetch_add(n as i64, Relaxed);
        loc
    }
    /// False when the background pass has taken the block, which may even belong to another thread by now. Until the end
    /// of the turn it stays as it is.
    #[inline(always)]
    fn is_open(&self, o: &Open) -> bool {
        let m = self.arena.meta(o.block);
        m.closed.load(Acquire) == 0 && m.seq.load(Relaxed) == o.seq
    }
    fn next_block(&self, o: &mut Open, age: u64) {
        let more = o.end != 0;
        if more && self.is_open(o) {
            // The pass may ask for it in this moment: then it closes the block itself.
            let _ = self.arena.meta(o.block).closed.compare_exchange(0, 2, AcqRel, Relaxed);
            self.tidy.note();
            self.tidy.wake();
        }
        o.block = self.arena.alloc(o.db, more);
        let m = self.arena.meta(o.block);
        o.seq = m.seq.load(Relaxed);
        m.kept.store(o.kept, Relaxed);
        m.age.store(age, Relaxed);
        if o.moved {
            // What comes here was looked at, or `renew` says that it was not.
            m.looked.store(self.tidy.version(), Relaxed);
            m.raw.store(0, Relaxed);
        }
        o.at = o.block as usize * BLOCK + 2;
        o.end = (o.block as usize + 1) * BLOCK;
    }
    /// The thread will hardly write for a while: the room it has left in its blocks takes no memory until then. Only
    /// during a turn, as nobody takes a block away before its end.
    pub fn rest(&self, l: &Local) {
        l.open.iter().filter(|o| o.end != 0 && self.is_open(o)).for_each(|o| self.arena.cut(o.block));
    }
    /// The record at `p` is no longer in the index.
    fn drop_record(&self, l: &Local, db: &Db, r: &Rec) {
        let (n, b) = (r.size(), (self.arena.offset(r.p) / BLOCK) as u32);
        self.arena.meta(b).live.fetch_sub(n as u32, AcqRel);
        db.counts[l.id].live.fetch_sub(n as i64, Relaxed);
        l.grown.set(l.grown.get() - n as i64);
    }
    /// Takes a leaf of the index that is no longer used, until nobody can read it any more.
    pub(crate) fn drop_leaf(&self, l: &mut Local, t: u64) {
        l.tables.push((self.epochs.retire(), t));
    }
    /// The hash of a record that a leaf names. The lock is held.
    pub(crate) fn hash_at(&self) -> impl FnMut(u64) -> u64 {
        let mut key = vec![];
        move |loc| {
            key.clear();
            self.rec(loc).put_key(&mut key);
            self.key(&key).h
        }
    }
    /// Between two turns: frees what nobody can read any more.
    pub fn collect(&self, l: &mut Local, now: u64) {
        if !l.asked.is_empty() {
            self.tidy.ask(now, &mut l.asked);
            give_back(&mut l.asked);
        }
        if !l.tables.is_empty() {
            let safe = self.epochs.safe(l.id, false);
            l.tables.retain(|&(e, t)| {
                if e < safe {
                    // SAFETY: it left the index at epoch `e`, and every thread has started a newer turn.
                    unsafe { index::free(t) }
                }
                e >= safe
            });
            give_back(&mut l.tables);
        }
        if !l.blocks.is_empty() {
            let safe = self.epochs.safe(l.id, true);
            l.blocks.retain(|&(e, b)| {
                if e < safe {
                    self.arena.release(b);
                }
                e >= safe
            });
        }
    }
    /// Gives back a hold on a value, see `Db::hold`.
    pub fn let_loose(&self, v: Value) {
        if v.is_shared() { drop(v) } else { self.free_value(v) }
    }
    fn free_value(&self, v: Value) {
        // When very many wait already, whoever makes more frees them itself. Only the longest are left to the thread.
        if v.is_slow() && (self.lazy_count.load(Relaxed) < 1000 || v.pieces() > 20_000) {
            self.lazy_count.fetch_add(1, Relaxed);
            self.lazy.lock().unwrap().push(v);
            self.tidy.wake();
        }
    }
}

impl Db {
    /// Bytes of the segments that hold something.
    pub fn touched(&self) -> usize {
        self.counts.iter().map(|c| c.busy.load(Relaxed)).sum::<i64>().max(0) as usize * size_of::<Segment>()
    }
    /// The first segment from `seg` on that holds something.
    #[inline]
    pub fn next_busy(&self, seg: usize) -> Option<usize> {
        let mut w = seg / 64;
        let mut bits = self.busy.get(w)?.load(Acquire) & !0 << (seg % 64);
        while bits == 0 {
            w += 1;
            bits = self.busy.get(w)?.load(Acquire);
        }
        Some(w * 64 + bits.trailing_zeros() as usize)
    }
    /// The lock of the segment is held.
    #[cold]
    fn mark(&self, l: &Local, h: u64, busy: bool) {
        let i = self.seg_of(h);
        let bit = 1 << (i % 64);
        let one = if busy {
            self.busy[i / 64].fetch_or(bit, AcqRel);
            1
        } else {
            self.busy[i / 64].fetch_and(!bit, AcqRel);
            -1
        };
        self.counts[l.id].busy.fetch_add(one, Relaxed);
        l.grown.set(l.grown.get() + one * size_of::<Segment>() as i64);
    }
}

impl Db {
    /// So many keys of a file are there from now on, and so many of them end by themselves. They come one after the other
    /// from threads with `Local::counted`. With numbers below zero: these do not come.
    pub fn expect(&self, l: &Local, keys: i64, timed: i64) {
        self.counts[l.id].keys.fetch_add(keys, Relaxed);
        self.counts[l.id].timed.fetch_add(timed, Relaxed);
    }
    pub fn len(&self) -> usize {
        self.counts.iter().map(|c| c.keys.load(Relaxed)).sum::<i64>().max(0) as usize
    }
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
    /// Keys with an expiry.
    pub fn timed(&self) -> usize {
        self.counts.iter().map(|c| c.timed.load(Relaxed)).sum::<i64>().max(0) as usize
    }
    /// False as long as no key of this database ever had an expiry.
    #[inline(always)]
    pub fn timed_ever(&self) -> bool {
        self.ever_timed.load(Relaxed)
    }
    pub fn live(&self) -> u64 {
        self.counts.iter().map(|c| c.live.load(Relaxed)).sum::<i64>().max(0) as u64
    }
    pub(crate) fn number_of(&self, g: &Segment) -> u32 {
        ((g as *const Segment as usize - self.segs.as_ptr() as usize) / size_of::<Segment>()) as u32
    }
    pub fn segments(&self) -> &[Segment] {
        &self.segs
    }
    #[inline(always)]
    pub fn seg_of(&self, h: u64) -> usize {
        (h >> (64 - self.bits)) as usize
    }
    /// Segments of a cluster slot.
    pub fn slot_segments(&self, slot: u16) -> std::ops::Range<usize> {
        let per = 1usize << (self.bits - 14);
        slot as usize * per..(slot as usize + 1) * per
    }
    #[inline(always)]
    pub fn seg(&self, h: u64) -> &Segment {
        &self.segs[self.seg_of(h)]
    }
    pub fn index_bytes(&self) -> usize {
        self.segs.iter().map(|s| s.footprint()).sum::<usize>() + size_of_val(&*self.segs)
    }

    // ---- reading

    /// Hands the value and its expiry to `f`. With `held` the caller has a lock on the key, otherwise none is needed.
    pub fn read<R>(&self, s: &Store, k: &Key, now: u64, held: bool, f: impl FnOnce(Option<(View, u64)>) -> R) -> R {
        let mut tmp = vec![];
        let seg = self.seg(k.h);
        if held {
            return self.read_held(s, k, now, f);
        }
        let r = seg.peek(&s.arena, k.h, k.b, |r| {
            r.seen();
            if r.kind() == Kind::Str && !r.has(HEAP | PACKED) && !r.expired(now) {
                tmp.clear();
                tmp.reserve(r.vlen);
                // SAFETY: the room is there; a torn copy is made again.
                unsafe {
                    racy_copy(r.val_ptr(), tmp.as_mut_ptr(), r.vlen);
                    tmp.set_len(r.vlen);
                }
            }
            *r
        });
        match r {
            Some(r) if r.expired(now) => f(None),
            Some(r) if r.has(HEAP) => self.read_large(s, k, now, f),
            Some(r) if r.has(PACKED) => {
                tmp.clear();
                pack::unpack(r.val(), &mut tmp);
                f(Some((View::small(r.kind(), &tmp), r.exp)))
            }
            Some(r) if r.kind() == Kind::Str => f(Some((View::Str(&tmp), r.exp))),
            // Small collections are never changed in place, and the block stays for this turn.
            Some(r) => f(Some((View::small(r.kind(), r.val()), r.exp))),
            None => f(None),
        }
    }
    /// Reads a value that was large a moment ago, with the lock of its key. When that takes long the lock goes back
    /// before the end, see `let_go`.
    fn read_large<R>(&self, s: &Store, k: &Key, now: u64, f: impl FnOnce(Option<(View, u64)>) -> R) -> R {
        let (seg, mut tmp) = (self.seg(k.h), vec![]);
        seg.lock_shared();
        let Some(r) = self.find(s, k).map(|x| x.rec).filter(|r| !r.expired(now)) else {
            seg.unlock_shared();
            return f(None);
        };
        r.seen();
        if !r.has(HEAP) {
            let x = f(Some((r.small(&mut tmp), r.exp)));
            seg.unlock_shared();
            return x;
        }
        let here = Reading { seg, kind: r.kind(), heap: r.heap(), hold: Cell::new(None), below: READS.get() };
        READS.set(&here);
        // SAFETY: the lock keeps the object alive and unchanged, and after it the hold that took its place.
        let x = f(Some((unsafe { View::large(r.kind(), r.heap(), &mut tmp) }, r.exp)));
        READS.set(here.below);
        match here.hold.into_inner() {
            None => seg.unlock_shared(),
            Some(v) => s.let_loose(v),
        }
        x
    }
    /// A hold on the large value of a record. The lock of its key is held, or the world stands still. Who wants to change
    /// the value makes a copy of its own from now on.
    pub fn hold(&self, r: &Rec) -> Option<Value> {
        // SAFETY: the record keeps its own hold.
        if r.has(HEAP) { std::mem::ManuallyDrop::new(unsafe { Value::large(r.kind(), r.heap()) }).hold() } else { None }
    }
    /// A running snapshot finds a large value through the place its record had when it began. Before a record goes to
    /// another place, the snapshot gets a hold of its own. The lock is held.
    pub(crate) fn moves(&self, s: &Store, h: u64, r: &Rec, loc: u64) {
        if s.snaps.active()
            && let Some(v) = self.hold(r)
        {
            drop(s.snaps.save(self.seg(h), loc, v));
        }
    }
    fn read_held<R>(&self, s: &Store, k: &Key, now: u64, f: impl FnOnce(Option<(View, u64)>) -> R) -> R {
        let mut tmp = vec![];
        let Some(r) = self.seg(k.h).find(&s.arena, k.h, k.b).map(|x| x.rec).filter(|r| !r.expired(now)) else {
            return f(None);
        };
        r.seen();
        // SAFETY: the lock keeps the object alive and unchanged.
        let v = if r.has(HEAP) { unsafe { View::large(r.kind(), r.heap(), &mut tmp) } } else { r.small(&mut tmp) };
        f(Some((v, r.exp)))
    }
    /// Appends a string to `o`, behind what `head` writes for its length. This is the short way for GET: no copy in
    /// between, and no lock. None: the value is not a plain string in the log, or not there. `o` is as before then.
    #[inline(always)]
    pub fn text_into(&self, s: &Store, k: &Key, now: u64, o: &mut Vec<u8>, head: impl Fn(&mut Vec<u8>, usize)) -> bool {
        let from = o.len();
        let done = self.seg(k.h).peek(&s.arena, k.h, k.b, |r| {
            o.truncate(from);
            if r.kind() != Kind::Str || r.has(HEAP | PACKED) || r.expired(now) {
                return false;
            }
            r.seen();
            o.reserve(r.vlen + 32);
            head(o, r.vlen);
            // SAFETY: the room is there; a torn copy is made again.
            unsafe {
                racy_copy(r.val_ptr(), o.as_mut_ptr().add(o.len()), r.vlen);
                o.set_len(o.len() + r.vlen);
            }
            true
        });
        if done != Some(true) {
            o.truncate(from);
        }
        done == Some(true)
    }
    /// The record without a look at its value. Nothing but kind, expiry and sizes may be used.
    pub fn head(&self, s: &Store, k: &Key, now: u64, held: bool) -> Option<Rec> {
        let r = if held { self.find(s, k).map(|x| x.rec) } else { self.seg(k.h).peek(&s.arena, k.h, k.b, |r| *r) };
        r.filter(|r| !r.expired(now))
    }
    /// A big string, shared instead of copied.
    pub fn big(&self, s: &Store, k: &Key, now: u64, held: bool) -> Option<Chunk> {
        let seg = self.seg(k.h);
        if !held {
            seg.lock_shared();
        }
        let r = self.find(s, k).map(|x| x.rec).filter(|r| !r.expired(now) && r.has(HEAP) && r.kind() == Kind::Str);
        // SAFETY: the record keeps its own hold.
        let c = r.map(|r| (*std::mem::ManuallyDrop::new(unsafe { Chunk::from_raw(r.heap()) })).clone());
        if !held {
            seg.unlock_shared();
        }
        c
    }

    // ---- under the writer lock

    #[inline(always)]
    pub fn find(&self, s: &Store, k: &Key) -> Option<Hit<'_>> {
        self.seg(k.h).find(&s.arena, k.h, k.b)
    }
    /// Whoever needs more than one lock takes `Store::lock_all`. Another thread may stop the world while this waits.
    #[inline(always)]
    pub fn lock(&self, s: &Store, seg: usize, hide: bool) {
        let g = &self.segs[seg];
        g.lock(hide);
        s.snaps.keep(self, g);
    }
    /// As `lock`, but gives up instead of waiting. See `Segment::try_lock`.
    #[inline(always)]
    pub fn try_lock(&self, s: &Store, seg: usize, hide: bool, again: bool) -> bool {
        let g = &self.segs[seg];
        let ok = g.try_lock(hide, again);
        if ok {
            s.snaps.keep(self, g);
        }
        ok
    }
    #[inline(always)]
    pub fn unlock(&self, seg: usize, hidden: bool) {
        self.segs[seg].unlock(hidden)
    }
    /// Stores a string and drops what was there.
    pub fn set(&self, s: &Store, l: &mut Local, k: &Key, val: &[u8], exp: u64) {
        self.set_as(s, l, k, val, exp, false)
    }
    #[inline(always)]
    fn set_as(&self, s: &Store, l: &mut Local, k: &Key, val: &[u8], exp: u64, edited: bool) {
        if val.len() > INLINE_MOST {
            return self.put(s, l, k, Value::Str(Text::Big(Chunk::new(val, 0))), exp);
        }
        let hit = self.find(s, k);
        if let Some(h) = &hit
            && h.rec.vlen == val.len()
            && h.rec.kind() == Kind::Str
            && h.rec.edited() == edited
            && !h.rec.has(HEAP | PACKED)
            && (h.rec.exp != 0) == (exp != 0)
            && !s.snaps.active()
        {
            // Same shape: write over it. Readers without a lock check the version of the segment.
            h.overwrite(|| {
                if exp != 0 {
                    h.rec.write_exp(exp);
                }
                // SAFETY: the record has this many bytes for the value, and we hold the lock.
                unsafe { racy_copy(val.as_ptr(), h.rec.val_ptr() as *mut u8, val.len()) }
            });
            if exp != 0 {
                self.due(s, &h.rec, exp);
            }
            h.rec.seen();
            return;
        }
        self.replace(s, l, k, hit, if edited { EDITED } else { 0 }, exp, val, u64::MAX, true);
    }
    fn due(&self, s: &Store, r: &Rec, exp: u64) {
        let m = s.arena.meta((s.arena.offset(r.p) / BLOCK) as u32);
        if exp < m.min_exp.load(Relaxed) {
            m.min_exp.fetch_min(exp, Relaxed);
        }
    }
    /// Writes a new record for a key. `free` tells to free the object of the old one.
    #[allow(clippy::too_many_arguments)]
    fn replace(
        &self,
        s: &Store,
        l: &mut Local,
        k: &Key,
        hit: Option<Hit>,
        flag: u8,
        exp: u64,
        val: &[u8],
        due: u64,
        free: bool,
    ) {
        // A new value counts as one more use of the key.
        let used = hit.as_ref().map_or(0, |h| (h.rec.reads() + 1).min(3) * SEEN_ONE);
        let loc = s.append(l, self, flag | used, &KeyCode::new(k.b), k.b, exp, &[val], due);
        let c = &self.counts[l.id];
        match hit {
            Some(h) => {
                let (r, old) = (h.rec, h.loc());
                if let Some(t) = h.set(loc, flag & HEAP != 0) {
                    s.drop_leaf(l, t);
                }
                if r.has(EXP) != (exp != 0) {
                    c.timed.fetch_add(if exp != 0 { 1 } else { -1 }, Relaxed);
                }
                if free {
                    self.free(s, k.h, &r, old);
                }
                s.drop_record(l, self, &r);
            }
            None => {
                let g = self.seg(k.h);
                g.insert(k.h, loc, flag & HEAP != 0, s.hash_at(), |t| s.drop_leaf(l, t));
                if g.len.load(Relaxed) == 1 {
                    self.mark(l, k.h, true);
                }
                l.born += 1;
                if l.counted {
                    return;
                }
                c.keys.fetch_add(1, Relaxed);
                if exp != 0 {
                    c.timed.fetch_add(1, Relaxed);
                }
            }
        }
    }
    /// Frees the object of a record, unless a snapshot still needs it.
    fn free(&self, s: &Store, h: u64, r: &Rec, loc: u64) {
        if r.has(HEAP) {
            // SAFETY: the record gives up its hold.
            let v = unsafe { Value::large(r.kind(), r.heap()) };
            if let Some(v) = s.snaps.save(self.seg(h), loc, v) {
                s.free_value(v);
            }
        }
    }
    /// Stores a value of any type and drops what was there.
    pub fn put(&self, s: &Store, l: &mut Local, k: &Key, mut v: Value, exp: u64) {
        if v.ask(true) {
            l.asked.push((self.id, k.h));
        }
        let (kind, due) = (v.kind(), v.min_exp());
        let hit = self.find(s, k);
        v.into_form(|f| match f {
            Form::Small(b) => self.replace(s, l, k, hit, flags(kind, false, false), exp, b, due, true),
            Form::Large(p) => self.replace(s, l, k, hit, flags(kind, true, false), exp, &p.to_le_bytes(), due, true),
        })
    }
    /// Removes a key. True when it was there, expired or not.
    pub fn remove(&self, s: &Store, l: &mut Local, k: &Key) -> bool {
        self.take(s, l, k, true)
    }
    fn take(&self, s: &Store, l: &mut Local, k: &Key, free: bool) -> bool {
        let Some(h) = self.find(s, k) else { return false };
        self.cut(s, l, k.h, &h, free, false);
        true
    }
    /// Removes an entry together with its value: its time is over, or there is no room for it.
    pub(crate) fn drop_hit(&self, s: &Store, l: &mut Local, h: u64, hit: &Hit) {
        self.cut(s, l, h, hit, true, true)
    }
    fn cut(&self, s: &Store, l: &mut Local, h: u64, hit: &Hit, free: bool, last: bool) {
        let (r, loc) = (hit.rec, hit.loc());
        if s.marks.on() {
            // Before the entry goes: a reader looks for the entry first, and then for the mark.
            let mut k = vec![];
            r.put_key(&mut k);
            s.marks.add(self.number.load(Relaxed) as usize, &k);
        }
        if free {
            self.free(s, h, &r, loc);
        }
        let g = self.seg(h);
        g.remove(hit, last, |t| s.drop_leaf(l, t));
        if g.len.load(Relaxed) == 0 {
            self.mark(l, h, false);
        }
        s.drop_record(l, self, &r);
        let c = &self.counts[l.id];
        c.keys.fetch_sub(1, Relaxed);
        if r.has(EXP) {
            c.timed.fetch_sub(1, Relaxed);
        }
    }
    /// Takes a value out of the database, with its expiry.
    pub fn pull(&self, s: &Store, l: &mut Local, k: &Key) -> Option<(Value, u64)> {
        let r = self.find(s, k)?.rec;
        if r.has(HEAP) {
            let loc = self.find(s, k)?.loc();
            // SAFETY: the record goes away without freeing its object.
            let v = unsafe { Value::large(r.kind(), r.heap()) };
            if let Some(h) = v.hold() {
                // The snapshot gets a hold of its own.
                drop(s.snaps.save(self.seg(k.h), loc, h));
            }
            self.take(s, l, k, false);
            return Some((v, r.exp));
        }
        let mut b = vec![];
        if r.has(PACKED) {
            pack::unpack(r.val(), &mut b)
        } else {
            b.extend_from_slice(r.val())
        }
        self.take(s, l, k, true);
        Some((Value::small(r.kind(), b), r.exp))
    }
    /// Changes the expiry, 0 for none.
    pub fn set_exp(&self, s: &Store, l: &mut Local, k: &Key, exp: u64) -> bool {
        let Some(h) = self.find(s, k) else { return false };
        let r = h.rec;
        if exp == r.exp {
            return true;
        }
        if exp != 0 && r.exp != 0 && !s.snaps.active() {
            h.overwrite(|| r.write_exp(exp));
            self.due(s, &r, exp);
            return true;
        }
        let loc = h.loc();
        let due = if r.kind() == Kind::Hash {
            self.read_held(s, k, 0, |v| if let Some((View::Hash(h), _)) = v { h.min_exp() } else { u64::MAX })
        } else {
            u64::MAX
        };
        self.moves(s, k.h, &r, loc);
        self.replace(s, l, k, Some(h), r.flags & !(EXP | SEEN), exp, r.val(), due, false);
        true
    }
    /// Lets `f` change a value of a certain type, and writes back what changed. Without a value `f` starts with an
    /// empty one. A collection left empty is removed. Err: the key holds another type.
    pub fn update<T: Typed, R>(
        &self,
        s: &Store,
        l: &mut Local,
        k: &Key,
        now: u64,
        f: impl FnOnce(&mut T, &mut Edit) -> R,
    ) -> Result<R, ()> {
        let hit = self.find(s, k);
        let old = hit.map(|h| h.rec);
        let live = old.filter(|r| !r.expired(now));
        if live.is_some_and(|r| r.kind() != T::KIND) {
            return Err(());
        }
        let large = live.is_some_and(|r| r.has(HEAP));
        let was = live.map_or(0, |r| r.exp);
        let mut edit = Edit { exp: was, found: live.is_some(), same: false, edited: false };
        let mut v = match live {
            Some(r) if large => {
                // SAFETY: the hold of the record is taken over until the value is written back below.
                let mut v = unsafe { Value::large(r.kind(), r.heap()) };
                if s.snaps.active()
                    && let Some(x) = v.hold()
                {
                    drop(s.snaps.save(self.seg(k.h), hit.unwrap().loc(), x));
                }
                if let Value::Str(Text::Big(c)) = &mut v {
                    c.unpack();
                }
                T::from(v)
            }
            Some(r) => {
                let mut b = Vec::with_capacity(r.vlen + 64);
                if r.has(PACKED) {
                    pack::unpack(r.val(), &mut b)
                } else {
                    b.extend_from_slice(r.val())
                }
                T::from(Value::small(r.kind(), b))
            }
            None => T::default(),
        };
        let res = f(&mut v, &mut edit);
        let mut v = v.into();
        let (exp, edited) = (edit.exp, edit.edited);
        if v.is_gone() || (edit.same && live.is_none()) {
            if let Some(h) = &hit
                && (live.is_some() || !edit.same)
            {
                // The object of a live record is in `v`, and goes with it.
                self.cut(s, l, k.h, h, live.is_none(), false);
            }
            if large && v.is_slow() {
                s.free_value(v);
            }
            return Ok(res);
        }
        if edit.same && !large {
            return Ok(res);
        }
        if !edit.same && v.ask(true) {
            l.asked.push((self.id, k.h));
        }
        let (kind, due) = (T::KIND, v.min_exp());
        v.into_form(|form| match (form, live) {
            (Form::Large(p), Some(r)) if large && exp == was => {
                if p != r.heap() {
                    // It moved: it grew, or a snapshot keeps the old one. Readers of the pointer hold the lock.
                    // SAFETY: the value of the record has 8 bytes.
                    unsafe { racy_copy(p.to_le_bytes().as_ptr(), r.val_ptr() as *mut u8, 8) }
                }
                if due != u64::MAX {
                    self.due(s, &r, due);
                }
                r.seen();
            }
            (Form::Large(p), _) => {
                self.replace(s, l, k, hit, flags(kind, true, false), exp, &p.to_le_bytes(), due, !large)
            }
            (Form::Small(b), Some(r))
                if exp == was && !r.has(HEAP | PACKED) && r.edited() == edited && r.val() == b => {}
            (Form::Small(b), _) if kind == Kind::Str && !large => self.set_as(s, l, k, b, exp, edited),
            (Form::Small(b), _) => {
                let flags = if edited { EDITED } else { flags(kind, false, false) };
                self.replace(s, l, k, hit, flags, exp, b, due, !large)
            }
        });
        Ok(res)
    }

    // ---- walking

    /// One step through the keys. The cursor holds the segment and the place in it, in 31 bits: some tools read it as an
    /// `int`, as `valkey-cli --cluster import` does.
    pub fn scan(&self, s: &Store, cursor: u64, want: usize, mut f: impl FnMut(&Rec)) -> u64 {
        let places = 31 - self.bits;
        let grain = 1 << (TAG_BITS - places);
        let (mut seg, mut from, mut seen) =
            ((cursor >> places) as usize, (cursor as u32 & ((1 << places) - 1)) * grain, 0);
        while let Some(next) = self.next_busy(seg) {
            if next != seg {
                (seg, from) = (next, 0);
            }
            if seen >= want {
                return (seg as u64) << places | (from / grain) as u64;
            }
            let g = &self.segs[seg];
            g.lock_shared();
            let next = g.walk(from, (want - seen).max(1), grain, s.hash_at(), |v| {
                seen += 1;
                // SAFETY: the entry is in the index and the lock is held.
                f(&unsafe { Rec::read(s.arena.at((v >> 24) as usize * 2)) });
            });
            g.unlock_shared();
            (seg, from) = next.map_or((seg + 1, 0), |n| (seg, n));
            worked(8);
        }
        0
    }
    /// All records of some segments. Each segment is locked while it is walked.
    pub fn each(&self, s: &Store, segs: std::ops::Range<usize>, mut f: impl FnMut(&Rec)) {
        let mut at = segs.start;
        while let Some(seg) = self.next_busy(at).filter(|i| *i < segs.end) {
            let g = &self.segs[seg];
            g.lock_shared();
            // Records lie anywhere, so the next ones are fetched while this one is looked at.
            let (mut near, mut i) = ([0u64; 16], 0);
            // SAFETY: as in `scan`.
            let mut f = |v: u64| f(&unsafe { Rec::read(s.arena.at((v >> 24) as usize * 2)) });
            g.each(|v| {
                prefetch(s.arena.at((v >> 24) as usize * 2));
                let old = std::mem::replace(&mut near[i % 16], v);
                i += 1;
                if old != 0 {
                    f(old);
                }
            });
            (i..i + 16).map(|i| near[i % 16]).filter(|v| *v != 0).for_each(&mut f);
            let n = g.len.load(Relaxed);
            g.unlock_shared();
            worked(n + 1);
            at = seg + 1;
        }
    }
    /// Some record, by chance.
    pub fn random<R>(&self, s: &Store, r: &mut Rng, f: impl FnOnce(&Rec) -> R) -> Option<R> {
        let (n, segs) = (self.len() as u64, self.segs.len() as u64);
        let mut f = Some(f);
        let mut one = |i: usize, r: &mut Rng| {
            let g = &self.segs[i];
            g.lock_shared();
            // SAFETY: as in `scan`.
            let x = g.random(r).map(|v| f.take().unwrap()(&unsafe { Rec::read(s.arena.at((v >> 24) as usize * 2)) }));
            g.unlock_shared();
            x
        };
        // Every key is as likely as any other when a segment is taken as often as it has keys.
        let mut most = n / segs * 3 / 2 + 3;
        for _ in 0..if n > 200 { 20_000 } else { 0 } {
            let i = r.below(segs) as usize;
            if self.busy[i / 64].load(Relaxed) >> (i % 64) & 1 == 0 {
                continue;
            }
            let has = self.segs[i].len.load(Relaxed) as u64;
            most = most.max(has);
            if r.below(most) < has
                && let Some(x) = one(i, r)
            {
                return Some(x);
            }
        }
        // Few keys, or nearly all of them in a few segments: count up to one.
        let (mut left, mut at, mut last) = (if n > 0 { r.below(n) } else { 0 }, 0, None);
        while let Some(i) = self.next_busy(at) {
            let has = self.segs[i].len.load(Relaxed) as u64;
            if left < has {
                last = Some(i);
                break;
            }
            (left, at) = (left - has, i + 1);
        }
        // Keys may go meanwhile: any other will do then.
        let mut at = last.or_else(|| self.next_busy(0));
        while let Some(i) = at {
            let x = one(i, r);
            if x.is_some() {
                return x;
            }
            at = self.next_busy(i + 1);
        }
        None
    }
    /// Bytes a key takes with everything that belongs to it.
    pub fn footprint(&self, s: &Store, k: &Key) -> Option<usize> {
        let r = self.find(s, k)?.rec;
        Some(self.size_of(&r) + 11)
    }
    /// Bytes of a record and its value. The lock is held.
    pub fn size_of(&self, r: &Rec) -> usize {
        r.size() + if r.has(HEAP) { self.footprint_of(r) } else { 0 }
    }
    /// Bytes of a value outside of its record. The lock is held.
    pub(crate) fn footprint_of(&self, r: &Rec) -> usize {
        // SAFETY: only borrowed, under the lock.
        std::mem::ManuallyDrop::new(unsafe { Value::large(r.kind(), r.heap()) }).footprint()
    }
    /// Drops the entries of some segments with their objects. Nobody else can reach the database any more.
    pub(crate) fn clear(&self, s: &Store, part: std::ops::Range<usize>) {
        let mut from = part.start;
        while let Some(i) = self.next_busy(from).filter(|i| *i < part.end) {
            let g = &self.segs[i];
            from = i + 1;
            g.each(|v| {
                if v & HEAPED != 0 {
                    // SAFETY: the blocks are still there, and each object is freed once.
                    let r = unsafe { Rec::read(s.arena.at((v >> 24) as usize * 2)) };
                    drop(unsafe { Value::large(r.kind(), r.heap()) });
                }
            });
            g.clear();
        }
    }
}
const INLINE_MOST: usize = crate::value::INLINE;

impl Store {
    /// Writes a record again, somewhere else, for the background pass. `val` replaces the stored value.
    pub(crate) fn rewrite(&self, l: &mut Local, db: &Db, r: &Rec, key: &[u8], flag: u8, val: &[u8], due: u64) -> u64 {
        self.append(l, db, flag, &KeyCode::new(key), key, r.exp, &[val], due)
    }
    pub(crate) fn unlink(&self, l: &Local, db: &Db, r: &Rec) {
        self.drop_record(l, db, r)
    }
}
