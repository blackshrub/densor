//! Work behind the commands: removing what expired, giving back the room of dead records, and packing values with
//! dictionaries that were learned from the data itself. A thread calls `Store::tidy` in a loop, each call is one job.
use crate::arena::BLOCK;
use crate::chunk::{COOL, Chunk, DENSE, PACKED as PACKED_PIECE};
use crate::db::{Db, Dead, Key, Local, Store};
use crate::dict::{Dict, Shape};
use crate::epoch::wait;
use crate::index::prefetch;
use crate::list::List;
use crate::map::{Hash, Map};
use crate::pack;
use crate::record::{
    EXP, HEAP, KeyCode, Kind, PACKED, Rec, SEEN, SEEN_ONE, add_prefix, cuts, prefixes, racy_copy, room,
};
use crate::seq::{Row, Seq};
use crate::value::{Text, Value, View};
use crate::zset::ZSet;
use std::collections::{HashMap, VecDeque};
use std::mem::ManuallyDrop;
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicU64, Ordering::*};
use std::sync::{Arc, Condvar, Mutex, OnceLock};
use std::time::Duration;

/// A block that holds only few keys to expire waits at most this many milliseconds.
pub(crate) const LATE: u64 = 60_000;
const BATCH: usize = 64;
/// Values shorter than this stay as they are.
const SHORT: usize = 32;
/// Milliseconds between two looks at all blocks, and before a new block or a changed large value is packed.
const PLAN: u64 = 50;
const COOLING: u64 = 300;
const COOLING_LARGE: u64 = 1000;
const CLASSES: usize = 256 * 8;
/// The first dictionary of a class is made from this many bytes, later ones each time from 8 times as many.
const FIRST: u64 = 2 << 20;

/// What the background pass removed. Called while the lock of the key is held.
pub enum Gone<'a> {
    Expired(&'a [u8]),
    Evicted(&'a [u8]),
    /// Fields of a hash, and whether the hash went with them.
    Fields(&'a [u8], &'a [Vec<u8>], bool),
}
pub type Hook = Box<dyn Fn(&Db, Gone) + Send + Sync>;

/// Values of one type under keys with one prefix: they look alike and share a dictionary.
struct Class {
    /// Bytes seen since the last dictionary, and how many of them make the next one.
    fresh: u64,
    goal: u64,
    /// Its values are collected now. Only a few classes at a time have room for that.
    chosen: bool,
    samples: Vec<u8>,
    sizes: Vec<usize>,
}
impl Default for Class {
    fn default() -> Self {
        Class { fresh: 0, goal: FIRST, chosen: true, samples: vec![], sizes: vec![] }
    }
}
impl Class {
    /// Bytes of samples for the next dictionary.
    fn want(&self) -> usize {
        (self.goal as usize / 64).clamp(512 << 10, 4 << 20)
    }
    /// One value in so many is a sample, so that they come from as many places as possible. None when it is 0.
    fn every(&self) -> u64 {
        let left = self.want().saturating_sub(self.samples.len()) as u64;
        if !self.chosen || left == 0 { 0 } else { (self.goal.saturating_sub(self.fresh) / left).max(4) }
    }
    fn is_ready(&self) -> bool {
        self.fresh >= self.goal && self.samples.len() >= self.want() / 2 && self.sizes.len() > 20
    }
}
#[derive(Default)]
struct Learn {
    cuts: HashMap<Box<[u8]>, u32>,
    keys: u32,
    classes: HashMap<u16, Class>,
    work: pack::Work,
}
impl Learn {
    /// Chooses the classes that profit most from a dictionary, as many as there is room for.
    fn choose(&mut self, mut room: usize) {
        let gain = |x: &Class| {
            // The first dictionary of a class saves most. What was begun is finished first.
            x.fresh / (x.goal / FIRST) * if x.samples.is_empty() { 1 } else { 2 }
        };
        let mut all: Vec<(u64, u16)> = self.classes.iter().map(|(&c, x)| (gain(x), c)).collect();
        all.sort_unstable_by(|a, b| b.cmp(a));
        let mut held = 0;
        for (i, (_, c)) in all.into_iter().enumerate() {
            let Some(x) = self.classes.get_mut(&c) else { continue };
            x.chosen = i == 0 || x.want() <= room;
            if x.chosen {
                room = room.saturating_sub(x.want());
            } else {
                (x.samples, x.sizes) = (vec![], vec![]);
            }
            held += x.samples.capacity() + x.sizes.capacity() * 8;
        }
        self.work.set(held);
    }
}
enum Job {
    Look(u32),
    Clean(u32),
    Expire(u32),
}
pub struct State {
    jobs: Mutex<Vec<Job>>,
    planned: AtomicU64,
    /// So many blocks have expired records that the exact moment does not matter.
    many_due: AtomicBool,
    learn: Mutex<Learn>,
    /// Goes up with every new prefix or dictionary: older blocks may profit from it.
    version: AtomicU32,
    dicts: Box<[AtomicU32]>,
    objects: Mutex<VecDeque<(u64, u32, u64, usize)>>,
    bell: Mutex<bool>,
    ring: Condvar,
    /// A replica: its primary tells it what expired.
    pub passive: AtomicBool,
    /// Values are written as they came. Those that are packed already stay so.
    pub plain: AtomicBool,
    pub hook: OnceLock<Hook>,
    /// Bytes in blocks, and those of them that no key refers to any more, when all blocks were last looked at.
    pub used: AtomicU64,
    pub dead: AtomicU64,
    /// Blocks that wait to be packed.
    pub waiting: AtomicU32,
    pub expired: AtomicU64,
    pub expired_fields: AtomicU64,
}
impl Default for State {
    fn default() -> Self {
        State {
            jobs: Mutex::new(vec![]),
            planned: AtomicU64::new(0),
            many_due: AtomicBool::new(false),
            learn: Default::default(),
            version: AtomicU32::new(1),
            dicts: (0..CLASSES).map(|_| AtomicU32::new(0)).collect(),
            objects: Mutex::new(VecDeque::new()),
            bell: Mutex::new(false),
            ring: Condvar::new(),
            passive: AtomicBool::new(false),
            plain: AtomicBool::new(false),
            hook: OnceLock::new(),
            used: AtomicU64::new(0),
            dead: AtomicU64::new(0),
            waiting: AtomicU32::new(0),
            expired: AtomicU64::new(0),
            expired_fields: AtomicU64::new(0),
        }
    }
}
impl State {
    pub fn wake(&self) {
        *self.bell.lock().unwrap() = true;
        self.ring.notify_one();
    }
    /// Sleeps until there may be work.
    pub fn rest(&self, most: Duration) {
        let g = self.bell.lock().unwrap();
        *self.ring.wait_timeout_while(g, most, |b| !*b).unwrap().0 = false;
    }
    pub(crate) fn ask(&self, due: u64, asked: &mut Vec<(u32, u64)>) {
        if self.plain.load(Relaxed) {
            return asked.clear();
        }
        let mut q = self.objects.lock().unwrap();
        q.extend(asked.drain(..).map(|(db, h)| (due + COOLING_LARGE, db, h, 0)));
    }
    fn dict(&self, class: u16) -> usize {
        self.dicts[class as usize].load(Acquire) as usize
    }
    /// The dictionary to pack a value with, if any.
    fn dict_for(&self, class: u16) -> usize {
        if self.plain.load(Relaxed) { 0 } else { self.dict(class) }
    }
}
fn class_of(key: &[u8], kind: Kind) -> u16 {
    (KeyCode::new(key).prefix as u16) << 3 | kind as u16
}
/// The class that a record had when it was written. There may be a longer prefix now.
fn old_class(r: &Rec) -> u16 {
    (r.prefix as u16) << 3 | r.kind() as u16
}

/// A record found by a walk through a block.
struct Spot {
    loc: u64,
    h: u64,
    key: (usize, usize),
}
/// What one look at a block found out.
#[derive(Default)]
struct Seen {
    cuts: HashMap<Box<[u8]>, u32>,
    keys: u32,
    every: HashMap<u16, u64>,
    volume: HashMap<u16, u64>,
    samples: Vec<(u16, Vec<u8>)>,
    objects: Vec<(u32, u64)>,
    was: usize,
    could: usize,
}

impl Store {
    /// Does some background work. False when there is nothing to do right now. Not to be called inside a turn.
    pub fn tidy(&self, l: &mut Local, now: u64) -> bool {
        l.now = now;
        self.collect(l, now);
        let mut did = self.free_some(l, usize::MAX);
        self.plan(now);
        let job = self.tidy.jobs.lock().unwrap().pop();
        did |= job.is_some();
        match job {
            Some(Job::Expire(b)) => self.expire(l, b, now),
            Some(Job::Clean(b)) => self.clean(l, b, now),
            Some(Job::Look(b)) => self.look(l, b, now),
            None => {}
        }
        did | self.next_object(l, now)
    }
    /// Frees some of what is dead: a value that was put aside or a part of a database that was emptied. False when
    /// nothing can go right now. Any thread that holds no reference may help. `most`: the pieces a value may have.
    pub fn free_some(&self, l: &Local, most: usize) -> bool {
        if self.lazy_count.load(Relaxed) > 0 {
            let value = {
                let mut v = self.lazy.lock().unwrap();
                v.iter().rposition(|v| v.pieces() <= most).map(|i| v.swap_remove(i))
            };
            if value.is_some() {
                drop(value);
                self.lazy_count.fetch_sub(1, Relaxed);
                self.lazy_done.fetch_add(1, Relaxed);
                return true;
            }
        }
        self.sweep(l)
    }
    /// Frees a part of a database that was emptied, when nobody can look at it any more.
    fn sweep(&self, l: &Local) -> bool {
        /// Segments that one thread clears at a time.
        const PART: usize = 64;
        let dead = {
            let f = self.flushed.lock().unwrap();
            if f.is_empty() {
                return false;
            }
            let safe = self.epochs.safe(l.id, true);
            let open = |d: &&Arc<Dead>| d.since < safe && d.at.load(Relaxed) < d.db.segments().len();
            let Some(d) = f.iter().find(open) else { return false };
            d.clone()
        };
        let db = &dead.db;
        let from = dead.at.fetch_add(PART, Relaxed);
        let part = from..(from + PART).min(db.segments().len());
        if part.is_empty() {
            return true;
        }
        let n = part.len();
        db.clear(self, part);
        if dead.left.fetch_sub(n, AcqRel) != n {
            return true;
        }
        // That was the last part.
        self.release_all(db);
        self.flushed.lock().unwrap().retain(|d| d.no != dead.no);
        true
    }
    /// Gives back the blocks of a database that is gone.
    fn release_all(&self, db: &Db) {
        for b in 0..self.arena.top() {
            let m = self.arena.meta(b);
            let mine = || m.seq.load(Acquire) != 0 && m.store.load(Acquire) == db.id;
            let mut n = 0;
            while mine() && !self.claim(b) {
                wait(&mut n);
            }
            if n == 0 && !mine() {
                continue;
            }
            if mine() {
                self.arena.release(b);
            }
        }
    }
    pub(crate) fn claim(&self, b: u32) -> bool {
        self.arena.meta(b).claim.compare_exchange(0, 1, AcqRel, Relaxed).is_ok()
    }
    pub(crate) fn unclaim(&self, b: u32) {
        self.arena.meta(b).claim.store(0, Release);
    }
    /// Looks at the counters of all blocks and decides what to do next.
    fn plan(&self, now: u64) {
        let t = &self.tidy;
        let last = t.planned.load(Relaxed);
        if (now >= last && now < last + PLAN) || t.planned.compare_exchange(last, now, AcqRel, Relaxed).is_err() {
            return;
        }
        let (mut looks, mut cleans, mut due) = (vec![], vec![], vec![]);
        let (mut used, mut dead) = (0, 0);
        let (version, still) = (t.version.load(Acquire), self.snaps.active());
        let (passive, plain) = (t.passive.load(Relaxed), t.plain.load(Relaxed));
        for b in 0..self.arena.top() {
            let m = self.arena.meta(b);
            if m.seq.load(Acquire) == 0 {
                continue;
            }
            let u = m.used.load(Acquire) as u64;
            let d = u.saturating_sub(m.live.load(Relaxed) as u64);
            used += u;
            dead += d;
            if m.claim.load(Relaxed) != 0 {
                continue;
            }
            if m.min_exp.load(Relaxed) <= now && !passive {
                due.push(Job::Expire(b));
            }
            if m.closed.load(Acquire) != 2 || still {
                continue;
            }
            cleans.push((d * 1000 / u.max(1), d, b));
            let since = m.since.load(Relaxed);
            if since == 0 {
                m.since.store(now, Relaxed);
            } else if !plain && m.looked.load(Relaxed) < version && now >= since + COOLING {
                looks.push((m.seq.load(Relaxed), b));
            }
        }
        t.used.store(used, Relaxed);
        t.dead.store(dead, Relaxed);
        t.waiting.store(looks.len() as u32, Relaxed);
        t.many_due.store(due.len() > 64, Relaxed);
        // The oldest block is looked at first: jobs are taken from the end.
        looks.sort_unstable_by_key(|x| std::cmp::Reverse(x.0));
        let mut jobs: Vec<Job> = looks.into_iter().map(|x| Job::Look(x.1)).collect();
        // Blocks with the most dead bytes give the most room for the least copying. A tenth may stay.
        let mut over = dead.saturating_sub(used / 10 + 2 * BLOCK as u64);
        cleans.sort_unstable_by_key(|x| std::cmp::Reverse(x.0));
        let mut chosen = vec![];
        for (share, d, b) in cleans {
            if share < 500 && over == 0 {
                break;
            }
            over = over.saturating_sub(d);
            chosen.push(Job::Clean(b));
        }
        chosen.reverse();
        jobs.append(&mut chosen);
        jobs.append(&mut due);
        *t.jobs.lock().unwrap() = jobs;
    }
    /// Calls `f` for the records of a block that `want` picks, a few in each turn. False: the database is gone.
    fn walk(
        &self,
        l: &mut Local,
        b: u32,
        want: impl Fn(&Rec) -> bool,
        mut f: impl FnMut(&mut Local, &Db, &Spot, &[u8]),
    ) -> bool {
        let m = self.arena.meta(b);
        let (start, end) = (b as usize * BLOCK, m.used.load(Acquire) as usize);
        let (mut at, mut keys, mut spots) = (2, Vec::with_capacity(4096), Vec::with_capacity(BATCH));
        while at < end {
            self.epochs.enter(l.id);
            let Some(db) = self.owner(m.store.load(Acquire)) else {
                self.epochs.leave(l.id);
                return false;
            };
            keys.clear();
            spots.clear();
            while at < end && spots.len() < BATCH {
                let p = self.arena.at(start + at);
                prefetch(p.wrapping_add(320));
                // SAFETY: records below `used` are complete, and the block is not released while we claim it.
                let r = unsafe { Rec::read(p) };
                if want(&r) {
                    let from = keys.len();
                    r.put_key(&mut keys);
                    let h = self.key(&keys[from..]).h;
                    db.seg(h).prefetch_bucket(h);
                    spots.push(Spot { loc: ((start + at) / 2) as u64, h, key: (from, keys.len()) });
                }
                at += r.size();
            }
            for s in &spots {
                f(l, db, s, &keys[s.key.0..s.key.1]);
            }
            self.epochs.leave(l.id);
        }
        true
    }
    fn rec(&self, loc: u64) -> Rec {
        // SAFETY: callers hold the claim of the block or the lock of the key, inside a turn.
        unsafe { Rec::read(self.arena.at(loc as usize * 2)) }
    }

    // ---- expiry

    fn expire(&self, l: &mut Local, b: u32, now: u64) {
        if !self.claim(b) {
            return;
        }
        let m = self.arena.meta(b);
        // Commands that shorten an expiry from now on lower it again.
        m.min_exp.store(u64::MAX, SeqCst);
        let mut later: Vec<u64> = vec![];
        let next = std::cell::Cell::new(u64::MAX);
        let want = |r: &Rec| {
            if r.exp > now {
                next.set(next.get().min(r.exp));
            }
            r.expired(now) || (r.kind() == Kind::Hash && !r.has(PACKED))
        };
        let whole = m.seq.load(Acquire) == 0
            || self.walk(l, b, want, |l, db, s, key| {
                let seg = db.seg_of(s.h);
                db.lock(self, seg, false);
                if let Some(hit) = db.segments()[seg].find_loc(&self.arena, s.h, s.loc) {
                    if hit.rec.expired(now) {
                        db.drop_hit(self, l, s.h, &hit);
                        self.tidy.expired.fetch_add(1, Relaxed);
                        self.tell(db, Gone::Expired(key));
                    } else {
                        if hit.rec.exp != 0 {
                            later.push(hit.rec.exp);
                        }
                        if hit.rec.kind() == Kind::Hash {
                            later.push(self.expire_fields(l, db, &Key { b: key, h: s.h }, now));
                        }
                    }
                }
                db.unlock(seg, false);
            });
        let mut next = later.into_iter().min().unwrap_or(u64::MAX).min(next.get());
        if whole && self.tidy.many_due.load(Relaxed) {
            // With very many blocks that hold a mix of expiries, each waits until about a twentieth is due.
            let mut some = vec![];
            let mut n = 0;
            let step = 1 + m.used.load(Relaxed) as usize / 100 / 256;
            self.each_exp(b, |e| {
                n += 1;
                if n % step == 0 && e > now {
                    some.push(e);
                }
            });
            some.sort_unstable();
            next = next.max(some.get(some.len() / 20).copied().unwrap_or(next).min(now + LATE));
        }
        m.min_exp.fetch_min(next, SeqCst);
        self.unclaim(b);
    }
    fn each_exp(&self, b: u32, mut f: impl FnMut(u64)) {
        let (mut at, end) = (2, self.arena.meta(b).used.load(Acquire) as usize);
        while at < end {
            // SAFETY: the block is claimed.
            let r = unsafe { Rec::read(self.arena.at(b as usize * BLOCK + at)) };
            if r.has(EXP) {
                f(r.exp);
            }
            at += r.size();
        }
    }
    /// Removes the fields of a hash that expired. Returns when the next one is due. The lock is held.
    pub fn expire_fields(&self, l: &mut Local, db: &Db, k: &Key, now: u64) -> u64 {
        let min = db.read(self, k, 0, true, |v| if let Some((View::Hash(h), _)) = v { h.min_exp() } else { u64::MAX });
        if min > now {
            return min;
        }
        let r = db.update::<Hash, _>(self, l, k, 0, |h, _| (h.expire(now), h.is_empty(), h.view().min_exp()));
        let Ok((gone, whole, next)) = r else { return u64::MAX };
        self.tidy.expired_fields.fetch_add(gone.len() as u64, Relaxed);
        self.tell(db, Gone::Fields(k.b, &gone, whole));
        if whole { u64::MAX } else { next }
    }
    /// Nobody hears about a database that was emptied while this thread waited for a lock.
    pub fn tell(&self, db: &Db, g: Gone) {
        if let Some(h) = self.tidy.hook.get()
            && self.owner(db.id).is_some()
        {
            h(db, g);
        }
    }

    // ---- cleaning and packing

    /// Moves the live records of a block elsewhere, in the best form known, and frees the block.
    fn clean(&self, l: &mut Local, b: u32, now: u64) {
        if self.claim(b) && !self.empty(l, b, now) {
            self.unclaim(b);
        }
    }
    fn empty(&self, l: &mut Local, b: u32, now: u64) -> bool {
        let m = self.arena.meta(b);
        if m.closed.load(Acquire) != 2 || m.seq.load(Acquire) == 0 {
            return false;
        }
        let (mut tmp, mut out) = (vec![], vec![]);
        let none = m.live.load(Acquire) == 0;
        let (hot, classes) = if none { (0, vec![]) } else { self.weigh(b) };
        l.moving = Some((m.kept.load(Relaxed), m.age.load(Relaxed)));
        let mut go = |want: &dyn Fn(&Rec) -> bool| {
            self.walk(l, b, want, |l, db, s, key| self.renew(l, db, s, key, now, hot, &mut tmp, &mut out))
        };
        let all = none
            || if classes.len() <= pack::READY {
                go(&|_| true)
            } else {
                // Class by class, so that each dictionary is made ready only once.
                classes.iter().all(|&c| go(&|r| old_class(r) == c)) && go(&|r| !classes.contains(&old_class(r)))
            };
        l.moving = None;
        if all {
            debug_assert_eq!(m.live.load(Acquire), 0);
            m.store.store(u32::MAX, Release);
            l.blocks.push((self.epochs.retire(), b));
        }
        all
    }
    /// Values with at least this many reads stay unpacked: the busiest ones, as long as they are few. With the classes
    /// that have a dictionary.
    fn weigh(&self, b: u32) -> (u8, Vec<u16>) {
        let (mut at, end) = (2, self.arena.meta(b).used.load(Acquire) as usize);
        let mut n = [0usize; 4];
        let mut seen = vec![0u64; CLASSES / 64];
        while at < end {
            // SAFETY: the block is claimed.
            let r = unsafe { Rec::read(self.arena.at(b as usize * BLOCK + at)) };
            n[r.reads() as usize] += r.size();
            let c = old_class(&r) as usize;
            seen[c / 64] |= 1 << (c % 64);
            at += r.size();
        }
        let hot = if (n[2] + n[3]) * 10 < end {
            2
        } else if n[3] * 10 < end {
            3
        } else {
            4
        };
        let is_seen = |c: &u16| seen[*c as usize / 64] >> (c % 64) & 1 != 0;
        (hot, (0..CLASSES as u16).filter(is_seen).filter(|&c| self.tidy.dict_for(c) != 0).collect())
    }
    #[allow(clippy::too_many_arguments)]
    fn renew(
        &self,
        l: &mut Local,
        db: &Db,
        s: &Spot,
        key: &[u8],
        now: u64,
        hot: u8,
        tmp: &mut Vec<u8>,
        out: &mut Vec<u8>,
    ) {
        let seg = db.seg_of(s.h);
        db.lock(self, seg, false);
        if let Some(hit) = db.segments()[seg].find_loc(&self.arena, s.h, s.loc) {
            let r = hit.rec;
            if r.expired(now) && !self.tidy.passive.load(Relaxed) {
                db.drop_hit(self, l, s.h, &hit);
                self.tidy.expired.fetch_add(1, Relaxed);
                self.tell(db, Gone::Expired(key));
            } else {
                let mut due = u64::MAX;
                if r.kind() == Kind::Hash {
                    // Hashes with fields that expire are not packed, so that this stays quick.
                    due = match () {
                        _ if r.has(PACKED) => u64::MAX,
                        // SAFETY: only borrowed, under the lock.
                        _ if r.has(HEAP) => ManuallyDrop::new(unsafe { Value::large(r.kind(), r.heap()) }).min_exp(),
                        _ => View::small(Kind::Hash, r.val()).min_exp(),
                    };
                }
                // Evictions count the reads down themselves.
                let less = if self.evict.on.load(Relaxed) { 0 } else { SEEN_ONE };
                let mut flag = r.flags & !(SEEN | EXP) | (r.flags & SEEN).saturating_sub(less);
                let mut val = r.val();
                if due == u64::MAX && (r.reads() < hot || r.has(PACKED)) {
                    let d = self.tidy.dict_for(class_of(key, r.kind()));
                    if better(&r, val, d, tmp, out) {
                        flag |= PACKED;
                        val = out;
                    }
                }
                let loc = self.rewrite(l, db, &r, key, flag, val, due);
                hit.set(loc, r.has(HEAP));
                self.unlink(l, db, &r);
            }
        }
        db.unlock(seg, false);
    }

    // ---- learning

    /// Looks at a block that was filled: what do its keys and values have in common, and would it get smaller?
    fn look(&self, l: &mut Local, b: u32, now: u64) {
        if !self.claim(b) {
            return;
        }
        let m = self.arena.meta(b);
        let version = self.tidy.version.load(Acquire);
        // Samples, and what it takes to learn from them. Dropped after all of that.
        let _brief = pack::Brief::new();
        let mut x = Seen::default();
        x.every = self.tidy.learn.lock().unwrap().classes.iter().map(|(c, x)| (*c, x.every())).collect();
        let (mut n, mut at, mut judged) = (0u32, 0, vec![]);
        let counting = prefixes() < 255;
        let ok = m.closed.load(Acquire) == 2
            && m.seq.load(Acquire) != 0
            && self.walk(
                l,
                b,
                |_| true,
                |l, db, s, key| {
                    let r = self.rec(s.loc);
                    n += 1;
                    if counting && n.is_multiple_of(8) {
                        let (c, many) = cuts(key);
                        c[..many].iter().for_each(|&c| *x.cuts.entry(key[..c as usize].into()).or_default() += 1);
                        x.keys += 1;
                    }
                    let class = class_of(key, r.kind());
                    if r.has(HEAP) {
                        return x.objects.push((db.id, s.h));
                    }
                    let raw = !r.has(PACKED) && r.vlen >= SHORT;
                    let sample = raw && {
                        *x.volume.entry(class).or_default() += r.vlen as u64;
                        let every = x.every.get(&class).copied().unwrap_or(4);
                        every != 0 && l.rng.below(every) == 0
                    };
                    if sample {
                        let mut v = vec![];
                        copy(&r, &mut v);
                        x.samples.push((class, v));
                    }
                    if s.loc >= at {
                        at = s.loc + BLOCK as u64 / 128;
                        judged.push((class, s.loc, KeyCode::new(key)));
                    }
                },
            );
        if !ok {
            return self.unclaim(b);
        }
        // Class by class, so that each dictionary is made ready only once.
        judged.sort_unstable_by_key(|x| x.0);
        let (mut buf, mut tmp, mut out) = (vec![], vec![], vec![]);
        self.epochs.enter(l.id);
        for (class, loc, code) in judged {
            let (r, d) = (self.rec(loc), self.tidy.dict_for(class));
            copy(&r, &mut buf);
            let new = if r.has(PACKED) { pack::dict_of(&buf) != d } else { r.vlen >= SHORT };
            let better = new && better(&r, &buf, d, &mut tmp, &mut out);
            x.was += r.size();
            x.could += room(&code, r.exp != 0, if better { out.len() } else { r.vlen });
        }
        self.epochs.leave(l.id);
        l.asked.append(&mut x.objects);
        if self.learn_prefixes(&mut x) {
            // The classes are others now: look again.
            return self.unclaim(b);
        }
        self.learn_classes(&mut x);
        // Worth it when the block gets a tenth smaller, together with its dead records.
        let (used, live) = (m.used.load(Relaxed) as usize, m.live.load(Relaxed) as usize);
        let after = live as f64 * x.could as f64 / x.was.max(1) as f64;
        if after < used as f64 * 0.9 && !self.snaps.active() && self.empty(l, b, now) {
            return;
        }
        m.looked.store(version, Relaxed);
        self.unclaim(b);
    }
    /// Finds the prefixes that at least one in a hundred keys has. True when there is a new one.
    fn learn_prefixes(&self, x: &mut Seen) -> bool {
        let mut learn = self.tidy.learn.lock().unwrap();
        learn.keys += x.keys;
        x.cuts.drain().for_each(|(k, n)| *learn.cuts.entry(k).or_default() += n);
        if learn.keys < 200 {
            return false;
        }
        let least = learn.keys / 100;
        let mut some: Vec<(Box<[u8]>, u32)> = learn.cuts.drain().filter(|x| x.1 > least && x.0.len() >= 3).collect();
        learn.keys = 0;
        drop(learn);
        // Keys behind a longer common prefix do not count for the shorter one.
        some.sort_unstable();
        let mut new = false;
        for i in 0..some.len() {
            let (p, n) = &some[i];
            let mut own = *n;
            let mut j = i + 1;
            while j < some.len() && some[j].0.starts_with(p) {
                let q = &some[j];
                let direct = !some[i + 1..j].iter().any(|o| q.0.starts_with(&o.0));
                own = own.saturating_sub(if direct { q.1 } else { 0 });
                j += 1;
            }
            new |= own > least && add_prefix(p);
        }
        if new {
            self.tidy.version.fetch_add(1, AcqRel);
        }
        new
    }
    fn learn_classes(&self, x: &mut Seen) {
        if x.volume.is_empty() {
            return;
        }
        let mut ready = vec![];
        {
            let mut learn = self.tidy.learn.lock().unwrap();
            for (class, v) in x.samples.drain(..) {
                let c = learn.classes.entry(class).or_default();
                if c.chosen && c.samples.len() + v.len() <= c.want() {
                    if c.samples.capacity() == 0 {
                        c.samples.reserve_exact(c.want());
                    }
                    c.sizes.push(v.len());
                    c.samples.extend_from_slice(&v);
                }
            }
            for (&class, &v) in &x.volume {
                let c = learn.classes.entry(class).or_default();
                c.fresh += v;
                if c.is_ready() {
                    ready.push((class, std::mem::take(&mut c.samples), std::mem::take(&mut c.sizes), c.goal));
                    c.goal *= 8;
                    c.fresh = 0;
                }
            }
            learn.choose((self.tidy.used.load(Relaxed) as usize / 64).clamp(1 << 20, 32 << 20));
        }
        for (class, all, sizes, volume) in ready {
            self.teach(class, &all, &sizes, volume);
        }
    }
    /// Makes dictionaries for a class, and uses the best if it beats the one in use on samples that it has not seen.
    fn teach(&self, class: u16, all: &[u8], sizes: &[usize], volume: u64) {
        let known = sizes.len() - sizes.len() / 10;
        let split = sizes[..known].iter().sum();
        let size = (volume as usize / 100).min(split / 8).clamp(4 << 10, 112 << 10);
        let mut out = vec![];
        let mut total = |id: usize| {
            let (mut at, mut sum) = (split, 0);
            for n in &sizes[known..] {
                out.clear();
                sum += if pack::pack(id, &all[at..at + n], &mut out) { out.len() } else { *n };
                at += n;
            }
            sum
        };
        let mut best = (total(self.tidy.dict(class)) * 97 / 100, None);
        for k in [300, 1000, 100, 2000].into_iter().take(if all.len() > 1 << 20 { 4 } else { 2 }) {
            let Some(id) = pack::train(&all[..split], &sizes[..known], size, k).and_then(pack::add_dict) else {
                continue;
            };
            let n = total(id);
            let worse = if n < best.0 { std::mem::replace(&mut best, (n, Some(id))).1 } else { Some(id) };
            worse.into_iter().for_each(pack::drop_dict);
        }
        if let Some(id) = best.1 {
            self.tidy.dicts[class as usize].store(id as u32, Release);
            self.tidy.version.fetch_add(1, AcqRel);
        }
    }

    // ---- large values

    /// Packs the pieces of a large value that did not change since the last visit.
    fn next_object(&self, l: &mut Local, now: u64) -> bool {
        let (id, h, from) = {
            let mut q = self.tidy.objects.lock().unwrap();
            if self.tidy.plain.load(Relaxed) {
                q.clear();
            }
            match q.front() {
                Some(x) if x.0 <= now => q.pop_front().map(|x| (x.1, x.2, x.3)).unwrap(),
                _ => return false,
            }
        };
        let _brief = pack::Brief::new();
        let mut v = Visit { dict: 0, from, left: 48 << 10, next: None, again: false, x: Seen::default() };
        self.epochs.enter(l.id);
        if let Some(db) = self.owner(id) {
            if self.snaps.active() {
                v.again = true;
            } else {
                let (seg, mut key) = (db.seg_of(h), vec![]);
                db.lock(self, seg, false);
                // A snapshot may have started while this thread waited.
                v.again = self.snaps.active();
                db.segments()[seg].heaped(h, |loc| {
                    if v.again {
                        return;
                    }
                    let r = self.rec(loc);
                    key.clear();
                    r.put_key(&mut key);
                    let class = class_of(&key, r.kind());
                    v.dict = self.tidy.dict(class);
                    let every = self.tidy.learn.lock().unwrap().classes.get(&class).map(|c| c.every());
                    v.x.every.extend(every.map(|n| (class, n)));
                    // SAFETY: only borrowed. The record keeps its hold, and gets the pointer back if it changed.
                    let mut x = ManuallyDrop::new(unsafe { Value::large(r.kind(), r.heap()) });
                    v.value(&mut x, class);
                    if let Value::Str(Text::Big(c)) = &*x {
                        let p = ManuallyDrop::new(unsafe { std::ptr::read(c) });
                        let p = ManuallyDrop::into_inner(p).into_raw();
                        // SAFETY: the value of the record has 8 bytes, and we hold the lock.
                        unsafe { racy_copy(p.to_le_bytes().as_ptr(), r.val_ptr() as *mut u8, 8) }
                    }
                });
                db.unlock(seg, false);
            }
        }
        self.epochs.leave(l.id);
        if v.next.is_some() || v.again {
            let mut q = self.tidy.objects.lock().unwrap();
            match v.next {
                Some(n) => q.push_front((now, id, h, n)),
                None => q.push_back((now + COOLING_LARGE, id, h, 0)),
            }
        }
        self.learn_classes(&mut v.x);
        true
    }
}
/// Copies the value of a record that a command may write right now. A mix of both does no harm to the caller.
fn copy(r: &Rec, o: &mut Vec<u8>) {
    o.clear();
    o.reserve(r.vlen);
    // SAFETY: the room is there.
    unsafe {
        racy_copy(r.val_ptr(), o.as_mut_ptr(), r.vlen);
        o.set_len(r.vlen);
    }
}
/// Packs `val`, or packs it again with a newer dictionary, into `out`. False when it is not worth it.
fn better(r: &Rec, val: &[u8], dict: usize, tmp: &mut Vec<u8>, out: &mut Vec<u8>) -> bool {
    out.clear();
    if r.has(HEAP) || dict == 0 || (r.vlen < SHORT && !r.has(PACKED)) {
        return false;
    }
    if !r.has(PACKED) {
        return pack::pack(dict, val, out);
    }
    if pack::dict_of(val) == dict {
        return false;
    }
    tmp.clear();
    pack::unpack(val, tmp);
    pack::pack(dict, tmp, out) && out.len() < val.len()
}

struct Visit {
    dict: usize,
    from: usize,
    /// Bytes to pack in this visit: the lock is held.
    left: isize,
    next: Option<usize>,
    again: bool,
    x: Seen,
}
impl Visit {
    fn value(&mut self, v: &mut Value, class: u16) {
        let done = match v {
            Value::Str(Text::Big(c)) => {
                if c.full_len() <= 1 << 20
                    && !c.is_shared()
                    && let Some(new) = self.piece(c, class)
                {
                    *c = new;
                }
                true
            }
            Value::List(List::Large(a)) => Arc::get_mut(a).map(|s| self.seq(s, class)).is_some(),
            Value::Set(Map::Large(a)) => Arc::get_mut(a).map(|s| self.dict(s, class)).is_some(),
            Value::Hash(Map::Large(a)) => Arc::get_mut(a).map(|s| self.dict(s, class)).is_some(),
            Value::ZSet(ZSet::Large(a)) => Arc::get_mut(a).map(|s| self.seq(&mut s.seq, class)).is_some(),
            Value::Stream(a) => Arc::get_mut(a).map(|s| self.seq(&mut s.seq, class)).is_some(),
            _ => true,
        };
        self.again |= !done;
        if !self.again && self.next.is_none() {
            v.ask(false);
        }
    }
    /// The first visit marks a piece, the second packs it if nobody changed it meanwhile.
    fn piece(&mut self, c: &Chunk, class: u16) -> Option<Chunk> {
        if c.has(PACKED_PIECE | DENSE) || c.len() < 64 {
            return None;
        }
        if !c.has(COOL) {
            c.mark(COOL, true);
            self.again = true;
            let v = self.x.volume.entry(class).or_default();
            *v += c.len() as u64;
            if self.x.samples.len() < 64 && self.x.every.get(&class) != Some(&0) {
                self.x.samples.push((class, c.raw()[..c.len().min(16 << 10)].to_vec()));
            }
            return None;
        }
        self.left -= c.len() as isize;
        let p = c.packed(self.dict);
        if p.is_none() && (self.dict != 0 || c.len() > 2048) {
            c.mark(DENSE, true);
        }
        p
    }
    fn seq<R: Row>(&mut self, s: &mut Seq<R>, class: u16) {
        let (mut i, mut at) = (self.from, s.nth_piece(self.from));
        while let Some(a) = at {
            if self.left < 0 || i >= self.from + 512 {
                self.next = Some(i);
                return;
            }
            let c = s.slot(a).c.clone();
            // The clone only keeps the piece in place while it is replaced.
            if let Some(new) = self.piece(&c, class) {
                s.swap_piece(a, &c, new);
            }
            at = s.next(a);
            i += 1;
        }
    }
    fn dict<S: Shape>(&mut self, d: &mut Dict<S>, class: u16) {
        for i in self.from..d.pieces() {
            if self.left < 0 || i >= self.from + 512 {
                self.next = Some(i);
                return;
            }
            let Some(c) = d.piece(i).cloned() else { continue };
            if let Some(new) = self.piece(&c, class) {
                d.swap_piece(i, &c, new);
            }
        }
    }
}
