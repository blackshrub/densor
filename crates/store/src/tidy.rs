//! Work behind the commands: removing what expired, giving back the room of dead records, and packing values with
//! dictionaries that were learned from the data itself. A thread calls `Store::tidy` in a loop, each call is one job.
use crate::arena::BLOCK;
use crate::chunk::{COOL, Chunk, DENSE, PACKED as PACKED_PIECE};
use crate::db::{Db, Dead, Key, Local, Store};
use crate::dict::{Dict, Shape};
use crate::index::prefetch;
use crate::learn::{LARGEST, Samples};
use crate::list::List;
use crate::map::{Hash, Map};
use crate::pack;
use crate::record::{
    EXP, HEAP, Head, KeyCode, Kind, PACKED, Rec, SEEN, SEEN_ONE, STARTED, add_prefix, cuts, prefixes, racy_copy,
};
use crate::seq::{Row, Seq};
use crate::value::{Text, Value, View};
use crate::zset::{Sorted, ZSet};
use std::cell::Cell;
use std::collections::{HashMap, VecDeque};
use std::mem::ManuallyDrop;
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicU64, Ordering::*};
use std::sync::{Arc, Condvar, Mutex, OnceLock};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

/// A block that holds only few keys to expire waits at most this many milliseconds.
pub(crate) const LATE: u64 = 60_000;
const BATCH: usize = 64;
/// The longest that a step of the background work takes, before others get their turn.
const STEP: Duration = Duration::from_micros(100);
/// Values shorter than this stay as they are.
const SHORT: usize = 32;
/// Milliseconds between two looks at all blocks, and before a new block or a changed large value is packed.
const PLAN: u64 = 50;
const COOLING: u64 = 300;
const COOLING_LARGE: u64 = 1000;
/// What was written within this time is not packed when it moves: it may soon be written again.
const FRESH: u64 = 2000;
const CLASSES: usize = 256 * 8;
/// The first dictionary of a class is made from this many bytes, later ones each time from 8 times as many.
const FIRST: u64 = 2 << 20;
/// So many bytes of a large value are packed at a time, which takes some 50 microseconds: whoever wants to change a key
/// near it has to wait for that long.
const VISIT: isize = 6 << 10;
/// An open block with this many bytes is taken from its thread when most of them are dead, or when they could be packed
/// and nothing was added for so many milliseconds.
const STALE: u64 = 64 << 10;
const QUIET: u64 = 5000;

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
    Expire(u32),
    Clean(u32),
    Look(u32),
}
/// Blocks with work, each list with the most urgent one at its end.
#[derive(Default)]
struct Jobs {
    /// Nothing in them counts any more: they only have to be given back.
    empty: Vec<u32>,
    due: Vec<u32>,
    clean: Vec<u32>,
    /// What is in them was not packed yet.
    new: Vec<u32>,
    /// They may get smaller with what was learned since the last look.
    again: Vec<u32>,
}
impl Jobs {
    fn next(&mut self, what: Help) -> Option<Job> {
        let pop = |on: bool, v: &mut Vec<u32>| if on { v.pop() } else { None };
        let empty = pop(what.clean, &mut self.empty).map(Job::Clean);
        let due = empty.or_else(|| pop(what.clean, &mut self.due).map(Job::Expire));
        let clean = due.or_else(|| pop(what.clean, &mut self.clean).map(Job::Clean));
        clean.or_else(|| pop(what.pack, &mut self.new).or_else(|| pop(what.again, &mut self.again)).map(Job::Look))
    }
}
/// What a thread that serves clients can do for the background thread.
#[derive(Clone, Copy)]
pub struct Help {
    /// The hook hears of keys that are over, so this is only for a thread without a request.
    clean: bool,
    pack: bool,
    again: bool,
    /// Without waiting whether something changes again soon.
    now: bool,
}
impl Help {
    /// Remove what is over and clear dead records away.
    pub const CLEAN: Help = Help { clean: true, pack: false, again: false, now: false };
    /// Pack what was not packed yet.
    pub const PACK: Help = Help { clean: false, pack: true, again: false, now: false };
    /// Whatever may give some room.
    pub const PACK_ALL: Help = Help { clean: false, pack: true, again: true, now: true };
    pub const ALL: Help = Help { clean: true, pack: true, again: true, now: false };
}
/// A dictionary that is being made, for the values of this class. The thread that does it gives all memory back to
/// the one that took it.
struct Lesson {
    class: u16,
    /// Nothing can be packed before, and how many lessons there were before this one.
    first: bool,
    no: u32,
    /// The end: whether values that are packed already get much smaller with it.
    thread: JoinHandle<(Samples, bool)>,
    _work: pack::Work,
}
pub struct State {
    jobs: Mutex<Jobs>,
    lessons: Mutex<Vec<Lesson>>,
    /// How much of their time threads that serve clients should clean, in thousandths.
    pub press: AtomicU32,
    /// Microseconds that the background thread sleeps between two steps, so that others get its core.
    pub pause: AtomicU32,
    /// Until this moment it gives its core to nobody, in microseconds since `start`.
    keeps: AtomicU64,
    start: Instant,
    planned: AtomicU64,
    /// Held by the thread that makes a plan.
    planning: Mutex<()>,
    /// So many blocks have expired records that the exact moment does not matter.
    many_due: AtomicBool,
    learn: Mutex<Learn>,
    /// Goes up with every new prefix or dictionary: older blocks may profit from it.
    version: AtomicU32,
    /// There is a dictionary.
    taught: AtomicBool,
    /// So many lessons have begun.
    begun: AtomicU32,
    /// The newest dictionary of each class, and the one that all values were last packed with.
    dicts: Box<[AtomicU32]>,
    bases: Box<[AtomicU32]>,
    /// Large values that changed: the time to look at them, database, hash of the key, and how far the last look got.
    objects: Mutex<VecDeque<(u64, u32, u64, usize)>>,
    /// The first of these times.
    due: AtomicU64,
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
    /// Blocks that wait to be packed, and those of them that were not packed yet.
    pub waiting: AtomicU32,
    new: AtomicU32,
    /// How many of a thousand blocks that were not packed yet got smaller, the last ones above all.
    gain: AtomicU32,
    /// So many jobs were taken and are not done yet, and when somebody last went on with one.
    tasks: AtomicU32,
    worked: AtomicU64,
    /// Goes up whenever a plan may find something that it did not find before, and what it was when the last one began.
    /// `seen` is set when the jobs of that plan can be taken.
    news: AtomicU64,
    seen: AtomicU64,
    /// When open blocks were last asked for, to pack what is in them, and whether some of them are not ready yet.
    asked: AtomicU64,
    asking: AtomicBool,
    /// Bytes in blocks that nobody has looked at yet to find out whether they get smaller.
    fresh: AtomicU64,
    /// Until this moment room is short: blocks are packed as soon as they are full.
    hurry: AtomicU64,
    pub expired: AtomicU64,
    pub expired_fields: AtomicU64,
}
impl Default for State {
    fn default() -> Self {
        State {
            jobs: Default::default(),
            lessons: Default::default(),
            press: AtomicU32::new(0),
            pause: AtomicU32::new(0),
            keeps: AtomicU64::new(0),
            start: Instant::now(),
            planned: AtomicU64::new(0),
            planning: Mutex::new(()),
            many_due: AtomicBool::new(false),
            learn: Default::default(),
            version: AtomicU32::new(1),
            taught: AtomicBool::new(false),
            begun: AtomicU32::new(0),
            dicts: (0..CLASSES).map(|_| AtomicU32::new(0)).collect(),
            bases: (0..CLASSES).map(|_| AtomicU32::new(0)).collect(),
            objects: Mutex::new(VecDeque::new()),
            due: AtomicU64::new(u64::MAX),
            bell: Mutex::new(false),
            ring: Condvar::new(),
            passive: AtomicBool::new(false),
            plain: AtomicBool::new(false),
            hook: OnceLock::new(),
            used: AtomicU64::new(0),
            dead: AtomicU64::new(0),
            waiting: AtomicU32::new(0),
            new: AtomicU32::new(0),
            gain: AtomicU32::new(1000),
            tasks: AtomicU32::new(0),
            worked: AtomicU64::new(0),
            news: AtomicU64::new(0),
            seen: AtomicU64::new(0),
            asked: AtomicU64::new(0),
            asking: AtomicBool::new(false),
            fresh: AtomicU64::new(0),
            hurry: AtomicU64::new(0),
            expired: AtomicU64::new(0),
            expired_fields: AtomicU64::new(0),
        }
    }
}
impl State {
    /// There is something new for the next plan. To be called after that has happened.
    pub(crate) fn note(&self) {
        self.news.fetch_add(1, AcqRel);
    }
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
        self.due.store(q.front().map_or(u64::MAX, |x| x.0), Relaxed);
    }
    /// There is no room left right now.
    pub fn hurry(&self, now: u64) {
        let begins = !self.hurries(now);
        self.hurry.store(now + 100, Relaxed);
        if begins {
            self.note();
        }
    }
    pub fn hurries(&self, now: u64) -> bool {
        let until = self.hurry.load(Relaxed);
        // Others may have read the clock a little later. Much later means that it was set back.
        now < until && until < now + 1000
    }
    /// It is time to look at a large value.
    fn is_due(&self, now: u64) -> bool {
        self.due.load(Relaxed) <= now + if self.hurries(now) { COOLING_LARGE * 9 / 10 } else { 0 }
    }
    /// Between two steps of the background thread, where it holds no lock.
    fn breathe(&self) {
        let now = || self.start.elapsed().as_micros() as u64;
        match self.pause.load(Relaxed) {
            0 => {
                // Somebody who serves clients may wait for this processor. Who needs all of it gets nearly all of it.
                let since = now();
                if since >= self.keeps.load(Relaxed) {
                    std::thread::yield_now();
                    let until = now();
                    self.keeps.store(until + ((until - since) / 2).min(200), Relaxed);
                }
            }
            n => std::thread::sleep(Duration::from_micros(n as u64)),
        }
    }
    pub(crate) fn version(&self) -> u32 {
        self.version.load(Acquire)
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

thread_local! {
    /// Tells whether somebody waits for this thread, which began with something so many microseconds ago.
    static OTHERS: Cell<Option<fn(u64) -> bool>> = const { Cell::new(None) };
}
/// Sets what a thread that serves clients asks in the middle of a step of `help`. When somebody waits, the step ends.
pub fn others_wait(f: fn(u64) -> bool) {
    OTHERS.set(Some(f))
}
/// Whether a step that began then has to end.
fn is_over(since: Instant) -> bool {
    let took = since.elapsed();
    took > STEP || OTHERS.get().is_some_and(|f| f(took.as_micros() as u64))
}
/// A record found by a walk through a block.
struct Spot {
    loc: u64,
    h: u64,
    key: (usize, usize),
}
/// Goes through the records of a block in short steps. The block has to be claimed.
struct Walk {
    b: u32,
    at: usize,
    end: usize,
    keys: Vec<u8>,
    spots: Vec<Spot>,
    /// So many of them are done.
    done: usize,
    /// The database is no more.
    gone: bool,
}
impl Walk {
    fn new(s: &Store, b: u32) -> Walk {
        let end = s.arena.meta(b).used.load(Acquire) as usize;
        Walk { b, at: 2, end, keys: vec![], spots: Vec::with_capacity(BATCH), done: 0, gone: false }
    }
    /// Calls `f` for some records that `want` picks. False at the end.
    fn step(
        &mut self,
        s: &Store,
        l: &mut Local,
        mut want: impl FnMut(&Rec) -> bool,
        mut f: impl FnMut(&mut Local, &Db, &Spot, &[u8]),
    ) -> bool {
        let since = Instant::now();
        let _turn = s.epochs.turn(l.id);
        let Some(db) = s.owner(s.arena.meta(self.b).store.load(Acquire)) else {
            self.gone = true;
            return false;
        };
        let start = self.b as usize * BLOCK;
        if self.done == self.spots.len() {
            self.keys.clear();
            self.spots.clear();
            self.done = 0;
            let mut n = 0;
            let mut far = false;
            while self.at < self.end && self.spots.len() < BATCH {
                n += 1;
                if n % 256 == 0 && is_over(since) {
                    break;
                }
                let p = s.arena.at(start + self.at);
                prefetch(p.wrapping_add(320));
                // SAFETY: records below `used` are complete, and the block is not released while it is claimed.
                let r = unsafe { Rec::read(p) };
                if want(&r) {
                    let from = self.keys.len();
                    r.put_key(&mut self.keys);
                    let h = s.key(&self.keys[from..]).h;
                    far |= db.seg(h).prefetch(h);
                    self.spots.push(Spot { loc: ((start + self.at) / 2) as u64, h, key: (from, self.keys.len()) });
                }
                self.at += r.size();
            }
            if far {
                self.spots.iter().for_each(|x| db.seg(x.h).prefetch_leaf(x.h));
                self.spots.iter().for_each(|x| db.seg(x.h).prefetch_place(x.h));
            }
        }
        while let Some(x) = self.spots.get(self.done) {
            f(l, db, x, &self.keys[x.key.0..x.key.1]);
            self.done += 1;
            if self.done.is_multiple_of(4) && is_over(since) {
                break;
            }
        }
        self.done < self.spots.len() || self.at < self.end
    }
}
/// Work on a block that has begun. It goes on in short steps, so that whoever does it can do other things in between.
/// The block is claimed until the end.
pub(crate) enum Task {
    Look(Box<Looking>),
    Empty(Box<Emptying>),
    Expire(Box<Expiring>),
}
impl Task {
    /// Begins a job: claims the block to remove what is over, to clear dead records away, or to look whether it gets
    /// smaller. None when there is nothing to do any more. `expire`: what is over goes on the way.
    fn new(s: &Store, job: Job, now: u64, expire: bool) -> Option<Task> {
        let (Job::Expire(b) | Job::Clean(b) | Job::Look(b)) = job;
        let m = s.arena.meta(b);
        let mine = s.claim(b);
        // Records that are still being added are in nobody's way when others go.
        let full = m.closed.load(Acquire) == 2 && m.seq.load(Acquire) != 0;
        if !mine || !full && !matches!(job, Job::Expire(_)) {
            if mine {
                s.unclaim(b);
            }
            s.tidy.tasks.fetch_sub(1, Release);
            return None;
        }
        Some(match job {
            Job::Expire(_) => Task::Expire(Box::new(Expiring::new(s, b, now))),
            Job::Clean(_) => Task::Empty(Box::new(Emptying::new(s, b, now.saturating_sub(FRESH), expire))),
            Job::Look(_) => Task::Look(Box::new(Looking::new(s, b, expire))),
        })
    }
    /// False when it is done.
    fn step(&mut self, s: &Store, l: &mut Local, now: u64) -> bool {
        s.tidy.worked.store(now, Relaxed);
        let more = match self {
            Task::Expire(x) => x.step(s, l),
            Task::Empty(x) => x.step(s, l, now),
            Task::Look(x) => match x.step(s, l) {
                Next::Go => true,
                Next::End => false,
                Next::Empty => {
                    // All of it is packed, however fresh it is.
                    let next = Emptying::new(s, x.walk.b, u64::MAX, x.expire);
                    *self = Task::Empty(Box::new(next));
                    true
                }
            },
        };
        if !more {
            s.tidy.tasks.fetch_sub(1, Release);
        }
        more
    }
}
/// Removes what is over in a block, and finds out when there is more of that.
pub(crate) struct Expiring {
    walk: Walk,
    /// Threads may still add records that the walk does not see.
    grows: bool,
    now: u64,
    /// The first moment when something else is over, and that of some records from everywhere in the block.
    next: u64,
    some: Vec<u64>,
    n: usize,
}
impl Expiring {
    fn new(s: &Store, b: u32, now: u64) -> Expiring {
        let m = s.arena.meta(b);
        // Commands that shorten an expiry from now on lower it again. If one did just now, this sees that the block is in
        // use again, or still open.
        m.min_exp.swap(u64::MAX, SeqCst);
        let grows = m.closed.load(SeqCst) != 2;
        Expiring { walk: Walk::new(s, b), grows, now, next: u64::MAX, some: vec![], n: 0 }
    }
    fn step(&mut self, s: &Store, l: &mut Local) -> bool {
        let (now, b) = (self.now, self.walk.b);
        let m = s.arena.meta(b);
        if s.tidy.passive.load(Relaxed) {
            // From now on the primary tells what is over. If that ends, this comes first.
            self.next = now;
        } else if m.seq.load(Acquire) != 0 {
            let every = 1 + m.used.load(Relaxed) as usize / 100 / 256;
            let Expiring { walk, next, some, n, .. } = self;
            let next = Cell::from_mut(next);
            let want = |r: &Rec| {
                if r.exp > now {
                    next.set(next.get().min(r.exp));
                }
                if r.has(EXP) {
                    *n += 1;
                    if n.is_multiple_of(every) && r.exp > now {
                        some.push(r.exp);
                    }
                }
                r.expired(now) || (r.kind() == Kind::Hash && !r.has(PACKED))
            };
            if walk.step(s, l, want, |l, db, x, key| next.set(next.get().min(s.expire_one(l, db, x, key, now)))) {
                return true;
            }
            if !self.walk.gone && s.tidy.many_due.load(Relaxed) {
                // With very many blocks that hold a mix of expiries, each waits until about a twentieth is due.
                self.some.sort_unstable();
                let much = self.some.get(self.some.len() / 20).copied().unwrap_or(self.next);
                self.next = self.next.max(much.min(now + LATE));
            }
        }
        if self.grows {
            self.next = self.next.min(now + LATE);
        }
        m.min_exp.fetch_min(self.next, SeqCst);
        s.unclaim(b);
        false
    }
}
/// Moves the live records of a block elsewhere, in the best form known, and then frees the block.
pub(crate) struct Emptying {
    walk: Walk,
    /// Records with so many reads are not packed. 0: none is.
    hot: u8,
    /// Class by class, when there are very many, so that each dictionary is made ready only once. Then all others.
    classes: Vec<u16>,
    pass: usize,
    expire: bool,
    tmp: Vec<u8>,
    out: Vec<u8>,
}
impl Emptying {
    /// What changed after `before` is not packed.
    fn new(s: &Store, b: u32, before: u64, expire: bool) -> Emptying {
        let m = s.arena.meta(b);
        let mut walk = Walk::new(s, b);
        let (mut hot, mut classes) = (0, vec![]);
        if m.live.load(Acquire) == 0 {
            walk.at = walk.end;
        } else if m.age.load(Relaxed) <= before {
            (hot, classes) = s.weigh(b);
        }
        if classes.len() <= pack::READY {
            classes.clear();
        }
        Emptying { walk, hot, classes, pass: 0, expire, tmp: vec![], out: vec![] }
    }
    fn step(&mut self, s: &Store, l: &mut Local, now: u64) -> bool {
        let m = s.arena.meta(self.walk.b);
        l.moving = Some((m.kept.load(Relaxed), m.age.load(Relaxed)));
        let (classes, pass) = (&self.classes, self.pass);
        let want = |r: &Rec| match classes.get(pass) {
            _ if classes.is_empty() => true,
            Some(&c) => old_class(r) == c,
            None => !classes.contains(&old_class(r)),
        };
        let how = &mut Renewal { hot: self.hot, expire: self.expire, tmp: &mut self.tmp, out: &mut self.out };
        let more = self.walk.step(s, l, want, |l, db, x, key| s.renew(l, db, x, key, now, how));
        l.moving = None;
        if more {
            return true;
        }
        if self.walk.gone {
            s.unclaim(self.walk.b);
            return false;
        }
        if self.pass < self.classes.len() {
            self.pass += 1;
            self.walk.at = 2;
            return true;
        }
        debug_assert_eq!(m.live.load(Acquire), 0);
        m.store.store(u32::MAX, Release);
        l.blocks.push((s.epochs.retire(), self.walk.b));
        false
    }
}
/// What comes after a step of `Looking`.
enum Next {
    Go,
    End,
    Empty,
}
/// Finds out what the keys and values of a block that was filled have in common, and whether it would get smaller.
pub(crate) struct Looking {
    walk: Walk,
    expire: bool,
    /// What was known when it began.
    version: u32,
    prefixes: usize,
    x: Seen,
    n: u32,
    /// Some records from everywhere in the block, with their classes, that are packed for a try, and where the next one
    /// may lie.
    tries: Vec<(u16, u64, KeyCode)>,
    from: u64,
    /// So many of them are done.
    done: usize,
    buf: Vec<u8>,
    tmp: Vec<u8>,
    out: Vec<u8>,
    /// Its memory: samples above all.
    work: pack::Work,
}
impl Looking {
    fn new(s: &Store, b: u32, expire: bool) -> Looking {
        let version = s.tidy.version();
        let every = s.tidy.learn.lock().unwrap().classes.iter().map(|(c, x)| (*c, x.every())).collect();
        Looking {
            walk: Walk::new(s, b),
            expire,
            version,
            prefixes: prefixes(),
            x: Seen { every, ..Default::default() },
            n: 0,
            tries: vec![],
            from: 0,
            done: 0,
            buf: vec![],
            tmp: vec![],
            out: vec![],
            work: pack::Work::new(),
        }
    }
    fn step(&mut self, s: &Store, l: &mut Local) -> Next {
        let before = pack::taken();
        let next = self.go(s, l);
        self.work.add(pack::taken() - before);
        next
    }
    fn go(&mut self, s: &Store, l: &mut Local) -> Next {
        if self.done == 0 {
            if self.collect(s, l) {
                return Next::Go;
            }
            // Class by class, so that each dictionary is made ready only once.
            self.tries.sort_unstable_by_key(|x| x.0);
        }
        let (b, x) = (self.walk.b, &mut self.x);
        if self.walk.gone {
            s.unclaim(b);
            return Next::End;
        }
        let (since, turn) = (Instant::now(), s.epochs.turn(l.id));
        while let Some((class, loc, code)) = self.tries.get(self.done) {
            let (r, d) = (s.rec(*loc), s.tidy.dict_for(*class));
            copy(&r, &mut self.buf);
            let new = if r.has(PACKED) { pack::dict_of(&self.buf) != d } else { r.vlen >= SHORT };
            let better = new && better(&r, &self.buf, d, &mut self.tmp, &mut self.out);
            x.was += r.size();
            let (flags, vlen) = if better { (r.flags | PACKED, self.out.len()) } else { (r.flags, r.vlen) };
            x.could += Head::new(flags, code, r.exp != 0, vlen).room();
            self.done += 1;
            if is_over(since) {
                break;
            }
        }
        drop(turn);
        if self.done < self.tries.len() {
            return Next::Go;
        }
        l.asked.append(&mut x.objects);
        if s.learn_prefixes(x) || prefixes() != self.prefixes {
            // The classes are others now: look again.
            s.unclaim(b);
            return Next::End;
        }
        s.learn_classes(x);
        // Worth it when the block gets a tenth smaller, together with its dead records.
        let m = s.arena.meta(b);
        let (used, live) = (m.used.load(Relaxed) as usize, m.live.load(Relaxed) as usize);
        let after = live as f64 * x.could as f64 / x.was.max(1) as f64;
        let smaller = after < used as f64 * 0.9;
        let sum = |f: &dyn Fn(u16) -> bool| x.volume.iter().filter(|x| f(*x.0)).map(|x| x.1).sum::<u64>();
        if m.raw.load(Relaxed) != 0 && (smaller || sum(&|c| s.tidy.dict(c) != 0) * 2 >= sum(&|_| true)) {
            // There are dictionaries for most of it. Without them nobody can know.
            m.raw.store(0, Relaxed);
            let gain = s.tidy.gain.load(Relaxed);
            s.tidy.gain.store(gain - gain / 8 + smaller as u32 * 125, Relaxed);
        }
        if smaller && !s.snaps.active() {
            return Next::Empty;
        }
        m.looked.store(self.version, Relaxed);
        s.unclaim(b);
        Next::End
    }
    /// Goes through the block. False at its end.
    fn collect(&mut self, s: &Store, l: &mut Local) -> bool {
        let counting = prefixes() < 255;
        let Looking { walk, x, n, tries, from, .. } = self;
        walk.step(
            s,
            l,
            |_| true,
            |l, db, spot, key| {
                let r = s.rec(spot.loc);
                *n += 1;
                if counting && n.is_multiple_of(8) {
                    let (c, many) = cuts(key);
                    c[..many].iter().for_each(|&c| *x.cuts.entry(key[..c as usize].into()).or_default() += 1);
                    x.keys += 1;
                }
                let class = class_of(key, r.kind());
                if r.has(HEAP) {
                    return x.objects.push((db.id, spot.h));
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
                if spot.loc >= *from {
                    *from = spot.loc + BLOCK as u64 / 128;
                    tries.push((class, spot.loc, KeyCode::new(key)));
                }
            },
        )
    }
}
/// How records are written again.
struct Renewal<'a> {
    hot: u8,
    expire: bool,
    tmp: &'a mut Vec<u8>,
    out: &'a mut Vec<u8>,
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
        did |= self.end_lessons();
        if let Some(t) = l.task.take() {
            // It was begun in `help`.
            self.finish(l, t, now);
            did = true;
        }
        self.plan(l.id, now, PLAN);
        let job = self.next_job(now, Help::ALL);
        did |= job.is_some();
        if let Some(t) = job.and_then(|job| Task::new(self, job, now, true)) {
            self.finish(l, t, now);
        }
        self.tidy.breathe();
        for _ in 0..8 {
            if !self.next_object(l, now, VISIT, false) {
                break;
            }
            did = true;
            self.tidy.breathe();
        }
        if !did && !self.tidy.lessons.lock().unwrap().is_empty() {
            // There will be work soon.
            std::thread::sleep(Duration::from_millis(1));
            did = true;
        }
        did
    }
    fn finish(&self, l: &mut Local, mut t: Task, now: u64) {
        while t.step(self, l, now) {
            self.tidy.breathe();
        }
    }
    /// Whether the thread has begun with a block, see `help`.
    pub fn is_helping(&self, l: &Local) -> bool {
        l.task.is_some()
    }
    /// Does some of the background work for a short time, for a thread that serves clients and holds no lock. False when
    /// there is nothing to do right now.
    pub fn help(&self, l: &mut Local, now: u64, what: Help) -> bool {
        l.now = now;
        // The background thread plans much earlier, unless it gets no core.
        self.plan(l.id, now, 2 * PLAN);
        crate::steps::mark();
        let mut t = match l.task.take() {
            Some(t) => t,
            None => {
                let mut job = self.next_job(now, what);
                if job.is_none() && what.pack && !what.clean {
                    // There may be new blocks since the last plan, which takes longer the more blocks there are.
                    self.plan(l.id, now, 1 + self.arena.top() as u64 / 1000);
                    job = self.next_job(now, what);
                }
                let Some(job) = job else { return what.pack && self.next_object(l, now, VISIT, what.now) };
                let Some(t) = Task::new(self, job, now, what.clean) else { return true };
                t
            }
        };
        if t.step(self, l, now) {
            l.task = Some(t);
        }
        true
    }
    fn next_job(&self, now: u64, what: Help) -> Option<Job> {
        let t = &self.tidy;
        let mut jobs = t.jobs.lock().unwrap();
        let job = jobs.next(what);
        if job.is_some() {
            // Whoever sees that nothing is left sees that somebody is at it.
            t.tasks.fetch_add(1, Relaxed);
            t.worked.store(now, Relaxed);
            t.new.store(jobs.new.len() as u32, Release);
        }
        job
    }
    /// Whether most of what came lately got smaller.
    pub fn packing_pays(&self) -> bool {
        self.tidy.gain.load(Relaxed) >= 500
    }
    /// Whether a good part of the data may still get smaller.
    pub fn packs_much(&self) -> bool {
        let n = self.tidy.fresh.load(Relaxed);
        n >= 2 * BLOCK as u64 && n * 16 >= self.tidy.used.load(Relaxed)
    }
    /// Whether `help` may find something to pack.
    pub fn may_pack(&self, l: &Local, now: u64) -> bool {
        let t = &self.tidy;
        l.task.is_some() || t.is_due(now) || self.packs_soon(now, false)
    }
    /// Whether there will be something to pack in a moment, or room that others make, although `help` finds nothing right
    /// now. `all`: also when it is only what others are at.
    pub fn packs_soon(&self, now: u64, all: bool) -> bool {
        let t = &self.tidy;
        let lately = |x: &AtomicU64| now < x.load(Relaxed) + if all { 100 } else { 20 };
        // This comes before the news that the end of a lesson brings.
        let first = !t.taught.load(Acquire) || all;
        first && t.lessons.lock().unwrap().iter().any(|x| x.first && (all || x.no < 4))
            || t.seen.load(Acquire) != t.news.load(Acquire)
            || t.new.load(Acquire) != 0
            || t.asking.load(Relaxed) && lately(&t.asked)
            || all && t.tasks.load(Acquire) != 0 && lately(&t.worked)
            // It ended in this moment and left something.
            || all && t.seen.load(Acquire) != t.news.load(Acquire)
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
        self.release_all(l, db);
        self.flushed.lock().unwrap().retain(|d| d.no != dead.no);
        true
    }
    /// Gives back the blocks of a database that is gone.
    fn release_all(&self, l: &Local, db: &Db) {
        // Until the turn ends, no block is given back and used again by another database.
        let _turn = self.epochs.turn(l.id);
        for b in 0..self.arena.top() {
            let m = self.arena.meta(b);
            let mine = m.seq.load(Acquire) != 0 && m.store.load(Acquire) == db.id;
            // Whoever works with a block right now gives it back afterwards.
            if mine && m.claim.swap(2, AcqRel) == 0 {
                self.arena.release(b);
            }
        }
    }
    pub(crate) fn claim(&self, b: u32) -> bool {
        self.arena.meta(b).claim.compare_exchange(0, 1, AcqRel, Relaxed).is_ok()
    }
    /// The end of the work with a block. Its database may be gone meanwhile, and then the block goes too.
    pub(crate) fn unclaim(&self, b: u32) {
        if self.arena.meta(b).claim.compare_exchange(1, 0, AcqRel, Relaxed).is_err() {
            self.arena.release(b);
        }
        self.tidy.note();
    }
    /// Asks for an open block, so that others can work with what is in it.
    fn ask_for(&self, b: u32) {
        let m = self.arena.meta(b);
        if m.closed.compare_exchange(0, 1, AcqRel, Relaxed).is_ok() {
            m.since.store(self.epochs.retire(), Relaxed);
        }
    }
    /// Looks at the counters of all blocks and decides what to do next.
    fn plan(&self, me: usize, now: u64, every: u64) {
        let t = &self.tidy;
        // The clocks of two threads may differ a little. A plan far ahead is one from before the clock was set back.
        let early = || {
            let last = t.planned.load(Relaxed);
            now < last + every && last < now + 1000
        };
        if early() {
            return;
        }
        let Ok(_one) = t.planning.try_lock() else { return };
        if early() {
            return;
        }
        t.planned.store(now, Relaxed);
        let (mut new, mut again, mut cleans, mut due, mut empty) = (vec![], vec![], vec![], vec![], vec![]);
        // `old`: dead bytes that can be cleared away.
        let (mut used, mut dead, mut old, mut fresh) = (0, 0, 0, 0);
        // First of all: what comes while this looks around is news for the next plan.
        let news = t.news.load(Acquire);
        let (version, still) = (t.version(), self.snaps.active());
        let (passive, plain) = (t.passive.load(Relaxed), t.plain.load(Relaxed));
        let hurries = t.hurries(now);
        let (mut open, mut opened, mut asked) = (vec![], 0, false);
        // The first dictionary is wanted as soon as possible.
        let cooling = if hurries || !t.taught.load(Relaxed) { 0 } else { COOLING };
        for b in 0..self.arena.top() {
            let m = self.arena.meta(b);
            if m.seq.load(Acquire) == 0 {
                continue;
            }
            let u = m.used.load(Acquire) as u64;
            let d = u.saturating_sub(m.live.load(Relaxed) as u64);
            used += u;
            dead += d;
            let raw = !plain && m.raw.load(Relaxed) != 0;
            fresh += if raw && m.looked.load(Relaxed) < version { u } else { 0 };
            if m.claim.load(Relaxed) != 0 {
                continue;
            }
            let exp = m.min_exp.load(Relaxed);
            if exp <= now && !passive {
                due.push((exp, b));
            }
            match m.closed.load(Acquire) {
                _ if still => continue,
                0 => {
                    if u >= STALE && (d * 2 >= u || raw && now > m.age.load(Relaxed) + QUIET) {
                        // Its thread may not write for a long time.
                        self.ask_for(b);
                    } else if u >= STALE && hurries && raw {
                        open.push(b);
                        opened += u;
                    }
                    continue;
                }
                // Until every thread has started a new turn, its own may still write to it.
                1 if m.since.load(Relaxed) >= self.epochs.safe(me, false) => {
                    asked = true;
                    continue;
                }
                1 => {
                    self.arena.cut(b);
                    m.since.store(0, Relaxed);
                    m.closed.store(2, Release);
                }
                _ => {}
            }
            if d == u {
                empty.push(b);
                continue;
            }
            old += d;
            cleans.push((d * 1000 / u.max(1), d, b));
            let since = m.since.load(Relaxed);
            if since == 0 {
                m.since.store(now, Relaxed);
            }
            let cool = cooling == 0 || since != 0 && now >= since + cooling;
            if !plain && m.looked.load(Relaxed) < version && cool {
                (if raw { &mut new } else { &mut again }).push((m.age.load(Relaxed), b));
            }
        }
        if new.is_empty() && !asked && opened * 32 > used {
            // Much of the room that is short lies in blocks that are not full yet.
            open.iter().for_each(|&b| self.ask_for(b));
            t.asked.store(now, Relaxed);
            asked = true;
        }
        t.asking.store(asked, Relaxed);
        t.fresh.store(fresh, Relaxed);
        t.used.store(used, Relaxed);
        t.dead.store(dead, Relaxed);
        t.waiting.store((new.len() + again.len()) as u32, Relaxed);
        t.many_due.store(due.len() > 64, Relaxed);
        // More than a sixth of all bytes: garbage comes faster than one thread clears it. The same when keys that are over
        // have to wait: the longer they do, the more others help.
        let more = old.saturating_sub(used / 6 + 8 * BLOCK as u64);
        let more = (more * 3000).checked_div(used).unwrap_or(0).min(480);
        let waits = now.saturating_sub(due.iter().map(|x| x.0).min().unwrap_or(now)).saturating_sub(PLAN).min(2000);
        t.press.store(if more + waits == 0 { 0 } else { 20 + more.max(waits) as u32 }, Relaxed);
        // The block that was written longest ago is looked at first: jobs are taken from the end.
        let sorted = |mut v: Vec<(u64, u32)>| {
            v.sort_unstable_by_key(|x| std::cmp::Reverse(x.0));
            v.into_iter().map(|x| x.1).collect()
        };
        // Blocks with the most dead bytes give the most room for the least copying. A tenth may stay.
        let mut over = old.saturating_sub(used / 10 + 2 * BLOCK as u64);
        cleans.sort_unstable_by_key(|x| std::cmp::Reverse(x.0));
        let mut chosen = vec![];
        for (share, d, b) in cleans {
            if share < 500 && over == 0 {
                break;
            }
            over = over.saturating_sub(d);
            chosen.push(b);
        }
        chosen.reverse();
        let mut jobs = t.jobs.lock().unwrap();
        t.new.store(new.len() as u32, Release);
        *jobs = Jobs { empty, due: sorted(due), clean: chosen, new: sorted(new), again: sorted(again) };
        drop(jobs);
        t.seen.store(news, Release);
    }
    pub(crate) fn rec(&self, loc: u64) -> Rec {
        // SAFETY: callers hold the claim of the block or the lock of the key, inside a turn.
        unsafe { Rec::read(self.arena.at(loc as usize * 2)) }
    }

    // ---- expiry

    /// Removes a key, or fields of a hash, if they are over. Gives the moment when this record has its next turn.
    fn expire_one(&self, l: &mut Local, db: &Db, x: &Spot, key: &[u8], now: u64) -> u64 {
        let (seg, mut next) = (db.seg_of(x.h), u64::MAX);
        db.lock(self, seg, false);
        if let Some(hit) = db.segments()[seg].find_loc(&self.arena, x.h, x.loc) {
            if hit.rec.expired(now) {
                db.drop_hit(self, l, x.h, &hit);
                self.tidy.expired.fetch_add(1, Relaxed);
                self.tell(db, Gone::Expired(key));
            } else {
                if hit.rec.exp != 0 {
                    next = hit.rec.exp;
                }
                if hit.rec.kind() == Kind::Hash {
                    next = next.min(self.expire_fields(l, db, &Key { b: key, h: x.h }, now));
                }
            }
        }
        db.unlock(seg, false);
        next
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
    fn renew(&self, l: &mut Local, db: &Db, s: &Spot, key: &[u8], now: u64, how: &mut Renewal) {
        let seg = db.seg_of(s.h);
        db.lock(self, seg, false);
        if let Some(hit) = db.segments()[seg].find_loc(&self.arena, s.h, s.loc) {
            let r = hit.rec;
            if how.expire && r.expired(now) && !self.tidy.passive.load(Relaxed) {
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
                if due == u64::MAX && (r.reads() < how.hot || r.has(PACKED)) {
                    let d = self.tidy.dict_for(class_of(key, r.kind()));
                    if better(&r, val, d, how.tmp, how.out) {
                        flag |= PACKED;
                        val = how.out;
                    }
                }
                db.moves(self, s.h, &r, s.loc);
                let loc = self.rewrite(l, db, &r, key, flag, val, due);
                if how.hot == 0 && r.flags & (PACKED | HEAP) == 0 && r.vlen >= SHORT {
                    // Nobody has tried to pack it.
                    let m = self.arena.meta((loc as usize * 2 / BLOCK) as u32);
                    m.looked.store(0, Relaxed);
                    m.raw.store(1, Relaxed);
                }
                if let Some(t) = hit.set(loc, r.has(HEAP)) {
                    self.drop_leaf(l, t);
                }
                self.unlink(l, db, &r);
            }
        }
        db.unlock(seg, false);
    }

    // ---- learning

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
        STARTED.store(true, Relaxed);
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
            self.tidy.note();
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
                    let (all, sizes) = (std::mem::take(&mut c.samples), std::mem::take(&mut c.sizes));
                    ready.push((class, Samples { all, sizes, volume: c.goal, out: Vec::with_capacity(LARGEST) }));
                    c.goal *= 8;
                    c.fresh = 0;
                }
            }
            learn.choose((self.tidy.used.load(Relaxed) as usize / 64).clamp(1 << 20, 32 << 20));
        }
        for (class, mut x) in ready {
            let mut work = pack::Work::new();
            work.set(x.all.capacity() + x.sizes.capacity() * size_of::<usize>() + x.out.capacity());
            let (old, base) = (self.tidy.dict(class), self.tidy.bases[class as usize].load(Relaxed) as usize);
            let thread = pack::aside("learn", move || {
                let much = x.teach(old, base);
                (x, much)
            });
            let no = self.tidy.begun.fetch_add(1, Relaxed);
            self.tidy.lessons.lock().unwrap().push(Lesson { class, first: old == 0, no, thread, _work: work });
        }
    }
    /// Uses the dictionaries that are ready.
    fn end_lessons(&self) -> bool {
        let mut l = self.tidy.lessons.lock().unwrap();
        let n = l.len();
        while let Some(i) = l.iter().position(|x| x.thread.is_finished()) {
            let x = l.swap_remove(i);
            let (out, much) = x.thread.join().map_or((vec![], false), |(s, much)| (s.out, much));
            if let Some(id) = Some(out[..].to_vec()).filter(|o| !o.is_empty()).and_then(pack::add_dict) {
                self.tidy.dicts[x.class as usize].store(id as u32, Release);
                if much {
                    self.tidy.bases[x.class as usize].store(id as u32, Relaxed);
                    self.tidy.version.fetch_add(1, AcqRel);
                }
                self.tidy.taught.store(true, Release);
                self.tidy.note();
            }
        }
        l.len() < n
    }
    // ---- large values

    /// Packs the pieces of a large value that did not change since the last visit. `at_once`: also those that did, and
    /// without waiting for the time to look at it.
    fn next_object(&self, l: &mut Local, now: u64, most: isize, at_once: bool) -> bool {
        let t = &self.tidy;
        let first = |q: &VecDeque<(u64, u32, u64, usize)>| q.front().map_or(u64::MAX, |x| x.0);
        let (id, h, from) = {
            let mut q = t.objects.lock().unwrap();
            if t.plain.load(Relaxed) {
                q.clear();
            }
            let ready = t.is_due(now) || at_once && !self.snaps.active();
            let next = if ready { q.pop_front() } else { None };
            t.due.store(first(&q), Relaxed);
            let Some(x) = next else { return false };
            (x.1, x.2, x.3)
        };
        let (work, x) = (pack::Work::new(), Seen::default());
        let mut v = Visit { from, at_once, left: most, x, work, ..Visit::gather(0) };
        v.gather = false;
        self.visit(l, id, h, &mut v);
        if v.next.is_some() || v.again {
            let mut q = t.objects.lock().unwrap();
            match v.next {
                Some(n) => q.push_front((now, id, h, n)),
                None => q.push_back((now + COOLING_LARGE, id, h, 0)),
            }
            t.due.store(first(&q), Relaxed);
        }
        self.learn_classes(&mut v.x);
        true
    }
    /// Goes on with one large value of a database. Not to be called inside a turn.
    pub(crate) fn visit(&self, l: &mut Local, id: u32, h: u64, v: &mut Visit) {
        let _turn = self.epochs.turn(l.id);
        let Some(db) = self.owner(id) else { return };
        if self.snaps.active() {
            v.again = true;
            return;
        }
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
            if !v.gather {
                v.dict = self.tidy.dict(class);
                let every = self.tidy.learn.lock().unwrap().classes.get(&class).map(|c| c.every());
                v.x.every.extend(every.map(|n| (class, n)));
            }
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

/// Packs the pieces of a large value, or moves them, see `gather`.
pub(crate) struct Visit {
    gather: bool,
    pub moved: u64,
    pub left_there: u64,
    dict: usize,
    from: usize,
    at_once: bool,
    /// Bytes to pack in this visit: the lock is held.
    left: isize,
    pub next: Option<usize>,
    pub again: bool,
    x: Seen,
    /// Counts the samples.
    work: pack::Work,
}
impl Visit {
    pub fn gather(from: usize) -> Visit {
        let (x, work, left) = (Seen::default(), pack::Work::new(), VISIT);
        Visit {
            gather: true,
            moved: 0,
            left_there: 0,
            dict: 0,
            from,
            at_once: false,
            left,
            next: None,
            again: false,
            x,
            work,
        }
    }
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
            Value::ZSet(ZSet::Large(a)) => Arc::get_mut(a).map(|s| self.sorted(s, class)).is_some(),
            Value::Stream(a) => Arc::get_mut(a).map(|s| self.seq(&mut s.seq, class)).is_some(),
            _ => true,
        };
        self.again |= !done;
        if !self.gather && !self.again && self.next.is_none() {
            v.ask(false);
        }
    }
    /// The first visit marks a piece, the second packs it if nobody changed it meanwhile.
    fn piece(&mut self, c: &Chunk, class: u16) -> Option<Chunk> {
        if self.gather {
            let new = c.moved();
            self.left -= if new.is_some() { c.len() as isize } else { 64 };
            *(if new.is_some() { &mut self.moved } else { &mut self.left_there }) += 1;
            return new;
        }
        if c.has(PACKED_PIECE | DENSE) || c.len() < 64 {
            return None;
        }
        if !c.has(COOL) && (!self.at_once || self.dict == 0) {
            c.mark(COOL, true);
            self.again = true;
            let v = self.x.volume.entry(class).or_default();
            *v += c.len() as u64;
            if self.x.samples.len() < 64 && self.x.every.get(&class) != Some(&0) {
                let v = c.raw()[..c.len().min(16 << 10)].to_vec();
                self.work.add(v.len() as i64);
                self.x.samples.push((class, v));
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
    /// The members lie in the pieces in order. The index from members to scores is never packed, but it may be moved.
    fn sorted(&mut self, s: &mut Sorted, class: u16) {
        let n = if self.gather { s.seq.pieces() } else { usize::MAX };
        if self.from < n {
            self.seq(&mut s.seq, class);
        }
        if self.gather && self.next.is_none() {
            self.from = self.from.saturating_sub(n);
            self.dict(&mut s.index, class);
            self.next = self.next.map(|i| i + n);
        }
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
