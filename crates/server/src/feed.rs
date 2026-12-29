//! The one stream of changes, in one order, for the log on disk and for replicas.
//!
//! A thread adds what it changed while it still holds the locks of the keys, so two changes of one key can never swap.
//! It takes its place with one atomic step and copies its bytes, next to others that do the same. A place is a number
//! of bytes since the beginning, which is also the offset that the replication protocol counts.
use crate::exec::Effects;
use densor_store::arena::Zeros;
use std::alloc::{Layout, alloc, dealloc, handle_alloc_error};
use std::collections::VecDeque;
use std::ptr::null_mut;
use std::sync::atomic::{AtomicBool, AtomicPtr, AtomicU8, AtomicU64, Ordering::*, fence};
use std::sync::{Arc, Mutex, MutexGuard};

/// The stream lies in blocks of this many bytes.
const BLOCK: usize = 1 << 20;
/// So many of them can wait for readers at most.
const SLOTS: usize = 1 << 16;
/// So far one reader may be behind. Half of the ring then is free for changes until somebody ends it.
pub const FAR: u64 = (SLOTS * BLOCK / 2) as u64;
/// Blocks that nobody needs any more, kept for the next bytes.
const SPARE: usize = 16;
/// The next change has to say which database it is for.
const NO_DB: u64 = 255;
/// Who wants changes: the log on disk, and replicas.
pub const LOG: u8 = 1;
pub const COPY: u8 = 2;
/// Passes every change on to the servers this one came from.
pub const MIRROR: u8 = 4;
/// Clients read the changes, see `changes.rs`.
pub const STREAM: u8 = 8;
/// The stream comes from another server as it is, so changes of this one do not belong in it.
pub const RAW: u8 = 16;
/// While one of these wants the stream, places are counted.
pub const ANY: u8 = LOG | COPY | MIRROR | STREAM;
/// Those who need to know whose history it is.
pub const NAMED: u8 = COPY | STREAM | RAW;

/// A value that shares its cache line with nothing.
#[repr(align(128))]
#[derive(Default)]
pub struct Alone<T>(pub T);

/// Somebody who reads the stream. Bytes stay until all readers are past them.
pub struct Reader(AtomicU64);
impl Reader {
    pub fn at(&self) -> u64 {
        self.0.load(Acquire)
    }
    pub fn go_to(&self, at: u64) {
        self.0.store(at, Release)
    }
}

/// A place where a command begins, and what was said before it: the time, and the database of what follows.
#[derive(Clone, Copy, Debug, Default, PartialEq)]
pub struct Point {
    pub at: u64,
    pub ms: u64,
    pub db: u32,
}
/// `Point::db` when the next change says it.
pub const UNKNOWN: u32 = NO_DB as u32;
/// Bytes between two points at least.
pub const GAP: u64 = 64 << 10;
/// After so many bytes without a mark a point comes anyway: a server of another kind writes none.
pub const LONG: u64 = 8 * GAP;
/// A mark in the stream that says when the changes behind it were made. For all others it is a `PING`.
pub const TIME: &[u8] = b"densor-time ";
const MARK: usize = 46;
fn mark(ms: u64) -> [u8; MARK] {
    let mut b = *b"*2\r\n$4\r\nPING\r\n$25\r\ndensor-time 0000000000000\r\n";
    let mut n = ms;
    for x in b[MARK - 15..MARK - 2].iter_mut().rev() {
        *x += (n % 10) as u8;
        n /= 10;
    }
    b
}
/// The time that a command of the stream says, if it is a mark.
#[inline]
pub fn time_of(b: &[u8], places: &[(u32, u32)]) -> Option<u64> {
    let &[(from, to), (start, end)] = places else { return None };
    let ms = b[start as usize..end as usize].strip_prefix(TIME)?;
    let ms = b[from as usize..to as usize].eq_ignore_ascii_case(b"ping").then_some(ms)?;
    std::str::from_utf8(ms).ok()?.parse().ok()
}
/// The marks so far. Their times never go back, because whoever adds one holds the list.
#[derive(Default)]
pub struct Times {
    ms: AtomicU64,
    at: AtomicU64,
    /// Bytes between two points in the list, if that is more than `GAP`.
    gap: AtomicU64,
    list: Mutex<VecDeque<Point>>,
}
impl Times {
    pub fn last(&self) -> u64 {
        self.ms.load(SeqCst)
    }
    /// A mark in what this server read has this time. Later ones are not earlier.
    pub fn heard(&self, ms: u64) {
        self.ms.fetch_max(ms, SeqCst);
    }
    /// The stream of another server begins here, and this was its last mark. All other threads are stopped.
    pub fn follow(&self, ms: u64) {
        self.ms.store(ms, SeqCst);
    }
    /// The last point is far before this place.
    pub fn far(&self, at: u64) -> bool {
        at.saturating_sub(self.at.load(Relaxed)) >= LONG
    }
    /// For so much history the list has about 16,000 points.
    pub fn space(&self, history: u64) {
        self.gap.store((history >> 14).max(GAP), Relaxed);
    }
    pub fn points(&self) -> MutexGuard<'_, VecDeque<Point>> {
        self.list.lock().unwrap()
    }
    /// Notes a mark that is in the stream.
    pub fn note(&self, l: &mut VecDeque<Point>, p: Point) {
        self.ms.fetch_max(p.ms, SeqCst);
        self.at.store(p.at, Relaxed);
        if l.back().is_none_or(|b| p.at >= b.at + self.gap.load(Relaxed).max(GAP)) {
            l.push_back(p);
        }
    }
    /// Whether a mark is due before the next change, which comes at about this place.
    #[inline]
    fn due(&self, now: u64, at: u64) -> bool {
        now > self.ms.load(Relaxed) || at.saturating_sub(self.at.load(Relaxed)) >= GAP
    }
}
pub struct Feed {
    /// The next place, and in the low byte the database of the last change.
    head: Alone<AtomicU64>,
    /// For each thread: nothing from here on is complete, because it copies right now.
    marks: Box<[Alone<AtomicU64>]>,
    blocks: Zeros<AtomicPtr<u8>>,
    spare: Mutex<Vec<Ptr>>,
    readers: Mutex<Vec<Arc<Reader>>>,
    /// Everything before this place is gone.
    tail: AtomicU64,
    /// Bytes to keep for replicas that come back.
    keep: AtomicU64,
    /// The block that was written a second ago.
    rested: AtomicU64,
    /// Who wants changes. Threads look at the start of each turn.
    on: AtomicU8,
    pub times: Times,
}
struct Ptr(*mut u8);
// SAFETY: memory that belongs to who holds the pointer.
unsafe impl Send for Ptr {}
const LAYOUT: Layout = match Layout::from_size_align(BLOCK, 4096) {
    Ok(l) => l,
    Err(_) => panic!(),
};
const MULTI: &[u8] = b"*1\r\n$5\r\nMULTI\r\n";
const EXEC: &[u8] = b"*1\r\n$4\r\nEXEC\r\n";
/// The command that chooses a database.
pub fn select(db: u32) -> Vec<u8> {
    let n = db.to_string();
    format!("*2\r\n$6\r\nSELECT\r\n${}\r\n{n}\r\n", n.len()).into_bytes()
}
fn select_len(db: u32) -> usize {
    let digits = db.checked_ilog10().unwrap_or(0) as usize + 1;
    // A database has at most 10 digits, so its length has one or two.
    22 + digits + (digits > 9) as usize
}

impl Feed {
    /// For threads with numbers below `threads`.
    pub fn new(threads: usize) -> Feed {
        Feed {
            head: Alone(AtomicU64::new(NO_DB)),
            marks: (0..threads).map(|_| Alone(AtomicU64::new(u64::MAX))).collect(),
            blocks: Zeros::new(SLOTS),
            spare: Default::default(),
            readers: Default::default(),
            tail: AtomicU64::new(0),
            keep: AtomicU64::new(0),
            rested: AtomicU64::new(0),
            on: AtomicU8::new(0),
            times: Times::default(),
        }
    }
    /// Changes of this server belong in the stream.
    #[inline(always)]
    pub fn on(&self) -> bool {
        self.on.load(Relaxed).wrapping_sub(1) < RAW - 1
    }
    /// Somebody wants the stream, or one of those in `who` does.
    pub fn wanted(&self, who: u8) -> bool {
        self.on.load(SeqCst) & who != 0
    }
    /// One side wants changes from now on, or not any more. All other threads are stopped.
    pub fn want(&self, who: u8, on: bool) {
        if on {
            self.on.fetch_or(who, SeqCst);
        } else {
            self.on.fetch_and(!who, SeqCst);
        }
        self.name_db();
    }
    /// The next change says which database it is for. Somebody reads from there on who does not know it.
    pub fn name_db(&self) {
        self.head.0.fetch_or(NO_DB, SeqCst);
    }
    /// The next place.
    pub fn position(&self) -> u64 {
        self.head.0.load(SeqCst) >> 8
    }
    /// Starts at another place, with nothing in memory. All other threads are stopped and nobody reads.
    pub fn restart(&self, at: u64) {
        for b in self.blocks.iter().filter(|b| !b.load(Relaxed).is_null()) {
            self.give(b.swap(null_mut(), AcqRel));
        }
        self.head.0.store(at << 8 | NO_DB, SeqCst);
        self.tail.store(at, SeqCst);
        self.times.points().clear();
        self.times.at.store(at, Relaxed);
        for r in self.readers.lock().unwrap().iter() {
            r.go_to(at);
        }
    }

    // ---- adding

    /// Adds changes that belong together. The locks of their keys are held. Returns the place behind them.
    pub fn push(&self, id: usize, fx: &Effects, now: u64) -> u64 {
        let several = fx.parts.len() > 1;
        // Whoever comes while another one adds a mark does without.
        let due = || self.times.due(now, self.head.0.load(Relaxed) >> 8);
        let mut times = (self.on.load(Relaxed) & STREAM != 0 && due())
            .then(|| self.times.list.try_lock().ok().filter(|_| due()))
            .flatten();
        let fixed =
            fx.buf.len() + if several { MULTI.len() + EXEC.len() } else { 0 } + if times.is_some() { MARK } else { 0 };
        let start = self.reserve(id, |mut db| {
            let mut size = fixed;
            for (n, _) in &fx.parts {
                if *n as u64 != db {
                    size += select_len(*n);
                    db = (*n as u64).min(NO_DB);
                }
            }
            (size, db)
        });
        let (mut at, mut db, mut from) = (start.0, start.1, 0);
        if let Some(mut l) = times.take() {
            let ms = now.max(self.times.last());
            self.times.note(&mut l, Point { at, ms, db: db as u32 });
            drop(l);
            at = self.copy(at, &mark(ms));
        }
        if several {
            at = self.copy(at, MULTI);
        }
        for (n, end) in &fx.parts {
            if *n as u64 != db {
                at = self.copy(at, &select(*n));
                db = (*n as u64).min(NO_DB);
            }
            at = self.copy(at, &fx.buf[from..*end]);
            from = *end;
        }
        if several {
            at = self.copy(at, EXEC);
        }
        self.marks[id].0.store(u64::MAX, Release);
        at
    }
    /// Adds a mark with the time by itself. All other threads are stopped.
    pub fn mark(&self, id: usize, now: u64) {
        let mut l = self.times.points();
        let ms = now.max(self.times.last());
        let start = self.reserve(id, |db| (MARK, db));
        self.times.note(&mut l, Point { at: start.0, ms, db: start.1 as u32 });
        self.copy(start.0, &mark(ms));
        self.marks[id].0.store(u64::MAX, Release);
    }
    /// Adds bytes as they are. Returns the place behind them.
    pub fn push_raw(&self, id: usize, b: &[u8]) -> u64 {
        self.bytes_as_they_are(id, b, |_| NO_DB)
    }
    /// Adds a command that has nothing to do with a database.
    pub fn push_plain(&self, id: usize, b: &[u8]) -> u64 {
        self.bytes_as_they_are(id, b, |db| db)
    }
    fn bytes_as_they_are(&self, id: usize, b: &[u8], db: impl Fn(u64) -> u64) -> u64 {
        let start = self.reserve(id, |old| (b.len(), db(old))).0;
        let at = self.copy(start, b);
        self.marks[id].0.store(u64::MAX, Release);
        at
    }
    /// Takes room. `size` tells how much, and the database that is selected afterwards, from the one selected before.
    fn reserve(&self, id: usize, size: impl Fn(u64) -> (usize, u64)) -> (u64, u64) {
        let mut old = self.head.0.load(Relaxed);
        // Whoever sees the new head also sees this mark, because the exchange below comes after it.
        self.marks[id].0.store(old >> 8, Release);
        loop {
            let (size, db) = size(old & NO_DB);
            match self.head.0.compare_exchange_weak(old, (old & !NO_DB) + ((size as u64) << 8) | db, SeqCst, Relaxed) {
                Ok(_) => return (old >> 8, old & NO_DB),
                Err(now) => old = now,
            }
        }
    }
    fn copy(&self, mut at: u64, mut b: &[u8]) -> u64 {
        while !b.is_empty() {
            let from = at as usize % BLOCK;
            let n = b.len().min(BLOCK - from);
            // SAFETY: these bytes were reserved by this thread, and the block stays because the mark is before them.
            unsafe { std::ptr::copy_nonoverlapping(b.as_ptr(), self.block(at).add(from), n) };
            (at, b) = (at + n as u64, &b[n..]);
        }
        at
    }
    /// The block of a place that was reserved, made when it is the first use.
    fn block(&self, at: u64) -> *mut u8 {
        let slot = &self.blocks[(at >> BLOCK.trailing_zeros()) as usize % SLOTS];
        let p = slot.load(Acquire);
        if !p.is_null() {
            return p;
        }
        // Whoever needs a new block gives back the old ones first, also when nobody else does it.
        self.trim();
        assert!(
            at - self.tail.load(Acquire) < ((SLOTS - 1) * BLOCK) as u64,
            "too many changes wait for the log or replicas"
        );
        let new = self.spare.lock().unwrap().pop().map_or_else(null_mut, |p| p.0);
        // SAFETY: the layout is not empty.
        let new = if new.is_null() { unsafe { alloc(LAYOUT) } } else { new };
        if new.is_null() {
            handle_alloc_error(LAYOUT);
        }
        match slot.compare_exchange(null_mut(), new, AcqRel, Acquire) {
            Ok(_) => new,
            Err(p) => {
                self.give(new);
                p
            }
        }
    }
    fn give(&self, p: *mut u8) {
        if p.is_null() {
            return;
        }
        let mut l = self.spare.lock().unwrap();
        if l.len() < SPARE {
            l.push(Ptr(p));
        } else {
            drop(l);
            // SAFETY: it came from `alloc` with this layout, and nobody uses it any more.
            unsafe { dealloc(p, LAYOUT) };
        }
    }

    // ---- reading

    /// Everything before this place is complete. It never lies inside of changes that belong together. A later answer
    /// can be a little less, when a thread took its mark from an older head.
    pub fn done(&self) -> u64 {
        // The order matters: a mark that is set later belongs to a place behind this head.
        let head = self.head.0.load(SeqCst) >> 8;
        let done = self.marks.iter().fold(head, |n, m| n.min(m.0.load(Acquire)));
        done.max(self.tail.load(Relaxed))
    }
    /// Waits until everything before a place is complete. A place behind the end of the stream is one of an earlier
    /// history, before `restart`, and nothing will ever reach it.
    pub fn wait_for(&self, at: u64) -> u64 {
        let mut n = 0u32;
        loop {
            let done = self.done();
            if done >= at.min(self.position()) {
                return done;
            }
            // A copy takes less than a microsecond, unless the system took the processor from that thread.
            n += 1;
            if n < 200 { std::hint::spin_loop() } else { std::thread::yield_now() }
        }
    }
    /// The bytes from one place to another, in one or more pieces. A reader holds them.
    pub fn pieces(&self, from: u64, to: u64) -> impl Iterator<Item = &[u8]> {
        let mut at = from;
        std::iter::from_fn(move || {
            if at >= to {
                return None;
            }
            let off = at as usize % BLOCK;
            let n = (BLOCK - off).min((to - at) as usize);
            let p = self.blocks[(at >> BLOCK.trailing_zeros()) as usize % SLOTS].load(Acquire);
            assert!(!p.is_null(), "read of changes that are gone");
            at += n as u64;
            // SAFETY: the bytes are complete, do not change, and stay because of the reader.
            Some(unsafe { std::slice::from_raw_parts(p.add(off), n) })
        })
    }
    /// A new reader at a place, if everything from there on is still here. `None` stands for the next place.
    pub fn reader(&self, at: Option<u64>) -> Option<Arc<Reader>> {
        let mut l = self.readers.lock().unwrap();
        let at = at.unwrap_or_else(|| self.position());
        if at < self.tail.load(Acquire) || at > self.position() {
            return None;
        }
        let r = Arc::new(Reader(AtomicU64::new(at)));
        l.push(r.clone());
        Some(r)
    }
    pub fn end_reader(&self, r: &Arc<Reader>) {
        self.readers.lock().unwrap().retain(|x| !Arc::ptr_eq(x, r));
    }
    /// Keeps this many bytes for replicas that come back.
    pub fn keep(&self, bytes: u64) {
        self.keep.store(bytes, Relaxed);
    }
    /// Gives back the memory of what nobody needs.
    pub fn trim(&self) {
        let l = self.readers.lock().unwrap();
        let done = self.done();
        let to = l.iter().fold(done.saturating_sub(self.keep.load(Relaxed)), |n, r| n.min(r.at()));
        let from = self.tail.load(Relaxed);
        if to <= from {
            return;
        }
        self.tail.store(to, Release);
        for k in from >> BLOCK.trailing_zeros()..to >> BLOCK.trailing_zeros() {
            self.give(self.blocks[k as usize % SLOTS].swap(null_mut(), AcqRel));
        }
    }
    /// Gives back memory that was kept for the next blocks and is not needed at this pace. Comes once in a second.
    pub fn rest(&self) {
        let at = self.position() >> BLOCK.trailing_zeros();
        let needed = at - self.rested.swap(at, Relaxed).min(at);
        let mut l = self.spare.lock().unwrap();
        let n = l.len().saturating_sub(needed as usize).div_ceil(2);
        let gone: Vec<Ptr> = l.drain(..n).collect();
        drop(l);
        // SAFETY: it came from `alloc` with this layout, and nobody uses it any more.
        gone.into_iter().for_each(|p| unsafe { dealloc(p.0, LAYOUT) });
    }
    /// The oldest place that is still here.
    pub fn tail(&self) -> u64 {
        self.tail.load(Acquire)
    }
    /// Memory behind what can still be read, in pages.
    pub fn held(&self) -> u64 {
        const PAGE: u64 = 4096;
        self.position().next_multiple_of(PAGE) - self.tail() / PAGE * PAGE
    }
    /// Memory in use.
    pub fn bytes(&self) -> u64 {
        let used = (self.position() >> BLOCK.trailing_zeros()) - (self.tail() >> BLOCK.trailing_zeros());
        let begun = self.position() as usize % BLOCK != 0;
        (used + begun as u64 + self.spare.lock().unwrap().len() as u64) * BLOCK as u64
    }
}
impl Drop for Feed {
    fn drop(&mut self) {
        let all = self.blocks.iter().map(|b| b.swap(null_mut(), Relaxed));
        for p in all.chain(self.spare.get_mut().unwrap().drain(..).map(|p| p.0)).filter(|p| !p.is_null()) {
            // SAFETY: it came from `alloc` with this layout.
            unsafe { dealloc(p, LAYOUT) };
        }
    }
}

/// Wakes a thread that waits for something new in the stream.
#[derive(Default)]
pub struct Bell {
    sleeps: AtomicBool,
    who: Mutex<Option<std::thread::Thread>>,
}
impl Bell {
    pub const fn new() -> Bell {
        Bell { sleeps: AtomicBool::new(false), who: Mutex::new(None) }
    }
    /// Rings when the thread sleeps. Call it after the news is there.
    #[inline]
    pub fn ring(&self) {
        fence(SeqCst);
        if self.sleeps.load(Relaxed) {
            self.wake();
        }
    }
    #[cold]
    fn wake(&self) {
        if self.sleeps.swap(false, SeqCst)
            && let Some(t) = &*self.who.lock().unwrap()
        {
            t.unpark();
        }
    }
    /// Sleeps until somebody rings or the time is over, unless there is something to do already.
    pub fn sleep(&self, most: std::time::Duration, ready: impl Fn() -> bool) {
        *self.who.lock().unwrap() = Some(std::thread::current());
        self.sleeps.store(true, SeqCst);
        fence(SeqCst);
        if !ready() {
            std::thread::park_timeout(most);
        }
        self.sleeps.store(false, SeqCst);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    fn all(f: &Feed, from: u64) -> String {
        let b: Vec<u8> = f.pieces(from, f.done()).flatten().copied().collect();
        String::from_utf8(b).unwrap()
    }
    fn short(s: &str) -> String {
        // Arguments only.
        s.split("\r\n").filter(|x| !x.starts_with(['*', '$']) && !x.is_empty()).collect::<Vec<_>>().join(" ")
    }
    #[test]
    fn databases_and_transactions() {
        let f = Feed::new(2);
        let one = |db: usize, a: &[&[u8]]| {
            let mut fx = Effects::default();
            fx.add(db, a);
            f.push(0, &fx, 0)
        };
        one(9, &[b"SET", b"a", b"1"]);
        one(9, &[b"DEL", b"a"]);
        one(300, &[b"DEL", b"b"]);
        one(300, &[b"DEL", b"c"]);
        let mut fx = Effects::default();
        fx.add(0, &[b"INCR", b"x"]);
        fx.add(3, &[b"INCR", b"y"]);
        assert_eq!(f.push(1, &fx, 0), f.position());
        one(3, &[b"DEL", b"y"]);
        f.push_plain(0, b"*1\r\n$4\r\nPING\r\n");
        one(3, &[b"DEL", b"y"]);
        f.name_db();
        one(3, &[b"DEL", b"z"]);
        let t = all(&f, 0);
        assert_eq!(f.position() as usize, t.len());
        assert_eq!(
            short(&t),
            "SELECT 9 SET a 1 DEL a SELECT 300 DEL b SELECT 300 DEL c MULTI SELECT 0 INCR x SELECT 3 INCR y EXEC \
             DEL y PING DEL y SELECT 3 DEL z"
        );
        assert!(t.contains("*2\r\n$6\r\nSELECT\r\n$3\r\n300\r\n"));
    }
    #[test]
    fn who_wants_changes() {
        let f = Feed::new(1);
        assert!(!f.on());
        f.want(COPY, true);
        assert!(f.on() && f.wanted(COPY) && !f.wanted(LOG));
        f.want(LOG, true);
        assert!(f.on());
        f.want(RAW, true);
        assert!(!f.on() && f.wanted(COPY));
        f.want(RAW, false);
        f.want(COPY, false);
        assert!(f.on() && !f.wanted(COPY));
        // Blocks go back without anybody who trims.
        for _ in 0..5000 {
            f.push_plain(0, &[b'x'; 40_000]);
        }
        assert!(f.bytes() <= (SPARE as u64 + 2) * BLOCK as u64, "{}", f.bytes());
    }
    #[test]
    fn many_threads_and_a_reader() {
        // Every thread counts up in its own key. The reader sees each count in order and no torn command.
        const THREADS: usize = 4;
        const EACH: usize = 60_000;
        let f = Feed::new(THREADS);
        f.want(STREAM, true);
        f.mark(0, 1_790_000_000_000);
        let r = f.reader(Some(0)).unwrap();
        let ended = AtomicU64::new(0);
        let bytes = std::thread::scope(|s| {
            for id in 0..THREADS {
                let (f, ended) = (&f, &ended);
                s.spawn(move || {
                    let mut fx = Effects::default();
                    for i in 0..EACH {
                        let (key, val) = (id.to_string(), i.to_string());
                        let pad = vec![b'x'; i % 97];
                        fx.add(id % 2, &[b"SET", key.as_bytes(), val.as_bytes(), &pad]);
                        // The clocks of the threads are a little apart, and one goes back at times.
                        f.push(id, &fx, 1_790_000_000_000 + (i / 50 + id) as u64 - (i % 1000 == 7) as u64 * 9);
                        fx.clear();
                    }
                    ended.fetch_add(1, SeqCst);
                });
            }
            let mut b = Vec::new();
            while ended.load(SeqCst) < THREADS as u64 || r.at() < f.position() {
                let to = f.done().max(r.at());
                f.pieces(r.at(), to).for_each(|p| b.extend_from_slice(p));
                assert!(b.is_empty() || b.ends_with(b"\r\n"));
                r.go_to(to);
                f.trim();
            }
            b
        });
        let mut next = [0; THREADS];
        let (mut at, mut places, mut db, mut ms) = (0, vec![], 99, 0);
        let mut points = f.times.points().clone();
        assert!(points.len() > 20 && points[0] == Point { at: 0, ms: 1_790_000_000_000, db: UNKNOWN });
        let lim = crate::resp::Limits { bulk: 1 << 20, line: 1 << 16, trusted: true };
        while at < bytes.len() {
            places.clear();
            let crate::resp::Parsed::Done(end) = crate::resp::parse(&bytes, at, &mut places, &lim) else { panic!() };
            let a: Vec<&str> =
                places.iter().map(|p| std::str::from_utf8(&bytes[p.0 as usize..p.1 as usize]).unwrap()).collect();
            if a[0] == "SELECT" {
                db = a[1].parse().unwrap();
            } else if a[0] == "PING" {
                // Times never go back, and the list knows some of the marks and what holds there.
                let new = a[1].strip_prefix("densor-time ").unwrap().parse().unwrap();
                assert!(new >= ms, "{new} after {ms}");
                ms = new;
                if points[0].at == at as u64 {
                    let p = points.pop_front().unwrap();
                    assert!(p.ms == ms && (p.db == db as u32 || p.db == UNKNOWN), "{p:?} {ms} {db}");
                    points.push_back(p);
                }
            } else {
                let (id, n): (usize, usize) = (a[1].parse().unwrap(), a[2].parse().unwrap());
                assert_eq!((n, db), (next[id], id % 2));
                next[id] += 1;
            }
            at = end;
        }
        assert_eq!(next, [EACH; THREADS]);
        // Each of them was met once.
        assert_eq!(points[0].at, 0);
        assert_eq!(f.tail(), f.position());
        assert!(f.bytes() < 64 << 20);
        assert!(f.reader(Some(5)).is_none());
    }
}
