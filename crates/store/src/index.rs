//! The index: segments with one lock each, tables of cache-line buckets with 7 entries, two possible buckets for a key.
//! An entry names a record and carries 22 bits of the hash. These bits alone decide the buckets, so a table grows
//! without a look at the records, and a walk in the order of these bits survives any growth.
use crate::arena::{Arena, Zero};
use crate::epoch::{wait, wait_aside};
use crate::record::Rec;
use crate::steps;
use std::alloc::{Layout, alloc_zeroed, dealloc, handle_alloc_error};
use std::collections::BTreeMap;
use std::sync::atomic::{AtomicPtr, AtomicU32, AtomicU64, Ordering::*, fence};

pub const TAG_BITS: u32 = 22;
pub const TAG: u64 = (1 << TAG_BITS) - 1;
const ALT: u64 = 1 << TAG_BITS;
/// The record holds a pointer to a large object.
pub const HEAPED: u64 = 1 << 23;
const SLOTS: usize = 7;
const MOST_CODE: u64 = 84;

#[repr(C, align(64))]
pub struct Bucket {
    /// Odd while entries move or a value is overwritten. The top bit: some keys of this bucket are in `Segment::over`.
    ver: AtomicU64,
    slot: [AtomicU64; SLOTS],
}
const OVER: u64 = 1 << 63;
static EMPTY: Bucket = Bucket { ver: AtomicU64::new(0), slot: [const { AtomicU64::new(0) }; SLOTS] };
impl Bucket {
    #[inline(always)]
    pub fn begin(&self) {
        self.ver.store(self.ver.load(Relaxed) + 1, Relaxed);
        fence(Release);
    }
    #[inline(always)]
    pub fn end(&self) {
        self.ver.store(self.ver.load(Relaxed) + 1, Release);
    }
    fn vacant(&self) -> Option<&AtomicU64> {
        self.slot.iter().find(|s| s.load(Relaxed) == 0)
    }
    /// Asks the processor to fetch the record of a key.
    #[inline(always)]
    pub fn prefetch_record(&self, a: &Arena, h: u64) {
        if let Some(s) = self.with(h & TAG).next() {
            let p = a.at((s.load(Relaxed) >> 24) as usize * 2);
            prefetch(p);
            prefetch(p.wrapping_add(64));
        }
    }
    /// The entries that carry these bits of a hash. They may change at any time: look at each again.
    #[inline(always)]
    fn with(&self, want: u64) -> impl Iterator<Item = &AtomicU64> {
        let mut m = self.matches(want);
        std::iter::from_fn(move || {
            let s = self.slot.get(m.trailing_zeros() as usize)?;
            m &= m - 1;
            Some(s)
        })
    }
    #[cfg(target_arch = "x86_64")]
    #[inline(always)]
    fn matches(&self, want: u64) -> u32 {
        use std::arch::x86_64::*;
        // SAFETY: a bucket is four aligned vectors. Volatile reads stay where they are.
        unsafe {
            let [a, b, c, d] = [0, 1, 2, 3].map(|i| (self as *const Bucket as *const __m128).add(i).read_volatile());
            let (bits, want) = (_mm_set1_epi32((TAG | ALT) as i32), _mm_set1_epi32(want as i32));
            let same = |a, b| {
                let low = _mm_castps_si128(_mm_shuffle_ps::<0b10_00_10_00>(a, b));
                _mm_cmpeq_epi32(_mm_and_si128(low, bits), want)
            };
            let all = _mm_packs_epi32(same(a, b), same(c, d));
            // The first of the eight is `ver`.
            _mm_movemask_epi8(_mm_packs_epi16(all, all)) as u32 >> 1 & 0x7F
        }
    }
    #[cfg(not(target_arch = "x86_64"))]
    #[inline(always)]
    fn matches(&self, want: u64) -> u32 {
        let same = |s: &AtomicU64| (s.load(Relaxed) & (TAG | ALT) == want) as u32;
        self.slot.iter().rev().fold(0, |m, s| m << 1 | same(s))
    }
}

/// Table sizes go up in the steps of the memory allocator: 1 to 8, then four for each doubling.
const fn buckets(code: u64) -> u32 {
    if code < 8 {
        if code == 0 { 1 } else { code as u32 }
    } else {
        (4 + (code as u32 - 8) % 4) << ((code as u32 - 8) / 4 + 1)
    }
}
static SIZES: [u32; MOST_CODE as usize + 1] = {
    let mut s = [0; MOST_CODE as usize + 1];
    let mut i = 0;
    while i < s.len() {
        s[i] = buckets(i as u64);
        i += 1;
    }
    s
};
/// Where the second bucket of an entry is depends on 4 bits only. A walk can therefore find all entries of a range.
const TURNS: usize = 16;
static TURN: [u32; TURNS] = [
    0x9E37_79B9,
    0x3C6E_F372,
    0xDAA6_6D2B,
    0x78DD_E6E4,
    0x1715_609D,
    0xB54C_DA56,
    0x5384_540F,
    0xF1BB_CDC8,
    0x8FF3_4781,
    0x2E2A_C13A,
    0xCC62_3AF3,
    0x6A99_B4AC,
    0x08D1_2E65,
    0xA708_A81E,
    0x4540_21D7,
    0xE377_9B90,
];

#[derive(Clone, Copy)]
pub struct Table {
    pub raw: u64,
    n: u32,
}
impl Table {
    #[inline(always)]
    fn from(raw: u64) -> Table {
        Table { raw, n: SIZES[(raw >> 48) as usize] }
    }
    fn new(code: u64) -> Table {
        let n = SIZES[code as usize];
        let l = Layout::array::<Bucket>(n as usize).unwrap();
        // SAFETY: the layout is not empty, and zeroed buckets are valid.
        let p = unsafe { alloc_zeroed(l) };
        if p.is_null() {
            handle_alloc_error(l)
        }
        Table { raw: code << 48 | p as u64, n }
    }
    /// # Safety
    /// Nobody can still read the table.
    pub unsafe fn free(raw: u64) {
        let t = Table::from(raw);
        if raw >> 48 != 0 {
            unsafe { dealloc((raw & 0xFFFF_FFFF_FFFF) as *mut u8, Layout::array::<Bucket>(t.n as usize).unwrap()) }
        }
    }
    pub fn bytes(&self) -> usize {
        if self.raw >> 48 == 0 { 0 } else { self.n as usize * 64 }
    }
    #[inline(always)]
    fn bucket(&self, i: usize) -> &'static Bucket {
        if self.raw >> 48 == 0 {
            return &EMPTY;
        }
        // SAFETY: `i` is below `n`. Tables are freed only after every reader has moved on.
        unsafe { &*((self.raw & 0xFFFF_FFFF_FFFF) as *const Bucket).add(i) }
    }
    #[inline(always)]
    fn first(&self, tag: u64) -> usize {
        ((tag * self.n as u64) >> TAG_BITS) as usize
    }
    /// The other bucket of an entry, from either side.
    #[inline(always)]
    fn other(&self, b: usize, tag: u64) -> usize {
        let m = (TURN[tag as usize % TURNS] as usize * self.n as usize) >> 32;
        if m >= b { m - b } else { m + self.n as usize - b }
    }
    /// First bucket, second bucket, or after moving one or two other entries to their other bucket. With two moves a
    /// table is about 95% full before it has to grow, with one move 75%.
    fn place(&self, entry: u64) -> bool {
        if self.raw >> 48 == 0 {
            return false;
        }
        let tag = entry & TAG;
        let p = self.first(tag);
        let o = self.other(p, tag);
        let both = [(p, entry & !ALT), (o, entry | ALT)];
        for (b, v) in both {
            if let Some(s) = self.bucket(b).vacant() {
                s.store(v, Release);
                return true;
            }
        }
        for (b, v) in both {
            let from = self.bucket(b);
            for s in &from.slot {
                let x = s.load(Relaxed);
                let to = self.other(b, x & TAG);
                if to == b {
                    continue;
                }
                let to = self.bucket(to);
                if let Some(d) = to.vacant() {
                    to.begin();
                    from.begin();
                    d.store(x ^ ALT, Release);
                    s.store(v, Release);
                    from.end();
                    to.end();
                    return true;
                }
            }
        }
        for (b, v) in both {
            let from = self.bucket(b);
            for s in &from.slot {
                let x = s.load(Relaxed);
                let m = self.other(b, x & TAG);
                if m == b {
                    continue;
                }
                let mid = self.bucket(m);
                for s2 in &mid.slot {
                    let y = s2.load(Relaxed);
                    let l = self.other(m, y & TAG);
                    if l == m || l == b {
                        continue;
                    }
                    let last = self.bucket(l);
                    if let Some(d) = last.vacant() {
                        last.begin();
                        mid.begin();
                        from.begin();
                        d.store(y ^ ALT, Release);
                        s2.store(x ^ ALT, Release);
                        s.store(v, Release);
                        from.end();
                        mid.end();
                        last.end();
                        return true;
                    }
                }
            }
        }
        false
    }
}

// Lock word: readers (16 bits), writer, writer waiting, then a counter that is odd while a transaction hides its steps.
const READER: u64 = 1;
const READERS: u64 = 0xFFFF;
const WRITER: u64 = 1 << 16;
const WAITING: u64 = 1 << 17;
const HIDDEN: u64 = 1 << 18;

#[repr(C, align(64))]
pub struct Segment {
    word: AtomicU64,
    table: AtomicU64,
    pub len: AtomicU32,
    /// Snapshot this segment was last kept for.
    pub kept: AtomicU32,
    pub keep: AtomicPtr<crate::snap::Kept>,
    over: AtomicPtr<BTreeMap<u32, Vec<AtomicU64>>>,
}
// SAFETY: zeros are an empty segment.
unsafe impl Zero for Segment {}

/// An entry of the index that was found under the lock.
#[derive(Clone, Copy)]
pub struct Hit<'a> {
    pub slot: &'a AtomicU64,
    bucket: Option<&'a Bucket>,
    pub rec: Rec,
}
impl Hit<'_> {
    /// Runs `f`, which overwrites a part of the record, so that readers without a lock notice.
    #[inline(always)]
    pub fn overwrite(&self, f: impl FnOnce()) {
        if let Some(b) = self.bucket {
            b.begin();
            f();
            b.end();
        } else {
            f();
        }
    }
    #[inline(always)]
    pub fn loc(&self) -> u64 {
        self.slot.load(Relaxed) >> 24
    }
    /// Points the entry to another record of the same key.
    #[inline(always)]
    pub fn set(&self, loc: u64, heap: bool) {
        let v = self.slot.load(Relaxed);
        self.slot.store(loc << 24 | v & (TAG | ALT) | if heap { HEAPED } else { 0 }, Release);
    }
}

impl Segment {
    #[inline(always)]
    #[cfg_attr(feature = "steps", track_caller)]
    pub fn lock(&self, hide: bool) {
        let w = self.word.load(Relaxed);
        let add = WRITER + if hide { HIDDEN } else { 0 };
        if w & (READERS | WRITER | WAITING) != 0
            || self.word.compare_exchange_weak(w, w + add, SeqCst, Relaxed).is_err()
        {
            self.lock_slow(add);
        }
        steps::locked();
    }
    #[cold]
    fn lock_slow(&self, add: u64) {
        let mut n = 0;
        loop {
            let w = self.word.load(Relaxed);
            if w & (READERS | WRITER) == 0 {
                if self.word.compare_exchange_weak(w, (w & !WAITING) + add, SeqCst, Relaxed).is_ok() {
                    return;
                }
            } else if w & WAITING == 0 {
                self.word.fetch_or(WAITING, Relaxed);
            }
            wait_aside(&mut n);
        }
    }
    /// For threads that hold other locks already, and must not wait for this one without a plan. With `again` the
    /// caller will come back until it has the lock, and new readers wait.
    #[inline(always)]
    #[cfg_attr(feature = "steps", track_caller)]
    pub fn try_lock(&self, hide: bool, again: bool) -> bool {
        let w = self.word.load(Relaxed);
        if w & (READERS | WRITER) != 0 {
            if again && w & WAITING == 0 {
                self.word.fetch_or(WAITING, Relaxed);
            }
            return false;
        }
        let add = WRITER + if hide { HIDDEN } else { 0 };
        let mine = self.word.compare_exchange(w, (w & !WAITING) + add, SeqCst, Relaxed).is_ok();
        if mine {
            steps::locked();
        }
        mine
    }
    /// Who gives up after `try_lock` with `again` lets new readers in. Others that wait for the lock say so once more.
    pub fn waits_no_more(&self) {
        self.word.fetch_and(!WAITING, Relaxed);
    }
    #[inline(always)]
    pub fn try_lock_shared(&self) -> bool {
        let w = self.word.load(Relaxed);
        w & (WRITER | WAITING) == 0 && self.word.compare_exchange(w, w + READER, Acquire, Relaxed).is_ok()
    }
    #[inline(always)]
    pub fn unlock(&self, hidden: bool) {
        self.word.fetch_add(if hidden { HIDDEN } else { 0 }.wrapping_sub(WRITER), Release);
        steps::unlocked();
    }
    /// Hides what follows from readers without a lock. The writer lock is held.
    pub fn hide(&self) {
        self.word.fetch_add(HIDDEN, SeqCst);
    }
    #[inline(always)]
    pub fn lock_shared(&self) {
        let mut n = 0;
        loop {
            let w = self.word.load(Relaxed);
            if w & (WRITER | WAITING) == 0 && self.word.compare_exchange_weak(w, w + READER, Acquire, Relaxed).is_ok() {
                return;
            }
            wait_aside(&mut n);
        }
    }
    #[inline(always)]
    pub fn unlock_shared(&self) {
        self.word.fetch_sub(READER, Release);
    }
    #[inline(always)]
    pub fn table(&self) -> Table {
        Table::from(self.table.load(Acquire))
    }
    #[inline(always)]
    pub fn prefetch_bucket(&self, h: u64) -> &'static Bucket {
        let t = self.table();
        let b = t.bucket(t.first(h & TAG));
        prefetch(b as *const _ as *const u8);
        b
    }
    #[inline(always)]
    fn probe<'a>(a: &Arena, b: &'a Bucket, want: u64, key: &[u8]) -> Option<(&'a AtomicU64, Rec)> {
        for s in b.with(want) {
            let v = s.load(Acquire);
            if v & (TAG | ALT) == want && v != 0 {
                // SAFETY: an entry names a complete record, and blocks are reused only after every reader has moved on.
                let r = unsafe { Rec::read(a.at((v >> 24) as usize * 2)) };
                if r.is(key) {
                    return Some((s, r));
                }
            }
        }
        None
    }
    /// Reads without a lock. `f` may run more than once, only its last result counts. It must copy the value of a
    /// string with `racy_copy`, everything else in a record never changes.
    #[inline(always)]
    pub fn peek<R>(&self, a: &Arena, h: u64, key: &[u8], mut f: impl FnMut(&Rec) -> R) -> Option<R> {
        let (tag, mut n) = (h & TAG, 0);
        loop {
            let w = self.word.load(Acquire);
            if w & HIDDEN != 0 {
                wait_aside(&mut n);
                continue;
            }
            let t = self.table();
            let p = t.first(tag);
            let b = t.bucket(p);
            let v = b.ver.load(Acquire);
            if v & 1 == 1 {
                wait(&mut n);
                continue;
            }
            let same = || {
                fence(Acquire);
                b.ver.load(Relaxed) == v && self.table.load(Relaxed) == t.raw && (self.word.load(Relaxed) ^ w) < HIDDEN
            };
            if let Some((_, r)) = Self::probe(a, b, tag, key) {
                let r = f(&r);
                if same() {
                    return Some(r);
                }
                continue;
            }
            let o = t.bucket(t.other(p, tag));
            let v2 = o.ver.load(Acquire);
            if v2 & 1 == 1 {
                wait(&mut n);
                continue;
            }
            if let Some((_, r)) = Self::probe(a, o, tag | ALT, key) {
                let r = f(&r);
                if same() && o.ver.load(Relaxed) == v2 {
                    return Some(r);
                }
                continue;
            }
            if same() && o.ver.load(Relaxed) == v2 {
                if v & OVER == 0 {
                    return None;
                }
                self.lock_shared();
                let r = self.find(a, h, key).map(|x| f(&x.rec));
                self.unlock_shared();
                return r;
            }
        }
    }
    /// Finds a key. The lock is held.
    #[inline(always)]
    pub fn find(&self, a: &Arena, h: u64, key: &[u8]) -> Option<Hit<'_>> {
        let (tag, t) = (h & TAG, self.table());
        let p = t.first(tag);
        for (b, want) in [(p, tag), (t.other(p, tag), tag | ALT)] {
            let b = t.bucket(b);
            if let Some((slot, rec)) = Self::probe(a, b, want, key) {
                return Some(Hit { slot, bucket: Some(b), rec });
            }
        }
        if t.bucket(p).ver.load(Relaxed) & OVER != 0 {
            for slot in self.over()?.get(&(tag as u32))? {
                // SAFETY: as in `probe`.
                let rec = unsafe { Rec::read(a.at((slot.load(Relaxed) >> 24) as usize * 2)) };
                if rec.is(key) {
                    return Some(Hit { slot, bucket: None, rec });
                }
            }
        }
        None
    }
    /// The entry of the record at `loc`, if the index still points there.
    pub fn find_loc(&self, a: &Arena, h: u64, loc: u64) -> Option<Hit<'_>> {
        let (tag, t) = (h & TAG, self.table());
        let p = t.first(tag);
        // SAFETY: as in `probe`.
        let rec = || unsafe { Rec::read(a.at(loc as usize * 2)) };
        for b in [p, t.other(p, tag)] {
            let b = t.bucket(b);
            if let Some(slot) = b.slot.iter().find(|s| s.load(Relaxed) >> 24 == loc) {
                return Some(Hit { slot, bucket: Some(b), rec: rec() });
            }
        }
        if t.bucket(p).ver.load(Relaxed) & OVER != 0 {
            let slot = self.over()?.get(&(tag as u32))?.iter().find(|s| s.load(Relaxed) >> 24 == loc)?;
            return Some(Hit { slot, bucket: None, rec: rec() });
        }
        None
    }
    /// Places of large values whose keys share the bits of `h`: almost always one.
    pub fn heaped(&self, h: u64, mut f: impl FnMut(u64)) {
        let (tag, t) = (h & TAG, self.table());
        let p = t.first(tag);
        for (b, want) in [(p, tag), (t.other(p, tag), tag | ALT)] {
            let all = t.bucket(b).slot.iter().map(|s| s.load(Relaxed));
            all.filter(|v| v & (TAG | ALT | HEAPED) == want | HEAPED).for_each(|v| f(v >> 24));
        }
    }
    /// The places of all large values. Needs a lock.
    pub fn large(&self, mut f: impl FnMut(u64)) {
        let t = self.table();
        for i in 0..t.n as usize {
            let all = t.bucket(i).slot.iter().map(|s| s.load(Relaxed));
            all.filter(|v| v & HEAPED != 0 && v >> 24 != 0).for_each(|v| f(v >> 24));
        }
    }
    fn over(&self) -> Option<&BTreeMap<u32, Vec<AtomicU64>>> {
        // SAFETY: only changed under the writer lock, read under either lock.
        unsafe { self.over.load(Relaxed).as_ref() }
    }
    /// Adds an entry for a key that is not there. Returns a table that is no longer used.
    pub fn insert(&self, h: u64, loc: u64, heap: bool) -> Option<u64> {
        let entry = loc << 24 | h & TAG | if heap { HEAPED } else { 0 };
        self.len.fetch_add(1, Relaxed);
        let t = self.table();
        if t.place(entry) {
            return None;
        }
        // Many keys with the same bits can only be an accident of a huge segment. They go to a tree.
        let len = self.len.load(Relaxed) as usize;
        if t.raw >> 48 >= MOST_CODE || (t.n > 1024 && len < t.n as usize * 2) {
            self.put_over(&t, entry);
            return None;
        }
        Some(self.rebuild((t.raw >> 48) + 1, Some(entry)))
    }
    fn put_over(&self, t: &Table, entry: u64) {
        let mut p = self.over.load(Relaxed);
        if p.is_null() {
            p = Box::into_raw(Box::default());
            self.over.store(p, Relaxed);
        }
        let b = t.bucket(t.first(entry & TAG));
        // SAFETY: the writer lock is held.
        unsafe { (*p).entry((entry & TAG) as u32).or_default().push(AtomicU64::new(entry & !ALT)) };
        b.ver.fetch_or(OVER, Release);
    }
    fn rebuild(&self, mut code: u64, more: Option<u64>) -> u64 {
        let old = self.table();
        let over = self.over.swap(std::ptr::null_mut(), Relaxed);
        // SAFETY: made by `put_over`, and we hold the writer lock.
        let over = if over.is_null() { BTreeMap::new() } else { *unsafe { Box::from_raw(over) } };
        'bigger: loop {
            let new = Table::new(code.min(MOST_CODE));
            let buckets = (0..old.n as usize).flat_map(|i| old.bucket(i).slot.iter());
            let mut late = vec![];
            for v in buckets.chain(over.values().flatten()).map(|s| s.load(Relaxed)).chain(more).filter(|&v| v != 0) {
                if !new.place(v) {
                    if over.is_empty() && code < MOST_CODE {
                        // SAFETY: nobody else saw it.
                        unsafe { Table::free(new.raw) };
                        code += 1;
                        continue 'bigger;
                    }
                    late.push(v);
                }
            }
            late.into_iter().for_each(|v| self.put_over(&new, v));
            self.table.store(new.raw, Release);
            return old.raw;
        }
    }
    /// Takes an entry out. Returns a table that is no longer used. `last`: nobody is likely to bring the key back soon,
    /// so an empty segment does not even keep a small table.
    pub fn remove(&self, hit: &Hit, last: bool) -> Option<u64> {
        let v = hit.slot.load(Relaxed);
        match hit.bucket {
            Some(_) => hit.slot.store(0, Release),
            None => {
                // SAFETY: the writer lock is held; `hit` is not used afterwards.
                let over = unsafe { &mut *self.over.load(Relaxed) };
                over.get_mut(&((v & TAG) as u32)).unwrap().retain(|s| s.load(Relaxed) != v);
            }
        }
        let len = self.len.fetch_sub(1, Relaxed) as usize - 1;
        let t = self.table();
        if len == 0 && (last || t.n > 1) {
            let over = self.over.swap(std::ptr::null_mut(), Relaxed);
            if !over.is_null() {
                // SAFETY: made by `put_over`, and we hold the writer lock.
                drop(unsafe { Box::from_raw(over) });
            }
            return Some(self.table.swap(0, Release));
        }
        if t.n > 8 && len * 3 < t.n as usize { Some(self.rebuild((t.raw >> 48) - 5, None)) } else { None }
    }
    /// All entries. The lock is held.
    pub fn each(&self, mut f: impl FnMut(u64)) {
        let t = self.table();
        (0..t.n as usize)
            .flat_map(|i| t.bucket(i).slot.iter())
            .map(|s| s.load(Relaxed))
            .filter(|&v| v != 0)
            .for_each(&mut f);
        self.over().into_iter().flat_map(|o| o.values().flatten()).for_each(|s| f(s.load(Relaxed)));
    }
    /// Entries whose bits lie in a range that starts at `from` and holds about `want` of them. Returns its end, which is
    /// a multiple of `grain`, or None behind the last one. The lock is held.
    pub fn walk(&self, from: u32, want: usize, grain: u32, mut f: impl FnMut(u64)) -> Option<u32> {
        let (t, len) = (self.table(), self.len.load(Relaxed) as usize);
        let step = if len <= want { t.n as usize } else { (t.n as usize * want).div_ceil(len) };
        let (n, start) = (t.n as usize, t.first(from as u64));
        // At least one grain, or a walk through small buckets would never go on.
        let end = (start + step).max(t.first((from + grain) as u64) + 1).min(n);
        let whole = |x: u64| x - x % grain as u64;
        let to = if end == n { 1 << TAG_BITS } else { whole(((end as u64) << TAG_BITS).div_ceil(n as u64)) };
        let mut look = |b: usize, alt: u64| {
            for s in &t.bucket(b).slot {
                let v = s.load(Relaxed);
                if v != 0 && v & ALT == alt && (from as u64..to).contains(&(v & TAG)) {
                    f(v);
                }
            }
        };
        if (end - start) * (TURNS + 1) >= n {
            (0..n).for_each(|b| {
                look(b, 0);
                look(b, ALT);
            });
        } else {
            (start..end).for_each(|b| look(b, 0));
            // Every bucket of the range has 16 places its entries may have gone to, and some may be the same.
            let mut others: Vec<usize> =
                (start..end).flat_map(|b| (0..TURNS as u64).map(move |j| (b, j))).map(|(b, j)| t.other(b, j)).collect();
            others.sort_unstable();
            others.dedup();
            others.into_iter().for_each(|b| look(b, ALT));
        }
        if let Some(o) = self.over() {
            o.range(from..to.min(u32::MAX as u64) as u32).flat_map(|x| x.1).for_each(|s| f(s.load(Relaxed)));
        }
        if to >> TAG_BITS != 0 { None } else { Some(to as u32) }
    }
    /// Some entry, by chance. The lock is held.
    pub fn random(&self, r: &mut crate::bytes::Rng) -> Option<u64> {
        let t = self.table();
        for _ in 0..64 {
            let v = t.bucket(r.below(t.n as u64) as usize).slot[r.below(SLOTS as u64) as usize].load(Relaxed);
            if v != 0 {
                return Some(v);
            }
        }
        let mut all = vec![];
        self.each(|v| all.push(v));
        if all.is_empty() { None } else { Some(all[r.below(all.len() as u64) as usize]) }
    }
    /// Forgets all entries. Nobody else can reach the segment.
    pub fn clear(&self) {
        // SAFETY: see above.
        unsafe {
            Table::free(self.table.swap(0, Relaxed));
            let o = self.over.swap(std::ptr::null_mut(), Relaxed);
            if !o.is_null() {
                drop(Box::from_raw(o));
            }
        }
        self.len.store(0, Relaxed);
    }
    pub fn footprint(&self) -> usize {
        self.table().bytes()
    }
}
#[inline(always)]
pub fn prefetch(p: *const u8) {
    #[cfg(target_arch = "x86_64")]
    // SAFETY: a hint, any address is allowed.
    unsafe {
        std::arch::x86_64::_mm_prefetch(p as *const i8, std::arch::x86_64::_MM_HINT_T0)
    }
    #[cfg(not(target_arch = "x86_64"))]
    let _ = p;
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::bytes::Rng;
    use std::collections::HashSet;

    #[test]
    fn grows_and_walks() {
        let (all, mut r) = (crate::arena::Zeros::<Segment>::new(1), Rng::new(9));
        let s = &all[0];
        let mut all = vec![];
        for i in 1..60_000u64 {
            let tag = r.next() & TAG;
            all.push(i << 24 | tag);
            if let Some(t) = s.insert(tag, i, false) {
                unsafe { Table::free(t) }
            }
            if i.is_power_of_two() || i % 7919 == 0 {
                let mut seen = HashSet::new();
                s.each(|v| assert!(seen.insert(v & !ALT)));
                assert!(seen.len() == all.len() && all.iter().all(|v| seen.contains(v)));
                for grain in [1, 128] {
                    let (mut from, mut again, mut steps) = (Some(0), HashSet::new(), 0);
                    while let Some(f) = from {
                        from = s.walk(f, 10, grain, |v| assert!(again.insert(v & !ALT)));
                        assert!(from.is_none_or(|to| to > f && to % grain == 0));
                        steps += 1;
                    }
                    assert!(again == seen, "{} {}", again.len(), seen.len());
                    assert!(steps <= i as usize / 3 + 2);
                }
            }
        }
        let t = s.table();
        let fill = all.len() as f64 / (t.n as usize * SLOTS) as f64;
        println!(
            "{} entries, {} buckets, {fill:.3} full, {:.2} bytes each",
            all.len(),
            t.n,
            t.bytes() as f64 / all.len() as f64
        );
        assert!(fill > 0.75);
        // How full a table gets before it grows.
        let (mut fills, mut last) = (vec![], t.n);
        for i in 60_000..160_000u64 {
            if let Some(t) = s.insert(r.next() & TAG, i, false) {
                fills.push(i as f64 / (last as usize * SLOTS) as f64);
                last = s.table().n;
                unsafe { Table::free(t) }
            }
        }
        println!("full when growing: {fills:.3?}");
        assert!(fills.iter().all(|f| *f > 0.85));
    }
}
