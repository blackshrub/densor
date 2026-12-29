//! The index: segments with one lock each, and small leaves that name the records of their keys.
//! A leaf has a tag of 8 bits and a place of 4 bytes for each key, and is hardly larger than its keys need. When a full
//! one cannot grow any more it splits by the next bit of the hash, and a directory leads to the leaves of the segment.
//! The low 22 bits of a hash decide the leaf. A walk goes in the order of these bits, so it survives any growth.
use crate::arena::{Arena, Zero};
use crate::epoch::{wait, wait_aside, wait_aside_after};
use crate::record::Rec;
use crate::steps;
use std::alloc::{Layout, alloc_zeroed, dealloc, handle_alloc_error};
use std::ptr::NonNull;
use std::sync::atomic::{AtomicPtr, AtomicU8, AtomicU32, AtomicU64, Ordering::*, fence};

/// Bits of a hash that lead to a leaf.
pub const TAG_BITS: u32 = 22;
pub const TAG: u64 = (1 << TAG_BITS) - 1;
/// In what a walk hands out, beside the place from bit 24 on: the record holds a pointer to a large object.
pub const HEAPED: u64 = 1 << 23;

/// A leaf of this size splits when it is full: 62 keys in 320 bytes.
const SPLITS: u64 = 13;
/// Only keys that share all 22 bits could ever fill a leaf that cannot split, so that this is never reached.
const MOST_CODE: u64 = 63;
/// Two leaves with so few keys together become one.
const JOINS: usize = 24;

// How the index names a leaf or a directory in 8 bytes: the address, then what follows here.
const CODE: u32 = 48;
const WIDE: u64 = 1 << 54;
const DIR: u64 = 1 << 55;
const DEPTH: u32 = 56;
const ADDRESS: u64 = (1 << CODE) - 1;
const fn depth(word: u64) -> u32 {
    (word >> DEPTH) as u32
}

/// What fits into a leaf of a certain size: first the tags, then a bit for each key with a large value, then the places.
#[derive(Clone, Copy)]
struct Shape {
    bytes: u32,
    keys: u32,
    places: u32,
    /// Behind the places when they need a fifth byte.
    high: u32,
}
/// The sizes go up in the steps of the memory allocator: 16 to 128 bytes, then four for each doubling.
const fn shape(code: usize, wide: bool) -> Shape {
    let bytes = if code < 8 { code * 16 } else { ((4 + (code - 8) % 4) << ((code - 8) / 4 + 1)) * 16 };
    let mut n = bytes / 5;
    loop {
        let places = (n + n.div_ceil(8)).next_multiple_of(4);
        let high = places + n * 4;
        if high + if wide { n } else { 0 } <= bytes {
            return Shape { bytes: bytes as u32, keys: n as u32, places: places as u32, high: high as u32 };
        }
        n -= 1;
    }
}
static SHAPES: [[Shape; MOST_CODE as usize + 1]; 2] = {
    let mut s = [[Shape { bytes: 0, keys: 0, places: 0, high: 0 }; MOST_CODE as usize + 1]; 2];
    let mut i = 1;
    while i <= MOST_CODE as usize {
        s[0][i] = shape(i, false);
        s[1][i] = shape(i, true);
        i += 1;
    }
    s
};
/// The smallest leaf for so many keys.
fn code_for(keys: usize, wide: bool) -> u64 {
    let all = &SHAPES[wide as usize];
    let code = all.iter().position(|s| s.keys as usize >= keys).expect("a leaf with this many keys");
    code as u64
}
/// The tag of a key. 0 is a free place.
#[inline(always)]
fn tag(h: u64) -> u8 {
    ((h >> TAG_BITS) as u8).max(1)
}
fn is_wide(loc: u64) -> bool {
    loc >> 32 != 0
}

#[derive(Clone, Copy)]
struct Leaf {
    word: u64,
    shape: &'static Shape,
}
// SAFETY of all that follows: a leaf is freed only after every reader has moved on, and its shape tells what it holds.
impl Leaf {
    #[inline(always)]
    fn from(word: u64) -> Leaf {
        Leaf { word, shape: &SHAPES[(word & WIDE != 0) as usize][(word >> CODE) as usize & 63] }
    }
    fn new(code: u64, wide: bool) -> Leaf {
        if code == 0 {
            return Leaf::from(0);
        }
        let p = zeros(SHAPES[wide as usize][code as usize].bytes as usize);
        Leaf::from(p | code << CODE | if wide { WIDE } else { 0 })
    }
    #[inline(always)]
    fn at(&self, i: u32) -> *mut u8 {
        ((self.word & ADDRESS) as *mut u8).wrapping_add(i as usize)
    }
    #[inline(always)]
    fn keys(&self) -> usize {
        self.shape.keys as usize
    }
    #[inline(always)]
    fn wide(&self) -> bool {
        self.word & WIDE != 0
    }
    #[inline(always)]
    fn code(&self) -> u64 {
        self.word >> CODE & 63
    }
    #[inline(always)]
    fn tag(&self, i: usize) -> &'static AtomicU8 {
        debug_assert!(i < self.keys());
        unsafe { AtomicU8::from_ptr(self.at(i as u32)) }
    }
    #[inline(always)]
    fn low(&self, i: usize) -> &'static AtomicU32 {
        unsafe { AtomicU32::from_ptr(self.at(self.shape.places + i as u32 * 4) as *mut u32) }
    }
    #[inline(always)]
    fn high(&self, i: usize) -> &'static AtomicU8 {
        unsafe { AtomicU8::from_ptr(self.at(self.shape.high + i as u32)) }
    }
    #[inline(always)]
    fn bits(&self, i: usize) -> &'static AtomicU8 {
        unsafe { AtomicU8::from_ptr(self.at(self.shape.keys + i as u32 / 8)) }
    }
    /// The place of a record. Without the lock a wide one may be put together from two: see `Segment::peek`.
    #[inline(always)]
    fn loc(&self, i: usize) -> u64 {
        let low = self.low(i).load(Acquire) as u64;
        if self.wide() { low | (self.high(i).load(Acquire) as u64) << 32 } else { low }
    }
    #[inline(always)]
    fn heaped(&self, i: usize) -> bool {
        self.bits(i).load(Relaxed) >> (i % 8) & 1 != 0
    }
    /// The lock is held, and for a wide leaf others see it: `Segment::begin` came before.
    #[inline(always)]
    fn set(&self, i: usize, loc: u64, heap: bool) {
        self.low(i).store(loc as u32, Release);
        if self.wide() {
            self.high(i).store((loc >> 32) as u8, Release);
        }
        let b = self.bits(i);
        let (old, bit) = (b.load(Relaxed), 1 << (i % 8));
        let new = if heap { old | bit } else { old & !bit };
        if new != old {
            b.store(new, Relaxed);
        }
    }
    /// Where a tag stands. Tags may change at any time: a place is a hint until the key of its record was compared.
    #[inline(always)]
    fn with(self, tag: u8) -> impl Iterator<Item = usize> {
        let (n, mut next, mut m) = (self.keys(), 0, 0u32);
        std::iter::from_fn(move || {
            while m == 0 {
                if next >= n {
                    return None;
                }
                m = self.sixteen(next, tag);
                if n - next < 16 {
                    m &= (1 << (n - next)) - 1;
                }
                next += 16;
            }
            let i = next - 16 + m.trailing_zeros() as usize;
            m &= m - 1;
            Some(i)
        })
    }
    /// One bit for each of the sixteen tags from `i` on, if it is this one.
    #[cfg(target_arch = "x86_64")]
    #[inline(always)]
    fn sixteen(&self, i: usize, tag: u8) -> u32 {
        use std::arch::x86_64::*;
        // SAFETY: the size of a leaf is a multiple of 16, and so is its address. Volatile reads stay where they are.
        unsafe {
            let all = (self.at(i as u32) as *const __m128i).read_volatile();
            let m = _mm_movemask_epi8(_mm_cmpeq_epi8(all, _mm_set1_epi8(tag as i8))) as u32;
            fence(Acquire);
            m
        }
    }
    #[cfg(not(target_arch = "x86_64"))]
    #[inline(always)]
    fn sixteen(&self, i: usize, tag: u8) -> u32 {
        const LOW: u64 = 0x7F7F_7F7F_7F7F_7F7F;
        let eight = |i: usize| {
            // SAFETY: as above.
            let x = unsafe { AtomicU64::from_ptr(self.at(i as u32) as *mut u64) }.load(Acquire).to_le();
            let x = x ^ tag as u64 * 0x0101_0101_0101_0101;
            // The top bit of each byte that is zero now, and of no other.
            let zero = !((x & LOW) + LOW | x | LOW);
            ((zero >> 7).wrapping_mul(0x0102_0408_1020_4080) >> 56) as u32
        };
        eight(i) | eight(i + 8) << 8
    }
    /// The places in use. The lock is held.
    #[inline(always)]
    fn used(self) -> impl Iterator<Item = usize> {
        (0..self.keys()).filter(move |&i| self.tag(i).load(Relaxed) != 0)
    }
    fn count(self) -> usize {
        self.keys() - self.with(0).count()
    }
    /// Puts a key into a leaf that nobody else sees yet and that has room.
    fn add(&self, i: usize, tag: u8, loc: u64, heap: bool) {
        self.set(i, loc, heap);
        self.tag(i).store(tag, Relaxed);
    }
    /// The same keys in a leaf of another size.
    fn copy(self, code: u64, wide: bool) -> Leaf {
        let new = Leaf::new(code, wide);
        self.used().enumerate().for_each(|(i, x)| new.add(i, self.tag(x).load(Relaxed), self.loc(x), self.heaped(x)));
        new
    }
    #[inline(always)]
    fn entry(&self, i: usize) -> u64 {
        self.loc(i) << 24 | if self.heaped(i) { HEAPED } else { 0 }
    }
}
fn zeros(bytes: usize) -> u64 {
    let l = Layout::from_size_align(bytes, 16).unwrap();
    // SAFETY: the size is not 0, and zeros are an empty leaf or directory.
    let p = unsafe { alloc_zeroed(l) };
    if p.is_null() {
        handle_alloc_error(l)
    }
    p as u64
}
/// The leaves of a segment with more than one: each stands there as often as it has parts of the hashes.
#[inline(always)]
fn entries(dir: u64) -> &'static [AtomicU64] {
    // SAFETY: as for a leaf.
    unsafe { std::slice::from_raw_parts((dir & ADDRESS) as *const AtomicU64, 1 << depth(dir)) }
}
fn new_dir(depth: u32) -> u64 {
    zeros(8 << depth) | DIR | (depth as u64) << DEPTH
}
fn bytes_of(word: u64) -> usize {
    if word & DIR != 0 { 8 << depth(word) } else { Leaf::from(word).shape.bytes as usize }
}
/// Frees a leaf or a directory, but not what a directory leads to.
/// # Safety
/// Nobody can still read it.
pub unsafe fn free(word: u64) {
    let n = bytes_of(word);
    if n != 0 {
        unsafe { dealloc((word & ADDRESS) as *mut u8, Layout::from_size_align(n, 16).unwrap()) }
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
    /// 0, a leaf, or a directory.
    table: AtomicU64,
    /// Odd while a value is overwritten.
    ver: AtomicU64,
    pub len: AtomicU32,
    /// Snapshot this segment was last kept for.
    pub kept: AtomicU32,
    pub keep: AtomicPtr<crate::snap::Kept>,
    /// Memory of the leaves and the directory.
    bytes: AtomicU32,
    /// Leaves that need the whole depth of the directory. Without one it can be half as long.
    deepest: AtomicU32,
}
// SAFETY: zeros are an empty segment.
unsafe impl Zero for Segment {}

/// A key of the index that was found under the lock.
#[derive(Clone, Copy)]
pub struct Hit<'a> {
    seg: &'a Segment,
    leaf: Leaf,
    i: usize,
    h: u64,
    pub rec: Rec,
}
impl Hit<'_> {
    /// Runs `f`, which overwrites a part of the record, so that readers without a lock notice.
    #[inline(always)]
    pub fn overwrite(&self, f: impl FnOnce()) {
        self.seg.begin();
        f();
        self.seg.end();
    }
    #[inline(always)]
    pub fn loc(&self) -> u64 {
        self.leaf.loc(self.i)
    }
    /// Points the index to another record of the same key. Returns a leaf that is no longer used.
    #[inline(always)]
    #[must_use]
    pub fn set(&self, loc: u64, heap: bool) -> Option<u64> {
        if !self.leaf.wide() {
            if is_wide(loc) {
                return Some(self.widen(loc, heap));
            }
            self.leaf.set(self.i, loc, heap);
        } else {
            self.overwrite(|| self.leaf.set(self.i, loc, heap));
        }
        None
    }
    #[cold]
    fn widen(&self, loc: u64, heap: bool) -> u64 {
        let all: Vec<usize> = self.leaf.used().collect();
        let new = self.leaf.copy(code_for(all.len(), true), true);
        new.set(all.iter().position(|&i| i == self.i).unwrap(), loc, heap);
        self.seg.show(self.h, new);
        self.leaf.word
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
            // Others that wait say so once more.
            wait_aside_after(&mut n, || self.waits_no_more());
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
    // Only the holder of the lock changes `ver`.
    #[inline(always)]
    fn begin(&self) {
        self.ver.store(self.ver.load(Relaxed) + 1, Relaxed);
        fence(Release);
    }
    #[inline(always)]
    fn end(&self) {
        self.ver.store(self.ver.load(Relaxed) + 1, Release);
    }
    #[inline(always)]
    fn leaf(&self, h: u64) -> Leaf {
        let t = self.table.load(Acquire);
        Leaf::from(if t & DIR != 0 { entries(t)[(h & TAG) as usize >> (TAG_BITS - depth(t))].load(Acquire) } else { t })
    }
    /// Asks the processor to fetch the leaf of a key, or what leads to it. True when `prefetch_leaf` and then
    /// `prefetch_place` shall follow, each a moment later.
    #[inline(always)]
    pub fn prefetch(&self, h: u64) -> bool {
        let t = self.table.load(Acquire);
        if t & DIR != 0 {
            prefetch(&entries(t)[(h & TAG) as usize >> (TAG_BITS - depth(t))] as *const _ as *const u8);
            return true;
        }
        let l = Leaf::from(t);
        prefetch(l.at(0));
        prefetch(l.at(64));
        l.shape.bytes > 128
    }
    #[inline(always)]
    pub fn prefetch_leaf(&self, h: u64) {
        let l = self.leaf(h);
        prefetch(l.at(0));
        prefetch(l.at(64));
    }
    /// The part of a large leaf where the place of the record stands.
    #[inline(always)]
    pub fn prefetch_place(&self, h: u64) {
        let l = self.leaf(h);
        if l.shape.bytes > 128
            && let Some(i) = l.with(tag(h)).next()
        {
            prefetch(l.at(l.shape.places + i as u32 * 4));
            if l.wide() {
                prefetch(l.at(l.shape.high + i as u32));
            }
        }
    }
    /// Asks the processor to fetch the record of a key.
    #[inline(always)]
    pub fn prefetch_record(&self, a: &Arena, h: u64) {
        let l = self.leaf(h);
        if let Some(i) = l.with(tag(h)).next() {
            let p = a.at(l.loc(i) as usize * 2);
            prefetch(p);
            prefetch(p.wrapping_add(64));
        }
    }
    /// Reads without a lock. `f` may run more than once, only its last result counts. It must copy the value of a
    /// string with `racy_copy`, everything else in a record never changes.
    #[inline(always)]
    pub fn peek<R>(&self, a: &Arena, h: u64, key: &[u8], mut f: impl FnMut(&Rec) -> R) -> Option<R> {
        let mut n = 0;
        'again: loop {
            let w = self.word.load(Acquire);
            if w & HIDDEN != 0 {
                wait_aside(&mut n);
                continue;
            }
            let v = self.ver.load(Acquire);
            if v & 1 == 1 {
                wait(&mut n);
                continue;
            }
            let same = || {
                fence(Acquire);
                self.ver.load(Relaxed) == v && (self.word.load(Relaxed) ^ w) < HIDDEN
            };
            let l = self.leaf(h);
            for i in l.with(tag(h)) {
                let loc = l.loc(i);
                // One half of a wide place may be older than the other.
                if l.wide() && !same() {
                    continue 'again;
                }
                // SAFETY: a leaf names complete records, and blocks are reused only after every reader has moved on.
                let r = unsafe { Rec::read(a.at(loc as usize * 2)) };
                if r.is(key) {
                    let r = f(&r);
                    if same() {
                        return Some(r);
                    }
                    continue 'again;
                }
            }
            fence(Acquire);
            if (self.word.load(Relaxed) ^ w) < HIDDEN {
                return None;
            }
        }
    }
    /// Finds a key. The lock is held.
    #[inline(always)]
    pub fn find(&self, a: &Arena, h: u64, key: &[u8]) -> Option<Hit<'_>> {
        let leaf = self.leaf(h);
        for i in leaf.with(tag(h)) {
            // SAFETY: as in `peek`.
            let rec = unsafe { Rec::read(a.at(leaf.loc(i) as usize * 2)) };
            if rec.is(key) {
                return Some(Hit { seg: self, leaf, i, h, rec });
            }
        }
        None
    }
    /// The key of the record at `loc`, if the index still points there.
    pub fn find_loc(&self, a: &Arena, h: u64, loc: u64) -> Option<Hit<'_>> {
        let leaf = self.leaf(h);
        let i = leaf.with(tag(h)).find(|&i| leaf.loc(i) == loc)?;
        // SAFETY: as in `peek`.
        Some(Hit { seg: self, leaf, i, h, rec: unsafe { Rec::read(a.at(loc as usize * 2)) } })
    }
    /// Places of large values whose keys share the tag of `h`: almost always one.
    pub fn heaped(&self, h: u64, f: impl FnMut(u64)) {
        let l = self.leaf(h);
        l.with(tag(h)).filter(|&i| l.heaped(i)).map(|i| l.loc(i)).for_each(f);
    }
    /// The places of all large values. Needs a lock.
    pub fn large(&self, mut f: impl FnMut(u64)) {
        self.leaves(|l| {
            let any = (0..l.keys()).step_by(8).any(|i| l.bits(i).load(Relaxed) != 0);
            if any {
                l.used().filter(|&i| l.heaped(i)).for_each(|i| f(l.loc(i)))
            }
        });
    }
    fn leaves(&self, mut f: impl FnMut(Leaf)) {
        let t = self.table.load(Acquire);
        if t & DIR == 0 {
            return f(Leaf::from(t));
        }
        let (all, mut i) = (entries(t), 0);
        while i < all.len() {
            let w = all[i].load(Relaxed);
            f(Leaf::from(w));
            i += 1 << (depth(t) - depth(w));
        }
    }
    /// The words that name the leaf of a key.
    fn names(&self, h: u64) -> &[AtomicU64] {
        let t = self.table.load(Relaxed);
        if t & DIR == 0 {
            return std::slice::from_ref(&self.table);
        }
        let (all, i) = (entries(t), (h & TAG) as usize >> (TAG_BITS - depth(t)));
        let n = 1 << (depth(t) - depth(all[i].load(Relaxed)));
        &all[i & !(n - 1)..][..n]
    }
    /// Puts another leaf in the place of the one that a key has now.
    fn show(&self, h: u64, new: Leaf) {
        let all = self.names(h);
        let old = all[0].load(Relaxed);
        all.iter().for_each(|x| x.store(new.word | old & !0 << DEPTH, Release));
        self.weigh(bytes_of(new.word), bytes_of(old));
    }
    fn weigh(&self, more: usize, less: usize) {
        self.bytes.store(self.bytes.load(Relaxed).wrapping_add(more as u32).wrapping_sub(less as u32), Relaxed);
    }
    /// Adds a key that is not there. `hash` tells the hash of a record, and `gone` gets what is no longer used.
    pub fn insert(&self, h: u64, loc: u64, heap: bool, mut hash: impl FnMut(u64) -> u64, mut gone: impl FnMut(u64)) {
        self.len.fetch_add(1, Relaxed);
        loop {
            let l = self.leaf(h);
            let fits = l.wide() || !is_wide(loc);
            if let Some(i) = l.with(0).next().filter(|_| fits) {
                // Whoever still knows the key that was here before may read the place in this moment.
                if l.wide() {
                    self.begin();
                }
                l.set(i, loc, heap);
                l.tag(i).store(tag(h), Release);
                if l.wide() {
                    self.end();
                }
                return;
            }
            if l.code() < SPLITS || !fits || depth(l.word) == TAG_BITS {
                let wide = l.wide() || !fits;
                self.show(h, l.copy(code_for(l.count() + 1, wide), wide));
                gone(l.word);
            } else {
                self.split(h, l, &mut hash, &mut gone);
            }
        }
    }
    /// Makes two leaves of one, by the next bit of the hashes.
    #[cold]
    fn split(&self, h: u64, l: Leaf, hash: &mut impl FnMut(u64) -> u64, gone: &mut impl FnMut(u64)) {
        let d = depth(l.word);
        let bit = 1 << (TAG_BITS - 1 - d);
        let (mut parts, mut n) = ([(0, 0, false); 2 * 64].to_vec(), [0; 2]);
        for i in l.used() {
            let side = (hash(l.loc(i)) & bit != 0) as usize;
            parts[side * 64 + n[side]] = (l.tag(i).load(Relaxed), l.loc(i), l.heaped(i));
            n[side] += 1;
        }
        let deeper = (d as u64 + 1) << DEPTH;
        let two = [0, 1].map(|side| {
            // With room for the key that comes.
            let new = Leaf::new(code_for(n[side] + 1, l.wide()), l.wide());
            let all = parts[side * 64..][..n[side]].iter().enumerate();
            all.for_each(|(i, &(tag, loc, heap))| new.add(i, tag, loc, heap));
            self.weigh(new.shape.bytes as usize, 0);
            new.word | deeper
        });
        let t = self.table.load(Relaxed);
        let k = if t & DIR == 0 { 0 } else { depth(t) };
        if d < k {
            let all = self.names(h);
            let half = all.len() / 2;
            all.iter().enumerate().for_each(|(i, x)| x.store(two[i / half], Release));
            if d + 1 == k {
                self.deepest.fetch_add(2, Relaxed);
            }
        } else {
            let new = new_dir(k + 1);
            for (i, x) in entries(new).iter().enumerate() {
                x.store(if t & DIR == 0 { 0 } else { entries(t)[i / 2].load(Relaxed) }, Relaxed);
            }
            let at = if k == 0 { 0 } else { (h & TAG) as usize >> (TAG_BITS - k) };
            (0..2).for_each(|i| entries(new)[at * 2 + i].store(two[i], Relaxed));
            self.deepest.store(2, Relaxed);
            self.table.store(new, Release);
            self.weigh(bytes_of(new), 0);
            if t & DIR != 0 {
                self.weigh(0, bytes_of(t));
                gone(t);
            }
        }
        self.weigh(0, bytes_of(l.word));
        gone(l.word);
    }
    /// Takes a key out. `last`: nobody is likely to bring the key back soon, so an empty segment does not even keep a
    /// small leaf. `gone` gets what is no longer used.
    pub fn remove(&self, hit: &Hit, last: bool, mut gone: impl FnMut(u64)) {
        let l = hit.leaf;
        l.tag(hit.i).store(0, Release);
        if self.len.fetch_sub(1, Relaxed) == 1 {
            let t = self.table.load(Relaxed);
            if last || t & DIR != 0 || l.code() > 2 {
                self.table.store(0, Release);
                self.bytes.store(0, Relaxed);
                self.deepest.store(0, Relaxed);
                Self::parts(t, gone);
            }
            return;
        }
        let n = l.count();
        let small = |keys: usize| keys <= SHAPES[l.wide() as usize][l.code().saturating_sub(3) as usize].keys as usize;
        if !small(n) {
            return;
        }
        if depth(l.word) > 0 {
            self.join(hit.h, &mut gone);
        }
        let l = self.leaf(hit.h);
        let n = l.count();
        let code = if n == 0 { 0 } else { code_for(n + 1, l.wide()) };
        if code < l.code() {
            self.show(hit.h, l.copy(code, l.wide()));
            gone(l.word);
        }
    }
    /// Joins the leaf of a key with the other half of what it once was, as long as both have few keys.
    #[cold]
    fn join(&self, h: u64, gone: &mut impl FnMut(u64)) {
        loop {
            let l = self.leaf(h);
            let d = depth(l.word);
            if d == 0 {
                return;
            }
            let bit = 1 << (TAG_BITS - d);
            let o = self.leaf(h ^ bit);
            let n = l.count() + o.count();
            if depth(o.word) != d || n > JOINS {
                return;
            }
            let wide = l.wide() || o.wide();
            let new = Leaf::new(if n == 0 { 0 } else { code_for(n + 1, wide) }, wide);
            let all = l.used().map(|i| (l, i)).chain(o.used().map(|i| (o, i)));
            all.enumerate().for_each(|(to, (l, i))| new.add(to, l.tag(i).load(Relaxed), l.loc(i), l.heaped(i)));
            let word = new.word | (d as u64 - 1) << DEPTH;
            self.names(h).iter().chain(self.names(h ^ bit)).for_each(|x| x.store(word, Release));
            self.weigh(bytes_of(new.word), bytes_of(l.word) + bytes_of(o.word));
            gone(l.word);
            gone(o.word);
            let t = self.table.load(Relaxed);
            if d == depth(t) && self.deepest.fetch_sub(2, Relaxed) == 2 {
                self.halve(t, gone);
            }
        }
    }
    /// Moves the leaves that lie badly. `place` gives the new room for the one at an address, if there is a better one.
    /// Returns how many went, and how many lie well.
    pub fn gather(
        &self,
        mut place: impl FnMut(*const u8, usize) -> Option<NonNull<u8>>,
        mut gone: impl FnMut(u64),
    ) -> (u64, u64) {
        let (mut old, mut n) = (vec![], 0);
        let mut better = |w: u64| {
            let bytes = bytes_of(w);
            if bytes == 0 {
                return None;
            }
            n += 1;
            let p = place((w & ADDRESS) as *const u8, bytes)?;
            // SAFETY: the new room has as many bytes and nobody else knows it. The lock keeps the old one as it is.
            unsafe { std::ptr::copy_nonoverlapping((w & ADDRESS) as *const u8, p.as_ptr(), bytes) };
            old.push(w);
            Some(w & !ADDRESS | p.as_ptr() as u64)
        };
        let t = self.table.load(Relaxed);
        if t & DIR != 0 {
            let (all, mut i) = (entries(t), 0);
            while i < all.len() {
                let w = all[i].load(Relaxed);
                let next = i + (1 << (depth(t) - depth(w)));
                if let Some(new) = better(w) {
                    all[i..next].iter().for_each(|x| x.store(new, Release));
                }
                i = next;
            }
        }
        if let Some(new) = better(t) {
            self.table.store(new, Release);
        }
        let moved = old.len() as u64;
        old.into_iter().for_each(&mut gone);
        (moved, n - moved)
    }
    fn halve(&self, mut t: u64, gone: &mut impl FnMut(u64)) {
        while self.deepest.load(Relaxed) == 0 {
            let (all, k) = (entries(t), depth(t) - 1);
            let (new, mut n) = (if k == 0 { all[0].load(Relaxed) } else { new_dir(k) }, 0);
            if k != 0 {
                for (i, x) in entries(new).iter().enumerate() {
                    let w = all[i * 2].load(Relaxed);
                    n += (depth(w) == k) as u32;
                    x.store(w, Relaxed);
                }
                self.weigh(bytes_of(new), 0);
            }
            self.weigh(0, bytes_of(t));
            self.table.store(new, Release);
            gone(t);
            if k == 0 {
                return;
            }
            self.deepest.store(n, Relaxed);
            t = new;
        }
    }
    /// Hands out all that a table consists of.
    fn parts(t: u64, mut gone: impl FnMut(u64)) {
        if t & DIR != 0 {
            let (all, mut i) = (entries(t), 0);
            while i < all.len() {
                let w = all[i].load(Relaxed);
                i += 1 << (depth(t) - depth(w));
                gone(w);
            }
        }
        gone(t);
    }
    /// All keys: the place of the record from bit 24 on, and `HEAPED`. The lock is held.
    pub fn each(&self, mut f: impl FnMut(u64)) {
        self.leaves(|l| l.used().for_each(|i| f(l.entry(i))));
    }
    /// Keys whose 22 bits lie in a range that starts at `from` and holds about `want` of them. Returns its end, which is
    /// a multiple of `grain`, or None behind the last one. The lock is held.
    pub fn walk(
        &self,
        from: u32,
        want: usize,
        grain: u32,
        mut hash: impl FnMut(u64) -> u64,
        mut f: impl FnMut(u64),
    ) -> Option<u32> {
        let (mut at, mut seen, grain) = (from as u64, 0, grain as u64);
        while at >> TAG_BITS == 0 {
            if seen >= want && at % grain == 0 {
                return Some(at as u32);
            }
            let l = self.leaf(at);
            let wide = 1 << (TAG_BITS - depth(l.word));
            let (start, n) = (at & !(wide - 1), l.count() as u64);
            let end = start + wide;
            // Up to twice as many as wanted are fine. Beyond that only a part of the leaf is walked.
            let part = (want.saturating_sub(seen) as u64 * wide).div_ceil(n.max(1)).max(1).next_multiple_of(grain);
            let to = if part * 2 >= end - at { end } else { (at + part).next_multiple_of(grain).min(end) };
            for i in l.used() {
                if to - at == wide || (at..to).contains(&(hash(l.loc(i)) & TAG)) {
                    f(l.entry(i));
                    seen += 1;
                }
            }
            at = to;
        }
        None
    }
    /// Some key, by chance. The lock is held.
    pub fn random(&self, r: &mut crate::bytes::Rng) -> Option<u64> {
        let t = self.table.load(Relaxed);
        for _ in 0..256 {
            // Every place of every leaf is as likely as any other.
            let (l, most) = if t & DIR == 0 {
                (Leaf::from(t), 1)
            } else {
                let i = r.below(1 << depth(t)) as usize;
                let w = entries(t)[i].load(Relaxed);
                if i % (1 << (depth(t) - depth(w))) != 0 {
                    continue;
                }
                (Leaf::from(w), 64)
            };
            let i = r.below(l.keys().max(most) as u64) as usize;
            if i < l.keys() && l.tag(i).load(Relaxed) != 0 {
                return Some(l.entry(i));
            }
        }
        let mut all = vec![];
        self.each(|v| all.push(v));
        if all.is_empty() { None } else { Some(all[r.below(all.len() as u64) as usize]) }
    }
    /// Forgets all keys. Nobody else can reach the segment.
    pub fn clear(&self) {
        // SAFETY: see above.
        Self::parts(self.table.swap(0, Relaxed), |w| unsafe { free(w) });
        [&self.len, &self.bytes, &self.deepest].iter().for_each(|x| x.store(0, Relaxed));
    }
    pub fn footprint(&self) -> usize {
        self.bytes.load(Relaxed) as usize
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
    use crate::record::{Head, KeyCode, racy_copy, write};
    use std::collections::HashSet;
    use std::sync::atomic::AtomicBool;

    fn one() -> crate::arena::Zeros<Segment> {
        crate::arena::Zeros::new(1)
    }
    fn drop_all(old: &mut Vec<u64>) {
        // SAFETY: the test has no other readers.
        old.drain(..).for_each(|w| unsafe { free(w) });
    }
    /// What the segment says of itself is true.
    fn check(s: &Segment) {
        let (t, mut bytes, mut keys, mut deepest) = (s.table.load(Relaxed), 0, 0, 0);
        Segment::parts(t, |w| {
            bytes += bytes_of(w);
            if w & DIR == 0 {
                keys += Leaf::from(w).count();
                deepest += (t & DIR != 0 && depth(w) == depth(t)) as u32;
            }
        });
        assert_eq!((bytes, keys), (s.footprint(), s.len.load(Relaxed) as usize));
        assert_eq!(deepest, s.deepest.load(Relaxed));
        assert!(t & DIR == 0 || deepest > 0);
    }

    #[test]
    fn grows_walks_and_shrinks() {
        let (all, mut r, mut old) = (one(), Rng::new(9), vec![]);
        let s = &all[0];
        let mut hashes = vec![0];
        let look = |s: &Segment, hashes: &[u64], from: usize| {
            check(s);
            let mut seen = HashSet::new();
            s.each(|v| assert!(seen.insert(v >> 24) && v & (HEAPED - 1) == 0));
            assert!(seen.len() == hashes.len() - from && (from..hashes.len()).all(|i| seen.contains(&(i as u64))));
            for (grain, want) in [(1, 10), (128, 10), (128, 1000)] {
                let (mut at, mut again, mut steps, mut most) = (Some(0), HashSet::new(), 0, 0);
                while let Some(f) = at {
                    let (hash, before) = (|loc: u64| hashes[loc as usize], again.len());
                    let to = s.walk(f, want, grain, hash, |v| assert!(again.insert(v >> 24)));
                    assert!(to.is_none_or(|to| to > f && to % grain == 0));
                    most = most.max(again.len() - before);
                    (at, steps) = (to, steps + 1);
                }
                assert!(again == seen, "{} {}", again.len(), seen.len());
                assert!(steps <= seen.len() / 4 + 2 && most <= want * 3 + 40, "{steps} {most} {}", seen.len());
            }
        };
        let (mut fill, mut sizes) = (0.0, vec![]);
        for i in 1..60_000u64 {
            hashes.push(r.next());
            s.insert(hashes[i as usize], i, i % 5 == 0, |loc| hashes[loc as usize], |w| old.push(w));
            drop_all(&mut old);
            if [15, 30, 60, 150, 1500, 15_000, 59_999].contains(&i) {
                fill = s.footprint() as f64 / i as f64;
                sizes.push((i, fill));
            }
            if i.is_power_of_two() || i % 7919 == 0 {
                s.each(|v| assert_eq!(v & HEAPED != 0, (v >> 24) % 5 == 0));
                let mut n = 0;
                s.large(|loc| n += (loc % 5 == 0) as u64);
                assert_eq!(n, i / 5);
            }
        }
        println!("bytes for each key: {sizes:.2?}");
        assert!(fill < 6.2);
        let t = one();
        for i in 1..5000 {
            t[0].insert(hashes[i], i as u64, false, |loc| hashes[loc as usize], |w| old.push(w));
            if i.is_power_of_two() || i % 991 == 0 {
                look(&t[0], &hashes[..=i], 1);
            }
        }
        drop_all(&mut old);
        let mut counts = vec![0; 5000];
        (0..500_000).for_each(|_| counts[(t[0].random(&mut r).unwrap() >> 24) as usize] += 1);
        assert!(counts[1..].iter().all(|n| (40..200).contains(n)), "{:?}", counts[1..].iter().max());
        for i in 1..5000 {
            let leaf = t[0].leaf(hashes[i]);
            let at = leaf.with(tag(hashes[i])).find(|&x| leaf.loc(x) == i as u64).unwrap();
            // SAFETY: nobody looks at the record.
            let hit = Hit { seg: &t[0], leaf, i: at, h: hashes[i], rec: unsafe { std::mem::zeroed() } };
            t[0].remove(&hit, i % 2 == 0, |w| old.push(w));
            drop_all(&mut old);
            if i.is_power_of_two() || i % 397 == 0 || i > 4900 {
                look(&t[0], &hashes[..5000], i + 1);
                assert!(t[0].footprint() <= 32 + (4999 - i) * 14, "{} for {}", t[0].footprint(), 4999 - i);
            }
        }
        s.clear();
        t[0].clear();
        check(s);
    }

    /// Readers without a lock always find what is there, and never half of something, whatever form the leaves take.
    #[test]
    fn readers_see_whole_records() {
        const KEYS: usize = 700;
        let (a, all, stop) = (Arena::new(), one(), AtomicBool::new(false));
        let s = &all[0];
        let hash =
            |k: u64| (k + 1).wrapping_mul(0x9E37_79B9_7F4A_7C15).rotate_left(29).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        // Below and above 8 GB: places of four and of five bytes.
        let base = |high: bool| if high { 9usize << 30 } else { 2 };
        let rounds = 400_000;
        std::thread::scope(|t| {
            for id in 0..3 {
                let (a, stop) = (&a, &stop);
                t.spawn(move || {
                    let (mut r, mut newest, mut n) = (Rng::new(id), vec![0u64; KEYS], 0u64);
                    while !stop.load(Relaxed) {
                        let k = r.below(KEYS as u64);
                        let v = s.peek(a, hash(k), format!("key:{k}").as_bytes(), |r| {
                            let mut b = [0u8; 16];
                            // SAFETY: every value has 16 bytes.
                            unsafe { racy_copy(r.val_ptr(), b.as_mut_ptr(), 16) };
                            (
                                u64::from_le_bytes(b[..8].try_into().unwrap()),
                                u64::from_le_bytes(b[8..].try_into().unwrap()),
                            )
                        });
                        let Some((x, y)) = v else {
                            // The even ones are never taken away.
                            assert!(k % 2 == 1 || newest[k as usize] == 0, "key {k} is gone");
                            continue;
                        };
                        assert!(x == y && x % KEYS as u64 == k && x >= newest[k as usize], "{x} {y} for {k}");
                        newest[k as usize] = x;
                        n += 1;
                    }
                    assert!(n > 1000);
                });
            }
            let (mut r, mut at, mut old, mut has) = (Rng::new(7), [0usize; 2], vec![], HashSet::new());
            for i in 0..rounds {
                // Now and then all want places above 8 GB, and now and then most keys go.
                let (high, k) = (i / 5000 % 3 == 1, r.below(KEYS as u64));
                let (key, h, x) = (format!("key:{k}"), hash(k), (i + 1) * KEYS as u64 + k);
                let val = [x.to_le_bytes(), x.to_le_bytes()].concat();
                s.lock(false);
                let hit = s.find(&a, h, key.as_bytes());
                assert_eq!(hit.is_some(), has.contains(&k));
                let write = |at: &mut [usize; 2]| {
                    let p = base(high) + at[high as usize];
                    let code = KeyCode::new(key.as_bytes());
                    let head = Head::new(0, &code, 0, val.len());
                    // SAFETY: nobody else writes here.
                    at[high as usize] += unsafe { write(a.at(p), &head, 0, &code, key.as_bytes(), 0, &[&val]) };
                    p as u64 / 2
                };
                let rec = |loc: u64| {
                    let mut b = vec![];
                    // SAFETY: a leaf names it.
                    unsafe { Rec::read(a.at(loc as usize * 2)) }.put_key(&mut b);
                    hash(std::str::from_utf8(&b[4..]).unwrap().parse().unwrap())
                };
                match hit {
                    // SAFETY: we hold the lock.
                    Some(hit) if r.below(2) == 0 => {
                        hit.overwrite(|| unsafe { racy_copy(val.as_ptr(), hit.rec.val_ptr() as *mut u8, 16) })
                    }
                    Some(hit) if k % 2 == 1 && (r.below(4) == 0 || i / 20_000 % 2 == 1) => {
                        s.remove(&hit, false, |w| old.push(w));
                        has.remove(&k);
                    }
                    Some(hit) => old.extend(hit.set(write(&mut at), false)),
                    None => {
                        s.insert(h, write(&mut at), false, rec, |w| old.push(w));
                        has.insert(k);
                    }
                }
                s.unlock(false);
                if i % 997 == 0 {
                    check(s);
                    let mut seen = 0;
                    s.each(|_| seen += 1);
                    assert_eq!(seen, has.len());
                }
            }
            stop.store(true, Relaxed);
            println!("{} old leaves", old.len());
            assert!(old.len() > 100);
        });
        s.clear();
    }
}
