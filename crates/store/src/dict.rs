//! Large sets and hashes: buckets of packed entries that split one at a time (linear hashing). There is no pointer and
//! no header per entry, and a copy for a snapshot shares every bucket until it is changed.
use crate::bytes::{Item, Rng, get_score, get_var, skip_item};
use crate::chunk::{Chunk, TIMED};
use crate::epoch::{filled, worked};
use std::marker::PhantomData;
use std::sync::Arc;
use std::sync::atomic::{AtomicU32, Ordering::Relaxed};

const PAGE: usize = 64;
/// A bucket is split when buckets hold more than this on average.
const BYTES: u64 = 768;
const ENTRIES: u64 = 64;

/// What an entry looks like: a key, and what follows it.
pub trait Shape: Copy + Send + Sync + 'static {
    fn hash(b: &[u8], at: usize) -> u32;
    fn end(b: &[u8], at: usize, timed: bool) -> usize;
}
/// Members of a set.
#[derive(Clone, Copy, Debug)]
pub struct Keys;
impl Shape for Keys {
    fn hash(b: &[u8], mut at: usize) -> u32 {
        Item::read(b, &mut at).hash()
    }
    #[inline(always)]
    fn end(b: &[u8], mut at: usize, _: bool) -> usize {
        skip_item(b, &mut at);
        at
    }
}
/// Fields of a hash: field, value, and an expiry in pieces marked with `TIMED`.
#[derive(Clone, Copy, Debug)]
pub struct Pairs;
impl Shape for Pairs {
    fn hash(b: &[u8], mut at: usize) -> u32 {
        Item::read(b, &mut at).hash()
    }
    #[inline(always)]
    fn end(b: &[u8], mut at: usize, timed: bool) -> usize {
        skip_item(b, &mut at);
        skip_item(b, &mut at);
        if timed {
            get_var(b, &mut at);
        }
        at
    }
}
/// Index of a sorted set: hash of the member, score. The member itself lives in the sorted pieces only.
#[derive(Clone, Copy, Debug)]
pub struct Scores;
impl Shape for Scores {
    fn hash(b: &[u8], at: usize) -> u32 {
        u32::from_le_bytes(b[at..at + 4].try_into().unwrap())
    }
    #[inline(always)]
    fn end(b: &[u8], at: usize, _: bool) -> usize {
        let mut at = at + 4;
        get_score(b, &mut at);
        at
    }
}

/// Where an entry lies: start of the key, start of what follows, end.
#[derive(Clone, Copy, Debug)]
pub struct Found {
    pub at: usize,
    pub rest: usize,
    pub end: usize,
}
/// Finds a key among entries that start at `at`.
#[inline]
pub fn find<S: Shape>(b: &[u8], mut at: usize, timed: bool, k: &Item) -> Option<Found> {
    let (want, body) = match k {
        Item::Int(n) => (n << 1 | 1, &[][..]),
        Item::Str(s) => ((s.len() as u64) << 1, *s),
    };
    while at < b.len() {
        let start = at;
        let v = get_var(b, &mut at);
        if v == want && b[at..].starts_with(body) {
            return Some(Found { at: start, rest: at + body.len(), end: S::end(b, start, timed) });
        }
        at = S::end(b, start, timed);
    }
    None
}

type Page = Vec<Option<Chunk>>;
pub struct Dict<S: Shape> {
    pages: Vec<Arc<Page>>,
    buckets: usize,
    len: u64,
    bytes: u64,
    /// No bucket holds more entries than this.
    most: AtomicU32,
    /// How the type is reported to clients, see `Map::enc`.
    pub enc: u8,
    /// No field expires before this moment.
    pub min_exp: u64,
    /// The background pass was asked to look at it.
    pub asked: bool,
    shape: PhantomData<S>,
}
impl<S: Shape> Clone for Dict<S> {
    fn clone(&self) -> Self {
        let most = AtomicU32::new(self.most.load(Relaxed));
        Dict { pages: self.pages.clone(), most, shape: PhantomData, ..*self }
    }
}
impl<S: Shape> Default for Dict<S> {
    fn default() -> Self {
        Self::new()
    }
}

impl<S: Shape> Dict<S> {
    pub fn new() -> Self {
        let (pages, most) = (vec![Arc::new(vec![None])], AtomicU32::new(1));
        Dict { pages, buckets: 1, len: 0, bytes: 0, most, enc: 0, min_exp: u64::MAX, asked: false, shape: PhantomData }
    }
    /// A table of `n` different entries that lie one behind the other, none with an expiry. That is much faster than
    /// adding one after the other.
    pub fn of(b: &[u8], n: usize) -> Self {
        let buckets = (b.len() as u64).div_ceil(BYTES).max((n as u64).div_ceil(ENTRIES)).min(n as u64).max(1) as usize;
        let mut d = Dict { pages: vec![], buckets, len: n as u64, bytes: b.len() as u64, ..Self::new() };
        // Entries and bytes of each bucket first, and where each entry goes.
        let (mut sizes, mut to, mut at) = (filled((0u32, 0usize), buckets), Vec::with_capacity(n), 0);
        while at < b.len() {
            let (i, end) = (d.index(S::hash(b, at)), S::end(b, at, false));
            sizes[i].0 += 1;
            sizes[i].1 += end - at;
            to.push(i as u32);
            at = end;
            worked(1);
        }
        debug_assert_eq!(to.len(), n);
        let (mut next, mut end) = (Vec::with_capacity(buckets), 0);
        for some in sizes.chunks(256) {
            next.extend(some.iter().map(|s| {
                end += s.1;
                end - s.1
            }));
            worked(8);
        }
        let (mut sorted, mut at) = (filled(0, b.len()), 0);
        for i in to {
            let (end, p) = (S::end(b, at, false), &mut next[i as usize]);
            sorted[*p..*p + end - at].copy_from_slice(&b[at..end]);
            *p += end - at;
            at = end;
            worked(1);
        }
        // Now `next` holds the end of each.
        for (s, ends) in sizes.chunks(PAGE).zip(next.chunks(PAGE)) {
            let row = |(s, end): (&(u32, usize), &usize)| {
                Some(Chunk::new(&sorted[end - s.1..*end], s.0 as usize)).filter(|_| s.0 > 0)
            };
            d.pages.push(Arc::new(s.iter().zip(ends).map(row).collect()));
            worked(PAGE as u32 * 4);
        }
        d.most = AtomicU32::new(sizes.iter().map(|s| s.0).max().unwrap_or(0).max(1));
        d
    }
    pub fn len(&self) -> usize {
        self.len as usize
    }
    pub fn is_empty(&self) -> bool {
        self.len == 0
    }
    /// Memory of the whole table.
    pub fn footprint(&self) -> usize {
        let rows: usize = self.pages.iter().flat_map(|p| p.iter()).flatten().map(|c| c.footprint()).sum();
        rows + self.buckets * 8 + self.pages.len() * 48 + size_of::<Self>()
    }
    #[inline]
    fn index(&self, h: u32) -> usize {
        let whole = self.buckets.next_power_of_two();
        let i = h as usize & (whole - 1);
        if i >= self.buckets { i - whole / 2 } else { i }
    }
    #[inline]
    fn at(&self, i: usize) -> Option<&Chunk> {
        self.pages[i / PAGE][i % PAGE].as_ref()
    }
    #[inline]
    pub fn bucket(&self, h: u32) -> Option<&Chunk> {
        self.at(self.index(h))
    }
    fn slot(&mut self, i: usize) -> &mut Option<Chunk> {
        &mut Arc::make_mut(&mut self.pages[i / PAGE])[i % PAGE]
    }
    /// Changes the bucket of `h` and keeps the books.
    pub fn change<R>(&mut self, h: u32, f: impl FnOnce(&mut Chunk) -> R) -> R {
        worked(2);
        let i = self.index(h);
        let slot = self.slot(i);
        let c = slot.get_or_insert_with(|| Chunk::with_room(0));
        c.unpack();
        let old = (c.count() as u64, c.len() as u64);
        let r = f(c);
        let new = (c.count() as u64, c.len() as u64);
        if new.0 == 0 {
            *slot = None;
        }
        self.len = self.len + new.0 - old.0;
        self.bytes = self.bytes + new.1 - old.1;
        self.most.fetch_max(new.0 as u32, Relaxed);
        if new.0 > old.0 {
            while self.len > self.buckets as u64
                && (self.bytes > self.buckets as u64 * BYTES || self.len > self.buckets as u64 * ENTRIES)
            {
                self.split();
            }
        } else if new.0 < old.0 {
            while self.buckets > 1
                && self.bytes < self.buckets as u64 * BYTES / 3
                && self.len < self.buckets as u64 * ENTRIES / 3
            {
                self.merge();
            }
        }
        r
    }
    fn split(&mut self) {
        let half = (self.buckets + 1).next_power_of_two() / 2;
        let from = self.buckets - half;
        if self.buckets.is_multiple_of(PAGE) {
            self.pages.push(Arc::new(Vec::new()));
        }
        self.buckets += 1;
        let Some(c) = self.slot(from).take() else {
            return Arc::make_mut(self.pages.last_mut().unwrap()).push(None);
        };
        let (mut tmp, timed) = (vec![], c.has(TIMED));
        let b = c.open(&mut tmp);
        let (mut low, mut high, mut n, mut at) = (Vec::with_capacity(b.len()), Vec::with_capacity(b.len()), [0; 2], 0);
        while at < b.len() {
            let (h, end) = (S::hash(b, at), S::end(b, at, timed));
            let up = h as usize & half != 0;
            if up { &mut high } else { &mut low }.extend_from_slice(&b[at..end]);
            n[up as usize] += 1;
            at = end;
        }
        let make = |b: &[u8], n: usize| {
            let c = Chunk::new(b, n);
            c.mark(TIMED, timed);
            Some(c).filter(|_| n > 0)
        };
        *self.slot(from) = make(&low, n[0]);
        Arc::make_mut(self.pages.last_mut().unwrap()).push(make(&high, n[1]));
    }
    fn merge(&mut self) {
        self.buckets -= 1;
        let half = (self.buckets + 1).next_power_of_two() / 2;
        let last = Arc::make_mut(self.pages.last_mut().unwrap()).pop().unwrap();
        if self.buckets.is_multiple_of(PAGE) {
            self.pages.pop();
        }
        let Some(mut c) = last else { return };
        let slot = self.slot(self.buckets - half);
        let Some(to) = slot else {
            *slot = Some(c);
            return;
        };
        let timed = to.has(TIMED) || c.has(TIMED);
        if timed {
            add_expiry(to);
            add_expiry(&mut c);
        }
        let mut tmp = vec![];
        let n = to.count() + c.count();
        to.push(c.open(&mut tmp));
        to.set_count(n);
        self.most.fetch_max(n as u32, Relaxed);
    }

    /// Goes through all buckets until `f` says false.
    pub fn each_bucket(&self, mut f: impl FnMut(&[u8], bool) -> bool) {
        let mut tmp = vec![];
        for c in self.pages.iter().flat_map(|p| p.iter()).flatten() {
            if !f(c.open(&mut tmp), c.has(TIMED)) {
                return;
            }
            worked(c.count() as u32 + 1);
        }
    }
    pub fn each(&self, mut f: impl FnMut(&[u8], Found, bool) -> bool) {
        self.each_bucket(|b, timed| {
            let mut at = 0;
            while at < b.len() {
                let end = S::end(b, at, timed);
                if !f(b, Found { at, rest: S::end(b, at, timed), end }, timed) {
                    return false;
                }
                at = end;
            }
            true
        })
    }
    /// A walk that may be interrupted. The cursor is a place in the space of hashes read from their low end, which
    /// buckets share out in the same order however many there are, so growing never hides an entry. Its lowest bit is
    /// always 0 and left out, so that it fits into an `int`.
    pub fn scan(&self, cursor: u64, want: usize, mut f: impl FnMut(&[u8], usize, usize, bool)) -> u64 {
        let (mut cur, mut seen, mut tmp) = (cursor << 1 & 0xFFFF_FFFF, 0, vec![]);
        loop {
            let i = self.index((cur as u32).reverse_bits());
            let whole = self.buckets.next_power_of_two();
            let old = i < whole / 2 && i + whole / 2 >= self.buckets;
            let bits = whole.trailing_zeros() - old as u32;
            let size = 1u64 << (32 - bits);
            let start = cur & !(size - 1);
            if let Some(c) = self.at(i) {
                let (b, timed, mut at) = (c.open(&mut tmp), c.has(TIMED), 0);
                while at < b.len() {
                    let end = S::end(b, at, timed);
                    if start == cur || S::hash(b, at).reverse_bits() as u64 >= cur {
                        f(b, at, end, timed);
                        seen += 1;
                    }
                    at = end;
                }
                worked(c.count() as u32);
            }
            cur = start + size;
            if cur >> 32 != 0 {
                return 0;
            }
            if seen >= want {
                return cur >> 1;
            }
        }
    }
    /// Every entry with the same chance.
    pub fn random<R>(&self, r: &mut Rng, f: impl FnOnce(&[u8], usize, usize, bool) -> R) -> Option<R> {
        if self.len == 0 {
            return None;
        }
        let (mut tries, mut tmp) = (0, vec![]);
        loop {
            let (i, j) = (r.below(self.buckets as u64) as usize, r.below(self.most.load(Relaxed) as u64) as usize);
            if let Some(c) = self.at(i).filter(|c| j < c.count()) {
                let (b, timed, mut at) = (c.open(&mut tmp), c.has(TIMED), 0);
                for _ in 0..j {
                    at = S::end(b, at, timed);
                }
                return Some(f(b, at, S::end(b, at, timed), timed));
            }
            tries += 1;
            if tries == 100 {
                let most = self.pages.iter().flat_map(|p| p.iter()).flatten().map(|c| c.count()).max();
                self.most.store(most.unwrap_or(1) as u32, Relaxed);
            }
        }
    }
    /// Pieces for the background pass, see `tidy`.
    pub fn pieces(&self) -> usize {
        self.buckets
    }
    pub fn piece(&self, i: usize) -> Option<&Chunk> {
        if i < self.buckets { self.at(i) } else { None }
    }
    pub fn swap_piece(&mut self, i: usize, old: &Chunk, new: Chunk) {
        if self.piece(i).is_some_and(|c| c.same(old)) {
            *self.slot(i) = Some(new);
        }
    }
}

/// Gives every entry of a hash piece room for an expiry.
pub fn add_expiry(c: &mut Chunk) {
    if !c.has(TIMED) {
        let mut o = Vec::with_capacity(c.full_len() + c.count());
        let mut tmp = vec![];
        timed_copy(c.open(&mut tmp), 0, &mut o);
        *c = Chunk::new(&o, c.count());
        c.mark(TIMED, true);
    }
}
pub fn timed_copy(b: &[u8], mut at: usize, o: &mut Vec<u8>) {
    while at < b.len() {
        let end = Pairs::end(b, at, false);
        o.extend_from_slice(&b[at..end]);
        o.push(0);
        at = end;
    }
}
