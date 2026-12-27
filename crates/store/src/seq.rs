//! Long lists and the ordered side of sorted sets: pieces of entries in two levels, with counts, so that a place or a
//! key is found without walking. A copy shares every page and piece until it is changed.
use crate::bytes::{get_score, skip_item};
use crate::chunk::Chunk;
use crate::epoch::worked;
use std::sync::Arc;

const PIECES: usize = 128;
const ENTRIES: usize = 128;

pub trait Row: Copy + Send + Sync + 'static {
    /// What pieces are searched by.
    type Key: Copy + Send + Sync;
    /// A piece is divided when it holds more bytes than this.
    const BYTES: usize;
    /// Small neighbours may be joined.
    const JOIN: bool = true;
    fn next(b: &[u8], at: usize) -> usize;
    fn key(b: &[u8]) -> Self::Key;
}
#[derive(Clone, Copy, Debug)]
pub struct Items;
impl Row for Items {
    type Key = ();
    const BYTES: usize = 4096;
    #[inline(always)]
    fn next(b: &[u8], mut at: usize) -> usize {
        skip_item(b, &mut at);
        at
    }
    fn key(_: &[u8]) {}
}
/// Score, member.
#[derive(Clone, Copy, Debug)]
pub struct Ranked;
impl Row for Ranked {
    type Key = f64;
    const BYTES: usize = 2048;
    #[inline(always)]
    fn next(b: &[u8], mut at: usize) -> usize {
        get_score(b, &mut at);
        skip_item(b, &mut at);
        at
    }
    fn key(b: &[u8]) -> f64 {
        get_score(b, &mut 0)
    }
}

pub struct Slot<R: Row> {
    pub n: u32,
    pub first: R::Key,
    pub c: Chunk,
}
impl<R: Row> Clone for Slot<R> {
    fn clone(&self) -> Self {
        Slot { n: self.n, first: self.first, c: self.c.clone() }
    }
}
struct Page<R: Row> {
    n: usize,
    first: R::Key,
    slots: Arc<Vec<Slot<R>>>,
}
impl<R: Row> Clone for Page<R> {
    fn clone(&self) -> Self {
        Page { n: self.n, first: self.first, slots: self.slots.clone() }
    }
}
pub struct Seq<R: Row> {
    pages: Vec<Page<R>>,
    len: usize,
    pub enc: u8,
    pub asked: bool,
}
impl<R: Row> Clone for Seq<R> {
    fn clone(&self) -> Self {
        Seq { pages: self.pages.clone(), ..*self }
    }
}
impl<R: Row> Default for Seq<R> {
    fn default() -> Self {
        Seq { pages: vec![], len: 0, enc: 0, asked: false }
    }
}
/// A piece: page, place in the page.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct At(pub usize, pub usize);

impl<R: Row> Seq<R> {
    pub fn len(&self) -> usize {
        self.len
    }
    pub fn is_empty(&self) -> bool {
        self.len == 0
    }
    pub fn footprint(&self) -> usize {
        let rows: usize =
            self.pages.iter().flat_map(|p| p.slots.iter()).map(|s| s.c.footprint() + size_of::<Slot<R>>()).sum();
        rows + self.pages.len() * (size_of::<Page<R>>() + 40) + size_of::<Self>()
    }
    #[inline]
    pub fn slot(&self, at: At) -> &Slot<R> {
        &self.pages[at.0].slots[at.1]
    }
    pub fn pieces(&self) -> usize {
        self.pages.iter().map(|p| p.slots.len()).sum()
    }
    pub fn first(&self) -> Option<At> {
        if self.pages.is_empty() { None } else { Some(At(0, 0)) }
    }
    pub fn last(&self) -> Option<At> {
        let p = self.pages.len().checked_sub(1)?;
        Some(At(p, self.pages[p].slots.len() - 1))
    }
    pub fn next(&self, at: At) -> Option<At> {
        if at.1 + 1 < self.pages[at.0].slots.len() {
            Some(At(at.0, at.1 + 1))
        } else if at.0 + 1 < self.pages.len() {
            Some(At(at.0 + 1, 0))
        } else {
            None
        }
    }
    pub fn prev(&self, at: At) -> Option<At> {
        match at {
            At(0, 0) => None,
            At(p, 0) => Some(At(p - 1, self.pages[p - 1].slots.len() - 1)),
            At(p, s) => Some(At(p, s - 1)),
        }
    }
    /// The piece that holds entry number `i`, and the number of the entry inside it.
    pub fn locate(&self, mut i: usize) -> Option<(At, usize)> {
        if i >= self.len {
            return None;
        }
        // From the end when that is nearer.
        let mut p = 0;
        if i > self.len / 2 {
            let mut before = self.len;
            for (q, page) in self.pages.iter().enumerate().rev() {
                before -= page.n;
                if before <= i {
                    (p, i) = (q, i - before);
                    break;
                }
            }
        } else {
            while i >= self.pages[p].n {
                i -= self.pages[p].n;
                p += 1;
            }
        }
        for (s, slot) in self.pages[p].slots.iter().enumerate() {
            if i < slot.n as usize {
                return Some((At(p, s), i));
            }
            i -= slot.n as usize;
        }
        unreachable!("counts of a page")
    }
    /// Number of entries in front of a piece.
    pub fn before(&self, at: At) -> usize {
        let pages: usize = self.pages[..at.0].iter().map(|p| p.n).sum();
        pages + self.pages[at.0].slots[..at.1].iter().map(|s| s.n as usize).sum::<usize>()
    }
    /// The last piece for which `f` holds, when it holds for a first part of all pieces. `f` sees the key a piece
    /// starts with, and the piece for the cases a key does not decide.
    pub fn search(&self, f: impl Fn(R::Key, &Chunk) -> bool) -> Option<At> {
        let p = self.pages.partition_point(|p| f(p.first, &p.slots[0].c)).checked_sub(1)?;
        let s = self.pages[p].slots.partition_point(|s| f(s.first, &s.c));
        Some(At(p, s.max(1) - 1))
    }
    /// Changes a piece, then divides, joins or removes it as needed. `end` tells that the change was made at the end
    /// of the last piece, which is then left full.
    pub fn change<T>(&mut self, at: At, f: impl FnOnce(&mut Chunk) -> T) -> T {
        worked(2);
        let page = &mut self.pages[at.0];
        let slots = Arc::make_mut(&mut page.slots);
        let slot = &mut slots[at.1];
        slot.c.unpack();
        let old = slot.n as usize;
        let r = f(&mut slot.c);
        let n = slot.c.count();
        slot.n = n as u32;
        page.n = page.n + n - old;
        self.len = self.len + n - old;
        if n == 0 {
            slots.remove(at.1);
            if slots.is_empty() {
                self.pages.remove(at.0);
            } else if at.1 == 0 {
                page.first = slots[0].first;
            }
            return r;
        }
        slot.first = R::key(slot.c.raw());
        if at.1 == 0 {
            page.first = slot.first;
        }
        if n > 1 && (slot.c.len() > R::BYTES || n > ENTRIES) {
            self.divide(at);
        } else if R::JOIN && n < old && slot.c.len() < R::BYTES / 4 && n < ENTRIES / 4 {
            self.join(at);
        }
        r
    }
    fn divide(&mut self, at: At) {
        let c = self.slot(at).c.clone();
        let (b, n) = (c.raw(), c.count());
        // A piece at the very end is most likely filled from the end: keep it full.
        let last = self.last() == Some(at);
        let first = at == At(0, 0);
        let goal = if last {
            b.len() - b.len() / 10
        } else if first {
            b.len() / 10
        } else {
            b.len() / 2
        };
        let (mut i, mut p) = (0, 0);
        while i < n - 1 {
            let q = R::next(b, p);
            if i > 0 && q > goal {
                break;
            }
            (i, p) = (i + 1, q);
        }
        let (low, high) = (Chunk::new(&b[..p], i), Chunk::new(&b[p..], n - i));
        let page = &mut self.pages[at.0];
        let slots = Arc::make_mut(&mut page.slots);
        slots[at.1] = Slot { n: i as u32, first: R::key(low.raw()), c: low };
        slots.insert(at.1 + 1, Slot { n: (n - i) as u32, first: R::key(high.raw()), c: high });
        self.fit(at.0);
    }
    fn fit(&mut self, p: usize) {
        let last = p + 1 == self.pages.len();
        let page = &mut self.pages[p];
        if page.slots.len() > PIECES {
            let slots = Arc::make_mut(&mut page.slots);
            let cut = if last {
                PIECES * 9 / 10
            } else if p == 0 {
                PIECES / 10
            } else {
                PIECES / 2
            };
            let high = slots.split_off(cut);
            slots.shrink_to(PIECES / 2);
            let n: usize = high.iter().map(|s| s.n as usize).sum();
            page.n -= n;
            self.pages.insert(p + 1, Page { n, first: high[0].first, slots: Arc::new(high) });
        }
    }
    fn join(&mut self, at: At) {
        // With the next piece of the same page, or the one before.
        let page = &mut self.pages[at.0];
        let i = if at.1 + 1 < page.slots.len() { at.1 } else { at.1.max(1) - 1 };
        let Some(b) = page.slots.get(i + 1) else { return };
        let a = &page.slots[i];
        if a.c.full_len() + b.c.full_len() > R::BYTES / 2 || a.n + b.n > ENTRIES as u32 / 2 {
            return;
        }
        let slots = Arc::make_mut(&mut page.slots);
        let b = slots.remove(i + 1);
        let (a, mut tmp) = (&mut slots[i], vec![]);
        a.c.push(b.c.open(&mut tmp));
        a.n += b.n;
        a.c.set_count(a.n as usize);
    }
    /// Puts a new piece in front of the one at `at`, or at the end.
    pub fn insert_piece(&mut self, at: Option<At>, c: Chunk) {
        let slot = Slot {
            n: c.count() as u32,
            first: {
                let mut t = vec![];
                R::key(c.open(&mut t))
            },
            c,
        };
        self.len += slot.n as usize;
        if self.pages.is_empty() {
            return self.pages.push(Page { n: slot.n as usize, first: slot.first, slots: Arc::new(vec![slot]) });
        }
        let (p, s) = match at {
            Some(At(p, s)) => (p, s),
            None => (self.pages.len() - 1, self.pages.last().unwrap().slots.len()),
        };
        let page = &mut self.pages[p];
        page.n += slot.n as usize;
        if s == 0 {
            page.first = slot.first;
        }
        Arc::make_mut(&mut page.slots).insert(s, slot);
        self.fit(p);
    }
    /// Removes the pieces from `a` up to, not including, `b`.
    pub fn remove_pieces(&mut self, a: At, b: Option<At>) {
        let end = b.unwrap_or(At(self.pages.len(), 0));
        if end.0 > a.0 + 1 {
            self.len -= self.pages[a.0 + 1..end.0].iter().map(|p| p.n).sum::<usize>();
            self.pages.drain(a.0 + 1..end.0);
        }
        let cut = |s: &mut Self, p: usize, from: usize, to: usize| {
            let page = &mut s.pages[p];
            if to > from {
                let gone: usize = Arc::make_mut(&mut page.slots).drain(from..to).map(|s| s.n as usize).sum();
                page.n -= gone;
                s.len -= gone;
            }
            if s.pages[p].slots.is_empty() {
                s.pages.remove(p);
            } else {
                let page = &mut s.pages[p];
                page.first = page.slots[0].first;
            }
        };
        if end.0 == a.0 {
            return cut(self, a.0, a.1, end.1);
        }
        if end.1 > 0 {
            cut(self, a.0 + 1, 0, end.1);
        }
        let n = self.pages[a.0].slots.len();
        cut(self, a.0, a.1, n);
    }
    /// The piece number `i` of a walk through all of them, for the background pass.
    pub fn nth_piece(&self, mut i: usize) -> Option<At> {
        for (p, page) in self.pages.iter().enumerate() {
            if i < page.slots.len() {
                return Some(At(p, i));
            }
            i -= page.slots.len();
        }
        None
    }
    pub fn swap_piece(&mut self, at: At, old: &Chunk, new: Chunk) {
        let here = self.pages.get(at.0).and_then(|p| p.slots.get(at.1)).is_some_and(|s| s.c.same(old));
        if here {
            Arc::make_mut(&mut self.pages[at.0].slots)[at.1].c = new;
        }
    }
}
