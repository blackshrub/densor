//! Sorted sets. Small ones are one sorted piece of bytes in a record. Large ones keep the members in order in a `Seq`,
//! and next to it an index from the hash of a member to its score, which does not repeat the member.
use crate::bytes::{Item, get_score, put_score, skip_item};
use crate::chunk::{Buf, Chunk};
use crate::dict::{Dict, Scores, Shape};
use crate::epoch::worked;
use crate::map::{SMALL, head, set_head};
use crate::seq::{At, Ranked, Row, Seq};
use std::sync::Arc;

#[derive(Clone)]
pub struct Sorted {
    pub seq: Seq<Ranked>,
    pub(crate) index: Dict<Scores>,
    pub enc: u8,
    pub asked: bool,
}
pub enum ZSet {
    Small(Vec<u8>),
    Large(Arc<Sorted>),
}
#[derive(Clone, Copy)]
pub enum ZSetRef<'a> {
    Small(&'a [u8]),
    Large(&'a Sorted),
}
#[inline(always)]
fn entry<'a>(b: &'a [u8], at: &mut usize) -> (f64, Item<'a>) {
    let s = get_score(b, at);
    (s, Item::read(b, at))
}
/// First entry for which `less` no longer holds: its number and where it starts.
#[inline]
fn seek(b: &[u8], mut at: usize, mut less: impl FnMut(f64, Item) -> bool) -> (usize, usize) {
    let mut i = 0;
    while at < b.len() {
        let start = at;
        let (s, m) = entry(b, &mut at);
        if !less(s, m) {
            return (i, start);
        }
        i += 1;
    }
    (i, at)
}
fn before(score: f64, member: Item) -> impl Fn(f64, Item) -> bool {
    move |s, m| s < score || (s == score && m.cmp(&member).is_lt())
}
fn encode(score: f64, member: Item) -> Vec<u8> {
    let mut t = Vec::with_capacity(member.size() + 9);
    put_score(&mut t, score);
    member.put(&mut t);
    t
}

impl Sorted {
    /// The piece where an entry is or belongs, its number and place there, and whether it is there.
    fn find(&self, score: f64, member: Item) -> (At, usize, usize, bool) {
        let less = before(score, member);
        let at = self.seq.search(|first, c| {
            if first != score {
                return first < score;
            }
            let mut tmp = vec![];
            let (s, m) = entry(c.open(&mut tmp), &mut 0);
            s < score || m.cmp(&member).is_le()
        });
        let (at, mut tmp) = (at.unwrap_or(At(0, 0)), vec![]);
        let b = self.seq.slot(at).c.open(&mut tmp);
        let (i, p) = seek(b, 0, less);
        let there = p < b.len() && entry(b, &mut { p }) == (score, member);
        (at, i, p, there)
    }
    fn score(&self, member: Item) -> Option<f64> {
        worked(1);
        let h = member.hash();
        let (mut tmp, mut at) = (vec![], 0);
        let b = self.index.bucket(h)?.open(&mut tmp);
        while at < b.len() {
            let end = Scores::end(b, at, false);
            if Scores::hash(b, at) == h {
                let s = get_score(b, &mut { at + 4 });
                if self.find(s, member).3 {
                    return Some(s);
                }
            }
            at = end;
        }
        None
    }
    fn insert(&mut self, score: f64, member: Item) {
        let t = encode(score, member);
        if self.seq.is_empty() {
            self.seq.insert_piece(None, Chunk::new(&t, 1));
        } else {
            let (at, _, p, _) = self.find(score, member);
            self.seq.change(at, |c| {
                let n = c.count();
                c.splice(p, 0, &[&t]);
                c.set_count(n + 1);
            });
        }
        let h = member.hash();
        self.index.change(h, |c| {
            let (n, len) = (c.count(), c.len());
            c.splice(len, 0, &[&h.to_le_bytes(), &t[..t.len() - member.size()]]);
            c.set_count(n + 1);
        });
    }
    fn remove(&mut self, score: f64, member: Item) {
        let (at, _, p, there) = self.find(score, member);
        debug_assert!(there);
        self.seq.change(at, |c| {
            let (n, end) = (c.count(), Ranked::next(c.raw(), p));
            c.splice(p, end - p, &[]);
            c.set_count(n - 1);
        });
        self.forget(score, member.hash());
    }
    fn forget(&mut self, score: f64, h: u32) {
        self.index.change(h, |c| {
            let (b, n, mut at) = (c.raw(), c.count(), 0);
            while at < b.len() {
                let end = Scores::end(b, at, false);
                if Scores::hash(b, at) == h && get_score(b, &mut { at + 4 }) == score {
                    c.splice(at, end - at, &[]);
                    return c.set_count(n - 1);
                }
                at = end;
            }
            unreachable!("index of a sorted set");
        });
    }
}

impl<'a> ZSetRef<'a> {
    pub fn len(&self) -> usize {
        match self {
            ZSetRef::Small(b) => head(b).0,
            ZSetRef::Large(z) => z.seq.len(),
        }
    }
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
    pub fn enc(&self) -> u8 {
        match self {
            ZSetRef::Small(b) => head(b).1,
            ZSetRef::Large(z) => z.enc,
        }
    }
    pub fn footprint(&self) -> usize {
        match self {
            ZSetRef::Small(b) => b.len(),
            ZSetRef::Large(z) => z.seq.footprint() + z.index.footprint(),
        }
    }
    pub fn score(&self, member: Item) -> Option<f64> {
        match self {
            ZSetRef::Small(b) => {
                let mut at = head(b).3;
                while at < b.len() {
                    let (s, m) = entry(b, &mut at);
                    if m == member {
                        return Some(s);
                    }
                }
                None
            }
            ZSetRef::Large(z) => z.score(member),
        }
    }
    /// Place in the order, from 0, with the score.
    pub fn rank(&self, member: Item) -> Option<(usize, f64)> {
        let s = self.score(member)?;
        Some(match self {
            ZSetRef::Small(b) => (seek(b, head(b).3, |_, m| m != member).0, s),
            ZSetRef::Large(z) => {
                let (at, i, _, _) = z.find(s, member);
                (z.seq.before(at) + i, s)
            }
        })
    }
    /// How many entries come first for which the test holds, when it holds for a first part of all. `by_score` decides
    /// where it can, `by_member` sees the entries whose score does not decide.
    pub fn count_while(&self, by_score: impl Fn(f64) -> Option<bool>, by_member: impl Fn(Item) -> bool) -> usize {
        let test = |s: f64, m: Item| by_score(s).unwrap_or_else(|| by_member(m));
        match self {
            ZSetRef::Small(b) => seek(b, head(b).3, test).0,
            ZSetRef::Large(z) => {
                let mut tmp = vec![];
                let Some(at) = z.seq.search(|first, c| {
                    by_score(first).unwrap_or_else(|| by_member(entry(c.open(&mut vec![]), &mut 0).1))
                }) else {
                    return 0;
                };
                let b = z.seq.slot(at).c.open(&mut tmp);
                z.seq.before(at) + seek(b, 0, test).0
            }
        }
    }
    /// Hands out `count` entries from place `from` on.
    pub fn range(&self, from: usize, count: usize, mut f: impl FnMut(Item, f64) -> bool) {
        let count = count.min(self.len().saturating_sub(from));
        if count == 0 {
            return;
        }
        let mut part = |b: &[u8], mut at: usize, skip: usize, n: usize| -> bool {
            for _ in 0..skip {
                at = Ranked::next(b, at);
            }
            (0..n).all(|_| {
                let (s, m) = entry(b, &mut at);
                f(m, s)
            })
        };
        match self {
            ZSetRef::Small(b) => _ = part(b, head(b).3, from, count),
            ZSetRef::Large(z) => {
                let (at, mut i) = z.seq.locate(from).unwrap();
                let (mut at, mut left, mut tmp) = (Some(at), count, vec![]);
                while let (Some(a), true) = (at, left > 0) {
                    let slot = z.seq.slot(a);
                    let n = left.min(slot.n as usize - i);
                    if !part(slot.c.open(&mut tmp), 0, i, n) {
                        return;
                    }
                    worked(n as u32);
                    (i, left, at) = (0, left - n, z.seq.next(a));
                }
            }
        }
    }
    /// The same downwards, starting at place `from`.
    pub fn range_back(&self, from: usize, count: usize, mut f: impl FnMut(Item, f64) -> bool) {
        if from >= self.len() {
            return;
        }
        let count = count.min(from + 1);
        let mut part = |b: &[u8], mut at: usize, n: usize, most: usize| -> bool {
            let mut places = Vec::with_capacity(n);
            for _ in 0..n {
                places.push(at);
                at = Ranked::next(b, at);
            }
            places.iter().rev().take(most).all(|&p| {
                let (s, m) = entry(b, &mut { p });
                f(m, s)
            })
        };
        match self {
            ZSetRef::Small(b) => _ = part(b, head(b).3, from + 1, count),
            ZSetRef::Large(z) => {
                let (at, i) = z.seq.locate(from).unwrap();
                let (mut at, mut n, mut left, mut tmp) = (Some(at), i + 1, count, vec![]);
                while let (Some(a), true) = (at, left > 0) {
                    if !part(z.seq.slot(a).c.open(&mut tmp), 0, n, left) {
                        return;
                    }
                    worked(n as u32);
                    left -= n.min(left);
                    at = z.seq.prev(a);
                    n = at.map_or(0, |a| z.seq.slot(a).n as usize);
                }
            }
        }
    }
    /// A walk that may be interrupted, in the order of the hashes. The index knows hash and score only. Members are
    /// found by their score, and by a walk over all members with the same score. When many share one, a step returns
    /// more of them, so that the whole walk stays within a fixed number of passes.
    pub fn scan(&self, cursor: u64, want: usize, mut f: impl FnMut(Item, f64)) -> u64 {
        let ZSetRef::Large(z) = self else {
            self.range(0, usize::MAX, |m, s| (f(m, s), true).1);
            return 0;
        };
        let (mut want, mut again) = (want, true);
        loop {
            let mut hits: Vec<(f64, u32)> = vec![];
            let next = z.index.scan(cursor, want, |b, at, _, _| {
                hits.push((get_score(b, &mut { at + 4 }), Scores::hash(b, at)));
            });
            hits.sort_by(|a, b| a.partial_cmp(b).unwrap());
            let groups: Vec<_> = hits.chunk_by(|a, b| a.0 == b.0).collect();
            let spans: Vec<_> = groups.iter().map(|g| (self.below(g[0].0, false), self.below(g[0].0, true))).collect();
            let work: usize = spans.iter().map(|s| s.1 - s.0).sum();
            if again && next != 0 && work / 64 > hits.len() {
                (want, again) = (work / 64, false);
                continue;
            }
            for (g, (from, to)) in groups.iter().zip(spans) {
                self.range(from, to - from, |m, s| {
                    let h = m.hash();
                    if g.binary_search_by_key(&h, |x| x.1).is_ok() {
                        f(m, s);
                    }
                    true
                });
            }
            return next;
        }
    }
    /// Number of entries with a lower score, or with this score as well.
    pub fn below(&self, score: f64, same: bool) -> usize {
        self.count_while(|s| Some(s < score || (same && s == score)), |_| false)
    }
}
impl Default for ZSet {
    fn default() -> Self {
        ZSet::Small(vec![0])
    }
}
impl ZSet {
    /// A large set of rows that are in order, with each member once: score, member as `Item::put` writes it, its hash.
    pub fn of<'a>(rows: impl ExactSizeIterator<Item = (f64, &'a [u8], u32)>, bytes: usize, enc: u8) -> ZSet {
        // As full as pieces that are filled from the end.
        const BYTES: usize = Ranked::BYTES * 9 / 10;
        const MOST: usize = 115;
        // An entry of the index has a hash and the score as well.
        let index = Vec::with_capacity(bytes + rows.len() * 13);
        let (mut seq, mut index, mut b, mut n) = (Seq::default(), index, Vec::with_capacity(BYTES), 0);
        for (score, m, h) in rows {
            if n == MOST || n > 0 && b.len() + m.len() + 9 > BYTES {
                seq.insert_piece(None, Chunk::new(&b, n));
                worked(n as u32);
                b.clear();
                n = 0;
            }
            let from = b.len();
            put_score(&mut b, score);
            index.extend_from_slice(&h.to_le_bytes());
            index.extend_from_slice(&b[from..]);
            b.extend_from_slice(m);
            n += 1;
        }
        if n > 0 {
            seq.insert_piece(None, Chunk::new(&b, n));
        }
        let index = Dict::of(&index, seq.len());
        ZSet::Large(Arc::new(Sorted { seq, index, enc, asked: false }))
    }
    pub fn view(&self) -> ZSetRef<'_> {
        match self {
            ZSet::Small(b) => ZSetRef::Small(b),
            ZSet::Large(z) => ZSetRef::Large(z),
        }
    }
    pub fn len(&self) -> usize {
        self.view().len()
    }
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
    pub fn set_enc(&mut self, enc: u8) {
        match self {
            ZSet::Small(b) => {
                let (n, e, _, _) = head(b);
                if e != enc {
                    set_head(b, n, enc, false);
                }
            }
            ZSet::Large(z) if z.enc != enc => Arc::make_mut(z).enc = enc,
            _ => {}
        }
    }
    pub fn enlarge(&mut self) {
        let ZSet::Small(b) = self else { return };
        let (_, enc, _, mut at) = head(b);
        let mut z = Sorted { seq: Seq::default(), index: Dict::new(), enc, asked: false };
        while at < b.len() {
            let (s, m) = entry(b, &mut at);
            z.insert(s, m);
        }
        *self = ZSet::Large(Arc::new(z));
    }
    /// Sets the score of a member. Returns the score it had.
    pub fn set(&mut self, member: Item, score: f64) -> Option<f64> {
        let old = self.view().score(member);
        if old.is_some_and(|o| o.to_bits() == score.to_bits()) {
            return old;
        }
        if let ZSet::Small(b) = self {
            if b.len() + member.size() + 12 <= SMALL {
                if old.is_some() {
                    Self::cut(b, member);
                }
                let (n, enc, _, at) = head(b);
                let (_, p) = seek(b, at, before(score, member));
                b.splice_at(p, 0, &[&encode(score, member)]);
                set_head(b, n + 1, enc, false);
                return old;
            }
            self.enlarge();
        }
        let ZSet::Large(z) = self else { unreachable!() };
        let z = Arc::make_mut(z);
        if let Some(o) = old {
            z.remove(o, member);
        }
        z.insert(score, member);
        old
    }
    fn cut(b: &mut Vec<u8>, member: Item) {
        let (n, enc, _, at) = head(b);
        let (_, p) = seek(b, at, |_, m| m != member);
        let end = Ranked::next(b, p);
        b.splice_at(p, end - p, &[]);
        set_head(b, n - 1, enc, false);
    }
    pub fn remove(&mut self, member: Item) -> Option<f64> {
        let old = self.view().score(member)?;
        match self {
            ZSet::Small(b) => Self::cut(b, member),
            ZSet::Large(z) => Arc::make_mut(z).remove(old, member),
        }
        Some(old)
    }
    /// Removes `count` entries from place `from` on, and hands each to `f`.
    pub fn remove_range(&mut self, from: usize, count: usize, mut f: impl FnMut(Item, f64)) {
        let count = count.min(self.len().saturating_sub(from));
        if count == 0 {
            return;
        }
        match self {
            ZSet::Small(b) => {
                let (n, enc, _, at) = head(b);
                let start = (0..from).fold(at, |p, _| Ranked::next(b, p));
                let mut end = start;
                for _ in 0..count {
                    let (s, m) = entry(b, &mut end);
                    f(m, s);
                }
                b.splice_at(start, end - start, &[]);
                set_head(b, n - count, enc, false);
            }
            ZSet::Large(z) => {
                let z = Arc::make_mut(z);
                let mut left = count;
                while left > 0 {
                    let (at, i) = z.seq.locate(from).unwrap();
                    let n = left.min(z.seq.slot(at).n as usize - i);
                    let mut gone = Vec::with_capacity(n);
                    z.seq.change(at, |c| {
                        let start = (0..i).fold(0, |p, _| Ranked::next(c.raw(), p));
                        let (mut end, all) = (start, c.count());
                        for _ in 0..n {
                            let (s, m) = entry(c.raw(), &mut end);
                            f(m, s);
                            gone.push((s, m.hash()));
                        }
                        c.splice(start, end - start, &[]);
                        c.set_count(all - n);
                    });
                    gone.into_iter().for_each(|(s, h)| z.forget(s, h));
                    left -= n;
                }
            }
        }
    }
}
/// Skips one entry of a small sorted set.
pub fn skip(b: &[u8], at: &mut usize) {
    get_score(b, at);
    skip_item(b, at);
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::bytes::Rng;
    use std::collections::{BTreeSet, HashMap};

    /// A set that is made of all its rows at once, and then changes like any other.
    #[test]
    fn one_made_at_once_is_like_any_other() {
        for (n, scores, long) in [(1u64, 1u64, 1u64), (700, 50, 300), (5000, 1 << 40, 4), (60_000, 3, 9)] {
            let (mut r, mut m) = (Rng::new(n), HashMap::<Vec<u8>, f64>::new());
            while m.len() < n as usize {
                let k = format!("{}{}", r.below(n * 3), "y".repeat(r.below(long) as usize)).into_bytes();
                m.insert(k, r.below(scores) as f64);
            }
            let sorted = |m: &HashMap<Vec<u8>, f64>| {
                let mut v: Vec<_> = m.iter().map(|(k, s)| (*s as u64, k.clone())).collect();
                v.sort();
                v
            };
            let rows: Vec<_> = sorted(&m)
                .into_iter()
                .map(|(s, k)| {
                    let (x, mut b) = (Item::new(&k), vec![]);
                    x.put(&mut b);
                    (s as f64, b, x.hash())
                })
                .collect();
            let mut z = ZSet::of(rows.iter().map(|(s, b, h)| (*s, &b[..], *h)), 0, 0);
            for i in 0..n * 2 {
                if i % n == 0 {
                    let (order, mut all) = (sorted(&m), vec![]);
                    z.view().range(0, usize::MAX, |k, s| (all.push((s as u64, k.to_vec())), true).1);
                    assert!(all == order && z.len() == m.len());
                    for (i, (s, k)) in order.iter().enumerate().step_by(37) {
                        assert_eq!(z.view().rank(Item::new(k)).map(|r| r.0), Some(i));
                        assert_eq!(z.view().score(Item::new(k)), Some(*s as f64));
                    }
                }
                let k = r.below(n * 3).to_string().into_bytes();
                if r.below(2) == 0 {
                    let s = r.below(scores) as f64;
                    assert_eq!(z.set(Item::new(&k), s), m.insert(k, s));
                } else {
                    assert_eq!(z.remove(Item::new(&k)), m.remove(&k));
                }
            }
        }
    }
    #[test]
    fn behaves_like_an_ordered_map() {
        for (keys, scores) in [(30u64, 10u64), (5000, 1 << 40), (20_000, 3), (3000, 1)] {
            let (mut r, mut z, mut m) = (Rng::new(keys), ZSet::default(), HashMap::<Vec<u8>, f64>::new());
            let mut order = BTreeSet::<(u64, Vec<u8>)>::new();
            let mut kept: Vec<(Arc<Sorted>, usize)> = vec![];
            for i in 0..keys * 5 {
                let k = if i % 2 == 0 { r.below(keys).to_string() } else { format!("m{}", r.below(keys)) }.into_bytes();
                let x = Item::new(&k);
                assert_eq!(z.view().score(x), m.get(&k).copied());
                if r.below(10) < if (i / keys) % 2 == 1 { 7 } else { 2 } {
                    let old = m.remove(&k);
                    assert_eq!(z.remove(x), old);
                    old.map(|o| order.remove(&(o as u64, k.clone())));
                } else {
                    let s = r.below(scores);
                    let old = m.insert(k.clone(), s as f64);
                    assert_eq!(z.set(x, s as f64), old);
                    old.map(|o| order.remove(&(o as u64, k.clone())));
                    order.insert((s, k.clone()));
                }
                if i % 97 == 0 {
                    let want = order.iter().position(|e| e.1 == k);
                    assert_eq!(z.view().rank(x).map(|r| r.0), want);
                    let s = r.below(scores);
                    assert_eq!(z.view().below(s as f64, false), order.iter().take_while(|e| e.0 < s).count());
                }
                if i % (keys / 2) == 0 {
                    let mut all = vec![];
                    z.view().range(0, usize::MAX, |m, s| (all.push((s as u64, m.to_vec())), true).1);
                    assert!(order.iter().eq(all.iter()));
                    let mut back = vec![];
                    z.view()
                        .range_back(m.len().max(1) - 1, m.len(), |m, s| (back.push((s as u64, m.to_vec())), true).1);
                    assert!(order.iter().rev().eq(back.iter()));
                    let (mut cur, mut seen) = (0, vec![]);
                    loop {
                        cur = z.view().scan(cur, 10, |m, s| seen.push((s as u64, m.to_vec())));
                        if cur == 0 {
                            break;
                        }
                    }
                    seen.sort();
                    assert!(order.iter().eq(seen.iter()));
                    if let ZSet::Large(z) = &z {
                        kept.push((z.clone(), m.len()));
                    }
                }
            }
            let (from, n) = (m.len() / 3, m.len() / 2);
            let gone: Vec<_> = order.iter().skip(from).take(n).cloned().collect();
            let mut got = vec![];
            z.remove_range(from, n, |m, s| got.push((s as u64, m.to_vec())));
            assert!(gone == got && z.len() == m.len() - n);
            assert!(gone.iter().all(|g| z.view().score(Item::new(&g.1)).is_none()));
            for (z, n) in kept {
                let mut m = 0;
                ZSetRef::Large(&z).range(0, usize::MAX, |_, _| (m += 1, true).1);
                assert_eq!(m, n);
            }
        }
    }
}
