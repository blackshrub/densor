//! Sets and hashes. Small ones are one piece of bytes that lives in a record: a head, then the entries. Large ones are
//! a `Dict`. The head holds the number of entries, the reported encoding and whether entries carry an expiry.
use crate::bytes::{Item, Rng, get_var, put_var, var_len};
use crate::chunk::{Buf, TIMED};
use crate::dict::{Dict, Found, Keys, Pairs, Shape, add_expiry, find, timed_copy};
use crate::epoch::worked;
use std::sync::Arc;

/// Small collections grow up to this size. Each change writes them anew, so they should fit a few cache lines.
pub const SMALL: usize = 1024;

pub enum Map<S: Shape> {
    Small(Vec<u8>),
    Large(Arc<Dict<S>>),
}
pub enum MapRef<'a, S: Shape> {
    Small(&'a [u8]),
    Large(&'a Dict<S>),
}
impl<S: Shape> Clone for MapRef<'_, S> {
    fn clone(&self) -> Self {
        *self
    }
}
impl<S: Shape> Copy for MapRef<'_, S> {}
pub type Set = Map<Keys>;
pub type Hash = Map<Pairs>;
pub type SetRef<'a> = MapRef<'a, Keys>;
pub type HashRef<'a> = MapRef<'a, Pairs>;

/// Number of entries, encoding, expiry flag, start of the entries.
#[inline(always)]
pub fn head(b: &[u8]) -> (usize, u8, bool, usize) {
    let mut at = 0;
    let v = get_var(b, &mut at);
    ((v >> 3) as usize, (v >> 1 & 3) as u8, v & 1 == 1, at)
}
pub fn put_head(o: &mut Vec<u8>, n: usize, enc: u8, timed: bool) {
    put_var(o, (n as u64) << 3 | (enc as u64) << 1 | timed as u64);
}
pub fn set_head(b: &mut Vec<u8>, n: usize, enc: u8, timed: bool) {
    let (v, old) = ((n as u64) << 3 | (enc as u64) << 1 | timed as u64, head(b).3);
    let mut h = vec![];
    put_var(&mut h, v);
    if var_len(v) == old { b[..old].copy_from_slice(&h) } else { b.splice_at(0, old, &[&h]) }
}

/// One entry: the key, what follows it, and the expiry (0: none).
#[derive(Clone, Copy)]
pub struct Entry<'a> {
    pub key: Item<'a>,
    pub val: Item<'a>,
    pub exp: u64,
}
#[inline]
fn entry(b: &[u8], mut at: usize, end: usize, timed: bool) -> Entry<'_> {
    let key = Item::read(b, &mut at);
    if at >= end {
        return Entry { key, val: Item::Int(0), exp: 0 };
    }
    let val = Item::read(b, &mut at);
    Entry { key, val, exp: if timed { get_var(b, &mut at) } else { 0 } }
}

impl<'a, S: Shape> MapRef<'a, S> {
    #[inline]
    pub fn len(&self) -> usize {
        match self {
            MapRef::Small(b) => head(b).0,
            MapRef::Large(d) => d.len(),
        }
    }
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
    pub fn enc(&self) -> u8 {
        match self {
            MapRef::Small(b) => head(b).1,
            MapRef::Large(d) => d.enc,
        }
    }
    pub fn footprint(&self) -> usize {
        match self {
            MapRef::Small(b) => b.len(),
            MapRef::Large(d) => d.footprint(),
        }
    }
    #[inline]
    pub fn get<R>(&self, k: Item, f: impl FnOnce(Entry) -> R) -> Option<R> {
        match self {
            MapRef::Small(b) => {
                let (_, _, timed, at) = head(b);
                find::<S>(b, at, timed, &k).map(|x| f(entry(b, x.at, x.end, timed)))
            }
            MapRef::Large(d) => {
                worked(1);
                let c = d.bucket(k.hash())?;
                let (mut tmp, timed) = (vec![], c.has(TIMED));
                let b = c.open(&mut tmp);
                find::<S>(b, 0, timed, &k).map(|x| f(entry(b, x.at, x.end, timed)))
            }
        }
    }
    #[inline]
    pub fn has(&self, k: Item) -> bool {
        self.get(k, |_| ()).is_some()
    }
    /// Goes through all entries until `f` says false.
    pub fn each(&self, mut f: impl FnMut(Entry) -> bool) {
        match self {
            MapRef::Small(b) => {
                let (_, _, timed, mut at) = head(b);
                while at < b.len() {
                    let end = S::end(b, at, timed);
                    if !f(entry(b, at, end, timed)) {
                        return;
                    }
                    at = end;
                }
            }
            MapRef::Large(d) => d.each(|b, x, timed| f(entry(b, x.at, x.end, timed))),
        }
    }
    /// The entries of bucket `i`, in the order of `each`. A small one has a single bucket. False when no other follows.
    /// `tmp` is room to unpack them.
    pub fn bucket(&self, i: usize, tmp: &mut Vec<u8>, mut f: impl FnMut(Entry)) -> bool {
        let MapRef::Large(d) = self else {
            self.each(|e| {
                f(e);
                true
            });
            return false;
        };
        if let Some(c) = d.piece(i) {
            let (b, timed, mut at) = (c.open(tmp), c.has(TIMED), 0);
            while at < b.len() {
                let end = S::end(b, at, timed);
                f(entry(b, at, end, timed));
                at = end;
            }
        }
        i + 1 < d.pieces()
    }
    pub fn scan(&self, cursor: u64, want: usize, mut f: impl FnMut(Entry)) -> u64 {
        match self {
            MapRef::Small(_) => {
                self.each(|e| {
                    f(e);
                    true
                });
                0
            }
            MapRef::Large(d) => d.scan(cursor, want, |b, at, end, timed| f(entry(b, at, end, timed))),
        }
    }
    /// The entry at a place of the walk order. For small ones only.
    pub fn nth<R>(&self, n: usize, f: impl FnOnce(Entry) -> R) -> Option<R> {
        let MapRef::Small(b) = self else { return None };
        let (len, _, timed, mut at) = head(b);
        if n >= len {
            return None;
        }
        for _ in 0..n {
            at = S::end(b, at, timed);
        }
        Some(f(entry(b, at, S::end(b, at, timed), timed)))
    }
    pub fn random<R>(&self, r: &mut Rng, f: impl FnOnce(Entry) -> R) -> Option<R> {
        match self {
            MapRef::Small(_) => self.nth(r.below(self.len() as u64) as usize, f),
            MapRef::Large(d) => d.random(r, |b, at, end, timed| f(entry(b, at, end, timed))),
        }
    }
    /// The earliest expiry of a field, or `u64::MAX`.
    pub fn min_exp(&self) -> u64 {
        match self {
            MapRef::Small(b) if !head(b).2 => u64::MAX,
            MapRef::Small(_) => {
                let mut min = u64::MAX;
                self.each(|e| {
                    if e.exp != 0 {
                        min = min.min(e.exp);
                    }
                    true
                });
                min
            }
            MapRef::Large(d) => d.min_exp,
        }
    }
}

impl<S: Shape> Default for Map<S> {
    fn default() -> Self {
        Map::Small(vec![0])
    }
}
impl<S: Shape> Map<S> {
    /// A large one, see `Dict::of`.
    pub fn of(b: &[u8], n: usize, enc: u8) -> Self {
        let mut d = Dict::of(b, n);
        d.enc = enc;
        Map::Large(Arc::new(d))
    }
    #[inline]
    pub fn view(&self) -> MapRef<'_, S> {
        match self {
            Map::Small(b) => MapRef::Small(b),
            Map::Large(d) => MapRef::Large(d),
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
            Map::Small(b) => {
                let (n, e, timed, _) = head(b);
                if e != enc {
                    set_head(b, n, enc, timed);
                }
            }
            Map::Large(d) if d.enc != enc => Arc::make_mut(d).enc = enc,
            _ => {}
        }
    }
    /// Turns the small form into the large one.
    pub fn enlarge(&mut self) {
        let Map::Small(b) = self else { return };
        let mut d = Dict::<S>::new();
        let (_, enc, timed, mut at) = head(b);
        while at < b.len() {
            let end = S::end(b, at, timed);
            let part = &b[at..end];
            d.change(S::hash(b, at), |c| {
                if timed {
                    add_expiry(c);
                }
                c.push(part);
                c.set_count(c.count() + 1);
            });
            at = end;
        }
        d.enc = enc;
        d.min_exp = self.view().min_exp();
        *self = Map::Large(Arc::new(d));
    }
    /// Changes or adds an entry, whose following part is `rest`. True when it is new.
    fn put(&mut self, k: Item, val: Option<Item>, exp: u64) -> bool {
        let mut rest = Vec::with_capacity(64);
        if let Some(v) = val {
            rest.reserve(v.size() + 10);
            v.put(&mut rest);
        }
        if let Map::Small(b) = self {
            let (n, enc, mut timed, at) = head(b);
            if b.len() + k.size() + rest.len() + 10 <= SMALL {
                if exp != 0 && !timed {
                    let mut o = Vec::with_capacity(b.len() + n + 2);
                    put_head(&mut o, n, enc, true);
                    timed_copy(b, at, &mut o);
                    *b = o;
                    timed = true;
                }
                if timed {
                    put_var(&mut rest, exp);
                }
                return match find::<S>(b, head(b).3, timed, &k) {
                    Some(x) if b[x.rest..x.end] == rest => false,
                    Some(x) => {
                        b.splice_at(x.rest, x.end - x.rest, &[&rest]);
                        false
                    }
                    None => {
                        k.put(b);
                        b.extend_from_slice(&rest);
                        set_head(b, n + 1, enc, timed);
                        true
                    }
                };
            }
            self.enlarge();
        }
        let Map::Large(d) = self else { unreachable!() };
        let d = Arc::make_mut(d);
        if exp != 0 {
            d.min_exp = d.min_exp.min(exp);
        }
        d.change(k.hash(), |c| {
            if exp != 0 {
                add_expiry(c);
            }
            let timed = c.has(TIMED);
            if timed {
                put_var(&mut rest, exp);
            }
            match find::<S>(c.raw(), 0, timed, &k) {
                Some(x) => {
                    if c.raw()[x.rest..x.end] != rest {
                        c.splice(x.rest, x.end - x.rest, &[&rest]);
                    }
                    false
                }
                None => {
                    k.put(&mut rest); // key behind the value in the same buffer, to write both at once
                    let (v, key) = rest.split_at(rest.len() - k.size());
                    let (n, len) = (c.count(), c.len());
                    c.splice(len, 0, &[key, v]);
                    c.set_count(n + 1);
                    true
                }
            }
        })
    }
    /// Removes an entry and hands it to `f` first.
    pub fn take<R>(&mut self, k: Item, f: impl FnOnce(Entry) -> R) -> Option<R> {
        match self {
            Map::Small(b) => {
                let (n, enc, timed, at) = head(b);
                let x = find::<S>(b, at, timed, &k)?;
                let r = f(entry(b, x.at, x.end, timed));
                b.splice_at(x.at, x.end - x.at, &[]);
                set_head(b, n - 1, enc, timed);
                Some(r)
            }
            Map::Large(d) => {
                let h = k.hash();
                // Look first: a miss must not copy what a snapshot shares.
                let here = |c: &crate::chunk::Chunk| -> Option<Found> {
                    let mut tmp = vec![];
                    find::<S>(c.open(&mut tmp), 0, c.has(TIMED), &k)
                };
                let x = here(d.bucket(h)?)?;
                Arc::make_mut(d).change(h, |c| {
                    let r = f(entry(c.raw(), x.at, x.end, c.has(TIMED)));
                    let n = c.count();
                    c.splice(x.at, x.end - x.at, &[]);
                    c.set_count(n - 1);
                    Some(r)
                })
            }
        }
    }
    pub fn remove(&mut self, k: Item) -> bool {
        self.take(k, |_| ()).is_some()
    }
}
impl Set {
    /// True when the member is new.
    pub fn add(&mut self, k: Item) -> bool {
        !self.view().has(k) && self.put(k, None, 0)
    }
}
impl Hash {
    /// True when the field is new.
    pub fn set(&mut self, k: Item, v: Item, exp: u64) -> bool {
        self.put(k, Some(v), exp)
    }
    /// Removes fields that expired. Returns their names.
    pub fn expire(&mut self, now: u64) -> Vec<Vec<u8>> {
        let (mut gone, mut min) = (vec![], u64::MAX);
        self.view().each(|e| {
            if e.exp != 0 && e.exp <= now {
                gone.push(e.key.to_vec());
            } else if e.exp != 0 {
                min = min.min(e.exp);
            }
            true
        });
        gone.iter().for_each(|k| assert!(self.remove(Item::new(k))));
        if let Map::Large(d) = self {
            Arc::make_mut(d).min_exp = min;
        }
        gone
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::{HashMap, HashSet};

    #[test]
    fn behaves_like_a_hash_map() {
        for (keys, long) in [(40u64, 20u64), (3000, 60), (60_000, 12), (500, 3000)] {
            let (mut r, mut a, mut b) = (Rng::new(keys), Hash::default(), HashMap::<Vec<u8>, (Vec<u8>, u64)>::new());
            let mut kept: Vec<(Arc<Dict<Pairs>>, usize)> = vec![];
            for i in 0..keys * 6 {
                let k = if i % 3 == 0 { r.below(keys).to_string() } else { format!("field:{}", r.below(keys)) }
                    .into_bytes();
                let down = (i / keys) % 3 == 2;
                if r.below(10) < if down { 9 } else { 2 } {
                    assert_eq!(a.take(Item::new(&k), |e| (e.val.to_vec(), e.exp)), b.remove(&k));
                } else {
                    let v = vec![b'a' + (i % 26) as u8; r.below(long) as usize];
                    let exp = if r.below(50) == 0 { i + 1 } else { 0 };
                    assert_eq!(a.set(Item::new(&k), Item::new(&v), exp), b.insert(k.clone(), (v, exp)).is_none());
                }
                if let (Map::Large(d), true) = (&a, i % 5000 == 0) {
                    kept.push((d.clone(), d.len()));
                }
                assert_eq!(a.len(), b.len());
            }
            let mut n = 0;
            a.view().each(|e| {
                n += 1;
                b.get(&e.key.to_vec()).is_some_and(|x| x.0 == e.val.to_vec() && x.1 == e.exp)
            });
            assert_eq!(n, b.len());
            assert!(b.iter().all(|(k, v)| a.view().get(Item::new(k), |e| e.val.to_vec()) == Some(v.0.clone())));
            for (d, n) in kept {
                let mut m = 0;
                d.each(|_, _, _| {
                    m += 1;
                    true
                });
                assert_eq!(m, n);
            }
        }
    }
    /// A set that is made of all its members at once, and then changes like any other.
    #[test]
    fn a_set_made_at_once_is_like_any_other() {
        for (n, long) in [(1u64, 1u64), (513, 4), (5000, 90), (60_000, 3)] {
            let (mut r, mut all, mut want) = (Rng::new(n), vec![], HashSet::new());
            while want.len() < n as usize {
                let m = format!("{}{}", r.below(n * 3), "x".repeat(r.below(long) as usize)).into_bytes();
                if want.insert(m.clone()) {
                    Item::new(&m).put(&mut all);
                }
            }
            let mut s = Set::of(&all, want.len(), 2);
            for i in 0..n * 2 {
                if i % n == 0 {
                    let mut seen = HashSet::new();
                    s.view().each(|e| seen.insert(e.key.to_vec()));
                    assert!(seen == want && s.len() == want.len());
                    assert!(want.iter().all(|m| s.view().has(Item::new(m))));
                }
                let m = r.below(n * 3).to_string().into_bytes();
                if r.below(2) == 0 {
                    assert_eq!(s.add(Item::new(&m)), want.insert(m));
                } else {
                    assert_eq!(s.remove(Item::new(&m)), want.remove(&m));
                }
            }
        }
    }
    #[test]
    fn a_walk_sees_everything_that_stays() {
        let (mut r, mut s) = (Rng::new(3), Set::default());
        (0..5000u64).for_each(|i| assert!(s.add(Item::Int(i))));
        for grow in [true, false] {
            let (mut cur, mut seen) = (0, HashSet::new());
            loop {
                cur = s.view().scan(cur, 10, |e| seen.extend([e.key.to_vec()]));
                assert!(cur < 1 << 31);
                if cur == 0 {
                    break;
                }
                for _ in 0..40 {
                    let k = 5000 + r.below(100_000);
                    if grow {
                        s.add(Item::Int(k))
                    } else {
                        s.remove(Item::Int(k))
                    };
                }
            }
            assert!((0..5000u64).all(|i| seen.contains(i.to_string().as_bytes())));
        }
        let mut hits = HashMap::<u64, u32>::new();
        let mut t = Set::default();
        (0..1000u64).for_each(|i| assert!(t.add(Item::Int(i))));
        t.enlarge();
        for _ in 0..100_000 {
            t.view().random(&mut r, |e| {
                if let Item::Int(n) = e.key {
                    *hits.entry(n).or_default() += 1
                }
            });
        }
        assert!(hits.len() == 1000 && hits.values().all(|&n| (40..190).contains(&n)));
    }
}
