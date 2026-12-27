//! Lists: one piece of bytes in a record while small, a `Seq` of pieces when long.
use crate::bytes::{Item, skip_item};
use crate::chunk::{Buf, Chunk};
use crate::epoch::worked;
use crate::map::{SMALL, head, set_head};
use crate::seq::{At, Items, Row, Seq};
use std::sync::Arc;

pub enum List {
    Small(Vec<u8>),
    Large(Arc<Seq<Items>>),
}
#[derive(Clone, Copy)]
pub enum ListRef<'a> {
    Small(&'a [u8]),
    Large(&'a Seq<Items>),
}
/// Start of entry number `n` in `b`, from `at` on.
fn skip(b: &[u8], mut at: usize, n: usize) -> usize {
    (0..n).for_each(|_| skip_item(b, &mut at));
    at
}

impl<'a> ListRef<'a> {
    pub fn len(&self) -> usize {
        match self {
            ListRef::Small(b) => head(b).0,
            ListRef::Large(s) => s.len(),
        }
    }
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
    pub fn enc(&self) -> u8 {
        match self {
            ListRef::Small(b) => head(b).1,
            ListRef::Large(s) => s.enc,
        }
    }
    pub fn footprint(&self) -> usize {
        match self {
            ListRef::Small(b) => b.len(),
            ListRef::Large(s) => s.footprint(),
        }
    }
    /// Hands out `count` items from number `from` on, until `f` says false.
    pub fn range(&self, from: usize, count: usize, mut f: impl FnMut(Item) -> bool) {
        let count = count.min(self.len().saturating_sub(from));
        if count == 0 {
            return;
        }
        match self {
            ListRef::Small(b) => {
                let mut at = skip(b, head(b).3, from);
                for _ in 0..count {
                    if !f(Item::read(b, &mut at)) {
                        return;
                    }
                }
            }
            ListRef::Large(s) => {
                let (at, mut i) = s.locate(from).unwrap();
                let (mut at, mut left, mut tmp) = (Some(at), count, vec![]);
                while let (Some(a), true) = (at, left > 0) {
                    let slot = s.slot(a);
                    let b = slot.c.open(&mut tmp);
                    let mut p = skip(b, 0, i);
                    for _ in i..slot.n as usize {
                        if left == 0 || !f(Item::read(b, &mut p)) {
                            return;
                        }
                        left -= 1;
                    }
                    worked(slot.n);
                    (i, at) = (0, s.next(a));
                }
            }
        }
    }
    /// The same from the end: starts at number `from` and goes down.
    pub fn range_back(&self, from: usize, count: usize, mut f: impl FnMut(Item) -> bool) {
        let count = count.min(from + 1);
        let mut part = |b: &[u8], at: usize, n: usize, most: usize| -> bool {
            let mut places = Vec::with_capacity(n);
            let mut p = at;
            for _ in 0..n {
                places.push(p);
                skip_item(b, &mut p);
            }
            places.iter().rev().take(most).all(|&p| f(Item::read(b, &mut { p })))
        };
        if from >= self.len() {
            return;
        }
        match self {
            ListRef::Small(b) => drop(part(b, head(b).3, from + 1, count)),
            ListRef::Large(s) => {
                let (at, i) = s.locate(from).unwrap();
                let (mut at, mut n, mut left, mut tmp) = (Some(at), i + 1, count, vec![]);
                while let (Some(a), true) = (at, left > 0) {
                    if !part(s.slot(a).c.open(&mut tmp), 0, n, left) {
                        return;
                    }
                    worked(n as u32);
                    left -= n.min(left);
                    at = s.prev(a);
                    n = at.map_or(0, |a| s.slot(a).n as usize);
                }
            }
        }
    }
    pub fn get<R>(&self, i: usize, f: impl FnOnce(Item) -> R) -> Option<R> {
        let (mut f, mut r) = (Some(f), None);
        self.range(i, 1, |x| {
            r = f.take().map(|f| f(x));
            false
        });
        r
    }
}
impl Default for List {
    fn default() -> Self {
        List::Small(vec![0])
    }
}
impl List {
    pub fn view(&self) -> ListRef<'_> {
        match self {
            List::Small(b) => ListRef::Small(b),
            List::Large(s) => ListRef::Large(s),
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
            List::Small(b) => {
                let (n, e, _, _) = head(b);
                if e != enc {
                    set_head(b, n, enc, false);
                }
            }
            List::Large(s) if s.enc != enc => Arc::make_mut(s).enc = enc,
            _ => {}
        }
    }
    pub fn enlarge(&mut self) {
        let List::Small(b) = self else { return };
        let (n, enc, _, at) = head(b);
        let mut s = Seq::default();
        if n > 0 {
            s.insert_piece(None, Chunk::new(&b[at..], n));
        }
        s.enc = enc;
        *self = List::Large(Arc::new(s));
    }
    pub fn push(&mut self, x: Item, front: bool) {
        if let List::Small(b) = self {
            if b.len() + x.size() < SMALL {
                let (n, enc, _, at) = head(b);
                if front {
                    let mut t = Vec::with_capacity(x.size());
                    x.put(&mut t);
                    b.splice_at(at, 0, &[&t]);
                } else {
                    x.put(b);
                }
                return set_head(b, n + 1, enc, false);
            }
            self.enlarge();
        }
        let List::Large(s) = self else { unreachable!() };
        let s = Arc::make_mut(s);
        let mut t = Vec::with_capacity(x.size());
        x.put(&mut t);
        let at = if front { s.first() } else { s.last() };
        match at {
            Some(a) if s.slot(a).c.full_len() + t.len() <= Items::BYTES && s.slot(a).n < 128 => s.change(a, |c| {
                let (n, end) = (c.count(), c.len());
                c.splice(if front { 0 } else { end }, 0, &[&t]);
                c.set_count(n + 1);
            }),
            _ => s.insert_piece(at.filter(|_| front), Chunk::new(&t, 1)),
        }
    }
    pub fn pop<R>(&mut self, front: bool, f: impl FnOnce(Item) -> R) -> Option<R> {
        let n = self.len();
        if n == 0 { None } else { self.take(if front { 0 } else { n - 1 }, f) }
    }
    /// Removes entry number `i`.
    pub fn take<R>(&mut self, i: usize, f: impl FnOnce(Item) -> R) -> Option<R> {
        match self {
            List::Small(b) => {
                let (n, enc, _, at) = head(b);
                if i >= n {
                    return None;
                }
                let at = skip(b, at, i);
                let mut end = at;
                let r = f(Item::read(b, &mut end));
                b.splice_at(at, end - at, &[]);
                set_head(b, n - 1, enc, false);
                Some(r)
            }
            List::Large(s) => {
                let (at, i) = s.locate(i)?;
                Some(Arc::make_mut(s).change(at, |c| {
                    let (n, at) = (c.count(), skip(c.raw(), 0, i));
                    let mut end = at;
                    let r = f(Item::read(c.raw(), &mut end));
                    c.splice(at, end - at, &[]);
                    c.set_count(n - 1);
                    r
                }))
            }
        }
    }
    /// Replaces entry number `i`, or inserts in front of it.
    pub fn put(&mut self, i: usize, x: Item, replace: bool) {
        let mut t = Vec::with_capacity(x.size());
        x.put(&mut t);
        if i == self.len() && !replace {
            return self.push(x, false);
        }
        if let List::Small(b) = self {
            if b.len() + t.len() < SMALL {
                let (n, enc, _, at) = head(b);
                let at = skip(b, at, i);
                let end = if replace { skip(b, at, 1) } else { at };
                b.splice_at(at, end - at, &[&t]);
                return set_head(b, n + !replace as usize, enc, false);
            }
            self.enlarge();
        }
        let List::Large(s) = self else { unreachable!() };
        let (at, i) = s.locate(i).expect("index was checked");
        Arc::make_mut(s).change(at, |c| {
            let (n, at) = (c.count(), skip(c.raw(), 0, i));
            let end = if replace { skip(c.raw(), at, 1) } else { at };
            c.splice(at, end - at, &[&t]);
            c.set_count(n + !replace as usize);
        })
    }
    /// Keeps `count` entries from number `from` on.
    pub fn trim(&mut self, from: usize, count: usize) {
        let n = self.len();
        let count = count.min(n.saturating_sub(from));
        match self {
            List::Small(b) => {
                let (_, enc, _, at) = head(b);
                let a = skip(b, at, from.min(n));
                let e = skip(b, a, count);
                b.truncate(e);
                b.splice_at(at, a - at, &[]);
                set_head(b, count, enc, false);
            }
            List::Large(s) if count == 0 => {
                let enc = s.enc;
                *self = List::default();
                self.set_enc(enc);
            }
            List::Large(s) => {
                let s = Arc::make_mut(s);
                if from + count < n {
                    let (at, i) = s.locate(from + count).unwrap();
                    if let Some(next) = s.next(at) {
                        s.remove_pieces(next, None);
                    }
                    s.change(at, |c| {
                        let end = skip(c.raw(), 0, i);
                        let len = c.len();
                        c.splice(end, len - end, &[]);
                        c.set_count(i);
                    });
                }
                if from > 0 {
                    let (at, i) = s.locate(from).unwrap();
                    s.change(at, |c| {
                        let (n, end) = (c.count(), skip(c.raw(), 0, i));
                        c.splice(0, end, &[]);
                        c.set_count(n - i);
                    });
                    // Pieces may have been joined by the change: find the first entry to keep again.
                    let gone = from - i;
                    if gone > 0 {
                        let (at, i) = s.locate(gone).unwrap();
                        debug_assert!(i == 0 || at == At(0, 0) || i > 0);
                        if at != At(0, 0) {
                            s.remove_pieces(At(0, 0), Some(at));
                        }
                        if i > 0 {
                            s.change(At(0, 0), |c| {
                                let (n, end) = (c.count(), skip(c.raw(), 0, i));
                                c.splice(0, end, &[]);
                                c.set_count(n - i);
                            });
                        }
                    }
                }
            }
        }
    }
    /// Removes up to `most` entries equal to `x`, from the front or from the back.
    pub fn remove(&mut self, x: Item, most: usize, back: bool) -> usize {
        let mut places = vec![];
        let n = self.len();
        let mut i = 0;
        let mut look = |e: Item| {
            if e == x {
                places.push(if back { n - 1 - i } else { i });
            }
            i += 1;
            places.len() < most
        };
        if back {
            self.view().range_back(n.max(1) - 1, n, &mut look)
        } else {
            self.view().range(0, n, &mut look)
        }
        if places.len() > 64 && places.len() * 8 > n {
            // Many: write the rest anew.
            places.sort_unstable();
            let (mut keep, mut i, mut p) = (List::default(), 0, 0);
            self.view().range(0, n, |e| {
                if places.get(p) == Some(&i) {
                    p += 1
                } else {
                    keep.push(e, false)
                }
                i += 1;
                true
            });
            keep.set_enc(self.view().enc());
            *self = keep;
            return places.len();
        }
        places.sort_unstable();
        places.iter().rev().for_each(|&i| assert!(self.take(i, |_| ()).is_some()));
        places.len()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::bytes::Rng;
    use std::collections::VecDeque;

    #[test]
    fn behaves_like_a_queue() {
        for (most, long) in [(60usize, 12u64), (5000, 30), (40_000, 6), (300, 9000)] {
            let (mut r, mut a, mut b) = (Rng::new(most as u64), List::default(), VecDeque::<Vec<u8>>::new());
            let mut kept: Vec<(Arc<Seq<Items>>, Vec<Vec<u8>>)> = vec![];
            for i in 0..most * 8 {
                let v =
                    if i % 3 == 0 { r.below(50).to_string().into_bytes() } else { vec![b'x'; r.below(long) as usize] };
                let (x, n, at) = (Item::new(&v), b.len(), r.below(b.len() as u64 + 1) as usize);
                let grow = b.len() < most && (i / most) % 2 == 0;
                match r.below(if grow { 6 } else { 14 }) {
                    0..=2 => (a.push(x, i % 2 == 0), if i % 2 == 0 { b.push_front(v) } else { b.push_back(v) }).0,
                    3 => (a.put(at, x, false), b.insert(at, v)).0,
                    4 if at < n => (a.put(at, x, true), b[at] = v).0,
                    5 if at < n => assert_eq!(a.take(at, |x| x.to_vec()), b.remove(at)),
                    6..=12 => assert_eq!(
                        a.pop(i % 3 == 0, |x| x.to_vec()),
                        if i % 3 == 0 { b.pop_front() } else { b.pop_back() }
                    ),
                    13 if r.below(20) == 0 => {
                        let c = r.below((n - at) as u64 + 5) as usize;
                        a.trim(at, c);
                        b = b.into_iter().skip(at).take(c).collect();
                    }
                    13 if r.below(20) == 0 => {
                        let (most, back) = (r.below(9) as usize + 1, i % 2 == 0);
                        let mut gone = 0;
                        while gone < most {
                            let p = if back { b.iter().rposition(|e| *e == v) } else { b.iter().position(|e| *e == v) };
                            let Some(p) = p else { break };
                            b.remove(p);
                            gone += 1;
                        }
                        assert_eq!(a.remove(x, most, back), gone);
                    }
                    _ => {}
                }
                assert_eq!(a.len(), b.len());
                if i % (most / 3) == 0 {
                    let mut all = vec![];
                    a.view().range(0, usize::MAX, |x| (all.push(x.to_vec()), true).1);
                    assert!(b == all);
                    let mut back = vec![];
                    a.view().range_back(b.len().max(1) - 1, b.len(), |x| (back.push(x.to_vec()), true).1);
                    assert!(back.iter().eq(b.iter().rev()));
                    if let List::Large(s) = &a {
                        kept.push((s.clone(), all));
                    }
                }
            }
            for (s, want) in kept {
                let mut all = vec![];
                ListRef::Large(&s).range(0, usize::MAX, |x| (all.push(x.to_vec()), true).1);
                assert!(all == want);
            }
        }
    }
}
