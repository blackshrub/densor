//! Streams. A piece starts with its first id and the field names of its first entry. Entries hold the distance to that
//! id, and only values when their field names are the same.
use crate::bytes::{Item, get_var, put_var, skip_item, var_len};
use crate::chunk::Chunk;
use crate::epoch::worked;
use crate::seq::{At, Row, Seq};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Default, Debug, Hash)]
pub struct Id {
    pub ms: u64,
    pub seq: u64,
}
impl Id {
    pub const MAX: Id = Id { ms: u64::MAX, seq: u64::MAX };
    pub const ZERO: Id = Id { ms: 0, seq: 0 };
    pub fn next(self) -> Option<Id> {
        match (self.ms, self.seq) {
            (u64::MAX, u64::MAX) => None,
            (ms, u64::MAX) => Some(Id { ms: ms + 1, seq: 0 }),
            (ms, seq) => Some(Id { ms, seq: seq + 1 }),
        }
    }
    pub fn prev(self) -> Option<Id> {
        match (self.ms, self.seq) {
            (0, 0) => None,
            (ms, 0) => Some(Id { ms: ms - 1, seq: u64::MAX }),
            (ms, seq) => Some(Id { ms, seq: seq - 1 }),
        }
    }
}

#[derive(Clone, Copy, Debug)]
pub struct Entries;
impl Row for Entries {
    type Key = Id;
    const BYTES: usize = usize::MAX;
    const JOIN: bool = false;
    fn next(_: &[u8], _: usize) -> usize {
        unreachable!("pieces of a stream are never divided")
    }
    fn key(b: &[u8]) -> Id {
        let mut at = 0;
        Id { ms: get_var(b, &mut at), seq: get_var(b, &mut at) }
    }
}

#[derive(Clone, Debug)]
pub struct Pending {
    pub consumer: Arc<[u8]>,
    pub time: u64,
    pub count: u64,
}
#[derive(Clone, Debug, Default)]
pub struct Consumer {
    pub seen: u64,
    /// Last successful read, 0 for never.
    pub active: u64,
    pub pending: BTreeSet<Id>,
}
#[derive(Clone, Debug, Default)]
pub struct Group {
    pub last: Id,
    /// Entries read so far, None when that is not known.
    pub read: Option<u64>,
    pub pending: BTreeMap<Id, Pending>,
    pub consumers: BTreeMap<Arc<[u8]>, Consumer>,
}
#[derive(Clone, Default)]
pub struct Stream {
    pub seq: Seq<Entries>,
    pub last: Id,
    pub max_deleted: Id,
    pub added: u64,
    pub groups: BTreeMap<Vec<u8>, Arc<Group>>,
    pub asked: bool,
}

/// Head of a piece: first id, field names, where the entries start.
fn piece(b: &[u8]) -> (Id, Vec<Item<'_>>, usize) {
    let mut at = 0;
    let id = Id { ms: get_var(b, &mut at), seq: get_var(b, &mut at) };
    let n = get_var(b, &mut at) as usize;
    let names = (0..n).map(|_| Item::read(b, &mut at)).collect();
    (id, names, at)
}
fn entry_id(b: &[u8], at: &mut usize, first: Id) -> Id {
    let (ms, seq) = (get_var(b, at), get_var(b, at));
    if ms == 0 { Id { ms: first.ms, seq: first.seq.wrapping_add(seq) } } else { Id { ms: first.ms + ms, seq } }
}
/// Skips the fields of an entry whose id was read.
fn skip_fields(b: &[u8], at: &mut usize, names: usize) {
    let v = get_var(b, at);
    let items = if v & 1 == 1 { names } else { (v >> 1) as usize * 2 };
    (0..items).for_each(|_| skip_item(b, at));
}

pub type Fields<'a> = [(Item<'a>, Item<'a>)];
const NODE: usize = 4096;

impl Stream {
    pub fn len(&self) -> usize {
        self.seq.len()
    }
    pub fn is_empty(&self) -> bool {
        self.seq.is_empty()
    }
    pub fn footprint(&self) -> usize {
        let groups: usize =
            self.groups.iter().map(|(k, g)| k.len() + 200 + g.pending.len() * 120 + g.consumers.len() * 120).sum();
        self.seq.footprint() + groups + size_of::<Self>()
    }
    /// Adds an entry. The id must be larger than `last`. `most` is the number of entries for one piece.
    pub fn append(&mut self, id: Id, fields: &Fields, most: usize, bytes: usize) {
        let bytes = if bytes == 0 { NODE } else { bytes };
        let most = if most == 0 { 128 } else { most.min(128) };
        let last = self.seq.last().filter(|&a| {
            let s = self.seq.slot(a);
            (s.n as usize) < most && s.c.full_len() < bytes
        });
        let encode = |first: Id, names: &[Item]| {
            let mut t = Vec::with_capacity(64);
            put_var(&mut t, id.ms - first.ms);
            put_var(&mut t, if id.ms == first.ms { id.seq - first.seq } else { id.seq });
            let same = names.len() == fields.len() && names.iter().zip(fields).all(|(n, f)| *n == f.0);
            put_var(&mut t, (fields.len() as u64) << 1 | same as u64);
            for (k, v) in fields {
                if !same {
                    k.put(&mut t);
                }
                v.put(&mut t);
            }
            t
        };
        match last {
            Some(a) => self.seq.change(a, |c| {
                let (first, names, _) = piece(c.raw());
                let t = encode(first, &names);
                let n = c.count();
                c.push(&t);
                c.set_count(n + 1);
            }),
            None => {
                let names: Vec<Item> = fields.iter().map(|f| f.0).collect();
                let mut t = Vec::with_capacity(256);
                put_var(&mut t, id.ms);
                put_var(&mut t, id.seq);
                put_var(&mut t, names.len() as u64);
                names.iter().for_each(|n| n.put(&mut t));
                t.extend(encode(id, &names));
                self.seq.insert_piece(None, Chunk::new(&t, 1));
            }
        }
        self.last = id;
        self.added += 1;
    }
    /// The piece an id is in, or the first one behind it.
    fn start(&self, id: Id) -> Option<At> {
        self.seq.search(|first, _| first <= id).or(self.seq.first())
    }
    fn walk(b: &[u8], mut f: impl FnMut(Id, &Fields) -> bool) -> bool {
        let (first, names, mut at) = piece(b);
        let mut fields = Vec::with_capacity(names.len());
        while at < b.len() {
            let id = entry_id(b, &mut at, first);
            let v = get_var(b, &mut at);
            fields.clear();
            if v & 1 == 1 {
                fields.extend(names.iter().map(|n| (*n, Item::read(b, &mut at))));
            } else {
                (0..v >> 1).for_each(|_| fields.push((Item::read(b, &mut at), Item::read(b, &mut at))));
            }
            if !f(id, &fields) {
                return false;
            }
        }
        true
    }
    /// Entries from `from` to `to`, both included, until `f` says false.
    pub fn range(&self, from: Id, to: Id, mut f: impl FnMut(Id, &Fields) -> bool) {
        let (mut at, mut tmp) = (self.start(from), vec![]);
        while let Some(a) = at {
            if self.seq.slot(a).first > to {
                return;
            }
            let go = Self::walk(self.seq.slot(a).c.open(&mut tmp), |id, x| id < from || (id <= to && f(id, x)));
            if !go {
                return;
            }
            worked(self.seq.slot(a).n);
            at = self.seq.next(a);
        }
    }
    pub fn range_back(&self, from: Id, to: Id, mut f: impl FnMut(Id, &Fields) -> bool) {
        let mut tmp = vec![];
        let mut at = self.seq.search(|first, _| first <= to);
        while let Some(a) = at {
            let b = self.seq.slot(a).c.open(&mut tmp);
            let (first, names, mut p) = piece(b);
            let mut places = vec![];
            while p < b.len() {
                places.push(p);
                entry_id(b, &mut p, first);
                skip_fields(b, &mut p, names.len());
            }
            for &q in places.iter().rev() {
                let mut p = q;
                let id = entry_id(b, &mut p, first);
                if id > to {
                    continue;
                }
                if id < from {
                    return;
                }
                let v = get_var(b, &mut p);
                let fields: Vec<_> = if v & 1 == 1 {
                    names.iter().map(|n| (*n, Item::read(b, &mut p))).collect()
                } else {
                    (0..v >> 1).map(|_| (Item::read(b, &mut p), Item::read(b, &mut p))).collect()
                };
                if !f(id, &fields) {
                    return;
                }
            }
            worked(places.len() as u32);
            at = self.seq.prev(a);
        }
    }
    pub fn has(&self, id: Id) -> bool {
        let mut hit = false;
        self.range(id, id, |_, _| (hit = true, false).1);
        hit
    }
    /// The first id, or 0-0 when empty.
    pub fn first(&self) -> Id {
        let mut r = Id::ZERO;
        self.range(Id::ZERO, Id::MAX, |id, _| (r = id, false).1);
        r
    }
    pub fn delete(&mut self, id: Id) -> bool {
        let hit = self.take_out(id);
        if hit {
            self.max_deleted = self.max_deleted.max(id);
        }
        hit
    }
    fn take_out(&mut self, id: Id) -> bool {
        let Some(at) = self.seq.search(|first, _| first <= id) else { return false };
        if !self.has(id) {
            return false;
        }
        self.seq.change(at, |c| {
            let (n, b) = (c.count(), c.raw());
            let (first, names, mut p) = piece(b);
            let names = names.len();
            while p < b.len() {
                let start = p;
                let x = entry_id(b, &mut p, first);
                skip_fields(b, &mut p, names);
                if x == id {
                    c.splice(start, p - start, &[]);
                    return c.set_count(n - 1);
                }
            }
        });
        true
    }
    /// Removes entries from the start while more than `most` are left, or while ids are below `min`. `rough` removes
    /// whole pieces only. `limit` ends a rough trim early (0: no limit). Returns how many went.
    pub fn trim(&mut self, most: usize, min: Id, rough: bool, limit: usize) -> usize {
        let old = self.len();
        while let Some(at) = self.seq.first() {
            let (n, gone) = (self.seq.slot(at).n as usize, old - self.len());
            let (mut last, mut tmp) = (Id::ZERO, vec![]);
            Self::walk(self.seq.slot(at).c.open(&mut tmp), |id, _| (last = id, true).1);
            let whole = if min > Id::ZERO { last < min } else { self.len() - n >= most };
            if whole {
                if limit != 0 && gone + n > limit {
                    break;
                }
                self.seq.remove_pieces(at, self.seq.next(at));
                worked(1 + n as u32 / 16);
                continue;
            }
            if rough {
                break;
            }
            let mut ids = vec![];
            let mut left = self.len();
            Self::walk(self.seq.slot(at).c.open(&mut tmp), |id, _| {
                let go = if min > Id::ZERO { id < min } else { left > most };
                if go {
                    ids.push(id);
                    left -= 1;
                }
                go
            });
            ids.into_iter().for_each(|id| assert!(self.take_out(id)));
            break;
        }
        old - self.len()
    }
    pub fn pieces(&self) -> usize {
        std::iter::successors(self.seq.first(), |a| self.seq.next(*a)).count()
    }
    /// Group for changes.
    pub fn group(&mut self, name: &[u8]) -> Option<&mut Group> {
        self.groups.get_mut(name).map(Arc::make_mut)
    }
    /// Bytes of an entry head, to size buffers.
    pub fn id_size(id: Id) -> usize {
        var_len(id.ms) + var_len(id.seq)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::bytes::Rng;

    #[test]
    fn behaves_like_a_sorted_list_of_entries() {
        let (mut r, mut s, mut m) = (Rng::new(5), Stream::default(), vec![]);
        let mut id = Id { ms: 1, seq: u64::MAX - 3 };
        for i in 0..6000u64 {
            id = if r.below(3) == 0 {
                Id { ms: id.ms + r.below(1 << 30) + 1, seq: r.below(1 << 40) }
            } else {
                id.next().unwrap()
            };
            let mut f = vec![
                (b"name".to_vec(), i.to_string().into_bytes()),
                (b"text".to_vec(), vec![b'x'; r.below(50) as usize]),
            ];
            if r.below(10) == 0 {
                f.push((b"more".to_vec(), vec![]));
            }
            let x: Vec<_> = f.iter().map(|(a, b)| (Item::new(a), Item::new(b))).collect();
            s.append(id, &x, 100, 4096);
            m.push((id, f));
            if r.below(4) == 0 {
                let k = r.below(m.len() as u64) as usize;
                let (id, _) = m.remove(k);
                assert!(s.delete(id) && !s.delete(id));
            }
            if i == 4000 {
                assert_eq!(s.trim(1500, Id::ZERO, false, 0), m.len() - 1500);
                m.drain(..m.len() - 1500);
                let min = m[700].0;
                assert_eq!(s.trim(0, min, false, 0), 700);
                m.drain(..700);
            }
            assert_eq!(s.len(), m.len());
        }
        let own = |x: &Fields| x.iter().map(|(a, b)| (a.to_vec(), b.to_vec())).collect::<Vec<_>>();
        for (a, b) in [(0, m.len() - 1), (100, 900), (1200, 1200)] {
            let (from, to) = (m[a].0, m[b].0);
            let mut got = vec![];
            s.range(from, to, |id, x| (got.push((id, own(x))), true).1);
            assert!(got == m[a..=b]);
            got.clear();
            s.range_back(from, to, |id, x| (got.push((id, own(x))), true).1);
            got.reverse();
            assert!(got == m[a..=b]);
        }
        assert_eq!(s.first(), m[0].0);
    }
}
