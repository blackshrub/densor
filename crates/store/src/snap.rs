//! All databases as they were at one moment, read while commands go on. There is no fork and no second process. The
//! first command that locks a segment after that moment copies its entries, 8 bytes for each key. Records themselves
//! never change while a snapshot runs, and a large collection is copied piece by piece when somebody changes it.
use crate::db::{Db, Store};
use crate::index::{HEAPED, Segment};
use crate::record::Rec;
use crate::value::{Value, View};
use std::collections::HashMap;
use std::mem::ManuallyDrop;
use std::ptr::null_mut;
use std::sync::Mutex;
use std::sync::atomic::{AtomicU32, AtomicUsize, Ordering::*};

/// One segment at the moment of the snapshot.
pub struct Kept {
    table: Vec<u64>,
    /// Large values by the place of their record. Filled when a command is about to change or drop one.
    large: HashMap<u64, Option<Value>>,
}
#[derive(Default)]
pub struct Snapshots {
    /// Number of the snapshot that runs, 0 for none.
    now: AtomicU32,
    last: AtomicU32,
    /// Segments that commands copied. They are written out first, which frees the copies.
    touched: Mutex<Vec<(u32, u32)>>,
}
/// A running snapshot. Several threads may call `next` until it is empty.
pub struct Snapshot {
    /// Number and pointer of each database.
    dbs: Vec<(usize, *const Db)>,
    at: AtomicUsize,
}
unsafe impl Send for Snapshot {}
unsafe impl Sync for Snapshot {}

impl Snapshots {
    #[inline(always)]
    pub fn active(&self) -> bool {
        self.now.load(Relaxed) != 0
    }
    /// The writer lock of the segment was just taken.
    #[inline(always)]
    pub fn keep(&self, db: &Db, g: &Segment) {
        let n = self.now.load(Relaxed);
        if n != 0 && g.kept.load(Relaxed) != n {
            self.copy(g, n);
            if !g.keep.load(Relaxed).is_null() {
                self.touched.lock().unwrap().push((db.id, db.number_of(g)));
            }
        }
    }
    #[cold]
    fn copy(&self, g: &Segment, n: u32) {
        g.kept.store(n, Relaxed);
        let mut k = Kept { table: Vec::with_capacity(g.len.load(Relaxed) as usize), large: HashMap::new() };
        g.each(|v| {
            k.table.push(v);
            if v & HEAPED != 0 {
                k.large.insert(v >> 24, None);
            }
        });
        if !k.table.is_empty() {
            g.keep.store(Box::into_raw(Box::new(k)), Release);
        }
    }
    /// Offers the value of the record at `loc` before it changes. It comes back when the snapshot has no use for it.
    #[inline]
    pub fn save(&self, g: &Segment, loc: u64, v: Value) -> Option<Value> {
        let p = if self.active() { g.keep.load(Relaxed) } else { null_mut() };
        if p.is_null() {
            return Some(v);
        }
        // SAFETY: only used under the writer lock of the segment, which the caller has.
        match unsafe { &mut *p }.large.get_mut(&loc) {
            Some(x) if x.is_none() => {
                *x = Some(v);
                None
            }
            _ => Some(v),
        }
    }
}

impl Store {
    /// Starts a snapshot, or returns None while another one runs. `f` runs at exactly that moment.
    pub fn snapshot<R>(&self, me: usize, f: impl FnOnce() -> R) -> Option<(Snapshot, R)> {
        let _w = self.epochs.stop_world(me);
        if self.snaps.active() {
            return None;
        }
        let n = self.snaps.last.load(Relaxed).wrapping_add(1).max(1);
        self.snaps.last.store(n, Relaxed);
        self.snaps.now.store(n, Relaxed);
        self.epochs.pin();
        let dbs = (0..self.dbs()).filter_map(|i| Some((i, self.db_if(i)? as *const Db))).collect();
        Some((Snapshot { dbs, at: AtomicUsize::new(0) }, f()))
    }
    /// Ends it, complete or not.
    pub fn end_snapshot(&self, me: usize, s: Snapshot) {
        {
            let _w = self.epochs.stop_world(me);
            self.snaps.now.store(0, Relaxed);
        }
        // Databases that were flushed meanwhile still exist until `unpin`.
        for (id, seg) in std::mem::take(&mut *self.snaps.touched.lock().unwrap()) {
            // SAFETY: see above. After the stop nobody else uses the copies.
            let Some(&(_, db)) = s.dbs.iter().find(|x| unsafe { &*x.1 }.id == id) else { continue };
            let p = unsafe { &*db }.segments()[seg as usize].keep.swap(null_mut(), AcqRel);
            if !p.is_null() {
                drop(unsafe { Box::from_raw(p) });
            }
        }
        self.epochs.unpin();
    }
}
impl Snapshot {
    /// The next segment that holds something, with its database.
    fn busy(&self) -> Option<(usize, &Db, usize)> {
        let mut at = self.at.load(Relaxed);
        loop {
            let (mut from, mut found) = (0, None);
            for &(n, db) in &self.dbs {
                // SAFETY: the databases exist until `end_snapshot`.
                let db = unsafe { &*db };
                let all = db.segments().len();
                if at < from + all
                    && let Some(i) = db.next_busy(at.saturating_sub(from))
                {
                    found = Some((n, db, i, from + i + 1));
                    break;
                }
                from += all;
            }
            let (n, db, i, next) = found?;
            match self.at.compare_exchange(at, next, Relaxed, Relaxed) {
                Ok(_) => return Some((n, db, i)),
                Err(x) => at = x,
            }
        }
    }
    /// Number of keys in each database at the start, for a file header. Not exact when read later.
    pub fn sizes(&self) -> Vec<(usize, usize, usize)> {
        // SAFETY: the databases exist until `end_snapshot`.
        self.dbs.iter().map(|&(i, d)| (i, unsafe { &*d }.len(), unsafe { &*d }.timed())).collect()
    }
    /// Hands all records of one more segment to `f`, with the number of their database. False when none is left.
    /// `ends` gets the database and the segment when that is over.
    pub fn next(&self, s: &Store, mut f: impl FnMut(usize, &Rec, View), ends: impl FnOnce(usize, usize)) -> bool {
        let first = || s.snaps.touched.lock().unwrap().pop();
        // A segment that a command emptied is no longer busy, but was copied before that.
        let (number, db, seg) = match first().map(Ok).or_else(|| self.busy().map(Err)).or_else(|| first().map(Ok)) {
            Some(Ok((id, seg))) => {
                // SAFETY: as above.
                let Some(&(n, db)) = self.dbs.iter().find(|x| unsafe { &*x.1 }.id == id) else { return true };
                (n, unsafe { &*db }, seg as usize)
            }
            Some(Err(x)) => x,
            None => return false,
        };
        let g = &db.segments()[seg];
        g.lock(false);
        let n = s.snaps.now.load(Relaxed);
        if g.kept.load(Relaxed) != n {
            s.snaps.copy(g, n);
        }
        // Without a copy the segment was empty at the start, or another thread took it.
        let p = g.keep.swap(null_mut(), Relaxed);
        let k = if p.is_null() { None } else { Some(*unsafe { Box::from_raw(p) }) };
        let Some(mut k) = k else {
            g.unlock(false);
            return true;
        };
        for (loc, v) in k.large.iter_mut().filter(|x| x.1.is_none()) {
            // SAFETY: the record is still in the index as it was, or its value would have been saved.
            let r = unsafe { Rec::read(s.arena.at(*loc as usize * 2)) };
            *v = ManuallyDrop::new(unsafe { Value::large(r.kind(), r.heap()) }).hold();
        }
        g.unlock(false);
        let mut tmp = vec![];
        for v in k.table {
            // SAFETY: blocks are not reused while the snapshot is pinned.
            let r = unsafe { Rec::read(s.arena.at((v >> 24) as usize * 2)) };
            match k.large.remove(&(v >> 24)).flatten() {
                Some(x) => x.with(|x| f(number, &r, x)),
                None => f(number, &r, r.small(&mut tmp)),
            }
        }
        ends(number, seg);
        true
    }
}
