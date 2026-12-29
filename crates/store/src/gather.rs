//! Pieces of large values and the leaves of the index lie in memory of the allocator, which keeps pieces of one size
//! together in runs of pages.
//! When most pieces of a run are gone, because they were packed or their keys deleted, the few that are left still hold
//! all of its pages. A pass moves them to runs that are full, and the pages go back to the system.
use crate::db::{Local, Store};
use crate::tidy::Visit;
use std::ptr::NonNull;
use std::sync::OnceLock;
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};

/// Asks the allocator: room for so many bytes, if the piece at this address lies in a run with much room that nobody
/// uses, and the new room does not. The room goes back in the usual way.
pub type Better = fn(*const u8, usize) -> Option<NonNull<u8>>;
pub static BETTER: OnceLock<Better> = OnceLock::new();
/// Pieces that were moved, pieces that lie well, large values with and without a piece that was moved.
pub static MOVED: AtomicU64 = AtomicU64::new(0);
pub static LEFT: AtomicU64 = AtomicU64::new(0);
pub static KEYS: AtomicU64 = AtomicU64::new(0);
pub static KEYS_LEFT: AtomicU64 = AtomicU64::new(0);
/// When the pass that runs now began, in milliseconds (0: none runs), and how long all passes before it took.
pub static BEGAN: AtomicU64 = AtomicU64::new(0);
pub static TOOK: AtomicU64 = AtomicU64::new(0);
/// Segments of the index that one step looks through.
const SEGMENTS: usize = 16;

/// How far a pass over all large values has come.
#[derive(Default)]
pub struct Pass {
    db: usize,
    seg: usize,
    /// Large values of the last segments: database, hash of the key.
    found: Vec<(u32, u64)>,
    /// The next piece of the last of them, and how many pieces of it were moved.
    from: usize,
    moved: u64,
}
impl Store {
    /// One step of a pass. False when it is over. Not to be called inside a turn.
    pub fn gather(&self, l: &mut Local, p: &mut Pass) -> bool {
        if let Some(&(id, h)) = p.found.last() {
            let mut v = Visit::gather(p.from);
            self.visit(l, id, h, &mut v);
            p.moved += v.moved;
            MOVED.fetch_add(v.moved, Relaxed);
            LEFT.fetch_add(v.left_there, Relaxed);
            // What a snapshot holds stays where it is.
            match v.next.filter(|_| !v.again) {
                Some(n) => p.from = n,
                None => {
                    (if p.moved > 0 { &KEYS } else { &KEYS_LEFT }).fetch_add(1, Relaxed);
                    p.found.pop();
                    (p.from, p.moved) = (0, 0);
                }
            }
            return true;
        }
        if p.db >= self.dbs() {
            return false;
        }
        let turn = self.epochs.turn(l.id);
        let mut key = vec![];
        if let Some(db) = self.db_if(p.db) {
            let end = db.segments().len().min(p.seg + SEGMENTS);
            for seg in p.seg..end {
                db.lock(self, seg, false);
                if let Some(better) = BETTER.get() {
                    let (moved, left) = db.segments()[seg].gather(better, |t| self.drop_leaf(l, t));
                    MOVED.fetch_add(moved, Relaxed);
                    LEFT.fetch_add(left, Relaxed);
                }
                db.segments()[seg].large(|loc| {
                    key.clear();
                    self.rec(loc).put_key(&mut key);
                    p.found.push((db.id, self.key(&key).h));
                });
                db.unlock(seg, false);
            }
            p.seg = end;
        }
        if self.db_if(p.db).is_none_or(|d| p.seg >= d.segments().len()) {
            (p.db, p.seg) = (p.db + 1, 0);
        }
        drop(turn);
        true
    }
}
