//! Which keys go when memory is short.
//!
//! Nothing is sampled. Blocks are taken in the order of their age, and records are judged by the reads they were
//! counted. What commands write is in blocks of its own: when these hold more than a fifth of all bytes, the oldest of
//! them is next. Records of common size stay, larger ones only when they were read. All other blocks form the second
//! queue. There a record goes when nobody read it since the last time, and the counts of those that stay are lowered.
//! A block that was looked through counts as new, with what is left in it. The background pass moves the rest together
//! when half of it is gone.
use crate::arena::BLOCK;
use crate::db::{Db, Key, Local, Store};
use crate::index::prefetch;
use crate::record::{EXP, HEAP, Rec};
use crate::tidy::LATE;
use std::sync::Mutex;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering::*};

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Rule {
    /// What was read least.
    Reads,
    Random,
    /// What expires first.
    Soonest,
}
#[derive(Default)]
pub struct State {
    /// Keys may go when memory is short.
    pub on: AtomicBool,
    /// Blocks to look through next, from the end, with the number each one had when it was chosen.
    next: Mutex<Vec<(u64, u32)>>,
    /// For `Soonest`: keys that expire until then go.
    until: AtomicU64,
}
impl State {
    /// After a change of the rule.
    pub fn forget(&self) {
        self.next.lock().unwrap().clear();
    }
}
/// No more records at a time once their keys take so many bytes.
const KEYS: usize = 4 << 10;
struct Pick {
    db: u32,
    h: u64,
    loc: u64,
    key: (usize, usize),
    /// Reads that keep it, for a value whose size is known only under the lock.
    unless: Option<u8>,
}
/// Records that may go. The keys of a thread are found here again and again.
#[derive(Default)]
pub struct Picks {
    list: Vec<Pick>,
    keys: Vec<u8>,
    /// The block this thread is in the middle of.
    at: Option<(u64, u32)>,
    /// Bytes of an average key.
    pub average: u64,
}
impl Picks {
    pub fn len(&self) -> usize {
        self.list.len()
    }
    pub fn is_empty(&self) -> bool {
        self.list.is_empty()
    }
    /// The list counts as used memory: with long keys it must not be what others have to go for.
    pub fn clear(&mut self) {
        self.list.clear();
        if self.keys.capacity() > 2 * KEYS { self.keys = vec![] } else { self.keys.clear() }
    }
    /// The number of the database, the hash, and the key.
    pub fn key(&self, i: usize) -> (u32, Key<'_>) {
        let p = &self.list[i];
        (p.db, Key { b: &self.keys[p.key.0..p.key.1], h: p.h })
    }
    fn large(&self, size: usize) -> u8 {
        let size = size as u64;
        (size * 4 > self.average * 5) as u8 + (size > self.average * 4) as u8
    }
}

impl Store {
    /// When the block of a record was written last, in milliseconds.
    pub fn age(&self, r: &Rec) -> u64 {
        self.arena.meta((self.arena.offset(r.p) / BLOCK) as u32).age.load(Relaxed)
    }
    /// Finds about `most` records that may go. False when there is no block to look through. The caller is inside a
    /// turn, holds no lock, and comes back when the list is empty, unless no key is left that may go.
    pub fn pick(&self, l: &mut Local, rule: Rule, timed: bool, most: usize, p: &mut Picks) -> bool {
        p.clear();
        for _ in 0..64 {
            let Some((seq, b)) = p.at.take().or_else(|| self.next_block_to_pass(l, rule, timed)) else { return false };
            if !self.claim(b) {
                continue;
            }
            if self.arena.meta(b).seq.load(Acquire) == seq && self.pass(l, b, rule, timed, most, p) {
                p.at = Some((seq, b));
            }
            self.unclaim(b);
            if !p.list.is_empty() {
                break;
            }
        }
        true
    }
    fn next_block_to_pass(&self, l: &mut Local, rule: Rule, timed: bool) -> Option<(u64, u32)> {
        let mut q = self.evict.next.lock().unwrap();
        if q.is_empty() {
            *q = self.choose(l, rule, timed);
        }
        q.pop()
    }
    /// Lists the blocks that are next.
    fn choose(&self, l: &mut Local, rule: Rule, timed: bool) -> Vec<(u64, u32)> {
        let (mut fresh, mut kept) = (vec![], vec![]);
        let (mut all, mut new) = (0, 0);
        for b in 0..self.arena.top() {
            let m = self.arena.meta(b);
            let (seq, live) = (m.seq.load(Acquire), m.live.load(Relaxed) as u64);
            if seq == 0 || live == 0 || timed && m.min_exp.load(Relaxed) == u64::MAX {
                continue;
            }
            // Data that is still being loaded into a database behind another one is left alone.
            let seen = |d: &Db| (d.number.load(Relaxed) as usize) < self.dbs();
            if !self.owner(m.store.load(Acquire)).is_some_and(seen) {
                continue;
            }
            all += live;
            let x = (m.age.load(Relaxed), seq, b, live);
            if m.kept.load(Relaxed) == 0 {
                new += live;
                fresh.push(x);
            } else {
                kept.push(x);
            }
        }
        let n = fresh.len() + kept.len();
        let most = (n / 64).max(16).min(n);
        if rule != Rule::Reads {
            fresh.append(&mut kept);
        }
        let mut list: Vec<(u64, u32)> = vec![];
        match rule {
            Rule::Reads => {
                let oldest = |v: &mut Vec<(u64, u64, u32, u64)>| {
                    if most < v.len() {
                        v.select_nth_unstable(most);
                        v.truncate(most);
                    }
                    v.sort_unstable_by(|a, b| b.cmp(a));
                };
                oldest(&mut fresh);
                oldest(&mut kept);
                while list.len() < most {
                    let from_new = new * 5 > all || kept.is_empty();
                    let x = if from_new { fresh.pop().or_else(|| kept.pop()) } else { kept.pop() };
                    let Some(x) = x else { break };
                    if from_new {
                        new = new.saturating_sub(x.3);
                    }
                    all = all.saturating_sub(x.3);
                    list.push((x.1, x.2));
                }
                list.reverse();
            }
            Rule::Random => {
                for _ in 0..most {
                    let x = fresh.swap_remove(l.rng.below(fresh.len() as u64) as usize);
                    list.push((x.1, x.2));
                }
            }
            Rule::Soonest => {
                // About a sixteenth of the keys that expire goes before the others are looked at again.
                let mut some = vec![];
                for i in 0..n.min(64) {
                    let i = if n > 64 { l.rng.below(n as u64) as usize } else { i };
                    self.some_ends(fresh[i].2, 4096 / n.min(64), n <= 8, &mut some);
                }
                some.sort_unstable();
                let until = some.get(some.len() / 16).copied().unwrap_or(u64::MAX);
                self.evict.until.store(until, Relaxed);
                // The background pass may have put off a block that has only few keys to expire, see `expire`.
                let late = until.max(l.now + LATE);
                let due = |b: u32| self.arena.meta(b).min_exp.load(Relaxed) <= late;
                list.extend(fresh.iter().filter(|x| due(x.2)).map(|x| (x.1, x.2)));
            }
        }
        list
    }
    /// When some of the keys of a block expire: the first ones, or some from everywhere in the block.
    fn some_ends(&self, b: u32, most: usize, everywhere: bool, out: &mut Vec<u64>) {
        let m = self.arena.meta(b);
        let Some(db) = self.owner(m.store.load(Acquire)) else { return };
        let (mut at, end, full) = (2, m.used.load(Acquire) as usize, out.len() + most);
        let step = if everywhere { 1 + end / 64 / most } else { 1 };
        let (mut n, mut key) = (0, vec![]);
        while at < end && out.len() < full {
            let start = b as usize * BLOCK + at;
            // SAFETY: inside a turn, the block was in use a moment ago, and records below `used` are complete.
            let r = unsafe { Rec::read(self.arena.at(start)) };
            at += r.size();
            if !r.has(EXP) {
                continue;
            }
            n += 1;
            if n % step != 0 {
                continue;
            }
            // Keys that are gone say nothing about the others.
            key.clear();
            r.put_key(&mut key);
            let h = self.key(&key).h;
            let g = db.seg(h);
            g.lock_shared();
            if g.find_loc(&self.arena, h, (start / 2) as u64).is_some() {
                out.push(r.exp);
            }
            g.unlock_shared();
        }
    }
    /// Goes on in a block, which is claimed. True when there is more in it.
    fn pass(&self, l: &Local, b: u32, rule: Rule, timed: bool, most: usize, p: &mut Picks) -> bool {
        let m = self.arena.meta(b);
        let (start, end, id) = (b as usize * BLOCK, m.used.load(Acquire) as usize, m.store.load(Acquire));
        let Some(db) = self.owner(id) else { return false };
        let kept = m.kept.load(Relaxed) as u8;
        let until = self.evict.until.load(Relaxed);
        let mut at = m.passed.load(Relaxed).max(2) as usize;
        while at < end && p.list.len() < most && p.keys.len() < KEYS {
            let ptr = self.arena.at(start + at);
            prefetch(ptr.wrapping_add(320));
            // SAFETY: as in `some_ends`, and the block is not released while it is claimed.
            let r = unsafe { Rec::read(ptr) };
            let loc = ((start + at) / 2) as u64;
            at += r.size();
            if timed && !r.has(EXP) {
                continue;
            }
            let mut unless = None;
            match rule {
                Rule::Random => {}
                Rule::Soonest if r.exp > until => continue,
                Rule::Soonest => {}
                Rule::Reads => {
                    let need = kept + if r.has(HEAP) { 2 } else { p.large(r.size()) };
                    if r.reads() >= need {
                        if kept != 0 {
                            r.less();
                        }
                        continue;
                    }
                    if r.has(HEAP) {
                        unless = Some(kept);
                    }
                }
            }
            let from = p.keys.len();
            r.put_key(&mut p.keys);
            let h = self.key(&p.keys[from..]).h;
            db.seg(h).prefetch_bucket(h);
            p.list.push(Pick { db: id, h, loc, key: (from, p.keys.len()), unless });
        }
        if at < end {
            m.passed.store(at as u32, Relaxed);
            return true;
        }
        m.passed.store(0, Relaxed);
        m.kept.store(1, Relaxed);
        m.age.store(l.now, Relaxed);
        false
    }
}
impl Db {
    /// Removes what `pick` found, unless the key changed since then or is worth its room. The lock is held. Returns
    /// the bytes it took.
    pub fn let_go(&self, s: &Store, l: &mut Local, p: &Picks, i: usize) -> Option<usize> {
        let x = &p.list[i];
        if self.id != x.db {
            return None;
        }
        let hit = self.segments()[self.seg_of(x.h)].find_loc(&s.arena, x.h, x.loc)?;
        let mut size = hit.rec.size() + 11;
        if hit.rec.has(HEAP) {
            size += self.footprint_of(&hit.rec);
            if let Some(kept) = x.unless
                && hit.rec.reads() >= kept + p.large(size)
            {
                if kept != 0 {
                    hit.rec.less();
                }
                return None;
            }
        }
        self.drop_hit(s, l, x.h, &hit);
        Some(size)
    }
}
