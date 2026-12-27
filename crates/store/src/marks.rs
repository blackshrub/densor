//! Keys that nobody has to look for on an older server any more, while the data of that server moves here: they do not
//! exist there, or they were here already and left. A key stands as 128 bits of hash, so a long one costs no more.
use crate::bytes::{hash, seed};
use std::collections::HashSet;
use std::sync::Mutex;
use std::sync::atomic::{AtomicBool, Ordering::*};

pub struct Marks {
    on: AtomicBool,
    parts: Vec<Mutex<HashSet<u128>>>,
    /// Databases that take nothing from there any more.
    closed: Vec<AtomicBool>,
}
impl Marks {
    pub fn new(dbs: usize) -> Marks {
        let closed = (0..dbs).map(|_| AtomicBool::new(false)).collect();
        Marks { on: AtomicBool::new(false), parts: (0..256).map(|_| Mutex::default()).collect(), closed }
    }
    #[inline(always)]
    pub fn on(&self) -> bool {
        self.on.load(Relaxed)
    }
    pub fn start(&self) {
        self.on.store(true, SeqCst);
    }
    /// From now on every key counts as marked.
    pub fn stop(&self) {
        self.on.store(false, SeqCst);
        self.clear();
    }
    /// The same for one database.
    pub fn close(&self, db: usize) {
        self.closed[db].store(true, SeqCst);
    }
    fn print(db: usize, key: &[u8]) -> u128 {
        let n = (db as u64 + 1).wrapping_mul(0x9e37_79b9_7f4a_7c15);
        let (a, b) = (hash(seed() ^ n, key), hash(!seed().rotate_left(31) ^ n, key));
        (a as u128) << 64 | b as u128
    }
    fn part(&self, print: u128) -> &Mutex<HashSet<u128>> {
        &self.parts[(print >> 120) as usize]
    }
    pub fn add(&self, db: usize, key: &[u8]) {
        let p = Marks::print(db, key);
        self.part(p).lock().unwrap().insert(p);
    }
    /// The look at the set comes first: when it was cleared, the end is visible as well.
    pub fn has(&self, db: usize, key: &[u8]) -> bool {
        let p = Marks::print(db, key);
        self.part(p).lock().unwrap().contains(&p) || !self.on() || self.closed[db].load(SeqCst)
    }
    pub fn clear(&self) {
        self.parts.iter().for_each(|p| *p.lock().unwrap() = HashSet::new());
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn marks_are_for_one_database() {
        let m = Marks::new(4);
        assert!(m.has(0, b"a"));
        m.start();
        m.add(1, b"a");
        assert!(m.has(1, b"a") && !m.has(0, b"a") && !m.has(1, b"b"));
        m.close(2);
        assert!(m.has(2, b"b") && !m.has(3, b"b"));
        m.stop();
        assert!(m.has(0, b"b"));
    }
}
