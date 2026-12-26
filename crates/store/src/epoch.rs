//! Who may still look at what. Threads announce the moment they start a turn. Memory that was taken out of the index
//! is used again only when every thread has started a newer turn. The same marks allow one thread to stop all others.
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering::*, fence};
use std::sync::{Mutex, MutexGuard};

#[repr(align(128))]
struct Mark(AtomicU64);
const AWAY: u64 = u64::MAX;

pub struct Epochs {
    now: AtomicU64,
    marks: Box<[Mark]>,
    /// Oldest epoch a snapshot still reads.
    pin: AtomicU64,
    stop: AtomicBool,
    stopper: Mutex<()>,
}
pub struct Stopped<'a> {
    e: &'a Epochs,
    _g: MutexGuard<'a, ()>,
}

impl Epochs {
    pub fn new(threads: usize) -> Epochs {
        let marks = (0..threads).map(|_| Mark(AtomicU64::new(AWAY))).collect();
        Epochs {
            now: AtomicU64::new(1),
            marks,
            pin: AtomicU64::new(AWAY),
            stop: AtomicBool::new(false),
            stopper: Mutex::new(()),
        }
    }
    pub fn threads(&self) -> usize {
        self.marks.len()
    }
    /// Start of a turn. Waits while another thread has stopped the world.
    #[inline]
    pub fn enter(&self, id: usize) {
        loop {
            // The exchange is a full fence: every later load sees what was unlinked before this mark was visible.
            self.marks[id].0.store(self.now.load(Relaxed), SeqCst);
            if !self.stop.load(SeqCst) {
                return;
            }
            self.marks[id].0.store(AWAY, SeqCst);
            let mut n = 0;
            while self.stop.load(Acquire) {
                wait(&mut n);
            }
        }
    }
    #[inline]
    pub fn leave(&self, id: usize) {
        self.marks[id].0.store(AWAY, Release);
    }
    /// The number to file garbage under. Call it after the garbage was unlinked.
    #[inline]
    pub fn retire(&self) -> u64 {
        self.now.fetch_add(1, AcqRel)
    }
    /// Garbage filed under a smaller number can go. `me` holds no reference of its own. Records also wait for a
    /// running snapshot (`pinned`), index tables do not.
    pub fn safe(&self, me: usize, pinned: bool) -> u64 {
        fence(SeqCst);
        let m = self.marks.iter().enumerate().filter(|(i, _)| *i != me).map(|(_, m)| m.0.load(Acquire)).min();
        let m = m.unwrap_or(AWAY).min(self.now.load(Acquire));
        if pinned { m.min(self.pin.load(Acquire)) } else { m }
    }
    pub fn pin(&self) {
        self.pin.store(self.now.load(SeqCst), SeqCst);
    }
    pub fn unpin(&self) {
        self.pin.store(AWAY, SeqCst);
    }
    /// Waits until every other thread is between two turns, and keeps them there until the guard is dropped.
    /// The caller may be inside a turn. It must not hold a segment lock that a running thread waits for, except
    /// through `Segment::lock`, which steps aside while it waits.
    pub fn stop_world(&self, me: usize) -> Stopped<'_> {
        let mine = self.marks[me].0.load(Relaxed);
        self.marks[me].0.store(AWAY, SeqCst); // two threads that both want to stop must not wait for each other
        let g = self.stopper.lock().unwrap_or_else(|e| e.into_inner());
        self.stop.store(true, SeqCst);
        for (i, m) in self.marks.iter().enumerate() {
            let mut n = 0;
            while i != me && m.0.load(SeqCst) != AWAY {
                wait(&mut n);
            }
        }
        if mine != AWAY {
            self.marks[me].0.store(self.now.load(Relaxed), SeqCst);
        }
        Stopped { e: self, _g: g }
    }
}
impl Drop for Stopped<'_> {
    fn drop(&mut self) {
        self.e.stop.store(false, SeqCst);
    }
}

/// Spins first, then gives the core away: the holder may itself wait for a core.
#[inline]
pub fn wait(n: &mut u32) {
    *n += 1;
    if *n < 100 {
        std::hint::spin_loop();
    } else if *n < 200 {
        std::thread::yield_now();
    } else {
        std::thread::sleep(std::time::Duration::from_micros(50));
    }
}
