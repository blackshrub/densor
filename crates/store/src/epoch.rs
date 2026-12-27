//! Who may still look at what. Threads announce the moment they start a turn. Memory that was taken out of the index
//! is used again only when every thread has started a newer turn. The same marks allow one thread to stop all others.
use std::cell::Cell;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering::*, fence};
use std::sync::{Mutex, MutexGuard, TryLockError};

#[repr(align(128))]
struct Mark(AtomicU64);
/// Set while a thread waits for a lock inside a turn. Others may stop the world then.
const PARKED: u64 = 1 << 63;
/// Between two turns.
const AWAY: u64 = u64::MAX;

pub struct Epochs {
    now: AtomicU64,
    marks: Box<[Mark]>,
    /// Oldest epoch a snapshot still reads.
    pin: AtomicU64,
    stop: AtomicBool,
    /// A thread that holds locks wants to stop the world. It goes first.
    urgent: AtomicBool,
    stopper: Mutex<()>,
}
thread_local! {
    /// The turn this thread is in.
    static TURN: Cell<(*const Epochs, usize)> = const { Cell::new((std::ptr::null(), 0)) };
    static MEANWHILE: Cell<Option<fn()>> = const { Cell::new(None) };
}
/// Sets what this thread does about every millisecond while it waits for others. It may hold locks then.
pub fn meanwhile(f: fn()) {
    MEANWHILE.set(Some(f))
}
pub struct Turn<'a>(Option<(&'a Epochs, usize)>);
impl Drop for Turn<'_> {
    fn drop(&mut self) {
        if let Some((e, id)) = self.0 {
            e.leave(id);
        }
    }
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
            urgent: AtomicBool::new(false),
            stopper: Mutex::new(()),
        }
    }
    pub fn threads(&self) -> usize {
        self.marks.len()
    }
    /// Start of a turn. Waits while another thread has stopped the world.
    #[inline]
    pub fn enter(&self, id: usize) {
        TURN.set((self, id));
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
        TURN.set((std::ptr::null(), 0));
    }
    /// The turn that this thread is in already, or a new one until the guard is dropped.
    pub fn turn(&self, id: usize) -> Turn<'_> {
        let new = TURN.get().0.is_null();
        if new {
            self.enter(id);
        }
        Turn(new.then_some((self, id)))
    }
    /// As if this thread had ended its turn and started a new one. It holds no lock and keeps no reference into the store.
    pub fn renew(&self, id: usize) {
        self.marks[id].0.store(self.now.load(SeqCst), SeqCst);
        self.step_aside(id);
    }
    #[inline(always)]
    pub fn stopping(&self) -> bool {
        self.stop.load(SeqCst)
    }
    /// For a thread that waits inside a turn and holds no lock: lets another thread stop the world meanwhile. What
    /// the caller read before stays valid memory, but may be out of date.
    pub fn step_aside(&self, id: usize) {
        let mine = self.marks[id].0.load(Relaxed);
        while self.stopping() {
            self.marks[id].0.store(mine | PARKED, SeqCst);
            let mut n = 0;
            while self.stop.load(Acquire) {
                wait(&mut n);
            }
            self.marks[id].0.store(mine, SeqCst);
        }
    }
    /// Waits until every other thread has ended the turn it is in, so that nobody works with something that has
    /// changed before this call. The caller is inside a turn, holds no lock, and keeps no reference into the store.
    pub fn settle(&self, id: usize) {
        let n = self.retire();
        // As if this thread had started a new turn: two of them must not wait for each other.
        let mine = self.now.load(SeqCst);
        self.marks[id].0.store(mine | PARKED, SeqCst);
        let mut i = 0;
        while self.safe(id, false) <= n {
            wait(&mut i);
        }
        self.marks[id].0.store(mine, SeqCst);
        self.step_aside(id);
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
        let epoch = |m: u64| if m == AWAY { AWAY } else { m & !PARKED };
        let m = self.marks.iter().enumerate().filter(|(i, _)| *i != me).map(|(_, m)| epoch(m.0.load(Acquire))).min();
        let m = m.unwrap_or(AWAY).min(self.now.load(Acquire));
        if pinned { m.min(self.pin.load(Acquire)) } else { m }
    }
    pub fn pin(&self) {
        self.pin.store(self.now.load(SeqCst), SeqCst);
    }
    /// What was filed under this number or later waits for a snapshot.
    pub fn pinned(&self) -> u64 {
        self.pin.load(Acquire)
    }
    pub fn unpin(&self) {
        self.pin.store(AWAY, SeqCst);
    }
    /// Waits until every other thread is between two turns or waits for a lock, and keeps them there until the guard
    /// is dropped. The caller may be inside a turn, but holds no lock.
    pub fn stop_world(&self, me: usize) -> Stopped<'_> {
        self.stop_all(me, false)
    }
    /// The same for a thread that holds locks of segments, in the middle of its work. No other thread that is about
    /// to stop the world goes first. Only one thread may do this at a time.
    pub fn stop_world_holding(&self, me: usize) -> Stopped<'_> {
        self.stop_all(me, true)
    }
    fn stop_all(&self, me: usize, urgent: bool) -> Stopped<'_> {
        let mine = self.marks[me].0.load(Relaxed);
        if urgent {
            self.urgent.store(true, SeqCst);
        } else {
            // Two threads that both want to stop must not wait for each other.
            self.marks[me].0.store(mine | PARKED, SeqCst);
        }
        let mut n = 0;
        'again: loop {
            let g = match self.stopper.try_lock() {
                Ok(g) => g,
                Err(TryLockError::Poisoned(e)) => e.into_inner(),
                Err(TryLockError::WouldBlock) => {
                    wait(&mut n);
                    continue;
                }
            };
            let gives_way = || !urgent && self.urgent.load(SeqCst);
            if !gives_way() {
                self.stop.store(true, SeqCst);
                for (_, m) in self.marks.iter().enumerate().filter(|(i, _)| *i != me) {
                    let mut n = 0;
                    while m.0.load(SeqCst) & PARKED == 0 {
                        if gives_way() {
                            self.stop.store(false, SeqCst);
                            continue 'again;
                        }
                        wait(&mut n);
                    }
                }
                self.marks[me].0.store(mine, SeqCst);
                if urgent {
                    self.urgent.store(false, SeqCst);
                }
                return Stopped { e: self, _g: g };
            }
            drop(g);
            wait(&mut n);
        }
    }
}
impl Drop for Stopped<'_> {
    fn drop(&mut self) {
        self.e.stop.store(false, SeqCst);
    }
}

/// To be called again and again while waiting for a lock without holding one.
#[inline]
pub fn wait_aside(n: &mut u32) {
    let (e, id) = TURN.get();
    if !e.is_null() {
        // SAFETY: the turn has not ended, so the store is still there.
        unsafe { &*e }.step_aside(id);
    }
    wait(n)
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
        if *n % 16 == 0
            && let Some(f) = MEANWHILE.get()
        {
            f();
        }
        std::thread::sleep(std::time::Duration::from_micros(50));
    }
}
