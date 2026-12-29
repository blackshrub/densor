//! Who may still look at what. Threads announce the moment they start a turn. Memory that was taken out of the index
//! is used again only when every thread has started a newer turn. The same marks allow one thread to stop all others.
//!
//! A thread that waits for others, or works for long, may do something else in between, see `Pause`.
use crate::steps;
use std::cell::Cell;
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicU64, Ordering::*, fence};
use std::sync::{Mutex, MutexGuard, TryLockError};
use std::time::{Duration, Instant};

#[repr(align(128))]
struct Mark(AtomicU64);
/// Set while a thread waits for a lock inside a turn. Others may stop the world then.
const PARKED: u64 = 1 << 63;
/// Between two turns.
const AWAY: u64 = u64::MAX;
/// So long the world goes on for the sake of a command that takes long, although somebody wants to stop it.
const PATIENCE: Duration = Duration::from_secs(1);

pub struct Epochs {
    now: AtomicU64,
    marks: Box<[Mark]>,
    /// Oldest epoch a snapshot still reads.
    pin: AtomicU64,
    stop: AtomicBool,
    /// A thread that holds locks wants to stop the world. It goes first.
    urgent: AtomicBool,
    stopper: Mutex<()>,
    /// Threads in the middle of a command that takes long.
    long: AtomicU32,
    /// See `watch`.
    watched: AtomicBool,
}
/// Why a thread has time for something else, and what that may be.
#[derive(Clone, Copy, PartialEq, Debug)]
pub enum Pause {
    /// It waits for others, in the middle of something. Nothing may touch the store.
    Waits,
    /// It waits as well and has nothing half done, but holds locks that others may wait for: only for what is quick.
    Holds,
    /// The same without locks: others may change anything.
    Open,
    /// It has work of its own to go on with, and holds locks that others know nothing of but have to respect.
    Works,
}
thread_local! {
    /// The turn this thread is in.
    static TURN: Cell<(*const Epochs, usize)> = const { Cell::new((std::ptr::null(), 0)) };
    static MEANWHILE: Cell<Option<fn(Pause) -> bool>> = const { Cell::new(None) };
    /// This thread runs a request of a client, so it may serve others in between.
    static OPEN: Cell<bool> = const { Cell::new(false) };
    /// What it does is squeezed into the work of another request on this thread, whose locks it must not wait for.
    static NESTED: Cell<bool> = const { Cell::new(false) };
    /// Work done since the last look at the clock, in steps, and how many of them come before the next one.
    static STEPS: Cell<(u32, u32)> = const { Cell::new((0, 256)) };
    /// It is one of `long`.
    static LONG: Cell<bool> = const { Cell::new(false) };
}
/// Sets what this thread does now and then while it waits for others or works for long. It may hold locks then. `f` tells
/// whether there was something to do.
pub fn meanwhile(f: fn(Pause) -> bool) {
    MEANWHILE.set(Some(f))
}
/// Whether this thread runs a request of a client from now on. Gives what was true before.
#[inline(always)]
pub fn open(on: bool) -> bool {
    OPEN.replace(on)
}
/// Whether this thread is in the middle of another request from now on. Gives what was true before.
pub fn nested(on: bool) -> bool {
    NESTED.replace(on)
}
/// To be called again and again by a command that may take long: so many steps are done, each about as much as adding an
/// element to a set. It holds no lock but those of its keys, and all that it changes is whole. What it read without a
/// lock stays valid memory, but may be out of date afterwards.
#[inline(always)]
pub fn worked(steps: u32) {
    let (n, most) = STEPS.get();
    STEPS.set((n + steps, most));
    if n + steps >= most {
        breathe();
    }
}
/// The steps since the last look took `much` times as long as they should: the next look comes sooner or later.
pub fn pace(much: f64) {
    let most = STEPS.get().1 as f64 / much.max(0.5);
    STEPS.set((0, most.clamp(8.0, 1024.0) as u32));
}
/// So many times the same, made in steps.
pub fn filled<T: Copy>(x: T, n: usize) -> Vec<T> {
    let (mut v, step) = (Vec::with_capacity(n), (16 << 10) / size_of::<T>());
    while v.len() < n {
        v.resize((v.len() + step).min(n), x);
        worked(32);
    }
    v
}
/// Like `worked`, after more work.
#[cold]
pub fn breathe() {
    STEPS.set((0, STEPS.get().1));
    if OPEN.get()
        && let Some(f) = MEANWHILE.get()
    {
        f(Pause::Works);
    }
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
            long: AtomicU32::new(0),
            watched: AtomicBool::new(false),
        }
    }
    /// From now on several threads work here. Builds for tests end when one of them looks at something that others may
    /// free without being in a turn.
    pub fn watch(&self) {
        self.watched.store(true, SeqCst);
    }
    pub(crate) fn may_look(&self) -> bool {
        !self.watched.load(Relaxed) || !TURN.get().0.is_null() || self.stop.load(SeqCst)
    }
    pub fn threads(&self) -> usize {
        self.marks.len()
    }
    /// The calling thread is in the middle of something that takes long, or not any more.
    pub fn takes_long(&self, yes: bool) {
        if LONG.replace(yes) != yes {
            if yes {
                self.long.fetch_add(1, SeqCst)
            } else {
                self.long.fetch_sub(1, SeqCst)
            };
        }
    }
    /// Other threads that are.
    fn others_long(&self) -> bool {
        self.long.load(SeqCst) > LONG.get() as u32
    }
    /// Start of a turn. Waits while another thread has stopped the world.
    #[inline]
    #[cfg_attr(feature = "steps", track_caller)]
    pub fn enter(&self, id: usize) {
        debug_assert!(!NESTED.get(), "a turn inside of a turn");
        TURN.set((self, id));
        loop {
            // The exchange is a full fence: every later load sees what was unlinked before this mark was visible.
            self.marks[id].0.store(self.now.load(Relaxed), SeqCst);
            if !self.stop.load(SeqCst) {
                steps::begins();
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
        steps::ends();
        TURN.set((std::ptr::null(), 0));
    }
    /// The turn that this thread is in already, or a new one until the guard is dropped.
    #[cfg_attr(feature = "steps", track_caller)]
    pub fn turn(&self, id: usize) -> Turn<'_> {
        let new = TURN.get().0.is_null();
        if new {
            self.enter(id);
        }
        Turn(new.then_some((self, id)))
    }
    /// As if this thread had ended its turn and started a new one. It holds no lock and keeps no reference into the store.
    pub fn renew(&self, id: usize) {
        debug_assert!(!NESTED.get(), "the turn is that of another request");
        debug_assert!(self.marks[id].0.load(Relaxed) != AWAY, "nobody would end this turn");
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
        debug_assert!(!NESTED.get(), "another request may hold locks");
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
        self.renew(id);
        let mut i = 0;
        while self.safe(id, false) <= n {
            self.step_aside(id);
            wait_open(&mut i);
        }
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
    #[cfg_attr(feature = "steps", track_caller)]
    pub fn stop_world(&self, me: usize) -> Stopped<'_> {
        self.stop_all(me, false)
    }
    /// The same for a thread that holds locks of segments, in the middle of its work. No other thread that is about
    /// to stop the world goes first. Only one thread may do this at a time.
    #[cfg_attr(feature = "steps", track_caller)]
    pub fn stop_world_holding(&self, me: usize) -> Stopped<'_> {
        self.stop_all(me, true)
    }
    #[cfg_attr(feature = "steps", track_caller)]
    fn stop_all(&self, me: usize, urgent: bool) -> Stopped<'_> {
        debug_assert!(!NESTED.get(), "another request may hold locks");
        let mine = self.marks[me].0.load(Relaxed);
        if urgent {
            self.urgent.store(true, SeqCst);
        }
        let (mut n, mut since) = (0, None);
        // Everybody would stand still until the last command is over. While one takes long they go on instead.
        let mut patient = || self.others_long() && since.get_or_insert_with(Instant::now).elapsed() < PATIENCE;
        'again: loop {
            if patient() {
                self.marks[me].0.store(mine, SeqCst);
                if !urgent && mine != AWAY {
                    self.step_aside(me);
                }
                if urgent {
                    wait_holding(&mut n)
                } else {
                    wait_open(&mut n)
                }
                continue;
            }
            if !urgent {
                // Two threads that both want to stop must not wait for each other.
                self.marks[me].0.store(mine | PARKED, SeqCst);
            }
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
                        if gives_way() || patient() {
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
                steps::stopped();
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
        steps::goes_on();
    }
}

/// To be called again and again while waiting for a lock without holding one.
#[inline]
pub fn wait_aside(n: &mut u32) {
    wait_aside_after(n, || ())
}
/// The same for a thread that has left a sign that it waits. `before` takes it away when somebody stops the world, who
/// would wait for it, and who has to end before this thread goes on.
#[inline]
pub fn wait_aside_after(n: &mut u32, before: impl FnOnce()) {
    let (e, id) = TURN.get();
    // SAFETY: the turn has not ended, so the store is still there.
    if let Some(e) = unsafe { e.as_ref() }
        && e.stopping()
    {
        before();
        e.step_aside(id);
    }
    wait_open(n)
}
/// To be called again and again while waiting for others in the middle of something.
#[inline]
pub fn wait(n: &mut u32) {
    wait_as(n, Pause::Waits)
}
/// The same while nothing is half done and no lock is held. A request that runs now can serve others meanwhile.
#[inline]
pub fn wait_open(n: &mut u32) {
    wait_as(n, if OPEN.get() { Pause::Open } else { Pause::Waits })
}
/// The same for a thread that holds locks.
#[inline]
pub fn wait_holding(n: &mut u32) {
    wait_as(n, if OPEN.get() { Pause::Holds } else { Pause::Waits })
}
/// Spins first, then gives the core away: the holder may itself wait for a core.
fn wait_as(n: &mut u32, p: Pause) {
    debug_assert!(!NESTED.get(), "who we wait for may wait for the request below");
    *n += 1;
    if *n < 100 {
        std::hint::spin_loop();
    } else if *n < 200 {
        std::thread::yield_now();
    } else {
        if (p != Pause::Waits || *n % 16 == 0)
            && let Some(f) = MEANWHILE.get()
            && f(p)
        {
            return;
        }
        std::thread::sleep(Duration::from_micros(50));
    }
}
