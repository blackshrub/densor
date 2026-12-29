//! Memory for records: blocks of 2 MB out of one large reserved range, so that 40 bits name any record.
use std::sync::atomic::{AtomicBool, AtomicPtr, AtomicU32, AtomicU64, Ordering::*};
use std::sync::{Condvar, Mutex};
use std::time::{Duration, Instant};

pub const BLOCK: usize = 2 << 20;
const RESERVE: usize = 1 << 41;
/// A server that needs fewer blocks than this gets each page when it writes to it, so that it stays small.
const SMALL: u32 = 16;
/// So long the need for blocks is watched before it is judged.
const WATCH: Duration = Duration::from_millis(50);
/// So long blocks that nobody uses keep their memory when nobody needs new ones.
const KEEP: Duration = Duration::from_secs(5);
/// Less than this at the end of a block is not worth a call.
const TAIL: usize = 64 << 10;

#[repr(C)]
pub struct Meta {
    /// Bytes of records the index still points to.
    pub live: AtomicU32,
    /// Bytes written so far, updated at the end of a turn. Everything below may be walked.
    pub used: AtomicU32,
    /// Earliest expiry of a record in this block, or `u64::MAX`.
    pub min_exp: AtomicU64,
    /// Order in which blocks were opened. 0: not in use.
    pub seq: AtomicU64,
    /// Which store the block belongs to.
    pub store: AtomicU32,
    /// 0: a thread writes to it. 1: the background pass has asked for it. 2: nobody writes to it any more.
    pub closed: AtomicU32,
    /// 1: a thread works on the block. 2: that thread gives it back afterwards.
    pub claim: AtomicU32,
    /// What the background pass knew when it last looked at the block. 0: never.
    pub looked: AtomicU32,
    /// 1: what is in the block came from commands, and nobody has found out yet whether it can be packed.
    pub raw: AtomicU32,
    /// When the pass first saw it closed. While it is asked for: the epoch in which that happened.
    pub since: AtomicU64,
    /// Time of the last write, in milliseconds. Records that are moved keep the time of the block they come from.
    pub age: AtomicU64,
    /// How far an eviction has looked through the block.
    pub passed: AtomicU32,
    /// 1: an eviction has looked through what is in it before.
    pub kept: AtomicU32,
}

/// Blocks that nobody uses. Warm ones have their memory, the others get it page by page.
#[derive(Default)]
struct Free {
    warm: Vec<u32>,
    cold: Vec<u32>,
}
/// Whether the system gives large pages, and when to ask again.
#[derive(Default)]
struct Large {
    never: bool,
    pause: Duration,
    again: Option<Instant>,
}
pub struct Arena {
    base: *mut u8,
    meta: *mut Meta,
    next: AtomicU32,
    free: Mutex<Free>,
    /// Blocks that were taken by threads that had just filled one, and how many should be ready for them.
    taken: AtomicU32,
    goal: AtomicU32,
    /// No more than so many, however fast they are taken: the machine has little memory left.
    ahead: AtomicU32,
    large: Mutex<Large>,
    bell: Mutex<bool>,
    ring: Condvar,
    seq: AtomicU64,
    pub in_use: AtomicU32,
    /// For tests: released blocks are overwritten at once, so that a late reader notices.
    pub poison: AtomicBool,
}
unsafe impl Send for Arena {}
unsafe impl Sync for Arena {}

pub(crate) fn map(bytes: usize) -> *mut u8 {
    // SAFETY: a fresh private mapping, nothing else refers to it. NORESERVE: only touched pages count.
    let p = unsafe {
        let flags = libc::MAP_PRIVATE | libc::MAP_ANONYMOUS | libc::MAP_NORESERVE;
        libc::mmap(std::ptr::null_mut(), bytes, libc::PROT_READ | libc::PROT_WRITE, flags, -1, 0)
    };
    assert!(p != libc::MAP_FAILED, "cannot reserve address space: {}", std::io::Error::last_os_error());
    p as *mut u8
}

/// Types for which zero bytes are a valid value, so that fresh memory of the system can be used as it is.
///
/// # Safety
/// Zero bytes make a valid value that needs no drop.
pub unsafe trait Zero {}
// SAFETY: numbers and an empty pointer.
unsafe impl Zero for AtomicU32 {}
unsafe impl Zero for AtomicU64 {}
unsafe impl<T> Zero for AtomicPtr<T> {}
/// A long list that starts with zeros. Parts that nobody ever writes to use no memory.
pub struct Zeros<T: Zero> {
    p: *mut T,
    n: usize,
}
// SAFETY: it owns what it points to, like a box.
unsafe impl<T: Zero + Send> Send for Zeros<T> {}
unsafe impl<T: Zero + Sync> Sync for Zeros<T> {}
impl<T: Zero> Zeros<T> {
    pub fn new(n: usize) -> Zeros<T> {
        let bytes = n * size_of::<T>();
        let p = map(bytes);
        // SAFETY: advice for our own mapping. With large pages one entry would take 2 MB.
        unsafe { libc::madvise(p as *mut _, bytes, libc::MADV_NOHUGEPAGE) };
        Zeros { p: p as *mut T, n }
    }
}
impl<T: Zero> std::ops::Deref for Zeros<T> {
    type Target = [T];
    #[inline(always)]
    fn deref(&self) -> &[T] {
        // SAFETY: `n` entries are mapped, and any bytes that were written came from an entry.
        unsafe { std::slice::from_raw_parts(self.p, self.n) }
    }
}
impl<T: Zero> Drop for Zeros<T> {
    fn drop(&mut self) {
        // SAFETY: the mapping of `new`, which nobody else uses.
        unsafe { libc::munmap(self.p as *mut _, self.n * size_of::<T>()) };
    }
}

impl Arena {
    pub fn new() -> Arena {
        let raw = map(RESERVE + BLOCK) as usize;
        let base = ((raw + BLOCK - 1) & !(BLOCK - 1)) as *mut u8;
        let meta = map(RESERVE / BLOCK * size_of::<Meta>()) as *mut Meta;
        // Block 0 starts at byte 2: location 0 means "empty entry".
        Arena {
            base,
            meta,
            next: AtomicU32::new(0),
            free: Default::default(),
            taken: AtomicU32::new(0),
            goal: AtomicU32::new(0),
            ahead: AtomicU32::new(u32::MAX),
            large: Default::default(),
            bell: Mutex::new(false),
            ring: Condvar::new(),
            seq: AtomicU64::new(1),
            in_use: AtomicU32::new(0),
            poison: AtomicBool::new(false),
        }
    }
    #[inline(always)]
    pub fn at(&self, byte: usize) -> *mut u8 {
        debug_assert!(byte < RESERVE);
        // SAFETY: inside the reserved range.
        unsafe { self.base.add(byte) }
    }
    #[inline(always)]
    pub fn offset(&self, p: *const u8) -> usize {
        p as usize - self.base as usize
    }
    #[inline(always)]
    pub fn meta(&self, block: u32) -> &Meta {
        debug_assert!((block as usize) < RESERVE / BLOCK);
        // SAFETY: the array covers every block, zeroed pages are valid atomics.
        unsafe { &*self.meta.add(block as usize) }
    }
    /// One more than the highest block ever used.
    pub fn top(&self) -> u32 {
        self.next.load(Acquire)
    }
    /// The number of the block that was taken last.
    pub fn newest(&self) -> u64 {
        self.seq.load(Relaxed)
    }
    /// A new block. `more`: the caller has just filled one. Whoever writes only a little gets no memory ahead.
    pub fn alloc(&self, store: u32, more: bool) -> u32 {
        let (b, left) = {
            let mut f = self.free.lock().unwrap();
            let b = if more { f.warm.pop().or_else(|| f.cold.pop()) } else { f.cold.pop() };
            (b, f.warm.len() as u32)
        };
        if more {
            self.taken.fetch_add(1, Relaxed);
            if left <= self.goal.load(Relaxed) / 2 && self.in_use.load(Relaxed) >= SMALL {
                self.call();
            }
        }
        let b = b.unwrap_or_else(|| self.next.fetch_add(1, AcqRel));
        assert!((b as usize) < RESERVE / BLOCK, "address space for records is used up");
        let m = self.meta(b);
        m.live.store(0, Relaxed);
        m.used.store(2, Relaxed);
        m.min_exp.store(u64::MAX, Relaxed);
        m.store.store(store, Relaxed);
        // Whoever sees this also sees that the number of the block has changed.
        m.closed.store(0, Release);
        m.looked.store(0, Relaxed);
        m.raw.store(1, Relaxed);
        m.since.store(0, Relaxed);
        m.age.store(0, Relaxed);
        m.passed.store(0, Relaxed);
        m.kept.store(0, Relaxed);
        m.claim.store(0, Relaxed);
        m.seq.store(self.seq.fetch_add(1, Relaxed), Release);
        self.in_use.fetch_add(1, Relaxed);
        b
    }
    /// So many blocks keep their memory for the next time.
    fn most(&self) -> usize {
        let (used, goal) = (self.in_use.load(Relaxed), self.goal.load(Relaxed));
        (4 + used / 64).max(2 + goal + goal / 2).min(self.ahead.load(Relaxed)) as usize
    }
    /// Blocks that nobody uses may take so many bytes from now on.
    pub fn keep(&self, bytes: u64) {
        let most = (bytes / BLOCK as u64).min(u32::MAX as u64) as u32;
        self.ahead.store(most, Relaxed);
        if self.free.lock().unwrap().warm.len() as u64 > most as u64 {
            self.trim(most as usize);
        }
    }
    /// Gives the memory of the others back to the system.
    fn trim(&self, most: usize) {
        let old: Vec<u32> = {
            let mut f = self.free.lock().unwrap();
            let over = f.warm.len().saturating_sub(most);
            f.warm.drain(..over).collect()
        };
        for b in old {
            // SAFETY: nobody uses the block. The range stays mapped and reads as zeros.
            unsafe { libc::madvise(self.at(b as usize * BLOCK) as *mut _, BLOCK, libc::MADV_DONTNEED) };
            self.free.lock().unwrap().cold.push(b);
        }
    }
    /// Gives the memory behind the last record back to the system. Nobody writes to the block meanwhile, and it is not
    /// released.
    pub(crate) fn cut(&self, b: u32) {
        let from = (self.meta(b).used.load(Relaxed) as usize).next_multiple_of(4096);
        if from + TAIL <= BLOCK {
            // SAFETY: nobody has anything there. The range stays mapped and reads as zeros.
            unsafe { libc::madvise(self.at(b as usize * BLOCK + from) as *mut _, BLOCK - from, libc::MADV_DONTNEED) };
        }
    }
    /// Only for blocks nobody can still read.
    pub fn release(&self, b: u32) {
        self.in_use.fetch_sub(1, Relaxed);
        self.meta(b).seq.store(0, Release);
        if self.poison.load(Relaxed) {
            // SAFETY: nobody can read the block.
            unsafe { std::ptr::write_bytes(self.at(b as usize * BLOCK + 2), 0xDD, BLOCK - 2) };
        }
        self.free.lock().unwrap().warm.push(b);
        self.trim(self.most());
    }

    // ---- blocks that are ready before somebody needs them

    fn call(&self) {
        let mut b = self.bell.lock().unwrap();
        if !*b {
            *b = true;
            self.ring.notify_one();
        }
    }
    /// Work of an own thread, which calls this again and again: waits until blocks are needed, and makes some ready.
    /// The system may take long to find a large page, and whoever writes should not have to wait for that.
    pub fn prepare(&self) {
        let quiet = self.taken.load(Relaxed) == 0 && self.goal.load(Relaxed) <= 1 + self.in_use.load(Relaxed) / 64;
        let mut b = self.bell.lock().unwrap();
        if quiet && !*b {
            b = self.ring.wait_timeout_while(b, KEEP, |b| !*b).unwrap().0;
            if !*b {
                drop(b);
                self.trim(0);
                b = self.bell.lock().unwrap();
            }
        }
        while quiet && !*b {
            b = self.ring.wait(b).unwrap();
        }
        *b = false;
        drop(b);
        let since = Instant::now();
        let taken = self.taken.swap(0, Relaxed);
        let (used, goal) = (self.in_use.load(Relaxed), self.goal.load(Relaxed));
        let goal = if used < SMALL {
            0
        } else {
            (2 * taken).max(goal - goal.div_ceil(8)).clamp(1 + used / 64, (1 + used / 16).min(256).max(1 + used / 64))
        };
        let goal = goal.min(self.ahead.load(Relaxed));
        self.goal.store(goal, Relaxed);
        loop {
            let b = {
                let mut f = self.free.lock().unwrap();
                if f.warm.len() as u32 >= self.goal.load(Relaxed) {
                    break;
                }
                f.cold.pop()
            };
            let b = b.unwrap_or_else(|| self.next.fetch_add(1, AcqRel));
            self.fill(b);
            self.free.lock().unwrap().warm.push(b);
        }
        self.trim(self.most());
        let b = self.bell.lock().unwrap();
        // It rings when half of them are gone.
        let _ = self.ring.wait_timeout_while(b, WATCH.saturating_sub(since.elapsed()), |b| !*b);
    }
    /// Gives a block its memory, as one large page if the system has one.
    fn fill(&self, b: u32) {
        let p = self.at(b as usize * BLOCK);
        let advise = |a: i32| {
            // SAFETY: nobody uses the block. None of these changes what is in it.
            unsafe { libc::madvise(p as *mut _, BLOCK, a) == 0 }
        };
        // SAFETY: nobody uses the block. Byte 0 is never part of a record. A page has to be there before it can grow.
        unsafe { p.write_volatile(0) };
        let mut l = self.large.lock().unwrap();
        let since = Instant::now();
        if !l.never && l.again.is_none_or(|t| t <= since) {
            let ok = advise(libc::MADV_COLLAPSE);
            l.never = !ok && std::io::Error::last_os_error().raw_os_error() == Some(libc::EINVAL);
            if ok && since.elapsed() < Duration::from_millis(5) {
                *l = Large::default();
            } else {
                // The system has to search for them: from now on it is asked less often.
                l.pause = (l.pause * 2).clamp(Duration::from_secs(1), Duration::from_secs(60));
                l.again = Some(Instant::now() + l.pause);
            }
            if ok {
                return;
            }
        }
        if !advise(libc::MADV_POPULATE_WRITE) {
            // SAFETY: as above.
            (0..BLOCK).step_by(4096).for_each(|i| unsafe { p.add(i).write_volatile(0) });
        }
    }
}
impl Default for Arena {
    fn default() -> Self {
        Self::new()
    }
}
