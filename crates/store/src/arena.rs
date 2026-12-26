//! Memory for records: blocks of 2 MB out of one large reserved range, so that 40 bits name any record.
use std::sync::Mutex;
use std::sync::atomic::{AtomicBool, AtomicPtr, AtomicU32, AtomicU64, Ordering::*};

pub const BLOCK: usize = 2 << 20;
const RESERVE: usize = 1 << 41;
/// The first blocks stay on small pages, so that a small server stays small.
const SMALL_PAGES: usize = 16;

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
    /// Which store the block belongs to, and whether its owner has closed it.
    pub store: AtomicU32,
    pub closed: AtomicU32,
    /// A background thread works on the block.
    pub claim: AtomicU32,
    /// What the background pass knew when it last looked at the block. 0: never.
    pub looked: AtomicU32,
    /// When the pass first saw it closed.
    pub since: AtomicU64,
    /// Time of the last write, in milliseconds. Records that are moved keep the time of the block they come from.
    pub age: AtomicU64,
    /// How far an eviction has looked through the block.
    pub passed: AtomicU32,
    /// 1: an eviction has looked through what is in it before.
    pub kept: AtomicU32,
}

pub struct Arena {
    base: *mut u8,
    meta: *mut Meta,
    next: AtomicU32,
    free: Mutex<Vec<(u32, bool)>>,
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
        // SAFETY: both ranges lie inside the mapping above.
        unsafe {
            let huge = SMALL_PAGES * BLOCK;
            libc::madvise(base as *mut _, huge, libc::MADV_NOHUGEPAGE);
            libc::madvise(base.add(huge) as *mut _, RESERVE - huge, libc::MADV_HUGEPAGE);
        }
        let meta = map(RESERVE / BLOCK * size_of::<Meta>()) as *mut Meta;
        // Block 0 starts at byte 2: location 0 means "empty entry".
        Arena {
            base,
            meta,
            next: AtomicU32::new(0),
            free: Mutex::new(vec![]),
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
    pub fn alloc(&self, store: u32) -> u32 {
        let reuse = self.free.lock().unwrap().pop();
        let b = reuse.map(|b| b.0).unwrap_or_else(|| self.next.fetch_add(1, AcqRel));
        assert!((b as usize) < RESERVE / BLOCK, "address space for records is used up");
        let m = self.meta(b);
        m.live.store(0, Relaxed);
        m.used.store(2, Relaxed);
        m.min_exp.store(u64::MAX, Relaxed);
        m.store.store(store, Relaxed);
        m.closed.store(0, Relaxed);
        m.looked.store(0, Relaxed);
        m.since.store(0, Relaxed);
        m.age.store(0, Relaxed);
        m.passed.store(0, Relaxed);
        m.kept.store(0, Relaxed);
        m.claim.store(0, Relaxed);
        m.seq.store(self.seq.fetch_add(1, Relaxed), Release);
        self.in_use.fetch_add(1, Relaxed);
        b
    }
    /// Only for blocks nobody can still read. A few stay ready, the rest goes back to the system.
    pub fn release(&self, b: u32) {
        self.in_use.fetch_sub(1, Relaxed);
        self.meta(b).seq.store(0, Release);
        if self.poison.load(Relaxed) {
            // SAFETY: nobody can read the block.
            unsafe { std::ptr::write_bytes(self.at(b as usize * BLOCK + 2), 0xDD, BLOCK - 2) };
        }
        let mut free = self.free.lock().unwrap();
        let warm = free.iter().filter(|x| x.1).count() < 4 + self.in_use.load(Relaxed) as usize / 64;
        if !warm {
            // SAFETY: the block is not referenced any more. The range stays mapped and reads as zeros.
            unsafe { libc::madvise(self.at(b as usize * BLOCK) as *mut _, BLOCK, libc::MADV_DONTNEED) };
        }
        // Warm blocks are taken first, from the end of the list.
        if warm { free.push((b, true)) } else { free.insert(0, (b, false)) }
    }
}
impl Default for Arena {
    fn default() -> Self {
        Self::new()
    }
}
