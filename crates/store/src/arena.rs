//! Memory for records: blocks of 2 MB out of one large reserved range, so that 40 bits name any record.
use std::sync::Mutex;
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicU64, Ordering::*};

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

fn map(bytes: usize) -> *mut u8 {
    // SAFETY: a fresh private mapping, nothing else refers to it. NORESERVE: only touched pages count.
    let p = unsafe {
        let flags = libc::MAP_PRIVATE | libc::MAP_ANONYMOUS | libc::MAP_NORESERVE;
        libc::mmap(std::ptr::null_mut(), bytes, libc::PROT_READ | libc::PROT_WRITE, flags, -1, 0)
    };
    assert!(p != libc::MAP_FAILED, "cannot reserve address space: {}", std::io::Error::last_os_error());
    p as *mut u8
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
