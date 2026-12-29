//! Memory: how much the server uses, and the limit for it.
//!
//! The allocator counts for every thread what it takes and gives back. The sum over all threads, with the records in
//! use, is what the server uses.
use crate::server::srv;
use crate::{config, script};
use densor_store::db::{Db, Local, Store};
use densor_store::{gather, pack};
use std::cell::Cell;
use std::ptr::{NonNull, null_mut};
use std::sync::atomic::{AtomicI64, AtomicU64, Ordering::*};
use std::sync::{Mutex, OnceLock};
use tikv_jemalloc_sys as je;

/// Bytes that one thread took from the allocator and gave back to it.
#[derive(Clone, Copy)]
struct Counter {
    took: &'static AtomicU64,
    gave: &'static AtomicU64,
    /// What it was when the costs of all clients of this thread were known, see `settle`.
    settled: Option<&'static AtomicI64>,
}
impl Counter {
    fn net(&self) -> i64 {
        self.took.load(Relaxed).wrapping_sub(self.gave.load(Relaxed)) as i64
    }
}
static THREADS: Mutex<Vec<Counter>> = Mutex::new(vec![]);
/// What threads that are gone had left.
static ENDED: AtomicI64 = AtomicI64::new(0);
static PEAK: AtomicU64 = AtomicU64::new(0);
static START: AtomicU64 = AtomicU64::new(0);

/// Asks the allocator. The name ends with a zero byte.
fn ask<T: Copy>(name: &[u8], none: T) -> T {
    assert!(name.ends_with(b"\0"));
    let (mut v, mut n) = (none, size_of::<T>());
    // SAFETY: the name ends with a zero, and the answer has the size that the allocator writes.
    let r = unsafe { je::mallctl(name.as_ptr() as *const _, &mut v as *mut T as *mut _, &mut n, null_mut(), 0) };
    if r == 0 && n == size_of::<T>() { v } else { none }
}
thread_local! {
    static OWN: Cell<Option<Counter>> = const { Cell::new(None) };
}
/// Bytes this thread added, less those it gave back.
#[inline(always)]
pub fn own(l: &Local) -> i64 {
    OWN.get().map_or(0, |c| c.net()) + l.grown.get()
}
/// Counts the memory of the calling thread from now on.
pub fn enter() {
    // SAFETY: the counters live as long as the thread, and `leave` takes them off the list before it ends.
    let at = |name: &[u8]| unsafe { AtomicU64::from_ptr(ask::<*mut u64>(name, null_mut())) };
    let c = Counter { took: at(b"thread.allocatedp\0"), gave: at(b"thread.deallocatedp\0"), settled: None };
    OWN.set(Some(c));
    THREADS.lock().unwrap().push(c);
}
fn leave() {
    let own: *mut u64 = ask(b"thread.allocatedp\0", null_mut());
    let mut l = THREADS.lock().unwrap();
    if let Some(i) = l.iter().position(|c| c.took.as_ptr() == own) {
        ENDED.fetch_add(l.swap_remove(i).net(), Relaxed);
    }
}
/// Counts the memory of the thread that made it, until it is dropped.
pub struct Counted(());
impl Counted {
    pub fn new() -> Counted {
        enter();
        Counted(())
    }
}
impl Drop for Counted {
    fn drop(&mut self) {
        leave();
    }
}
/// Starts a thread whose memory counts.
pub fn thread(name: &str, f: impl FnOnce() + Send + 'static) -> std::thread::JoinHandle<()> {
    try_thread(name, f).expect("the system gives no more threads")
}
/// For work that can also be left undone.
pub fn try_thread(name: &str, f: impl FnOnce() + Send + 'static) -> std::io::Result<std::thread::JoinHandle<()>> {
    let run = move || {
        let _count = Counted::new();
        f();
    };
    // A request can run in the middle of another one, and memory that is never touched costs nothing.
    let new = std::thread::Builder::new().name(name.into()).stack_size(8 << 20);
    new.spawn(run)
}
/// What was in use when the server had just started.
pub fn at_start() -> u64 {
    START.load(Relaxed)
}
/// What counts for the limit: changes that wait to be sent to replicas or written to the log do not, nor do clients
/// that are being closed, nor what the background thread needs to pack values, nor replies that are gone in a moment,
/// nor the parts of a file that wait to be loaded.
pub fn counted() -> u64 {
    let clients = if config::CLIENT_MEMORY.on() { crate::evict::leaving() + unsettled() } else { 0 };
    let (used, work) = sum();
    let load = srv().save.load.pieces.load(Relaxed);
    used.saturating_sub(srv().feed.bytes() + clients + work + crate::tracking::on_the_way() + away() + load)
}
/// Room of replies that are gone in a moment.
pub fn away() -> u64 {
    srv().sum(|s| &s.away)
}
/// What the allocator really gives for so many bytes.
pub fn real(bytes: usize) -> usize {
    // SAFETY: a plain question, and the size is not zero.
    if bytes == 0 { 0 } else { unsafe { je::nallocx(bytes, 0) } }
}
/// The calling thread has just counted what its clients cost. With a limit for clients, what they take from now on is
/// not known until the next time: they may have to go for it, and then no key has to.
pub fn settle() {
    let Some(mut c) = OWN.get() else { return };
    let at = *c.settled.get_or_insert_with(|| {
        // Once for every worker.
        let at: &'static AtomicI64 = Box::leak(Box::default());
        let mut l = THREADS.lock().unwrap();
        l.iter_mut().filter(|x| std::ptr::eq(x.took, c.took)).for_each(|x| x.settled = Some(at));
        at
    });
    OWN.set(Some(c));
    at.store(c.net(), Relaxed);
}
/// What `f` takes or frees has nothing to do with the clients of this thread.
pub fn apart<T>(f: impl FnOnce() -> T) -> T {
    let Some((c, at)) = OWN.get().and_then(|c| c.settled.map(|s| (c, s))) else { return f() };
    let before = c.net();
    let r = f();
    at.fetch_add(c.net() - before, Relaxed);
    r
}
/// What clients of other threads took in this moment.
fn unsettled() -> u64 {
    let me = OWN.get();
    let other = |c: &&Counter| me.is_none_or(|m| !std::ptr::eq(m.took, c.took));
    let took = |c: &Counter| c.settled.map_or(0, |s| (c.net() - s.load(Relaxed)).max(0) as u64);
    THREADS.lock().unwrap().iter().filter(other).map(took).sum()
}
/// Bytes in use, except those of dead records and of room the allocator keeps.
pub fn used() -> u64 {
    sum().0
}
/// The same, and how many of them are only there to pack values and to learn: they are no data.
fn sum() -> (u64, u64) {
    let heap = ENDED.load(Relaxed) + THREADS.lock().unwrap().iter().map(|c| c.net()).sum::<i64>();
    let n = heap.max(0) as u64 + srv().store.live() + srv().store.touched();
    if n > PEAK.load(Relaxed) {
        PEAK.fetch_max(n, Relaxed);
    }
    (n, pack::WORK.load(Relaxed))
}
/// The server is ready: what it uses now is not data.
pub fn started() {
    let _ = pack::TAKEN.set(|| OWN.get().map_or(0, |c| c.net()));
    START.store(used(), Relaxed);
    BARE.store(resident().saturating_sub(used()), Relaxed);
}
/// What the process has of the machine's memory without any data and beside what the allocator gave out: the program itself.
static BARE: AtomicU64 = AtomicU64::new(0);
pub fn bare() -> u64 {
    BARE.load(Relaxed)
}
pub fn forget_peak() {
    PEAK.store(0, Relaxed);
    used();
}
/// Memory of the process that is in the memory of the machine.
pub fn resident() -> u64 {
    let s = std::fs::read_to_string("/proc/self/statm").unwrap_or_default();
    s.split(' ').nth(1).and_then(|n| n.parse::<u64>().ok()).unwrap_or(0) * 4096
}
/// Bytes of the index of a database. Of many segments only some are looked at.
pub fn index(db: &Db) -> usize {
    let s = db.segments();
    let step = (s.len() / 1024).max(1);
    s.iter().step_by(step).map(|g| g.footprint()).sum::<usize>() * step + db.touched()
}
pub struct Report {
    pub used: u64,
    /// What of it the background thread works with.
    pub work: u64,
    pub peak: u64,
    pub start: u64,
    pub resident: u64,
    /// What the allocators gave out, in pages with something in use, and in the memory of the machine.
    pub given: u64,
    pub active: u64,
    pub held: u64,
    pub clients: u64,
    pub replicas: u64,
    pub backlog: u64,
    pub log: u64,
    /// Everything that is not data.
    pub overhead: u64,
}
/// Brings the numbers of the allocator up to date.
fn refresh() {
    let mut epoch = 1u64;
    // SAFETY: the setting is one number, which is only read during the call.
    unsafe {
        je::mallctl(b"epoch\0".as_ptr() as *const _, null_mut(), null_mut(), &mut epoch as *mut u64 as *mut _, 8)
    };
}
pub fn report() -> Report {
    let sv = srv();
    refresh();
    let blocks = sv.store.arena.in_use.load(Relaxed) as u64 * (2 << 20);
    let live = sv.store.live();
    let (used, work) = sum();
    let start = START.load(Relaxed);
    let (mut clients, mut replicas) = (0, 0);
    for i in sv.awake() {
        let copy = i.flags.load(Relaxed) & (crate::client::state::REPLICA | crate::client::state::MONITOR);
        *(if copy == crate::client::state::REPLICA { &mut replicas } else { &mut clients }) += i.memory();
    }
    clients += (sv.idle() * crate::idle::COST) as u64;
    let log = sv.log.bytes();
    let backlog = sv.feed.bytes().saturating_sub(log);
    let scripts = script::memory().iter().sum::<u64>();
    let index = sv.store.sum(|d| index(d) as u64);
    let overhead = start + clients + replicas + backlog + log + scripts + index + crate::acl::password::overhead();
    Report {
        used,
        work,
        peak: PEAK.load(Relaxed),
        start,
        resident: resident(),
        given: ask::<usize>(b"stats.allocated\0", 0) as u64 + live,
        active: ask::<usize>(b"stats.active\0", 0) as u64 + blocks,
        held: ask::<usize>(b"stats.resident\0", 0) as u64 + blocks,
        clients,
        replicas,
        backlog,
        log,
        overhead: overhead.min(used),
    }
}
/// Threads of the allocator that give free pages back to the system. Without them a page only goes back when the thread
/// that took it asks for memory again: what the background pass had freed stayed for good once the clients were quiet.
pub fn background(mut on: bool) {
    let name = b"background_thread\0".as_ptr() as *const _;
    // SAFETY: the setting is one bool, which is only read during the call.
    let r = unsafe { je::mallctl(name, null_mut(), null_mut(), &mut on as *mut bool as *mut _, size_of::<bool>()) };
    if r != 0 {
        crate::log::warn(&format!(
            "The allocator does not change its background threads: {}",
            crate::text::os(&std::io::Error::from_raw_os_error(r))
        ));
    }
}
/// Bytes that the pass over loose memory has moved.
static GATHERED: AtomicU64 = AtomicU64::new(0);
/// Room for `bytes` in a better place, if more than an eighth of the run of equal pieces around `p` is not in use.
fn better_place(p: *const u8, bytes: usize) -> Option<NonNull<u8>> {
    /// How the allocator answers: the run it fills now, free pieces and all pieces of this run, its bytes, all runs.
    #[repr(C)]
    struct Run {
        filled: usize,
        free: usize,
        all: usize,
        size: usize,
        others: [usize; 2],
    }
    static NAME: OnceLock<[usize; 3]> = OnceLock::new();
    let name = NAME.get_or_init(|| {
        let (mut m, mut n) = ([0; 3], 3);
        // SAFETY: the name ends with a zero and has three parts.
        unsafe {
            je::mallctlnametomib(b"experimental.utilization.query\0".as_ptr() as *const _, m.as_mut_ptr(), &mut n)
        };
        m
    });
    let (mut r, mut n) = (Run { filled: 0, free: 0, all: 0, size: 0, others: [0; 2] }, size_of::<Run>());
    let mut q = p;
    let (to, from) = (&mut r as *mut Run as *mut _, &mut q as *mut *const u8 as *mut _);
    // SAFETY: the answer has the form of `Run`, the question is an address that the allocator gave out.
    if unsafe { je::mallctlbymib(name.as_ptr(), 3, to, &mut n, from, size_of::<*const u8>()) } != 0
        || r.free * 8 <= r.all
    {
        return None;
    }
    // Not from the store of this thread, where the pieces wait that were just moved away.
    // SAFETY: a plain request, and `bytes` is not zero.
    let new = NonNull::new(unsafe { je::mallocx(bytes, je::MALLOCX_TCACHE_NONE) } as *mut u8)?;
    if (new.as_ptr() as usize).abs_diff(p as usize) < r.size {
        // The same run: nothing would be won.
        // SAFETY: nobody has seen it.
        unsafe { je::dallocx(new.as_ptr() as *mut _, je::MALLOCX_TCACHE_NONE) };
        return None;
    }
    GATHERED.fetch_add(bytes as u64, Relaxed);
    Some(new)
}
/// Bytes that the allocator gave out, and room it holds for small pieces that nobody uses.
fn loose() -> (u64, u64) {
    refresh();
    let (given, held) = (ask::<usize>(b"stats.allocated\0", 0) as u64, ask::<usize>(b"stats.active\0", 0) as u64);
    (given, held.saturating_sub(given))
}
/// Moves the leaves of the index and the pieces of large values together when much room between them is not used, see `densor_store::gather`.
#[derive(Default)]
pub struct Gather {
    pass: Option<gather::Pass>,
    next: u64,
    /// Room that the last pass could not free, as soon as it is known.
    left: u64,
    judge: bool,
    /// After a pass that could not free much the next one waits: until much more room is there, or until this moment.
    /// Pieces come and go meanwhile. The time doubles.
    again: u64,
    wait: u64,
    /// Pieces that were moved until the end of the last pass.
    moved: u64,
}
impl Gather {
    /// Some of the work. False when there is nothing to do now.
    pub fn work(&mut self, s: &Store, l: &mut Local, now: u64) -> bool {
        if self.pass.is_none() {
            if now < self.next {
                return false;
            }
            self.next = now + 1000;
            let on = srv().config.on("activedefrag") && !s.snaps.active();
            let (given, lost) = if on { loose() } else { (0, 0) };
            // Only now is the room free that the last pass left: threads could still read it. While one moves much, new
            // data came meanwhile, or gaps that were small are large now: another pass follows.
            let moved = GATHERED.swap(0, Relaxed);
            let much = moved * 16 > lost;
            if self.judge {
                self.wait = if much { 0 } else { (self.wait * 2).clamp(5_000, 600_000) };
                self.again = now + self.wait;
            }
            self.left = if much || now >= self.again { 0 } else { self.left.max(self.judge as u64 * lost).min(lost) };
            self.judge = false;
            if lost < 4 << 20 || lost < given / 16 || lost < self.left + self.left / 4 + (1 << 20) {
                return false;
            }
            let _ = gather::BETTER.set(better_place);
            self.pass = Some(gather::Pass::default());
            self.judge = true;
            gather::BEGAN.store(now, Relaxed);
        }
        let p = self.pass.as_mut().unwrap();
        if s.gather(l, p) {
            return true;
        }
        self.pass = None;
        let took = now - gather::BEGAN.swap(0, Relaxed);
        gather::TOOK.fetch_add(took, Relaxed);
        // SAFETY: a command without arguments. Pieces that were moved away wait in the store of this thread.
        unsafe { je::mallctl(b"thread.tcache.flush\0".as_ptr() as *const _, null_mut(), null_mut(), null_mut(), 0) };
        if gather::MOVED.load(Relaxed) != self.moved {
            // Nobody is likely to fill the runs again that are empty now.
            self.moved = gather::MOVED.load(Relaxed);
            purge();
        }
        // It takes a tenth of the time of this thread at most.
        self.next = now + (10 * took).max(1000);
        false
    }
}
/// Gives pages nobody uses back to the system.
pub fn purge() {
    // SAFETY: a command to the allocator without arguments. 4096 stands for all of its arenas.
    unsafe { je::mallctl(b"arena.4096.purge\0".as_ptr() as *const _, null_mut(), null_mut(), null_mut(), 0) };
}
/// Arenas with much that nobody uses since a moment ago.
static LOOSE: Mutex<Vec<u32>> = Mutex::new(vec![]);
/// The calling thread has just freed much that it will not need soon. Giving pages back takes a while, so the main
/// thread does that.
pub fn loosen() {
    // SAFETY: a command without arguments.
    unsafe { je::mallctl(b"thread.tcache.flush\0".as_ptr() as *const _, null_mut(), null_mut(), null_mut(), 0) };
    LOOSE.lock().unwrap().push(ask(b"thread.arena\0", 4096));
}
/// For the main thread. It takes the connections, so its own arena holds what every new client needed for a moment.
pub fn purge_loose() {
    let mut l = std::mem::take(&mut *LOOSE.lock().unwrap());
    if !l.is_empty() {
        l.push(ask(b"thread.arena\0", 4096));
    }
    for i in l {
        let name = format!("arena.{i}.purge\0");
        // SAFETY: as above, and the name ends with a zero.
        unsafe { je::mallctl(name.as_ptr() as *const _, null_mut(), null_mut(), null_mut(), 0) };
    }
}
/// The numbers of the allocator in the form it prints them.
pub fn allocator_text() -> Vec<u8> {
    unsafe extern "C" fn put(to: *mut libc::c_void, s: *const libc::c_char) {
        // SAFETY: called below with a buffer of ours and texts that end with a zero.
        unsafe { (*(to as *mut Vec<u8>)).extend_from_slice(std::ffi::CStr::from_ptr(s).to_bytes()) }
    }
    let mut b: Vec<u8> = Vec::with_capacity(64 << 10);
    // SAFETY: the function gets the buffer back as its first argument, only during the call.
    unsafe { je::malloc_stats_print(Some(put), &mut b as *mut Vec<u8> as *mut _, std::ptr::null()) };
    b
}
