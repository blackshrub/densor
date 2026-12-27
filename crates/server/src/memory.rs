//! Memory: how much the server uses, and the limit for it.
//!
//! The allocator counts for every thread what it takes and gives back. The sum over all threads, with the records in
//! use, is what the server uses.
use crate::server::srv;
use crate::{config, script};
use densor_store::db::{Db, Local};
use densor_store::pack;
use std::cell::Cell;
use std::ptr::null_mut;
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
/// The background thread. It takes memory to pack and to learn, and gives it back.
static TIDY: OnceLock<Counter> = OnceLock::new();
/// What it used without `pack::WORK` when it began to take memory for a moment only, or NONE.
static SINCE: AtomicI64 = AtomicI64::new(NONE);
const NONE: i64 = i64::MIN;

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
    let run = move || {
        let _count = Counted::new();
        f();
    };
    std::thread::Builder::new().name(name.into()).spawn(run).expect("the system gives no more threads")
}
/// What was in use when the server had just started.
pub fn at_start() -> u64 {
    START.load(Relaxed)
}
/// What counts for the limit: changes that wait to be sent to replicas or written to the log do not, nor do clients
/// that are being closed, nor what the background thread needs to pack values.
pub fn counted() -> u64 {
    let clients = if config::CLIENT_MEMORY.on() { crate::evict::leaving() + unsettled() } else { 0 };
    let (used, work) = sum();
    used.saturating_sub(srv().feed.bytes() + clients + work + crate::tracking::on_the_way())
}
/// What the allocator really gives for so many bytes.
pub fn real(bytes: usize) -> usize {
    // SAFETY: a plain question, and the size is not zero.
    if bytes == 0 { 0 } else { unsafe { je::nallocx(bytes, 0) } }
}
/// The calling thread is the one that packs and learns.
pub fn enter_background() {
    let _ = TIDY.set(OWN.get().expect("its memory counts"));
    let _ = pack::BRIEFLY.set(|on| {
        let c = TIDY.get().expect("set before");
        SINCE.store(if on { c.net() - pack::WORK.load(Relaxed) as i64 } else { NONE }, Release);
    });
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
/// The same, and how many of them the background thread works with: they are no data.
fn sum() -> (u64, u64) {
    let (tidy, since) = (TIDY.get().map(|c| c.took.as_ptr()), SINCE.load(Acquire));
    let mut work = if since == NONE { pack::WORK.load(Relaxed) as i64 } else { 0 };
    let mut heap = ENDED.load(Relaxed);
    for c in THREADS.lock().unwrap().iter() {
        let n = c.net();
        heap += n;
        if since != NONE && Some(c.took.as_ptr()) == tidy {
            work = n - since;
        }
    }
    let n = heap.max(0) as u64 + srv().store.live() + srv().store.touched();
    if n > PEAK.load(Relaxed) {
        PEAK.fetch_max(n, Relaxed);
    }
    (n, work.max(0) as u64)
}
/// The server is ready: what it uses now is not data.
pub fn started() {
    START.store(used(), Relaxed);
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
pub fn report() -> Report {
    let sv = srv();
    let mut epoch = 1u64;
    // SAFETY: refreshes the numbers of the allocator.
    unsafe {
        je::mallctl(b"epoch\0".as_ptr() as *const _, null_mut(), null_mut(), &mut epoch as *mut u64 as *mut _, 8);
    }
    let blocks = sv.store.arena.in_use.load(Relaxed) as u64 * (2 << 20);
    let live = sv.store.live();
    let (used, work) = sum();
    let start = START.load(Relaxed);
    let (mut clients, mut replicas) = (0, 0);
    for i in sv.all_clients() {
        let copy = i.flags.load(Relaxed) & (crate::client::state::REPLICA | crate::client::state::MONITOR);
        *(if copy == crate::client::state::REPLICA { &mut replicas } else { &mut clients }) += i.memory();
    }
    let log = sv.log.bytes();
    let backlog = sv.feed.bytes().saturating_sub(log);
    let scripts = script::memory().iter().sum::<u64>();
    let index: usize = (0..sv.store.dbs()).filter_map(|n| sv.store.db_if(n)).map(index).sum();
    let overhead = start + clients + replicas + backlog + log + scripts + index as u64;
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
/// Gives pages nobody uses back to the system.
pub fn purge() {
    // SAFETY: a command to the allocator without arguments. 4096 stands for all of its arenas.
    unsafe { je::mallctl(b"arena.4096.purge\0".as_ptr() as *const _, null_mut(), null_mut(), null_mut(), 0) };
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
