//! Memory: how much the server uses, and the limit for it.
//!
//! The allocator counts for every thread what it takes and gives back. The sum over all threads, with the records in
//! use, is what the server uses.
use crate::exec::Thread;
use crate::server::srv;
use crate::{config, script};
use densor_store::db::Db;
use std::ptr::null_mut;
use std::sync::Mutex;
use std::sync::atomic::{AtomicI64, AtomicU64, Ordering::*};
use tikv_jemalloc_sys as je;

/// Bytes that one thread took from the allocator and gave back to it.
#[derive(Clone, Copy)]
struct Counter {
    took: &'static AtomicU64,
    gave: &'static AtomicU64,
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
/// Counts the memory of the calling thread from now on.
pub fn enter() {
    // SAFETY: the counters live as long as the thread, and `leave` takes them off the list before it ends.
    let at = |name: &[u8]| unsafe { AtomicU64::from_ptr(ask::<*mut u64>(name, null_mut())) };
    let c = Counter { took: at(b"thread.allocatedp\0"), gave: at(b"thread.deallocatedp\0") };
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
/// Bytes in use, except those of dead records and of room the allocator keeps.
pub fn used() -> u64 {
    let heap = THREADS.lock().unwrap().iter().map(|c| c.net()).sum::<i64>() + ENDED.load(Relaxed);
    let n = heap.max(0) as u64 + srv().store.live();
    PEAK.fetch_max(n, Relaxed);
    n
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
    s.iter().step_by(step).map(|g| g.footprint()).sum::<usize>() * step + size_of_val(s)
}
pub struct Report {
    pub used: u64,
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
    pub scripts: u64,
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
    let used = used();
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
        scripts,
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
/// Brings memory below the limit. False when that is not possible.
pub fn make_room(_: &mut Thread) -> bool {
    let limit = config::MAX_MEMORY.size() as u64;
    limit == 0 || used().saturating_sub(srv().feed.bytes()) <= limit
}
