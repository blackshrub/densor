//! Compression of small values against dictionaries that the server learned from its own data (zstd).
//! A packed value: number of the dictionary, original length, frame. Dictionary 0 stands for none.
use crate::bytes::{get_var, put_var};
use std::cell::{Cell, RefCell};
use std::sync::atomic::{AtomicPtr, AtomicU64, AtomicUsize, Ordering::*};
use std::sync::{Arc, Mutex, OnceLock};
use std::thread::JoinHandle;
use zstd_safe::{CCtx, CDict, CParameter, DCtx, DDict, DParameter, FrameFormat, zstd_sys as sys};

const MOST: usize = 4096;
const LEVEL: i32 = 3;
/// So many dictionaries are kept ready to pack with, 400 KB each. To make one ready takes up to a millisecond.
pub const READY: usize = 16;

/// Memory that packing and learning take while they are at work. It is no data, and goes back when they are done.
pub static WORK: AtomicU64 = AtomicU64::new(0);
/// Tells how much memory the calling thread has taken, less what it gave back.
pub static TAKEN: OnceLock<fn() -> i64> = OnceLock::new();
pub(crate) fn taken() -> i64 {
    TAKEN.get().map_or(0, |f| f())
}
thread_local! {
    /// Nobody counts what this thread takes.
    static UNCOUNTED: Cell<bool> = const { Cell::new(false) };
}
/// Counts some of the memory for work until it is dropped.
pub struct Work(u64);
impl Work {
    pub const fn new() -> Work {
        Work(0)
    }
    pub fn set(&mut self, n: usize) {
        if n as u64 != self.0 && !UNCOUNTED.get() {
            WORK.fetch_add((n as u64).wrapping_sub(self.0), Relaxed);
            self.0 = n as u64;
        }
    }
    pub fn add(&mut self, n: i64) {
        self.set((self.0 as i64 + n).max(0) as usize);
    }
}
impl Default for Work {
    fn default() -> Self {
        Self::new()
    }
}
impl Drop for Work {
    fn drop(&mut self) {
        self.set(0);
    }
}

pub struct Dictionary {
    pub id: usize,
    d: DDict<'static>,
    // After what reads it.
    raw: Box<[u8]>,
}
static DICTS: [AtomicPtr<Dictionary>; MOST] = [const { AtomicPtr::new(std::ptr::null_mut()) }; MOST];
static ADDING: Mutex<()> = Mutex::new(());

/// Dictionaries stay for the life of the process: a reader may need one at any time.
pub fn dict(id: usize) -> Option<&'static Dictionary> {
    let p = DICTS.get(id)?.load(Acquire);
    // SAFETY: entries are leaked boxes and never removed.
    if p.is_null() { None } else { Some(unsafe { &*p }) }
}
pub fn add_dict(raw: Vec<u8>) -> Option<usize> {
    let _g = ADDING.lock().unwrap();
    let id = (1..MOST).find(|&i| DICTS[i].load(Relaxed).is_null())?;
    let raw = raw.into_boxed_slice();
    // SAFETY: the bytes stay where they are and are dropped after what is made from them.
    let d = DDict::create_by_reference(unsafe { std::mem::transmute::<&[u8], &'static [u8]>(&raw) });
    DICTS[id].store(Box::into_raw(Box::new(Dictionary { id, d, raw })), Release);
    Some(id)
}
/// Removes a dictionary that only this thread knows, which runs in `aside`.
pub(crate) fn drop_dict(id: usize) {
    PACKER.with_borrow_mut(|t| {
        if let Some(t) = t {
            t.forget(id);
        }
    });
    let p = DICTS[id].swap(std::ptr::null_mut(), AcqRel);
    // SAFETY: made by `add_dict`. Only the thread that tried it had it, and that uses it no longer.
    drop(unsafe { Box::from_raw(p) });
}
/// From now on this thread shares no dictionaries with others, and nobody counts what it takes.
pub(crate) fn alone() {
    UNCOUNTED.set(true);
}
/// Runs `f` in a thread of its own that lets others go first. Nobody counts the memory it takes, so all of it has to
/// be given back in the end, and what comes from another thread has to be given back there.
pub(crate) fn aside<T: Send + 'static>(name: &str, f: impl FnOnce() -> T + Send + 'static) -> JoinHandle<T> {
    let run = move || {
        alone();
        // SAFETY: a plain call for this thread alone.
        #[cfg(unix)]
        unsafe {
            libc::setpriority(libc::PRIO_PROCESS, 0, 10)
        };
        f()
    };
    std::thread::Builder::new().name(name.into()).spawn(run).expect("the system gives no more threads")
}
/// The bytes a dictionary was made from.
pub(crate) fn raw(id: usize) -> &'static [u8] {
    dict(id).map_or(&[], |d| &d.raw)
}
/// Learns a dictionary from samples that lie one after the other in `all`. `k`: the length of the parts that are chosen.
pub fn train(all: &[u8], sizes: &[usize], size: usize, k: u32) -> Option<Vec<u8>> {
    assert!(sizes.iter().sum::<usize>() <= all.len());
    // A counter for every hash of 8 bytes.
    let f = if all.len() > 1 << 20 { 20 } else { 18 };
    let p = sys::ZDICT_fastCover_params_t {
        k,
        d: 8,
        f,
        steps: 1,
        nbThreads: 1,
        splitPoint: 1.0,
        accel: 1,
        shrinkDict: 0,
        shrinkDictMaxRegression: 0,
        zParams: sys::ZDICT_params_t { compressionLevel: LEVEL, notificationLevel: 0, dictID: 0 },
    };
    let mut d = vec![0u8; size];
    // SAFETY: the samples lie in `all`, and there is room for `size` bytes.
    let n = unsafe {
        let (d, all) = (d.as_mut_ptr() as *mut _, all.as_ptr() as *const _);
        sys::ZDICT_trainFromBuffer_fastCover(d, size, all, sizes.as_ptr(), sizes.len() as u32, p)
    };
    // SAFETY: it only looks at the number.
    if unsafe { sys::ZDICT_isError(n) } != 0 {
        return None;
    }
    d.truncate(n);
    Some(d)
}

/// Dictionaries that threads pack with, the one used last at the end. All threads share them, because each of them
/// takes up to 400 KB.
struct Pool {
    /// With the bytes that each of them takes.
    all: Vec<(usize, Ready, usize)>,
    work: Work,
}
type Ready = Arc<CDict<'static>>;
static POOL: Mutex<Pool> = Mutex::new(Pool { all: vec![], work: Work::new() });
/// Changes when a dictionary leaves the pool.
static ERA: AtomicU64 = AtomicU64::new(0);
impl Pool {
    fn find(&mut self, id: usize) -> Option<Ready> {
        let i = self.all.iter().position(|x| x.0 == id)?;
        self.all[i..].rotate_left(1);
        self.all.last().map(|x| x.1.clone())
    }
    fn count(&mut self) {
        self.work.set(self.all.iter().map(|x| x.2).sum());
    }
}
fn ready(id: usize) -> Option<Ready> {
    if !UNCOUNTED.get()
        && let Some(d) = POOL.lock().unwrap().find(id)
    {
        return Some(d);
    }
    let before = taken();
    let new = Arc::new(CDict::create_by_reference(&dict(id)?.raw, LEVEL));
    let took = (taken() - before).max(0) as usize;
    if !UNCOUNTED.get() {
        let mut p = POOL.lock().unwrap();
        if let Some(d) = p.find(id) {
            return Some(d);
        }
        if p.all.len() == READY {
            p.all.remove(0);
            ERA.fetch_add(1, Relaxed);
        }
        p.all.push((id, new.clone(), took));
        p.count();
    }
    Some(new)
}
/// What a thread needs to pack values.
struct Packer {
    c: CCtx<'static>,
    /// The dictionary in use, and others that were. They go after what uses them.
    id: usize,
    near: Vec<(usize, Ready)>,
    era: u64,
    buf: Vec<u8>,
    /// Bytes that all this takes, except the dictionaries.
    took: i64,
    work: Work,
}
/// What the last new one took.
static USUAL: AtomicUsize = AtomicUsize::new(640 << 10);
/// What a thread needs to read them.
struct Reader {
    d: DCtx<'static>,
    id: usize,
    _work: Work,
}
thread_local! {
    static PACKER: RefCell<Option<Packer>> = const { RefCell::new(None) };
    static READER: RefCell<Option<Reader>> = const { RefCell::new(None) };
}
/// Gives back the memory that this thread and the pool work with. They take it again when they need it.
pub fn rest() {
    PACKER.set(None);
    READER.set(None);
    let mut p = POOL.lock().unwrap();
    p.all.clear();
    p.count();
    ERA.fetch_add(1, Relaxed);
}
/// The same for a thread that still reads values, but packs none any more.
pub fn rest_packing() {
    PACKER.set(None);
}

impl Packer {
    fn new() -> Packer {
        let mut c = CCtx::create();
        let plain = [
            CParameter::CompressionLevel(LEVEL),
            CParameter::Format(FrameFormat::Magicless),
            CParameter::ContentSizeFlag(false),
            CParameter::ChecksumFlag(false),
            CParameter::DictIdFlag(false),
        ];
        for p in plain {
            let _ = c.set_parameter(p);
        }
        Packer { c, id: 0, near: vec![], era: 0, buf: vec![], took: 0, work: Work::new() }
    }
    /// Uses a dictionary from now on. False when there is none with this number.
    fn take(&mut self, id: usize) -> bool {
        if self.id == id {
            return true;
        }
        self.id = 0;
        if self.c.disable_dictionary().is_err() {
            return false;
        }
        let era = ERA.load(Relaxed);
        if self.era != era {
            self.near.clear();
            self.era = era;
        }
        if id == 0 {
            return true;
        }
        let d = match self.near.iter().find(|x| x.0 == id) {
            Some(x) => &x.1,
            None => {
                let Some(new) = ready(id) else { return false };
                &self.near.push_mut((id, new)).1
            }
        };
        // SAFETY: it stays where it is, and `near` changes only after the context has let go of it.
        let d: &'static CDict<'static> = unsafe { &*Arc::as_ptr(d) };
        if self.c.ref_cdict(d).is_err() {
            return false;
        }
        self.id = id;
        true
    }
    fn forget(&mut self, id: usize) {
        self.take(0);
        self.near.retain(|x| x.0 != id);
    }
}

/// Appends the packed form of `v` to `out`. Leaves `out` alone and says false when that would save less than an eighth.
pub fn pack(id: usize, v: &[u8], out: &mut Vec<u8>) -> bool {
    PACKER.with_borrow_mut(|t| {
        let (new, start) = (t.is_none(), taken());
        let t = t.get_or_insert_with(Packer::new);
        if new {
            // Before it takes it: another thread may look at the sum in between, and let keys go for it.
            t.work.set(USUAL.load(Relaxed));
        }
        t.took += taken() - start;
        if !t.take(id) {
            return false;
        }
        let start = taken();
        let room = zstd_safe::compress_bound(v.len());
        if t.buf.len() < room {
            t.buf.resize(room, 0);
        }
        let done = t.c.compress2(&mut t.buf[..], v);
        t.took += taken() - start;
        t.work.set(t.took.max(0) as usize);
        if new {
            USUAL.store(t.took.max(0) as usize, Relaxed);
        }
        let Ok(n) = done else { return false };
        if (n + 3) * 8 > v.len() * 7 {
            return false;
        }
        put_var(out, id as u64);
        put_var(out, v.len() as u64);
        out.extend_from_slice(&t.buf[..n]);
        true
    })
}
/// Length of the original value.
#[inline]
pub fn len(b: &[u8]) -> usize {
    let mut at = 0;
    get_var(b, &mut at);
    get_var(b, &mut at) as usize
}
#[inline]
pub fn dict_of(b: &[u8]) -> usize {
    get_var(b, &mut 0) as usize
}
/// Appends the original value to `out`.
pub fn unpack(b: &[u8], out: &mut Vec<u8>) {
    let mut at = 0;
    let id = get_var(b, &mut at) as usize;
    let n = get_var(b, &mut at) as usize;
    READER.with_borrow_mut(|t| {
        let t = t.get_or_insert_with(|| {
            // As for a packer: it counts before it is there.
            let (mut work, start) = (Work::new(), taken());
            work.set(96 << 10);
            let mut d = DCtx::create();
            let _ = d.set_parameter(DParameter::Format(FrameFormat::Magicless));
            work.set((taken() - start).max(0) as usize);
            Reader { d, id: 0, _work: work }
        });
        if t.id != id {
            match dict(id) {
                Some(d) => t.d.ref_ddict(&d.d).map(|_| ()).expect("dictionary"),
                None => t.d.disable_dictionary().map(|_| ()).expect("dictionary"),
            }
            t.id = id;
        }
        let from = out.len();
        out.reserve(n);
        // SAFETY: the room was reserved. Bytes become part of the vector only after the decoder wrote all of them.
        let got = unsafe {
            let room = std::slice::from_raw_parts_mut(out.as_mut_ptr().add(from), n);
            t.d.decompress(room, &b[at..])
        };
        assert!(got == Ok(n), "a packed value cannot be read (dictionary {id})");
        unsafe { out.set_len(from + n) };
    })
}
