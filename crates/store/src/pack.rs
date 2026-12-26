//! Compression of small values against dictionaries that the server learned from its own data (zstd).
//! A packed value: number of the dictionary, original length, frame. Dictionary 0 stands for none.
use crate::bytes::{get_var, put_var};
use std::cell::RefCell;
use std::sync::atomic::{AtomicPtr, AtomicU64, Ordering::*};
use std::sync::{Mutex, OnceLock};
use zstd_safe::{CCtx, CDict, CParameter, DCtx, DDict, DParameter, FrameFormat, zstd_sys as sys};

const MOST: usize = 4096;
const LEVEL: i32 = 3;
/// So many dictionaries are kept ready to pack with, 400 KB each. To make one ready takes up to a millisecond.
pub const READY: usize = 16;

/// Memory that packing and learning take while they are at work. It is no data, and goes back when they are done.
pub static WORK: AtomicU64 = AtomicU64::new(0);
/// Told when the calling thread begins (true) to take memory for a moment only, and when all of it is given back.
pub static BRIEFLY: OnceLock<fn(bool)> = OnceLock::new();
/// While it lives, what the thread takes is for a moment only.
pub struct Brief(());
impl Brief {
    pub fn new() -> Brief {
        BRIEFLY.get().inspect(|f| f(true));
        Brief(())
    }
}
impl Drop for Brief {
    fn drop(&mut self) {
        BRIEFLY.get().inspect(|f| f(false));
    }
}
/// Counts some of the memory for work until it is dropped.
#[derive(Default)]
pub struct Work(u64);
impl Work {
    pub fn set(&mut self, n: usize) {
        if n as u64 != self.0 {
            WORK.fetch_add((n as u64).wrapping_sub(self.0), Relaxed);
            self.0 = n as u64;
        }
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
/// Removes a dictionary that no value was ever stored with.
pub fn drop_dict(id: usize) {
    PACKER.with_borrow_mut(|t| {
        if let Some(t) = t {
            t.forget(id);
        }
    });
    let p = DICTS[id].swap(std::ptr::null_mut(), AcqRel);
    // SAFETY: made by `add_dict`. Only the thread that tried it had it, and that uses it no longer.
    drop(unsafe { Box::from_raw(p) });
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

/// What a thread needs to pack values.
struct Packer {
    c: CCtx<'static>,
    /// The dictionary in use.
    id: usize,
    /// Dictionaries to pack with, the one used last at the end. After what uses them.
    ready: Vec<(usize, Box<CDict<'static>>)>,
    buf: Vec<u8>,
    work: Work,
}
/// What a thread needs to read them.
struct Reader {
    d: DCtx<'static>,
    id: usize,
}
thread_local! {
    static PACKER: RefCell<Option<Packer>> = const { RefCell::new(None) };
    static READER: RefCell<Option<Reader>> = const { RefCell::new(None) };
}
/// Gives back the memory that this thread works with. It takes it again when it needs it.
pub fn rest() {
    PACKER.set(None);
    READER.set(None);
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
        Packer { c, id: 0, ready: vec![], buf: vec![], work: Work::default() }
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
        if id == 0 {
            return true;
        }
        let i = self.ready.iter().position(|x| x.0 == id);
        let Some(new) = i.map(|i| self.ready.remove(i)).or_else(|| {
            let d = dict(id)?;
            if self.ready.len() == READY {
                self.ready.remove(0);
            }
            Some((id, Box::new(CDict::create_by_reference(&d.raw, LEVEL))))
        }) else {
            return false;
        };
        // SAFETY: the box stays where it is, and the context lets go of it before it is dropped.
        let c: &'static CDict<'static> = unsafe { &*(&*new.1 as *const _) };
        self.ready.push(new);
        if self.c.ref_cdict(c).is_err() {
            return false;
        }
        self.id = id;
        true
    }
    fn forget(&mut self, id: usize) {
        if self.id == id {
            self.take(0);
        }
        self.ready.retain(|x| x.0 != id);
    }
    fn size(&self) -> usize {
        self.c.sizeof() + self.ready.iter().map(|x| x.1.sizeof()).sum::<usize>() + self.buf.capacity()
    }
}

/// Appends the packed form of `v` to `out`. Leaves `out` alone and says false when that would save less than an eighth.
pub fn pack(id: usize, v: &[u8], out: &mut Vec<u8>) -> bool {
    PACKER.with_borrow_mut(|t| {
        let t = t.get_or_insert_with(Packer::new);
        let new = t.id != id;
        if !t.take(id) {
            return false;
        }
        let room = zstd_safe::compress_bound(v.len());
        if t.buf.len() < room {
            t.buf.resize(room, 0);
        }
        let done = t.c.compress2(&mut t.buf[..], v);
        if new || v.len() > 1024 {
            t.work.set(t.size());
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
            let mut d = DCtx::create();
            let _ = d.set_parameter(DParameter::Format(FrameFormat::Magicless));
            Reader { d, id: 0 }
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
