//! Compression of small values against dictionaries that the server learned from its own data (zstd).
//! A packed value: number of the dictionary, original length, frame. Dictionary 0 stands for none.
use crate::bytes::{get_var, put_var};
use std::cell::RefCell;
use std::sync::Mutex;
use std::sync::atomic::{AtomicPtr, Ordering::*};
use zstd_safe::{CCtx, CDict, CParameter, DCtx, DDict, DParameter, FrameFormat};

const MOST: usize = 4096;
const LEVEL: i32 = 3;

pub struct Dictionary {
    pub id: usize,
    pub raw: Vec<u8>,
    c: CDict<'static>,
    d: DDict<'static>,
}
static DICTS: [AtomicPtr<Dictionary>; MOST] = [const { AtomicPtr::new(std::ptr::null_mut()) }; MOST];
static ADDING: Mutex<()> = Mutex::new(());

/// Dictionaries stay for the life of the process: a reader may need one at any time.
pub fn dict(id: usize) -> Option<&'static Dictionary> {
    let p = DICTS.get(id)?.load(Acquire);
    // SAFETY: entries are leaked boxes and never removed.
    if p.is_null() { None } else { Some(unsafe { &*p }) }
}
pub fn add_dict(raw: Vec<u8>) -> Option<&'static Dictionary> {
    let _g = ADDING.lock().unwrap();
    let id = (1..MOST).find(|&i| DICTS[i].load(Relaxed).is_null())?;
    let (c, d) = (CDict::create(&raw, LEVEL), DDict::create(&raw));
    let p = Box::into_raw(Box::new(Dictionary { id, raw, c, d }));
    DICTS[id].store(p, Release);
    dict(id)
}
/// Removes a dictionary that no value was ever stored with.
pub fn drop_dict(id: usize) {
    let p = DICTS[id].swap(std::ptr::null_mut(), AcqRel);
    // SAFETY: made by `add_dict`. Only the thread that tried it had it, and its context uses another one now.
    drop(unsafe { Box::from_raw(p) });
}
/// Learns a dictionary from samples that lie one after the other in `all`.
pub fn train(all: &[u8], sizes: &[usize], size: usize) -> Option<Vec<u8>> {
    let mut d = vec![0u8; size];
    let n = zstd_safe::train_from_buffer(&mut d[..], all, sizes).ok()?;
    d.truncate(n);
    Some(d)
}

struct Tools {
    c: CCtx<'static>,
    cd: usize,
    d: DCtx<'static>,
    dd: usize,
    buf: Vec<u8>,
}
thread_local!(static TOOLS: RefCell<Tools> = RefCell::new(Tools::new()));

impl Tools {
    fn new() -> Tools {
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
        let mut d = DCtx::create();
        let _ = d.set_parameter(DParameter::Format(FrameFormat::Magicless));
        Tools { c, cd: 0, d, dd: 0, buf: vec![] }
    }
}

/// Appends the packed form of `v` to `out`. Leaves `out` alone and says false when that would save less than an eighth.
pub fn pack(id: usize, v: &[u8], out: &mut Vec<u8>) -> bool {
    TOOLS.with_borrow_mut(|t| {
        if t.cd != id {
            let done = match dict(id) {
                Some(d) => t.c.ref_cdict(&d.c),
                None => t.c.disable_dictionary(),
            };
            if done.is_err() || (id != 0 && dict(id).is_none()) {
                return false;
            }
            t.cd = id;
        }
        let room = zstd_safe::compress_bound(v.len());
        if t.buf.len() < room {
            t.buf.resize(room, 0);
        }
        let Ok(n) = t.c.compress2(&mut t.buf[..], v) else { return false };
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
    TOOLS.with_borrow_mut(|t| {
        if t.dd != id {
            match dict(id) {
                Some(d) => t.d.ref_ddict(&d.d).map(|_| ()).expect("dictionary"),
                None => t.d.disable_dictionary().map(|_| ()).expect("dictionary"),
            }
            t.dd = id;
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
