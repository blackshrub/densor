//! Records of the log: flags, key head, prefix, value length, expiry, key, value.
//!
//! Keys take less room than their text. A start that many keys share ("user:") is one byte, digits and hexadecimal
//! letters take half a byte each, and a UUID takes 16 bytes.
use crate::bytes::{hash, seed, var_len};
use std::sync::Mutex;
use std::sync::atomic::{AtomicPtr, AtomicU8, AtomicU32, Ordering::*};

pub const EXP: u8 = 1;
pub const PACKED: u8 = 2;
const KIND: u8 = 0b1_1100;
/// The value is a pointer to a large object.
pub const HEAP: u8 = 32;
/// Reads since the background pass came by, up to 3.
pub const SEEN: u8 = 0b1100_0000;
pub const SEEN_ONE: u8 = 0b0100_0000;
/// Kind of a string that a command changed in place. Clients expect to see it as "raw", however short it is.
pub const EDITED: u8 = 6 << 2;

#[derive(Clone, Copy, PartialEq, Eq, Debug, PartialOrd, Ord, Hash)]
#[repr(u8)]
pub enum Kind {
    Str = 0,
    List = 1,
    Set = 2,
    ZSet = 3,
    Hash = 4,
    Stream = 5,
}
impl Kind {
    pub const ALL: [Kind; 6] = [Kind::Str, Kind::List, Kind::Set, Kind::ZSet, Kind::Hash, Kind::Stream];
    pub fn name(self) -> &'static str {
        ["string", "list", "set", "zset", "hash", "stream"][self as usize]
    }
}
/// Expiries count milliseconds from here, in 5 bytes. With the top bit set they count seconds, for those after 2037.
pub const EPOCH_MS: u64 = 1_577_836_800_000;
const SECONDS: u64 = 1 << 39;

// Key head: prefix flag, encoding (2 bits), stored length (5 bits, 31 = a number follows).
const PREFIXED: u8 = 128;
const RAW: u8 = 0;
const EVEN: u8 = 1;
const ODD: u8 = 2;
const UUID: u8 = 3;

pub struct Prefix {
    pub text: Box<[u8]>,
}
static PREFIXES: [AtomicPtr<Prefix>; 256] = [const { AtomicPtr::new(std::ptr::null_mut()) }; 256];
static PLACES: [AtomicU8; 1024] = [const { AtomicU8::new(0) }; 1024];
static PREFIX_COUNT: AtomicU32 = AtomicU32::new(0);
static ADDING: Mutex<()> = Mutex::new(());

#[inline(always)]
pub fn prefix(id: u8) -> &'static [u8] {
    // SAFETY: an id is only written into a record after its entry was published; entries are never removed.
    unsafe { &(*PREFIXES[id as usize].load(Acquire)).text }
}
pub fn prefixes() -> usize {
    PREFIX_COUNT.load(Relaxed) as usize
}
fn prefix_id(p: &[u8]) -> u8 {
    let mut i = hash(seed(), p) as usize % PLACES.len();
    loop {
        let id = PLACES[i].load(Acquire);
        if id == 0 || prefix(id) == p {
            return id;
        }
        i = (i + 1) % PLACES.len();
    }
}
pub fn add_prefix(p: &[u8]) -> bool {
    let _g = ADDING.lock().unwrap();
    let n = PREFIX_COUNT.load(Relaxed) as usize + 1;
    if n > 255 || p.is_empty() || p.len() > PREFIX_MOST || prefix_id(p) != 0 {
        return false;
    }
    PREFIXES[n].store(Box::into_raw(Box::new(Prefix { text: p.into() })), Release);
    let mut i = hash(seed(), p) as usize % PLACES.len();
    while PLACES[i].load(Relaxed) != 0 {
        i = (i + 1) % PLACES.len();
    }
    PLACES[i].store(n as u8, Release);
    PREFIX_COUNT.store(n as u32, Release);
    true
}
const PREFIX_MOST: usize = 64;
/// Places where the variable part of a key may start: behind a separator, or where digits follow a letter.
pub fn cuts(k: &[u8]) -> ([u8; 6], usize) {
    let (mut c, mut n) = ([0; 6], 0);
    for i in 1..k.len().min(PREFIX_MOST + 1) {
        let (a, b) = (k[i - 1], k[i]);
        if !a.is_ascii_alphanumeric() || (b.is_ascii_digit() && a.is_ascii_alphabetic()) {
            c[n] = i as u8;
            n += 1;
            if n == c.len() {
                break;
            }
        }
    }
    (c, n)
}

#[inline(always)]
fn nibble(c: u8) -> u8 {
    match c {
        b'0'..=b'9' => c - b'0',
        b'a'..=b'f' => c - b'a' + 10,
        _ => 255,
    }
}
const HEX: &[u8; 16] = b"0123456789abcdef";
const DASHES: [usize; 4] = [8, 13, 18, 23];

/// How a key is stored.
#[derive(Clone, Copy)]
pub struct KeyCode {
    pub prefix: u8,
    enc: u8,
    /// Where the part behind the prefix starts.
    from: usize,
    stored: usize,
}
impl KeyCode {
    #[inline]
    pub fn new(k: &[u8]) -> KeyCode {
        let (mut prefix, mut from) = (0, 0);
        if PREFIX_COUNT.load(Relaxed) != 0 {
            let (c, n) = cuts(k);
            for &cut in c[..n].iter().rev() {
                prefix = prefix_id(&k[..cut as usize]);
                if prefix != 0 {
                    from = cut as usize;
                    break;
                }
            }
        }
        let s = &k[from..];
        let (enc, stored) = if s.len() == 36
            && DASHES.iter().all(|&i| s[i] == b'-')
            && s.iter().enumerate().all(|(i, &c)| nibble(c) < 16 || DASHES.contains(&i))
        {
            (UUID, 16)
        } else if s.len() > 1 && s.iter().all(|&c| nibble(c) < 16) {
            (if s.len() % 2 == 0 { EVEN } else { ODD }, s.len().div_ceil(2))
        } else {
            (RAW, s.len())
        };
        KeyCode { prefix, enc, from, stored }
    }
}

/// A record, taken apart.
#[derive(Clone, Copy)]
pub struct Rec {
    pub p: *const u8,
    pub flags: u8,
    head: u8,
    pub prefix: u8,
    stored: usize,
    /// Milliseconds since 1970, 0 for none.
    pub exp: u64,
    key: *const u8,
    val: *const u8,
    pub vlen: usize,
}

/// Bytes a record takes, before rounding up to an even number.
#[inline]
fn size(code: &KeyCode, exp: bool, vlen: usize) -> usize {
    let long = if code.stored >= 31 { var_len(code.stored as u64) } else { 0 };
    2 + (code.prefix != 0) as usize + long + var_len(vlen as u64) + exp as usize * 5 + code.stored + vlen
}
#[inline]
pub fn room(code: &KeyCode, exp: bool, vlen: usize) -> usize {
    (size(code, exp, vlen) + 1) & !1
}
fn exp_bytes(exp: u64) -> [u8; 8] {
    let v = exp.saturating_sub(EPOCH_MS).max(1);
    let v = if v < SECONDS { v } else { SECONDS | ((v + 500) / 1000).min(SECONDS - 1) };
    v.to_le_bytes()
}
/// Writes a record and returns its size.
/// # Safety
/// `p` has `room` bytes that nobody reads yet.
pub unsafe fn write(p: *mut u8, flags: u8, code: &KeyCode, key: &[u8], exp: u64, val: &[&[u8]]) -> usize {
    unsafe {
        let vlen: usize = val.iter().map(|v| v.len()).sum();
        let mut q = p;
        let mut put = |b: u8| {
            q.write(b);
            q = q.add(1);
        };
        put(flags | (exp != 0) as u8);
        put(if code.prefix != 0 { PREFIXED } else { 0 } | code.enc << 5 | code.stored.min(31) as u8);
        if code.prefix != 0 {
            put(code.prefix);
        }
        let mut var = |mut n: usize| {
            while n > 127 {
                put(n as u8 | 128);
                n >>= 7;
            }
            put(n as u8);
        };
        if code.stored >= 31 {
            var(code.stored);
        }
        var(vlen);
        if exp != 0 {
            std::ptr::copy_nonoverlapping(exp_bytes(exp).as_ptr(), q, 5);
            q = q.add(5);
        }
        let s = &key[code.from..];
        match code.enc {
            RAW => std::ptr::copy_nonoverlapping(s.as_ptr(), q, s.len()),
            UUID => {
                let mut i = 0;
                for j in 0..16 {
                    i += DASHES.contains(&i) as usize;
                    q.add(j).write(nibble(s[i]) << 4 | nibble(s[i + 1]));
                    i += 2;
                }
            }
            _ => {
                for (j, c) in s.chunks(2).enumerate() {
                    q.add(j).write(nibble(c[0]) << 4 | c.get(1).map_or(0, |&c| nibble(c)));
                }
            }
        }
        q = q.add(code.stored);
        for v in val {
            std::ptr::copy_nonoverlapping(v.as_ptr(), q, v.len());
            q = q.add(v.len());
        }
        (q as usize - p as usize + 1) & !1
    }
}

impl Rec {
    /// # Safety
    /// `p` points to a complete record that stays in place while the result is used.
    #[inline(always)]
    pub unsafe fn read(p: *const u8) -> Rec {
        unsafe {
            // The flags may be changed by a reader that counts itself.
            let flags = AtomicU8::from_ptr(p as *mut u8).load(Relaxed);
            let head = *p.add(1);
            let mut q = p.add(2);
            let mut prefix = 0;
            if head & PREFIXED != 0 {
                prefix = *q;
                q = q.add(1);
            }
            let var = |q: &mut *const u8| {
                let (mut v, mut s) = (0usize, 0);
                loop {
                    let c = **q;
                    *q = q.add(1);
                    v |= ((c & 127) as usize) << s;
                    if c < 128 || s > 28 {
                        return v;
                    }
                    s += 7;
                }
            };
            let mut stored = (head & 31) as usize;
            if stored == 31 {
                stored = var(&mut q);
            }
            let vlen = var(&mut q);
            let mut exp = 0;
            if flags & EXP != 0 {
                let low = (q as *const u32).read_unaligned() as u64;
                exp = low | (*q.add(4) as u64) << 32;
                exp = if exp < SECONDS { exp } else { (exp - SECONDS) * 1000 } + EPOCH_MS;
                q = q.add(5);
            }
            Rec { p, flags, head, prefix, stored, exp, key: q, val: q.add(stored), vlen }
        }
    }
    #[inline(always)]
    pub fn size(&self) -> usize {
        (self.val as usize + self.vlen - self.p as usize + 1) & !1
    }
    #[inline(always)]
    pub fn kind(&self) -> Kind {
        // `EDITED` falls on the string.
        Kind::ALL[((self.flags & KIND) >> 2) as usize % 6]
    }
    pub fn edited(&self) -> bool {
        self.flags & KIND == EDITED
    }
    #[inline(always)]
    pub fn has(&self, flag: u8) -> bool {
        self.flags & flag != 0
    }
    #[inline(always)]
    pub fn expired(&self, now: u64) -> bool {
        self.exp != 0 && self.exp <= now
    }
    /// The stored value. For strings another thread may be writing it unless the lock of the key is held.
    #[inline(always)]
    pub fn val(&self) -> &[u8] {
        // SAFETY: part of the record, see `read`.
        unsafe { std::slice::from_raw_parts(self.val, self.vlen) }
    }
    #[inline(always)]
    pub fn val_ptr(&self) -> *const u8 {
        self.val
    }
    pub fn heap(&self) -> u64 {
        u64::from_le_bytes(self.val().try_into().expect("pointer"))
    }
    #[inline(always)]
    fn stored_key(&self) -> &[u8] {
        // SAFETY: part of the record.
        unsafe { std::slice::from_raw_parts(self.key, self.stored) }
    }
    #[inline(always)]
    pub fn is(&self, key: &[u8]) -> bool {
        let mut k = key;
        if self.prefix != 0 {
            match k.strip_prefix(prefix(self.prefix)) {
                Some(rest) => k = rest,
                None => return false,
            }
        }
        let s = self.stored_key();
        match self.head >> 5 & 3 {
            RAW => s == k,
            UUID => {
                k.len() == 36 && DASHES.iter().all(|&i| k[i] == b'-') && {
                    let mut i = 0;
                    s.iter().all(|&b| {
                        i += DASHES.contains(&i) as usize;
                        i += 2;
                        k[i - 2] == HEX[(b >> 4) as usize] && k[i - 1] == HEX[(b & 15) as usize]
                    })
                }
            }
            e => {
                let odd = (e == ODD) as usize;
                k.len() + odd == s.len() * 2
                    && s.iter().zip(k.chunks(2)).all(|(&b, c)| {
                        c[0] == HEX[(b >> 4) as usize] && c.get(1).is_none_or(|&c| c == HEX[(b & 15) as usize])
                    })
            }
        }
    }
    /// Appends the text of the key.
    pub fn put_key(&self, o: &mut Vec<u8>) {
        if self.prefix != 0 {
            o.extend_from_slice(prefix(self.prefix));
        }
        let s = self.stored_key();
        let e = self.head >> 5 & 3;
        if e == RAW {
            return o.extend_from_slice(s);
        }
        let from = o.len();
        for &b in s {
            if e == UUID && DASHES.contains(&(o.len() - from)) {
                o.push(b'-');
            }
            o.extend_from_slice(&[HEX[(b >> 4) as usize], HEX[(b & 15) as usize]]);
        }
        if e == ODD {
            o.pop();
        }
    }
    /// Counts a read. Writes to the record at most three times between two background passes.
    #[inline(always)]
    pub fn seen(&self) {
        if self.flags & SEEN != SEEN {
            // SAFETY: flags are only changed atomically after the record was published.
            let f = unsafe { AtomicU8::from_ptr(self.p as *mut u8) };
            f.store((self.flags & !SEEN) | ((self.flags & SEEN) + SEEN_ONE), Relaxed);
        }
    }
    pub fn reads(&self) -> u8 {
        self.flags >> 6
    }
    /// Changes the count of reads.
    pub fn set_reads(&self, n: u8) {
        if self.reads() != n {
            // SAFETY: as above.
            unsafe { AtomicU8::from_ptr(self.p as *mut u8) }.store(self.flags & !SEEN | n << 6, Relaxed);
        }
    }
    /// Lowers it by one.
    pub fn less(&self) {
        self.set_reads(self.reads().saturating_sub(1));
    }
    /// Changes the expiry in place. Needs the lock of the key, and a record that has one.
    pub fn write_exp(&self, exp: u64) {
        // SAFETY: the 5 bytes in front of the key belong to the expiry.
        unsafe { racy_copy(exp_bytes(exp).as_ptr(), (self.key as *mut u8).sub(5), 5) }
    }
}
pub fn flags(kind: Kind, heap: bool, packed: bool) -> u8 {
    (kind as u8) << 2 | if heap { HEAP } else { 0 } | if packed { PACKED } else { 0 }
}

/// A copy that may run against a writer. The caller checks a version afterwards and throws torn results away. Plain
/// copies are not allowed to race in Rust, so the copy happens where the compiler does not look.
/// # Safety
/// Both ranges are valid for `n` bytes.
#[inline(always)]
pub unsafe fn racy_copy(from: *const u8, to: *mut u8, n: usize) {
    #[cfg(target_arch = "x86_64")]
    unsafe {
        if n >= 16 {
            let mut i = 0usize;
            // Whole steps of 16, then the last 16 bytes, which may overlap.
            std::arch::asm!(
                "2:",
                "movdqu {x}, [{f} + {i}]",
                "movdqu [{t} + {i}], {x}",
                "add {i}, 16",
                "cmp {i}, {e}",
                "jb 2b",
                "movdqu {x}, [{f} + {e}]",
                "movdqu [{t} + {e}], {x}",
                f = in(reg) from, t = in(reg) to, e = in(reg) n - 16, i = inout(reg) i, x = out(xmm_reg) _,
                options(nostack)
            );
            let _ = i;
        } else {
            for i in 0..n {
                to.add(i).write_volatile(from.add(i).read_volatile());
            }
        }
    }
    #[cfg(not(target_arch = "x86_64"))]
    unsafe {
        for i in 0..n {
            to.add(i).write_volatile(from.add(i).read_volatile());
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn keys_come_back() {
        let long = "x".repeat(300);
        let hex = "0f".repeat(400);
        let keys = [
            "",
            "a",
            "7",
            "12",
            "123",
            "user:1",
            "user:12345",
            "user:000000012345",
            "key:00000001234",
            "user12345",
            "USER:AB",
            "session:550e8400-e29b-41d4-a716-446655440000",
            "550e8400-e29b-41d4-a716-446655440000",
            "550e8400-e29b-41d4-a716-44665544000G",
            "cart:da39a3ee5e6b4b0d3255bfef95601890afd80709",
            "a:b:c:d:e:f:g:h",
            &long,
            &hex,
        ];
        let check = || {
            let mut b = vec![0u8; 4096];
            for k in keys {
                let k = k.as_bytes();
                for (exp, v) in [(0, &b"value"[..]), (EPOCH_MS + 77_777, &[7u8; 200][..])] {
                    let c = KeyCode::new(k);
                    let n = unsafe {
                        write(b.as_mut_ptr(), flags(Kind::Hash, false, true), &c, k, exp, &[&v[..2], &v[2..]])
                    };
                    assert_eq!(n, room(&c, exp != 0, v.len()));
                    let r = unsafe { Rec::read(b.as_ptr()) };
                    assert!(
                        r.size() == n
                            && r.kind() == Kind::Hash
                            && r.has(PACKED)
                            && !r.has(HEAP)
                            && r.exp == exp
                            && r.val() == v
                    );
                    for o in keys {
                        assert_eq!(r.is(o.as_bytes()), o.as_bytes() == k, "{o}");
                    }
                    let mut t = vec![];
                    r.put_key(&mut t);
                    assert_eq!(t, k);
                }
            }
        };
        check();
        assert!(add_prefix(b"user:") && add_prefix(b"session:") && add_prefix(b"a:b:c:") && !add_prefix(b"user:"));
        check();
        assert_eq!(room(&KeyCode::new(b"user:000000012345"), false, 64), 74);
    }
}
