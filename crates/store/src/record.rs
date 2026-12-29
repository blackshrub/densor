//! Records of the log: flags, key head, digits, prefix, value length, expiry, key, value.
//!
//! Keys take less room than their text. A start that many keys share ("user:") is one byte, a number takes the bytes of
//! its value and one for its digits when it begins with zeros, hexadecimal letters take half a byte each, and a UUID
//! takes 16 bytes. What stands in front of the expiry is the shape of a record. One that many records share is written
//! in one or two bytes, which name it.
use crate::bytes::{hash, seed, var_len};
use std::collections::HashMap;
use std::sync::Mutex;
use std::sync::atomic::{AtomicBool, AtomicPtr, AtomicU8, AtomicU16, AtomicU32, AtomicU64, Ordering::*};

pub const EXP: u8 = 1;
pub const PACKED: u8 = 2;
const KIND: u8 = 0b1_1100;
/// In place of a kind: the other three bits name the shape of the record, or say that a byte with its number follows.
const SHAPED: u8 = KIND;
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
/// Five bytes of milliseconds through September 2054. A fifth byte of 255 means four more
/// bytes follow it, so the two halves of the absolute timestamp sit on either side of the tag.
pub const EPOCH_MS: u64 = 1_577_836_800_000;
const LONG: u64 = 255 << 32;

#[inline(always)]
fn exp_size(exp: u64) -> usize {
    if exp == 0 {
        0
    } else if exp.wrapping_sub(EPOCH_MS) < LONG {
        5
    } else {
        9
    }
}

// Key head: prefix flag, encoding (2 bits), stored length (5 bits, 31 = a number follows).
const PREFIXED: u8 = 128;
const RAW: u8 = 0;
const EVEN: u8 = 1;
const ODD: u8 = 2;
/// A UUID when the length is 16. Shorter: a decimal number in so many bytes. Longer: so many more than 16, for a number
/// that begins with zeros, and its digits are counted behind the head.
const NUMBER: u8 = 3;
const UUID: u8 = 16;
/// As many digits fit into 8 bytes, whatever they are.
const DIGITS: usize = 19;

/// Shapes that many records share: flags, head, digits and prefix in one byte each, then the length of the value.
/// Number 1 to 7 take no byte of their own in a record. They are never removed.
static SHAPES: [AtomicU64; 8 + 256] = [const { AtomicU64::new(0) }; 8 + 256];
/// Where the number of a shape is found.
static SHAPED_AT: [AtomicU16; 1024] = [const { AtomicU16::new(0) }; 1024];
/// How many of the short and of the long numbers are given.
static SHAPE_COUNT: [AtomicU32; 2] = [const { AtomicU32::new(0) }; 2];
/// Whether the common starts of keys were looked for. Shapes are learned after them.
pub(crate) static STARTED: AtomicBool = AtomicBool::new(false);

/// The place of a shape, or where it belongs.
fn shape_at(w: u64) -> (usize, u16) {
    let mut i = (w.wrapping_mul(0x9E37_79B9_7F4A_7C15) >> 54) as usize;
    loop {
        let id = SHAPED_AT[i].load(Acquire);
        if id == 0 || SHAPES[id as usize].load(Relaxed) == w {
            return (i, id);
        }
        i = (i + 1) % SHAPED_AT.len();
    }
}
/// Gives a shape a number. False when it has one that is as good, or there is none left.
fn add_shape(w: u64, short: bool) -> bool {
    let _g = ADDING.lock().unwrap();
    let ((i, id), n) = (shape_at(w), &SHAPE_COUNT[!short as usize]);
    let new = n.load(Relaxed) as usize + if short { 1 } else { 8 };
    if id != 0 && (!short || id < 8) || new >= if short { 8 } else { SHAPES.len() } {
        return false;
    }
    SHAPES[new].store(w, Relaxed);
    SHAPED_AT[i].store(new as u16, Release);
    n.fetch_add(1, Release);
    true
}
/// Finds the shapes that many records of one thread share.
#[derive(Default)]
pub struct Shapes {
    /// Records until the next one that is looked at, and how many are passed over each time.
    left: u32,
    every: u32,
    n: u32,
    seen: HashMap<u64, u32>,
}
impl Shapes {
    const ROUND: u32 = 512;
    /// A record without a number for its shape was written. `blocks`: how large the store is.
    #[inline(always)]
    pub fn look(&mut self, h: &Head, blocks: u32) {
        match self.left {
            0 => self.count(h, blocks),
            _ => self.left -= 1,
        }
    }
    #[cold]
    fn count(&mut self, h: &Head, blocks: u32) {
        self.every = self.every.max(8);
        self.left = self.every;
        if !STARTED.load(Relaxed) || h.long {
            return;
        }
        *self.seen.entry(h.word).or_default() += 1;
        self.n += 1;
        if self.n < Self::ROUND {
            return;
        }
        let mut new = false;
        for (w, n) in self.seen.drain() {
            // The larger the store, the more of the shortest numbers are given: what comes later may need them more.
            let given = SHAPE_COUNT[0].load(Relaxed);
            if n >= Self::ROUND / 8 && given.pow(3) <= blocks && add_shape(w, true) {
                new = true;
            } else if n >= Self::ROUND / 128 {
                new |= add_shape(w, false);
            }
        }
        (self.n, self.every) = (0, if new { 8 } else { (self.every * 2).min(4096) });
    }
}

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

/// The value of eight digits, the first one in the lowest byte.
#[inline(always)]
fn eight(x: u64) -> u64 {
    let x = (x & 0x0F0F_0F0F_0F0F_0F0F).wrapping_mul(2561) >> 8;
    let x = (x & 0x00FF_00FF_00FF_00FF).wrapping_mul(6_553_601) >> 16;
    (x & 0x0000_FFFF_0000_FFFF).wrapping_mul(42_949_672_960_001) >> 32
}
/// The value of a text of 1 to `DIGITS` digits.
#[inline]
fn number(k: &[u8]) -> Option<u64> {
    const HIGH: u64 = 0xF0F0_F0F0_F0F0_F0F0;
    const ZERO: u64 = 0x3030_3030_3030_3030;
    let digits = |x: u64| x & HIGH == ZERO && (x + 0x0606_0606_0606_0606) & HIGH == ZERO;
    let get = |k: &[u8]| u64::from_le_bytes(k.try_into().unwrap());
    let n = k.len();
    if n == 0 || n > DIGITS {
        return None;
    }
    if n < 8 {
        let mut b = [b'0'; 8];
        b[8 - n..].copy_from_slice(k);
        let x = u64::from_le_bytes(b);
        return digits(x).then(|| eight(x));
    }
    let (mut v, mut at) = (0, 0);
    while n - at >= 8 {
        let x = get(&k[at..at + 8]);
        if !digits(x) {
            return None;
        }
        (v, at) = (v * 100_000_000 + eight(x), at + 8);
    }
    if at < n {
        // The last eight, without those that are counted already.
        let (x, over) = (get(&k[n - 8..]), 8 * (8 - (n - at)));
        if !digits(x) {
            return None;
        }
        v = v * 10u64.pow((n - at) as u32) + eight(x >> over << over);
    }
    Some(v)
}
#[inline(always)]
fn bytes_of(v: u64) -> usize {
    (8 - (v | 1).leading_zeros() as usize / 8).max(1)
}
/// # Safety
/// `p` has `n` bytes, 1 to 8.
#[inline(always)]
unsafe fn low_bytes(p: *const u8, n: usize) -> u64 {
    unsafe {
        if n >= 4 {
            let high = (p.add(n - 4) as *const u32).read_unaligned() as u64;
            return (p as *const u32).read_unaligned() as u64 | high << (8 * (n - 4));
        }
        let (a, b, c) = (*p as u64, *p.add(n / 2) as u64, *p.add(n - 1) as u64);
        a | b << (8 * (n / 2)) | c << (8 * (n - 1))
    }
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
    /// Digits of a number that begins with zeros.
    digits: u8,
    /// Where the part behind the prefix starts.
    from: usize,
    stored: usize,
    number: u64,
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
        if let Some(number) = number(s) {
            let (stored, zeros) = (bytes_of(number), s[0] == b'0' && s.len() > 1);
            if stored + (zeros as usize) < s.len().div_ceil(2) {
                return KeyCode { prefix, enc: NUMBER, digits: zeros as u8 * s.len() as u8, from, stored, number };
            }
        }
        let (enc, stored) = if s.len() == 36
            && DASHES.iter().all(|&i| s[i] == b'-')
            && s.iter().enumerate().all(|(i, &c)| nibble(c) < 16 || DASHES.contains(&i))
        {
            (NUMBER, UUID as usize)
        } else if s.len() > 1 && s.iter().all(|&c| nibble(c) < 16) {
            (if s.len() % 2 == 0 { EVEN } else { ODD }, s.len().div_ceil(2))
        } else {
            (RAW, s.len())
        };
        KeyCode { prefix, enc, digits: 0, from, stored, number: 0 }
    }
}
/// What stands in front of the expiry of a record that is to be written, and how many bytes the record takes.
#[derive(Clone, Copy)]
pub struct Head {
    word: u64,
    /// The number of its shape, 0 for none.
    shape: u16,
    /// Its key or value is so long that its shape gets no number.
    long: bool,
    size: usize,
}
impl Head {
    #[inline]
    pub fn new(flags: u8, code: &KeyCode, exp: u64, vlen: usize) -> Head {
        let more = if code.digits != 0 { UUID } else { 0 };
        let head = if code.prefix != 0 { PREFIXED } else { 0 } | code.enc << 5 | code.stored.min(31) as u8 | more;
        let flags = flags & !(SEEN | EXP) | (exp != 0) as u8;
        let word = u32::from_le_bytes([flags, head, code.digits, code.prefix]) as u64 | (vlen as u64) << 32;
        let long = code.stored >= 31 || vlen > u32::MAX as usize;
        let known = SHAPE_COUNT[0].load(Relaxed) + SHAPE_COUNT[1].load(Relaxed) != 0;
        let shape = if known && !long { shape_at(word).1 } else { 0 };
        let first = match shape {
            0 => {
                let stored = if code.stored >= 31 { var_len(code.stored as u64) } else { 0 };
                2 + (code.digits != 0) as usize + (code.prefix != 0) as usize + stored + var_len(vlen as u64)
            }
            1..8 => 1,
            _ => 2,
        };
        Head { word, shape, long, size: first + exp_size(exp) + code.stored + vlen }
    }
    /// Bytes that the record takes.
    #[inline(always)]
    pub fn room(&self) -> usize {
        (self.size + 1) & !1
    }
    pub fn is_shaped(&self) -> bool {
        self.shape != 0
    }
}

/// A record, taken apart.
#[derive(Clone, Copy)]
pub struct Rec {
    pub p: *const u8,
    pub flags: u8,
    /// The first byte as it is there.
    first: u8,
    head: u8,
    digits: u8,
    pub prefix: u8,
    stored: usize,
    /// Milliseconds since 1970, 0 for none.
    pub exp: u64,
    key: *const u8,
    val: *const u8,
    pub vlen: usize,
}

#[inline]
fn exp_bytes(exp: u64) -> [u8; 9] {
    let mut bytes = [0; 9];
    let offset = exp.wrapping_sub(EPOCH_MS);
    if offset < LONG {
        bytes[..5].copy_from_slice(&offset.to_le_bytes()[..5]);
    } else {
        bytes[..4].copy_from_slice(&exp.to_le_bytes()[..4]);
        bytes[4] = 255;
        bytes[5..].copy_from_slice(&exp.to_le_bytes()[4..]);
    }
    bytes
}
/// Writes a record and returns its size.
/// # Safety
/// `p` has as many bytes as `h` says, which nobody reads yet, and `h` was made for these flags, this key and value.
pub unsafe fn write(p: *mut u8, h: &Head, flags: u8, code: &KeyCode, key: &[u8], exp: u64, val: &[&[u8]]) -> usize {
    unsafe {
        let vlen = val.iter().map(|v| v.len()).sum::<usize>();
        let mut q = p;
        let mut put = |b: u8| {
            q.write(b);
            q = q.add(1);
        };
        let [f, head, digits, prefix] = (h.word as u32).to_le_bytes();
        if h.shape != 0 {
            // Three bits that do not lie next to each other.
            let n = h.shape.min(8) as u8 - 1;
            put(flags & SEEN | SHAPED | n & 3 | (n & 4) << 3);
            if h.shape >= 8 {
                put((h.shape - 8) as u8);
            }
        } else {
            put(flags & SEEN | f);
            put(head);
            if digits != 0 {
                put(digits);
            }
            if prefix != 0 {
                put(prefix);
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
        }
        if exp != 0 {
            let n = exp_size(exp);
            std::ptr::copy_nonoverlapping(exp_bytes(exp).as_ptr(), q, n);
            q = q.add(n);
        }
        let s = &key[code.from..];
        match code.enc {
            RAW => std::ptr::copy_nonoverlapping(s.as_ptr(), q, s.len()),
            NUMBER if code.stored < UUID as usize => {
                std::ptr::copy_nonoverlapping(code.number.to_le_bytes().as_ptr(), q, code.stored)
            }
            NUMBER => {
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
            let first = AtomicU8::from_ptr(p as *mut u8).load(Relaxed);
            let mut q = p.add(1);
            let (flags, head, digits, prefix, stored, vlen);
            if first & KIND == SHAPED {
                let mut n = (first & 3 | (first & HEAP) >> 3) as usize + 1;
                if n == 8 {
                    n += *q as usize;
                    q = q.add(1);
                }
                // The number was given before the record was written, and whoever knows the record sees all of that.
                let w = SHAPES.get_unchecked(n).load(Relaxed);
                let f;
                [f, head, digits, prefix] = (w as u32).to_le_bytes();
                flags = f | first & SEEN;
                stored = Self::stored(head);
                vlen = (w >> 32) as usize;
            } else {
                flags = first;
                head = *q;
                q = q.add(1);
                let mut next = |there: bool| {
                    let x = if there { *q } else { 0 };
                    q = q.add(there as usize);
                    x
                };
                digits = next(head >> 5 & 3 == NUMBER && head & 31 > UUID);
                prefix = next(head & PREFIXED != 0);
                let mut var = || {
                    let (mut v, mut s) = (0usize, 0);
                    loop {
                        let c = *q;
                        q = q.add(1);
                        v |= ((c & 127) as usize) << s;
                        if c < 128 || s > 28 {
                            return v;
                        }
                        s += 7;
                    }
                };
                stored = if head & 31 == 31 { var() } else { Self::stored(head) };
                vlen = var();
            }
            let mut exp = 0;
            if flags & EXP != 0 {
                let low = (q as *const u32).read_unaligned() as u64;
                let high = *q.add(4);
                q = q.add(5);
                if high != 255 {
                    exp = (low | (high as u64) << 32) + EPOCH_MS;
                } else {
                    exp = low | ((q as *const u32).read_unaligned() as u64) << 32;
                    q = q.add(4);
                }
            }
            Rec { p, flags, first, head, digits, prefix, stored, exp, key: q, val: q.add(stored), vlen }
        }
    }
    /// Bytes of the key, unless there are 31 or more.
    #[inline(always)]
    fn stored(head: u8) -> usize {
        let n = head & 31;
        (if head >> 5 & 3 == NUMBER && n > UUID { n - UUID } else { n }) as usize
    }
    #[inline(always)]
    fn number(&self) -> u64 {
        // SAFETY: the key of a number has 1 to 8 bytes.
        unsafe { low_bytes(self.key, self.stored) }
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
            NUMBER if self.stored < UUID as usize => {
                let alike = if self.digits != 0 { k.len() == self.digits as usize } else { k.first() != Some(&b'0') };
                alike && number(k) == Some(self.number())
            }
            NUMBER => {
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
        if e == NUMBER && self.stored < UUID as usize {
            let (mut v, mut b, mut at) = (self.number(), [b'0'; 20], 20);
            while v != 0 {
                at -= 1;
                b[at] = b'0' + (v % 10) as u8;
                v /= 10;
            }
            return o.extend_from_slice(&b[at.min(20 - (self.digits as usize).clamp(1, 20))..]);
        }
        for &b in s {
            if e == NUMBER && DASHES.contains(&(o.len() - from)) {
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
            f.store((self.first & !SEEN) | ((self.flags & SEEN) + SEEN_ONE), Relaxed);
        }
    }
    pub fn reads(&self) -> u8 {
        self.flags >> 6
    }
    /// Changes the count of reads.
    pub fn set_reads(&self, n: u8) {
        if self.reads() != n {
            // SAFETY: as above.
            unsafe { AtomicU8::from_ptr(self.p as *mut u8) }.store(self.first & !SEEN | n << 6, Relaxed);
        }
    }
    /// Lowers it by one.
    pub fn less(&self) {
        self.set_reads(self.reads().saturating_sub(1));
    }
    /// Readers find the key by skipping the expiry, even during a concurrent update.
    #[inline(always)]
    pub fn fits_exp(&self, exp: u64) -> bool {
        exp_size(self.exp) == exp_size(exp)
    }
    /// Changes an expiry of the same width in place. Needs the lock of the key.
    #[inline]
    pub fn write_exp(&self, exp: u64) {
        debug_assert!(self.fits_exp(exp));
        let n = exp_size(self.exp);
        // SAFETY: the n bytes in front of the key belong to the expiry.
        unsafe { racy_copy(exp_bytes(exp).as_ptr(), (self.key as *mut u8).sub(n), n) }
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
    fn expiry_width_changes_only_for_distant_dates() {
        let key = b"expiry";
        let code = KeyCode::new(key);
        let first = EPOCH_MS + LONG;
        let short = Head::new(0, &code, first - 1, 1);
        for (end, width, next) in
            [(EPOCH_MS, 5, first - 1), (first - 1, 5, EPOCH_MS + 1), (first, 9, u64::MAX), (u64::MAX, 9, first)]
        {
            let h = Head::new(0, &code, end, 1);
            assert_eq!(exp_size(end), width);
            assert_eq!(h.room(), short.room() + width - 5);
            let mut bytes = vec![0; h.room()];
            // SAFETY: the buffer has room for exactly this record.
            unsafe {
                assert_eq!(write(bytes.as_mut_ptr(), &h, 0, &code, key, end, &[b"v"]), h.room());
                let r = Rec::read(bytes.as_ptr());
                assert_eq!(r.exp, end);
                assert!(r.fits_exp(next) && !r.fits_exp(0));
                assert_ne!(r.fits_exp(first), r.fits_exp(first - 1));
                r.write_exp(next);
                let r = Rec::read(bytes.as_ptr());
                assert!(r.exp == next && r.is(key) && r.val() == b"v");
            }
        }
    }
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
            "0",
            "00",
            "0000000",
            "00000000",
            "255",
            "256",
            "0255",
            "00000255",
            "00000256",
            "12345678",
            "123456789",
            "1234567890123456",
            "0000000000000000007",
            "9999999999999999999",
            "00000000000000000007",
            "18446744073709551615",
            "user:000000000001",
            "user:0000000000001",
            "user:16777216",
            "user:99999999x",
            "user:0000:00000001",
        ];
        let check = |learn: bool| {
            let mut b = vec![0u8; 4096];
            for k in keys {
                let k = k.as_bytes();
                for (exp, v) in [(0, &b"value"[..]), (EPOCH_MS + 77_777, &[7u8; 200][..])] {
                    let (c, f) = (KeyCode::new(k), flags(Kind::Hash, false, true) | SEEN_ONE);
                    let h = Head::new(f, &c, exp, v.len());
                    let n = unsafe { write(b.as_mut_ptr(), &h, f, &c, k, exp, &[&v[..2], &v[2..]]) };
                    assert_eq!(n, h.room());
                    let r = unsafe { Rec::read(b.as_ptr()) };
                    assert_eq!(r.reads(), 1);
                    r.seen();
                    let r = unsafe { Rec::read(b.as_ptr()) };
                    assert_eq!(r.reads(), 2);
                    if learn && !h.long {
                        add_shape(h.word, k.len() % 3 == 0);
                    }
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
        let room = |k: &[u8]| Head::new(0, &KeyCode::new(k), 0, 64).room();
        check(false);
        assert!(add_prefix(b"user:") && add_prefix(b"session:") && add_prefix(b"a:b:c:") && !add_prefix(b"user:"));
        check(true);
        // Some have a number of one byte now, some of two.
        assert_eq!(SHAPE_COUNT[0].load(Relaxed), 7);
        assert!(SHAPE_COUNT[1].load(Relaxed) > 10);
        check(false);
        assert_eq!(room(b"user:000000012345"), 72);
        let mut s = Shapes::default();
        STARTED.store(true, Relaxed);
        for i in 0..20_000 {
            let k = format!("user:{:012}", 70_000 + i % 1000);
            s.look(&Head::new(0, &KeyCode::new(k.as_bytes()), 0, 64), 1000);
        }
        assert_eq!(room(b"user:000000071234"), 2 + 3 + 64 + 1);
    }
    #[test]
    fn numbers_are_read() {
        let mut x = 1u64;
        for n in 1..=DIGITS {
            for _ in 0..2000 {
                x = x.wrapping_mul(6_364_136_223_846_793_005).wrapping_add(1_442_695_040_888_963_407);
                let v = (x >> 1) % 10u64.pow(n as u32);
                let t = format!("{v:0n$}");
                assert_eq!(number(t.as_bytes()), Some(v), "{t}");
                let at = (x >> 40) as usize % n;
                for c in [b'/', b':', b'a', b' ', 0, 255] {
                    let mut t = t.clone().into_bytes();
                    t[at] = c;
                    assert_eq!(number(&t), None);
                }
                let b = v.to_le_bytes();
                assert_eq!(unsafe { low_bytes(b.as_ptr(), bytes_of(v)) }, v);
            }
        }
        assert_eq!(number(b""), None);
        assert_eq!(number(&[b'1'; DIGITS + 1]), None);
    }
}
