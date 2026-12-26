//! Small helpers on bytes: hashing, variable-length numbers, number text and the packed form of scores.

#[inline(always)]
fn mul(a: u64, b: u64) -> u64 {
    let r = (a as u128) * (b as u128);
    (r as u64) ^ ((r >> 64) as u64)
}
#[inline(always)]
fn r8(b: &[u8], i: usize) -> u64 {
    u64::from_le_bytes(b[i..i + 8].try_into().unwrap())
}
#[inline(always)]
fn r4(b: &[u8], i: usize) -> u64 {
    u32::from_le_bytes(b[i..i + 4].try_into().unwrap()) as u64
}

/// Keyed 64-bit hash. The seed is random for each start, so that a client cannot choose keys that collide.
#[inline]
pub fn hash(seed: u64, k: &[u8]) -> u64 {
    let n = k.len();
    let mut s = seed ^ (n as u64).wrapping_mul(0x9E37_79B9_7F4A_7C15);
    if n >= 8 {
        let mut i = 0;
        while i + 16 < n {
            s = mul(r8(k, i) ^ s, r8(k, i + 8) ^ 0xA076_1D64_78BD_642F ^ seed.rotate_left(32));
            i += 16;
        }
        if i + 8 < n {
            s = mul(r8(k, i) ^ s, 0xE703_7ED1_A0B4_28DB ^ seed);
        }
        s = mul(r8(k, n - 8) ^ s, 0x8EBC_6AF0_9C88_C6E3 ^ seed);
    } else if n >= 4 {
        s = mul((r4(k, 0) << 32 | r4(k, n - 4)) ^ s, 0x8EBC_6AF0_9C88_C6E3 ^ seed);
    } else {
        let v = k.iter().fold(0u64, |v, &c| v << 8 | c as u64);
        s = mul(v ^ s, 0x8EBC_6AF0_9C88_C6E3 ^ seed);
    }
    mul(s, 0x5899_65CC_7537_4CC3)
}

#[inline]
pub fn put_var(o: &mut Vec<u8>, mut n: u64) {
    while n > 127 {
        o.push(n as u8 | 128);
        n >>= 7;
    }
    o.push(n as u8);
}
#[inline]
pub fn var_len(n: u64) -> usize {
    (70 - (n | 1).leading_zeros() as usize) / 7
}
/// Reads a number written by `put_var` and moves `at` behind it.
#[inline(always)]
pub fn get_var(b: &[u8], at: &mut usize) -> u64 {
    let c = b[*at];
    *at += 1;
    if c < 128 {
        return c as u64;
    }
    let (mut v, mut s) = ((c & 127) as u64, 7);
    loop {
        let c = b[*at];
        *at += 1;
        v |= ((c & 127) as u64) << (s & 63);
        s += 7;
        if c < 128 || s > 63 {
            return v;
        }
    }
}

/// The integer a string stands for, only if printing it gives the same string back.
#[inline]
pub fn parse_i64(b: &[u8]) -> Option<i64> {
    let (neg, d) = match b {
        [b'-', d @ ..] => (true, d),
        d => (false, d),
    };
    if d.is_empty() || d.len() > 19 || (d[0] == b'0' && (d.len() > 1 || neg)) {
        return None;
    }
    let mut n = 0u64;
    for &c in d {
        let c = c.wrapping_sub(b'0');
        if c > 9 {
            return None;
        }
        n = n * 10 + c as u64;
    }
    match neg {
        false => i64::try_from(n).ok(),
        true if n <= 1 << 63 => Some((n as i64).wrapping_neg()),
        true => None,
    }
}

pub struct IntText([u8; 20], u8);
impl IntText {
    #[inline]
    pub fn new(v: i64) -> IntText {
        let (mut t, mut i, mut n) = ([0u8; 20], 20, v.unsigned_abs());
        loop {
            i -= 1;
            t[i] = b'0' + (n % 10) as u8;
            n /= 10;
            if n == 0 {
                break;
            }
        }
        if v < 0 {
            i -= 1;
            t[i] = b'-';
        }
        IntText(t, i as u8)
    }
}
impl std::ops::Deref for IntText {
    type Target = [u8];
    #[inline]
    fn deref(&self) -> &[u8] {
        &self.0[self.1 as usize..]
    }
}

/// Scores are mostly whole numbers: 0 to 239 take one byte, others as many bytes as they need, the rest is stored as is.
pub fn put_score(o: &mut Vec<u8>, s: f64) {
    if s == s.trunc() && s.abs() < 9e15 && !(s == 0.0 && s.is_sign_negative()) {
        let (base, n) = if s >= 0.0 { (239, s as u64) } else { (247, -s as u64) };
        if s >= 0.0 && n < 240 {
            return o.push(n as u8);
        }
        let len = (71 - n.leading_zeros() as usize) / 8;
        o.push(base + len as u8);
        return o.extend_from_slice(&n.to_le_bytes()[..len]);
    }
    o.push(255);
    o.extend_from_slice(&s.to_le_bytes());
}
#[inline]
pub fn get_score(b: &[u8], at: &mut usize) -> f64 {
    let t = b[*at];
    *at += 1;
    match t {
        0..=239 => t as f64,
        255 => {
            let v = f64::from_le_bytes(b[*at..*at + 8].try_into().unwrap());
            *at += 8;
            v
        }
        _ => {
            let len = if t < 248 { t - 239 } else { t - 247 } as usize;
            let mut x = [0u8; 8];
            x[..len].copy_from_slice(&b[*at..*at + len]);
            *at += len;
            let v = u64::from_le_bytes(x) as f64;
            if t < 248 { v } else { -v }
        }
    }
}

/// A string inside a collection. Whole numbers are kept as numbers: "1700000000" takes 5 bytes instead of 11.
/// Every string has exactly one form, so two items are equal when their bytes are.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Item<'a> {
    Int(u64),
    Str(&'a [u8]),
}
const INT_LIMIT: i64 = 1 << 62;

impl<'a> Item<'a> {
    #[inline]
    pub fn new(b: &'a [u8]) -> Item<'a> {
        match b.first() {
            Some(c) if c.is_ascii_digit() => match parse_i64(b) {
                Some(n) if n < INT_LIMIT => Item::Int(n as u64),
                _ => Item::Str(b),
            },
            _ => Item::Str(b),
        }
    }
    /// Reads the item at `at` and moves `at` behind it.
    #[inline(always)]
    pub fn read(b: &'a [u8], at: &mut usize) -> Item<'a> {
        let v = get_var(b, at);
        if v & 1 == 1 {
            return Item::Int(v >> 1);
        }
        let n = (v >> 1) as usize;
        let s = &b[*at..*at + n];
        *at += n;
        Item::Str(s)
    }
    #[inline]
    pub fn put(&self, o: &mut Vec<u8>) {
        match self {
            Item::Int(n) => put_var(o, n << 1 | 1),
            Item::Str(s) => {
                put_var(o, (s.len() as u64) << 1);
                o.extend_from_slice(s);
            }
        }
    }
    /// Bytes `put` writes.
    #[inline]
    pub fn size(&self) -> usize {
        match self {
            Item::Int(n) => var_len(n << 1 | 1),
            Item::Str(s) => var_len((s.len() as u64) << 1) + s.len(),
        }
    }
    /// The text of the item.
    #[inline]
    pub fn with<R>(&self, f: impl FnOnce(&[u8]) -> R) -> R {
        match self {
            Item::Int(n) => f(&IntText::new(*n as i64)),
            Item::Str(s) => f(s),
        }
    }
    pub fn to_vec(&self) -> Vec<u8> {
        self.with(|b| b.to_vec())
    }
    pub fn text_len(&self) -> usize {
        self.with(|b| b.len())
    }
    #[inline]
    pub fn hash(&self) -> u32 {
        let h = match self {
            Item::Int(n) => mul(n ^ seed(), 0x9E37_79B9_7F4A_7C15 ^ seed().rotate_left(32)),
            Item::Str(s) => hash(seed(), s),
        };
        (h ^ (h >> 32)) as u32
    }
    /// Order of the texts, as bytes.
    pub fn cmp(&self, o: &Item) -> std::cmp::Ordering {
        match (self, o) {
            (Item::Str(a), Item::Str(b)) => a.cmp(b),
            _ => self.with(|a| o.with(|b| a.cmp(b))),
        }
    }
}
#[inline(always)]
pub fn skip_item(b: &[u8], at: &mut usize) {
    let v = get_var(b, at);
    if v & 1 == 0 {
        *at += (v >> 1) as usize;
    }
}

static SEED: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
/// Secret of this process for every hash table that a client can fill.
#[inline(always)]
pub fn seed() -> u64 {
    let s = SEED.load(std::sync::atomic::Ordering::Relaxed);
    if s != 0 { s } else { new_seed() }
}
#[cold]
fn new_seed() -> u64 {
    let mut b = [0u8; 8];
    // SAFETY: the buffer has the length that is passed.
    unsafe { libc::getrandom(b.as_mut_ptr() as *mut _, 8, 0) };
    let _ = SEED.compare_exchange(
        0,
        u64::from_le_bytes(b) | 1,
        std::sync::atomic::Ordering::Relaxed,
        std::sync::atomic::Ordering::Relaxed,
    );
    SEED.load(std::sync::atomic::Ordering::Relaxed)
}

pub struct Rng(pub u64);
impl Rng {
    pub fn new(seed: u64) -> Rng {
        Rng(seed | 1)
    }
    /// Another one that goes its own way.
    pub fn split(&mut self) -> Rng {
        Rng::new(self.next())
    }
    #[inline]
    pub fn next(&mut self) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0.wrapping_mul(0x2545_F491_4F6C_DD1D)
    }
    #[inline]
    pub fn below(&mut self, n: u64) -> u64 {
        ((self.next() as u128 * n as u128) >> 64) as u64
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn numbers_survive() {
        let mut o = vec![];
        let ns = [0, 1, 127, 128, 300, 1 << 20, u32::MAX as u64, u64::MAX];
        ns.iter().for_each(|&n| {
            let l = o.len();
            put_var(&mut o, n);
            assert_eq!(o.len() - l, var_len(n));
        });
        let mut at = 0;
        ns.iter().for_each(|&n| assert_eq!(get_var(&o, &mut at), n));
        let ss =
            [0.0, -0.0, 1.0, 239.0, 240.0, -1.0, -255.0, 1e15, -3e14, 1e300, 0.1, f64::INFINITY, f64::NEG_INFINITY];
        let mut o = vec![];
        ss.iter().for_each(|&s| put_score(&mut o, s));
        let mut at = 0;
        ss.iter().for_each(|&s| assert_eq!(get_score(&o, &mut at).to_bits(), s.to_bits()));
        for v in [0, 7, -7, i64::MAX, i64::MIN, 1234567890123] {
            assert_eq!(parse_i64(&IntText::new(v)), Some(v));
        }
        for t in [
            "",
            "0",
            "7",
            "63",
            "64",
            "123456789012",
            "007",
            "-5",
            "hello",
            "4611686018427387904",
            "99999999999999999999",
        ] {
            let mut o = vec![];
            Item::new(t.as_bytes()).put(&mut o);
            assert_eq!(o.len(), Item::new(t.as_bytes()).size());
            let mut at = 0;
            assert_eq!(Item::read(&o, &mut at).to_vec(), t.as_bytes());
            assert_eq!(at, o.len());
        }
        for t in ["", "-", "01", "-0", "+1", " 1", "9223372036854775808", "-9223372036854775809", "1a"] {
            assert_eq!(parse_i64(t.as_bytes()), None, "{t}");
        }
    }
}
