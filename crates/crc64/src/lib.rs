//! CRC-64/Jones as Redis uses it (reflected, start 0): 64 bytes per step where the processor multiplies without carry,
//! sixteen with tables elsewhere. A crate of its own, because the one for the files forbids unsafe code and this needs it.
const POLY: u64 = 0x95ac_9329_ac4b_c9b5;

static T: [[u64; 256]; 16] = {
    let mut t = [[0u64; 256]; 16];
    let mut i = 0;
    while i < 256 {
        let (mut c, mut b) = (i as u64, 0);
        while b < 8 {
            c = if c & 1 == 1 { (c >> 1) ^ POLY } else { c >> 1 };
            b += 1;
        }
        t[0][i] = c;
        i += 1;
    }
    let mut k = 1;
    while k < 16 {
        let mut i = 0;
        while i < 256 {
            t[k][i] = (t[k - 1][i] >> 8) ^ t[0][(t[k - 1][i] & 255) as usize];
            i += 1;
        }
        k += 1;
    }
    t
};

/// Continues `crc` over `data`; start with 0.
pub fn crc64(crc: u64, data: &[u8]) -> u64 {
    #[cfg(target_arch = "x86_64")]
    if data.len() >= 128 && is_x86_feature_detected!("pclmulqdq") {
        // SAFETY: this processor has the instruction.
        return unsafe { fold(crc, data) };
    }
    tables(crc, data)
}

/// The product of two remainders. As in the tables, bit 63 stands for 1 and bit 0 for x to the 63.
const fn times(a: u64, mut b: u64) -> u64 {
    let (mut r, mut i) = (0, 0);
    while i < 64 {
        if a << i >> 63 == 1 {
            r ^= b;
        }
        b = if b & 1 == 1 { (b >> 1) ^ POLY } else { b >> 1 };
        i += 1;
    }
    r
}
/// The checksum of two pieces of data that follow each other, from the checksum of each and the length of the second.
/// So several threads can work on one.
pub fn joined(first: u64, second: u64, mut len: u64) -> u64 {
    /// What 1, 2, 4 and so on bytes behind the first piece multiply its checksum with.
    static FAR: [u64; 61] = {
        let (mut l, mut i) = ([1 << 55; 61], 1);
        while i < 61 {
            l[i] = times(l[i - 1], l[i - 1]);
            i += 1;
        }
        l
    };
    let mut c = first;
    while len > 0 {
        c = times(c, FAR[len.trailing_zeros() as usize]);
        len &= len - 1;
    }
    c ^ second
}

/// x to the power `n` modulo the polynomial. As in the tables, bit 63 stands for 1 and bit 0 for x to the 63.
#[cfg(target_arch = "x86_64")]
const fn power(mut n: u32) -> u64 {
    let mut c = 1 << 63;
    while n > 0 {
        c = if c & 1 == 1 { (c >> 1) ^ POLY } else { c >> 1 };
        n -= 1;
    }
    c
}
/// The two factors that move the halves of a register over `bits` bits. The product of two reflected numbers stands
/// one bit too low, which counts as one more multiplication by x, so each power is one less than the distance.
#[cfg(target_arch = "x86_64")]
const fn factors(bits: u32) -> [u64; 2] {
    [power(bits + 63), power(bits - 1)]
}

/// Folds the data, at least 64 bytes, into 16 bytes with the same remainder. The tables do those and the tail.
#[cfg(target_arch = "x86_64")]
#[target_feature(enable = "pclmulqdq")]
fn fold(crc: u64, data: &[u8]) -> u64 {
    use std::arch::x86_64::*;
    const FAR: [u64; 2] = factors(512);
    const NEAR: [u64; 2] = factors(128);
    // SAFETY: an array of this size has the 16 bytes that are read.
    let load = |b: &[u8; 16]| unsafe { _mm_loadu_si128(b.as_ptr().cast()) };
    let pair = |f: [u64; 2]| _mm_set_epi64x(f[1] as i64, f[0] as i64);
    // Moves a register on and adds the data that stand there.
    let step = |r, f, data| {
        let (low, high) = (_mm_clmulepi64_si128::<0x00>(r, f), _mm_clmulepi64_si128::<0x11>(r, f));
        _mm_xor_si128(_mm_xor_si128(low, high), data)
    };

    let (blocks, tail) = data.as_chunks::<64>();
    let mut four = [_mm_set_epi64x(0, crc as i64), _mm_setzero_si128(), _mm_setzero_si128(), _mm_setzero_si128()];
    for (r, b) in four.iter_mut().zip(blocks[0].as_chunks::<16>().0) {
        *r = _mm_xor_si128(*r, load(b));
    }
    let far = pair(FAR);
    for b in &blocks[1..] {
        for (r, b) in four.iter_mut().zip(b.as_chunks::<16>().0) {
            *r = step(*r, far, load(b));
        }
    }
    let near = pair(NEAR);
    let one = four[1..].iter().fold(four[0], |r, &next| step(r, near, next));
    let mut last = [0u8; 16];
    // SAFETY: the array has room for the 16 bytes.
    unsafe { _mm_storeu_si128(last.as_mut_ptr().cast(), one) };
    tables(tables(0, &last), tail)
}

fn tables(mut crc: u64, data: &[u8]) -> u64 {
    let (blocks, rest) = data.as_chunks::<16>();
    for b in blocks {
        let v = u128::from_le_bytes(*b) ^ u128::from(crc);
        let (a, z) = (v as u64, (v >> 64) as u64);
        let at = |t: usize, w: u64, s: u32| T[t][(w >> s & 255) as usize];
        crc = at(15, a, 0)
            ^ at(14, a, 8)
            ^ at(13, a, 16)
            ^ at(12, a, 24)
            ^ at(11, a, 32)
            ^ at(10, a, 40)
            ^ at(9, a, 48)
            ^ at(8, a, 56)
            ^ at(7, z, 0)
            ^ at(6, z, 8)
            ^ at(5, z, 16)
            ^ at(4, z, 24)
            ^ at(3, z, 32)
            ^ at(2, z, 40)
            ^ at(1, z, 48)
            ^ at(0, z, 56);
    }
    for &b in rest {
        crc = (crc >> 8) ^ T[0][((crc ^ u64::from(b)) & 255) as usize];
    }
    crc
}

#[test]
fn known_values() {
    assert_eq!(crc64(0, b"123456789"), 0xe9c6_d914_c4b8_d9ca);
    let data: Vec<u8> = (0..1000u32).map(|i| (i * 7 % 251) as u8).collect();
    let slow = data.iter().fold(0, |c, b| crc64(c, &[*b]));
    assert_eq!(crc64(crc64(0, &data[..333]), &data[333..]), slow);
}

#[test]
fn pieces_become_one() {
    let data: Vec<u8> = (0..100_000u64).map(|i| (i * i % 253) as u8).collect();
    let whole = crc64(0, &data);
    for n in [0, 1, 7, 8, 255, 4096, 65_537, 99_999, 100_000] {
        let (a, b) = data.split_at(n);
        assert_eq!(joined(crc64(0, a), crc64(0, b), b.len() as u64), whole, "{n}");
    }
    let mut c = 0;
    data.chunks(777).for_each(|x| c = joined(c, crc64(0, x), x.len() as u64));
    assert_eq!(c, whole);
}

#[test]
fn both_ways_agree() {
    let mut x = 88_172_645_463_325_252u64;
    let mut next = || {
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        x
    };
    let data: Vec<u8> = (0..70_000).map(|_| next() as u8).collect();
    for n in (0..600).chain([4096, 65_535, 69_990]) {
        // Not at the start of the buffer, so that the reads are not aligned.
        let (d, start) = (&data[n % 7..][..n], if n % 5 == 0 { 0 } else { next() });
        assert_eq!(crc64(start, d), tables(start, d), "{n} bytes");
        #[cfg(target_arch = "x86_64")]
        if n >= 64 && is_x86_feature_detected!("pclmulqdq") {
            // SAFETY: this processor has the instruction.
            assert_eq!(unsafe { fold(start, d) }, tables(start, d), "{n} bytes folded");
        }
    }
}
