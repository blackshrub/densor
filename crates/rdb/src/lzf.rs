//! LZF, the string compression inside RDB.
use crate::Error;

const BITS: u32 = 14;
const MAX_REF: usize = 264;
const MAX_OFF: usize = 8192;

/// Output longer than this cannot come from `n` compressed bytes: three bytes give at most 264.
pub fn max_output(n: usize) -> usize {
    n.saturating_mul(MAX_REF / 3).saturating_add(MAX_REF)
}

pub fn decompress(src: &[u8], len: usize) -> Result<Vec<u8>, Error> {
    const BAD: Error = Error::Corrupt("Invalid LZF compressed string");
    if len > max_output(src.len()) {
        return Err(BAD);
    }
    let mut out = Vec::with_capacity(len);
    let mut i = 0;
    while i < src.len() {
        let c = src[i] as usize;
        i += 1;
        if c < 32 {
            let lit = src.get(i..i + c + 1).ok_or(BAD)?;
            if out.len() + lit.len() > len {
                return Err(BAD);
            }
            out.extend_from_slice(lit);
            i += c + 1;
            continue;
        }
        let mut n = c >> 5;
        if n == 7 {
            n += *src.get(i).ok_or(BAD)? as usize;
            i += 1;
        }
        let dist = ((c & 31) << 8 | *src.get(i).ok_or(BAD)? as usize) + 1;
        i += 1;
        n += 2;
        if dist > out.len() || out.len() + n > len {
            return Err(BAD);
        }
        let from = out.len() - dist;
        if dist >= n {
            out.extend_from_within(from..from + n);
        } else {
            for k in from..from + n {
                out.push(out[k]);
            }
        }
    }
    if out.len() == len { Ok(out) } else { Err(BAD) }
}

/// Keeps its table between strings. Positions are stored with a running base, so old ones need no clearing.
pub struct Lzf {
    table: Vec<u32>,
    base: u32,
}

impl Lzf {
    pub fn new() -> Self {
        Lzf { table: vec![0; 1 << BITS], base: 1 }
    }

    /// Appends the compressed form to `out` when it saves at least four bytes, as Redis does.
    pub fn compress(&mut self, src: &[u8], out: &mut Vec<u8>) -> bool {
        let Ok(n) = u32::try_from(src.len()) else { return false };
        if self.base.checked_add(n).is_none() {
            self.table.fill(0);
            self.base = 1;
            if n == u32::MAX {
                return false;
            }
        }
        let base = self.base;
        self.base += n;
        let (start, limit) = (out.len(), out.len() + src.len().saturating_sub(4));
        let key = |i: usize| {
            let v = u32::from(src[i]) << 16 | u32::from(src[i + 1]) << 8 | u32::from(src[i + 2]);
            (v.wrapping_mul(0x9E37_79B1) >> (32 - BITS)) as usize
        };
        let (mut i, mut lit) = (0, 0);
        while i + 2 < src.len() {
            let slot = &mut self.table[key(i)];
            let old = *slot;
            *slot = base + i as u32;
            let at = old.wrapping_sub(base) as usize;
            if old < base || i - at > MAX_OFF || src[at..at + 3] != src[i..i + 3] {
                i += 1;
                continue;
            }
            let max = (src.len() - i).min(MAX_REF);
            let len = 3 + src[at + 3..].iter().zip(&src[i + 3..i + max]).take_while(|(a, b)| a == b).count();
            literals(&src[lit..i], out);
            let (off, l) = (i - at - 1, len - 2);
            if l < 7 {
                out.push((l << 5 | off >> 8) as u8);
            } else {
                out.extend_from_slice(&[(7 << 5 | off >> 8) as u8, (l - 7) as u8]);
            }
            out.push(off as u8);
            if i + len + 2 < src.len() {
                self.table[key(i + len - 1)] = base + (i + len - 1) as u32;
            }
            i += len;
            lit = i;
            if out.len() >= limit {
                break;
            }
        }
        literals(&src[lit..], out);
        if out.len() > limit || src.len() < 5 {
            out.truncate(start);
            return false;
        }
        true
    }
}

fn literals(s: &[u8], out: &mut Vec<u8>) {
    for run in s.chunks(32) {
        out.push(run.len() as u8 - 1);
        out.extend_from_slice(run);
    }
}

#[test]
fn round_trip() {
    let (mut z, mut seed) = (Lzf::new(), 1u32);
    for n in 0..3000usize {
        let src: Vec<u8> = (0..n)
            .map(|i| {
                seed = seed.wrapping_mul(1_664_525).wrapping_add(1_013_904_223);
                if n % 3 == 0 { b'x' } else { (seed >> 24) as u8 % (1 + (n % 7) as u8 * 30) + (i / 900) as u8 }
            })
            .collect();
        let mut out = vec![9];
        if z.compress(&src, &mut out) {
            assert!(out.len() - 1 <= src.len() - 4);
            assert_eq!(decompress(&out[1..], n).unwrap(), src);
            assert!(decompress(&out[1..], n + 1).is_err() && decompress(&out[1..], n - 1).is_err());
        } else {
            assert_eq!(out, [9]);
        }
    }
}
