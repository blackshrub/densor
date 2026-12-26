//! The packed forms of Redis before 7.0, which are only read: ziplist, zipmap and intset.
use crate::listpack::{Item, le_int};
use crate::{Error, int_text};

/// Calls `f` for each element of a ziplist, after checking its links and at the end its tail and count.
pub fn ziplist<'a>(b: &'a [u8], mut f: impl FnMut(Item<'a>) -> Result<(), Error>) -> Result<(), Error> {
    const BAD: Error = Error::Corrupt("Ziplist integrity check failed");
    let word = |at: usize| Some(u32::from_le_bytes(*b.get(at..)?.first_chunk()?) as usize);
    if b.len() < 11 || word(0) != Some(b.len()) || b[b.len() - 1] != 255 {
        return Err(BAD);
    }
    let (end, tail) = (b.len() - 1, word(4).ok_or(BAD)?);
    let count = u16::from_le_bytes([b[8], b[9]]) as usize;
    let (mut p, mut prev, mut last, mut n) = (10, 0, 10, 0);
    while p < end {
        let start = p;
        let link = if b[p] == 254 { word(p + 1).ok_or(BAD)? } else { b[p] as usize };
        p += if b[p] == 254 { 5 } else { 1 };
        if link != prev || p >= end {
            return Err(BAD);
        }
        let t = b[p];
        let (head, len) = match t {
            0..=0x3f => (1, t as usize),
            0x40..=0x7f => (2, (t as usize & 63) << 8 | *b.get(p + 1).ok_or(BAD)? as usize),
            0x80 => (5, word(p + 1).ok_or(BAD)?.swap_bytes() >> (usize::BITS - 32)),
            0xc0 => (1, 2),
            0xd0 => (1, 4),
            0xe0 => (1, 8),
            0xf0 => (1, 3),
            0xfe => (1, 1),
            0xf1..=0xfd => (1, 0),
            _ => return Err(BAD),
        };
        let stop = (p + head).checked_add(len).filter(|s| *s <= end).ok_or(BAD)?;
        let body = b.get(p + head..stop).ok_or(BAD)?;
        f(match t {
            0..=0x80 => Item::Str(body),
            0xf1..=0xfd => Item::Int(i64::from(t & 15) - 1),
            _ => Item::Int(le_int(body)),
        })?;
        (p, prev, last, n) = (stop, stop - start, start, n + 1);
    }
    if tail != last || (count != 65535 && count != n) { Err(BAD) } else { Ok(()) }
}

pub fn zipmap<'a>(b: &'a [u8], mut f: impl FnMut(&'a [u8], &'a [u8]) -> Result<(), Error>) -> Result<(), Error> {
    const BAD: Error = Error::Corrupt("Zipmap integrity check failed");
    let (Some(&count), Some(&255)) = (b.first(), b.last()) else { return Err(BAD) };
    let (end, mut p, mut n) = (b.len().max(2) - 1, 1, 0);
    // A length of 254 says that four bytes with the real one follow.
    let len = |p: &mut usize| -> Result<usize, Error> {
        let t = *b.get(*p).ok_or(BAD)?;
        *p += 1;
        match t {
            0..=253 => Ok(t as usize),
            254 => {
                let w = b.get(*p..).and_then(|r| r.first_chunk()).ok_or(BAD)?;
                *p += 4;
                // Only for lengths that need it.
                Some(u32::from_le_bytes(*w) as usize).filter(|n| *n >= 254).ok_or(BAD)
            }
            255 => Err(BAD),
        }
    };
    let part = |p: &mut usize, n: usize| -> Result<&'a [u8], Error> {
        let s = p.checked_add(n).filter(|e| *e <= end).and_then(|e| b.get(*p..e)).ok_or(BAD)?;
        *p += n;
        Ok(s)
    };
    while p < end {
        let k = len(&mut p)?;
        let k = part(&mut p, k)?;
        let v = len(&mut p)?;
        let free = part(&mut p, 1)?[0] as usize;
        let v = part(&mut p, v)?;
        part(&mut p, free)?;
        f(k, v)?;
        n += 1;
    }
    if p != end || (count < 254 && count as usize != n) { Err(BAD) } else { Ok(()) }
}

pub fn intset(b: &[u8]) -> Result<Vec<Vec<u8>>, Error> {
    const BAD: Error = Error::Corrupt("Intset integrity check failed");
    let head = b.first_chunk::<8>().ok_or(BAD)?;
    let (width, n) = (u32::from_le_bytes([head[0], head[1], head[2], head[3]]) as usize, le_int(&head[4..]) as u32);
    if !matches!(width, 2 | 4 | 8) || (n as usize).checked_mul(width) != Some(b.len() - 8) {
        return Err(BAD);
    }
    let (mut out, mut prev) = (Vec::with_capacity(n as usize), None);
    for c in b[8..].chunks_exact(width) {
        let v = le_int(c);
        if prev >= Some(v) {
            return Err(BAD);
        }
        prev = Some(v);
        out.push(int_text(v, &mut [0; 20]).to_vec());
    }
    Ok(out)
}
