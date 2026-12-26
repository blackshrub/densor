//! Listpack: the packed form of small collections and of stream nodes.
use crate::{Error, int_text, parse_int};

#[derive(Clone, Copy, Debug, PartialEq)]
pub enum Item<'a> {
    Str(&'a [u8]),
    Int(i64),
}

impl Item<'_> {
    pub fn to_vec(self) -> Vec<u8> {
        match self {
            Item::Str(s) => s.to_vec(),
            Item::Int(v) => int_text(v, &mut [0; 20]).to_vec(),
        }
    }

    pub fn int(self) -> Result<i64, Error> {
        match self {
            Item::Int(v) => Ok(v),
            Item::Str(s) => parse_int(s).ok_or(Error::Corrupt("Listpack integrity check failed: not a number")),
        }
    }

    pub fn score(self) -> Result<f64, Error> {
        match self {
            Item::Int(v) => Ok(v as f64),
            Item::Str(s) => parse_score(s),
        }
    }
}

pub fn parse_score(s: &[u8]) -> Result<f64, Error> {
    let v = std::str::from_utf8(s).ok().and_then(|s| s.trim_start().parse::<f64>().ok());
    v.filter(|v| !v.is_nan()).ok_or(Error::Corrupt("Zset with NAN score detected"))
}

/// Little-endian integer of 1 to 8 bytes with sign.
pub fn le_int(b: &[u8]) -> i64 {
    let mut w = [0; 8];
    w[..b.len()].copy_from_slice(b);
    let shift = 64 - 8 * b.len() as u32;
    i64::from_le_bytes(w) << shift >> shift
}

const BAD: Error = Error::Corrupt("Listpack integrity check failed");

/// Walks a listpack and checks every entry on the way. The count is checked at the end.
pub struct Iter<'a> {
    rest: &'a [u8],
    seen: usize,
    count: usize,
}

impl<'a> Iter<'a> {
    pub fn new(b: &'a [u8]) -> Result<Self, Error> {
        if b.len() < 7 || u32::from_le_bytes([b[0], b[1], b[2], b[3]]) as usize != b.len() || b[b.len() - 1] != 255 {
            return Err(BAD);
        }
        Ok(Iter { rest: &b[6..b.len() - 1], seen: 0, count: u16::from_le_bytes([b[4], b[5]]) as usize })
    }

    /// At most this many elements follow, for reserving memory.
    pub fn hint(&self) -> usize {
        self.count.min(self.rest.len() / 2)
    }

    #[inline]
    pub fn next(&mut self) -> Result<Option<Item<'a>>, Error> {
        let b = self.rest;
        let Some(&t) = b.first() else {
            return if self.count == 65535 || self.count == self.seen { Ok(None) } else { Err(BAD) };
        };
        let byte = |i: usize| b.get(i).map(|v| *v as usize).ok_or(BAD);
        let num = |n: usize| -> Result<(Item<'a>, usize), Error> {
            Ok((Item::Int(le_int(b.get(1..1 + n).ok_or(BAD)?)), 1 + n))
        };
        let text = |at: usize, n: usize| -> Result<(Item<'a>, usize), Error> {
            let end = at.checked_add(n).ok_or(BAD)?;
            Ok((Item::Str(b.get(at..end).ok_or(BAD)?), end))
        };
        let (item, len) = match t {
            0..=0x7f => (Item::Int(i64::from(t)), 1),
            0x80..=0xbf => text(1, t as usize & 63)?,
            0xc0..=0xdf => (Item::Int(((i64::from(t & 31) << 8 | byte(1)? as i64) << 51) >> 51), 2),
            0xe0..=0xef => text(2, (t as usize & 15) << 8 | byte(1)?)?,
            0xf0 => text(5, byte(1)? | byte(2)? << 8 | byte(3)? << 16 | byte(4)? << 24)?,
            0xf1 => num(2)?,
            0xf2 => num(3)?,
            0xf3 => num(4)?,
            0xf4 => num(8)?,
            _ => return Err(BAD),
        };
        let mut back = [0; 5];
        let back = backlen(len, &mut back);
        if !b[len..].starts_with(back) {
            return Err(BAD);
        }
        self.rest = &b[len + back.len()..];
        self.seen += 1;
        Ok(Some(item))
    }

    pub fn need(&mut self) -> Result<Item<'a>, Error> {
        self.next()?.ok_or(Error::Corrupt("Listpack integrity check failed: it ends too early"))
    }
}

/// Length of an entry as it is stored behind the entry. The limits are those of listpack.c.
fn backlen(l: usize, out: &mut [u8; 5]) -> &[u8] {
    let n = match l {
        0..=127 => 1,
        128..16383 => 2,
        16383..2_097_151 => 3,
        2_097_151..268_435_455 => 4,
        _ => 5,
    };
    for (i, o) in out[..n].iter_mut().enumerate() {
        *o = (l >> (7 * (n - 1 - i)) & 127) as u8 | if i == 0 { 0 } else { 128 };
    }
    &out[..n]
}

/// Builds a listpack in a buffer that is used again for the next one.
#[derive(Default)]
pub struct Builder {
    pub buf: Vec<u8>,
    pub count: usize,
}

impl Builder {
    pub fn clear(&mut self) {
        self.buf.clear();
        self.buf.extend_from_slice(&[0; 6]);
        self.count = 0;
    }

    fn end(&mut self, start: usize) {
        let mut back = [0; 5];
        let back = backlen(self.buf.len() - start, &mut back);
        self.buf.extend_from_slice(back);
        self.count += 1;
    }

    pub fn push(&mut self, s: &[u8]) {
        if s.len() <= 20
            && let Some(v) = parse_int(s)
        {
            return self.int(v);
        }
        let (start, n) = (self.buf.len(), s.len());
        match n {
            0..64 => self.buf.push(0x80 | n as u8),
            64..4096 => self.buf.extend_from_slice(&[0xe0 | (n >> 8) as u8, n as u8]),
            _ => {
                self.buf.push(0xf0);
                self.buf.extend_from_slice(&(n as u32).to_le_bytes());
            }
        }
        self.buf.extend_from_slice(s);
        self.end(start);
    }

    pub fn int(&mut self, v: i64) {
        let (start, b) = (self.buf.len(), v.to_le_bytes());
        let mut put = |t: u8, n: usize| {
            self.buf.push(t);
            self.buf.extend_from_slice(&b[..n]);
        };
        match v {
            0..=127 => put(v as u8, 0),
            -4096..=4095 => self.buf.extend_from_slice(&[0xc0 | (v >> 8 & 31) as u8, v as u8]),
            -32768..=32767 => put(0xf1, 2),
            -8_388_608..=8_388_607 => put(0xf2, 3),
            -2_147_483_648..=2_147_483_647 => put(0xf3, 4),
            _ => put(0xf4, 8),
        }
        self.end(start);
    }

    pub fn finish(&mut self) -> &[u8] {
        self.buf.push(255);
        let n = self.buf.len() as u32;
        self.buf[..4].copy_from_slice(&n.to_le_bytes());
        self.buf[4..6].copy_from_slice(&(self.count.min(65535) as u16).to_le_bytes());
        &self.buf
    }
}

#[test]
fn round_trip_and_damage() {
    let mut b = Builder::default();
    b.clear();
    let mut want: Vec<Vec<u8>> = vec![vec![], b"007".to_vec(), b"-0".to_vec(), b"9223372036854775808".to_vec()];
    for p in 0..63 {
        want.extend([1i64 << p, -(1i64 << p), (1i64 << p) - 1].map(|v| v.to_string().into_bytes()));
    }
    want.push(i64::MIN.to_string().into_bytes());
    want.extend([63, 64, 125, 126, 4095, 4096, 16380, 16381, 70000].map(|n| vec![b'v'; n]));
    want.iter().for_each(|w| b.push(w));
    let lp = b.finish().to_vec();
    let all = |lp: &[u8]| {
        let (mut it, mut out) = (Iter::new(lp)?, vec![]);
        while let Some(i) = it.next()? {
            out.push(i.to_vec());
        }
        Ok::<_, Error>(out)
    };
    assert_eq!(all(&lp).unwrap(), want);
    assert!(all(&lp[..lp.len() - 1]).is_err());
    let mut bad = lp.clone();
    bad[4] ^= 1;
    assert!(all(&bad).is_err());
}
