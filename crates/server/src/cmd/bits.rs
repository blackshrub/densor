//! Bits of strings.
use super::{List, is};
use crate::config;
use crate::exec::{Args, Ctx, NOT_INT, Res, SYNTAX, WRONG_TYPE};
use crate::notify::{GENERIC, STRING};
use crate::text;
use densor_store::epoch::worked;
use densor_store::value::{Text, View};

pub const LIST: List = &[
    ("setbit", setbit),
    ("getbit", |c, a| {
        let at = offset(a[2], 0)?;
        c.text(a[1], |o, v| {
            let b = v.and_then(|v| v.get((at >> 3) as usize)).copied().unwrap_or(0);
            o.int((b >> (7 - (at & 7)) & 1) as i64)
        })
    }),
    ("bitcount", |c, a| {
        let r = range(&a[2..])?;
        c.text(a[1], |o, v| {
            let v = v.unwrap_or(b"");
            // Both ends counted from behind, in the wrong order.
            let odd = r.from < 0 && r.to.is_some_and(|t| t < 0 && t < r.from);
            o.count(r.bits_of(v.len()).filter(|_| !odd).map_or(0, |(x, y)| count(v, x, y)))
        })
    }),
    ("bitpos", |c, a| {
        let one = match text::int(a[2]).ok_or(NOT_INT)? {
            0 => false,
            1 => true,
            _ => return Err("ERR The bit argument must be 1 or 0.".into()),
        };
        let r = range(&a[3..])?;
        c.text(a[1], |o, v| {
            let Some(v) = v else { return o.int(if one { -1 } else { 0 }) };
            o.int(match r.bits_of(v.len()) {
                None => -1,
                Some((x, y)) => match first(v, one, x, y) {
                    Some(p) => p as i64,
                    // Behind the end of a string without a given end there are zeros.
                    None if !one && r.to.is_none() => v.len() as i64 * 8,
                    None => -1,
                },
            })
        })
    }),
    ("bitop", bitop),
    ("bitfield", |c, a| bitfield(c, a, false)),
    ("bitfield_ro", |c, a| bitfield(c, a, true)),
];

wide! {
    fn ones(b: &[u8]) -> usize {
        let (words, rest) = b.as_chunks::<8>();
        words.iter().map(|w| u64::from_ne_bytes(*w).count_ones() as usize).sum::<usize>()
            + rest.iter().map(|b| b.count_ones() as usize).sum::<usize>()
    }
    fn and(d: &mut [u8], s: &[u8]) { d.iter_mut().zip(s).for_each(|(d, s)| *d &= s) }
    fn or(d: &mut [u8], s: &[u8]) { d.iter_mut().zip(s).for_each(|(d, s)| *d |= s) }
    fn xor(d: &mut [u8], s: &[u8]) { d.iter_mut().zip(s).for_each(|(d, s)| *d ^= s) }
}
/// Bits that are set from `x` to `y`, both included.
fn count(b: &[u8], x: usize, y: usize) -> usize {
    let (a, z) = (x >> 3, y >> 3);
    let before = (b[a] & !(0xff >> (x & 7))).count_ones() as usize;
    let behind = (b[z] & (0x7f >> (y & 7))).count_ones() as usize;
    let part = |b| {
        worked(64);
        ones(b)
    };
    b[a..=z].chunks(1 << 16).map(part).sum::<usize>() - before - behind
}
/// Place of the first bit with this value from `x` to `y`, both included.
fn first(b: &[u8], one: bool, x: usize, y: usize) -> Option<usize> {
    let (flip, last) = (if one { 0 } else { 0xff }, y >> 3);
    let mut i = x >> 3;
    let mut v = (b[i] ^ flip) & (0xff >> (x & 7));
    while v == 0 {
        i += 1;
        while i + 8 <= last && b[i..i + 8] == [flip; 8] {
            i += 8;
            if i & 0xffff < 8 {
                worked(64);
            }
        }
        if i > last {
            return None;
        }
        v = b[i] ^ flip;
    }
    let p = i * 8 + v.leading_zeros() as usize;
    (p <= y).then_some(p)
}

struct Range {
    from: i64,
    to: Option<i64>,
    /// The ends count bits, not bytes.
    bits: bool,
}
fn range(a: &[&[u8]]) -> Res<Range> {
    let n = |b: &[u8]| text::int(b).ok_or(NOT_INT);
    let bits = match a {
        [_, _, w] if is(w, "bit") => true,
        [_, _, w] if !is(w, "byte") => return Err(SYNTAX),
        [_, _, _, _, ..] => return Err(SYNTAX),
        _ => false,
    };
    Ok(Range { from: a.first().map_or(Ok(0), |b| n(b))?, to: a.get(1).map(|b| n(b)).transpose()?, bits })
}
impl Range {
    /// First and last bit, for a string of this many bytes. None: nothing is in between.
    fn bits_of(&self, len: usize) -> Option<(usize, usize)> {
        let n = len as i64 * if self.bits { 8 } else { 1 };
        let place = |i: i64| if i < 0 { i.saturating_add(n).max(0) } else { i };
        let (from, to) = (place(self.from), place(self.to.unwrap_or(i64::MAX)).min(n - 1));
        if from > to {
            return None;
        }
        Some(if self.bits { (from as usize, to as usize) } else { (from as usize * 8, to as usize * 8 + 7) })
    }
}
/// The place of a bit. With `width` a `#` in front counts fields of that many bits.
fn offset(b: &[u8], width: u32) -> Res<u64> {
    let (b, by) = match b {
        [b'#', rest @ ..] if width > 0 => (rest, width as i64),
        _ => (b, 1),
    };
    text::int(b)
        .and_then(|n| n.checked_mul(by))
        .filter(|n| *n >= 0 && ((*n >> 3) as usize) < config::MAX_BULK.size())
        .map(|n| n as u64)
        .ok_or_else(|| "ERR bit offset is not an integer or out of range".into())
}
fn setbit(c: &mut Ctx, a: Args) -> Res {
    let at = offset(a[2], 0)?;
    let on = match text::int(a[3]) {
        Some(v @ 0..=1) => v as u8,
        _ => return Err("ERR bit is not an integer or out of range".into()),
    };
    let (byte, bit) = ((at >> 3) as usize, 7 - (at & 7));
    let new = c.edit::<Text, _>(a[1], |o, t, e| {
        let old = t.with(|b| b.get(byte).copied());
        let was = old.unwrap_or(0) >> bit & 1;
        o.int(was as i64);
        e.edited = true;
        e.same = old.is_some() && was == on;
        if !e.same {
            t.write(byte, &[old.unwrap_or(0) & !(1 << bit) | on << bit]);
        }
        !e.same
    })?;
    if new {
        c.changed(STRING, "setbit", a[1]);
    }
    Ok(())
}
fn bitop(c: &mut Ctx, a: Args) -> Res {
    let not = is(a[1], "not");
    let mix: fn(&mut [u8], &[u8]) = match () {
        _ if is(a[1], "and") => and,
        _ if is(a[1], "or") => or,
        _ if is(a[1], "xor") || not => xor,
        _ => return Err(SYNTAX),
    };
    if not && a.len() != 4 {
        return Err("ERR BITOP NOT must be called with a single source key.".into());
    }
    let from: Vec<_> = a[3..].iter().map(|k| c.open(k)).collect();
    let mut src: Vec<&[u8]> = vec![];
    for v in &from {
        match v.as_ref().map(|v| *v.view()) {
            None => src.push(b""),
            Some(View::Str(b)) => src.push(b),
            _ => return Err(WRONG_TYPE),
        }
    }
    let n = src.iter().map(|s| s.len()).max().unwrap_or(0);
    let mut new = Vec::with_capacity(n);
    // In parts that stay in the cache of the processor, however many keys there are.
    const PART: usize = 32 << 10;
    let part = |s: &[u8], at: usize| s.len().min(at)..s.len().min(at + PART);
    for at in (0..n).step_by(PART) {
        let end = n.min(at + PART);
        new.extend_from_slice(&src[0][part(src[0], at)]);
        new.resize(end, 0);
        let d = &mut new[at..];
        for s in &src[1..] {
            let s = &s[part(s, at)];
            mix(&mut d[..s.len()], s);
            if is(a[1], "and") {
                d[s.len()..].fill(0);
            }
        }
        if not {
            d.iter_mut().for_each(|b| *b = !*b);
        }
        worked(64 * src.len() as u32);
    }
    drop(from);
    if n > 0 {
        c.set(a[2], &new, 0);
        c.changed(STRING, "set", a[2]);
    } else if c.remove(a[2]) {
        c.changed(GENERIC, "del", a[2]);
    }
    c.out.count(n);
    Ok(())
}

#[derive(Clone, Copy, PartialEq)]
enum Overflow {
    Wrap,
    Sat,
    Fail,
}
enum Do {
    Get,
    Set(i64),
    Add(i64),
}
struct Field {
    at: u64,
    bits: u32,
    signed: bool,
    what: Do,
    over: Overflow,
}
impl Field {
    fn read(&self, b: &[u8]) -> i128 {
        let mut w = [0; 16];
        let from = b.get((self.at >> 3) as usize..).unwrap_or(b"");
        let n = from.len().min(9);
        w[..n].copy_from_slice(&from[..n]);
        let v = u128::from_be_bytes(w) << (self.at & 7);
        if self.signed { v as i128 >> (128 - self.bits) } else { (v >> (128 - self.bits)) as i128 }
    }
    fn write(&self, t: &mut Text, v: i128) {
        let (a, z) = ((self.at >> 3) as usize, self.last());
        let mut w = [0; 16];
        t.with(|b| w[..=z - a].copy_from_slice(&b[a..=z]));
        let shift = 128 - self.bits - (self.at & 7) as u32;
        let mask = ((1u128 << self.bits) - 1) << shift;
        let new = u128::from_be_bytes(w) & !mask | (v as u128) << shift & mask;
        t.write(a, &new.to_be_bytes()[..=z - a]);
    }
    /// The last byte that it touches.
    fn last(&self) -> usize {
        ((self.at + self.bits as u64 - 1) >> 3) as usize
    }
    /// What fits into the field instead of `v`. None: it does not fit, and the command fails.
    fn fit(&self, v: i128) -> Option<i128> {
        let (min, max) = if self.signed {
            (-(1i128 << (self.bits - 1)), (1i128 << (self.bits - 1)) - 1)
        } else {
            (0, (1i128 << self.bits) - 1)
        };
        if (min..=max).contains(&v) {
            return Some(v);
        }
        match self.over {
            Overflow::Fail => None,
            Overflow::Sat => Some(v.clamp(min, max)),
            Overflow::Wrap => Some((v - min).rem_euclid(max - min + 1) + min),
        }
    }
}
fn field_type(b: &[u8]) -> Res<(bool, u32)> {
    let n = b.get(1..).and_then(text::int);
    match (b.first(), n) {
        (Some(b'i'), Some(n @ 1..=64)) => Ok((true, n as u32)),
        (Some(b'u'), Some(n @ 1..=63)) => Ok((false, n as u32)),
        _ => {
            Err("ERR Invalid bitfield type. Use something like i16 u8. Note that u64 is not supported but i64 is."
                .into())
        }
    }
}
fn bitfield(c: &mut Ctx, a: Args, only_read: bool) -> Res {
    let (mut list, mut over, mut i) = (vec![], Overflow::Wrap, 2);
    while i < a.len() {
        let left = a.len() - i - 1;
        if is(a[i], "overflow") && left >= 1 {
            over = match () {
                _ if is(a[i + 1], "wrap") => Overflow::Wrap,
                _ if is(a[i + 1], "sat") => Overflow::Sat,
                _ if is(a[i + 1], "fail") => Overflow::Fail,
                _ => return Err("ERR Invalid OVERFLOW type specified".into()),
            };
            i += 2;
            continue;
        }
        let (get, set, add) = (is(a[i], "get"), is(a[i], "set"), is(a[i], "incrby"));
        if !((get && left >= 2) || ((set || add) && left >= 3)) {
            return Err(SYNTAX);
        }
        let (signed, bits) = field_type(a[i + 1])?;
        let at = offset(a[i + 2], bits)?;
        let what = if get {
            Do::Get
        } else {
            let n = text::int(a[i + 3]).ok_or(NOT_INT)?;
            if set { Do::Set(n) } else { Do::Add(n) }
        };
        list.push(Field { at, bits, signed, what, over });
        i += if get { 3 } else { 4 };
    }
    let end = list.iter().filter(|f| !matches!(f.what, Do::Get)).map(|f| f.last()).max();
    let Some(end) = end else {
        return c.text(a[1], |o, v| {
            o.array(list.len());
            list.iter().for_each(|f| o.int(f.read(v.unwrap_or(b"")) as i64));
        });
    };
    if only_read {
        return Err("ERR BITFIELD_RO only supports the GET subcommand".into());
    }
    let new = c.edit::<Text, _>(a[1], |o, t, e| {
        e.edited = true;
        let longer = t.len() <= end;
        if longer {
            t.write(end, &[0]);
        }
        let mut new = 0;
        o.array(list.len());
        for f in &list {
            let old = t.with(|b| f.read(b));
            let want = match f.what {
                Do::Get => {
                    o.int(old as i64);
                    continue;
                }
                Do::Set(n) if f.signed => n as i128,
                Do::Set(n) => n as u64 as i128,
                Do::Add(n) => old + n as i128,
            };
            let Some(v) = f.fit(want) else {
                o.nil();
                continue;
            };
            o.int(if matches!(f.what, Do::Set(_)) { old } else { v } as i64);
            if v != old {
                f.write(t, v);
            }
            new += (longer || v != old) as u64;
        }
        // The string grew even when no field was written.
        new = new.max(longer as u64);
        e.same = new == 0;
        new
    })?;
    if new > 0 {
        c.changed(STRING, "setbit", a[1]);
        c.dirty += new - 1;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use densor_store::bytes::Rng;

    #[test]
    fn ranges_of_bits_are_counted_and_searched() {
        let mut r = Rng::new(3);
        for round in 0..3000 {
            let n = r.below(90) as usize + 1;
            let fill = [0, 0xff, 0x10, 0xef][round % 4];
            let mut b = vec![fill; n];
            for _ in 0..r.below(4) {
                b[r.below(n as u64) as usize] = r.below(256) as u8;
            }
            let bit = |i: usize| b[i >> 3] >> (7 - (i & 7)) & 1;
            let (x, y) = (r.below(n as u64 * 8) as usize, r.below(n as u64 * 8) as usize);
            let (x, y) = (x.min(y), x.max(y));
            assert_eq!(count(&b, x, y), (x..=y).filter(|i| bit(*i) == 1).count());
            for one in [false, true] {
                assert_eq!(first(&b, one, x, y), (x..=y).find(|i| bit(*i) == one as u8), "{b:?} {x} {y}");
            }
        }
    }
    #[test]
    fn fields_are_read_as_they_were_written() {
        let mut r = Rng::new(4);
        for _ in 0..3000 {
            let bits = r.below(64) as u32 + 1;
            let signed = bits == 64 || r.below(2) == 0;
            let f = Field { at: r.below(200), bits, signed, what: Do::Get, over: Overflow::Wrap };
            let mut t = Text::new(&(0..40).map(|_| r.below(256) as u8).collect::<Vec<_>>());
            let old = t.with(|b| b.to_vec());
            let v = f.fit(((r.below(u64::MAX) as i64) >> r.below(60)) as i128).unwrap();
            f.write(&mut t, v);
            assert_eq!(t.with(|b| f.read(b)), v);
            let new = t.with(|b| b.to_vec());
            for i in (0..320).filter(|i| *i < f.at || *i >= f.at + bits as u64) {
                let (p, s) = ((i >> 3) as usize, 7 - (i & 7));
                assert_eq!(old[p] >> s & 1, new[p] >> s & 1);
            }
        }
        let f = |bits, signed, over| Field { at: 0, bits, signed, what: Do::Get, over };
        assert_eq!(f(8, false, Overflow::Wrap).fit(256 + 10), Some(10));
        assert_eq!(f(8, false, Overflow::Sat).fit(-1), Some(0));
        assert_eq!(f(8, true, Overflow::Wrap).fit(128), Some(-128));
        assert_eq!(f(64, true, Overflow::Sat).fit(i64::MAX as i128 + 1), Some(i64::MAX as i128));
        assert_eq!(f(8, true, Overflow::Fail).fit(-129), None);
    }
}
