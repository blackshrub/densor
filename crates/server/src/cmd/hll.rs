//! HyperLogLog: counts different elements in at most 12 KB. The bytes are those of Redis and Valkey.
use super::{List, is};
use crate::config;
use crate::exec::{Args, Ctx, Fail, Res, WRONG_TYPE, locked};
use crate::notify::STRING;
use densor_store::bytes::Rng;
use densor_store::epoch::worked;
use densor_store::value::{Text, View};
use std::borrow::Cow;

pub const LIST: List = &[
    ("pfadd", pfadd),
    ("pfcount", pfcount),
    ("pfmerge", pfmerge),
    ("pfdebug", pfdebug),
    ("pfselftest", |c, _| {
        selftest(&mut c.t.l.rng.split())?;
        c.out.ok();
        Ok(())
    }),
];

const BAD: Fail = Fail(Cow::Borrowed("INVALIDOBJ Corrupted HLL object detected"));
const HEAD: usize = 16;
const REGS: usize = 1 << 14;
const DENSE: usize = HEAD + REGS * 6 / 8;
/// The highest value of a register that the sparse form can hold.
const SPARSE_MAX: u8 = 32;
type Raw = [u8; REGS];

/// Register and value that an element stands for.
fn place(b: &[u8]) -> (usize, u8) {
    const M: u64 = 0xc6a4_a793_5bd1_e995;
    let mut h = 0xadc8_3b19u64 ^ (b.len() as u64).wrapping_mul(M);
    let (words, rest) = b.as_chunks::<8>();
    for w in words {
        let k = u64::from_le_bytes(*w).wrapping_mul(M);
        h = (h ^ (k ^ k >> 47).wrapping_mul(M)).wrapping_mul(M);
    }
    if !rest.is_empty() {
        let mut w = [0; 8];
        w[..rest.len()].copy_from_slice(rest);
        h = (h ^ u64::from_le_bytes(w)).wrapping_mul(M);
    }
    h = (h ^ h >> 47).wrapping_mul(M);
    h ^= h >> 47;
    (h as usize % REGS, (h >> 14 | 1 << 50).trailing_zeros() as u8 + 1)
}
fn check(b: &[u8]) -> Res<&[u8]> {
    let ok = b.len() >= HEAD && b.starts_with(b"HYLL") && (b[4] == 1 || (b[4] == 0 && b.len() == DENSE));
    if ok { Ok(b) } else { Err("WRONGTYPE Key is not a valid HyperLogLog string value.".into()) }
}
fn is_dense(b: &[u8]) -> bool {
    b[4] == 0
}
fn empty() -> Vec<u8> {
    let mut v = b"HYLL\x01\0\0\0\0\0\0\0\0\0\0\0".to_vec();
    run(&mut v, REGS, 0);
    v
}
/// Appends registers with the same value in the sparse form.
fn run(o: &mut Vec<u8>, mut n: usize, val: u8) {
    while n > 0 {
        let k = match val {
            0 if n > 64 => {
                o.extend_from_slice(&[0x40 | ((n - 1) >> 8) as u8, (n - 1) as u8]);
                n
            }
            0 => {
                o.push(n as u8 - 1);
                n
            }
            _ => {
                let k = n.min(4);
                o.push(0x80 | (val - 1) << 2 | (k - 1) as u8);
                k
            }
        };
        n -= k;
    }
}
/// Reads one step of the sparse form: its bytes, registers and value.
fn step(b: &[u8]) -> Option<(usize, usize, u8)> {
    let x = *b.first()?;
    Some(match x >> 6 {
        0 => (1, (x & 63) as usize + 1, 0),
        1 => (2, (((x & 63) as usize) << 8 | *b.get(1)? as usize) + 1, 0),
        _ => (1, (x & 3) as usize + 1, (x >> 2 & 31) + 1),
    })
}
/// Calls `f` with the first register, the length and the value of every step of the sparse form.
fn steps(b: &[u8], mut f: impl FnMut(usize, usize, u8)) -> Res {
    let (mut p, mut i) = (HEAD, 0);
    while p < b.len() {
        let (n, len, val) = step(&b[p..]).filter(|s| i + s.1 <= REGS).ok_or(BAD)?;
        f(i, len, val);
        (p, i) = (p + n, i + len);
    }
    if i == REGS { Ok(()) } else { Err(BAD) }
}
wide! {
    /// Registers of six bits to registers of a byte.
    fn unfold(b: &[u8], raw: &mut Raw) {
        let (six, _) = b.as_chunks::<6>();
        for (o, x) in raw.as_chunks_mut::<8>().0.iter_mut().zip(six) {
            let x = u64::from_le_bytes([x[0], x[1], x[2], x[3], x[4], x[5], 0, 0]);
            let x = x & 0xff_ffff | (x & 0xffff_ff00_0000) << 8;
            let x = x & 0x0000_0fff_0000_0fff | (x & 0x00ff_f000_00ff_f000) << 4;
            let x = x & 0x003f_003f_003f_003f | (x & 0x0fc0_0fc0_0fc0_0fc0) << 2;
            *o = x.to_le_bytes();
        }
    }
    fn fold(raw: &Raw, b: &mut [u8]) {
        let (six, _) = b.as_chunks_mut::<6>();
        for (o, x) in six.iter_mut().zip(raw.as_chunks::<8>().0) {
            let x = u64::from_le_bytes(*x);
            let x = x & 0x003f_003f_003f_003f | (x & 0x3f00_3f00_3f00_3f00) >> 2;
            let x = x & 0x0000_0fff_0000_0fff | (x & 0x0fff_0000_0fff_0000) >> 4;
            let x = x & 0xff_ffff | (x & 0x00ff_ffff_0000_0000) >> 8;
            o.copy_from_slice(&x.to_le_bytes()[..6]);
        }
    }
    fn highest(d: &mut Raw, s: &Raw) { d.iter_mut().zip(s).for_each(|(d, s)| *d = (*d).max(*s)) }
}
/// Takes over every register that is higher than in `raw`.
fn merge(raw: &mut Raw, b: &[u8]) -> Res {
    if !is_dense(b) {
        return steps(b, |i, n, v| raw[i..i + n].iter_mut().for_each(|r| *r = (*r).max(v)));
    }
    let mut x = [0; REGS];
    unfold(&b[HEAD..], &mut x);
    highest(raw, &x);
    Ok(())
}
fn register(b: &[u8], i: usize) -> u8 {
    let (p, s) = (HEAD + i * 6 / 8, i * 6 % 8);
    let w = b[p] as u16 | (*b.get(p + 1).unwrap_or(&0) as u16) << 8;
    (w >> s & 63) as u8
}
fn to_dense(v: &mut Vec<u8>) -> Res {
    if !is_dense(v) {
        let mut raw = [0; REGS];
        merge(&mut raw, v)?;
        v.truncate(HEAD);
        v[4] = 0;
        v.resize(DENSE, 0);
        fold(&raw, &mut v[HEAD..]);
    }
    Ok(())
}
/// Raises one register. False: it was as high before.
fn raise(v: &mut Vec<u8>, i: usize, val: u8) -> Res<bool> {
    if !is_dense(v) && val <= SPARSE_MAX {
        // Where the step with this register is, and the one before it.
        let (mut p, mut at, mut before) = (HEAD, 0, HEAD);
        let (n, len, old) = loop {
            let s = step(&v[p..]).ok_or(BAD)?;
            if i < at + s.1 {
                break s;
            }
            before = p;
            (p, at) = (p + s.0, at + s.1);
        };
        if old >= val {
            return Ok(false);
        }
        let mut new = Vec::with_capacity(5);
        run(&mut new, i - at, old);
        run(&mut new, 1, val);
        run(&mut new, at + len - i - 1, old);
        if new.len() <= n || v.len() + new.len() - n <= config::HLL_SPARSE.size() {
            v.splice(p..p + n, new);
            // Joins steps with the same value around the change.
            let mut p = before;
            for _ in 0..5 {
                let Some((n, a, x)) = v.get(p..).and_then(step) else { break };
                match v.get(p + n..).and_then(step) {
                    Some((_, b, y)) if x > 0 && x == y && a + b <= 4 => {
                        v.remove(p);
                        v[p] = 0x80 | (x - 1) << 2 | (a + b - 1) as u8;
                    }
                    _ => p += n,
                }
            }
            return Ok(true);
        }
    }
    to_dense(v)?;
    if register(v, i) >= val {
        return Ok(false);
    }
    let (p, s) = (HEAD + i * 6 / 8, i * 6 % 8);
    v[p] = v[p] & !(63 << s) | val << s;
    if s > 2 {
        v[p + 1] = v[p + 1] & !(63 >> (8 - s)) | val >> (8 - s);
    }
    Ok(true)
}
type Histogram = [u32; 64];
fn histogram(raw: &Raw) -> Histogram {
    // Four tables, so that equal neighbours do not wait for each other.
    let mut t = [[0u32; 64]; 4];
    for x in raw.as_chunks::<4>().0 {
        (0..4).for_each(|k| t[k][x[k] as usize & 63] += 1);
    }
    std::array::from_fn(|i| t.iter().map(|t| t[i]).sum())
}
/// Otmar Ertl, "New cardinality estimation algorithms for HyperLogLog sketches".
fn estimate(h: &Histogram) -> u64 {
    let m = REGS as f64;
    let sigma = |mut x: f64| {
        if x == 1.0 {
            return f64::INFINITY;
        }
        let (mut y, mut z) = (1.0, x);
        loop {
            x *= x;
            let old = z;
            z += x * y;
            y += y;
            if old == z {
                return z;
            }
        }
    };
    let tau = |mut x: f64| {
        if x == 0.0 || x == 1.0 {
            return 0.0;
        }
        let (mut y, mut z) = (1.0, 1.0 - x);
        loop {
            x = x.sqrt();
            let old = z;
            y *= 0.5;
            z -= (1.0 - x) * (1.0 - x) * y;
            if old == z {
                return z / 3.0;
            }
        }
    };
    let mut z = m * tau((m - h[51] as f64) / m);
    for n in h[1..=50].iter().rev() {
        z = (z + *n as f64) * 0.5;
    }
    z += m * sigma(h[0] as f64 / m);
    #[allow(clippy::excessive_precision)]
    let a = 0.721347520444481703680;
    (a * m * m / z).round() as u64
}
fn size(b: &[u8]) -> Res<u64> {
    let mut h = [0; 64];
    if is_dense(b) {
        let mut raw = [0; REGS];
        unfold(&b[HEAD..], &mut raw);
        h = histogram(&raw);
    } else {
        steps(b, |_, n, v| h[v as usize] += n as u32)?;
    }
    Ok(estimate(&h))
}
/// The number that was counted last, when no register changed since.
fn known(b: &[u8]) -> Option<u64> {
    let n = u64::from_le_bytes(b[8..16].try_into().unwrap());
    (n >> 63 == 0).then_some(n)
}
fn forget(v: &mut [u8]) {
    v[15] |= 0x80;
}

fn pfadd(c: &mut Ctx, a: Args) -> Res {
    let hits: Vec<_> = a[2..].iter().map(|x| place(x)).collect();
    // Most elements of a full counter change nothing, and then it is not copied.
    let idle = c.text(a[1], |_, v| match v {
        None => Ok(false),
        Some(b) => check(b).map(|b| is_dense(b) && hits.iter().all(|h| register(b, h.0) >= h.1)),
    })??;
    let new = !idle
        && c.edit::<Text, _>(a[1], |_, t, e| -> Res<bool> {
            let mut v = if e.found { t.with(|b| b.to_vec()) } else { empty() };
            let mut new = !e.found;
            e.same = true;
            for (i, val) in &hits {
                new |= raise(&mut v, *i, *val)?;
            }
            (e.same, e.edited) = (!new, true);
            if new {
                forget(&mut v);
                *t = Text::new(&v);
            }
            Ok(new)
        })??;
    if new {
        c.changed(STRING, "pfadd", a[1]);
    }
    c.out.int(new as i64);
    Ok(())
}
fn pfcount(c: &mut Ctx, a: Args) -> Res {
    if a.len() > 2 {
        let mut raw = [0; REGS];
        for k in &a[1..] {
            c.text(k, |_, v| v.map_or(Ok(()), |b| merge(&mut raw, check(b)?)))??;
            worked(100);
        }
        c.out.int(estimate(&histogram(&raw)) as i64);
        return Ok(());
    }
    let held = c.held;
    let r = c.text(a[1], |_, v| -> Res<Result<u64, ()>> {
        let Some(b) = v else { return Ok(Ok(0)) };
        match known(check(b)?) {
            Some(n) => Ok(Ok(n)),
            // The locks of a transaction may not allow a change.
            None if held => size(b).map(Ok),
            None => Ok(Err(())),
        }
    })??;
    let n = match r {
        Ok(n) => n,
        Err(()) => {
            // Counts it once and keeps the number in the value, for all who ask next.
            let (s, at, k) = (c.s, c.at, c.key(a[1]));
            let r = locked(c.t, c.me.db, &k, |t, db| {
                db.update::<Text, _>(s, &mut t.l, &k, at, |v, e| -> Res<(u64, bool)> {
                    e.same = true;
                    if !e.found {
                        return Ok((0, false));
                    }
                    let mut b = v.with(|b| b.to_vec());
                    if let Some(n) = known(check(&b)?) {
                        return Ok((n, false));
                    }
                    let n = size(&b)?;
                    b[8..16].copy_from_slice(&n.to_le_bytes());
                    *v = Text::new(&b);
                    e.same = false;
                    Ok((n, true))
                })
            });
            let (n, new) = r.or(Err(WRONG_TYPE))??;
            if new {
                c.dirty += 1;
            }
            n
        }
    };
    c.out.int(n as i64);
    Ok(())
}
fn pfmerge(c: &mut Ctx, a: Args) -> Res {
    let (mut raw, mut dense) = ([0; REGS], false);
    for k in &a[1..] {
        c.text(k, |_, v| {
            v.map_or(Ok(()), |b| {
                dense |= is_dense(check(b)?);
                merge(&mut raw, b)
            })
        })??;
        worked(100);
    }
    let mut v = empty();
    if !dense && raw.iter().all(|r| *r <= SPARSE_MAX) {
        v.truncate(HEAD);
        let mut i = 0;
        while i < REGS {
            let n = raw[i..].iter().take_while(|r| **r == raw[i]).count();
            run(&mut v, n, raw[i]);
            i += n;
        }
        dense = v.len() > config::HLL_SPARSE.size();
    } else {
        dense = true;
    }
    if dense {
        v.truncate(HEAD);
        v[4] = 0;
        v.resize(DENSE, 0);
        fold(&raw, &mut v[HEAD..]);
    }
    forget(&mut v);
    let exp = c.expiry(a[1]).unwrap_or(0);
    c.set(a[1], &v, exp);
    c.changed(STRING, "pfadd", a[1]);
    c.out.ok();
    Ok(())
}
fn pfdebug(c: &mut Ctx, a: Args) -> Res {
    let r = c.look(a[2], |_, v| match v {
        None => Err("ERR The specified key does not exist".into()),
        Some(View::Str(b)) => check(b).map(|b| b.to_vec()),
        _ => Err(WRONG_TYPE),
    });
    let mut v = r?;
    let sparse = !is_dense(&v);
    match () {
        _ if is(a[1], "encoding") => c.out.status(if sparse { "sparse" } else { "dense" }),
        _ if is(a[1], "decode") => {
            if !sparse {
                return Err("ERR HLL encoding is not sparse".into());
            }
            let mut t = vec![];
            steps(&v, |_, n, x| {
                t.push(match x {
                    0 if n > 64 => format!("Z:{n}"),
                    0 => format!("z:{n}"),
                    _ => format!("v:{x},{n}"),
                })
            })?;
            c.out.text(&t.join(" "));
        }
        _ if is(a[1], "getreg") || is(a[1], "todense") => {
            to_dense(&mut v)?;
            if sparse {
                let exp = c.expiry(a[2]).unwrap_or(0);
                c.set(a[2], &v, exp);
                c.dirty += 1;
            }
            if is(a[1], "todense") {
                c.out.int(sparse as i64);
            } else {
                c.out.array(REGS);
                (0..REGS).for_each(|i| c.out.int(register(&v, i) as i64));
            }
        }
        _ => return Err(format!("ERR Unknown PFDEBUG subcommand '{}'", crate::text::lossy(a[1])).into()),
    }
    Ok(())
}
fn selftest(r: &mut Rng) -> Res {
    let (mut raw, mut back) = ([0; REGS], [0; REGS]);
    let mut dense = vec![0; DENSE];
    for _ in 0..1000 {
        raw.iter_mut().for_each(|x| *x = r.below(64) as u8);
        fold(&raw, &mut dense[HEAD..]);
        unfold(&dense[HEAD..], &mut back);
        for i in [0, r.below(REGS as u64) as usize, REGS - 1] {
            if raw != back || register(&dense, i) != raw[i] {
                return Err(format!("ERR TESTFAILED Register {i} should be {} but is {}", raw[i], back[i]).into());
            }
        }
    }
    let (mut a, mut b) = (empty(), empty());
    to_dense(&mut a)?;
    let (seed, mut stop) = (r.below(u64::MAX), 1);
    for i in 1..=1_000_000u64 {
        let (at, val) = place(&(i ^ seed).to_le_bytes());
        raise(&mut a, at, val)?;
        raise(&mut b, at, val)?;
        if i == stop {
            if i < config::HLL_SPARSE.size() as u64 / 2 && is_dense(&b) {
                return Err("ERR TESTFAILED sparse encoding not used".into());
            }
            let n = size(&a)?;
            if n != size(&b)? {
                return Err("ERR TESTFAILED dense/sparse disagree".into());
            }
            let most = if i == 10 { 1.0 } else { (1.04 / 128.0 * 6.0 * i as f64).ceil() };
            if n.abs_diff(i) as f64 > most {
                return Err(format!("ERR TESTFAILED Too big error. card:{i} abserr:{}", n.abs_diff(i)).into());
            }
            stop *= 10;
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_check_of_the_server_passes() {
        config::HLL_SPARSE.put(3000);
        selftest(&mut Rng::new(1)).map_err(|e| e.0).unwrap();
    }
    #[test]
    fn the_sparse_form_holds_what_was_put_in() {
        config::HLL_SPARSE.put(3000);
        let (mut r, mut v, mut m) = (Rng::new(2), empty(), [0u8; REGS]);
        for n in 0..1200 {
            // Few registers next to each other, so that steps are divided and joined.
            let i = (r.below(20) * 700 + r.below(9)) as usize;
            let x = r.below(6) as u8 + 1;
            let new = raise(&mut v, i, x).map_err(|e| e.0).unwrap();
            assert_eq!(new, x > m[i], "{n}");
            m[i] = m[i].max(x);
            let mut raw = [0; REGS];
            merge(&mut raw, &v).map_err(|e| e.0).unwrap();
            assert!(raw == m && !is_dense(&v));
        }
    }
    #[test]
    fn damaged_values_are_refused() {
        let mut r = Rng::new(9);
        for _ in 0..20_000 {
            let mut v = empty();
            for _ in 0..r.below(30) {
                let _ = raise(&mut v, r.below(REGS as u64) as usize, r.below(32) as u8 + 1);
            }
            let p = HEAD + r.below((v.len() - HEAD) as u64) as usize;
            v[p] = r.below(256) as u8;
            let _ = (size(&v), raise(&mut v, r.below(REGS as u64) as usize, 40));
        }
    }
}
