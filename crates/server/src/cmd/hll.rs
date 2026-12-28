//! HyperLogLog: counts different elements in at most 12 KB. The bytes are those of Redis and Valkey. One that came from
//! Garnet has a mark: its elements are placed as Garnet does it, or each one would count again.
use super::{List, is};
use crate::config;
use crate::exec::{Args, Ctx, Fail, Res, WRONG_TYPE, locked};
use crate::notify::STRING;
use densor_store::bytes::Rng;
use densor_store::epoch::worked;
use densor_store::value::{Text, View};
use std::borrow::Cow;
use std::sync::atomic::{AtomicBool, Ordering::Relaxed};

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
/// The mark, in a place of the head that nobody uses.
const GARNET: u8 = b'G';
/// New ones get the mark too as soon as one was seen, so that all can be added up.
static MARKS: AtomicBool = AtomicBool::new(false);

/// Register and value that an element stands for.
fn place(b: &[u8], garnet: bool) -> (usize, u8) {
    const M: u64 = 0xc6a4_a793_5bd1_e995;
    let mut h = if garnet { 0 } else { 0xadc8_3b19u64 } ^ (b.len() as u64).wrapping_mul(M);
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
    let zeros = if garnet { h.leading_zeros().min(50) } else { (h >> 14 | 1 << 50).trailing_zeros() };
    (h as usize % REGS, zeros as u8 + 1)
}
pub fn is_one(b: &[u8]) -> bool {
    b.len() >= HEAD && b.starts_with(b"HYLL")
}
/// Looks for the mark in a value that comes from a file or another server.
pub fn seen(b: &[u8]) {
    if is_one(b) && b[5] == GARNET {
        MARKS.store(true, Relaxed);
    }
}
/// From now on new ones get the mark.
pub fn as_garnet() {
    MARKS.store(true, Relaxed);
}
fn is_garnet(b: &[u8]) -> bool {
    let yes = b[5] == GARNET;
    if yes && !MARKS.load(Relaxed) {
        MARKS.store(true, Relaxed);
    }
    yes
}
/// All that are added up have to place their elements in the same way.
fn same(way: &mut Option<bool>, b: &[u8]) -> Res {
    let x = is_garnet(b);
    if way.is_some_and(|w| w != x) {
        return Err(
            "ERR One of these HyperLogLogs came from Garnet, which counts in another way, and one did not".into()
        );
    }
    *way = Some(x);
    Ok(())
}
/// One in the form of Garnet, as it is kept here. None: this is something else.
pub fn from_garnet(b: &[u8]) -> Option<Vec<u8>> {
    if b.len() < HEAD + 2 || &b[4..8] != b"LLYH" {
        return None;
    }
    let (mut raw, mut i) = ([0; REGS], 0);
    match b[3] {
        // Runs of registers without a value, and single ones with one less than theirs.
        0 => {
            for x in b.get(HEAD + 2..)?.get(..u16::from_le_bytes([b[HEAD], b[HEAD + 1]]) as usize)? {
                if x & 0x80 != 0 {
                    i += (x & 0x7f) as usize + 1;
                } else {
                    *raw.get_mut(i).filter(|_| *x < 51)? = x + 1;
                    i += 1;
                }
            }
            if i != REGS {
                return None;
            }
        }
        1 if b.len() == DENSE => unfold(&b[HEAD..], &mut raw),
        _ => return None,
    }
    let mut v = build(&raw, b[3] == 1);
    v[5] = GARNET;
    v[8..HEAD].copy_from_slice(&b[8..HEAD]);
    Some(v)
}
/// What another server gets instead of this text, if it is a HyperLogLog that needs another form there. Err: it would
/// count wrong with it.
pub fn leave(b: &[u8], garnet: bool) -> Result<Option<Vec<u8>>, String> {
    if check(b).is_err() || is_garnet(b) == garnet && !garnet {
        return Ok(None);
    }
    if !garnet || !is_garnet(b) {
        let [here, there] = if garnet { ["Redis", "Garnet"] } else { ["Garnet", "Redis"] };
        return Err(format!("it is a HyperLogLog that counts as {here} does, and {there} counts in another way"));
    }
    let mut v = b.to_vec();
    to_dense(&mut v).map_err(|e| e.0.to_string())?;
    v[..8].copy_from_slice(b"\0\0\0\x01LLYH");
    Ok(Some(v))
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
/// The value with these registers, without a number.
fn build(raw: &Raw, mut dense: bool) -> Vec<u8> {
    let mut v = empty();
    v.truncate(HEAD);
    if !dense && raw.iter().all(|r| *r <= SPARSE_MAX) {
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
        fold(raw, &mut v[HEAD..]);
    }
    forget(&mut v);
    v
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
    // Most elements of a full counter change nothing, and then it is not copied.
    let (idle, garnet, hits) = c.text(a[1], |_, v| -> Res<_> {
        let garnet = v.map_or(Ok(MARKS.load(Relaxed)), |b| check(b).map(is_garnet))?;
        let hits: Vec<_> = a[2..].iter().map(|x| place(x, garnet)).collect();
        Ok((v.is_some_and(|b| is_dense(b) && hits.iter().all(|h| register(b, h.0) >= h.1)), garnet, hits))
    })??;
    let mut first = None;
    let new = !idle
        && c.edit::<Text, _>(a[1], |_, t, e| -> Res<bool> {
            let mut v = if e.found { t.with(|b| b.to_vec()) } else { empty() };
            let mut new = !e.found;
            if new && garnet {
                v[5] = GARNET;
            }
            e.same = true;
            for (i, val) in &hits {
                new |= raise(&mut v, *i, *val)?;
            }
            (e.same, e.edited) = (!new, true);
            if new {
                forget(&mut v);
                *t = Text::new(&v);
                first = (garnet && !e.found).then_some(v);
            }
            Ok(new)
        })??;
    if let Some(v) = first {
        // Another server may not know about the mark yet.
        c.send(&[b"SET", a[1], &v]);
    }
    if new {
        c.changed(STRING, "pfadd", a[1]);
    }
    c.out.int(new as i64);
    Ok(())
}
fn pfcount(c: &mut Ctx, a: Args) -> Res {
    if a.len() > 2 {
        let (mut raw, mut way) = ([0; REGS], None);
        for k in &a[1..] {
            c.text(k, |_, v| v.map_or(Ok(()), |b| same(&mut way, check(b)?).and_then(|()| merge(&mut raw, b))))??;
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
    let (mut raw, mut dense, mut way) = ([0; REGS], false, None);
    for k in &a[1..] {
        c.text(k, |_, v| {
            v.map_or(Ok(()), |b| {
                dense |= is_dense(check(b)?);
                same(&mut way, b)?;
                merge(&mut raw, b)
            })
        })??;
        worked(100);
    }
    let mut v = build(&raw, dense);
    if way.unwrap_or_else(|| MARKS.load(Relaxed)) {
        v[5] = GARNET;
        if way.is_none() {
            c.send(&[b"SET", a[1], &v]);
        }
    }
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
        let (at, val) = place(&(i ^ seed).to_le_bytes(), false);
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
    /// Registers that Garnet 2.2.15 has after PFADD of these.
    #[test]
    fn elements_have_the_places_of_garnet() {
        let there = [("a", 11025, 6), ("Jakarta", 9264, 1), ("0812345678", 10213, 1)];
        let mut l = there.map(|x| place(x.0.as_bytes(), true));
        l.sort();
        assert_eq!(l, [(9264, 1), (10213, 1), (11025, 6)]);
        assert_eq!(place(b"a", true), (11025, 6));
        // The same registers in its sparse form.
        let mut b = b"\0\0\0\0LLYH\0\0\0\0\0\0\0\x80\x86\0".to_vec();
        for (x, n) in [(0xff, 72), (0xaf, 1), (0, 1), (0xce, 1), (0xff, 6), (0xe4, 1), (0, 1), (0x99, 1), (0xff, 6)] {
            b.resize(b.len() + n, x);
        }
        b.extend([0x90, 5, 0xed]);
        b.resize(b.len() + 41, 0xff);
        b.resize(274, 0);
        config::HLL_SPARSE.put(3000);
        let mut raw = [0; REGS];
        merge(&mut raw, &from_garnet(&b).unwrap()).map_err(|e| e.0).unwrap();
        let some: Vec<_> = raw.iter().enumerate().filter(|x| *x.1 > 0).map(|(i, x)| (i, *x)).collect();
        assert_eq!(some, l);
        // It goes back in the other form, and comes from there as the same.
        let back = leave(&from_garnet(&b).unwrap(), true).unwrap().unwrap();
        assert!(back.len() == 12304 && back.starts_with(b"\0\0\0\x01LLYH"));
        let mut again = [0; REGS];
        merge(&mut again, &from_garnet(&back).unwrap()).map_err(|e| e.0).unwrap();
        assert!(raw == again);
        b[HEAD] -= 1;
        assert!(from_garnet(&b).is_none(), "a register is missing");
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
