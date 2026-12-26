//! Strings.
use super::{List, is};
use crate::config;
use crate::exec::{Args, Ctx, NOT_FLOAT, NOT_INT, Res, SYNTAX};
use crate::notify::{GENERIC, STRING};
use crate::text;
use densor_store::bytes::IntText;
use densor_store::value::Text;

pub const LIST: List = &[
    ("get", get),
    ("set", set),
    ("setnx", |c, a| {
        let done = store(c, a[1], a[2], Expiry::None, If::Absent, false)?;
        c.out.int(done as i64);
        Ok(())
    }),
    ("setex", |c, a| set_for(c, a, 1000)),
    ("psetex", |c, a| set_for(c, a, 1)),
    ("getex", getex),
    ("getdel", |c, a| {
        reply_get(c, a[1])?;
        if c.remove(a[1]) {
            c.changed(GENERIC, "del", a[1]);
            c.send(&[b"DEL", a[1]]);
        }
        Ok(())
    }),
    ("getset", |c, a| {
        reply_get(c, a[1])?;
        c.set(a[1], a[2], 0);
        c.changed(STRING, "set", a[1]);
        c.send(&[b"SET", a[1], a[2]]);
        Ok(())
    }),
    ("setrange", setrange),
    ("getrange", getrange),
    ("substr", getrange),
    ("mget", mget),
    ("mset", |c, a| {
        many(c, a, false)?;
        c.out.ok();
        Ok(())
    }),
    ("msetnx", |c, a| {
        let done = many(c, a, true)?;
        c.out.int(done as i64);
        Ok(())
    }),
    ("incr", |c, a| add(c, a[1], 1)),
    ("decr", |c, a| add(c, a[1], -1)),
    ("incrby", |c, a| add(c, a[1], text::int(a[2]).ok_or(NOT_INT)?)),
    ("decrby", |c, a| {
        let n = text::int(a[2]).ok_or(NOT_INT)?;
        add(c, a[1], n.checked_neg().ok_or("ERR decrement would overflow")?)
    }),
    ("incrbyfloat", incrbyfloat),
    ("append", append),
    ("strlen", |c, a| c.text(a[1], |o, v| o.count(v.map_or(0, |v| v.len())))),
    ("lcs", lcs),
];

fn get(c: &mut Ctx, a: Args) -> Res {
    if !c.held {
        let k = c.key(a[1]);
        if c.db.text_into(c.s, &k, c.at, &mut c.out.b, bulk_head) {
            c.out.raw(b"\r\n");
            c.t.st.hits.add(1);
            return Ok(());
        }
    }
    reply_get(c, a[1])
}
#[inline(always)]
fn bulk_head(o: &mut Vec<u8>, n: usize) {
    o.push(b'$');
    o.extend_from_slice(&IntText::new(n as i64));
    o.extend_from_slice(b"\r\n");
}
fn reply_get(c: &mut Ctx, key: &[u8]) -> Res {
    c.text(key, |o, v| match v {
        Some(v) => o.bulk(v),
        None => o.nil(),
    })
}
fn mget(c: &mut Ctx, a: Args) -> Res {
    c.out.array(a.len() - 1);
    for k in &a[1..] {
        c.look(k, |o, v| match v {
            Some(densor_store::value::View::Str(v)) => o.bulk(v),
            _ => o.nil(),
        });
    }
    Ok(())
}

#[derive(Clone, Copy, PartialEq)]
enum If<'a> {
    Always,
    Absent,
    Present,
    /// The value is this one.
    Is(&'a [u8]),
}
#[derive(Clone, Copy, PartialEq)]
enum Expiry {
    None,
    Keep,
    At(u64),
}
fn size_ok(n: usize) -> Res {
    if n > config::MAX_BULK.size() {
        return Err("ERR string exceeds maximum allowed size (proto-max-bulk-len)".into());
    }
    Ok(())
}
/// The moment an expiry of a command means. `unit`: milliseconds in it.
fn expiry(c: &Ctx, b: &[u8], unit: i64, from_now: bool) -> Res<u64> {
    let v = text::int(b).ok_or(NOT_INT)?;
    let at = (v > 0).then(|| v.checked_mul(unit)).flatten();
    let at = at.and_then(|v| if from_now { v.checked_add(c.now as i64) } else { Some(v) });
    at.map(|v| v as u64).ok_or_else(|| format!("ERR invalid expire time in '{}' command", c.cmd.name).into())
}
/// Stores a string. False: the condition does not hold.
fn store(c: &mut Ctx, key: &[u8], val: &[u8], exp: Expiry, cond: If, quiet: bool) -> Res<bool> {
    let ok = match cond {
        If::Always => true,
        If::Absent => !c.exists(key),
        If::Present => c.exists(key),
        If::Is(want) => c.text(key, |_, v| v == Some(want))?,
    };
    if !ok {
        return Ok(false);
    }
    let at = match exp {
        Expiry::None => 0,
        Expiry::Keep => c.expiry(key).unwrap_or(0),
        Expiry::At(t) => t,
    };
    c.set(key, val, at);
    c.changed(STRING, "set", key);
    if let Expiry::At(t) = exp {
        c.event(GENERIC, "expire", key);
        c.send(&[b"SET", key, val, b"PXAT", &IntText::new(t as i64)]);
    } else if !quiet {
        if exp == Expiry::Keep { c.send(&[b"SET", key, val, b"KEEPTTL"]) } else { c.send(&[b"SET", key, val]) }
    }
    Ok(true)
}
fn set(c: &mut Ctx, a: Args) -> Res {
    let (key, val) = (a[1], a[2]);
    if a.len() == 3 {
        c.set(key, val, 0);
        c.changed(STRING, "set", key);
        c.out.ok();
        return Ok(());
    }
    let (mut exp, mut cond, mut old, mut i) = (Expiry::None, If::Always, false, 3);
    let mut time = None;
    while i < a.len() {
        let (w, next) = (a[i], a.get(i + 1).copied());
        let free = exp == Expiry::None && time.is_none();
        match next {
            _ if is(w, "nx") && cond == If::Always => cond = If::Absent,
            _ if is(w, "xx") && cond == If::Always => cond = If::Present,
            _ if is(w, "get") => old = true,
            _ if is(w, "keepttl") && free => exp = Expiry::Keep,
            Some(n) if is(w, "ifeq") && cond == If::Always => {
                cond = If::Is(n);
                i += 1;
            }
            Some(n) if free && ["ex", "px", "exat", "pxat"].iter().any(|x| is(w, x)) => {
                let secs = !matches!(w[0], b'p' | b'P');
                time = Some((n, if secs { 1000 } else { 1 }, w.len() == 2));
                i += 1;
            }
            _ => return Err(SYNTAX),
        }
        i += 1;
    }
    if let Some((n, unit, from_now)) = time {
        exp = Expiry::At(expiry(c, n, unit, from_now)?);
    }
    if old {
        reply_get(c, key)?;
    }
    let done = store(c, key, val, exp, cond, false)?;
    match (old, done) {
        (true, _) => {}
        (_, true) => c.out.ok(),
        _ => c.out.nil(),
    }
    Ok(())
}
fn set_for(c: &mut Ctx, a: Args, unit: i64) -> Res {
    let at = expiry(c, a[2], unit, true)?;
    store(c, a[1], a[3], Expiry::At(at), If::Always, false)?;
    c.out.ok();
    Ok(())
}
fn getex(c: &mut Ctx, a: Args) -> Res {
    let mut time = None;
    match a.len() {
        2 => {}
        3 if is(a[2], "persist") => time = Some(0),
        4 if ["ex", "px", "exat", "pxat"].iter().any(|x| is(a[2], x)) => {
            let secs = !matches!(a[2][0], b'p' | b'P');
            time = Some(expiry(c, a[3], if secs { 1000 } else { 1 }, a[2].len() == 2)?);
        }
        _ => return Err(SYNTAX),
    }
    reply_get(c, a[1])?;
    let Some(was) = c.expiry(a[1]) else { return Ok(()) };
    match time {
        Some(0) if was != 0 => {
            c.set_expiry(a[1], 0);
            c.changed(GENERIC, "persist", a[1]);
            c.send(&[b"PERSIST", a[1]]);
        }
        Some(at) if at > 0 => super::keys::expire_at(c, a[1], at),
        _ => {}
    }
    Ok(())
}
fn many(c: &mut Ctx, a: Args, only_new: bool) -> Res<bool> {
    if a.len().is_multiple_of(2) {
        return Err(crate::exec::wrong_arity(c.cmd).into());
    }
    if only_new && a[1..].iter().step_by(2).any(|k| c.exists(k)) {
        return Ok(false);
    }
    for p in a[1..].chunks(2) {
        c.set(p[0], p[1], 0);
        c.changed(STRING, "set", p[0]);
    }
    Ok(true)
}
fn add(c: &mut Ctx, key: &[u8], by: i64) -> Res {
    let r = c.edit::<Text, _>(key, |o, t, e| -> Res {
        let old = if e.found { t.with(text::int).ok_or(NOT_INT)? } else { 0 };
        let Some(new) = old.checked_add(by) else {
            return Err("ERR increment or decrement would overflow".into());
        };
        *t = Text::new(&IntText::new(new));
        o.int(new);
        Ok(())
    })?;
    if r.is_ok() {
        c.changed(STRING, "incrby", key);
    }
    r
}
fn incrbyfloat(c: &mut Ctx, a: Args) -> Res {
    let r = c.edit::<Text, _>(a[1], |o, t, e| -> Res<Vec<u8>> {
        let old = if e.found { t.with(|b| b.to_vec()) } else { b"0".to_vec() };
        if text::float(&old).is_none() || text::float(a[2]).is_none() {
            return Err(NOT_FLOAT);
        }
        let new = text::add(&old, a[2]).ok_or("ERR increment would produce NaN or Infinity")?;
        *t = Text::new(&new);
        o.bulk(&new);
        Ok(new)
    })?;
    let new = r?;
    c.changed(STRING, "incrbyfloat", a[1]);
    c.send(&[b"SET", a[1], &new, b"KEEPTTL"]);
    Ok(())
}
fn append(c: &mut Ctx, a: Args) -> Res {
    let r = c.edit::<Text, _>(a[1], |o, t, _| -> Res {
        size_ok(t.len() + a[2].len())?;
        t.push(a[2]);
        o.count(t.len());
        Ok(())
    })?;
    r?;
    c.changed(STRING, "append", a[1]);
    Ok(())
}
fn setrange(c: &mut Ctx, a: Args) -> Res {
    let at = text::int(a[2]).ok_or(NOT_INT)?;
    if at < 0 {
        return Err("ERR offset is out of range".into());
    }
    let r = c.edit::<Text, _>(a[1], |o, t, e| -> Res<bool> {
        if a[3].is_empty() {
            e.same = true;
            o.count(t.len());
            return Ok(false);
        }
        size_ok((at as usize).saturating_add(a[3].len()))?;
        t.write(at as usize, a[3]);
        o.count(t.len());
        Ok(true)
    })?;
    if r? {
        c.changed(STRING, "setrange", a[1]);
    }
    Ok(())
}
/// Turns a range with negative places into one from the start. None: nothing is in it.
pub fn span(from: i64, to: i64, len: usize) -> Option<(usize, usize)> {
    let n = len as i64;
    let from = if from < 0 { (from + n).max(0) } else { from };
    let to = if to < 0 { (to + n).max(-1) } else { to.min(n - 1) };
    (from <= to && from < n).then_some((from as usize, to as usize))
}
fn getrange(c: &mut Ctx, a: Args) -> Res {
    let (from, to) = (text::int(a[2]).ok_or(NOT_INT)?, text::int(a[3]).ok_or(NOT_INT)?);
    c.text(a[1], |o, v| {
        let v = v.unwrap_or(b"");
        // Both ends counted from behind, in the wrong order.
        let odd = from < 0 && to < 0 && from > to;
        let to = if to < 0 { (to + v.len() as i64).max(0) } else { to };
        match span(from, to, v.len()) {
            Some((f, t)) if !odd => o.bulk(&v[f..=t]),
            _ => o.bulk(b""),
        }
    })
}
fn lcs(c: &mut Ctx, a: Args) -> Res {
    let (mut len, mut idx, mut with_len, mut least, mut i) = (false, false, false, 0i64, 3);
    while i < a.len() {
        match () {
            _ if is(a[i], "len") => len = true,
            _ if is(a[i], "idx") => idx = true,
            _ if is(a[i], "withmatchlen") => with_len = true,
            _ if is(a[i], "minmatchlen") && i + 1 < a.len() => {
                least = text::int(a[i + 1]).ok_or(NOT_INT)?.max(0);
                i += 1;
            }
            _ => return Err(SYNTAX),
        }
        i += 1;
    }
    if len && idx {
        return Err("ERR If you want both the length and indexes, please just use IDX.".into());
    }
    let wrong = "ERR The specified keys must contain string values";
    let mut take = |k: &[u8]| c.text(k, |_, v| v.unwrap_or(b"").to_vec()).map_err(|_| wrong);
    let (x, y) = (take(a[1])?, take(a[2])?);
    let (n, m) = (x.len(), y.len());
    if (n + 1).checked_mul(m + 1).is_none_or(|c| c > (512 << 20)) {
        return Err("ERR Insufficient memory, transient memory for LCS exceeds proto-max-bulk-len".into());
    }
    let mut best = vec![0u32; (n + 1) * (m + 1)];
    let at = |i: usize, j: usize| i * (m + 1) + j;
    for i in 1..=n {
        for j in 1..=m {
            best[at(i, j)] = if x[i - 1] == y[j - 1] {
                best[at(i - 1, j - 1)] + 1
            } else {
                best[at(i - 1, j)].max(best[at(i, j - 1)])
            };
        }
    }
    let total = best[at(n, m)] as usize;
    if len {
        c.out.count(total);
        return Ok(());
    }
    let (mut i, mut j, mut text, mut ranges) = (n, m, vec![], vec![]);
    let mut open: Option<(usize, usize, usize, usize)> = None;
    while i > 0 && j > 0 {
        let mut end = false;
        if x[i - 1] == y[j - 1] {
            text.push(x[i - 1]);
            match &mut open {
                Some(r) if r.0 == i && r.2 == j => (r.0, r.2) = (i - 1, j - 1),
                _ => {
                    ranges.extend(open.take());
                    open = Some((i - 1, i - 1, j - 1, j - 1));
                }
            }
            (i, j) = (i - 1, j - 1);
            end |= i == 0 || j == 0;
        } else {
            if best[at(i - 1, j)] > best[at(i, j - 1)] {
                i -= 1
            } else {
                j -= 1
            }
            end = true;
        }
        if end {
            ranges.extend(open.take());
        }
    }
    if !idx {
        text.reverse();
        c.out.bulk(&text);
        return Ok(());
    }
    ranges.retain(|r| (r.1 - r.0 + 1) as i64 >= least);
    c.out.map(2);
    c.out.text("matches");
    c.out.array(ranges.len());
    for (a0, a1, b0, b1) in ranges {
        c.out.array(if with_len { 3 } else { 2 });
        for (p, q) in [(a0, a1), (b0, b1)] {
            c.out.array(2);
            c.out.count(p);
            c.out.count(q);
        }
        if with_len {
            c.out.count(a1 - a0 + 1);
        }
    }
    c.out.text("len");
    c.out.count(total);
    Ok(())
}
