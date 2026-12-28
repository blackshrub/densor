//! Strings.
use super::keys::end_now;
use super::{List, Time, is};
use crate::config;
use crate::exec::{Args, Ctx, NOT_FLOAT, NOT_INT, Res, SYNTAX};
use crate::notify::{GENERIC, STRING};
use crate::text;
use densor_store::bytes::IntText;
use densor_store::epoch::worked;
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
    ("delifeq", |c, a| delete_if(c, a[1], |v| v == a[2])),
    ("delex", |c, a| match () {
        _ if is(a[2], "ifeq") => delete_if(c, a[1], |v| v == a[3]),
        _ if is(a[2], "ifne") => delete_if(c, a[1], |v| v != a[3]),
        _ => Err(SYNTAX),
    }),
    ("msetex", msetex),
    ("increx", increx),
];
/// Deletes a string if its value passes a test, as the end of a lock or a lease needs it.
fn delete_if(c: &mut Ctx, key: &[u8], f: impl FnOnce(&[u8]) -> bool) -> Res {
    let hit = c.text(key, |_, v| v.is_some_and(f))?;
    if hit {
        c.remove(key);
        c.changed(GENERIC, "del", key);
        c.send(&[b"DEL", key]);
    }
    c.out.int(hit as i64);
    Ok(())
}
/// MSETEX count key value ... [NX|XX] [EX s|PX ms|EXAT s|PXAT ms|KEEPTTL]
fn msetex(c: &mut Ctx, a: Args) -> Res {
    let bad = "ERR invalid numkeys value or out of range";
    let n = text::int(a[1]).filter(|n| (1..=i32::MAX as i64).contains(n)).ok_or(bad)? as usize;
    let from = 2 + 2 * n;
    if from > a.len() {
        return Err(SYNTAX);
    }
    let (mut cond, mut keep, mut time, mut i) = (None, false, Time::default(), from);
    while i < a.len() {
        match () {
            _ if is(a[i], "nx") && cond != Some(true) => cond = Some(false),
            _ if is(a[i], "xx") && cond != Some(false) => cond = Some(true),
            _ if is(a[i], "keepttl") && time.none() => keep = true,
            _ if !keep && time.take(a, &mut i) => {}
            _ => return Err(SYNTAX),
        }
        i += 1;
    }
    let exp = Expiry::new(c, &time, keep)?;
    if let Some(there) = cond
        && a[2..from].iter().step_by(2).any(|k| c.exists(k) != there)
    {
        c.out.int(0);
        return Ok(());
    }
    for p in a[2..from].chunks(2) {
        let at = match exp {
            Expiry::None => 0,
            Expiry::Keep => c.expiry(p[0]).unwrap_or(0),
            Expiry::At(t) => t,
        };
        c.set(p[0], p[1], at);
        c.changed(STRING, "set", p[0]);
        worked(4);
        if let Expiry::At(_) = exp {
            c.event(GENERIC, "expire", p[0]);
        }
    }
    if let Expiry::At(t) = exp
        && !time.exact()
    {
        let t = IntText::new(t as i64);
        let mut v = a[..from].to_vec();
        v.extend([b"PXAT" as &[u8], &t]);
        c.send(&v);
    }
    c.out.int(1);
    Ok(())
}
/// INCREX key [NX|XX] [EX s|PX ms|EXAT s|PXAT ms|PERSIST] [ENX] [BYINT n|BYFLOAT f] [LBOUND l] [UBOUND u] [SATURATE]
fn increx(c: &mut Ctx, a: Args) -> Res {
    let (mut cond, mut persist, mut time, mut keep_time, mut full) = (None, false, Time::default(), false, false);
    let (mut by, mut low, mut high): (Option<(&[u8], bool)>, Option<&[u8]>, Option<&[u8]>) = (None, None, None);
    let mut i = 2;
    while i < a.len() {
        let (w, next) = (a[i], a.get(i + 1));
        let mut two = true;
        match next {
            _ if cond.is_none() && (is(w, "nx") || is(w, "xx")) => (cond, two) = (Some(is(w, "xx")), false),
            _ if time.none() && !persist && is(w, "persist") => (persist, two) = (true, false),
            _ if is(w, "enx") => (keep_time, two) = (true, false),
            _ if is(w, "saturate") => (full, two) = (true, false),
            Some(n) if by.is_none() && (is(w, "byint") || is(w, "byfloat")) => by = Some((n, w.len() == 7)),
            Some(n) if low.is_none() && is(w, "lbound") => low = Some(n),
            Some(n) if high.is_none() && is(w, "ubound") => high = Some(n),
            // Here an option may come only once.
            _ if time.none() && !persist && time.take(a, &mut i) => two = false,
            _ => return Err(SYNTAX),
        }
        i += 1 + two as usize;
    }
    let mut at = match time.parts() {
        Some((n, unit, from_now)) => Some(expiry(c, n, unit, from_now)?),
        None => persist.then_some(0),
    };
    let (by, float) = by.unwrap_or((b"1", false));
    let (kind, by_kind) = if float {
        ("is not a valid float", "ERR Increment is not a valid float")
    } else {
        ("is not an integer or out of range", "ERR Increment is not an integer or out of range")
    };
    let number = |b: &[u8]| if float { text::float(b) } else { text::int(b).map(|n| n as f64) };
    if number(by).ok_or(by_kind)?.is_infinite() {
        return Err("ERR BYFLOAT increment cannot be Infinity".into());
    }
    for (name, v) in [("LBOUND", low), ("UBOUND", high)] {
        if v.is_some_and(|v| number(v).is_none()) {
            return Err(format!("ERR {name} {kind}").into());
        }
    }
    // Whole numbers are compared as such: a float does not hold all of them.
    let less = |x: &[u8], y: &[u8]| match float {
        true => text::float(x) < text::float(y),
        false => text::int(x) < text::int(y),
    };
    if let (Some(l), Some(h)) = (low, high)
        && less(h, l)
    {
        return Err("ERR LBOUND can't be greater than UBOUND".into());
    }
    if keep_time && at.is_none_or(|t| t == 0) {
        return Err("ERR ENX flag requires an expiration".into());
    }
    let old = c.text(a[1], |_, v| v.map(|v| v.to_vec()))?;
    let reply = |c: &mut Ctx, new: &[u8], step: &[u8]| {
        c.out.array(2);
        for v in [new, step] {
            if float { c.out.precise(v) } else { c.out.int(text::int(v).unwrap_or(0)) }
        }
        Ok(())
    };
    let was = old.as_deref().unwrap_or(b"0");
    match number(was) {
        None => return Err(if float { NOT_FLOAT } else { NOT_INT }),
        Some(v) if v.is_infinite() => return Err("ERR value cannot be Infinity".into()),
        _ => {}
    }
    if cond.is_some_and(|there| old.is_some() != there) {
        return reply(c, was, b"0");
    }
    let minus = |b: &[u8]| match b.strip_prefix(b"-") {
        Some(b) => b.to_vec(),
        None => [b"-", b.strip_prefix(b"+").unwrap_or(b)].concat(),
    };
    let sum = |x: &[u8], y: &[u8]| match float {
        true => text::add(x, y),
        false => text::int(x)?.checked_add(text::int(y)?).map(|n| IntText::new(n).to_vec()),
    };
    let new = sum(was, by);
    // Which bound the sum breaks: true for the upper one.
    let broken = match &new {
        None => Some(!by.starts_with(b"-")),
        Some(n) if high.is_some_and(|h| less(h, n)) => Some(true),
        Some(n) if low.is_some_and(|l| less(n, l)) => Some(false),
        _ => None,
    };
    let new = match broken {
        None => new.unwrap(),
        Some(_) if !full => return reply(c, was, b"0"),
        Some(up) => match if up { high } else { low } {
            Some(b) if float => text::add(b, b"0").ok_or("ERR applied increment would be Infinity")?,
            Some(b) => IntText::new(text::int(b).unwrap()).to_vec(),
            None if float => return Err("ERR applied increment would be Infinity".into()),
            None => IntText::new(if up { i64::MAX } else { i64::MIN }).to_vec(),
        },
    };
    let step = if float {
        text::add(&new, &minus(was)).ok_or("ERR applied increment would be Infinity")?
    } else {
        let (n, w) = (text::int(&new).unwrap(), text::int(was).unwrap());
        IntText::new(n.checked_sub(w).ok_or("ERR applied increment would overflow")?).to_vec()
    };
    let had = c.expiry(a[1]).unwrap_or(0);
    if keep_time && had != 0 {
        at = None;
    }
    if at.is_some_and(|t| t != 0 && t <= c.now) {
        if old.is_some() {
            c.remove(a[1]);
            c.changed(GENERIC, "del", a[1]);
            c.send(&[b"DEL", a[1]]);
        }
        return reply(c, &new, &step);
    }
    c.set(a[1], &new, at.unwrap_or(had));
    c.changed(STRING, if float { "incrbyfloat" } else { "incrby" }, a[1]);
    match at {
        Some(0) => {
            if had != 0 {
                c.event(GENERIC, "persist", a[1]);
            }
            c.send(&[b"SET", a[1], &new]);
        }
        Some(t) => {
            c.event(GENERIC, "expire", a[1]);
            c.send(&[b"SET", a[1], &new, b"PXAT", &IntText::new(t as i64)]);
        }
        None => c.send(&[b"SET", a[1], &new, b"KEEPTTL"]),
    }
    reply(c, &new, &step)
}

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
#[inline]
fn bulk_head(o: &mut Vec<u8>, n: usize) {
    crate::resp::head(o, b'$', n as i64);
}
fn reply_get(c: &mut Ctx, key: &[u8]) -> Res {
    c.text(key, |o, v| match v {
        Some(v) => crate::flow::text(o, v),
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
        worked(2);
    }
    Ok(())
}

#[derive(Clone, Copy, PartialEq)]
pub(super) enum If<'a> {
    Always,
    Absent,
    Present,
    /// The value is this one.
    Is(&'a [u8]),
    /// The value is another one, or there is none.
    Not(&'a [u8]),
}
#[derive(Clone, Copy, PartialEq)]
pub(super) enum Expiry {
    None,
    Keep,
    At(u64),
}
impl Expiry {
    fn new(c: &Ctx, time: &Time, keep: bool) -> Res<Expiry> {
        Ok(match time.parts() {
            Some((n, unit, from_now)) => Expiry::At(expiry(c, n, unit, from_now)?),
            None if keep => Expiry::Keep,
            None => Expiry::None,
        })
    }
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
/// Stores a string. False: the condition does not hold. `as_sent`: replicas and the log get the command as it is.
pub(super) fn store(c: &mut Ctx, key: &[u8], val: &[u8], exp: Expiry, cond: If, as_sent: bool) -> Res<bool> {
    let ok = match cond {
        If::Always => true,
        If::Absent => !c.exists(key),
        If::Present => c.exists(key),
        If::Is(want) => c.text(key, |_, v| v == Some(want))?,
        If::Not(want) => c.text(key, |_, v| v != Some(want))?,
    };
    if !ok {
        return Ok(false);
    }
    let at = match exp {
        Expiry::None => 0,
        Expiry::Keep => c.expiry(key).unwrap_or(0),
        Expiry::At(t) if t <= c.now && c.sv.may_expire() && c.at != 0 => {
            end_now(c, key);
            return Ok(true);
        }
        Expiry::At(t) => t,
    };
    c.set(key, val, at);
    c.changed(STRING, "set", key);
    if let Expiry::At(t) = exp {
        c.event(GENERIC, "expire", key);
        if !as_sent {
            c.send(&[b"SET", key, val, b"PXAT", &IntText::new(t as i64)]);
        }
    } else if !as_sent {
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
    let (mut time, mut keep, mut cond, mut old, mut i) = (Time::default(), false, If::Always, false, 3);
    while i < a.len() {
        let (w, next) = (a[i], a.get(i + 1).copied());
        match next {
            _ if is(w, "nx") && matches!(cond, If::Always | If::Absent) => cond = If::Absent,
            _ if is(w, "xx") && matches!(cond, If::Always | If::Present) => cond = If::Present,
            _ if is(w, "get") => old = true,
            _ if is(w, "keepttl") && time.none() => keep = true,
            Some(n) if (is(w, "ifeq") || is(w, "ifne")) && cond == If::Always => {
                cond = if is(w, "ifeq") { If::Is(n) } else { If::Not(n) };
                i += 1;
            }
            _ if !keep && time.take(a, &mut i) => {}
            _ => return Err(SYNTAX),
        }
        i += 1;
    }
    let exp = Expiry::new(c, &time, keep)?;
    if old {
        reply_get(c, key)?;
    }
    let done = store(c, key, val, exp, cond, time.exact())?;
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
    let (mut time, mut persist, mut i) = (Time::default(), false, 2);
    while i < a.len() {
        match () {
            _ if is(a[i], "persist") && time.none() => persist = true,
            _ if !persist && time.take(a, &mut i) => {}
            _ => return Err(SYNTAX),
        }
        i += 1;
    }
    let time = match time.parts() {
        Some((n, unit, from_now)) => Some(expiry(c, n, unit, from_now)?),
        None => persist.then_some(0),
    };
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
        worked(4);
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
    let r = c.edit::<Text, _>(a[1], |o, t, e| -> Res {
        size_ok(t.len() + a[2].len())?;
        e.edited = e.found;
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
        e.edited = true;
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
        worked(m as u32 / 8);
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
