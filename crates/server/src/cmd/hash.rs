//! Hashes. A field may have an expiry of its own.
use super::{List, is, pick, sample_size};
use crate::config;
use crate::exec::{Args, Ctx, Fail, NOT_FLOAT, NOT_INT, Res, SYNTAX};
use crate::notify::{GENERIC, HASH};
use crate::resp::Out;
use crate::text;
use densor_store::bytes::{IntText, Item};
use densor_store::db::Edit;
use densor_store::map::{Entry, Hash, HashRef};
use densor_store::value::View;
use std::sync::atomic::Ordering::Relaxed;

pub const LIST: List = &[
    ("hset", |c, a| {
        let n = hset(c, a)?;
        c.out.int(n);
        Ok(())
    }),
    ("hmset", |c, a| {
        hset(c, a)?;
        c.out.ok();
        Ok(())
    }),
    ("hsetnx", |c, a| {
        let done = edit(c, a[1], |_, h, e, now| {
            if h.view().get(Item::new(a[2]), |x| live(&x, now)) == Some(true) {
                e.same = true;
                return false;
            }
            put(h, a[2], a[3], 0);
            true
        })?;
        if done {
            c.changed(HASH, "hset", a[1]);
        }
        c.out.int(done as i64);
        Ok(())
    }),
    ("hget", |c, a| {
        let now = c.at;
        c.hash(a[1], |o, h| reply_field(o, h, a[2], now))
    }),
    ("hmget", |c, a| {
        let now = c.at;
        c.hash(a[1], |o, h| {
            o.array(a.len() - 2);
            a[2..].iter().for_each(|f| reply_field(o, h, f, now));
        })
    }),
    ("hgetall", |c, a| all(c, a, true, true)),
    ("hkeys", |c, a| all(c, a, true, false)),
    ("hvals", |c, a| all(c, a, false, true)),
    ("hlen", |c, a| c.hash(a[1], |o, h| o.count(h.map_or(0, |h| h.len())))),
    ("hstrlen", |c, a| {
        let now = c.at;
        c.hash(a[1], |o, h| {
            let n = h.and_then(|h| h.get(Item::new(a[2]), |e| if live(&e, now) { e.val.text_len() } else { 0 }));
            o.count(n.unwrap_or(0))
        })
    }),
    ("hexists", |c, a| {
        let now = c.at;
        c.hash(a[1], |o, h| o.int(h.and_then(|h| h.get(Item::new(a[2]), |e| live(&e, now))).unwrap_or(false) as i64))
    }),
    ("hdel", |c, a| {
        let n = edit(c, a[1], |_, h, e, _| {
            let n = a[2..].iter().filter(|f| h.remove(Item::new(f))).count();
            e.same = n == 0;
            n
        })?;
        removed(c, a[1], n, "hdel");
        c.out.count(n);
        Ok(())
    }),
    ("hgetdel", hgetdel),
    ("hgetex", hgetex),
    ("hsetex", hsetex),
    ("hincrby", hincrby),
    ("hincrbyfloat", hincrbyfloat),
    ("hrandfield", hrandfield),
    ("hscan", hscan),
    ("hexpire", |c, a| hexpire(c, a, 1000, true)),
    ("hpexpire", |c, a| hexpire(c, a, 1, true)),
    ("hexpireat", |c, a| hexpire(c, a, 1000, false)),
    ("hpexpireat", |c, a| hexpire(c, a, 1, false)),
    ("httl", |c, a| left(c, a, 1000, true)),
    ("hpttl", |c, a| left(c, a, 1, true)),
    ("hexpiretime", |c, a| left(c, a, 1000, false)),
    ("hpexpiretime", |c, a| left(c, a, 1, false)),
    ("hpersist", hpersist),
];
const FIELDS: Fail =
    Fail(std::borrow::Cow::Borrowed("ERR numfields should be greater than 0 and match the provided number of fields"));

#[inline(always)]
pub fn live(e: &Entry, now: u64) -> bool {
    e.exp == 0 || e.exp > now
}
/// Sets a field and keeps track of the form the hash is reported in.
pub fn put(h: &mut Hash, f: &[u8], v: &[u8], exp: u64) -> bool {
    let new = h.set(Item::new(f), Item::new(v), exp);
    if exp != 0 {
        crate::save::FIELD_EXPIRY.store(true, Relaxed);
    }
    if h.view().enc() == 0 {
        let most = config::HASH_VALUE.size();
        if h.len() > config::HASH_ENTRIES.size() || f.len() > most || v.len() > most {
            h.set_enc(1);
        }
    }
    new
}
/// Changes a hash. Fields whose time is over go first, so `f` never meets them.
fn edit<R>(c: &mut Ctx, key: &[u8], f: impl FnOnce(&mut Out, &mut Hash, &mut Edit, u64) -> R) -> Res<R> {
    let (now, expires) = (c.at, c.at != 0 && c.sv.may_expire());
    let mut gone = vec![];
    let r = c.edit::<Hash, _>(key, |o, h, e| {
        if expires && e.found && h.view().min_exp() <= now {
            gone = h.expire(now);
        }
        let r = f(o, h, e, now);
        e.same &= gone.is_empty();
        r
    })?;
    if !gone.is_empty() {
        let left = c.exists(key);
        c.t.st.expired_fields.add(gone.len() as u64);
        crate::exec::fields_gone(c.t, c.me.db, key, &gone, !left);
    }
    Ok(r)
}
/// Events after fields were removed.
fn removed(c: &mut Ctx, key: &[u8], n: usize, event: &str) {
    if n > 0 {
        c.changed(HASH, event, key);
        c.dirty += n as u64 - 1;
        if !c.exists(key) {
            c.event(GENERIC, "del", key);
        }
    }
}
fn reply_field(o: &mut Out, h: Option<HashRef>, f: &[u8], now: u64) {
    let hit = h.and_then(|h| h.get(Item::new(f), |e| live(&e, now).then(|| o.item(e.val))));
    if hit.flatten().is_none() {
        o.nil();
    }
}
fn hset(c: &mut Ctx, a: Args) -> Res<i64> {
    if a.len() % 2 != 0 {
        return Err(crate::exec::wrong_arity(c.cmd).into());
    }
    let n = edit(c, a[1], |_, h, _, _| a[2..].chunks(2).filter(|p| put(h, p[0], p[1], 0)).count())?;
    c.changed(HASH, "hset", a[1]);
    c.dirty += (a.len() as u64 - 2) / 2 - 1;
    Ok(n as i64)
}
fn all(c: &mut Ctx, a: Args, keys: bool, vals: bool) -> Res {
    let now = c.at;
    c.hash(a[1], |o, h| {
        let head = |o: &mut Out, n: usize| if keys && vals { o.map(n) } else { o.array(n) };
        let Some(h) = h else { return head(o, 0) };
        let all_live = h.min_exp() > now;
        let (at, mut n) = (o.at(), 0);
        if all_live {
            head(o, h.len());
        }
        h.each(|e| {
            if all_live || live(&e, now) {
                n += 1;
                if keys {
                    o.item(e.key);
                }
                if vals {
                    o.item(e.val);
                }
            }
            true
        });
        if !all_live {
            o.close(at, |o| head(o, n));
        }
    })
}
fn hincrby(c: &mut Ctx, a: Args) -> Res {
    let by = text::int(a[3]).ok_or(NOT_INT)?;
    let r = edit(c, a[1], |o, h, e, _| -> Res {
        e.same = true;
        let old = h.view().get(Item::new(a[2]), |e| (e.val.with(text::int), e.exp));
        let (old, exp) = match old {
            None => (0, 0),
            Some((None, _)) => return Err("ERR hash value is not an integer".into()),
            Some((Some(v), exp)) => (v, exp),
        };
        let new = old.checked_add(by).ok_or("ERR increment or decrement would overflow")?;
        e.same = false;
        put(h, a[2], &IntText::new(new), exp);
        o.int(new);
        Ok(())
    })?;
    if r.is_ok() {
        c.changed(HASH, "hincrby", a[1]);
    }
    r
}
fn hincrbyfloat(c: &mut Ctx, a: Args) -> Res {
    match text::float(a[3]) {
        None if a[3].eq_ignore_ascii_case(b"nan") => return Err("ERR value is NaN or Infinity".into()),
        None => return Err(NOT_FLOAT),
        Some(v) if v.is_infinite() => return Err("ERR value is NaN or Infinity".into()),
        _ => {}
    }
    let r = edit(c, a[1], |o, h, e, _| -> Res<(Vec<u8>, u64)> {
        e.same = true;
        let old = h.view().get(Item::new(a[2]), |e| (e.val.to_vec(), e.exp));
        let (old, exp) = old.unwrap_or((b"0".to_vec(), 0));
        if text::float(&old).is_none() {
            return Err("ERR hash value is not a float".into());
        }
        let new = text::add(&old, a[3]).ok_or("ERR increment would produce NaN or Infinity")?;
        e.same = false;
        put(h, a[2], &new, exp);
        o.bulk(&new);
        Ok((new, exp))
    })?;
    let (new, exp) = r?;
    c.changed(HASH, "hincrbyfloat", a[1]);
    if exp == 0 {
        c.send(&[b"HSET", a[1], a[2], &new]);
    } else {
        c.send(&[b"HSETEX", a[1], b"KEEPTTL", b"FIELDS", b"1", a[2], &new]);
    }
    Ok(())
}

// ---- expiry of fields

/// Finds `FIELDS n`, checks that the rest has `each` arguments for each of the n, and returns where they start.
fn fields(a: Args, from: usize, each: usize) -> Res<(usize, usize)> {
    for i in from..a.len().saturating_sub(1) {
        if is(a[i], "fields") {
            let n = text::int(a[i + 1]).ok_or(NOT_INT)?;
            if n <= 0 || n.checked_mul(each as i64) != Some((a.len() - i - 2) as i64) {
                return Err(FIELDS);
            }
            return Ok((i, i + 2));
        }
    }
    Err(FIELDS)
}
fn moment(c: &Ctx, b: &[u8], unit: i64, from_now: bool) -> Res<u64> {
    let bad = || Fail(format!("ERR invalid expire time in '{}' command", c.cmd.name).into());
    let v = text::int(b).ok_or(NOT_INT)?;
    if v < 0 {
        return Err(bad());
    }
    let v = v.checked_mul(unit).ok_or_else(bad)?;
    let v = if from_now { v.checked_add(c.now as i64).ok_or_else(bad)? } else { v };
    Ok(v as u64)
}
/// The options of HGETEX and HSETEX that set a time: EX, PX, EXAT, PXAT. None when the word is another one.
fn time_option(c: &Ctx, a: Args, i: &mut usize, end: usize) -> Res<Option<u64>> {
    let (unit, from_now) = match () {
        _ if is(a[*i], "ex") => (1000, true),
        _ if is(a[*i], "px") => (1, true),
        _ if is(a[*i], "exat") => (1000, false),
        _ if is(a[*i], "pxat") => (1, false),
        _ => return Ok(None),
    };
    *i += 1;
    if *i >= end {
        return Err(SYNTAX);
    }
    moment(c, a[*i], unit, from_now).map(Some)
}
/// Sends a command about some fields: `head`, FIELDS, their number, the fields.
fn send_fields(c: &mut Ctx, head: &[&[u8]], f: &[&[u8]]) {
    let n = IntText::new(f.len() as i64);
    let mut v = head.to_vec();
    v.extend_from_slice(&[b"FIELDS", &n]);
    v.extend_from_slice(f);
    c.send(&v);
}
fn send_hdel(c: &mut Ctx, key: &[u8], f: &[&[u8]]) {
    let mut v: Vec<&[u8]> = vec![b"HDEL", key];
    v.extend_from_slice(f);
    c.send(&v);
}
fn hexpire(c: &mut Ctx, a: Args, unit: i64, from_now: bool) -> Res {
    let (word, from) = fields(a, 3, 1)?;
    let (mut nx, mut xx, mut gt, mut lt) = (false, false, false, false);
    for w in &a[3..word] {
        match () {
            _ if is(w, "nx") => nx = true,
            _ if is(w, "xx") => xx = true,
            _ if is(w, "gt") => gt = true,
            _ if is(w, "lt") => lt = true,
            _ => return Err(format!("ERR Unsupported option {}", text::lossy(w)).into()),
        }
    }
    if nx && (xx || gt || lt) {
        return Err("ERR NX and XX, GT or LT options at the same time are not compatible".into());
    }
    if gt && lt {
        return Err("ERR GT and LT options at the same time are not compatible".into());
    }
    let when = moment(c, a[2], unit, from_now)?;
    let over = when <= c.now && c.at != 0 && c.sv.may_expire();
    let mut hit = vec![];
    edit(c, a[1], |o, h, e, _| {
        o.array(a.len() - from);
        for f in &a[from..] {
            let k = Item::new(f);
            let Some(was) = h.view().get(k, |e| e.exp) else {
                o.int(-2);
                continue;
            };
            if (nx && was != 0)
                || (xx && was == 0)
                || (gt && (was == 0 || when <= was))
                || (lt && was != 0 && when >= was)
            {
                o.int(0);
                continue;
            }
            if over {
                h.remove(k);
                o.int(2);
            } else {
                let v = h.view().get(k, |e| e.val.to_vec()).unwrap();
                h.set(k, Item::new(&v), when);
                crate::save::FIELD_EXPIRY.store(true, Relaxed);
                o.int(1);
            }
            hit.push(*f);
        }
        e.same = hit.is_empty();
    })?;
    if hit.is_empty() {
        return Ok(());
    }
    if over {
        c.t.st.expired_fields.add(hit.len() as u64);
        removed(c, a[1], hit.len(), "hexpired");
        send_hdel(c, a[1], &hit);
    } else {
        c.changed(HASH, "hexpire", a[1]);
        c.dirty += hit.len() as u64 - 1;
        send_fields(c, &[b"HPEXPIREAT", a[1], &IntText::new(when as i64)], &hit);
    }
    Ok(())
}
fn hpersist(c: &mut Ctx, a: Args) -> Res {
    if !is(a[2], "fields") {
        return Err(SYNTAX);
    }
    let (_, from) = fields(a, 2, 1)?;
    let mut hit = vec![];
    edit(c, a[1], |o, h, e, _| {
        o.array(a.len() - from);
        for f in &a[from..] {
            o.int(persist(h, f, &mut hit));
        }
        e.same = hit.is_empty();
    })?;
    if !hit.is_empty() {
        c.changed(HASH, "hpersist", a[1]);
        c.dirty += hit.len() as u64 - 1;
        send_fields(c, &[b"HPERSIST", a[1]], &hit);
    }
    Ok(())
}
fn persist<'a>(h: &mut Hash, f: &'a [u8], hit: &mut Vec<&'a [u8]>) -> i64 {
    match h.view().get(Item::new(f), |e| (e.exp != 0).then(|| e.val.to_vec())) {
        None => -2,
        Some(None) => -1,
        Some(Some(v)) => {
            h.set(Item::new(f), Item::new(&v), 0);
            hit.push(f);
            1
        }
    }
}
fn left(c: &mut Ctx, a: Args, unit: u64, from_now: bool) -> Res {
    if !is(a[2], "fields") || text::int(a[3]).ok_or(NOT_INT)? != a.len() as i64 - 4 || a.len() == 4 {
        return Err(SYNTAX);
    }
    let (at, base) = (c.at, if from_now { c.now } else { 0 });
    c.hash(a[1], |o, h| {
        o.array(a.len() - 4);
        for f in &a[4..] {
            match h.and_then(|h| h.get(Item::new(f), |e| (e.exp, live(&e, at)))) {
                None | Some((_, false)) => o.int(-2),
                Some((0, _)) => o.int(-1),
                Some((e, _)) => {
                    let v = e.saturating_sub(base);
                    o.int(if unit == 1 { v } else { (v + 500) / 1000 } as i64)
                }
            }
        }
    })
}
fn hgetdel(c: &mut Ctx, a: Args) -> Res {
    if !is(a[2], "fields") {
        return Err(SYNTAX);
    }
    let (_, from) = fields(a, 2, 1)?;
    let mut hit = vec![];
    edit(c, a[1], |o, h, e, now| {
        o.array(a.len() - from);
        for f in &a[from..] {
            reply_field(o, Some(h.view()), f, now);
            if h.remove(Item::new(f)) {
                hit.push(*f);
            }
        }
        e.same = hit.is_empty();
    })?;
    if !hit.is_empty() {
        removed(c, a[1], hit.len(), "hdel");
        send_hdel(c, a[1], &hit);
    }
    Ok(())
}
fn hgetex(c: &mut Ctx, a: Args) -> Res {
    let (word, from) = fields(a, 2, 1)?;
    let (mut when, mut keep, mut i) = (None, false, 2);
    while i < word {
        if when.is_some() || keep {
            return Err(SYNTAX);
        }
        match time_option(c, a, &mut i, word)? {
            Some(t) => when = Some(t),
            None if is(a[i], "persist") => keep = true,
            None => return Err(SYNTAX),
        }
        i += 1;
    }
    let over = when.is_some_and(|w| w <= c.now) && c.at != 0 && c.sv.may_expire();
    let mut hit = vec![];
    edit(c, a[1], |o, h, e, now| {
        o.array(a.len() - from);
        for f in &a[from..] {
            reply_field(o, Some(h.view()), f, now);
            let k = Item::new(f);
            if keep {
                persist(h, f, &mut hit);
            } else if over && h.remove(k) {
                hit.push(*f);
            } else if let Some(w) = when.filter(|_| !over)
                && let Some(v) = h.view().get(k, |e| e.val.to_vec())
            {
                h.set(k, Item::new(&v), w);
                crate::save::FIELD_EXPIRY.store(true, Relaxed);
                hit.push(*f);
            }
        }
        e.same = hit.is_empty();
    })?;
    c.send_nothing();
    if hit.is_empty() {
        return Ok(());
    }
    if over {
        c.t.st.expired_fields.add(hit.len() as u64);
        removed(c, a[1], hit.len(), "hexpired");
        send_hdel(c, a[1], &hit);
        return Ok(());
    }
    c.changed(HASH, if keep { "hpersist" } else { "hexpire" }, a[1]);
    c.dirty += hit.len() as u64 - 1;
    match when {
        Some(w) => send_fields(c, &[b"HPEXPIREAT", a[1], &IntText::new(w as i64)], &hit),
        None => send_fields(c, &[b"HPERSIST", a[1]], &hit),
    }
    Ok(())
}
fn hsetex(c: &mut Ctx, a: Args) -> Res {
    let (word, from) = fields(a, 2, 2)?;
    let (mut when, mut keep, mut key_if, mut field_if, mut i) = (None, false, None, None, 2);
    while i < word {
        match () {
            _ if is(a[i], "nx") && key_if.is_none() => key_if = Some(false),
            _ if is(a[i], "xx") && key_if.is_none() => key_if = Some(true),
            _ if is(a[i], "fnx") && field_if.is_none() => field_if = Some(false),
            _ if is(a[i], "fxx") && field_if.is_none() => field_if = Some(true),
            _ if is(a[i], "keepttl") && when.is_none() && !keep => keep = true,
            _ if when.is_none() && !keep => when = Some(time_option(c, a, &mut i, word)?.ok_or(SYNTAX)?),
            _ => return Err(SYNTAX),
        }
        i += 1;
    }
    let there = c.check_kind(a[1], densor_store::record::Kind::Hash)?;
    if key_if.is_some_and(|x| x != there) {
        c.out.int(0);
        return Ok(());
    }
    let over = when.is_some_and(|w| w <= c.now) && c.at != 0 && c.sv.may_expire();
    let names: Vec<&[u8]> = a[from..].iter().step_by(2).copied().collect();
    let done = edit(c, a[1], |_, h, e, _| {
        if field_if.is_some_and(|x| names.iter().any(|f| h.view().has(Item::new(f)) != x)) {
            e.same = true;
            return None;
        }
        let mut gone = 0;
        for p in a[from..].chunks(2) {
            if over {
                gone += h.remove(Item::new(p[0])) as usize;
                continue;
            }
            let exp = if keep { h.view().get(Item::new(p[0]), |e| e.exp).unwrap_or(0) } else { when.unwrap_or(0) };
            put(h, p[0], p[1], exp);
        }
        e.same = over && gone == 0;
        Some(gone)
    })?;
    let Some(gone) = done else {
        c.out.int(0);
        return Ok(());
    };
    c.out.int(1);
    if over {
        c.t.st.expired_fields.add(names.len() as u64);
        c.event(HASH, "hset", a[1]);
        c.event(HASH, "hexpire", a[1]);
        if gone > 0 {
            removed(c, a[1], gone, "hexpired");
        } else {
            c.event(HASH, "hexpired", a[1]);
            if !c.exists(a[1]) {
                c.event(GENERIC, "del", a[1]);
            }
        }
        send_hdel(c, a[1], &names);
        return Ok(());
    }
    c.changed(HASH, "hset", a[1]);
    c.dirty += names.len() as u64 - 1;
    let n = IntText::new(names.len() as i64);
    let time = when.map(|w| IntText::new(w as i64));
    let mut v: Vec<&[u8]> = vec![b"HSETEX", a[1]];
    if let Some(t) = &time {
        c.event(HASH, "hexpire", a[1]);
        v.extend_from_slice(&[b"PXAT", t]);
    } else if keep {
        v.push(b"KEEPTTL");
    }
    v.extend_from_slice(&[b"FIELDS", &n]);
    v.extend_from_slice(&a[from..]);
    c.send(&v);
    Ok(())
}

// ---- samples and scans

fn hrandfield(c: &mut Ctx, a: Args) -> Res {
    let now = c.at;
    let mut rng = c.t.l.rng.split();
    if a.len() == 2 {
        return c.hash(a[1], |o, h| {
            let Some(h) = h else { return o.nil() };
            for _ in 0..100 {
                if h.random(&mut rng, |e| live(&e, now).then(|| o.item(e.key))).flatten().is_some() {
                    return;
                }
            }
            let mut found = false;
            h.each(|e| {
                found = live(&e, now);
                if found {
                    o.item(e.key);
                }
                !found
            });
            if !found {
                o.nil();
            }
        });
    }
    let vals = match a.len() {
        3 => false,
        4 if is(a[3], "withvalues") => true,
        _ => return Err(SYNTAX),
    };
    let count = sample_size(a[2])?;
    if vals && !(-(i64::MAX / 2)..=i64::MAX / 2).contains(&count) {
        return Err("ERR value is out of range".into());
    }
    let most = crate::net::most_output(c.me);
    c.hash(a[1], |o, h| {
        let mut all: Vec<(Vec<u8>, Vec<u8>)> = vec![];
        let n = h.map_or(0, |h| h.len());
        // With few of many wanted, single picks are cheaper than a walk over everything.
        let single = n > 1000 && (count as i128).unsigned_abs() * 3 < n as u128;
        let v3 = o.v3;
        let one = |o: &mut Out, k: &[u8], v: &[u8]| {
            if vals && v3 {
                o.array(2);
            }
            o.bulk(k);
            if vals {
                o.bulk(v);
            }
        };
        let head = |o: &mut Out, n: usize| o.array(if vals && !v3 { n * 2 } else { n });
        let Some(h) = h else { return o.array(0) };
        if single {
            let (mut seen, mut got, at) = (std::collections::HashSet::new(), 0, o.at());
            let want = count.unsigned_abs() as usize;
            for _ in 0..want * 20 + 100 {
                if got == want {
                    break;
                }
                h.random(&mut rng, |e| {
                    let k = e.key.to_vec();
                    if live(&e, now) && (count < 0 || seen.insert(k.clone())) {
                        one(o, &k, &if vals { e.val.to_vec() } else { vec![] });
                        got += 1;
                    }
                });
            }
            return o.close(at, |o| head(o, got));
        }
        h.each(|e| {
            if live(&e, now) {
                all.push((e.key.to_vec(), if vals { e.val.to_vec() } else { vec![] }));
            }
            true
        });
        if all.is_empty() {
            return o.array(0);
        }
        if count < 0 {
            head(o, count.unsigned_abs() as usize);
            for _ in 0..count.unsigned_abs() {
                let x = &all[rng.below(all.len() as u64) as usize];
                one(o, &x.0, &x.1);
                if o.at() > most {
                    break;
                }
            }
        } else {
            let p = if count as usize >= all.len() {
                (0..all.len()).collect()
            } else {
                pick(&mut rng, all.len(), count as usize)
            };
            head(o, p.len());
            p.iter().for_each(|i| one(o, &all[*i].0, &all[*i].1));
        }
    })
}
fn hscan(c: &mut Ctx, a: Args) -> Res {
    let opt = super::keys::scan_options(a, 2, false, true)?;
    let now = c.at;
    c.hash(a[1], |o, h| {
        let (mut b, mut n) = (Out::new(o.v3), 0);
        let next = h.map_or(0, |h| {
            h.scan(opt.cursor, opt.count, |e| {
                if live(&e, now) && opt.pattern.is_none_or(|p| e.key.with(|k| text::glob(p, k, false))) {
                    b.item(e.key);
                    n += 1;
                    if !opt.no_values {
                        b.item(e.val);
                        n += 1;
                    }
                }
            })
        });
        o.array(2);
        o.text(&next.to_string());
        o.array(n);
        o.raw(&b.b);
    })
}
/// The hash in a view, for commands that look at several keys.
pub fn of<'a>(v: &View<'a>) -> Option<HashRef<'a>> {
    if let View::Hash(h) = v { Some(*h) } else { None }
}
