//! Sets.
use super::{List, is, pick, sample_size};
use crate::config;
use crate::exec::{Args, Ctx, Opened, Res, SYNTAX, WRONG_TYPE};
use crate::flow;
use crate::notify::{GENERIC, SET};
use crate::resp::Out;
use crate::text;
use densor_store::bytes::Item;
use densor_store::map::{Set, SetRef};
use densor_store::record::Kind;
use densor_store::value::{Value, View};

pub const LIST: List = &[
    ("sadd", |c, a| {
        let n = c.edit::<Set, _>(a[1], |_, s, e| {
            let n = a[2..].iter().filter(|m| add(s, m, a.len() - 2)).count();
            e.same = n == 0;
            n
        })?;
        if n > 0 {
            c.changed(SET, "sadd", a[1]);
            c.dirty += n as u64 - 1;
        }
        c.out.count(n);
        Ok(())
    }),
    ("srem", |c, a| {
        let n = c.edit::<Set, _>(a[1], |_, s, e| {
            let n = a[2..].iter().filter(|m| s.remove(Item::new(m))).count();
            e.same = n == 0;
            n
        })?;
        removed(c, a[1], n, "srem");
        c.out.count(n);
        Ok(())
    }),
    ("scard", |c, a| c.members(a[1], |o, s| o.count(s.map_or(0, |s| s.len())))),
    ("sismember", |c, a| c.members(a[1], |o, s| o.int(s.is_some_and(|s| s.has(Item::new(a[2]))) as i64))),
    ("smismember", |c, a| {
        c.members(a[1], |o, s| {
            o.array(a.len() - 2);
            a[2..].iter().for_each(|m| o.int(s.is_some_and(|s| s.has(Item::new(m))) as i64));
        })
    }),
    ("smembers", |c, a| {
        c.members(a[1], |o, s| {
            o.set(s.map_or(0, |s| s.len()));
            if let Some(s) = s {
                flow::entries(o, View::Set(s), true, false);
            }
        })
    }),
    ("smove", smove),
    ("spop", spop),
    ("srandmember", srandmember),
    ("sscan", |c, a| {
        let opt = super::keys::scan_options(a, 2, false, false)?;
        c.members(a[1], |o, s| {
            let (mut b, mut n) = (Out::new(o.v3), 0);
            let next = s.map_or(0, |s| {
                s.scan(opt.cursor, opt.count, |e| {
                    if opt.pattern.is_none_or(|p| e.key.with(|k| text::glob(p, k, false))) {
                        b.item(e.key);
                        n += 1;
                    }
                })
            });
            o.array(2);
            o.text(&next.to_string());
            o.array(n);
            o.raw(&b.b);
        })
    }),
    ("sinter", |c, a| reply(c, &a[1..], inter)),
    ("sunion", |c, a| reply(c, &a[1..], union)),
    ("sdiff", |c, a| reply(c, &a[1..], diff)),
    ("sinterstore", |c, a| store(c, a, inter, true)),
    ("sunionstore", |c, a| store(c, a, union, false)),
    ("sdiffstore", |c, a| store(c, a, diff, false)),
    ("sintercard", |c, a| {
        let n = text::int(a[1]).filter(|n| *n > 0).ok_or("ERR numkeys should be greater than 0")? as usize;
        if n > a.len() - 2 {
            return Err("ERR Number of keys can't be greater than number of args".into());
        }
        let most = match &a[2 + n..] {
            [] => 0,
            [w, v] if is(w, "limit") => text::int(v).filter(|n| *n >= 0).ok_or("ERR LIMIT can't be negative")? as usize,
            _ => return Err(SYNTAX),
        };
        let count = from_many(c, &a[2..2 + n], |sets| {
            let mut count = 0;
            inter(sets, &mut |_| {
                count += 1;
                count != most
            });
            count
        })?;
        c.out.count(count);
        Ok(())
    }),
];

fn each(s: Option<SetRef>, mut f: impl FnMut(Item) -> bool) {
    if let Some(s) = s {
        s.each(|e| f(e.key));
    }
}
/// Adds a member and keeps track of the form the set is reported in. `hint` members come in all.
pub fn add(s: &mut Set, m: &[u8], hint: usize) -> bool {
    let x = Item::new(m);
    let int = matches!(x, Item::Int(_));
    let (n, was) = (s.len(), s.view().enc());
    if !s.add(x) {
        return false;
    }
    let (ints, small) = (config::SET_INTS.size(), config::SET_ENTRIES.size());
    let was = if n > 0 {
        was
    } else if int && hint <= ints {
        0
    } else if hint <= small {
        1
    } else {
        2
    };
    let fits = n < small && m.len() <= config::SET_VALUE.size();
    let e = match was {
        0 if int => {
            if n < ints {
                0
            } else {
                2
            }
        }
        0 | 1 if fits && (was == 1 || longest_int(s.view(), x) <= config::SET_VALUE.size()) => 1,
        _ => 2,
    };
    if n == 0 || e != was {
        s.set_enc(e);
    }
    true
}
/// The longest whole number of a set, as text, without the member that was just added.
fn longest_int(s: SetRef, new: Item) -> usize {
    let mut n = 0;
    s.each(|e| {
        if e.key.cmp(&new).is_ne() {
            n = n.max(e.key.text_len());
        }
        true
    });
    n
}
pub fn removed(c: &mut Ctx, key: &[u8], n: usize, event: &str) {
    if n > 0 {
        c.changed(SET, event, key);
        c.dirty += n as u64 - 1;
        if !c.exists(key) {
            c.event(GENERIC, "del", key);
        }
    }
}
fn smove(c: &mut Ctx, a: Args) -> Res {
    let (from, to, m) = (a[1], a[2], a[3]);
    if !c.check_kind(from, Kind::Set)? {
        c.out.int(0);
        return Ok(());
    }
    c.check_kind(to, Kind::Set)?;
    if from == to {
        return c.members(from, |o, s| o.int(s.is_some_and(|s| s.has(Item::new(m))) as i64));
    }
    let gone = c.edit::<Set, _>(from, |_, s, e| {
        let x = s.remove(Item::new(m));
        e.same = !x;
        x
    })?;
    if gone {
        removed(c, from, 1, "srem");
        let new = c.edit::<Set, _>(to, |_, s, e| {
            let new = add(s, m, 1);
            e.same = !new;
            new
        })?;
        if new {
            c.changed(SET, "sadd", to);
        }
    }
    c.out.int(gone as i64);
    Ok(())
}
fn spop(c: &mut Ctx, a: Args) -> Res {
    let mut rng = c.t.l.rng.split();
    if a.len() > 3 {
        return Err(SYNTAX);
    }
    if a.len() == 2 {
        let m = c.edit::<Set, _>(a[1], |o, s, e| {
            let m = s.view().random(&mut rng, |e| e.key.to_vec());
            match &m {
                Some(m) => {
                    s.remove(Item::new(m));
                    o.bulk(m);
                }
                None => {
                    e.same = true;
                    o.nil();
                }
            }
            m
        })?;
        if let Some(m) = m {
            removed(c, a[1], 1, "spop");
            c.send(&[b"SREM", a[1], &m]);
        }
        return Ok(());
    }
    let count = text::int(a[2]).filter(|n| *n >= 0).ok_or("ERR value is out of range, must be positive")? as usize;
    let (names, whole) = c.edit::<Set, _>(a[1], |o, s, e| {
        let n = s.len();
        let all = count >= n;
        let names = if count == 0 { vec![] } else { some(s.view(), &mut rng, count) };
        o.set(names.len());
        names.iter().for_each(|m| o.bulk(m));
        if all {
            *s = Set::default();
        } else {
            names.iter().for_each(|m| {
                s.remove(Item::new(m));
            });
        }
        e.same = names.is_empty();
        (names, all)
    })?;
    if names.is_empty() {
        c.send_nothing();
        return Ok(());
    }
    removed(c, a[1], names.len(), "spop");
    if whole {
        c.send(&[if c.sv.config.on("lazyfree-lazy-server-del") { b"UNLINK" } else { b"DEL" }, a[1]]);
    } else {
        for part in names.chunks(1024) {
            let mut v: Vec<&[u8]> = vec![b"SREM", a[1]];
            v.extend(part.iter().map(|m| &m[..]));
            c.send(&v);
        }
    }
    Ok(())
}
/// Some different members by chance.
fn some(s: SetRef, rng: &mut densor_store::bytes::Rng, count: usize) -> Vec<Vec<u8>> {
    let n = s.len();
    if n > 1000 && count * 3 < n {
        let mut seen = std::collections::HashSet::new();
        while seen.len() < count {
            s.random(rng, |e| seen.insert(e.key.to_vec()));
        }
        return seen.into_iter().collect();
    }
    let mut all = Vec::with_capacity(n);
    s.each(|e| {
        all.push(e.key.to_vec());
        true
    });
    if count >= n {
        return all;
    }
    pick(rng, n, count).into_iter().map(|i| std::mem::take(&mut all[i])).collect()
}
fn srandmember(c: &mut Ctx, a: Args) -> Res {
    let mut rng = c.t.l.rng.split();
    if a.len() == 2 {
        return c.members(a[1], |o, s| {
            if s.and_then(|s| s.random(&mut rng, |e| o.item(e.key))).is_none() {
                o.nil();
            }
        });
    }
    if a.len() > 3 {
        return Err(SYNTAX);
    }
    let count = sample_size(a[2])?;
    let most = crate::net::most_output(c.me);
    c.members(a[1], |o, s| {
        let Some(s) = s.filter(|_| count != 0) else { return o.array(0) };
        if count > 0 {
            let v = some(s, &mut rng, count as usize);
            return o.texts(&v);
        }
        let n = count.unsigned_abs() as usize;
        o.array(n);
        let all = if s.len() <= 1000 && n > 20 { some(s, &mut rng, s.len()) } else { vec![] };
        for _ in 0..n {
            if all.is_empty() {
                s.random(&mut rng, |e| o.item(e.key));
            } else {
                o.bulk(&all[rng.below(all.len() as u64) as usize]);
            }
            if o.at() > most {
                break;
            }
        }
    })
}

// ---- several sets

pub fn of<'a>(v: &View<'a>) -> Option<SetRef<'a>> {
    if let View::Set(s) = v { Some(*s) } else { None }
}
fn open(c: &mut Ctx, keys: &[&[u8]]) -> Res<Vec<Option<Opened>>> {
    let v: Vec<Option<Opened>> = keys.iter().map(|k| c.open(k)).collect();
    if v.iter().flatten().any(|x| of(x.view()).is_none()) { Err(WRONG_TYPE) } else { Ok(v) }
}
fn refs(v: &[Option<Opened>]) -> Vec<Option<SetRef<'_>>> {
    v.iter().map(|x| x.as_ref().and_then(|x| of(x.view()))).collect()
}
/// Calculates something from several sets. When there is much in them, others may use the keys meanwhile.
fn from_many<T>(c: &mut Ctx, keys: Args, mut f: impl FnMut(&[Option<SetRef>]) -> T) -> Res<T> {
    let v = open(c, keys)?;
    let sets = refs(&v);
    let apart = c.apart(keys, sets.iter().flatten().map(|s| s.len()).sum());
    let r = f(&sets);
    drop(sets);
    drop(v);
    if c.again(keys, apart) {
        // One of them has changed. Only a command that writes gets here.
        let v = open(c, keys)?;
        return Ok(f(&refs(&v)));
    }
    Ok(r)
}
/// Calls the function with each member of the result, until it says false.
type Algebra = fn(&[Option<SetRef>], &mut dyn FnMut(Item) -> bool);
fn inter(sets: &[Option<SetRef>], f: &mut dyn FnMut(Item) -> bool) {
    if sets.iter().any(|s| s.is_none()) {
        return;
    }
    let mut v: Vec<SetRef> = sets.iter().flatten().copied().collect();
    v.sort_by_key(|s| s.len());
    v[0].each(|e| if v[1..].iter().all(|s| s.has(e.key)) { f(e.key) } else { true });
}
fn union(sets: &[Option<SetRef>], f: &mut dyn FnMut(Item) -> bool) {
    for (i, s) in sets.iter().enumerate() {
        // A member counts where it comes first.
        each(*s, |m| if sets[..i].iter().flatten().any(|s| s.has(m)) { true } else { f(m) });
    }
}
fn diff(sets: &[Option<SetRef>], f: &mut dyn FnMut(Item) -> bool) {
    each(sets[0], |m| if sets[1..].iter().flatten().any(|s| s.has(m)) { true } else { f(m) });
}
fn reply(c: &mut Ctx, keys: Args, f: Algebra) -> Res {
    let mut o = std::mem::take(&mut c.out);
    let (at, mut n) = (o.at(), 0);
    let r = from_many(c, keys, |sets| {
        f(sets, &mut |m| {
            o.item(m);
            n += 1;
            true
        })
    });
    c.out = o;
    r?;
    c.out.close(at, |o| o.set(n));
    Ok(())
}
fn store(c: &mut Ctx, a: Args, f: Algebra, least: bool) -> Res {
    let new = from_many(c, &a[2..], |sets| {
        let (mut all, mut n) = (vec![], 0);
        f(sets, &mut |m| {
            m.put(&mut all);
            n += 1;
            true
        });
        if n > config::SET_INTS.size().max(config::SET_ENTRIES.size()).max(512) {
            return Set::of(&all, n, 2);
        }
        // The form of the result is chosen for the largest size it can have.
        let sizes = sets.iter().map(|s| s.map_or(0, |s| s.len()));
        let hint = if least { sizes.min().unwrap_or(0) } else { 0 };
        let (mut new, mut at) = (Set::default(), 0);
        while at < all.len() {
            Item::read(&all, &mut at).with(|b| add(&mut new, b, hint));
        }
        new
    })?;
    let was = c.exists(a[1]);
    let n = new.len();
    if n > 0 {
        c.put(a[1], Value::Set(new), 0);
        c.changed(SET, &c.cmd.name, a[1]);
    } else if was {
        c.remove(a[1]);
        c.changed(GENERIC, "del", a[1]);
    }
    c.out.count(n);
    Ok(())
}
