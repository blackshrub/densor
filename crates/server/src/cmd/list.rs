//! Lists.
use super::{List, is};
use crate::config;
use crate::exec::{Args, Ctx, NO_KEY, NOT_INT, Nil, Res, SYNTAX, Why};
use crate::flow;
use crate::notify::{GENERIC, LIST as CLASS};
use crate::resp::Out;
use crate::text;
use densor_store::bytes::{IntText, Item};
use densor_store::list::List as Items;
use densor_store::record::Kind;
use densor_store::value::View;

pub const LIST: List = &[
    ("lpush", |c, a| push(c, a, true, false)),
    ("rpush", |c, a| push(c, a, false, false)),
    ("lpushx", |c, a| push(c, a, true, true)),
    ("rpushx", |c, a| push(c, a, false, true)),
    ("lpop", |c, a| pop(c, a, true)),
    ("rpop", |c, a| pop(c, a, false)),
    ("llen", |c, a| c.list(a[1], |o, l| o.count(l.map_or(0, |l| l.len())))),
    ("lindex", |c, a| {
        let i = text::int(a[2]).ok_or(NOT_INT)?;
        c.list(a[1], |o, l| {
            let hit = l.and_then(|l| l.get(place(i, l.len())?, |x| o.item(x)));
            if hit.is_none() {
                o.nil();
            }
        })
    }),
    ("lset", |c, a| {
        if !c.check_kind(a[1], Kind::List)? {
            return Err(NO_KEY);
        }
        let i = text::int(a[2]).ok_or(NOT_INT)?;
        let done = c.edit::<Items, _>(a[1], |_, l, _| {
            let Some(i) = place(i, l.len()) else { return false };
            // The new entry counts on top of the old one for a moment.
            let (most, count) = limits();
            if l.view().enc() == 0 && (l.len() + 1 > count || bytes(l) + a[3].len() > most) {
                l.set_enc(1);
            }
            l.put(i, Item::new(a[3]), true);
            shrink(l);
            true
        })?;
        if !done {
            return Err("ERR index out of range".into());
        }
        c.changed(CLASS, "lset", a[1]);
        c.out.ok();
        Ok(())
    }),
    ("linsert", |c, a| {
        let after = match () {
            _ if is(a[2], "after") => true,
            _ if is(a[2], "before") => false,
            _ => return Err(SYNTAX),
        };
        let x = Item::new(a[3]);
        let n = c.edit::<Items, _>(a[1], |_, l, e| {
            if !e.found {
                return 0;
            }
            let (mut i, mut hit) = (0, None);
            l.view().range(0, usize::MAX, |y| {
                if y.cmp(&x).is_eq() {
                    hit = Some(i);
                }
                i += 1;
                hit.is_none()
            });
            let Some(i) = hit else {
                e.same = true;
                return -1;
            };
            let i = i + after as usize;
            if i == l.len() {
                l.push(Item::new(a[4]), false)
            } else {
                l.put(i, Item::new(a[4]), false)
            }
            fit(l);
            l.len() as i64
        })?;
        if n > 0 {
            c.changed(CLASS, "linsert", a[1]);
        }
        c.out.int(n);
        Ok(())
    }),
    ("lrange", |c, a| {
        let (from, to) = (text::int(a[2]).ok_or(NOT_INT)?, text::int(a[3]).ok_or(NOT_INT)?);
        c.list(a[1], |o, l| {
            let Some((l, (f, t))) = l.and_then(|l| Some((l, super::strings::span(from, to, l.len())?))) else {
                return o.array(0);
            };
            o.array(t - f + 1);
            flow::range(o, View::List(l), f, t - f + 1, false, false);
        })
    }),
    ("ltrim", |c, a| {
        let (from, to) = (text::int(a[2]).ok_or(NOT_INT)?, text::int(a[3]).ok_or(NOT_INT)?);
        let gone = c.edit::<Items, _>(a[1], |_, l, e| {
            let n = l.len();
            match super::strings::span(from, to, n) {
                Some((f, t)) => l.trim(f, t - f + 1),
                None => *l = Items::default(),
            }
            shrink(l);
            e.same = l.len() == n;
            e.found
        })?;
        if gone {
            c.event(CLASS, "ltrim", a[1]);
            c.touched(c.me.db, a[1]);
            c.dirty += 1;
            if !c.exists(a[1]) {
                c.event(GENERIC, "del", a[1]);
            }
        }
        c.out.ok();
        Ok(())
    }),
    ("lrem", |c, a| {
        let n = text::int(a[2]).ok_or(NOT_INT)?;
        let gone = c.edit::<Items, _>(a[1], |_, l, e| {
            let most = if n == 0 { usize::MAX } else { n.unsigned_abs() as usize };
            let gone = l.remove(Item::new(a[3]), most, n < 0);
            shrink(l);
            e.same = gone == 0;
            gone
        })?;
        removed(c, a[1], gone, "lrem");
        c.out.count(gone);
        Ok(())
    }),
    ("lpos", lpos),
    ("lmove", |c, a| {
        let (f, t) = (side(a[3])?, side(a[4])?);
        move_one(c, a, f, t).map(|_| ())
    }),
    ("rpoplpush", |c, a| move_one(c, a, false, true).map(|_| ())),
    ("blmove", |c, a| {
        let (f, t) = (side(a[3])?, side(a[4])?);
        let until = c.deadline(a[5], false)?;
        wait_move(c, a, f, t, until)
    }),
    ("brpoplpush", |c, a| {
        let until = c.deadline(a[3], false)?;
        wait_move(c, a, false, true, until)
    }),
    ("blpop", |c, a| wait_pop(c, a, true)),
    ("brpop", |c, a| wait_pop(c, a, false)),
    ("lmpop", |c, a| {
        let (keys, front, count) = many(a, 1)?;
        if !pop_many(c, keys, front, count)? {
            c.out.nil_array();
        }
        Ok(())
    }),
    ("blmpop", |c, a| {
        let until = c.deadline(a[1], false)?;
        let (keys, front, count) = many(a, 2)?;
        if pop_many(c, keys, front, count)? {
            return Ok(());
        }
        if !c.may_block() {
            c.out.nil_array();
            return Ok(());
        }
        c.wait_for(keys, until, Nil::Array, Why::Pop(Kind::List));
        Ok(())
    }),
];

fn place(i: i64, len: usize) -> Option<usize> {
    let i = if i < 0 { i + len as i64 } else { i };
    (0..len as i64).contains(&i).then_some(i as usize)
}
/// Bytes and entries up to which a list is reported as small.
fn limits() -> (usize, usize) {
    match config::LIST_SIZE.get() {
        n if n >= 0 => (8192, (n as usize).max(1)),
        n => ([4096, 8192, 16384, 32768, 65536][(-n - 1).min(4) as usize], usize::MAX),
    }
}
/// Bytes a list would take in the form clients know. Every entry has its length twice.
fn bytes(l: &Items) -> usize {
    l.view().footprint() + l.len() + 7
}
/// Reports the list as large once it outgrew the limits.
pub fn fit(l: &mut Items) {
    let (most, count) = limits();
    if l.view().enc() == 0 && (l.len() > count || bytes(l) > most && !few_long_ones(l, most)) {
        l.set_enc(1);
    }
}
/// Long entries take more room here than their text. A list of few of them may still be small.
fn few_long_ones(l: &Items, most: usize) -> bool {
    let mut size = 7;
    l.len() <= 64 && {
        l.view().range(0, l.len(), |x| {
            size += x.text_len() + 8;
            true
        });
        size <= most
    }
}
/// Reports it as small again when it is far below them.
fn shrink(l: &mut Items) {
    let (most, count) = limits();
    if l.view().enc() == 1 && l.len() <= count / 2 && l.view().footprint() <= most / 2 && bytes(l) <= most / 2 {
        l.set_enc(0);
    }
}
fn side(b: &[u8]) -> Res<bool> {
    match () {
        _ if is(b, "left") => Ok(true),
        _ if is(b, "right") => Ok(false),
        _ => Err(SYNTAX),
    }
}
fn push(c: &mut Ctx, a: Args, front: bool, only_old: bool) -> Res {
    let n = c.edit::<Items, _>(a[1], |_, l, e| {
        if only_old && !e.found {
            return 0;
        }
        a[2..].iter().for_each(|x| l.push(Item::new(x), front));
        fit(l);
        l.len()
    })?;
    if n > 0 {
        c.changed(CLASS, if front { "lpush" } else { "rpush" }, a[1]);
        c.dirty += a.len() as u64 - 3;
    }
    c.out.count(n);
    Ok(())
}
fn removed(c: &mut Ctx, key: &[u8], n: usize, event: &str) {
    if n > 0 {
        c.changed(CLASS, event, key);
        c.dirty += n as u64 - 1;
        if !c.exists(key) {
            c.event(GENERIC, "del", key);
        }
    }
}
fn pop_event(front: bool) -> &'static str {
    if front { "lpop" } else { "rpop" }
}
fn pop(c: &mut Ctx, a: Args, front: bool) -> Res {
    if a.len() > 3 {
        return Err(crate::exec::wrong_arity(c.cmd).into());
    }
    let count = match a.get(2) {
        None => None,
        Some(b) => {
            Some(text::int(b).filter(|n| *n >= 0).ok_or("ERR value is out of range, must be positive")? as usize)
        }
    };
    let n = c.edit::<Items, _>(a[1], |o, l, e| {
        let Some(count) = count else {
            if l.pop(front, |x| o.item(x)).is_none() {
                o.nil();
                return 0;
            }
            shrink(l);
            return 1;
        };
        if !e.found {
            o.nil_array();
            return 0;
        }
        let n = count.min(l.len());
        o.array(n);
        take(o, l, front, n);
        e.same = n == 0;
        n
    })?;
    removed(c, a[1], n, pop_event(front));
    Ok(())
}
/// Hands out entries from one end and removes them.
fn take(o: &mut Out, l: &mut Items, front: bool, n: usize) {
    if n < 8 {
        (0..n).for_each(|_| {
            l.pop(front, |x| o.item(x));
        });
    } else {
        let mut f = |x: Item| {
            o.item(x);
            true
        };
        let len = l.len();
        if front {
            l.view().range(0, n, &mut f);
            l.trim(n, len - n);
        } else {
            l.view().range_back(len - 1, n, &mut f);
            l.trim(0, len - n);
        }
    }
    shrink(l);
}
/// The keys, the end and the count of LMPOP. `at`: place of the number of keys.
fn many<'a>(a: &'a [&'a [u8]], at: usize) -> Res<(&'a [&'a [u8]], bool, usize)> {
    let n = text::int(a[at]).filter(|n| *n > 0).ok_or("ERR numkeys should be greater than 0")? as usize;
    let rest = at + 1 + n;
    if n > a.len() || rest >= a.len() {
        return Err(SYNTAX);
    }
    let front = side(a[rest])?;
    let mut count = 1;
    match &a[rest + 1..] {
        [] => {}
        [w, v] if is(w, "count") => {
            count = text::int(v).filter(|n| *n > 0).ok_or("ERR count should be greater than 0")? as usize
        }
        _ => return Err(SYNTAX),
    }
    Ok((&a[at + 1..rest], front, count))
}
fn pop_many(c: &mut Ctx, keys: Args, front: bool, count: usize) -> Res<bool> {
    for k in keys {
        if !c.check_kind(k, Kind::List)? {
            continue;
        }
        let n = c.edit::<Items, _>(k, |o, l, _| {
            let n = count.min(l.len());
            o.array(2);
            o.bulk(k);
            o.array(n);
            take(o, l, front, n);
            n
        })?;
        removed(c, k, n, pop_event(front));
        c.send(&[if front { b"LPOP" } else { b"RPOP" }, k, &IntText::new(n as i64)]);
        return Ok(true);
    }
    Ok(false)
}
fn wait_pop(c: &mut Ctx, a: Args, front: bool) -> Res {
    let keys = &a[1..a.len() - 1];
    let until = c.deadline(a[a.len() - 1], false)?;
    for k in keys {
        if !c.check_kind(k, Kind::List)? {
            continue;
        }
        c.edit::<Items, _>(k, |o, l, _| {
            o.array(2);
            o.bulk(k);
            l.pop(front, |x| o.item(x));
            shrink(l);
        })?;
        removed(c, k, 1, pop_event(front));
        c.send(&[if front { b"LPOP" } else { b"RPOP" }, k]);
        return Ok(());
    }
    if !c.may_block() {
        c.out.nil_array();
        return Ok(());
    }
    c.wait_for(keys, until, Nil::Array, Why::Pop(Kind::List));
    Ok(())
}
/// Moves one entry. False: there is none.
fn move_one(c: &mut Ctx, a: Args, front: bool, to_front: bool) -> Res<bool> {
    let (from, to) = (a[1], a[2]);
    if !c.check_kind(from, Kind::List)? {
        c.out.nil();
        return Ok(false);
    }
    c.check_kind(to, Kind::List)?;
    let x = c.edit::<Items, _>(from, |_, l, _| {
        let x = l.pop(front, |x| x.to_vec());
        if from == to {
            l.push(Item::new(x.as_ref().unwrap()), to_front);
        }
        shrink(l);
        x.unwrap()
    })?;
    if from != to {
        c.edit::<Items, _>(to, |_, l, _| {
            l.push(Item::new(&x), to_front);
            fit(l);
        })?;
    }
    c.event(CLASS, pop_event(front), from);
    c.touched(c.me.db, from);
    if from != to && !c.exists(from) {
        c.event(GENERIC, "del", from);
    }
    c.changed(CLASS, if to_front { "lpush" } else { "rpush" }, to);
    match c.cmd.name.as_str() {
        "brpoplpush" => c.send(&[b"RPOPLPUSH", from, to]),
        "blmove" => c.send(&[b"LMOVE", from, to, a[3], a[4]]),
        _ => {}
    }
    c.out.bulk(&x);
    Ok(true)
}
fn wait_move(c: &mut Ctx, a: Args, front: bool, to_front: bool, until: u64) -> Res {
    if c.check_kind(a[1], Kind::List)? || !c.may_block() {
        return move_one(c, a, front, to_front).map(|_| ());
    }
    c.wait_for(&a[1..2], until, Nil::Bulk, Why::Pop(Kind::List));
    Ok(())
}
fn lpos(c: &mut Ctx, a: Args) -> Res {
    let (mut rank, mut count, mut most, mut i) = (1i64, None, 0usize, 3);
    while i < a.len() {
        let Some(v) = a.get(i + 1) else { return Err(SYNTAX) };
        if is(a[i], "rank") {
            rank = text::int(v).ok_or(NOT_INT)?;
            if rank == 0 {
                return Err(
                    "ERR RANK can't be zero: use 1 to start from the first match, 2 from the second ... or use \
                            negative to start from the end of the list"
                        .into(),
                );
            }
            if rank == i64::MIN {
                return Err(
                    "ERR value is out of range, value must between -9223372036854775807 and 9223372036854775807".into(),
                );
            }
        } else if is(a[i], "count") {
            count = Some(text::int(v).filter(|n| *n >= 0).ok_or("ERR COUNT can't be negative")? as usize);
        } else if is(a[i], "maxlen") {
            most = text::int(v).filter(|n| *n >= 0).ok_or("ERR MAXLEN can't be negative")? as usize;
        } else {
            return Err(SYNTAX);
        }
        i += 2;
    }
    let x = Item::new(a[2]);
    c.list(a[1], |o, l| {
        let mut hits = vec![];
        if let Some(l) = l {
            let (n, back) = (l.len(), rank < 0);
            let (mut skip, want) = (rank.unsigned_abs() - 1, count.unwrap_or(1));
            let mut at = 0;
            let f = |y: Item| {
                if y.cmp(&x).is_eq() {
                    if skip > 0 { skip -= 1 } else { hits.push(if back { n - 1 - at } else { at }) }
                }
                at += 1;
                (want == 0 || hits.len() < want) && (most == 0 || at < most)
            };
            if back { l.range_back(n - 1, n, f) } else { l.range(0, n, f) }
        }
        match (count, hits.first()) {
            (Some(_), _) => {
                o.array(hits.len());
                hits.iter().for_each(|h| o.count(*h));
            }
            (None, Some(h)) => o.count(*h),
            _ => o.nil(),
        }
    })
}
