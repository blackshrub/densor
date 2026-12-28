//! Sorted sets.
use super::{List, is, pick, sample_size};
use crate::config;
use crate::exec::{Args, Ctx, NOT_FLOAT, NOT_INT, Nil, Opened, Res, SYNTAX, WRONG_TYPE, Why};
use crate::flow;
use crate::notify::{GENERIC, ZSET as CLASS};
use crate::resp::Out;
use crate::text;
use densor_store::bytes::{IntText, Item};
use densor_store::epoch::{filled, worked};
use densor_store::index::prefetch;
use densor_store::map::SetRef;
use densor_store::record::Kind;
use densor_store::value::{Value, View};
use densor_store::zset::{ZSet, ZSetRef};

pub const LIST: List = &[
    ("zadd", |c, a| zadd(c, a, false)),
    ("zincrby", |c, a| zadd(c, a, true)),
    ("zrem", |c, a| {
        let n = c.edit::<ZSet, _>(a[1], |_, z, e| {
            let n = a[2..].iter().filter(|m| z.remove(Item::new(m)).is_some()).count();
            e.same = n == 0;
            n
        })?;
        removed(c, a[1], n, "zrem");
        c.out.count(n);
        Ok(())
    }),
    ("zcard", |c, a| c.zset(a[1], |o, z| o.count(z.map_or(0, |z| z.len())))),
    ("zscore", |c, a| {
        c.zset(a[1], |o, z| match z.and_then(|z| z.score(Item::new(a[2]))) {
            Some(s) => o.double(s),
            None => o.nil(),
        })
    }),
    ("zmscore", |c, a| {
        c.zset(a[1], |o, z| {
            o.array(a.len() - 2);
            for m in &a[2..] {
                match z.and_then(|z| z.score(Item::new(m))) {
                    Some(s) => o.double(s),
                    None => o.nil(),
                }
            }
        })
    }),
    ("zrank", |c, a| rank(c, a, false)),
    ("zrevrank", |c, a| rank(c, a, true)),
    ("zcount", |c, a| {
        let r = scores(a[2], a[3])?;
        c.zset(a[1], |o, z| o.count(z.map_or(0, |z| r.bounds(z).1)))
    }),
    ("zlexcount", |c, a| {
        let r = names(a[2], a[3])?;
        c.zset(a[1], |o, z| o.count(z.map_or(0, |z| r.bounds(z).1)))
    }),
    ("zrange", |c, a| show_range(c, a[1], parse(a, 2, Form::New)?)),
    ("zrevrange", |c, a| show_range(c, a[1], parse(a, 2, Form::Rank)?)),
    ("zrangebyscore", |c, a| show_range(c, a[1], parse(a, 2, Form::Score(false))?)),
    ("zrevrangebyscore", |c, a| show_range(c, a[1], parse(a, 2, Form::Score(true))?)),
    ("zrangebylex", |c, a| show_range(c, a[1], parse(a, 2, Form::Name(false))?)),
    ("zrevrangebylex", |c, a| show_range(c, a[1], parse(a, 2, Form::Name(true))?)),
    ("zrangestore", |c, a| {
        let q = parse(a, 3, Form::Store)?;
        let mut new = ZSet::default();
        c.zset(a[2], |_, z| {
            if let Some(z) = z {
                q.walk(z, |m, s| {
                    m.with(|m| add(&mut new, m, s));
                });
            }
        })?;
        store(c, a[1], new);
        Ok(())
    }),
    ("zremrangebyrank", |c, a| {
        let r = Range::Rank(text::int(a[2]).ok_or(NOT_INT)?, text::int(a[3]).ok_or(NOT_INT)?);
        remove_range(c, a[1], r)
    }),
    ("zremrangebyscore", |c, a| remove_range(c, a[1], scores(a[2], a[3])?)),
    ("zremrangebylex", |c, a| remove_range(c, a[1], names(a[2], a[3])?)),
    ("zpopmin", |c, a| pop(c, a, false)),
    ("zpopmax", |c, a| pop(c, a, true)),
    ("bzpopmin", |c, a| wait_pop(c, a, false)),
    ("bzpopmax", |c, a| wait_pop(c, a, true)),
    ("zmpop", |c, a| {
        let (keys, max, count) = many(a, 1)?;
        if !pop_many(c, keys, max, count)? {
            c.out.nil_array();
        }
        Ok(())
    }),
    ("bzmpop", |c, a| {
        let until = c.deadline(a[1], false)?;
        let (keys, max, count) = many(a, 2)?;
        if pop_many(c, keys, max, count)? {
            return Ok(());
        }
        if !c.may_block() {
            c.out.nil_array();
            return Ok(());
        }
        c.wait_for(keys, until, Nil::Array, Why::Pop(Kind::ZSet));
        Ok(())
    }),
    ("zrandmember", zrandmember),
    ("zscan", |c, a| {
        let opt = super::keys::scan_options(a, 2, false, false)?;
        c.zset(a[1], |o, z| {
            let (mut b, mut n) = (Out::new(false), 0);
            let next = z.map_or(0, |z| {
                z.scan(opt.cursor, opt.count, |m, s| {
                    if opt.pattern.is_none_or(|p| m.with(|k| text::glob(p, k, false))) {
                        b.item(m);
                        b.double(s);
                        n += 2;
                    }
                })
            });
            o.array(2);
            o.text(&next.to_string());
            o.array(n);
            o.raw(&b.b);
        })
    }),
    ("zunion", |c, a| combine(c, a, Op::Union, false)),
    ("zinter", |c, a| combine(c, a, Op::Inter, false)),
    ("zdiff", |c, a| combine(c, a, Op::Diff, false)),
    ("zunionstore", |c, a| combine(c, a, Op::Union, true)),
    ("zinterstore", |c, a| combine(c, a, Op::Inter, true)),
    ("zdiffstore", |c, a| combine(c, a, Op::Diff, true)),
    ("zintercard", |c, a| {
        let n = text::int(a[1]).ok_or(NOT_INT)?;
        if n < 1 {
            return Err(format!("ERR at least 1 input key is needed for '{}' command", c.cmd.name).into());
        }
        let n = n as usize;
        if n > a.len() - 2 {
            return Err(SYNTAX);
        }
        let most = match &a[2 + n..] {
            [] => 0,
            [w, v] if is(w, "limit") => text::int(v).filter(|n| *n >= 0).ok_or("ERR LIMIT can't be negative")? as usize,
            _ => return Err(SYNTAX),
        };
        let v = open(c, &a[2..2 + n])?;
        let hits = from_many(c, &a[2..2 + n], v, |src| {
            let mut hits = 0;
            inter(src, |_, _| {
                hits += 1;
                hits != most
            });
            hits
        })?;
        c.out.count(hits);
        Ok(())
    }),
];

/// Sets a score and keeps track of the form the set is reported in.
pub fn add(z: &mut ZSet, m: &[u8], score: f64) -> Option<f64> {
    let old = z.set(Item::new(m), score);
    if old.is_none()
        && z.view().enc() == 0
        && (z.len() > config::ZSET_ENTRIES.size() || m.len() > config::ZSET_VALUE.size())
    {
        z.set_enc(1);
    }
    old
}
pub fn removed(c: &mut Ctx, key: &[u8], n: usize, event: &str) {
    if n > 0 {
        c.changed(CLASS, event, key);
        c.dirty += n as u64 - 1;
        if !c.exists(key) {
            c.event(GENERIC, "del", key);
        }
    }
}
/// Puts a result into its key. An empty one removes what was there.
pub fn store(c: &mut Ctx, key: &[u8], new: ZSet) {
    let n = new.len();
    let was = c.exists(key);
    if n > 0 {
        c.put(key, Value::ZSet(new), 0);
        let name = c.cmd.name.clone();
        c.changed(
            CLASS,
            if name.starts_with("geo") {
                if name == "geosearchstore" { "geosearchstore" } else { "georadiusstore" }
            } else {
                &name
            },
            key,
        );
    } else if was {
        c.remove(key);
        c.changed(GENERIC, "del", key);
    }
    c.out.count(n);
}

/// What ZADD was asked to do.
#[derive(Default, Clone, Copy)]
pub struct Rules {
    pub nx: bool,
    pub xx: bool,
    pub gt: bool,
    pub lt: bool,
    pub changes: bool,
    pub incr: bool,
}
impl Rules {
    /// Reads an option. False: it is another word.
    pub fn read(&mut self, w: &[u8]) -> bool {
        let f = match () {
            _ if is(w, "nx") => &mut self.nx,
            _ if is(w, "xx") => &mut self.xx,
            _ if is(w, "gt") => &mut self.gt,
            _ if is(w, "lt") => &mut self.lt,
            _ if is(w, "ch") => &mut self.changes,
            _ if is(w, "incr") => &mut self.incr,
            _ => return false,
        };
        *f = true;
        true
    }
}
fn zadd(c: &mut Ctx, a: Args, incrby: bool) -> Res {
    let (mut r, mut i) = (Rules { incr: incrby, ..Default::default() }, 2);
    while !incrby && i < a.len() && r.read(a[i]) {
        i += 1;
    }
    let pairs = &a[i..];
    if pairs.is_empty() || pairs.len() % 2 != 0 {
        return Err(SYNTAX);
    }
    if r.nx && r.xx {
        return Err("ERR XX and NX options at the same time are not compatible".into());
    }
    if (r.gt && r.nx) || (r.lt && r.nx) || (r.gt && r.lt) {
        return Err("ERR GT, LT, and/or NX options at the same time are not compatible".into());
    }
    if r.incr && pairs.len() > 2 {
        return Err("ERR INCR option supports a single increment-element pair".into());
    }
    let list: Option<Vec<(f64, &[u8])>> = pairs.chunks(2).map(|p| Some((text::float(p[0])?, p[1]))).collect();
    add_all(c, a[1], &list.ok_or(NOT_FLOAT)?, r)
}
/// ZADD, and GEOADD, which works the same way.
pub fn add_all(c: &mut Ctx, key: &[u8], list: &[(f64, &[u8])], r: Rules) -> Res {
    let (new, moved, last) = c.edit::<ZSet, _>(key, |_, z, e| -> Res<(usize, usize, Option<f64>)> {
        let (mut new, mut moved, mut last) = (0, 0, None);
        for &(mut s, m) in list {
            let old = z.view().score(Item::new(m));
            if (old.is_some() && r.nx) || (old.is_none() && r.xx) {
                continue;
            }
            if let Some(o) = old {
                if r.incr {
                    s += o;
                    if s.is_nan() {
                        e.same = true;
                        return Err("ERR resulting score is not a number (NaN)".into());
                    }
                }
                if (r.gt && s <= o) || (r.lt && s >= o) {
                    continue;
                }
                last = Some(s);
                if s != o {
                    add(z, m, s);
                    moved += 1;
                }
            } else {
                add(z, m, s);
                last = Some(s);
                new += 1;
            }
        }
        e.same = new + moved == 0;
        Ok((new, moved, last))
    })??;
    if new + moved > 0 {
        c.changed(CLASS, if r.incr { "zincr" } else { "zadd" }, key);
        c.dirty += (new + moved) as u64 - 1;
    }
    match last {
        _ if !r.incr => c.out.count(if r.changes { new + moved } else { new }),
        Some(s) => c.out.double(s),
        None => c.out.nil(),
    }
    Ok(())
}
fn rank(c: &mut Ctx, a: Args, rev: bool) -> Res {
    let with = match a.len() {
        3 => false,
        4 if is(a[3], "withscore") => true,
        4 => return Err(SYNTAX),
        _ => return Err(crate::exec::wrong_arity(c.cmd).into()),
    };
    c.zset(a[1], |o, z| match z.and_then(|z| z.rank(Item::new(a[2])).map(|r| (r, z.len()))) {
        Some(((i, s), n)) => {
            let i = if rev { n - 1 - i } else { i };
            if with {
                o.array(2);
            }
            o.count(i);
            if with {
                o.double(s);
            }
        }
        None if with => o.nil_array(),
        None => o.nil(),
    })
}

// ---- ranges

#[derive(Debug, Clone, Copy)]
pub enum End<'a> {
    First,
    Last,
    With(&'a [u8]),
    Without(&'a [u8]),
}
#[derive(Debug, Clone, Copy)]
pub enum Range<'a> {
    Rank(i64, i64),
    /// Lowest and highest score, each with a mark for "not this one itself".
    Score(f64, bool, f64, bool),
    Name(End<'a>, End<'a>),
}
pub fn scores<'a>(min: &[u8], max: &[u8]) -> Res<Range<'a>> {
    let one = |b: &[u8]| {
        let (b, out) = b.strip_prefix(b"(").map_or((b, false), |b| (b, true));
        text::float(b).map(|v| (v, out)).ok_or("ERR min or max is not a float")
    };
    let ((a, x), (b, y)) = (one(min)?, one(max)?);
    Ok(Range::Score(a, x, b, y))
}
fn names<'a>(min: &'a [u8], max: &'a [u8]) -> Res<Range<'a>> {
    let one = |b: &'a [u8]| match b {
        b"-" => Ok(End::First),
        b"+" => Ok(End::Last),
        [b'(', r @ ..] => Ok(End::Without(r)),
        [b'[', r @ ..] => Ok(End::With(r)),
        _ => Err("ERR min or max not valid string range item"),
    };
    Ok(Range::Name(one(min)?, one(max)?))
}
impl Range<'_> {
    /// Place of the first entry in the usual order, and how many there are.
    pub fn bounds(&self, z: ZSetRef) -> (usize, usize) {
        match *self {
            Range::Rank(a, b) => match super::strings::span(a, b, z.len()) {
                Some((a, b)) => (a, b - a + 1),
                None => (0, 0),
            },
            Range::Score(a, x, b, y) => {
                let (lo, hi) = (z.below(a, x), z.below(b, !y));
                (lo, hi.saturating_sub(lo))
            }
            Range::Name(a, b) => {
                // Entries in front of `e`, with those equal to it when `same`.
                let front = |e: End, low: bool| match e {
                    End::First => 0,
                    End::Last => z.len(),
                    End::With(k) | End::Without(k) => {
                        let same = matches!(e, End::Without(_)) == low;
                        let k = Item::new(k);
                        z.count_while(
                            |_| None,
                            |m| {
                                let o = m.cmp(&k);
                                o.is_lt() || (same && o.is_eq())
                            },
                        )
                    }
                };
                let (lo, hi) = (front(a, true), front(b, false));
                (lo, hi.saturating_sub(lo))
            }
        }
    }
}
struct Query<'a> {
    range: Range<'a>,
    rev: bool,
    skip: i64,
    most: i64,
    with: bool,
}
impl Query<'_> {
    /// First place and number of entries, in the direction asked for.
    fn span(&self, z: ZSetRef) -> (usize, usize) {
        let n = z.len();
        if let (Range::Rank(a, b), true) = (self.range, self.rev) {
            return match super::strings::span(a, b, n) {
                Some((a, b)) => (n - 1 - a, b - a + 1),
                None => (0, 0),
            };
        }
        let (from, count) = self.range.bounds(z);
        if self.skip < 0 || self.skip as usize >= count {
            return (0, 0);
        }
        let skip = self.skip as usize;
        let left = if self.most < 0 { count - skip } else { (count - skip).min(self.most as usize) };
        (if self.rev { from + count - 1 - skip } else { from + skip }, left)
    }
    fn walk(&self, z: ZSetRef, mut f: impl FnMut(Item, f64)) {
        let (from, n) = self.span(z);
        if n > 0 {
            let f = |m: Item, s: f64| {
                f(m, s);
                true
            };
            if self.rev { z.range_back(from, n, f) } else { z.range(from, n, f) }
        }
    }
}
#[derive(PartialEq, Clone, Copy)]
enum Form {
    New,
    Store,
    /// ZREVRANGE.
    Rank,
    /// ZRANGEBYSCORE, or its reverse.
    Score(bool),
    Name(bool),
}
fn parse<'a>(a: &'a [&'a [u8]], at: usize, form: Form) -> Res<Query<'a>> {
    let (mut by, mut rev) = match form {
        Form::New | Form::Store => (0, false),
        Form::Rank => (0, true),
        Form::Score(r) => (1, r),
        Form::Name(r) => (2, r),
    };
    let free = matches!(form, Form::New | Form::Store);
    let (mut skip, mut most, mut limit, mut with, mut i) = (0, -1, false, false, at + 2);
    while i < a.len() {
        match () {
            _ if form != Form::Store && is(a[i], "withscores") => with = true,
            _ if is(a[i], "limit") && i + 2 < a.len() => {
                skip = text::int(a[i + 1]).ok_or(NOT_INT)?;
                most = text::int(a[i + 2]).ok_or(NOT_INT)?;
                limit = true;
                i += 2;
            }
            _ if free && is(a[i], "rev") => rev = true,
            _ if free && by == 0 && is(a[i], "bylex") => by = 2,
            _ if free && by == 0 && is(a[i], "byscore") => by = 1,
            _ => return Err(SYNTAX),
        }
        i += 1;
    }
    if limit && by == 0 {
        return Err("ERR syntax error, LIMIT is only supported in combination with either BYSCORE or BYLEX".into());
    }
    if with && by == 2 {
        return Err("ERR syntax error, WITHSCORES not supported in combination with BYLEX".into());
    }
    let (x, y) = if rev && by != 0 { (a[at + 1], a[at]) } else { (a[at], a[at + 1]) };
    let range = match by {
        0 => Range::Rank(text::int(x).ok_or(NOT_INT)?, text::int(y).ok_or(NOT_INT)?),
        1 => scores(x, y)?,
        _ => names(x, y)?,
    };
    Ok(Query { range, rev, skip, most, with })
}
/// One entry of a reply, with its score where that was asked for.
pub fn show(o: &mut Out, m: Item, s: f64, with: bool) {
    if with && o.v3 {
        o.array(2);
    }
    o.item(m);
    if with {
        o.double(s);
    }
}
fn show_range(c: &mut Ctx, key: &[u8], q: Query) -> Res {
    c.zset(key, |o, z| {
        let Some(z) = z else { return o.array(0) };
        let (from, n) = q.span(z);
        o.array(if q.with && !o.v3 { n * 2 } else { n });
        if n > 0 {
            flow::range(o, View::ZSet(z), from, n, q.rev, q.with);
        }
    })
}
fn remove_range(c: &mut Ctx, key: &[u8], r: Range) -> Res {
    let n = c.edit::<ZSet, _>(key, |_, z, e| {
        let (from, n) = r.bounds(z.view());
        if n > 0 {
            z.remove_range(from, n, |_, _| {});
        }
        e.same = n == 0;
        n
    })?;
    let name = c.cmd.name.clone();
    removed(c, key, n, &name);
    c.out.count(n);
    Ok(())
}

// ---- taking entries away

fn pop_event(max: bool) -> &'static str {
    if max { "zpopmax" } else { "zpopmin" }
}
/// Takes up to `n` entries from one end.
fn take(z: &mut ZSet, max: bool, n: usize) -> Vec<(Vec<u8>, f64)> {
    let len = z.len();
    let n = n.min(len);
    let mut v = Vec::with_capacity(n);
    if n > 0 {
        z.remove_range(if max { len - n } else { 0 }, n, |m, s| v.push((m.to_vec(), s)));
    }
    if max {
        v.reverse();
    }
    v
}
fn pop(c: &mut Ctx, a: Args, max: bool) -> Res {
    if a.len() > 3 {
        return Err(SYNTAX);
    }
    let count = match a.get(2) {
        None => None,
        Some(b) => {
            Some(text::int(b).filter(|n| *n >= 0).ok_or("ERR value is out of range, must be positive")? as usize)
        }
    };
    let n = c.edit::<ZSet, _>(a[1], |o, z, e| {
        let v = take(z, max, count.unwrap_or(1));
        e.same = v.is_empty();
        let nested = count.is_some() && o.v3;
        o.array(if nested { v.len() } else { v.len() * 2 });
        for (m, s) in &v {
            if nested {
                o.array(2);
            }
            o.bulk(m);
            o.double(*s);
        }
        v.len()
    })?;
    removed(c, a[1], n, pop_event(max));
    Ok(())
}
fn many<'a>(a: &'a [&'a [u8]], at: usize) -> Res<(&'a [&'a [u8]], bool, usize)> {
    let n = text::int(a[at]).filter(|n| *n > 0).ok_or("ERR numkeys should be greater than 0")? as usize;
    let rest = at + 1 + n;
    if n > a.len() || rest >= a.len() {
        return Err(SYNTAX);
    }
    let max = match () {
        _ if is(a[rest], "max") => true,
        _ if is(a[rest], "min") => false,
        _ => return Err(SYNTAX),
    };
    let mut count = 1;
    match &a[rest + 1..] {
        [] => {}
        [w, v] if is(w, "count") => {
            count = text::int(v).filter(|n| *n > 0).ok_or("ERR count should be greater than 0")? as usize
        }
        _ => return Err(SYNTAX),
    }
    Ok((&a[at + 1..rest], max, count))
}
fn send_pop(c: &mut Ctx, key: &[u8], max: bool, n: usize) {
    c.send(&[if max { b"ZPOPMAX" } else { b"ZPOPMIN" }, key, &IntText::new(n as i64)]);
}
fn pop_many(c: &mut Ctx, keys: Args, max: bool, count: usize) -> Res<bool> {
    for k in keys {
        if !c.check_kind(k, Kind::ZSet)? {
            continue;
        }
        let n = c.edit::<ZSet, _>(k, |o, z, _| {
            let v = take(z, max, count);
            o.array(2);
            o.bulk(k);
            o.array(v.len());
            for (m, s) in &v {
                o.array(2);
                o.bulk(m);
                o.double(*s);
            }
            v.len()
        })?;
        removed(c, k, n, pop_event(max));
        send_pop(c, k, max, n);
        return Ok(true);
    }
    Ok(false)
}
fn wait_pop(c: &mut Ctx, a: Args, max: bool) -> Res {
    let keys = &a[1..a.len() - 1];
    let until = c.deadline(a[a.len() - 1], false)?;
    for k in keys {
        if !c.check_kind(k, Kind::ZSet)? {
            continue;
        }
        c.edit::<ZSet, _>(k, |o, z, _| {
            let v = take(z, max, 1);
            o.array(3);
            o.bulk(k);
            o.bulk(&v[0].0);
            o.double(v[0].1);
        })?;
        removed(c, k, 1, pop_event(max));
        send_pop(c, k, max, 1);
        return Ok(());
    }
    if !c.may_block() {
        c.out.nil_array();
        return Ok(());
    }
    c.wait_for(keys, until, Nil::Array, Why::Pop(Kind::ZSet));
    Ok(())
}
fn zrandmember(c: &mut Ctx, a: Args) -> Res {
    let mut rng = c.t.l.rng.split();
    if a.len() == 2 {
        return c.zset(a[1], |o, z| match z {
            Some(z) => z.range(rng.below(z.len() as u64) as usize, 1, |m, _| {
                o.item(m);
                false
            }),
            None => o.nil(),
        });
    }
    let with = match a.len() {
        3 => false,
        4 if is(a[3], "withscores") => true,
        _ => return Err(SYNTAX),
    };
    let count = sample_size(a[2])?;
    if with && !(-(i64::MAX / 2)..=i64::MAX / 2).contains(&count) {
        return Err("ERR value is out of range".into());
    }
    let most = crate::net::most_output(c.me);
    c.zset(a[1], |o, z| {
        let Some(z) = z.filter(|_| count != 0) else { return o.array(0) };
        let (len, n) = (z.len(), count.unsigned_abs() as usize);
        // The same entry may come again when the count is negative.
        let places = match count {
            1.. if n < len => pick(&mut rng, len, n),
            _ => vec![],
        };
        let n = if count < 0 { n } else { n.min(len) };
        o.array(if with && !o.v3 { n * 2 } else { n });
        // One walk is cheaper than many searches.
        let mut all = vec![];
        if n > 64 && len / 64 < n {
            z.range(0, len, |m, s| {
                all.push((m.to_vec(), s));
                true
            });
        }
        for i in 0..n {
            let p = match count {
                ..0 => rng.below(len as u64) as usize,
                _ => places.get(i).copied().unwrap_or(i),
            };
            if let Some((m, s)) = all.get(p) {
                show(o, Item::new(m), *s, with);
            } else {
                z.range(p, 1, |m, s| {
                    show(o, m, s, with);
                    false
                });
            }
            if o.at() > most {
                break;
            }
        }
    })
}

// ---- several sets

#[derive(Clone, Copy, PartialEq)]
enum Op {
    Union,
    Inter,
    Diff,
}
/// A sorted set, or a set whose members all count as 1.
#[derive(Clone, Copy)]
enum Source<'a> {
    Scores(ZSetRef<'a>),
    Ones(SetRef<'a>),
}
impl Source<'_> {
    fn len(&self) -> usize {
        match self {
            Source::Scores(z) => z.len(),
            Source::Ones(s) => s.len(),
        }
    }
    fn score(&self, m: Item) -> Option<f64> {
        match self {
            Source::Scores(z) => z.score(m),
            Source::Ones(s) => s.has(m).then_some(1.0),
        }
    }
    fn each(&self, mut f: impl FnMut(Item, f64) -> bool) {
        match self {
            Source::Scores(z) => z.range(0, z.len(), f),
            Source::Ones(s) => s.each(|e| f(e.key, 1.0)),
        }
    }
}
fn source<'a>(v: &View<'a>) -> Option<Source<'a>> {
    match v {
        View::ZSet(z) => Some(Source::Scores(*z)),
        View::Set(s) => Some(Source::Ones(*s)),
        _ => None,
    }
}
fn open(c: &mut Ctx, keys: &[&[u8]]) -> Res<Vec<Option<Opened>>> {
    let v: Vec<Option<Opened>> = keys.iter().map(|k| c.open(k)).collect();
    if v.iter().flatten().any(|x| source(x.view()).is_none()) { Err(WRONG_TYPE) } else { Ok(v) }
}
fn sources(v: &[Option<Opened>]) -> Vec<Option<Source<'_>>> {
    v.iter().map(|x| x.as_ref().and_then(|x| source(x.view()))).collect()
}
/// Calculates something from opened keys. When there is much in them, others may use the keys meanwhile.
fn from_many<T>(c: &mut Ctx, keys: Args, v: Vec<Option<Opened>>, f: impl Fn(&[Option<Source>]) -> T) -> Res<T> {
    let src = sources(&v);
    let apart = c.apart(keys, src.iter().flatten().map(|s| s.len()).sum());
    let r = f(&src);
    drop(src);
    drop(v);
    if c.again(keys, apart) {
        // One of them has changed.
        let v = open(c, keys)?;
        return Ok(f(&sources(&v)));
    }
    Ok(r)
}
/// Calls `f` with each member that is in all sets and its scores in them, until it says false.
fn inter(v: &[Option<Source>], mut f: impl FnMut(Item, &[f64]) -> bool) {
    if v.iter().any(|s| s.is_none()) {
        return;
    }
    let all: Vec<Source> = v.iter().flatten().copied().collect();
    let small = (0..all.len()).min_by_key(|i| all[*i].len()).unwrap();
    let mut s = vec![0.0; all.len()];
    all[small].each(|m, x| {
        s[small] = x;
        for (i, o) in all.iter().enumerate() {
            if i != small {
                match o.score(m) {
                    Some(x) => s[i] = x,
                    None => return true,
                }
            }
        }
        f(m, &s)
    });
}
/// Members of a result, each once, with their scores.
#[derive(Default)]
struct Rows {
    /// The members as `Item::put` writes them, in pieces: nothing has to move when more of them come.
    text: Vec<Vec<u8>>,
    rows: Vec<Row>,
}
struct Row {
    score: f64,
    /// Number of the piece, and the place in it in the lowest 16 bits.
    at: usize,
    len: u32,
    hash: u32,
}
impl Row {
    fn text<'a>(&self, text: &'a [Vec<u8>]) -> &'a [u8] {
        &text[self.at >> 16][self.at & 0xFFFF..][..self.len as usize]
    }
    fn member<'a>(&self, text: &'a [Vec<u8>]) -> Item<'a> {
        Item::read(self.text(text), &mut 0)
    }
}
impl Rows {
    /// For at most so many.
    fn room(n: usize) -> Rows {
        Rows { text: vec![], rows: Vec::with_capacity(n) }
    }
    fn member(&self, r: &Row) -> Item<'_> {
        r.member(&self.text)
    }
    fn push(&mut self, m: Item, score: f64) {
        self.add(score, m.hash(), |t| m.put(t));
    }
    fn add(&mut self, score: f64, hash: u32, put: impl FnOnce(&mut Vec<u8>)) {
        /// A piece with that many bytes takes no more members.
        const FULL: usize = 60 << 10;
        if self.text.last().is_none_or(|t| t.len() >= FULL) {
            self.text.push(Vec::with_capacity(if self.text.is_empty() { 0 } else { 64 << 10 }));
        }
        let i = self.text.len() - 1;
        let t = &mut self.text[i];
        let from = t.len();
        put(t);
        self.rows.push(Row { score, at: i << 16 | from, len: (t.len() - from) as u32, hash });
    }
    fn clear(&mut self) {
        self.rows.clear();
        self.text.truncate(1);
        self.text.iter_mut().for_each(|t| t.clear());
    }
    /// All members of some sets. What several of them have is joined, in their order.
    fn union(src: &[(Source, f64)], join: impl Fn(f64, f64) -> f64) -> Rows {
        /// Members that are looked up at once, so that the memory they need is fetched next to each other.
        const MANY: usize = 64;
        // The last set needs no places: nothing is looked up after it.
        let last = src.len().saturating_sub(1);
        let known: usize = src[..last].iter().map(|s| s.0.len()).sum();
        let all = Rows::room(src.iter().map(|s| s.0.len()).sum());
        let mut u = Union { all, places: filled(0, (known * 2).next_power_of_two()) };
        for (i, (s, w)) in src.iter().enumerate() {
            let mut some = Rows::default();
            s.each(|m, x| {
                some.push(m, real(x * w));
                prefetch(u.place(some.rows.last().unwrap().hash) as *const u64 as *const u8);
                if some.rows.len() == MANY {
                    u.take(&mut some, i > 0, i < last, &join);
                }
                true
            });
            u.take(&mut some, i > 0, i < last, &join);
        }
        u.all
    }
    fn sort(&mut self) {
        let text = &self.text;
        // Whole sets come in order already, and the sort makes use of that.
        self.rows.sort_by(|x, y| {
            worked(1);
            x.score.partial_cmp(&y.score).unwrap().then_with(|| x.member(text).cmp(&y.member(text)))
        });
    }
    /// The rows are in order.
    fn zset(&self) -> ZSet {
        if self.rows.len() <= FEW {
            let mut z = ZSet::default();
            self.rows.iter().for_each(|r| {
                self.member(r).with(|m| add(&mut z, m, r.score));
            });
            return z;
        }
        let long = |r: &Row| self.member(r).text_len() > config::ZSET_VALUE.size();
        let enc = self.rows.len() > config::ZSET_ENTRIES.size() || self.rows.iter().any(long);
        let rows = self.rows.iter().enumerate().map(|(i, r)| {
            if let Some(r) = self.rows.get(i + 16) {
                prefetch(r.text(&self.text).as_ptr());
            }
            (r.score, r.text(&self.text), r.hash)
        });
        let bytes = self.text.iter().map(|t| t.len()).sum();
        ZSet::of(rows, bytes, enc as u8)
    }
}
/// Rows that are found by their members.
struct Union {
    all: Rows,
    /// Hash of a member and the number of its row, counted from one, or 0. Its place follows from the hash. When that is
    /// taken, the next free one does. At least half of them stay free.
    places: Vec<u64>,
}
impl Union {
    fn place(&self, hash: u32) -> &u64 {
        &self.places[hash as usize & (self.places.len() - 1)]
    }
    /// Takes over members of one set, and empties `some`. `look`: other sets may have had them. `note`: they are looked
    /// for later.
    fn take(&mut self, some: &mut Rows, look: bool, note: bool, join: impl Fn(f64, f64) -> f64) {
        let mask = self.places.len() - 1;
        if look {
            let near = |s: &Self, r: &Row| Some(*s.place(r.hash)).filter(|v| *v != 0 && v >> 32 == r.hash as u64);
            for v in some.rows.iter().filter_map(|r| near(self, r)) {
                prefetch(&self.all.rows[v as u32 as usize - 1] as *const Row as *const u8);
            }
            for v in some.rows.iter().filter_map(|r| near(self, r)) {
                prefetch(self.all.rows[v as u32 as usize - 1].text(&self.all.text).as_ptr());
            }
        }
        'row: for r in &some.rows {
            let (m, mut p) = (r.text(&some.text), r.hash as usize & mask);
            while (look || note) && self.places[p] != 0 {
                let v = self.places[p];
                if look && v >> 32 == r.hash as u64 {
                    let old = &mut self.all.rows[v as u32 as usize - 1];
                    if old.text(&self.all.text) == m {
                        old.score = join(old.score, r.score);
                        continue 'row;
                    }
                }
                p = (p + 1) & mask;
            }
            if note {
                self.places[p] = (r.hash as u64) << 32 | (self.all.rows.len() + 1) as u64;
            }
            self.all.add(r.score, r.hash, |t| t.extend_from_slice(m));
        }
        worked(some.rows.len() as u32 * 2);
        some.clear();
    }
}
/// Results up to this size are made by adding one member after the other.
pub const FEW: usize = 512;
/// Infinity minus infinity, and infinity times zero, count as zero.
fn real(x: f64) -> f64 {
    if x.is_nan() { 0.0 } else { x }
}
fn combine(c: &mut Ctx, a: Args, op: Op, keep: bool) -> Res {
    let at = 1 + keep as usize;
    let n = text::int(a[at]).ok_or(NOT_INT)?;
    if n < 1 {
        return Err(format!("ERR at least 1 input key is needed for '{}' command", c.cmd.name).into());
    }
    let (n, from) = (n as usize, at + 1);
    if n > a.len() - from {
        return Err(SYNTAX);
    }
    let v = open(c, &a[from..from + n])?;
    let (mut weights, mut how, mut with, mut i) = (vec![1.0; n], 0, false, from + n);
    while i < a.len() {
        match () {
            _ if op != Op::Diff && is(a[i], "weights") && i + n < a.len() => {
                for (w, b) in weights.iter_mut().zip(&a[i + 1..]) {
                    *w = text::float(b).ok_or("ERR weight value is not a float")?;
                }
                i += n;
            }
            _ if op != Op::Diff && is(a[i], "aggregate") && i + 1 < a.len() => {
                i += 1;
                how = ["sum", "min", "max"].iter().position(|w| is(a[i], w)).ok_or(SYNTAX)?;
            }
            _ if !keep && is(a[i], "withscores") => with = true,
            _ => return Err(SYNTAX),
        }
        i += 1;
    }
    let join = |x: f64, y: f64| match how {
        0 => real(x + y),
        1 => x.min(y),
        _ => x.max(y),
    };
    let (rows, new) = from_many(c, &a[from..from + n], v, |src| {
        let some = |s: &Option<Source>| s.as_ref().map_or(0, |s| s.len());
        let most = match op {
            Op::Inter => src.iter().map(some).min().unwrap_or(0),
            Op::Diff => some(&src[0]),
            Op::Union => 0,
        };
        let mut all = Rows::room(most);
        match op {
            Op::Inter => inter(src, |m, s| {
                all.push(m, s.iter().zip(&weights).map(|(s, w)| real(s * w)).reduce(join).unwrap());
                true
            }),
            Op::Diff => {
                if let Some(first) = src[0] {
                    first.each(|m, s| {
                        if !src[1..].iter().flatten().any(|o| o.score(m).is_some()) {
                            all.push(m, s);
                        }
                        true
                    });
                }
            }
            Op::Union => {
                let there: Vec<_> =
                    src.iter().zip(&weights).filter_map(|(s, w)| Some((s.as_ref().copied()?, *w))).collect();
                all = Rows::union(&there, join);
            }
        }
        all.sort();
        let new = keep.then(|| all.zset());
        (all, new)
    })?;
    if let Some(z) = new {
        store(c, a[1], z);
    } else {
        c.release();
        c.out.array(if with && !c.out.v3 { rows.rows.len() * 2 } else { rows.rows.len() });
        rows.rows.iter().for_each(|r| {
            show(&mut c.out, rows.member(r), r.score, with);
            worked(1);
        });
    }
    Ok(())
}
