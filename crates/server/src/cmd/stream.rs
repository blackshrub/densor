//! Streams and their consumer groups.
use super::admin::{help_lines, no_sub};
use super::{List, is};
use crate::changes::{self, Ask, Found, Part};
use crate::client::state;
use crate::config;
use crate::exec::{Args, Ctx, Fail, NO_KEY, NOT_INT, Nil, Res, SYNTAX, Why, wrong_arity};
use crate::notify::STREAM;
use crate::resp::Out;
use crate::text;
use densor_store::bytes::Item;
use densor_store::stream::{Consumer, Fields, Group, Id, Pending, Stream};
use std::borrow::Cow;
use std::sync::Arc;

pub const LIST: List = &[
    ("xadd", xadd),
    ("xtrim", xtrim),
    ("xlen", |c, a| {
        if changes::of(c, a[1]).is_some() {
            return Err(
                "ERR the length of the change stream is not known, XINFO STREAM tells its first and last ID".into()
            );
        }
        c.stream(a[1], |o, s| o.count(s.map_or(0, |s| s.len())))
    }),
    ("xrange", |c, a| xrange(c, a, false)),
    ("xrevrange", |c, a| xrange(c, a, true)),
    ("xread", xread),
    ("xreadgroup", xreadgroup),
    ("xdel", xdel),
    ("xdelex", |c, a| delete_with_groups(c, a, None)),
    ("xackdel", |c, a| delete_with_groups(c, a, Some(a[2]))),
    ("xsetid", xsetid),
    ("xack", xack),
    ("xpending", xpending),
    ("xclaim", xclaim),
    ("xautoclaim", xautoclaim),
    ("xgroup", |c, _| Err(no_sub(c.cmd))),
    ("xgroup|create", group_create),
    ("xgroup|setid", group_setid),
    ("xgroup|destroy", group_destroy),
    ("xgroup|createconsumer", |c, a| {
        let now = c.now;
        let new = edit_group(c, a[2], a[3], None, |_, _, g, e| {
            e.same = consumer(g, a[4], now).1.is_none();
            !e.same
        })?;
        if new {
            c.changed(STREAM, "xgroup-createconsumer", a[2]);
        }
        c.out.int(new as i64);
        Ok(())
    }),
    ("xgroup|delconsumer", |c, a| {
        let n = edit_group(c, a[2], a[3], None, |_, _, g, e| {
            let old = g.consumers.remove(a[4]);
            e.same = old.is_none();
            old.map(|x| x.pending.iter().filter(|i| g.pending.remove(i).is_some()).count())
        })?;
        if n.is_some() {
            c.changed(STREAM, "xgroup-delconsumer", a[2]);
        }
        c.out.count(n.unwrap_or(0));
        Ok(())
    }),
    ("xgroup|help", |c, _| {
        help_lines(
            c,
            &[
                "CREATE <key> <groupname> <id|$> [option]",
                "    Create a new consumer group. Options are:",
                "    * MKSTREAM",
                "      Create the empty stream if it does not exist.",
                "    * ENTRIESREAD entries_read",
                "      Set the group's entries_read counter (internal use).",
                "CREATECONSUMER <key> <groupname> <consumer>",
                "    Create a new consumer in the specified group.",
                "DELCONSUMER <key> <groupname> <consumer>",
                "    Remove the specified consumer.",
                "DESTROY <key> <groupname>",
                "    Remove the specified group.",
                "SETID <key> <groupname> <id|$> [ENTRIESREAD entries_read]",
                "    Set the current group ID and entries_read counter.",
            ],
        )
    }),
    ("xinfo", |c, _| Err(no_sub(c.cmd))),
    ("xinfo|stream", info_stream),
    ("xinfo|groups", |c, a| {
        let counted = changes::of(c, a[2]).is_none();
        info(c, a[2], |o, s| {
            let f = Facts::of(s);
            o.array(s.groups.len());
            for (name, g) in &s.groups {
                o.map(6);
                o.text("name");
                o.bulk(name);
                named(o, "consumers", g.consumers.len());
                named(o, "pending", g.pending.len());
                progress(o, &f, g, counted);
            }
            Ok(())
        })
    }),
    ("xinfo|consumers", |c, a| {
        let now = c.now as i64;
        info(c, a[2], |o, s| {
            let g = s.groups.get(a[3]).ok_or_else(|| no_group(a[3], a[2]))?;
            o.array(g.consumers.len());
            for (name, x) in &g.consumers {
                o.map(4);
                o.text("name");
                o.bulk(name);
                named(o, "pending", x.pending.len());
                o.text("idle");
                o.int((now - x.seen as i64).max(0));
                o.text("inactive");
                o.int(if x.active == 0 { -1 } else { (now - x.active as i64).max(0) });
            }
            Ok(())
        })
    }),
    ("xinfo|help", |c, _| {
        help_lines(
            c,
            &[
                "CONSUMERS <key> <groupname>",
                "    Show consumers of <groupname>.",
                "GROUPS <key>",
                "    Show the stream consumer groups.",
                "STREAM <key> [FULL [COUNT <count>]",
                "    Show information about the stream.",
            ],
        )
    }),
];

const BAD_ID: Fail = Fail(Cow::Borrowed("ERR Invalid stream ID specified as stream command argument"));
/// Entries of a stream may not be larger than this in all.
const MOST: usize = 1 << 30;

/// `ms-seq`, or only `ms`, and then `seq` is the second part.
fn id_or(b: &[u8], seq: u64) -> Option<Id> {
    let n = |b: &[u8]| std::str::from_utf8(b).ok()?.parse::<u64>().ok();
    match b.iter().position(|c| *c == b'-') {
        Some(i) => Some(Id { ms: n(&b[..i])?, seq: n(&b[i + 1..])? }),
        None => Some(Id { ms: n(b)?, seq }),
    }
}
fn id(b: &[u8]) -> Res<Id> {
    id_or(b, 0).ok_or(BAD_ID)
}
/// One end of a range. `(` in front leaves the id itself out.
fn bound(b: &[u8], low: bool) -> Res<Id> {
    let seq = if low { 0 } else { u64::MAX };
    match b {
        b"-" => Ok(Id::ZERO),
        b"+" => Ok(Id::MAX),
        [b'(', b @ ..] if !b.is_empty() => {
            let i = id_or(b, seq).ok_or(BAD_ID)?;
            let end = if low { "start" } else { "end" };
            let i = if low { i.next() } else { i.prev() };
            i.ok_or_else(|| format!("ERR invalid {end} ID for the interval").into())
        }
        _ => id_or(b, seq).ok_or(BAD_ID),
    }
}
/// The text of an id. It starts at the number that comes with it.
fn digits(id: Id) -> ([u8; 41], usize) {
    let (mut t, mut at) = ([b'-'; 41], 41);
    for (i, mut n) in [id.seq, id.ms].into_iter().enumerate() {
        at -= i;
        loop {
            at -= 1;
            t[at] = b'0' + (n % 10) as u8;
            n /= 10;
            if n == 0 {
                break;
            }
        }
    }
    (t, at)
}
fn id_text(id: Id) -> Vec<u8> {
    let (t, at) = digits(id);
    t[at..].to_vec()
}
fn put_id(o: &mut Out, id: Id) {
    let (t, at) = digits(id);
    o.bulk(&t[at..])
}
fn entry(o: &mut Out, id: Id, f: &Fields) {
    o.array(2);
    put_id(o, id);
    o.array(f.len() * 2);
    for (k, v) in f {
        o.item(*k);
        o.item(*v);
    }
}
/// Writes the entry with this id. False: it is not there.
fn one(o: &mut Out, s: &Stream, id: Id) -> bool {
    let mut hit = false;
    s.range(id, id, |id, f| {
        entry(o, id, f);
        hit = true;
        false
    });
    hit
}
fn no_group(group: &[u8], key: &[u8]) -> Fail {
    format!("NOGROUP No such consumer group '{}' for key name '{}'", text::lossy(group), text::lossy(key)).into()
}
fn neither(key: &[u8], what: &str, group: &[u8], end: &str) -> Fail {
    format!("NOGROUP No such key '{}' or {what} '{}'{end}", text::lossy(key), text::lossy(group)).into()
}
fn bad_sub(c: &Ctx, w: &[u8]) -> Fail {
    let name = c.cmd.name.split('|').next().unwrap_or("").to_uppercase();
    let w = text::lossy(&w[..w.len().min(128)]);
    format!("ERR unknown subcommand or wrong number of arguments for '{w}'. Try {name} HELP.").into()
}
fn obeyed(c: &Ctx) -> bool {
    c.me.flags & state::PRIMARY != 0 || c.at == 0
}

/// Numbers of a stream that tell how far a group is behind.
struct Facts {
    len: usize,
    added: u64,
    first: Id,
    last: Id,
    deleted: Id,
}
impl Facts {
    fn of(s: &Stream) -> Facts {
        Facts { len: s.len(), added: s.added, first: s.first(), last: s.last, deleted: s.max_deleted }
    }
    /// How many entries were ever added up to this id, when that is certain.
    fn count_to(&self, id: Id) -> Option<u64> {
        match () {
            _ if self.added == 0 => Some(0),
            _ if self.len == 0 && id <= self.last => Some(self.added),
            _ if id != Id::ZERO && id < self.deleted => None,
            _ if id == self.last => Some(self.added),
            _ if id > self.last || (self.deleted != Id::ZERO && self.deleted >= self.first) => None,
            _ if id < self.first => Some(self.added - self.len as u64),
            _ if id == self.first => Some(self.added - self.len as u64 + 1),
            _ => None,
        }
    }
    /// Whether an entry from this id on was deleted.
    fn gaps(&self, from: Id) -> bool {
        self.len > 0 && self.deleted != Id::ZERO && from <= self.deleted
    }
    fn lag(&self, g: &Group) -> Option<i64> {
        match g.read {
            _ if self.added == 0 => Some(0),
            Some(_) if !self.gaps(g.last) && (self.len == 0 || g.last < self.first) => Some(self.len as i64),
            Some(n) if !self.gaps(g.last) => Some(self.added as i64 - n as i64),
            _ => self.count_to(g.last).map(|n| self.added as i64 - n as i64),
        }
    }
}
/// The consumer, with the news that it was made just now.
fn consumer<'a>(g: &'a mut Group, name: &[u8], now: u64) -> (&'a mut Consumer, Option<()>) {
    let new = (!g.consumers.contains_key(name)).then(|| {
        g.consumers.insert(name.into(), Consumer { seen: now, ..Consumer::default() });
    });
    (g.consumers.get_mut(name).unwrap(), new)
}
fn ack(g: &mut Group, id: Id) -> bool {
    let Some(p) = g.pending.remove(&id) else { return false };
    if let Some(c) = g.consumers.get_mut(&p.consumer) {
        c.pending.remove(&id);
    }
    true
}
/// XPENDING and XCLAIM RETRYCOUNT both use signed integers, also in the log.
fn delivery_count(old: u64, only_id: bool) -> u64 {
    old.saturating_add(!only_id as u64).min(i64::MAX as u64)
}
/// Gives an entry to a consumer, whoever had it before.
fn give(g: &mut Group, id: Id, name: &Arc<[u8]>, time: u64, count: u64) {
    let old = g.pending.insert(id, Pending { consumer: name.clone(), time, count });
    if let Some(p) = old.filter(|p| p.consumer != *name)
        && let Some(c) = g.consumers.get_mut(&p.consumer)
    {
        c.pending.remove(&id);
    }
    g.consumers.get_mut(name).unwrap().pending.insert(id);
}
/// What the log and the replicas get for an entry that belongs to a consumer now.
struct Claim {
    id: Id,
    p: Pending,
    last: Id,
}
fn send_claims(c: &mut Ctx, key: &[u8], group: &[u8], list: &[Claim]) {
    c.send_nothing();
    if !c.t.feeding {
        return;
    }
    for x in list {
        let (id, last) = (id_text(x.id), id_text(x.last));
        let (time, count) = (x.p.time.to_string(), x.p.count.to_string());
        c.send(&[
            b"XCLAIM",
            key,
            group,
            &x.p.consumer,
            b"0",
            &id,
            b"TIME",
            time.as_bytes(),
            b"RETRYCOUNT",
            count.as_bytes(),
            b"FORCE",
            b"JUSTID",
            b"LASTID",
            &last,
        ]);
    }
}
fn send_group_id(c: &mut Ctx, key: &[u8], group: &[u8], last: Id, read: Option<u64>) {
    let n = read.map_or(-1, |n| n as i64).to_string();
    c.send(&[b"XGROUP", b"SETID", key, group, &id_text(last), b"ENTRIESREAD", n.as_bytes()]);
}

/// How XADD and XTRIM shorten a stream.
struct Trim {
    most: usize,
    min: Option<Id>,
    rough: bool,
    limit: usize,
    /// Where the number or the id stands in the request.
    at: usize,
}
impl Trim {
    fn run(&self, s: &mut Stream) -> usize {
        match self.min {
            Some(Id::ZERO) => 0,
            min => s.trim(self.most, min.unwrap_or(Id::ZERO), self.rough, self.limit),
        }
    }
    /// What was done, in a form that gives the same result everywhere.
    fn exact(&self, s: &Stream) -> Vec<u8> {
        match self.min {
            Some(_) => id_text(s.first()),
            None => s.len().to_string().into_bytes(),
        }
    }
}
struct Options {
    trim: Option<Trim>,
    only_old: bool,
    /// The id, and whether its second part was given.
    id: Option<(Id, bool)>,
    at: usize,
}
fn options(c: &Ctx, a: Args, add: bool) -> Res<Options> {
    let mut x = Options { trim: None, only_old: false, id: None, at: a.len() };
    let (mut i, mut limit) = (2, None);
    while i < a.len() {
        let left = a.len() - i - 1;
        let (most, min) = (is(a[i], "maxlen"), is(a[i], "minid"));
        if add && a[i] == b"*" {
            x.at = i;
            break;
        } else if (most || min) && left > 0 {
            if x.trim.is_some() {
                return Err("ERR syntax error, MAXLEN and MINID options at the same time are not compatible".into());
            }
            let rough = left >= 2 && a[i + 1] == b"~";
            i += 1 + (rough || (left >= 2 && a[i + 1] == b"=")) as usize;
            let mut t = Trim { most: 0, min: None, rough, limit: 0, at: i };
            if min {
                t.min = Some(id(a[i])?);
            } else {
                let n = text::int(a[i]).ok_or(NOT_INT)?;
                t.most = n.try_into().or(Err("ERR The MAXLEN argument must be >= 0."))?;
            }
            x.trim = Some(t);
        } else if is(a[i], "limit") && left > 0 {
            i += 1;
            let n = text::int(a[i]).ok_or(NOT_INT)?;
            limit = Some(usize::try_from(n).or(Err("ERR The LIMIT argument must be >= 0."))?);
        } else if add && is(a[i], "nomkstream") {
            x.only_old = true;
        } else if add {
            x.id = Some(match a[i] {
                [ms @ .., b'-', b'*'] => (id_or(ms, 0).filter(|_| !ms.contains(&b'-')).ok_or(BAD_ID)?, false),
                b => (id(b)?, true),
            });
            x.at = i;
            break;
        } else {
            return Err(SYNTAX);
        }
        i += 1;
    }
    let Some(t) = &mut x.trim else {
        return match limit {
            Some(1..) => Err("ERR syntax error, LIMIT cannot be used without specifying a trimming strategy".into()),
            _ if !add => Err("ERR syntax error, XTRIM must be called with a trimming strategy".into()),
            _ => Ok(x),
        };
    };
    if !obeyed(c) {
        t.limit = match limit {
            Some(_) if !t.rough => {
                return Err("ERR syntax error, LIMIT cannot be used without the special ~ option".into());
            }
            Some(n) => n,
            None if t.rough => match config::STREAM_ENTRIES.size() * 100 {
                0 => 10_000,
                n => n.min(1_000_000),
            },
            None => 0,
        };
    }
    Ok(x)
}
fn xadd(c: &mut Ctx, a: Args) -> Res {
    changes::only_read(c, a[1])?;
    let x = options(c, a, true)?;
    let f = &a[a.len().min(x.at + 1)..];
    if f.len() < 2 || f.len() % 2 == 1 {
        return Err(wrong_arity(c.cmd).into());
    }
    if x.id == Some((Id::ZERO, true)) {
        return Err("ERR The ID specified in XADD must be greater than 0-0".into());
    }
    if f.iter().map(|b| b.len()).sum::<usize>() > MOST {
        return Err("ERR Elements are too large to be stored".into());
    }
    let f: Vec<_> = f.chunks(2).map(|p| (Item::new(p[0]), Item::new(p[1]))).collect();
    let (now, feeding) = (c.now, c.t.feeding);
    let done = c.edit::<Arc<Stream>, _>(a[1], |o, s, e| -> Res<_> {
        e.same = true;
        if !e.found && x.only_old {
            o.nil();
            return Ok(None);
        }
        let last = s.last;
        let next = last
            .next()
            .ok_or(Fail::from("ERR The stream has exhausted the last possible ID, unable to add more items"))?;
        let id = match x.id {
            None if now > last.ms => Id { ms: now, seq: 0 },
            None => next,
            Some((id, false)) if id.ms == last.ms && next.ms == last.ms => next,
            Some((id, _)) => id,
        };
        if id <= last {
            let e = "ERR The ID specified in XADD is equal or smaller than the target stream top item";
            return Err(e.into());
        }
        e.same = false;
        let s = Arc::make_mut(s);
        s.append(id, &f, config::STREAM_ENTRIES.size(), config::STREAM_BYTES.size());
        put_id(o, id);
        let gone = x.trim.as_ref().map_or(0, |t| t.run(s));
        let exact = x.trim.as_ref().filter(|t| t.rough && feeding).map(|t| t.exact(s));
        Ok(Some((id, gone, exact)))
    })??;
    let Some((id, gone, exact)) = done else { return Ok(()) };
    c.changed(STREAM, "xadd", a[1]);
    if gone > 0 {
        c.event(STREAM, "xtrim", a[1]);
    }
    if feeding && (exact.is_some() || !matches!(x.id, Some((_, true)))) {
        let id = id_text(id);
        send_exact(c, a, x.trim.as_ref().zip(exact), Some((x.at, &id)));
    }
    Ok(())
}
/// Sends the request with the values that were really used.
fn send_exact(c: &mut Ctx, a: Args, trim: Option<(&Trim, Vec<u8>)>, id: Option<(usize, &[u8])>) {
    let mut v = a.to_vec();
    if let Some((t, exact)) = &trim {
        (v[t.at - 1], v[t.at]) = (b"=", exact);
    }
    if let Some((at, id)) = id {
        v[at] = id;
    }
    c.send(&v);
}
fn xtrim(c: &mut Ctx, a: Args) -> Res {
    changes::only_read(c, a[1])?;
    let t = options(c, a, false)?.trim.unwrap();
    let (gone, exact) = c.edit::<Arc<Stream>, _>(a[1], |_, s, e| {
        e.same = true;
        if !e.found {
            return (0, vec![]);
        }
        let s = Arc::make_mut(s);
        let gone = t.run(s);
        e.same = gone == 0;
        (gone, t.exact(s))
    })?;
    if gone > 0 {
        c.changed(STREAM, "xtrim", a[1]);
        c.dirty += gone as u64 - 1;
        if t.rough && c.t.feeding {
            send_exact(c, a, Some((&t, exact)), None);
        }
    }
    c.out.count(gone);
    Ok(())
}
fn xrange(c: &mut Ctx, a: Args, back: bool) -> Res {
    let (lo, hi) = if back { (a[3], a[2]) } else { (a[2], a[3]) };
    let (lo, hi) = (bound(lo, true)?, bound(hi, false)?);
    let mut most = usize::MAX;
    let mut i = 4;
    while i < a.len() {
        if !is(a[i], "count") || i + 1 >= a.len() {
            return Err(SYNTAX);
        }
        // -1 stands for all, as without the option.
        most = match text::int(a[i + 1]).ok_or(NOT_INT)? {
            -1 => usize::MAX,
            n => n.max(0) as usize,
        };
        i += 2;
    }
    if let Some(pattern) = changes::of(c, a[1]).filter(|_| most != 0) {
        changes::allowed(c, a, a[1], &pattern)?;
        let part = if back { Part::Back(lo, hi) } else { Part::On(lo.prev().unwrap_or(lo), hi) };
        let ask = Ask { db: c.me.db as u32, pattern, part, most, all: true, wait: None, moves: false };
        if let Some(f) = changes::find(c, ask)? {
            c.out.array(f.ids.len());
            c.out.raw(&f.b);
        }
        return Ok(());
    }
    c.stream(a[1], |o, s| {
        let Some(s) = s else { return o.array(0) };
        if most == 0 {
            return o.nil_array();
        }
        let (at, mut n) = (o.at(), 0);
        let f = |id, f: &Fields| {
            entry(o, id, f);
            n += 1;
            n < most
        };
        if back {
            s.range_back(lo, hi, f)
        } else {
            s.range(lo, hi, f)
        }
        o.close(at, |o| o.array(n));
    })
}

struct Read<'a> {
    until: Option<u64>,
    /// 0 stands for all.
    count: usize,
    keys: &'a [&'a [u8]],
    ids: &'a [&'a [u8]],
    /// Where the ids start in the request.
    at: usize,
    group: Option<(&'a [u8], &'a [u8])>,
    noack: bool,
}
impl<'a> Read<'a> {
    /// The only key: the change stream has a thread of its own that reads it, and other keys have none.
    fn alone(&self) -> Res<&'a [u8]> {
        match self.keys {
            [k] => Ok(k),
            _ => Err("ERR the change stream is read by itself, without other keys".into()),
        }
    }
    fn most(&self) -> usize {
        if self.count == 0 { usize::MAX } else { self.count }
    }
    /// So long the change stream may wait, see `Ask`.
    fn wait(&self, c: &Ctx) -> Option<u64> {
        self.until.map(|u| if u == 0 { 0 } else { u.saturating_sub(c.now).max(1) })
    }
}
fn read_options<'a>(c: &Ctx, a: Args<'a>, grouped: bool) -> Res<Read<'a>> {
    let mut r = Read { until: None, count: 0, keys: &[], ids: &[], at: 0, group: None, noack: false };
    let mut i = 1;
    let only = |o: &str| -> Fail {
        format!("ERR The {o} option is only supported by XREADGROUP. You called XREAD instead.").into()
    };
    while i < a.len() {
        let left = a.len() - i - 1;
        if is(a[i], "block") && left > 0 {
            if c.me.flags & state::SCRIPT != 0 {
                return Err(format!("ERR {} command is not allowed with BLOCK option from scripts", c.cmd.name).into());
            }
            r.until = Some(c.deadline(a[i + 1], true)?);
            i += 2;
        } else if is(a[i], "count") && left > 0 {
            r.count = text::int(a[i + 1]).ok_or(NOT_INT)?.max(0) as usize;
            i += 2;
        } else if is(a[i], "streams") && left > 0 {
            let l = &a[i + 1..];
            if l.len() % 2 != 0 {
                let sign = if grouped { '>' } else { '$' };
                return Err(format!(
                    "ERR Unbalanced '{}' list of streams: for each stream key an ID or '{sign}' must be specified.",
                    c.cmd.name
                )
                .into());
            }
            (r.keys, r.ids) = l.split_at(l.len() / 2);
            r.at = i + 1 + l.len() / 2;
            break;
        } else if is(a[i], "group") && left >= 2 {
            if !grouped {
                return Err(only("GROUP"));
            }
            r.group = Some((a[i + 1], a[i + 2]));
            i += 3;
        } else if is(a[i], "noack") {
            if !grouped {
                return Err(only("NOACK"));
            }
            r.noack = true;
            i += 1;
        } else {
            return Err(SYNTAX);
        }
    }
    if r.keys.is_empty() { Err(SYNTAX) } else { Ok(r) }
}
/// Writes the name of a stream and what `f` finds in it. Nothing is written when `f` says so.
fn section(o: &mut Out, key: &[u8], f: impl FnOnce(&mut Out) -> Option<usize>) -> bool {
    let start = o.at();
    if !o.v3 {
        o.array(2);
    }
    o.bulk(key);
    let at = o.at();
    match f(o) {
        Some(n) => o.close(at, |o| o.array(n)),
        None => o.truncate(start),
    }
    o.at() > start
}
fn close_sections(o: &mut Out, at: usize, n: usize) {
    o.close(at, |o| if o.v3 { o.map(n) } else { o.array(n) })
}
/// XREAD of the change stream, which another thread reads.
fn xread_changes(c: &mut Ctx, a: Args, r: &Read, pattern: Option<Vec<u8>>) -> Res {
    changes::allowed(c, a, r.alone()?, &pattern)?;
    let (most, wait) = (r.most(), r.wait(c));
    let db = c.me.db as u32;
    let ask = |pattern, part, most, wait| Ask { db, pattern, part, most, all: false, wait, moves: false };
    let (now, last) = (changes::end(), ask(pattern.clone(), Part::Back(Id::ZERO, Id::MAX), 1, None));
    let ask = |from| ask(pattern, Part::On(from, Id::MAX), most, wait);
    let (ask, from) = match r.ids[0] {
        b"$" => (ask(now), Some(now)),
        b"+" => match changes::find(c, last)? {
            Some(f) if f.ids.is_empty() => (ask(now), Some(now)),
            Some(f) => {
                let at = c.out.at();
                section(&mut c.out, r.keys[0], |o| {
                    o.raw(&f.b);
                    Some(1)
                });
                close_sections(&mut c.out, at, 1);
                return Ok(());
            }
            None => return Ok(()),
        },
        b">" => return Err(ONLY_GROUPS),
        b => (ask(changes::place(id(b)?)?), None),
    };
    if let Some(f) = changes::find(c, ask)? {
        found_section(&mut c.out, r.keys[0], &f);
    } else if let (Some(from), Some(b)) = (from, &mut c.block) {
        // Changes from now on count, however late the command runs again.
        let mut v: Vec<Vec<u8>> = a.iter().map(|b| b.to_vec()).collect();
        v[r.at] = id_text(from);
        b.args = Some(v);
    }
    Ok(())
}
/// Entries of the change stream as the only section of a reply.
fn found_section(o: &mut Out, key: &[u8], f: &Found) {
    if f.ids.is_empty() {
        return o.nil_array();
    }
    let at = o.at();
    section(o, key, |o| {
        o.raw(&f.b);
        Some(f.ids.len())
    });
    close_sections(o, at, 1);
}
/// XREADGROUP of the change stream. Its groups are kept in a stream without entries that has the same name.
fn read_group_changes(c: &mut Ctx, a: Args, r: &Read, pattern: Option<Vec<u8>>) -> Res {
    let (k, (group, name)) = (r.alone()?, r.group.unwrap());
    changes::allowed(c, a, k, &pattern)?;
    let from = group_place(r.ids[0])?;
    c.send_nothing();
    let (now, most) = (c.now, r.most());
    // The consumer is there from now on, also when nothing is there for it. The lock stays until the end, so the group
    // does not move meanwhile.
    let (new, mut part) = c.edit::<Arc<Stream>, _>(k, |_, s, e| {
        if !s.groups.contains_key(group) {
            e.same = true;
            return Err(neither(k, "consumer group", group, IN_READ));
        }
        let g = Arc::make_mut(s).group(group).unwrap();
        let last = g.last;
        let (x, new) = consumer(g, name, now);
        x.seen = now;
        let part = match from {
            Some(from) => {
                Part::These(from.next().map_or(vec![], |f| x.pending.range(f..).take(most).copied().collect()))
            }
            None => Part::On(last, Id::MAX),
        };
        Ok((new.is_some(), part))
    })??;
    let wait = if from.is_none() { r.wait(c) } else { None };
    changes::has_groups(c.me.db, k);
    let mut read = Delivered { new, ..Delivered::default() };
    let (db, mut moved) = (c.me.db as u32, None);
    let found = loop {
        let ask = Ask { db, pattern: pattern.clone(), part, most, all: false, wait, moves: from.is_none() };
        let found = changes::find(c, ask);
        // Nothing is there for the group up to a place far from its own, so it goes on from there.
        let Some(to) = found.as_ref().ok().and_then(|f| f.as_ref()?.to) else { break found };
        c.edit::<Arc<Stream>, _>(k, |_, s, _| Arc::make_mut(s).group(group).unwrap().last = to)?;
        (part, moved) = (Part::On(to, Id::MAX), Some(to));
    };
    if let Ok(Some(f)) = &found {
        c.edit::<Arc<Stream>, _>(k, |o, s, _| {
            let g = Arc::make_mut(s).group(group).unwrap();
            if from.is_none() {
                found_section(o, k, f);
                read.take(g, None, name, &f.ids, (false, r.noack), now);
                return;
            }
            let (at, mut there) = (o.at(), vec![]);
            section(o, k, |o| {
                // Those that nobody looked for come with the next request.
                let mine = &g.consumers[name].pending;
                let mut n = 0;
                for id in f.ids.iter().filter(|id| mine.contains(id)) {
                    let b = f.get(*id).unwrap_or_default();
                    if b.is_empty() {
                        no_entry(o, *id);
                    } else {
                        o.raw(b);
                        there.push(*id);
                    }
                    n += 1;
                }
                Some(n)
            });
            close_sections(o, at, 1);
            read.take(g, None, name, &there, (true, r.noack), now);
        })?;
    }
    if let Some(to) = moved {
        read.set.get_or_insert((to, None));
    }
    read.send(c, k, group, name);
    found.map(|_| ())
}
const IN_READ: &str = " in XREADGROUP with GROUP option";
fn no_entry(o: &mut Out, id: Id) {
    o.array(2);
    put_id(o, id);
    o.nil_array();
}
/// What XREADGROUP reads: None for new entries, else those behind this ID that the consumer has not confirmed.
fn group_place(b: &[u8]) -> Res<Option<Id>> {
    if matches!(b, b"$" | b"+") {
        let what = text::lossy(b);
        return Err(format!(
            "ERR The {what} ID is meaningless in the context of XREADGROUP: you want to read the history of this \
             consumer by specifying a proper ID, or use the > ID to get new messages. The {what} ID would just \
             return an empty result set."
        )
        .into());
    }
    if b == b">" { Ok(None) } else { id(b).map(Some) }
}
/// What a consumer got from one stream.
#[derive(Default)]
struct Delivered {
    /// The consumer is new.
    new: bool,
    /// Deliveries in this read have the same consumer and time. Only the counts can differ.
    claims: Vec<(u64, Id)>,
    set: Option<(Id, Option<u64>)>,
}
impl Delivered {
    /// Notes in the group what the consumer got: entries that it had before (`old`), or new ones.
    fn take(
        &mut self,
        g: &mut Group,
        facts: Option<&Facts>,
        name: &[u8],
        read: &[Id],
        (old, noack): (bool, bool),
        now: u64,
    ) {
        if old {
            for id in read {
                let p = g.pending.get_mut(id).unwrap();
                (p.time, p.count) = (now, delivery_count(p.count, false));
                self.claims.push((p.count, *id));
            }
            return;
        }
        let Some(last) = read.last() else { return };
        for id in read {
            if let Some(facts) = facts {
                g.read = match g.read {
                    Some(n) if g.last >= facts.first && !facts.gaps(g.last) => (n < i64::MAX as u64).then(|| n + 1),
                    old if facts.added == 0 => old,
                    _ => facts.count_to(*id),
                };
            }
            g.last = *id;
        }
        // LASTID in XCLAIM alone would lose the number of entries that the group read.
        self.set = Some((*last, g.read));
        if noack {
            return;
        }
        let name = g.consumers.get_key_value(name).unwrap().0.clone();
        for id in read {
            give(g, *id, &name, now, 1);
            self.claims.push((1, *id));
        }
        g.consumers.get_mut(&name).unwrap().active = now;
    }
    /// Tells the log, the replicas and whoever listens.
    fn send(mut self, c: &mut Ctx, k: &[u8], group: &[u8], name: &[u8]) {
        if self.new {
            c.dirty += 1;
            c.event(STREAM, "xgroup-createconsumer", k);
            // Otherwise the first XCLAIM creates the consumer.
            if self.claims.is_empty() {
                c.send(&[b"XGROUP", b"CREATECONSUMER", k, group, name]);
            }
        }
        if c.t.feeding && !self.claims.is_empty() {
            let time = c.now.to_string();
            self.claims.sort_unstable();
            for batch in self.claims.chunk_by(|a, b| a.0 == b.0) {
                let count = batch[0].0.to_string();
                let ids: Vec<_> = batch.iter().map(|&(_, id)| digits(id)).collect();
                let mut v: Vec<&[u8]> = Vec::with_capacity(ids.len() + 11);
                v.extend_from_slice(&[b"XCLAIM", k, group, name, b"0"]);
                v.extend(ids.iter().map(|(b, at)| &b[*at..]));
                v.extend_from_slice(&[b"TIME", time.as_bytes(), b"RETRYCOUNT", count.as_bytes(), b"FORCE", b"JUSTID"]);
                c.send(&v);
            }
        }
        if let Some((last, read)) = self.set {
            send_group_id(c, k, group, last, read);
        }
        let delivered = !self.claims.is_empty() || self.set.is_some();
        if delivered {
            c.dirty += 1;
        }
        // Whoever watches the key hears of new places, not that a consumer read its own entries again.
        if self.new || self.set.is_some() {
            c.touched(c.me.db, k);
        }
    }
}
const ONLY_GROUPS: Fail = Fail(Cow::Borrowed(
    "ERR The > ID can be specified only when calling XREADGROUP using the GROUP <group> <consumer> option.",
));
fn xread(c: &mut Ctx, a: Args) -> Res {
    let r = read_options(c, a, false)?;
    if let Some(pattern) = r.keys.iter().find_map(|k| changes::of(c, k)) {
        return xread_changes(c, a, &r, pattern);
    }
    let mut from = vec![];
    for (k, b) in r.keys.iter().zip(r.ids) {
        let last = c.stream(k, |_, s| {
            let s = s?;
            let mut last = s.last;
            if *b == b"+" {
                // The entry in front of the last one that is still there.
                last = Id::ZERO;
                s.range_back(Id::ZERO, Id::MAX, |id, _| {
                    last = id.prev().unwrap_or(id);
                    false
                });
            }
            Some(last)
        })?;
        from.push(match *b {
            b"$" | b"+" => last.unwrap_or(Id::ZERO),
            b">" => return Err(ONLY_GROUPS),
            b => id(b)?,
        });
    }
    let (at, mut n) = (c.out.at(), 0);
    for (k, from) in r.keys.iter().zip(&from) {
        n += c.stream(k, |o, s| {
            let (Some(s), Some(from)) = (s, from.next()) else { return 0 };
            if s.last < from {
                return 0;
            }
            section(o, k, |o| {
                let mut n = 0;
                s.range(from, Id::MAX, |id, f| {
                    entry(o, id, f);
                    n += 1;
                    n != r.count
                });
                (n > 0).then_some(n)
            }) as usize
        })?;
    }
    if n > 0 {
        close_sections(&mut c.out, at, n);
        return Ok(());
    }
    let Some(until) = r.until.filter(|_| c.may_block()) else {
        c.out.nil_array();
        return Ok(());
    };
    c.wait_for(r.keys, until, Nil::Array, Why::Read);
    if r.ids.iter().any(|b| matches!(*b, b"$" | b"+")) {
        // Entries that arrive from now on count, however late the command runs again.
        let mut v: Vec<Vec<u8>> = a.iter().map(|b| b.to_vec()).collect();
        from.iter().enumerate().for_each(|(i, id)| v[r.at + i] = id_text(*id));
        c.block.as_mut().unwrap().args = Some(v);
    }
    Ok(())
}
fn xreadgroup(c: &mut Ctx, a: Args) -> Res {
    let r = read_options(c, a, true)?;
    let Some((group, name)) = r.group else {
        return Err("ERR Missing GROUP option for XREADGROUP".into());
    };
    if let Some(pattern) = r.keys.iter().find_map(|k| changes::of(c, k)) {
        return read_group_changes(c, a, &r, pattern);
    }
    let mut from = vec![];
    for (k, b) in r.keys.iter().zip(r.ids) {
        if !c.stream(k, |_, s| s.is_some_and(|s| s.groups.contains_key(group)))? {
            return Err(neither(k, "consumer group", group, IN_READ));
        }
        from.push(group_place(b)?);
    }
    c.send_nothing();
    let (at, mut n, now) = (c.out.at(), 0, c.now);
    for (k, from) in r.keys.iter().zip(&from) {
        let mut got = Delivered::default();
        n += c.edit::<Arc<Stream>, _>(k, |o, s, _| {
            let s = Arc::make_mut(s);
            let facts = Facts::of(s);
            let mut g = s.groups.remove(group).unwrap();
            let g_ = Arc::make_mut(&mut g);
            let last = g_.last;
            let (x, new) = consumer(g_, name, now);
            (x.seen, got.new) = (now, new.is_some());
            let mut read = vec![];
            let hit = section(o, k, |o| match from {
                // What this consumer has not confirmed yet.
                Some(from) => {
                    let from = from.next()?;
                    let most = if r.count == 0 { usize::MAX } else { r.count };
                    let mine: Vec<Id> = x.pending.range(from..).take(most).copied().collect();
                    for id in &mine {
                        if one(o, s, *id) {
                            read.push(*id);
                        } else {
                            no_entry(o, *id);
                        }
                    }
                    Some(mine.len())
                }
                None => {
                    let from = last.next()?;
                    if s.last >= from {
                        s.range(from, Id::MAX, |id, f| {
                            entry(o, id, f);
                            read.push(id);
                            read.len() != r.count
                        });
                    }
                    (!read.is_empty()).then_some(read.len())
                }
            });
            got.take(g_, Some(&facts), name, &read, (from.is_some(), r.noack), now);
            s.groups.insert(group.to_vec(), g);
            hit as usize
        })?;
        got.send(c, k, group, name);
    }
    if n > 0 {
        close_sections(&mut c.out, at, n);
    } else if let Some(until) = r.until.filter(|_| c.may_block()) {
        c.wait_for(r.keys, until, Nil::Array, Why::Group);
    } else {
        c.out.nil_array();
    }
    Ok(())
}

fn xdel(c: &mut Ctx, a: Args) -> Res {
    changes::only_read(c, a[1])?;
    let n = c.edit::<Arc<Stream>, _>(a[1], |_, s, e| -> Res<usize> {
        e.same = true;
        if !e.found {
            return Ok(0);
        }
        let ids = a[2..].iter().map(|b| id(b)).collect::<Res<Vec<_>>>()?;
        let s = Arc::make_mut(s);
        let n = ids.into_iter().filter(|i| s.delete(*i)).count();
        e.same = n == 0;
        Ok(n)
    })??;
    if n > 0 {
        c.changed(STREAM, "xdel", a[1]);
        c.dirty += n as u64 - 1;
    }
    c.out.count(n);
    Ok(())
}
/// XDELEX and XACKDEL: delete entries and decide what happens to those that groups still have.
fn delete_with_groups(c: &mut Ctx, a: Args, group: Option<&[u8]>) -> Res {
    changes::only_read(c, a[1])?;
    #[derive(PartialEq)]
    enum Refs {
        Keep,
        Drop,
        /// Deletes only what every group has read and confirmed.
        Confirmed,
    }
    let there = c.stream(a[1], |_, s| s.is_some_and(|s| group.is_none_or(|g| s.groups.contains_key(g))))?;
    let mut i = 2 + group.is_some() as usize;
    let mode = match a[i] {
        w if is(w, "delref") => Refs::Drop,
        w if is(w, "acked") => Refs::Confirmed,
        _ => Refs::Keep,
    };
    i += (mode != Refs::Keep || is(a[i], "keepref")) as usize;
    if a.get(i).is_none_or(|w| !is(w, "ids")) {
        return Err(SYNTAX);
    }
    let n = a.get(i + 1).and_then(|b| text::int(b)).filter(|n| *n > 0);
    let n = n.ok_or("ERR Number of IDs must be a positive integer")? as usize;
    let list = &a[i + 2..];
    if n != list.len() {
        return Err(SYNTAX);
    }
    if !there {
        c.out.array(n);
        (0..n).for_each(|_| c.out.int(-1));
        return Ok(());
    }
    let ids = list.iter().map(|b| id(b)).collect::<Res<Vec<_>>>()?;
    // Per group the ids that it does not have to confirm any more.
    let mut acks: Vec<(Vec<u8>, Vec<Id>)> = vec![];
    let mut deleted = vec![];
    let r = c.edit::<Arc<Stream>, _>(a[1], |_, s, e| {
        let s = Arc::make_mut(s);
        let mut r = vec![1; n];
        let mut mine = vec![false; n];
        if let Some(name) = group {
            let g = s.group(name).unwrap();
            for (j, id) in ids.iter().enumerate() {
                mine[j] = ack(g, *id);
                r[j] = if mine[j] { 1 } else { -1 };
            }
            let l = ids.iter().zip(&mine).filter(|x| *x.1).map(|x| *x.0).collect();
            acks.push((name.to_vec(), l));
        }
        if mode != Refs::Keep {
            let there: Vec<bool> = ids.iter().map(|i| s.has(*i)).collect();
            let names: Vec<Vec<u8>> = s.groups.keys().filter(|k| group != Some(&k[..])).cloned().collect();
            for name in names {
                let g = s.group(&name).unwrap();
                let mut l = vec![];
                for (j, id) in ids.iter().enumerate().filter(|(j, _)| r[*j] == 1).collect::<Vec<_>>() {
                    if mode == Refs::Drop {
                        l.extend(ack(g, *id).then_some(*id));
                    } else if g.pending.contains_key(id) || (there[j] && *id > g.last) {
                        r[j] = 2;
                    }
                }
                acks.push((name, l));
            }
        }
        for (j, id) in ids.iter().enumerate() {
            if r[j] == 1 {
                if s.delete(*id) {
                    deleted.push(*id);
                } else if !mine[j] {
                    r[j] = -1;
                }
            }
        }
        acks.retain(|x| !x.1.is_empty());
        e.same = acks.is_empty() && deleted.is_empty();
        r
    })?;
    let acked: usize = acks.iter().map(|x| x.1.len()).sum();
    if acked + deleted.len() > 0 {
        c.touched(c.me.db, a[1]);
        c.dirty += (acked + deleted.len()) as u64;
    }
    if !deleted.is_empty() {
        c.event(STREAM, "xdel", a[1]);
    }
    c.send_nothing();
    if c.t.feeding {
        let send = |c: &mut Ctx, head: &[&[u8]], l: &[Id]| {
            let l: Vec<Vec<u8>> = l.iter().map(|i| id_text(*i)).collect();
            let v: Vec<&[u8]> = head.iter().copied().chain(l.iter().map(|x| &x[..])).collect();
            c.send(&v);
        };
        acks.iter().for_each(|(name, l)| send(c, &[b"XACK", a[1], name], l));
        if !deleted.is_empty() {
            send(c, &[b"XDEL", a[1]], &deleted);
        }
    }
    c.out.array(n);
    r.iter().for_each(|x| c.out.int(*x));
    Ok(())
}
fn xsetid(c: &mut Ctx, a: Args) -> Res {
    changes::only_read(c, a[1])?;
    let new = id(a[2])?;
    let (mut added, mut deleted, mut i) = (None, Id::ZERO, 3);
    while i < a.len() {
        if i + 1 < a.len() && is(a[i], "entriesadded") {
            let n = text::int(a[i + 1]).ok_or(NOT_INT)?;
            added = Some(u64::try_from(n).or(Err("ERR entries_added must be positive"))?);
        } else if i + 1 < a.len() && is(a[i], "maxdeletedid") {
            deleted = id(a[i + 1])?;
            if new < deleted {
                return Err("ERR The ID specified in XSETID is smaller than the provided max_deleted_entry_id".into());
            }
        } else {
            return Err(SYNTAX);
        }
        i += 2;
    }
    c.edit::<Arc<Stream>, _>(a[1], |_, s, e| -> Res {
        e.same = true;
        if !e.found {
            return Err(NO_KEY);
        }
        if new < s.max_deleted {
            return Err("ERR The ID specified in XSETID is smaller than current max_deleted_entry_id".into());
        }
        let mut top = Id::ZERO;
        s.range_back(Id::ZERO, Id::MAX, |id, _| (top = id, false).1);
        if new < top {
            return Err("ERR The ID specified in XSETID is smaller than the target stream top item".into());
        }
        if added.is_some_and(|n| (s.len() as u64) > n) {
            let e = "ERR The entries_added specified in XSETID is smaller than the target stream length";
            return Err(e.into());
        }
        e.same = false;
        let s = Arc::make_mut(s);
        s.last = new;
        s.added = added.unwrap_or(s.added);
        if deleted != Id::ZERO {
            s.max_deleted = deleted;
        }
        Ok(())
    })??;
    c.changed(STREAM, "xsetid", a[1]);
    c.out.ok();
    Ok(())
}

/// Changes a group. `none` is the error when it is not there, without it the usual ones of XGROUP.
fn edit_group<R>(
    c: &mut Ctx,
    key: &[u8],
    group: &[u8],
    none: Option<Fail>,
    f: impl FnOnce(&mut Out, &Facts, &mut Group, &mut densor_store::db::Edit) -> R,
) -> Res<R> {
    c.edit::<Arc<Stream>, _>(key, |o, s, e| {
        if !e.found || !s.groups.contains_key(group) {
            e.same = true;
            return Err(none.unwrap_or_else(|| if e.found { no_group(group, key) } else { NO_STREAM }));
        }
        let facts = Facts::of(s);
        Ok(f(o, &facts, Arc::make_mut(s).group(group).unwrap(), e))
    })?
}
const NO_STREAM: Fail = Fail(Cow::Borrowed(
    "ERR The XGROUP subcommand requires the key to exist. Note that for CREATE you may want to use the MKSTREAM option \
     to create an empty stream automatically.",
));
/// The options of XGROUP CREATE and SETID: MKSTREAM and ENTRIESREAD.
fn group_options(c: &Ctx, a: Args, create: bool) -> Res<(bool, Option<u64>)> {
    let (mut make, mut read, mut i) = (false, None, 5);
    while i < a.len() {
        if create && is(a[i], "mkstream") {
            make = true;
            i += 1;
        } else if is(a[i], "entriesread") && i + 1 < a.len() {
            read = match text::int(a[i + 1]).ok_or(NOT_INT)? {
                -1 => None,
                n => Some(u64::try_from(n).or(Err("ERR value for ENTRIESREAD must be positive or -1"))?),
            };
            i += 2;
        } else {
            return Err(bad_sub(c, a[1]));
        }
    }
    Ok((make, read))
}
fn group_create(c: &mut Ctx, a: Args) -> Res {
    let (make, read) = group_options(c, a, true)?;
    if a.len() > 8 {
        return Err(bad_sub(c, a[1]));
    }
    let of_changes = match changes::of(c, a[2]) {
        Some(_) => Some(changes_place(a[4])?),
        None => None,
    };
    let make = make || of_changes.is_some();
    c.edit::<Arc<Stream>, _>(a[2], |_, s, e| -> Res {
        e.same = true;
        if !e.found && !make {
            return Err(NO_STREAM);
        }
        let last = match (of_changes, a[4]) {
            (Some(id), _) => id,
            (_, b"$") => s.last,
            (_, b) => id(b)?,
        };
        // A stream made for the group stays, also when there is an error later.
        if s.groups.contains_key(a[3]) {
            return Err("BUSYGROUP Consumer Group name already exists".into());
        }
        e.same = false;
        Arc::make_mut(s).groups.insert(a[3].to_vec(), Arc::new(Group { last, read, ..Group::default() }));
        Ok(())
    })??;
    c.changed(STREAM, "xgroup-create", a[2]);
    changes::has_groups(c.me.db, a[2]);
    if let Some(last) = of_changes {
        let n = read.map_or(-1, |n| n as i64).to_string();
        c.send(&[b"XGROUP", b"CREATE", a[2], a[3], &id_text(last), b"MKSTREAM", b"ENTRIESREAD", n.as_bytes()]);
    }
    c.out.ok();
    Ok(())
}
/// The place in the change stream from which a group reads.
fn changes_place(b: &[u8]) -> Res<Id> {
    match b {
        b"$" | b"+" => Ok(changes::end()),
        b"-" => Ok(Id::ZERO),
        b => changes::place(id(b)?),
    }
}
fn group_setid(c: &mut Ctx, a: Args) -> Res {
    let (_, read) = group_options(c, a, false)?;
    let of_changes = match changes::of(c, a[2]) {
        Some(_) => Some(changes_place(a[4])?),
        None => None,
    };
    edit_group(c, a[2], a[3], None, |_, f, g, e| -> Res {
        e.same = true;
        g.last = match (of_changes, a[4]) {
            (Some(id), _) => id,
            (_, b"$") => f.last,
            (_, b"-") => Id::ZERO,
            (_, b"+") => Id::MAX,
            (_, b) => id(b)?,
        };
        g.read = read;
        e.same = false;
        Ok(())
    })??;
    c.changed(STREAM, "xgroup-setid", a[2]);
    if let Some(last) = of_changes {
        send_group_id(c, a[2], a[3], last, read);
        changes::look_again();
    }
    c.out.ok();
    Ok(())
}
fn group_destroy(c: &mut Ctx, a: Args) -> Res {
    let hit = c.edit::<Arc<Stream>, _>(a[2], |_, s, e| -> Res<bool> {
        e.same = !s.groups.contains_key(a[3]);
        if !e.found {
            return Err(NO_STREAM);
        }
        Ok(!e.same && Arc::make_mut(s).groups.remove(a[3]).is_some())
    })??;
    if hit {
        c.changed(STREAM, "xgroup-destroy", a[2]);
        if changes::of(c, a[2]).is_some() {
            changes::look_again();
        }
    }
    c.out.int(hit as i64);
    Ok(())
}
fn xack(c: &mut Ctx, a: Args) -> Res {
    let n = c.edit::<Arc<Stream>, _>(a[1], |_, s, e| -> Res<usize> {
        e.same = true;
        if !s.groups.contains_key(a[2]) {
            return Ok(0);
        }
        let ids = a[3..].iter().map(|b| id(b)).collect::<Res<Vec<_>>>()?;
        let g = Arc::make_mut(s).group(a[2]).unwrap();
        let n = ids.into_iter().filter(|i| ack(g, *i)).count();
        e.same = n == 0;
        Ok(n)
    })??;
    if n > 0 {
        c.touched(c.me.db, a[1]);
        c.dirty += n as u64;
    }
    c.out.count(n);
    Ok(())
}
fn xpending(c: &mut Ctx, a: Args) -> Res {
    let mut range = None;
    if a.len() != 3 {
        if a.len() < 6 || a.len() > 9 {
            return Err(SYNTAX);
        }
        let (mut i, mut idle) = (3, 0);
        if is(a[3], "idle") {
            idle = text::int(a[4]).ok_or(NOT_INT)?.max(0) as u64;
            if a.len() < 8 {
                return Err(SYNTAX);
            }
            i = 5;
        }
        let count = text::int(a[i + 2]).ok_or(NOT_INT)?.max(0) as usize;
        range = Some((idle, bound(a[i], true)?, bound(a[i + 1], false)?, count, a.get(i + 3)));
    }
    let now = c.now;
    c.stream(a[1], |o, s| -> Res {
        let g = s.and_then(|s| s.groups.get(a[2]));
        let g = g.ok_or_else(|| neither(a[1], "consumer group", a[2], ""))?;
        let Some((idle, from, to, count, name)) = range else {
            o.array(4);
            o.count(g.pending.len());
            let (Some(first), Some(last)) = (g.pending.first_key_value(), g.pending.last_key_value()) else {
                o.nil();
                o.nil();
                o.nil_array();
                return Ok(());
            };
            put_id(o, *first.0);
            put_id(o, *last.0);
            let busy = || g.consumers.iter().filter(|x| !x.1.pending.is_empty());
            o.array(busy().count());
            for (name, x) in busy() {
                o.array(2);
                o.bulk(name);
                o.text(&x.pending.len().to_string());
            }
            return Ok(());
        };
        let (at, mut n) = (o.at(), 0);
        let mut show = |id: &Id, p: &Pending| {
            if n < count && now.saturating_sub(p.time) >= idle {
                n += 1;
                o.array(4);
                put_id(o, *id);
                o.bulk(&p.consumer);
                o.int(now.saturating_sub(p.time) as i64);
                o.int(p.count as i64);
            }
            n < count
        };
        if from <= to {
            match name {
                None => {
                    g.pending.range(from..=to).all(|(id, p)| show(id, p));
                }
                Some(name) => {
                    if let Some(x) = g.consumers.get(*name) {
                        x.pending.range(from..=to).all(|id| show(id, &g.pending[id]));
                    }
                }
            }
        }
        o.close(at, |o| o.array(n));
        Ok(())
    })?
}
fn xclaim(c: &mut Ctx, a: Args) -> Res {
    let none = || neither(a[1], "consumer group", a[2], "");
    if !c.stream(a[1], |_, s| s.is_some_and(|s| s.groups.contains_key(a[2])))? {
        return Err(none());
    }
    let idle = text::int(a[4]).ok_or("ERR Invalid min-idle-time argument for XCLAIM")?.max(0) as u64;
    let ids: Vec<Id> = a[5..].iter().map_while(|b| id_or(b, 0)).collect();
    let (now, mut time, mut tries, mut force, mut only_id) = (c.now as i64, None, None, false, false);
    let (mut last, mut i) = (Id::ZERO, 5 + ids.len());
    while i < a.len() {
        let more = i + 1 < a.len();
        let n = |what: &str| -> Res<i64> {
            text::int(a[i + 1]).ok_or_else(|| format!("ERR Invalid {what} option argument for XCLAIM").into())
        };
        match () {
            _ if is(a[i], "force") => force = true,
            _ if is(a[i], "justid") => only_id = true,
            _ if is(a[i], "idle") && more => time = Some(now.saturating_sub(n("IDLE")?)),
            _ if is(a[i], "time") && more => time = Some(n("TIME")?),
            _ if is(a[i], "retrycount") && more => tries = Some(n("RETRYCOUNT")?),
            _ if is(a[i], "lastid") && more => last = id(a[i + 1])?,
            _ => return Err(format!("ERR Unrecognized XCLAIM option '{}'", text::lossy(a[i])).into()),
        }
        i += 1 + !(is(a[i], "force") || is(a[i], "justid")) as usize;
    }
    let time = time.filter(|t| (0..=now).contains(t)).unwrap_or(now) as u64;
    let (now, obeyed) = (now as u64, obeyed(c));
    let (mut claims, mut lost) = (vec![], vec![]);
    let found = match changes::of(c, a[1]) {
        None => None,
        Some(pattern) => {
            let may = |p: Option<&Pending>| p.map_or(force, |p| now.saturating_sub(p.time) >= idle);
            let mut l: Vec<Id> = c.stream(a[1], |_, s| {
                s.map_or(vec![], |s| ids.iter().filter(|i| may(s.groups[a[2]].pending.get(i))).copied().collect())
            })?;
            l.sort_unstable();
            l.dedup();
            let Some(f) = claimed(c, a, pattern, l)? else { return Ok(()) };
            Some(f)
        }
    };
    let (new, moved) = c.edit::<Arc<Stream>, _>(a[1], |o, s, _| {
        let s = Arc::make_mut(s);
        let mut g = s.groups.remove(a[2]).unwrap();
        let g_ = Arc::make_mut(&mut g);
        let moved = last > g_.last;
        g_.last = g_.last.max(last);
        let (x, new) = consumer(g_, a[3], now);
        x.seen = now;
        let me = g_.consumers.get_key_value(a[3]).unwrap().0.clone();
        let (at, mut n) = (o.at(), 0);
        for id in ids {
            let old = g_.pending.get(&id).cloned();
            let there = match &found {
                // Nobody looked for one that somebody else had until now.
                Some(f) => match f.get(id) {
                    Some(b) => !b.is_empty(),
                    None => continue,
                },
                // Groups of the change stream have no entries beside them.
                None => s.has(id) || obeyed && s.added == 0 && old.is_some(),
            };
            if !there {
                if let Some(p) = old {
                    match found {
                        Some(_) => lost.push(id),
                        None => claims.push(Claim { id, p, last: g_.last }),
                    }
                    ack(g_, id);
                    continue;
                }
                if !(force && only_id && obeyed) {
                    continue;
                }
            }
            let count = match &old {
                None if !force => continue,
                None => 1,
                Some(p) if now.saturating_sub(p.time) < idle => continue,
                Some(p) => p.count,
            };
            let count = tries.filter(|n| *n >= 0).map_or(delivery_count(count, only_id), |n| n as u64);
            give(g_, id, &me, time, count);
            g_.consumers.get_mut(&me).unwrap().active = now;
            match &found {
                _ if only_id => put_id(o, id),
                Some(f) => o.raw(f.get(id).unwrap_or_default()),
                None => drop(one(o, s, id)),
            }
            n += 1;
            claims.push(Claim { id, p: g_.pending[&id].clone(), last: g_.last });
        }
        o.close(at, |o| o.array(n));
        s.groups.insert(a[2].to_vec(), g);
        (new.is_some(), moved)
    })?;
    after_claims(c, a, new, &claims, &lost);
    if moved && claims.is_empty() {
        let (last, read) = c.stream(a[1], |_, s| s.map(|s| (s.groups[a[2]].last, s.groups[a[2]].read)))?.unwrap();
        send_group_id(c, a[1], a[2], last, read);
        c.dirty += 1;
        c.touched(c.me.db, a[1]);
    }
    Ok(())
}
/// Finds entries of the change stream that a consumer wants to have. None: the client waits for them.
fn claimed(c: &mut Ctx, a: Args, pattern: Option<Vec<u8>>, l: Vec<Id>) -> Res<Option<Arc<Found>>> {
    changes::allowed(c, a, a[1], &pattern)?;
    let ask = Ask {
        db: c.me.db as u32,
        pattern,
        part: Part::These(l),
        most: usize::MAX,
        all: false,
        wait: None,
        moves: false,
    };
    changes::find(c, ask)
}
/// `lost`: entries of the change stream that are gone. A replica cannot see that by itself.
fn after_claims(c: &mut Ctx, a: Args, new: bool, claims: &[Claim], lost: &[Id]) {
    // An empty claim or the removal of old entries may send no XCLAIM for the new consumer.
    if new && !claims.iter().any(|x| &*x.p.consumer == a[3]) {
        c.send(&[b"XGROUP", b"CREATECONSUMER", a[1], a[2], a[3]]);
    }
    send_claims(c, a[1], a[2], claims);
    if !lost.is_empty() {
        let l: Vec<Vec<u8>> = lost.iter().map(|i| id_text(*i)).collect();
        let mut v: Vec<&[u8]> = vec![b"XACK", a[1], a[2]];
        v.extend(l.iter().map(|i| &i[..]));
        c.send(&v);
    }
    c.dirty += new as u64 + claims.len() as u64 + lost.len() as u64;
    if new {
        c.event(STREAM, "xgroup-createconsumer", a[1]);
    }
    if new || !claims.is_empty() || !lost.is_empty() {
        c.touched(c.me.db, a[1]);
    }
}
fn xautoclaim(c: &mut Ctx, a: Args) -> Res {
    let idle = text::int(a[4]).ok_or("ERR Invalid min-idle-time argument for XAUTOCLAIM")?.max(0) as u64;
    let from = bound(a[5], true)?;
    let (mut count, mut only_id, mut i) = (100usize, false, 6);
    while i < a.len() {
        if is(a[i], "count") && i + 1 < a.len() {
            let n = text::int(a[i + 1]).filter(|n| (1..=i64::MAX / 16).contains(n));
            count = n.ok_or("ERR COUNT must be > 0")? as usize;
            i += 2;
        } else if is(a[i], "justid") {
            only_id = true;
            i += 1;
        } else {
            return Err(SYNTAX);
        }
    }
    if !c.stream(a[1], |_, s| s.is_some_and(|s| s.groups.contains_key(a[2])))? {
        return Err(neither(a[1], "consumer group", a[2], ""));
    }
    let now = c.now;
    let (mut claims, mut lost) = (vec![], vec![]);
    // It looks at ten times as many entries as it may claim, so that it always ends soon.
    let looks = count.saturating_mul(10);
    let found = match changes::of(c, a[1]) {
        None => None,
        Some(pattern) => {
            let l = c.stream(a[1], |_, s| {
                let old = s.unwrap().groups[a[2]].pending.range(from..).take(looks);
                old.filter(|(_, p)| now.saturating_sub(p.time) >= idle).take(count).map(|x| *x.0).collect()
            })?;
            let Some(f) = claimed(c, a, pattern, l)? else { return Ok(()) };
            Some(f)
        }
    };
    let new = c.edit::<Arc<Stream>, _>(a[1], |o, s, _| {
        let s = Arc::make_mut(s);
        let mut g = s.groups.remove(a[2]).unwrap();
        let g_ = Arc::make_mut(&mut g);
        let (x, new) = consumer(g_, a[3], now);
        x.seen = now;
        let me = g_.consumers.get_key_value(a[3]).unwrap().0.clone();
        o.array(3);
        let (at, mut n, mut left) = (o.at(), 0, count);
        let seen: Vec<Id> = g_.pending.range(from..).take(looks).map(|x| *x.0).collect();
        let (mut end, mut deleted) = (from, vec![]);
        for id in seen {
            if left == 0 {
                break;
            }
            let p = g_.pending[&id].clone();
            let early = now.saturating_sub(p.time) < idle;
            let there = match &found {
                None => s.has(id),
                Some(_) if early => true,
                Some(f) => match f.get(id) {
                    Some(b) => !b.is_empty(),
                    // Nobody looked for what comes now: there was no room, or its time was not over yet.
                    None if f.ids.last() < Some(&id) => break,
                    None => {
                        end = id.next().unwrap_or(Id::MAX);
                        continue;
                    }
                },
            };
            end = id.next().unwrap_or(Id::MAX);
            if !there {
                match found {
                    Some(_) => lost.push(id),
                    None => claims.push(Claim { id, p, last: g_.last }),
                }
                ack(g_, id);
                deleted.push(id);
                left -= 1;
                continue;
            }
            if early {
                continue;
            }
            give(g_, id, &me, now, delivery_count(p.count, only_id));
            g_.consumers.get_mut(&me).unwrap().active = now;
            match &found {
                _ if only_id => put_id(o, id),
                Some(f) => o.raw(f.get(id).unwrap_or_default()),
                None => drop(one(o, s, id)),
            }
            n += 1;
            left -= 1;
            claims.push(Claim { id, p: g_.pending[&id].clone(), last: g_.last });
        }
        o.close(at, |o| o.array(n));
        let next = g_.pending.range(end..).next().map_or(Id::ZERO, |x| *x.0);
        o.close(at, |o| put_id(o, next));
        o.array(deleted.len());
        deleted.into_iter().for_each(|i| put_id(o, i));
        s.groups.insert(a[2].to_vec(), g);
        new.is_some()
    })?;
    after_claims(c, a, new, &claims, &lost);
    Ok(())
}

fn info(c: &mut Ctx, key: &[u8], f: impl FnOnce(&mut Out, &Stream) -> Res) -> Res {
    // The change stream is there also when it has no groups.
    let none = changes::of(c, key).map(|_| Stream::default());
    c.stream(key, |o, s| f(o, s.or(none.as_ref()).ok_or(NO_KEY)?))?
}
fn named(o: &mut Out, name: &str, n: usize) {
    o.text(name);
    o.count(n);
}
fn or_nil(o: &mut Out, n: Option<i64>) {
    match n {
        Some(n) => o.int(n),
        None => o.nil(),
    }
}
/// How far a group is.
fn progress(o: &mut Out, f: &Facts, g: &Group, counted: bool) {
    o.text("last-delivered-id");
    put_id(o, g.last);
    o.text("entries-read");
    or_nil(o, g.read.map(|n| n as i64));
    o.text("lag");
    or_nil(o, f.lag(g).filter(|_| counted));
}
fn info_stream(c: &mut Ctx, a: Args) -> Res {
    let (full, mut most) = (a.len() > 3, 10);
    if full {
        if !is(a[3], "full") || (a.len() != 4 && (a.len() != 6 || !is(a[4], "count"))) {
            return Err(bad_sub(c, a[1]));
        }
        if a.len() == 6 {
            let n = text::int(a[5]).ok_or(NOT_INT)?;
            most = if n < 0 { 10 } else { n as usize };
        }
    }
    let most = if most == 0 { usize::MAX } else { most };
    let mut ends = None;
    if let Some(pattern) = changes::of(c, a[2]) {
        changes::allowed(c, a, a[2], &pattern)?;
        let ask = |part, most| Ask {
            db: c.me.db as u32,
            pattern: pattern.clone(),
            part,
            most,
            all: false,
            wait: None,
            moves: false,
        };
        let first = ask(Part::On(Id::ZERO, Id::MAX), if full { most } else { 1 });
        let last = ask(Part::Back(Id::ZERO, Id::MAX), 1);
        let Some(first) = changes::find(c, first)? else { return Ok(()) };
        let Some(last) = changes::find(c, last)? else { return Ok(()) };
        ends = Some((first, last));
    }
    let counted = ends.is_none();
    info(c, a[2], |o, s| {
        let f = Facts::of(s);
        if let Some((first, last)) = &ends {
            // What nobody counts is left out. Many clients expect a number there, so nil would be an error for them.
            o.map(if full { 5 } else { 6 });
            for (name, id) in [
                ("last-generated-id", changes::end()),
                ("max-deleted-entry-id", Id::ZERO),
                ("recorded-first-entry-id", first.ids.first().copied().unwrap_or_default()),
            ] {
                o.text(name);
                put_id(o, id);
            }
            if !full {
                named(o, "groups", s.groups.len());
                for (name, f) in [("first-entry", first), ("last-entry", last)] {
                    o.text(name);
                    if f.ids.is_empty() { o.nil() } else { o.raw(&f.b) }
                }
                return Ok(());
            }
            o.text("entries");
            o.array(first.ids.len());
            o.raw(&first.b);
            groups_in_full(o, s, &f, most, counted);
            return Ok(());
        }
        let pieces = s.pieces();
        o.map(if full { 9 } else { 10 });
        named(o, "length", s.len());
        named(o, "radix-tree-keys", pieces);
        named(o, "radix-tree-nodes", pieces + 1);
        for (name, id) in [("last-generated-id", s.last), ("max-deleted-entry-id", s.max_deleted)] {
            o.text(name);
            put_id(o, id);
        }
        named(o, "entries-added", s.added as usize);
        o.text("recorded-first-entry-id");
        put_id(o, f.first);
        if !full {
            named(o, "groups", s.groups.len());
            for (name, back) in [("first-entry", false), ("last-entry", true)] {
                o.text(name);
                let at = o.at();
                let show = |id, f: &Fields| {
                    entry(o, id, f);
                    false
                };
                if back {
                    s.range_back(Id::ZERO, Id::MAX, show)
                } else {
                    s.range(Id::ZERO, Id::MAX, show)
                }
                if o.at() == at {
                    o.nil();
                }
            }
            return Ok(());
        }
        o.text("entries");
        let (at, mut n) = (o.at(), 0);
        s.range(Id::ZERO, Id::MAX, |id, f| {
            entry(o, id, f);
            n += 1;
            n < most
        });
        o.close(at, |o| o.array(n));
        groups_in_full(o, s, &f, most, counted);
        Ok(())
    })
}
/// All groups with what waits in them, at most `most` entries each.
fn groups_in_full(o: &mut Out, s: &Stream, f: &Facts, most: usize, counted: bool) {
    o.text("groups");
    o.array(s.groups.len());
    for (name, g) in &s.groups {
        o.map(7);
        o.text("name");
        o.bulk(name);
        progress(o, f, g, counted);
        named(o, "pel-count", g.pending.len());
        o.text("pending");
        o.array(g.pending.len().min(most));
        for (id, p) in g.pending.iter().take(most) {
            o.array(4);
            put_id(o, *id);
            o.bulk(&p.consumer);
            o.int(p.time as i64);
            o.int(p.count as i64);
        }
        o.text("consumers");
        o.array(g.consumers.len());
        for (name, x) in &g.consumers {
            o.map(5);
            o.text("name");
            o.bulk(name);
            o.text("seen-time");
            o.int(x.seen as i64);
            o.text("active-time");
            o.int(if x.active == 0 { -1 } else { x.active as i64 });
            named(o, "pel-count", x.pending.len());
            o.text("pending");
            o.array(x.pending.len().min(most));
            for id in x.pending.iter().take(most) {
                let p = &g.pending[id];
                o.array(3);
                put_id(o, *id);
                o.int(p.time as i64);
                o.int(p.count as i64);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ids_are_read_and_written() {
        for (ms, seq) in [(0, 0), (0, 1), (1, 0), (1526919030474, 55), (u64::MAX, u64::MAX)] {
            let i = Id { ms, seq };
            assert_eq!(id_text(i), format!("{ms}-{seq}").into_bytes());
            assert_eq!(id(&id_text(i)).unwrap(), i);
        }
        for bad in ["", "-", "+", "1-", "-1", "a", "1-2-3", "1-*", "18446744073709551616"] {
            assert!(id(bad.as_bytes()).is_err(), "{bad}");
        }
        assert_eq!(bound(b"(5", true).unwrap(), Id { ms: 5, seq: 1 });
        assert_eq!(bound(b"(5", false).unwrap(), Id { ms: 5, seq: u64::MAX - 1 });
        assert!(bound(b"(0-0", false).is_err() && bound(b"(", true).is_err());
    }
}
