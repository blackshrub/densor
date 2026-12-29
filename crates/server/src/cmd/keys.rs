//! Keys as such, whatever they hold.
use super::{List, is};
use crate::client::Client;
use crate::command::Command;
use crate::config;
use crate::exec::{Args, Ctx, Fail, NO_KEY, NOT_INT, Nil, Res, SYNTAX, Thread, Why};
use crate::notify::GENERIC;
use crate::server::{gate, srv};
use crate::text;
use densor_store::bytes::IntText;
use densor_store::epoch::worked;
use densor_store::record::Rec;
use densor_store::value::{Value, View};
use std::sync::atomic::Ordering::Relaxed;

pub const LIST: List = &[
    ("del", |c, a| del(c, a)),
    ("unlink", |c, a| del(c, a)),
    ("exists", |c, a| count_present(c, a, false)),
    ("touch", |c, a| count_present(c, a, true)),
    ("type", |c, a| {
        let k = c.kind(a[1]);
        c.seen(&c.key(a[1]), k.is_some());
        c.out.status(k.map_or("none", |k| k.name()));
        Ok(())
    }),
    ("expire", |c, a| expire(c, a, 1000, true)),
    ("pexpire", |c, a| expire(c, a, 1, true)),
    ("expireat", |c, a| expire(c, a, 1000, false)),
    ("pexpireat", |c, a| expire(c, a, 1, false)),
    ("ttl", |c, a| left(c, a, 1000, true)),
    ("pttl", |c, a| left(c, a, 1, true)),
    ("expiretime", |c, a| left(c, a, 1000, false)),
    ("pexpiretime", |c, a| left(c, a, 1, false)),
    ("persist", |c, a| {
        let had = c.expiry(a[1]).is_some_and(|e| e != 0);
        if had {
            c.set_expiry(a[1], 0);
            c.changed(GENERIC, "persist", a[1]);
        }
        c.out.int(had as i64);
        Ok(())
    }),
    ("rename", |c, a| rename(c, a, false)),
    ("renamenx", |c, a| rename(c, a, true)),
    ("move", move_to),
    ("copy", copy),
    ("keys", |c, a| {
        let (now, most) = (c.now, crate::net::most_output(c.me));
        let all = a[1] == b"*";
        let (mut k, mut n, at) = (vec![], 0, c.out.at());
        c.db.each(c.s, 0..c.db.segments().len(), |r| {
            if r.expired(now) || c.out.at() > most {
                return;
            }
            k.clear();
            r.put_key(&mut k);
            if all || text::glob(a[1], &k, false) {
                c.out.bulk(&k);
                n += 1;
            }
        });
        c.out.close(at, |o| o.array(n));
        Ok(())
    }),
    ("scan", scan),
    ("randomkey", |c, _| {
        let mut k = vec![];
        for _ in 0..100 {
            k.clear();
            let now = c.now;
            let mut r = std::mem::replace(&mut c.t.l.rng, densor_store::bytes::Rng(1));
            let hit = c.db.random(c.s, &mut r, |r| {
                r.put_key(&mut k);
                !r.expired(now)
            });
            c.t.l.rng = r;
            match hit {
                None => break,
                Some(false) => {
                    c.over(&k);
                    continue;
                }
                Some(true) => {
                    c.out.bulk(&k);
                    return Ok(());
                }
            }
        }
        match k.is_empty() || c.sv.may_expire() {
            true => c.out.nil(),
            // Many keys whose time is over, which must not go yet.
            false => c.out.bulk(&k),
        }
        Ok(())
    }),
    ("dbsize", |c, _| {
        c.out.count(c.db.len());
        Ok(())
    }),
    ("flushdb", |c, a| flush(c, a, Some(c.me.db))),
    ("flushall", |c, a| flush(c, a, None)),
    ("swapdb", swap),
    ("select", |c, a| {
        let n = text::int(a[1]).ok_or(NOT_INT)?;
        let n = selected(c.me, n).ok_or("ERR DB index is out of range")?;
        if n != 0 && crate::takeover::is_single() && !c.me.is_primary() {
            return Err(crate::takeover::ONE.into());
        }
        c.me.db = n;
        c.out.ok();
        Ok(())
    }),
    ("object", |c, _| Err(super::admin::no_sub(c.cmd))),
    ("object|help", super::admin::help),
    ("object|encoding", |c, a| {
        let e = encoding_of(c, a[2])?;
        c.out.text(e);
        Ok(())
    }),
    ("object|refcount", |c, a| {
        // Small numbers are one shared object in the servers clients know, and count as used by all.
        // Not while memory is limited and every key needs a use count of its own.
        let own =
            config::MAX_MEMORY.on() && ["lru", "lfu"].iter().any(|x| c.sv.config.text("maxmemory-policy").ends_with(x));
        let shared = c.look(a[2], |_, v| {
            v.map(|v| matches!(v, View::Str(b) if text::int(b).is_some_and(|n| (0..10_000).contains(&n))))
        });
        c.out.int(if shared.ok_or(NO_KEY)? && !own { i32::MAX as i64 } else { 1 });
        Ok(())
    }),
    ("object|idletime", |c, a| {
        c.kind(a[2]).ok_or(NO_KEY)?;
        if c.sv.config.text("maxmemory-policy").contains("lfu") {
            return Err("ERR An LFU maxmemory policy is selected, idle time not tracked. Please note that when \
                        switching between policies at runtime LRU and LFU data will take some time to adjust."
                .into());
        }
        c.out.int(((c.now - used_at(c, a[2])) / 1000) as i64);
        Ok(())
    }),
    ("object|freq", |c, a| {
        c.kind(a[2]).ok_or(NO_KEY)?;
        if !c.sv.config.text("maxmemory-policy").contains("lfu") {
            return Err("ERR An LFU maxmemory policy is not selected, access frequency not tracked. Please note that \
                        when switching between policies at runtime LRU and LFU data will take some time to adjust."
                .into());
        }
        // Clients know a count that starts at 5 and grows with the logarithm of the reads.
        let n = c.db.head(c.s, &c.key(a[2]), c.at, c.held).map_or(5, |r| [5, 6, 8, 12][r.reads() as usize]);
        c.out.int(n as i64);
        Ok(())
    }),
];

/// The second key of MOVE and COPY, which may be in another database.
pub fn other_db<'a>(cmd: &Command, a: Args<'a>) -> Option<(usize, &'a [u8])> {
    let n = |b: &[u8]| text::int(b).filter(|n| *n >= 0).map(|n| n as usize);
    if cmd.real() == "move" {
        return Some((n(a.get(2)?)?, a[1]));
    }
    // The last one counts.
    Some((n(a[copy_dbs(a).last()?])?, a[2]))
}
/// The database that SELECT with this number leads to.
pub fn selected(me: &Client, n: i64) -> Option<usize> {
    if config::SINGLE_DB.on() && !me.is_primary() {
        return (n >= 0).then_some(0);
    }
    usize::try_from(n).ok().filter(|n| *n < srv().store.dbs())
}
const SINGLE: &str = "ERR This is not allowed with single-database yes";
/// Places of the database numbers of COPY.
pub fn copy_dbs(a: Args) -> impl Iterator<Item = usize> {
    let mut i = 3;
    std::iter::from_fn(move || {
        while i < a.len() {
            i += 1;
            if is(a[i - 1], "db") && i < a.len() {
                i += 1;
                return Some(i - 1);
            }
        }
        None
    })
}
impl Ctx<'_> {
    pub fn set_expiry(&mut self, key: &[u8], at: u64) {
        let k = self.key(key);
        self.db.set_exp(self.s, &mut self.t.l, &k, at);
    }
}
fn del(c: &mut Ctx, a: Args) -> Res {
    let mut n = 0;
    for k in &a[1..] {
        if c.remove(k) {
            c.changed(GENERIC, "del", k);
            n += 1;
        }
        worked(4);
    }
    c.out.int(n);
    Ok(())
}
fn count_present(c: &mut Ctx, a: Args, use_them: bool) -> Res {
    let mut n = 0;
    for k in &a[1..] {
        let key = c.key(k);
        let hit = c.db.head(c.s, &key, c.at, c.held);
        if use_them {
            hit.as_ref().inspect(|r| r.seen());
        }
        c.seen(&key, hit.is_some());
        n += hit.is_some() as i64;
        worked(1);
    }
    c.out.int(n);
    Ok(())
}
fn expire(c: &mut Ctx, a: Args, unit: i64, from_now: bool) -> Res {
    let (mut nx, mut xx, mut gt, mut lt) = (false, false, false, false);
    for w in &a[3..] {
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
    let v = text::int(a[2]).ok_or(NOT_INT)?;
    let bad = || Fail(format!("ERR invalid expire time in '{}' command", c.cmd.name).into());
    let at = v.checked_mul(unit).ok_or_else(bad)?;
    let at = if from_now { at.checked_add(c.now as i64).ok_or_else(bad)? } else { at };
    let was = c.expiry(a[1]);
    let keep = match was {
        None => true,
        Some(w) => {
            (nx && w != 0) || (xx && w == 0) || (gt && (w == 0 || at <= w as i64)) || (lt && w != 0 && at >= w as i64)
        }
    };
    if keep {
        c.out.int(0);
        return Ok(());
    }
    if at <= c.now as i64 && c.sv.may_expire() && c.at != 0 {
        end_now(c, a[1]);
    } else {
        // Zero stands for no expiry, and everything this long ago is the same.
        expire_at(c, a[1], at.max(1) as u64);
    }
    c.out.int(1);
    Ok(())
}
/// A command gave a key a moment that is over already: the key goes, if there is one.
pub fn end_now(c: &mut Ctx, key: &[u8]) {
    if !c.remove(key) {
        return c.send_nothing();
    }
    c.t.st.expired.add(1);
    c.changed(GENERIC, "del", key);
    c.send(&[if c.sv.lazy_expire() { b"UNLINK" } else { b"DEL" }, key]);
}
/// Gives a key an expiry, or removes it when that moment is over already.
pub fn expire_at(c: &mut Ctx, key: &[u8], at: u64) {
    if at <= c.now && c.sv.may_expire() && c.at != 0 {
        return end_now(c, key);
    }
    c.set_expiry(key, at);
    c.changed(GENERIC, "expire", key);
    c.send(&[b"PEXPIREAT", key, &IntText::new(at as i64)]);
}
fn left(c: &mut Ctx, a: Args, unit: i64, from_now: bool) -> Res {
    let e = c.expiry(a[1]);
    c.seen(&c.key(a[1]), e.is_some());
    let v = match e {
        None => -2,
        Some(0) => -1,
        Some(e) => {
            let v = if from_now { e.saturating_sub(c.now) } else { e };
            if unit == 1 { v as i64 } else { (v.saturating_add(500) / 1000) as i64 }
        }
    };
    c.out.int(v);
    Ok(())
}
fn rename(c: &mut Ctx, a: Args, only_new: bool) -> Res {
    let (from, to) = (a[1], a[2]);
    if !c.exists(from) {
        return Err(NO_KEY);
    }
    if from == to {
        if only_new {
            c.out.int(0)
        } else {
            c.out.ok()
        }
        return Ok(());
    }
    if only_new && c.exists(to) {
        c.out.int(0);
        return Ok(());
    }
    let (v, exp) = c.db.pull(c.s, &mut c.t.l, &c.s.key(from)).expect("it is there");
    c.put(to, v, exp);
    c.changed(GENERIC, "rename_from", from);
    c.changed(GENERIC, "rename_to", to);
    if only_new {
        c.out.int(1)
    } else {
        c.out.ok()
    }
    Ok(())
}
fn move_to(c: &mut Ctx, a: Args) -> Res {
    if config::CLUSTER.on() {
        return Err("ERR MOVE is not allowed in cluster mode".into());
    }
    if config::SINGLE_DB.on() && !c.me.is_primary() {
        return Err(SINGLE.into());
    }
    let n = text::int(a[2]).ok_or(NOT_INT)?;
    if !(0..c.s.dbs() as i64).contains(&n) {
        return Err("ERR DB index is out of range".into());
    }
    let n = n as usize;
    if n == c.me.db {
        return Err("ERR source and destination objects are the same".into());
    }
    let (k, to) = (c.key(a[1]), c.s.db(n));
    crate::exec::purge(c.t, to, &k, c.at);
    if !c.exists(a[1]) || to.find(c.s, &k).is_some() {
        c.out.int(0);
        return Ok(());
    }
    let (v, exp) = c.db.pull(c.s, &mut c.t.l, &k).expect("it is there");
    to.put(c.s, &mut c.t.l, &k, v, exp);
    c.changed(GENERIC, "move_from", a[1]);
    c.changed_in(n, GENERIC, "move_to", a[1]);
    c.out.int(1);
    Ok(())
}
/// A copy of a value, with its expiry.
pub fn duplicate(c: &mut Ctx, key: &[u8]) -> Option<(Value, u64)> {
    let k = c.key(key);
    let r = c.db.head(c.s, &k, c.at, c.held)?;
    if r.has(densor_store::record::HEAP) {
        // SAFETY: only borrowed, under the lock of the key.
        let v = std::mem::ManuallyDrop::new(unsafe { Value::large(r.kind(), r.heap()) });
        return Some((v.hold()?, r.exp));
    }
    let mut b = vec![];
    if r.has(densor_store::record::PACKED) {
        densor_store::pack::unpack(r.val(), &mut b);
    } else {
        b.extend_from_slice(r.val());
    }
    Some((Value::small(r.kind(), b), r.exp))
}
fn copy(c: &mut Ctx, a: Args) -> Res {
    let (mut n, mut replace, mut i) = (c.me.db as i64, false, 3);
    let mut dbs = copy_dbs(a).peekable();
    while i < a.len() {
        if is(a[i], "replace") {
            replace = true;
        } else if dbs.next_if_eq(&(i + 1)).is_some() {
            n = text::int(a[i + 1]).ok_or(NOT_INT)?;
            if !(0..c.s.dbs() as i64).contains(&n) {
                return Err("ERR DB index is out of range".into());
            }
            i += 1;
        } else {
            return Err(SYNTAX);
        }
        i += 1;
    }
    let n = n as usize;
    if config::CLUSTER.on() && n != 0 {
        return Err("ERR Copying to another database is not allowed in cluster mode".into());
    }
    if config::SINGLE_DB.on() && n != 0 && !c.me.is_primary() {
        return Err(SINGLE.into());
    }
    if n == c.me.db && a[1] == a[2] {
        return Err("ERR source and destination objects are the same".into());
    }
    let (k, to) = (c.key(a[2]), c.s.db(n));
    crate::exec::purge(c.t, to, &k, c.at);
    let there = to.find(c.s, &k).is_some();
    if there && !replace {
        c.out.int(0);
        return Ok(());
    }
    let Some((v, exp)) = duplicate(c, a[1]) else {
        c.out.int(0);
        return Ok(());
    };
    if there {
        to.remove(c.s, &mut c.t.l, &k);
    }
    to.put(c.s, &mut c.t.l, &k, v, exp);
    c.changed_in(n, GENERIC, "copy_to", a[2]);
    c.out.int(1);
    Ok(())
}
pub fn encoding_of(c: &mut Ctx, key: &[u8]) -> Res<&'static str> {
    let e = c.look(key, |_, v| v.map(encoding)).ok_or(NO_KEY)?;
    let edited = c.db.head(c.s, &c.key(key), c.at, c.held).is_some_and(|r| r.edited());
    Ok(if edited { "raw" } else { e })
}
/// What OBJECT ENCODING says. Clients expect these names.
pub fn encoding(v: View) -> &'static str {
    let one = |e: u8, names: [&'static str; 3]| names[(e as usize).min(2)];
    match v {
        View::Str(b) if text::int(b).is_some() => "int",
        View::Str(b) if b.len() <= 44 => "embstr",
        View::Str(_) => "raw",
        View::List(l) => one(l.enc(), ["listpack", "quicklist", "quicklist"]),
        View::Set(s) => one(s.enc(), ["intset", "listpack", "hashtable"]),
        View::ZSet(z) => one(z.enc(), ["listpack", "skiplist", "skiplist"]),
        View::Hash(h) => one(h.enc(), ["listpack", "hashtable", "hashtable"]),
        View::Stream(_) => "stream",
    }
}
/// Options that all commands of the SCAN family share.
pub struct ScanBy<'a> {
    pub cursor: u64,
    pub count: usize,
    pub pattern: Option<&'a [u8]>,
    pub kind: Option<&'a [u8]>,
    pub no_values: bool,
}
pub fn scan_options<'a>(a: &[&'a [u8]], at: usize, keys: bool, hash: bool) -> Res<ScanBy<'a>> {
    let cursor = std::str::from_utf8(a[at]).ok().and_then(|s| s.parse().ok()).ok_or("ERR invalid cursor")?;
    let mut o = ScanBy { cursor, count: 10, pattern: None, kind: None, no_values: false };
    let mut i = at + 1;
    while i < a.len() {
        let next = a.get(i + 1);
        match next {
            Some(n) if is(a[i], "count") => {
                let n = text::int(n).ok_or(NOT_INT)?;
                if n < 1 {
                    return Err(SYNTAX);
                }
                o.count = n.min(1 << 30) as usize;
            }
            Some(p) if is(a[i], "match") => o.pattern = Some(p).copied().filter(|p| *p != b"*"),
            Some(t) if keys && is(a[i], "type") => o.kind = Some(t),
            _ if hash && is(a[i], "novalues") => {
                o.no_values = true;
                i += 1;
                continue;
            }
            _ => return Err(SYNTAX),
        }
        i += 2;
    }
    Ok(o)
}
fn scan(c: &mut Ctx, a: Args) -> Res {
    let o = scan_options(a, 1, true, false)?;
    let (mut names, mut over) = (vec![], vec![]);
    let now = c.now;
    let next = c.db.scan(c.s, o.cursor, o.count, |r| {
        let mut k = vec![];
        r.put_key(&mut k);
        let fits = o.kind.is_none_or(|t| is(t, r.kind().name())) && o.pattern.is_none_or(|p| text::glob(p, &k, false));
        if r.expired(now) {
            over.push(k);
        } else if fits {
            names.push(k);
        }
    });
    over.iter().for_each(|k| c.over(k));
    c.out.array(2);
    c.out.text(&next.to_string());
    c.out.texts(&names);
    Ok(())
}
/// Tells everybody who cares that all keys of a database are gone.
fn emptied(t: &mut Thread, n: usize) {
    let (sv, now) = (srv(), t.now);
    let s = &sv.store;
    if sv.interest.active() {
        let db = s.db(n);
        let old = |k: &[u8]| db.head(s, &s.key(k), 0, true).map(|r| r.expired(now));
        sv.interest.touch_all(n as u32, old, |_| None, &mut t.ready);
    }
}
fn flush(c: &mut Ctx, a: Args, one: Option<usize>) -> Res {
    let wait = match a.len() {
        1 => !c.sv.config.on("lazyfree-lazy-user-flush"),
        2 if is(a[1], "async") || is(a[1], "sync") => is(a[1], "sync"),
        _ => return Err(SYNTAX),
    };
    crate::takeover::emptied(one);
    empty(c, one);
    // It counts as a change before the save, which starts to count anew.
    c.t.st.dirty.add(1);
    c.send(a);
    if one.is_none() {
        crate::save::emptied();
    }
    let n = c.s.flushes.load(Relaxed);
    if wait && c.may_block() && !c.s.is_free(n) {
        // Only this client waits until the memory is free.
        c.wait_for(&[], 0, Nil::Bulk, Why::Free(n));
    } else {
        c.out.ok();
    }
    Ok(())
}
/// Empties one database or all. All other threads are stopped.
pub fn empty(c: &mut Ctx, one: Option<usize>) {
    empty_all(c.t, one);
    c.db = c.s.db(c.me.db);
}
/// The same without a command. `by`: the client that wants it.
pub fn empty_all(t: &mut Thread, one: Option<usize>) {
    let sv = srv();
    for n in 0..sv.store.dbs() {
        if one.is_none_or(|x| x == n) && sv.store.db_if(n).is_some() {
            emptied(t, n);
            sv.store.flush(n);
        }
    }
    sv.tracking.flushed(t);
}
fn swap(c: &mut Ctx, a: Args) -> Res {
    if config::CLUSTER.on() {
        return Err("ERR SWAPDB is not allowed in cluster mode".into());
    }
    if config::SINGLE_DB.on() && !c.me.is_primary() {
        return Err(SINGLE.into());
    }
    if c.sv.has(gate::TAKEOVER) {
        return Err("ERR SWAPDB is not allowed while data comes from another server".into());
    }
    let x = text::int(a[1]).ok_or("ERR invalid first DB index")?;
    let y = text::int(a[2]).ok_or("ERR invalid second DB index")?;
    let all = 0..c.s.dbs() as i64;
    if !all.contains(&x) || !all.contains(&y) {
        return Err("ERR DB index is out of range".into());
    }
    let (x, y) = (x as usize, y as usize);
    if x != y {
        let (s, sv) = (c.s, c.sv);
        let (p, q, now) = (s.db(x), s.db(y), c.now);
        // Watched keys that exist on either side now stand for something else.
        let there = |d: &'static densor_store::db::Db, k: &[u8]| d.head(s, &s.key(k), 0, true).map(|r| r.expired(now));
        for (n, old, new) in [(x, p, q), (y, q, p)] {
            sv.interest.touch_all(n as u32, |k| there(old, k), |k| there(new, k), &mut c.t.ready);
        }
        s.swap(x, y);
        c.db = s.db(c.me.db);
        sv.tracking.flushed(c.t);
    }
    c.dirty += 1;
    c.out.ok();
    Ok(())
}
/// Puts the hidden databases in the place of those that clients see, which go. All other threads are stopped.
pub fn show_hidden(t: &mut Thread) {
    let sv = srv();
    let (s, now) = (&sv.store, t.now);
    let there = |d: Option<&'static densor_store::db::Db>, k: &[u8]| {
        d.and_then(|d| d.head(s, &s.key(k), 0, true)).map(|r| r.expired(now))
    };
    for n in 0..s.dbs() {
        let (old, new) = (s.db_if(n), s.db_if(s.hidden(n)));
        if old.is_some() || new.is_some() {
            sv.interest.touch_all(n as u32, |k| there(old, k), |k| there(new, k), &mut t.ready);
            s.swap(n, s.hidden(n));
        }
    }
    s.discard();
    sv.tracking.flushed(t);
}
/// When a key was used. The time is kept for a block of keys, reads for every key: one that was read counts as used just
/// now.
pub fn used_at(c: &Ctx, key: &[u8]) -> u64 {
    let at = |r: &Rec| if r.reads() > 0 { c.now } else { c.s.age(r).min(c.now) };
    c.db.head(c.s, &c.key(key), c.at, c.held).as_ref().map_or(c.now, at)
}
