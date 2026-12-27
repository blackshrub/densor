//! What clients on `memcached-port` ask for. `net.rs` reads their lines and calls these commands, whose replies are in
//! Memcached's form.
use super::strings::{Expiry, If, store};
use super::{List, info, keys};
use crate::certs::to_base64;
use crate::exec::{Args, Ctx, NOT_INT, Res, SYNTAX};
use crate::memcached::{Flags, Item, OPAQUE, moment, number};
use crate::notify::GENERIC;
use crate::resp::Out;
use crate::{clock, config};
use densor_store::record::Kind;
use std::collections::HashMap;
use std::io::Write;

pub const LIST: List = &[
    ("mc.get", get),
    ("mc.gat", get_and_touch),
    ("mc.store", put),
    ("mc.incr", incr),
    ("mc.delete", delete),
    ("mc.touch", touch),
    ("mc.mg", meta_get),
    ("mc.mgw", meta_get_and_change),
    ("mc.ms", meta_set),
    ("mc.md", meta_delete),
    ("mc.ma", meta_count),
    ("mc.me", meta_look),
    ("mc.stats", stats),
    ("mc.keys", |c, _| {
        check_port(c)?;
        let (now, most, mut k) = (c.now, crate::net::most_output(c.me), vec![]);
        c.db.each(c.s, 0..c.db.segments().len(), |r| {
            if r.expired(now) || r.kind() != Kind::Str || c.out.at() > most {
                return;
            }
            k.clear();
            r.put_key(&mut k);
            c.out.b.extend_from_slice(b"key=");
            for b in &k {
                let _ = match b {
                    b'a'..=b'z' | b'A'..=b'Z' | b'0'..=b'9' | b'-' | b'.' | b'_' | b'~' => {
                        write!(c.out.b, "{}", *b as char)
                    }
                    b => write!(c.out.b, "%{b:02X}"),
                };
            }
            let end = if r.exp == 0 { -1 } else { (r.exp / 1000) as i64 };
            let (used, read) = (c.s.age(r).min(now) / 1000, if r.reads() > 0 { "yes" } else { "no" });
            let _ = writeln!(c.out.b, " exp={end} la={used} cas=0 fetch={read} cls=1 size={}", c.db.size_of(r));
        });
        say(c, b"END\r\n")
    }),
];
const NOT_FOUND: &[u8] = b"NOT_FOUND\r\n";
const NO_NUMBER: &[u8] = b"CLIENT_ERROR cannot increment or decrement non-numeric value\r\n";

/// Clients on other ports could not read the replies.
fn check_port(c: &Ctx) -> Res {
    if c.me.info.mc { Ok(()) } else { Err(format!("ERR unknown command '{}'", c.cmd.name).into()) }
}
fn say(c: &mut Ctx, text: &[u8]) -> Res {
    c.out.raw(text);
    Ok(())
}
/// The item of a key and its expiry, for a command that changes it.
fn find(c: &mut Ctx, key: &[u8]) -> Res<Option<(Item<'static>, u64)>> {
    c.text_until(key, false, |_, v| v.map(|(v, exp)| (Item::read(v).into_owned(), exp)))
}
/// An expiry as the store wants it. 0: none.
fn until(at: u64) -> Expiry {
    if at == 0 { Expiry::None } else { Expiry::At(at) }
}
fn keep(c: &mut Ctx, key: &[u8], item: &Item, exp: Expiry) -> Res {
    store(c, key, &item.stored(), exp, If::Always, false).map(drop)
}
fn ends_at(c: &mut Ctx, key: &[u8], at: u64, before: u64) {
    if at != 0 {
        keys::expire_at(c, key, at);
    } else if before != 0 {
        c.set_expiry(key, 0);
        c.changed(GENERIC, "persist", key);
        c.send(&[b"PERSIST", key]);
    }
}
fn drop_key(c: &mut Ctx, key: &[u8]) -> bool {
    let there = c.remove(key);
    if there {
        c.changed(GENERIC, "del", key);
        c.send(&[b"DEL", key]);
    }
    there
}
/// Adds to the number that an item holds, or takes away, never below 0. None: it holds no number.
fn count(item: &Item, up: bool, by: u64) -> Option<String> {
    let n: u64 = number(item.data.trim_ascii())?;
    Some(if up { n.wrapping_add(by) } else { n.saturating_sub(by) }.to_string())
}
/// A number that no value of a key had before.
pub fn fresh() -> (u64, bool) {
    ((clock::ticks() & i64::MAX as u64).max(1), false)
}
/// More bytes at the end of an item, or in front of it.
fn join(old: &Item, more: &[u8], front: bool) -> Item<'static> {
    let all = if front { [more, &old.data].concat() } else { [&old.data, more].concat() };
    Item { data: all.into(), ..Item::new(old.flags, b"") }
}

/// One value as `get` and `gat` give it.
fn value(out: &mut Out, key: &[u8], stored: &[u8], cas: bool) {
    let item = Item::read(stored);
    out.raw(b"VALUE ");
    out.raw(key);
    let _ = write!(out.b, " {} {}", item.flags, item.data.len());
    if cas {
        let _ = write!(out.b, " {}", item.number());
    }
    out.raw(b"\r\n");
    out.raw(&item.data);
    out.raw(b"\r\n");
}
/// mc.get key [cas]
fn get(c: &mut Ctx, a: Args) -> Res {
    check_port(c)?;
    c.text(a[1], |out, v| v.into_iter().for_each(|v| value(out, a[1], v, a.len() > 2)))
}
/// mc.gat key exptime [cas]
fn get_and_touch(c: &mut Ctx, a: Args) -> Res {
    check_port(c)?;
    let at = moment(number(a[2]).ok_or(NOT_INT)?, c.now);
    let before = c.text_until(a[1], true, |out, v| {
        v.map(|(v, exp)| {
            value(out, a[1], v, a.len() > 3);
            exp
        })
    })?;
    if let Some(before) = before {
        ends_at(c, a[1], at, before);
    }
    Ok(())
}
/// mc.store key set|add|replace|append|prepend|cas flags exptime data [number]
fn put(c: &mut Ctx, a: Args) -> Res {
    check_port(c)?;
    let (key, how, data) = (a[1], a[2], a[5]);
    let mut item = Item::new(number::<u64>(a[3]).ok_or(NOT_INT)? as u32, data);
    let mut exp = until(moment(number(a[4]).ok_or(NOT_INT)?, c.now));
    let mut cond = If::Always;
    match (how, a.get(6)) {
        (b"set", None) => {}
        (b"add", None) => cond = If::Absent,
        (b"replace", None) => cond = If::Present,
        (b"append" | b"prepend", None) => {
            let Some((old, _)) = find(c, key)? else { return say(c, b"NOT_STORED\r\n") };
            (item, exp) = (join(&old, data, how == b"prepend"), Expiry::Keep);
            if item.data.len() > config::MAX_BULK.size() {
                return say(c, b"SERVER_ERROR object too large for cache\r\n");
            }
        }
        (b"cas", Some(n)) => {
            let Some((old, _)) = find(c, key)? else { return say(c, NOT_FOUND) };
            if number(n) != Some(old.number()) {
                return say(c, b"EXISTS\r\n");
            }
        }
        _ => return Err(SYNTAX),
    }
    let done = store(c, key, &item.stored(), exp, cond, false)?;
    say(c, if done { b"STORED\r\n" } else { b"NOT_STORED\r\n" })
}
/// mc.incr key incr|decr delta
fn incr(c: &mut Ctx, a: Args) -> Res {
    check_port(c)?;
    let by = number(a[3]).ok_or(NOT_INT)?;
    let Some((mut item, _)) = find(c, a[1])? else { return say(c, NOT_FOUND) };
    let Some(n) = count(&item, a[2] == b"incr", by) else { return say(c, NO_NUMBER) };
    (item.data, item.own) = (n.as_bytes().into(), None);
    keep(c, a[1], &item, Expiry::Keep)?;
    c.out.raw(n.as_bytes());
    say(c, b"\r\n")
}
/// mc.delete key
fn delete(c: &mut Ctx, a: Args) -> Res {
    check_port(c)?;
    let there = drop_key(c, a[1]);
    say(c, if there { b"DELETED\r\n" } else { NOT_FOUND })
}
/// mc.touch key exptime
fn touch(c: &mut Ctx, a: Args) -> Res {
    check_port(c)?;
    let at = moment(number(a[2]).ok_or(NOT_INT)?, c.now);
    let Some(before) = c.expiry(a[1]) else { return say(c, NOT_FOUND) };
    ends_at(c, a[1], at, before);
    say(c, b"TOUCHED\r\n")
}

/// The flags of a meta command, or the answer that says what is wrong with them.
fn flags<'a>(c: &mut Ctx, words: &'a [&'a [u8]]) -> Option<Flags<'a>> {
    Flags::read(words).map_err(|e| c.out.raw(e.as_bytes())).ok()
}
/// Writes what a client sent to know the answer again, and the facts it asked for. The flags say in which order.
fn tell(out: &mut Out, f: &Flags, key: &[u8], fact: &mut dyn FnMut(u8) -> Option<i128>) {
    for w in f.words() {
        match w[0] {
            b'O' => {
                out.raw(b" ");
                out.raw(w);
            }
            b'k' if f.has(b'b') => {
                let _ = write!(out.b, " k{} b", to_base64(key));
            }
            b'k' => {
                out.raw(b" k");
                out.raw(key);
            }
            l => {
                if let Some(n) = fact(l) {
                    let _ = write!(out.b, " {}{n}", l as char);
                }
            }
        }
    }
}
/// The seconds until an expiry, -1 for none.
fn left(exp: u64, now: u64) -> i128 {
    if exp == 0 { -1 } else { exp.saturating_sub(now).div_ceil(1000) as i128 }
}
/// What was known of a key before this look at it.
struct Before {
    reads: Option<u8>,
    idle: u64,
}
fn before(c: &Ctx, key: &[u8]) -> Before {
    let reads = c.db.head(c.s, &c.key(key), c.at, c.held).map(|r| r.reads());
    Before { reads, idle: (c.now - keys::used_at(c, key)) / 1000 }
}
/// The look did not happen, as far as the choice of what has to leave a full memory goes.
fn forget(c: &Ctx, key: &[u8], before: &Before) {
    if let (Some(n), Some(r)) = (before.reads, c.db.head(c.s, &c.key(key), 0, c.held)) {
        r.set_reads(n);
    }
}
/// The expiry that the flag `T` gives. The flags count one after the other: for a key that `N` makes, the last one stays.
fn new_end(f: &Flags, made: bool, now: u64) -> Option<u64> {
    f.number(b'T').filter(|_| !made || f.place(b'T') > f.place(b'N')).map(|t| moment(t, now))
}
/// Whether the client that asks now is the one that shall bring a new value.
fn wins(item: &Item, exp: u64, f: &Flags, now: u64) -> bool {
    let soon = || exp != 0 && f.number(b'R').is_some_and(|r| exp < moment(r, now));
    !item.sent && (item.stale || soon())
}
#[derive(Clone, Copy, PartialEq)]
enum Role {
    Reader,
    /// It brings the new value.
    Winner,
    /// It would, but nothing may change here.
    Loser,
}
/// The answer to `mg` for a key that is there. `end`: its expiry after the flag `T`.
fn found(out: &mut Out, f: &Flags, key: &[u8], item: &Item, times: [u64; 3], before: &Before, role: Role) {
    let [mut exp, end, now] = times;
    let full = f.has(b'v') && f.number(b'C') != Some(item.number());
    let _ = if full { write!(out.b, "VA {}", item.data.len()) } else { write!(out.b, "HD") };
    tell(out, f, key, &mut |l| {
        Some(match l {
            b'T' => {
                exp = end;
                return None;
            }
            b's' => item.data.len() as i128,
            b't' => left(exp, now),
            b'c' => item.number() as i128,
            b'f' => item.flags as i128,
            b'l' => before.idle as i128,
            b'h' => before.reads.is_some_and(|n| n > 0) as i128,
            _ => return None,
        })
    });
    for (on, word) in [(item.sent || role == Role::Loser, " Z"), (item.stale, " X"), (role == Role::Winner, " W")] {
        out.raw(if on { word } else { "" }.as_bytes());
    }
    out.raw(b"\r\n");
    if full {
        out.raw(&item.data);
        out.raw(b"\r\n");
    }
}
/// The end of an answer that begins with `code` and has no facts to tell.
fn plain(c: &mut Ctx, f: &Flags, key: &[u8], code: &[u8]) -> Res {
    c.out.raw(code);
    tell(&mut c.out, f, key, &mut |_| None);
    say(c, b"\r\n")
}
fn missed(c: &mut Ctx, f: &Flags, key: &[u8]) -> Res {
    if f.has(b'q') { Ok(()) } else { plain(c, f, key, b"EN") }
}
/// mc.mg key flag… [!]
/// Answers `~` when the key has to change, which is for `mc.mgw`. With `!` that is not possible.
fn meta_get(c: &mut Ctx, a: Args) -> Res {
    check_port(c)?;
    let (key, last) = (a[1], a.last() == Some(&&b" "[..]));
    let Some(f) = flags(c, &a[2..a.len() - last as usize]) else { return Ok(()) };
    let special = f.has(b'u') || f.has(b'h') || f.has(b'l');
    let before = if special { before(c, key) } else { Before { reads: None, idle: 0 } };
    let now = c.now;
    // None: there is no such key. False: it has to change.
    let done = c.text_until(key, true, |out, v| {
        let (v, exp) = v?;
        let item = Item::read(v);
        let role = match wins(&item, exp, &f, now) {
            true if !last => return Some(false),
            true => Role::Loser,
            false => Role::Reader,
        };
        found(out, &f, key, &item, [exp, exp, now], &before, role);
        Some(true)
    })?;
    if f.has(b'u') || special && done == Some(false) {
        forget(c, key, &before);
    }
    match done {
        Some(true) => Ok(()),
        None if last || !f.has(b'N') => missed(c, &f, key),
        _ => say(c, b"~"),
    }
}
/// mc.mgw key flag…
fn meta_get_and_change(c: &mut Ctx, a: Args) -> Res {
    check_port(c)?;
    let (key, now) = (a[1], c.now);
    let Some(f) = flags(c, &a[2..]) else { return Ok(()) };
    let before = before(c, key);
    let old = find(c, key)?;
    let k = c.key(key);
    c.seen(&k, old.is_some());
    let made = old.is_none();
    let (mut item, exp) = match (old, f.number(b'N')) {
        (Some(x), _) => x,
        // An empty value until the client brings one. Its number tells it from every other empty value of the key, so
        // that somebody who was asked for a value before cannot put an old one here.
        (None, Some(n)) => (Item { own: f.chosen().or(Some(fresh())), ..Item::default() }, moment(n, now)),
        _ => return missed(c, &f, key),
    };
    let end = new_end(&f, made, now);
    let by_then = end.filter(|_| f.place(b'T') < f.place(b'R')).unwrap_or(exp);
    let wins = made || wins(&item, by_then, &f, now);
    let role = if wins { Role::Winner } else { Role::Reader };
    found(&mut c.out, &f, key, &item, [exp, end.unwrap_or(exp), now], &before, role);
    if wins {
        item.sent = true;
        return keep(c, key, &item, until(end.unwrap_or(exp)));
    }
    if let Some(end) = end {
        ends_at(c, key, end, exp);
    }
    if f.has(b'u') {
        forget(c, key, &before);
    }
    Ok(())
}
/// mc.ms key data flag…
fn meta_set(c: &mut Ctx, a: Args) -> Res {
    check_port(c)?;
    let (key, data, now) = (a[1], a[2], c.now);
    let Some(f) = flags(c, &a[3..]) else { return Ok(()) };
    let mode = f.text(b'M').map_or(b'S', |m| m.first().copied().unwrap_or(0));
    let joins = matches!(mode, b'A' | b'P');
    // 0 is no number that a value could have. Without one, more can be joined to any value.
    let token = f.number(b'C').filter(|n| mode != b'E' && !(joins && *n == 0));
    let mut item = Item { own: f.chosen(), ..Item::new(f.number(b'F').unwrap_or(0), data) };
    let mut exp = until(f.number(b'T').map_or(0, |t| moment(t, now)));
    let old = if joins || token.is_some() { find(c, key)? } else { None };
    let code: &[u8] = match (mode, old) {
        (b'S', None) if token.is_none() => b"HD",
        (b'E' | b'R', None) if token.is_none() => {
            if c.exists(key) == (mode == b'R') {
                b"HD"
            } else {
                b"NS"
            }
        }
        (b'S' | b'R', None) => b"NF",
        (b'A' | b'P', None) => match f.number(b'N') {
            Some(n) => {
                exp = until(moment(n, now));
                b"HD"
            }
            None => b"NS",
        },
        (b'S' | b'R' | b'A' | b'P', Some((old, end))) => {
            let same = token.is_none_or(|n| n == old.number());
            if !same && !joins && f.has(b'I') && token.is_some_and(|n| old.is_after(n)) {
                // Somebody said meanwhile that the key is out of date again. This value may already be so.
                (item.stale, item.sent, exp) = (true, old.sent, until(end));
                b"HD"
            } else if !same {
                b"EX"
            } else {
                if joins {
                    (item, exp) = (Item { own: item.own, ..join(&old, data, mode == b'P') }, Expiry::Keep);
                }
                b"HD"
            }
        }
        _ => return say(c, b"CLIENT_ERROR invalid mode for ms M token\r\n"),
    };
    if item.data.len() > config::MAX_BULK.size() {
        return say(c, b"SERVER_ERROR object too large for cache\r\n");
    }
    let done = code == b"HD";
    if done {
        keep(c, key, &item, exp)?;
        if f.has(b'q') {
            return Ok(());
        }
    }
    let number = if done { item.number() } else { 0 };
    c.out.raw(code);
    tell(&mut c.out, &f, key, &mut |l| match l {
        b'c' => Some(number as i128),
        b's' => Some(item.data.len() as i128),
        _ => None,
    });
    say(c, b"\r\n")
}
/// mc.md key flag…
fn meta_delete(c: &mut Ctx, a: Args) -> Res {
    check_port(c)?;
    let (key, now) = (a[1], c.now);
    let Some(f) = flags(c, &a[2..]) else { return Ok(()) };
    if !f.has(b'C') && !f.has(b'x') && !f.has(b'I') {
        let there = drop_key(c, key);
        return if there && f.has(b'q') { Ok(()) } else { plain(c, &f, key, if there { b"HD" } else { b"NF" }) };
    }
    let Some((old, exp)) = find(c, key)? else { return plain(c, &f, key, b"NF") };
    if f.number(b'C').is_some_and(|n: u64| n != old.number()) {
        return plain(c, &f, key, b"EX");
    }
    let end = f.number(b'T').map(|t| moment(t, now));
    let (mut item, mut exp) = if f.has(b'x') {
        let empty = Item::new(f.number(b'F').unwrap_or(0), b"");
        (Item { own: f.chosen().or(old.own).or(Some((old.number(), false))), ..empty }, end.unwrap_or(0))
    } else {
        (old, exp)
    };
    if f.has(b'I') {
        // Whoever asked before for the right to bring a new value has it no more: its number is not this one.
        (item.stale, item.sent) = (true, false);
        item.own = f.chosen().or(Some(fresh()));
        exp = end.unwrap_or(exp);
    }
    if f.has(b'I') || f.has(b'x') {
        keep(c, key, &item, until(exp))?;
    } else {
        drop_key(c, key);
    }
    if f.has(b'q') { Ok(()) } else { plain(c, &f, key, b"HD") }
}
/// mc.ma key flag…
fn meta_count(c: &mut Ctx, a: Args) -> Res {
    check_port(c)?;
    let (key, now) = (a[1], c.now);
    let f = match Flags::read(&a[2..]) {
        Ok(f) => f,
        Err(e) if e == OPAQUE => return say(c, e.as_bytes()),
        _ => return say(c, b"CLIENT_ERROR invalid or duplicate flag\r\n"),
    };
    let up = match f.text(b'M').map(|m| m.first()) {
        None | Some(Some(b'I' | b'+')) => true,
        Some(Some(b'D' | b'-')) => false,
        _ => return say(c, b"CLIENT_ERROR invalid mode for ma M token\r\n"),
    };
    let (mut item, exp) = match (find(c, key)?, f.number(b'N')) {
        (Some((old, _)), _) if old.data.is_empty() => return say(c, NO_NUMBER),
        (Some((old, _)), _) if f.number(b'C').is_some_and(|n: u64| n != 0 && n != old.number()) => {
            return plain(c, &f, key, b"EX");
        }
        (Some((old, exp)), _) => {
            let Some(n) = count(&old, up, f.number(b'D').unwrap_or(1)) else { return say(c, NO_NUMBER) };
            (Item { data: n.into_bytes().into(), ..old }, new_end(&f, false, now).unwrap_or(exp))
        }
        (None, Some(n)) => {
            let first = f.number(b'J').unwrap_or(0u64).to_string();
            (
                Item { data: first.into_bytes().into(), ..Item::default() },
                new_end(&f, true, now).unwrap_or(moment(n, now)),
            )
        }
        _ => return plain(c, &f, key, b"NF"),
    };
    item.own = f.chosen();
    keep(c, key, &item, until(exp))?;
    if f.has(b'q') {
        return Ok(());
    }
    let full = f.has(b'v');
    let _ = if full { write!(c.out.b, "VA {}", item.data.len()) } else { write!(c.out.b, "HD") };
    tell(&mut c.out, &f, key, &mut |l| match l {
        b'c' => Some(item.number() as i128),
        b't' => Some(left(exp, now)),
        _ => None,
    });
    c.out.raw(b"\r\n");
    if full {
        c.out.raw(&item.data);
        c.out.raw(b"\r\n");
    }
    Ok(())
}
/// mc.me key
fn meta_look(c: &mut Ctx, a: Args) -> Res {
    check_port(c)?;
    let (key, now, before) = (a[1], c.now, before(c, a[1]));
    c.text_until(key, false, |out, v| {
        let Some((v, exp)) = v else { return out.raw(b"EN\r\n") };
        out.raw(b"ME ");
        out.raw(key);
        let hit = if before.reads.is_some_and(|n| n > 0) { "yes" } else { "no" };
        let (end, idle, cas, size) = (left(exp, now), before.idle, Item::read(v).number(), key.len() + v.len());
        let _ = write!(out.b, " exp={end} la={idle} cas={cas} fetch={hit} cls=1 size={size}\r\n");
    })?;
    forget(c, key, &before);
    Ok(())
}

/// What `stats` calls the numbers of INFO.
const STATS: &[(&str, &str)] = &[
    ("pid", "process_id"),
    ("uptime", "uptime_in_seconds"),
    ("rusage_user", "used_cpu_user"),
    ("rusage_system", "used_cpu_sys"),
    ("max_connections", "maxclients"),
    ("curr_connections", "connected_clients"),
    ("total_connections", "total_connections_received"),
    ("rejected_connections", "rejected_connections"),
    ("get_hits", "keyspace_hits"),
    ("get_misses", "keyspace_misses"),
    ("get_expired", "expired_keys"),
    ("bytes_read", "total_net_input_bytes"),
    ("bytes_written", "total_net_output_bytes"),
    ("limit_maxbytes", "maxmemory"),
    ("threads", "threads"),
    ("bytes", "used_memory"),
    ("evictions", "evicted_keys"),
];
/// The commands behind each counter of `stats`.
const CALLS: &[(&str, &[&str])] = &[
    ("cmd_set", &["mc.store", "mc.ms"]),
    ("cmd_touch", &["mc.touch", "mc.gat"]),
    ("cmd_meta", &["mc.mg", "mc.mgw", "mc.ms", "mc.md", "mc.ma", "mc.me"]),
    ("cmd_flush", &["flushdb", "flushall"]),
];
/// mc.stats [what]
fn stats(c: &mut Ctx, a: Args) -> Res {
    check_port(c)?;
    let (sv, now) = (c.sv, c.now / 1000);
    let mut put = |name: &str, v: &dyn std::fmt::Display| {
        let _ = write!(c.out.b, "STAT {name} {v}\r\n");
    };
    match a.get(1).copied() {
        None => {
            let mut all = HashMap::new();
            info::fields(&mut |k, v| drop(all.insert(k.to_string(), v.to_string())));
            STATS.iter().filter_map(|(name, k)| Some((name, all.get(*k)?))).for_each(|(name, v)| put(name, v));
            let calls: HashMap<_, _> = info::commands().into_iter().map(|(name, n)| (name, n[0])).collect();
            for (name, commands) in CALLS {
                put(name, &commands.iter().filter_map(|x| calls.get(*x)).sum::<u64>());
            }
            let count = |k: &str| all.get(k).and_then(|v| v.parse().ok()).unwrap_or(0u64);
            put("cmd_get", &(count("keyspace_hits") + count("keyspace_misses")));
            put("time", &now);
            put("version", &crate::memcached::VERSION);
            put("densor_version", &info::OWN);
            put("pointer_size", &64);
            put("accepting_conns", &1);
            put("curr_items", &sv.store.db(0).len());
        }
        Some(b"settings") => {
            let yes = |on: bool| if on { "yes" } else { "no" };
            let named = |name| sv.config.num(name);
            put("maxbytes", &named("maxmemory"));
            put("maxconns", &named("maxclients"));
            put("tcpport", &named("memcached-port"));
            put("udpport", &0);
            put("evictions", &if sv.config.text("maxmemory-policy") == "noeviction" { "off" } else { "on" });
            put("num_threads", &sv.workers);
            put("item_size_max", &config::MAX_BULK.size());
            put("cas_enabled", &"yes");
            put("flush_enabled", &"yes");
            put("ssl_enabled", &yes(sv.config.on("memcached-tls")));
        }
        Some(b"items" | b"slabs" | b"sizes" | b"conns" | b"extstore") => {}
        _ => return say(c, b"ERROR\r\n"),
    }
    say(c, b"END\r\n")
}
