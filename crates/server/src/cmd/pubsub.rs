//! Channels.
use super::List;
use crate::client::{Client, state};
use crate::exec::{Args, Ctx, Fail, Res, Thread};
use crate::net::{Mail, post};
use crate::resp::Out;
use crate::server::srv;
use crate::text::glob;
use densor_store::bytes::{hash, seed};
use std::collections::{BTreeMap, HashMap};
use std::sync::atomic::{AtomicU32, Ordering::*};
use std::sync::{Arc, RwLock};

pub const LIST: List = &[
    ("subscribe", |c, a| subscribe(c, a, Kind::Channel)),
    ("unsubscribe", |c, a| unsubscribe(c, a, Kind::Channel)),
    ("psubscribe", |c, a| subscribe(c, a, Kind::Pattern)),
    ("punsubscribe", |c, a| unsubscribe(c, a, Kind::Pattern)),
    ("ssubscribe", |c, a| subscribe(c, a, Kind::Shard)),
    ("sunsubscribe", |c, a| unsubscribe(c, a, Kind::Shard)),
    ("publish", |c, a| send(c, a, false)),
    ("spublish", |c, a| send(c, a, true)),
    ("pubsub", |c, _| Err(super::admin::no_sub(c.cmd))),
    ("pubsub|channels", |c, a| channels(c, a, false)),
    ("pubsub|shardchannels", |c, a| channels(c, a, true)),
    ("pubsub|numsub", |c, a| counts(c, a, false)),
    ("pubsub|shardnumsub", |c, a| counts(c, a, true)),
    ("pubsub|numpat", |c, _| {
        c.out.count(c.sv.channels.patterns.read().unwrap().len());
        Ok(())
    }),
    ("pubsub|help", super::admin::help),
];
#[derive(Clone, Copy, PartialEq)]
pub enum Kind {
    Channel,
    Pattern,
    Shard,
}
/// Clients of a channel with their threads.
type Readers = Vec<(u64, usize)>;
type Names = HashMap<Vec<u8>, Readers>;
const PARTS: usize = 64;
pub struct Channels {
    names: Box<[RwLock<Names>]>,
    shards: Box<[RwLock<Names>]>,
    pub patterns: RwLock<BTreeMap<Vec<u8>, Readers>>,
    /// All subscriptions. Without any, nothing needs to be sent.
    count: AtomicU32,
}
impl Default for Channels {
    fn default() -> Self {
        let parts = || (0..PARTS).map(|_| Default::default()).collect();
        Channels { names: parts(), shards: parts(), patterns: Default::default(), count: AtomicU32::new(0) }
    }
}
impl Channels {
    fn part(&self, n: &[u8], shard: bool) -> &RwLock<Names> {
        let all = if shard { &self.shards } else { &self.names };
        &all[hash(seed(), n) as usize % PARTS]
    }
    fn join(&self, me: &Client, n: &[u8], k: Kind) {
        self.count.fetch_add(1, SeqCst);
        let who = (me.id, me.info.thread());
        match k {
            Kind::Pattern => self.patterns.write().unwrap().entry(n.to_vec()).or_default().push(who),
            _ => self.part(n, k == Kind::Shard).write().unwrap().entry(n.to_vec()).or_default().push(who),
        }
    }
    fn leave(&self, id: u64, n: &[u8], k: Kind) {
        self.count.fetch_sub(1, SeqCst);
        if k == Kind::Pattern {
            let mut m = self.patterns.write().unwrap();
            if let Some(v) = m.get_mut(n) {
                v.retain(|x| x.0 != id);
                if v.is_empty() {
                    m.remove(n);
                }
            }
            return;
        }
        let mut m = self.part(n, k == Kind::Shard).write().unwrap();
        if let Some(v) = m.get_mut(n) {
            v.retain(|x| x.0 != id);
            if v.is_empty() {
                m.remove(n);
            }
        }
    }
    /// Names of channels with at least one reader, in order.
    pub fn list(&self, shard: bool, pattern: Option<&[u8]>) -> Vec<Vec<u8>> {
        let mut v = vec![];
        for p in if shard { &self.shards } else { &self.names } {
            v.extend(p.read().unwrap().keys().filter(|n| pattern.is_none_or(|p| glob(p, n, false))).cloned());
        }
        v.sort();
        v
    }
    /// Every subscription: the name, whether it is a pattern, and the client.
    pub fn each(&self, mut f: impl FnMut(&[u8], bool, u64)) {
        for p in self.names.iter().chain(&self.shards) {
            for (n, l) in p.read().unwrap().iter() {
                l.iter().for_each(|r| f(n, false, r.0));
            }
        }
        for (n, l) in self.patterns.read().unwrap().iter() {
            l.iter().for_each(|r| f(n, true, r.0));
        }
    }
    pub fn readers(&self, n: &[u8], shard: bool) -> usize {
        self.part(n, shard).read().unwrap().get(n).map_or(0, |v| v.len())
    }
}
fn deliver(t: &mut Thread, to: &Readers, parts: &[&[u8]]) {
    let mut o = Out::default();
    o.texts(parts);
    let b: Arc<[u8]> = o.b.into();
    let mut by: BTreeMap<usize, Vec<u64>> = BTreeMap::new();
    to.iter().for_each(|(id, th)| by.entry(*th).or_default().push(*id));
    for (th, ids) in by {
        post(t, th, Mail::Push { ids, b: b.clone() });
    }
}
/// The clients that listen to a channel.
pub fn readers(ch: &[u8]) -> Vec<u64> {
    let to = srv().channels.part(ch, false).read().unwrap().get(ch).cloned();
    to.into_iter().flatten().map(|r| r.0).collect()
}
/// Sends a message to all readers of a channel, and returns how many there are.
pub fn publish(t: &mut Thread, ch: &[u8], msg: &[u8], shard: bool) -> usize {
    let c = &srv().channels;
    if c.count.load(Relaxed) == 0 {
        return 0;
    }
    let mut n = 0;
    let to = c.part(ch, shard).read().unwrap().get(ch).cloned();
    if let Some(to) = to {
        n += to.len();
        deliver(t, &to, &[if shard { b"smessage" } else { b"message" }, ch, msg]);
    }
    if !shard {
        let hits: Vec<_> = {
            let p = c.patterns.read().unwrap();
            p.iter().filter(|(p, _)| glob(p, ch, false)).map(|(p, v)| (p.clone(), v.clone())).collect()
        };
        for (p, to) in hits {
            n += to.len();
            deliver(t, &to, &[b"pmessage", &p, ch, msg]);
        }
    }
    n
}
fn word(k: Kind, leave: bool) -> &'static str {
    match (k, leave) {
        (Kind::Channel, false) => "subscribe",
        (Kind::Channel, true) => "unsubscribe",
        (Kind::Pattern, false) => "psubscribe",
        (Kind::Pattern, true) => "punsubscribe",
        (Kind::Shard, false) => "ssubscribe",
        (Kind::Shard, true) => "sunsubscribe",
    }
}
fn mine(me: &mut Client, k: Kind) -> &mut std::collections::BTreeSet<Vec<u8>> {
    match k {
        Kind::Channel => &mut me.channels,
        Kind::Pattern => &mut me.patterns,
        Kind::Shard => &mut me.shards,
    }
}
/// Channels and patterns are counted together, shard channels by themselves.
fn count(me: &Client, k: Kind) -> usize {
    if k == Kind::Shard { me.shards.len() } else { me.channels.len() + me.patterns.len() }
}
fn subscribe(c: &mut Ctx, a: Args, k: Kind) -> Res {
    if c.me.flags & state::NO_BLOCK != 0 && c.t.depth == 0 || c.me.flags & state::SCRIPT != 0 {
        return Err(Fail(format!("ERR {} isn't allowed for a DENY BLOCKING client", c.cmd.name.to_uppercase()).into()));
    }
    for n in &a[1..] {
        if mine(c.me, k).insert(n.to_vec()) {
            c.sv.channels.join(c.me, n, k);
        }
        c.out.push(3);
        c.out.text(word(k, false));
        c.out.bulk(n);
        c.out.count(count(c.me, k));
    }
    c.me.regate();
    Ok(())
}
fn unsubscribe(c: &mut Ctx, a: Args, k: Kind) -> Res {
    let names: Vec<Vec<u8>> =
        if a.len() > 1 { a[1..].iter().map(|n| n.to_vec()).collect() } else { mine(c.me, k).iter().cloned().collect() };
    let reply = |c: &mut Ctx, n: Option<&[u8]>| {
        c.out.push(3);
        c.out.text(word(k, true));
        match n {
            Some(n) => c.out.bulk(n),
            None => c.out.nil(),
        }
        c.out.count(count(c.me, k));
    };
    for n in &names {
        if mine(c.me, k).remove(n) {
            c.sv.channels.leave(c.me.id, n, k);
        }
        reply(c, Some(n));
    }
    if names.is_empty() {
        reply(c, None);
    }
    c.me.regate();
    Ok(())
}
pub fn leave_all(me: &mut Client) {
    for k in [Kind::Channel, Kind::Pattern, Kind::Shard] {
        for n in std::mem::take(mine(me, k)) {
            srv().channels.leave(me.id, &n, k);
        }
    }
    me.regate();
}
fn send(c: &mut Ctx, a: Args, shard: bool) -> Res {
    let n = publish(c.t, a[1], a[2], shard);
    c.send(a);
    c.out.count(n);
    Ok(())
}
fn channels(c: &mut Ctx, a: Args, shard: bool) -> Res {
    c.out.texts(&c.sv.channels.list(shard, a.get(2).copied()));
    Ok(())
}
fn counts(c: &mut Ctx, a: Args, shard: bool) -> Res {
    c.out.map(a.len() - 2);
    for n in &a[2..] {
        c.out.bulk(n);
        c.out.count(c.sv.channels.readers(n, shard));
    }
    Ok(())
}
