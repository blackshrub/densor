//! Data as commands, for a log whose base is not an RDB file.
use crate::resp::Out;
use crate::save::{self, Form, NewFile};
use crate::server::srv;
use crate::{clock, text};
use densor_store::record::Rec;
use densor_store::snap::Snapshot;
use densor_store::stream::{Id, Stream};
use densor_store::value::View;
use std::sync::atomic::AtomicBool;

/// Most items of one command.
const ITEMS: usize = 64;

#[derive(Default)]
pub struct Commands {
    o: Out,
    db: Option<usize>,
    key: Vec<u8>,
    /// Only commands that older servers know as well.
    old: bool,
    /// Servers before 7.0 keep less about a stream. This is the arity of their XSETID.
    few: bool,
    /// Scores are places on the map of Garnet.
    geo: bool,
}
/// Makes several commands out of many items.
struct Split<'a> {
    o: &'a mut Out,
    word: &'static str,
    key: &'a [u8],
    left: usize,
    now: usize,
}
impl<'a> Split<'a> {
    fn new(o: &'a mut Out, word: &'static str, key: &'a [u8], items: usize) -> Split<'a> {
        Split { o, word, key, left: items, now: 0 }
    }
    fn item(&mut self, parts: &[&[u8]]) {
        if self.now == 0 {
            self.now = self.left.min(ITEMS);
            self.left -= self.now;
            self.o.array(2 + self.now * parts.len());
            self.o.text(self.word);
            self.o.bulk(self.key);
        }
        self.now -= 1;
        parts.iter().for_each(|p| self.o.bulk(p));
    }
}
fn number(n: impl ToString) -> Vec<u8> {
    n.to_string().into_bytes()
}
fn id(i: Id) -> Vec<u8> {
    format!("{}-{}", i.ms, i.seq).into_bytes()
}
impl Commands {
    fn stream(&mut self, s: &Stream) {
        let (o, key, few) = (&mut self.o, &self.key[..], self.few);
        // A reader may still have to confirm what is gone by now. Nobody can note an entry for it that is not there, so
        // these come back for a moment.
        let waits = s.groups.values().flat_map(|g| g.pending.keys());
        let mut gone: Vec<Id> = waits.filter(|i| **i > Id::ZERO && **i <= s.last && !s.has(**i)).copied().collect();
        gone.sort_unstable();
        gone.dedup();
        let mut next = gone.iter().peekable();
        s.range(Id::ZERO, Id::MAX, |at, fields| {
            while let Some(i) = next.next_if(|i| **i < at) {
                o.texts::<&[u8]>(&[b"XADD", key, &id(*i), b"x", b"y"]);
            }
            o.array(3 + fields.len() * 2);
            o.text("XADD");
            o.bulk(key);
            o.bulk(&id(at));
            for (k, v) in fields {
                o.item(*k);
                o.item(*v);
            }
            true
        });
        next.for_each(|i| o.texts::<&[u8]>(&[b"XADD", key, &id(*i), b"x", b"y"]));
        if s.len() == 0 && gone.is_empty() {
            o.texts::<&[u8]>(&[b"XADD", key, b"MAXLEN", b"0", b"0-1", b"x", b"y"]);
        }
        let set = |o: &mut Out, added: u64| {
            let (last, added, most) = (id(s.last), number(added), id(s.max_deleted));
            let all: &[&[u8]] = &[b"XSETID", key, &last, b"ENTRIESADDED", &added, b"MAXDELETEDID", &most];
            o.texts(if few { &all[..3] } else { all });
        };
        set(o, s.added.max((s.len() + gone.len()) as u64));
        for (name, g) in &s.groups {
            let read = g.read.map_or(b"-1".to_vec(), number);
            let last = id(g.last);
            let all: &[&[u8]] = &[b"XGROUP", b"CREATE", key, name, &last, b"ENTRIESREAD", &read];
            o.texts(if few { &all[..5] } else { all });
            // There a consumer begins with what it reads.
            for who in g.consumers.iter().filter(|c| c.1.pending.is_empty() && !few) {
                o.texts::<&[u8]>(&[b"XGROUP", b"CREATECONSUMER", key, name, who.0]);
            }
            for (i, p) in &g.pending {
                let (i, time, count) = (id(*i), number(p.time), number(p.count));
                o.texts::<&[u8]>(&[
                    b"XCLAIM",
                    key,
                    name,
                    &p.consumer,
                    b"0",
                    &i,
                    b"TIME",
                    &time,
                    b"RETRYCOUNT",
                    &count,
                    b"JUSTID",
                    b"FORCE",
                ]);
            }
        }
        if !gone.is_empty() {
            // Those before the first entry were cut off, which leaves no mark in the stream.
            let cut = if s.len() == 0 { gone.len() } else { gone.partition_point(|i| *i < s.first()) };
            let mut x = Split::new(o, "XDEL", key, gone.len() - cut);
            gone[cut..].iter().for_each(|i| x.item(&[&id(*i)]));
            o.texts::<&[u8]>(&[b"XTRIM", key, b"MAXLEN", &number(s.len())]);
            set(o, s.added);
        }
    }
}
impl Form for Commands {
    fn add(&mut self, db: usize, r: &Rec, v: View) -> Result<(), String> {
        if self.db != Some(db) {
            self.o.texts(&[b"SELECT", &number(db)[..]]);
            self.db = Some(db);
        }
        self.key.clear();
        r.put_key(&mut self.key);
        self.value(r.exp, v);
        Ok(())
    }
    fn bytes(&self) -> &[u8] {
        &self.o.b
    }
    fn clear(&mut self) {
        self.db = None;
        self.o.b.clear();
        self.o.b.shrink_to(4 << 20);
    }
}
impl Commands {
    fn value(&mut self, exp: u64, v: View) {
        let (o, key, old, geo) = (&mut self.o, &self.key[..], self.old, self.geo);
        match &v {
            View::Str(b) => o.texts(&[b"SET", key, b]),
            View::List(l) => {
                let mut s = Split::new(o, "RPUSH", key, l.len());
                l.range(0, l.len(), |i| {
                    i.with(|b| s.item(&[b]));
                    true
                });
            }
            View::Set(m) => {
                let mut s = Split::new(o, "SADD", key, m.len());
                m.each(|e| {
                    e.key.with(|b| s.item(&[b]));
                    true
                });
            }
            View::ZSet(z) => {
                let mut s = Split::new(o, "ZADD", key, z.len());
                z.range(0, z.len(), |i, score| {
                    let score = if geo { crate::cmd::geo::to_garnet(score) } else { score };
                    i.with(|b| s.item(&[&text::show_text(score), b]));
                    true
                });
            }
            View::Hash(h) => {
                let mut stay = 0;
                h.each(|e| {
                    stay += (e.exp == 0) as usize;
                    true
                });
                let mut s = Split::new(o, "HMSET", key, stay);
                h.each(|e| {
                    if e.exp == 0 {
                        e.key.with(|k| e.val.with(|v| s.item(&[k, v])));
                    }
                    true
                });
                h.each(|e| {
                    if e.exp != 0 {
                        let at = number(e.exp);
                        e.key.with(|k| {
                            e.val.with(|v| {
                                if old {
                                    o.texts::<&[u8]>(&[b"HSET", key, k, v]);
                                    o.texts::<&[u8]>(&[b"HPEXPIREAT", key, &at, b"FIELDS", b"1", k]);
                                } else {
                                    o.texts::<&[u8]>(&[b"HSETEX", key, b"PXAT", &at, b"FIELDS", b"1", k, v]);
                                }
                            })
                        });
                    }
                    true
                });
            }
            View::Stream(s) => self.stream(s),
        }
        if exp != 0 {
            self.o.texts(&[b"PEXPIREAT", &self.key[..], &number(exp)]);
        }
    }
}
/// Commands that give a key this value at another server, whatever it is there. `few` and `geo`: see `Commands`.
pub fn whole(key: &[u8], exp: u64, v: View, few: bool, geo: bool) -> Vec<u8> {
    let mut c = Commands { key: key.to_vec(), old: true, few, geo, ..Commands::default() };
    if !matches!(v, View::Str(_)) {
        c.o.texts(&[b"UNLINK", key]);
    }
    c.value(exp, v);
    c.o.b
}
/// Writes a snapshot as commands.
pub fn write(snap: &Snapshot, libs: &[Vec<u8>], stop: &AtomicBool, to: &NewFile) -> Result<(), String> {
    let mut c = Commands::default();
    if srv().config.on("aof-timestamp-enabled") {
        c.o.raw(format!("#TS:{}\r\n", clock::now_ms() / 1000).as_bytes());
    }
    libs.iter().for_each(|l| c.o.texts::<&[u8]>(&[b"FUNCTION", b"LOAD", l]));
    let put = |b: &[u8]| to.add(b).map_err(|e| text::os(&e));
    put(c.bytes())?;
    save::each_part(snap, stop, save::helpers(), Commands::default, |c: &mut Commands| put(c.bytes()))
}
