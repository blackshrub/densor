//! Reads keys type by type from a server that does not give them in one piece, or not as they are: Garnet knows DUMP for
//! strings only, and that of Kvrocks makes 1 of the text 01.
use crate::clock;
use crate::migrate::{Answer, Wire};
use crate::resp::encode;
use densor_rdb::{Consumer, Group, Pending, Stream, StreamId, Value};
use std::collections::HashMap;
use std::io::{Error, ErrorKind};
use std::sync::Arc;
use std::time::Duration;

/// So many bytes of commands go there before their answers are read: a server may stop to read until somebody takes what
/// it said.
const WINDOW: usize = 32 << 10;
/// So many fields are asked for at once.
const FIELDS: usize = 1000;
/// So many times keys are read again that changed meanwhile: all of them, and then each alone.
const TRIES: usize = 3;

/// The value and its end, 0 for never. None: there is no such key. Or why it cannot come.
pub type Got = Result<Option<(Value, u64)>, String>;

/// Commands, and where each one ends.
#[derive(Default)]
struct Batch {
    b: Vec<u8>,
    ends: Vec<usize>,
    asking: bool,
}
impl Batch {
    fn add(&mut self, l: &[&[u8]]) {
        if self.asking {
            encode(&mut self.b, &[b"ASKING"]);
        }
        encode(&mut self.b, l);
        self.ends.push(self.b.len());
    }
    /// Their answers, in the same order.
    fn run(&mut self, w: &mut Wire, wait: Duration) -> Result<std::vec::IntoIter<Answer>, Error> {
        let (mut l, mut from, mut i) = (vec![], 0, 0);
        while i < self.ends.len() {
            let n = self.ends[i..].iter().take_while(|e| **e - from <= WINDOW).count().max(1);
            let to = self.ends[i + n - 1];
            w.send(&self.b[from..to], wait)?;
            for _ in 0..n {
                if self.asking {
                    w.answer()?;
                }
                l.push(w.answer()?);
            }
            (from, i) = (to, i + n);
        }
        self.b.clear();
        self.ends.clear();
        Ok(l.into_iter())
    }
}

/// How a server is asked.
#[derive(Clone, Copy)]
pub struct Way {
    /// The keys are on their way to it.
    pub asking: bool,
    /// Nobody writes there now. EXEC would wait for the end of that in Kvrocks.
    pub still: bool,
    /// Fields of hashes may have ends of their own.
    pub ends: bool,
    /// Members of sorted sets too, as only Garnet knows it.
    pub members: bool,
    pub wait: Duration,
}
/// Whether that server knows a command. Never with names from there: Kvrocks repeats them as they are when it does not, and
/// a line that ends in the middle of one ruins all answers after it.
pub fn knows(w: &mut Wire, command: &[&[u8]], wait: Duration) -> Result<bool, Error> {
    let a = w.ask(command, wait)?;
    Ok(!matches!(a, Answer::Error(e) if e.to_ascii_lowercase().contains("unknown command")))
}
impl Way {
    /// What has to be asked there about ends.
    pub fn of(w: &mut Wire, garnet: bool, wait: Duration) -> Result<Way, Error> {
        let ends = knows(w, &[b"HPEXPIRETIME", b"densor", b"FIELDS", b"1", b"field"], wait)?;
        let members = garnet && knows(w, &[b"ZPEXPIRETIME", b"densor", b"MEMBERS", b"1", b"member"], wait)?;
        Ok(Way { asking: false, still: false, ends, members, wait })
    }
}
/// Reads these keys of the database that is selected there.
pub fn read(w: &mut Wire, keys: &[&[u8]], way: Way) -> Result<Vec<Got>, Error> {
    for _ in 0..TRIES {
        if w.alone {
            break;
        }
        match attempt(w, keys, way) {
            // In a cluster Garnet watches keys of one slot only.
            Err(e) if e.to_string().starts_with("CROSSSLOT") => w.alone = true,
            r => {
                if let Some(l) = r? {
                    return Ok(l);
                }
            }
        }
    }
    let one = |k: &&[u8]| {
        for _ in 0..TRIES {
            if let Some(got) = attempt(w, &[*k], way)?.and_then(|mut l| l.pop()) {
                return Ok(got);
            }
        }
        Ok(Err("it changes again and again".into()))
    };
    keys.iter().map(one).collect()
}
/// What else has to be asked about a value.
enum More {
    /// Ends of these fields.
    Ends(usize, usize, usize),
    /// Whether any of its members ends.
    Members(usize),
    /// Consumers and unconfirmed entries of a group.
    Consumers(usize, usize),
    Pending(usize, usize),
}
/// None: somebody changed one of them meanwhile, so its parts may not belong together.
fn attempt(
    w: &mut Wire,
    keys: &[&[u8]],
    Way { asking, still, ends: may_end, members, wait }: Way,
) -> Result<Option<Vec<Got>>, Error> {
    let mut q = Batch { asking, ..Default::default() };
    let (expiry, base) = w.expiry(wait)?;
    let now = clock::now_ms();
    for k in keys {
        if !still {
            q.add(&[b"WATCH", k]);
        }
        q.add(&[b"TYPE", k]);
        q.add(&[expiry, k]);
    }
    let mut l = q.run(w, wait)?;
    let mut all = vec![];
    for k in keys {
        // One that knows no WATCH has to do without.
        let kind = match l.by_ref().nth(!still as usize) {
            Some(Answer::Line(kind)) => kind,
            Some(Answer::Error(e)) => return Err(Error::other(e)),
            _ => return Err(ErrorKind::InvalidData.into()),
        };
        let end = match l.next() {
            Some(Answer::Int(n)) if n >= 0 => base + n.max(1) as u64,
            Some(Answer::Int(_)) => 0,
            Some(Answer::Error(e)) => return Err(Error::other(e)),
            _ => return Err(ErrorKind::InvalidData.into()),
        };
        let parts: &[&[&[u8]]] = match &kind[..] {
            // Kvrocks has names of its own for a string whose bits were set, and for a set of numbers.
            "string" | "bitmap" => &[&[b"GET", k]],
            "sortedint" => &[&[b"DUMP", k]],
            "list" => &[&[b"LRANGE", k, b"0", b"-1"]],
            "set" => &[&[b"SMEMBERS", k]],
            "zset" => &[&[b"ZRANGE", k, b"0", b"-1", b"WITHSCORES"]],
            "hash" => &[&[b"HGETALL", k]],
            "stream" => &[&[b"XRANGE", k, b"-", b"+"], &[b"XINFO", b"STREAM", k], &[b"XINFO", b"GROUPS", k]],
            _ => &[],
        };
        parts.iter().for_each(|p| q.add(p));
        all.push((kind, end, parts.len()));
    }
    // The end of the transaction goes with them when nothing else has to be asked.
    let asks = |kind: &str| kind == "stream" || kind == "hash" && may_end || kind == "zset" && members;
    let early = !still && !all.iter().any(|x| asks(&x.0));
    let end = |q: &mut Batch| [b"MULTI", &b"EXEC"[..]].iter().for_each(|c| q.add(&[c]));
    if early {
        end(&mut q);
    }
    let mut l = q.run(w, wait)?;
    let mut got: Vec<Got> = vec![];
    for (kind, end, n) in all {
        let v = value(&kind, l.by_ref().take(n).collect());
        got.push(v.map(|v| v.map(|v| (v, end))));
    }
    let mut more = vec![];
    for (i, (k, x)) in keys.iter().zip(&got).enumerate() {
        match x {
            Ok(Some((Value::Hash(l), _))) if may_end => {
                for (n, part) in l.chunks(FIELDS).enumerate() {
                    let count = part.len().to_string();
                    let mut c = vec![&b"HPEXPIRETIME"[..], k, b"FIELDS", count.as_bytes()];
                    c.extend(part.iter().map(|x| &x.0[..]));
                    q.add(&c);
                    more.push(More::Ends(i, n * FIELDS, part.len()));
                }
            }
            Ok(Some((Value::ZSet(l), _))) if members => {
                for part in l.chunks(FIELDS) {
                    let count = part.len().to_string();
                    let mut c = vec![&b"ZPEXPIRETIME"[..], k, b"MEMBERS", count.as_bytes()];
                    c.extend(part.iter().map(|x| &x.0[..]));
                    q.add(&c);
                    more.push(More::Members(i));
                }
            }
            Ok(Some((Value::Stream(s), _))) => {
                for (n, g) in s.groups.iter().enumerate() {
                    q.add(&[b"XINFO", b"CONSUMERS", k, &g.name]);
                    more.push(More::Consumers(i, n));
                    // The number of its unconfirmed entries, see `groups`.
                    if let Some(p) = g.pending.first() {
                        q.add(&[b"XPENDING", k, &g.name, b"-", b"+", p.count.to_string().as_bytes()]);
                        more.push(More::Pending(i, n));
                    }
                }
            }
            _ => {}
        }
    }
    if !early {
        if !still {
            end(&mut q);
        }
        l = q.run(w, wait)?;
    }
    for m in more {
        let a = l.next().ok_or(ErrorKind::InvalidData)?;
        let (More::Ends(i, ..) | More::Members(i) | More::Consumers(i, _) | More::Pending(i, _)) = m;
        let done = match (&mut got[i], m) {
            (Ok(Some((Value::Hash(l), _))), More::Ends(_, from, n)) => ends(&mut l[from..from + n], a),
            (Ok(Some(_)), More::Members(_)) => stay(a),
            (Ok(Some((Value::Stream(s), _))), More::Consumers(_, g)) => consumers(&mut s.groups[g], a, now),
            (Ok(Some((Value::Stream(s), _))), More::Pending(_, g)) => pending(&mut s.groups[g], a, now),
            _ => Ok(()),
        };
        if let Err(e) = done {
            got[i] = Err(e);
        }
    }
    // Fields that ended meanwhile.
    for x in &mut got {
        if let Ok(Some((Value::Hash(l), _))) = x {
            l.retain(|f| f.2 != Some(0));
            if l.is_empty() {
                *x = Ok(None);
            }
        }
    }
    match l.nth(1) {
        None => Ok(Some(got)),
        Some(Answer::Nil) => Ok(None),
        Some(Answer::List(_)) => Ok(Some(got)),
        Some(Answer::Error(e)) => Err(Error::other(e)),
        _ => Err(ErrorKind::InvalidData.into()),
    }
}

// ---- answers

const ODD: &str = "its answer is not the one of Redis";
fn list(a: Option<Answer>) -> Result<Vec<Answer>, String> {
    match a {
        Some(Answer::List(l)) => Ok(l),
        Some(Answer::Error(e)) => Err(e),
        _ => Err(ODD.into()),
    }
}
fn bytes(a: Answer) -> Result<Vec<u8>, String> {
    match a {
        Answer::Bulk(b) => Ok(b),
        Answer::Int(n) => Ok(n.to_string().into_bytes()),
        _ => Err(ODD.into()),
    }
}
fn two(l: Vec<Answer>) -> Result<Vec<(Vec<u8>, Vec<u8>)>, String> {
    let (mut l, mut v) = (l.into_iter(), vec![]);
    while let (Some(a), Some(b)) = (l.next(), l.next()) {
        v.push((bytes(a)?, bytes(b)?));
    }
    Ok(v)
}
fn value(kind: &str, l: Vec<Answer>) -> Result<Option<Value>, String> {
    let mut l = l.into_iter();
    let all = |l: Vec<Answer>| l.into_iter().map(bytes).collect::<Result<Vec<_>, _>>();
    let v = match kind {
        "none" => return Ok(None),
        "sortedint" => match l.next() {
            Some(Answer::Bulk(b)) => crate::cmd::dump::read(&b).map_err(|e| e.to_string())?,
            _ => return Err(ODD.into()),
        },
        "string" | "bitmap" => match l.next() {
            Some(Answer::Nil) => return Ok(None),
            Some(Answer::Error(e)) => return Err(e),
            Some(a) => Value::Str(bytes(a)?),
            None => return Err(ODD.into()),
        },
        "list" => Value::List(all(list(l.next())?)?),
        "set" => Value::Set(all(list(l.next())?)?),
        "zset" => {
            let score = |(m, s): (Vec<u8>, Vec<u8>)| {
                let n = std::str::from_utf8(&s).ok().and_then(|s| s.parse::<f64>().ok()).filter(|n| !n.is_nan());
                n.map(|n| (m, n)).ok_or_else(|| ODD.to_string())
            };
            Value::ZSet(two(list(l.next())?)?.into_iter().map(score).collect::<Result<_, _>>()?)
        }
        "hash" => Value::Hash(two(list(l.next())?)?.into_iter().map(|(k, v)| (k, v, None)).collect()),
        "stream" => {
            let (entries, about) = (list(l.next())?, l.next());
            if matches!(&about, Some(Answer::Error(e)) if e.contains("no such key")) {
                return Ok(None);
            }
            Value::Stream(Box::new(stream(entries, list(about)?, list(l.next())?)?))
        }
        "hyperloglog" => return Err("this server gives nobody the contents of a HyperLogLog".into()),
        _ => return Err(format!("its type is {kind}, which does not exist here")),
    };
    // It ended after its type was told.
    let gone = match &v {
        Value::List(l) | Value::Set(l) => l.is_empty(),
        Value::ZSet(l) => l.is_empty(),
        Value::Hash(l) => l.is_empty(),
        _ => false,
    };
    Ok((!gone).then_some(v))
}
/// Err: some members of a sorted set end by themselves.
fn stay(a: Answer) -> Result<(), String> {
    match list(Some(a))?.iter().all(|x| matches!(x, Answer::Int(-1))) {
        true => Ok(()),
        false => Err("some of its members end by themselves (ZPEXPIRE), which does not exist here".into()),
    }
}
/// When fields of a hash end. Some(0): it is gone already.
fn ends(l: &mut [(Vec<u8>, Vec<u8>, Option<u64>)], a: Answer) -> Result<(), String> {
    for (x, a) in l.iter_mut().zip(list(Some(a))?) {
        x.2 = match a {
            Answer::Int(-1) => None,
            Answer::Int(n) => Some(n.max(0) as u64),
            _ => return Err(ODD.into()),
        };
    }
    Ok(())
}
fn id(a: &Answer) -> Result<StreamId, String> {
    let Answer::Bulk(b) = a else { return Err(ODD.into()) };
    let (ms, seq) = std::str::from_utf8(b).ok().and_then(|s| s.split_once('-')).ok_or(ODD)?;
    Ok(StreamId { ms: ms.parse().map_err(|_| ODD)?, seq: seq.parse().map_err(|_| ODD)? })
}
/// The value with this name in a list of names and values.
fn field<'a>(l: &'a [Answer], name: &str) -> Option<&'a Answer> {
    let is = |x: &&[Answer]| matches!(&x[0], Answer::Bulk(b) if b == name.as_bytes());
    l.chunks_exact(2).find(is).map(|x| &x[1])
}
fn number(l: &[Answer], name: &str) -> Option<u64> {
    if let Some(Answer::Int(n)) = field(l, name) { u64::try_from(*n).ok() } else { None }
}
fn stream(entries: Vec<Answer>, about: Vec<Answer>, groups: Vec<Answer>) -> Result<Stream, String> {
    let (mut s, mut names) = (Stream::default(), HashMap::<Vec<u8>, Arc<[u8]>>::new());
    for x in entries {
        let mut x = list(Some(x))?.into_iter();
        let (Some(at), Some(fields)) = (x.next(), x.next()) else { return Err(ODD.into()) };
        let fields = two(list(Some(fields))?)?;
        let name = |k: Vec<u8>| names.entry(k).or_insert_with_key(|k| k[..].into()).clone();
        let mut name = name;
        s.entries.push((id(&at)?, fields.into_iter().map(|(k, v)| (name(k), v)).collect()));
    }
    let place = |name: &str| field(&about, name).map_or(Ok(StreamId::default()), id);
    s.first_id = s.entries.first().map_or(StreamId::default(), |x| x.0);
    s.last_id = place("last-generated-id")?.max(s.entries.last().map_or(StreamId::default(), |x| x.0));
    s.max_deleted_id = place("max-deleted-entry-id")?;
    s.entries_added = number(&about, "entries-added").unwrap_or(0).max(s.entries.len() as u64);
    for g in groups {
        let g = list(Some(g))?;
        let name = if let Some(Answer::Bulk(b)) = field(&g, "name") { b.clone() } else { return Err(ODD.into()) };
        // Until the entries come: how many there are.
        let count = number(&g, "pending").unwrap_or(0);
        let some = Pending { id: StreamId::default(), delivery_ms: 0, count, consumer: None };
        s.groups.push(Group {
            name,
            last_id: field(&g, "last-delivered-id").map_or(Ok(StreamId::default()), id)?,
            entries_read: number(&g, "entries-read"),
            pending: if count > 0 { vec![some] } else { vec![] },
            consumers: vec![],
        });
    }
    Ok(s)
}
fn consumers(g: &mut Group, a: Answer, now: u64) -> Result<(), String> {
    for x in list(Some(a))? {
        let x = list(Some(x))?;
        let Some(Answer::Bulk(name)) = field(&x, "name") else { return Err(ODD.into()) };
        let ago = |n| number(&x, n).map(|n| now.saturating_sub(n));
        // Servers before 7.2 have only the first of these.
        let (seen_ms, active_ms) = (ago("idle").unwrap_or(now), ago("inactive"));
        let active_ms = active_ms.or((number(&x, "pending") > Some(0)).then_some(seen_ms));
        g.consumers.push(Consumer { name: name.clone(), seen_ms, active_ms });
    }
    Ok(())
}
fn pending(g: &mut Group, a: Answer, now: u64) -> Result<(), String> {
    g.pending.clear();
    for x in list(Some(a))? {
        let x = list(Some(x))?;
        let [at, Answer::Bulk(who), Answer::Int(idle), Answer::Int(count)] = &x[..] else { return Err(ODD.into()) };
        let n = g.consumers.iter().position(|c| c.name == *who).unwrap_or_else(|| {
            g.consumers.push(Consumer { name: who.clone(), seen_ms: now, active_ms: Some(now) });
            g.consumers.len() - 1
        });
        let delivery_ms = now.saturating_sub((*idle).max(0) as u64);
        g.pending.push(Pending { id: id(at)?, delivery_ms, count: (*count).max(0) as u64, consumer: Some(n as u32) });
    }
    Ok(())
}
#[cfg(test)]
mod tests {
    use super::*;
    fn b(s: &str) -> Answer {
        Answer::Bulk(s.into())
    }
    #[test]
    fn scores_as_other_servers_write_them() {
        let l = ["a", "1E+300", "b", "-inf", "c", "inf", "d", "0.10000000000000001"].map(b).into();
        let Ok(Some(Value::ZSet(l))) = value("zset", vec![Answer::List(l)]) else { panic!("no sorted set") };
        assert_eq!(l.iter().map(|x| x.1).collect::<Vec<_>>(), [1e300, f64::NEG_INFINITY, f64::INFINITY, 0.1]);
        assert!(value("zset", vec![Answer::List(vec![b("a"), b("nan")])]).is_err());
    }
    #[test]
    fn a_type_that_nobody_knows_is_named() {
        assert!(value("ReJSON-RL", vec![]).unwrap_err().contains("ReJSON-RL"));
        assert_eq!(value("none", vec![]), Ok(None));
    }
    #[test]
    fn what_ended_meanwhile_is_no_empty_value() {
        for kind in ["list", "set", "zset", "hash"] {
            assert_eq!(value(kind, vec![Answer::List(vec![])]), Ok(None));
        }
        let none = || Answer::Error("ERR no such key".into());
        assert_eq!(value("stream", vec![Answer::List(vec![]), none(), none()]), Ok(None));
        assert!(stay(Answer::List(vec![Answer::Int(-1), Answer::Int(1_800_000_000_000)])).is_err());
    }
}
