//! The stream of changes, cut into the entries that clients see, see `changes.rs`. A part of it comes from memory, or from
//! the files of the log when memory has it no more.
use crate::feed::{self, Point};
use crate::resp::{Limits, Parsed, parse};
use crate::server::srv;
use densor_store::stream::Id;
use std::io::Error;
use std::os::unix::fs::FileExt;

/// Bytes that are read at a time, at least one whole command.
const SIZE: usize = 1 << 20;
/// Says of the removal behind it that nobody asked for it. For all others it is a `PING`, like the marks with the time.
pub const EXPIRED: &[u8] = b"densor-expired";
pub const EVICTED: &[u8] = b"densor-evicted";

/// Why a part of the stream cannot be read.
#[derive(Debug)]
pub enum Lost {
    /// It was so long ago that nobody has it any more.
    Gone,
    Failed(Error),
}
#[derive(Clone, Copy)]
struct Change {
    /// Where it begins, from the start of the window.
    at: u32,
    ms: u64,
    db: u32,
    reason: &'static str,
    /// Its words, in the list of the window.
    words: (u32, u32),
}
/// Whole commands of the stream that follow each other.
pub struct Window {
    pub from: Point,
    /// What follows begins here.
    pub to: Point,
    b: Vec<u8>,
    words: Vec<(u32, u32)>,
    list: Vec<Change>,
}
impl Window {
    /// Reads what follows a point, up to `end`, a place where a command ends. None: nothing is there yet.
    pub fn load(from: Point, end: u64) -> Result<Option<Window>, Lost> {
        let (mut size, name) = (SIZE, srv().config.text("change-stream"));
        while from.at < end {
            let n = (end - from.at).min(size as u64) as usize;
            let mut b = Vec::with_capacity(n);
            bytes(from.at, from.at + n as u64, &mut b)?;
            let (w, need) = Window::cut(from, b, name.as_bytes());
            if !w.list.is_empty() || w.to.at > from.at {
                return Ok(Some(w));
            }
            if n as u64 == end - from.at {
                break;
            }
            // One command is longer than that.
            size = need.max(size * 2);
        }
        Ok(None)
    }
    /// Cuts bytes into commands. Those that are not whole stay outside, and the second number tells how many bytes the
    /// first of them needs at least. `name` is that of the stream itself: what its groups do is no change of data, and
    /// their readers would get news for ever.
    fn cut(from: Point, b: Vec<u8>, name: &[u8]) -> (Window, usize) {
        const LIMITS: Limits = Limits { bulk: u32::MAX as usize, line: 64 << 10, trusted: true };
        let mut w = Window { from, to: from, b, words: vec![], list: vec![] };
        let (mut i, mut need, mut places, mut reason) = (0, 0, vec![], "");
        // What was said about a removal belongs to it, and a transaction is seen as a whole or not at all: a window never
        // ends inside of them.
        let (mut end, mut open, mut kept) = (from, false, (0, 0));
        while i < w.b.len() {
            places.clear();
            let next = match parse(&w.b, i, &mut places, &LIMITS) {
                Parsed::Done(next) => next,
                Parsed::More(n) => {
                    need = i + n;
                    break;
                }
                // Room at the end of a file, or a place that is none: nothing can be read from here on.
                _ => break,
            };
            let word = |k: usize| places.get(k).map_or(&[][..], |x| &w.b[x.0 as usize..x.1 as usize]);
            let mut begins = "";
            match () {
                _ if places.is_empty() => {}
                _ if places.len() == 2 && word(0).eq_ignore_ascii_case(b"select") => {
                    end.db = crate::text::int(word(1)).map_or(feed::UNKNOWN, |n| n as u32);
                }
                _ if word(0).eq_ignore_ascii_case(b"ping") => match word(1) {
                    EXPIRED => begins = "expired",
                    EVICTED => begins = "evicted",
                    _ => end.ms = feed::time_of(&w.b, &places).map_or(end.ms, |ms| ms.max(end.ms)),
                },
                _ if word(0).eq_ignore_ascii_case(b"multi") => open = true,
                _ if word(0).eq_ignore_ascii_case(b"exec") => open = false,
                _ if is_hidden(word(0)) => {}
                _ if of_groups(word(0), word(1), word(2), name) => {}
                _ => {
                    let first = w.words.len() as u32;
                    w.words.extend_from_slice(&places);
                    let words = (first, w.words.len() as u32);
                    w.list.push(Change { at: i as u32, ms: end.ms, db: end.db, reason, words });
                }
            }
            reason = begins;
            i = next;
            end.at = from.at + i as u64;
            if reason.is_empty() && !open {
                (w.to, kept) = (end, (w.list.len(), w.words.len()));
            }
        }
        w.list.truncate(kept.0);
        w.words.truncate(kept.1);
        w.b.truncate((w.to.at - from.at) as usize);
        (w, need)
    }
    /// Memory that it takes.
    pub fn bytes(&self) -> usize {
        self.b.capacity() + self.words.capacity() * 8 + self.list.capacity() * size_of::<Change>()
    }
    pub fn len(&self) -> usize {
        self.list.len()
    }
    /// The first command whose entries can come after this ID.
    pub fn after(&self, id: Id) -> usize {
        // An entry in the middle of a command has a place inside of it, so the command before the next one counts.
        self.list.partition_point(|c| (c.ms, self.from.at + c.at as u64) <= (id.ms, id.seq)).saturating_sub(1)
    }
    /// Calls `f` for each entry of a command.
    pub fn entries(&self, i: usize, mut f: impl FnMut(&Entry)) {
        let c = self.list[i];
        let words: Vec<&[u8]> = self.words[c.words.0 as usize..c.words.1 as usize]
            .iter()
            .map(|x| &self.b[x.0 as usize..x.1 as usize])
            .collect();
        let id = |n: usize| Id { ms: c.ms, seq: self.from.at + c.at as u64 + n as u64 };
        let entry = |id, name, keys, args| Entry { id, db: c.db, name, keys, args, reason: c.reason };
        let is = |name: &str| words[0].eq_ignore_ascii_case(name.as_bytes());
        match () {
            _ if is("del") || is("unlink") => {
                words[1..].iter().enumerate().for_each(|(n, k)| f(&entry(id(n), "del", vec![*k], vec![])))
            }
            _ if is("mset") || is("msetnx") => words[1..]
                .chunks_exact(2)
                .enumerate()
                .for_each(|(n, x)| f(&entry(id(n), "set", vec![x[0]], vec![x[1]]))),
            // The condition was true, and it is no part of what changed.
            _ if is("msetex") => {
                let end = crate::text::int(words[1]).map_or(2, |n| 2 + 2 * n as usize).min(words.len());
                let mut more = words[end..].to_vec();
                more.retain(|w| !w.eq_ignore_ascii_case(b"nx") && !w.eq_ignore_ascii_case(b"xx"));
                let pairs = words[2..end].chunks_exact(2).enumerate();
                pairs.for_each(|(n, x)| f(&entry(id(n), "set", vec![x[0]], [&[x[1]], &more[..]].concat())))
            }
            _ => {
                let mut places = vec![];
                let table = &srv().table;
                let name = table.find(words[0]).map_or("", |cmd| {
                    // Where the keys of XGROUP are is said by its parts.
                    let part = words.get(1).and_then(|w| table.sub(cmd, w)).unwrap_or(cmd);
                    let _ = part.keys(&words, &mut places);
                    cmd.real()
                });
                f(&whole(id(0), &c, name, &words, places.iter().map(|p| p.at)))
            }
        }
    }
}
/// The entry of a command that stays in one piece: its first key stands for itself, all others are arguments.
fn whole<'a>(id: Id, c: &Change, name: &'a str, words: &[&'a [u8]], keys: impl Iterator<Item = usize>) -> Entry<'a> {
    let at: Vec<usize> = keys.collect();
    let first = at.first().copied().unwrap_or(0);
    Entry {
        id,
        db: c.db,
        name,
        keys: at.iter().map(|k| words[*k]).collect(),
        args: words.iter().enumerate().skip(1).filter(|(i, _)| *i != first).map(|(_, w)| *w).collect(),
        reason: c.reason,
    }
}
/// What clients read of a change.
pub struct Entry<'a> {
    pub id: Id,
    pub db: u32,
    /// As it is called without `rename-command`, in small letters.
    pub name: &'a str,
    /// All of its keys. None: it is about the whole database.
    pub keys: Vec<&'a [u8]>,
    pub args: Vec<&'a [u8]>,
    pub reason: &'static str,
}
impl Entry<'_> {
    /// Whether it belongs to the changes of this database. A few commands reach into another one than theirs.
    pub fn is_in(&self, db: u32) -> bool {
        let is = |n: &&[u8]| crate::text::int(n) == Some(db as i64);
        match self.name {
            _ if self.db == feed::UNKNOWN => true,
            "flushall" => true,
            "swapdb" => self.args.iter().any(is),
            "move" if self.args.iter().any(is) => true,
            "copy" if self.args[1..].windows(2).any(|w| w[0].eq_ignore_ascii_case(b"db") && is(&w[1])) => true,
            _ => self.db == db,
        }
    }
    /// Whether somebody who asks for the keys that fit a pattern gets it. What is about the whole database is for everybody.
    pub fn fits(&self, pattern: &[u8]) -> bool {
        self.keys.is_empty() || self.keys.iter().any(|k| crate::text::glob(pattern, k, false))
    }
    /// Writes it like an entry of any stream, for a reader of the changes of one database. A command that ran in another
    /// one says so, or nobody would know where a key came from.
    pub fn write(&self, o: &mut Vec<u8>, db: u32) {
        let far = self.db != db && self.db != feed::UNKNOWN;
        let n = 1 + !self.keys.is_empty() as usize + self.args.len() + far as usize + !self.reason.is_empty() as usize;
        head(o, b'*', 2);
        bulk(o, format!("{}-{}", self.id.ms, self.id.seq).as_bytes());
        head(o, b'*', n * 2);
        let mut pair = |k: &str, v: &[u8]| {
            bulk(o, k.as_bytes());
            bulk(o, v);
        };
        pair("command", self.name.as_bytes());
        if let Some(k) = self.keys.first() {
            pair("key", k);
        }
        self.args.iter().enumerate().for_each(|(i, a)| pair(&format!("arg{}", i + 1), a));
        if far {
            pair("database", self.db.to_string().as_bytes());
        }
        if !self.reason.is_empty() {
            pair("reason", self.reason.as_bytes());
        }
    }
}
fn head(o: &mut Vec<u8>, kind: u8, n: usize) {
    o.push(kind);
    o.extend_from_slice(n.to_string().as_bytes());
    o.extend_from_slice(b"\r\n");
}
fn bulk(o: &mut Vec<u8>, b: &[u8]) {
    head(o, b'$', b.len());
    o.extend_from_slice(b);
    o.extend_from_slice(b"\r\n");
}
/// These change no data.
fn is_hidden(name: &[u8]) -> bool {
    ["publish", "spublish", "replconf", "script", "function"].iter().any(|n| name.eq_ignore_ascii_case(n.as_bytes()))
}
/// Whether a command is about groups of the change stream.
fn of_groups(command: &[u8], a: &[u8], b: &[u8], name: &[u8]) -> bool {
    let is = |n: &[&str]| n.iter().any(|n| command.eq_ignore_ascii_case(n.as_bytes()));
    let key = if is(&["xgroup"]) { b } else { a };
    is(&["xgroup", "xclaim", "xack"]) && crate::changes::pattern_of(name, key).is_some()
}
/// Bytes of the stream, from memory or from the files.
fn bytes(from: u64, to: u64, b: &mut Vec<u8>) -> Result<(), Lost> {
    let sv = srv();
    if let Some(r) = sv.feed.reader(Some(from)) {
        sv.feed.pieces(from, to).for_each(|p| b.extend_from_slice(p));
        sv.feed.end_reader(&r);
        return Ok(());
    }
    let mut at = from;
    while at < to {
        let (file, offset, end) = sv.log.find(at).ok_or(Lost::Gone)?;
        let have = b.len();
        b.resize(have + (end.min(to) - at) as usize, 0);
        file.read_exact_at(&mut b[have..], offset).map_err(Lost::Failed)?;
        at = end.min(to);
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    fn command(words: &[&str]) -> String {
        words.iter().fold(format!("*{}\r\n", words.len()), |s, w| s + &format!("${}\r\n{w}\r\n", w.len()))
    }
    fn all(w: &Window) -> Vec<String> {
        let mut v = vec![];
        for i in 0..w.len() {
            w.entries(i, |e| {
                let text = |l: &[&[u8]]| l.iter().map(|k| String::from_utf8_lossy(k)).collect::<Vec<_>>().join(" ");
                v.push(format!(
                    "{}-{} {} {} {}|{}|{}",
                    e.id.ms,
                    e.id.seq,
                    e.db,
                    e.name,
                    text(&e.keys),
                    text(&e.args),
                    e.reason
                ));
            });
        }
        v
    }
    #[test]
    fn commands_become_entries() {
        let time = |ms: u64| command(&["PING", &format!("densor-time {ms:013}")]);
        let from = Point { at: 100, ms: 3, db: 2 };
        let del = command(&["DEL", "a", "b"]);
        let mset = command(&["mset", "x", "1", "y", "2"]);
        let gone = command(&["PING", "densor-expired"]) + &command(&["UNLINK", "k"]);
        let s = del.clone()
            + &time(7)
            + &command(&["MULTI"])
            + &command(&["SELECT", "5"])
            + &mset
            + &command(&["EXEC"])
            + &command(&["XACK", "news", "g", "1-1"])
            + &command(&["XGROUP", "SETID", "news:a*", "g", "1-1"])
            + &gone;
        let (w, _) = Window::cut(from, s.clone().into_bytes(), b"news");
        let at = |part: &str| 100 + s.find(part).unwrap() as u64;
        let (m, u) = (at(&mset), at("*2\r\n$6\r\nUNLINK"));
        let should = [
            "3-100 2 del a||".into(),
            "3-101 2 del b||".into(),
            format!("7-{m} 5 set x|1|"),
            format!("7-{} 5 set y|2|", m + 1),
            format!("7-{u} 5 del k||expired"),
        ];
        assert_eq!(all(&w), should);
        assert_eq!(w.to, Point { at: 100 + s.len() as u64, ms: 7, db: 5 });

        // Wherever the bytes end, what is whole can be read, and the rest follows without a gap.
        for end in 0..s.len() {
            let (a, need) = Window::cut(from, s.as_bytes()[..end].to_vec(), b"news");
            let rest = (a.to.at - 100) as usize;
            let multi = s.find("*1\r\n$5\r\nMULTI").unwrap();
            let exec = s.find("EXEC").unwrap() + 6;
            assert!(rest <= end && !(multi + 1..exec).contains(&rest), "a part of a transaction at {end}");
            assert!(rest == end || need > 0 || rest == multi || s[rest..].starts_with(&gone));
            let (b, _) = Window::cut(a.to, s.as_bytes()[rest..].to_vec(), b"news");
            let both: Vec<String> = all(&a).into_iter().chain(all(&b)).collect();
            assert_eq!(both, should, "cut at {end}");
        }
        // A reader that has an entry goes on in its command, which may have more of them.
        assert_eq!(w.after(Id { ms: 0, seq: 0 }), 0);
        assert_eq!(w.after(Id { ms: 7, seq: m }), 1);
        assert_eq!(w.after(Id { ms: 7, seq: u }), 2);
        assert!(!of_groups(b"XACK", b"newsletter", b"g", b"news") && !of_groups(b"SET", b"news", b"1", b"news"));
    }
}
