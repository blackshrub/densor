//! The table of commands: names, flags, where their keys are, and the function behind each.
use crate::exec::{Args, Handler};
use crate::json::Json;
use std::collections::HashMap;

macro_rules! bits {
    ($t:ty; $($n:ident $s:literal)*) => { bits!(@ $t; 0; $($n $s)*); pub const NAMES: &[($t, &str)] = &[$(($n, $s)),*]; };
    (@ $t:ty; $i:expr; $n:ident $s:literal $($r:tt)*) => { pub const $n: $t = 1 << $i; bits!(@ $t; $i + 1; $($r)*); };
    (@ $t:ty; $i:expr;) => {};
}
/// Command flags, with the names clients see.
pub mod flag {
    bits! { u64;
        WRITE "write" READONLY "readonly" DENYOOM "denyoom" MODULE "module" ADMIN "admin" PUBSUB "pubsub"
        NOSCRIPT "noscript" BLOCKING "blocking" LOADING "loading" STALE "stale" SKIP_MONITOR "skip_monitor"
        SKIP_SLOWLOG "skip_slowlog" ASKING "asking" FAST "fast" NO_AUTH "no_auth" MAY_REPLICATE "may_replicate"
        SENTINEL "sentinel" ONLY_SENTINEL "only_sentinel" NO_MANDATORY_KEYS "no_mandatory_keys"
        PROTECTED "protected" NO_ASYNC_LOADING "no_async_loading" NO_MULTI "no_multi" MOVABLE "movablekeys"
        ALLOW_BUSY "allow_busy" ARBITRARY "touches_arbitrary_keys" ALL_DBS "all_dbs"
    }
    /// Nobody else is served in the middle of it: it may hold what only one can have at a time.
    pub const CLOSED: u64 = 1 << 47;
    /// May have to wait for other threads, or needs what only the usual worker has.
    pub const WAITS: u64 = 1 << 46;
    /// Runs while all other threads are stopped.
    pub const ALONE: u64 = 1 << 44;
    /// Goes through the database by itself, and so must not run while this thread holds locks.
    pub const WALKS: u64 = 1 << 45;
    /// Everything that can tell a client about the data.
    pub const LOOKS: u64 = WRITE | READONLY | MAY_REPLICATE | WALKS | EXEC | SCRIPT;
    pub const EXEC: u64 = 1 << 43;
    pub const SORT: u64 = 1 << 42;
    pub const SCRIPT: u64 = 1 << 41;
    /// May name a key of another database.
    pub const OTHER_DB: u64 = 1 << 40;
    /// Names the key it writes behind STORE or STOREDIST. The last one counts.
    pub const GEO: u64 = 1 << 39;
    /// Reads each key by itself, so that one key alone needs no lock.
    pub const SINGLE: u64 = 1 << 38;
    /// Takes about as long for any key.
    pub const QUICK: u64 = 1 << 37;
    /// Has one key, its first argument, never waits, and lets others go on.
    pub const ONE: u64 = 1 << 36;
    /// Asks where the leader of the group is.
    pub const SEEKS: u64 = 1 << 35;
}
/// Categories of commands, for access rules.
pub mod category {
    bits! { u64;
        KEYSPACE "keyspace" READ "read" WRITE "write" SET "set" SORTEDSET "sortedset" LIST "list" HASH "hash"
        STRING "string" BITMAP "bitmap" HYPERLOGLOG "hyperloglog" GEO "geo" STREAM "stream" PUBSUB "pubsub"
        ADMIN "admin" FAST "fast" SLOW "slow" BLOCKING "blocking" DANGEROUS "dangerous" CONNECTION "connection"
        TRANSACTION "transaction" SCRIPTING "scripting"
    }
}

/// Where a search for keys starts.
#[derive(Debug, Clone)]
pub enum Begin {
    At(usize),
    /// Behind this word, looked for from an argument on (negative: from the end, backwards).
    Word(String, i64),
    Unknown,
}
#[derive(Debug, Clone, Copy)]
pub enum Find {
    /// Last key relative to the first (negative: from the end), step, and a divisor for lists of keys and ids.
    Range(i64, usize, usize),
    /// Where the number of keys is, where the first one is, step. Both relative.
    Count(usize, usize, usize),
    Unknown,
}
#[derive(Debug, Clone)]
pub struct Spec {
    pub flags: Vec<String>,
    pub notes: String,
    pub begin: Begin,
    pub find: Find,
    pub write: bool,
    pub read: bool,
}
/// A key of a request: its place, and whether it is read or written.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Place {
    pub at: usize,
    pub read: bool,
    pub write: bool,
    pub spec: usize,
}

pub struct Command {
    pub id: usize,
    pub name: String,
    pub run: Handler,
    pub arity: i32,
    pub flags: u64,
    pub acl: u64,
    pub specs: Vec<Spec>,
    /// First key, last key, step, for the common case. (0, 0, 0): no keys or not this simple.
    pub span: (usize, i64, usize),
    pub subs: Vec<usize>,
    pub parent: Option<usize>,
    /// The name before `rename-command`.
    real: String,
    /// Its line in the list of commands.
    line: &'static str,
}
impl Command {
    #[inline(always)]
    pub fn has(&self, f: u64) -> bool {
        self.flags & f != 0
    }
    #[inline(always)]
    pub fn arity_ok(&self, n: usize) -> bool {
        if self.arity >= 0 { n == self.arity as usize } else { n >= -self.arity as usize }
    }
    /// The part behind `|` for a subcommand.
    pub fn short(&self) -> &str {
        self.name.rsplit('|').next().unwrap()
    }
    /// The name before `rename-command`.
    pub fn real(&self) -> &str {
        &self.real
    }
    /// What the list says about it. Read when somebody asks, because it takes more room than all the rest.
    pub fn doc(&self) -> Json {
        Json::read(self.line)
    }
    /// What two commands do with their key depends on the other arguments.
    pub fn exact_flags(&self, a: Args) -> Option<&'static [&'static str]> {
        let is = |b: &[u8], w: &str| b.eq_ignore_ascii_case(w.as_bytes());
        match self.real() {
            "set" if a.iter().skip(3).any(|w| is(w, "get")) => Some(&["RW", "access", "update"]),
            "set" => Some(&["OW", "update"]),
            "bitfield" => {
                let mut i = 2;
                while i < a.len() {
                    match () {
                        _ if is(a[i], "get") => i += 3,
                        _ if is(a[i], "overflow") => i += 2,
                        _ => return Some(&["RW", "access", "update"]),
                    }
                }
                Some(&["RO", "access"])
            }
            _ => None,
        }
    }
    /// Finds the keys of a request. Err: the arguments make no sense.
    pub fn keys(&self, a: Args, out: &mut Vec<Place>) -> Result<(), ()> {
        out.clear();
        if self.span.2 != 0 {
            let (first, last, step) = self.span;
            let last = if last < 0 { (a.len() as i64 + last).max(0) as usize } else { last as usize };
            let s = &self.specs[0];
            out.extend((first..=last.min(a.len() - 1)).step_by(step).map(|at| Place {
                at,
                read: s.read,
                write: s.write,
                spec: 0,
            }));
            return Ok(());
        }
        if self.specs.is_empty() {
            return Ok(());
        }
        if self.has(flag::EXEC) {
            let keys = conditions(a).ok_or(())?;
            out.extend(keys.map(|at| Place { at, read: true, write: false, spec: 0 }));
            return Ok(());
        }
        if self.has(flag::SORT | flag::GEO) {
            if self.has(flag::SORT) {
                sort_keys(a, out)
            } else {
                geo_keys(a, out)
            }
            return Ok(());
        }
        for (n, s) in self.specs.iter().enumerate() {
            let first = match &s.begin {
                Begin::At(i) => *i,
                Begin::Word(w, from) => {
                    let hit = |i: &usize| a[*i].eq_ignore_ascii_case(w.as_bytes());
                    let i = if *from >= 0 {
                        (*from as usize..a.len()).find(hit)
                    } else {
                        (1..=(a.len() as i64 + from).max(0) as usize).rev().find(hit)
                    };
                    match i {
                        Some(i) => i + 1,
                        None => continue,
                    }
                }
                Begin::Unknown => continue,
            };
            let (from, last, step) = match s.find {
                Find::Range(last, step, limit) => {
                    let last = if last >= 0 { first as i64 + last } else { a.len() as i64 + last };
                    let last =
                        if limit > 1 { first as i64 + (last - first as i64 + 1) / limit as i64 - 1 } else { last };
                    (first, last, step)
                }
                Find::Count(at, from, step) => {
                    let n = a.get(first + at).and_then(|b| crate::text::int(b)).ok_or(())?;
                    if n < 0 || n > a.len() as i64 {
                        return Err(());
                    }
                    let from = first + from;
                    (from, from as i64 + (n - 1) * step as i64, step)
                }
                Find::Unknown => continue,
            };
            if last >= a.len() as i64 {
                return Err(());
            }
            let mut i = from;
            while (i as i64) <= last {
                if !(self.name == "migrate" && a[i].is_empty()) {
                    out.push(Place { at: i, read: s.read, write: s.write, spec: n });
                }
                i += step;
            }
        }
        Ok(())
    }
}
/// SORT names a second key behind STORE, at any place.
fn sort_keys(a: Args, out: &mut Vec<Place>) {
    out.push(Place { at: 1, read: true, write: false, spec: 0 });
    let (mut i, mut store) = (2, None);
    while i < a.len() {
        let w = a[i];
        if w.eq_ignore_ascii_case(b"limit") {
            i += 2;
        } else if w.eq_ignore_ascii_case(b"get") || w.eq_ignore_ascii_case(b"by") {
            i += 1;
        } else if w.eq_ignore_ascii_case(b"store") && i + 1 < a.len() {
            store = Some(i + 1);
            i += 1;
        }
        i += 1;
    }
    out.extend(store.map(|at| Place { at, read: false, write: true, spec: 2 }));
}
/// Places of the keys in EXEC [IFEQ key value|IFNE key value|NX key|XX key ...]. None: these words make no sense.
pub fn conditions(a: Args) -> Option<impl Iterator<Item = usize> + use<>> {
    let mut keys = vec![];
    let mut i = 1;
    while i < a.len() {
        let is = |w: &str| a[i].eq_ignore_ascii_case(w.as_bytes());
        let words = match () {
            _ if is("ifeq") || is("ifne") => 3,
            _ if is("nx") || is("xx") => 2,
            _ => return None,
        };
        if i + words > a.len() {
            return None;
        }
        keys.push(i + 1);
        i += words;
    }
    Some(keys.into_iter())
}
fn geo_keys(a: Args, out: &mut Vec<Place>) {
    out.push(Place { at: 1, read: true, write: false, spec: 0 });
    let (mut i, mut store) = (5, None);
    while i + 1 < a.len() {
        let spec = 1 + a[i].eq_ignore_ascii_case(b"storedist") as usize;
        if spec == 2 || a[i].eq_ignore_ascii_case(b"store") {
            store = Some(Place { at: i + 1, read: false, write: true, spec });
            i += 1;
        }
        i += 1;
    }
    out.extend(store);
}

pub struct Table {
    pub all: Vec<Command>,
    slots: Vec<Slot>,
}
/// A name in the table.
#[derive(Clone, Copy, Default)]
struct Slot {
    word: u64,
    len: u32,
    /// Number of the command, from 1 on. 0: nothing here.
    i: u16,
    /// No other name has the same word and length.
    exact: bool,
}
/// The name as a number, the same for small and capital letters. Up to eight letters are all in it.
#[inline(always)]
fn word(n: &[u8]) -> u64 {
    let four = |i: usize| u32::from_le_bytes(n[i..i + 4].try_into().unwrap()) as u64;
    let w = match n.len() {
        0 => 0,
        l @ 1..=3 => n[0] as u64 | (n[l / 2] as u64) << 8 | (n[l - 1] as u64) << 16,
        l @ 4..=8 => four(0) | four(l - 4) << 32,
        l => {
            let mut x = 0;
            for i in (0..l - 4).step_by(4).chain([l - 4]) {
                x = (x ^ (four(i) | 0x2020_2020)).wrapping_mul(0x9E37_79B9_7F4A_7C15).rotate_left(29);
            }
            return x;
        }
    };
    w | 0x2020_2020_2020_2020
}
#[inline(always)]
fn place(word: u64, len: usize) -> usize {
    ((word ^ len as u64).wrapping_mul(0x9E37_79B9_7F4A_7C15) >> 40) as usize
}
const SLOTS: usize = 1024;
impl Table {
    /// `renamed`: old and new names, in the order of the settings file. An empty new name hides the command.
    pub fn new(handlers: &HashMap<&'static str, Handler>, renamed: &[(String, String)]) -> Result<Table, String> {
        let mut all: Vec<Command> = vec![];
        for l in include_str!("commands.jsonl").lines() {
            let d = Json::read(l);
            let name = d.get("n").text().to_string();
            let Some(run) = handlers.get(name.as_str()).copied() else { continue };
            let bits = |k: &str, names: &[(u64, &str)]| {
                d.get(k).list().iter().fold(0, |x, f| {
                    x | names.iter().find(|n| n.1 == f.text()).unwrap_or_else(|| panic!("flag {f:?}")).0
                })
            };
            let specs: Vec<_> = d.get("k").list().iter().map(spec).collect();
            let mut c = Command {
                id: all.len(),
                run,
                arity: d.get("a").num() as i32,
                flags: bits("f", flag::NAMES) | special(&name),
                acl: bits("c", category::NAMES),
                span: (0, 0, 0),
                subs: vec![],
                parent: None,
                specs,
                real: name.clone(),
                name,
                line: l,
            };
            if c.has(flag::FAST) || d.get("o").text() == "O(1)" {
                c.flags |= flag::QUICK;
            }
            let odd = !d.get("m").is_null() && !matches!(c.name.as_str(), "set" | "bitfield" | "exec");
            if let [s] = &c.specs[..]
                && let (Begin::At(i), Find::Range(last, step, 0 | 1)) = (&s.begin, s.find)
                && !odd
                && !c.has(flag::OTHER_DB)
            {
                c.span = (*i, if last < 0 { last } else { *i as i64 + last }, step);
            } else if !c.specs.is_empty() {
                c.flags |= flag::MOVABLE;
            }
            if c.span == (1, 1, 1) && !c.has(flag::ALONE | flag::BLOCKING | flag::EXEC | flag::SCRIPT) {
                c.flags |= flag::ONE;
            }
            all.push(c);
        }
        for i in 0..all.len() {
            if let Some((p, _)) = all[i].name.clone().split_once('|') {
                let p = all.iter().position(|c| c.name == p).unwrap_or_else(|| panic!("no container {p}"));
                all[i].parent = Some(p);
                all[p].subs.push(i);
            }
        }
        let mut t = Table { all, slots: vec![Slot::default(); SLOTS] };
        let mut hidden = vec![false; t.all.len()];
        for (old, new) in renamed {
            let find = |t: &Table, n: &str| {
                let same =
                    |i: &usize| t.all[*i].parent.is_none() && !hidden[*i] && t.all[*i].name.eq_ignore_ascii_case(n);
                (0..t.all.len()).find(same)
            };
            let i = find(&t, old).ok_or("No such command in rename-command")?;
            if new.is_empty() {
                hidden[i] = true;
            } else if find(&t, new).is_some() {
                return Err("Target command name already exists".into());
            } else {
                t.all[i].name = new.to_ascii_lowercase();
            }
        }
        for i in (0..t.all.len()).filter(|i| !hidden[*i]) {
            if t.all[i].parent.is_none() {
                t.link(&t.all[i].name.clone(), i);
            }
        }
        Ok(t)
    }
    fn link(&mut self, name: &str, i: usize) {
        let (word, len) = (word(name.as_bytes()), name.len());
        let mut h = place(word, len);
        while self.slots[h % SLOTS].i != 0 {
            h += 1;
        }
        let exact = len <= 8 && name.bytes().all(|c| c.is_ascii_lowercase());
        self.slots[h % SLOTS] = Slot { word, len: len as u32, i: i as u16 + 1, exact };
    }
    #[inline(always)]
    pub fn find(&self, name: &[u8]) -> Option<&Command> {
        let w = word(name);
        let mut h = place(w, name.len());
        loop {
            let s = &self.slots[h % SLOTS];
            if s.i == 0 {
                return None;
            }
            if s.word == w && s.len as usize == name.len() {
                let c = &self.all[s.i as usize - 1];
                if s.exact || c.name.as_bytes().eq_ignore_ascii_case(name) {
                    return Some(c);
                }
            }
            h += 1;
        }
    }
    pub fn sub(&self, c: &Command, name: &[u8]) -> Option<&Command> {
        c.subs.iter().map(|i| &self.all[*i]).find(|s| s.short().as_bytes().eq_ignore_ascii_case(name))
    }
    /// A command by the full name it had before `rename-command`. Rules for users say it this way.
    pub fn original(&self, name: &[u8]) -> Option<&Command> {
        let same = |c: &&Command| c.real().as_bytes().eq_ignore_ascii_case(name);
        self.full(name).filter(same).or_else(|| self.all.iter().find(same))
    }
    /// A command by its full name, such as `config|get`.
    pub fn full(&self, name: &[u8]) -> Option<&Command> {
        match name.iter().position(|c| *c == b'|') {
            Some(i) => self.sub(self.find(&name[..i])?, &name[i + 1..]),
            None => self.find(name),
        }
    }
}
fn special(name: &str) -> u64 {
    match name {
        "flushall" | "flushdb" | "swapdb" | "debug" | "config|resetstat" | "acl|setuser" | "acl|deluser"
        | "acl|setrole" | "acl|load" => flag::ALONE | flag::CLOSED,
        "keys" | "mc.keys" | "scan" | "randomkey" => flag::WALKS,
        "cluster|nodes"
        | "cluster|shards"
        | "cluster|slots"
        | "sentinel|get-master-addr-by-name"
        | "sentinel|get-primary-addr-by-name"
        | "sentinel|master"
        | "sentinel|masters"
        | "sentinel|primaries"
        | "sentinel|primary"
        | "sentinel|replicas"
        | "sentinel|slaves" => flag::SEEKS,
        "clusterscan"
        | "cluster|getkeysinslot"
        | "cluster|countkeysinslot"
        | "save"
        | "bgsave"
        | "bgrewriteaof"
        | "config|set"
        | "shutdown"
        | "replicaof"
        | "slaveof"
        | "client|pause"
        | "failover"
        | "cluster|failover"
        | "cluster|replicate"
        | "function|restore" => flag::WALKS | flag::CLOSED,
        "client|tracking" | "script|load" | "script|flush" | "function|load" | "function|delete" | "function|flush"
        | "memory|purge" | "config|rewrite" | "acl|save" | "psync" | "sync" | "replconf" | "migrate" => {
            flag::WAITS | flag::CLOSED
        }
        "exec" => flag::EXEC | flag::SKIP_SLOWLOG,
        "georadius" | "georadiusbymember" => flag::GEO,
        "pfcount" | "mget" | "exists" | "touch" => flag::SINGLE,
        "sort" | "sort_ro" => flag::SORT,
        "eval" | "evalsha" | "fcall" | "eval_ro" | "evalsha_ro" | "fcall_ro" => flag::SCRIPT,
        "copy" | "move" => flag::OTHER_DB,
        _ => 0,
    }
}
fn spec(k: &Json) -> Spec {
    let nums = |x: &Json| x.list().iter().map(|n| n.num()).collect::<Vec<_>>();
    let flags: Vec<String> = k.get("f").list().iter().map(|f| f.text().to_string()).collect();
    let has = |f: &str| flags.iter().any(|x| x == f);
    Spec {
        begin: match k.get("b") {
            Json::Num(n) => Begin::At(*n as usize),
            Json::List(l) => Begin::Word(l[0].text().into(), l[1].num()),
            _ => Begin::Unknown,
        },
        find: match (&nums(k.get("r"))[..], &nums(k.get("m"))[..]) {
            ([a, b, c], _) => Find::Range(*a, *b as usize, *c as usize),
            (_, [a, b, c]) => Find::Count(*a as usize, *b as usize, *c as usize),
            _ => Find::Unknown,
        },
        notes: k.get("o").text().into(),
        read: has("ACCESS"),
        write: has("INSERT") || has("DELETE") || has("UPDATE"),
        flags,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn names() {
        let t = Table::new(&crate::cmd::handlers(), &[]).unwrap();
        for c in t.all.iter().filter(|c| c.parent.is_none()) {
            for n in [c.name.to_lowercase(), c.name.to_uppercase()] {
                assert_eq!(t.find(n.as_bytes()).map(|f| f.id), Some(c.id), "{n}");
                // Another byte somewhere, one more, one less: nothing, or a command of that very name.
                let mut others = vec![n.as_bytes()[1..].to_vec(), format!("{n}x").into(), format!("{n} ").into()];
                for (i, b) in n.bytes().enumerate() {
                    for x in [b ^ 1, b ^ 0x40, b ^ 0x80, b'0', b' ', 0] {
                        let mut m = n.clone().into_bytes();
                        m[i] = x;
                        others.push(m);
                    }
                }
                for m in others {
                    assert!(t.find(&m).is_none_or(|f| f.name.as_bytes().eq_ignore_ascii_case(&m)), "{n} {m:?}");
                }
            }
        }
        assert!(t.find(b"").is_none());
    }
}
