//! A saved file that the server can use at once.
//!
//! The file consists of frames: each has whole segments of one database and can be loaded alone. Behind them stands a map
//! that says which segments are in which frame. Other programs skip it, because it has the form of an extra word.
//!
//! A server that starts with such a file reads the map only and serves its clients at once. A command whose key is in a
//! frame that is not there yet has this one loaded first. All others are loaded by the workers beside their clients.
use crate::client::{Client, state};
use crate::command::{Command, Place, category, flag};
use crate::config::Config;
use crate::exec::{Args, Thread};
use crate::gate::LOADING;
use crate::net::{Mail, Worker};
use crate::repl::Past;
use crate::save::{self, Loader};
use crate::server::{gate, helper, srv};
use crate::{clock, cmd, log, memory, text};
use densor_rdb::{Piece, Writer, crc64};
use densor_store::bytes::put_var;
use densor_store::db::Rule;
use densor_store::epoch;
use std::collections::{HashMap, VecDeque};
use std::ffi::CStr;
use std::fs::File;
use std::os::fd::AsRawFd;
use std::os::unix::fs::FileExt;
use std::path::Path;
use std::sync::atomic::{AtomicBool, Ordering::*};
use std::sync::{Arc, Condvar, Mutex, RwLock};
use std::time::Duration;

/// A frame is closed when it has so many bytes and its segment ends.
pub const FRAME: usize = 64 << 10;
/// The extra words with the map, and with the place of the map. The value of the first one begins with a zero byte, so that
/// tools which print it show nothing.
const MAP: &[u8] = b"densor-map";
const PLACE: &[u8] = b"densor-at";
const VERSION: u8 = 1;
/// The last bytes of a file with a map: the second word, the end mark and the checksum.
const TAIL: usize = 1 + 1 + PLACE.len() + 1 + 32 + 1 + 8;

#[derive(Clone, Debug, Default, PartialEq)]
pub struct Frame {
    /// Bytes in the file.
    pub len: u64,
    pub keys: u64,
    /// Keys that end by themselves.
    pub timed: u64,
    pub db: usize,
    /// The segments, in rising order. No other frame has keys of them.
    pub segs: Vec<u32>,
    /// Checksum of the bytes.
    pub sum: u64,
}
#[derive(Debug, PartialEq)]
pub struct Map {
    pub rule: Rule,
    /// What stands before the first frame: bytes and checksum.
    pub head: (u64, u64),
    pub frames: Vec<Frame>,
}
impl Map {
    fn bytes(&self) -> Vec<u8> {
        let mut b = vec![0, VERSION, self.rule.bits as u8, self.rule.cluster as u8];
        b.extend(self.rule.seed.to_le_bytes());
        b.extend(self.head.1.to_le_bytes());
        put_var(&mut b, self.head.0);
        put_var(&mut b, self.frames.len() as u64);
        for f in &self.frames {
            b.extend(f.sum.to_le_bytes());
            [f.len, f.keys, f.timed, f.db as u64, f.segs.len() as u64].into_iter().for_each(|n| put_var(&mut b, n));
            let mut last = 0;
            for s in &f.segs {
                put_var(&mut b, (s - last) as u64);
                last = *s;
            }
        }
        b.extend(crc64(0, &b).to_le_bytes());
        b
    }
    /// Adds the map behind the last frame.
    pub fn write(&self, w: &mut Writer) {
        let b = self.bytes();
        let at = w.plain_aux(MAP, &b);
        w.plain_aux(PLACE, format!("{at:016x}{:016x}", b.len()).as_bytes());
    }
    /// The map of a file. None: it has none, or something in it does not fit, and the file has to be read from its start.
    pub fn read(file: &File) -> Option<Map> {
        let (size, mut tail) = (file.metadata().ok()?.len(), [0; TAIL]);
        let end = size.checked_sub(TAIL as u64)?;
        file.read_exact_at(&mut tail, end).ok()?;
        let word = [&[250, PLACE.len() as u8], PLACE, &[32]].concat();
        let (from, rest) = tail.split_at(word.len());
        if from != word || rest[32] != 255 {
            return None;
        }
        let number = |b| u64::from_str_radix(std::str::from_utf8(b).ok()?, 16).ok();
        let (at, len) = (number(&rest[..16])?, number(&rest[16..32])?);
        if at.checked_add(len)? != end {
            return None;
        }
        let mut b = vec![0; len as usize];
        file.read_exact_at(&mut b, at).ok()?;
        let m = Map::of(&b)?;
        // Nothing in the file is left over.
        let before = m.frames.iter().try_fold(m.head.0, |n, f| n.checked_add(f.len))?;
        let word = 1
            + 1
            + MAP.len() as u64
            + if len < 64 {
                1
            } else if len < 16384 {
                2
            } else {
                5
            };
        (before.checked_add(word)? == at).then_some(m)
    }
    fn of(b: &[u8]) -> Option<Map> {
        let (b, sum) = b.split_last_chunk::<8>()?;
        let mut c = Cursor(b);
        if crc64(0, b) != u64::from_le_bytes(*sum) || c.bytes(2)? != [0, VERSION] {
            return None;
        }
        let (bits, cluster) = (c.byte()? as u32, c.byte()? == 1);
        if !(1..=24).contains(&bits) {
            return None;
        }
        let rule = Rule { seed: c.whole()?, bits, cluster };
        let sum = c.whole()?;
        let (head, n) = ((c.var()?, sum), c.var()?);
        let mut frames = vec![];
        for _ in 0..n {
            let sum = c.whole()?;
            let (len, keys, timed, db) = (c.var()?, c.var()?, c.var()?, c.var()?);
            let (n, mut segs, mut last) = (c.var()?, vec![], None::<u32>);
            for _ in 0..n {
                let step = c.var()?;
                let s = last.map_or(0, u64::from).checked_add(step)?;
                if s >> bits != 0 || (last.is_some() && step == 0) {
                    return None;
                }
                last = Some(s as u32);
                segs.push(s as u32);
            }
            frames.push(Frame { len, keys, timed, db: db as usize, segs, sum });
        }
        c.0.is_empty().then_some(Map { rule, head, frames })
    }
}
/// Whether a word of a file is for this module only.
pub fn knows(word: &[u8]) -> bool {
    word == MAP || word == PLACE
}
/// Reads bytes that may be wrong.
struct Cursor<'a>(&'a [u8]);
impl<'a> Cursor<'a> {
    fn bytes(&mut self, n: usize) -> Option<&'a [u8]> {
        let (b, rest) = self.0.split_at_checked(n)?;
        self.0 = rest;
        Some(b)
    }
    fn byte(&mut self) -> Option<u8> {
        self.bytes(1).map(|b| b[0])
    }
    fn whole(&mut self) -> Option<u64> {
        self.bytes(8).map(|b| u64::from_le_bytes(b.try_into().unwrap()))
    }
    /// See `put_var`.
    fn var(&mut self) -> Option<u64> {
        let (mut v, mut s) = (0u64, 0);
        loop {
            let c = self.byte()?;
            v |= ((c & 127) as u64).checked_shl(s)?;
            s += 7;
            if c < 128 {
                return Some(v);
            }
        }
    }
}

// ---- a start with such a file

/// Nobody has asked for the frame yet. A thread reads it, or it waits for a worker. A thread loads it. It is there.
const DISK: u8 = 0;
const ASKED: u8 = 1;
const COMES: u8 = 2;
const HERE: u8 = 3;
/// In place of a frame: the segment has no keys, and: all of them.
const NONE: u32 = u32::MAX;
const ALL: u32 = u32::MAX - 1;
/// Threads that read the file.
const READERS: usize = helper::GROUP - helper::BRING;
/// They load larger frames themselves, so that no client waits for a worker.
const LARGE: u64 = 256 << 10;
/// A command loads up to so many frames itself. For more of them it waits, while all workers help.
const FEW: usize = 4;
/// The system is told so many bytes ahead what will be read.
const AHEAD: u64 = 16 << 20;
/// Milliseconds for which a worker waits when there should be more room for the data soon.
const PATIENCE: u64 = 10_000;
/// What a file is marked with when a part of it turned out to be damaged. The next start reads all of it first.
const DAMAGED: &CStr = c"user.densor.damaged";

struct Part {
    len: u64,
    keys: u64,
    timed: u64,
    db: u32,
    sum: u64,
    at: u64,
}
/// A frame that was read.
type Read = (u32, Vec<u8>);
#[derive(Default)]
struct Queue {
    state: Vec<u8>,
    left: usize,
    /// Asked for by clients, and not read yet.
    wanted: VecDeque<u32>,
    /// The next frame to read when nobody waits for one.
    next: usize,
    /// The file is being read up to here.
    ahead: u64,
    /// What clients wait for, and the rest with its size.
    first: VecDeque<Read>,
    ready: VecDeque<Read>,
    bytes: u64,
    /// Workers that take no frame before somebody calls them.
    idle: Vec<usize>,
    /// Worker and number of the clients that wait for a frame, or for all of them.
    clients: HashMap<u32, Vec<(usize, u64)>>,
    keys: u64,
    expired: u64,
}
pub struct Start {
    file: File,
    rule: Rule,
    version: u32,
    /// Our stream goes on, so it tells which keys are left out.
    tells: bool,
    parts: Vec<Part>,
    /// For each database the frame of each segment. Empty when there are no keys.
    of: Vec<Vec<u32>>,
    here: Vec<AtomicBool>,
    /// By number of the command.
    needs: Vec<Needs>,
    q: Mutex<Queue>,
    /// For the readers, and for who waits for everything.
    bell: Condvar,
    over: Condvar,
    began: u64,
    /// There is no hope for more room.
    hasty: AtomicBool,
}
#[derive(Clone, Copy, PartialEq)]
enum Needs {
    Nothing,
    Keys,
    All,
}
impl Needs {
    fn of(c: &Command) -> Needs {
        /// They do not look at data, or wait for the end of the load in a thread of their own.
        const FREE: &[&str] = &[
            "asking",
            "bgsave",
            "cluster",
            "dbsize",
            "function",
            "lolwut",
            "module",
            "pfselftest",
            "ping",
            "script",
            "wait",
            "waitaof",
        ];
        let group = c.real().split('|').next().unwrap_or_default();
        match () {
            _ if c.acl & category::PUBSUB != 0 || !c.subs.is_empty() => Needs::Nothing,
            _ if c.has(flag::SCRIPT) || group == "debug" => Needs::All,
            _ if !c.specs.is_empty() || c.has(flag::EXEC) => Needs::Keys,
            _ if c.has(flag::LOADING) || group == "memory" || FREE.contains(&group) => Needs::Nothing,
            _ => Needs::All,
        }
    }
}
static FOUND: Mutex<Option<(File, Map)>> = Mutex::new(None);
static START: RwLock<Option<Arc<Start>>> = RwLock::new(None);

/// Looks whether the data can come this way. The settings are read, and the server does not exist yet. Gives the seed for
/// its keys: with the one of the file each frame fills segments of its own.
pub fn find(c: &Config) -> Option<u64> {
    let off = |name: &str| matches!(c.text(name).as_str(), "" | "no" | "no one");
    let plain = ["appendonly", "cluster-enabled", "replicaof", "group", "takeover", "mirror"].iter().all(|n| off(n));
    if !c.on("instant-start") || !plain || c.num("key-load-delay") != 0 {
        return None;
    }
    let file = File::open(Path::new(&c.text("dir")).join(c.text("dbfilename"))).ok()?;
    // SAFETY: a file that is open, a name that ends with zero and no room for a value.
    if unsafe { libc::fgetxattr(file.as_raw_fd(), DAMAGED.as_ptr(), std::ptr::null_mut(), 0) } >= 0 {
        return None;
    }
    let map = Map::read(&file)?;
    let dbs = c.num("databases") as usize;
    if map.frames.is_empty() || map.frames.iter().any(|f| f.db >= dbs) {
        return None;
    }
    let seed = map.rule.seed;
    *FOUND.lock().unwrap() = Some((file, map));
    Some(seed)
}
/// Loads what stands at the head of the file and counts the keys. Then clients are served, and the frames come when
/// somebody needs them or has time. None: there is no such file.
pub fn begin(t: &mut Thread) -> Option<Result<Option<Past>, String>> {
    let (file, map) = FOUND.lock().unwrap().take()?;
    Some(Start::new(t, file, map).map_err(|e| format!("Terminating server after rdb file reading failure. {e}")))
}
/// Waits until everything is there, or until somebody wants this to stop: false. For threads that make a copy of all data.
/// A worker would wait for itself.
pub fn wait(stop: &AtomicBool) -> bool {
    let Some(s) = START.read().unwrap().clone() else { return true };
    let mut q = s.q.lock().unwrap();
    while q.left > 0 && !stop.load(SeqCst) {
        q = s.over.wait_timeout(q, Duration::from_millis(50)).unwrap().0;
    }
    q.left == 0
}
/// Bytes that are still on the disk only, and those of all frames.
pub fn left() -> Option<(u64, u64)> {
    let s = START.read().unwrap().clone()?;
    let load = &srv().save.load;
    let all = s.parts.iter().map(|p| p.len).sum::<u64>();
    Some((all.saturating_sub(load.read.load(Relaxed)), all))
}
/// Whether the data for a command is there. False: the client goes on when it is.
#[cold]
pub fn ready(t: &mut Thread, me: &mut Client, c: &Command, a: Args) -> Result<bool, &'static str> {
    if matches!(c.real(), "psync" | "sync") {
        // Replicas ask again.
        return Err(LOADING);
    }
    let Some(s) = Start::of(t) else { return Ok(true) };
    let r = s.look(t, me, c, a);
    s.stays(t);
    Ok(r)
}
/// A worker loads the next frame. Then its clients have their turn, and it goes on.
fn job(w: &mut Worker, waits: Option<(u64, u64)>) {
    let t = &mut w.t;
    let Some(s) = Start::of(t) else { return };
    let mut next = s.q.lock().unwrap().first.pop_front();
    if next.is_none() && !s.hasty.load(Relaxed) && s.q.lock().unwrap().bytes > 0 {
        if let Some(used) = crate::evict::room_comes(t) {
            let now = clock::mono_ms();
            let (least, since) = waits.filter(|x| x.0 <= used).unwrap_or((used, now));
            if now - since < PATIENCE {
                call(t.id, Some((least, since)));
                return s.stays(t);
            }
            s.hasty.store(true, Relaxed);
        }
    }
    let mut q = s.q.lock().unwrap();
    if next.is_none() {
        next = q.ready.pop_front();
        q.bytes -= next.as_ref().map_or(0, |x| x.1.len() as u64);
    }
    match &next {
        Some((f, _)) => q.state[*f as usize] = COMES,
        None => q.idle.push(t.id),
    }
    drop(q);
    if let Some((f, b)) = next {
        s.bell.notify_one();
        s.load(t, f, b, true);
        call(t.id, None);
    }
    s.stays(t);
}
fn call(worker: usize, waits: Option<(u64, u64)>) {
    srv().mail[worker].put(Mail::Run(Box::new(move |w: &mut Worker| job(w, waits))));
}
/// Clients go on.
fn tell(mut l: Vec<(usize, u64)>) {
    l.sort_unstable();
    for x in l.chunk_by(|a, b| a.0 == b.0) {
        let ids: Vec<u64> = x.iter().map(|x| x.1).collect();
        srv().mail[x[0].0].put(Mail::Run(Box::new(move |w: &mut Worker| w.unpause(&ids))));
    }
}
impl Start {
    fn new(t: &mut Thread, file: File, map: Map) -> Result<Option<Past>, String> {
        let (sv, began) = (srv(), clock::mono_ms());
        let Map { rule, head: (len, sum), frames } = map;
        sv.save.load.begin(frames.iter().map(|f| f.len).sum());
        let mut head = vec![0; len as usize];
        file.read_exact_at(&mut head, 0).map_err(|e| text::os(&e))?;
        if crc64(0, &head) != sum {
            return Err("Its first bytes are damaged".into());
        }
        let digits =
            head.get(5..9).map(|b| b.iter().filter(|c| c.is_ascii_digit()).fold(0, |n, c| n * 10 + (c - 48) as u32));
        // An end mark and no checksum make it a whole file.
        head.push(255);
        head.extend([0; 8]);
        let mut l = Loader::new(t, true);
        l.begins = true;
        save::load_from(&mut l, &mut &head[..]).map_err(|e| e.to_string())?;
        let (past, tells) = (l.past.take(), l.tells);

        let (mut at, mut all, mut parts) = (len, [0, 0], vec![]);
        let mut of = vec![vec![]; sv.store.dbs()];
        for (n, f) in frames.iter().enumerate() {
            let of: &mut Vec<u32> = &mut of[f.db];
            if of.is_empty() {
                of.resize(1 << rule.bits, NONE);
            }
            for s in &f.segs {
                if std::mem::replace(&mut of[*s as usize], n as u32) != NONE {
                    return Err("Its map names a segment twice".into());
                }
            }
            all = [all[0] + f.keys, all[1] + f.timed];
            parts.push(Part { len: f.len, keys: f.keys, timed: f.timed, db: f.db as u32, sum: f.sum, at });
            at += f.len;
        }
        {
            // They count from now on, wherever they are.
            let _turn = sv.store.epochs.turn(t.id);
            parts.iter().for_each(|p| sv.store.db(p.db as usize).expect(&t.l, p.keys as i64, p.timed as i64));
        }
        let q = Queue {
            state: vec![DISK; parts.len()],
            left: parts.len(),
            idle: (0..sv.workers).collect(),
            ..Queue::default()
        };
        let s = Start {
            file,
            rule,
            version: digits.unwrap_or(0),
            tells,
            here: parts.iter().map(|_| AtomicBool::new(false)).collect(),
            parts,
            of,
            needs: sv.table.all.iter().map(Needs::of).collect(),
            q: Mutex::new(q),
            bell: Condvar::new(),
            over: Condvar::new(),
            began,
            hasty: AtomicBool::new(false),
        };
        *START.write().unwrap() = Some(Arc::new(s));
        sv.gate(gate::PARTIAL, true);
        log::note(&format!("Instant start: {} keys come from the disk while clients are served", all[0]));
        (0..READERS).for_each(|n| drop(memory::thread("read", move || read_on(n))));
        Ok(past)
    }
    /// A worker keeps its hold on this until the end, so that they do not all count the same number up and down.
    fn of(t: &mut Thread) -> Option<Arc<Start>> {
        t.start.take().or_else(|| START.read().unwrap().clone())
    }
    fn stays(self: Arc<Start>, t: &mut Thread) {
        if t.id < srv().workers && !t.open && !t.aside {
            t.start = Some(self);
        }
    }
    /// Adds the frame of a key, unless it is there.
    fn add(&self, db: usize, key: &[u8], l: &mut Vec<u32>) {
        let Some(of) = self.of.get(db).filter(|x| !x.is_empty()) else { return };
        let f = of[self.rule.segment(key)];
        if f != NONE && !self.here[f as usize].load(Acquire) {
            l.push(f);
        }
    }
    /// The frames that a command needs and that are not there.
    fn missing(&self, me: &Client, places: &mut Vec<Place>, c: &Command, a: Args) -> Vec<u32> {
        let mut l = vec![];
        match self.needs[c.id] {
            Needs::Nothing => {
                // These settings look at all data, or make a copy of them.
                let begins = |n: &&[u8]| {
                    srv().config.find(&text::lossy(n).to_lowercase()).is_some_and(|i| i.has('L') || i.name == "mirror")
                };
                if c.real() == "config|set" && a.iter().skip(2).step_by(2).any(begins) {
                    l.push(ALL);
                }
            }
            Needs::Keys => {
                let is = cmd::is;
                let far = |w: &[&[u8]]| (is(w[0], "by") || is(w[0], "get")) && w[1].contains(&b'*');
                if c.has(flag::SORT) && a.windows(2).skip(2).any(far) {
                    return vec![ALL];
                }
                if c.keys(a, places).is_err() {
                    // EXEC looks at its words before it does anything.
                    return if c.has(flag::EXEC) { l } else { vec![ALL] };
                }
                let db = me.multi.as_ref().and_then(|m| m.db).unwrap_or(me.db);
                places.iter().for_each(|p| self.add(db, a[p.at], &mut l));
                let to = match c.real() {
                    "move" => a.get(2).map(|n| (1, *n)),
                    "copy" => a.windows(2).skip(3).find(|w| is(w[0], "db")).map(|w| (2, w[1])),
                    _ => None,
                };
                if let Some((at, n)) = to
                    && let Some(n) = text::int(n)
                {
                    self.add(n as usize, a[at], &mut l);
                }
            }
            Needs::All => l.push(ALL),
        }
        l
    }
    fn look(&self, t: &mut Thread, me: &mut Client, c: &Command, a: Args) -> bool {
        let mut l = self.missing(me, &mut t.places, c, a);
        if l.is_empty() {
            return true;
        }
        l.sort_unstable();
        l.dedup();
        if l[0] != ALL && l.len() <= FEW && !t.open && !t.aside {
            l.retain(|f| !self.at_once(t, *f));
        }
        // The others come in the meantime, and this thread asks again.
        let mut q = self.q.lock().unwrap();
        for f in l.iter().filter(|f| **f != ALL) {
            match q.state[*f as usize] {
                DISK => {
                    q.state[*f as usize] = ASKED;
                    q.wanted.push_back(*f);
                }
                ASKED => {
                    if let Some(i) = q.ready.iter().position(|x| x.0 == *f)
                        && let Some(x) = q.ready.remove(i)
                    {
                        q.bytes -= x.1.len() as u64;
                        q.first.push_back(x);
                    }
                }
                _ => {}
            }
        }
        l.retain(|f| if *f == ALL { q.left > 0 } else { q.state[*f as usize] != HERE });
        let Some(last) = l.last() else { return true };
        q.clients.entry(*last).or_default().push((t.id, me.id));
        drop(q);
        self.bell.notify_all();
        me.flags |= state::PAUSED;
        false
    }
    /// Loads a frame right now if that needs no waiting.
    fn at_once(&self, t: &mut Thread, f: u32) -> bool {
        let n = f as usize;
        let mut q = self.q.lock().unwrap();
        let b = match q.state[n] {
            HERE => return true,
            DISK if self.parts[n].len <= LARGE => {
                q.state[n] = COMES;
                drop(q);
                let Some(b) = self.cached(n) else {
                    let mut q = self.q.lock().unwrap();
                    q.state[n] = ASKED;
                    q.wanted.push_back(f);
                    return false;
                };
                b
            }
            ASKED => {
                let Queue { first, ready, bytes, state, .. } = &mut *q;
                let take = |l: &mut VecDeque<Read>| l.iter().position(|x| x.0 == f).and_then(|i| l.remove(i));
                let Some(x) = take(first).or_else(|| take(ready).inspect(|x| *bytes -= x.1.len() as u64)) else {
                    return false;
                };
                state[n] = COMES;
                drop(q);
                self.bell.notify_one();
                x.1
            }
            _ => return false,
        };
        self.load(t, f, b, false);
        true
    }
    /// Reads a frame if it is in memory already.
    fn cached(&self, n: usize) -> Option<Vec<u8>> {
        let p = &self.parts[n];
        let mut b: Vec<u8> = Vec::with_capacity(p.len as usize);
        let v = libc::iovec { iov_base: b.as_mut_ptr() as *mut _, iov_len: p.len as usize };
        // SAFETY: the buffer has room for what the vector says, and what was filled has a value.
        unsafe {
            let n = libc::preadv2(self.file.as_raw_fd(), &v, 1, p.at as i64, libc::RWF_NOWAIT);
            if n != p.len as isize {
                return None;
            }
            b.set_len(p.len as usize);
        }
        Some(b)
    }
    /// Puts the records of a frame into the store. `turns`: see `Loader`.
    fn load(&self, t: &mut Thread, f: u32, b: Vec<u8>, turns: bool) {
        let (p, load) = (&self.parts[f as usize], &srv().save.load);
        if crc64(0, &b) != p.sum {
            self.broken(p, "its checksum is wrong");
        }
        // Nothing runs in the middle of this.
        let open = epoch::open(false);
        t.l.counted = true;
        let mut l = Loader::new(t, turns);
        (l.part, l.tells) = (true, self.tells);
        let r = Piece::new(b, p.db, self.version).read(&mut l);
        let (keys, timed, expired) = (l.keys, l.timed, l.expired);
        t.l.counted = false;
        epoch::open(open);
        if let Err(e) = r {
            self.broken(p, &e.to_string());
        }
        if keys != p.keys {
            // Those whose time is over did not come.
            let _turn = srv().store.epochs.turn(t.id);
            let gone = [keys as i64 - p.keys as i64, timed as i64 - p.timed as i64];
            srv().store.db(p.db as usize).expect(&t.l, gone[0], gone[1]);
        }
        load.keys.fetch_add(keys, Relaxed);
        load.expired.fetch_add(expired, Relaxed);
        load.read.fetch_add(p.len, Relaxed);
        let mut q = self.q.lock().unwrap();
        q.state[f as usize] = HERE;
        self.here[f as usize].store(true, Release);
        (q.left, q.keys, q.expired) = (q.left - 1, q.keys + keys, q.expired + expired);
        let mut told = q.clients.remove(&f).unwrap_or_default();
        if q.left == 0 {
            told.extend(q.clients.drain().flat_map(|x| x.1));
            self.end(&q);
        }
        drop(q);
        tell(told);
    }
    fn end(&self, q: &Queue) {
        let sv = srv();
        *START.write().unwrap() = None;
        sv.gate(gate::PARTIAL, false);
        self.bell.notify_all();
        self.over.notify_all();
        log::note(&format!("Done loading RDB, keys loaded: {}, keys expired: {}.", q.keys, q.expired));
        log::note(&format!("DB loaded from disk: {:.3} seconds", (clock::mono_ms() - self.began) as f64 / 1000.0));
        sv.mail[..sv.workers].iter().for_each(|m| m.put(Mail::Run(Box::new(|w: &mut Worker| w.t.start = None))));
    }
    /// The server cannot go on without a part of its data. What clients changed since the start is lost, as in a crash.
    fn broken(&self, p: &Part, why: &str) -> ! {
        let one = [1u8];
        // SAFETY: a file that is open, a name that ends with zero, and one byte.
        unsafe { libc::fsetxattr(self.file.as_raw_fd(), DAMAGED.as_ptr(), one.as_ptr() as *const _, 1, 0) };
        log::warn(&format!(
            "{} is damaged at offset {}: {why}. The server ends. Bring back a good copy of the file",
            save::paths().0.display(),
            p.at
        ));
        std::process::exit(1)
    }
}
/// Reads frames, first those that clients wait for.
fn read_on(n: usize) {
    let mut t = Thread::new(srv().workers + helper::BRING + n);
    let Some(s) = START.read().unwrap().clone() else { return };
    // As in `crew`, and never more than a sixteenth of the memory.
    let most = ((512 << 10) * srv().workers as u64).min(crate::evict::reach() as u64 / 16);
    loop {
        let (f, first) = {
            let mut q = s.q.lock().unwrap();
            loop {
                if q.left == 0 {
                    return;
                }
                if let Some(f) = q.wanted.pop_front() {
                    break (f, true);
                }
                while q.state.get(q.next).is_some_and(|x| *x != DISK) {
                    q.next += 1;
                }
                let (next, bytes) = (q.next, q.bytes);
                if next < s.parts.len() && bytes <= most {
                    q.state[next] = ASKED;
                    let p = &s.parts[next];
                    if p.at + p.len + AHEAD / 2 > q.ahead {
                        let from = q.ahead.max(p.at);
                        q.ahead = from + AHEAD;
                        // SAFETY: only tells the system what will be read.
                        unsafe {
                            libc::posix_fadvise(
                                s.file.as_raw_fd(),
                                from as i64,
                                AHEAD as i64,
                                libc::POSIX_FADV_WILLNEED,
                            )
                        };
                    }
                    break (next as u32, false);
                }
                q = s.bell.wait(q).unwrap();
            }
        };
        let delay = srv().config.num("instant-start-delay") as u64;
        if delay > 0 && !first {
            std::thread::sleep(Duration::from_micros(delay));
        }
        let p = &s.parts[f as usize];
        let mut b = vec![0; p.len as usize];
        if let Err(e) = s.file.read_exact_at(&mut b, p.at) {
            s.broken(p, &text::os(&e));
        }
        let mut q = s.q.lock().unwrap();
        if p.len > LARGE {
            q.state[f as usize] = COMES;
            drop(q);
            srv().store.epochs.enter(t.id);
            s.load(&mut t, f, b, true);
            srv().store.epochs.leave(t.id);
            continue;
        }
        if first {
            q.first.push_back((f, b));
        } else {
            q.bytes += p.len;
            q.ready.push_back((f, b));
        }
        let idle = q.idle.pop();
        drop(q);
        if let Some(w) = idle {
            call(w, None);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use densor_rdb::Options;

    #[test]
    fn a_map_comes_back_and_a_wrong_one_does_not() {
        let rule = Rule { seed: 0x1234_5678_9abc_def1, bits: 16, cluster: true };
        let one = |i: u32| Frame {
            len: 70 + i as u64,
            keys: 300,
            timed: i as u64 % 3,
            db: i as usize % 2 * 300,
            segs: vec![i * 3, i * 3 + 1, 65_000 + i],
            sum: u64::MAX / (i as u64 + 1),
        };
        let mut w = Writer::new(Options::default());
        w.aux(b"redis-ver", b"7.2.4");
        let head = (w.total(), crc64(0, w.bytes()));
        let path = std::env::temp_dir().join(format!("densor-map-{}", std::process::id()));
        for n in [0, 1, 500] {
            let m = Map { rule, head, frames: (0..n).map(one).collect() };
            assert_eq!(Map::of(&m.bytes()).as_ref(), Some(&m));
            let mut w = Writer::new(Options::default());
            w.aux(b"redis-ver", b"7.2.4");
            let mut file = w.bytes().to_vec();
            w.clear();
            for f in &m.frames {
                file.resize(file.len() + f.len as usize, 7);
                w.pass(f.len, f.sum);
            }
            m.write(&mut w);
            w.end();
            file.extend(w.bytes());
            let read = |b: &[u8]| {
                std::fs::write(&path, b).unwrap();
                Map::read(&File::open(&path).unwrap())
            };
            assert_eq!(read(&file), Some(m), "{n} frames");
            // One byte less or more in front, a map that was cut, and every single wrong byte of the map.
            assert_eq!(read(&file[1..]), None);
            assert_eq!(read(&[&[0], &file[..]].concat()), None);
            assert_eq!(read(&file[..file.len() - 1]), None);
            let from = file.len() - w.bytes().len();
            for i in (from..file.len() - 8).step_by(1 + w.bytes().len() / 200) {
                file[i] ^= 1;
                // The word before the map is not part of what this reader looks at.
                assert!(i < from + 14 || read(&file).is_none(), "byte {i}");
                file[i] ^= 1;
            }
        }
        std::fs::remove_file(&path).unwrap();
    }
}
