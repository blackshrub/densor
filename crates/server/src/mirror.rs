//! Mirror Back: after a move the servers that this one came from, one or all primaries of a cluster, get every change, so
//! that the way back is a change of the address. A thread reads the stream of changes and passes each command on as it is.
//! Whenever that could go wrong (a connection that broke, an error for an answer, keys in two slots, a server that is too
//! slow) it only notes the names of the keys, and sends later what they are then: the whole value, or UNLINK. So nothing
//! is lost and nothing counts twice.
//!
//! On the way back the writes wait until everything is there, and from then on this server sends its clients there.
//!
//! In a group only the leader does this, with changes that most of its servers have. It tells the others up to which place
//! of the stream every server there has everything, so that the next leader goes on from there. What the last one may have
//! sent behind that place goes whole. The connections of earlier leaders end before the first command of a new one.
use crate::client::{Client, state};
use crate::command::{Command, Place, flag};
use crate::exec::{Args, Thread};
use crate::feed::{self, Bell, Reader};
use crate::migrate::{Answer, Wire};
use crate::resp::{Limits, Parsed, encode, parse};
use crate::server::{gate, helper, srv};
use crate::takeover::{self, Address, Parts};
use crate::{clock, cluster, cmd, config, garnet, log, memory, repl, rewrite, save, script, text};
use densor_store::db::slot;
use densor_store::value::View;
use std::collections::{BTreeSet, HashMap, HashSet, VecDeque};
use std::io::{Error, ErrorKind};
use std::ops::Bound::{Excluded, Unbounded};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering::*};
use std::sync::mpsc::{Receiver, Sender, channel};
use std::sync::{Arc, Condvar, LazyLock, Mutex};
use std::time::{Duration, Instant};

/// Commands go on as they are until so many bytes wait for one server. What changes after that goes whole, and once.
const WINDOW: usize = 4 << 20;
/// So many bytes of whole values are made before the server wants them.
const AHEAD: usize = 1 << 20;
/// So much is sent before its answers are read.
const PART: usize = 1 << 20;
/// Bytes of the stream that are looked at in one round, and how far this may fall behind before it starts afresh.
const CHUNK: usize = 256 << 10;
const FAR: u64 = 256 << 20;
/// So much of the stream a server of a group keeps for the case that it has to go on with this.
const KEPT: u64 = 64 << 20;
/// Keys of a copy that wait for one server.
const LISTED: usize = 4096;
/// Names that wait for one server, in bytes. When there are more, all its keys go there again. What one takes besides
/// its letters.
const NAMES: usize = 64 << 20;
const NAME: usize = 64;
/// In its last seconds a key goes whole when a command reads it for another one or makes it live longer: that may arrive
/// there when the key is gone. What takes longer than half of this counts as too late.
const LAST: u64 = 10_000;
const SECOND: Duration = Duration::from_secs(1);

/// Number of the database, and key.
type Name = (usize, Vec<u8>);

/// Rings when the stream has something new, or another thread of this file.
static BELL: LazyLock<Bell> = LazyLock::new(Bell::default);
static NEWS: AtomicBool = AtomicBool::new(false);
/// The thread is there.
static RUNS: AtomicBool = AtomicBool::new(false);
/// The servers of the cluster, for the case that those of the setting are gone.
static KNOWN: Mutex<Vec<Address>> = Mutex::new(vec![]);
/// First and last slot of each part of the cluster, and who has it.
static MAP: Mutex<Vec<(u16, u16, Address)>> = Mutex::new(vec![]);
/// What the last end left for this start, and who has the data when this server gave it back.
static LEFT: Mutex<Option<Note>> = Mutex::new(None);
static AWAY: Mutex<Option<Arc<Note>>> = Mutex::new(None);
/// So often this server took requests again after that. What wrote there before has lost the right to.
static STAYS: AtomicU64 = AtomicU64::new(0);
/// Where the stream says so for the last time: the place behind that.
static TURNED: AtomicU64 = AtomicU64::new(0);
/// The file tells of such a place that this server reads once more, because its data is from before that.
static AGAIN: AtomicU64 = AtomicU64::new(0);
/// What the leader of the group told last about its mirror.
static WORD: Mutex<Option<Word>> = Mutex::new(None);
/// Keys that the take-over brings right now: they are there already.
static COMING: LazyLock<Mutex<HashSet<Name>>> = LazyLock::new(Default::default);
/// Keys in their last seconds, when they end, and how many these are.
static ENDING: LazyLock<Mutex<HashMap<Name, u64>>> = LazyLock::new(Default::default);
static ENDINGS: AtomicUsize = AtomicUsize::new(0);
/// By how much the clock of a server there is ahead of this one.
static CLOCK: AtomicU64 = AtomicU64::new(0);
/// So often somebody wanted to give the data back.
static ASKED: AtomicU64 = AtomicU64::new(0);
static SHOWN: Mutex<Shown> = Mutex::new(NOTHING);
const NOTHING: Shown = Shown {
    to: String::new(),
    stays: 0,
    state: "connecting",
    waiting: 0,
    refused: 0,
    trouble: String::new(),
    at: None,
    far: 0,
    asked: 0,
};

/// What INFO tells.
struct Shown {
    /// The setting that all this is about, and `STAYS` then.
    to: String,
    stays: u64,
    state: &'static str,
    waiting: u64,
    refused: u64,
    trouble: String,
    /// It is true for the stream up to here.
    at: Option<u64>,
    /// About so many bytes of that are on their way.
    far: u64,
    /// See `Mirror::prove`.
    asked: u64,
}

// ---- what the others call

pub fn addresses(v: &str) -> Result<Vec<Address>, String> {
    takeover::addresses(v).ok_or_else(|| "it has the form HOST:PORT, or HOST:PORT,HOST:PORT for a cluster".into())
}
/// The names that its connections have there begin with this.
pub const CALLED: &str = "densor-mirror-";
/// Whether these are the servers that the data comes from: one of them is enough, since all named belong to one cluster.
pub fn is_source(to: &str) -> bool {
    let (Ok(to), Ok(from)) = (addresses(to), addresses(&srv().config.text("takeover"))) else { return false };
    to.iter().any(|a| from.iter().any(|b| a.1 == b.1 && a.0.eq_ignore_ascii_case(&b.0)))
}
/// The data is loaded, and no client was served yet: whatever changes from here on is in the stream.
pub fn start() -> Result<(), String> {
    let sv = srv();
    let to = sv.config.text("mirror");
    if to.is_empty() {
        return Ok(());
    }
    addresses(&to)?;
    RUNS.store(true, SeqCst);
    let leads = sv.group.on() || !sv.has(gate::REPLICA);
    let first = (leads && !sv.has(gate::AWAY)).then(|| reader(sv.workers + helper::MIRROR));
    drop(memory::thread("mirror", || run(first)));
    Ok(())
}
/// The setting has another value.
pub fn adjust() -> Result<(), String> {
    let to = srv().config.text("mirror");
    if !to.is_empty() {
        addresses(&to)?;
        if !RUNS.swap(true, SeqCst) {
            drop(memory::thread("mirror", || run(None)));
        }
    }
    if !srv().has(gate::REPLICA) {
        // Nobody keeps the servers of the last setting up to date from here on.
        WORD.lock().unwrap().take_if(|w| w.to != short(&to));
    }
    Ok(())
}
#[inline]
pub fn on() -> bool {
    srv().feed.wanted(feed::MIRROR)
}
/// This server sends what changes here, and does not only keep it for the case that it has to.
pub fn sends() -> bool {
    on() && !srv().has(gate::REPLICA)
}
/// Something new is in the stream.
#[inline]
pub fn wake() {
    if on() {
        BELL.ring();
    }
}
/// The take-over is about to put this key into its place. Its lock is held.
pub fn comes(db: usize, key: &[u8]) {
    if on() {
        COMING.lock().unwrap().insert((db, key.to_vec()));
    }
}
/// Whether a command may read a key for another one, or make it live longer. Those below do neither.
pub fn careful(c: &Command) -> bool {
    const HARMLESS: [&str; 20] = [
        "set", "setex", "psetex", "incr", "incrby", "decr", "decrby", "append", "hset", "hincrby", "hdel", "lpush",
        "rpush", "lpop", "rpop", "sadd", "srem", "zadd", "zincrby", "zrem",
    ];
    !HARMLESS.contains(&c.real())
}
/// Such a command is about to use a key that ends then. Its lock is held.
pub fn last_seconds(db: usize, key: &[u8], end: u64, now: u64) {
    if end != 0 && end < now + LAST + CLOCK.load(Relaxed) {
        let mut l = ENDING.lock().unwrap();
        l.insert((db, key.to_vec()), end);
        ENDINGS.store(l.len(), SeqCst);
    }
}
/// State, keys that did not arrive yet, keys that were refused, and what was last in the way.
pub fn info() -> Option<(&'static str, u64, u64, String)> {
    let sv = srv();
    if sv.has(gate::AWAY) {
        let (state, waits) = if is_certain() { ("handed-back", 0) } else { ("following", 1) };
        return Some((state, waits, 0, String::new()));
    }
    let to = sv.config.text("mirror");
    if to.is_empty() {
        return None;
    }
    let s = SHOWN.lock().unwrap();
    if s.to != to || s.stays != STAYS.load(SeqCst) {
        // That is about other servers, or from before the data came home.
        return Some(("connecting", 0, 0, String::new()));
    }
    let behind = s.at.is_some_and(|at| at != sv.feed.position() || s.asked != ASKED.load(SeqCst));
    Some((s.state, s.waiting + behind as u64, s.refused, s.trouble.clone()))
}
/// Changes are on their way, and will arrive soon.
pub fn behind() -> bool {
    info().is_some_and(|x| x.0 == "following" && x.1 > 0)
}

// ---- the way back

/// Whether FAILOVER TO this address means the servers of the mirror.
pub fn is_there(host: &str, port: u16) -> bool {
    let same = |a: &Address| a.1 == port && a.0.eq_ignore_ascii_case(host);
    let named = addresses(&srv().config.text("mirror")).is_ok_and(|l| l.iter().any(same));
    named || on() && KNOWN.lock().unwrap().iter().any(same)
}
/// Whether the data could go back now, or why not. `force`: what was refused there may stay behind.
pub fn may_end(force: bool) -> Result<(), String> {
    let (state, waiting, refused, why) = info().ok_or("ERR There is no mirror")?;
    let why = if why.is_empty() { why } else { format!(" ({why})") };
    match state {
        "following" if refused == 0 || force => Ok(()),
        "following" => Err(format!("ERR The mirror refused {refused} keys{why}. With FORCE they stay behind")),
        _ => Err(format!("ERR The mirror does not have all data: it is {state}, {waiting} keys wait{why}")),
    }
}
/// Somebody wants to give the data back, so the servers there have to show that they take writes.
pub fn ask() {
    ASKED.fetch_add(1, SeqCst);
    wake();
}
/// They have everything.
pub fn all_there() -> bool {
    info().is_some_and(|x| x.0 == "following" && x.1 == 0)
}
/// So little is missing there that writes can wait for it.
pub fn is_near() -> bool {
    let (at, far) = (|s: &Shown| (s.at.unwrap_or(0), s.far))(&SHOWN.lock().unwrap());
    info().is_some_and(|x| x.0 == "following") && far + srv().feed.position().saturating_sub(at) < 256 << 10
}
/// The data belongs to the servers there from now on. All other threads are stopped. `me` is the thread that calls.
pub fn leave(me: usize) {
    let left = info().map_or(0, |x| x.1 + x.2);
    if left > 0 {
        log::warn(&format!("{left} keys stay behind here"));
    }
    let to = srv().config.text("mirror");
    let mut n = Note { away: clock::now_ms(), slots: MAP.lock().unwrap().clone(), to, ..Default::default() };
    push(me, &mut n);
    goes_away(n);
}
/// This server takes requests again. False: it did.
pub fn stay(me: usize) -> bool {
    if !srv().has(gate::AWAY) {
        return false;
    }
    // Whoever writes from now on comes behind this in the stream.
    push(me, &mut Note::default());
    comes_home();
    true
}
/// The stream says who has the data, so that it is true for everyone who has it as well.
fn push(me: usize, n: &mut Note) {
    let sv = srv();
    if sv.feed.on() {
        let mut b = vec![];
        n.term = if sv.group.on() { sv.group.term() } else { 0 };
        encode(&mut b, &[b"PING", format!("{ENTRY}{}", n.text()).as_bytes()]);
        (n.place, n.told) = (sv.feed.push_plain(me, &b), true);
        TURNED.store(n.place, SeqCst);
    }
}
fn goes_away(n: Note) {
    let sv = srv();
    if let Err(e) = n.save() {
        log::warn(&format!(
            "Cannot write the file {FILE}, so after a restart this server would take requests again: {e}"
        ));
    }
    log::note(&format!("The data is with {} again. This server refuses requests for it until REPLICAOF NO ONE", n.to));
    *AWAY.lock().unwrap() = Some(Arc::new(n));
    sv.gate(gate::AWAY, true);
    WORD.lock().unwrap().take();
    wake();
    // Who listens would never hear anything more.
    let listens = |i: &&Arc<crate::client::Info>| i.flags.load(Relaxed) & state::PUBSUB != 0;
    sv.awake().iter().filter(listens).for_each(|i| repl::end(i));
}
/// The others have newer data, so an old permission to overwrite it ends.
fn comes_home() {
    if let Err(e) = std::fs::remove_file(FILE)
        && e.kind() != ErrorKind::NotFound
    {
        log::warn(&format!("Cannot remove the file {FILE}, so after a restart this server would refuse requests: {e}"));
    }
    srv().config.find("mirror-overwrite").unwrap().put("no");
    *AWAY.lock().unwrap() = None;
    STAYS.fetch_add(1, SeqCst);
    srv().gate(gate::AWAY, false);
    WORD.lock().unwrap().take();
    wake();
}
/// Whether it is certain that the data went back. In a group most servers have to know it: until then nobody may hear it,
/// because the next leader could go on without knowing.
pub fn is_certain() -> bool {
    !srv().group.on() || srv().group.has_safe(TURNED.load(SeqCst))
}

// ---- who has the data, as a part of the data

/// What such a command in the stream begins with. A server that knows nothing of it takes it for a sign of life.
const ENTRY: &str = "densor-away\n";
/// The name of the same in the head of a file, and the beginning of the line about it in a log.
const HEAD: &str = "densor-away";
const LINE: &str = "#AWAY:";

/// What the command at these places says.
pub fn note_of(b: &[u8], places: &[(u32, u32)]) -> Option<Note> {
    let &[(from, to), (start, end)] = places else { return None };
    let text = b[start as usize..end as usize].strip_prefix(ENTRY.as_bytes())?;
    if !b[from as usize..to as usize].eq_ignore_ascii_case(b"ping") {
        return None;
    }
    Note::read(std::str::from_utf8(text).ok()?)
}
pub fn of_head(k: &[u8], v: &[u8]) -> Option<Note> {
    (k == HEAD.as_bytes()).then(|| std::str::from_utf8(v).ok().and_then(Note::read)).flatten()
}
/// What a file with the data of now says.
pub fn head() -> Option<(&'static str, String)> {
    AWAY.lock().unwrap().as_ref().map(|n| (HEAD, n.text()))
}
/// The same for a log. Others skip such a line only when it is not too long: then the parts of a cluster are missing.
pub fn line() -> String {
    let Some((_, mut v)) = head() else { return String::new() };
    if v.len() > 900 {
        v = v.lines().filter(|l| !l.starts_with("slots ")).collect::<Vec<_>>().join("\n");
    }
    format!("{LINE}{}\r\n", v.replace('\n', "\t"))
}
/// The data that this server loads at its start says so.
pub fn read_head(k: &[u8], v: &[u8]) {
    if let Some(n) = of_head(k, v) {
        turns(n, srv().feed.position());
    }
}
pub fn read_line(l: &[u8]) {
    if let Some(v) = l.strip_prefix(LINE.as_bytes()).and_then(|v| std::str::from_utf8(v).ok())
        && let Some(n) = Note::read(&v.trim_end().replace('\t', "\n"))
    {
        turns(n, srv().feed.position());
    }
}
/// The stream says so before this place.
pub fn turns(n: Note, at: u64) {
    let sv = srv();
    // A server that follows nobody goes by its file: what it loads may be a copy from long ago.
    if sv.has(gate::LOADING) && !sv.has(gate::REPLICA) {
        return;
    }
    TURNED.store(at, SeqCst);
    AGAIN.store(0, SeqCst);
    WORD.lock().unwrap().take();
    if n.away != 0 {
        goes_away(Note { told: true, place: at, ..n });
    } else if sv.has(gate::AWAY) {
        log::note("This server takes requests again: its primary does, too");
        comes_home();
    }
}
/// All data of another server took the place of ours, up to this place. All other threads are stopped.
pub fn moved(n: Option<Note>, at: u64) {
    LEFT.lock().unwrap().take();
    turns(n.unwrap_or_default(), at);
}
/// What only the file says.
fn untold() -> Option<Note> {
    AWAY.lock().unwrap().as_ref().filter(|n| !n.told).map(|n| (**n).clone())
}
/// This server goes on from here with the stream of another one, which says it if the data went back. When this server
/// has read that place already, the file is from a time whose end it missed.
pub fn goes_on(at: u64) {
    if let Some(n) = untold() {
        AGAIN.store(n.place.max(1), SeqCst);
        reads(at);
    }
}
/// It read the stream up to here.
#[inline]
pub fn reads(at: u64) {
    let again = AGAIN.load(Relaxed);
    if again != 0 && at >= again {
        never_was();
    }
}
/// It read in the stream that the leader of this term begins. What counts of the terms before is in front of that.
pub fn begins(term: u64) {
    if AGAIN.load(Relaxed) != 0 && untold().is_some_and(|n| n.term < term) {
        never_was();
    }
}
/// The stream does not say what the file does.
fn never_was() {
    AGAIN.store(0, SeqCst);
    if untold().is_some() {
        log::note("This server takes requests again: its primary does, too");
        comes_home();
    }
}
/// This server leads its group from now on. All other threads are stopped.
pub fn leads(me: usize) {
    AGAIN.store(0, SeqCst);
    if let Some(mut n) = untold() {
        push(me, &mut n);
        *AWAY.lock().unwrap() = Some(Arc::new(n));
        WORD.lock().unwrap().take();
    }
}
/// The parts of the cluster that has the data now.
pub fn parts() -> Vec<(u16, u16, Address)> {
    AWAY.lock().unwrap().as_ref().map_or(vec![], |n| n.slots.clone())
}
/// What a client hears that wants something of the data. Clients of a cluster go there by themselves.
pub fn elsewhere(me: &Client, c: &Command, a: Args) -> String {
    let n = AWAY.lock().unwrap().clone().unwrap_or_default();
    if config::CLUSTER.on()
        && let Some(slot) = cluster::slot_for(me, c, a)
        && let Some((.., (host, port))) = n.slots.iter().find(|x| (x.0..=x.1).contains(&slot))
    {
        return format!("MOVED {slot} {host}:{port}");
    }
    format!("READONLY This server gave its data back to {}. REPLICAOF NO ONE lets it take requests again.", n.to)
}

// ---- what outlives the server

/// Next to the files with the data.
const FILE: &str = "densor-mirror";
#[derive(Default, Clone)]
pub struct Note {
    /// The setting of that time.
    to: String,
    /// When the data went back there, in milliseconds since 1970. 0: it did not.
    away: u64,
    /// First and last slot of each part of a cluster, and who has it.
    slots: Vec<(u16, u16, Address)>,
    /// The files with the data when this server ended in order, and what `stamp` told about each server there.
    files: String,
    servers: Vec<(Address, (String, u64))>,
    /// The stream says it before this place, in this term of a group, and the data here knows that too.
    place: u64,
    term: u64,
    told: bool,
}
impl Note {
    fn text(&self) -> String {
        let mut l = vec![format!("to {}", self.to), format!("away {}", self.away)];
        if self.place != 0 {
            l.push(format!("place {}", self.place));
        }
        if self.term != 0 {
            l.push(format!("term {}", self.term));
        }
        if !self.files.is_empty() {
            l.push(format!("files {}", self.files));
        }
        l.extend(self.slots.iter().map(|(from, to, (host, port))| format!("slots {from} {to} {port} {host}")));
        l.extend(self.servers.iter().map(|((host, port), (run, n))| format!("server {run} {n} {port} {host}")));
        l.join("\n")
    }
    fn save(&self) -> Result<(), String> {
        let b = self.text() + "\n";
        let (to, tmp) = (PathBuf::from(FILE), PathBuf::from(format!("temp-{FILE}")));
        save::replace(&to, &tmp, |f| f.add(b.as_bytes()).map_err(|e| text::os(&e)))
    }
    fn load() -> Option<Note> {
        Note::read(&std::fs::read_to_string(FILE).ok()?)
    }
    fn read(text: &str) -> Option<Note> {
        let mut n = Note::default();
        for l in text.lines() {
            let (what, rest) = l.split_once(' ')?;
            let mut four = rest.splitn(4, ' ');
            let mut four = || four.next();
            match what {
                "to" => n.to = rest.into(),
                "away" => n.away = rest.parse().ok()?,
                "place" => n.place = rest.parse().ok()?,
                "term" => n.term = rest.parse().ok()?,
                "files" => n.files = rest.into(),
                "slots" => {
                    let (from, to, port) = (four()?.parse().ok()?, four()?.parse().ok()?, four()?.parse().ok()?);
                    n.slots.push((from, to, (four()?.into(), port)));
                }
                "server" => {
                    let (run, writes, port) = (four()?.into(), four()?.parse().ok()?, four()?.parse().ok()?);
                    n.servers.push(((four()?.into(), port), (run, writes)));
                }
                _ => {}
            }
        }
        Some(n)
    }
}
/// Names, sizes and times of the files with the data. They stay the same only while nobody writes to them.
fn files() -> String {
    let one = |p: &Path| {
        let m = std::fs::metadata(p).ok()?;
        let at = m.modified().ok()?.duration_since(std::time::UNIX_EPOCH).ok()?;
        Some(format!("{}:{}:{}", p.display(), m.len(), at.as_nanos()))
    };
    let mut l = if config::APPEND_ONLY.on() {
        let all = std::fs::read_dir(srv().config.text("appenddirname")).into_iter().flatten().flatten();
        all.filter_map(|f| one(&f.path())).collect()
    } else {
        Vec::from_iter(one(&save::paths().0))
    };
    l.sort();
    l.join(" ")
}
fn told_by(w: &mut Wire, part: &[u8]) -> Result<String, Error> {
    let l = [&b"INFO"[..], part];
    match takeover::ask(w, &l[..1 + !part.is_empty() as usize])? {
        Answer::Bulk(b) => Ok(text::lossy(&b).to_string()),
        _ => Err(ErrorKind::InvalidData.into()),
    }
}
/// What a server tells about itself, and which run of it this is. One that has no name for it, such as Kvrocks, gets one
/// from its process and the second in which that began.
fn about(w: &mut Wire, part: &[u8]) -> Result<(String, String), Error> {
    let get = |all: &str, name: &str| all.lines().find_map(|l| Some(l.strip_prefix(name)?.trim().to_string()));
    let second = |w: &mut Wire| match takeover::ask(w, &[b"TIME"]) {
        Ok(Answer::List(l)) => Ok(if let Some(Answer::Bulk(s)) = l.first() { text::int(s) } else { None }),
        Err(e) if e.kind() != ErrorKind::Other => Err(e),
        _ => Ok(None),
    };
    let mut all = told_by(w, part)?;
    let mut run = get(&all, "run_id:").unwrap_or_default();
    // The second must not change in between.
    for _ in 0..if run.is_empty() { 5 } else { 0 } {
        let Some(now) = second(w)? else { break };
        all = told_by(w, part)?;
        let up = get(&all, "uptime_in_seconds:").and_then(|n| n.parse::<i64>().ok());
        let (Some(up), Some(process)) = (up, get(&all, "process_id:")) else { break };
        if second(w)? == Some(now) {
            run = format!("{process}-{}", now - up);
            break;
        }
    }
    Ok((all, run))
}
/// Which run of a server this is, and how many commands that write it has done. Both stay the same only while nobody
/// changes anything there.
fn stamp(to: &Address) -> Result<(String, u64), Error> {
    let mut w = takeover::open_one(to)?;
    let run = about(&mut w, b"server")?.1;
    let mut n = 0;
    for l in told_by(&mut w, b"commandstats")?.lines() {
        let Some((name, rest)) = l.strip_prefix("cmdstat_").and_then(|l| l.split_once(":calls=")) else { continue };
        if srv().table.original(name.as_bytes()).is_none_or(|c| c.has(flag::WRITE)) {
            n += rest.split(',').next().and_then(|n| n.parse::<u64>().ok()).ok_or(ErrorKind::InvalidData)?;
        }
    }
    if run.is_empty() || run.contains(' ') {
        return Err(ErrorKind::InvalidData.into());
    }
    Ok((run, n))
}
/// This server starts. Nothing is loaded yet.
pub fn at_start() {
    let Some(n) = Note::load() else { return };
    if n.away != 0 {
        log::warn(&format!(
            "The data went back to {}. This server refuses requests for it until REPLICAOF NO ONE",
            n.to
        ));
        *AWAY.lock().unwrap() = Some(Arc::new(n));
        srv().gate(gate::AWAY, true);
    } else if std::fs::remove_file(FILE).is_ok() && n.files == files() {
        // It counts for this start only.
        *LEFT.lock().unwrap() = Some(n);
    }
}
/// This server ends, and the files have everything. The next start can go on from here, as long as nobody changes
/// something here or there.
pub fn ended() {
    let sv = srv();
    if sv.has(gate::AWAY) || !all_there() {
        return;
    }
    let to = sv.config.text("mirror");
    let mut l: Vec<Address> = MAP.lock().unwrap().iter().map(|x| x.2.clone()).collect();
    if l.is_empty() {
        l = addresses(&to).unwrap_or_default();
    }
    l.sort();
    l.dedup();
    let servers: Result<Vec<_>, Error> = l.into_iter().map(|a| stamp(&a).map(|s| (a, s))).collect();
    let r = servers.map_err(|e| e.to_string());
    if let Err(e) = r.and_then(|servers| Note { to, files: files(), servers, ..Default::default() }.save()) {
        log::warn(&format!("The mirror cannot go on after the next start without a new copy: {e}"));
    }
}

// ---- what the servers of a group tell each other

/// How far the servers there are, as the leader tells it to the others with each sign of life.
#[derive(Clone, Copy, PartialEq)]
struct Word {
    /// Short names of the setting, and of the servers there in the run that each one is in.
    to: u64,
    there: u64,
    /// They have everything before this place of the stream, which goes on with that database. None: they belong to this
    /// group, but all data has to go there again.
    at: u64,
    db: Option<usize>,
}
impl Word {
    fn text(&self) -> String {
        let db = self.db.map_or("x".into(), |n| n.to_string());
        format!("{:x}-{:x}-{db}-{}", self.to, self.there, self.at)
    }
    fn read(b: &[u8]) -> Option<Word> {
        let l: Vec<&str> = std::str::from_utf8(b).ok()?.split('-').collect();
        let &[to, there, db, at] = &l[..] else { return None };
        let hex = |s| u64::from_str_radix(s, 16).ok();
        let db = if db == "x" { None } else { Some(db.parse().ok()?) };
        Some(Word { to: hex(to)?, there: hex(there)?, at: at.parse().ok()?, db })
    }
}
/// A short name for a text, the same in every server.
fn short(s: &str) -> u64 {
    s.bytes().fold(0xcbf29ce484222325, |n, b| (n ^ b as u64).wrapping_mul(0x100000001b3))
}
/// What this leader tells. That the data went back is in the stream: whoever has not read it there may be the next
/// leader, and then it goes on from the last word.
pub fn word() -> Option<String> {
    let w = WORD.lock().unwrap();
    // Without one: up to which place there was none.
    let none = || format!("{NONE}{}", srv().feed.position());
    (!srv().has(gate::AWAY)).then(|| w.map_or_else(none, |w| w.text()))
}
const NONE: &str = "none-";
/// The leader of this time told it.
pub fn hears(b: &[u8]) {
    static WARNED: AtomicU64 = AtomicU64::new(0);
    let w = Word::read(b);
    let none = b.strip_prefix(NONE.as_bytes()).and_then(text::int).map_or(u64::MAX, |n| n as u64);
    let mut had = WORD.lock().unwrap();
    // It may have begun a copy since then: that was in the stream.
    if w.is_some() || had.is_some_and(|w| w.at <= none) {
        // One from before the data went back or came home says nothing about now.
        *had = w.filter(|w| w.at >= TURNED.load(SeqCst));
    }
    drop(had);
    if let Some(w) = w {
        let own = srv().config.text("mirror");
        if w.to != short(&own) && WARNED.swap(w.to, SeqCst) != w.to {
            let own = if own.is_empty() { "none" } else { &own };
            log::warn(&format!(
                "The leader of the group has another setting 'mirror' than this server ({own}). When this server leads, \
                 nobody keeps the servers of that setting up to date."
            ));
        }
    }
}
/// The leader says in the stream that a copy begins, before anything goes there. So whoever leads next knows that what is
/// there came from here, also when no sign of life has told it yet.
pub fn copies(b: &[u8], places: &[(u32, u32)], at: u64) {
    let &[(from, to), (start, end)] = places else { return };
    let to = b[from as usize..to as usize]
        .eq_ignore_ascii_case(b"ping")
        .then(|| b[start as usize..end as usize].strip_prefix(COPIES))
        .flatten()
        .and_then(|t| u64::from_str_radix(std::str::from_utf8(t).ok()?, 16).ok());
    if let Some(to) = to {
        let mut w = WORD.lock().unwrap();
        // A word about the same servers says more. The reader finds this place behind it.
        if w.is_none_or(|w| w.to != to) {
            *w = Some(Word { to, there: 0, at, db: None });
        }
    }
}
/// Whose connections these are.
#[derive(Clone)]
struct Sign {
    who: String,
    term: u64,
    era: u64,
}
impl Sign {
    fn new(era: u64) -> Sign {
        let sv = srv();
        let who = match sv.group.on() {
            false => sv.run_id.clone(),
            // Several groups can have parts of one cluster.
            true if config::CLUSTER.on() => sv.group.name(),
            true => "group".into(),
        };
        Sign { who, term: sv.group.term(), era }
    }
    /// What earlier connections sent may still wait there, also those of the last leader of the group. It must not run
    /// after what comes now, so they end first.
    fn alone(&self, w: &mut Wire) -> Result<(), Error> {
        static COUNT: AtomicU64 = AtomicU64::new(0);
        let head = format!("{CALLED}{}-", self.who);
        let own = format!("{head}{}-{}", self.term, COUNT.fetch_add(1, SeqCst));
        takeover::ask(w, &[b"CLIENT", b"SETNAME", own.as_bytes()])?;
        let until = Instant::now() + SECOND;
        loop {
            let Answer::Bulk(l) = takeover::ask(w, &[b"CLIENT", b"LIST"])? else {
                return Err(ErrorKind::InvalidData.into());
            };
            let (mut here, mut others) = (false, false);
            for l in text::lossy(&l).lines() {
                let field = |n: &str| takeover::field(l, n);
                let Some(name) = field("name=").filter(|n| n.starts_with(&head)) else { continue };
                if name == own {
                    here = true;
                    continue;
                }
                if name[head.len()..].split('-').next().and_then(|n| n.parse().ok()).is_some_and(|n: u64| n > self.term)
                {
                    return Err(Error::other("a later leader of the group writes there"));
                }
                others = true;
                match takeover::ask(w, &[b"CLIENT", b"KILL", b"ID", field("id=").unwrap_or("").as_bytes()]) {
                    Err(e) if e.kind() != ErrorKind::Other => return Err(e),
                    _ => {}
                }
            }
            match () {
                _ if !here => return Err(Error::other("it does not tell the names of its connections")),
                _ if !others => return Ok(()),
                _ if Instant::now() > until => return Err(Error::other("an earlier connection there does not end")),
                _ => std::thread::sleep(Duration::from_millis(1)),
            }
        }
    }
}

// ---- one server

/// Commands that belong together.
struct Sent {
    /// The keys, those that change first, and how many these are.
    names: Vec<Name>,
    writes: usize,
    answers: u32,
    /// How it looks when it goes on as it is. None: a whole value.
    form: Option<Form>,
}
#[derive(Clone, Copy, PartialEq, Eq, Hash)]
struct Form {
    name: &'static str,
    args: usize,
    /// It reads one key for another one, or makes a key live longer: it has to be in time, and come after all others.
    careful: bool,
}
/// A write that changes nothing.
const PROOF: Form = Form { name: "proof", args: 0, careful: false };
/// The stream of a group says with this that a copy of all data begins.
const COPIES: &[u8] = b"densor-mirror-copies-";
impl Sent {
    fn changed(mut self) -> Vec<Name> {
        self.names.truncate(self.writes);
        self.names
    }
}
#[derive(Default)]
struct Batch {
    bytes: Vec<u8>,
    list: Vec<Sent>,
    /// Lengths of parts that are sent one after the other, and how many answers each has.
    parts: Vec<(usize, u32)>,
    /// Its commands are not older than this.
    since: u64,
    /// So many messages of this server were known when it was made.
    heard: u64,
    /// It holds what the stream had before this place. In a group most servers have to have that first.
    needs: u64,
}
impl Batch {
    /// Another command or more ends at the end of the bytes, which began at `from`.
    fn part(&mut self, from: usize, answers: u32) {
        let len = self.bytes.len() - from;
        match self.parts.last_mut() {
            Some(p) if p.0 + len <= PART => *p = (p.0 + len, p.1 + answers),
            _ => self.parts.push((len, answers)),
        }
    }
    fn add(&mut self, b: Batch) {
        if self.list.is_empty() {
            *self = b;
            return;
        }
        self.bytes.extend_from_slice(&b.bytes);
        self.list.extend(b.list);
        self.parts.extend(b.parts);
    }
    fn lost(self) -> Lost {
        self.list.into_iter().collect()
    }
}
/// Keys nobody knows about, and whether that is true for all of the server.
#[derive(Default)]
struct Lost {
    names: Vec<Name>,
    all: bool,
}
impl FromIterator<Sent> for Lost {
    fn from_iter<T: IntoIterator<Item = Sent>>(l: T) -> Lost {
        let mut o = Lost::default();
        for s in l {
            o.all |= s.names.is_empty() && s.form != Some(PROOF);
            o.names.extend(s.changed());
        }
        o
    }
}
#[derive(Default)]
struct Work {
    /// Another one with every connection.
    turn: u64,
    next: Batch,
    /// So many are under way, and their bytes.
    busy: usize,
    size: usize,
    /// The connection shall begin anew.
    again: bool,
    end: bool,
}
enum News {
    /// The server answers: the number of the connection, how many databases it has, which run of it this is, its keys.
    Up {
        turn: u64,
        dbs: usize,
        run: String,
        keys: u64,
        /// See `rewrite::whole`.
        few: bool,
        garnet: bool,
    },
    /// It does not any more, and why.
    Down(String, Lost),
    Refused(Sent, String),
    /// These may be wrong now.
    Spoiled(Vec<Name>),
    /// Keys that it has.
    There(Vec<Name>),
    /// That was all of them, or why not.
    Seen(Result<(), String>),
    /// The servers of the cluster. None: it is one server.
    Map(Result<Option<Parts>, String>),
}
type Tell = Sender<(u64, News)>;
fn tell(to: &Tell, id: u64, n: News) {
    let _ = to.send((id, n));
    NEWS.store(true, SeqCst);
    BELL.ring();
}
/// What the thread that reads the stream and the one that talks to a server have in common.
struct Line {
    id: u64,
    to: Address,
    sign: Sign,
    tell: Tell,
    work: Mutex<Work>,
    bell: Condvar,
}
/// Keys that are wrong there until their value comes, and the number of the message that told so.
type Bad = HashMap<Name, u64>;
impl Line {
    fn ended(&self) -> bool {
        self.work.lock().unwrap().end
    }
    fn ask(&self, f: impl FnOnce(&mut Work)) {
        f(&mut self.work.lock().unwrap());
        self.bell.notify_all();
    }
    fn news(&self, n: News) {
        tell(&self.tell, self.id, n);
    }
    fn run(&self) {
        let (mut had, mut pause) = ((String::new(), 0), SECOND / 100);
        loop {
            let start = Instant::now();
            let (why, mut lost) = match self.open(&mut had) {
                Ok((w, up)) => {
                    self.news(up);
                    self.serve(w)
                }
                Err(e) => (e.to_string(), Lost::default()),
            };
            // One that worked for a while is tried again at once, others after longer and longer pauses.
            pause = if start.elapsed() > SECOND { SECOND / 100 } else { (pause * 2).min(SECOND) };
            let mut w = self.work.lock().unwrap();
            w.turn += 1;
            let rest = std::mem::take(&mut w.next).lost();
            lost.names.extend(rest.names);
            lost.all |= rest.all;
            // Whoever counts what is on its way finds these keys in one place or the other.
            self.news(News::Down(why, lost));
            (w.busy, w.size, w.again) = (0, 0, false);
            if self.bell.wait_timeout_while(w, pause, |w| !w.end).unwrap().0.end {
                return;
            }
        }
    }
    /// `had`: which run of the server the last connection went to, and its number there.
    fn open(&self, had: &mut (String, i64)) -> Result<(Wire, News), Error> {
        let mut w = takeover::open_one(&self.to)?;
        let (all, run) = about(&mut w, b"")?;
        let mut keys = 0;
        for l in all.lines() {
            match l.trim().split_once(':') {
                // It would look as if it had no keys.
                Some(("loading" | "async_loading", "1")) => return Err(Error::other("it still loads its data")),
                Some(("role", "slave")) => return Err(Error::other("it follows another server")),
                Some(("run_id", v)) if v == srv().run_id => return Err(Error::other("it is this server")),
                Some((n, v)) if n.starts_with("db") => {
                    let n = v.strip_prefix("keys=").and_then(|v| v.split(',').next());
                    keys += n.and_then(|n| n.parse::<u64>().ok()).unwrap_or(0);
                }
                _ => {}
            }
        }
        match self.sign.alone(&mut w) {
            // For one server the next lines do most of it. In a group nothing else does.
            Err(e) if e.kind() == ErrorKind::Other && !srv().group.on() => {}
            r => r?,
        }
        let id = had.1.to_string();
        if had.1 > 0 && had.0 == run && !run.is_empty() {
            match takeover::ask(&mut w, &[b"CLIENT", b"KILL", b"ID", id.as_bytes()]) {
                Err(e) if e.kind() != ErrorKind::Other => return Err(e),
                _ => {}
            }
        }
        *had = (run.clone(), if let Ok(Answer::Int(n)) = takeover::ask(&mut w, &[b"CLIENT", b"ID"]) { n } else { 0 });
        // A command for a database that is not there would go to the one before.
        let nature = takeover::nature(&mut w, &all, takeover::wait())?;
        let (mut dbs, mut most) = (1, if nature.one { 1 } else { srv().store.dbs() });
        while dbs < most {
            let n = (dbs + most) / 2;
            match takeover::ask(&mut w, &[b"SELECT", n.to_string().as_bytes()]) {
                Ok(_) => dbs = n + 1,
                Err(e) if e.kind() == ErrorKind::Other => most = n,
                Err(e) => return Err(e),
            }
        }
        if keys == 0 {
            keys = any(&mut w, dbs)? as u64;
        }
        takeover::ask(&mut w, &[b"SELECT", b"0"])?;
        if let Ok(Answer::List(l)) = takeover::ask(&mut w, &[b"TIME"])
            && let Some(Answer::Bulk(s)) = l.first()
        {
            let there = text::int(s).unwrap_or(0) as u64 * 1000 + 1000;
            CLOCK.fetch_max(there.saturating_sub(clock::now_ms()), Relaxed);
        }
        // Servers before 7.0 have an XSETID with one form only.
        let few = match takeover::ask(&mut w, &[b"COMMAND", b"INFO", b"XSETID"]) {
            Ok(Answer::List(l)) => {
                matches!(l.first(), Some(Answer::List(x)) if matches!(x.get(1), Some(Answer::Int(3))))
            }
            Err(e) if e.kind() != ErrorKind::Other => return Err(e),
            _ => false,
        };
        // The next leader finds this connection there from now on: it cannot begin before this one has lost its right.
        let g = &srv().group;
        if g.on() && !(g.leads() && g.era() == self.sign.era) {
            return Err(Error::other("this server does not lead the group"));
        }
        let turn = self.work.lock().unwrap().turn;
        Ok((w, News::Up { turn, dbs, run, keys, few, garnet: nature.garnet }))
    }
    /// Sends what comes, one batch after the other. Returns why it ended, and the keys nobody knows about.
    fn serve(&self, mut w: Wire) -> (String, Lost) {
        let (mut bad, mut told) = (Bad::new(), 0);
        loop {
            let idle = |x: &mut Work| x.next.list.is_empty() && !x.end && !x.again;
            let mut x = self.bell.wait_timeout_while(self.work.lock().unwrap(), SECOND, idle).unwrap().0;
            if x.end || x.again {
                return (String::new(), Lost::default());
            }
            let b = std::mem::take(&mut x.next);
            (x.busy, x.size) = (b.list.len(), b.bytes.len());
            drop(x);
            if b.list.is_empty() {
                // One that is gone is noticed before somebody needs it.
                if let Err(e) = takeover::ask(&mut w, &[b"PING"]) {
                    return (e.to_string(), Lost::default());
                }
                continue;
            }
            bad.retain(|_, n| *n > b.heard);
            if let Err((e, lost)) = self.batch(&mut w, b, &mut bad, &mut told) {
                return (e.to_string(), lost);
            }
            let mut x = self.work.lock().unwrap();
            (x.busy, x.size) = (0, 0);
            drop(x);
            NEWS.store(true, SeqCst);
            BELL.ring();
        }
    }
    fn batch(&self, w: &mut Wire, b: Batch, bad: &mut Bad, told: &mut u64) -> Result<(), (Error, Lost)> {
        let (mut at, mut left) = (0, b.list.into_iter());
        let mut one = left.next();
        let (mut open, mut why) = (one.as_ref().map_or(0, |s| s.answers), None);
        for (len, answers) in b.parts {
            let mut r = w.send(&b.bytes[at..at + len], takeover::wait());
            at += len;
            for _ in 0..answers {
                match r.and_then(|()| w.answer()) {
                    Ok(Answer::Error(e)) => why = why.or(Some(e)),
                    Ok(_) => {}
                    Err(e) => return Err((e, one.into_iter().chain(left).collect())),
                }
                r = Ok(());
                open -= 1;
                if open > 0 {
                    continue;
                }
                let s = one.take().unwrap();
                let careful = s.form.is_some_and(|f| f.careful);
                let spoiled = || careful && s.names.iter().any(|k| bad.contains_key(k));
                // It may have found keys gone that were still there when it ran here.
                let late = || careful && clock::mono_ms() > b.since + LAST / 2;
                if why.is_some() || spoiled() || late() {
                    *told += 1;
                    bad.extend(s.names[..s.writes].iter().map(|k| (k.clone(), *told)));
                    self.news(match why.take() {
                        Some(e) => News::Refused(s, e),
                        None => News::Spoiled(s.changed()),
                    });
                }
                one = left.next();
                open = one.as_ref().map_or(0, |s| s.answers);
            }
        }
        Ok(())
    }
    /// Tells the names of all its keys, not faster than somebody listens.
    fn list(&self, dbs: usize, unread: &AtomicUsize) -> Result<(), Error> {
        let mut w = takeover::open_one(&self.to)?;
        for db in 0..dbs {
            takeover::ask(&mut w, &[b"SELECT", db.to_string().as_bytes()])?;
            let mut cursor = b"0".to_vec();
            loop {
                let (keys, next) = scan(&mut w, &cursor)?;
                let name = |k| if let Answer::Bulk(k) = k { Some((db, k)) } else { None };
                unread.fetch_add(1, SeqCst);
                self.news(News::There(keys.into_iter().filter_map(name).collect()));
                while unread.load(SeqCst) > 4 && !self.ended() {
                    std::thread::sleep(Duration::from_millis(1));
                }
                if self.ended() || next == b"0" {
                    break;
                }
                cursor = next;
            }
        }
        Ok(())
    }
}

/// The next keys of the database in use, and the cursor for those after them.
fn scan(w: &mut Wire, cursor: &[u8]) -> Result<(Vec<Answer>, Vec<u8>), Error> {
    let Answer::List(mut l) = takeover::ask(w, &[b"SCAN", cursor, b"COUNT", b"1000"])? else {
        return Err(ErrorKind::InvalidData.into());
    };
    match (l.pop(), l.pop()) {
        (Some(Answer::List(keys)), Some(Answer::Bulk(next))) => Ok((keys, next)),
        _ => Err(ErrorKind::InvalidData.into()),
    }
}
/// Whether a server has any key. Kvrocks tells of none before somebody had them counted.
fn any(w: &mut Wire, dbs: usize) -> Result<bool, Error> {
    for db in 0..dbs {
        takeover::ask(w, &[b"SELECT", db.to_string().as_bytes()])?;
        let mut at = b"0".to_vec();
        loop {
            let (keys, next) = scan(w, &at)?;
            if !keys.is_empty() {
                return Ok(true);
            }
            if next == b"0" {
                break;
            }
            at = next;
        }
    }
    Ok(false)
}

#[derive(PartialEq, Clone, Copy)]
enum Copy {
    /// It has everything, except for the keys that are noted.
    No,
    /// All keys go there as soon as that is possible, and what is only there goes away.
    Wanted,
    /// First it tells what it has. A key that is not here goes away before one of that name can come.
    Lists,
    Runs,
}
/// One server as the thread sees it that reads the stream.
struct Node {
    line: Arc<Line>,
    up: bool,
    turn: u64,
    run: String,
    keys: u64,
    dbs: usize,
    copy: Copy,
    /// It started again, or something else did at its address: that shows in the names of its keys.
    doubt: bool,
    /// It knows less about streams.
    few: bool,
    garnet: bool,
    /// Keys that go whole, in the order of their names: everyone has its turn.
    noted: BTreeSet<Name>,
    last: Option<Name>,
    bytes: usize,
    /// So often the turns began anew.
    turns: u64,
    /// The libraries go there as they are now. True: it did not hear of a change of them, so its own go away first.
    libraries: Option<bool>,
    /// It may have some from here.
    loaded: bool,
    /// What this round adds, and the database of its last command. How many there were, and those that may not go yet.
    out: Batch,
    db: usize,
    sent: u64,
    held: VecDeque<Batch>,
    step: Step,
    /// So many bytes were waiting at the last look, and so many commands had no answer, with those under way.
    ahead: usize,
    open: usize,
    far: usize,
    /// Nothing goes there before this time.
    rest: u64,
    /// So many messages came from there.
    heard: u64,
    /// How often it refused commands of a form.
    foreign: HashMap<Form, u32>,
    /// Its keys are being listed: parts that nobody looked at yet.
    seen: Option<Arc<AtomicUsize>>,
}
/// How far a server is on its way to a mark. See `Mirror::mark`.
enum Step {
    /// The keys that were noted go until this turn.
    Turn(u64),
    /// So many commands have to be answered.
    Answer(u64),
}
impl Node {
    fn name(&self) -> String {
        format!("{}:{}", self.line.to.0, self.line.to.1)
    }
    /// Whether it has everything that waited for it when the mark was set.
    fn is_through(&mut self) -> bool {
        if matches!(self.step, Step::Turn(n) if self.noted.is_empty() || self.turns >= n) {
            self.step = Step::Answer(self.sent);
        }
        matches!(self.step, Step::Answer(n) if self.sent - self.open as u64 >= n)
    }
    fn goes_now(&self, safe: u64) -> bool {
        self.held.front().is_some_and(|b| b.needs <= safe)
    }
    /// What waits here for the group, and what became of this round, goes no more.
    fn lost(&mut self) -> Lost {
        let l = std::mem::take(&mut self.held).into_iter().chain([std::mem::take(&mut self.out)]);
        l.flat_map(|b| b.list).collect()
    }
    fn note(&mut self, name: Name) {
        let size = name.1.len() + NAME;
        if self.noted.insert(name) {
            self.bytes += size;
        }
    }
    /// All its data goes there again, and why.
    fn again(&mut self, why: &str) {
        if self.copy != Copy::Wanted {
            log::note(&format!("{} needs all data: {why}", self.name()));
        }
        self.copy = Copy::Wanted;
        self.noted.clear();
        self.bytes = 0;
    }
    fn next(&mut self) -> Option<Name> {
        let after = self.last.as_ref().and_then(|l| self.noted.range::<Name, _>((Excluded(l), Unbounded)).next());
        self.turns += after.is_none() as u64;
        let x = after.or_else(|| self.noted.first())?.clone();
        self.noted.remove(&x);
        self.bytes -= x.1.len() + NAME;
        self.last = Some(x.clone());
        Some(x)
    }
    /// It tells which keys it has, see `Mirror::there`.
    fn tells(&mut self) {
        let unread = Arc::new(AtomicUsize::new(0));
        self.seen = Some(unread.clone());
        let (l, dbs) = (self.line.clone(), self.dbs);
        let list = move || l.news(News::Seen(l.list(dbs, &unread).map_err(|e| e.to_string())));
        drop(memory::thread("mirror-list", list));
    }
    /// Whether it takes commands now.
    fn ready(&self, now: u64) -> bool {
        self.up && self.copy != Copy::Wanted && now >= self.rest
    }
    /// Adds commands: where each ends in `b`.
    fn put(&mut self, db: usize, sent: Sent, b: &[u8], ends: &[usize], since: u64) {
        let o = &mut self.out;
        if o.list.is_empty() {
            (o.since, o.heard) = (since, self.heard);
        }
        let mut sent = sent;
        if self.db != db {
            let from = o.bytes.len();
            encode(&mut o.bytes, &[b"SELECT", db.to_string().as_bytes()]);
            o.part(from, 1);
            sent.answers += 1;
            self.db = db;
        }
        let mut at = 0;
        for end in ends {
            let from = o.bytes.len();
            o.bytes.extend_from_slice(&b[at..*end]);
            o.part(from, 1);
            at = *end;
        }
        o.list.push(sent);
        self.sent += 1;
    }
}

// ---- the thread that reads the stream

/// A new reader of the stream from here on. `me` is the thread that calls, or one that is not there yet.
fn reader(me: usize) -> Arc<Reader> {
    let sv = srv();
    let _alone = sv.store.epochs.stop_world(me);
    repl::want(feed::MIRROR);
    sv.feed.reader(None).expect("the place is the next one")
}
fn end_reader(me: usize, r: &Arc<Reader>) {
    let sv = srv();
    *SHOWN.lock().unwrap() = NOTHING;
    sv.feed.end_reader(r);
    let _alone = sv.store.epochs.stop_world(me);
    repl::no_more(feed::MIRROR);
    COMING.lock().unwrap().clear();
    ENDING.lock().unwrap().clear();
    ENDINGS.store(0, SeqCst);
}
/// What others may hear of: in a group most servers have the stream up to here, so it stays as it is.
fn safe() -> u64 {
    let g = &srv().group;
    if g.on() { g.safe() } else { u64::MAX }
}
fn lasting() -> u64 {
    srv().feed.done().min(safe())
}
/// A server of a group that follows keeps the part of the stream that the leader may not have passed on yet.
fn keep(me: usize, had: &mut Option<Arc<Reader>>) {
    let sv = srv();
    let r = had.get_or_insert_with(|| reader(me));
    // Nobody can start the stream at another place during a turn.
    sv.store.epochs.enter(me);
    let (at, done) = (r.at(), sv.feed.done());
    match *WORD.lock().unwrap() {
        Some(Word { db: Some(_), at: to, .. }) => {
            if at < to && to <= done {
                r.go_to(to);
            }
        }
        // The data that this server brought to the group may be there already.
        None if LEFT.lock().unwrap().is_some() => {}
        _ => r.go_to(done),
    }
    if done.saturating_sub(r.at()) > KEPT {
        LEFT.lock().unwrap().take();
        r.go_to(done);
    }
    sv.store.epochs.leave(me);
}
/// `first`: a reader from before the first change.
fn run(mut first: Option<Arc<Reader>>) {
    let sv = srv();
    let mut t = Thread::new(sv.workers + helper::MIRROR);
    loop {
        let (to, stays, era) = (sv.config.text("mirror"), STAYS.load(SeqCst), sv.group.era());
        if to.is_empty() || sv.has(gate::AWAY) || sv.has(gate::REPLICA) && !sv.group.on() {
            if let Some(r) = first.take() {
                end_reader(t.id, &r);
            }
        }
        if to.is_empty() {
            RUNS.store(false, SeqCst);
            // Somebody may have set it before that and found the thread still there.
            if sv.config.text("mirror").is_empty() || RUNS.swap(true, SeqCst) {
                return;
            }
        } else if sv.has(gate::REPLICA | gate::LOADING | gate::AWAY) {
            // Another server has the changes, or there are none yet.
            *SHOWN.lock().unwrap() = Shown { to, stays, state: "waiting", ..NOTHING };
            if sv.group.on() && !sv.has(gate::LOADING | gate::AWAY) {
                keep(t.id, &mut first);
            }
            std::thread::sleep(Duration::from_millis(10));
        } else if let Ok(l) = addresses(&to) {
            Mirror::begin(&mut t, to, l, first.take(), (stays, era)).run();
        }
    }
}
/// Why a key is not right there, besides those that a server has noted.
#[derive(Clone, Copy, PartialEq)]
enum Odd {
    /// No known server has its slot.
    Homeless,
    /// It is tried again then.
    Later(u64),
    Refused,
}
/// A copy of everything.
struct Walk {
    /// The servers that get it.
    ids: Vec<u64>,
    /// Database and cursor of the next step, and where the stream was at the end of the last one.
    next: (usize, u64),
    at: u64,
    /// All changes were read up to the moment when it came to this place.
    settled: (usize, u64),
    /// So many keys were there.
    seen: u64,
}
struct Mirror<'a> {
    t: &'a mut Thread,
    /// The setting, and its servers.
    to: String,
    first: Vec<Address>,
    /// `STAYS` when it began, and the time in which this server leads its group.
    stays: u64,
    era: u64,
    sign: Sign,
    reader: Arc<Reader>,
    /// The stream was read up to here. `b` holds what of it is not passed on, and `at` is where a command begins.
    read: u64,
    b: Vec<u8>,
    at: u64,
    /// The database of the stream.
    db: usize,
    /// What follows is not older than this. From that place on it is not older than that time.
    since: u64,
    soon: (u64, u64),
    nodes: Vec<Node>,
    next: u64,
    /// First and last slot, and the place of their server in `nodes`. None: there is one server.
    slots: Option<Vec<(u16, u16, usize)>>,
    odd: HashMap<Name, Odd>,
    /// So many of them wait for something, and when to look at them again.
    waits: usize,
    look: u64,
    /// Whole values that were read ahead of the stream, and from which place on it has more about them.
    fresh: HashMap<Name, u64>,
    order: VecDeque<(u64, Name)>,
    tell: Tell,
    news: Receiver<(u64, News)>,
    /// Ask who has which slot, and not before this time.
    old: bool,
    asking: bool,
    ask: u64,
    /// The old servers still give their data to this one.
    moves: bool,
    /// They have nothing but what came from here, or went here.
    owned: bool,
    /// They had the same data when the stream began, so nothing but what follows has to go there.
    complete: bool,
    /// The same is true if they are still as this note says.
    left: Option<Note>,
    /// Libraries went there before, and some changed before these servers were known.
    loaded: bool,
    missed: bool,
    /// In a group: they belong to it as the last leader said. Whether it sent something from before `sure` is not known.
    heir: Option<Word>,
    sure: u64,
    /// The names of the setting and of the servers there, as in `Word`. None: one of them does not tell which it is.
    names: (u64, Option<u64>),
    /// Every server has everything up to `have`, and it will be so for `mark` when each did its step. With the database.
    have: Option<(u64, usize)>,
    mark: Option<(u64, usize)>,
    /// Changes may go there.
    open: bool,
    walk: Option<Walk>,
    /// Servers of a cluster tell once more what they have when all of them were copied to: a key that moved from one to
    /// another meanwhile may have been in no list.
    twice: bool,
    /// Keys in their last seconds go away from the list once the stream was read up to a place.
    ending: Option<(u64, u64)>,
    /// `ASKED` when each server was asked last to show that it takes writes. 0: one has not.
    asked: u64,
    /// What is in the way, and what the log knows of that.
    trouble: String,
    logged: String,
}
impl Drop for Mirror<'_> {
    fn drop(&mut self) {
        self.nodes.iter().for_each(|n| n.line.ask(|w| w.end = true));
        end_reader(self.t.id, &self.reader);
    }
}
impl<'a> Mirror<'a> {
    fn begin(
        t: &'a mut Thread,
        to: String,
        first: Vec<Address>,
        from: Option<Arc<Reader>>,
        (stays, era): (u64, u64),
    ) -> Mirror<'a> {
        let sv = srv();
        // A small move can finish while this thread still waits for loading to end. Only the
        // startup reader has every change since then. A mirror added later needs a fresh check.
        let moves = (sv.has(gate::TAKEOVER) || from.is_some() && takeover::complete()) && is_source(&to);
        let name = short(&to);
        let heir = WORD.lock().unwrap().filter(|w| w.to == name && sv.group.on());
        let left = LEFT.lock().unwrap().take();
        let left = left.filter(|n| n.to == to && from.is_some() && !moves && heir.is_none());
        let mut complete = moves && from.is_some() || left.is_some();
        let mut reader = from.unwrap_or_else(|| reader(t.id));
        let (mut db, mut sure) = (0, 0);
        if sv.group.on() && !complete {
            let _alone = sv.store.epochs.stop_world(t.id);
            let goes_on = heir.and_then(|w| Some((w.db?, sv.feed.reader(Some(w.at))?)));
            if let Some((n, r)) = goes_on {
                sv.feed.end_reader(&reader);
                (reader, db, sure, complete) = (r, n, sv.feed.position(), true);
            } else {
                sv.feed.name_db();
                reader.go_to(sv.feed.position());
            }
        }
        let (at, (tell, news)) = (reader.at(), channel());
        *SHOWN.lock().unwrap() = Shown { to: to.clone(), stays, at: Some(at), ..NOTHING };
        KNOWN.lock().unwrap().clear();
        MAP.lock().unwrap().clear();
        log::note(&format!("Every change goes to {to} as well"));
        Mirror {
            t,
            to,
            first,
            stays,
            era,
            sign: Sign::new(era),
            reader,
            read: at,
            b: vec![],
            at,
            db,
            since: clock::mono_ms(),
            soon: (0, clock::mono_ms()),
            nodes: vec![],
            next: 0,
            slots: None,
            odd: HashMap::new(),
            waits: 0,
            look: 0,
            fresh: HashMap::new(),
            order: VecDeque::new(),
            tell,
            news,
            old: true,
            asking: false,
            ask: 0,
            moves,
            owned: moves,
            complete,
            loaded: left.is_some() || heir.is_some(),
            missed: false,
            left,
            heir,
            sure,
            names: (name, None),
            have: complete.then_some((at, db)),
            mark: None,
            open: false,
            walk: None,
            twice: false,
            ending: None,
            asked: 0,
            trouble: String::new(),
            logged: String::new(),
        }
    }
    fn run(&mut self) {
        let sv = srv();
        while sv.config.text("mirror") == self.to && !sv.has(gate::REPLICA | gate::AWAY) && self.may_still() {
            let now = clock::mono_ms();
            self.look(now);
            let mut did = self.news(now);
            self.open = self.may();
            match self.read(now) {
                Some(more) => did |= more,
                // The data is another one: everything begins again.
                None => return,
            }
            // What was read may be newer than the way back.
            if !self.may_still() {
                return;
            }
            for n in 0..self.nodes.len() {
                did |= self.open && self.send(n, now);
            }
            did |= self.open && self.walk();
            self.libraries(now);
            self.prove(now);
            self.hand_over();
            self.mark();
            self.show();
            self.reader.go_to(self.read);
            // Somebody may wait until everything is there.
            sv.failover.others(self.t);
            if !did {
                let more = || NEWS.load(SeqCst) || lasting() > self.read || self.goes_now();
                BELL.sleep(Duration::from_millis(50), more);
            }
        }
    }
    fn may_still(&self) -> bool {
        STAYS.load(SeqCst) == self.stays && srv().group.era() == self.era
    }
    /// Whether the servers may get something now.
    fn may(&mut self) -> bool {
        let sv = srv();
        if self.moves && !sv.has(gate::TAKEOVER) {
            self.moves = false;
            if !takeover::complete() {
                // They have keys that never came here.
                self.owned = false;
                self.all_again("the move was not complete");
            }
        }
        let up = !self.nodes.is_empty() && self.nodes.iter().all(|n| n.up);
        if up && let Some(left) = self.left.take() {
            let same = |x: &Node| {
                let was = left.servers.iter().find(|s| s.0 == x.line.to);
                was.is_some_and(|s| stamp(&s.0).is_ok_and(|now| now == s.1))
            };
            self.owned = left.servers.len() == self.nodes.len() && self.nodes.iter().all(same);
            if self.owned {
                log::note(&format!("{} is as this server left it, so only new changes go there", self.to));
            } else {
                self.all_again("somebody else may have changed something there");
            }
        }
        if up && let Some(w) = self.heir.take() {
            self.owned = true;
            if self.names.1 != Some(w.there) {
                self.all_again("it started again, or another server has its place");
                self.nodes.iter_mut().for_each(|x| x.doubt = x.keys > 0);
            } else if let Some((at, _)) = self.have {
                log::note(&format!("{} has everything up to {at}, and gets what changed after that", self.to));
            }
        }
        if !self.owned && up {
            let there: u64 = self.nodes.iter().map(|n| n.keys).sum();
            // A server that lost its data must not take that of others away as well.
            let empty = sv.store.keys() == 0;
            self.owned = there == 0 || sv.config.on("mirror-overwrite") && !empty;
            if !self.owned {
                let what = if empty { "this server is empty" } else { "set mirror-overwrite if they may go" };
                let there = if there == 1 { "at least one key is".into() } else { format!("{there} keys are") };
                self.trouble(format!("{there} there that did not come from here: {what}"));
            }
        }
        self.owned && !self.moves && !self.nodes.is_empty()
    }
    fn trouble(&mut self, e: String) {
        if !e.is_empty() && self.logged != e {
            log::warn(&format!("Mirror to {}: {e}", self.to));
            self.logged.clone_from(&e);
        }
        self.trouble = e;
    }
    /// Where a key goes.
    fn place(&self, name: &Name) -> Option<usize> {
        let Some(l) = &self.slots else { return (!self.nodes.is_empty()).then_some(0) };
        let slot = slot(&name.1);
        let x = l[..l.partition_point(|x| x.0 <= slot)].last()?;
        (slot <= x.1).then_some(x.2)
    }
    /// The key goes whole, when its server has time.
    fn note(&mut self, name: Name) {
        // Its last commands are in the value already.
        self.fresh.remove(&name);
        self.forget(&name);
        match self.place(&name) {
            Some(n) if self.nodes[n].copy == Copy::Wanted => {}
            Some(n) => {
                self.nodes[n].note(name);
                if self.nodes[n].bytes > NAMES {
                    self.nodes[n].again("too many keys wait for it");
                }
            }
            // All keys are still to come.
            None if self.nodes.is_empty() && !self.complete => {}
            None => {
                self.old = true;
                self.odd(name, Odd::Homeless);
            }
        }
    }
    fn odd(&mut self, name: Name, why: Odd) {
        self.mark = None;
        self.waits += (why != Odd::Refused) as usize;
        self.odd.insert(name, why);
        if self.waits > NAMES / NAME / 2 {
            self.all_again("too many keys have no server");
        }
    }
    fn forget(&mut self, name: &Name) {
        if !self.odd.is_empty()
            && let Some(why) = self.odd.remove(name)
        {
            self.waits -= (why != Odd::Refused) as usize;
        }
    }
    fn all_again(&mut self, why: &str) {
        if self.complete && self.nodes.is_empty() {
            log::note(&format!("{} needs all data: {why}", self.to));
        }
        self.nodes.iter_mut().for_each(|x| x.again(why));
        self.odd.clear();
        (self.waits, self.complete) = (0, false);
    }

    // ---- what others tell

    /// Asks for what is needed at this time.
    fn look(&mut self, now: u64) {
        if self.old && !self.asking && now >= self.ask {
            (self.asking, self.ask) = (true, now + 1000);
            let (all, to) = (self.first.clone(), self.tell.clone());
            let ask = move || {
                let r = takeover::reach(&all, &KNOWN).map(|x| x.1).map_err(|e| e.to_string());
                tell(&to, u64::MAX, News::Map(r));
            };
            drop(memory::thread("mirror-map", ask));
        }
        if !self.owned && now >= self.ask + 1000 {
            // Somebody may have emptied it.
            self.ask = now;
            self.nodes.iter().filter(|x| x.up).for_each(|x| x.line.ask(|w| w.again = true));
        }
        if self.waits > 0 && now >= self.look {
            self.look = now + 100;
            let homeless = !self.old;
            let ready = self.odd.iter().filter(|x| match x.1 {
                Odd::Homeless => homeless,
                Odd::Later(at) => *at <= now,
                Odd::Refused => false,
            });
            let ready: Vec<Name> = ready.map(|x| x.0.clone()).collect();
            ready.into_iter().for_each(|k| self.note(k));
        }
        for x in &mut self.nodes {
            let w = x.line.work.lock().unwrap();
            let held = x.held.iter().fold((0, 0), |n, b| (n.0 + b.bytes.len(), n.1 + b.list.len()));
            (x.ahead, x.open) = (w.next.bytes.len() + held.0, w.next.list.len() + w.busy + held.1);
            x.far = x.ahead + w.size;
        }
    }
    fn news(&mut self, now: u64) -> bool {
        NEWS.store(false, SeqCst);
        let mut did = false;
        while let Ok((id, news)) = self.news.try_recv() {
            did = true;
            if let News::Map(r) = news {
                self.asking = false;
                match r {
                    Ok(p) => self.mapped(p),
                    Err(e) => self.trouble(e),
                }
                continue;
            }
            // Whoever is not in the list any more had its keys taken away.
            let Some(n) = self.nodes.iter().position(|x| x.line.id == id) else { continue };
            self.told(n, news, now);
        }
        did
    }
    fn told(&mut self, n: usize, news: News, now: u64) {
        let x = &mut self.nodes[n];
        let host = x.name();
        if matches!(news, News::Down(..) | News::Refused(..) | News::Spoiled(_)) {
            // Something from before it goes again.
            self.mark = None;
        }
        match news {
            News::Up { turn, dbs, run, keys, few, garnet } => {
                let run = if run.is_empty() { "?".into() } else { run };
                if !x.run.is_empty() && x.run != run {
                    // It started again, and may have lost what it had answered.
                    x.again("it started again");
                    x.doubt = keys > 0;
                }
                (x.up, x.turn, x.dbs, x.keys, x.db, x.heard, x.run) = (true, turn, dbs, keys, 0, 0, run);
                (x.few, x.garnet) = (few, garnet);
                x.foreign.clear();
                self.trouble(String::new());
                self.names.1 = self.runs();
            }
            News::Down(why, lost) => {
                (x.up, self.asked) = (false, 0);
                let held = x.lost();
                if lost.all || held.all {
                    x.again("it was cut off while a database was emptied");
                }
                lost.names.into_iter().chain(held.names).for_each(|k| self.note(k));
                if !why.is_empty() {
                    self.trouble(format!("{host}: {why}"));
                }
                // Another one may have its slots by now.
                self.old |= self.slots.is_some();
            }
            News::Refused(sent, why) => {
                x.heard += 1;
                self.refused(n, sent, why, now);
            }
            News::Spoiled(names) => {
                x.heard += 1;
                names.into_iter().for_each(|k| self.note(k));
            }
            News::There(names) => self.there(n, names),
            News::Seen(r) => {
                (x.seen, x.doubt) = (None, false);
                if let Err(e) = r {
                    if x.copy == Copy::No {
                        (x.rest, self.twice) = (now + 1000, true);
                    } else {
                        x.again("nobody knows which keys it has");
                    }
                    self.trouble(format!("{host}: {e}"));
                }
            }
            News::Map(_) => {}
        }
    }
    /// Keys that a server has. Those that are not here go away.
    fn there(&mut self, n: usize, names: Vec<Name>) {
        if let Some(unread) = &self.nodes[n].seen {
            unread.fetch_sub(1, SeqCst);
        }
        let (s, ms, all) = (&srv().store, clock::now_ms(), names.len());
        s.epochs.enter(self.t.id);
        let here = |(db, k): &Name| s.db(*db).head(s, &s.key(k), ms, false).is_some();
        let gone: Vec<Name> = names.into_iter().filter(|k| !here(k)).collect();
        s.epochs.leave(self.t.id);
        if self.nodes[n].doubt && all > 9 {
            self.nodes[n].doubt = false;
            if gone.len() * 2 > all {
                let e =
                    format!("{} has other data than before: set mirror-overwrite if it may go", self.nodes[n].name());
                self.owned = srv().config.on("mirror-overwrite");
                if !self.owned {
                    self.trouble(e);
                    self.all_again("it has other data than before");
                }
            }
        }
        if matches!(self.nodes[n].copy, Copy::Lists | Copy::No) {
            gone.into_iter().for_each(|k| self.note(k));
        }
    }
    fn refused(&mut self, n: usize, sent: Sent, why: String, now: u64) {
        let (x, word) = (&mut self.nodes[n], why.split(' ').next().unwrap_or(""));
        let (host, form) = (x.name(), sent.form);
        if form == Some(PROOF) {
            // Whoever does not know the command, or does not allow it, has answered as well.
            let no = [
                "MOVED",
                "ASK",
                "TRYAGAIN",
                "LOADING",
                "BUSY",
                "CLUSTERDOWN",
                "MASTERDOWN",
                "READONLY",
                "MISCONF",
                "NOREPLICAS",
            ];
            if no.contains(&word) {
                (x.rest, self.asked) = (now + 100, 0);
                self.old |= self.slots.is_some();
                self.trouble(format!("{host}: {why}"));
            }
            return;
        }
        match word {
            "MOVED" => self.old = true,
            // The slot is on its way to another server, and its keys can wait for that.
            "ASK" | "TRYAGAIN" => {
                self.old = true;
                for k in sent.changed() {
                    self.forget(&k);
                    self.fresh.remove(&k);
                    self.odd(k, Odd::Later(now + 200));
                }
                return;
            }
            // These are no matter of the key.
            "LOADING" | "BUSY" | "CLUSTERDOWN" | "MASTERDOWN" | "READONLY" | "OOM" | "MISCONF" | "NOREPLICAS"
            | "NOAUTH" | "NOPERM" => {
                x.rest = now + 1000;
                self.old |= self.slots.is_some();
                self.trouble(format!("{host}: {why}"));
                if sent.names.is_empty() {
                    self.nodes[n].again("it did not empty a database");
                }
            }
            _ if sent.names.is_empty() => {
                if form.is_some_and(|f| f.name.starts_with("flush")) {
                    x.again("it did not empty a database");
                }
                // A library may be there already, or be gone. An older server has none, and then none has to go away.
                let none = why.contains("unknown command") && script::libraries().is_empty();
                if !none && !why.contains("already exists") && !why.contains("not found") {
                    self.trouble(format!("{host}: {why}"));
                }
            }
            _ => match form {
                Some(f) => *x.foreign.entry(f).or_default() += 1,
                None => {
                    let key = text::lossy(&sent.names[0].1);
                    self.trouble(format!("{host} does not take the key '{key}': {why}"));
                    return sent.changed().into_iter().for_each(|k| {
                        self.forget(&k);
                        self.odd(k, Odd::Refused);
                    });
                }
            },
        }
        sent.changed().into_iter().for_each(|k| self.note(k));
    }
    /// Another list of servers.
    fn mapped(&mut self, p: Option<Parts>) {
        let (slots, all) = p.map_or((None, self.first[..1].to_vec()), |p| (Some(p.slots), p.all));
        let had: Vec<_> = self.slots.take().unwrap_or_default();
        let had: Vec<_> = had.into_iter().map(|x| (x.0, x.1, self.nodes[x.2].line.to.clone())).collect();
        let first = self.nodes.is_empty();
        let mut old = std::mem::take(&mut self.nodes);
        for to in &all {
            let n = old.iter().position(|x| x.line.to == *to);
            let x = n.map(|n| old.swap_remove(n)).unwrap_or_else(|| {
                // A cluster hands the keys over to a new server with their slots, but no libraries.
                let mut x = self.connect(to.clone(), if first && !self.complete { Copy::Wanted } else { Copy::No });
                x.libraries = (!first || self.missed).then_some(x.loaded);
                x
            });
            self.nodes.push(x);
        }
        self.missed = false;
        let mut left: Vec<Name> = vec![];
        for mut x in old {
            x.line.ask(|w| w.end = true);
            // What it did not answer comes again: nobody reads its last message.
            let w = std::mem::take(&mut x.line.work.lock().unwrap().next);
            left.extend(x.lost().names.into_iter().chain(x.noted).chain(w.lost().names));
        }
        // Names that are noted for a server that has their slot no more.
        for x in &mut self.nodes {
            left.extend(std::mem::take(&mut x.noted));
            x.bytes = 0;
        }
        (self.slots, self.old, self.asked) = (slots, false, 0);
        let parts = self.slots.iter().flatten().map(|x| (x.0, x.1, all[x.2].clone()));
        *MAP.lock().unwrap() = parts.collect();
        // A primary that is gone may not have told its replica about the last changes that it had answered.
        for (from, to, n) in self.slots.clone().unwrap_or_default() {
            if had.iter().any(|x| x.0 <= to && from <= x.1 && !all.contains(&x.2)) {
                self.nodes[n].again("another server lost its slots");
            }
        }
        let homeless = self.odd.iter().filter(|x| *x.1 == Odd::Homeless).map(|x| x.0.clone());
        left.extend(homeless.collect::<Vec<_>>());
        left.into_iter().for_each(|k| self.note(k));
        (self.complete, self.mark, self.names.1) = (false, None, self.runs());
    }
    /// A short name for the servers there, which is another one when one of them starts again. None: one does not tell in
    /// which run it is, or did not answer yet.
    fn runs(&self) -> Option<u64> {
        let mut l: Vec<&str> = self.nodes.iter().map(|x| &x.run[..]).collect();
        l.sort();
        (l.first().is_some_and(|r| r.len() > 1)).then(|| short(&l.join(" ")))
    }
    fn goes_now(&self) -> bool {
        let safe = safe();
        self.nodes.iter().any(|x| x.goes_now(safe))
    }
    fn connect(&mut self, to: Address, copy: Copy) -> Node {
        self.next += 1;
        let line = Arc::new(Line {
            id: self.next,
            to,
            sign: self.sign.clone(),
            tell: self.tell.clone(),
            work: Default::default(),
            bell: Condvar::new(),
        });
        let l = line.clone();
        drop(memory::thread("mirror-to", move || l.run()));
        Node {
            line,
            up: false,
            turn: 0,
            run: String::new(),
            keys: 0,
            dbs: 1,
            copy,
            doubt: false,
            few: false,
            garnet: false,
            noted: BTreeSet::new(),
            last: None,
            bytes: 0,
            turns: 0,
            libraries: None,
            loaded: self.loaded,
            out: Batch::default(),
            db: 0,
            sent: 0,
            held: VecDeque::new(),
            step: Step::Answer(0),
            ahead: 0,
            open: 0,
            far: 0,
            rest: 0,
            heard: 0,
            foreign: HashMap::new(),
            seen: None,
        }
    }

    // ---- the stream

    /// Takes the next part of the stream. None: it goes on at another place, with other data.
    fn read(&mut self, now: u64) -> Option<bool> {
        let sv = srv();
        // Nobody can start it at another place during a turn.
        sv.store.epochs.enter(self.t.id);
        let same = self.reader.at() == self.read;
        let (end, done) = (sv.feed.position(), lasting());
        if same {
            // What is on its way into the stream lies between its end and the place where all of it is there.
            let to = done.clamp(self.read, self.read + CHUNK as u64);
            sv.feed.pieces(self.read, to).for_each(|p| self.b.extend_from_slice(p));
            self.read = to;
        }
        sv.store.epochs.leave(self.t.id);
        if !same {
            return None;
        }
        if done.saturating_sub(self.read) > FAR {
            self.jump();
            return Some(true);
        }
        let (b, mut at, mut places) = (std::mem::take(&mut self.b), 0, vec![]);
        let from = self.read - b.len() as u64;
        let lim = Limits { bulk: u32::MAX as usize, line: 64 << 10, trusted: true };
        loop {
            places.clear();
            self.at = from + at as u64;
            let Parsed::Done(end) = parse(&b, at, &mut places, &lim) else { break };
            let a: Vec<&[u8]> = places.iter().map(|p| &b[p.0 as usize..p.1 as usize]).collect();
            if !a.is_empty() {
                self.one(&a, &b[at..end], now);
            }
            at = end;
        }
        self.b = b;
        self.b.drain(..at);
        while self.order.front().is_some_and(|x| x.0 <= self.at) {
            let (place, name) = self.order.pop_front().unwrap();
            if self.fresh.get(&name) == Some(&place) {
                self.fresh.remove(&name);
            }
        }
        if self.at >= self.soon.0 {
            (self.since, self.soon) = (self.soon.1, (end, now));
        }
        self.no_longer_ending();
        Some(at > 0)
    }
    /// Too much comes to look at each command. All keys go there again, from the changes on that come now.
    fn jump(&mut self) {
        let sv = srv();
        let _alone = sv.store.epochs.stop_world(self.t.id);
        sv.feed.name_db();
        self.read = sv.feed.position();
        (self.at, self.since, self.soon) = (self.read, clock::mono_ms(), (self.read, clock::mono_ms()));
        self.b.clear();
        self.fresh.clear();
        self.order.clear();
        COMING.lock().unwrap().clear();
        self.all_again("more changed than it can take");
    }
    /// Forgets keys whose time is over, when all commands were read that ran before that.
    fn no_longer_ending(&mut self) {
        if ENDINGS.load(SeqCst) == 0 {
            return;
        }
        match self.ending {
            None => {
                let time = clock::now_ms();
                self.ending = Some((srv().feed.position(), time));
            }
            Some((at, time)) if self.at >= at => {
                let mut l = ENDING.lock().unwrap();
                l.retain(|_, end| *end + LAST >= time);
                ENDINGS.store(l.len(), SeqCst);
                self.ending = None;
            }
            Some(_) => {}
        }
    }
    /// One command of the stream.
    fn one(&mut self, a: Args, raw: &[u8], now: u64) {
        let Some(cmd) = srv().table.find(a[0]) else { return };
        let name = cmd.real();
        // The last leader may have sent this one already.
        let again = self.at < self.sure;
        match name {
            "select" => self.db = a.get(1).and_then(|n| text::int(n)).unwrap_or(0) as usize,
            "flushall" => self.flushed(None, name, a.len(), raw),
            "flushdb" => self.flushed(Some(self.db), name, a.len(), raw),
            "swapdb" => self.all_again("databases changed their places"),
            "function" => {
                self.missed = self.nodes.is_empty();
                let form = Form { name, args: a.len(), careful: false };
                for x in &mut self.nodes {
                    let goes = self.open && x.ready(now);
                    if goes {
                        let sent = Sent { names: vec![], writes: 0, answers: 1, form: Some(form) };
                        x.put(0, sent, raw, &[raw.len()], self.since);
                        x.loaded = true;
                    }
                    if again || !goes {
                        x.libraries = Some(x.loaded);
                    }
                }
            }
            "ping" if again && a.get(1).is_some_and(|w| w.starts_with(COPIES)) => {
                self.all_again("nobody knows how far the last copy came")
            }
            _ if cmd.subs.is_empty() => self.pass(cmd, a, raw, now),
            _ => {
                if let Some(cmd) = a.get(1).and_then(|n| srv().table.sub(cmd, n)) {
                    self.pass(cmd, a, raw, now);
                }
            }
        }
    }
    fn pass(&mut self, cmd: &'static Command, a: Args, raw: &[u8], now: u64) {
        let mut places: Vec<Place> = vec![];
        if cmd.keys(a, &mut places).is_err() || places.is_empty() {
            return;
        }
        let part = |w: bool| places.iter().filter(move |p| p.write == w).map(|p| (self.db, a[p.at].to_vec()));
        let mut names: Vec<Name> = part(true).collect();
        if cmd.has(flag::OTHER_DB)
            && let Some((n, k)) = cmd::keys::other_db(cmd, a)
        {
            names.push((n, k.to_vec()));
        }
        let writes = names.len();
        names.extend(part(false));
        if writes == 0 {
            return;
        }
        if cmd.real() == "restore" && COMING.lock().unwrap().remove(&names[0]) {
            return;
        }
        let covered = |k: &Name| self.fresh.get(k).is_some_and(|p| *p > self.at);
        let ahead = !self.fresh.is_empty() && names.iter().any(covered);
        if !ahead && self.at >= self.sure && self.goes(cmd, &names, now) && !self.differs(cmd, a, &names[0]) {
            let extends = matches!(cmd.real(), "pexpireat" | "persist" | "expire" | "pexpire" | "expireat");
            let careful = extends || names.len() > 1 && places.iter().any(|p| p.read);
            let form = Form { name: &cmd.name, args: a.len(), careful };
            let n = self.place(&names[0]).unwrap();
            let x = &mut self.nodes[n];
            if x.foreign.get(&form).is_none_or(|n| *n < 3) {
                let sent = Sent { names, writes, answers: 1, form: Some(form) };
                return x.put(self.db, sent, raw, &[raw.len()], self.since);
            }
        }
        names.truncate(writes);
        if ahead {
            names.retain(|k| self.fresh.get(k).is_none_or(|p| *p <= self.at));
        }
        names.into_iter().for_each(|k| self.note(k));
    }
    /// Whether a command does there what it did here.
    fn goes(&self, cmd: &Command, names: &[Name], now: u64) -> bool {
        let Some(n) = self.place(&names[0]).filter(|_| self.open) else { return false };
        let x = &self.nodes[n];
        let home = slot(&names[0].1);
        x.ready(now)
            && !x.doubt
            && x.ahead + x.out.bytes.len() < WINDOW
            && names.iter().all(|k| self.settled(x, k))
            && (self.slots.is_none() || names[1..].iter().all(|k| slot(&k.1) == home))
            && names.iter().all(|k| k.0 < x.dbs && !x.noted.contains(k))
            && (self.odd.is_empty() || !names.iter().any(|k| self.odd.contains_key(k)))
            // Kvrocks adds to the list that is there already.
            && !cmd.has(flag::SORT)
            // The field may be gone there already.
            && !matches!(cmd.real(), "hpersist" | "hpexpireat")
            && !(ENDINGS.load(SeqCst) > 0 && {
                let l = ENDING.lock().unwrap();
                names.iter().any(|k| l.contains_key(k))
            })
    }
    /// Whether the value has to go whole, because the server there may make something else of the command.
    fn differs(&self, cmd: &Command, a: Args, name: &Name) -> bool {
        let garnet = self.place(name).is_some_and(|n| self.nodes[n].garnet);
        match cmd.real() {
            "set" => cmd::hll::is_one(a[2]),
            // Behind the end of a value Garnet shows what was in its memory before. Its map has other cells.
            "setrange" | "geosearchstore" | "georadius" | "georadiusbymember" => garnet,
            "zadd" | "zincrby" => garnet && garnet::is_named(&name.1) == Some(true),
            _ => false,
        }
    }
    /// Everything went away, or one database.
    fn flushed(&mut self, db: Option<usize>, name: &'static str, args: usize, raw: &[u8]) {
        if self.complete && self.nodes.is_empty() {
            // Nobody is there yet who could hear of it.
            return self.all_again("a database was emptied");
        }
        let hit = |k: &Name| db.is_none_or(|d| d == k.0);
        // These were read after it.
        let again = self.fresh.iter().filter(|(k, at)| hit(k) && **at > self.at).map(|x| x.0.clone());
        let again: Vec<Name> = again.collect();
        self.odd.retain(|k, _| !hit(k));
        self.waits = self.odd.values().filter(|x| **x != Odd::Refused).count();
        let now = clock::mono_ms();
        for x in &mut self.nodes {
            if x.copy == Copy::Wanted || db.is_some_and(|d| d >= x.dbs && x.up) {
                continue;
            }
            x.noted.retain(|k| !hit(k));
            x.bytes = x.noted.iter().map(|k| k.1.len() + NAME).sum();
            if self.open && x.ready(now) {
                let form = Form { name, args, careful: false };
                let sent = Sent { names: vec![], writes: 0, answers: 1, form: Some(form) };
                x.put(db.unwrap_or(0), sent, raw, &[raw.len()], self.since);
            } else {
                x.again("a database was emptied");
            }
        }
        again.into_iter().for_each(|k| self.note(k));
    }

    // ---- whole values

    /// Makes the values of noted keys ready for a server.
    fn send(&mut self, n: usize, now: u64) -> bool {
        let mut did = false;
        while self.nodes[n].ready(now)
            && !self.nodes[n].doubt
            && self.nodes[n].ahead + self.nodes[n].out.bytes.len() < AHEAD
            && let Some(name) = self.nodes[n].next()
        {
            did = true;
            if name.0 < self.nodes[n].dbs {
                self.whole(n, name);
            } else {
                let e = format!("{} has {} databases only", self.nodes[n].name(), self.nodes[n].dbs);
                self.trouble(e);
                self.odd(name, Odd::Refused);
            }
        }
        did
    }
    fn whole(&mut self, n: usize, name: Name) {
        let (b, at) = self.value(&name, self.nodes[n].few, self.nodes[n].garnet);
        if at > self.at {
            self.fresh.insert(name.clone(), at);
            self.order.push_back((at, name.clone()));
        }
        let b = match b {
            Ok(b) => b,
            Err(e) => {
                self.trouble(format!("'{}' does not go to {}: {e}", text::lossy(&name.1), self.nodes[n].name()));
                return self.odd(name, Odd::Refused);
            }
        };
        let ends = ends(&b);
        let sent = Sent { names: vec![name], writes: 1, answers: ends.len() as u32, form: None };
        let (db, x) = (sent.names[0].0, &mut self.nodes[n]);
        x.put(db, sent, &b, &ends, self.since);
        x.out.needs = x.out.needs.max(at);
    }
    /// The commands that make a key there what it is here, and the place in the stream from which on more follows.
    fn value(&mut self, (db, key): &Name, few: bool, garnet: bool) -> (Result<Vec<u8>, String>, u64) {
        let words = |exp: u64, v: View| {
            let l = garnet::leave(key, &v, garnet)?;
            Ok(rewrite::whole(key, exp, l.text.as_deref().map_or(v, View::Str), few, l.geo))
        };
        let (sv, ms) = (srv(), clock::now_ms());
        let s = &sv.store;
        s.epochs.enter(self.t.id);
        let (d, k, mut tmp) = (s.db(*db), s.key(key), vec![]);
        let g = d.seg(k.h);
        g.lock_shared();
        // Whoever changes the key tells the stream before it lets go of the lock.
        let at = sv.feed.position();
        let rec = d.find(s, &k).map(|h| h.rec).filter(|r| !r.expired(ms));
        let hold = rec.as_ref().and_then(|r| d.hold(r));
        let b = match (&rec, &hold) {
            (None, _) => {
                g.unlock_shared();
                let mut b = vec![];
                encode(&mut b, &[b"UNLINK", key]);
                Ok(b)
            }
            (Some(r), None) => {
                let b = words(r.exp, r.small(&mut tmp));
                g.unlock_shared();
                b
            }
            (Some(r), Some(_)) => {
                let (kind, heap, exp) = (r.kind(), r.heap(), r.exp);
                g.unlock_shared();
                // SAFETY: the hold keeps the value alive, and nobody changes one that somebody else holds.
                words(exp, unsafe { View::large(kind, heap, &mut tmp) })
            }
        };
        s.epochs.leave(self.t.id);
        if let Some(v) = hold {
            s.let_loose(v);
        }
        (b, at)
    }
    /// One step of a copy of everything.
    fn walk(&mut self) -> bool {
        let sv = srv();
        let Some(mut w) = self.walk.take() else { return self.begin_walk() };
        let mine = |x: &Node| x.copy == Copy::Runs && w.ids.contains(&x.line.id);
        // What the stream said before that has to be read first.
        if self.at < w.at || self.nodes.iter().any(|x| mine(x) && x.noted.len() >= LISTED) {
            self.walk = Some(w);
            return false;
        }
        w.settled = w.next;
        let (db, cursor) = w.next;
        if db == sv.store.dbs() {
            for x in self.nodes.iter_mut().filter(|x| mine(x)) {
                x.copy = Copy::No;
                log::note(&format!("{} has all data", x.name()));
            }
            self.twice = self.nodes.len() > 1;
            return true;
        }
        let (mut l, mut next): (Vec<Name>, _) = (vec![], 0);
        sv.store.epochs.enter(self.t.id);
        if let Some(d) = sv.store.db_if(db) {
            next = d.scan(&sv.store, cursor, 1000, |r| {
                let mut k = vec![];
                r.put_key(&mut k);
                l.push((db, k));
            });
        }
        sv.store.epochs.leave(self.t.id);
        w.at = sv.feed.position();
        w.next = (db + (next == 0) as usize, next);
        w.seen += l.len() as u64;
        l.retain(|k| self.place(k).is_some_and(|n| mine(&self.nodes[n])));
        l.into_iter().for_each(|k| self.note(k));
        self.walk = Some(w);
        true
    }
    /// Whether a server has a key as it was here at this place of the stream. While a copy runs that is known for those
    /// that the walk has passed: a list that is empty here since then may have more entries there.
    fn settled(&self, x: &Node, (db, key): &Name) -> bool {
        let s = &srv().store;
        match &self.walk {
            _ if x.copy == Copy::No => true,
            Some(w) if x.copy == Copy::Runs && w.ids.contains(&x.line.id) => {
                let (at, cursor) = w.settled;
                *db < at || *db == at && s.passed(cursor, s.key(key).h)
            }
            _ => false,
        }
    }
    /// Asks servers that need everything for what they have, and begins to copy to those that told it.
    fn begin_walk(&mut self) -> bool {
        let now = clock::mono_ms();
        // What was sent before has to be done there, or its keys would come after the list.
        let ready = |x: &Node| {
            x.copy == Copy::Wanted && x.up && now >= x.rest && x.seen.is_none() && x.open == 0 && x.out.list.is_empty()
        };
        if srv().group.on() && self.nodes.iter().any(ready) {
            // The next leader has to know of this copy when anything of it can be there: what it holds is newer than this.
            self.tell();
            let mut b = vec![];
            encode(&mut b, &[b"PING", &[COPIES, format!("{:x}", self.names.0).as_bytes()].concat()]);
            if repl::say(self.t.id, &b).is_none() {
                return false;
            }
        }
        for x in self.nodes.iter_mut().filter(|x| ready(x)) {
            x.copy = Copy::Lists;
            x.libraries.get_or_insert(x.loaded);
            x.tells();
        }
        let mut ids = vec![];
        for x in self.nodes.iter_mut().filter(|x| x.copy == Copy::Lists && x.seen.is_none()) {
            x.copy = Copy::Runs;
            ids.push(x.line.id);
            log::note(&format!("All data goes to {}", x.name()));
        }
        if ids.is_empty() {
            let quiet = |x: &Node| x.copy == Copy::No && x.up && x.seen.is_none() && now >= x.rest;
            let again = self.twice && self.nodes.iter().all(quiet);
            if again {
                self.twice = false;
                self.nodes.iter_mut().for_each(Node::tells);
            }
            return again;
        }
        self.walk = Some(Walk { ids, next: (0, 0), at: 0, settled: (0, 0), seen: 0 });
        true
    }

    // ---- at the end of each round

    fn libraries(&mut self, now: u64) {
        for x in self.nodes.iter_mut().filter(|x| self.open && x.ready(now)) {
            let Some(anew) = x.libraries.take() else { continue };
            let all = script::libraries();
            x.loaded |= !all.is_empty();
            let load = all.iter().map(|code| vec![&b"FUNCTION"[..], b"LOAD", b"REPLACE", code]);
            for a in anew.then(|| vec![&b"FUNCTION"[..], b"FLUSH"]).into_iter().chain(load) {
                let mut b = vec![];
                encode(&mut b, &a);
                let form = Some(Form { name: "function", args: a.len(), careful: false });
                x.put(0, Sent { names: vec![], writes: 0, answers: 1, form }, &b, &[b.len()], self.since);
            }
        }
    }
    /// The data goes back only to servers that take writes now: one may be gone, be a replica meanwhile, or have a full
    /// disk. So each one gets a write that changes nothing.
    fn prove(&mut self, now: u64) {
        let asked = ASKED.load(SeqCst);
        if self.asked == asked || !self.open || !self.nodes.iter().all(|x| x.ready(now)) {
            return;
        }
        self.asked = asked;
        for (n, x) in self.nodes.iter_mut().enumerate() {
            let its = |k: &String| match &self.slots {
                None => true,
                Some(l) => l.iter().any(|p| p.2 == n && (p.0..=p.1).contains(&slot(k.as_bytes()))),
            };
            // One without slots has nothing to take.
            let Some(key) = (0..1 << 20).map(|i| format!("densor:{i}")).find(its) else { continue };
            let mut b = vec![];
            encode(&mut b, &[b"LTRIM", key.as_bytes(), b"0", b"-1"]);
            let sent = Sent { names: vec![], writes: 0, answers: 1, form: Some(PROOF) };
            x.put(x.db, sent, &b, &[b.len()], self.since);
        }
    }
    fn hand_over(&mut self) {
        let safe = safe();
        for n in 0..self.nodes.len() {
            let x = &mut self.nodes[n];
            if !x.out.list.is_empty() {
                let out = std::mem::take(&mut x.out);
                x.open += out.list.len();
                x.held.push_back(out);
            }
            if !x.goes_now(safe) {
                continue;
            }
            let mut w = x.line.work.lock().unwrap();
            if w.turn == x.turn && x.up {
                while x.goes_now(safe) {
                    w.next.add(x.held.pop_front().unwrap());
                }
                drop(w);
                x.line.bell.notify_all();
            } else {
                // The connection is another one meanwhile.
                drop(w);
                self.mark = None;
                let lost = x.lost();
                if lost.all {
                    x.again("it was cut off while a database was emptied");
                }
                lost.names.into_iter().for_each(|k| self.note(k));
            }
        }
    }
    /// In a group: finds out up to which place of the stream every server there has everything, and tells the others. What
    /// goes there after a mark was set is about keys that change behind it. So the next leader makes up for all that did
    /// not arrive, or only half, when it sends the keys again that changed behind the last mark that was reached.
    fn mark(&mut self) {
        let sv = srv();
        if !sv.group.on() || self.heir.is_some() || self.left.is_some() || !self.nodes.iter().all(|x| x.up) {
            return;
        }
        let copied = self.nodes.iter().all(|x| x.copy == Copy::No && x.seen.is_none());
        if !self.owned || self.nodes.is_empty() || !copied || self.twice {
            (self.have, self.mark) = (None, None);
        } else if self.mark.is_none() || self.nodes.iter_mut().fold(true, |all, x| x.is_through() && all) {
            self.have = self.mark.or(self.have);
            // A key that was refused comes again with the next leader, which has to know about it.
            self.mark = self.odd.is_empty().then_some((self.at, self.db)).filter(|m| self.have != Some(*m));
            self.nodes.iter_mut().for_each(|x| x.step = Step::Turn(x.turns + 2));
        }
        self.tell();
    }
    /// The word for the others.
    fn tell(&self) {
        let new = self.owned.then(|| {
            let (at, db) = self.have.map_or((self.at, None), |(at, db)| (at, Some(db)));
            Word { to: self.names.0, there: self.names.1.unwrap_or(0), at, db: db.filter(|_| self.names.1.is_some()) }
        });
        let mut w = WORD.lock().unwrap();
        // The next leader tells it otherwise.
        if self.may_still() && !srv().has(gate::REPLICA | gate::AWAY) {
            *w = new;
        }
    }
    fn show(&mut self) {
        let all = |f: fn(&Node) -> bool| self.nodes.iter().all(f);
        let copied = !self.twice && all(|x| x.copy == Copy::No && x.seen.is_none());
        let state = match () {
            _ if self.moves => "waiting",
            _ if self.nodes.is_empty() || !all(|x| x.up) => "connecting",
            _ if !self.owned => "refused",
            _ if !copied => "copying",
            _ => "following",
        };
        let rest = match &self.walk {
            _ if copied => 0,
            None if all(|x| x.copy == Copy::No) => 1,
            w => srv().store.keys().saturating_sub(w.as_ref().map_or(0, |w| w.seen)).max(1),
        };
        let mut s = SHOWN.lock().unwrap();
        s.state = state;
        s.waiting = rest + self.waits as u64 + self.nodes.iter().map(|x| (x.noted.len() + x.open) as u64).sum::<u64>();
        s.refused = (self.odd.len() - self.waits) as u64;
        s.trouble.clone_from(&self.trouble);
        (s.at, s.asked) = (Some(self.read), self.asked);
        // Nobody knows how large the keys are that go whole.
        s.far = self.nodes.iter().map(|x| (x.far + x.out.bytes.len() + (x.noted.len() << 10)) as u64).sum();
        if state == "following" && s.waiting == 0 {
            self.logged.clear();
        }
    }
}
/// Where each command ends.
fn ends(b: &[u8]) -> Vec<usize> {
    let lim = Limits { bulk: u32::MAX as usize, line: 64 << 10, trusted: true };
    let (mut o, mut at, mut places) = (vec![], 0, vec![]);
    while let Parsed::Done(end) = parse(b, at, &mut places, &lim) {
        places.clear();
        o.push(end);
        at = end;
    }
    o
}
