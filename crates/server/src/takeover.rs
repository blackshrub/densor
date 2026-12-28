//! Takes over the data of another server that lets nobody follow it, of a cluster, or of Memcached servers. Clients come here at once: a key that is not here yet
//! is fetched when a command needs it, and all others come in the background. A key is settled when it is here, expired
//! or not, or when a mark says that there is nothing to fetch: it does not exist there, or it was here and left.
use crate::client::{Client, state};
use crate::command::{Command, Place, flag};
use crate::exec::{self, Args, Thread};
use crate::memcached_pool::{self, Listed, Pool};
use crate::migrate::{self, Answer, Wire};
use crate::net::Mail;
use crate::resp::encode;
use crate::server::{gate, helper, srv};
use crate::{clock, cmd, evict, garnet, log, memory, pieces, save, text};
use densor_store::db::slot;
use std::collections::{BTreeSet, HashMap, VecDeque};
use std::io::{Error, ErrorKind};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering::*};
use std::sync::{Condvar, LazyLock, Mutex};
use std::time::{Duration, Instant};

/// Keys that clients wait for and that are asked for together.
const BATCH: usize = 128;
/// So many milliseconds a key is not asked for again after the other server refused to give it.
const PAUSE: u64 = 1000;
/// Keys of the background copy that are asked for together at most, and about how many bytes these may have: the other
/// server makes all of them before it serves somebody else.
const PART: usize = 500;
const BYTES: usize = 1 << 20;
/// Taken as the size of a key when the other server does not tell it.
const UNKNOWN: usize = BYTES / 64;

/// Number of the database, and key.
type Name = (usize, Vec<u8>);
struct Order {
    since: u64,
    /// It is on its way, or waits for that.
    open: bool,
    workers: Vec<usize>,
    error: Option<String>,
}
#[derive(Default)]
struct Orders {
    all: HashMap<Name, Order>,
    next: VecDeque<Name>,
}
static ORDERS: LazyLock<Mutex<Orders>> = LazyLock::new(Default::default);
static BELL: Condvar = Condvar::new();
static STATE: Mutex<&str> = Mutex::new("connecting");
static KEYS: AtomicU64 = AtomicU64::new(0);
/// Keys that did not come when all were gone through the last time.
static REFUSED: AtomicU64 = AtomicU64::new(0);
/// What was last in the way of the copy. Empty when all data is here.
static TROUBLE: Mutex<String> = Mutex::new(String::new());
/// Keys that came before anybody knew their end, with the one that they have until then.
static SOUGHT: LazyLock<Mutex<HashMap<Name, u64>>> = LazyLock::new(Default::default);
/// That is so many milliseconds away.
const HOUR: u64 = 3_600_000;
/// A key that the background copy found.
struct Find {
    name: Name,
    /// About so many bytes there.
    size: usize,
    /// Its end, when only the list has it.
    end: Option<u64>,
}
/// What the background copy found and did not bring yet.
#[derive(Default)]
struct Rest {
    keys: VecDeque<Find>,
    /// So many more are on their way.
    busy: usize,
    /// So many did not come, and why the first one of them did not.
    refused: u64,
    bad: Option<String>,
}
static REST: LazyLock<Mutex<Rest>> = LazyLock::new(Default::default);
static MOVED: Condvar = Condvar::new();

pub type Address = (String, u16);
struct Source {
    /// Memcached servers. Otherwise more than one are parts of the same cluster.
    pool: bool,
    all: Vec<Address>,
}
/// The connections of one thread.
enum Link {
    One(Wire),
    Cluster(Parts),
    Pool(Pool),
}
/// The servers of a cluster and the slots of each, as one of them tells it.
pub struct Parts {
    /// First and last slot, and the place of their primary in `all`.
    pub slots: Vec<(u16, u16, usize)>,
    pub all: Vec<Address>,
    known: Known,
    wires: Vec<Option<Wire>>,
    /// They have no other database than 0.
    one: bool,
    /// One of them did not answer, or a slot is somewhere else: ask again who has which.
    old: bool,
}
/// The servers of the cluster, the one that answered last first. Any of them can tell the way to the others.
static KNOWN: Mutex<Vec<Address>> = Mutex::new(vec![]);
type Known = &'static Mutex<Vec<Address>>;
const PAUSE_WRITES: &str = "takeover-pause-writes";
/// Whether the writes there wait, or why not.
static HELD: Mutex<Result<(), (ErrorKind, String)>> = Mutex::new(Err((ErrorKind::TimedOut, String::new())));
/// Gets the place of a key in the list, what was wrong with it, and whether more is here already.
type Done<'a> = &'a mut dyn FnMut(usize, Option<String>, bool);
fn source() -> Result<Option<Source>, String> {
    let v = srv().config.text("takeover");
    if v.is_empty() {
        return Ok(None);
    }
    let pool = v.strip_prefix("memcached://");
    match (pool.is_some(), addresses(pool.unwrap_or(&v).trim_end_matches('/'))) {
        (pool, Some(all)) => Ok(Some(Source { pool, all })),
        _ => {
            Err("it has the form HOST:PORT, HOST:PORT,HOST:PORT for a cluster or memcached://HOST:PORT,HOST:PORT"
                .into())
        }
    }
}
/// HOST:PORT, one or several with a comma in between.
pub fn addresses(v: &str) -> Option<Vec<Address>> {
    let one = |x: &str| {
        let (host, port) = x.trim().rsplit_once(':')?;
        let host = host.trim_start_matches('[').trim_end_matches(']');
        let port = port.parse().ok().filter(|p| *p != 0)?;
        (!host.is_empty()).then(|| (host.to_string(), port))
    };
    v.split(',').map(one).collect()
}
/// Everything came.
pub fn complete() -> bool {
    *STATE.lock().unwrap() == "done"
}
pub fn at_start() -> Result<(), String> {
    let c = &srv().config;
    let follows = c.text("replicaof");
    match source()? {
        None => Ok(()),
        Some(_) if !follows.is_empty() && !follows.eq_ignore_ascii_case("no one") => {
            Err("it cannot be used together with replicaof".into())
        }
        Some(s) if s.pool && c.on(PAUSE_WRITES) => {
            Err(format!("Memcached has no command for {PAUSE_WRITES}, so stop what writes there first"))
        }
        Some(_) => Ok(()),
    }
}
/// What was on the disk is loaded, and no client was served yet.
pub fn start() -> Result<(), String> {
    let sv = srv();
    if source()?.is_none() {
        return Ok(());
    }
    if sv.store.keys() > 0 {
        // Keys that were removed here would come back.
        return Err("there is data here already. Remove the setting when all data has moved, or start with an empty \
                    folder"
            .into());
    }
    log::note(&format!("The data of {} moves here", sv.config.text("takeover")));
    sv.store.marks.start();
    sv.gate(gate::TAKEOVER, true);
    drop(memory::thread("hold", hold));
    drop(memory::thread("fetch", fetch));
    drop(memory::thread("fill", fill));
    (0..helper::GROUP - helper::BRING).for_each(|n| drop(memory::thread("bring", move || carry(n))));
    Ok(())
}
/// State, number of keys that came and of those that do not, and what was last in the way.
pub fn info() -> Option<(&'static str, [u64; 2], String)> {
    source().ok()??;
    let keys = [KEYS.load(Relaxed), REFUSED.load(Relaxed)];
    Some((*STATE.lock().unwrap(), keys, TROUBLE.lock().unwrap().clone()))
}
/// The log tells it once, not at every new try.
pub fn trouble(what: &str, e: String) {
    let mut last = TROUBLE.lock().unwrap();
    if *last != e && srv().store.marks.on() {
        log::warn(&format!("{what}: {e}"));
        *last = e;
    }
}
/// A client removes everything, or one database. Nothing of that comes back.
pub fn emptied(one: Option<usize>) {
    if one.is_none() {
        SINGLE.store(false, Relaxed);
    }
    match one {
        _ if !srv().has(gate::TAKEOVER) => {}
        None => finish("cut_off"),
        Some(n) => srv().store.marks.close(n),
    }
}
/// Another state, unless the mode ended meanwhile.
fn to(state: &'static str) {
    let mut s = STATE.lock().unwrap();
    if srv().store.marks.on() {
        *s = state;
    }
}
fn finish(state: &'static str) {
    let (sv, mut s) = (srv(), STATE.lock().unwrap());
    if !sv.store.marks.on() {
        return;
    }
    *s = state;
    sv.gate(gate::TAKEOVER, false);
    sv.store.marks.stop();
    drop(s);
    TROUBLE.lock().unwrap().clear();
    REFUSED.store(0, Relaxed);
    *ORDERS.lock().unwrap() = Orders::default();
    BELL.notify_all();
    REST.lock().unwrap().keys.clear();
    MOVED.notify_all();
    sv.mail[..sv.workers].iter().for_each(|m| m.put(Mail::Resume));
}

// ---- commands

/// `held`: this thread has the lock of the key. The look at the key comes before the one at the marks.
fn settled(db: usize, key: &[u8], held: bool) -> bool {
    let s = &srv().store;
    db >= s.dbs() || s.db(db).head(s, &s.key(key), 0, held).is_some() || s.marks.has(db, key)
}
/// The same for a request that runs in the middle of another one, whose locks it must not wait for. None: nobody can
/// tell now.
fn settled_now(t: &Thread, db: usize, key: &[u8]) -> Option<bool> {
    let s = &srv().store;
    if !t.open || db >= s.dbs() {
        return Some(settled(db, key, false));
    }
    let g = s.db(db).seg(s.key(key).h);
    g.try_lock_shared().then(|| {
        let r = settled(db, key, true);
        g.unlock_shared();
        r
    })
}
/// The keys whose old value a command needs.
fn needs(c: &Command, a: Args, db: usize, l: &mut Vec<Name>) -> Result<(), String> {
    let (is, name) = (cmd::is, c.name.as_str());
    let is_new = |w: &&[u8]| !matches!(w.first(), Some(b'C' | b'I' | b'M')) || w.eq_ignore_ascii_case(b"ms");
    let whole = match name {
        "mc.store" => a[2] == b"set",
        "mc.ms" => a.len() > 2 && a[3..].iter().all(is_new),
        "mset" | "setex" | "psetex" => true,
        "set" => a.len() > 2 && a[3..].iter().step_by(2).all(|x| is(x, "ex") || is(x, "px")),
        _ => false,
    };
    let mut p: Vec<Place> = vec![];
    if whole || c.keys(a, &mut p).is_err() {
        return Ok(());
    }
    let far = |w: &[&[u8]]| (is(w[0], "by") || is(w[0], "get")) && w[1].contains(&b'*');
    if c.has(flag::SORT) && a.windows(2).skip(2).any(far) {
        return Err("ERR SORT with keys from a pattern is not allowed while data comes from another server".into());
    }
    l.extend(p.iter().map(|p| (db, a[p.at].to_vec())));
    let to = match name {
        "move" => a.get(2).map(|n| (1, *n)),
        "copy" => a.windows(2).skip(3).find(|w| is(w[0], "db")).map(|w| (2, w[1])),
        _ => None,
    };
    if let Some((at, n)) = to
        && let Some(n) = text::int(n)
    {
        l.push((n as usize, a[at].to_vec()));
    }
    Ok(())
}
/// Whether a command can run now. False: this worker is told when it is worth another try, or sees that itself.
pub fn ready(t: &Thread, me: &mut Client, c: &Command, a: Args) -> Result<bool, String> {
    let (mut l, mut db, mut script) = (vec![], me.db, c.has(flag::SCRIPT));
    needs(c, a, db, &mut l)?;
    if c.has(flag::EXEC) {
        for q in me.multi.iter().flat_map(|m| &m.queue) {
            let a: Vec<&[u8]> = q.args.iter().map(|x| &x[..]).collect();
            needs(q.cmd, &a, db, &mut l)?;
            script |= q.cmd.has(flag::SCRIPT);
            if q.cmd.name == "select" {
                db = text::int(a[1]).and_then(|n| cmd::keys::selected(me, n)).unwrap_or(db);
            }
        }
    }
    let marks = &srv().store.marks;
    // One look at each key: between two looks another thread may bring it.
    let (mut here, mut there): (Vec<Name>, Vec<Name>) = Default::default();
    for x in l {
        match settled_now(t, x.0, &x.1) {
            Some(true) => here.push(x),
            Some(false) => there.push(x),
            None => {
                me.flags |= state::LATER;
                return Ok(false);
            }
        }
    }
    if there.is_empty() {
        if script {
            // The script itself looks only at the marks.
            here.iter().filter(|x| x.0 < srv().store.dbs()).for_each(|(db, k)| marks.add(*db, k));
        }
        return Ok(true);
    }
    let (now, mut o) = (clock::mono_ms(), ORDERS.lock().unwrap());
    let o = &mut *o;
    if !marks.on() {
        return Ok(true);
    }
    for k in there {
        let new = || Order { since: now, open: false, workers: vec![], error: None };
        let x = o.all.entry(k.clone()).or_insert_with(new);
        if let Some(e) = &x.error
            && (x.open || x.since + PAUSE > now)
        {
            return Err(e.clone());
        }
        if !x.open {
            (x.open, x.since, x.error) = (true, now, None);
            o.next.push_back(k);
        }
        if !x.workers.contains(&t.id) {
            x.workers.push(t.id);
        }
    }
    BELL.notify_all();
    me.flags |= state::PAUSED;
    Ok(false)
}
/// The same for a command of a script, which cannot wait any more.
pub fn inside(db: usize, c: &Command, a: Args) -> Result<(), String> {
    let (mut l, s) = (vec![], &srv().store);
    needs(c, a, db, &mut l)?;
    match l.iter().find(|(db, k)| *db < s.dbs() && !s.marks.has(*db, k)) {
        None => Ok(()),
        Some((_, k)) => Err(format!(
            "This script uses the key '{}' without naming it in KEYS, which is not allowed while data comes from another \
             server",
            text::lossy(k)
        )),
    }
}

// ---- the other server

pub fn wait() -> Duration {
    Duration::from_secs(srv().config.num("repl-timeout").max(1) as u64)
}
fn refused(e: String) -> Error {
    Error::other(e)
}
/// Keeps the writes of the old servers waiting as long as this one runs with the setting: what they took after a key was
/// read would be lost. Each pause is short and made longer all the time, so without this server it ends by itself.
fn hold() {
    let mut last: Vec<Address> = vec![];
    let go_on = |l: &mut Vec<Address>| {
        for x in l.drain(..) {
            let _ = open_one(&x).and_then(|mut w| {
                if complete() {
                    let _ = send_away(&mut w);
                }
                ask(&mut w, &[b"CLIENT", b"UNPAUSE"])
            });
        }
    };
    let mut next = Instant::now();
    while let Ok(Some(s)) = source() {
        let c = &srv().config;
        if !srv().has(gate::TAKEOVER) && crate::mirror::is_source(&c.text("mirror")) {
            // From now on they get the changes of this server.
            go_on(&mut last);
        } else if c.on(PAUSE_WRITES) && Instant::now() >= next {
            let pause = |x: &Address| ask(&mut open_one(x)?, &[b"CLIENT", b"PAUSE", b"30000", b"WRITE"]);
            let all = reach(&s.all, &KNOWN).map(|(_, p)| p.map_or(s.all, |p| p.all));
            last = all.as_ref().map_or(last, |l| l.clone());
            // One that does not answer is no reason to leave the others alone.
            let r = all.and_then(|l| l.iter().map(|x| pause(x).map(drop)).fold(Ok(()), |a, b| a.and(b)));
            let r = r.map_err(|e| {
                let (kind, why) = (e.kind(), e.to_string());
                // Whoever waits for a key hears of it at once when waiting does not help.
                let kind = if passes(&why) { ErrorKind::TimedOut } else { kind };
                (kind, format!("its writes do not wait there: {why}"))
            });
            let mut held = HELD.lock().unwrap();
            match r {
                Err((_, e)) if held.is_ok() => trouble("The other server may take writes again", e),
                r => *held = r,
            }
            if held.is_ok() {
                next = Instant::now() + Duration::from_secs(2);
            }
        }
        std::thread::sleep(Duration::from_millis(100));
    }
    go_on(&mut last);
}
/// What CLIENT LIST tells about a connection.
pub fn field<'a>(line: &'a str, name: &str) -> Option<&'a str> {
    line.split(' ').find_map(|x| x.strip_prefix(name))
}
/// Ends the connections that wait there with a command. When the pause ends, their writes would run after what came here,
/// and in Kvrocks also those of clients that have gone long ago.
fn send_away(w: &mut Wire) -> Result<(), Error> {
    let Answer::Int(own) = ask(w, &[b"CLIENT", b"ID"])? else { return Err(ErrorKind::InvalidData.into()) };
    let list = |w: &mut Wire| match ask(w, &[b"CLIENT", b"LIST"])? {
        Answer::Bulk(l) => Ok(text::lossy(&l)),
        _ => Err(Error::from(ErrorKind::InvalidData)),
    };
    let waits = |l: &&str| {
        // The marks of Redis and of Kvrocks. Dragonfly has one for all that are not done with a command.
        let there = field(l, "flags=").is_some_and(|f| f.contains(['b', 'z'])) || field(l, "phase=") == Some("process");
        there && !field(l, "name=").is_some_and(|n| n.starts_with(crate::mirror::CALLED))
    };
    let id = |l: &str| field(l, "id=").and_then(|n| n.parse::<i64>().ok());
    let ids: Vec<_> = list(w)?.lines().filter(waits).filter_map(id).filter(|n| *n != own).collect();
    for n in &ids {
        match ask(w, &[b"CLIENT", b"KILL", b"ID", n.to_string().as_bytes()]) {
            Err(e) if e.kind() != ErrorKind::Other => return Err(e),
            _ => {}
        }
    }
    let until = Instant::now() + Duration::from_secs(1);
    while Instant::now() < until && list(w)?.lines().filter_map(id).any(|n| ids.contains(&n)) {
        std::thread::sleep(Duration::from_millis(1));
    }
    if !ids.is_empty() {
        let (n, s) = (ids.len(), if ids.len() == 1 { "" } else { "s" });
        log::note(&format!("The other server ended {n} connection{s} that still waited there, and takes writes again"));
    }
    Ok(())
}
/// Nothing is read before the writes there wait, if they shall.
fn held() -> Result<(), Error> {
    let on = srv().config.on(PAUSE_WRITES);
    if on { HELD.lock().unwrap().clone().map_err(|(kind, e)| Error::new(kind, e)) } else { Ok(()) }
}
fn open() -> Result<Link, Error> {
    held()?;
    let s = source().ok().flatten().ok_or(ErrorKind::InvalidInput)?;
    if s.pool {
        return Ok(Link::Pool(Pool::new(s.all)));
    }
    let (mut w, p) = reach(&s.all, &KNOWN)?;
    look(&mut w)?;
    Ok(p.map_or(Link::One(w), Link::Cluster))
}
/// What sets a server apart from Redis, as far as its data are concerned.
#[derive(Clone, Copy, Default)]
pub struct Nature {
    pub garnet: bool,
    pub kvrocks: bool,
    /// It takes every number in SELECT, and has one database for all of them.
    pub one: bool,
}
/// `info`: what INFO says about the server.
pub fn nature(w: &mut Wire, info: &str, wait: Duration) -> Result<Nature, Error> {
    let has = |name: &str| info.lines().any(|l| l.starts_with(name));
    let mut n = Nature { garnet: has("garnet_version:"), kvrocks: has("kvrocks_version:"), one: false };
    if n.kvrocks {
        n.one = match w.ask(&[b"CONFIG", b"GET", b"redis-databases"], wait)? {
            Answer::List(l) => !matches!(l.last(), Some(Answer::Bulk(n)) if text::int(n) > Some(0)),
            _ => true,
        };
    }
    Ok(n)
}
static LOOKED: Mutex<bool> = Mutex::new(false);
static SINGLE: AtomicBool = AtomicBool::new(false);
static GARNET: AtomicBool = AtomicBool::new(false);
/// What DUMP gives there is not what the key holds.
static BY_TYPE: AtomicBool = AtomicBool::new(false);
/// Fields of hashes may have ends there, and members of sorted sets.
static ENDS: AtomicBool = AtomicBool::new(false);
static MEMBERS: AtomicBool = AtomicBool::new(false);
/// Whether the data comes, or came, from a server with one database for all numbers.
pub fn is_single() -> bool {
    SINGLE.load(Relaxed)
}
/// Looks at the server that the data comes from, once.
fn look(w: &mut Wire) -> Result<(), Error> {
    let mut looked = LOOKED.lock().unwrap();
    if *looked {
        return Ok(());
    }
    let info = match ask(w, &[b"INFO", b"server"]) {
        Ok(Answer::Bulk(b)) => text::lossy(&b),
        Err(e) if e.kind() != ErrorKind::Other => return Err(e),
        _ => String::new(),
    };
    let n = nature(w, &info, wait())?;
    if n.one {
        log::warn(
            "Kvrocks has one database for all numbers, and here each number has its own. Its data goes to database 0",
        );
        SINGLE.store(true, Relaxed);
    }
    BY_TYPE.store(n.kvrocks, Relaxed);
    let way = pieces::Way::of(w, n.garnet, wait())?;
    ENDS.store(way.ends, Relaxed);
    MEMBERS.store(way.members, Relaxed);
    if n.garnet {
        GARNET.store(true, Relaxed);
        cmd::hll::as_garnet();
    }
    *looked = true;
    Ok(())
}
/// The first server that answers, and its cluster when it belongs to one.
pub fn reach(all: &[Address], known: Known) -> Result<(Wire, Option<Parts>), Error> {
    let (first, mut why) = (known.lock().unwrap().clone(), None);
    for from in first.iter().chain(all) {
        match open_one(from).and_then(|mut w| Parts::of(&mut w, from, known).map(|p| (w, p))) {
            Ok((_, None)) if all.len() > 1 => {
                return Err(refused(format!(
                    "{}:{} belongs to no cluster, so it has to be named alone",
                    from.0, from.1
                )));
            }
            Ok(x) => return Ok(x),
            Err(e) => why = why.or(Some(e)),
        }
    }
    Err(why.unwrap_or(ErrorKind::InvalidInput.into()))
}
pub fn open_one((host, port): &Address) -> Result<Wire, Error> {
    let c = &srv().config;
    let mut w = Wire::to(host, *port, wait().min(Duration::from_secs(5)), c.on("tls-replication"))?;
    let (user, password) = (c.text("primaryuser"), c.text("primaryauth"));
    if !password.is_empty() {
        let mut l = vec![&b"AUTH"[..], user.as_bytes(), password.as_bytes()];
        l.retain(|x| !x.is_empty());
        ask(&mut w, &l)?;
    }
    Ok(w)
}
pub fn ask(w: &mut Wire, l: &[&[u8]]) -> Result<Answer, Error> {
    match w.ask(l, wait())? {
        Answer::Error(e) => Err(refused(e)),
        x => Ok(x),
    }
}
pub const ONE: &str = "ERR The server that this data comes from has one database for all numbers, and its data is in \
                   database 0 here. Use that one, or set single-database yes";
/// Asks for some keys and puts each into its place as it comes.
fn bring(t: &mut Thread, w: &mut Link, l: &[Name], ends: &[Option<u64>], done: Done) -> Result<(), Error> {
    match w {
        Link::One(w) => {
            let one = is_single();
            let (all, other): (Vec<usize>, Vec<usize>) = (0..l.len()).partition(|i| !one || l[*i].0 == 0);
            for i in other {
                done(i, Some(ONE.into()), true);
            }
            if all.is_empty() {
                return Ok(());
            }
            let sent = request(w, l, &all, false)?;
            match receive(t, w, l, &all, (sent, false), done)?.pop() {
                Some((_, e)) => Err(refused(e)),
                None => Ok(()),
            }
        }
        Link::Cluster(p) => {
            let r = p.bring(t, l, done);
            p.old |= r.is_err();
            r
        }
        Link::Pool(p) => {
            // These servers have one database.
            let keys: Vec<&[u8]> = l.iter().map(|x| if x.0 == 0 { &x.1[..] } else { b"" }).collect();
            for (i, (x, v)) in l.iter().zip(p.values(&keys)).enumerate() {
                let listed = ends.get(i).copied().flatten();
                let v = v.map(|(b, end)| {
                    let until = || {
                        let until = clock::now_ms() + HOUR;
                        SOUGHT.lock().unwrap().insert(x.clone(), until);
                        until
                    };
                    (b, end.or(listed).unwrap_or_else(until))
                });
                let r = restore(t, x, v);
                // Somebody asked for it when the list was not that far.
                if let Some(end) = listed {
                    has_end(t, x, end);
                }
                done(i, r.err(), true);
            }
            Ok(())
        }
    }
}
/// Asks one server for the keys at these places of the list. `asking`: they are on their way to it, and it answers only
/// to those who know that. Returns when that was.
fn request(w: &mut Wire, l: &[Name], which: &[usize], asking: bool) -> Result<u64, Error> {
    let (mut b, mut at, sent) = (vec![], w.db, clock::now_ms());
    let what = if BY_TYPE.load(Relaxed) { &b"TYPE"[..] } else { b"DUMP" };
    for (db, k) in which.iter().map(|i| &l[*i]) {
        if at != Some(*db as i64) {
            encode(&mut b, &[b"SELECT", db.to_string().as_bytes()]);
            at = Some(*db as i64);
        }
        for command in [b"PTTL", what] {
            if asking {
                encode(&mut b, &[b"ASKING"]);
            }
            encode(&mut b, &[command, k]);
        }
    }
    w.send(&b, wait()).map(|()| sent)
}
/// Puts what it answers into its place. Returns the keys that went to another server meanwhile, with what it said.
fn receive(
    t: &mut Thread,
    w: &mut Wire,
    l: &[Name],
    which: &[usize],
    (sent, asking): (u64, bool),
    done: Done,
) -> Result<Vec<(usize, String)>, Error> {
    let (mut gone, mut parts) = (vec![], vec![]);
    let refusal = |e| format!("ERR The other server does not give this key: {e}");
    for i in which {
        let x = &l[*i];
        if w.db != Some(x.0 as i64) {
            if let Answer::Error(e) = w.answer()? {
                return Err(refused(e));
            }
            w.db = Some(x.0 as i64);
        }
        let mut next = || {
            if asking {
                w.answer()?;
            }
            w.answer()
        };
        let r = match (next()?, next()?) {
            (Answer::Error(e), _) | (_, Answer::Error(e)) if e.starts_with("ASK ") || e.starts_with("MOVED ") => {
                gone.push((*i, e));
                continue;
            }
            // Not in one piece, but it is there.
            (Answer::Int(n), Answer::Nil | Answer::Line(_)) if n != -2 => {
                parts.push(*i);
                continue;
            }
            (Answer::Int(n), Answer::Error(e)) if n != -2 && is_own(&e) => {
                parts.push(*i);
                continue;
            }
            // Nor has it such a key.
            (Answer::Int(_), Answer::Error(e)) if is_own(&e) => restore(t, x, None),
            // Others mean that the whole server cannot answer now.
            (Answer::Error(e), _) if is_own(&e) => Err(e),
            (Answer::Error(e), _) | (_, Answer::Error(e)) => return Err(refused(e)),
            (_, Answer::Nil | Answer::Line(_)) => restore(t, x, None),
            (Answer::Int(n), Answer::Bulk(v)) => {
                restore(t, x, Some((v, if n < 0 { 0 } else { sent + n.max(1) as u64 })))
            }
            _ => return Err(ErrorKind::InvalidData.into()),
        };
        done(*i, r.err().map(refusal), w.more());
    }
    let (still, ends, members) = (srv().config.on(PAUSE_WRITES), ENDS.load(Relaxed), MEMBERS.load(Relaxed));
    let way = pieces::Way { asking, still, ends, members, wait: wait() };
    parts.sort_by_key(|i| l[*i].0);
    for part in parts.chunk_by(|a, b| l[*a].0 == l[*b].0) {
        let db = l[part[0]].0;
        if w.db != Some(db as i64) {
            ask(w, &[b"SELECT", db.to_string().as_bytes()])?;
            w.db = Some(db as i64);
        }
        let keys: Vec<&[u8]> = part.iter().map(|i| &l[*i].1[..]).collect();
        for (i, got) in part.iter().zip(pieces::read(w, &keys, way)?) {
            let r = got.and_then(|v| install(t, &l[*i], v.map(|(v, end)| (v, None, end))));
            done(*i, r.err().map(refusal), true);
        }
    }
    Ok(gone)
}
/// An error about this key only.
fn is_own(e: &str) -> bool {
    e.starts_with("ERR") || e.starts_with("NOPERM")
}
impl Parts {
    /// None: this server belongs to no cluster.
    fn of(w: &mut Wire, from: &Address, known: Known) -> Result<Option<Parts>, Error> {
        let l = match ask(w, &[b"CLUSTER", b"SLOTS"]) {
            Ok(Answer::List(l)) => l,
            Ok(_) => return Err(ErrorKind::InvalidData.into()),
            // It has no such command, or no cluster.
            Err(e) if e.kind() == ErrorKind::Other && e.to_string().starts_with("ERR") => return Ok(None),
            Err(e) => return Err(e),
        };
        // A server that does not know its own address leaves it out.
        let address = |x: &Answer| {
            let Answer::List(x) = x else { return None };
            let Some(Answer::Int(port)) = x.get(1) else { return None };
            let host = match &x[0] {
                Answer::Bulk(h) if !h.is_empty() && h != b"?" => text::lossy(h),
                _ => from.0.clone(),
            };
            Some((host, u16::try_from(*port).ok()?))
        };
        let (mut p, mut others) =
            (Parts { slots: vec![], all: vec![], known, wires: vec![], one: true, old: false }, vec![]);
        for x in &l {
            let Answer::List(x) = x else { return Err(ErrorKind::InvalidData.into()) };
            let [Answer::Int(first), Answer::Int(last), primary, replicas @ ..] = &x[..] else {
                return Err(ErrorKind::InvalidData.into());
            };
            let a = address(primary).ok_or(ErrorKind::InvalidData)?;
            let at = p.all.iter().position(|x| *x == a).unwrap_or(p.all.len());
            if at == p.all.len() {
                p.all.push(a);
            }
            p.slots.push((*first as u16, *last as u16, at));
            others.extend(replicas.iter().filter_map(address));
        }
        p.slots.sort_unstable();
        p.wires.resize_with(p.all.len(), || None);
        p.one = match ask(w, &[b"SELECT", b"1"]) {
            Err(e) if e.kind() == ErrorKind::Other => true,
            r => ask(w, &[b"SELECT", b"0"]).and(r).map(|_| false)?,
        };
        let mut l = vec![from.clone()];
        for x in p.all.iter().cloned().chain(others) {
            if !l.contains(&x) {
                l.push(x);
            }
        }
        *known.lock().unwrap() = l;
        Ok(Some(p))
    }
    /// Asks again who has which slot. Connections that work stay.
    fn renew(&mut self) -> Result<(), Error> {
        let mut now = reach(&self.all, self.known)?.1.ok_or(ErrorKind::InvalidData)?;
        for (a, w) in self.all.iter().zip(&mut self.wires) {
            if let Some(n) = now.all.iter().position(|x| x == a) {
                now.wires[n] = w.take();
            }
        }
        *self = now;
        Ok(())
    }
    fn wire(&mut self, n: usize) -> Result<&mut Wire, Error> {
        if self.wires[n].is_none() {
            let (host, port) = &self.all[n];
            let mut w = open_one(&self.all[n]).map_err(|e| Error::new(e.kind(), format!("{host}:{port}: {e}")))?;
            w.db = Some(0);
            self.wires[n] = Some(w);
        }
        Ok(self.wires[n].as_mut().unwrap())
    }
    /// Who has a key.
    fn place(&self, key: &[u8]) -> Option<usize> {
        let slot = slot(key);
        let x = self.slots[..self.slots.partition_point(|x| x.0 <= slot)].last()?;
        (slot <= x.1).then_some(x.2)
    }
    /// One of the servers brings the keys at these places of the list. It gets a new connection when that failed.
    #[allow(clippy::too_many_arguments)]
    fn part(
        &mut self,
        t: &mut Thread,
        n: usize,
        l: &[Name],
        which: &[usize],
        sent: Result<u64, Error>,
        asking: bool,
        done: Done,
    ) -> Result<Vec<(usize, String)>, Error> {
        let r = sent.and_then(|sent| receive(t, self.wire(n)?, l, which, (sent, asking), done));
        if r.is_err() {
            self.wires[n] = None;
        }
        r
    }
    fn bring(&mut self, t: &mut Thread, l: &[Name], done: Done) -> Result<(), Error> {
        if self.old {
            self.renew()?;
        }
        let (mut each, mut bad, mut gone) = (vec![vec![]; self.all.len()], None, vec![]);
        for (i, x) in l.iter().enumerate() {
            match self.place(&x.1) {
                _ if x.0 > 0 && self.one => done(i, restore(t, x, None).err(), true),
                Some(n) => each[n].push(i),
                None => bad = Some(refused("CLUSTERDOWN The slot of a key has no server".into())),
            }
        }
        // They look for their keys at the same time. One that does not answer comes last and holds up only its own.
        let asked = (0..each.len()).filter(|n| !each[*n].is_empty());
        let (open, others): (Vec<usize>, Vec<usize>) = asked.partition(|n| self.wires[*n].is_some());
        let sent: Vec<_> = open.iter().map(|n| self.wire(*n).and_then(|w| request(w, l, &each[*n], false))).collect();
        let first = open.into_iter().zip(sent.into_iter().map(Some));
        for (n, sent) in first.chain(others.into_iter().map(|n| (n, None))) {
            let sent = sent.unwrap_or_else(|| self.wire(n).and_then(|w| request(w, l, &each[n], false)));
            match self.part(t, n, l, &each[n], sent, false, done) {
                Ok(x) => gone.extend(x),
                Err(e) => bad = Some(e),
            }
        }
        // MOVED SLOT HOST:PORT for good, ASK SLOT HOST:PORT for this key.
        for (i, e) in gone {
            let mut words = e.split_ascii_whitespace();
            let asking = words.next() == Some("ASK");
            let Some((host, Ok(port))) = words.nth(1).and_then(|x| x.rsplit_once(':')).map(|x| (x.0, x.1.parse()))
            else {
                return Err(refused(e));
            };
            self.old |= !asking;
            let n = self.all.iter().position(|x| x.0 == host && x.1 == port).unwrap_or(self.all.len());
            if n == self.all.len() {
                self.all.push((host.to_string(), port));
                self.wires.push(None);
            }
            let sent = self.wire(n).and_then(|w| request(w, l, &[i], asking));
            if let Some((_, e)) = self.part(t, n, l, &[i], sent, asking, done)?.pop() {
                return Err(refused(e));
            }
        }
        bad.map_or(Ok(()), Err)
    }
    /// Whether slots went from one server to another since this was read, or one is on its way. Its keys may have been in
    /// the list of neither of them.
    fn moved(&self) -> Result<bool, Error> {
        let map = |p: &Parts| p.slots.iter().map(|x| (x.0, x.1, p.all[x.2].clone())).collect::<Vec<_>>();
        for from in &self.all {
            let mut w = open_one(from)?;
            let Answer::Bulk(b) = ask(&mut w, &[b"CLUSTER", b"NODES"])? else {
                return Err(ErrorKind::InvalidData.into());
            };
            let (nodes, now) = (text::lossy(&b), Parts::of(&mut w, from, self.known)?);
            let open = |l: &str| l.contains("myself") && (l.contains("->-") || l.contains("-<-"));
            if nodes.lines().any(open) || now.is_none_or(|p| map(&p) != map(self)) {
                return Ok(true);
            }
        }
        Ok(false)
    }
}
/// About how many bytes each of these keys has there. Nobody asks for many large ones at once then.
fn sizes(w: &mut Wire, l: &[Name]) -> Result<Vec<usize>, Error> {
    let mut b = vec![];
    l.iter().for_each(|x| encode(&mut b, &[b"MEMORY", b"USAGE", &x.1]));
    w.send(&b, wait())?;
    let size = |a| if let Answer::Int(n) = a { n.max(1) as usize } else { UNKNOWN };
    l.iter().map(|_| w.answer().map(size)).collect()
}
/// The same for a value in the form of DUMP.
fn restore(t: &mut Thread, x: &Name, got: Option<(Vec<u8>, u64)>) -> Result<(), String> {
    let read = |(b, end): (Vec<u8>, u64)| cmd::dump::read(&b).map(|v| (v, Some(b), end));
    install(t, x, got.map(read).transpose().map_err(|e| e.to_string())?)
}
/// Puts a value into its place, or a mark, unless the key was settled meanwhile. It may come with its form of DUMP.
fn install(
    t: &mut Thread,
    (db, key): &Name,
    got: Option<(densor_rdb::Value, Option<Vec<u8>>, u64)>,
) -> Result<(), String> {
    let s = &srv().store;
    let mut new = None;
    if let Some((mut v, mut b, end)) = got {
        if GARNET.load(Relaxed) && garnet::come(key, &mut v)? {
            b = None;
        }
        let b = b.map_or_else(|| cmd::dump::pack(&v), Ok)?;
        new = save::accept(v, clock::now_ms()).map(|v| (v, b, end));
    }
    let l = migrate::lock(t, *db, &[key]);
    if !settled(*db, key, true) {
        match new {
            Some((v, b, end)) if end == 0 || end > t.now => {
                s.db(*db).put(s, &mut t.l, &s.key(key), v, end);
                KEYS.fetch_add(1, Relaxed);
                t.st.dirty.add(1);
                if t.feeding {
                    crate::mirror::comes(*db, key);
                    t.fx.add(*db, &[b"RESTORE", key, end.to_string().as_bytes(), &b, b"ABSTTL"]);
                }
                exec::commit(t);
            }
            _ => s.marks.add(*db, key),
        }
    }
    migrate::unlock(t, &l);
    Ok(())
}
/// The list says when a key ends, and 0 for never. It counts unless somebody gave the key another one meanwhile.
fn has_end(t: &mut Thread, x: &Name, end: u64) {
    let Some(until) = SOUGHT.lock().unwrap().remove(x) else { return };
    let (s, (db, key)) = (&srv().store, x);
    let l = migrate::lock(t, *db, &[key]);
    let k = s.key(key);
    if s.db(*db).head(s, &k, t.now, true).is_some_and(|r| r.exp == until) && s.db(*db).set_exp(s, &mut t.l, &k, end) {
        t.st.dirty.add(1);
        if t.feeding && end != 0 {
            t.fx.add(*db, &[b"PEXPIREAT", key, end.to_string().as_bytes()]);
        } else if t.feeding {
            t.fx.add(*db, &[b"PERSIST", key]);
        }
        exec::commit(t);
    }
    migrate::unlock(t, &l);
}

// ---- the threads

/// Orders that have an answer. Clients that wait for them come again.
fn answered(l: &mut Vec<(Name, Option<String>)>) {
    let (now, mut wake, mut o) = (clock::mono_ms(), BTreeSet::new(), ORDERS.lock().unwrap());
    for (k, e) in l.drain(..) {
        if e.is_none() {
            wake.extend(o.all.remove(&k).into_iter().flat_map(|x| x.workers));
        } else if let Some(x) = o.all.get_mut(&k) {
            (x.open, x.since, x.error) = (false, now, e);
            wake.append(&mut x.workers.drain(..).collect());
        }
    }
    drop(o);
    wake.into_iter().for_each(|w| srv().mail[w].put(Mail::Resume));
}
/// It says so for a while and may answer again later.
fn passes(why: &str) -> bool {
    let words = ["LOADING", "BUSY", "MASTERDOWN", "MOVED", "ASK", "TRYAGAIN", "CLUSTERDOWN"];
    words.iter().any(|w| why.starts_with(w))
}
/// The other server does not answer. Clients that waited for too long get an error, and all of them when it refuses
/// us, with a wrong password for example: waiting does not help then.
fn late(e: &Error) {
    let (now, why, mut wake) = (clock::mono_ms(), e.to_string(), BTreeSet::new());
    let (most, does) = match e.kind() {
        ErrorKind::Other if !passes(&why) => (0, "refuses"),
        _ => (wait().as_millis() as u64, "does not answer"),
    };
    for x in ORDERS.lock().unwrap().all.values_mut().filter(|x| x.open && x.since + most <= now) {
        x.error = Some(format!("ERR The server that this data comes from {does}: {why}"));
        wake.extend(x.workers.drain(..));
    }
    wake.into_iter().for_each(|w| srv().mail[w].put(Mail::Resume));
}
/// Does something with the connection of this thread, or with a new one. After an error it is of no use any more, except
/// that to a cluster: most of its servers may be well.
fn with(wire: &mut Option<Link>, f: impl FnOnce(&mut Link) -> Result<(), Error>) -> Result<(), Error> {
    let mut w = wire.take().map_or_else(open, Ok)?;
    let r = f(&mut w);
    if r.is_ok() || matches!(w, Link::Cluster(_)) {
        *wire = Some(w);
    }
    r
}
/// Whether it did not work the last time, so that nobody tries it again and again without a pause.
fn is_fresh(wire: &Option<Link>) -> bool {
    wire.as_ref().is_none_or(|w| matches!(w, Link::Cluster(p) if p.old))
}
/// Brings what clients wait for.
fn fetch() {
    let sv = srv();
    let (mut t, mut wire) = (Thread::new(sv.workers + helper::FETCH), None);
    while sv.store.marks.on() {
        let l: Vec<Name> = {
            let o = ORDERS.lock().unwrap();
            let (mut o, _) = BELL.wait_timeout_while(o, Duration::from_secs(1), |o| o.next.is_empty()).unwrap();
            let n = o.next.len().min(BATCH);
            o.next.drain(..n).collect()
        };
        if l.is_empty() {
            continue;
        }
        let (mut open_yet, mut ended, fresh) = (vec![true; l.len()], vec![], is_fresh(&wire));
        let r = with(&mut wire, |w| {
            bring(&mut t, w, &l, &[], &mut |i, e, more| {
                open_yet[i] = false;
                ended.push((l[i].clone(), e));
                if !more {
                    answered(&mut ended);
                }
            })
        });
        answered(&mut ended);
        if let Err(e) = r {
            // Behind the others: these may be the keys of a server that is gone, and another one has theirs.
            let mut o = ORDERS.lock().unwrap();
            l.into_iter().zip(open_yet).filter(|x| x.1).for_each(|(k, _)| o.next.push_back(k));
            drop(o);
            late(&e);
            if fresh {
                std::thread::sleep(Duration::from_millis(if wire.is_some() { 10 } else { 100 }));
            }
        }
        sv.store.collect(&mut t.l, clock::now_ms());
        make_good(&mut t);
    }
}
/// Packs or removes what is over the limit, in a turn as those of the clients.
fn make_good(t: &mut Thread) {
    let _turn = srv().store.epochs.turn(t.id);
    evict::make_good(t);
}
/// One of the threads that bring all others. A cut costs nothing but a new connection.
fn carry(n: usize) {
    let sv = srv();
    let (mut t, mut wire) = (Thread::new(sv.workers + helper::BRING + n), None);
    while sv.store.marks.on() {
        let found: Vec<Find> = {
            let r = REST.lock().unwrap();
            let (mut r, _) = MOVED.wait_timeout_while(r, Duration::from_secs(1), |r| r.keys.is_empty()).unwrap();
            let mut size = 0;
            let fits = |x: &&Find| {
                size += x.size;
                size <= BYTES
            };
            // A larger one comes alone.
            let n = r.keys.iter().take(PART).take_while(fits).count().max(1).min(r.keys.len());
            r.busy += n;
            r.keys.drain(..n).collect()
        };
        let l: Vec<Name> = found.iter().map(|x| x.name.clone()).collect();
        let ends: Vec<Option<u64>> = found.iter().map(|x| x.end).collect();
        if l.is_empty() {
            continue;
        }
        let (mut open_yet, mut refused, fresh) = (vec![true; l.len()], 0, is_fresh(&wire));
        let mut bad = None;
        let r = with(&mut wire, |w| {
            bring(&mut t, w, &l, &ends, &mut |i, e, _| {
                open_yet[i] = false;
                if let Some(e) = e {
                    refused += 1;
                    bad.get_or_insert_with(|| {
                        format!("'{}': {}", text::lossy(&l[i].1), e.strip_prefix("ERR ").unwrap_or(&e))
                    });
                }
            })
        });
        let none = open_yet.iter().all(|x| *x);
        let mut rest = REST.lock().unwrap();
        rest.busy -= l.len();
        rest.refused += refused;
        rest.bad = rest.bad.take().or(bad);
        // Behind the others, see `fetch`.
        found.into_iter().zip(open_yet).filter(|x| x.1).for_each(|(x, _)| rest.keys.push_back(x));
        drop(rest);
        MOVED.notify_all();
        if let Err(e) = r {
            trouble("The copy goes on with a new connection to the other server", e.to_string());
            if fresh && none {
                std::thread::sleep(Duration::from_secs(1));
            }
        }
        sv.store.collect(&mut t.l, clock::now_ms());
        make_good(&mut t);
        // Nobody waits for these keys, so they come when there is room.
        let (begin, mut told) = (clock::mono_ms(), false);
        while evict::over().is_some() && !evict::is_full() && sv.store.marks.on() {
            if !told && clock::mono_ms() - begin > 1000 {
                told = true;
                trouble("The copy waits for room", "the memory limit is reached, so raise maxmemory".into());
            }
            std::thread::sleep(Duration::from_millis(1));
            make_good(&mut t);
        }
        if evict::is_full() && sv.store.marks.on() {
            log::note(&format!(
                "The memory limit is reached after {} keys, so the others stay where they are",
                KEYS.load(Relaxed)
            ));
            finish("full");
        }
    }
}
/// Waits until no more than so many keys are left to bring. With 0, none is on its way either.
fn room(most: usize) -> std::sync::MutexGuard<'static, Rest> {
    let mut r = REST.lock().unwrap();
    while srv().store.marks.on() && (r.keys.len() > most || most == 0 && r.busy > 0) {
        r = MOVED.wait_timeout(r, Duration::from_secs(1)).unwrap().0;
    }
    r
}
/// Finds all others, and ends the mode when nothing is left.
fn fill() {
    let mut t = Thread::new(srv().workers + helper::FILL);
    find(&mut t);
    // These were not in the list: they are gone there, or nobody can tell their end any more.
    let left: Vec<Name> = SOUGHT.lock().unwrap().keys().cloned().collect();
    left.iter().for_each(|x| has_end(&mut t, x, clock::now_ms()));
}
fn find(t: &mut Thread) {
    let (sv, mut seen, mut pause) = (srv(), Seen::default(), 1);
    while sv.store.marks.on() {
        let r = match source() {
            Ok(Some(s)) if s.pool => all_of_pool(t, &s.all, &mut seen),
            Ok(Some(s)) => held().and_then(|()| reach(&s.all, &KNOWN)).and_then(|(mut w, p)| {
                look(&mut w)?;
                all(t, w, p)
            }),
            _ => return,
        };
        if !sv.store.marks.on() {
            return;
        }
        let e = match r {
            Ok(None) => {
                log::note(&format!("All data is here: {} keys came from the other server", KEYS.load(Relaxed)));
                return finish("done");
            }
            Ok(Some(e)) => e,
            Err(e) => {
                to("connecting");
                e.to_string()
            }
        };
        trouble("Data of the other server is still missing, trying again", e);
        // Each try goes through all its keys.
        pause = if REFUSED.load(Relaxed) > 0 { (pause * 2).min(10) } else { 1 };
        std::thread::sleep(Duration::from_secs(pause));
    }
}
/// The way through all keys of one server.
struct Walk {
    w: Wire,
    cursor: Vec<u8>,
}
impl Walk {
    fn begin(mut w: Wire) -> Result<Walk, Error> {
        let list = ask(&mut w, &[b"INFO", b"keyspace"]);
        if let Ok(Answer::Bulk(b)) = &list {
            let number = |l: &str| l.strip_prefix("db")?.split_once(':')?.0.parse::<usize>().ok();
            if let Some(n) = text::lossy(b).lines().filter_map(number).find(|n| *n >= srv().store.dbs()) {
                return Err(refused(format!("it has data in database {n}, so databases must be more than that here")));
            }
        }
        // A server may not know this list. No answer at all is another matter.
        if let Err(e) = list
            && e.kind() != ErrorKind::Other
        {
            return Err(e);
        }
        let mut x = Walk { w, cursor: vec![] };
        x.enter(0)?;
        Ok(x)
    }
    /// False: there is no such database.
    fn enter(&mut self, db: usize) -> Result<bool, Error> {
        if db >= srv().store.dbs() || db > 0 && is_single() {
            return Ok(false);
        }
        match ask(&mut self.w, &[b"SELECT", db.to_string().as_bytes()]) {
            // Some servers have only one.
            Err(e) if e.kind() == ErrorKind::Other && db > 0 => return Ok(false),
            r => r?,
        };
        // Not before: the first real answer shows that we may read there.
        to("copying");
        (self.w.db, self.cursor) = (Some(db as i64), b"0".to_vec());
        Ok(true)
    }
    /// The next part of its list. False: that was the last one.
    fn step(&mut self, t: &mut Thread) -> Result<bool, Error> {
        let (db, w) = (self.w.db.unwrap_or(0) as usize, &mut self.w);
        let Answer::List(l) = ask(w, &[b"SCAN", &self.cursor, b"COUNT", b"1000"])? else {
            return Err(ErrorKind::InvalidData.into());
        };
        let [Answer::Bulk(next), Answer::List(keys)] = &l[..] else {
            return Err(ErrorKind::InvalidData.into());
        };
        let name = |k: &Answer| if let Answer::Bulk(k) = k { Some((db, k.clone())) } else { None };
        let keys = missing(t, keys.iter().filter_map(name).collect());
        let sizes = if keys.is_empty() { vec![] } else { sizes(w, &keys)? };
        offer(t, keys.into_iter().zip(sizes).map(|(name, size)| Find { name, size, end: None }).collect());
        if next == b"0" {
            return self.enter(db + 1);
        }
        self.cursor = next.clone();
        Ok(true)
    }
}
/// Goes through all databases of the other server, or of all primaries of a cluster by turns, ahead of those that bring the
/// keys. Returns why one did not come. After a cut it begins anew: the other server may have started again, and its cursors
/// are worth nothing then.
fn all(t: &mut Thread, w: Wire, parts: Option<Parts>) -> Result<Option<String>, Error> {
    let mut r = REST.lock().unwrap();
    r.keys.clear();
    (r.bad, r.refused) = (None, 0);
    drop(r);
    let mut walks: VecDeque<Walk> = match &parts {
        None => VecDeque::from([Walk::begin(w)?]),
        Some(p) => p.all.iter().map(|x| Walk::begin(open_one(x)?)).collect::<Result<_, _>>()?,
    };
    while let Some(mut x) = walks.pop_front() {
        if x.step(t)? && srv().store.marks.on() {
            walks.push_back(x);
        }
    }
    let bad = lost();
    match parts {
        Some(p) if bad.is_none() && srv().store.marks.on() && p.moved()? => {
            Ok(Some("slots went from one of its servers to another meanwhile".into()))
        }
        _ => Ok(bad),
    }
}
/// Waits until all that were found are here, or did not come. Tells how many did not, and why.
fn lost() -> Option<String> {
    let mut r = room(0);
    let (n, e) = (std::mem::take(&mut r.refused), r.bad.take());
    REFUSED.store(n, Relaxed);
    let e = e?;
    Some(if n == 1 { format!("one key does not come, {e}") } else { format!("{n} keys do not come, such as {e}") })
}
/// Those that are not settled yet.
fn missing(t: &Thread, mut l: Vec<Name>) -> Vec<Name> {
    let s = &srv().store;
    s.epochs.enter(t.id);
    l.retain(|(db, k)| !settled(*db, k, false));
    s.epochs.leave(t.id);
    l
}
/// For the threads that bring them, as soon as they have not too many others.
fn offer(t: &mut Thread, l: Vec<Find>) {
    if !l.is_empty() {
        room(4 * PART).keys.extend(l);
        MOVED.notify_all();
    }
    srv().store.collect(&mut t.l, clock::now_ms());
}
/// How far the lists of Memcached servers were read.
#[derive(Default)]
struct Seen {
    /// Servers that need no other look.
    done: Vec<usize>,
    turns: usize,
}
/// The same for Memcached servers. One that is gone does not hold up the others.
fn all_of_pool(t: &mut Thread, from: &[Address], seen: &mut Seen) -> Result<Option<String>, Error> {
    let (mut wrong, mut again) = (None, vec![]);
    for (i, (host, port)) in from.iter().enumerate() {
        if seen.done.contains(&i) {
            continue;
        }
        let mut found = false;
        let r = memcached_pool::list(host, *port, &mut |l| {
            to("copying");
            let find = |Listed { key, size, end }| Find { name: (0, key), size, end };
            srv().store.epochs.enter(t.id);
            let (new, here): (Vec<_>, Vec<_>) = l.into_iter().map(find).partition(|x| !settled(0, &x.name.1, false));
            srv().store.epochs.leave(t.id);
            found |= !new.is_empty();
            offer(t, new);
            here.iter().filter_map(|x| Some((&x.name, x.end?))).for_each(|(x, end)| has_end(t, x, end));
            srv().store.marks.on()
        });
        match r {
            Ok(true) => again.push((i, found)),
            Ok(false) => seen.done.push(i),
            Err(e) => wrong = Some(format!("{host}:{port}: {e}")),
        }
    }
    let bad = lost();
    // Keys that were in use at that moment may be missing in the list of an old server. The next one has them.
    let sought = !SOUGHT.lock().unwrap().is_empty();
    seen.turns += 1;
    let look = |(_, found): &(usize, bool)| (*found || sought) && seen.turns < 6;
    let more = srv().store.marks.on() && again.iter().any(look);
    seen.done.extend(again.iter().filter(|x| !look(x)).map(|x| x.0));
    if more { all_of_pool(t, from, seen) } else { Ok(wrong.or(bad)) }
}
