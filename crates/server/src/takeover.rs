//! Takes over the data of another server that lets nobody follow it, or of Memcached servers. Clients come here at once: a key that is not here yet
//! is fetched when a command needs it, and all others come in the background. A key is settled when it is here, expired
//! or not, or when a mark says that there is nothing to fetch: it does not exist there, or it was here and left.
use crate::client::Client;
use crate::command::{Command, Place, flag};
use crate::exec::{self, Args, Thread};
use crate::memcached_pool::{self, Listed, Pool};
use crate::migrate::{self, Answer, Wire};
use crate::net::Mail;
use crate::resp::encode;
use crate::server::{gate, helper, srv};
use crate::{clock, cmd, evict, log, memory, save, text};
use std::collections::{BTreeSet, HashMap, VecDeque};
use std::io::{Error, ErrorKind};
use std::sync::atomic::{AtomicU64, Ordering::*};
use std::sync::{Condvar, LazyLock, Mutex};
use std::time::Duration;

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
    /// Why one of them did not come.
    bad: Option<String>,
}
static REST: LazyLock<Mutex<Rest>> = LazyLock::new(Default::default);
static MOVED: Condvar = Condvar::new();

struct Source {
    /// Memcached servers.
    pool: bool,
    all: Vec<(String, u16)>,
}
/// The connections of one thread.
enum Link {
    One(Wire),
    Pool(Pool),
}
fn source() -> Result<Option<Source>, String> {
    let v = srv().config.text("takeover");
    if v.is_empty() {
        return Ok(None);
    }
    let pool = v.strip_prefix("memcached://");
    let one = |x: &str| {
        let (host, port) = x.trim().rsplit_once(':')?;
        let host = host.trim_start_matches('[').trim_end_matches(']');
        let port = port.parse().ok().filter(|p| *p != 0)?;
        (!host.is_empty()).then(|| (host.to_string(), port))
    };
    let all: Option<Vec<_>> = pool.unwrap_or(&v).trim_end_matches('/').split(',').map(one).collect();
    match (pool.is_some(), all) {
        (pool, Some(all)) if pool || all.len() == 1 => Ok(Some(Source { pool, all })),
        _ => Err("it has the form HOST:PORT or memcached://HOST:PORT,HOST:PORT".into()),
    }
}
pub fn at_start() -> Result<(), String> {
    let c = &srv().config;
    let follows = c.text("replicaof");
    match source()? {
        None => Ok(()),
        Some(_) if !follows.is_empty() && !follows.eq_ignore_ascii_case("no one") => {
            Err("it cannot be used together with replicaof".into())
        }
        Some(_) if c.on("cluster-enabled") => Err("it cannot be used together with cluster-enabled".into()),
        Some(_) => Ok(()),
    }
}
/// What was on the disk is loaded, and no client was served yet.
pub fn start() -> Result<(), String> {
    let sv = srv();
    if source()?.is_none() {
        return Ok(());
    }
    if (0..sv.store.dbs()).any(|n| sv.store.db_if(n).is_some_and(|d| d.len() > 0)) {
        // Keys that were removed here would come back.
        return Err("there is data here already. Remove the setting when all data has moved, or start with an empty \
                    folder"
            .into());
    }
    log::note(&format!("The data of {} moves here", sv.config.text("takeover")));
    sv.store.marks.start();
    sv.gate(gate::TAKEOVER, true);
    drop(memory::thread("fetch", fetch));
    drop(memory::thread("fill", fill));
    (0..helper::GROUP - helper::BRING).for_each(|n| drop(memory::thread("bring", move || carry(n))));
    Ok(())
}
/// State, number of keys that came, and what was last in the way.
pub fn info() -> Option<(&'static str, u64, String)> {
    source().ok()??;
    Some((*STATE.lock().unwrap(), KEYS.load(Relaxed), TROUBLE.lock().unwrap().clone()))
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
/// Whether a command can run now. False: this worker is told when it is worth another try.
pub fn ready(t: &Thread, me: &Client, c: &Command, a: Args) -> Result<bool, String> {
    let (mut l, mut db, mut script) = (vec![], me.db, c.has(flag::SCRIPT));
    needs(c, a, db, &mut l)?;
    if c.has(flag::EXEC) {
        for q in me.multi.iter().flat_map(|m| &m.queue) {
            let a: Vec<&[u8]> = q.args.iter().map(|x| &x[..]).collect();
            needs(q.cmd, &a, db, &mut l)?;
            script |= q.cmd.has(flag::SCRIPT);
            if q.cmd.name == "select" {
                db = text::int(a[1]).map_or(db, |n| n as usize);
            }
        }
    }
    let marks = &srv().store.marks;
    // One look at each key: between two looks another thread may bring it.
    let (here, l): (Vec<Name>, Vec<Name>) = l.into_iter().partition(|(db, k)| settled(*db, k, false));
    if l.is_empty() {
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
    for k in l {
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

fn wait() -> Duration {
    Duration::from_secs(srv().config.num("repl-timeout").max(1) as u64)
}
fn refused(e: String) -> Error {
    Error::other(e)
}
fn open() -> Result<Link, Error> {
    let s = source().ok().flatten().ok_or(ErrorKind::InvalidInput)?;
    if s.pool { Ok(Link::Pool(Pool::new(s.all))) } else { open_one(&s.all[0]).map(Link::One) }
}
fn open_one((host, port): &(String, u16)) -> Result<Wire, Error> {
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
fn ask(w: &mut Wire, l: &[&[u8]]) -> Result<Answer, Error> {
    let mut b = vec![];
    encode(&mut b, l);
    w.send(&b, wait())?;
    match w.answer()? {
        Answer::Error(e) => Err(refused(e)),
        x => Ok(x),
    }
}
/// Asks for some keys and puts each into its place as it comes. `done` gets the key, what was wrong with it, and whether
/// more is here already.
fn bring(
    t: &mut Thread,
    w: &mut Link,
    l: &[Name],
    ends: &[Option<u64>],
    done: &mut dyn FnMut(&Name, Option<String>, bool),
) -> Result<(), Error> {
    let w = match w {
        Link::One(w) => w,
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
                let r = install(t, x, v);
                // Somebody asked for it when the list was not that far.
                if let Some(end) = listed {
                    has_end(t, x, end);
                }
                done(x, r.err(), true);
            }
            return Ok(());
        }
    };
    let (mut b, mut at, sent) = (vec![], w.db, clock::now_ms());
    for (db, k) in l {
        if at != Some(*db as i64) {
            encode(&mut b, &[b"SELECT", db.to_string().as_bytes()]);
            at = Some(*db as i64);
        }
        encode(&mut b, &[b"PTTL", k]);
        encode(&mut b, &[b"DUMP", k]);
    }
    w.send(&b, wait())?;
    for x in l {
        if w.db != Some(x.0 as i64) {
            if let Answer::Error(e) = w.answer()? {
                return Err(refused(e));
            }
            w.db = Some(x.0 as i64);
        }
        let r = match (w.answer()?, w.answer()?) {
            // Others mean that the whole server cannot answer now.
            (Answer::Error(e), _) | (_, Answer::Error(e)) if e.starts_with("ERR") || e.starts_with("NOPERM") => Err(e),
            (Answer::Error(e), _) | (_, Answer::Error(e)) => return Err(refused(e)),
            (_, Answer::Nil) => install(t, x, None),
            (Answer::Int(n), Answer::Bulk(v)) => {
                install(t, x, Some((v, if n < 0 { 0 } else { sent + n.max(1) as u64 })))
            }
            _ => return Err(ErrorKind::InvalidData.into()),
        };
        done(x, r.err().map(|e| format!("ERR The other server does not give this key: {e}")), w.more());
    }
    Ok(())
}
/// About how many bytes each of these keys has there. Nobody asks for many large ones at once then.
fn sizes(w: &mut Wire, l: &[Name]) -> Result<Vec<usize>, Error> {
    let mut b = vec![];
    l.iter().for_each(|x| encode(&mut b, &[b"MEMORY", b"USAGE", &x.1]));
    w.send(&b, wait())?;
    let size = |a| if let Answer::Int(n) = a { n.max(1) as usize } else { UNKNOWN };
    l.iter().map(|_| w.answer().map(size)).collect()
}
/// Puts a value into its place, or a mark, unless the key was settled meanwhile.
fn install(t: &mut Thread, (db, key): &Name, got: Option<(Vec<u8>, u64)>) -> Result<(), String> {
    let s = &srv().store;
    let mut new = None;
    if let Some((b, end)) = got {
        let v = cmd::dump::read(&b).map_err(|e| e.to_string())?;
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
/// The other server does not answer. Clients that waited for too long get an error, and all of them when it refuses
/// us, with a wrong password for example: waiting does not help then.
fn late(e: &Error) {
    let (now, why, mut wake) = (clock::mono_ms(), e.to_string(), BTreeSet::new());
    let passes = ["LOADING", "BUSY", "MASTERDOWN"].iter().any(|w| why.starts_with(w));
    let (most, does) = match e.kind() {
        ErrorKind::Other if !passes => (0, "refuses"),
        _ => (wait().as_millis() as u64, "does not answer"),
    };
    for x in ORDERS.lock().unwrap().all.values_mut().filter(|x| x.open && x.since + most <= now) {
        x.error = Some(format!("ERR The server that this data comes from {does}: {why}"));
        wake.extend(x.workers.drain(..));
    }
    wake.into_iter().for_each(|w| srv().mail[w].put(Mail::Resume));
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
        let (mut n, mut ended, fresh) = (0, vec![], wire.is_none());
        let r = wire.take().map_or_else(open, Ok).and_then(|mut w| {
            bring(&mut t, &mut w, &l, &[], &mut |k, e, more| {
                n += 1;
                ended.push((k.clone(), e));
                if !more {
                    answered(&mut ended);
                }
            })?;
            Ok(w)
        });
        answered(&mut ended);
        match r {
            Ok(w) => wire = Some(w),
            Err(e) => {
                let mut o = ORDERS.lock().unwrap();
                l[n..].iter().rev().for_each(|k| o.next.push_front(k.clone()));
                drop(o);
                late(&e);
                if fresh {
                    std::thread::sleep(Duration::from_millis(100));
                }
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
        let (mut n, mut bad, fresh) = (0, None, wire.is_none());
        let r = wire.take().map_or_else(open, Ok).and_then(|mut w| {
            bring(&mut t, &mut w, &l, &ends, &mut |_, e, _| {
                n += 1;
                bad = e.or(bad.take());
            })?;
            Ok(w)
        });
        let mut rest = REST.lock().unwrap();
        rest.busy -= l.len();
        rest.bad = bad.or(rest.bad.take());
        let mut wrong = None;
        match r {
            Ok(w) => wire = Some(w),
            Err(e) => {
                found.into_iter().skip(n).rev().for_each(|x| rest.keys.push_front(x));
                wrong = Some(e.to_string());
            }
        }
        drop(rest);
        MOVED.notify_all();
        if let Some(e) = wrong {
            trouble("The copy goes on with a new connection to the other server", e);
            if fresh {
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
    let (sv, mut seen) = (srv(), Seen::default());
    while sv.store.marks.on() {
        let r = match source() {
            Ok(Some(s)) if s.pool => all_of_pool(t, &s.all, &mut seen),
            Ok(Some(s)) => all(t, &s.all[0]),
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
        std::thread::sleep(Duration::from_secs(1));
    }
}
/// Goes through all databases of the other server, ahead of those that bring the keys. Returns why one did not come.
/// After a cut it begins anew: the other server may have started again, and its cursors are worth nothing then.
fn all(t: &mut Thread, from: &(String, u16)) -> Result<Option<String>, Error> {
    let (s, mut w) = (&srv().store, open_one(from)?);
    let mut r = REST.lock().unwrap();
    (r.keys.clear(), r.bad = None);
    drop(r);
    let list = ask(&mut w, &[b"INFO", b"keyspace"]);
    if let Ok(Answer::Bulk(b)) = &list {
        let number = |l: &str| l.strip_prefix("db")?.split_once(':')?.0.parse::<usize>().ok();
        if let Some(n) = text::lossy(b).lines().filter_map(number).find(|n| *n >= s.dbs()) {
            return Err(refused(format!("it has data in database {n}, so databases must be more than that here")));
        }
    }
    // A server may not know this list. No answer at all is another matter.
    if let Err(e) = list
        && e.kind() != ErrorKind::Other
    {
        return Err(e);
    }
    for db in 0..s.dbs() {
        match ask(&mut w, &[b"SELECT", db.to_string().as_bytes()]) {
            // Some servers have only one.
            Err(e) if e.kind() == ErrorKind::Other && db > 0 => break,
            r => r?,
        };
        // Not before: the first real answer shows that we may read there.
        to("copying");
        w.db = Some(db as i64);
        let mut cursor = b"0".to_vec();
        loop {
            let Answer::List(l) = ask(&mut w, &[b"SCAN", &cursor, b"COUNT", b"1000"])? else {
                return Err(ErrorKind::InvalidData.into());
            };
            let [Answer::Bulk(next), Answer::List(keys)] = &l[..] else {
                return Err(ErrorKind::InvalidData.into());
            };
            let name = |k: &Answer| if let Answer::Bulk(k) = k { Some((db, k.clone())) } else { None };
            let keys = missing(t, keys.iter().filter_map(name).collect());
            let sizes = if keys.is_empty() { vec![] } else { sizes(&mut w, &keys)? };
            offer(t, keys.into_iter().zip(sizes).map(|(name, size)| Find { name, size, end: None }).collect());
            if next == b"0" || !s.marks.on() {
                break;
            }
            cursor = next.clone();
        }
    }
    Ok(room(0).bad.take())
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
fn all_of_pool(t: &mut Thread, from: &[(String, u16)], seen: &mut Seen) -> Result<Option<String>, Error> {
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
    let bad = room(0).bad.take();
    // Keys that were in use at that moment may be missing in the list of an old server. The next one has them.
    let sought = !SOUGHT.lock().unwrap().is_empty();
    seen.turns += 1;
    let look = |(_, found): &(usize, bool)| (*found || sought) && seen.turns < 6;
    let more = srv().store.marks.on() && again.iter().any(look);
    seen.done.extend(again.iter().filter(|x| !look(x)).map(|x| x.0));
    if more { all_of_pool(t, from, seen) } else { Ok(wrong.or(bad)) }
}
