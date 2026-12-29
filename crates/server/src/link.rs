//! Replication, the side that follows a primary. It copies all data once, then runs the same changes in the same order.
//!
//! One thread does all of that. The stream of this server is the one of its primary then, byte for byte, so its own
//! replicas can go on with another server of the family, and a restart goes on where the disk ends.
use crate::client::{Client, Info, state};
use crate::cluster::{self, Address};
use crate::exec::{self, Thread, Why};
use crate::net::{self, Mail};
use crate::repl::{self, Past};
use crate::replay::Runner;
use crate::resp::{Limits, Parsed, encode, parse};
use crate::server::{gate, helper, random_name, srv};
use crate::tls::Session;
use crate::{clock, config, cron, feed, files, log, memory, save, script, text};
use std::collections::BTreeSet;
use std::fs::File;
use std::io::{BufRead, BufReader, Error, ErrorKind, Read, Write};
use std::os::fd::{AsRawFd, OwnedFd};
use std::sync::atomic::{AtomicBool, AtomicU8, AtomicU64, AtomicUsize, Ordering::*};
use std::sync::{Arc, Mutex, Once};

/// How far the link is.
const NONE: u8 = 0;
const CONNECT: u8 = 1;
const CONNECTING: u8 = 2;
const HANDSHAKE: u8 = 3;
/// All data is being copied.
const SYNC: u8 = 4;
const UP: u8 = 5;

#[derive(Default)]
pub struct Link {
    /// The server to follow.
    to: Mutex<Option<(String, u16)>>,
    /// Raised whenever that changes. What an old link still brings counts for nothing.
    version: AtomicU64,
    state: AtomicU8,
    /// The number of its connection among the clients, and of the one that somebody ended here.
    id: AtomicU64,
    pub ended: AtomicU64,
    /// Our data is the one of our history at our place in it, so a primary may let us go on from there.
    known: AtomicBool,
    /// The database of the last change.
    db: AtomicUsize,
    /// Up to where the stream came in.
    read: AtomicU64,
    /// When the primary was heard last, and since when the link is down.
    heard: AtomicU64,
    down: AtomicU64,
    /// The copy of all data: its size when that is known, and what is here.
    size: AtomicU64,
    got: AtomicU64,
    /// The primary waits until our disk has everything before this place. 0: it does not.
    owes: AtomicU64,
    /// Keys with an end that clients of this server wrote, by that moment. The primary does not know them, so it never
    /// tells that they are over.
    own: Mutex<BTreeSet<(u64, usize, Box<[u8]>)>>,
    has_own: AtomicBool,
    /// What the primary tells its replicas in cluster mode about itself. None: it does not know these words.
    told: Mutex<Option<Address>>,
    /// What the primary still has to hear about its role.
    role: AtomicU8,
    /// Whether a copy of all data goes into this server.
    copy: AtomicU8,
}
/// It does.
const GOES_IN: u8 = 1;
/// It does, and nobody needs it any more.
const UNWANTED: u8 = 2;
/// It shall give its role to this server.
const HAND_OVER: u8 = 1;
/// This server has taken it.
const TAKEN: u8 = 2;
impl Link {
    /// A client wrote a key while this server follows another one.
    pub fn note_own(&self, end: u64, db: usize, key: &[u8]) {
        let mut l = self.own.lock().unwrap();
        l.insert((end, db, key.into()));
        self.has_own.store(true, SeqCst);
    }
    fn forget_own(&self) {
        let mut l = self.own.lock().unwrap();
        l.clear();
        self.has_own.store(false, SeqCst);
    }
    pub fn own_keys(&self) -> usize {
        self.own.lock().unwrap().len()
    }
    /// Removes those keys whose time is over.
    pub fn expire_own(&self, t: &mut Thread) {
        if !self.has_own.load(Relaxed) || srv().passive_expire.load(Relaxed) {
            return;
        }
        if !srv().has(gate::REPLICA) {
            // A server that follows nobody finds them like all others.
            return self.forget_own();
        }
        let s = &srv().store;
        t.sync_clock();
        loop {
            let (_, n, key) = {
                let mut l = self.own.lock().unwrap();
                match l.first() {
                    Some(x) if x.0 <= t.now => l.pop_first().unwrap(),
                    x => return self.has_own.store(x.is_some(), SeqCst),
                }
            };
            s.epochs.enter(t.id);
            let (k, now) = (s.key(&key), t.now);
            let end = exec::locked(t, n, &k, |t, db| match exec::purge(t, db, &k, now) {
                true => 0,
                false => db.find(s, &k).map_or(0, |h| h.rec.exp),
            });
            s.epochs.leave(t.id);
            if end != 0 {
                self.note_own(end, n, &key);
            }
        }
    }
    pub fn db(&self) -> usize {
        self.db.load(SeqCst)
    }
    /// The disk has everything before this place.
    pub fn synced(&self, to: u64) {
        let at = self.owes.load(SeqCst);
        if at != 0 && at <= to {
            call();
        }
    }
    /// The state as others see it. A connection that somebody ended is down, also before its thread knows it.
    fn now(&self) -> u8 {
        match self.state.load(SeqCst) {
            UP if self.ended.load(SeqCst) == self.id.load(SeqCst) => CONNECT,
            s => s,
        }
    }
    /// False when this link is not wanted any more.
    fn set(&self, version: u64, s: u8) -> Result<(), Stop> {
        let _to = self.to.lock().unwrap();
        if self.version.load(SeqCst) != version {
            return Err(Stop::Changed);
        }
        self.state.store(s, SeqCst);
        Ok(())
    }
}
fn call() {
    let sv = srv();
    sv.mail[sv.workers + helper::REPLICA].call();
}

// ---- roles

/// REPLICAOF while a copy goes into this server. Some(true): the copy is of no use for a server that shall follow another
/// one, so it ends, and the client tries again right after that. Some(false): the command can run at once, because it
/// changes nothing. None: it has to wait until the copy is complete.
pub fn gives_up(host: &[u8], port: &[u8]) -> Option<bool> {
    let copy = &srv().link.copy;
    if copy.load(SeqCst) == 0 || host.eq_ignore_ascii_case(b"no") && port.eq_ignore_ascii_case(b"one") {
        return None;
    }
    let (Some(port), Some(from)) = (text::int(port).and_then(|n| u16::try_from(n).ok()), upstream()) else {
        return Some(false);
    };
    if srv().group.on() || port == from.port && text::lossy(host).eq_ignore_ascii_case(&from.host) {
        return Some(false);
    }
    // It may have come to its end just now. Then the command runs right after that as well.
    let _ = copy.compare_exchange(GOES_IN, UNWANTED, SeqCst, SeqCst);
    call();
    Some(true)
}
/// Copies from another server from now on.
pub fn follow(t: &mut Thread, host: &str, port: u16) {
    let sv = srv();
    let link = &sv.link;
    {
        let _alone = (!t.alone()).then(|| sv.store.epochs.stop_world(t.id));
        if !sv.has(gate::REPLICA) {
            let known = sv.feed.wanted(feed::ANY);
            if known {
                log::note(
                    "Before turning into a replica, using my own master parameters to synthesize a cached master: I may \
                     be able to synchronize with the new master with just a partial transfer.",
                );
            }
            repl::want(feed::COPY);
            sv.feed.want(feed::RAW, true);
            // The stream of a server that was a replica until now starts with a choice of the database.
            link.db.store(0, SeqCst);
            link.known.store(known, SeqCst);
        }
        go_to(Some((host.into(), port)), CONNECT, NONE);
        sv.gate(gate::REPLICA, true);
        t.feeding = false;
    }
    changed(&format!("{host} {port}"));
    if !sv.failover.goes() {
        unblock(t);
    }
    start();
    call();
}
/// Follows nobody any more. The history goes on under a name of its own.
pub fn lead(t: &mut Thread) {
    part(t, NONE);
}
/// The same, and the primary hears that it has to follow this server now. Writes that did not arrive here yet are lost,
/// as in Valkey. While the link is down the primary hears nothing. If it is alive there are two of them until somebody
/// tells the old one, as with TAKEOVER in Valkey.
pub fn take(t: &mut Thread) {
    part(t, TAKEN);
}
/// Asks the primary to give its role to this server, without losing a write. It answers by doing it.
pub fn ask_role() -> Result<(), &'static str> {
    let link = &srv().link;
    let _to = link.to.lock().unwrap();
    if link.now() != UP {
        return Err(match srv().group.on() {
            true => "ERR This server does not hear a leader that could give its role away",
            false => "ERR Master is down or failed, please use CLUSTER FAILOVER FORCE",
        });
    }
    if !srv().group.on() && link.told.lock().unwrap().is_none() {
        return Err("ERR The primary cannot be asked for its role. Use FAILOVER there, or CLUSTER FAILOVER FORCE here");
    }
    link.role.store(HAND_OVER, SeqCst);
    call();
    Ok(())
}
/// The group chose this leader. Copies from it from now on.
pub fn copy_from(t: &mut Thread, host: &str, port: u16) {
    {
        let _alone = srv().store.epochs.stop_world(t.id);
        leave_role(t);
        go_to(Some((host.into(), port)), CONNECT, NONE);
    }
    changed_roles();
    start();
    call();
}
/// Follows nobody, and does not lead either. All other threads are stopped.
pub fn rest(t: &mut Thread) {
    leave_role(t);
    go_to(None, NONE, NONE);
}
/// Follows nobody, because this server is about to lead. All other threads are stopped.
pub fn leave() {
    go_to(None, NONE, NONE);
    srv().link.down.store(0, SeqCst);
}
fn leave_role(t: &mut Thread) {
    if !srv().has(gate::REPLICA) {
        goes_along();
        t.feeding = false;
    }
}
/// The stream comes from others now, and goes on where it is. All other threads are stopped.
pub fn goes_along() {
    let sv = srv();
    repl::want(feed::COPY);
    sv.feed.want(feed::RAW, true);
    // The stream of a server that led until now starts with a choice of the database.
    sv.link.db.store(0, SeqCst);
    // In a group the leader decides whether our data belongs to its history.
    sv.link.known.store(true, SeqCst);
    sv.gate(gate::REPLICA, true);
}
/// The version of the link once it goes to another server.
pub fn next_version() -> u64 {
    srv().link.version.load(SeqCst) + 1
}
pub fn changed_roles() {
    repl::adjust();
    let _ = cron::oom_score();
}
fn part(t: &mut Thread, role: u8) {
    let sv = srv();
    if !sv.has(gate::REPLICA) {
        return;
    }
    {
        let _alone = (!t.alone()).then(|| sv.store.epochs.stop_world(t.id));
        go_to(None, NONE, role);
        repl::rename(random_name(40));
        let n = sv.repl.names.lock().unwrap().clone();
        log::note(&format!(
            "Setting secondary replication ID to {}, valid up to offset: {}. New replication ID is {}",
            n.old, n.until, n.id
        ));
        sv.feed.want(feed::RAW, false);
        sv.gate(gate::REPLICA, false);
        // They come back at once, and hear the new name.
        repl::part_with_all();
        t.feeding = !t.quiet && sv.feed.on();
    }
    sv.link.down.store(0, SeqCst);
    repl::alone_since_now();
    changed("");
    if config::APPEND_ONLY.on() && !sv.log.on() {
        log::note("Restarting AOF after becoming master");
        if let Err(e) = sv.log.turn_on(t) {
            log::warn(&e);
        }
    }
    call();
}
fn go_to(to: Option<(String, u16)>, s: u8, role: u8) {
    let link = &srv().link;
    let mut l = link.to.lock().unwrap();
    *l = to;
    // The thread of the link looks at this as soon as it sees another version.
    link.role.store(role, SeqCst);
    link.version.fetch_add(1, SeqCst);
    link.state.store(s, SeqCst);
    link.owes.store(0, SeqCst);
    *link.told.lock().unwrap() = None;
}
fn changed(setting: &str) {
    srv().config.find("replicaof").expect("a known setting").put(setting);
    changed_roles();
}
/// Clients that wait would wait for changes that others make now.
pub fn unblock(t: &mut Thread) {
    let e = "UNBLOCKED force unblock from blocking operation, instance state changed (master -> replica?)";
    for i in srv().awake() {
        let w = i.waiter.lock().unwrap().clone();
        if let Some(w) = w.filter(|w| !matches!(w.why, Why::End(_)))
            && w.cancel()
        {
            w.count(t, Some(e));
            net::post(t, i.thread(), Mail::Woken { id: i.id, b: w.answer(Some(e)), sent: 0 });
            net::post(t, i.thread(), Mail::Kill { id: i.id });
        }
    }
}
/// What the primary sent before this moment may still be on its way. Waits for it, but not for long.
pub fn catch_up(t: &Thread, at: u64) {
    let (sv, until) = (srv(), clock::mono_ms() + 500);
    while sv.feed.position() < at && linked() && clock::mono_ms() < until {
        sv.store.epochs.step_aside(t.id);
        std::thread::sleep(std::time::Duration::from_micros(100));
    }
}
/// The settings may name a server to follow. Nothing is loaded yet.
pub fn at_start() -> Result<(), String> {
    let sv = srv();
    let v = sv.config.text("replicaof");
    if v.is_empty() || v.eq_ignore_ascii_case("no one") {
        return Ok(());
    }
    let (host, port) = v.rsplit_once(' ').ok_or("wrong number of arguments for 'replicaof'")?;
    let port = port.parse().map_err(|_| "Invalid master port")?;
    go_to(Some((host.into(), port)), CONNECT, NONE);
    sv.gate(gate::REPLICA, true);
    Ok(())
}
/// The data came from the disk, and with it perhaps its place in the history. All other threads are stopped.
pub fn resume(past: Option<&Past>) {
    let sv = srv();
    repl::want(feed::COPY);
    sv.feed.want(feed::RAW, true);
    sv.link.db.store(past.map_or(0, |p| p.db), SeqCst);
    sv.link.known.store(past.is_some(), SeqCst);
}
/// Starts the thread that follows, once.
pub fn start() {
    static ONE: Once = Once::new();
    ONE.call_once(|| {
        memory::thread("follow", work);
    });
}

// ---- what others ask

/// The address of our side of the link that was opened last.
static HERE: Mutex<String> = Mutex::new(String::new());
/// What a replica tells its primary: its address, empty if the one of the link is right, and its port.
pub fn announced() -> (String, u16) {
    let c = &srv().config;
    let cluster = crate::config::CLUSTER.on();
    let of_cluster = |n: &&&str| cluster || !n.starts_with("cluster-");
    let ip = ["replica-announce-ip", "cluster-announce-ip"];
    let ports = match c.on("tls-replication") {
        true => ["replica-announce-port", "cluster-announce-tls-port", "tls-port"],
        false => ["replica-announce-port", "cluster-announce-port", "port"],
    };
    let ip = ip.iter().filter(of_cluster).map(|n| c.text(n)).find(|x| !x.is_empty()).unwrap_or_default();
    (ip, ports.iter().filter(of_cluster).map(|n| c.num(n) as u16).find(|n| *n != 0).unwrap_or(0))
}
/// Hands over the address and the port at which the primary knows this server.
pub fn known_as<R>(f: impl FnOnce(&str, u16) -> R) -> R {
    let (ip, port) = announced();
    if ip.is_empty() { f(&HERE.lock().unwrap(), port) } else { f(&ip, port) }
}
/// The server this one copies from.
pub struct Upstream {
    pub host: String,
    pub port: u16,
    pub state: &'static str,
    pub offset: i64,
}
pub fn upstream() -> Option<Upstream> {
    let l = &srv().link;
    let (host, port) = l.to.lock().unwrap().clone()?;
    let state = match l.now() {
        NONE => "none",
        CONNECT => "connect",
        CONNECTING => "connecting",
        HANDSHAKE => "handshake",
        SYNC => "sync",
        _ => "connected",
    };
    Some(Upstream { host, port, state, offset: if linked() { srv().feed.position() as i64 } else { -1 } })
}
pub fn told() -> Option<Address> {
    srv().link.told.lock().unwrap().clone()
}
/// Changes of the primary arrive.
pub fn linked() -> bool {
    srv().link.now() == UP
}
/// Whether this replica has what its primary has, and hears of every change.
pub fn is_up() -> bool {
    srv().link.now() == UP
}
/// The first fields of INFO about replication.
pub fn info(f: &mut dyn FnMut(&str, String)) {
    let (sv, l, now) = (srv(), &srv().link, clock::now_ms());
    let to = l.to.lock().unwrap().clone();
    // In a group a server can wait for the choice of a leader.
    let Some((host, port)) = to.or_else(|| sv.has(gate::REPLICA).then(Default::default)) else {
        return f("role", "master".into());
    };
    let s = l.now();
    let known = s == UP || l.known.load(SeqCst);
    let at = if known { sv.feed.position() } else { 1 };
    let since = |t: &AtomicU64| (now.saturating_sub(t.load(SeqCst)) / 1000) as i64;
    f("role", "slave".into());
    f("master_host", host);
    f("master_port", port.to_string());
    f("master_link_status", if s == UP { "up" } else { "down" }.into());
    f("master_last_io_seconds_ago", if s == UP { since(&l.heard) } else { -1 }.to_string());
    f("master_sync_in_progress", ((s == SYNC) as u8).to_string());
    f("slave_read_repl_offset", if s == UP { l.read.load(SeqCst).max(at) } else { at }.to_string());
    f("slave_repl_offset", at.to_string());
    if s == SYNC {
        let (size, got) = (l.size.load(SeqCst), l.got.load(SeqCst));
        let perc = if size > 0 { got as f64 / size as f64 * 100.0 } else { 0.0 };
        f("master_sync_total_bytes", size.to_string());
        f("master_sync_read_bytes", got.to_string());
        f("master_sync_left_bytes", (size as i64 - got as i64).to_string());
        f("master_sync_perc", format!("{perc:.2}"));
        f("master_sync_last_io_seconds_ago", since(&l.heard).to_string());
    }
    if s != UP {
        let down = if l.down.load(SeqCst) == 0 { -1 } else { since(&l.down) };
        f("master_link_down_since_seconds", down.to_string());
    }
    f("slave_priority", sv.config.num("replica-priority").to_string());
    f("slave_read_only", (config::REPLICA_READ_ONLY.on() as u8).to_string());
    f("replica_announced", (sv.config.on("replica-announced") as u8).to_string());
}

// ---- the thread

/// Why a link ended.
#[derive(Debug)]
enum Stop {
    /// Another primary is wanted, or none.
    Changed,
    /// Somebody ended the connection here.
    Ended,
    /// The other side did.
    Closed,
    /// Nothing came for too long.
    Late,
    /// The other side follows this server.
    Elsewhere(String, u16),
    /// The copy is of no use, because this server is about to follow another one.
    Unwanted,
    Lost(String),
}
fn lost<T>(e: impl Into<String>) -> Result<T, Stop> {
    Err(Stop::Lost(e.into()))
}
/// Pause before the next try, in milliseconds. A server that starts again is back within a moment.
fn pause(tries: u32) -> u64 {
    if tries == 0 { 0 } else { (50 << tries.min(5)).min(1000) }
}
fn work() {
    let sv = srv();
    let (link, me) = (&sv.link, sv.workers + helper::REPLICA);
    let mail = &sv.mail[me];
    let mut t = Thread::new(me);
    t.quiet = true;
    let mut r = Runner::new(&mut t, false, ("replica", "master"));
    let mut tries = 0;
    loop {
        let version = link.version.load(SeqCst);
        let Some((host, port)) = link.to.lock().unwrap().clone() else {
            mail.poll(-1, 0, 1000);
            mail.take();
            tries = 0;
            continue;
        };
        let stop = attempt(&mut r, version, &host, port);
        let i = std::mem::replace(&mut r.me, Client::inner(state::PRIMARY)).info.clone();
        sv.clients[me].lock().unwrap().awake.remove(&i.id);
        r.cut();
        r.past = None;
        let was = link.state.load(SeqCst);
        if link.set(version, CONNECT).is_err() {
            tries = 0;
            continue;
        }
        let mut rest = pause(tries);
        match (stop, was) {
            (Stop::Changed, _) => {}
            // It brings the same changes without a detour, and it is the one that clients have to know.
            (Stop::Elsewhere(at, port), _) => {
                // Its own machine, seen from there.
                let at = if cluster::is_here(&at) { host.clone() } else { at };
                log::note(&format!("The server at {host} is a replica itself. Following its primary {at}:{port}"));
                let mut to = link.to.lock().unwrap();
                if link.version.load(SeqCst) == version {
                    *to = Some((at.clone(), port));
                    *link.told.lock().unwrap() = None;
                    drop(to);
                    changed(&format!("{at} {port}"));
                }
            }
            (Stop::Late, UP) => log::warn("MASTER timeout: no data nor PING received..."),
            (Stop::Late, SYNC) => log::warn(
                "Timeout receiving bulk data from MASTER... If the problem persists try to set the 'repl-timeout' \
                 parameter in redis.conf to a larger value.",
            ),
            (Stop::Late, _) => log::warn("Timeout connecting to the MASTER..."),
            (Stop::Ended | Stop::Closed, UP) => log::note("Connection with master lost."),
            (Stop::Ended | Stop::Closed, SYNC) => log::warn("I/O error trying to sync with MASTER: connection lost"),
            (Stop::Ended | Stop::Closed, _) => log::warn("Master did not respond to command during SYNC handshake"),
            (Stop::Lost(e), _) => log::warn(&e),
            (Stop::Unwanted, _) => {
                log::note("MASTER <-> REPLICA sync: Aborted, this server is about to follow another one");
                // Who wants that tries again now.
                rest = 1000;
            }
        }
        if was == UP {
            // A transaction that cut the link goes to its end before the link comes back.
            drop(sv.store.epochs.turn(me));
            link.down.store(clock::now_ms(), SeqCst);
            log::note("Caching the disconnected master state.");
            (tries, rest) = (0, 0);
        }
        let until = clock::now_ms() + rest;
        tries += 1;
        while link.version.load(SeqCst) == version && clock::now_ms() < until {
            mail.poll(-1, 0, (until - clock::now_ms().min(until)) as i32);
            mail.take();
        }
        let how = if was == UP { "" } else { " after failure" };
        log::note(&format!("Reconnecting to MASTER {host}:{port}{how}"));
    }
}
/// The copy is complete, or it is gone. All other threads are stopped.
fn goes_no_more() {
    let sv = srv();
    sv.gate(gate::LOADING | gate::ASIDE, false);
    sv.link.copy.store(0, SeqCst);
    // Somebody may wait to name another primary.
    net::resume();
}
/// One connection, from its start to its end.
fn attempt(r: &mut Runner, version: u64, host: &str, port: u16) -> Stop {
    let e = (|| {
        let link = &srv().link;
        link.set(version, CONNECTING)?;
        // Who asked before the old connection ended asks again.
        link.role.store(NONE, SeqCst);
        log::note(&format!("Connecting to MASTER {host}:{port}"));
        log::note("MASTER <-> REPLICA sync started");
        let s = std::net::TcpStream::from(connect(host, port, version)?);
        *HERE.lock().unwrap() = s.local_addr().map_or(String::new(), |a| a.ip().to_string());
        let fd = OwnedFd::from(s);
        log::note("Non blocking connect for SYNC fired the event.");
        link.set(version, HANDSHAKE)?;
        let mut w = Wire::new(fd, version, r);
        if srv().config.on("tls-replication") {
            w.encrypt(host)?;
        }
        w.hello()?;
        match w.begin(r)? {
            Start::GoOn => {}
            Start::All(p) => {
                link.set(version, SYNC)?;
                w.copy(r, p)?;
            }
        }
        link.set(version, UP)?;
        let e = w.stream(r);
        if matches!(e, Err(Stop::Changed)) && link.role.load(SeqCst) == TAKEN && !w.mine.is_empty() {
            w.part();
        }
        e
    })();
    match e {
        Ok(never) => match never {},
        Err(e) => e,
    }
}
fn connect(host: &str, port: u16, version: u64) -> Result<OwnedFd, Stop> {
    use std::net::ToSocketAddrs;
    let sv = srv();
    let mail = &sv.mail[sv.workers + helper::REPLICA];
    let no = |e: &dyn std::fmt::Display| Stop::Lost(format!("Unable to connect to MASTER: {e}"));
    let list = (host, port).to_socket_addrs().map_err(|e| no(&text::os(&e)))?;
    let from = sv.config.text("bind-source-addr");
    let mut last = Stop::Lost("Unable to connect to MASTER: the name has no address".into());
    for a in list {
        let fd = match net::connect(a, &from) {
            Ok(fd) => fd,
            Err(e) => {
                last = no(&text::os(&e));
                continue;
            }
        };
        let end = clock::now_ms() + timeout();
        loop {
            if srv().link.version.load(SeqCst) != version {
                return Err(Stop::Changed);
            }
            let now = clock::now_ms();
            if now >= end {
                last = Stop::Late;
                break;
            }
            mail.take();
            if mail.poll(fd.as_raw_fd(), libc::POLLOUT, (end - now).min(1000) as i32) {
                match net::error_of(fd.as_raw_fd()) {
                    None => return Ok(fd),
                    Some(e) => last = Stop::Lost(format!("Error condition on socket for SYNC: {}", text::os(&e))),
                }
                break;
            }
        }
    }
    Err(last)
}
fn timeout() -> u64 {
    config::REPL_TIMEOUT.get().max(1) as u64 * 1000
}

/// What the primary gives us.
enum Start {
    GoOn,
    /// All data, and the place in the history that it belongs to if the primary knows such things.
    All(Option<Past>),
}
enum Never {}

/// Bytes read at once.
const READ: usize = 1 << 20;
/// Commands that run before others may stop all threads.
const TURN: usize = 256;
/// Milliseconds until a primary hears how far we are, when something came. Otherwise it hears it once a second.
const SOON: u64 = 50;
/// So much may wait here while clients are paused.
const WAITS: usize = 256 << 20;
/// The connection to a primary.
struct Wire {
    fd: OwnedFd,
    tls: Option<Session>,
    version: u64,
    /// Our number among the clients.
    id: u64,
    /// What came in. The part before `at` is used.
    b: Vec<u8>,
    at: usize,
    /// Where the parts of a command lie in `b`.
    places: Vec<(u32, u32)>,
    /// When a sign of life went out last.
    told: u64,
    /// The primary knows no places in the history.
    old: bool,
    /// Why a read failed.
    why: Option<Stop>,
    /// What others see of this connection.
    info: Arc<Info>,
    /// What the primary heard about our address. Empty: it does not want to know.
    mine: String,
}
impl Drop for Wire {
    fn drop(&mut self) {
        // The descriptor goes right after this.
        *self.info.given_back.lock().unwrap() = true;
    }
}
impl Wire {
    fn new(fd: OwnedFd, version: u64, r: &mut Runner) -> Wire {
        let sv = srv();
        let raw = fd.as_raw_fd();
        net::option(raw, libc::IPPROTO_TCP, libc::TCP_NODELAY, 1);
        net::keepalive(raw, config::REPL_TIMEOUT.get() as i32);
        let (addr, laddr) = net::names(raw);
        let (id, now, me) = (sv.next_client.fetch_add(1, SeqCst), clock::now_ms(), sv.workers + helper::REPLICA);
        r.me = Client::of_server(
            Info {
                id,
                fd: raw,
                thread: me.into(),
                addr,
                laddr,
                since: now,
                last: now.into(),
                queued: (-1).into(),
                redir: (-1).into(),
                ..Default::default()
            },
            state::PRIMARY,
        );
        // The descriptor belongs to this link.
        r.me.net.fd = -1;
        r.me.show();
        sv.clients[me].lock().unwrap().awake.insert(id, r.me.info.clone());
        sv.link.heard.store(now, SeqCst);
        sv.link.id.store(id, SeqCst);
        let info = r.me.info.clone();
        Wire {
            fd,
            tls: None,
            version,
            id,
            b: vec![],
            at: 0,
            places: vec![],
            told: now,
            old: false,
            why: None,
            info,
            mine: String::new(),
        }
    }
    /// From here on nobody else can read what goes over the connection, or change it.
    fn encrypt(&mut self, host: &str) -> Result<(), Stop> {
        let no = |e: String| Stop::Lost(format!("Unable to connect to MASTER: {e}"));
        let (mut t, fd) = (Session::connect(host).map_err(no)?, self.fd.as_raw_fd());
        let end = clock::now_ms() + timeout();
        loop {
            t.flush(fd);
            if t.ready && !t.waits_to_write() {
                self.tls = Some(t);
                return Ok(());
            }
            match t.recv(fd, &mut self.b) {
                Ok(_) if t.over => return Err(Stop::Closed),
                Ok(_) => continue,
                Err(e) if matches!(e.kind(), ErrorKind::WouldBlock | ErrorKind::Interrupted) => {}
                Err(e) => return Err(no(e.to_string())),
            }
            self.look()?;
            let now = clock::now_ms();
            if now >= end {
                return Err(Stop::Late);
            }
            if !t.ready || t.waits_to_write() {
                let more = if t.waits_to_write() { libc::POLLOUT } else { 0 };
                self.wait(libc::POLLIN | more, end - now);
            }
        }
    }
    /// Reads what is there into `b`. Tells how much came, 0 at the end.
    fn recv(&mut self) -> std::io::Result<usize> {
        if let Some(t) = &mut self.tls {
            return t.recv(self.fd.as_raw_fd(), &mut self.b);
        }
        let spare = self.b.spare_capacity_mut();
        // SAFETY: the system writes into memory that belongs to the buffer.
        let n = unsafe { libc::recv(self.fd.as_raw_fd(), spare.as_mut_ptr() as *mut _, spare.len(), 0) };
        let n = usize::try_from(n).map_err(|_| Error::last_os_error())?;
        // SAFETY: so many bytes were written.
        unsafe { self.b.set_len(self.b.len() + n) };
        Ok(n)
    }
    /// Hands bytes to the connection. Tells how many it took.
    fn push(&mut self, b: &[u8]) -> std::io::Result<usize> {
        let fd = self.fd.as_raw_fd();
        let n = match &mut self.tls {
            Some(t) => t.write(fd, b),
            // SAFETY: the bytes stay where they are during the call.
            None => unsafe { libc::send(fd, b.as_ptr() as *const _, b.len(), libc::MSG_NOSIGNAL) },
        };
        usize::try_from(n).map_err(|_| Error::last_os_error())
    }
    /// Whether anybody still wants this link.
    fn look(&self) -> Result<(), Stop> {
        let sv = srv();
        if sv.link.version.load(SeqCst) != self.version {
            return Err(Stop::Changed);
        }
        if sv.link.copy.load(SeqCst) == UNWANTED {
            return Err(Stop::Unwanted);
        }
        let mails = sv.mail[sv.workers + helper::REPLICA].take();
        match mails.iter().any(|m| matches!(m, Mail::Kill { id } if *id == self.id)) {
            true => Err(Stop::Ended),
            false => Ok(()),
        }
    }
    /// Reads what is there. Waits for something, but not longer than `until`, or until this thread is called. Returns
    /// how much came.
    fn more(&mut self, room: usize, until: u64) -> Result<usize, Stop> {
        let sv = srv();
        if self.at == self.b.len() {
            self.b.clear();
            self.at = 0;
        } else if self.at > 0 && self.b.capacity() - self.b.len() < room.max(READ / 4) {
            self.b.drain(..self.at);
            self.at = 0;
        }
        if self.b.capacity() - self.b.len() < room.max(READ / 4) {
            self.b.reserve(room.max(READ));
        }
        for wait in [true, false] {
            if sv.has(gate::PAUSED) && self.b.len() - self.at > WAITS {
                // The rest waits at the primary.
                sv.link.heard.store(clock::now_ms(), Relaxed);
                if self.wait(0, 100) {
                    std::thread::sleep(std::time::Duration::from_millis(10));
                }
                self.look()?;
                break;
            }
            match self.recv() {
                Ok(0) => return Err(Stop::Closed),
                Ok(n) => {
                    sv.link.heard.store(clock::now_ms(), Relaxed);
                    sv.repl.bytes_in.fetch_add(n as u64, Relaxed);
                    return Ok(n);
                }
                Err(e) if matches!(e.kind(), ErrorKind::WouldBlock | ErrorKind::Interrupted) => {}
                // The other side told why it does not want to talk to us.
                Err(e) if self.tls.is_some() && e.kind() == ErrorKind::InvalidData => return lost(&e.to_string()),
                Err(_) => return Err(Stop::Closed),
            }
            self.look()?;
            let now = clock::now_ms();
            if !wait || now >= until || !self.wait(libc::POLLIN, until - now) {
                break;
            }
        }
        Ok(0)
    }
    /// Waits until the connection is ready for this. False: the time is over, or somebody called.
    fn wait(&self, events: i16, ms: u64) -> bool {
        let sv = srv();
        sv.mail[sv.workers + helper::REPLICA].poll(self.fd.as_raw_fd(), events, ms.min(1000) as i32)
    }
    /// Waits until something came.
    fn need(&mut self, room: usize) -> Result<usize, Stop> {
        loop {
            let end = srv().link.heard.load(Relaxed) + timeout();
            let n = self.more(room, end)?;
            if n > 0 {
                return Ok(n);
            }
            if clock::now_ms() >= end {
                return Err(Stop::Late);
            }
        }
    }
    fn send(&mut self, mut b: &[u8]) -> Result<(), Stop> {
        let end = clock::now_ms() + timeout();
        while !b.is_empty() || self.tls.as_ref().is_some_and(|t| t.waits_to_write()) {
            match self.push(b) {
                Ok(n) => {
                    b = &b[n..];
                    continue;
                }
                Err(e) if e.kind() == ErrorKind::WouldBlock => {}
                Err(e) if e.kind() == ErrorKind::Interrupted => continue,
                Err(_) => return Err(Stop::Closed),
            }
            self.look()?;
            let now = clock::now_ms();
            if now >= end {
                return Err(Stop::Late);
            }
            self.wait(libc::POLLOUT, end - now);
        }
        self.told = clock::now_ms();
        Ok(())
    }
    fn ask(&mut self, a: &[&[u8]]) -> Result<(), Stop> {
        let mut b = vec![];
        encode(&mut b, a);
        self.send(&b)
    }
    /// The next line. Empty ones only say that the other side is still there.
    fn line(&mut self) -> Result<String, Stop> {
        loop {
            if let Some(n) = self.b[self.at..].iter().position(|c| *c == b'\n') {
                let l = text::lossy(self.b[self.at..self.at + n].trim_ascii());
                self.at += n + 1;
                if !l.is_empty() {
                    return Ok(l);
                }
                continue;
            }
            if self.b.len() - self.at > 64 << 10 {
                return lost("The primary sent a line without an end.");
            }
            self.need(0)?;
        }
    }
    /// The primary shall not give up while something takes long here.
    fn alive(&mut self) {
        let now = clock::now_ms();
        if now >= self.told + 1000 {
            self.told = now;
            let _ = self.push(b"\n");
        }
    }

    // ---- the start

    /// Tells who we are.
    fn hello(&mut self) -> Result<(), Stop> {
        let sv = srv();
        // A leader that gave the data back answers this when that is certain, and it needs this server for that.
        if !sv.group.on() {
            self.ask(&[b"PING"])?;
            let l = self.line()?;
            // The last one is what a server says that gave its data back: whoever follows it has to hear that.
            let fine = ["+", "-NOAUTH", "-NOPERM", "-ERR operation not permitted", "-READONLY"];
            if !fine.iter().any(|x| l.starts_with(x)) {
                return lost(format!("Error reply to PING from master: '{l}'"));
            }
            log::note("Master replied to PING, replication can continue...");
        }
        let c = |name: &str| sv.config.text(name);
        let (user, password) = (c("primaryuser"), c("primaryauth"));
        let (ip, port) = announced();
        let mut all = vec![];
        if !password.is_empty() {
            match user.is_empty() {
                true => encode(&mut all, &[b"AUTH", password.as_bytes()]),
                false => encode(&mut all, &[b"AUTH", user.as_bytes(), password.as_bytes()]),
            }
        }
        encode(&mut all, &[b"REPLCONF", b"listening-port", port.to_string().as_bytes()]);
        if !ip.is_empty() {
            encode(&mut all, &[b"REPLCONF", b"ip-address", ip.as_bytes()]);
        }
        encode(&mut all, &[b"REPLCONF", b"capa", b"eof", b"capa", b"psync2"]);
        encode(&mut all, &[b"REPLCONF", b"version", crate::cmd::info::VERSION.as_bytes()]);
        let member = sv.group.on().then(|| sv.group.hello(self.version).ok_or(Stop::Changed)).transpose()?;
        if let Some(m) = &member {
            encode(&mut all, &[b"REPLCONF", b"densor-group", m.as_bytes()]);
        }
        let mine = if config::CLUSTER.on() { Address::for_primary() } else { String::new() };
        if !mine.is_empty() {
            encode(&mut all, &[b"REPLCONF", b"densor-address", mine.as_bytes()]);
        }
        self.send(&all)?;
        if !password.is_empty() {
            let l = self.line()?;
            if let Some(e) = l.strip_prefix('-') {
                return lost(format!("Unable to AUTH to MASTER: -{e}"));
            }
        }
        let mut l = String::new();
        for what in ["listening-port", "ip-address", "capa", "version", "densor-group", "densor-address"] {
            let said = match what {
                "ip-address" => !ip.is_empty(),
                "densor-group" => member.is_some(),
                "densor-address" => !mine.is_empty(),
                _ => true,
            };
            if !said {
                continue;
            }
            l = self.line()?;
            if what == "densor-group" && l.starts_with('-') {
                return lost(format!("The leader of the group does not take this server: {l}"));
            }
            if l.starts_with('-') {
                log::note(&format!("(Non critical) Master does not understand REPLCONF {what}: {l}"));
            }
        }
        let Some(a) = l.strip_prefix("+OK ").and_then(|l| Address::read(l.as_bytes())) else { return Ok(()) };
        if let Some((host, port)) = a.primary().filter(|_| member.is_none()) {
            return Err(Stop::Elsewhere(host, port));
        }
        self.mine = mine;
        let _to = sv.link.to.lock().unwrap();
        if sv.link.version.load(SeqCst) == self.version {
            *sv.link.told.lock().unwrap() = Some(a);
        }
        Ok(())
    }
    /// Asks for what is missing here.
    fn begin(&mut self, r: &mut Runner) -> Result<Start, Stop> {
        let sv = srv();
        let (at, id) = (sv.feed.position(), sv.repl.names.lock().unwrap().id.clone());
        let known = sv.link.known.load(SeqCst);
        if crate::cmd::debug::PAUSE_BEFORE_PSYNC.swap(false, Relaxed) {
            // SAFETY: stops this process until somebody lets it go on.
            unsafe { libc::raise(libc::SIGSTOP) };
        }
        // The other one shall take over the role that this server had until now.
        let hand = sv.failover.goes();
        let from = (at + 1).to_string();
        let mut q = [&b"PSYNC"[..], id.as_bytes(), from.as_bytes(), b"FAILOVER"];
        if known {
            log::note(&format!("Trying a partial resynchronization (request {id}:{from})."));
        } else {
            log::note("Partial resynchronization not possible (no cached master)");
            (q[1], q[2]) = (b"?", b"-1");
        }
        self.ask(&q[..3 + hand as usize])?;
        let mut l = self.line()?;
        if hand && l.contains("can't be sent to a master") {
            // An earlier request got there, and only its answer was lost.
            self.ask(&q[..3])?;
            l = self.line()?;
        }
        if hand && !["+CONTINUE", "+FULLRESYNC"].iter().any(|x| l.starts_with(x)) {
            log::note(&format!("The replica does not take over: {l}"));
            sv.failover.stop(r.t, "Failover target rejected psync request");
            return Err(Stop::Changed);
        }
        if let Some(x) = l.strip_prefix("+FULLRESYNC") {
            let mut w = x.split_whitespace();
            let new = w.next().filter(|x| x.len() == 40).zip(w.next().and_then(|x| x.parse().ok()));
            let Some((id, at)) = new else {
                log::warn("Master replied with wrong +FULLRESYNC syntax.");
                self.old = true;
                return Ok(Start::All(None));
            };
            log::note(&format!("Full resync from master: {id}:{at}"));
            sv.failover.done(r.t);
            return Ok(Start::All(Some(Past { id: id.into(), at, db: 0 })));
        }
        if let Some(new) = l.strip_prefix("+CONTINUE") {
            if !known {
                return lost("The primary wants to go on where nothing is.");
            }
            log::note("Successful partial resynchronization with master.");
            let new = new.trim();
            {
                let _alone = sv.store.epochs.stop_world(r.t.id);
                self.look()?;
                if new.len() == 40 && new != id {
                    repl::rename(new.into());
                    log::note(&format!("Master replication ID changed to {new}"));
                    // Our own replicas come back and hear the new name.
                    repl::part_with_all();
                }
            }
            sv.failover.done(r.t);
            crate::mirror::goes_on(at);
            let id = sv.repl.names.lock().unwrap().id.clone();
            r.past = Some(Past { id, at, db: sv.link.db() });
            r.me.db = sv.link.db();
            log::note("MASTER <-> REPLICA sync: Master accepted a Partial Resynchronization.");
            return Ok(Start::GoOn);
        }
        if ["-NOMASTERLINK", "-LOADING", "-BUSY"].iter().any(|x| l.starts_with(x)) {
            return lost(format!("Master is currently unable to PSYNC but should be in the future: {l}"));
        }
        if l.starts_with("-ERR") {
            log::note(&format!("Master does not support PSYNC or is in error state (reply: {l})"));
        } else {
            log::warn(&format!("Unexpected reply to PSYNC from master: {l}"));
        }
        log::note("Retrying with SYNC...");
        self.old = true;
        self.send(b"SYNC\r\n")?;
        Ok(Start::All(None))
    }

    // ---- all data

    fn copy(&mut self, r: &mut Runner, past: Option<Past>) -> Result<(), Stop> {
        let sv = srv();
        let link = &sv.link;
        [&link.size, &link.got].iter().for_each(|x| x.store(0, SeqCst));
        let head = self.line()?;
        if let Some(e) = head.strip_prefix('-') {
            return lost(format!("MASTER aborted replication with an error: {e}"));
        }
        let Some(size) = head.strip_prefix('$') else {
            return lost(format!(
                "Bad protocol from MASTER, the first byte is not '$' (we received '{head}'), are you sure the host and \
                 port are right?"
            ));
        };
        let mark = size.strip_prefix("EOF:").filter(|m| m.len() == 40);
        let size = if mark.is_some() { 0 } else { size.parse().unwrap_or(0) };
        link.size.store(size, SeqCst);
        let how = sv.config.text("repl-diskless-load");
        let aside = how == "swapdb";
        let direct = match &how[..] {
            "on-empty-db" => sv.store.keys() == 0,
            "flush-before-load" | "swapdb" => true,
            _ => false,
        };
        let to = if direct { "parser" } else { "disk" };
        log::note(&match mark {
            Some(_) => format!("MASTER <-> REPLICA sync: receiving streamed RDB from master with EOF to {to}"),
            None => format!("MASTER <-> REPLICA sync: receiving {size} bytes from master to {to}"),
        });
        let file = if direct { None } else { Some(self.to_file(mark, size)?) };
        if sv.save.job() == save::SAVE {
            log::note(&format!(
                "Replica is about to load the RDB file received from the master, but there is a pending RDB child \
                 running. Killing process {} and removing its temp file to avoid any race",
                std::process::id()
            ));
            save::stop();
        }
        let file = file.map(|tmp| {
            let to = save::paths().0;
            sv.group.puts_aside(&to.to_string_lossy());
            files::rename(&tmp, &to).map(|()| to.clone()).map_err(|e| {
                let _ = files::remove(&tmp);
                Stop::Lost(format!(
                    "Failed trying to rename the temp DB into {} in MASTER <-> REPLICA synchronization: {}",
                    to.display(),
                    text::os(&e)
                ))
            })
        });
        let file = file.transpose()?;
        self.take_over(r, past, aside, file, mark, size)
    }
    /// Writes the copy to a file, and returns its name.
    fn to_file(&mut self, mark: Option<&str>, size: u64) -> Result<std::path::PathBuf, Stop> {
        let name = format!("temp-{}.{}.rdb", clock::now_ms() / 1000, std::process::id());
        let mut f = File::create(&name).map_err(|e| {
            let e = text::os(&e);
            Stop::Lost(format!("Opening the temp file needed for MASTER <-> REPLICA synchronization: {e}"))
        })?;
        let r = self.receive(&mut f, mark, size);
        let r = r.and_then(|()| {
            f.sync_all().map_err(|e| {
                let e = text::os(&e);
                let what = "Failed trying to sync the temp DB to disk in MASTER <-> REPLICA synchronization";
                Stop::Lost(format!("{what}: {e}"))
            })
        });
        if r.is_err() {
            let _ = files::remove(&name);
        }
        r.map(|()| name.into())
    }
    fn receive(&mut self, f: &mut File, mark: Option<&str>, size: u64) -> Result<(), Stop> {
        let link = &srv().link;
        let (mut got, mut begun) = (0u64, 0u64);
        // The end of what came, to find the mark in it.
        let mut last = vec![];
        loop {
            let have = &self.b[self.at..];
            let n = if mark.is_some() { have.len() } else { have.len().min((size - got) as usize) };
            let have = &have[..n];
            f.write_all(have).map_err(|e| {
                let what = "Write error or short write writing to the DB dump file needed for MASTER <-> REPLICA \
                            synchronization";
                Stop::Lost(format!("{what}: {}", text::os(&e)))
            })?;
            if mark.is_some() {
                last.extend_from_slice(&have[n.saturating_sub(40)..]);
                last.drain(..last.len().saturating_sub(40));
            }
            self.at += n;
            got += n as u64;
            link.got.store(got, Relaxed);
            // The disk begins early, so that the wait at the end is short.
            if got - begun >= 8 << 20 {
                // SAFETY: a plain call with a descriptor of ours.
                unsafe {
                    libc::sync_file_range(
                        f.as_raw_fd(),
                        begun as i64,
                        (got - begun) as i64,
                        libc::SYNC_FILE_RANGE_WRITE,
                    )
                };
                begun = got;
            }
            match mark {
                Some(m) if last == m.as_bytes() => {
                    return f.set_len(got - 40).map_err(|e| Stop::Lost(text::os(&e)));
                }
                None if got == size => return Ok(()),
                _ => {}
            }
            self.need(READ)?;
        }
    }
    /// Files that this server had before it came to its group are not written over. `file`: the last save is new already.
    fn puts_aside(&self, file: bool) {
        let g = &srv().group;
        if !file {
            g.puts_aside(&save::paths().0.to_string_lossy());
        }
        g.puts_aside(&srv().config.text("appenddirname"));
    }
    /// Puts the copy in the place of our data. Without a file it comes from the connection meanwhile. `aside`: our data
    /// stays until all of the copy is here, and clients can still read it when it has the same history.
    fn take_over(
        &mut self,
        r: &mut Runner,
        past: Option<Past>,
        aside: bool,
        file: Option<std::path::PathBuf>,
        mark: Option<&str>,
        size: u64,
    ) -> Result<(), Stop> {
        let sv = srv();
        let (link, me) = (&sv.link, r.t.id);
        {
            // From here on nobody can choose another primary before this copy has come to its end, see `gives_up`.
            let _alone = sv.store.epochs.stop_world(me);
            self.look()?;
            if sv.group.on() && !sv.group.loses(self.version) {
                return lost("The leader of the group changed, so this copy is of no use.");
            }
            let same = aside && past.as_ref().is_some_and(|p| p.id == sv.repl.names.lock().unwrap().id);
            sv.gate(if same { gate::ASIDE } else { gate::LOADING }, true);
            link.copy.store(GOES_IN, SeqCst);
            if !aside {
                link.known.store(false, SeqCst);
                repl::part_with_all();
            }
        }
        if !aside {
            if sv.log.on() {
                sv.log.turn_off(r.t);
            }
            self.puts_aside(file.is_some());
            log::note("MASTER <-> REPLICA sync: Flushing old data");
            r.t.now = clock::now_ms();
            let _alone = sv.store.epochs.stop_world(me);
            crate::cmd::keys::empty_all(r.t, None);
            if sv.group.on() {
                sv.group.empty();
            }
        }
        self.alive();
        log::note("MASTER <-> REPLICA sync: Loading DB in memory");
        let begun = clock::mono_ms();
        let done = self.load(r, aside, file.as_deref(), mark, size);
        let (keys, db, terms, away, time) = match done {
            Ok(x) => x,
            Err(e) => {
                let from = if file.is_some() { "disk" } else { "socket" };
                log::warn(&format!(
                    "Failed trying to load the MASTER synchronization DB from {from}, check server logs."
                ));
                let _alone = sv.store.epochs.stop_world(me);
                if aside {
                    log::note("MASTER <-> REPLICA sync: Discarding temporary DB in background");
                    sv.store.discard();
                } else {
                    crate::cmd::keys::empty_all(r.t, None);
                }
                goes_no_more();
                return Err(self.why.take().unwrap_or(Stop::Lost(e)));
            }
        };
        let secs = (clock::mono_ms() - begun) as f64 / 1000.0;
        log::note(&format!("Done loading RDB, keys loaded: {keys}, in {secs:.3} seconds"));
        let mut past = past.unwrap_or_else(|| Past { id: random_name(40), at: 0, db: 0 });
        past.db = db;
        if aside {
            if sv.log.on() {
                sv.log.turn_off(r.t);
            }
            self.puts_aside(file.is_some());
        }
        {
            let _alone = sv.store.epochs.stop_world(me);
            if aside {
                log::note("MASTER <-> REPLICA sync: Swapping active DB with loaded DB");
                r.t.now = clock::now_ms();
                crate::cmd::keys::show_hidden(r.t);
                log::note("MASTER <-> REPLICA sync: Discarding old DB in background");
                repl::part_with_all();
            }
            link.forget_own();
            repl::move_to(&past);
            crate::mirror::moved(away, past.at);
            crate::changes::moved(time, &past);
            if sv.group.on() {
                sv.group.moved(terms);
            }
            link.db.store(db, SeqCst);
            link.known.store(!self.old, SeqCst);
            if file.is_some() {
                // The file is a save of what is here.
                sv.unsaved_from.store(sv.sum(|s| &s.dirty), Relaxed);
            }
            goes_no_more();
        }
        r.me.db = db;
        r.past = Some(past);
        log::note("MASTER <-> REPLICA sync: Finished with success");
        if config::APPEND_ONLY.on()
            && let Err(e) = sv.log.turn_on(r.t)
        {
            log::warn(&e);
        }
        if let Some(f) = file
            && sv.config.on("rdb-del-sync-files")
            && !config::APPEND_ONLY.on()
            && save::points().is_empty()
        {
            log::note("Removing the RDB file obtained from the master. This replica has persistence disabled");
            let _ = files::remove(f);
        }
        // Who waits for keys that are other ones now hears about it.
        sv.store.epochs.enter(me);
        r.t.sync_clock();
        exec::serve(r.t);
        sv.store.epochs.leave(me);
        repl::wake();
        Ok(())
    }
    /// Reads the copy into the store. Returns the number of keys, the database that the stream goes on with, the leaders
    /// of a group that wrote it, who has the data now if it went back, and the time of the last mark.
    fn load(
        &mut self,
        r: &mut Runner,
        aside: bool,
        file: Option<&std::path::Path>,
        mark: Option<&str>,
        size: u64,
    ) -> Result<(u64, usize, densor_group::Past, Option<crate::mirror::Note>, Option<u64>), String> {
        let sv = srv();
        let mut l = save::Loader::new(r.t, true);
        l.aside = aside;
        // The primary tells when keys are over.
        l.now = 0;
        let end = match file {
            Some(path) => {
                let f = File::open(path).map_err(|e| text::os(&e))?;
                sv.save.load.begin(f.metadata().map_or(0, |m| m.len()));
                let f = Alive { from: save::Counting(f), wire: self };
                save::load_from(&mut l, &mut BufReader::with_capacity(READ, f))
            }
            None => {
                sv.save.load.begin(size);
                save::load_from(&mut l, self)
            }
        };
        let end = end.map_err(|e| e.to_string())?;
        let db = l.aux.iter().find(|a| a.0 == b"repl-stream-db").and_then(|a| text::int(&a.1));
        let db = db.map_or(0, |n| n.clamp(0, sv.store.dbs() as i64 - 1) as usize);
        let keys = l.keys;
        let terms = l.aux.iter().find_map(|(k, v)| crate::group::of_head(k, v)).unwrap_or_default();
        let away = l.aux.iter().find_map(|(k, v)| crate::mirror::of_head(k, v));
        let time = l.aux.iter().find_map(|(k, v)| crate::changes::of_head(k, v));
        if file.is_none() {
            match mark {
                None if end != size => return Err(format!("the copy has {end} bytes instead of {size}")),
                Some(m) => {
                    let mut got = [0; 40];
                    self.read_exact(&mut got).map_err(|e| e.to_string())?;
                    if got != m.as_bytes() {
                        return Err("Replication stream EOF marker is broken".into());
                    }
                }
                _ => {}
            }
        }
        if aside {
            script::load_libraries(&l.libraries, script::Policy::Flush)?;
        }
        Ok((keys, db, terms, away, time))
    }

    // ---- the stream

    fn stream(&mut self, r: &mut Runner) -> Result<Never, Stop> {
        let sv = srv();
        let link = &sv.link;
        let place = |r: &Runner| r.past.as_ref().map_or(0, |p| p.at);
        self.ack(r)?;
        // When we told how far we are, and what we told.
        let (mut told, mut at) = (clock::now_ms(), place(r));
        loop {
            if link.role.load(SeqCst) == HAND_OVER {
                link.role.store(NONE, SeqCst);
                self.ask(&[b"REPLCONF", b"densor-role", b"hand-over"])?;
            }
            let need = self.run(r)?;
            crate::evict::relieve(r.t);
            let (now, owes) = (clock::now_ms(), link.owes.load(SeqCst));
            let synced = owes != 0 && sv.log.whole() && sv.log.synced() >= owes;
            if synced {
                link.owes.store(0, SeqCst);
            }
            // A primary that holds its writes until we have everything, as FAILOVER does, hears it soon.
            let next = |told: u64, at: u64| told + if at == place(r) { 1000 } else { SOON };
            // The leader of a group answers its clients when it hears this.
            let member = sv.group.on() && at != place(r) && self.owes_nothing(place(r));
            if synced || member || now >= next(told, at) {
                (told, at) = (now, place(r));
                r.me.show();
                r.me.info.last.store(now, Relaxed);
                self.ack(r)?;
                // The settings may be others now.
                let mine = if self.mine.is_empty() { String::new() } else { Address::for_primary() };
                if mine != self.mine {
                    self.ask(&[b"REPLCONF", b"densor-address", mine.as_bytes()])?;
                    self.mine = mine;
                }
            }
            if need == 0 {
                self.look()?;
                continue;
            }
            let next = told + if at == place(r) { 1000 } else { SOON };
            self.more(need, next)?;
            let at = r.past.as_ref().map_or(0, |p| p.at) + (self.b.len() - self.at) as u64;
            link.read.store(at, Relaxed);
            if clock::now_ms() > link.heard.load(Relaxed) + timeout() {
                return Err(Stop::Late);
            }
        }
    }
    /// Tells the primary that this server has its role now, and throws away what still comes until it ends the
    /// connection. Ending it here with something unread could take the message along.
    fn part(&mut self) {
        let mut b = vec![];
        encode(&mut b, &[b"REPLCONF", b"densor-role", b"taken-over"]);
        let (mut at, end) = (0, clock::now_ms() + 1000);
        let later = |e: &Error| matches!(e.kind(), ErrorKind::WouldBlock | ErrorKind::Interrupted);
        while clock::now_ms() < end {
            let mut events = libc::POLLIN;
            if at < b.len() || self.tls.as_ref().is_some_and(|t| t.waits_to_write()) {
                match self.push(&b[at..]) {
                    Ok(n) => {
                        at += n;
                        continue;
                    }
                    Err(e) if later(&e) => events |= libc::POLLOUT,
                    Err(_) => return,
                }
            }
            self.b.clear();
            self.at = 0;
            self.b.reserve(READ);
            match self.recv() {
                Ok(0) => return,
                Ok(_) => continue,
                Err(e) if later(&e) => {}
                Err(_) => return,
            }
            // Only empties the mail: it says every time that this link is not wanted any more.
            let _ = self.look();
            self.wait(events, end.saturating_sub(clock::now_ms()));
        }
    }
    /// Whether a leader can hear now that everything before this place is here. If the disk has to have it first, the disk
    /// is asked, and it calls this thread.
    fn owes_nothing(&self, at: u64) -> bool {
        let sv = srv();
        if !sv.group.asks_disk() || sv.log.synced() >= at {
            return true;
        }
        sv.link.owes.store(at.max(1), SeqCst);
        sv.log.sync_soon(at);
        false
    }
    /// Tells how far we are.
    fn ack(&mut self, r: &Runner) -> Result<(), Stop> {
        let at = r.past.as_ref().map_or(0, |p| p.at);
        self.ack_at(at)
    }
    fn ack_at(&mut self, at: u64) -> Result<(), Stop> {
        if self.old {
            return Ok(());
        }
        let sv = srv();
        let (a, disk) = (at.to_string(), sv.log.synced().min(at).to_string());
        let mut words = vec![&b"REPLCONF"[..], b"ACK", a.as_bytes()];
        if sv.log.whole() {
            words.extend([&b"FACK"[..], disk.as_bytes()]);
        }
        let held = sv.group.on().then(|| sv.group.confirms(self.version)).flatten().map(|n| n.to_string());
        if let Some(n) = &held {
            words.extend([&b"HELD"[..], n.as_bytes()]);
        }
        self.ask(&words)
    }
    /// Runs commands that are there, in one turn. Returns how many bytes are missing for the next one, 0 when it may be
    /// there already.
    fn run(&mut self, r: &mut Runner) -> Result<usize, Stop> {
        const LIMITS: Limits = Limits { bulk: u32::MAX as usize, line: 64 << 10, trusted: true };
        if self.at == self.b.len() {
            return Ok(1);
        }
        let sv = srv();
        let (link, me) = (&sv.link, r.t.id);
        sv.store.epochs.enter(me);
        let changed = link.version.load(SeqCst) != self.version;
        if changed || sv.has(gate::PAUSED) {
            sv.store.epochs.leave(me);
            // During a pause the changes wait here. `net::resume` calls this thread.
            return if changed { Err(Stop::Changed) } else { Ok(1) };
        }
        r.t.quiet = true;
        r.t.sync_clock();
        let begun = r.past.as_ref().map_or(0, |p| p.at);
        // What lies before `start` is in our stream already.
        let (mut start, mut need, mut asked, mut bad) = (self.at, 0, None, None);
        let (first, mut last) = (start, start);
        let mut places = std::mem::take(&mut self.places);
        for _ in 0..TURN {
            if self.at == self.b.len() {
                need = 1;
                break;
            }
            places.clear();
            match parse(&self.b, self.at, &mut places, &LIMITS) {
                Parsed::Done(end) if !places.is_empty() => {
                    let word = |i: usize| places.get(i).map_or(&b""[..], |p| &self.b[p.0 as usize..p.1 as usize]);
                    if word(1).eq_ignore_ascii_case(b"getack") && word(0).eq_ignore_ascii_case(b"replconf") {
                        asked = Some((begun + (self.at - first) as u64, word(2) == b"!"));
                    } else if let Some(term) = crate::group::term_of(&self.b, &places) {
                        r.term(term, &self.b[start..self.at], &self.b[self.at..end]);
                        crate::mirror::begins(term);
                        start = end;
                    } else {
                        if let Some(ms) = crate::feed::time_of(&self.b, &places).filter(|_| r.me.multi.is_none()) {
                            r.pass_on(&self.b[start..self.at]);
                            start = self.at;
                            r.past.iter().for_each(|p| crate::changes::heard(ms, p));
                        }
                        let at = begun + (end - first) as u64;
                        match crate::mirror::note_of(&self.b, &places) {
                            Some(n) => crate::mirror::turns(n, at),
                            None => crate::mirror::copies(&self.b, &places, at),
                        }
                        r.run_at(&self.b, &places);
                        if r.begins(&self.b[start..self.at]) {
                            start = self.at;
                        }
                    }
                    (last, self.at) = (self.at, end);
                }
                // An empty line.
                Parsed::Done(end) => self.at = end,
                Parsed::More(n) => {
                    need = n - (self.b.len() - self.at).min(n - 1);
                    break;
                }
                Parsed::Bad(e) => {
                    bad = Some(format!("Protocol error from the primary: {e}"));
                    break;
                }
                _ => {
                    bad = Some(
                        "WARNING: Receiving inline protocol from master, master stream corruption? Closing the master \
                         connection and discarding the cached master."
                            .into(),
                    );
                    break;
                }
            }
        }
        self.places = places;
        crate::mirror::reads(begun + (self.at - first) as u64);
        r.pass_on(&self.b[start..self.at]);
        if let Some(p) = &r.past {
            link.db.store(p.db, SeqCst);
            // Directly behind a PING there is no place to begin: it can say why a key goes away.
            if !self.b[last..].starts_with(b"*2\r\n$4\r\nPING\r\n") {
                crate::changes::came(p);
            }
        }
        sv.store.epochs.leave(me);
        sv.store.collect(&mut r.t.l, r.t.now);
        r.t.own.clear();
        repl::wake();
        if sv.log.on() {
            sv.log.keep_up(need != 0);
        }
        if let Some(e) = bad {
            link.known.store(false, SeqCst);
            return Err(Stop::Lost(e));
        }
        if let Some((at, disk)) = asked {
            if disk && sv.log.on() && config::APPEND_SYNC.get() != config::NEVER {
                link.owes.store(at.max(1), SeqCst);
                sv.log.sync_soon(at);
            }
            self.ack_at(at)?;
        }
        Ok(need)
    }
}
impl Read for Wire {
    fn read(&mut self, b: &mut [u8]) -> std::io::Result<usize> {
        let have = self.fill_buf()?;
        let n = have.len().min(b.len());
        b[..n].copy_from_slice(&have[..n]);
        self.consume(n);
        Ok(n)
    }
}
impl BufRead for Wire {
    fn fill_buf(&mut self) -> std::io::Result<&[u8]> {
        if self.at == self.b.len() {
            match self.need(READ) {
                Ok(n) => {
                    srv().link.got.fetch_add(n as u64, Relaxed);
                    srv().save.load.read.fetch_add(n as u64, Relaxed);
                }
                Err(e) => {
                    self.why = Some(e);
                    return Err(Error::other("the connection ended"));
                }
            }
        }
        self.alive();
        Ok(&self.b[self.at..])
    }
    fn consume(&mut self, n: usize) {
        self.at += n;
    }
}
/// A file that is read while the primary waits.
struct Alive<'a> {
    from: save::Counting<File>,
    wire: &'a mut Wire,
}
impl Read for Alive<'_> {
    fn read(&mut self, b: &mut [u8]) -> std::io::Result<usize> {
        self.wire.alive();
        if srv().link.copy.load(SeqCst) == UNWANTED {
            self.wire.why = Some(Stop::Unwanted);
            return Err(Error::other("another primary is wanted"));
        }
        self.from.read(b)
    }
}
