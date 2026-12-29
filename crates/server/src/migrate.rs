//! MIGRATE: hands keys over to another server, as RESTORE commands. A client that asks for it waits while a thread of
//! its own does the work. All others go on, also with these keys: what changed on the way is sent once more. In a
//! transaction or a script it happens at once, with the locks that are held there.
use crate::exec::{self, Args, Ctx, NOT_INT, Res, SYNTAX, Thread};
use crate::interest::Waiter;
use crate::resp::{Out, encode};
use crate::server::{gate, helper, srv};
use crate::tls::Stream;
use crate::{clock, cmd, config, memory, net, notify, repl, text};
use std::collections::{BTreeMap, HashMap, VecDeque};
use std::io::{Error, ErrorKind, Read, Write};
use std::net::TcpStream;
use std::sync::atomic::{AtomicBool, Ordering::*};
use std::sync::{Arc, Condvar, Mutex};
use std::time::Duration;

/// Bytes that go out before the answers are read.
const BATCH: usize = 16 << 20;
/// Connections that are kept, and for how many milliseconds.
const KEPT: usize = 64;
const KEEP: u64 = 10_000;
/// So often a key that changed on the way is sent again. After that nobody else may touch it meanwhile.
const TRIES: usize = 3;

/// What a client wants.
pub struct Plan<'a> {
    host: String,
    port: u16,
    db: i64,
    wait: Duration,
    login: &'a [&'a [u8]],
    copy: bool,
    replace: bool,
    pub keys: Vec<&'a [u8]>,
}
pub fn plan<'a>(a: Args<'a>) -> Res<Plan<'a>> {
    let (mut login, mut copy, mut replace, mut keys, mut i) = (&a[..0], false, false, &a[3..4], 6);
    while i < a.len() {
        let more = a.len() - i - 1;
        match () {
            _ if cmd::is(a[i], "copy") => copy = true,
            _ if cmd::is(a[i], "replace") => replace = true,
            _ if cmd::is(a[i], "auth") && more >= 1 => (login, i) = (&a[i + 1..i + 2], i + 1),
            _ if cmd::is(a[i], "auth2") && more >= 2 => (login, i) = (&a[i + 1..i + 3], i + 2),
            _ if cmd::is(a[i], "keys") => {
                if !a[3].is_empty() {
                    return Err(
                        "ERR When using MIGRATE KEYS option, the key argument must be set to the empty string".into()
                    );
                }
                keys = &a[i + 1..];
                break;
            }
            _ => return Err(SYNTAX),
        }
        i += 1;
    }
    let wait = text::int(a[5]).ok_or(NOT_INT)?;
    let db = text::int(a[4]).ok_or(NOT_INT)?;
    let mut all: Vec<&[u8]> = vec![];
    let mut seen = std::collections::HashSet::new();
    all.extend(keys.iter().filter(|k| seen.insert(**k)));
    Ok(Plan {
        host: text::lossy(a[1]),
        port: text::int(a[2]).and_then(|p| u16::try_from(p).ok()).unwrap_or(0),
        db,
        wait: Duration::from_millis(if wait <= 0 { 1000 } else { wait as u64 }),
        login,
        copy,
        replace,
        keys: all,
    })
}

// ---- the other server

/// One answer of another server.
pub(crate) enum Answer {
    Nil,
    Line(String),
    Int(i64),
    Bulk(Vec<u8>),
    List(Vec<Answer>),
    Error(String),
}

pub(crate) struct Wire {
    s: Stream,
    /// The database that is selected there.
    pub db: Option<i64>,
    /// It watches keys of one slot only, see `pieces`.
    pub alone: bool,
    /// Whether this server can tell the exact time a key ends.
    absolute: Option<bool>,
    b: Vec<u8>,
    at: usize,
    used: u64,
}
static IDLE: Mutex<BTreeMap<(String, u16), Wire>> = Mutex::new(BTreeMap::new());

/// Connections that wait for the next use.
pub fn idle() -> usize {
    IDLE.lock().unwrap().len()
}
impl Wire {
    fn open(p: &Plan) -> Result<Wire, String> {
        Wire::to(&p.host, p.port, p.wait, srv().config.on("tls-cluster")).map_err(|e| {
            crate::log::warn(&format!("MIGRATE cannot reach {}:{}: {e}", p.host, p.port));
            "IOERR error or timeout connecting to the client".into()
        })
    }
    pub(crate) fn to(host: &str, port: u16, wait: Duration, tls: bool) -> Result<Wire, Error> {
        let s = TcpStream::connect_timeout(&net::resolve(host, port)?, wait)?;
        s.set_nodelay(true)?;
        let _ = (s.set_read_timeout(Some(wait)), s.set_write_timeout(Some(wait)));
        Ok(Wire::over(Stream::new(s, tls.then(|| host.to_string()).as_ref())?))
    }
    pub(crate) fn over(s: Stream) -> Wire {
        Wire { s, db: None, alone: false, absolute: None, b: vec![], at: 0, used: 0 }
    }
    /// The command for a key's end and the time to add to its answer. PTTL shortens the life of a key
    /// by the time the request spends on the way, so use it only where PEXPIRETIME is unavailable.
    pub(crate) fn expiry(&mut self, wait: Duration) -> Result<(&'static [u8], u64), Error> {
        if self.absolute.is_none() {
            let known = match self.ask(&[b"PEXPIRETIME", b"densor"], wait)? {
                Answer::Int(_) => true,
                Answer::Error(e) => e.starts_with("MOVED ") || e.starts_with("ASK "),
                _ => false,
            };
            self.absolute = Some(known);
        }
        Ok(if self.absolute == Some(true) { (b"PEXPIRETIME", 0) } else { (b"PTTL", clock::now_ms()) })
    }
    /// Sends commands. Their answers are read one by one.
    pub(crate) fn send(&mut self, b: &[u8], wait: Duration) -> Result<(), Error> {
        (self.b.clear(), self.at = 0);
        let _ = (self.s.to.set_read_timeout(Some(wait)), self.s.to.set_write_timeout(Some(wait)));
        self.s.write_all(b)?;
        self.s.flush()
    }
    /// One command and its answer.
    pub(crate) fn ask(&mut self, command: &[&[u8]], wait: Duration) -> Result<Answer, Error> {
        let mut b = vec![];
        encode(&mut b, command);
        self.send(&b, wait)?;
        self.answer()
    }
    /// More of an answer is here already.
    pub(crate) fn more(&self) -> bool {
        self.at < self.b.len()
    }
    pub(crate) fn answer(&mut self) -> Result<Answer, Error> {
        let l = self.line()?;
        let n = text::int(l.get(1..).unwrap_or_default());
        Ok(match (l.first(), n) {
            (Some(b'$' | b'*'), None) | (None, _) => return Err(ErrorKind::InvalidData.into()),
            (Some(b'$'), Some(n)) if n >= 0 => Answer::Bulk(self.bytes(n as usize)?),
            (Some(b'*'), Some(n)) if n >= 0 => Answer::List((0..n).map(|_| self.answer()).collect::<Result<_, _>>()?),
            (Some(b'$' | b'*' | b'_'), _) => Answer::Nil,
            (Some(b':'), Some(n)) => Answer::Int(n),
            (Some(b'-'), _) => Answer::Error(text::lossy(&l[1..])),
            _ => Answer::Line(text::lossy(l.get(1..).unwrap_or_default())),
        })
    }
    pub(crate) fn bytes(&mut self, n: usize) -> Result<Vec<u8>, Error> {
        let to = self.b.len().min(self.at + n + 2);
        let mut v = self.b[self.at..to].to_vec();
        self.at = to;
        let left = (n + 2 - v.len()) as u64;
        if (&mut self.s).take(left).read_to_end(&mut v)? as u64 != left {
            return Err(ErrorKind::UnexpectedEof.into());
        }
        v.truncate(n);
        Ok(v)
    }
    /// What has to go before the keys, and how many answers that gives.
    fn hello(&self, p: &Plan) -> (Vec<u8>, usize) {
        let (mut b, mut n) = (vec![], 0);
        if !p.login.is_empty() {
            encode(&mut b, &[&[&b"AUTH"[..]], p.login].concat());
            n += 1;
        }
        if self.db != Some(p.db) {
            encode(&mut b, &[b"SELECT", p.db.to_string().as_bytes()]);
            n += 1;
        }
        (b, n)
    }
    pub(crate) fn line(&mut self) -> Result<Vec<u8>, Error> {
        let mut from = self.at;
        loop {
            if let Some(n) = self.b[from..].iter().position(|c| *c == b'\n') {
                let l = self.b[self.at..from + n].trim_ascii_end().to_vec();
                self.at = from + n + 1;
                return Ok(l);
            }
            // An answer may be longer than memory.
            self.b.drain(..self.at);
            (from, self.at) = (self.b.len(), 0);
            let mut more = [0; 16384];
            match self.s.read(&mut more)? {
                0 => return Err(ErrorKind::UnexpectedEof.into()),
                n => self.b.extend_from_slice(&more[..n]),
            }
        }
    }
    /// Sends commands and reads their answers. Returns those that came, and what went wrong: while writing, and the
    /// error.
    fn lines(&mut self, b: &[&[u8]], n: usize) -> (Vec<Vec<u8>>, Option<(bool, Error)>) {
        (self.b.clear(), self.at = 0);
        for b in b {
            if let Err(e) = self.s.write_all(b).and_then(|_| self.s.flush()) {
                return (vec![], Some((true, e)));
            }
        }
        let mut l = vec![];
        while l.len() < n {
            match self.line() {
                Ok(x) => l.push(x),
                Err(e) => return (l, Some((false, e))),
            }
        }
        (l, None)
    }
}

// ---- the work

/// Where the keys are.
trait Source {
    /// A value as DUMP gives it, and its end. Nothing when there is no such key.
    fn value(&mut self, key: &[u8]) -> Result<Option<(Vec<u8>, u64)>, String>;
    /// The other server has these. Removes them here, and returns those that are not any more what was sent.
    fn remove<'k>(&mut self, keys: &[&'k [u8]]) -> Result<Vec<&'k [u8]>, String>;
    /// Nobody else may change these any more.
    fn hold(&mut self, keys: &[&[u8]]);
}
/// Returns how many keys went over.
fn hand_over(p: &Plan, from: &mut dyn Source) -> Result<usize, String> {
    let name = (p.host.clone(), p.port);
    let old = IDLE.lock().unwrap().remove(&name);
    let mut w = old.map_or_else(|| Wire::open(p), Ok)?;
    let set = |w: &Wire| {
        let _ = (w.s.to.set_read_timeout(Some(p.wait)), w.s.to.set_write_timeout(Some(p.wait)));
    };
    set(&w);
    let restore: &[u8] = if crate::config::CLUSTER.on() { b"RESTORE-ASKING" } else { b"RESTORE" };
    // `again`: the other server has an older value of these.
    let (mut todo, mut later, mut again) = (VecDeque::from(p.keys.clone()), vec![], 0);
    let (mut count, mut error, mut may_retry, mut body) = (0, None, true, vec![]);
    while !todo.is_empty() {
        body.clear();
        let (mut sent, mut gone): (Vec<&[u8]>, _) = (vec![], vec![]);
        while body.len() < BATCH
            && let Some(k) = todo.pop_front()
        {
            match from.value(k).map_err(|e| format!("ERR {e}"))? {
                Some((v, end)) => {
                    let left = if end == 0 { 0 } else { end.saturating_sub(clock::now_ms()).max(1) };
                    let left = left.to_string();
                    let all: [&[u8]; 5] = [restore, k, left.as_bytes(), &v, b"REPLACE"];
                    encode(&mut body, &all[..if p.replace || again > 0 { 5 } else { 4 }]);
                }
                None if again > 0 => {
                    encode(&mut body, &[b"DEL", k]);
                    gone.push(sent.len());
                }
                None => continue,
            }
            sent.push(k);
        }
        if sent.is_empty() {
            break;
        }
        let (hellos, answers, fault) = loop {
            let (hello, n) = w.hello(p);
            let (l, fault) = w.lines(&[&hello, &body], n + sent.len());
            let late = |e: &Error| matches!(e.kind(), ErrorKind::WouldBlock | ErrorKind::TimedOut);
            match &fault {
                // The other side may have closed a connection that waited here.
                Some((_, e)) if may_retry && l.len() <= n && !late(e) => {
                    may_retry = false;
                    w = Wire::open(p)?;
                    set(&w);
                }
                _ => break (n, l, fault),
            }
        };
        let bad = |l: &Vec<u8>| l.first() == Some(&b'-');
        let text = |l: &Vec<u8>| format!("ERR Target instance replied with error: {}", text::lossy(&l[1..]));
        let first = answers.iter().take(hellos).find(|l| bad(l));
        if first.is_none() && answers.len() >= hellos {
            w.db = Some(p.db);
            let mut moved = vec![];
            for (i, l) in answers[hellos..].iter().enumerate() {
                match bad(l) {
                    true => error = error.or_else(|| Some(text(l))),
                    false if gone.contains(&i) => {}
                    false => moved.push(sent[i]),
                }
            }
            count += moved.len();
            if !p.copy && !moved.is_empty() {
                let changed = from.remove(&moved)?;
                count -= changed.len();
                later.extend(changed);
            }
        }
        if let Some((writing, _)) = fault {
            let what = if writing { "writing" } else { "reading" };
            return Err(format!("IOERR error or timeout {what} to target instance"));
        }
        if let Some(l) = first {
            error = Some(text(l));
            w.db = None;
            break;
        }
        if todo.is_empty() && !later.is_empty() {
            again += 1;
            if again == TRIES {
                from.hold(&later);
            }
            todo.extend(later.drain(..));
        }
    }
    w.used = clock::mono_ms();
    let mut l = IDLE.lock().unwrap();
    if l.len() < KEPT {
        l.insert(name, w);
    }
    match error {
        Some(e) => Err(e),
        None => Ok(count),
    }
}
/// A command that holds the locks of the keys, or runs alone.
struct Near<'a, 'b>(&'a mut Ctx<'b>);
impl Source for Near<'_, '_> {
    fn value(&mut self, key: &[u8]) -> Result<Option<(Vec<u8>, u64)>, String> {
        let c = &mut *self.0;
        c.db.read(c.s, &c.s.key(key), c.at, c.held, |v| v.map(|(v, end)| Ok((cmd::dump::dump(&v)?, end))).transpose())
    }
    fn remove<'k>(&mut self, keys: &[&'k [u8]]) -> Result<Vec<&'k [u8]>, String> {
        let c = &mut *self.0;
        for k in keys {
            c.own(k, |c| {
                c.remove(k);
                c.changed(notify::GENERIC, "del", k);
            });
        }
        c.send(&[&[&b"DEL"[..]], keys].concat());
        Ok(vec![])
    }
    fn hold(&mut self, _: &[&[u8]]) {}
}
/// Does the work at once.
pub fn now(c: &mut Ctx, p: &Plan) -> Res {
    c.send_nothing();
    start();
    match hand_over(p, &mut Near(c)) {
        Ok(0) => c.out.status("NOKEY"),
        Ok(_) => c.out.ok(),
        Err(e) => return Err(e.into()),
    }
    Ok(())
}

// ---- the thread

/// Takes the locks of some keys, inside of a turn. Not while clients that write are paused.
pub(crate) fn lock(t: &mut Thread, db: usize, keys: &[&[u8]]) -> Vec<(u32, u32)> {
    let (sv, s) = (srv(), &srv().store);
    loop {
        s.epochs.enter(t.id);
        let seg = |k: &&[u8]| (db as u32, s.db(db).seg_of(s.key(k).h) as u32);
        let mut l: Vec<_> = keys.iter().map(seg).collect();
        l.sort();
        l.dedup();
        s.lock_all(t.id, &l, true, l.len() > 1);
        if !sv.has(gate::PAUSED) {
            t.sync_clock();
            t.look_at_feed();
            return l;
        }
        unlock(t, &l);
        std::thread::sleep(Duration::from_millis(1));
    }
}
pub(crate) fn unlock(t: &mut Thread, l: &[(u32, u32)]) {
    let s = &srv().store;
    s.unlock_all(l, true, l.len() > 1);
    exec::serve(t);
    s.epochs.leave(t.id);
    if std::mem::take(&mut t.pushed) {
        repl::wake();
    }
}
/// A thread without any lock.
struct Far<'a> {
    t: &'a mut Thread,
    db: usize,
    copy: bool,
    /// Tell whether a key changed since its value was taken.
    marks: HashMap<Vec<u8>, Arc<AtomicBool>>,
    held: Vec<(u32, u32)>,
    sent: u64,
}
impl Far<'_> {
    fn lock(&mut self, keys: &[&[u8]]) -> Vec<(u32, u32)> {
        lock(self.t, self.db, keys)
    }
    fn unlock(&mut self, l: &[(u32, u32)]) {
        unlock(self.t, l)
    }
    fn unmark(&mut self, key: &[u8]) -> bool {
        self.marks.remove(key).is_some_and(|m| {
            srv().interest.unmark(self.db as u32, key, &m);
            m.load(SeqCst)
        })
    }
}
impl Source for Far<'_> {
    fn value(&mut self, key: &[u8]) -> Result<Option<(Vec<u8>, u64)>, String> {
        let (sv, s, id) = (srv(), &srv().store, self.t.id);
        self.unmark(key);
        let (k, free) = (s.key(key), self.held.is_empty());
        let mut seg = [(self.db as u32, 0)];
        if free {
            s.epochs.enter(id);
            seg[0].1 = s.db(self.db).seg_of(k.h) as u32;
            s.lock_all(id, &seg, false, false);
        }
        if !self.copy {
            self.marks.insert(key.to_vec(), sv.interest.mark(self.db as u32, key));
        }
        let r = s
            .db(self.db)
            .read(s, &k, clock::now_ms(), true, |v| v.map(|(v, end)| Ok((cmd::dump::dump(&v)?, end))).transpose());
        if free {
            s.unlock_all(&seg, false, false);
            s.epochs.leave(id);
        }
        r
    }
    fn remove<'k>(&mut self, keys: &[&'k [u8]]) -> Result<Vec<&'k [u8]>, String> {
        let (sv, s, free) = (srv(), &srv().store, self.held.is_empty());
        let l = if free { self.lock(keys) } else { vec![] };
        let (mut changed, mut gone) = (vec![], vec![&b"DEL"[..]]);
        let follows = sv.read_only();
        for k in keys.iter().filter(|_| !follows) {
            if self.unmark(k) {
                changed.push(*k);
                continue;
            }
            s.db(self.db).remove(s, &mut self.t.l, &s.key(k));
            exec::touched(self.t, self.db, k, 0);
            if config::NOTIFY.on() {
                notify::event(self.t, self.db, notify::GENERIC, "del", k);
            }
            gone.push(k);
        }
        if gone.len() > 1 {
            self.t.st.dirty.add(gone.len() as u64 - 1);
            if self.t.feeding {
                self.t.fx.add(self.db, &gone);
            }
            self.sent = self.sent.max(exec::commit(self.t));
        }
        if free {
            self.unlock(&l);
        }
        match follows {
            true => {
                Err("UNBLOCKED force unblock from blocking operation, instance state changed (master -> replica?)"
                    .into())
            }
            false => Ok(changed),
        }
    }
    fn hold(&mut self, keys: &[&[u8]]) {
        self.held = self.lock(keys);
    }
}
impl Drop for Far<'_> {
    fn drop(&mut self) {
        let held = std::mem::take(&mut self.held);
        if !held.is_empty() {
            self.unlock(&held);
        }
        let l: Vec<_> = self.marks.keys().cloned().collect();
        for k in &l {
            self.unmark(k);
        }
    }
}
static JOBS: Mutex<VecDeque<Arc<Waiter>>> = Mutex::new(VecDeque::new());
static BELL: Condvar = Condvar::new();

fn start() {
    static ONCE: std::sync::Once = std::sync::Once::new();
    ONCE.call_once(|| drop(memory::thread("migrate", work)));
}
/// A client waits for this.
pub fn begin(w: &Arc<Waiter>) {
    JOBS.lock().unwrap().push_back(w.clone());
    BELL.notify_one();
    start();
}
fn work() {
    let sv = srv();
    let mut t = Thread::new(sv.workers + helper::MOVE);
    loop {
        let job = {
            let l = JOBS.lock().unwrap();
            let (mut l, _) = BELL.wait_timeout_while(l, Duration::from_secs(1), |l| l.is_empty()).unwrap();
            l.pop_front()
        };
        if let Some(w) = job
            && w.take()
        {
            one(&mut t, &w);
            sv.store.collect(&mut t.l, clock::now_ms());
        }
        let now = clock::mono_ms();
        IDLE.lock().unwrap().retain(|_, w| w.used + KEEP > now);
    }
}
fn one(t: &mut Thread, w: &Arc<Waiter>) {
    let start = clock::ticks();
    let a: Vec<&[u8]> = w.args.iter().map(|x| &x[..]).collect();
    let (mut o, mut sent) = (Out::new(w.v3), 0);
    let r = plan(&a).map_err(|e| e.0.into_owned()).and_then(|p| {
        let mut far = Far { t, db: w.db, copy: p.copy, marks: HashMap::new(), held: vec![], sent: 0 };
        let r = hand_over(&p, &mut far);
        sent = far.sent;
        r
    });
    match &r {
        Ok(0) => o.status("NOKEY"),
        Ok(_) => o.ok(),
        Err(e) => o.error(e),
    }
    w.ticks.fetch_add(clock::ticks().wrapping_sub(start), Relaxed);
    w.count(t, r.err().as_deref());
    w.reply(t, o.b, sent);
}
