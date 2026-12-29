//! Who wants to know when a key changes: clients that watch it for a transaction, and clients that wait for it.
//!
//! A filter of counters tells in one load whether anybody cares about a key. Only then the lists are looked at.
use crate::client::{Client, Info, Watch, state};
use crate::command::Command;
use crate::exec::{Args, Block, Nil, Thread, Why};
use crate::net::Mail;
use crate::resp::Out;
use crate::server::srv;
use densor_store::arena::Zeros;
use densor_store::bytes::{hash, seed};
use std::collections::{HashMap, VecDeque};
use std::sync::atomic::{AtomicBool, AtomicU8, AtomicU32, AtomicU64, Ordering::*};
use std::sync::{Arc, Mutex};

const SHARDS: usize = 256;
const FILTER: usize = 1 << 16;

/// A client that watches a key.
struct Watcher {
    spoiled: Arc<AtomicBool>,
    /// The time of the key was over already, so that its end is no change.
    stale: Arc<AtomicBool>,
}
#[derive(Default)]
struct Entry {
    watch: Vec<Watcher>,
    wait: Vec<Arc<Waiter>>,
}
type Shard = Mutex<HashMap<Box<[u8]>, Entry>>;
pub struct Interest {
    entries: AtomicU32,
    filter: Zeros<AtomicU32>,
    shards: Box<[Shard]>,
    pub blocked: AtomicU32,
}
impl Default for Interest {
    fn default() -> Self {
        Interest {
            entries: AtomicU32::new(0),
            filter: Zeros::new(FILTER),
            shards: (0..SHARDS).map(|_| Shard::default()).collect(),
            blocked: AtomicU32::new(0),
        }
    }
}
fn name(db: u32, key: &[u8]) -> (Vec<u8>, u64) {
    let mut n = Vec::with_capacity(key.len() + 4);
    n.extend_from_slice(&db.to_le_bytes());
    n.extend_from_slice(key);
    let h = hash(seed(), &n);
    (n, h)
}
impl Interest {
    #[inline(always)]
    pub fn active(&self) -> bool {
        self.entries.load(Relaxed) != 0
    }
    fn change<R>(&self, db: u32, key: &[u8], by: i32, f: impl FnOnce(&mut Entry) -> R) -> R {
        let (n, h) = name(db, key);
        let mut m = self.shards[h as usize % SHARDS].lock().unwrap();
        // The counts go up before the lock of the key is given back, so no writer can miss them.
        self.entries.fetch_add(by as u32, SeqCst);
        self.filter[(h >> 32) as usize % FILTER].fetch_add(by as u32, SeqCst);
        let e = m.entry(n.clone().into_boxed_slice()).or_default();
        let r = f(e);
        if e.watch.is_empty() && e.wait.is_empty() {
            m.remove(&n[..]);
        }
        r
    }
    fn look<R>(&self, db: u32, key: &[u8], f: impl FnOnce(&Entry) -> R) -> Option<R> {
        let (n, h) = name(db, key);
        if self.filter[(h >> 32) as usize % FILTER].load(Relaxed) == 0 {
            return None;
        }
        self.shards[h as usize % SHARDS].lock().unwrap().get(&n[..]).map(f)
    }
    /// A key changed, or was removed because its time was over (`over`). The lock of the key is held.
    pub fn touch(&self, db: u32, key: &[u8], over: bool, ready: &mut VecDeque<(u32, Vec<u8>)>) {
        let waits = self.look(db, key, |e| {
            for w in &e.watch {
                if !(over && w.stale.swap(false, SeqCst)) {
                    w.spoiled.store(true, SeqCst);
                }
            }
            !e.wait.is_empty()
        });
        if waits == Some(true) && !ready.iter().any(|r| r.0 == db && r.1 == key) {
            ready.push_back((db, key.to_vec()));
        }
    }
    /// A whole database makes way for another, or for nothing. `old` and `new` tell whether a key is there, and then
    /// whether its time is over.
    pub fn touch_all(
        &self,
        db: u32,
        old: impl Fn(&[u8]) -> Option<bool>,
        new: impl Fn(&[u8]) -> Option<bool>,
        ready: &mut VecDeque<(u32, Vec<u8>)>,
    ) {
        for s in &self.shards {
            for (n, e) in s.lock().unwrap().iter().filter(|(n, _)| n[..4] == db.to_le_bytes()) {
                let (old, new) = (old(&n[4..]), new(&n[4..]));
                if old.is_none() && new.is_none() {
                    continue;
                }
                for w in &e.watch {
                    // A key that was over and is still over, or gone, did not change for anybody.
                    let was = w.stale.load(SeqCst) || old.is_none();
                    if was && new != Some(false) {
                        w.stale.store(new.is_some(), SeqCst);
                    } else {
                        w.spoiled.store(true, SeqCst);
                    }
                }
                if !e.wait.is_empty() {
                    ready.push_back((db, n[4..].to_vec()));
                }
            }
        }
    }
    /// The lock of the key is held, at least shared.
    pub fn watch(&self, me: &mut Client, db: u32, key: &[u8], stale: bool) {
        let stale = Arc::new(AtomicBool::new(stale));
        self.change(db, key, 1, |e| e.watch.push(Watcher { spoiled: me.spoiled.clone(), stale: stale.clone() }));
        me.watch.push(Watch { db, key: key.to_vec(), stale });
    }
    /// Tells from now on whether a key changed. The lock of the key is held, at least shared.
    pub fn mark(&self, db: u32, key: &[u8]) -> Arc<AtomicBool> {
        let m = Arc::new(AtomicBool::new(false));
        self.change(db, key, 1, |e| e.watch.push(Watcher { spoiled: m.clone(), stale: Default::default() }));
        m
    }
    pub fn unmark(&self, db: u32, key: &[u8], m: &Arc<AtomicBool>) {
        self.change(db, key, -1, |e| e.watch.retain(|w| !Arc::ptr_eq(&w.spoiled, m)));
    }
    pub fn unwatch(&self, me: &Client) {
        for w in &me.watch {
            self.change(w.db, &w.key, -1, |e| {
                if let Some(i) = e.watch.iter().position(|x| Arc::ptr_eq(&x.stale, &w.stale)) {
                    e.watch.swap_remove(i);
                }
            });
        }
    }
    pub fn waiters(&self, db: u32, key: &[u8]) -> Vec<Arc<Waiter>> {
        self.look(db, key, |e| e.wait.clone()).unwrap_or_default()
    }
    /// Keys that clients wait for, and those of them where the end of the key is an answer as well.
    pub fn waiting_keys(&self) -> (usize, usize) {
        let mut n = (0, 0);
        for s in &self.shards {
            for e in s.lock().unwrap().values().filter(|e| !e.wait.is_empty()) {
                n.0 += 1;
                n.1 += e.wait.iter().any(|w| w.cmd.name == "xreadgroup") as usize;
            }
        }
        n
    }
}

const WAITING: u8 = 0;
const TAKEN: u8 = 1;
/// Somebody else changed a key while the command was being tried.
const TAKEN_AGAIN: u8 = 2;
const DONE: u8 = 3;

/// A client that waits. Any thread may run its command for it.
pub struct Waiter {
    state: AtomicU8,
    pub cmd: &'static Command,
    pub args: Vec<Vec<u8>>,
    pub db: usize,
    pub v3: bool,
    keys: Vec<Vec<u8>>,
    pub until: u64,
    pub nil: Nil,
    pub why: Why,
    pub info: Arc<Info>,
    pub cache: Option<Arc<crate::tracking::Cache>>,
    user: Arc<crate::acl::User>,
    rules: u64,
    flags: u32,
    /// Time its command took before it had to wait.
    pub ticks: AtomicU64,
}
impl Waiter {
    /// Claims the right to run the command.
    pub fn take(&self) -> bool {
        loop {
            match self.state.compare_exchange(WAITING, TAKEN, SeqCst, SeqCst) {
                Ok(_) => return true,
                Err(TAKEN) => {
                    if self.state.compare_exchange(TAKEN, TAKEN_AGAIN, SeqCst, SeqCst).is_ok() {
                        return false;
                    }
                }
                Err(_) => return false,
            }
        }
    }
    /// Gives it back. False: something changed meanwhile, try once more.
    pub fn release(&self) -> bool {
        if self.state.compare_exchange(TAKEN, WAITING, SeqCst, SeqCst).is_ok() {
            return true;
        }
        self.state.store(TAKEN, SeqCst);
        false
    }
    pub fn finish(&self) {
        self.leave();
    }
    /// Nobody waits any more.
    pub fn over(&self) -> bool {
        self.state.load(SeqCst) == DONE
    }
    /// Ends the wait from outside: time over, connection closed. False while another thread serves the client.
    pub fn cancel(&self) -> bool {
        if self.state.compare_exchange(WAITING, DONE, SeqCst, SeqCst).is_err() {
            return false;
        }
        self.leave();
        true
    }
    fn leave(&self) {
        let i = &srv().interest;
        for k in &self.keys {
            i.change(self.db as u32, k, -1, |e| e.wait.retain(|w| !std::ptr::eq(&**w, self)));
        }
    }
    /// Counts the command of a wait that nobody served.
    pub fn count(&self, t: &Thread, error: Option<&str>) {
        let st = t.st.per(self.cmd.id);
        st.calls.add(1);
        st.ticks.add(self.ticks.load(Relaxed));
        if let Some(e) = error {
            st.failed.add(1);
            srv().failed(e);
        }
    }
    /// What the client hears when its wait ends early, with the usual empty reply or an error.
    pub fn answer(&self, error: Option<&str>) -> Vec<u8> {
        let mut o = Out::new(self.v3);
        match error {
            Some(e) => o.error(e),
            None => time_is_over(&mut o, self),
        }
        o.b
    }
    /// A client that runs the command in place of the one that waits.
    pub fn stand_in(&self) -> Client {
        let mut c = Client::inner(self.flags & (state::NO_LOOP | state::TRACKING) | state::STAND_IN);
        c.flags &= !state::NO_BLOCK;
        c.id = self.info.id;
        c.db = self.db;
        c.out.v3 = self.v3;
        (c.info, c.cache) = (self.info.clone(), self.cache.clone());
        (c.user, c.rules) = (self.user.clone(), self.rules);
        c.regate();
        // The rules may have changed while the client waited. Without a user nothing is allowed.
        if crate::acl::outdated(&c) && !crate::acl::renew(&mut c) {
            c.flags |= state::CLOSING;
        }
        c
    }
    pub fn reply(&self, t: &mut Thread, b: Vec<u8>, sent: u64) {
        self.state.store(DONE, SeqCst);
        crate::net::post(t, self.info.thread(), Mail::Woken { id: self.info.id, b, sent });
    }
}
/// Puts a client in line for its keys. The locks of the keys are held, so nothing can change before this is done.
pub fn wait(t: &mut Thread, me: &mut Client, cmd: &'static Command, a: Args, b: Block) -> Arc<Waiter> {
    me.flags |= state::BLOCKED;
    let sv = srv();
    let again = me.flags & state::STAND_IN != 0;
    let mut keys = b.keys;
    keys.sort();
    keys.dedup();
    let w = Arc::new(Waiter {
        state: AtomicU8::new(WAITING),
        cmd,
        args: b.args.unwrap_or_else(|| a.iter().map(|x| x.to_vec()).collect()),
        db: me.db,
        v3: me.out.v3,
        keys: if again { vec![] } else { keys },
        until: b.until,
        nil: b.nil,
        why: b.why,
        info: me.info.clone(),
        cache: me.cache.clone(),
        user: me.user.clone(),
        rules: me.rules,
        flags: me.flags,
        ticks: AtomicU64::new(0),
    });
    for k in &w.keys {
        sv.interest.change(me.db as u32, k, 1, |e| e.wait.push(w.clone()));
    }
    let _ = t;
    w
}
/// The locks are free again.
pub fn settle(me: &mut Client, w: Arc<Waiter>) {
    if me.flags & state::STAND_IN == 0 {
        srv().interest.blocked.fetch_add(1, Relaxed);
        // An in-progress password check cannot be completed by CLIENT UNBLOCK.
        if w.why == Why::Password {
            w.take();
        }
        *me.info.waiter.lock().unwrap() = Some(w.clone());
        match w.why {
            Why::End(e) => crate::cron::end(e, Some(&w)),
            Why::Copies(..) => crate::repl::waits(&w),
            Why::Move => crate::migrate::begin(&w),
            Why::Changes => crate::changes::begin(&w),
            Why::Free(_) => crate::evict::waits(&w),
            _ => {}
        }
        me.waiter = Some(w);
    }
}
/// What a client hears when nothing came in time.
pub fn time_is_over(o: &mut Out, w: &Waiter) {
    match w.why {
        Why::Copies(..) => crate::repl::count_copies(o, &w.why),
        Why::Free(_) => o.ok(),
        _ => crate::net::empty_reply(o, w.nil),
    }
}
