//! Connections. Every worker thread waits for its own clients, reads what they send, runs it, and writes the replies.
//! A client stays with its thread. Other threads reach it through the mailbox of that thread.
use crate::client::{Client, Info, Net, state};
use crate::cmd::client::end_after_reply;
use crate::command::{Command, flag};
use crate::exec::{self, Nil, Thread, request};
use crate::flow::Flow;
use crate::resp::{self, Limits, Out, PAGE, Parsed, TURN};
use crate::ring::{self, Event, Ring, Wait};
use crate::server::{gate, helper, srv};
use crate::tls::{PIECE, Session};
use crate::tracking::letter;
use crate::{clock, config, feed, idle, log, memcached_binary, memory, repl, text};
use densor_store::db::give_back;
use densor_store::epoch::{self, Pause};
use densor_store::index::prefetch;
use densor_store::steps;
use densor_store::tidy::{self, Help};
use std::cell::{Cell, RefCell, RefMut};
use std::collections::{BTreeSet, HashMap, VecDeque};
use std::fs::File;
use std::os::fd::AsRawFd;
use std::os::unix::fs::FileExt;
use std::rc::Rc;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering::*, fence};
use std::sync::{Arc, Mutex};

pub type Job = Box<dyn FnOnce(&mut Worker) + Send>;
pub enum Mail {
    /// A new connection.
    Accept(Box<Info>),
    /// A client that became a replica. It comes from another worker.
    Adopt(Box<Client>),
    /// The reply for a client that waited, written by another thread.
    Woken {
        id: u64,
        b: Vec<u8>,
        sent: u64,
    },
    /// A message for some clients. Its first byte is the one of protocol 2.
    Push {
        ids: Vec<u64>,
        b: Arc<[u8]>,
    },
    /// The same as it stands.
    Raw {
        ids: Vec<u64>,
        b: Arc<[u8]>,
    },
    /// Keys changed that these clients have in a cache.
    Changed(crate::tracking::Letter),
    Kill {
        id: u64,
    },
    /// Paused clients may go on.
    Resume,
    Run(Job),
}
pub struct Mailbox {
    mails: Mutex<Vec<Mail>>,
    full: AtomicBool,
    sleeps: AtomicBool,
    bell: i32,
}
impl Mailbox {
    pub fn new() -> Mailbox {
        // SAFETY: makes a new descriptor.
        let bell = unsafe { libc::eventfd(0, libc::EFD_NONBLOCK | libc::EFD_CLOEXEC) };
        assert!(bell >= 0, "no descriptor for a mailbox");
        Mailbox { mails: Default::default(), full: Default::default(), sleeps: Default::default(), bell }
    }
    pub fn put(&self, m: Mail) {
        self.mails.lock().unwrap().push(m);
        self.call();
    }
    /// Lets the worker look around, also when no mail came.
    pub fn call(&self) {
        self.full.store(true, SeqCst);
        if self.sleeps.load(SeqCst) {
            // SAFETY: writes 8 bytes to a descriptor of ours.
            unsafe { libc::write(self.bell, &1u64 as *const u64 as *const _, 8) };
        }
    }
    /// Rings when the worker sleeps. What it shall look at is there already, and is not a mail.
    #[inline]
    pub fn nudge(&self) {
        fence(SeqCst);
        if self.sleeps.load(Relaxed) && self.sleeps.swap(false, SeqCst) {
            // SAFETY: writes 8 bytes to a descriptor of ours.
            unsafe { libc::write(self.bell, &1u64 as *const u64 as *const _, 8) };
        }
    }
}
/// For threads that wait for one connection.
impl Mailbox {
    /// Waits until this descriptor is ready for `events`, somebody calls, or the time is over. True when it is ready.
    pub fn poll(&self, fd: i32, events: i16, ms: i32) -> bool {
        self.sleeps.store(true, SeqCst);
        let ms = if self.full.load(SeqCst) { 0 } else { ms };
        let mut p =
            [(fd, events), (self.bell, libc::POLLIN)].map(|(fd, events)| libc::pollfd { fd, events, revents: 0 });
        // SAFETY: two entries that live long enough.
        unsafe { libc::poll(p.as_mut_ptr(), 2, ms) };
        self.sleeps.store(false, SeqCst);
        if p[1].revents != 0 {
            let mut b = 0u64;
            // SAFETY: reads 8 bytes from a descriptor of ours.
            unsafe { libc::read(self.bell, &mut b as *mut u64 as *mut _, 8) };
        }
        p[0].revents != 0
    }
    pub fn take(&self) -> Vec<Mail> {
        match self.full.swap(false, SeqCst) {
            true => std::mem::take(&mut *self.mails.lock().unwrap()),
            false => vec![],
        }
    }
}
/// Sends something to another worker, or keeps it for this one.
pub fn post(t: &mut Thread, thread: usize, m: Mail) {
    if thread == t.id { t.own.push(m) } else { srv().mail[thread].put(m) }
}
/// Runs `f` on every worker, some time soon.
pub fn everywhere(f: impl Fn(&mut Worker) + Send + Sync + 'static) {
    let f = Arc::new(f);
    for m in &srv().mail[..srv().workers] {
        let f = f.clone();
        m.put(Mail::Run(Box::new(move |w| f(w))));
    }
}

/// Waits until every worker has sent what it could send now, each time at most this many milliseconds.
pub fn all_sent(ms: u64) {
    // A worker reads its mail at the begin of a round, and sends at the end of it.
    for _ in 0..2 {
        let left = Arc::new(AtomicUsize::new(srv().workers));
        let l = left.clone();
        everywhere(move |_| {
            l.fetch_sub(1, SeqCst);
        });
        let until = clock::mono_ms() + ms;
        while left.load(SeqCst) > 0 && clock::mono_ms() < until {
            std::thread::sleep(std::time::Duration::from_micros(50));
        }
    }
}

const EVENTS: usize = 256;
const BATCH: usize = 64;
/// So many clients with replies that wait for the log are enough to write it.
const HELD: usize = 32;
/// Bytes read at once.
const READ: usize = 128 << 10;
/// The buffer has this size until a read fills it, and again after a quiet time.
const READ_FIRST: usize = 4 << 10;
/// Output from this size on is copied to the connection at once, so that its memory is free again.
const DIRECT: usize = 16 << 10;
/// Reply buffers start with this size.
const FIRST: usize = 512;
/// Microseconds that a reply may wait for others with which it is handed over. Under load, one handover for all
/// clients of a round costs about a tenth less than several.
const PATIENCE: f64 = 200.0;

/// One of the requests that a client sent at once.
#[derive(Clone, Copy)]
struct Request {
    /// Its words among those of all.
    from: u32,
    to: u32,
    /// Where it ends in the data.
    end: usize,
    cmd: Option<&'static Command>,
    /// Of its first key, or 0.
    hash: u64,
}
#[derive(Default)]
struct Slot {
    c: Option<Box<Client>>,
    age: u32,
    /// Its client is silent, and only a record stands for it, see `idle`.
    idle: bool,
    /// For io_uring: what the client sends is reported.
    hears: bool,
    /// It got bytes before there was no buffer left for it.
    fed: bool,
    /// It goes to another worker as soon as nothing is on its way any more.
    leaves: bool,
    /// What was reported while the client was not in its place.
    late: Option<Box<Late>>,
    /// News that came meanwhile, in their order.
    mail: Option<Box<VecDeque<Mail>>>,
}
impl Slot {
    fn keep(&mut self, m: Mail) {
        self.mail.get_or_insert_default().push_back(m);
    }
    /// One of its requests runs right now.
    fn at_work(&self) -> bool {
        self.c.is_none() && !self.idle
    }
}
#[derive(Default)]
struct Late {
    b: Vec<u8>,
    /// Nothing follows.
    over: bool,
    sent: Option<(u32, i32)>,
}
/// The clients of a thread.
#[derive(Default)]
struct Conns {
    /// The thread.
    me: usize,
    ring: Option<Ring>,
    slots: Vec<Slot>,
    free: Vec<u32>,
    ids: HashMap<u64, u32>,
    /// Clients with something to write that is not on its way: slot and age.
    talk: Vec<(u32, u32)>,
    /// When the wait of blocked clients ends.
    ends: BTreeSet<(u64, u64)>,
    paused: Vec<u64>,
    /// Clients whose request did not fit into the middle of another one.
    parked: VecDeque<u64>,
    /// Clients that are back in their place, where news wait for them.
    mailed: Vec<(u32, u32)>,
    /// Clients for which the next page of a long reply can be made: slot and age.
    flows: VecDeque<(u32, u32)>,
    /// What only the first worker of the thread does.
    jobs: Vec<Mail>,
    /// Clients with replies that wait for the log: the change they need, slot and age.
    held: Vec<(u64, u32, u32)>,
    /// The last change that one of them needs.
    needs: u64,
    /// The era of the group in which they began to wait.
    era: u64,
}
impl Conns {
    /// A client is not in its place while its requests run.
    fn take(&mut self, s: u32) -> Option<Box<Client>> {
        let x = &mut self.slots[s as usize];
        if std::mem::take(&mut x.idle) {
            return Some(idle::wake(self.me, s));
        }
        x.c.take()
    }
    /// The client that something was noted for is still there.
    fn fits(&self, s: u32, age: u32) -> bool {
        let x = &self.slots[s as usize];
        x.age == age && !x.at_work()
    }
    /// It is still there, but one of its requests runs right now.
    fn at_work(&self, s: u32, age: u32) -> bool {
        let x = &self.slots[s as usize];
        x.age == age && x.at_work()
    }
    fn put_back(&mut self, s: u32, c: Box<Client>) {
        let x = &mut self.slots[s as usize];
        x.c = Some(c);
        let age = x.age;
        if x.mail.is_some() {
            self.mailed.push((s, age));
        }
        if x.late.is_some() {
            self.ring().again(s, age);
        }
    }
    /// The place of a client that is at work, or for which older mail still waits.
    fn busy(&mut self, id: u64) -> Option<&mut Slot> {
        let s = *self.ids.get(&id)?;
        Some(&mut self.slots[s as usize]).filter(|x| x.at_work() || x.mail.is_some())
    }
    /// The next one of these for a client that is back. The others wait until this one is delivered.
    fn next_mail(&mut self) -> Option<Mail> {
        while let Some((s, age)) = self.mailed.pop() {
            if self.fits(s, age) {
                let x = &mut self.slots[s as usize];
                let m = x.mail.as_mut().and_then(|l| l.pop_front());
                if x.mail.as_ref().is_some_and(|l| l.is_empty()) {
                    x.mail = None;
                }
                if m.is_some() {
                    return m;
                }
            }
        }
        None
    }
    /// The client in this place is gone.
    fn vacate(&mut self, id: u64, s: u32) {
        self.ids.remove(&id);
        let age = self.slots[s as usize].age.wrapping_add(1) & ring::AGES;
        self.slots[s as usize] = Slot { age, ..Default::default() };
        self.free.push(s);
    }
    /// Only for workers that have one.
    fn ring(&mut self) -> &mut Ring {
        self.ring.as_mut().unwrap()
    }
}
pub struct Worker {
    pub t: Thread,
    /// It uses io_uring, otherwise epoll.
    rings: bool,
    poll: i32,
    events: Vec<libc::epoll_event>,
    conns: Rc<RefCell<Conns>>,
    buf: Vec<u8>,
    /// What was in an encrypted record.
    plain: Vec<u8>,
    args: Vec<&'static [u8]>,
    batch: Vec<Request>,
    /// Room for replies. It goes from client to client: one that has nothing left to send keeps none.
    pages: Vec<Vec<u8>>,
    /// Bytes in them, and the fewest pages that were left since the last look.
    kept: usize,
    spare: usize,
    checked: u64,
    /// The place of the client that it looks after next, or `usize::MAX` when all had their turn in this second.
    next: usize,
    kinds: idle::Kinds,
    /// So many clients left only a record since memory went back for that.
    shelved: usize,
    /// Bytes from clients until the last look at all of them, and whether there were hardly any since the one before.
    came: u64,
    silent: bool,
    turns: u64,
    /// For so many reports with requests the memory was asked already, see `foresee`.
    foreseen: usize,
    /// When the turn began, in ticks, and how many of them a reply may wait.
    began: u64,
    patience: u64,
    /// When a read last filled `buf`.
    filled: u64,
    /// The processor where it lives, and when it looks next whether another worker is there, see `homes`.
    home: usize,
    looks: u64,
    /// This one serves the replicas.
    copies: bool,
    /// Some of them did not get everything yet that is there for them.
    more: bool,
    /// Up to where all of them got the stream.
    passed: u64,
    /// Ticks that turns took since it last cleaned, and how many of them it still has to give to that.
    worked: u64,
    debt: i64,
    /// There may be more to clean.
    cleans: bool,
    /// Something happened when it waited last.
    busy: bool,
    /// For one that works in the middle of a request: when its time is over, and when the parked clients are to try
    /// again, in ticks.
    until: u64,
    again: u64,
    pub stop: bool,
}

// ---- in the middle of a request

/// More workers for the same clients. Each runs requests while one of the worker before it waits for other threads or
/// works for long. They are functions that this one calls in between: a request never moves to another thread, and
/// what it locked stays locked.
struct Helpers {
    free: Vec<Box<Worker>>,
    /// So many are at work.
    level: usize,
    make: Option<Box<dyn Fn() -> Box<Worker>>>,
}
/// So many requests may be on their way at the same time on one thread, besides the first.
const LEVELS: usize = 3;
/// Microseconds that a long request works before others get as many, also when nothing tells that somebody waits.
const SHARE: f64 = 250.0;
/// Without io_uring only a call can tell that, and with it for a client that is not listened to yet. It also gets that
/// much time between two turns of others.
const LOOKS: f64 = 50.0;
/// Microseconds from one look to the next.
const OFTEN: f64 = 10.0;
/// Microseconds of a short wait, and how many of them follow after work.
const SHORT: u64 = 500;
const SHORT_WAITS: u64 = 10;
thread_local! {
    /// A second worker for the same clients, for the time that a slow script keeps the first one. It only says so.
    static SECOND: RefCell<Option<Box<Worker>>> = const { RefCell::new(None) };
    static HELPERS: RefCell<Helpers> = const { RefCell::new(Helpers { free: vec![], level: 0, make: None }) };
    /// When the request that runs now began, in ticks, and `exec::lent` at that time.
    static BEGAN: Cell<(u64, u64)> = const { Cell::new((0, 0)) };
    /// When others were served last, and how long that took.
    static SERVED: Cell<(u64, u64)> = const { Cell::new((0, 0)) };
    /// When a long request looked last whether others wait.
    static LOOKED: Cell<u64> = const { Cell::new(0) };
    /// The clients of this thread and its number.
    static MINE: RefCell<Option<(Rc<RefCell<Conns>>, usize)>> = const { RefCell::new(None) };
    /// Helpers were at work since the first worker looked after what they left.
    static HELPED: Cell<bool> = const { Cell::new(false) };
}
/// Whether something came for this thread since it last looked, `since` ticks ago.
fn has_news(since: u64) -> bool {
    MINE.with_borrow(|m| {
        let Some((l, id)) = m else { return false };
        let Ok(mut l) = l.try_borrow_mut() else { return false };
        steps::looks_free();
        // Only a call brings what the system does not tell by itself.
        let calls = since > (clock::rate() * LOOKS) as u64;
        l.ring.as_mut().map_or(calls, |r| r.news() || calls && r.owes())
            || !l.flows.is_empty()
            || srv().mail[*id].full.load(Relaxed)
    })
}
/// Whether others wait for this thread, which began with something `us` microseconds ago or earlier.
pub fn others_wait(began: u64, us: f64) -> bool {
    let since = clock::ticks().wrapping_sub(began);
    since > (clock::rate() * us) as u64 && has_news(since)
}
/// Uses the time in the middle of a request for the other clients of this thread. True when there was something to do.
pub fn serve_others(p: Pause) -> bool {
    let (sv, now) = (srv(), clock::ticks());
    let share = (clock::rate() * SHARE) as u64;
    let ((began, lent), (served, took)) = (BEGAN.get(), SERVED.get());
    if p == Pause::Works {
        epoch::pace(now.wrapping_sub(LOOKED.replace(now)) as f64 / (clock::rate() * OFTEN));
        // Others go first as soon as something came for them. In between the long request gets as much time as they took,
        // but not more than they can wait for.
        let took = took.min((clock::rate() * LOOKS) as u64);
        let (since, took) = if served > began { (now - served, took) } else { (now.wrapping_sub(began), 0) };
        if since < share && (since < took || !has_news(since)) {
            return false;
        }
    }
    if p == Pause::Waits || sv.has(gate::BUSY | gate::LOADING) {
        let served = answer_others();
        SERVED.set((clock::ticks(), 0));
        return served;
    }
    if sv.store.epochs.stopping() {
        // The sooner this request is over, the sooner everybody goes on.
        return false;
    }
    let helper = HELPERS.with_borrow_mut(|h| {
        let new = h.make.as_ref().filter(|_| h.level < LEVELS)?;
        let w = h.free.pop().unwrap_or_else(new);
        h.level += 1;
        Some((w, h.level == LEVELS))
    });
    let Some((mut w, last)) = helper else { return false };
    if p == Pause::Works {
        densor_store::db::let_go();
        sv.store.epochs.takes_long(true);
    }
    let before = exec::lent();
    // The request that was here first keeps at least half of the time, so another long one has to wait for its turn.
    let (gave, took) = (before.wrapping_sub(lent), now.wrapping_sub(began));
    w.t.quick = p == Pause::Holds || last || 2 * gave + 4 * share > took;
    w.until = now + share;
    let (open, nested, turns) = (epoch::open(false), epoch::nested(true), w.turns);
    w.round(0);
    epoch::nested(nested);
    epoch::open(open);
    let end = clock::ticks();
    BEGAN.set((began, lent));
    SERVED.set((end, end.wrapping_sub(now)));
    LOOKED.set(end);
    HELPED.set(true);
    exec::set_lent(before + end.wrapping_sub(now));
    let served = w.turns != turns;
    HELPERS.with_borrow_mut(|h| {
        h.level -= 1;
        h.free.push(w);
    });
    served
}
/// Hands over the replies that are ready. While a script runs for longer than it should, the other clients of this
/// thread hear that.
fn answer_others() -> bool {
    SECOND.with(|w| {
        // It is taken already when one of its clients has to wait itself.
        if let Ok(mut w) = w.try_borrow_mut()
            && let Some(w) = w.as_mut()
        {
            w.flush();
            if srv().has(gate::BUSY | gate::LOADING) {
                w.round(0);
            }
        }
    });
    false
}
fn ctl(poll: i32, op: i32, fd: i32, events: u32, data: u64) -> i32 {
    let mut e = libc::epoll_event { events, u64: data };
    // SAFETY: a plain call with a structure that lives long enough.
    unsafe { libc::epoll_ctl(poll, op, fd, &mut e) }
}
const BELL: u64 = u64::MAX;
const IN: u32 = (libc::EPOLLIN | libc::EPOLLRDHUP) as u32;
const OUT: u32 = libc::EPOLLOUT as u32;

impl Worker {
    /// For the thread that calls this.
    pub fn new(id: usize) -> Worker {
        let bell = srv().mail[id].bell;
        // Copies of all data go from file to socket, for which epoll is as good.
        let ring = if id < srv().workers { ring::open(bell) } else { None };
        let mut poll = -1;
        if ring.is_none() {
            // SAFETY: makes a new descriptor.
            poll = unsafe { libc::epoll_create1(libc::EPOLL_CLOEXEC) };
            assert!(poll >= 0, "epoll_create1 failed");
            ctl(poll, libc::EPOLL_CTL_ADD, bell, libc::EPOLLIN as u32, BELL);
        }
        let conns = Conns { me: id, ring, ..Default::default() };
        Worker::with(id, conns.ring.is_some(), poll, Rc::new(RefCell::new(conns)))
    }
    fn with(id: usize, rings: bool, poll: i32, conns: Rc<RefCell<Conns>>) -> Worker {
        let events = if rings { 0 } else { EVENTS };
        Worker {
            t: Thread::new(id),
            rings,
            poll,
            events: vec![libc::epoll_event { events: 0, u64: 0 }; events],
            conns,
            buf: vec![],
            plain: vec![],
            args: vec![],
            batch: vec![],
            pages: vec![],
            kept: 0,
            spare: 0,
            checked: 0,
            next: usize::MAX,
            kinds: Default::default(),
            shelved: 0,
            came: 0,
            silent: true,
            turns: 0,
            foreseen: 0,
            began: 0,
            patience: (clock::rate() * PATIENCE) as u64,
            filled: 0,
            home: 0,
            looks: 0,
            copies: id == srv().workers + helper::COPY,
            more: false,
            passed: 0,
            worked: 0,
            debt: 0,
            cleans: false,
            busy: false,
            until: 0,
            again: 0,
            stop: false,
        }
    }
    pub fn run(&mut self) {
        let mut second = Box::new(Worker::with(self.t.id, self.rings, self.poll, self.conns.clone()));
        second.t.aside = true;
        SECOND.set(Some(second));
        if !self.copies {
            let (id, rings, poll, conns) = (self.t.id, self.rings, self.poll, self.conns.clone());
            let make = move || {
                let mut w = Box::new(Worker::with(id, rings, poll, conns.clone()));
                w.t.open = true;
                w
            };
            HELPERS.with_borrow_mut(|h| h.make = Some(Box::new(make)));
        }
        MINE.set(Some((self.conns.clone(), self.t.id)));
        epoch::meanwhile(serve_others);
        tidy::others_wait(|us| us > 20 && has_news((us as f64 * clock::rate()) as u64));
        while !self.stop {
            self.round(1000);
        }
    }
    fn conns(&self) -> RefMut<'_, Conns> {
        self.conns.borrow_mut()
    }
    /// A helper gives the thread back when its time is over.
    fn is_over(&self) -> bool {
        self.t.open && (clock::ticks() >= self.until || srv().store.epochs.stopping())
    }
    /// Goes on with what helpers left: they do nothing that has to wait.
    #[cold]
    fn after_helpers(&mut self) {
        HELPED.set(false);
        srv().store.epochs.takes_long(false);
        HELPERS.with_borrow_mut(|h| h.free.iter_mut().for_each(|w| self.t.ready.append(&mut w.t.ready)));
        if !self.t.ready.is_empty() {
            exec::serve(&mut self.t);
        }
        let jobs = std::mem::take(&mut self.conns().jobs);
        jobs.into_iter().for_each(|m| self.deliver(m));
    }
    /// Clients whose request did not fit into the middle of another one try again.
    fn unpark(&mut self) {
        let (start, n) = (clock::ticks(), self.conns().parked.len());
        if !self.t.ready.is_empty() {
            exec::serve(&mut self.t);
        }
        for _ in 0..n {
            let next = self.conns().parked.pop_front();
            let Some(id) = next else { break };
            self.client(id, |w, s, c| {
                c.flags &= !state::LATER;
                w.go_on(s, c);
            });
            if self.is_over() {
                break;
            }
        }
        // What is in their way is there for a while, as it seems.
        let end = clock::ticks();
        self.again = end + (8 * end.wrapping_sub(start)).max((clock::rate() * 1000.0) as u64);
    }
    /// Looks at the first `n` events that epoll gave.
    fn events(&mut self, n: usize) {
        for i in 0..n {
            let (what, data) = (self.events[i].events, self.events[i].u64);
            if data == BELL {
                let mut b = 0u64;
                // SAFETY: reads 8 bytes from a descriptor of ours.
                unsafe { libc::read(srv().mail[self.t.id].bell, &mut b as *mut u64 as *mut _, 8) };
                continue;
            }
            let (slot, age) = (data as u32, (data >> 32) as u32);
            if self.conns().fits(slot, age) {
                self.turn(|w| w.ready(slot, what));
            }
            if self.conns().held.len() >= HELD {
                self.release();
            }
            if self.is_over() {
                break;
            }
        }
    }
    /// Looks at everything that the ring has reported until now.
    fn reports(&mut self) {
        let (calls, came) = {
            let mut l = self.conns();
            let r = l.ring();
            (r.calls, r.came)
        };
        loop {
            // The second worker may have been here meanwhile.
            let Some(works) = self.conns().ring().works(came) else { break };
            if works {
                self.turn(|w| {
                    if w.foreseen == 0 {
                        w.foresee();
                    }
                    w.report()
                })
            } else {
                self.report()
            }
            if self.conns().held.len() >= HELD {
                self.release();
            }
            if self.is_over() {
                return self.flush();
            }
        }
        {
            let mut l = self.conns();
            let r = l.ring();
            r.seen = r.seen.max(calls);
        }
        if self.t.aside || self.t.open {
            // Nobody knows when this one gets here again.
            self.flush();
        }
    }
    /// Waits for something to do, at most this many milliseconds, and does it.
    fn round(&mut self, most: u64) {
        let (n, turns) = (self.sleep(most), self.turns);
        if srv().mail[self.t.id].full.load(SeqCst) {
            self.turn(|w| w.read_mail());
        }
        steps::mark();
        let waits = !self.conns().parked.is_empty() || self.t.open && !self.t.ready.is_empty();
        if waits && (!self.t.open || clock::ticks() >= self.again) {
            self.turn(|w| w.unpark());
        }
        steps::mark();
        if self.rings {
            self.reports();
        } else {
            self.events(n);
        }
        steps::mark();
        if !self.t.aside && !self.conns().flows.is_empty() {
            // What is ready goes out before the next page of a long reply is made.
            self.flush();
            self.turn(|w| w.next_page());
        }
        steps::mark();
        if self.began > self.looks && !self.t.aside && !self.copies {
            let at_work = |w: usize| !srv().mail[w].sleeps.load(Relaxed);
            let moved = srv().homes.look(self.t.id, &mut self.home, at_work);
            // A move has its price, so there are not more than a few hundred of them in a second.
            self.looks = self.began + self.patience * if moved { 25 } else { 1 };
        }
        steps::mark();
        // Without any turn the clock of the thread stands still.
        let now = if turns == self.turns { clock::now_ms() } else { self.t.now };
        let due = self.conns().ends.first().is_some_and(|e| e.0 <= now);
        if due || !self.t.open && now >= self.checked + 1000 {
            self.turn(|w| w.clock());
        }
        if self.next != usize::MAX {
            self.turn(|w| w.look_after(n == 0));
        }
        steps::mark();
        if !self.conns().held.is_empty() {
            self.release();
        }
        if self.copies {
            self.pass_on();
        }
        if self.rings && self.t.open {
            self.flush();
        }
        if !self.t.aside && !self.t.open {
            self.clean(n == 0, now);
            if exec::has_gone() {
                // Keys went whose time was over. Clients may wait for them, or want to hear of it.
                self.turn(|w| exec::take_gone(&mut w.t));
            }
        }
    }
    /// Sends every replica what is new for it.
    fn pass_on(&mut self) {
        (self.more, self.passed) = (false, srv().feed.done());
        let mut hungry = false;
        for id in self.clients() {
            // The stream may only be read inside of a turn.
            self.turn(|w| {
                w.client(id, |w, s, c| {
                    if !c.net.polls_write {
                        w.write(s, c);
                    }
                    hungry |= !c.net.polls_write && repl::streams(c);
                });
            });
        }
        repl::hungry(hungry);
    }
    /// Has the changes written that replies wait for, and sends those that are ready. The log calls this worker when
    /// others are.
    fn release(&mut self) {
        let needs = self.conns().needs;
        if srv().log.strict() {
            // The disk takes its time.
            self.flush();
        }
        // A place behind the end of the stream is one of an earlier history.
        let (sv, head) = (srv(), srv().feed.position());
        sv.log.hurry(self.t.id, needs.min(head));
        let group = sv.group.on();
        if group {
            sv.log.wait(self.t.id);
            sv.group.look_at_own();
        }
        let (safe, era) = (sv.safe(), sv.group.era());
        // In another era all of them hear that their changes may be lost.
        let all = group && era != self.conns().era;
        let goes = |h: &(u64, u32, u32)| all || h.0 <= safe || !group && h.0 > head;
        if !self.conns().held.iter().any(goes) {
            return;
        }
        self.turn(|w| {
            // Not before the turn has begun, see `ring::works`.
            let ready: Vec<_> = {
                let mut l = w.conns();
                l.era = era;
                let r = l.held.extract_if(.., |h| goes(h)).collect();
                if l.held.is_empty() {
                    l.needs = 0;
                }
                r
            };
            for h in ready {
                let (_, s, age) = h;
                let c = {
                    let mut l = w.conns();
                    if l.at_work(s, age) {
                        l.held.push(h);
                    }
                    if l.fits(s, age) { l.take(s) } else { None }
                };
                if let Some(mut c) = c {
                    c.net.hold.listed = false;
                    w.write(s, &mut c);
                    w.keep(s, c);
                }
            }
        });
    }
    /// Up to where the output of a client may go. The rest waits for the log.
    fn may_go(&mut self, s: u32, c: &mut Client) -> usize {
        let (sv, end) = (srv(), c.out.b.len());
        if sv.group.on() {
            return self.may_go_in_group(s, c);
        }
        let safe = sv.log.safe();
        if safe == u64::MAX || !c.authed || c.flags & state::REPLICA != 0 {
            return end;
        }
        // Where the disk counts, a client does not see changes of others either before they are safe.
        let place = if sv.log.strict() { sv.feed.position() } else { c.sent };
        let go = c.net.hold.look(end, place, safe);
        if go < end {
            let head = sv.feed.position();
            c.net.hold.no_later(head);
            c.sent = c.sent.min(head);
            self.holds(s, c, place.min(head));
        }
        go
    }
    /// The same in a group, where changes count once more than half of the servers have them. A client learns nothing
    /// before that, neither from its own changes nor from those of others.
    #[cold]
    fn may_go_in_group(&mut self, s: u32, c: &mut Client) -> usize {
        let (sv, end) = (srv(), c.out.b.len());
        if !c.authed || c.flags & state::REPLICA != 0 {
            return end;
        }
        // A turn: the era cannot change now, and what is safe belongs to it.
        let go = c.net.hold.look_in_group(end, || sv.feed.position(), sv.group.safe(), sv.group.era());
        let Some(go) = go else {
            // The result is unknown, and the end of the connection says so.
            c.flags |= state::CLOSING;
            c.net.closing = false;
            return c.net.written;
        };
        if go < end {
            let at = c.net.hold.waits_for();
            self.holds(s, c, at);
        }
        go
    }
    /// Output of this client waits for the change at `place`.
    fn holds(&mut self, s: u32, c: &mut Client, place: u64) {
        let mut l = self.conns();
        if l.held.is_empty() {
            l.era = srv().group.era();
        }
        l.needs = l.needs.max(place);
        if !c.net.hold.listed {
            c.net.hold.listed = true;
            let age = l.slots[s as usize].age;
            l.held.push((c.net.hold.waits_for(), s, age));
        }
    }
    /// Waits until something happens. Tells how many events there are.
    fn sleep(&mut self, most: u64) -> usize {
        let mb = &srv().mail[self.t.id];
        let (most, parked) = {
            let l = self.conns();
            let most = l.ends.first().map_or(most, |e| e.0.saturating_sub(clock::now_ms()).min(most));
            (most, !l.parked.is_empty() || !l.flows.is_empty())
        };
        mb.sleeps.store(true, SeqCst);
        let news = || self.more || repl::is_hungry() && srv().feed.done() != self.passed;
        let looks = self.next != usize::MAX;
        let news = mb.full.load(SeqCst) || self.cleans || parked || looks || (self.copies && news());
        let most = if news { 0 } else { most };
        steps::look();
        // Requests often come close behind each other. When nothing is to happen for longer, the processor goes so deep
        // asleep that it needs 0.1 to 0.2 ms to wake up. So the first waits after some work are short.
        let mut short = if self.busy && most > SHORT_WAITS * SHORT / 1000 { SHORT_WAITS } else { 0 };
        let mut n = 0;
        while short > 0 && n == 0 {
            n = self.wait(SHORT);
            short -= 1;
        }
        if n == 0 {
            n = self.wait(most * 1000);
        }
        self.busy = n > 0;
        steps::looked();
        mb.sleeps.store(false, SeqCst);
        n
    }
    /// Waits for something, at most so many microseconds. Tells how many events there are.
    fn wait(&mut self, us: u64) -> usize {
        if self.rings {
            let mut l = self.conns();
            let r = l.ring();
            r.enter(if us == 0 || r.len() > 0 { Wait::Look } else { Wait::For(us) });
            return r.len();
        }
        let (e, n) = (self.events.as_mut_ptr(), self.events.len() as i32);
        if us % 1000 == 0 {
            // SAFETY: the buffer has room for this many events.
            return unsafe { libc::epoll_wait(self.poll, e, n, (us / 1000) as i32) }.max(0) as usize;
        }
        let t = libc::timespec { tv_sec: 0, tv_nsec: us as i64 * 1000 };
        // SAFETY: as above, and the time lives long enough. An older system does not know this call and gives an error.
        let r = unsafe { libc::syscall(libc::SYS_epoll_pwait2, self.poll, e, n, &t, std::ptr::null::<u8>(), 0) };
        r.max(0) as usize
    }
    /// Hands over the replies that wait for the next call into the system.
    fn flush(&mut self) {
        if self.rings {
            let mut l = self.conns();
            let r = l.ring();
            if r.queued > 0 {
                r.enter(Wait::No);
            }
        }
    }
    /// Clears dead records away when the background thread alone is too slow for that: the more of them there are, the
    /// more of its time a worker gives. When it has nothing else to do, it packs values as well.
    fn clean(&mut self, idle: bool, now: u64) {
        /// So many blocks the background thread packs alone.
        const FEW: u32 = 8;
        let s = &srv().store;
        let (worked, press) = (std::mem::take(&mut self.worked), s.tidy.press.load(Relaxed));
        steps::mark();
        let must = press != 0 || s.is_helping(&self.t.l);
        if !must && s.tidy.waiting.load(Relaxed) <= FEW {
            if self.cleans {
                self.cleans = false;
                densor_store::pack::rest_packing();
            }
            self.debt = 0;
            return;
        }
        // Without other work it looks for some of this next.
        self.cleans = true;
        let least = if s.tidy.hurries(now) { 300 } else { 50 };
        let share = if must { press.max(least) as u64 } else { 0 };
        self.debt = if idle { 1 } else { self.debt + (worked * share / 1000) as i64 };
        if self.debt > 0 {
            self.flush();
        }
        while self.debt > 0 {
            let start = clock::ticks();
            let what = if idle { Help::ALL } else { Help::CLEAN };
            self.cleans = memory::apart(|| s.help(&mut self.t.l, now, what));
            self.debt = if self.cleans { self.debt - clock::ticks().wrapping_sub(start) as i64 } else { 0 };
            steps::mark();
        }
        s.collect(&mut self.t.l, now);
    }
    /// One turn: memory that `f` finds stays valid until the end, and nobody stops the world meanwhile. A worker in the
    /// middle of a request is in a turn already.
    fn turn(&mut self, f: impl FnOnce(&mut Worker)) {
        let (sv, start, ran) = (srv(), clock::ticks(), self.t.ran);
        self.turns += 1;
        self.began = start;
        if !self.t.aside && !self.t.open {
            sv.store.epochs.enter(self.t.id);
        }
        self.t.sync_clock();
        f(self);
        let mut helped = false;
        loop {
            self.finish();
            if self.t.aside {
                return;
            }
            if self.t.open {
                if !self.t.own.is_empty() || !self.t.changes.is_empty() {
                    continue;
                }
                if std::mem::take(&mut self.t.pushed) {
                    repl::wake();
                }
                return;
            }
            if HELPED.get() {
                helped = true;
                self.after_helpers();
                continue;
            }
            // Buffers count as well, also those of clients whose request is not complete.
            crate::evict::make_good(&mut self.t);
            // Clients may have cached what had to go.
            if self.t.own.is_empty() && self.t.changes.is_empty() {
                break;
            }
        }
        sv.store.epochs.leave(self.t.id);
        steps::mark();
        sv.store.collect(&mut self.t.l, self.t.now);
        steps::mark();
        if helped {
            HELPERS.with_borrow_mut(|h| h.free.iter_mut().for_each(|w| sv.store.collect(&mut w.t.l, self.t.now)));
        }
        if std::mem::take(&mut self.t.pushed) {
            repl::wake();
        }
        let (st, now) = (self.t.st, clock::ticks());
        let took = now.wrapping_sub(start);
        if self.rings {
            let mut l = self.conns();
            let r = l.ring();
            if r.since != 0 && now.wrapping_sub(r.since) > self.patience {
                r.enter(Wait::No);
            }
        }
        self.worked += took;
        st.turns.add(1);
        st.busy.add(took);
        st.longest.most(took);
        st.fullest.most(self.t.ran - ran);
    }

    /// Passes on what the work of a turn led to, and writes the replies.
    fn finish(&mut self) {
        crate::tracking::broadcast(&mut self.t);
        let mut later = vec![];
        loop {
            while !self.t.own.is_empty() {
                for m in std::mem::take(&mut self.t.own) {
                    self.mail(m);
                }
            }
            let mut l = self.conns();
            if let Some(m) = l.next_mail() {
                drop(l);
                self.deliver(m);
                continue;
            }
            let Some((s, age)) = l.talk.pop() else { break };
            if l.at_work(s, age) {
                later.push((s, age));
            }
            if !l.fits(s, age) {
                continue;
            }
            let Some(mut c) = l.take(s) else { continue };
            drop(l);
            c.net.queued = false;
            self.write(s, &mut c);
            self.keep(s, c);
        }
        if !later.is_empty() {
            self.conns().talk.append(&mut later);
        }
    }

    // ---- mail

    fn read_mail(&mut self) {
        let mb = &srv().mail[self.t.id];
        let mut l = mb.mails.lock().unwrap();
        let mails = if self.t.aside {
            // New clients and the end of others cannot wait. The rest stays, in its order.
            let conns = self.conns();
            let here = |id: &u64| conns.ids.get(id).is_some_and(|s| !conns.slots[*s as usize].at_work());
            let urgent = |m: &mut Mail| match m {
                Mail::Accept(_) | Mail::Adopt(_) => true,
                Mail::Kill { id } => here(id),
                _ => false,
            };
            l.extract_if(.., urgent).collect()
        } else {
            mb.full.store(false, SeqCst);
            std::mem::take(&mut *l)
        };
        drop(l);
        for m in mails {
            self.mail(m);
        }
    }
    /// Delivers a mail, or what of it is for clients that are not at work right now.
    fn mail(&mut self, m: Mail) {
        if !self.t.aside && !self.t.open {
            return self.deliver(m);
        }
        let mut l = self.conns();
        let rest = match m {
            Mail::Woken { id, .. } | Mail::Kill { id } => match l.busy(id) {
                Some(x) => {
                    x.keep(m);
                    None
                }
                None => Some(m),
            },
            Mail::Push { mut ids, b } => {
                let one = |id| Mail::Push { ids: vec![id], b: b.clone() };
                ids.retain(|id| l.busy(*id).map(|x| x.keep(one(*id))).is_none());
                Some(Mail::Push { ids, b })
            }
            Mail::Raw { mut ids, b } => {
                let one = |id| Mail::Raw { ids: vec![id], b: b.clone() };
                ids.retain(|id| l.busy(*id).map(|x| x.keep(one(*id))).is_none());
                Some(Mail::Raw { ids, b })
            }
            Mail::Changed(x) => {
                let (news, mut to) = (x.news, vec![]);
                for y in x.to {
                    match l.busy(y.id) {
                        Some(x) => x.keep(letter(vec![y], news.clone())),
                        None => to.push(y),
                    }
                }
                Some(letter(to, news))
            }
            Mail::Run(_) => {
                l.jobs.push(m);
                None
            }
            m => Some(m),
        };
        drop(l);
        if let Some(m) = rest {
            self.deliver(m);
        }
    }
    fn deliver(&mut self, m: Mail) {
        match m {
            Mail::Accept(i) => self.accept(*i),
            Mail::Adopt(c) => self.adopt(c),
            Mail::Woken { id, b, sent } => {
                self.client(id, |w, s, c| {
                    if c.waiter.is_some() {
                        w.wake(c);
                        c.net.hold.touch(srv().group.era(), !srv().has(gate::REPLICA));
                        let from = c.out.at();
                        c.out.raw(&b);
                        c.sent = c.sent.max(sent);
                        w.after(c, from);
                        w.go_on(s, c);
                    }
                });
            }
            Mail::Push { ids, b } => {
                for id in ids {
                    // Large messages go out at once, so that there are never many copies of them.
                    self.news(id, b.len() > 16 << 10, |c| {
                        c.out.b.push(if c.out.v3 { b'>' } else { b'*' });
                        c.out.raw(&b[1..]);
                        true
                    });
                }
            }
            Mail::Raw { ids, b } => {
                for id in ids {
                    self.news(id, false, |c| {
                        c.out.raw(&b);
                        true
                    });
                }
            }
            Mail::Changed(l) => {
                for x in l.to {
                    let there = self.news(x.id, false, |c| crate::tracking::tell(c, &x, &l.news));
                    if !there && let Some((thread, m)) = crate::tracking::lost(x) {
                        post(&mut self.t, thread, m);
                    }
                }
            }
            Mail::Kill { id } => {
                let to = srv().workers + helper::COPY;
                if !self.client(id, |_, _, c| c.flags |= state::CLOSING) && !self.copies {
                    // It may have moved after the mail was sent.
                    srv().mail[to].put(Mail::Kill { id });
                }
            }
            Mail::Resume => {
                let paused = std::mem::take(&mut self.conns().paused);
                paused.into_iter().for_each(|id| self.again(id));
            }
            Mail::Run(f) => f(self),
        }
    }
    /// Retry the same bytes on the owning worker so HELLO and both Memcached protocols
    /// keep their own reply formats, connection state and pipeline order.
    pub fn password_ready(&mut self, id: u64, result: Box<crate::acl::password::Answer>) {
        self.client(id, |w, s, c| {
            if c.waiter.as_ref().is_some_and(|p| p.why == exec::Why::Password) {
                w.wake(c);
                let previous = w.t.password.replace(result);
                w.go_on(s, c);
                w.t.password = previous;
            }
        });
    }
    /// A client that waited tries its request again.
    fn again(&mut self, id: u64) {
        self.client(id, |w, s, c| {
            c.flags &= !state::PAUSED;
            c.info.paused.store(false, SeqCst);
            srv().interest.blocked.fetch_sub(1, Relaxed);
            w.go_on(s, c);
        });
    }
    /// What these clients waited for is there.
    pub fn unpause(&mut self, ids: &[u64]) {
        for id in ids {
            let mut l = self.conns();
            let Some(i) = l.paused.iter().position(|x| x == id) else { continue };
            l.paused.swap_remove(i);
            drop(l);
            self.again(*id);
        }
    }
    /// Writes news for a client if it is still there. `f` tells whether there are any. In the middle of a long reply
    /// they wait for the end of it. False: the client is gone.
    fn news(&mut self, id: u64, at_once: bool, f: impl FnOnce(&mut Client) -> bool) -> bool {
        self.client(id, |w, s, c| {
            let Some(mut x) = c.flow.take() else {
                return match f(c) {
                    true if at_once => w.write(s, c),
                    true => w.say(s, c),
                    false => {}
                };
            };
            let change = |c: &mut Client, x: &mut Flow| {
                std::mem::swap(&mut c.out.b, &mut x.news);
                std::mem::swap(&mut c.net.hold, &mut x.hold);
                std::mem::swap(&mut c.net.written, &mut x.written);
            };
            change(c, &mut x);
            f(c);
            change(c, &mut x);
            c.flow = Some(x);
            w.limit(c);
        })
    }
    /// Runs `f` with a client of this worker, if it is still there.
    pub fn client(&mut self, id: u64, f: impl FnOnce(&mut Worker, u32, &mut Client)) -> bool {
        let found = {
            let mut l = self.conns();
            l.ids.get(&id).copied().and_then(|s| l.take(s).map(|c| (s, c)))
        };
        let Some((s, mut c)) = found else { return false };
        self.look_at_flight(&mut c);
        f(self, s, &mut c);
        self.keep(s, c);
        true
    }
    pub fn clients(&self) -> Vec<u64> {
        self.conns().ids.keys().copied().collect()
    }
    /// Puts a client back after work on it, or ends it.
    fn keep(&mut self, s: u32, c: Box<Client>) {
        self.keep_or_close(s, c);
        if config::CLIENT_MEMORY.on() {
            memory::settle();
        }
    }
    fn keep_or_close(&mut self, s: u32, mut c: Box<Client>) {
        let more = c.out.b.len() > c.net.written || c.net.flies != 0 || c.net.sealed() || c.flow.is_some();
        if c.flags & state::CLOSING != 0 && !(c.net.closing && more) {
            return self.close(s, c);
        }
        c.show();
        c.show_output();
        if config::CLIENT_MEMORY.on() && !crate::evict::client_fits(&mut self.t, &c.info) {
            c.flags |= state::CLOSING;
            return self.close(s, c);
        }
        if c.flags & state::REPLICA != 0 && !self.copies {
            return self.hand_over(s, c);
        }
        // It may send faster than its turns come. Such a turn needs nothing of the client, so this ends by itself.
        let full = c.net.rest.len() > READ && c.flow.as_ref().is_some_and(|f| f.is_empty());
        if full != c.net.full {
            c.net.full = full;
            self.hear(s, &c);
        }
        self.conns().put_back(s, c);
    }
    /// Reads no more from a client that is full, and from others again.
    fn hear(&mut self, s: u32, c: &Client) {
        if !self.rings {
            return self.poll(s, c);
        }
        let mut l = self.conns();
        let l = &mut *l;
        let (x, r) = (&mut l.slots[s as usize], l.ring.as_mut().unwrap());
        if x.leaves {
            // Its next worker asks for its bytes.
        } else if c.net.full {
            if x.hears {
                r.deaf(s, x.age);
            }
        } else if !x.hears && x.late.is_none() && !c.flow.as_ref().is_some_and(|f| f.last) {
            x.hears = true;
            r.listen(c.net.fd, s, x.age);
        }
    }
    /// A client became a replica: from now on the worker of the replicas serves it.
    fn hand_over(&mut self, s: u32, mut c: Box<Client>) {
        let (sv, to) = (srv(), srv().workers + helper::COPY);
        let mut l = self.conns();
        if self.rings {
            let x = &mut l.slots[s as usize];
            if x.hears || x.late.is_some() || c.net.flies != 0 {
                // What the system still does for it comes first. The last report brings it here again.
                let (age, stop) = (x.age, x.hears && !x.leaves);
                x.leaves = true;
                if stop {
                    l.ring().deaf(s, age);
                }
                return l.put_back(s, c);
            }
        } else {
            ctl(self.poll, libc::EPOLL_CTL_DEL, c.net.fd, 0, 0);
        }
        let mail = l.slots[s as usize].mail.take();
        l.vacate(c.id, s);
        drop(l);
        (c.net.polls_write, c.net.queued, c.net.full) = (false, false, false);
        if let Some(f) = &mut c.flow {
            f.queued = false;
        }
        c.net.hold = Default::default();
        sv.clients[to].lock().unwrap().awake.insert(c.id, c.info.clone());
        c.info.count(0);
        c.info.thread.store(to, SeqCst);
        sv.clients[self.t.id].lock().unwrap().awake.remove(&c.id);
        sv.clients_of[to].fetch_add(1, Relaxed);
        sv.clients_of[self.t.id].fetch_sub(1, Relaxed);
        repl::start_worker();
        sv.mail[to].put(Mail::Adopt(c));
        mail.into_iter().flat_map(|l| *l).for_each(|m| self.deliver(m));
    }
    fn adopt(&mut self, mut c: Box<Client>) {
        if c.info.dead.load(SeqCst) {
            c.flags |= state::CLOSING;
        }
        let s = self.place(&c);
        if srv().config.on("repl-disable-tcp-nodelay") {
            option(c.net.fd, libc::IPPROTO_TCP, libc::TCP_NODELAY, 0);
        }
        self.go_on(s, &mut c);
        self.keep(s, c);
    }
    /// Notes that a client has something to write.
    pub fn say(&mut self, s: u32, c: &mut Client) {
        if !c.net.queued && !c.net.polls_write && c.net.flies == 0 {
            c.net.queued = true;
            let mut l = self.conns();
            let age = l.slots[s as usize].age;
            l.talk.push((s, age));
        }
        self.limit(c);
    }
    fn wake(&mut self, c: &mut Client) {
        if let Some(w) = c.waiter.take() {
            if w.until != 0 {
                self.conns().ends.remove(&(w.until, c.id));
            }
            c.info.waiter.lock().unwrap().take();
            srv().interest.blocked.fetch_sub(1, Relaxed);
        }
        c.flags &= !state::BLOCKED;
    }

    // ---- connections

    fn accept(&mut self, info: Info) {
        let sv = srv();
        let mut c = Box::new(Client::new(info));
        c.flags |= c.info.flags.load(Relaxed) & state::UNIX;
        if c.info.tls {
            c.net.tls = Session::accept().map(Box::new);
            if c.net.tls.is_none() {
                c.flags |= state::CLOSING;
            }
        }
        let s = self.place(&c);
        sv.clients[self.t.id].lock().unwrap().awake.insert(c.id, c.info.clone());
        self.keep(s, c);
    }
    /// Gives a client a place, and listens to it from now on.
    fn place(&mut self, c: &Client) -> u32 {
        let mut l = self.conns();
        let s = l.free.pop().unwrap_or(l.slots.len() as u32);
        if s as usize == l.slots.len() {
            l.slots.push(Slot::default());
        }
        l.ids.insert(c.id, s);
        let (x, fd) = (&mut l.slots[s as usize], c.net.fd);
        (x.hears, x.leaves) = (self.rings, false);
        let age = x.age;
        if self.rings {
            l.ring().listen(fd, s, age);
        } else {
            ctl(self.poll, libc::EPOLL_CTL_ADD, fd, IN, (age as u64) << 32 | s as u64);
        }
        s
    }
    fn close(&mut self, s: u32, mut c: Box<Client>) {
        let sv = srv();
        if let Some(w) = &c.waiter {
            w.cancel();
        }
        self.wake(&mut c);
        if c.flags & state::PAUSED != 0 {
            self.conns().paused.retain(|x| *x != c.id);
            sv.interest.blocked.fetch_sub(1, Relaxed);
        }
        if c.flags & state::LATER != 0 {
            self.conns().parked.retain(|x| *x != c.id);
        }
        c.unwatch();
        crate::cmd::pubsub::leave_all(&mut c);
        sv.tracking.forget(&mut c);
        crate::tracking::sent(&mut c.net.hold);
        repl::gone(&mut c);
        if c.flags & state::MONITOR != 0 {
            crate::cmd::admin::end_monitor(c.id);
        }
        self.conns().ids.remove(&c.id);
        c.info.dead.store(true, SeqCst);
        c.info.count(0);
        sv.clients[self.t.id].lock().unwrap().awake.remove(&c.id);
        sv.clients_of[self.t.id].fetch_sub(1, Relaxed);
        sv.client_count.fetch_sub(1, SeqCst);
        *c.info.given_back.lock().unwrap() = true;
        // What is queued for this descriptor must not meet the next connection, which may get the same number.
        self.flush();
        if c.net.polls_write {
            // The system may still have its output, but not for long.
            self.t.st.away.add(c.net.fly_room as u64);
        }
        if c.net.flies == 0
            && let Some(t) = &mut c.net.tls
        {
            t.bye(c.net.fd);
        }
        let mut l = self.conns();
        if self.rings {
            // Ends what the system still does for this client.
            // SAFETY: the descriptor belongs to this client.
            unsafe { libc::shutdown(c.net.fd, libc::SHUT_RDWR) };
            if let Some((flight, _)) = l.slots[s as usize].late.take().and_then(|x| x.sent) {
                l.ring().land(flight);
                self.t.st.away.sub(c.net.fly_room as u64);
            }
        }
        // SAFETY: as above.
        unsafe { libc::close(c.net.fd) };
        let mail = l.slots[s as usize].mail.take();
        l.vacate(c.id, s);
        drop(l);
        let i = c.info.clone();
        drop(c);
        crate::evict::has_left(&i);
        // Some of it concerns other clients.
        mail.into_iter().flat_map(|l| *l).for_each(|m| self.deliver(m));
    }
    fn ready(&mut self, s: u32, what: u32) {
        let Some(mut c) = self.conns().take(s) else { return };
        let id = c.id;
        if what & OUT != 0 {
            self.write(s, &mut c);
        }
        let waits = what & !OUT != 0 && self.read(s, &mut c);
        self.keep(s, c);
        if waits {
            self.after_mail(id);
        }
    }
    /// A client goes on when the mail is read.
    fn after_mail(&mut self, id: u64) {
        self.read_mail();
        self.client(id, |w, s, c| w.go_on(s, c));
    }

    // ---- reports of io_uring

    /// Many clients that send one request each: the parts of the memory that these need are asked for together, before
    /// the first of them runs. `look_ahead` does the same for the requests of one client.
    fn foresee(&mut self) {
        const FAR: usize = 16;
        if self.t.aside {
            return;
        }
        let store = &srv().store;
        let l = self.conns();
        let mut come: [(u32, &[u8]); FAR] = [(0, &[]); FAR];
        let mut n = 0;
        for (x, y) in come.iter_mut().zip(l.ring.as_ref().unwrap().coming()) {
            *x = y;
            n += 1;
        }
        if n > 1 {
            let mut keys = [(0, 0); FAR];
            let mut m = 0;
            for (s, b) in &come[..n] {
                if let Some(c) = &l.slots[*s as usize].c
                    && c.net.tls.is_none()
                    && let Some(k) = resp::second(b)
                {
                    keys[m] = (c.db, store.key(k).h);
                    prefetch(store.db(c.db).seg(keys[m].1) as *const _ as *const u8);
                    m += 1;
                }
            }
            let segs = || keys[..m].iter().map(|(db, h)| (store.db(*db).seg(*h), *h));
            if segs().fold(false, |far, (s, h)| s.prefetch(h) | far) {
                segs().for_each(|(s, h)| s.prefetch_leaf(h));
                segs().for_each(|(s, h)| s.prefetch_place(h));
            }
            segs().for_each(|(s, h)| s.prefetch_record(&store.arena, h));
        }
        drop(l);
        self.foreseen = n;
    }
    fn report(&mut self) {
        let e = self.conns().ring().next();
        match e {
            None | Some(Event::Bell) => {}
            Some(Event::Heard { slot, age, n, b, more }) => {
                self.foreseen = self.foreseen.saturating_sub((n > 0) as usize);
                self.heard(slot, age, n, b, more)
            }
            Some(Event::Sent { flight, n }) => self.landed(flight, n),
            Some(Event::Late { slot, age }) => self.late(slot, age),
            Some(Event::Look { slot, age, writes }) => {
                // Whoever has it in hand writes as well, and then looks at its state.
                if self.conns().fits(slot, age) {
                    self.look(slot, writes);
                }
            }
        }
    }
    /// Bytes from a client, or an end.
    fn heard(&mut self, s: u32, age: u32, n: i32, mut b: Vec<u8>, more: bool) {
        let over = !more && n <= 0 && !matches!(-n, libc::ENOBUFS | libc::ECANCELED);
        {
            let mut l = self.conns();
            let l = &mut *l;
            let (x, r) = (&mut l.slots[s as usize], l.ring.as_mut().unwrap());
            if x.age != age {
                // It is gone.
                return r.give(b);
            }
            x.hears = more;
            if x.at_work() {
                let y = x.late.get_or_insert_default();
                y.over |= over;
                let before = y.b.len();
                y.b.extend_from_slice(&b);
                if more && before <= READ && y.b.len() > READ {
                    r.deaf(s, age);
                }
                return r.give(b);
            }
            x.fed |= n > 0;
        }
        if !b.is_empty() {
            self.arrives(s, &mut b);
        }
        self.conns().ring().give(b);
        if !more {
            self.ended(s, age, over, n == -libc::ENOBUFS);
        }
    }
    /// Nothing more is reported for this client until it is asked for. `none_left`: because there was no buffer.
    fn ended(&mut self, s: u32, age: u32, over: bool, none_left: bool) {
        {
            let mut l = self.conns();
            let l = &mut *l;
            if l.slots[s as usize].idle && l.fits(s, age) {
                let c = l.take(s);
                l.slots[s as usize].c = c;
            }
            let (x, r) = (&mut l.slots[s as usize], l.ring.as_mut().unwrap());
            let Some(c) = x.c.as_mut().filter(|_| x.age == age) else { return };
            if over {
                hung_up(c);
            } else if !x.leaves {
                if c.net.full {
                    return;
                }
                x.hears = true;
                let fed = std::mem::take(&mut x.fed);
                return if none_left { r.listen_again(c.net.fd, s, age, fed) } else { r.listen(c.net.fd, s, age) };
            }
        }
        self.look(s, false);
    }
    /// Work for a client whose state changed.
    fn look(&mut self, s: u32, writes: bool) {
        let c = self.conns().take(s);
        if let Some(mut c) = c {
            if writes && (c.flags & state::CLOSING == 0 || c.net.closing) {
                self.write(s, &mut c);
            }
            self.keep(s, c);
        }
    }
    fn arrives(&mut self, s: u32, b: &mut [u8]) {
        let (c, leaves) = {
            let mut l = self.conns();
            (l.take(s), l.slots[s as usize].leaves)
        };
        let Some(mut c) = c else { return };
        if leaves {
            // Its next worker reads this.
            match &mut c.net.tls {
                None => c.net.rest.add(b),
                Some(t) => {
                    if t.open(b, c.net.rest.room()).is_err() || t.over {
                        c.flags |= state::CLOSING;
                    }
                }
            }
            return self.keep(s, c);
        }
        let id = c.id;
        let waits = match c.net.tls {
            None => self.arrived(s, &mut c, b.len(), Some(b)),
            Some(_) => self.opened(s, &mut c, b),
        };
        self.keep(s, c);
        if waits {
            self.after_mail(id);
        }
    }
    /// The system took `n` bytes of a flight, or could not.
    fn landed(&mut self, i: u32, n: i32) {
        let st = self.t.st;
        let b = {
            let mut l = self.conns();
            let l = &mut *l;
            let r = l.ring.as_mut().unwrap();
            let f = r.flight(i);
            let (s, age) = (f.slot, f.age);
            let x = &mut l.slots[s as usize];
            if x.age == age && x.at_work() {
                x.late.get_or_insert_default().sent = Some((i, n));
                return;
            }
            let mut c = x.c.as_mut().filter(|_| x.age == age);
            if n > 0 {
                f.at += n as usize;
                st.writes.add(1);
                // What was sealed is counted already.
                let n = n as usize;
                let plain = if c.as_ref().is_some_and(|c| c.net.tls.is_some()) { 0 } else { n as u64 };
                st.net_out.add(plain);
                if let Some(c) = &mut c {
                    c.info.net_out.add(plain);
                    c.net.flies -= n;
                    if c.net.flies > 0 {
                        c.show_output();
                        return r.go_on(i);
                    }
                }
            }
            let b = r.land(i);
            if let Some(c) = c {
                if n <= 0 {
                    c.flags |= state::CLOSING;
                    c.net.closing = false;
                }
                let full = std::mem::take(&mut c.net.polls_write);
                if !full {
                    st.away.sub(c.net.fly_room as u64);
                }
                (c.net.flies, c.net.fly_room) = (0, 0);
                if full || !c.out.b.is_empty() || c.flow.is_some() || c.flags & state::CLOSING != 0 || x.leaves {
                    r.look(s, age, !x.leaves);
                } else {
                    c.net.soft_since = 0;
                    c.show_output();
                }
            } else {
                st.away.sub(b.capacity() as u64);
            }
            b
        };
        self.keep_page(b);
    }
    /// What came for a client while it was not in its place.
    fn late(&mut self, s: u32, age: u32) {
        let x = {
            let mut l = self.conns();
            let x = &mut l.slots[s as usize];
            if x.age == age && x.c.is_some() { x.late.take() } else { None }
        };
        let Some(mut x) = x else { return };
        if let Some((flight, n)) = x.sent {
            self.landed(flight, n);
        }
        if !x.b.is_empty() && self.conns().fits(s, age) {
            self.arrives(s, &mut x.b);
        }
        let ended = {
            let l = self.conns();
            l.fits(s, age) && !l.slots[s as usize].hears
        };
        if ended {
            self.ended(s, age, x.over, false);
        }
    }

    // ---- reading

    /// Makes the shared buffer larger after a read of `n` bytes that filled it.
    fn fit(&mut self, n: usize) {
        if n == self.buf.len() {
            self.filled = self.t.now;
            if n < READ {
                self.buf = vec![0; self.most().min(n * 8)];
            }
        }
    }
    /// These buffers of all threads together stay below a 64th of the memory.
    fn most(&self) -> usize {
        (crate::evict::reach() / 64 / srv().workers).clamp(READ_FIRST, READ)
    }
    /// Reads requests and runs them. True: they have to wait for the mail. Who heard that a key changed or a message was
    /// sent, and asks something then, gets that news before the reply.
    fn read(&mut self, s: u32, c: &mut Client) -> bool {
        let rest = c.net.rest.len();
        // A long value goes to its place at once, without a detour through the shared buffer.
        if self.buf.is_empty() {
            // Only the second worker gets here, and only when a script takes long.
            self.buf = vec![0; READ_FIRST];
        }
        let direct = c.net.need > rest + self.buf.len() && c.net.tls.is_none();
        let mut buf = std::mem::take(&mut self.buf);
        let (p, room) = if direct {
            let r = c.net.rest.room();
            r.reserve(c.net.need - rest);
            let v = r.spare_capacity_mut();
            (v.as_mut_ptr() as *mut u8, v.len())
        } else {
            (buf.as_mut_ptr(), buf.len())
        };
        // SAFETY: the buffer has `room` bytes.
        let n = unsafe { libc::recv(c.net.fd, p as *mut _, room, 0) };
        let e = std::io::Error::last_os_error().raw_os_error();
        let mut waits = false;
        if n > 0 {
            let n = n as usize;
            if direct {
                // SAFETY: the system filled this many bytes.
                unsafe { c.net.rest.room().set_len(rest + n) };
            }
            waits = match c.net.tls {
                None => self.arrived(s, c, n, if direct { None } else { Some(&buf[..n]) }),
                Some(_) => self.opened(s, c, &mut buf[..n]),
            };
        } else if n == 0 {
            hung_up(c);
            if c.flow.is_some() {
                self.poll(s, c);
            }
        } else if !matches!(e, Some(libc::EAGAIN | libc::EINTR)) {
            c.flags |= state::CLOSING;
            c.net.closing = false;
        }
        self.buf = buf;
        if !direct {
            self.fit(n.max(0) as usize);
        }
        waits
    }
    /// The same for bytes of an encrypted connection.
    fn opened(&mut self, s: u32, c: &mut Client, b: &mut [u8]) -> bool {
        let mut plain = std::mem::take(&mut self.plain);
        let t = c.net.tls.as_mut().unwrap();
        let was = t.ready;
        let r = t.open(b, &mut plain);
        let (new, over) = (t.ready && !was, t.over);
        if new {
            greet(c, self.t.now);
        }
        let mut waits = false;
        if plain.is_empty() {
            c.info.last.store(self.t.now, Relaxed);
            self.write(s, c);
        } else {
            waits = self.arrived(s, c, plain.len(), Some(&plain));
        }
        if let Err(e) = r {
            log::verbose(&format!(
                "Error accepting a client connection: {e} (addr={} laddr={})",
                c.info.addr, c.info.laddr
            ));
            // It still hears why.
            end_after_reply(c);
        } else if over {
            hung_up(c);
        }
        plain.clear();
        if plain.capacity() <= 2 * self.most() {
            self.plain = plain;
        }
        waits
    }
    /// The client sent `n` bytes: `data`, or they are in their place already. Returns what `read` does.
    fn arrived(&mut self, s: u32, c: &mut Client, n: usize, data: Option<&[u8]>) -> bool {
        self.t.st.net_in.add(n as u64);
        self.t.st.reads.add(1);
        c.info.net_in.add(n as u64);
        c.info.last.store(self.t.now, Relaxed);
        if let Some(x) = &c.copy {
            x.heard();
        }
        let full = c.net.rest.len() + data.map_or(0, |d| d.len());
        if full > config::QUERY_LIMIT.size() {
            crate::log::warn(&format!("Closing client that reached max query buffer length: {}", c.info.addr));
            c.flags |= state::CLOSING;
            return false;
        }
        if full > READ && config::CLIENT_MEMORY.on() {
            // Before the request runs, which may need as much again.
            c.show();
            if !crate::evict::client_fits(&mut self.t, &c.info) {
                c.flags |= state::CLOSING;
                return false;
            }
        }
        let mail = !self.t.aside && srv().mail[self.t.id].full.load(SeqCst);
        match data {
            // The usual case: whole requests, nothing to copy.
            Some(d) if c.net.rest.is_empty() && !c.stopped() && !mail => {
                c.net.fresh = n;
                let done = self.requests(c, d);
                c.net.fresh = 0;
                self.save(c, &d[done..]);
            }
            _ => {
                self.save(c, data.unwrap_or(&[]));
                if mail {
                    return true;
                }
                self.rest(c);
            }
        }
        self.write(s, c);
        false
    }
    /// Keeps bytes of a request that is not complete, or cannot run yet.
    fn save(&mut self, c: &mut Client, b: &[u8]) {
        if c.net.need > c.net.rest.len() + b.len() {
            let r = c.net.rest.room();
            r.reserve_exact(c.net.need - r.len());
        }
        c.net.rest.add(b);
    }
    /// Runs what was read before and could not run yet.
    fn rest(&mut self, c: &mut Client) {
        if c.net.rest.is_empty() || c.net.rest.len() < c.net.need || c.stopped() {
            return;
        }
        let mut b = std::mem::take(&mut c.net.rest);
        c.net.fresh = b.len();
        let done = self.requests(c, &b);
        c.net.fresh = 0;
        b.done(done);
        c.net.rest = b;
    }
    /// The client may go on: runs what waits, then writes.
    fn go_on(&mut self, s: u32, c: &mut Client) {
        self.rest(c);
        self.write(s, c);
    }

    // ---- requests

    /// Runs the requests in `data` and returns how many bytes are done with.
    fn requests(&mut self, c: &mut Client, data: &[u8]) -> usize {
        if c.info.mc {
            return self.lines(c, data);
        }
        // SAFETY: the words are dropped below, before `data` goes away.
        let data: &'static [u8] = unsafe { std::mem::transmute(data) };
        let mut at = 0;
        if c.out.b.capacity() == 0 {
            c.out.b = self.page();
        }
        let (much, start) = (c.out.b.len() + TURN, clock::ticks());
        let mut args = std::mem::take(&mut self.args);
        let mut batch = std::mem::take(&mut self.batch);
        // From here on others can be served whenever a request waits or takes long.
        let open = epoch::open(!self.t.aside && !self.copies);
        (c.net.need, c.net.head) = (0, 0);
        while at < data.len() && !c.stopped() {
            if at > 0 && self.is_over() {
                c.flags |= state::LATER;
                self.put_aside(c);
                break;
            }
            if crate::acl::outdated(c) && !crate::acl::renew(c) {
                c.flags |= state::CLOSING;
                break;
            }
            args.clear();
            batch.clear();
            let lim = Limits { bulk: config::MAX_BULK.size(), line: 64 << 10, trusted: c.authed };
            let most = if c.authed { BATCH } else { 1 };
            let (first, mut next, mut odd) = (at, at, None);
            while batch.len() < most && next < data.len() {
                let from = args.len() as u32;
                match resp::request(data, next, &mut args, &lim, |a, b| &data[a..b]) {
                    Parsed::Done(end) => {
                        batch.push(Request { from, to: args.len() as u32, end, cmd: None, hash: 0 });
                        next = end;
                    }
                    p => {
                        odd = Some(p);
                        break;
                    }
                }
            }
            self.look_ahead(c, &args, &mut batch);
            self.t.last = clock::ticks();
            BEGAN.set((self.t.last, exec::lent()));
            for (i, r) in batch.iter().enumerate() {
                at = r.end;
                if r.from == r.to {
                    continue;
                }
                if !r.cmd.is_some_and(|c| c.has(flag::QUICK)) {
                    // Others need not wait for it.
                    self.flush();
                    self.t.last = clock::ticks();
                }
                let a = &args[r.from as usize..r.to as usize];
                self.t.again = r.hash != 0
                    && batch.get(i + 1).is_some_and(|n| {
                        n.hash == r.hash
                            && args[n.from as usize + 1] == a[1]
                            && n.cmd.is_some_and(|c| c.has(flag::QUICK))
                    });
                self.one(c, r.cmd, r.hash, a);
                if !self.t.again {
                    self.t.let_go();
                }
                if c.out.b.len() > much && at < data.len() && !c.stopped() {
                    // The others get their turn before its next request.
                    c.flow = Some(Box::default());
                }
                if c.stopped() {
                    if c.flags & (state::PAUSED | state::LATER) != 0 {
                        // It was not run, and comes again.
                        at = if i == 0 { first } else { batch[i - 1].end };
                        self.put_aside(c);
                    }
                    break;
                }
            }
            (self.t.last, self.t.again) = (0, false);
            self.t.let_go();
            if at < data.len() && !c.stopped() && others_wait(start, 2.0 * LOOKS) {
                c.flow = Some(Box::default());
            }
            if c.stopped() || at != next {
                break;
            }
            match odd {
                None if !batch.is_empty() => {}
                None => break,
                Some(Parsed::More(need)) => {
                    c.net.need = need;
                    if need > 32 << 10 {
                        let line = |i: usize| i + data[i..].iter().position(|b| *b == b'\n').map_or(0, |n| n + 1);
                        let known = args.get(batch.last().map_or(0, |b| b.to as usize)..).and_then(|p| p.last());
                        let after = |w: &&[u8]| w.as_ptr() as usize - data.as_ptr() as usize + w.len() + 2;
                        c.net.head = line(known.map_or_else(|| line(at), after)) - at;
                    }
                    break;
                }
                Some(Parsed::Line(end, after)) => {
                    let line = &data[at..end];
                    match text::words(line) {
                        None => {
                            let e = "ERR Protocol error: unbalanced quotes in request";
                            srv().failed(e);
                            c.out.error(e);
                            end_after_reply(c);
                            break;
                        }
                        Some(w) if w.is_empty() => {}
                        Some(w) => {
                            let a: Vec<&[u8]> = w.iter().map(|x| &x[..]).collect();
                            if a[0].eq_ignore_ascii_case(b"post") || a[0].eq_ignore_ascii_case(b"host:") {
                                web(c);
                                break;
                            }
                            self.one(c, None, 0, &a);
                            if c.flags & (state::PAUSED | state::LATER) != 0 {
                                self.put_aside(c);
                                break;
                            }
                        }
                    }
                    at = after;
                }
                Some(Parsed::Bad(e)) => {
                    let e = format!("ERR {e}");
                    srv().failed(&e);
                    c.out.error(&e);
                    end_after_reply(c);
                    break;
                }
                Some(Parsed::Done(_)) => unreachable!(),
            }
        }
        epoch::open(open);
        if c.out.b.is_empty() {
            let b = std::mem::take(&mut c.out.b);
            self.keep_page(b);
        }
        // Nothing may point into the data any more.
        self.t.known = (0, 0, 0);
        args.clear();
        // A command of very many words leaves a long list behind.
        give_back(&mut args);
        self.args = args;
        self.batch = batch;
        at
    }
    /// `requests` for a client that speaks Memcached's protocol.
    fn lines(&mut self, c: &mut Client, data: &[u8]) -> usize {
        use crate::memcached::{Parsed, parse};
        if c.out.b.capacity() == 0 {
            c.out.b = self.page();
        }
        let open = epoch::open(!self.t.aside && !self.copies);
        (c.net.need, c.net.head) = (0, 0);
        // Clients that did not log in may send small requests only.
        let limit = if c.authed { config::MAX_BULK.size() } else { 16 << 10 };
        let (mut at, mut n, start) = (0, 0, clock::ticks());
        while at < data.len() && c.flags & state::STOPPED == 0 {
            n += 1;
            if n % 32 == 0 && others_wait(start, 2.0 * LOOKS) {
                c.flow = Some(Box::default());
                break;
            }
            if at > 0 && self.is_over() {
                c.flags |= state::LATER;
                self.put_aside(c);
                break;
            }
            if crate::acl::outdated(c) && !crate::acl::renew(c) {
                c.flags |= state::CLOSING;
                break;
            }
            let from = c.out.at();
            if data[at] == memcached_binary::REQUEST {
                match self.binary(c, from, &data[at..], limit) {
                    Ok(_) if c.flags & (state::PAUSED | state::LATER) != 0 => {
                        self.put_aside(c);
                        break;
                    }
                    Ok(n) => at += n,
                    Err(need) => {
                        c.net.need = need;
                        break;
                    }
                }
                continue;
            }
            let next = match parse(&data[at..], limit) {
                Parsed::More(need) => {
                    c.net.need = need;
                    break;
                }
                Parsed::Say { text, end, close } => {
                    let stranger = !c.authed && !close && !text.is_empty();
                    c.out.raw(if stranger { "CLIENT_ERROR unauthenticated\r\n" } else { text }.as_bytes());
                    if close {
                        end_after_reply(c);
                    }
                    end
                }
                Parsed::Web => {
                    web(c);
                    break;
                }
                Parsed::Get { keys, cas, exptime, end } => {
                    let run = |k: &&[u8]| match exptime {
                        Some(exptime) => {
                            let words: [&[u8]; 4] = [b"mc.gat", k, exptime, b"cas"];
                            self.line(c, from, false, &words[..3 + cas as usize])
                        }
                        None => {
                            let words: [&[u8]; 3] = [b"mc.get", k, b"cas"];
                            self.line(c, from, false, &words[..2 + cas as usize])
                        }
                    };
                    if keys.iter().all(run) {
                        c.out.raw(b"END\r\n");
                    }
                    end
                }
                Parsed::Run { mut words, mut says, quiet, end } => {
                    if !c.authed && words[..3.min(words.len())].iter().step_by(2).eq([&b"mc.store"[..], b"set"].iter())
                    {
                        // Who has to log in sends user and password as the value of any key.
                        let data = words[5];
                        words = match data.iter().position(|b| *b == b' ') {
                            Some(i) => vec![b"auth", &data[..i], &data[i + 1..]],
                            None => vec![b"auth", data],
                        };
                        says = "STORED\r\n";
                    }
                    if self.line(c, from, quiet, &words) && !says.is_empty() && !quiet {
                        c.out.b.truncate(from);
                        c.out.raw(says.as_bytes());
                    }
                    end
                }
                Parsed::Meta { words, end } => {
                    self.meta(c, from, &words);
                    end
                }
            };
            if c.flags & (state::PAUSED | state::LATER) != 0 {
                // It was not run, and comes again.
                self.put_aside(c);
                break;
            }
            at += next;
        }
        epoch::open(open);
        if c.out.b.is_empty() {
            let b = std::mem::take(&mut c.out.b);
            self.keep_page(b);
        }
        self.t.known = (0, 0, 0);
        at
    }
    /// Runs a request of Memcached's binary protocol and gives its length. An error says how many bytes it needs.
    fn binary(&mut self, c: &mut Client, from: usize, b: &[u8], limit: usize) -> Result<usize, usize> {
        let (mut r, acl) = (memcached_binary::read(b, limit)?, &srv().acl);
        if r.is_login() && acl.default_user().logs_in_alone() && acl.names(false).len() == 1 {
            r.has_no_use();
        }
        let stranger = !c.authed && !r.is_open();
        if !stranger {
            let words = r.words();
            let words: Vec<&[u8]> = words.iter().map(|w| &w[..]).collect();
            match words.first() {
                None => {}
                Some(w) if w.starts_with(b"mc.m") => self.meta(c, from, &words),
                Some(_) => _ = self.line(c, from, false, &words),
            }
        }
        if c.flags & (state::PAUSED | state::LATER) == 0 {
            let text = c.out.b.split_off(from);
            r.answer((!stranger).then_some(&text), &mut c.out.b);
            if stranger || r.ends() {
                end_after_reply(c);
            }
        }
        Ok(r.len)
    }
    /// Runs a meta command of Memcached's protocol.
    fn meta(&mut self, c: &mut Client, from: usize, words: &[&[u8]]) {
        let (first, key);
        let mut words = words.to_vec();
        // A key that is no text comes in base64.
        first = 2 + (words[0] == b"mc.ms") as usize;
        if words[first..].contains(&&b"b"[..]) {
            key = crate::certs::base64(words[1]).filter(|k| !k.is_empty());
            let Some(key) = &key else { return c.out.raw(b"CLIENT_ERROR error decoding key\r\n") };
            words[1] = key;
        }
        if words[0] == b"mc.me" {
            // It has no other flags.
            words.truncate(2);
        }
        self.line(c, from, false, &words);
        if c.out.b[from..] != *b"~" {
            return;
        }
        // The key has to change: its value is out of date, and this client may be the one that brings a new one.
        c.out.b.truncate(from);
        words[0] = b"mc.mgw";
        if !self.line(c, from, false, &words) && c.flags & (state::PAUSED | state::LATER) == 0 {
            // It must not change anything here. So another one will do that.
            c.out.b.truncate(from);
            words[0] = b"mc.mg";
            // No client can send a word like this.
            words.push(b" ");
            self.line(c, from, false, &words);
        }
    }
    /// Runs a command for a request whose answer begins at `from`. False: an error is the whole answer, or it was not run.
    fn line(&mut self, c: &mut Client, from: usize, quiet: bool, a: &[&[u8]]) -> bool {
        let (cmd, at) = (srv().table.find(a[0]), c.out.at());
        if !cmd.is_some_and(|c| c.has(flag::QUICK)) {
            // Others need not wait for it.
            self.flush();
        }
        self.t.last = clock::ticks();
        BEGAN.set((self.t.last, exec::lent()));
        if quiet {
            c.flags |= state::REPLY_SKIP;
        }
        self.one(c, cmd, 0, a);
        self.t.last = 0;
        if c.flags & (state::PAUSED | state::LATER) != 0 {
            c.out.b.truncate(from);
            return false;
        }
        if c.out.b.get(at) != Some(&b'-') {
            return true;
        }
        let e = crate::memcached::error(&c.out.b[at..]);
        c.out.b.truncate(from);
        c.out.raw(&e);
        false
    }
    /// The client goes on when a pause is over, or the request in the middle of which its own came.
    fn put_aside(&mut self, c: &mut Client) {
        if c.flags & state::BLOCKED != 0 {
            // The password helper will wake this connection. A normal RESUME must leave it alone.
            c.flags &= !state::PAUSED;
            return;
        }
        if c.flags & state::LATER != 0 {
            return self.conns().parked.push_back(c.id);
        }
        self.conns().paused.push(c.id);
        c.info.paused.store(true, SeqCst);
        srv().interest.blocked.fetch_add(1, Relaxed);
    }
    /// Finds the commands of a batch, and asks the processor to fetch what they will need.
    fn look_ahead(&mut self, c: &Client, args: &[&[u8]], batch: &mut [Request]) {
        let sv = srv();
        let db = sv.store.db(c.db);
        for r in batch.iter_mut().filter(|r| r.from != r.to) {
            r.cmd = sv.table.find(args[r.from as usize]);
            if r.to - r.from > 1 && r.cmd.is_some_and(|c| c.span.0 == 1) {
                r.hash = sv.store.key(args[r.from as usize + 1]).h;
                prefetch(db.seg(r.hash) as *const _ as *const u8);
            }
        }
        if batch.len() > 1 {
            let mut far = false;
            for r in batch.iter().filter(|r| r.hash != 0) {
                far |= db.seg(r.hash).prefetch(r.hash);
            }
            if far {
                batch.iter().filter(|r| r.hash != 0).for_each(|r| db.seg(r.hash).prefetch_leaf(r.hash));
                batch.iter().filter(|r| r.hash != 0).for_each(|r| db.seg(r.hash).prefetch_place(r.hash));
            }
            for r in batch.iter().filter(|r| r.hash != 0) {
                db.seg(r.hash).prefetch_record(&sv.store.arena, r.hash);
            }
        }
    }
    /// `hash`: of the first key, or 0.
    fn one(&mut self, c: &mut Client, cmd: Option<&'static Command>, hash: u64, a: &[&[u8]]) {
        const ODD: u32 =
            state::REPLICA | state::REPLY_OFF | state::REPLY_SKIP | state::REPLY_SKIP_NEXT | state::CACHING;
        /// Their replies stay in one piece.
        const WHOLE: u32 = state::REPLICA | state::PRIMARY | state::REPLY_OFF | state::REPLY_SKIP;
        let (from, began) = (c.out.at(), self.t.last);
        c.flags &= !state::REPLIED;
        self.t.known = if hash != 0 { (a[1].as_ptr() as usize, a[1].len(), hash) } else { (0, 0, 0) };
        if c.flags & WHOLE == 0 && !c.info.mc && !LIMITED.load(Relaxed) {
            (c.out.flows, c.out.turn) = (true, c.out.b.len() + TURN);
        }
        request(&mut self.t, c, cmd, a);
        (c.out.flows, c.out.turn) = (false, usize::MAX);
        if c.flags & (state::PAUSED | state::LATER) != 0 {
            return;
        }
        if c.out.more.is_some() {
            self.begin(c, a, began);
        }
        c.info.commands.add(1);
        if c.flags & ODD != 0 {
            self.after(c, from);
        }
        if let Some(w) = &c.waiter
            && w.until != 0
        {
            self.conns().ends.insert((w.until, c.id));
        }
    }
    /// The reply is long. Its next pages follow when the first one is out, see `flow`.
    #[cold]
    fn begin(&mut self, c: &mut Client, a: &[&[u8]], began: u64) {
        let goes_on = c.out.more.as_ref().is_some_and(|x| x.source.is_some());
        let mut f = Flow::begin(&mut c.out);
        if goes_on && let Some(n) = c.cmd.checked_sub(1) {
            f.cmd = Some((&srv().table.all[n as usize], a.iter().map(|w| w.to_vec()).collect()));
            f.ticks.0 = if began == 0 { 0 } else { self.t.last.wrapping_sub(began) };
        }
        c.flow = Some(f);
    }
    /// Makes the next page for the client that waited longest for one. After the last page its next requests run.
    fn next_page(&mut self) {
        let next = {
            let mut l = self.conns();
            let Some((s, age)) = l.flows.pop_front() else { return };
            if l.at_work(s, age) {
                l.flows.push_back((s, age));
            }
            if l.fits(s, age) { l.take(s).map(|c| (s, c)) } else { None }
        };
        let Some((s, mut c)) = next else { return };
        if let Some(mut f) = c.flow.take() {
            f.queued = false;
            let mut more = !f.is_empty();
            if more && c.out.b.is_empty() && c.net.flies == 0 {
                if f.makes() {
                    let i = self.pages.iter().rposition(|b| b.capacity() >= PAGE);
                    let b = i.map(|i| self.pages.swap_remove(i));
                    self.kept -= b.as_ref().map_or(0, |b| b.capacity());
                    self.spare = self.spare.min(self.pages.len());
                    c.out.b = b.unwrap_or_else(|| Vec::with_capacity(PAGE));
                }
                let start = clock::ticks();
                c.out.turn = TURN;
                more = f.more(&mut c.out);
                c.out.turn = usize::MAX;
                // The begin of this reply went out when what it tells about was safe.
                c.net.hold.passes(c.out.b.len());
                if let Some((cmd, _)) = &f.cmd {
                    let took = clock::ticks().wrapping_sub(start);
                    self.t.st.per(cmd.id).ticks.add(took);
                    f.ticks.1 += took;
                }
            }
            if more {
                c.flow = Some(f);
            } else {
                self.over(&mut c, f);
            }
        }
        self.write(s, &mut c);
        self.keep(s, c);
    }
    /// A long reply is over. What came meanwhile follows it, and then the next requests run.
    fn over(&mut self, c: &mut Client, mut f: Box<Flow>) {
        c.out.raw(&f.news);
        let (slow, first, all) = (srv().slow_ticks.load(Relaxed), f.ticks.0, f.ticks.0 + f.ticks.1);
        if let Some((cmd, a)) = f.cmd.take()
            && all >= slow
            && first < slow
        {
            let a: Vec<&[u8]> = a.iter().map(|w| &w[..]).collect();
            crate::server::slow(&self.t, c, cmd, &a, all);
        }
        self.rest(c);
        if f.last {
            match &mut c.flow {
                Some(x) => x.last = true,
                None => end_after_reply(c),
            }
        }
    }
    /// CLIENT REPLY OFF and SKIP: takes back the reply that was just written.
    fn after(&mut self, c: &mut Client, from: usize) {
        if c.flags & state::REPLICA != 0 && c.flags & state::MONITOR == 0 && c.out.b.len() > from {
            let name = c.cmd.checked_sub(1).map_or("<unknown>", |n| srv().table.all[n as usize].real());
            if !name.ends_with("sync") {
                // A reply would end up in the middle of the stream.
                let reply = c.out.b.split_off(from);
                if reply[0] == b'-' {
                    crate::replay::odd(("master", "replica"), &text::lossy(reply[1..].trim_ascii_end()), name);
                }
                c.flags |= state::CLOSING;
                let line = crate::cmd::client::line(&c.info, self.t.now);
                crate::log::warn(&format!("Replica generated a reply to command '{name}', disconnecting it: {line}"));
            }
        }
        if c.flags & (state::REPLY_OFF | state::REPLY_SKIP | state::REPLY_SKIP_NEXT) != 0 {
            // What tells about subscriptions is news, not a reply.
            let news = c.cmd > 0
                && srv().table.all[c.cmd as usize - 1].real().ends_with("subscribe")
                && c.out.b.get(from) != Some(&b'-');
            if c.flags & (state::REPLY_OFF | state::REPLY_SKIP) != 0 && !news {
                c.out.b.truncate(from);
            }
            c.flags &= !state::REPLY_SKIP;
            if c.flags & state::REPLY_SKIP_NEXT != 0 {
                c.flags = c.flags & !state::REPLY_SKIP_NEXT | state::REPLY_SKIP;
            }
        }
        if c.flags & state::CACHING != 0 && c.multi.is_none() && c.waiter.is_none() {
            // CLIENT CACHING is for the next command, or for the next transaction as a whole.
            let name = &srv().table.all[c.cmd.max(1) as usize - 1].name;
            if !name.starts_with("client") {
                c.flags &= !state::CACHING;
            }
        }
    }

    // ---- writing

    /// Sends what may go. When all of a page is out the next one can be made.
    fn write(&mut self, s: u32, c: &mut Client) {
        self.write_out(s, c);
        let out = c.out.b.is_empty() && c.net.flies == 0 && !c.net.sealed();
        if let Some(f) = c.flow.as_mut().filter(|f| !f.queued && (out || f.is_empty())) {
            f.queued = true;
            let mut l = self.conns();
            let age = l.slots[s as usize].age;
            l.flows.push_back((s, age));
        }
    }
    fn write_out(&mut self, s: u32, c: &mut Client) {
        if !self.t.changes.is_empty() {
            // Others hear of a change before the client that made it gets its reply.
            crate::tracking::broadcast(&mut self.t);
        }
        let copies = self.copies && c.copy.is_some();
        if c.net.sealed() || copies {
            // Handshakes and alerts go out even without a reply, and replicas get more than replies.
        } else if c.out.b.len() == c.net.written {
            return;
        }
        if c.net.flies != 0 {
            // The rest follows when that is over.
            self.look_at_flight(c);
            return self.limit(c);
        }
        if c.out.b.len() - c.net.written > 64 << 10 {
            // Whoever is over the limit gets nothing of it.
            self.limit(c);
            if c.flags & state::CLOSING != 0 && !c.net.closing {
                return;
            }
        }
        if !c.known && crate::cmd::debug::FULL_BUFFERS.load(Relaxed) {
            return self.limit(c);
        }
        let go = self.may_go(s, c).max(c.net.written);
        if self.rings && c.net.tls.is_some() {
            if c.net.written < go || c.net.sealed() {
                self.fly_sealed(s, c, go);
            }
            return self.limit(c);
        }
        if self.rings && go < DIRECT {
            if go > 0 {
                self.fly(s, c, go);
            }
            return self.limit(c);
        }
        while c.net.written < go || c.net.sealed() {
            let from = c.net.written;
            let Some(n) = send(&mut c.net, &c.out.b[from..go]) else {
                c.flags |= state::CLOSING;
                c.net.closing = false;
                return;
            };
            if n == 0 {
                break;
            }
            self.t.st.writes.add(1);
            self.t.st.net_out.add(n as u64);
            c.info.net_out.add(n as u64);
            c.net.written += n;
        }
        let mut left = c.net.written < go || c.net.sealed();
        if copies && !left {
            match repl::pour(c) {
                repl::Pour::Done => left = c.net.sealed(),
                repl::Pour::More => self.more = true,
                repl::Pour::Full => left = true,
                repl::Pour::Gone => {
                    c.flags |= state::CLOSING;
                    c.net.closing = false;
                    return;
                }
            }
        }
        crate::tracking::sent(&mut c.net.hold);
        if c.net.written == c.out.b.len() && !left {
            c.net.hold.drop_front(usize::MAX);
            c.net.written = 0;
            c.net.soft_since = 0;
            let b = std::mem::take(&mut c.out.b);
            self.keep_page(b);
        } else if self.rings {
            if left {
                self.fly(s, c, go);
                self.stuck(c);
            }
            return self.limit(c);
        } else if c.net.written > (1 << 20).max(c.out.b.len() / 2) {
            c.net.hold.drop_front(c.net.written);
            c.out.b.drain(..c.net.written);
            c.net.written = 0;
        }
        if left != c.net.polls_write {
            c.net.polls_write = left;
            self.poll(s, c);
        }
        self.limit(c);
    }
    /// Tells epoll what this client waits for. One that said that nothing more comes is not asked again.
    fn poll(&mut self, s: u32, c: &Client) {
        let last = c.flags & state::CLOSING != 0 || c.net.full || c.flow.as_ref().is_some_and(|f| f.last);
        let what = if last { 0 } else { IN } | if c.net.polls_write { OUT } else { 0 };
        let data = (self.conns().slots[s as usize].age as u64) << 32 | s as u64;
        ctl(self.poll, libc::EPOLL_CTL_MOD, c.net.fd, what, data);
    }
    /// Finds out that the system could not pass on at once what it has: the connection is full.
    fn look_at_flight(&mut self, c: &mut Client) {
        if c.net.flies != 0 && !c.net.polls_write && c.net.flew <= self.conns().ring().seen {
            self.stuck(c);
            crate::tracking::sent(&mut c.net.hold);
        }
    }
    /// From now on the output on its way costs as much as any other.
    fn stuck(&mut self, c: &mut Client) {
        c.net.polls_write = true;
        self.t.st.away.sub(c.net.fly_room as u64);
    }
    /// The next call into the system hands over the output of a client up to byte `go`.
    fn fly(&mut self, s: u32, c: &mut Client, go: usize) {
        let (at, all) = (std::mem::take(&mut c.net.written), go == c.out.b.len());
        let b = if all || go - at > c.out.b.len() - go {
            let rest = if all { vec![] } else { c.out.b.split_off(go) };
            std::mem::replace(&mut c.out.b, rest)
        } else {
            let mut b = self.page();
            // The bytes that went already are left out below as well.
            b.extend_from_slice(&c.out.b[..go]);
            c.out.b.drain(..go);
            b
        };
        c.net.hold.drop_front(if all { usize::MAX } else { go });
        self.launch(s, c, b, at);
    }
    /// The same for an encrypted connection, a piece at a time. What is sealed is not needed any more.
    fn fly_sealed(&mut self, s: u32, c: &mut Client, go: usize) {
        let from = c.net.written;
        let to = go.min(from + PIECE);
        let mut b = self.page();
        c.net.tls.as_mut().unwrap().seal(&c.out.b[from..to], &mut b);
        self.t.st.net_out.add((to - from) as u64);
        c.info.net_out.add((to - from) as u64);
        c.net.written = to;
        if to == c.out.b.len() {
            c.net.hold.drop_front(usize::MAX);
            c.net.written = 0;
            let old = std::mem::take(&mut c.out.b);
            self.keep_page(old);
        } else if to > (1 << 20).max(c.out.b.len() / 2) {
            c.net.hold.drop_front(to);
            c.out.b.drain(..to);
            c.net.written = 0;
        }
        self.launch(s, c, b, 0);
    }
    /// Gives `b` to the system, from byte `at` on.
    fn launch(&mut self, s: u32, c: &mut Client, b: Vec<u8>, at: usize) {
        crate::tracking::sent(&mut c.net.hold);
        (c.net.flies, c.net.fly_room) = (b.len() - at, b.capacity());
        self.t.st.away.add(b.capacity() as u64);
        let began = self.began;
        let mut l = self.conns();
        let age = l.slots[s as usize].age;
        let r = l.ring();
        if r.since == 0 {
            r.since = began;
        }
        c.net.flew = r.calls + 1;
        r.send(c.net.fd, s, age, b, at);
    }
    /// Room for a reply.
    fn page(&mut self) -> Vec<u8> {
        let Some(b) = self.pages.pop() else { return Vec::with_capacity(FIRST) };
        self.kept -= b.capacity();
        self.spare = self.spare.min(self.pages.len());
        b
    }
    fn keep_page(&mut self, mut b: Vec<u8>) {
        let (n, most) = (b.capacity(), most_kept());
        if n > 0 && n <= most && self.kept + n <= 4 * most {
            b.clear();
            self.pages.push(b);
            self.kept += n;
        }
    }
    /// Ends clients that do not read what they asked for.
    fn limit(&mut self, c: &mut Client) {
        let waiting = c.waits();
        // Who never logged in has no business with much memory.
        if !c.known && (waiting > 1024 || waiting > 0 && crate::cmd::debug::FULL_BUFFERS.load(Relaxed)) {
            crate::log::warn(&format!("Client {} did not log in and does not read its replies: closed.", c.info.addr));
            c.flags |= state::CLOSING;
            c.net.closing = false;
            return;
        }
        let waiting = waiting + repl::waiting(c);
        if waiting < 64 << 10 || c.flags & state::PRIMARY != 0 {
            return;
        }
        let [hard, soft, secs] = output_limit(c);
        let waiting = waiting as u64;
        let mut over = hard != 0 && waiting >= hard;
        if soft != 0 && waiting >= soft {
            if c.net.soft_since == 0 {
                c.net.soft_since = self.t.now;
            }
            // In whole seconds, so that nobody is closed too early.
            over |= self.t.now / 1000 - c.net.soft_since / 1000 > secs;
        } else {
            c.net.soft_since = 0;
        }
        if over && c.flags & state::CLOSING == 0 {
            let line = crate::cmd::client::line(&c.info, self.t.now);
            crate::log::warn(&format!("Client {line} closed for overcoming of output buffer limits."));
            c.flags |= state::CLOSING;
            c.net.closing = false;
        }
    }

    // ---- time

    fn clock(&mut self) {
        let now = self.t.now;
        loop {
            let mut l = self.conns();
            let Some(&(at, id)) = l.ends.first().filter(|e| e.0 <= now) else { break };
            l.ends.remove(&(at, id));
            drop(l);
            let there = self.client(id, |w, s, c| {
                let Some(x) = c.waiter.clone() else { return };
                if !x.cancel() {
                    // Another thread serves it right now. Its answer comes by mail, or the wait goes on.
                    w.conns().ends.insert((now + 1, id));
                    return;
                }
                w.wake(c);
                x.count(&w.t, None);
                let from = c.out.at();
                crate::interest::time_is_over(&mut c.out, &x);
                w.after(c, from);
                w.go_on(s, c);
            });
            let mut l = self.conns();
            if !there && l.ids.contains_key(&id) {
                // It is at work.
                l.ends.insert((now + 1, id));
            }
        }
        if self.t.open || now < self.checked + 1000 && now >= self.checked {
            return;
        }
        self.checked = now;
        crate::script::rest(&mut self.t);
        if self.buf.len() > READ_FIRST && (now > self.filled + 10_000 || self.most() == READ_FIRST) {
            self.buf = vec![0; READ_FIRST];
        }
        // What was not needed for a second is given back.
        self.kept -= self.pages.drain(..self.spare).map(|b| b.capacity()).sum::<usize>();
        self.spare = self.pages.len();
        if self.rings {
            let mut l = self.conns();
            let n = l.ids.len();
            l.ring().adjust(now, n);
        }
        // The last look at all clients may still go on.
        if self.next == usize::MAX {
            self.next = 0;
        }
    }
    /// Looks after the next of the clients. Each of them has its turn once a second, however many there are, and those
    /// that send something never wait for that. `quiet`: nothing else is to do.
    fn look_after(&mut self, quiet: bool) {
        const STEP: usize = 64;
        let now = self.t.now;
        let limit = config::TIMEOUT.get().max(0) as u64 * 1000;
        let over = |last: u64| limit != 0 && now.saturating_sub(last) > limit;
        let all = self.conns().slots.len();
        let to = all.min(self.next + STEP);
        for s in self.next.min(all) as u32..to as u32 {
            let c = {
                let mut l = self.conns();
                let x = &l.slots[s as usize];
                let old = |s| over(srv().clients[l.me].lock().unwrap().last(s));
                if x.c.is_some() || x.idle && limit != 0 && old(s) { l.take(s) } else { None }
            };
            let Some(mut c) = c else { continue };
            self.look_at_flight(&mut c);
            let special = state::REPLICA | state::PRIMARY | state::BLOCKED;
            if c.flags & special == 0 && c.subscriptions() == 0 && over(c.info.last.load(Relaxed)) {
                crate::log::verbose("Closing idle client");
                c.flags |= state::CLOSING;
            }
            if self.copies && repl::keep_alive(&mut c) {
                self.say(s, &mut c);
            }
            self.limit(&mut c);
            if let Some(c) = self.shelve(s, c) {
                self.keep(s, c);
            }
        }
        self.next = if to == all { usize::MAX } else { to };
        if to == all {
            // Many of them left room behind, or nobody has work for this thread any more.
            let came = srv().stats[self.t.id].net_in.get();
            let silent = came.abs_diff(self.came) < 4096;
            if silent && !self.silent {
                srv().store.rest(&self.t.l);
            }
            if silent && !self.silent || quiet && self.shelved >= 64 {
                self.shelved = 0;
                self.kinds.forget();
                memory::loosen();
            }
            (self.came, self.silent) = (came, silent);
        }
    }
    /// Leaves only a record of a client that is silent, or gives it back.
    fn shelve(&mut self, s: u32, c: Box<Client>) -> Option<Box<Client>> {
        let hears = {
            let x = &self.conns().slots[s as usize];
            x.hears == self.rings && !x.leaves && x.late.is_none() && x.mail.is_none()
        };
        if !hears || self.t.aside || self.copies {
            return Some(c);
        }
        let c = idle::shelve(self.t.id, s, c, self.t.now, &mut self.kinds);
        if c.is_none() {
            self.shelved += 1;
            self.conns().slots[s as usize].idle = true;
        }
        c
    }
}
/// The client says that nothing more comes from it, or it is gone. A long reply still goes out to its end.
fn hung_up(c: &mut Client) {
    match &mut c.flow {
        Some(f) => f.last = true,
        None => {
            c.flags |= state::CLOSING;
            c.net.closing = false;
        }
    }
}
/// A client showed its certificate. Its name can be that of a user, who then needs no password.
#[cold]
fn greet(c: &mut Client, now: u64) {
    let (sv, by) = (srv(), srv().config.text("tls-auth-clients-user"));
    if by == "off" {
        return;
    }
    let Some(p) = c.net.tls.as_ref().and_then(|t| t.peer()) else { return };
    let names = if by == "CN" { p.name.into_iter().collect() } else { p.uris };
    let user = |n: &Vec<u8>| sv.acl.user(n).filter(|u| u.is_on());
    if let Some(u) = names.iter().find_map(user) {
        if !crate::audit::login((&u.name[..], &c.info.addr[..], c.id)) {
            return;
        }
        log::verbose(&format!("TLS: Auto-authenticated client as {}", text::quoted(&u.name)));
        return c.login(u);
    }
    match names.last() {
        Some(n) => {
            log::verbose(&format!("TLS: No matching user found for certificate {by} {}", text::quoted(n)));
            crate::acl::no_user(now, c, n);
        }
        None => log::debug(&format!("TLS: The certificate has no {by}")),
    }
}
/// The largest reply buffer that a worker keeps.
fn most_kept() -> usize {
    crate::evict::room().min(64 << 10) as usize
}
/// Hands bytes to a connection. Tells how many it took, 0 when it is full, and None when it is gone.
pub fn send(net: &mut Net, b: &[u8]) -> Option<usize> {
    loop {
        let n = match &mut net.tls {
            // SAFETY: the bytes are ours.
            None => unsafe { libc::send(net.fd, b.as_ptr() as *const _, b.len(), libc::MSG_NOSIGNAL) },
            Some(t) => t.write(net.fd, b),
        };
        if n >= 0 {
            return Some(n as usize);
        }
        match std::io::Error::last_os_error().raw_os_error() {
            Some(libc::EINTR) => {}
            Some(libc::EAGAIN) => return Some(0),
            _ => return None,
        }
    }
}
/// The same with a part of a file, from byte `at` to at most its end.
pub fn send_file(net: &mut Net, f: &File, at: u64, end: u64, most: u64) -> Option<usize> {
    let size = (end - at).min(most) as usize;
    if net.tls.is_some() {
        let mut b = vec![0; size.min(256 << 10)];
        let n = f.read_at(&mut b, at).ok().filter(|n| *n > 0)?;
        return send(net, &b[..n]);
    }
    let mut at = at as libc::off_t;
    loop {
        // SAFETY: a plain call with two descriptors of ours.
        let n = unsafe { libc::sendfile(net.fd, f.as_raw_fd(), &mut at, size) };
        match std::io::Error::last_os_error().raw_os_error() {
            _ if n > 0 => return Some(n as usize),
            Some(libc::EINTR) if n < 0 => {}
            Some(libc::EAGAIN) if n < 0 => return Some(0),
            _ => return None,
        }
    }
}
type OutputLimits = [[u64; 3]; 3];
static OUTPUT: std::sync::RwLock<OutputLimits> = std::sync::RwLock::new([[0; 3]; 3]);
/// There is a limit for the output of ordinary clients. It counts whole replies, so none of them goes in pages.
static LIMITED: AtomicBool = AtomicBool::new(false);

/// How much may wait for a client: at most, and for how many seconds. 0 stands for no limit.
fn output_limit(c: &Client) -> [u64; 3] {
    let l = *OUTPUT.read().unwrap();
    if c.flags & state::REPLICA == 0 || c.flags & state::MONITOR != 0 {
        return l[if c.subscriptions() > 0 { 2 } else { 0 }];
    }
    let [hard, soft, secs] = l[1];
    // What is kept for replicas anyway may also wait for them. Without a limit there is still an end.
    let hard = if hard == 0 { u64::MAX } else { hard.max(crate::repl::backlog()) };
    [hard.min(feed::FAR), soft, secs]
}
/// The size from which on a reply is of no use, because the client is closed.
pub fn most_output(c: &Client) -> usize {
    match output_limit(c)[0] {
        0 => usize::MAX,
        n => n as usize,
    }
}
/// Reads the limits from the settings again.
pub fn read_output_limits() {
    let t = srv().config.text("client-output-buffer-limit");
    let w: Vec<&str> = t.split_whitespace().collect();
    let mut l = [[0; 3]; 3];
    for (i, c) in w.chunks(4).enumerate().take(3) {
        for k in 0..3 {
            l[i][k] = text::memory(c[k + 1].as_bytes()).unwrap_or(0) as u64;
        }
    }
    LIMITED.store(l[0][0] != 0 || l[0][1] != 0, Relaxed);
    *OUTPUT.write().unwrap() = l;
}
/// The reply of a client whose time is over.
pub fn empty_reply(o: &mut Out, nil: Nil) {
    match nil {
        Nil::Array => o.nil_array(),
        Nil::Bulk => o.nil(),
    }
}

// ---- listening

/// The sockets for new connections.
pub static LISTENERS: Mutex<Vec<Listener>> = Mutex::new(vec![]);
/// Connections that were ended because all of them together used too much memory.
pub static EVICTED: AtomicU64 = AtomicU64::new(0);
/// The addresses of `bind`, and whether it is no error when this machine does not have one.
pub fn addresses(c: &config::Config) -> Vec<(String, bool)> {
    let one = |a: &str| {
        let (a, optional) = a.strip_prefix('-').map_or((a, false), |a| (a, true));
        let ip = match a {
            "*" => "0.0.0.0",
            "::*" => "::",
            a => a,
        };
        (ip.to_string(), optional)
    };
    c.text("bind").split_whitespace().map(one).collect()
}
/// Whether the error says that this machine has no such address.
pub fn is_missing(e: &std::io::Error) -> bool {
    let none = [libc::EADDRNOTAVAIL, libc::EAFNOSUPPORT, libc::EPROTONOSUPPORT, libc::ENOPROTOOPT];
    e.raw_os_error().is_some_and(|n| none.contains(&n))
}
/// Whether protected mode turns away who comes from this address.
pub fn is_stranger(addr: &str) -> bool {
    let near = addr.starts_with("127.") || addr.starts_with("[::1]");
    config::PROTECTED.on() && !near && srv().acl.default_user().logs_in_alone()
}
/// A web browser was tricked into talking to us.
fn web(c: &mut Client) {
    crate::log::warn("Possible SECURITY ATTACK detected: a web request came in");
    c.flags |= state::CLOSING;
}
/// Opens the sockets that `bind`, `port`, `tls-port` and `memcached-port` ask for, keeps those that are open and closes
/// the others.
pub fn relisten() -> Result<(), String> {
    let c = &srv().config;
    let mut want = vec![];
    // Whether it is encrypted, and whether it is for Memcached clients.
    let memcached = (c.on("memcached-tls"), true);
    for (item, kind) in [("port", (false, false)), ("tls-port", (true, false)), ("memcached-port", memcached)] {
        let port = c.num(item) as u16;
        for (ip, optional) in addresses(c).into_iter().filter(|_| port != 0) {
            want.push((format!("{ip} {port}"), kind, optional));
        }
    }
    let mut l = LISTENERS.lock().unwrap();
    let stays = |x: &Listener| x.unix || want.iter().any(|w| w.0 == x.name && w.1 == (x.tls, x.mc));
    let (mut now, gone): (Vec<_>, Vec<_>) = std::mem::take(&mut *l).into_iter().partition(stays);
    // SAFETY: the sockets are ours, and the main thread uses them only with the lock.
    let close = |l: &[Listener]| {
        for x in l {
            // The main thread may wait at the socket, which keeps it open after `close`: the port has to be free now.
            unsafe { (libc::shutdown(x.fd, libc::SHUT_RDWR), libc::close(x.fd)) };
        }
    };
    close(&gone);
    let open = |name: &str, (tls, mc): (bool, bool)| {
        let (ip, port) = name.split_once(' ').unwrap();
        let addr = resolve(ip, port.parse().unwrap())?;
        let fd = listen(addr, c.num("tcp-backlog") as i32)?;
        Ok::<_, std::io::Error>(Listener { fd, tls, mc, unix: false, name: name.into() })
    };
    let mut new = vec![];
    for (name, kind, optional) in &want {
        if now.iter().chain(&new).any(|x: &Listener| x.name == *name && (x.tls, x.mc) == *kind) {
            continue;
        }
        match open(name, *kind) {
            Ok(x) => new.push(x),
            Err(e) => {
                let text = text::os(&e);
                if *optional && is_missing(&e) {
                    continue;
                }
                let at = name.replace(' ', ":");
                crate::log::warn(&format!("Warning: Could not create server TCP listening socket {at}: {text}"));
                close(&new);
                now.extend(gone.iter().filter_map(|x| open(&x.name, (x.tls, x.mc)).ok()));
                *l = now;
                crate::cron::wake();
                return Err(text);
            }
        }
    }
    now.extend(new);
    *l = now;
    drop(l);
    crate::cron::wake();
    Ok(())
}
pub fn resolve(host: &str, port: u16) -> std::io::Result<std::net::SocketAddr> {
    use std::net::ToSocketAddrs;
    if let Ok(ip) = host.trim_matches(['[', ']']).parse::<std::net::IpAddr>() {
        return Ok((ip, port).into());
    }
    (host, port).to_socket_addrs()?.next().ok_or(std::io::ErrorKind::AddrNotAvailable.into())
}
pub struct Listener {
    /// Address and port.
    pub name: String,
    pub fd: i32,
    pub tls: bool,
    /// For clients that speak Memcached's protocol.
    pub mc: bool,
    pub unix: bool,
}
fn check(n: i32) -> std::io::Result<i32> {
    if n < 0 { Err(std::io::Error::last_os_error()) } else { Ok(n) }
}
pub fn option(fd: i32, level: i32, name: i32, v: i32) {
    // SAFETY: passes a number that lives long enough.
    unsafe { libc::setsockopt(fd, level, name, &v as *const i32 as *const _, 4) };
}
type AddressCall = unsafe extern "C" fn(i32, *const libc::sockaddr, u32) -> i32;
/// Calls `f`, which is `bind` or `connect`, with this address.
fn with_address(fd: i32, addr: std::net::SocketAddr, f: AddressCall) -> std::io::Result<i32> {
    // SAFETY: the structures are complete and live as long as the call.
    check(unsafe {
        match addr {
            std::net::SocketAddr::V4(a) => {
                let s = libc::sockaddr_in {
                    sin_family: libc::AF_INET as u16,
                    sin_port: a.port().to_be(),
                    sin_addr: libc::in_addr { s_addr: u32::from_ne_bytes(a.ip().octets()) },
                    sin_zero: [0; 8],
                };
                f(fd, &s as *const _ as *const _, size_of_val(&s) as u32)
            }
            std::net::SocketAddr::V6(a) => {
                let s = libc::sockaddr_in6 {
                    sin6_family: libc::AF_INET6 as u16,
                    sin6_port: a.port().to_be(),
                    sin6_flowinfo: 0,
                    sin6_addr: libc::in6_addr { s6_addr: a.ip().octets() },
                    sin6_scope_id: a.scope_id(),
                };
                f(fd, &s as *const _ as *const _, size_of_val(&s) as u32)
            }
        }
    })
}
fn new_socket(addr: std::net::SocketAddr) -> std::io::Result<std::os::fd::OwnedFd> {
    use std::os::fd::FromRawFd;
    let family = if addr.is_ipv4() { libc::AF_INET } else { libc::AF_INET6 };
    // SAFETY: a new descriptor that nobody else knows.
    unsafe {
        let fd = check(libc::socket(family, libc::SOCK_STREAM | libc::SOCK_CLOEXEC | libc::SOCK_NONBLOCK, 0))?;
        Ok(FromRawFd::from_raw_fd(fd))
    }
}
/// Listens on an address and port.
pub fn listen(addr: std::net::SocketAddr, backlog: i32) -> std::io::Result<i32> {
    use std::os::fd::{AsRawFd, IntoRawFd};
    let s = new_socket(addr)?;
    let fd = s.as_raw_fd();
    option(fd, libc::SOL_SOCKET, libc::SO_REUSEADDR, 1);
    if addr.is_ipv6() {
        option(fd, libc::IPPROTO_IPV6, libc::IPV6_V6ONLY, 1);
    }
    with_address(fd, addr, libc::bind)?;
    // SAFETY: a plain call.
    check(unsafe { libc::listen(fd, backlog) })?;
    Ok(s.into_raw_fd())
}
/// Begins to connect to another server. The connection stands when the descriptor can be written to and `error_of`
/// says nothing. `from`: an address of this machine, or nothing.
pub fn connect(to: std::net::SocketAddr, from: &str) -> std::io::Result<std::os::fd::OwnedFd> {
    use std::os::fd::AsRawFd;
    let s = new_socket(to)?;
    let fd = s.as_raw_fd();
    if !from.is_empty() {
        option(fd, libc::SOL_SOCKET, libc::SO_REUSEADDR, 1);
        with_address(fd, resolve(from, 0)?, libc::bind)?;
    }
    match with_address(fd, to, libc::connect) {
        Err(e) if e.raw_os_error() != Some(libc::EINPROGRESS) => Err(e),
        _ => Ok(s),
    }
}
/// What went wrong with a connection.
pub fn error_of(fd: i32) -> Option<std::io::Error> {
    let (mut e, mut n) = (0i32, 4u32);
    // SAFETY: the system writes a number of this size.
    unsafe { libc::getsockopt(fd, libc::SOL_SOCKET, libc::SO_ERROR, &mut e as *mut i32 as *mut _, &mut n) };
    (e != 0).then(|| std::io::Error::from_raw_os_error(e))
}
/// The addresses of both ends of a connection, the other one first.
pub fn names(fd: i32) -> (String, String) {
    let show = |a: Option<std::net::SocketAddr>| a.map_or("?:0".into(), |a| a.to_string());
    (show(name_of(fd, libc::getpeername)), show(name_of(fd, libc::getsockname)))
}
pub fn listen_unix(path: &str, mode: u32, backlog: i32) -> std::io::Result<i32> {
    use std::os::fd::IntoRawFd;
    let _ = std::fs::remove_file(path);
    let l = std::os::unix::net::UnixListener::bind(path)?;
    l.set_nonblocking(true)?;
    let fd = l.into_raw_fd();
    // SAFETY: the descriptor was just made.
    unsafe { libc::listen(fd, backlog) };
    if mode != 0 {
        std::fs::set_permissions(path, std::os::unix::fs::PermissionsExt::from_mode(mode))?;
    }
    Ok(fd)
}
fn name_of(
    fd: i32,
    f: unsafe extern "C" fn(i32, *mut libc::sockaddr, *mut u32) -> i32,
) -> Option<std::net::SocketAddr> {
    // SAFETY: the structure is large enough for every kind of address.
    unsafe {
        let mut s: libc::sockaddr_storage = std::mem::zeroed();
        let mut n = size_of_val(&s) as u32;
        if f(fd, &mut s as *mut _ as *mut _, &mut n) != 0 {
            return None;
        }
        match s.ss_family as i32 {
            libc::AF_INET => {
                let a = &*(&s as *const _ as *const libc::sockaddr_in);
                let ip = std::net::Ipv4Addr::from(a.sin_addr.s_addr.to_ne_bytes());
                Some((ip, u16::from_be(a.sin_port)).into())
            }
            libc::AF_INET6 => {
                let a = &*(&s as *const _ as *const libc::sockaddr_in6);
                Some((std::net::Ipv6Addr::from(a.sin6_addr.s6_addr), u16::from_be(a.sin6_port)).into())
            }
            _ => None,
        }
    }
}
/// Takes new connections of a listener and hands each to the worker with the fewest clients.
pub fn take_new(l: &Listener) {
    let sv = srv();
    loop {
        // SAFETY: a plain call without an address buffer.
        let flags = libc::SOCK_CLOEXEC | libc::SOCK_NONBLOCK;
        let fd = unsafe { libc::accept4(l.fd, std::ptr::null_mut(), std::ptr::null_mut(), flags) };
        if fd < 0 {
            return;
        }
        let (addr, laddr) = if l.unix {
            let p = sv.config.text("unixsocket");
            (format!("{p}:0"), format!("{p}:0"))
        } else {
            option(fd, libc::IPPROTO_TCP, libc::TCP_NODELAY, 1);
            keepalive(fd, config::KEEPALIVE.get() as i32);
            names(fd)
        };
        let refuse = |s: &str| {
            let s = if l.mc { crate::memcached::error(s.as_bytes()) } else { s.into() };
            // Nobody could read this before the handshake of an encrypted connection.
            let n = if l.tls { 0 } else { s.len() };
            // SAFETY: a new descriptor that nobody else knows.
            unsafe {
                libc::send(fd, s.as_ptr() as *const _, n, libc::MSG_NOSIGNAL);
                libc::close(fd);
            }
            sv.refused.fetch_add(1, Relaxed);
        };
        if sv.client_count.load(SeqCst) as i64 >= config::MAX_CLIENTS.get() {
            refuse("-ERR max number of clients reached\r\n");
            continue;
        }
        if !l.unix && is_stranger(&addr) {
            refuse(
                "-DENIED Running in protected mode because protected mode is enabled and no password is set for the \
                 default user. In this mode connections are only accepted from the loopback interface. Set a password \
                 for the default user, or connect from this machine.\r\n",
            );
            continue;
        }
        // The thread with the fewest, by turns when several have as few.
        let first = sv.connections.fetch_add(1, Relaxed) as usize;
        let by_turns = (0..sv.workers).map(|i| (first + i) % sv.workers);
        let thread = by_turns.min_by_key(|i| sv.clients_of[*i].load(Relaxed)).unwrap();
        sv.clients_of[thread].fetch_add(1, Relaxed);
        sv.client_count.fetch_add(1, SeqCst);
        let info = Info {
            id: sv.next_client.fetch_add(1, SeqCst),
            fd,
            thread: thread.into(),
            addr,
            laddr,
            since: clock::now_ms(),
            last: clock::now_ms().into(),
            queued: (-1).into(),
            redir: (-1).into(),
            tls: l.tls,
            mc: l.mc,
            flags: if l.unix { state::UNIX } else { 0 }.into(),
            ..Default::default()
        };
        sv.mail[thread].put(Mail::Accept(Box::new(info)));
    }
}
pub fn keepalive(fd: i32, secs: i32) {
    if secs > 0 {
        option(fd, libc::SOL_SOCKET, libc::SO_KEEPALIVE, 1);
        option(fd, libc::IPPROTO_TCP, libc::TCP_KEEPIDLE, secs);
        option(fd, libc::IPPROTO_TCP, libc::TCP_KEEPINTVL, (secs / 3).max(1));
        option(fd, libc::IPPROTO_TCP, libc::TCP_KEEPCNT, 3);
    }
}
/// Clients that had to wait try again.
pub fn resume() {
    srv().mail[..srv().workers].iter().for_each(|m| m.put(Mail::Resume));
    // What a primary sent waits as well.
    srv().mail[srv().workers + crate::server::helper::REPLICA].call();
}
