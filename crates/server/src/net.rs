//! Connections. Every worker thread waits for its own clients, reads what they send, runs it, and writes the replies.
//! A client stays with its thread. Other threads reach it through the mailbox of that thread.
use crate::client::{Client, Info, Net, state};
use crate::command::Command;
use crate::exec::{Nil, Thread, request};
use crate::resp::{Limits, Out, Parsed, parse};
use crate::server::{gate, helper, srv};
use crate::{clock, config, feed, memory, repl, text};
use densor_store::db::give_back;
use densor_store::index::{Segment, prefetch};
use densor_store::tidy::Help;
use std::cell::{RefCell, RefMut};
use std::collections::{BTreeSet, HashMap};
use std::fs::File;
use std::os::fd::AsRawFd;
use std::os::unix::fs::FileExt;
use std::rc::Rc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering::*, fence};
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

const EVENTS: usize = 256;
const BATCH: usize = 64;
/// So many clients with replies that wait for the log are enough to write it.
const HELD: usize = 32;
/// Bytes read at once.
const READ: usize = 128 << 10;
/// The buffer has this size until a read fills it, and again after a quiet time.
const READ_FIRST: usize = 4 << 10;

struct Slot {
    c: Option<Box<Client>>,
    age: u32,
}
/// The clients of a thread.
#[derive(Default)]
struct Conns {
    slots: Vec<Slot>,
    free: Vec<u32>,
    ids: HashMap<u64, u32>,
    /// Clients with something to write that is not on its way.
    talk: Vec<u32>,
    /// When the wait of blocked clients ends.
    ends: BTreeSet<(u64, u64)>,
    paused: Vec<u64>,
    /// Clients with replies that wait for the log: the change they need, slot and age.
    held: Vec<(u64, u32, u32)>,
    /// The last change that one of them needs.
    needs: u64,
}
impl Conns {
    /// A client is not in its place while its requests run.
    fn take(&mut self, s: u32) -> Option<Box<Client>> {
        self.slots[s as usize].c.take()
    }
    /// The client that something was noted for is still there.
    fn fits(&self, s: u32, age: u32) -> bool {
        let x = &self.slots[s as usize];
        x.age == age && x.c.is_some()
    }
}
pub struct Worker {
    pub t: Thread,
    poll: i32,
    conns: Rc<RefCell<Conns>>,
    buf: Vec<u8>,
    places: Vec<(u32, u32)>,
    args: Vec<&'static [u8]>,
    batch: Vec<(u32, u32, u32)>,
    hot: Vec<(&'static Segment, u64)>,
    /// Room for replies. It goes from client to client: one that has nothing left to send keeps none.
    page: Vec<u8>,
    checked: u64,
    /// When a read last filled `buf`.
    filled: u64,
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
    pub stop: bool,
}
thread_local! {
    /// A second worker for the same clients, for the time that a script or a long wait keeps the first one.
    static SECOND: RefCell<Option<Box<Worker>>> = const { RefCell::new(None) };
}
/// Serves the other clients of this thread while a script runs for longer than it should.
pub fn serve_others() {
    if !srv().has(gate::BUSY | gate::LOADING) {
        return;
    }
    SECOND.with(|w| {
        // It is taken already when one of its clients has to wait itself.
        if let Ok(mut w) = w.try_borrow_mut()
            && let Some(w) = w.as_mut()
        {
            w.round(0);
        }
    })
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
    pub fn new(id: usize) -> Worker {
        // SAFETY: makes a new descriptor.
        let poll = unsafe { libc::epoll_create1(libc::EPOLL_CLOEXEC) };
        assert!(poll >= 0, "epoll_create1 failed");
        ctl(poll, libc::EPOLL_CTL_ADD, srv().mail[id].bell, libc::EPOLLIN as u32, BELL);
        Worker::with(id, poll, Default::default())
    }
    fn with(id: usize, poll: i32, conns: Rc<RefCell<Conns>>) -> Worker {
        Worker {
            t: Thread::new(id),
            poll,
            conns,
            buf: vec![],
            places: vec![],
            args: vec![],
            batch: vec![],
            hot: vec![],
            page: vec![],
            checked: 0,
            filled: 0,
            copies: id == srv().workers + helper::COPY,
            more: false,
            passed: 0,
            worked: 0,
            debt: 0,
            cleans: false,
            stop: false,
        }
    }
    pub fn run(&mut self) {
        let mut second = Box::new(Worker::with(self.t.id, self.poll, self.conns.clone()));
        second.t.aside = true;
        SECOND.set(Some(second));
        densor_store::epoch::meanwhile(serve_others);
        self.buf = vec![0; READ_FIRST];
        while !self.stop {
            self.round(1000);
        }
    }
    fn conns(&self) -> RefMut<'_, Conns> {
        self.conns.borrow_mut()
    }
    /// Waits for something to do, at most this many milliseconds, and does it.
    fn round(&mut self, most: u64) {
        let mut events = [libc::epoll_event { events: 0, u64: 0 }; EVENTS];
        let n = self.sleep(&mut events, most);
        if srv().mail[self.t.id].full.load(SeqCst) {
            self.turn(|w| w.read_mail());
        }
        for e in &events[..n] {
            let (what, data) = (e.events, e.u64);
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
        }
        // Without any turn the clock of the thread stands still.
        let now = if n == 0 { clock::now_ms() } else { self.t.now };
        if !self.conns().ends.is_empty() || now >= self.checked + 1000 {
            self.turn(|w| w.clock());
        }
        if !self.conns().held.is_empty() {
            self.release();
        }
        if self.copies {
            self.pass_on();
        }
        if !self.t.aside {
            self.clean(n == 0, now);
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
        // A place behind the end of the stream is one of an earlier history.
        let head = srv().feed.position();
        srv().log.hurry(self.t.id, needs.min(head));
        let safe = srv().log.safe();
        let ready: Vec<_> = {
            let mut l = self.conns();
            let r = l.held.extract_if(.., |h| h.0 <= safe || h.0 > head).collect();
            if l.held.is_empty() {
                l.needs = 0;
            }
            r
        };
        if ready.is_empty() {
            return;
        }
        self.turn(|w| {
            for (_, s, age) in ready {
                let c = {
                    let mut l = w.conns();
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
            let mut l = self.conns();
            l.needs = l.needs.max(place.min(head));
            if !c.net.hold.listed {
                c.net.hold.listed = true;
                let age = l.slots[s as usize].age;
                l.held.push((c.net.hold.waits_for(), s, age));
            }
        }
        go
    }
    fn sleep(&mut self, events: &mut [libc::epoll_event], most: u64) -> usize {
        let mb = &srv().mail[self.t.id];
        let most = self.conns().ends.first().map_or(most, |e| e.0.saturating_sub(clock::now_ms()).min(most)) as i32;
        mb.sleeps.store(true, SeqCst);
        let news = || self.more || repl::is_hungry() && srv().feed.done() != self.passed;
        let news = mb.full.load(SeqCst) || self.cleans || (self.copies && news());
        let most = if news { 0 } else { most };
        // SAFETY: the buffer has room for this many events.
        let n = unsafe { libc::epoll_wait(self.poll, events.as_mut_ptr(), events.len() as i32, most) };
        mb.sleeps.store(false, SeqCst);
        n.max(0) as usize
    }
    /// Clears dead records away when the background thread alone is too slow for that: the more of them there are, the
    /// more of its time a worker gives. When it has nothing else to do, it packs values as well.
    fn clean(&mut self, idle: bool, now: u64) {
        /// So many blocks the background thread packs alone.
        const FEW: u32 = 8;
        let s = &srv().store;
        let (worked, press) = (std::mem::take(&mut self.worked), s.tidy.press.load(Relaxed));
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
        while self.debt > 0 {
            let start = clock::ticks();
            let what = if idle { Help::ALL } else { Help::CLEAN };
            self.cleans = memory::apart(|| s.help(&mut self.t.l, now, what));
            self.debt = if self.cleans { self.debt - clock::ticks().wrapping_sub(start) as i64 } else { 0 };
        }
        s.collect(&mut self.t.l, now);
    }
    /// One turn: memory that `f` finds stays valid until the end, and nobody stops the world meanwhile.
    fn turn(&mut self, f: impl FnOnce(&mut Worker)) {
        let (sv, start, ran) = (srv(), clock::ticks(), self.t.ran);
        if !self.t.aside {
            sv.store.epochs.enter(self.t.id);
        }
        self.t.sync_clock();
        f(self);
        loop {
            self.finish();
            if self.t.aside {
                return;
            }
            // Buffers count as well, also those of clients whose request is not complete.
            crate::evict::make_good(&mut self.t);
            // Clients may have cached what had to go.
            if self.t.own.is_empty() && self.t.changes.is_empty() {
                break;
            }
        }
        sv.store.epochs.leave(self.t.id);
        sv.store.collect(&mut self.t.l, self.t.now);
        if std::mem::take(&mut self.t.pushed) {
            repl::wake();
        }
        let (st, took) = (self.t.st, clock::ticks().wrapping_sub(start));
        self.worked += took;
        st.turns.add(1);
        st.busy.add(took);
        st.longest.most(took);
        st.fullest.most(self.t.ran - ran);
    }

    /// Passes on what the work of a turn led to, and writes the replies.
    fn finish(&mut self) {
        crate::tracking::broadcast(&mut self.t);
        while !self.t.own.is_empty() {
            for m in std::mem::take(&mut self.t.own) {
                self.mail(m);
            }
        }
        loop {
            let mut l = self.conns();
            let Some(s) = l.talk.pop() else { break };
            let Some(mut c) = l.take(s) else { continue };
            drop(l);
            c.net.queued = false;
            self.write(s, &mut c);
            self.keep(s, c);
        }
    }

    // ---- mail

    fn read_mail(&mut self) {
        let mb = &srv().mail[self.t.id];
        let mut l = mb.mails.lock().unwrap();
        let mails = if self.t.aside {
            // New clients and the end of others cannot wait. The rest stays, in its order.
            let conns = self.conns();
            let here = |id: &u64| conns.ids.get(id).is_some_and(|s| conns.slots[*s as usize].c.is_some());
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
    fn mail(&mut self, m: Mail) {
        match m {
            Mail::Accept(i) => self.accept(*i),
            Mail::Adopt(c) => self.adopt(c),
            Mail::Woken { id, b, sent } => {
                self.client(id, |w, s, c| {
                    if c.waiter.is_some() {
                        w.wake(c);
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
                    self.client(id, |w, s, c| {
                        c.out.b.push(if c.out.v3 { b'>' } else { b'*' });
                        c.out.raw(&b[1..]);
                        // Large messages go out at once, so that there are never many copies of them.
                        if b.len() > 16 << 10 { w.write(s, c) } else { w.say(s, c) }
                    });
                }
            }
            Mail::Raw { ids, b } => {
                for id in ids {
                    self.client(id, |w, s, c| {
                        c.out.raw(&b);
                        w.say(s, c);
                    });
                }
            }
            Mail::Changed(l) => {
                for x in l.to {
                    let there = self.client(x.id, |w, s, c| {
                        if crate::tracking::tell(c, &x, &l.news) {
                            w.say(s, c);
                        }
                    });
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
                for id in paused {
                    self.client(id, |w, s, c| {
                        c.flags &= !state::PAUSED;
                        srv().interest.blocked.fetch_sub(1, Relaxed);
                        w.go_on(s, c);
                    });
                }
            }
            Mail::Run(f) => f(self),
        }
    }
    /// Runs `f` with a client of this worker, if it is still there.
    pub fn client(&mut self, id: u64, f: impl FnOnce(&mut Worker, u32, &mut Client)) -> bool {
        let found = {
            let mut l = self.conns();
            l.ids.get(&id).copied().and_then(|s| l.take(s).map(|c| (s, c)))
        };
        let Some((s, mut c)) = found else { return false };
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
        if c.flags & state::CLOSING != 0 && !(c.net.closing && c.out.b.len() > c.net.written) {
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
        self.conns().slots[s as usize].c = Some(c);
    }
    /// A client became a replica: from now on the worker of the replicas serves it.
    fn hand_over(&mut self, s: u32, mut c: Box<Client>) {
        let (sv, to) = (srv(), srv().workers + helper::COPY);
        ctl(self.poll, libc::EPOLL_CTL_DEL, c.net.fd, 0, 0);
        let mut l = self.conns();
        l.ids.remove(&c.id);
        l.free.push(s);
        drop(l);
        (c.net.polls_write, c.net.queued) = (false, false);
        c.net.hold = Default::default();
        sv.clients[to].lock().unwrap().insert(c.id, c.info.clone());
        c.info.count(0);
        c.info.thread.store(to, SeqCst);
        sv.clients[self.t.id].lock().unwrap().remove(&c.id);
        repl::start_worker();
        sv.mail[to].put(Mail::Adopt(c));
    }
    fn adopt(&mut self, mut c: Box<Client>) {
        if c.info.dead.load(SeqCst) {
            c.flags |= state::CLOSING;
        }
        let s = self.place(&c);
        if srv().config.on("repl-disable-tcp-nodelay") {
            option(c.net.fd, libc::IPPROTO_TCP, libc::TCP_NODELAY, 0);
        }
        self.write(s, &mut c);
        self.keep(s, c);
    }
    /// Notes that a client has something to write.
    pub fn say(&mut self, s: u32, c: &mut Client) {
        if !c.net.queued && !c.net.polls_write {
            c.net.queued = true;
            self.conns().talk.push(s);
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
        if c.info.addr.starts_with('/') {
            c.flags |= state::UNIX;
        }
        let s = self.place(&c);
        sv.clients[self.t.id].lock().unwrap().insert(c.id, c.info.clone());
        self.keep(s, c);
    }
    /// Gives a client a place, and listens to it from now on.
    fn place(&mut self, c: &Client) -> u32 {
        let mut l = self.conns();
        let s = l.free.pop().unwrap_or(l.slots.len() as u32);
        if s as usize == l.slots.len() {
            l.slots.push(Slot { c: None, age: 0 });
        }
        let slot = &mut l.slots[s as usize];
        slot.age = slot.age.wrapping_add(1) & 0x7FFF_FFFF;
        ctl(self.poll, libc::EPOLL_CTL_ADD, c.net.fd, IN, (slot.age as u64) << 32 | s as u64);
        l.ids.insert(c.id, s);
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
        sv.clients[self.t.id].lock().unwrap().remove(&c.id);
        sv.client_count.fetch_sub(1, SeqCst);
        *c.info.given_back.lock().unwrap() = true;
        // SAFETY: the descriptor belongs to this client.
        unsafe { libc::close(c.net.fd) };
        self.conns().free.push(s);
        let i = c.info.clone();
        drop(c);
        crate::evict::has_left(&i);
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
            self.read_mail();
            self.client(id, |w, s, c| w.go_on(s, c));
        }
    }
    /// Makes the shared buffer larger after a read of `n` bytes that filled it.
    fn fit(&mut self, n: usize) {
        if n == self.buf.len() {
            self.filled = self.t.now;
            if n < READ {
                self.buf = vec![0; self.most().min(n * 8)];
            }
        }
    }
    /// These buffers of all threads together stay below a 64th of the memory limit.
    fn most(&self) -> usize {
        match config::MAX_MEMORY.size() {
            0 => READ,
            n => (n / 64 / srv().workers).clamp(READ_FIRST, READ),
        }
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
        let direct = c.net.need > rest + self.buf.len();
        let (p, room) = if direct {
            c.net.rest.reserve(c.net.need - rest);
            let v = c.net.rest.spare_capacity_mut();
            (v.as_mut_ptr() as *mut u8, v.len())
        } else {
            (self.buf.as_mut_ptr(), self.buf.len())
        };
        let n = match &mut c.net.tls {
            // SAFETY: the buffer has `room` bytes.
            None => unsafe { libc::recv(c.net.fd, p as *mut _, room, 0) },
            // SAFETY: as above.
            Some(t) => t.read(c.net.fd, unsafe { std::slice::from_raw_parts_mut(p, room) }),
        };
        if n <= 0 {
            let e = std::io::Error::last_os_error().raw_os_error();
            if n == 0 || !matches!(e, Some(libc::EAGAIN | libc::EINTR)) {
                c.flags |= state::CLOSING;
                c.net.closing = false;
            }
            return false;
        }
        let n = n as usize;
        self.t.st.net_in.add(n as u64);
        self.t.st.reads.add(1);
        c.info.net_in.add(n as u64);
        c.info.last.store(self.t.now, Relaxed);
        if direct {
            // SAFETY: the system filled this many bytes.
            unsafe { c.net.rest.set_len(rest + n) };
        }
        if let Some(x) = &c.copy {
            x.heard();
        }
        let full = c.net.rest.len() + if direct { 0 } else { n };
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
        if rest == 0 && !direct && c.flags & state::STOPPED == 0 && !mail {
            // The usual case: whole requests, nothing to copy.
            let buf = std::mem::take(&mut self.buf);
            c.net.fresh = n;
            let done = self.requests(c, &buf[..n]);
            c.net.fresh = 0;
            c.net.rest.extend_from_slice(&buf[done..n]);
            self.buf = buf;
            self.fit(n);
        } else {
            if !direct {
                c.net.rest.extend_from_slice(&self.buf[..n]);
                self.fit(n);
            }
            if mail {
                return true;
            }
            self.rest(c);
        }
        self.write(s, c);
        false
    }
    /// Runs what was read before and could not run yet.
    fn rest(&mut self, c: &mut Client) {
        if c.net.rest.is_empty() || c.net.rest.len() < c.net.need || c.flags & state::STOPPED != 0 {
            return;
        }
        let mut b = std::mem::take(&mut c.net.rest);
        c.net.fresh = b.len();
        let done = self.requests(c, &b);
        c.net.fresh = 0;
        b.drain(..done);
        if b.capacity() > 4 * b.len() + 4096 {
            b.shrink_to(b.len());
        }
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
        let mut at = 0;
        if c.out.b.capacity() == 0 {
            c.out.b = std::mem::take(&mut self.page);
        }
        let mut places = std::mem::take(&mut self.places);
        let mut batch = std::mem::take(&mut self.batch);
        (c.net.need, c.net.head) = (0, 0);
        while at < data.len() && c.flags & state::STOPPED == 0 {
            if crate::acl::outdated(c) && !crate::acl::renew(c) {
                c.flags |= state::CLOSING;
                break;
            }
            places.clear();
            batch.clear();
            let lim = Limits { bulk: config::MAX_BULK.size(), line: 64 << 10, trusted: c.authed };
            let most = if c.authed { BATCH } else { 1 };
            let (mut next, mut odd) = (at, None);
            while batch.len() < most && next < data.len() {
                let from = places.len() as u32;
                match parse(data, next, &mut places, &lim) {
                    Parsed::Done(end) => {
                        batch.push((from, places.len() as u32, end as u32));
                        next = end;
                    }
                    p => {
                        odd = Some(p);
                        break;
                    }
                }
            }
            let n = batch.len();
            let cmds = self.look_ahead(c, data, &places, &batch);
            for (i, &(from, to, end)) in batch.iter().enumerate() {
                at = end as usize;
                if from == to {
                    continue;
                }
                let mut args = std::mem::take(&mut self.args);
                args.extend(places[from as usize..to as usize].iter().map(|&(a, b)| {
                    // SAFETY: the slices are dropped below, before `data` goes away.
                    unsafe { std::mem::transmute::<&[u8], &'static [u8]>(&data[a as usize..b as usize]) }
                }));
                self.one(c, cmds[i], &args);
                args.clear();
                self.args = args;
                if c.flags & state::STOPPED != 0 {
                    if c.flags & state::PAUSED != 0 {
                        // It was not run. It comes again when the pause is over.
                        at = if i == 0 {
                            at - (end as usize - start(data, &places, from))
                        } else {
                            batch[i - 1].2 as usize
                        };
                        self.put_aside(c);
                    }
                    break;
                }
            }
            if c.flags & state::STOPPED != 0 || at != next {
                break;
            }
            match odd {
                None if n > 0 => {}
                None => break,
                Some(Parsed::More(need)) => {
                    c.net.need = need;
                    if need > 32 << 10 {
                        let line = |i: usize| i + data[i..].iter().position(|b| *b == b'\n').map_or(0, |n| n + 1);
                        let known = places.get(batch.last().map_or(0, |b| b.1 as usize)..).and_then(|p| p.last());
                        c.net.head = line(known.map_or_else(|| line(at), |p| p.1 as usize + 2)) - at;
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
                            self.end_after_reply(c);
                            break;
                        }
                        Some(w) if w.is_empty() => {}
                        Some(w) => {
                            let a: Vec<&[u8]> = w.iter().map(|x| &x[..]).collect();
                            if a[0].eq_ignore_ascii_case(b"post") || a[0].eq_ignore_ascii_case(b"host:") {
                                // A web browser was tricked into talking to us.
                                crate::log::warn("Possible SECURITY ATTACK detected: a web request came in");
                                c.flags |= state::CLOSING;
                                break;
                            }
                            self.one(c, None, &a);
                            if c.flags & state::PAUSED != 0 {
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
                    self.end_after_reply(c);
                    break;
                }
                Some(Parsed::Done(_)) => unreachable!(),
            }
        }
        // A command of very many words leaves long lists behind.
        places.clear();
        give_back(&mut places);
        give_back(&mut self.args);
        self.places = places;
        self.batch = batch;
        at
    }
    /// The client goes on when a pause is over.
    fn put_aside(&mut self, c: &mut Client) {
        self.conns().paused.push(c.id);
        srv().interest.blocked.fetch_add(1, Relaxed);
    }
    fn end_after_reply(&mut self, c: &mut Client) {
        c.flags |= state::CLOSING;
        c.net.closing = true;
    }
    /// Finds the commands of a batch, and asks the processor to fetch what they will need.
    fn look_ahead(
        &mut self,
        c: &Client,
        data: &[u8],
        places: &[(u32, u32)],
        batch: &[(u32, u32, u32)],
    ) -> [Option<&'static Command>; BATCH] {
        let sv = srv();
        let mut cmds = [None; BATCH];
        if batch.len() < 2 {
            return cmds;
        }
        let db = sv.store.db(c.db);
        let mut hot = std::mem::take(&mut self.hot);
        for (i, &(from, to, _)) in batch.iter().enumerate() {
            if from == to {
                continue;
            }
            let arg = |i: u32| &data[places[i as usize].0 as usize..places[i as usize].1 as usize];
            let cmd = sv.table.find(arg(from));
            cmds[i] = cmd;
            if to - from > 1 && cmd.is_some_and(|c| c.span.0 == 1) {
                let h = sv.store.key(arg(from + 1)).h;
                let seg = db.seg(h);
                prefetch(seg as *const _ as *const u8);
                // SAFETY: the list is emptied before the turn ends.
                hot.push((unsafe { std::mem::transmute::<&Segment, &'static Segment>(seg) }, h));
            }
        }
        hot.iter().for_each(|(s, h)| s.prefetch_bucket(*h));
        hot.iter().for_each(|(s, h)| s.prefetch_record(&sv.store.arena, *h));
        hot.clear();
        self.hot = hot;
        cmds
    }
    fn one(&mut self, c: &mut Client, cmd: Option<&'static Command>, a: &[&[u8]]) {
        let from = c.out.at();
        c.flags &= !state::REPLIED;
        request(&mut self.t, c, cmd, a);
        self.after(c, from);
        if let Some(w) = &c.waiter
            && w.until != 0
        {
            self.conns().ends.insert((w.until, c.id));
        }
    }
    /// CLIENT REPLY OFF and SKIP: takes back the reply that was just written.
    fn after(&mut self, c: &mut Client, from: usize) {
        c.info.commands.add(1);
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

    fn write(&mut self, s: u32, c: &mut Client) {
        if !self.t.changes.is_empty() {
            // Others hear of a change before the client that made it gets its reply.
            crate::tracking::broadcast(&mut self.t);
        }
        let copies = self.copies && c.copy.is_some();
        if c.net.tls.as_ref().is_some_and(|t| t.waits_to_write()) || copies {
            // Handshakes and alerts go out even without a reply, and replicas get more than replies.
        } else if c.out.b.len() == c.net.written {
            return;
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
        while c.net.written < go || c.net.tls.as_ref().is_some_and(|t| t.waits_to_write()) {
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
        let mut left = c.net.written < go || c.net.tls.as_ref().is_some_and(|t| t.waits_to_write());
        if copies && !left {
            match repl::pour(c) {
                repl::Pour::Done => {}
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
            let mut b = std::mem::take(&mut c.out.b);
            if self.page.capacity() < b.capacity() && b.capacity() <= most_kept() {
                b.clear();
                self.page = b;
            }
        } else if c.net.written > 1 << 20 {
            c.net.hold.drop_front(c.net.written);
            c.out.b.drain(..c.net.written);
            c.net.written = 0;
        }
        if left != c.net.polls_write {
            c.net.polls_write = left;
            let data = (self.conns().slots[s as usize].age as u64) << 32 | s as u64;
            ctl(self.poll, libc::EPOLL_CTL_MOD, c.net.fd, if left { IN | OUT } else { IN }, data);
        }
        self.limit(c);
    }
    /// Ends clients that do not read what they asked for.
    fn limit(&mut self, c: &mut Client) {
        let waiting = c.out.b.len() - c.net.written;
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
            self.client(id, |w, s, c| {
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
        }
        if now < self.checked + 1000 && now >= self.checked {
            return;
        }
        self.checked = now;
        crate::script::rest(&mut self.t);
        if self.buf.len() > READ_FIRST && (now > self.filled + 10_000 || self.most() == READ_FIRST) {
            self.buf = vec![0; READ_FIRST];
        }
        if self.page.capacity() > most_kept() {
            self.page = vec![];
        }
        let limit = config::TIMEOUT.get().max(0) as u64 * 1000;
        for id in self.clients() {
            self.client(id, |w, s, c| {
                let special = state::REPLICA | state::PRIMARY | state::BLOCKED;
                if limit != 0
                    && c.flags & special == 0
                    && c.subscriptions() == 0
                    && now.saturating_sub(c.info.last.load(Relaxed)) > limit
                {
                    crate::log::verbose("Closing idle client");
                    c.flags |= state::CLOSING;
                }
                if w.copies && repl::keep_alive(c) {
                    w.say(s, c);
                }
                w.limit(c);
            });
        }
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
/// Where the request that starts with argument `from` begins.
fn start(data: &[u8], places: &[(u32, u32)], from: u32) -> usize {
    let first = places[from as usize].0 as usize;
    data[..first].iter().rposition(|b| *b == b'*').unwrap_or(0)
}

type OutputLimits = [[u64; 3]; 3];
static OUTPUT: std::sync::RwLock<OutputLimits> = std::sync::RwLock::new([[0; 3]; 3]);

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
/// Opens the sockets that `bind`, `port` and `tls-port` ask for, keeps those that are open and closes the others.
pub fn relisten() -> Result<(), String> {
    let c = &srv().config;
    let mut want = vec![];
    for (item, tls) in [("port", false), ("tls-port", true)] {
        let port = c.num(item) as u16;
        for a in c.text("bind").split_whitespace().filter(|_| port != 0) {
            let (a, optional) = a.strip_prefix('-').map_or((a, false), |a| (a, true));
            let ip = match a {
                "*" => "0.0.0.0",
                "::*" => "::",
                a => a,
            };
            want.push((format!("{ip} {port}"), tls, optional));
        }
    }
    let mut l = LISTENERS.lock().unwrap();
    let stays = |x: &Listener| x.unix || want.iter().any(|w| w.0 == x.name && w.1 == x.tls);
    let (mut now, gone): (Vec<_>, Vec<_>) = std::mem::take(&mut *l).into_iter().partition(stays);
    // SAFETY: the sockets are ours, and the main thread uses them only with the lock.
    let close = |l: &[Listener]| {
        for x in l {
            unsafe { libc::close(x.fd) };
        }
    };
    close(&gone);
    let open = |name: &str, tls: bool| {
        let (ip, port) = name.split_once(' ').unwrap();
        let addr = resolve(ip, port.parse().unwrap())?;
        let fd = listen(addr, c.num("tcp-backlog") as i32)?;
        Ok::<_, std::io::Error>(Listener { fd, tls, unix: false, name: name.into() })
    };
    let mut new = vec![];
    for (name, tls, optional) in &want {
        if now.iter().chain(&new).any(|x: &Listener| x.name == *name && x.tls == *tls) {
            continue;
        }
        match open(name, *tls) {
            Ok(x) => new.push(x),
            Err(e) => {
                let text = text::os(&e);
                let none = [libc::EADDRNOTAVAIL, libc::EAFNOSUPPORT, libc::EPROTONOSUPPORT, libc::ENOPROTOOPT];
                if *optional && e.raw_os_error().is_some_and(|n| none.contains(&n)) {
                    continue;
                }
                let at = name.replace(' ', ":");
                crate::log::warn(&format!("Warning: Could not create server TCP listening socket {at}: {text}"));
                close(&new);
                now.extend(gone.iter().filter_map(|x| open(&x.name, x.tls).ok()));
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
            // SAFETY: a new descriptor that nobody else knows.
            unsafe {
                libc::send(fd, s.as_ptr() as *const _, s.len(), libc::MSG_NOSIGNAL);
                libc::close(fd);
            }
            sv.refused.fetch_add(1, Relaxed);
        };
        if sv.client_count.load(SeqCst) as i64 >= config::MAX_CLIENTS.get() {
            refuse("-ERR max number of clients reached\r\n");
            continue;
        }
        let near = l.unix || addr.starts_with("127.") || addr.starts_with("[::1]");
        if config::PROTECTED.on() && !near && sv.acl.default_user().logs_in_alone() {
            refuse(
                "-DENIED Running in protected mode because protected mode is enabled and no password is set for the \
                 default user. In this mode connections are only accepted from the loopback interface. Set a password \
                 for the default user, or connect from this machine.\r\n",
            );
            continue;
        }
        let load = |i: usize| sv.clients[i].lock().unwrap().len();
        let first = sv.connections.fetch_add(1, Relaxed) as usize % sv.workers;
        // Two candidates by turns and by chance spread clients evenly without a look at every thread.
        let (a, b) = (first, (first * 7 + 3) % sv.workers);
        let thread = if load(b) < load(a) { b } else { a };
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
/// Ends the pause of clients.
pub fn resume() {
    srv().gate(gate::PAUSED, false);
    srv().mail[..srv().workers].iter().for_each(|m| m.put(Mail::Resume));
    // What a primary sent waits as well.
    srv().mail[srv().workers + crate::server::helper::REPLICA].call();
}
