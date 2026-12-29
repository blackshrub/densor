//! A connected client, or something that acts like one: a script, a primary, a log that is read.
use crate::acl::User;
use crate::command::Command;
use crate::interest::Waiter;
use crate::resp::Out;
use crate::server::{Count, srv};
use crate::text::lossy;
use std::collections::BTreeSet;
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicU32, AtomicU64, AtomicUsize, Ordering::*};
use std::sync::{Arc, Mutex};

/// What a client is and does.
pub mod state {
    /// The other side is our primary: its commands count, whatever the rules for clients are.
    pub const PRIMARY: u32 = 1;
    pub const REPLICA: u32 = 1 << 1;
    pub const MONITOR: u32 = 1 << 2;
    pub const BLOCKED: u32 = 1 << 3;
    /// Commands never wait: scripts, EXEC, logs.
    pub const NO_BLOCK: u32 = 1 << 4;
    /// Runs the command of a waiting client on another thread.
    pub const STAND_IN: u32 = 1 << 5;
    pub const CLOSING: u32 = 1 << 6;
    pub const UNIX: u32 = 1 << 7;
    pub const NO_EVICT: u32 = 1 << 8;
    pub const NO_TOUCH: u32 = 1 << 9;
    pub const READONLY: u32 = 1 << 10;
    pub const ASKING: u32 = 1 << 11;
    pub const TRACKING: u32 = 1 << 12;
    pub const BCAST: u32 = 1 << 13;
    pub const OPT_IN: u32 = 1 << 14;
    pub const OPT_OUT: u32 = 1 << 15;
    pub const NO_LOOP: u32 = 1 << 16;
    pub const CACHING: u32 = 1 << 17;
    pub const BROKEN_REDIR: u32 = 1 << 18;
    pub const REPLY_OFF: u32 = 1 << 19;
    pub const REPLY_SKIP: u32 = 1 << 20;
    pub const SCRIPT: u32 = 1 << 21;
    pub const REDIRECT: u32 = 1 << 22;
    /// The request that came last waits until another one is over, on the same thread.
    pub const LATER: u32 = 1 << 23;
    pub const IMPORT: u32 = 1 << 24;
    /// The request that came last waits until a pause is over.
    pub const PAUSED: u32 = 1 << 25;
    pub const REPLY_SKIP_NEXT: u32 = 1 << 26;
    pub const REPLIED: u32 = 1 << 27;
    /// Only told to others: a watched key changed, a transaction is open, the client listens to channels, output
    /// waits for the other side.
    pub const DIRTY: u32 = 1 << 28;
    pub const MULTI: u32 = 1 << 29;
    pub const PUBSUB: u32 = 1 << 30;
    pub const WRITES: u32 = 1 << 31;
    /// Requests of the client do not run for now.
    pub const STOPPED: u32 = BLOCKED | PAUSED | LATER | CLOSING;
}
/// Reasons to look closer before a command of this client runs. 0 for the usual client.
#[derive(Default, Clone, Copy)]
pub struct Gate(pub u32);
impl Gate {
    pub const LOGIN: u32 = 1;
    pub const RULES: u32 = 2;
    pub const MULTI: u32 = 4;
    pub const PUBSUB: u32 = 8;
    pub const OTHER: u32 = 16;
}

pub struct Queued {
    pub cmd: &'static Command,
    pub args: Vec<Vec<u8>>,
}
#[derive(Default)]
pub struct Multi {
    pub queue: Vec<Queued>,
    /// A command was refused while the transaction was filled.
    pub broken: bool,
    /// The database that a SELECT in the transaction leads to.
    pub db: Option<usize>,
}
pub struct Watch {
    pub db: u32,
    pub key: Vec<u8>,
    /// It was expired already when the client started to watch it.
    pub stale: std::sync::Arc<std::sync::atomic::AtomicBool>,
}

#[derive(Default, Clone, PartialEq)]
pub struct Names {
    pub name: Vec<u8>,
    pub lib_name: Vec<u8>,
    pub lib_ver: Vec<u8>,
    pub user: String,
}
/// What other threads may know about a client, for CLIENT LIST and CLIENT KILL.
#[derive(Default)]
pub struct Info {
    pub id: u64,
    pub fd: i32,
    /// The thread that serves the connection. It changes once, when the client becomes a replica.
    pub thread: AtomicUsize,
    pub addr: String,
    pub laddr: String,
    pub tls: bool,
    /// It speaks Memcached's protocol.
    pub mc: bool,
    pub since: u64,
    pub names: Mutex<Names>,
    /// Number of its user.
    pub user: AtomicU64,
    pub last: AtomicU64,
    pub db: AtomicU32,
    pub flags: AtomicU32,
    pub cmd: AtomicU32,
    pub resp: AtomicU32,
    pub redir: AtomicI64,
    pub channels: AtomicU32,
    pub patterns: AtomicU32,
    pub shards: AtomicU32,
    pub queued: AtomicI64,
    pub watched: AtomicU32,
    /// Bytes of the prefixes it tracks.
    pub prefixes: AtomicU64,
    pub unread: AtomicU64,
    pub unread_room: AtomicU64,
    /// Bytes of a request that is not complete, before its last long argument.
    pub args: AtomicU64,
    pub waiting: AtomicU64,
    pub multi_bytes: AtomicU64,
    pub out_room: AtomicU64,
    /// What the sum of its thread has for it.
    pub counted: AtomicI64,
    /// Bytes that are free as soon as it is closed, for a client that has to go.
    pub leaving: AtomicI64,
    pub commands: Count,
    /// Its command waits until somebody leads, or until a pause is over.
    pub paused: AtomicBool,
    /// The connection is closed.
    pub dead: AtomicBool,
    /// The descriptor went back to the system, and may stand for something else by now.
    pub given_back: Mutex<bool>,
    pub net_in: Count,
    pub net_out: Count,
    /// What the client waits for, so that others can end it.
    pub waiter: Mutex<Option<Arc<Waiter>>>,
    /// This was only made for somebody who looks at all clients: the place of a silent one, see `idle`.
    pub shelf: Option<u32>,
}

impl Info {
    pub fn thread(&self) -> usize {
        self.thread.load(SeqCst)
    }
    /// The other side hears at once that this connection is over, also when the thread that serves it is held up.
    pub fn hang_up(&self) {
        if let Some(s) = self.shelf {
            return crate::idle::hang_up(self, s);
        }
        let gone = self.given_back.lock().unwrap();
        if self.fd >= 0 && !*gone {
            // SAFETY: the descriptor stays ours while we hold the lock.
            unsafe { libc::shutdown(self.fd, libc::SHUT_RDWR) };
        }
    }
    /// Bytes this client costs.
    pub fn memory(&self) -> u64 {
        if self.shelf.is_some() {
            return crate::idle::COST as u64;
        }
        let own = size_of::<Client>() + size_of::<Info>() + self.watched.load(Relaxed) as usize * 120;
        let topics = self.channels.load(Relaxed) + self.patterns.load(Relaxed) + self.shards.load(Relaxed);
        let read = self.unread.load(Relaxed) + self.unread_room.load(Relaxed) + self.args.load(Relaxed);
        own as u64
            + topics as u64 * 100
            + self.prefixes.load(Relaxed)
            + read
            + self.multi_bytes.load(Relaxed)
            + self.out_room.load(Relaxed)
    }
    /// Changes what the sum of its thread has for it.
    pub fn count(&self, bytes: i64) {
        if self.shelf.is_some() {
            return;
        }
        let before = self.counted.swap(bytes, Relaxed);
        if before != bytes {
            crate::server::srv().stats[self.thread()].clients.fetch_add(bytes - before, Relaxed);
        }
    }
}
pub struct Client {
    pub id: u64,
    pub db: usize,
    pub out: Out,
    pub flags: u32,
    /// Number of the last command, plus one.
    pub cmd: u32,
    pub gate: Gate,
    /// The long reply that it gets right now.
    pub flow: Option<Box<crate::flow::Flow>>,
    pub user: Arc<User>,
    /// The version of the rules that `user` is from.
    pub rules: u64,
    pub authed: bool,
    /// It was logged in at some time, so its output may grow.
    pub known: bool,
    pub multi: Option<Box<Multi>>,
    pub watch: Vec<Watch>,
    /// Set by whoever changes a watched key.
    pub spoiled: Arc<AtomicBool>,
    pub channels: BTreeSet<Vec<u8>>,
    pub patterns: BTreeSet<Vec<u8>>,
    pub shards: BTreeSet<Vec<u8>>,
    /// What it wants to hear about in broadcast mode.
    pub prefixes: Vec<Vec<u8>>,
    /// It keeps keys that it read.
    pub cache: Option<Arc<crate::tracking::Cache>>,
    pub info: Arc<Info>,
    pub waiter: Option<Arc<Waiter>>,
    /// Place in the feed behind the last change of this client.
    pub sent: u64,
    pub net: Net,
    /// What a replica told about itself, and what it gets.
    pub copy: Option<Box<crate::repl::Side>>,
}
/// The connection.
#[derive(Default)]
pub struct Net {
    pub fd: i32,
    /// Bytes that are not a whole request yet, or that wait because the client is blocked.
    pub rest: Rest,
    /// So many of them wait for its next turn that no more are read before that.
    pub full: bool,
    /// Size of what was read last, while its requests run.
    pub fresh: usize,
    /// Bytes `rest` needs before it is worth another look.
    pub need: usize,
    /// What comes in `rest` before a long argument that is not complete.
    pub head: usize,
    /// Bytes of `out` that are on their way already.
    pub written: usize,
    /// The connection takes no more for now.
    pub polls_write: bool,
    pub queued: bool,
    /// Output that the system has in its hands: bytes, their room, and the number of the call that hands them over.
    pub flies: usize,
    pub fly_room: usize,
    pub flew: u64,
    /// Close as soon as the reply is out.
    pub closing: bool,
    /// Since when the output is above the soft limit.
    pub soft_since: u64,
    pub hold: Hold,
    pub tls: Option<Box<crate::tls::Session>>,
}
impl Net {
    /// Something encrypted waits to go out, a part of the handshake for example.
    pub fn sealed(&self) -> bool {
        self.tls.as_ref().is_some_and(|t| t.waits_to_write())
    }
    /// Bytes that wait because the client does not take them, when there is output up to `end`.
    pub fn waits(&self, end: usize) -> usize {
        end - self.written + if self.polls_write { self.flies } else { 0 }
    }
}
/// Unread bytes. Those in front go without a move of the others each time.
#[derive(Default)]
pub struct Rest {
    b: Vec<u8>,
    at: usize,
}
impl std::ops::Deref for Rest {
    type Target = [u8];
    fn deref(&self) -> &[u8] {
        &self.b[self.at..]
    }
}
impl Rest {
    /// The bytes with room for more behind them.
    pub fn room(&mut self) -> &mut Vec<u8> {
        self.b.drain(..std::mem::take(&mut self.at));
        &mut self.b
    }
    pub fn add(&mut self, b: &[u8]) {
        if self.b.len() + b.len() > self.b.capacity() {
            self.room();
        }
        self.b.extend_from_slice(b);
    }
    /// The first `n` are done with. The others move when that costs no more than what is done.
    pub fn done(&mut self, n: usize) {
        self.at += n;
        if 2 * self.at >= self.b.len() {
            let b = self.room();
            if b.capacity() > 4 * b.len() + 4096 {
                b.shrink_to(b.len());
            }
        }
    }
    /// Memory that no unread byte needs.
    pub fn spare(&self) -> usize {
        self.b.capacity() - self.len()
    }
}
/// Output that waits until the log has the changes it tells about.
#[derive(Default)]
pub struct Hold {
    /// What is before this place in the output may go.
    free: usize,
    /// What is before this one waits for the change at `first`, and the rest for the one at `last`.
    mid: usize,
    seen: usize,
    first: u64,
    last: u64,
    /// The worker has it in its list of clients that wait.
    pub listed: bool,
    /// The last thing before this place tells the client that all its keys are void.
    pub void: usize,
    /// So many news about keys came since the output was empty, and so many bytes it grew for them that no write has seen.
    pub news: u32,
    pub fresh: usize,
    /// In a group: a request looked at data since the last write. What the output needs before it may go, 0 if nothing.
    /// And the era in which this client began to look at data, 0 if it did not yet: in another one it may be other data.
    touched: bool,
    needs: u64,
    era: u64,
}
impl Hold {
    /// For a client that comes back from `idle`.
    pub fn of(era: u64) -> Hold {
        Hold { era, ..Default::default() }
    }
    pub fn era(&self) -> u64 {
        self.era
    }
    /// There is nothing to know but the era.
    pub fn rests(&self) -> bool {
        !self.listed && !self.touched && self.needs == 0 && self.void == 0 && self.news == 0 && self.fresh == 0
    }
    /// The client learns something about the data. The node of a cluster says itself that it does not lead any more, and
    /// a leader (`leads`) has everything that anybody was told. With any other server a client that goes on would not
    /// notice that the data is older now, so its connection ends.
    #[inline(always)]
    pub fn touch(&mut self, era: u64, leads: bool) {
        if self.era == 0 || !self.touched && self.needs == 0 && (leads || crate::config::CLUSTER.on()) {
            self.era = era;
        }
        self.touched = true;
    }
    /// The same as `look` for a server in a group, whose stream ends at `head`. None: nobody knows any more whether the
    /// changes count that the output tells about.
    pub fn look_in_group(&mut self, end: usize, head: impl Fn() -> u64, safe: u64, era: u64) -> Option<usize> {
        if (self.touched || self.needs != 0) && self.era != era {
            return None;
        }
        if std::mem::take(&mut self.touched) {
            self.needs = head();
        }
        let go = self.look(end, self.needs, safe);
        if go == end {
            self.needs = 0;
        }
        Some(go)
    }
    /// The output ends at `end` now, and what is new in it waits for the change at `place`. The log has all changes
    /// before `safe`. Returns up to where the output may go.
    pub fn look(&mut self, end: usize, place: u64, safe: u64) -> usize {
        if end > self.seen {
            if self.free == self.seen {
                (self.first, self.mid) = (place, end);
            }
            (self.last, self.seen) = (place, end);
        }
        for _ in 0..2 {
            if self.first <= safe {
                self.free = self.mid;
                (self.first, self.mid) = (self.last, self.seen);
            }
        }
        self.free
    }
    /// What the output has up to `end` may go, whatever comes after it.
    pub fn passes(&mut self, end: usize) {
        (self.free, self.mid, self.seen) = (end, end, end);
    }
    /// The stream ends at `head`. Places behind it are those of an earlier history, whose log is gone.
    pub fn no_later(&mut self, head: u64) {
        (self.first, self.last) = (self.first.min(head), self.last.min(head));
    }
    /// The change that the first of the waiting bytes need.
    pub fn waits_for(&self) -> u64 {
        self.first
    }
    /// The first `n` bytes of the output are gone.
    pub fn drop_front(&mut self, n: usize) {
        if n == usize::MAX {
            self.news = 0;
        }
        [&mut self.free, &mut self.mid, &mut self.seen, &mut self.void]
            .into_iter()
            .for_each(|x| *x = x.saturating_sub(n));
    }
}
impl Client {
    /// What it says comes from the primary, or from a file.
    pub fn is_primary(&self) -> bool {
        self.flags & state::PRIMARY != 0
    }
    pub fn new(info: Info) -> Client {
        let sv = srv();
        let rules = sv.acl.version.load(SeqCst);
        let user = sv.acl.default_user();
        let authed = user.logs_in_alone();
        let mut c = Client::of_user(Arc::new(info), user, rules, authed, crate::config::DEFAULT_RESP.get() == 3);
        c.belong();
        c.regate();
        c
    }
    /// Nothing goes on with it yet.
    pub fn of_user(info: Arc<Info>, user: Arc<User>, rules: u64, authed: bool, v3: bool) -> Client {
        Client {
            id: info.id,
            db: 0,
            out: Out::new(v3),
            flags: 0,
            cmd: 0,
            gate: Gate::default(),
            flow: None,
            net: Net { fd: info.fd, ..Default::default() },
            user,
            rules,
            authed,
            known: authed,
            multi: None,
            watch: vec![],
            spoiled: Arc::default(),
            channels: BTreeSet::new(),
            patterns: BTreeSet::new(),
            shards: BTreeSet::new(),
            prefixes: vec![],
            cache: None,
            info,
            waiter: None,
            sent: 0,
            copy: None,
        }
    }
    /// Lets others see whose client this is.
    fn belong(&self) {
        self.info.names.lock().unwrap().user = lossy(&self.user.name);
        self.info.user.store(self.user.number(), Relaxed);
    }
    /// A client without a connection, for the server itself.
    pub fn inner(flags: u32) -> Client {
        Client::of_server(Info { fd: -1, ..Default::default() }, flags)
    }
    /// Another server, whose commands are changes that happened already.
    pub fn of_server(info: Info, flags: u32) -> Client {
        let mut c = Client::new(info);
        c.flags = flags | state::NO_BLOCK;
        c.user = User::server();
        c.authed = true;
        c.out.v3 = false;
        c.regate();
        c
    }
    /// Sets the marks that make the next command look closer.
    pub fn regate(&mut self) {
        let subscribed = !self.out.v3 && self.subscriptions() > 0;
        let rules = !self.user.may_all();
        let g = &mut self.gate;
        g.set(Gate::LOGIN, !self.authed);
        g.set(Gate::RULES, rules);
        g.set(Gate::MULTI, self.multi.is_some());
        g.set(Gate::PUBSUB, subscribed);
        g.set(Gate::OTHER, self.flags & (state::REPLICA | state::MONITOR | state::REDIRECT | state::ASKING) != 0);
    }
    pub fn subscriptions(&self) -> usize {
        self.channels.len() + self.patterns.len() + self.shards.len()
    }
    pub fn login(&mut self, user: Arc<User>) {
        self.set_user(user, true);
    }
    pub fn set_user(&mut self, user: Arc<User>, authed: bool) {
        self.user = user;
        self.authed = authed;
        self.known |= authed;
        self.belong();
        self.regate();
    }
    /// Ends a transaction and stops watching.
    pub fn end_multi(&mut self) {
        self.multi = None;
        self.unwatch();
        self.regate();
    }
    pub fn unwatch(&mut self) {
        if !self.watch.is_empty() {
            srv().interest.unwatch(self);
            self.watch.clear();
        }
        self.spoiled.store(false, Relaxed);
    }
    /// Its requests do not run for now.
    #[inline(always)]
    pub fn stopped(&self) -> bool {
        self.flags & state::STOPPED != 0 || self.flow.is_some()
    }
    /// Bytes of its output that wait because it does not take them.
    pub fn waits(&self) -> usize {
        self.net.waits(self.out.b.len()) + self.flow.as_ref().map_or(0, |f| f.waits())
    }
    /// Writes what others may see about this client.
    pub fn show(&self) {
        let i = &self.info;
        i.db.store(self.db as u32, Relaxed);
        i.cmd.store(self.cmd, Relaxed);
        let more = [
            (state::DIRTY, !self.watch.is_empty() && self.spoiled.load(Relaxed)),
            (state::MULTI, self.multi.is_some()),
            (state::PUBSUB, self.subscriptions() > 0),
            (state::WRITES, self.net.polls_write),
        ];
        i.flags.store(more.iter().fold(self.flags, |f, m| if m.1 { f | m.0 } else { f }), Relaxed);
        i.resp.store(2 + self.out.v3 as u32, Relaxed);
        i.channels.store(self.channels.len() as u32, Relaxed);
        i.patterns.store(self.patterns.len() as u32, Relaxed);
        i.shards.store(self.shards.len() as u32, Relaxed);
        i.queued.store(self.multi.as_ref().map_or(-1, |m| m.queue.len() as i64), Relaxed);
        i.watched.store(self.watch.len() as u32, Relaxed);
        let (all, head) = (self.net.rest.len() + self.net.fresh, self.net.head);
        i.unread.store(all.saturating_sub(head) as u64, Relaxed);
        i.args.store(all.min(head) as u64, Relaxed);
        i.unread_room.store(self.net.rest.spare() as u64, Relaxed);
        let queued =
            |m: &Multi| m.queue.iter().map(|q| q.args.iter().map(|a| a.len() + 24).sum::<usize>()).sum::<usize>();
        i.multi_bytes.store(self.multi.as_ref().map_or(0, |m| queued(m)) as u64, Relaxed);
    }
    /// The same for its output, which a command that runs has in its hands.
    pub fn show_output(&self) {
        // What the connection takes at once is gone before anybody can count it.
        let flies = if self.net.polls_write { self.net.fly_room } else { 0 };
        let flow = self.flow.as_ref().map_or(0, |f| f.waits());
        self.info.out_room.store((self.out.b.capacity() + flies + flow) as u64, Relaxed);
        self.info.waiting.store(self.waits() as u64, Relaxed);
    }
}
