//! Clients that are silent. Most connections of an application do nothing most of the time, and a client costs more than
//! a kilobyte while it works. After a second without a request a record of 96 bytes is all that stays of it. Its thread
//! still listens to it in the same place, and makes a whole client of the record when something comes.
use crate::acl::User;
use crate::client::{Client, Hold, Info, Names, state};
use crate::server::srv;
use std::collections::BTreeMap;
use std::net::{IpAddr, SocketAddr};
use std::sync::atomic::Ordering::*;
use std::sync::{Arc, Mutex};

/// So many milliseconds without a request.
pub const AFTER: u64 = 1000;
/// Bytes that a silent client costs: its record, its place with the thread, and the way there from its number.
pub const COST: usize = size_of::<Option<Idle>>() + 64;
/// Records come and go in runs of so many.
const RUN: usize = 64;

/// What the clients of one application have in common.
pub struct Kind {
    names: Names,
    user: Arc<User>,
    rules: u64,
    era: u64,
    flags: u32,
    authed: bool,
    known: bool,
    v3: bool,
    mc: bool,
    laddr: String,
}
/// These come back with the client. Every other mark stands for something that no record holds.
const MARKS: u32 = state::UNIX | state::NO_EVICT | state::NO_TOUCH | state::READONLY | state::REPLY_OFF;

impl Kind {
    fn new(c: &Client) -> Kind {
        Kind {
            names: c.info.names.lock().unwrap().clone(),
            user: c.user.clone(),
            rules: c.rules,
            era: c.net.hold.era(),
            flags: c.flags & MARKS,
            authed: c.authed,
            known: c.known,
            v3: c.out.v3,
            mc: c.info.mc,
            laddr: c.info.laddr.clone(),
        }
    }
    fn fits(&self, c: &Client) -> bool {
        Arc::ptr_eq(&self.user, &c.user)
            && (self.rules, self.era, self.flags) == (c.rules, c.net.hold.era(), c.flags & MARKS)
            && (self.authed, self.known, self.v3, self.mc) == (c.authed, c.known, c.out.v3, c.info.mc)
            && self.laddr == c.info.laddr
            && self.names == *c.info.names.lock().unwrap()
    }
}
/// The kinds that a thread met last.
#[derive(Default)]
pub struct Kinds(Vec<Arc<Kind>>);
impl Kinds {
    const MOST: usize = 16;
    fn of(&mut self, c: &Client) -> Arc<Kind> {
        if let Some(i) = self.0.iter().position(|k| k.fits(c)) {
            return self.0[i].clone();
        }
        self.forget();
        if self.0.len() == Self::MOST {
            self.0.remove(0);
        }
        self.0.push(Arc::new(Kind::new(c)));
        self.0.last().unwrap().clone()
    }
    /// Leaves out what no silent client has any more.
    pub fn forget(&mut self) {
        self.0.retain(|k| Arc::strong_count(k) > 1);
    }
}

#[derive(Clone)]
struct Idle {
    kind: Arc<Kind>,
    id: u64,
    since: u64,
    last: u64,
    /// Place in the feed behind its last change.
    sent: u64,
    net_in: u64,
    net_out: u64,
    commands: u64,
    fd: i32,
    db: u32,
    /// Where it comes from. A client that came through a file has the address of its kind.
    ip: IpAddr,
    port: u16,
    cmd: u16,
    /// Another thread ended it, and its own does not know yet.
    dead: bool,
}
impl Idle {
    /// None: something is going on with this client, or there is more to know about it.
    fn of(c: &Client, now: u64, kinds: &mut Kinds) -> Option<Idle> {
        let (i, n) = (&c.info, &c.net);
        let silent = now.saturating_sub(i.last.load(Relaxed)) >= AFTER && c.flags & !(MARKS | state::REPLIED) == 0;
        let read = n.rest.is_empty() && n.fresh == 0 && n.need == 0 && n.head == 0;
        let wrote = c.out.b.is_empty() && c.flow.is_none() && n.flies == 0 && !n.queued && !n.polls_write;
        let plain = n.tls.is_none() && !n.closing && n.hold.rests() && c.multi.is_none() && c.watch.is_empty();
        let deaf = c.subscriptions() == 0 && c.prefixes.is_empty() && c.cache.is_none();
        if !(silent && read && wrote && plain && deaf && c.waiter.is_none() && c.copy.is_none()) {
            return None;
        }
        let at = if c.flags & state::UNIX != 0 { ([0; 4], 0).into() } else { i.addr.parse::<SocketAddr>().ok()? };
        if matches!(at, SocketAddr::V6(a) if a.scope_id() != 0) {
            return None;
        }
        Some(Idle {
            kind: kinds.of(c),
            id: c.id,
            since: i.since,
            last: i.last.load(Relaxed),
            sent: c.sent,
            net_in: i.net_in.get(),
            net_out: i.net_out.get(),
            commands: i.commands.get(),
            fd: n.fd,
            db: c.db as u32,
            ip: at.ip(),
            port: at.port(),
            cmd: c.cmd.try_into().ok()?,
            dead: false,
        })
    }
    /// What others may know about it.
    fn info(&self, thread: usize) -> Info {
        let k = &self.kind;
        let came_by_file = k.flags & state::UNIX != 0;
        Info {
            id: self.id,
            fd: self.fd,
            thread: thread.into(),
            addr: if came_by_file { k.laddr.clone() } else { SocketAddr::new(self.ip, self.port).to_string() },
            laddr: k.laddr.clone(),
            mc: k.mc,
            since: self.since,
            names: Mutex::new(k.names.clone()),
            user: k.user.number().into(),
            last: self.last.into(),
            db: self.db.into(),
            flags: k.flags.into(),
            cmd: (self.cmd as u32).into(),
            resp: (2 + k.v3 as u32).into(),
            redir: (-1).into(),
            queued: (-1).into(),
            commands: self.commands.into(),
            net_in: self.net_in.into(),
            net_out: self.net_out.into(),
            dead: self.dead.into(),
            ..Default::default()
        }
    }
}

/// The records of a thread. Each lies at the number of the place that its client has with the thread.
#[derive(Default)]
struct Shelf {
    runs: Vec<Run>,
    n: usize,
}
#[derive(Default)]
struct Run {
    all: Option<Box<[Option<Idle>; RUN]>>,
    n: usize,
}
impl Shelf {
    fn put(&mut self, s: u32, x: Idle) {
        let (run, i) = (s as usize / RUN, s as usize % RUN);
        if self.runs.len() <= run {
            self.runs.resize_with(run + 1, Default::default);
        }
        let r = &mut self.runs[run];
        r.all.get_or_insert_with(|| Box::new([const { None }; RUN]))[i] = Some(x);
        r.n += 1;
        self.n += 1;
    }
    fn at(&mut self, s: u32) -> Option<&mut Idle> {
        self.runs.get_mut(s as usize / RUN)?.all.as_mut()?[s as usize % RUN].as_mut()
    }
    fn take(&mut self, s: u32) -> Option<Idle> {
        let r = self.runs.get_mut(s as usize / RUN)?;
        let x = r.all.as_mut()?[s as usize % RUN].take()?;
        r.n -= 1;
        self.n -= 1;
        if r.n == 0 {
            r.all = None;
        }
        Some(x)
    }
}

/// The clients of a thread, for everybody to look at.
#[derive(Default)]
pub struct Clients {
    pub awake: BTreeMap<u64, Arc<Info>>,
    shelf: Shelf,
    /// Silent clients that others point to.
    known: BTreeMap<u64, Arc<Info>>,
}
impl Clients {
    /// How many are silent.
    pub fn idle(&self) -> usize {
        self.shelf.n
    }
    /// When the silent client in this place had its last request.
    pub fn last(&mut self, s: u32) -> u64 {
        self.shelf.at(s).map_or(u64::MAX, |x| x.last)
    }
}
/// Everybody who is with this thread, in no order. The lock is only held for moments, so whoever changes meanwhile can
/// be there twice, and then the first one counts.
pub fn all(thread: usize, to: &mut Vec<Arc<Info>>) {
    let l = &srv().clients[thread];
    let awake = |to: &mut Vec<_>| to.extend(l.lock().unwrap().awake.values().cloned());
    awake(to);
    let mut idle = vec![];
    for i in 0.. {
        let l = l.lock().unwrap();
        let Some(r) = l.shelf.runs.get(i) else { break };
        let known = |x: &Idle| if l.known.is_empty() { None } else { l.known.get(&x.id).cloned() };
        for (j, x) in r.all.iter().flat_map(|r| r.iter().enumerate()) {
            idle.extend(x.as_ref().filter(|x| !x.dead).map(|x| ((i * RUN + j) as u32, x.clone(), known(x))));
        }
    }
    if idle.is_empty() {
        return;
    }
    // Who woke up before the search came to its record is among these now.
    awake(to);
    for (s, x, known) in idle {
        match known {
            Some(i) if i.dead.load(SeqCst) => {}
            Some(i) => to.push(i),
            None => {
                let i = x.info(thread);
                i.counted.store(COST as i64, Relaxed);
                to.push(Arc::new(Info { shelf: Some(s), ..i }));
            }
        }
    }
}
/// A client that somebody wants to point to from now on.
pub fn find(thread: usize, id: u64) -> Option<Arc<Info>> {
    let mut l = srv().clients[thread].lock().unwrap();
    let l = &mut *l;
    if let Some(i) = l.awake.get(&id).or_else(|| l.known.get(&id)) {
        return Some(i.clone());
    }
    let x = l.shelf.runs.iter().flat_map(|r| r.all.iter().flat_map(|r| r.iter().flatten())).find(|x| x.id == id)?;
    let i = Arc::new(x.info(thread));
    l.known.insert(id, i.clone());
    Some(i).filter(|_| !x.dead)
}
/// The other side of a silent client hears at once that its connection is over.
pub fn hang_up(i: &Info, s: u32) {
    let mut l = srv().clients[i.thread()].lock().unwrap();
    if let Some(x) = l.shelf.at(s).filter(|x| x.id == i.id) {
        x.dead = true;
        // SAFETY: the descriptor stays with this client as long as its record is there.
        unsafe { libc::shutdown(x.fd, libc::SHUT_RDWR) };
        return;
    }
    // It woke up meanwhile.
    let i = l.awake.get(&i.id).cloned();
    drop(l);
    if let Some(i) = i {
        i.dead.store(true, SeqCst);
        i.hang_up();
    }
}

/// From now on only a record stands for this client, when it is silent. Otherwise it comes back.
pub fn shelve(thread: usize, s: u32, mut c: Box<Client>, now: u64, kinds: &mut Kinds) -> Option<Box<Client>> {
    let Some(x) = Idle::of(&c, now, kinds) else { return Some(c) };
    let mut l = srv().clients[thread].lock().unwrap();
    // Nobody finds a client any more that has to go.
    if l.awake.remove(&c.id).is_none() {
        return Some(c);
    }
    if Arc::get_mut(&mut c.info).is_none_or(|i| *i.dead.get_mut() || *i.paused.get_mut()) {
        l.awake.insert(c.id, c.info.clone());
        return Some(c);
    }
    c.info.count(0);
    l.shelf.put(s, x);
    None
}
/// The whole client of the record in this place.
#[cold]
pub fn wake(thread: usize, s: u32) -> Box<Client> {
    let (x, i) = {
        let mut l = srv().clients[thread].lock().unwrap();
        let x = l.shelf.take(s).expect("a record of the client");
        let i = l.known.remove(&x.id).unwrap_or_else(|| Arc::new(x.info(thread)));
        if x.dead {
            i.dead.store(true, SeqCst);
        }
        if !i.dead.load(SeqCst) {
            l.awake.insert(x.id, i.clone());
        }
        (x, i)
    };
    let k = &x.kind;
    let dead = i.dead.load(SeqCst);
    let mut c = Box::new(Client::of_user(i, k.user.clone(), k.rules, k.authed, k.v3));
    (c.known, c.flags, c.cmd) = (k.known, k.flags, x.cmd as u32);
    (c.db, c.sent) = (x.db as usize, x.sent);
    c.net.hold = Hold::of(k.era);
    if dead {
        c.flags |= state::CLOSING;
    }
    c.regate();
    c
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_record_is_small() {
        assert_eq!(size_of::<Option<Idle>>(), 96);
    }
}
