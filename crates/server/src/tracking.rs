//! Tells clients when a key they read has changed, so that they can keep what they read: CLIENT TRACKING.
//!
//! A client is noted for a key before it reads it. Whoever changes a key looks for notes after the change, takes them
//! out and sends the news. There is a full fence on both sides, so at least one of them sees the other: the reader finds
//! the new value, or the writer finds the note. News travel as mail, which a worker opens after the requests of a turn,
//! so they always follow the reply that they make void.
use crate::client::{Client, Hold, Info, state};
use crate::command::{Command, flag};
use crate::config;
use crate::exec::{Args, Thread};
use crate::memory;
use crate::net::{Mail, post};
use crate::resp::{Limits, Out};
use crate::server::srv;
use densor_store::arena::Zeros;
use densor_store::bytes::{hash, seed};
use std::collections::{BTreeMap, HashMap};
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicU32, AtomicU64, AtomicUsize, Ordering::*, fence};
use std::sync::{Arc, Mutex, RwLock};

const SHARDS: usize = 256;
const FILTER: usize = 1 << 16;
/// Up to here the clients of a key are a plain list.
const FEW: usize = 16;
/// A client that has so many bytes and so many news waiting hears that everything has changed, instead of one key after
/// the other.
const LATE: (usize, u32) = (1 << 20, 1000);
/// The same for all, when the workers have so many bytes of news to pass on that they cannot keep up.
const FLOOD: i64 = 4 << 20;

/// A client that keeps what it reads. When it turns tracking on anew it gets a new one, and the notes for the old are
/// void.
pub struct Cache {
    number: u64,
    info: Arc<Info>,
    /// Another client that hears the news in its place.
    to: Mutex<Option<Arc<Info>>>,
    noted: AtomicBool,
    over: AtomicBool,
    /// It is going to hear that everything has changed. Until then nothing else is of use to it.
    flooded: AtomicBool,
}
/// Who hears the news. `via`: it hears them for another client.
pub struct Target {
    pub id: u64,
    via: bool,
    cache: Arc<Cache>,
}
#[derive(Clone)]
pub enum News {
    Keys(Arc<Names>),
    /// All keys may have changed.
    All,
    /// The client with this number should have heard the news, and is gone.
    Lost(u64),
}
/// Bytes of news that exist for a moment only. They are no reason to evict more keys, which would make more of them.
static ON_THE_WAY: AtomicI64 = AtomicI64::new(0);
/// Counts so many of them as long as it lives.
struct Moment(i64);
impl Moment {
    fn new(bytes: usize) -> Moment {
        ON_THE_WAY.fetch_add(bytes as i64, Relaxed);
        Moment(bytes as i64)
    }
}
impl Drop for Moment {
    fn drop(&mut self) {
        ON_THE_WAY.fetch_sub(self.0, Relaxed);
    }
}
/// What a worker gets for some of its clients.
pub struct Letter {
    pub to: Vec<Target>,
    pub news: News,
    _bytes: Moment,
}
pub fn letter(to: Vec<Target>, news: News) -> Mail {
    // The list of mails has up to twice the room it needs.
    let bytes = 2 * size_of::<Mail>() + memory::real(to.capacity() * size_of::<Target>());
    Mail::Changed(Letter { to, news, _bytes: Moment::new(bytes) })
}
/// The names of keys as an array, in the form that goes out.
pub struct Names {
    b: Vec<u8>,
    _bytes: Moment,
}
impl Names {
    fn new<'a>(keys: impl ExactSizeIterator<Item = &'a [u8]>) -> Names {
        let mut o = Out::new(false);
        o.array(keys.len());
        keys.for_each(|k| o.bulk(k));
        o.b.shrink_to_fit();
        let bytes = memory::real(o.b.len()) + memory::real(size_of::<Names>() + 16);
        Names { b: o.b, _bytes: Moment::new(bytes) }
    }
}
/// Bytes of news that no worker has seen yet, or had no chance to send.
pub fn on_the_way() -> u64 {
    ON_THE_WAY.load(Relaxed).max(0) as u64
}
/// The news in the output of a client went out, or have to wait like any other reply.
#[inline(always)]
pub fn sent(h: &mut Hold) {
    if h.fresh > 0 {
        ON_THE_WAY.fetch_sub(std::mem::take(&mut h.fresh) as i64, Relaxed);
    }
}

/// The keys that a thread changed.
#[derive(Default)]
pub struct Changes {
    keys: Vec<u8>,
    /// Where each key ends, and the client that does not want to hear of it.
    list: Vec<(usize, u64)>,
    /// The notes for those before this one are taken.
    told: usize,
}
impl Changes {
    #[inline(always)]
    pub fn new(&self) -> bool {
        self.list.len() > self.told
    }
    pub fn is_empty(&self) -> bool {
        self.list.is_empty()
    }
    fn key(&self, i: usize) -> &[u8] {
        &self.keys[if i == 0 { 0 } else { self.list[i - 1].0 }..self.list[i].0]
    }
    fn clear(&mut self) {
        self.told = 0;
        for big in [self.keys.capacity(), self.list.capacity() * 16] {
            if big > 1 << 20 {
                (self.keys, self.list) = Default::default();
            }
        }
        self.keys.clear();
        self.list.clear();
    }
}

/// Clients that keep a key.
enum Who {
    Few(Vec<Arc<Cache>>),
    Many(HashMap<u64, Arc<Cache>>),
}
impl Who {
    /// False: it was there.
    fn add(&mut self, c: &Arc<Cache>) -> bool {
        match self {
            Who::Few(l) if l.iter().any(|x| x.number == c.number) => false,
            Who::Few(l) if l.len() < FEW => {
                l.push(c.clone());
                true
            }
            Who::Few(l) => {
                let m = l.drain(..).chain([c.clone()]).map(|x| (x.number, x)).collect();
                *self = Who::Many(m);
                true
            }
            Who::Many(m) => m.insert(c.number, c.clone()).is_none(),
        }
    }
    fn len(&self) -> usize {
        match self {
            Who::Few(l) => l.len(),
            Who::Many(m) => m.len(),
        }
    }
    fn list(self) -> Vec<Arc<Cache>> {
        match self {
            Who::Few(l) => l,
            Who::Many(m) => m.into_values().collect(),
        }
    }
    fn keep_live(&mut self) {
        match self {
            Who::Few(l) => l.retain(|c| !c.over.load(Relaxed)),
            Who::Many(m) => m.retain(|_, c| !c.over.load(Relaxed)),
        }
    }
}
type Notes = HashMap<Box<[u8]>, Who>;

/// What clients in broadcast mode want to hear of: every key that starts with one of their prefixes.
#[derive(Default)]
struct Prefixes {
    who: HashMap<Vec<u8>, Vec<Arc<Cache>>>,
    /// How many of them have this length.
    lengths: BTreeMap<usize, usize>,
}
pub struct Tracking {
    /// Clients that track keys.
    clients: AtomicU32,
    /// Counts of keys with notes: a key whose place is 0 has none.
    filter: Zeros<AtomicU32>,
    shards: Box<[Mutex<Notes>]>,
    keys: AtomicU64,
    notes: AtomicU64,
    numbers: AtomicU64,
    /// Shards that may have notes for clients that are gone.
    to_clean: AtomicUsize,
    hand: AtomicUsize,
    prefixes: RwLock<Prefixes>,
    broad: AtomicU32,
    all: Mutex<HashMap<u64, Arc<Cache>>>,
    /// Notes that were thrown away as a whole, to be freed in a quiet place.
    old: Mutex<Vec<Notes>>,
}
impl Default for Tracking {
    fn default() -> Self {
        Tracking {
            clients: AtomicU32::new(0),
            filter: Zeros::new(FILTER),
            shards: (0..SHARDS).map(|_| Mutex::default()).collect(),
            keys: AtomicU64::new(0),
            notes: AtomicU64::new(0),
            numbers: AtomicU64::new(0),
            to_clean: AtomicUsize::new(0),
            hand: AtomicUsize::new(0),
            prefixes: RwLock::default(),
            broad: AtomicU32::new(0),
            all: Mutex::default(),
            old: Mutex::default(),
        }
    }
}
fn place(h: u64) -> usize {
    (h >> 32) as usize % FILTER
}
impl Tracking {
    #[inline(always)]
    pub fn active(&self) -> bool {
        self.clients.load(Relaxed) != 0
    }
    /// Keys, pairs of key and client, and prefixes that are watched.
    pub fn sizes(&self) -> [u64; 3] {
        [self.keys.load(Relaxed), self.notes.load(Relaxed), self.broad.load(Relaxed) as u64]
    }

    // ---- clients

    /// The client tracks keys from now on, or goes on with other options. True: other threads may not know yet.
    pub fn begin(&self, me: &mut Client, to: Option<Arc<Info>>, prefixes: &[&[u8]]) -> bool {
        me.info.redir.store(to.as_ref().map_or(0, |i| i.id as i64), Relaxed);
        let mut first = false;
        let cache = me.cache.get_or_insert_with(|| {
            let cache = Arc::new(Cache {
                number: self.numbers.fetch_add(1, Relaxed),
                info: me.info.clone(),
                to: Mutex::default(),
                noted: AtomicBool::new(false),
                over: AtomicBool::new(false),
                flooded: AtomicBool::new(false),
            });
            self.all.lock().unwrap().insert(cache.number, cache.clone());
            first = self.clients.fetch_add(1, SeqCst) == 0;
            cache
        });
        *cache.to.lock().unwrap() = to;
        cache.flooded.store(false, SeqCst);
        let mut p = self.prefixes.write().unwrap();
        for x in prefixes {
            if me.prefixes.iter().any(|y| y == x) {
                continue;
            }
            me.prefixes.push(x.to_vec());
            me.info.prefixes.fetch_add(x.len() as u64 + 150, Relaxed);
            let l = p.who.entry(x.to_vec()).or_default();
            l.push(cache.clone());
            if l.len() == 1 {
                *p.lengths.entry(x.len()).or_default() += 1;
                self.broad.fetch_add(1, SeqCst);
            }
        }
        first || !prefixes.is_empty()
    }
    /// The client keeps nothing any more, or is gone.
    pub fn forget(&self, me: &mut Client) {
        use state::*;
        me.flags &= !(TRACKING | BCAST | OPT_IN | OPT_OUT | NO_LOOP | CACHING | BROKEN_REDIR);
        let Some(cache) = me.cache.take() else { return };
        me.info.redir.store(-1, Relaxed);
        me.info.prefixes.store(0, Relaxed);
        cache.over.store(true, SeqCst);
        if cache.noted.load(Relaxed) {
            self.to_clean.store(SHARDS, Relaxed);
        }
        let mut p = self.prefixes.write().unwrap();
        for x in me.prefixes.drain(..) {
            let l = p.who.get_mut(&x).expect("it was put there");
            l.retain(|c| c.number != cache.number);
            if l.is_empty() {
                p.who.remove(&x);
                let n = p.lengths.get_mut(&x.len()).expect("it was counted");
                *n -= 1;
                if *n == 0 {
                    p.lengths.remove(&x.len());
                }
                self.broad.fetch_sub(1, SeqCst);
            }
        }
        drop(p);
        self.all.lock().unwrap().remove(&cache.number);
        self.clients.fetch_sub(1, SeqCst);
    }

    // ---- notes

    fn note(&self, cache: &Arc<Cache>, key: &[u8]) {
        let h = hash(seed(), key);
        let mut m = self.shards[h as usize % SHARDS].lock().unwrap();
        let new = match m.get_mut(key) {
            Some(who) => who.add(cache),
            None => {
                let mut l = Vec::with_capacity(1);
                l.push(cache.clone());
                m.insert(key.into(), Who::Few(l));
                self.keys.fetch_add(1, Relaxed);
                self.filter[place(h)].fetch_add(1, SeqCst);
                true
            }
        };
        if new {
            self.notes.fetch_add(1, Relaxed);
        }
    }
    fn removed(&self, key: &[u8], who: &Who) {
        self.filter[place(hash(seed(), key))].fetch_sub(1, Relaxed);
        self.keys.fetch_sub(1, Relaxed);
        self.notes.fetch_sub(who.len() as u64, Relaxed);
    }
    fn take(&self, key: &[u8]) -> Option<Who> {
        let h = hash(seed(), key);
        if self.filter[place(h)].load(Relaxed) == 0 {
            return None;
        }
        let who = self.shards[h as usize % SHARDS].lock().unwrap().remove(key)?;
        self.removed(key, &who);
        Some(who)
    }
    /// A key changes. `by`: the client that does it, if it does not want to hear of its own changes.
    pub fn changed(&self, t: &mut Thread, key: &[u8], by: u64) {
        t.changes.keys.extend_from_slice(key);
        t.changes.list.push((t.changes.keys.len(), by));
    }
    /// Every key may have another value now. All other threads are stopped.
    pub fn flushed(&self, t: &mut Thread) {
        // Also those for clients that are gone by now.
        if !self.active() && self.keys.load(Relaxed) == 0 {
            return;
        }
        let old: Vec<Notes> = self.shards.iter().map(|s| std::mem::take(&mut *s.lock().unwrap())).collect();
        self.old.lock().unwrap().extend(old.into_iter().filter(|m| !m.is_empty()));
        self.filter.iter().for_each(|n| n.store(0, Relaxed));
        self.keys.store(0, Relaxed);
        self.notes.store(0, Relaxed);
        t.changes.clear();
        let all: Vec<_> = self.all.lock().unwrap().values().cloned().collect();
        tell_all(t, all, &News::All, 0);
    }
    fn next(&self) -> std::sync::MutexGuard<'_, Notes> {
        self.shards[self.hand.fetch_add(1, Relaxed) % SHARDS].lock().unwrap()
    }
    /// Removes notes for clients that are gone, in so many shards.
    pub fn clean(&self, shards: usize) {
        for _ in 0..shards.min(self.to_clean.load(Relaxed)) {
            self.to_clean.fetch_sub(1, Relaxed);
            let mut gone = 0;
            self.next().retain(|key, who| {
                let before = who.len();
                who.keep_live();
                gone += before - who.len();
                if who.len() == 0 {
                    self.removed(key, who);
                }
                who.len() > 0
            });
            self.notes.fetch_sub(gone as u64, Relaxed);
        }
    }
    /// Ten times a second.
    pub fn rest(&self) {
        drop(std::mem::take(&mut *self.old.lock().unwrap()));
        self.clean(SHARDS / 50);
        self.limit();
    }
    /// Above the limit keys go, and their clients hear that they changed.
    pub fn limit(&self) {
        let most = config::TRACKING_KEYS.get() as u64;
        while most != 0 && self.keys.load(Relaxed) > most {
            let over = self.keys.load(Relaxed).saturating_sub(most).div_ceil(SHARDS as u64);
            let mut some: Vec<(Box<[u8]>, Who)> = vec![];
            {
                let mut m = self.next();
                let names: Vec<Box<[u8]>> = m.keys().take(over as usize).cloned().collect();
                for k in names {
                    some.extend(m.remove_entry(&k));
                }
            }
            for (key, who) in some {
                self.removed(&key, &who);
                let news = News::Keys(Arc::new(Names::new([&key[..]].into_iter())));
                spread(who.list(), &news, 0, 0, |thread, _, m| srv().mail[thread].put(m));
            }
        }
    }
}

/// Notes the keys that a command is about to read, for a client that keeps them.
#[cold]
pub fn reads(t: &mut Thread, me: &Client, cmd: &'static Command, a: Args) {
    let Some(cache) = &me.cache else { return };
    let given = me.flags & state::CACHING != 0;
    let not = me.flags & state::OPT_IN != 0 && !given || me.flags & state::OPT_OUT != 0 && given;
    // Broadcasts need no notes. A command that runs in place of the client comes too late for them, see `served`.
    if not || me.flags & (state::BCAST | state::STAND_IN) != 0 || cmd.has(flag::SCRIPT | flag::PUBSUB) {
        return;
    }
    let mut places = std::mem::take(&mut t.places);
    if cmd.keys(a, &mut places).is_ok() && !places.is_empty() {
        cache.noted.store(true, Relaxed);
        places.iter().for_each(|p| srv().tracking.note(cache, a[p.at]));
        fence(SeqCst);
    }
    t.places = places;
}
/// The keys that this thread has just changed: takes their notes and sends the news.
#[cold]
pub fn look(t: &mut Thread) {
    let tr = &srv().tracking;
    fence(SeqCst);
    for i in t.changes.told..t.changes.list.len() {
        let (key, by) = (t.changes.key(i), t.changes.list[i].1);
        if let Some(who) = tr.take(key) {
            let news = News::Keys(Arc::new(Names::new([key].into_iter())));
            tell_all(t, who.list(), &news, by);
        }
    }
    t.changes.told = t.changes.list.len();
    // Workers do this once a turn.
    if tr.broad.load(Relaxed) == 0 || t.id >= srv().workers {
        broadcast(t);
    }
}
/// Tells the clients in broadcast mode what changed, each key once.
pub fn broadcast(t: &mut Thread) {
    if t.changes.list.is_empty() {
        return;
    }
    let mut ch = std::mem::take(&mut t.changes);
    let tr = &srv().tracking;
    if tr.broad.load(Relaxed) != 0 {
        let p = tr.prefixes.read().unwrap();
        // For each prefix the keys, with the client that changed the key last and does not want to know.
        let mut found: BTreeMap<&[u8], BTreeMap<&[u8], u64>> = BTreeMap::new();
        for i in 0..ch.list.len() {
            let key = ch.key(i);
            for n in p.lengths.keys().take_while(|n| **n <= key.len()) {
                if p.who.contains_key(&key[..*n]) {
                    found.entry(&key[..*n]).or_default().insert(key, ch.list[i].1);
                }
            }
        }
        for (x, keys) in found {
            let news = |but: u64| {
                let l: Vec<&[u8]> = keys.iter().filter(|k| but == 0 || *k.1 != but).map(|k| *k.0).collect();
                (!l.is_empty()).then(|| News::Keys(Arc::new(Names::new(l.into_iter()))))
            };
            let (own, others): (Vec<_>, Vec<_>) =
                p.who[x].iter().cloned().partition(|c| keys.values().any(|by| *by == c.info.id));
            for c in own {
                if let Some(news) = news(c.info.id) {
                    tell_all(t, vec![c], &news, 0);
                }
            }
            if !others.is_empty()
                && let Some(news) = news(0)
            {
                tell_all(t, others, &news, 0);
            }
        }
    }
    ch.clear();
    t.changes = ch;
}
fn tell_all(t: &mut Thread, who: Vec<Arc<Cache>>, news: &News, by: u64) {
    spread(who, news, by, t.serves, |thread, its, m| if its { t.later.push((thread, m)) } else { post(t, thread, m) });
}
/// Makes the mails for the workers of these clients. `serves`: the client whose command this thread runs in its place.
/// It gets a mail of its own, and `put` hears that it is the one: news follow a reply.
fn spread(who: Vec<Arc<Cache>>, news: &News, by: u64, serves: u64, mut put: impl FnMut(usize, bool, Mail)) {
    let (mut mails, mut all): (Vec<(usize, Vec<Target>)>, Vec<Arc<Cache>>) = Default::default();
    let keys = matches!(news, News::Keys(_));
    let flood = keys && ON_THE_WAY.load(Relaxed) > FLOOD;
    for cache in who {
        // What a flooded client is still going to hear stands for this change too.
        if cache.over.load(Relaxed) || by != 0 && cache.info.id == by || keys && cache.flooded.load(SeqCst) {
            continue;
        }
        if flood {
            if !cache.flooded.swap(true, SeqCst) {
                all.push(cache);
            }
            continue;
        }
        let to = cache.to.lock().unwrap().clone();
        let (info, via) = to.map_or((cache.info.clone(), false), |i| (i, true));
        let x = Target { id: info.id, via, cache };
        if info.dead.load(SeqCst) {
            if let Some((thread, m)) = lost(x) {
                put(thread, false, m);
            }
            continue;
        }
        let thread = info.thread();
        match mails.iter_mut().find(|m| m.0 == thread) {
            Some(m) => m.1.push(x),
            None => mails.push((thread, vec![x])),
        }
    }
    for (thread, to) in mails {
        let (its, others): (Vec<_>, Vec<_>) = to.into_iter().partition(|x| serves != 0 && x.id == serves);
        for (to, its) in [(its, true), (others, false)] {
            if !to.is_empty() {
                put(thread, its, letter(to, news.clone()));
            }
        }
    }
    if !all.is_empty() {
        spread(all, &News::All, 0, serves, put);
    }
}
/// The client that should hear the news is gone. The one it does this for hears about that.
pub fn lost(x: Target) -> Option<(usize, Mail)> {
    x.via.then(|| {
        let i = &x.cache.info;
        let to = vec![Target { id: i.id, via: false, cache: x.cache.clone() }];
        (i.thread(), letter(to, News::Lost(x.id)))
    })
}
/// The command of a client that waits was tried in its place, and is `done` if it got a reply. What it read may have
/// changed since then, and nobody noted that it read it, so it hears of a change at once.
pub fn served(t: &mut Thread, w: &crate::interest::Waiter, done: bool) {
    t.serves = 0;
    for (thread, m) in std::mem::take(&mut t.later) {
        post(t, thread, m);
    }
    let Some(cache) = w.cache.as_ref().filter(|_| done && w.cmd.has(flag::READONLY)) else { return };
    let a: Vec<&[u8]> = w.args.iter().map(|x| &x[..]).collect();
    let mut places = vec![];
    if cache.noted.load(Relaxed) && w.cmd.keys(&a, &mut places).is_ok() && !places.is_empty() {
        let news = News::Keys(Arc::new(Names::new(places.iter().map(|p| a[p.at]))));
        tell_all(t, vec![cache.clone()], &news, 0);
    }
}
/// Writes the news for a client. False: there is nothing to send.
pub fn tell(c: &mut Client, x: &Target, news: &News) -> bool {
    if x.cache.over.load(Relaxed) {
        return false;
    }
    if !matches!(news, News::Keys(_)) {
        // Changes from now on count again. Those before it are covered by what is written next.
        x.cache.flooded.store(false, SeqCst);
    }
    let (from, room) = (c.out.b.len(), c.out.b.capacity());
    if let News::Lost(id) = news {
        c.flags |= state::BROKEN_REDIR;
        if !c.out.v3 {
            return false;
        }
        c.out.push(2);
        c.out.text("tracking-redir-broken");
        c.out.int(*id as i64);
        return true;
    }
    let late = c.net.waits(from) > LATE.0 && c.net.hold.news > LATE.1;
    if late && c.net.hold.void == from {
        // It heard that everything has changed, and nothing came after that.
        return false;
    }
    let names = match news {
        News::Keys(n) if !late => Some(visible(c, &n.b)),
        _ => None,
    };
    if names.as_ref().is_some_and(|n| n.is_empty()) {
        return false;
    }
    if c.out.v3 {
        c.out.push(2);
        c.out.text("invalidate");
    } else if x.via && c.subscriptions() > 0 {
        c.out.array(3);
        c.out.text("message");
        c.out.text("__redis__:invalidate");
    } else {
        // Without protocol 3 there is no way to say it between replies.
        return false;
    }
    match names {
        Some(n) => c.out.raw(&n),
        None => c.out.nil(),
    }
    let (end, h) = (c.out.b.len(), &mut c.net.hold);
    if late {
        h.void = end;
    }
    h.news += 1;
    if !c.net.polls_write {
        let more = memory::real(c.out.b.capacity()) - memory::real(room);
        h.fresh += more;
        ON_THE_WAY.fetch_add(more as i64, Relaxed);
    }
    true
}
/// Broadcasts name keys that the client did not read. Its user hears only of those it may read. Empty when that is none.
fn visible<'a>(c: &Client, names: &'a [u8]) -> std::borrow::Cow<'a, [u8]> {
    if c.user.may_all() || c.flags & state::BCAST == 0 {
        return names.into();
    }
    let mut args = vec![];
    crate::resp::parse(names, 0, &mut args, &Limits { bulk: usize::MAX >> 1, line: 1 << 16, trusted: true });
    let l: Vec<&[u8]> =
        args.iter().map(|p| &names[p.0 as usize..p.1 as usize]).filter(|k| c.user.may_read(k)).collect();
    let mut o = Out::new(false);
    if !l.is_empty() {
        o.texts(&l);
    }
    o.b.into()
}
