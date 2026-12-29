//! Change Stream: what changes in a database, as a stream that clients read like any other. It is the stream that the log
//! and the replicas get, so nothing is written twice: marks in it say the time, and files of the log that a newer base
//! replaced stay for readers, see `history.rs`.
use crate::entries::{Entry, Lost, Window};
use crate::exec::{self, Ctx, Fail, Nil, Res, Thread, Why};
use crate::feed::{Bell, Point};
use crate::interest::Waiter;
use crate::server::{helper, srv};
use crate::{clock, config, feed, memory, repl};
use densor_store::record::Kind;
use densor_store::stream::Id;
use std::cell::RefCell;
use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering::*};
use std::sync::{Arc, Mutex, Once};
use std::time::Duration;

/// The time of the last mark, in what a file says at its beginning. Times never go back, also after a restart.
const HEAD: &str = "densor-time";

pub fn on() -> bool {
    !srv().config.text("change-stream").is_empty()
}
/// So many bytes of older changes stay in files.
pub fn size() -> u64 {
    if on() { config::CHANGES_SIZE.size() as u64 } else { 0 }
}
/// So many stay in memory. Without a log there is nothing else.
pub fn memory() -> u64 {
    match (on(), srv().log.on()) {
        (false, _) => 0,
        (_, true) => 16 << 20,
        (_, false) => 64 << 20,
    }
}
/// The same in a file of the log, before the changes that follow it.
const LINE: &str = "#TIME:";

/// Readers can begin at this place. All other threads are stopped.
pub fn mark(me: usize) {
    let sv = srv();
    match sv.feed.wanted(feed::RAW) {
        // The stream is that of another server, byte for byte. A mark of ours would move all that follows.
        true => point(sv.feed.position(), sv.link.db()),
        false if sv.feed.wanted(feed::STREAM) => sv.feed.mark(me, clock::now_ms()),
        false => {}
    }
}
/// Readers can begin at this place of a stream that comes from another server. The time is that of its last mark, never
/// ours: a change has the same ID everywhere.
fn point(at: u64, db: usize) {
    let feed = &srv().feed;
    if feed.wanted(feed::STREAM) {
        let mut l = feed.times.points();
        feed.times.note(&mut l, Point { at, ms: feed.times.last(), db: db as u32 });
    }
}
/// The stream of another server has a mark with this time here. Everything before it is in ours.
pub fn heard(ms: u64, p: &repl::Past) {
    srv().feed.times.heard(ms);
    point(p.at, p.db);
}
/// The stream of another server is here up to this place.
#[inline]
pub fn came(p: &repl::Past) {
    if srv().feed.times.far(p.at) {
        point(p.at, p.db);
    }
}
/// All data of another server is here, and its stream begins. `ms`: the time of its last mark, if it writes them. All
/// other threads are stopped.
pub fn moved(ms: Option<u64>, p: &repl::Past) {
    if let Some(ms) = ms {
        srv().feed.times.follow(ms);
    }
    point(p.at, p.db);
    // A place that somebody holds is one of the stream before.
    look_again();
    LOOKED.lock().unwrap().clear();
}
pub fn head() -> Option<(&'static str, String)> {
    Some(srv().feed.times.last()).filter(|ms| *ms > 0).map(|ms| (HEAD, ms.to_string()))
}
pub fn of_head(k: &[u8], v: &[u8]) -> Option<u64> {
    std::str::from_utf8(v).ok().filter(|_| k == HEAD.as_bytes())?.parse().ok()
}
pub fn read_head(k: &[u8], v: &[u8]) {
    of_head(k, v).into_iter().for_each(|ms| srv().feed.times.heard(ms));
}
/// What a file of the log says before the changes that follow here. 0: the server that they come from writes no marks.
pub fn line() -> String {
    if size() > 0 { format!("{LINE}{}\r\n", srv().feed.times.last()) } else { String::new() }
}
pub fn of_line(l: &[u8]) -> Option<u64> {
    std::str::from_utf8(l).ok()?.trim_end().strip_prefix(LINE)?.parse().ok()
}
pub fn read_line(l: &[u8]) {
    of_line(l).into_iter().for_each(|ms| srv().feed.times.heard(ms));
}
/// Something new is in the stream.
#[inline]
pub fn wake() {
    if WAITS.load(Relaxed) {
        BELL.ring();
    }
}
/// Forgets the points before the oldest change that can still be read. Comes once in a second.
pub fn forget() {
    if on() {
        // `look_back` puts points in front, so nobody may do that in between.
        let mut l = srv().feed.times.points();
        let oldest = oldest();
        while l.len() > 1 && l[1].at <= oldest {
            l.pop_front();
        }
    }
}
fn oldest() -> u64 {
    let sv = srv();
    sv.log.oldest().unwrap_or(u64::MAX).min(sv.feed.tail())
}
/// The data is there, and nobody is served yet.
pub fn start() {
    if on() {
        adjust(&Thread::new(srv().workers + helper::CHANGES));
        drop(memory::thread("changes-files", || srv().log.look_back()));
    }
}
/// The setting has another value, or the server starts.
pub fn adjust(t: &Thread) {
    let sv = srv();
    let (on, was) = (on(), sv.feed.wanted(feed::STREAM));
    if on != was {
        let _alone = sv.store.epochs.stop_world(t.id);
        if on {
            repl::want(feed::STREAM);
            mark(t.id);
        } else {
            repl::no_more(feed::STREAM);
        }
    }
    sv.feed.times.space(size().max(memory()));
    repl::keep();
    if !on {
        sv.log.clean();
    }
    // Whoever waits may have asked for a name that is gone.
    look_again();
    LOOKED.lock().unwrap().clear();
}

// ---- how far the groups are

/// A group of consumers, as INFO and the metrics show it.
#[derive(Clone)]
pub struct State {
    pub db: u32,
    pub key: Vec<u8>,
    pub group: Vec<u8>,
    pub consumers: usize,
    pub pending: usize,
    pub last: Id,
    /// Milliseconds between the last change that the group has looked at and the newest one.
    pub behind: u64,
}
/// The keys that groups of the stream are in.
static KEYS: Mutex<BTreeSet<(u32, Vec<u8>)>> = Mutex::new(BTreeSet::new());
static STATES: Mutex<Vec<State>> = Mutex::new(vec![]);
/// This key has a group, or may have one.
pub fn has_groups(db: usize, key: &[u8]) {
    let name = srv().config.text("change-stream");
    if pattern_of(name.as_bytes(), key).is_some() && !KEYS.lock().unwrap().contains(&(db as u32, key.to_vec())) {
        KEYS.lock().unwrap().insert((db as u32, key.to_vec()));
    }
}
pub fn states() -> Vec<State> {
    if on() { STATES.lock().unwrap().clone() } else { vec![] }
}
/// Bytes that can be read, and milliseconds between the oldest change and the newest one.
pub fn span() -> (u64, u64) {
    let (oldest, times) = (oldest(), &srv().feed.times);
    let first = times.points().iter().find(|p| p.at >= oldest).copied();
    first.map_or((0, 0), |p| (srv().feed.position().saturating_sub(p.at), times.last().saturating_sub(p.ms)))
}
pub fn info(f: &mut dyn FnMut(&str, String)) {
    let ((bytes, ms), all) = (span(), states());
    f("change_stream", srv().config.text("change-stream").to_string());
    f("change_stream_bytes", bytes.to_string());
    f("change_stream_seconds", (ms / 1000).to_string());
    f("change_stream_groups", all.len().to_string());
    let text = |b: &[u8]| crate::text::lossy(b).replace([',', '\r', '\n'], "_");
    for (i, s) in all.iter().enumerate() {
        let (key, group) = (text(&s.key), text(&s.group));
        let v = format!(
            "db={},stream={key},group={group},consumers={},pending={},last_id={}-{},behind_ms={}",
            s.db, s.consumers, s.pending, s.last.ms, s.last.seq, s.behind
        );
        f(&format!("change_stream_group{i}"), v);
    }
}
/// Looks how far each group is, once in a second.
pub fn count(t: &mut Thread, now: u64) {
    static LAST: AtomicU64 = AtomicU64::new(0);
    if LAST.swap(now / 1000, Relaxed) == now / 1000 {
        return;
    }
    let (sv, name) = (srv(), srv().config.text("change-stream"));
    // Consumers read where the changes are made. A replica does not know how far they looked.
    let replica = sv.has(crate::server::gate::REPLICA) && !sv.group.leads();
    let keys: Vec<_> = KEYS.lock().unwrap().iter().filter(|_| !replica).cloned().collect();
    let (mut all, mut gone) = (vec![], vec![]);
    for (db, key) in keys {
        let (Some(pattern), k) = (pattern_of(name.as_bytes(), &key), sv.store.key(&key)) else {
            gone.push((db, key));
            continue;
        };
        let from = all.len();
        let _turn = sv.store.epochs.turn(t.l.id);
        let there = sv.store.db_if(db as usize).is_some()
            && exec::locked(t, db as usize, &k, |_, d| {
                d.read(&sv.store, &k, now, true, |v| match v {
                    Some((densor_store::value::View::Stream(s), _)) => {
                        all.extend(s.groups.iter().map(|(name, g)| State {
                            db,
                            key: key.clone(),
                            group: name.clone(),
                            consumers: g.consumers.len(),
                            pending: g.pending.len(),
                            last: g.last,
                            behind: 0,
                        }));
                        !s.groups.is_empty()
                    }
                    _ => false,
                })
            });
        let (end, looked) = (end(), LOOKED.lock().unwrap());
        for s in &mut all[from..] {
            let p = looked.get(&(db, pattern.map(|p| p.to_vec()), s.last)).map_or(s.last, behind);
            s.behind = if p.max(s.last).seq >= end.seq { 0 } else { end.ms.saturating_sub(p.max(s.last).ms) };
        }
        if !there {
            gone.push((db, key));
        }
    }
    *STATES.lock().unwrap() = all;
    // A group that came meanwhile puts its key in again when somebody reads.
    KEYS.lock().unwrap().retain(|k| !gone.contains(k));
}

// ---- readers

/// Entries for one answer take at most so many bytes: there are fewer of them then, or an error when all were asked for.
const ROOM: usize = 8 << 20;
const HARD: usize = 64 << 20;
/// Windows that stay for others who read the same, and those that a reader gets before others have their turn.
const WINDOWS: usize = 8;
const TURNS: usize = 4;

/// What a command wants to read.
#[derive(Clone, PartialEq)]
pub struct Ask {
    pub db: u32,
    /// Only what is about keys that fit it.
    pub pattern: Option<Vec<u8>>,
    pub part: Part,
    pub most: usize,
    /// All of it, or an error.
    pub all: bool,
    /// When there is nothing, so many milliseconds may pass until something comes. 0: any number.
    pub wait: Option<u64>,
    /// It is for a group, which goes on to the place where the search ended, see `Found::to`.
    pub moves: bool,
}
#[derive(Clone, PartialEq)]
pub enum Part {
    /// Behind the first ID, up to the second one.
    On(Id, Id),
    /// Back from the second ID to the first one.
    Back(Id, Id),
    /// Those with these IDs, which are in order.
    These(Vec<Id>),
}
impl Ask {
    fn takes(&self, e: &Entry) -> bool {
        e.is_in(self.db) && self.pattern.as_ref().is_none_or(|p| e.fits(p))
    }
    /// Whether the answer to this one is good for `new`. Which entries somebody wants to have can depend on the time. A
    /// command looks at those that were searched for then.
    fn answers(&self, new: &Ask) -> bool {
        matches!((&self.part, &new.part), (Part::These(_), Part::These(_))) || self == new
    }
}
/// Entries as clients get them, in the order that was asked for.
#[derive(Default)]
pub struct Found {
    pub ids: Vec<Id>,
    pub b: Vec<u8>,
    /// Where each of them ends.
    pub ends: Vec<usize>,
    /// There is nothing up to here, and that is far. A group that stays where it was would lose its place once what is
    /// there now is gone, although nothing in it was for the group.
    pub to: Option<Id>,
}
impl Found {
    /// The entry with this ID, after a search for `These`. Empty: it is gone. None: nobody looked for it.
    pub fn get(&self, id: Id) -> Option<&[u8]> {
        let i = self.ids.binary_search(&id).ok()?;
        Some(&self.b[if i == 0 { 0 } else { self.ends[i - 1] }..self.ends[i]])
    }
}
type Answer = Res<Arc<Found>>;
/// The questions of a command that runs on the thread for readers, with the answers so far.
#[derive(Default)]
struct Turn {
    asks: Vec<(Ask, Option<Answer>)>,
    next: usize,
    /// The key does not stand for the stream any more.
    off: bool,
}
thread_local! {
    static TURN: RefCell<Option<Turn>> = const { RefCell::new(None) };
}
/// Whether a command means the stream of changes with this key, and which keys it wants then: `NAME:PATTERN` stands for
/// those that fit the pattern.
pub fn of(c: &Ctx, key: &[u8]) -> Option<Option<Vec<u8>>> {
    let sv = srv();
    let is = if !sv.feed.wanted(feed::STREAM) || c.me.flags & crate::client::state::PRIMARY != 0 || c.at == 0 {
        None
    } else {
        pattern_of(sv.config.text("change-stream").as_bytes(), key).map(|p| p.map(|p| p.to_vec()))
    };
    // Whoever waits for entries hears that they do not come any more.
    is.or_else(|| TURN.with_borrow_mut(|t| t.as_mut().map(|t| t.off = true)).map(|_| None))
}
/// What a key says behind the name of the stream. None: it does not mean the stream.
pub fn pattern_of<'a>(name: &[u8], key: &'a [u8]) -> Option<Option<&'a [u8]>> {
    match key.strip_prefix(name).filter(|_| !name.is_empty())? {
        [] => Some(None),
        [b':', pattern @ ..] => Some(Some(pattern)),
        _ => None,
    }
}
/// Whether the server removes this key when memory is full. The groups of the stream stay: without them their consumers
/// would begin anew and miss what came in between.
pub fn may_go(key: &[u8]) -> bool {
    let sv = srv();
    !sv.feed.wanted(feed::STREAM) || pattern_of(sv.config.text("change-stream").as_bytes(), key).is_none()
}
/// Refuses commands that change entries.
pub fn only_read(c: &Ctx, key: &[u8]) -> Res {
    match of(c, key) {
        None => Ok(()),
        Some(_) => Err("ERR the change stream is written by the server itself, clients can only read it".into()),
    }
}
/// The place that somebody wants to go on from. With a time that is far ahead nothing would come until then.
pub fn place(id: Id) -> Res<Id> {
    match id.ms > clock::now_ms().max(srv().feed.times.last()) + 60_000 {
        true => Err("ERR this ID is more than a minute ahead of the time of the server".into()),
        false => Ok(id),
    }
}
/// The name that the setting gives must not be that of other data. The groups of the stream may be there already.
pub fn is_free(t: &mut Thread) -> Result<(), String> {
    let (sv, name) = (srv(), srv().config.text("change-stream"));
    let k = sv.store.key(name.as_bytes());
    for n in (0..sv.store.dbs()).filter(|n| !name.is_empty() && sv.store.db_if(*n).is_some()) {
        let now = t.now;
        let free = exec::locked(t, n, &k, |_, db| match db.head(&sv.store, &k, now, true).map(|r| r.kind()) {
            None => true,
            Some(Kind::Stream) => db.read(&sv.store, &k, now, true, |v| match v {
                Some((densor_store::value::View::Stream(s), _)) => s.len() == 0,
                _ => true,
            }),
            _ => false,
        });
        if !free {
            return Err(format!("database {n} has other data in the key '{name}'"));
        }
    }
    Ok(())
}
/// Whoever may read NAME sees all changes. Who asks for `NAME:PATTERN` needs a right for all that the pattern can mean:
/// `~NAME:a?` allows to read the key `NAME:a*`, but not all keys that begin with an `a`.
pub fn allowed(c: &Ctx, a: exec::Args, key: &[u8], pattern: &Option<Vec<u8>>) -> Res {
    match pattern.is_none() || c.me.user.reads_all_like(c.cmd, a, c.me.db, key) {
        true => Ok(()),
        false => Err("NOPERM this user may not read all keys that fit the pattern".into()),
    }
}
/// The ID that everything from now on comes behind.
pub fn end() -> Id {
    let f = &srv().feed;
    Id { ms: f.times.last(), seq: f.position().saturating_sub(1) }
}
/// Finds entries for a command. None: the client has to wait, and the command runs again when they are there. It asks
/// the same then.
pub fn find(c: &mut Ctx, ask: Ask) -> Res<Option<Arc<Found>>> {
    if matches!(&ask.part, Part::These(l) if l.is_empty()) {
        return Ok(Some(Arc::default()));
    }
    let known = TURN.with_borrow_mut(|t| {
        let t = t.as_mut()?;
        if t.off {
            return Some(Some(Err("ERR the change stream was turned off".into())));
        }
        let i = t.next;
        t.next += 1;
        if let Some((a, Some(r))) = t.asks.get(i)
            && a.answers(&ask)
        {
            return Some(Some(r.clone()));
        }
        t.asks.truncate(i);
        t.asks.push((ask, None));
        Some(None)
    });
    match known {
        Some(Some(r)) => return r.map(Some),
        None if !c.may_block() => return Err("ERR a change stream cannot be read in a transaction or a script".into()),
        _ => {}
    }
    c.wait_for(&[], 0, Nil::Array, Why::Changes);
    Ok(None)
}

static NEW: Mutex<Vec<Arc<Waiter>>> = Mutex::new(vec![]);
static BELL: Bell = Bell::new();
/// Somebody waits for what comes next.
static WAITS: AtomicBool = AtomicBool::new(false);
/// How often something else changed that those who wait have to know.
static NEWS: AtomicU64 = AtomicU64::new(0);
/// All who wait run their commands again.
pub fn look_again() {
    NEWS.fetch_add(1, SeqCst);
    BELL.ring();
}
/// A client waits for its entries.
pub fn begin(w: &Arc<Waiter>) {
    static ONE: Once = Once::new();
    ONE.call_once(|| drop(memory::thread("changes", work)));
    NEW.lock().unwrap().push(w.clone());
    BELL.ring();
}
/// Readers see the stream up to here: nothing before it is ever taken back.
fn limit() -> u64 {
    let sv = srv();
    let mut at = sv.feed.done();
    if sv.group.on() {
        at = at.min(sv.group.safe());
    }
    // Before a new log has its base, clients get their replies without it too.
    if sv.log.whole() && sv.log.strict() {
        at = at.min(sv.log.synced());
    }
    at
}
fn work() {
    let mut t = Thread::new(srv().workers + helper::CHANGES);
    let (mut jobs, mut near, mut heard) = (Vec::<Job>::new(), Near::default(), 0);
    crate::crash::enter();
    loop {
        jobs.extend(NEW.lock().unwrap().drain(..).map(Job::new));
        let news = NEWS.load(SeqCst);
        if std::mem::replace(&mut heard, news) != news {
            // The stream can be another one, with other changes in the same places.
            near.0.clear();
        }
        jobs.iter_mut().for_each(|j| j.hear(news));
        let (limit_now, mut more) = (limit(), false);
        jobs.retain_mut(|j| match j.go(&mut t, &mut near, limit_now) {
            Go::Done => false,
            Go::More => {
                more = true;
                true
            }
            Go::Waits => true,
        });
        if more {
            continue;
        }
        let now = clock::mono_ms();
        let left = jobs.iter().filter_map(|j| j.until()).map(|u| u.saturating_sub(now)).min().unwrap_or(u64::MAX);
        let idle = jobs.is_empty();
        if idle {
            near.0.clear();
        }
        WAITS.store(!idle, SeqCst);
        // A place that a group or the disk confirms rings no bell.
        let most = Duration::from_millis(if idle { 3_600_000 } else { left.clamp(1, 50) });
        BELL.sleep(most, || {
            !NEW.lock().unwrap().is_empty() || !idle && (limit() > limit_now || NEWS.load(SeqCst) != news)
        });
    }
}
enum Go {
    Done,
    More,
    Waits,
}
/// A command that waits for entries.
struct Job {
    w: Arc<Waiter>,
    since: u64,
    asks: Vec<(Ask, Option<Answer>)>,
    search: Option<Search>,
    news: u64,
    /// The place that it wrote down in `LOOKED` last, and when.
    told: (u64, u64),
}
impl Job {
    fn new(w: Arc<Waiter>) -> Job {
        let news = NEWS.load(SeqCst);
        Job { w, since: clock::mono_ms(), asks: vec![], search: None, news, told: (0, 0) }
    }
    fn hear(&mut self, news: u64) {
        if std::mem::replace(&mut self.news, news) != news {
            self.asks.clear();
            self.search = None;
        }
    }
    /// When it stops to wait.
    fn until(&self) -> Option<u64> {
        let (ask, _) = self.asks.last()?;
        ask.wait.filter(|ms| *ms != 0).map(|ms| self.since.saturating_add(ms))
    }
    fn go(&mut self, t: &mut Thread, near: &mut Near, limit: u64) -> Go {
        for _ in 0..TURNS {
            // A connection that closes while its command runs here cannot end the wait itself.
            if self.w.over() || self.w.info.dead.load(SeqCst) && self.w.cancel() {
                return Go::Done;
            }
            let until = self.until();
            let Some((ask, answer @ None)) = self.asks.last_mut() else {
                // It asks for the first time, or has all answers.
                if !self.w.take() {
                    return Go::Done;
                }
                TURN.set(Some(Turn { asks: std::mem::take(&mut self.asks), next: 0, off: false }));
                let done = exec::serve_here(t, &self.w);
                self.asks = TURN.take().map_or(vec![], |t| t.asks);
                if done {
                    return Go::Done;
                }
                continue;
            };
            let s = self.search.get_or_insert_with(|| Search::new(ask));
            let r = s.step(ask, near, limit);
            if NEWS.load(SeqCst) != self.news {
                // The stream may have changed under it. It begins anew.
                return Go::More;
            }
            let r = match r {
                Ok(Next::More) => continue,
                Ok(Next::End) if s.found.ids.is_empty() && s.looked(ask, &mut self.told, self.news) => {
                    Ok(Arc::new(std::mem::take(&mut s.found)))
                }
                Ok(Next::End) if s.found.ids.is_empty() && ask.wait.is_some() => {
                    if until.is_none_or(|u| clock::mono_ms() < u) {
                        return Go::Waits;
                    }
                    Ok(Arc::default())
                }
                Ok(_) => Ok(Arc::new(std::mem::take(&mut s.found))),
                Err(e) => Err(e),
            };
            *answer = Some(r);
            self.search = None;
        }
        Go::More
    }
}
/// The last windows that somebody read, the one used last at the end.
#[derive(Default)]
struct Near(VecDeque<Arc<Window>>);
impl Near {
    fn get(&mut self, from: Point, limit: u64) -> Result<Option<Arc<Window>>, Lost> {
        if let Some(i) = self.0.iter().position(|w| w.from.at == from.at) {
            let w = self.0.remove(i).unwrap();
            self.0.push_back(w.clone());
            return Ok(Some(w));
        }
        let Some(w) = Window::load(from, limit)?.map(Arc::new) else { return Ok(None) };
        self.0.push_back(w.clone());
        // One command alone can be longer than all the room for them.
        while self.0.len() > 1 && (self.0.len() > WINDOWS || self.0.iter().map(|w| w.bytes()).sum::<usize>() > HARD) {
            self.0.pop_front();
        }
        Ok(Some(w))
    }
}
enum Next {
    More,
    /// It has everything that was asked for.
    Done,
    /// More may come.
    End,
}
struct Search {
    /// Where it goes on. None: it has not begun.
    at: Option<Point>,
    /// Backwards: everything from here on is done.
    before: Id,
    /// Backwards: what the section between two points has so far.
    part: Vec<(Id, Vec<u8>)>,
    found: Found,
}
impl Search {
    fn new(ask: &Ask) -> Search {
        let before = if let Part::Back(_, to) = ask.part { to.next().unwrap_or(Id::MAX) } else { Id::MAX };
        Search { at: None, before, part: vec![], found: Found::default() }
    }
    /// Writes down that there is nothing up to here. True: a group shall move on to this place.
    fn looked(&mut self, ask: &Ask, told: &mut (u64, u64), news: u64) -> bool {
        let (Part::On(from, Id::MAX), Some(p)) = (&ask.part, self.at) else { return false };
        let now = clock::mono_ms();
        if p.at != told.0 && now >= told.1 + 50 {
            *told = (p.at, now);
            let mut l = LOOKED.lock().unwrap();
            if l.len() >= MOST {
                l.clear();
            }
            // Whoever empties the list says before that there are news.
            if NEWS.load(SeqCst) == news {
                l.insert((ask.db, ask.pattern.clone(), *from), p);
            }
        }
        let far = p.at.saturating_sub(from.seq) > (size().max(memory()) / 16).min(AWAY);
        let far = ask.moves && far && behind(&p) > *from;
        self.found.to = far.then(|| behind(&p));
        far
    }
    fn step(&mut self, ask: &Ask, near: &mut Near, limit: u64) -> Res<Next> {
        let (from, to, back) = match &ask.part {
            Part::On(from, to) => (*from, *to, false),
            Part::Back(from, _) => (from.prev().unwrap_or(*from), self.before, true),
            Part::These(ids) => return self.these(ask, ids, near, limit),
        };
        let place = |p: &Point| Id { ms: p.ms, seq: p.at };
        let at = match self.at {
            Some(p) => p,
            None => {
                let start = if back { self.before.prev().unwrap_or_default() } else { from };
                let looking = srv().log.looks_back();
                match begin_where_it_ended(ask)
                    .map_or_else(|| begin_at(start, back || from == Id::ZERO), |p| Ok(Some(p)))?
                {
                    Some(p) => p,
                    None if looking => {
                        // Files from before the start are still being looked at.
                        std::thread::sleep(Duration::from_millis(1));
                        return Ok(Next::More);
                    }
                    None => return Ok(if back { Next::Done } else { Next::End }),
                }
            }
        };
        let first = *self.at.get_or_insert(at);
        let w = match near.get(first, limit) {
            Ok(w) => w,
            Err(Lost::Gone) => return Err(gone()),
            Err(Lost::Failed(e)) => return Err(Fail(format!("ERR the change stream cannot be read: {e}").into())),
        };
        let Some(w) = w else { return if back { self.turn_round(ask, from) } else { Ok(Next::End) } };
        let (mut full, mut past) = (false, false);
        for i in w.after(from)..w.len() {
            w.entries(i, |e| {
                past |= if back { e.id >= to } else { e.id > to };
                if past || full || e.id <= from || !ask.takes(e) {
                    return;
                }
                if back {
                    let mut b = vec![];
                    e.write(&mut b, ask.db);
                    self.part.push((e.id, b));
                } else {
                    e.write(&mut self.found.b, ask.db);
                    self.found.ids.push(e.id);
                    self.found.ends.push(self.found.b.len());
                    full = self.found.ids.len() >= ask.most || !ask.all && self.found.b.len() >= ROOM;
                }
            });
            if past || full {
                break;
            }
        }
        let size = self.found.b.len() + self.part.iter().map(|p| p.1.len()).sum::<usize>();
        if ask.all && size > HARD {
            return Err("ERR the answer is too long, ask for less with COUNT".into());
        }
        self.at = Some(w.to);
        match () {
            _ if back && (past || place(&w.to) >= to) => self.turn_round(ask, from),
            _ if past || full => Ok(Next::Done),
            _ => Ok(Next::More),
        }
    }
    /// Looks for the next ones of a list. Those that are gone get an entry without bytes.
    fn these(&mut self, ask: &Ask, ids: &[Id], near: &mut Near, limit: u64) -> Res<Next> {
        let left = &ids[self.found.ids.len()..];
        let Some(first) = left.first() else { return Ok(Next::Done) };
        let w = match self.at.map_or_else(|| begin_at(*first, false), |p| Ok(Some(p))) {
            Ok(Some(p)) => match near.get(p, limit) {
                Err(Lost::Failed(e)) => return Err(Fail(format!("ERR the change stream cannot be read: {e}").into())),
                w => w.ok().flatten(),
            },
            Ok(None) => {
                std::thread::sleep(Duration::from_millis(1));
                return Ok(Next::More);
            }
            Err(_) => None,
        };
        let end = w.as_ref().map_or(Id::ZERO, |w| Id { ms: w.to.ms, seq: w.to.at });
        // The next window can have it.
        self.at = w.as_ref().filter(|_| *first >= end).map(|w| w.to);
        if self.at.is_some() {
            return Ok(Next::More);
        }
        for (n, id) in left.iter().enumerate().take_while(|(n, id)| *n == 0 || **id < end) {
            if n > 0 && self.found.b.len() >= ROOM {
                break;
            }
            if let Some(w) = w.as_ref().filter(|w| w.len() > 0) {
                w.entries(w.after(*id), |e| {
                    if e.id == *id && ask.takes(e) {
                        e.write(&mut self.found.b, ask.db);
                    }
                });
            }
            self.found.ids.push(*id);
            self.found.ends.push(self.found.b.len());
        }
        Ok(if self.found.b.len() >= ROOM { Next::Done } else { Next::More })
    }
    /// Backwards: a section is read to its end. Its entries go out, the last one first, and the section before it is next.
    fn turn_round(&mut self, ask: &Ask, from: Id) -> Res<Next> {
        for (id, b) in self.part.drain(..).rev() {
            if self.found.ids.len() == ask.most || !ask.all && self.found.b.len() >= ROOM {
                break;
            }
            self.found.ids.push(id);
            self.found.b.extend_from_slice(&b);
            self.found.ends.push(self.found.b.len());
        }
        let done = self.found.ids.len() == ask.most || !ask.all && self.found.b.len() >= ROOM;
        self.at = None;
        let start = begin_at(self.before.prev().unwrap_or_default(), true)?;
        let Some(p) = start.filter(|_| !done) else { return Ok(Next::Done) };
        self.before = Id { ms: p.ms, seq: p.at };
        // Older files can still come to it, see `begin_at`.
        let looking = srv().log.looks_back();
        let first = oldest() >= p.at && !looking;
        Ok(if first || self.before <= from { Next::Done } else { Next::More })
    }
}
/// What was looked through for nothing: who asks for the changes of a database that fit a pattern and come behind an ID
/// finds none before this place. The list begins anew when it is long.
static LOOKED: Mutex<BTreeMap<(u32, Option<Vec<u8>>, Id), Point>> = Mutex::new(BTreeMap::new());
const MOST: usize = 1024;
/// A group goes on by itself after so many bytes without anything for it.
const AWAY: u64 = 4 << 20;
fn begin_where_it_ended(ask: &Ask) -> Option<Point> {
    let Part::On(from, Id::MAX) = ask.part else { return None };
    let p = LOOKED.lock().unwrap().get(&(ask.db, ask.pattern.clone(), from)).copied()?;
    (p.at >= oldest()).then_some(p)
}
/// The ID that everything from this place on comes behind.
fn behind(p: &Point) -> Id {
    Id { ms: p.ms, seq: p.at.saturating_sub(1) }
}
/// The last point that everything behind an ID follows. `any`: when the stream begins later, its beginning is meant.
/// The place where the search for what comes behind an ID begins. `any`: or the first one there is. None: that is not known
/// yet, because files from before the start are still being looked at.
fn begin_at(id: Id, any: bool) -> Res<Option<Point>> {
    // First this question: when the last file is through, everything that it has is in the list.
    let looking = srv().log.looks_back();
    let l = srv().feed.times.points();
    let oldest = oldest();
    let old = l.partition_point(|p| p.at < oldest);
    match l.partition_point(|p| (p.ms, p.at) <= (id.ms, id.seq)) {
        n if n > old => Ok(Some(l[n - 1])),
        _ if looking => Ok(None),
        _ if any => Ok(l.get(old).copied()),
        _ => {
            drop(l);
            Err(gone())
        }
    }
}
/// Somebody asks for changes that nobody has any more.
fn gone() -> Fail {
    let oldest = oldest();
    let first = srv().feed.times.points().iter().find(|p| p.at >= oldest).copied().unwrap_or_default();
    let id = format!("{}-{}", first.ms, first.at);
    Fail(
        format!(
            "ERR the change stream begins at {id}, what was before is gone. Read all data once and go on from there"
        )
        .into(),
    )
}
