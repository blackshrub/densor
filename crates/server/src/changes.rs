//! Change Stream: what changes in a database, as a stream that clients read like any other. It is the stream that the log
//! and the replicas get, so nothing is written twice: marks in it say the time, and files of the log that a newer base
//! replaced stay for readers, see `history.rs`.
use crate::entries::{Lost, Window};
use crate::exec::{self, Ctx, Fail, Nil, Res, Thread, Why};
use crate::feed::{Bell, Point};
use crate::interest::Waiter;
use crate::server::{helper, srv};
use crate::{clock, config, feed, memory, repl};
use densor_store::stream::Id;
use std::cell::RefCell;
use std::collections::VecDeque;
use std::sync::atomic::{AtomicBool, Ordering::*};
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
/// Readers can begin at this place. All other threads are stopped.
pub fn mark(me: usize) {
    let sv = srv();
    if sv.feed.wanted(feed::STREAM) {
        sv.feed.mark(me, clock::now_ms());
    }
}
pub fn head() -> Option<(&'static str, String)> {
    Some(srv().feed.times.last()).filter(|ms| *ms > 0).map(|ms| (HEAD, ms.to_string()))
}
pub fn read_head(k: &[u8], v: &[u8]) {
    if k == HEAD.as_bytes()
        && let Some(ms) = std::str::from_utf8(v).ok().and_then(|v| v.parse().ok())
    {
        srv().feed.times.heard(ms);
    }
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
        let oldest = oldest();
        let mut l = srv().feed.times.points();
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
}
#[derive(Clone, Copy, PartialEq)]
pub enum Part {
    /// Behind the first ID, up to the second one.
    On(Id, Id),
    /// Back from the second ID to the first one.
    Back(Id, Id),
}
/// Entries as clients get them, in the order that was asked for.
#[derive(Default)]
pub struct Found {
    pub ids: Vec<Id>,
    pub b: Vec<u8>,
    /// Where each of them ends.
    pub ends: Vec<usize>,
}
type Answer = Res<Arc<Found>>;
/// The questions of a command that runs on the thread for readers, with the answers so far.
#[derive(Default)]
struct Turn {
    asks: Vec<(Ask, Option<Answer>)>,
    next: usize,
}
thread_local! {
    static TURN: RefCell<Option<Turn>> = const { RefCell::new(None) };
}
/// Whether a command means the stream of changes with this key, and which keys it wants then: `NAME:PATTERN` stands for
/// those that fit the pattern.
pub fn of(c: &Ctx, key: &[u8]) -> Option<Option<Vec<u8>>> {
    let sv = srv();
    if !sv.feed.wanted(feed::STREAM) || c.me.flags & crate::client::state::PRIMARY != 0 || c.at == 0 {
        return None;
    }
    let name = sv.config.text("change-stream");
    match key.strip_prefix(name.as_bytes())? {
        [] => Some(None),
        [b':', pattern @ ..] => Some(Some(pattern.to_vec())),
        _ => None,
    }
}
/// Who asks for some keys sees their names, so a user with a limit on keys may only ask for all that NAME stands for.
pub fn allowed(c: &Ctx, a: exec::Args, pattern: &Option<Vec<u8>>) -> Res {
    match pattern.is_none() || c.me.user.reads_all_keys(c.cmd, a, c.me.db) {
        true => Ok(()),
        false => Err("NOPERM a part of the change stream needs a user who may read all keys".into()),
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
    let known = TURN.with_borrow_mut(|t| {
        let t = t.as_mut()?;
        let i = t.next;
        t.next += 1;
        if let Some((a, Some(r))) = t.asks.get(i)
            && *a == ask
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
    let (mut jobs, mut near) = (Vec::<Job>::new(), Near::default());
    crate::crash::enter();
    loop {
        jobs.extend(NEW.lock().unwrap().drain(..).map(Job::new));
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
        BELL.sleep(most, || !NEW.lock().unwrap().is_empty() || !idle && limit() > limit_now);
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
}
impl Job {
    fn new(w: Arc<Waiter>) -> Job {
        Job { w, since: clock::mono_ms(), asks: vec![], search: None }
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
                TURN.set(Some(Turn { asks: std::mem::take(&mut self.asks), next: 0 }));
                let done = exec::serve_here(t, &self.w);
                self.asks = TURN.take().map_or(vec![], |t| t.asks);
                if done {
                    return Go::Done;
                }
                continue;
            };
            let s = self.search.get_or_insert_with(|| Search::new(ask));
            let r = match s.step(ask, near, limit) {
                Ok(Next::More) => continue,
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
        if self.0.len() == WINDOWS {
            self.0.pop_front();
        }
        self.0.push_back(w.clone());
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
    fn step(&mut self, ask: &Ask, near: &mut Near, limit: u64) -> Res<Next> {
        let (from, to, back) = match ask.part {
            Part::On(from, to) => (from, to, false),
            Part::Back(from, _) => (from.prev().unwrap_or(from), self.before, true),
        };
        let place = |p: &Point| Id { ms: p.ms, seq: p.at };
        let at = match self.at {
            Some(p) => p,
            None => {
                let start = if back { self.before.prev().unwrap_or_default() } else { from };
                match begin_at(start, back || from == Id::ZERO)? {
                    Some(p) => p,
                    None if srv().log.looks_back() => {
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
                let fits = (e.db == ask.db || e.db == feed::UNKNOWN) && ask.pattern.as_ref().is_none_or(|p| e.fits(p));
                if past || full || e.id <= from || !fits {
                    return;
                }
                if back {
                    let mut b = vec![];
                    e.write(&mut b);
                    self.part.push((e.id, b));
                } else {
                    e.write(&mut self.found.b);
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
        let first = oldest() >= p.at;
        Ok(if first || self.before <= from { Next::Done } else { Next::More })
    }
}
/// The last point that everything behind an ID follows. `any`: when the stream begins later, its beginning is meant.
fn begin_at(id: Id, any: bool) -> Res<Option<Point>> {
    let oldest = oldest();
    let l = srv().feed.times.points();
    let old = l.partition_point(|p| p.at < oldest);
    match l.partition_point(|p| (p.ms, p.at) <= (id.ms, id.seq)) {
        n if n > old => Ok(Some(l[n - 1])),
        _ if any => Ok(l.get(old).copied()),
        _ if srv().log.looks_back() => Ok(None),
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
