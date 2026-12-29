//! The log on disk. Changes are in a file before the replies to them go out, so a crash of the server loses nothing
//! that was answered.
//!
//! The files are those of Redis 7 and Valkey: a base with all data of one moment, files with the changes after it, and
//! a list of both. Who has replies that wait writes for everybody. One thread makes sure that the disk keeps it.
use crate::exec::{Ctx, Res, Thread};
use crate::feed::{self, Alone, Bell, Reader};
use crate::history::{self, Pieces};
use crate::manifest::{Manifest, Place};
use crate::replay::{self, Checksum, End, Runner};
use crate::save::STOPPED;
use crate::server::{Server, gate, helper, srv};
use crate::{changes, clock, config, files, latency, log, memory, repl, rewrite, save, script, text};
use std::collections::VecDeque;
use std::fs::{self, File, OpenOptions};
use std::io::{Error, Read};
use std::ops::{Deref, DerefMut};
use std::os::unix::fs::FileExt;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicU8, AtomicU64, Ordering::*, fence};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Duration;

const OFF: u8 = 0;
/// The log was switched on while the server runs, and its first base is not there yet.
const WAIT: u8 = 1;
const ON: u8 = 2;
/// Changes that may wait in memory before threads stop to help.
const FAR: u64 = 64 << 20;
/// Microseconds to wait before each write, for tests.
pub static FLUSH_SLEEP: AtomicU64 = AtomicU64::new(0);
/// The same before the disk is asked to have everything.
pub static SYNC_SLEEP: AtomicU64 = AtomicU64::new(0);

/// A file that gets changes.
struct Out {
    name: String,
    file: Arc<File>,
    size: u64,
    /// The database that the first changes are for. They do not say it when they come from another server.
    db: Option<usize>,
    sum: Checksum,
    /// A short checksum write has to finish before any more data can go here.
    retry_sum: bool,
}
/// The files that get changes.
#[derive(Default)]
struct Files {
    out: Option<Out>,
    /// Files that take over at some place of the stream.
    next: VecDeque<(u64, Out)>,
    /// Places of the stream from where on the history has this name. The file says so there.
    notes: VecDeque<(u64, String)>,
    /// Files that are full and may not be on disk yet.
    old: Vec<Arc<File>>,
    /// Which file has which part of the stream.
    pieces: Pieces,
    reader: Option<Arc<Reader>>,
    /// The time of the last note about it.
    second: u64,
}
/// The files, for one thread at a time. A worker that does not get them goes on with other work, and whoever has them calls
/// it afterwards. So nobody works on the disk meanwhile, except for adding changes.
struct Held<'a>(Option<MutexGuard<'a, Files>>, &'a Log);
impl Deref for Held<'_> {
    type Target = Files;
    fn deref(&self) -> &Files {
        self.0.as_ref().unwrap()
    }
}
impl DerefMut for Held<'_> {
    fn deref_mut(&mut self) -> &mut Files {
        self.0.as_mut().unwrap()
    }
}
impl Drop for Held<'_> {
    fn drop(&mut self) {
        self.0 = None;
        // Where replies wait for the disk, its thread calls.
        if !self.1.strict() {
            self.1.call();
        }
    }
}
pub struct Log {
    state: AtomicU8,
    /// Replies wait until the disk has the changes.
    always: AtomicBool,
    files: Mutex<Files>,
    /// Where all files are, and the list of them. Taken before `files`.
    list: Mutex<(Place, Manifest)>,
    /// Replies to changes before this place may go out. All of them, when there is no log.
    safe: Alone<AtomicU64>,
    /// Workers with replies that wait.
    waits: Alone<[AtomicU64; 4]>,
    /// The file has the changes before this place, and the disk those before the other one.
    written: Alone<AtomicU64>,
    synced: AtomicU64,
    /// Somebody waits until the disk has the changes before this place.
    asked: AtomicU64,
    /// The first base is there, and the work that made it is about to end.
    young: AtomicBool,
    bell: Bell,
    thread: AtomicBool,
    /// The rewrite that runs shall end.
    stop: AtomicBool,
    pub scheduled: AtomicBool,
    /// The server ends: no rewrite begins any more.
    ends: AtomicBool,
    error: Mutex<Option<String>>,
    failing: AtomicBool,
    /// The system lost something that was written. Only new files help.
    broken: AtomicBool,
    size: AtomicU64,
    base_size: AtomicU64,
    /// What INFO tells about rewrites.
    took: AtomicI64,
    since: AtomicU64,
    count: AtomicU64,
    failed: AtomicBool,
    failures: AtomicU64,
    delayed: AtomicU64,
    /// Minutes of the last pause after failures, and its end.
    pause: Mutex<(u64, u64)>,
}
impl Default for Log {
    fn default() -> Log {
        Log {
            state: AtomicU8::new(OFF),
            always: Default::default(),
            files: Default::default(),
            list: Default::default(),
            safe: Alone(AtomicU64::new(u64::MAX)),
            waits: Default::default(),
            written: Default::default(),
            synced: Default::default(),
            asked: Default::default(),
            young: Default::default(),
            bell: Default::default(),
            thread: Default::default(),
            stop: Default::default(),
            scheduled: Default::default(),
            ends: Default::default(),
            error: Default::default(),
            failing: Default::default(),
            broken: Default::default(),
            size: Default::default(),
            base_size: Default::default(),
            took: AtomicI64::new(-1),
            since: Default::default(),
            count: Default::default(),
            failed: Default::default(),
            failures: Default::default(),
            delayed: Default::default(),
            pause: Default::default(),
        }
    }
}
impl Files {
    /// Files take over whose place has come.
    fn turn(&mut self, written: u64) {
        while self.next.front().is_some_and(|n| n.0 <= written) {
            let (at, new) = self.next.pop_front().unwrap();
            let old = self.begin(at, new);
            self.old.extend(old);
        }
    }
    /// This file gets the changes from here on. Returns the one before.
    fn begin(&mut self, at: u64, new: Out) -> Option<Arc<File>> {
        self.pieces.begin(&new.name, &new.file, at, new.size);
        self.second = 0;
        self.out.replace(new).map(|o| o.file)
    }
    fn close(&mut self) {
        (self.out, self.old) = (None, vec![]);
        self.pieces.clear();
        self.next.clear();
        self.notes.clear();
        if let Some(r) = self.reader.take() {
            srv().feed.end_reader(&r);
        }
    }
}
fn create(p: &Place, name: &str) -> Result<Out, String> {
    let file = OpenOptions::new().read(true).write(true).create(true).truncate(true).open(p.file(name));
    let file = file.map_err(|e| format!("Can't open the append-only file {name}: {}", text::os(&e)))?;
    Ok(Out { name: name.into(), file: Arc::new(file), size: 0, db: None, sum: Checksum::default(), retry_sum: false })
}
/// What the file says about the changes behind this place: the name of their history, when others may ask for it, the
/// leaders of a group that wrote it, and who has the data now if it went back.
fn history(at: u64) -> Option<(u64, String)> {
    let sv = srv();
    let id = if repl::is_named() { repl::Past::line(&sv.repl.names.lock().unwrap().id, at) } else { String::new() };
    Some((at, id + &sv.group.line() + &crate::mirror::line() + &changes::line())).filter(|n| !n.1.is_empty())
}

impl Log {
    #[inline(always)]
    fn state(&self) -> u8 {
        self.state.load(SeqCst)
    }
    pub fn on(&self) -> bool {
        self.state() != OFF
    }
    /// It is on and has its base, so that everything is on the disk that was flushed.
    pub fn whole(&self) -> bool {
        self.state() == ON && !self.young.load(SeqCst)
    }
    /// Replies to changes before this place may go out. Only a whole log can confirm persistence.
    #[inline(always)]
    pub fn safe(&self) -> u64 {
        self.safe.0.load(SeqCst)
    }
    /// Replies wait for the disk, not only for the file.
    #[inline(always)]
    pub fn strict(&self) -> bool {
        self.always.load(Relaxed)
    }
    /// Only a published base and its increments can be used to recover changes.
    pub fn synced(&self) -> u64 {
        if self.whole() { self.flushed() } else { 0 }
    }
    /// Temporary files also need to be flushed while the first base is being made.
    fn flushed(&self) -> u64 {
        self.synced.load(SeqCst)
    }
    /// Changes in memory that are not in the file yet.
    pub fn bytes(&self) -> u64 {
        if self.safe() == u64::MAX { 0 } else { srv().feed.position().saturating_sub(self.written.0.load(Relaxed)) }
    }
    pub fn disk_error(&self) -> Option<String> {
        if self.failing.load(Relaxed) { self.error.lock().unwrap().clone() } else { None }
    }
    /// Reads the settings again.
    pub fn adjust(&self) {
        let always = config::APPEND_SYNC.get() == config::ALWAYS;
        srv().hides.store(always || srv().group.on(), SeqCst);
        if self.always.swap(always, SeqCst) != always {
            // Whoever writes right now still follows the old rule.
            drop(self.files.lock().unwrap());
            self.bell.ring();
            self.call();
        }
    }

    // ---- writing

    fn hold(&self) -> Held<'_> {
        Held(Some(self.files.lock().unwrap()), self)
    }
    /// A worker has replies that wait for changes before `at`. Writes them now, unless another thread is at it: that one
    /// calls who waits when it is done.
    pub fn hurry(&self, worker: usize, at: u64) {
        self.wait(worker);
        if self.strict() {
            self.asked.fetch_max(at, SeqCst);
            self.bell.ring();
            // Throttle a slow disk. During activation a previous save can still hold up the first file.
            // There is nothing to flush then, and a worker waiting here can keep the save from finishing.
            while srv().feed.position().saturating_sub(self.flushed()) > 4 * FAR
                && self.strict()
                && self.safe() != u64::MAX
            {
                std::thread::sleep(Duration::from_millis(1));
            }
            return;
        }
        // The disk thread retries a failed write. Workers keep serving other clients.
        if self.safe() >= at || self.failing.load(Relaxed) {
            return;
        }
        let far = self.bytes() > FAR;
        let f = if far { Some(self.hold()) } else { self.files.try_lock().ok().map(|f| Held(Some(f), self)) };
        if let Some(mut f) = f {
            self.write(&mut f, at);
            self.waits.0[worker / 64].fetch_and(!(1 << (worker % 64)), SeqCst);
        }
    }
    /// The history has another name from this place on. All other threads are stopped.
    pub fn note(&self, at: u64) {
        if self.on() {
            let mut f = self.hold();
            if f.out.is_some() && f.notes.back().is_none_or(|n| n.0 != at) {
                f.notes.extend(history(at));
            }
        }
    }
    /// The worker wants to be called when more replies may go out. It has to look again after this.
    pub fn wait(&self, worker: usize) {
        self.waits.0[worker / 64].fetch_or(1 << (worker % 64), SeqCst);
        fence(SeqCst);
    }
    /// Changes came from another server. `rest`: no more of them are here. What that server hears to be here shall
    /// survive the end of this process, so the file gets it first.
    pub fn keep_up(&self, rest: bool) {
        let at = srv().feed.position();
        if self.strict() {
            self.sync_soon(at);
        } else if self.safe() < at && (rest || self.bytes() > FAR) {
            self.write(&mut self.hold(), at);
        }
    }
    /// Somebody waits until the disk has everything before a place. It does not wait for the next second then. Only
    /// with `appendfsync no` that is left to the system.
    pub fn sync_soon(&self, at: u64) {
        if config::APPEND_SYNC.get() != config::NEVER {
            self.asked.fetch_max(at, SeqCst);
            self.bell.ring();
        }
    }
    /// Rewrites so far, for INFO.
    pub fn rewrites(&self) -> u64 {
        self.count.load(Relaxed)
    }
    /// Lets workers look again whose replies wait.
    pub fn call(&self) {
        fence(SeqCst);
        for (i, w) in self.waits.0.iter().enumerate().filter(|w| w.1.load(Relaxed) != 0) {
            let mut w = w.swap(0, SeqCst);
            while w != 0 {
                srv().mail[i * 64 + w.trailing_zeros() as usize].call();
                w &= w - 1;
            }
        }
    }
    /// Writes the changes before `at`, and those after it that are there.
    fn write(&self, f: &mut Files, at: u64) {
        self.write_to(f, at, false);
    }
    fn write_to(&self, f: &mut Files, at: u64, seal: bool) {
        if f.out.is_none() {
            return;
        }
        let to = srv().feed.wait_for(at);
        if to > self.written.0.load(Relaxed)
            || f.notes.front().is_some_and(|n| n.0 <= to)
            || f.next.front().is_some_and(|n| n.0 <= to)
            || f.out.as_ref().is_some_and(|o| o.retry_sum || seal && o.sum.bytes != 0)
        {
            let start = clock::ticks();
            match self.put(f, to, seal) {
                Ok(()) if self.failing.load(Relaxed) && !self.broken.load(Relaxed) => {
                    log::warn("AOF write error looks solved. The server can write again.");
                    self.solved();
                }
                Ok(()) => {}
                Err(e) => self.fail("Error writing to the AOF file", &e),
            }
            latency::since("aof-write", start);
        }
        let written = self.written.0.load(Relaxed);
        // After a short write, replies for the missing bytes wait for the retry.
        if !self.always.load(SeqCst) {
            self.safe.0.store(written, SeqCst);
        }
    }
    /// An annotation in the file only. No byte of it counts towards the replication offset.
    fn seal(&self, f: &mut Files, at: u64) -> Result<(), Error> {
        debug_assert_eq!(at, self.written.0.load(Relaxed));
        let Some(out) = f.out.as_mut().filter(|o| o.sum.bytes != 0) else { return Ok(()) };
        let note = format!("#SUM:{:016x}\r\n", out.sum.crc);
        out.retry_sum = true;
        out.file.write_all_at(note.as_bytes(), out.size)?;
        out.retry_sum = false;
        out.size += note.len() as u64;
        self.size.fetch_add(note.len() as u64, Relaxed);
        out.sum = Checksum::default();
        // Readers of the file step over the line.
        f.pieces.seam(at, out.size);
        Ok(())
    }
    fn put(&self, f: &mut Files, to: u64, seal: bool) -> Result<(), Error> {
        let sv = srv();
        let sleep = FLUSH_SLEEP.load(Relaxed);
        if sleep != 0 {
            std::thread::sleep(Duration::from_micros(sleep));
        }
        let first = self.written.0.load(Relaxed);
        let mut from = first;
        loop {
            if f.next.front().is_some_and(|n| n.0 <= from) || f.out.as_ref().is_some_and(|o| o.retry_sum) {
                self.seal(f, from)?;
                f.turn(from);
            }
            self.head(f, from)?;
            if from >= to {
                if seal || f.out.as_ref().is_some_and(|o| o.sum.bytes >= 64 << 10) {
                    self.seal(f, from)?;
                }
                break;
            }
            let end = f.next.front().map_or(to, |n| n.0.min(to));
            let end = f.notes.front().map_or(end, |n| n.0.min(end));
            let Some(out) = &mut f.out else { break };
            let (mut size, mut sum, now) = (out.size, out.sum, clock::now_ms() / 1000);
            let timed = f.second != now && sv.config.on("aof-timestamp-enabled");
            if timed {
                let note = format!("#TS:{now}\r\n");
                out.file.write_all_at(note.as_bytes(), size)?;
                sum.add(note.as_bytes());
                size += note.len() as u64;
            }
            let start = size;
            for p in sv.feed.pieces(from, end) {
                out.file.write_all_at(p, size)?;
                sum.add(p);
                size += p.len() as u64;
            }
            // Only now, because a part that failed is written again as a whole.
            f.second = now;
            self.size.fetch_add(size - out.size, Relaxed);
            out.size = size;
            out.sum = sum;
            if timed {
                f.pieces.seam(from, start);
            }
            self.written.0.store(end, SeqCst);
            if let Some(r) = &f.reader {
                r.go_to(end);
            }
            from = end;
        }
        if first >> 20 != to >> 20 {
            sv.feed.trim();
        }
        Ok(())
    }
    /// What the file has to say about the changes that follow: their database, and their place in the history.
    fn head(&self, f: &mut Files, from: u64) -> Result<(), Error> {
        let due = f.notes.iter().take_while(|n| n.0 <= from).count();
        let Some(out) = f.out.as_mut().filter(|o| due > 0 || o.db.is_some()) else { return Ok(()) };
        let mut b = out.db.map_or(vec![], |db| feed::select(db as u32));
        // Notes about places that were never written tell nothing any more.
        for (_, note) in f.notes.iter().take(due).filter(|n| n.0 == from) {
            b.extend_from_slice(note.as_bytes());
        }
        out.file.write_all_at(&b, out.size)?;
        out.size += b.len() as u64;
        out.sum.add(&b);
        self.size.fetch_add(b.len() as u64, Relaxed);
        out.db = None;
        f.pieces.seam(from, out.size);
        f.notes.drain(..due);
        Ok(())
    }
    #[cold]
    fn fail(&self, what: &str, e: &Error) {
        static TOLD: AtomicU64 = AtomicU64::new(0);
        let (now, e) = (clock::mono_ms(), text::os(e));
        if !self.failing.swap(true, SeqCst) || now > TOLD.load(Relaxed) + 30_000 {
            TOLD.store(now, Relaxed);
            log::warn(&format!("{what}: {e}"));
        }
        *self.error.lock().unwrap() = Some(e);
        if self.always.load(SeqCst) {
            log::warn("Can't recover from AOF write error when the AOF fsync policy is 'always'. Exiting...");
            std::process::exit(1);
        }
        srv().look_at_disk();
    }
    fn solved(&self) {
        *self.error.lock().unwrap() = None;
        self.failing.store(false, SeqCst);
        srv().look_at_disk();
    }
    /// Writes what is there, and waits until the disk has it.
    fn flush(&self, periodic: bool) {
        let (files, to) = {
            let mut f = self.hold();
            self.write_to(&mut f, srv().feed.position(), periodic);
            let mut l = std::mem::take(&mut f.old);
            l.extend(f.out.as_ref().map(|o| o.file.clone()));
            (l, self.written.0.load(SeqCst))
        };
        let strict = self.always.load(SeqCst);
        // What the disk has is not known while one of these holds.
        let wanted = strict || config::APPEND_SYNC.get() != config::NEVER || self.owes();
        let skip = !wanted || self.broken.load(Relaxed) || (config::FSYNC_REWRITE.on() && srv().save.busy());
        if to > self.flushed() && !skip {
            let start = clock::ticks();
            std::thread::sleep(Duration::from_micros(SYNC_SLEEP.load(Relaxed)));
            match files.iter().try_for_each(|f| f.sync_data()) {
                Ok(()) => {
                    self.synced.fetch_max(to, SeqCst);
                    if self.whole() {
                        repl::serve_waiters();
                        srv().link.synced(to);
                    }
                }
                Err(e) => {
                    self.broken.store(true, SeqCst);
                    self.fail("Can't persist AOF for fsync error", &e);
                    self.scheduled.store(true, SeqCst);
                }
            }
            let took = clock::to_us(clock::ticks().wrapping_sub(start));
            self.delayed.fetch_add((took > 2_000_000) as u64, Relaxed);
            latency::since(if strict { "aof-fsync-always" } else { "aof-fsync" }, start);
        }
        if strict {
            let f = self.hold();
            if f.out.is_some() {
                self.safe.0.fetch_max(to, SeqCst);
            }
        }
        self.call();
    }
    /// Somebody waits for the disk. What was asked for in an earlier history does not count.
    fn owes(&self) -> bool {
        self.safe() != u64::MAX && self.asked.load(SeqCst).min(srv().feed.position()) > self.flushed()
    }
    /// The thread that cares for the disk.
    fn run(&self) {
        let mut next = 0;
        let waits = || self.owes();
        loop {
            if !self.on() {
                self.bell.sleep(Duration::from_secs(1), || self.on());
                continue;
            }
            let now = clock::mono_ms();
            if waits() || now >= next {
                let periodic = now >= next;
                if periodic {
                    next = now + 1000;
                }
                let before = self.flushed();
                self.flush(periodic);
                if waits() && self.flushed() == before {
                    // The disk takes nothing right now.
                    std::thread::sleep(Duration::from_millis(10));
                }
            } else {
                self.bell.sleep(Duration::from_millis(next - now), waits);
            }
        }
    }
    fn begin_thread(&'static self) {
        if !self.thread.swap(true, SeqCst) {
            memory::thread("log", || self.run());
        }
    }
    /// Brings everything to the disk, for the end of the server. False when the log does not have all data then.
    pub fn close(&self) -> bool {
        if !self.on() {
            return false;
        }
        log::note("Calling fsync() on the AOF file.");
        let mut f = self.hold();
        let end = srv().feed.position();
        self.write_to(&mut f, end, true);
        let mut fine = true;
        for x in f.old.iter().chain(f.out.as_ref().map(|o| &o.file)) {
            if let Err(e) = x.sync_all() {
                log::warn(&format!("Fail to fsync the AOF file: {}.", text::os(&e)));
                fine = false;
            }
        }
        fine && self.whole() && self.written.0.load(SeqCst) >= end && !self.failing.load(SeqCst)
    }

    // ---- making it short again

    pub fn rewriting(&self) -> bool {
        srv().save.job() == save::REWRITE
    }
    /// The end of the server would lose the data that a first base does not hold yet.
    pub fn unborn(&self) -> bool {
        self.state() == WAIT && self.rewriting()
    }
    /// Ends the rewrite that runs, and waits for that.
    pub fn stop_rewrite(&self) {
        // Without its first base the log would begin the next one at once.
        self.ends.store(true, SeqCst);
        while self.rewriting() {
            self.stop.store(true, SeqCst);
            std::thread::sleep(Duration::from_micros(200));
        }
    }
    /// The server does not end after all.
    pub fn go_on(&self) {
        self.ends.store(false, SeqCst);
    }
    /// Starts a rewrite. False when one runs, or a save.
    fn rewrite_now(&'static self) -> bool {
        let sv = srv();
        if !sv.save.begin(save::REWRITE) {
            return false;
        }
        if self.ends.load(SeqCst) {
            sv.save.end();
            return false;
        }
        self.scheduled.store(false, SeqCst);
        self.stop.store(false, SeqCst);
        log::note("Background append only file rewriting started");
        let mut rdb = sv.config.on("aof-use-rdb-preamble");
        memory::thread("rewrite", move || {
            loop {
                let start = clock::mono_ms();
                self.since.store(clock::now_ms(), Relaxed);
                let r = self.rewrite(sv.workers + helper::SAVE, rdb);
                self.took.store(((clock::mono_ms() - start) / 1000) as i64, Relaxed);
                self.count.fetch_add(1, Relaxed);
                match &r {
                    Ok(()) => {
                        log::note("Background AOF rewrite finished successfully");
                        self.failures.store(0, SeqCst);
                    }
                    Err(e) if e == STOPPED => log::warn("Background AOF rewrite terminated by signal 10"),
                    Err(e) => {
                        log::warn(&format!("Background AOF rewrite terminated with error: {e}"));
                        self.failures.fetch_add(1, SeqCst);
                    }
                }
                if r.as_ref().map_or_else(|e| e != STOPPED, |_| true) {
                    self.failed.store(r.is_err(), SeqCst);
                }
                if r.is_err() && self.state() == WAIT {
                    self.scheduled.store(true, SeqCst);
                }
                // Somebody switched the log on again meanwhile: the next one starts before anybody sees a pause.
                let again = self.stop.swap(false, SeqCst) && self.scheduled.load(SeqCst);
                if !again || self.ends.load(SeqCst) {
                    break;
                }
                self.scheduled.store(false, SeqCst);
                rdb = sv.config.on("aof-use-rdb-preamble");
            }
            sv.save.end();
            if self.young.swap(false, SeqCst) {
                repl::serve_waiters();
                sv.link.synced(self.synced());
            }
        });
        true
    }
    fn rewrite(&self, me: usize, rdb: bool) -> Result<(), String> {
        let sv = srv();
        let state = self.state();
        let mut new = self.next_file(state)?;
        let mut moment = || {
            let at = sv.feed.position();
            let mut f = self.hold();
            if self.state() == state
                && !self.stop.load(SeqCst)
                && let Some(mut new) = new.take()
            {
                new.db = sv.feed.wanted(feed::RAW).then(|| sv.link.db());
                f.notes.extend(history(at));
                if state == WAIT {
                    // The changes from here on are in the log. All others are in the base.
                    sv.feed.name_db();
                    f.reader = sv.feed.reader(Some(at));
                    f.begin(at, new);
                    [&self.written.0, &self.synced, &self.safe.0].iter().for_each(|x| x.store(at, SeqCst));
                } else {
                    sv.feed.name_db();
                    f.next.push_back((at, new));
                }
            }
            // `look_back` holds the points first and then the files.
            drop(f);
            // Clients that read the changes can begin with this file when the ones before it are gone.
            changes::mark(me);
            let mut head = repl::file_head(at);
            head.push(("aof-base", "1".into()));
            (at, script::libraries(), head)
        };
        let start = clock::ticks();
        let (snap, (at, libs, head)) = sv.store.snapshot(me, &mut moment).ok_or("another snapshot is running")?;
        latency::since("fork", start);
        let pid = std::process::id();
        let part = PathBuf::from(format!("temp-rewriteaof-{pid}.aof"));
        let tmp = PathBuf::from(format!("temp-rewriteaof-bg-{pid}.aof"));
        let r = save::replace(&tmp, &part, |f| match rdb {
            true => {
                let to = save::To::File(f);
                save::write_snapshot(&snap, &head, &libs, &self.stop, save::options(), save::helpers(), to)
            }
            false => rewrite::write(&snap, &libs, &self.stop, f),
        });
        sv.store.end_snapshot(me, snap);
        let r = r.and_then(|()| {
            log::note("Background AOF rewrite terminated with success");
            self.put_in_place(state, at, &tmp, rdb)
        });
        if r.is_err() {
            let _ = files::remove(&tmp);
            if state == WAIT {
                self.abandon(me);
            }
        }
        r
    }
    /// The file for the changes that a new base does not hold. It is in the list before it gets the first one.
    fn next_file(&self, state: u8) -> Result<Option<Out>, String> {
        let (p, list) = &mut *self.list.lock().unwrap();
        p.make()?;
        if state != ON {
            list.check_files(p)?;
        }
        Ok(match state {
            OFF => None,
            WAIT => {
                let name = p.temp_incr();
                log::note(&format!("Creating AOF incr file {name} on background rewrite"));
                Some(create(p, &name)?)
            }
            _ => {
                let mut l = list.clone();
                let name = l.new_incr(p);
                let out = create(p, &name)?;
                l.save(p)?;
                *list = l;
                log::note(&format!("Creating AOF incr file {name} on background rewrite"));
                Some(out)
            }
        })
    }
    /// The base in `tmp` holds all changes before `at`.
    fn put_in_place(&self, state: u8, at: u64, tmp: &PathBuf, rdb: bool) -> Result<(), String> {
        let mut held = self.list.lock().unwrap();
        let (p, list) = &mut *held;
        let on = {
            let mut f = self.hold();
            if self.stop.load(SeqCst) {
                return Err(STOPPED.into());
            }
            if f.out.is_some() {
                self.write(&mut f, at);
                if self.written.0.load(SeqCst) < at {
                    // Until the new base is published the old log still needs these bytes.
                    return Err("Could not finish writing the previous AOF file".into());
                }
            }
            f.out.is_some()
        };
        let mut l = list.clone();
        let mut made: Vec<PathBuf> = vec![];
        let mut name = |from: PathBuf, to: &str, what: &str| {
            let old = from.file_name().unwrap().display().to_string();
            let start = clock::ticks();
            fs::rename(&from, p.file(to)).map_err(|e| {
                format!("Error trying to rename the temporary AOF {what} file {old} into {to}: {}", text::os(&e))
            })?;
            latency::since("aof-rename", start);
            made.push(p.file(to));
            log::note(&format!("Successfully renamed the temporary AOF {what} file {old} into {to}"));
            Ok::<_, String>(())
        };
        let mut all = || {
            let base = l.new_base(p, rdb);
            name(tmp.clone(), &base, "base")?;
            if state == WAIT {
                let incr = l.new_incr(p);
                name(p.file(&p.temp_incr()), &incr, "incr")?;
                self.hold().pieces.rename(&incr);
            }
            l.retire(on);
            l.save(p)
        };
        if let Err(e) = all() {
            made.iter().for_each(|m| drop(files::remove(m)));
            return Err(e);
        }
        *list = l;
        let base = list.base.as_ref().and_then(|b| fs::metadata(p.file(&b.name)).ok()).map_or(0, |m| m.len());
        drop(held);
        let old = {
            let mut f = self.hold();
            // It may have been switched off meanwhile.
            if on == f.out.is_some() {
                let now = f.out.as_ref().map_or(0, |o| o.size);
                self.size.store(base + now, SeqCst);
                self.base_size.store(base + now, SeqCst);
                if state == WAIT {
                    self.young.store(true, SeqCst);
                    self.state.store(ON, SeqCst);
                    log::note("Changes are safe in the append-only log from now on");
                }
            }
            std::mem::take(&mut f.old)
        };
        // Whatever these held is in the base.
        drop(old);
        if self.broken.swap(false, SeqCst) {
            log::warn("The AOF is in new files now, and the server can write again.");
            self.solved();
        }
        self.clean();
        Ok(())
    }
    /// A log without a base is of no use. The next try starts from the beginning.
    fn abandon(&self, me: usize) {
        let sv = srv();
        {
            let _alone = sv.store.epochs.stop_world(me);
            let mut f = self.hold();
            if self.state() == WAIT && f.out.is_some() {
                // Keep the stream and the positions that WAITAOF is waiting for across retries.
                f.close();
                self.safe.0.store(u64::MAX, SeqCst);
                self.size.store(0, SeqCst);
            }
        }
        let p = &self.list.lock().unwrap().0;
        let name = p.temp_incr();
        if files::remove(p.file(&name)).is_ok() {
            log::note(&format!("Removing the temp incr aof file {name} in the background"));
        }
        self.call();
    }
    /// Nothing goes to the log any more. All other threads are stopped.
    fn end(&self, f: &mut Files) {
        f.close();
        repl::no_more(feed::LOG);
        self.safe.0.store(u64::MAX, SeqCst);
        self.size.store(0, SeqCst);
    }
    /// Removes files that a newer base replaced, unless clients may read the changes in them.
    pub fn clean(&self) {
        self.clean_but(changes::size());
    }
    fn clean_but(&self, keep: u64) {
        if srv().config.on("aof-disable-auto-gc") {
            return;
        }
        let (p, old) = {
            let (p, l) = &*self.list.lock().unwrap();
            let mut f = self.hold();
            f.pieces.trim(self.written.0.load(SeqCst), keep);
            (p.clone(), l.history.iter().filter(|h| !f.pieces.has(&h.name)).cloned().collect::<Vec<_>>())
        };
        if old.is_empty() {
            return;
        }
        for h in &old {
            log::note(&format!("Removing the history file {} in the background", h.name));
            let _ = files::remove(p.file(&h.name));
        }
        let l = &mut self.list.lock().unwrap().1;
        l.history.retain(|h| !old.contains(h));
        let _ = l.save(&p);
    }
    /// Looks at the files from before the start, newest first, for clients that read older changes. A thread of its own.
    pub fn look_back(&self) {
        loop {
            let (place, (name, size)) = {
                let place = self.list.lock().unwrap().0.clone();
                let Some(next) = self.hold().pieces.before.last().cloned() else { break };
                (place, next)
            };
            let seen = match history::look(&place.file(&name), &name, size) {
                Ok(seen) => seen,
                Err(e) => {
                    log::warn(&format!("Older changes in {name} can't be read: {}", text::os(&e)));
                    // No gap for readers, and leave the files for recovery until the next cleanup.
                    self.hold().pieces.before.clear();
                    changes::wake();
                    return;
                }
            };
            // Who starts the stream at another place empties one after the other.
            let mut points = srv().feed.times.points();
            let mut f = self.hold();
            if f.pieces.before.pop().is_none() {
                break;
            }
            let more = seen.is_some_and(|mut s| {
                let fits = f.pieces.join(s.piece, s.end);
                if fits {
                    s.points.append(&mut points);
                    *points = s.points;
                }
                fits && s.whole
            });
            if !more {
                f.pieces.before.clear();
            }
            drop((f, points));
            changes::wake();
        }
        self.clean();
    }
    /// Whether files from before the start may still turn out to have older changes.
    pub fn looks_back(&self) -> bool {
        !self.hold().pieces.before.is_empty()
    }
    /// The oldest change that a file has, and that the files have without a gap from there on.
    pub fn oldest(&self) -> Option<u64> {
        self.hold().pieces.from()
    }
    /// The file that has what follows a place, where in the file, and up to which place it goes on like that.
    pub fn find(&self, at: u64) -> Option<(Arc<File>, u64, u64)> {
        self.hold().pieces.find(at)
    }
    /// After several failures the next tries come later and later.
    fn limited(&self) -> bool {
        let mut p = self.pause.lock().unwrap();
        if self.failures.load(SeqCst) < 3 {
            *p = (0, 0);
            return false;
        }
        let now = clock::now_ms() / 1000;
        if p.1 != 0 {
            let over = now >= p.1;
            if over {
                p.1 = 0;
            }
            return !over;
        }
        p.0 = (p.0 * 2).clamp(1, 60);
        p.1 = now + p.0 * 60;
        log::warn(&format!(
            "Background AOF rewrite has repeatedly failed and triggered the limit, will retry in {} minutes",
            p.0
        ));
        true
    }
    /// Starts rewrites when they are due. Called ten times in a second.
    pub fn cron(&'static self) {
        let sv = srv();
        if self.failing.load(Relaxed) {
            // The disk may be full. New changes need the room more than old ones.
            self.clean_but(0);
        }
        if sv.save.busy() || sv.has(gate::LOADING | gate::ASIDE) {
            return;
        }
        if self.scheduled.load(SeqCst) {
            if !self.limited() {
                self.rewrite_now();
            }
            return;
        }
        let (now, base) = (self.size.load(Relaxed), self.base_size.load(Relaxed).max(1));
        let most = sv.config.num("auto-aof-rewrite-percentage");
        if self.state() != ON || most == 0 || now <= sv.config.num("auto-aof-rewrite-min-size") as u64 {
            return;
        }
        let growth = (now as u128 * 100 / base as u128) as i64 - 100;
        if growth >= most && !self.limited() {
            log::note(&format!("Starting automatic rewriting of AOF on {growth}% growth"));
            self.rewrite_now();
        }
    }

    // ---- on and off

    /// CONFIG SET appendonly.
    pub fn switch(&'static self, c: &mut Ctx) -> Result<(), String> {
        match (config::APPEND_ONLY.on(), self.on()) {
            (true, false) => self.turn_on(c.t),
            (false, true) => {
                self.turn_off(c.t);
                // Wake local WAITAOF clients before another CONFIG SET can start a different log.
                repl::serve_waiters();
                Ok(())
            }
            _ => Ok(()),
        }
    }
    pub fn turn_on(&'static self, t: &mut Thread) -> Result<(), String> {
        {
            let (p, list) = &*self.list.lock().unwrap();
            p.make().and_then(|()| list.check_files(p)).map_err(|e| {
                log::warn(&e);
                "Unable to turn on AOF. Check server logs.".to_string()
            })?;
        }
        self.failures.store(0, SeqCst);
        {
            // A save or a transaction can delay the snapshot. Count writes from this command on.
            let sv = srv();
            let _alone = (!t.alone()).then(|| sv.store.epochs.stop_world(t.id));
            repl::want(feed::LOG);
            t.feeding = !t.quiet && sv.feed.on();
            let at = sv.feed.position();
            self.written.0.store(at, SeqCst);
            self.synced.store(at, SeqCst);
            self.asked.store(0, SeqCst);
            self.state.store(WAIT, SeqCst);
        }
        self.begin_thread();
        self.bell.ring();
        if self.rewriting() {
            log::warn(
                "AOF was enabled but there is already an AOF rewriting in background. Stopping background AOF and \
                 starting a rewrite now.",
            );
            self.scheduled.store(true, SeqCst);
            self.stop.store(true, SeqCst);
        } else if t.depth > 0 {
            self.scheduled.store(true, SeqCst);
            log::note("AOF was enabled during a transaction. An AOF background was scheduled to start when possible.");
        } else if !self.rewrite_now() {
            self.scheduled.store(true, SeqCst);
            log::note(
                "AOF was enabled but there is already another background operation. An AOF background was scheduled to \
                 start when possible.",
            );
        }
        Ok(())
    }
    pub fn turn_off(&self, t: &mut Thread) {
        // The saving thread may wait for this one, so nothing here waits for it.
        self.scheduled.store(false, SeqCst);
        if self.rewriting() {
            log::note("Killing running AOF rewrite child");
            self.stop.store(true, SeqCst);
        }
        let files = {
            let _alone = (!t.alone()).then(|| srv().store.epochs.stop_world(t.id));
            let mut f = self.hold();
            self.write_to(&mut f, srv().feed.position(), true);
            let mut l = std::mem::take(&mut f.old);
            l.extend(f.out.as_ref().map(|o| o.file.clone()));
            self.state.store(OFF, SeqCst);
            self.end(&mut f);
            l
        };
        srv().group.log_is_off();
        repl::keep();
        // What clients may still read is in memory.
        self.clean();
        t.feeding = !t.quiet && srv().feed.on();
        for x in files {
            if let Err(e) = x.sync_data() {
                log::warn(&format!("Fail to fsync the AOF file: {}", text::os(&e)));
            }
        }
        if self.failing.load(Relaxed) {
            self.broken.store(false, SeqCst);
            self.solved();
        }
        self.call();
    }
    /// BGREWRITEAOF.
    pub fn background(&'static self, c: &mut Ctx) -> Res {
        if self.rewriting() {
            return Err("ERR Background append only file rewriting already in progress".into());
        }
        if c.t.depth == 0 && self.rewrite_now() {
            c.out.status("Background append only file rewriting started");
        } else {
            self.scheduled.store(true, SeqCst);
            self.failures.store(0, SeqCst);
            c.out.status("Background append only file rewriting scheduled");
        }
        Ok(())
    }

    // ---- the start

    /// Reads the log and goes on with it. Without one, everything comes from the last save.
    pub fn start(&'static self) -> Result<(), String> {
        let sv = srv();
        let place = Place { dir: sv.config.text("appenddirname").into(), name: sv.config.text("appendfilename") };
        let mut list = Manifest::load(&place)?;
        let before = list.clone();
        let mut t = Thread::new(sv.workers + helper::SAVE);
        if !config::APPEND_ONLY.on() {
            *self.list.lock().unwrap() = (place, list);
            let last = save::load_last(&mut t)?;
            repl::begin(&mut t, last.and_then(|l| l.past).as_ref());
            return Ok(());
        }
        place.make()?;
        list.check_files(&place)?;
        list.take_old(&place)?;
        // Keys that have to go do so when this log can tell it.
        crate::evict::keep_all(true);
        let (size, past, sum) = if list.is_empty() {
            (0, self.first_base(&mut t, &place, &mut list)?, Checksum::default())
        } else {
            let from = clock::mono_ms();
            let r = load(&mut t, true, &place, &list)?;
            let secs = (clock::mono_ms() - from) as f64 / 1000.0;
            log::note(&format!("DB loaded from append only file: {secs:.3} seconds"));
            replay::quiet(&t);
            r
        };
        let goes_on = repl::begin(&mut t, past.as_ref());
        let len = |p: &crate::manifest::Part| fs::metadata(place.file(&p.name)).map_or(0, |m| m.len());
        let mut old = vec![];
        if goes_on && changes::size() > 0 {
            old.extend(list.history.iter().rev().filter(|p| p.name.ends_with(".incr.aof")).map(|p| (p, len(p))));
            old.sort_by_key(|p| p.0.seq);
            old.extend(list.incr.iter().map(|p| (p, len(p))));
            if let Some(l) = old.last_mut().filter(|_| !list.incr.is_empty()) {
                l.1 = size;
            }
        }
        let older = old.into_iter().map(|p| (p.0.name.clone(), p.1)).collect();
        let (word, name) = match list.incr.last() {
            Some(p) => ("Opening", p.name.clone()),
            None => ("Creating", list.new_incr(&place)),
        };
        let open = || {
            let file =
                OpenOptions::new().read(true).write(true).create(true).truncate(false).open(place.file(&name))?;
            // What a server without a proper end left behind the last change.
            file.set_len(size)?;
            Ok(file)
        };
        let file = open().map_err(|e: Error| format!("Can't open the append-only file {name}: {}", text::os(&e)))?;
        log::note(&format!("{word} AOF incr file {name} on server start"));
        if list != before {
            list.save(&place)?;
        }
        self.size.store(list.parts().map(len).sum(), SeqCst);
        self.base_size.store(list.base.as_ref().map_or(0, len), SeqCst);
        {
            let _alone = sv.store.epochs.stop_world(t.id);
            repl::want(feed::LOG);
            let at = sv.feed.position();
            *self.list.lock().unwrap() = (place, list);
            let mut f = self.hold();
            f.reader = sv.feed.reader(Some(at));
            f.begin(at, Out { name, file: Arc::new(file), size, db: None, sum, retry_sum: false });
            f.pieces.before = older;
            f.notes.extend(history(at));
            [&self.written.0, &self.synced, &self.safe.0].iter().for_each(|x| x.store(at, SeqCst));
            self.state.store(ON, SeqCst);
        }
        self.begin_thread();
        crate::evict::keep_all(false);
        // A damaged list may have put a live file in the history. Leave it until a new base is published.
        Ok(())
    }
    /// There is no log yet. It begins with the last save, or with nothing.
    fn first_base(&self, t: &mut Thread, p: &Place, list: &mut Manifest) -> Result<Option<repl::Past>, String> {
        let (dump, why) = (save::paths().0, |e: Error| text::os(&e));
        if let Some(last) = save::load_last(t)? {
            let name = list.new_base(p, true);
            log::note(&format!("There is no log yet. {} becomes its base file {name}", dump.display()));
            // Later saves get a new file, so this one can have two names.
            let to = p.file(&name);
            let _ = files::remove(&to);
            let copy = || {
                if last.trim.is_none() && fs::hard_link(&dump, &to).is_ok() {
                    return Ok(());
                }
                let mut input = File::open(&dump)?.take(last.trim.unwrap_or(u64::MAX));
                let mut file = File::create_new(&to)?;
                let copied = std::io::copy(&mut input, &mut file)?;
                if last.trim.is_some_and(|end| copied != end) {
                    return Err(Error::other("The snapshot changed while it was copied"));
                }
                file.sync_all()
            };
            return copy().map(|()| last.past).map_err(|e| format!("Can't make the AOF base file {name}: {}", why(e)));
        }
        let rdb = srv().config.on("aof-use-rdb-preamble");
        let name = list.new_base(p, rdb);
        log::note(&format!("Creating AOF base file {name} on server start"));
        save::replace(&p.file(&name), &p.file(&format!("temp-{name}")), |f| match rdb {
            true => save::write_empty(&mut |b| f.add(b)),
            false => Ok(()),
        })
        .map(|()| None)
    }
    /// DEBUG LOADAOF: everything again from the files. All other threads are stopped.
    pub fn reload(&'static self, c: &mut Ctx) -> Res {
        let sv = srv();
        self.write(&mut self.hold(), sv.feed.position());
        crate::cmd::keys::empty(c, None);
        let place = self.list.lock().unwrap().0.clone();
        sv.gate(gate::LOADING, true);
        let r = Manifest::load(&place).and_then(|l| {
            self.list.lock().unwrap().1 = l.clone();
            self.clean();
            // One more level, so that the end of a command does not let the others go.
            c.t.depth += 1;
            (c.t.quiet, c.t.feeding) = (true, false);
            let r = load(c.t, false, &place, &l).map(drop);
            (c.t.quiet, c.t.feeding) = (false, sv.feed.on());
            c.t.depth -= 1;
            r
        });
        sv.gate(gate::LOADING, false);
        c.db = c.s.db(c.me.db);
        if let Err(e) = r {
            log::warn(&e);
            return Err("ERR Error trying to load the AOF files, check server logs.".into());
        }
        sv.unsaved_from.store(sv.sum(|s| &s.dirty), Relaxed);
        log::note("Append Only File loaded by DEBUG LOADAOF");
        Ok(())
    }
    /// The fields of INFO.
    pub fn info(&self, f: &mut dyn FnMut(&str, String)) {
        let (sv, on) = (srv(), self.on());
        let word = |bad: bool| if bad { "err" } else { "ok" }.to_string();
        let running = self.rewriting();
        let since = clock::now_ms().saturating_sub(self.since.load(Relaxed)) as i64 / 1000;
        f("aof_enabled", (on as u8).to_string());
        f("aof_rewrite_in_progress", (running as u8).to_string());
        f("aof_rewrite_scheduled", (self.scheduled.load(Relaxed) as u8).to_string());
        f("aof_last_rewrite_time_sec", self.took.load(Relaxed).to_string());
        f("aof_current_rewrite_time_sec", if running { since } else { -1 }.to_string());
        f("aof_last_bgrewrite_status", word(self.failed.load(Relaxed)));
        f("aof_rewrites", self.count.load(Relaxed).to_string());
        f("aof_rewrites_consecutive_failures", self.failures.load(Relaxed).to_string());
        f("aof_last_write_status", word(self.failing.load(Relaxed)));
        f("aof_last_cow_size", "0".into());
        if on {
            f("aof_current_size", self.size.load(Relaxed).to_string());
            f("aof_base_size", self.base_size.load(Relaxed).to_string());
            f("aof_pending_rewrite", "0".into());
            f("aof_buffer_length", self.bytes().to_string());
            let left = self.written.0.load(Relaxed) > self.flushed() && sv.config.text("appendfsync") != "no";
            f("aof_pending_bio_fsync", (left as u8).to_string());
            f("aof_delayed_fsync", self.delayed.load(Relaxed).to_string());
        }
    }
    /// Sets the counters back.
    pub fn forget(&self) {
        self.count.store(0, Relaxed);
        self.delayed.store(0, Relaxed);
    }
}
/// Runs all files. Returns up to where the last one makes sense, and whose history they hold. `turns`: at the start of
/// the server, when nobody else works.
fn load(
    t: &mut Thread,
    turns: bool,
    p: &Place,
    list: &Manifest,
) -> Result<(u64, Option<repl::Past>, Checksum), String> {
    let sv: &Server = srv();
    let parts: Vec<_> = list.parts().collect();
    let mut sizes = vec![];
    for x in &parts {
        let m = fs::metadata(p.file(&x.name))
            .map_err(|e| format!("The append log file {} doesn't exist: {}", x.name, text::os(&e)))?;
        sizes.push(m.len());
    }
    sv.save.load.begin(sizes.iter().sum());
    let mut r = Runner::new(t, turns, ("server", "AOF-loading-client"));
    let (mut good, mut sum) = (0, Checksum::default());
    for (i, x) in parts.iter().enumerate() {
        let (name, path, from) = (&x.name, p.file(&x.name), clock::mono_ms());
        (good, sum) = (0, Checksum::default());
        if sizes[i] == 0 && !name.ends_with(".base.rdb") {
            continue;
        }
        let end;
        (good, end, sum) = r.file(name, &path)?;
        if end != End::Whole {
            if !sv.config.on("aof-load-truncated") {
                return Err(format!(
                    "Unexpected end of file reading the append only file {name}. You can: 1) Make a backup of your AOF \
                     file, then use ./valkey-check-aof --fix <filename.manifest>. 2) Alternatively you can set the \
                     'aof-load-truncated' configuration option to yes and restart the server."
                ));
            }
            log::warn(&format!("!!! Warning: short read while loading the AOF file {name}!!!"));
            if sizes[i + 1..].iter().any(|s| *s != 0) {
                return Err("Fatal error: the truncated file is not the last file".into());
            }
            log::warn(&format!("!!! Truncating the AOF {name} at offset {good} !!!"));
            let cut = || OpenOptions::new().write(true).open(&path)?.set_len(good);
            cut().map_err(|e: Error| format!("Error truncating the AOF file {name}: {}", text::os(&e)))?;
            log::warn(&format!("AOF {name} loaded anyway because aof-load-truncated is enabled"));
        }
        let what = if i == 0 && list.base.is_some() { "base" } else { "incr" };
        log::note(&format!(
            "DB loaded from {what} file {name}: {:.3} seconds",
            (clock::mono_ms() - from) as f64 / 1000.0
        ));
    }
    if list.incr.is_empty() {
        (good, sum) = (0, Checksum::default());
    }
    Ok((good, r.past, sum))
}
