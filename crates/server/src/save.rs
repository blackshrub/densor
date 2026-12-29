//! Saves to disk and loads what was saved, in the file format that Redis and Valkey share.
//!
//! A save reads a snapshot while all commands go on. Several threads turn records into file form, and each writes what
//! it made to a place of its own in the file.
use crate::crew::Crew;
use crate::exec::Thread;
use crate::frames::{self, FRAME, Frame};
use crate::server::{gate, helper, srv};
use crate::{clock, cmd, config, feed, files, latency, log, memory, repl, script, text};
use densor_rdb::{self as rdb, Access, Error, Options, StreamId, StreamRef, Target, ValueRef, Writer};
use densor_store::bytes::Item;
use densor_store::db::Store;
use densor_store::map::Set;
use densor_store::record::{HEAP, Rec};
use densor_store::snap::Snapshot;
use densor_store::stream::{Consumer, Group, Id, Pending, Stream};
use densor_store::value::{Text, Value, View};
use std::collections::BTreeMap;
use std::fs::File;
use std::io::{self, BufRead, Read};
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicU8, AtomicU64, Ordering::*};
use std::sync::{Arc, Mutex};

/// Work that needs a snapshot. Only one of these runs at a time.
pub const SAVE: u8 = 1;
/// The log gets a new base.
pub const REWRITE: u8 = 2;
/// Replicas get all data.
pub const COPY: u8 = 3;

/// What INFO tells about saves and loads.
pub struct State {
    job: AtomicU8,
    /// The save that runs shall end.
    stop: AtomicBool,
    pub scheduled: AtomicBool,
    pub failed: AtomicBool,
    pub took: AtomicI64,
    pub since: AtomicU64,
    /// When the last one was tried, in seconds since 1970.
    pub tried: AtomicU64,
    pub count: AtomicU64,
    pub done: AtomicU64,
    pub total: AtomicU64,
    /// The last load.
    pub load: Load,
}
#[derive(Default)]
pub struct Load {
    pub since: AtomicU64,
    pub size: AtomicU64,
    pub read: AtomicU64,
    pub keys: AtomicU64,
    pub expired: AtomicU64,
    /// Bytes of the file on their way to the workers.
    pub pieces: AtomicU64,
}
impl Load {
    /// A load of so many bytes begins.
    pub fn begin(&self, size: u64) {
        self.since.store(clock::now_ms() / 1000, Relaxed);
        self.size.store(size, Relaxed);
        [&self.read, &self.keys, &self.expired].iter().for_each(|c| c.store(0, Relaxed));
    }
}
impl State {
    pub fn job(&self) -> u8 {
        self.job.load(SeqCst)
    }
    pub fn busy(&self) -> bool {
        self.job() != 0
    }
    /// Data are written in the form of a file, for the disk or for replicas.
    pub fn saves(&self) -> bool {
        matches!(self.job(), SAVE | COPY)
    }
    /// Starts a job, unless another one runs.
    pub fn begin(&self, job: u8) -> bool {
        self.job.compare_exchange(0, job, SeqCst, SeqCst).is_ok()
    }
    pub fn end(&self) {
        self.job.store(0, SeqCst);
    }
}
impl Default for State {
    fn default() -> Self {
        State {
            job: Default::default(),
            stop: Default::default(),
            scheduled: Default::default(),
            failed: Default::default(),
            took: AtomicI64::new(-1),
            since: Default::default(),
            tried: Default::default(),
            count: Default::default(),
            done: Default::default(),
            total: Default::default(),
            load: Default::default(),
        }
    }
}
/// A field of some hash got an expiry once. Older servers cannot read such hashes, so files are marked for new ones.
pub static FIELD_EXPIRY: AtomicBool = AtomicBool::new(false);

/// Why commands that change data are refused, if they are.
pub fn disk_error() -> Option<String> {
    let sv = srv();
    if config::STOP_ON_ERROR.on() && sv.save.failed.load(Relaxed) && !points().is_empty() {
        return Some(
            "MISCONF Valkey is configured to save RDB snapshots, but it's currently unable to persist to disk. \
             Commands that may modify the data set are disabled, because this instance is configured to report errors \
             during writes if RDB snapshotting fails (stop-writes-on-bgsave-error option). Please check the Valkey \
             logs for details about the RDB error."
                .into(),
        );
    }
    sv.log.disk_error().map(|e| format!("MISCONF Errors writing to the AOF file: {e}"))
}
/// Seconds and changes after which a save starts.
pub fn points() -> Vec<(u64, u64)> {
    let t = srv().config.text("save");
    let n: Vec<u64> = t.split_whitespace().filter_map(|w| w.parse().ok()).collect();
    n.chunks(2).filter(|c| c.len() == 2).map(|c| (c[0], c[1])).collect()
}
pub fn changes() -> u64 {
    let sv = srv();
    sv.sum(|s| &s.dirty).saturating_sub(sv.unsaved_from.load(Relaxed))
}

// ---- values, from the store to the file

fn each_text(b: &mut Vec<u8>, i: Item, f: &mut dyn FnMut(&[u8])) {
    b.clear();
    i.with(|t| f(t))
}
fn id(i: Id) -> StreamId {
    StreamId { ms: i.ms, seq: i.seq }
}
fn from_id(i: StreamId) -> Id {
    Id { ms: i.ms, seq: i.seq }
}
/// Lends a value to a writer of files.
pub fn lend<R>(v: &View, f: impl FnOnce(ValueRef) -> R) -> R {
    match v {
        View::Str(b) => f(ValueRef::Str(b)),
        View::List(l) => f(ValueRef::List(l.len(), &|g| {
            l.range(0, l.len(), |i| {
                each_text(&mut vec![], i, g);
                true
            })
        })),
        View::Set(s) => f(ValueRef::Set(s.len(), &|g| {
            s.each(|e| {
                e.key.with(|k| g(k));
                true
            })
        })),
        View::ZSet(z) => f(ValueRef::ZSet(z.len(), &|g| {
            z.range(0, z.len(), |i, score| {
                i.with(|m| g(m, score));
                true
            })
        })),
        View::Hash(h) => f(ValueRef::Hash(h.len(), &|g| {
            h.each(|e| {
                e.key.with(|k| e.val.with(|v| g(k, v, (e.exp != 0).then_some(e.exp))));
                true
            })
        })),
        View::Stream(s) => {
            let groups: Vec<_> = s.groups.iter().map(|(n, g)| group(n, g)).collect();
            f(ValueRef::Stream(StreamRef {
                len: s.len(),
                entries: &|g| {
                    s.range(Id::ZERO, Id::MAX, |at, fields| {
                        let t: Vec<_> = fields.iter().map(|(k, v)| (k.to_vec(), v.to_vec())).collect();
                        let r: Vec<_> = t.iter().map(|(k, v)| (&k[..], &v[..])).collect();
                        g(id(at), &r);
                        true
                    })
                },
                last_id: id(s.last),
                first_id: id(s.first()),
                max_deleted_id: id(s.max_deleted),
                entries_added: s.added,
                groups: &groups,
            }))
        }
    }
}
fn group(name: &[u8], g: &Group) -> rdb::Group {
    let names: BTreeMap<&[u8], u32> = g.consumers.keys().enumerate().map(|(i, k)| (&k[..], i as u32)).collect();
    rdb::Group {
        name: name.to_vec(),
        last_id: id(g.last),
        entries_read: g.read,
        pending: g
            .pending
            .iter()
            .map(|(i, p)| rdb::Pending {
                id: id(*i),
                delivery_ms: p.time,
                count: p.count,
                consumer: names.get(&p.consumer[..]).copied(),
            })
            .collect(),
        consumers: g
            .consumers
            .iter()
            .map(|(k, c)| rdb::Consumer {
                name: k.to_vec(),
                seen_ms: c.seen,
                active_ms: (c.active != 0).then_some(c.active),
            })
            .collect(),
    }
}
/// The other way. None when nothing is left of the value, because all its fields are over.
pub fn accept(v: rdb::Value, now: u64) -> Option<Value> {
    Some(match v {
        rdb::Value::Str(b) => {
            cmd::hll::seen(&b);
            Value::Str(Text::new(&b))
        }
        rdb::Value::List(v) => {
            let mut l = densor_store::list::List::default();
            v.iter().for_each(|x| l.push(Item::new(x), false));
            cmd::list::fit(&mut l);
            Value::List(l)
        }
        rdb::Value::Set(v) => {
            let mut s = Set::default();
            v.iter().for_each(|m| {
                cmd::set::add(&mut s, m, v.len());
            });
            Value::Set(s)
        }
        rdb::Value::ZSet(v) => {
            let mut z = densor_store::zset::ZSet::default();
            v.iter().for_each(|(m, s)| {
                cmd::zset::add(&mut z, m, *s);
            });
            Value::ZSet(z)
        }
        rdb::Value::Hash(v) => {
            let mut h = densor_store::map::Hash::default();
            for (f, v, exp) in &v {
                let exp = exp.unwrap_or(0);
                if exp == 0 || now == 0 || exp > now {
                    cmd::hash::put(&mut h, f, v, exp);
                }
            }
            if h.view().len() == 0 {
                return None;
            }
            Value::Hash(h)
        }
        rdb::Value::Stream(x) => Value::Stream(Arc::new(stream(&x))),
    })
}
fn stream(x: &rdb::Stream) -> Stream {
    let mut s = Stream::default();
    let (most, bytes) = (config::STREAM_ENTRIES.size(), config::STREAM_BYTES.size());
    for (at, fields) in &x.entries {
        let f: Vec<_> = fields.iter().map(|(k, v)| (Item::new(k), Item::new(v))).collect();
        s.append(from_id(*at), &f, most, bytes);
    }
    s.last = from_id(x.last_id);
    s.max_deleted = from_id(x.max_deleted_id);
    s.added = x.entries_added;
    for g in &x.groups {
        let names: Vec<Arc<[u8]>> = g.consumers.iter().map(|c| c.name.clone().into()).collect();
        let mut to = Group { last: from_id(g.last_id), read: g.entries_read, ..Default::default() };
        for (n, c) in names.iter().zip(&g.consumers) {
            let c = Consumer { seen: c.seen_ms, active: c.active_ms.unwrap_or(0), pending: Default::default() };
            to.consumers.insert(n.clone(), c);
        }
        for p in &g.pending {
            let Some(n) = p.consumer.and_then(|i| names.get(i as usize)) else { continue };
            let at = from_id(p.id);
            to.pending.insert(at, Pending { consumer: n.clone(), time: p.delivery_ms, count: p.count });
            to.consumers.get_mut(n).unwrap().pending.insert(at);
        }
        s.groups.insert(g.name.clone(), Arc::new(to));
    }
    s
}

// ---- writing

/// Some hash has or had fields that expire. Files before those of Valkey 9 cannot say it.
pub fn fields_expire() -> bool {
    FIELD_EXPIRY.load(Relaxed)
}
/// In the form that this server and others of today read.
pub fn options() -> Options {
    let target = if FIELD_EXPIRY.load(Relaxed) { Target::Valkey } else { Target::Common };
    Options { target, compress: srv().config.text("rdbcompression") != "no" }
}
/// For what leaves this server: in the older form that `rdb-save-version` asks for.
pub fn leaving() -> Options {
    let mut opt = options();
    match srv().config.text("rdb-save-version").as_str() {
        "9" => opt.target = Target::Redis5,
        "10" => opt.target = Target::Redis70,
        _ => {}
    }
    opt
}
/// What turns records into the bytes of a file. Every thread that helps has its own.
pub trait Form {
    fn add(&mut self, db: usize, r: &Rec, v: View) -> Result<(), String>;
    /// All keys of a segment were added.
    fn segment(&mut self, _db: usize, _seg: usize) {}
    fn bytes(&self) -> &[u8];
    /// Whether it is time to write the bytes.
    fn full(&self) -> bool {
        self.bytes().len() > PART
    }
    /// Forgets the bytes, which are written now. What follows does not count on them.
    fn clear(&mut self);
}
/// So many bytes are written at once.
const PART: usize = 512 << 10;
struct Packer {
    w: Writer,
    db: Option<usize>,
    key: Vec<u8>,
}
impl Packer {
    fn new(w: Writer) -> Packer {
        Packer { w, db: None, key: vec![] }
    }
}
impl Form for Packer {
    fn add(&mut self, db: usize, r: &Rec, v: View) -> Result<(), String> {
        if self.db != Some(db) {
            self.w.select(db as u32);
            self.db = Some(db);
        }
        self.key.clear();
        r.put_key(&mut self.key);
        let exp = (r.exp != 0).then_some(r.exp);
        lend(&v, |x| self.w.key(&self.key, x, exp, Access::Unknown)).map_err(|e| e.to_string())
    }
    fn bytes(&self) -> &[u8] {
        self.w.bytes()
    }
    fn clear(&mut self) {
        self.db = None;
        self.w.reset();
    }
}
/// Makes frames of the records, see there.
struct Framer {
    p: Packer,
    /// The frame that gets the next records, its place, and those before it.
    now: Frame,
    from: usize,
    frames: Vec<Frame>,
    /// Keys in it when the last segment ended.
    seen: u64,
}
impl Framer {
    fn new(opt: Options) -> Framer {
        Framer { p: Packer::new(Writer::fragment(opt)), now: Frame::default(), from: 0, frames: vec![], seen: 0 }
    }
    fn close(&mut self) {
        let b = &self.p.w.bytes()[self.from..];
        if !b.is_empty() {
            let mut f = std::mem::take(&mut self.now);
            (f.len, f.sum) = (b.len() as u64, rdb::crc64(0, b));
            f.segs.sort_unstable();
            self.from += b.len();
            self.frames.push(f);
            self.seen = 0;
            // The next one says again which database it is about.
            self.p.db = None;
        }
    }
}
impl Form for Framer {
    fn add(&mut self, db: usize, r: &Rec, v: View) -> Result<(), String> {
        if self.p.db != Some(db) {
            self.close();
            self.now.db = db;
        }
        self.now.keys += 1;
        self.now.timed += (r.exp != 0) as u64;
        self.p.add(db, r, v)
    }
    fn segment(&mut self, _: usize, seg: usize) {
        // One without keys belongs to no frame: the next one may be about another database.
        if self.now.keys > self.seen {
            self.now.segs.push(seg as u32);
            self.seen = self.now.keys;
        }
        if self.p.w.bytes().len() - self.from >= FRAME {
            self.close();
        }
    }
    fn bytes(&self) -> &[u8] {
        self.p.w.bytes()
    }
    fn full(&self) -> bool {
        self.from >= PART
    }
    fn clear(&mut self) {
        self.p.clear();
        self.from = 0;
    }
}
/// Extra words at the start of a file.
pub type Head = Vec<(&'static str, String)>;
fn head(w: &mut Writer, extra: &Head, libs: &[Vec<u8>]) {
    w.aux(b"redis-ver", b"7.2.4");
    w.aux(b"redis-bits", b"64");
    w.aux(b"ctime", (clock::now_ms() / 1000).to_string().as_bytes());
    w.aux(b"used-mem", memory::used().to_string().as_bytes());
    extra.iter().for_each(|(k, v)| w.aux(k.as_bytes(), v.as_bytes()));
    libs.iter().for_each(|c| w.function(c));
}
pub type Put<'a> = &'a mut (dyn FnMut(&[u8]) -> io::Result<()> + Send);
/// Where a save goes.
pub enum To<'a> {
    /// To replicas, one part after the other.
    Stream(Put<'a>),
    /// Every thread writes its own parts.
    File(&'a NewFile),
}
impl To<'_> {
    fn put(&mut self, b: &[u8]) -> Result<(), String> {
        let r = match self {
            To::Stream(put) => put(b),
            To::File(f) => f.add(b),
        };
        r.map_err(|e| text::os(&e))
    }
}
/// How many threads write a snapshot while nobody waits for it. Most processors stay with the commands.
pub fn helpers() -> usize {
    (srv().workers / 4).clamp(1, 8)
}
pub const STOPPED: &str = "it was stopped";
/// The work that runs shall fail, as if somebody killed the process of its own that it has in other servers. For tests.
pub static KILLED: AtomicBool = AtomicBool::new(false);
/// Writes a snapshot in file form.
pub fn write_snapshot(
    snap: &Snapshot,
    extra: &Head,
    libs: &[Vec<u8>],
    stop: &AtomicBool,
    opt: Options,
    threads: usize,
    mut to: To,
) -> Result<(), String> {
    let mut w = Writer::new(opt);
    head(&mut w, extra, libs);
    for (n, keys, timed) in snap.sizes().into_iter().filter(|s| s.1 > 0) {
        w.select(n as u32);
        w.resize(keys as u64, timed as u64);
    }
    to.put(w.bytes())?;
    w.clear();
    let head = (w.total(), w.sum());

    let out = Mutex::new((w, to, vec![]));
    let part = |p: &mut Framer| {
        p.close();
        let add = |(n, sum): (u64, u64), f: &Frame| (n + f.len, rdb::joined(sum, f.sum, f.len));
        let (len, sum) = p.frames.iter().fold((0, 0), add);
        let mut o = out.lock().unwrap();
        let (w, to, all) = &mut *o;
        // The checksum takes the parts in the order of their places, so one thread at a time gets both.
        w.pass(len, sum);
        all.append(&mut p.frames);
        let To::File(f) = *to else { return to.put(p.bytes()) };
        let at = f.place(p.bytes().len());
        drop(o);
        f.write(p.bytes(), at).map_err(|e| text::os(&e))
    };
    each_part(snap, stop, threads, || Framer::new(opt), part)?;
    let (mut w, mut to, frames) = out.into_inner().unwrap();
    if matches!(to, To::File(_)) && config::INSTANT.on() {
        frames::Map { rule: srv().store.rule, head, frames }.write(&mut w);
    }
    w.end();
    to.put(w.bytes())
}
/// What comes before the data, and no data.
pub fn write_head(extra: &Head, libs: &[Vec<u8>], opt: Options, put: Put) -> Result<(), String> {
    let mut w = Writer::new(opt);
    head(&mut w, extra, libs);
    w.end();
    put(w.bytes()).map_err(|e| text::os(&e))
}
/// A file without any data.
pub fn write_empty(put: Put) -> Result<(), String> {
    write_head(&vec![("aof-base", "1".into())], &[], options(), put)
}
/// Several threads turn a snapshot into bytes. Each hands its parts to `put`, in any order.
pub fn each_part<F: Form>(
    snap: &Snapshot,
    stop: &AtomicBool,
    threads: usize,
    new: impl Fn() -> F + Sync,
    put: impl Fn(&mut F) -> Result<(), String> + Sync,
) -> Result<(), String> {
    let sv = srv();
    let state = &sv.save;
    state.done.store(0, Relaxed);
    state.total.store(snap.sizes().iter().map(|s| s.1 as u64).sum(), Relaxed);
    // What runs already keeps its pace when the setting changes.
    let delay = config::SAVE_DELAY.get();
    let threads = if delay != 0 { 1 } else { threads };
    let failed: Mutex<Option<String>> = Mutex::new(None);
    let fail = |e: String| {
        failed.lock().unwrap().get_or_insert(e);
    };
    let ends = || stop.load(Relaxed) || KILLED.load(Relaxed) || failed.lock().unwrap().is_some();
    let work = || {
        let _count = memory::Counted::new();
        let mut p = new();
        let mut go = true;
        // Somebody who serves clients may wait for this processor.
        let (share, mut last) = ((clock::rate() * 50.0) as u64, clock::ticks());
        while go && !ends() {
            let (mut n, mut over) = (0, None);
            let add = |db, r: &Rec, v: View| {
                if let Err(e) = p.add(db, r, v) {
                    fail(e);
                }
                n += 1;
                if clock::ticks().wrapping_sub(last) > share {
                    std::thread::yield_now();
                    last = clock::ticks();
                }
                if delay != 0 {
                    pause(delay, &ends);
                }
            };
            go = snap.next(&sv.store, add, |db, seg| over = Some((db, seg)));
            if let Some((db, seg)) = over {
                p.segment(db, seg);
            }
            state.done.fetch_add(n, Relaxed);
            if p.full() || (!p.bytes().is_empty() && (!go || delay != 0)) {
                if let Err(e) = put(&mut p) {
                    fail(e);
                }
                p.clear();
            }
        }
    };
    std::thread::scope(|x| {
        for _ in 0..threads {
            x.spawn(work);
        }
    });
    if stop.load(Relaxed) {
        return Err(STOPPED.into());
    }
    if KILLED.swap(false, SeqCst) {
        return Err("terminated by signal 9".into());
    }
    failed.into_inner().unwrap().map_or(Ok(()), Err)
}
/// Waits some microseconds, or a microsecond now and then when the number is negative. For tests.
pub fn pause(us: i64, ends: &dyn Fn() -> bool) {
    if us < 0 {
        if clock::ticks().is_multiple_of(us.unsigned_abs()) {
            std::thread::sleep(std::time::Duration::from_micros(1));
        }
        return;
    }
    let mut left = us as u64;
    while left > 0 && !ends() {
        let step = left.min(10_000);
        std::thread::sleep(std::time::Duration::from_micros(step));
        left -= step;
    }
}
/// Hands all records to `f`. All other threads are stopped.
pub fn walk(s: &Store, n: usize, mut f: impl FnMut(&Rec, View)) {
    let Some(db) = s.db_if(n) else { return };
    let mut tmp = vec![];
    db.each(s, 0..db.segments().len(), |r| {
        if r.has(HEAP) {
            // SAFETY: nobody changes the value while the world is stopped.
            f(r, unsafe { View::large(r.kind(), r.heap(), &mut tmp) })
        } else {
            f(r, r.small(&mut tmp))
        }
    });
}
/// The path of the file, and of the one that becomes it.
pub fn paths() -> (PathBuf, PathBuf) {
    let to = PathBuf::from(srv().config.text("dbfilename"));
    (to, PathBuf::from(format!("temp-{}.rdb", std::process::id())))
}
/// Held while a save puts its file in place.
static LAST_STEP: Mutex<()> = Mutex::new(());
/// A file that is being written. Several threads may do that at the same time.
pub struct NewFile {
    file: File,
    size: AtomicU64,
}
impl NewFile {
    /// Adds bytes behind all others.
    pub fn add(&self, b: &[u8]) -> io::Result<()> {
        self.write(b, self.place(b.len()))
    }
    /// Keeps a place for so many bytes behind all others.
    fn place(&self, n: usize) -> u64 {
        self.size.fetch_add(n as u64, Relaxed)
    }
    /// Fills a place.
    fn write(&self, b: &[u8], at: u64) -> io::Result<()> {
        files::write(&self.file, b, at)
    }
}
/// Writes a file through a second name, so that the old one stays whole until the new one is.
pub fn replace<R>(to: &PathBuf, tmp: &PathBuf, f: impl FnOnce(&NewFile) -> Result<R, String>) -> Result<R, String> {
    let file = File::create(tmp).map_err(|e| {
        let dir = std::env::current_dir().map_or(String::new(), |d| d.display().to_string());
        format!(
            "Failed opening the temp file {} (in server root dir {dir}) for saving: {}",
            tmp.display(),
            text::os(&e)
        )
    })?;
    let new = NewFile { file, size: AtomicU64::new(0) };
    let r = f(&new).and_then(|r| {
        new.file.sync_all().map_err(|e| text::os(&e))?;
        rename(tmp, to)?;
        Ok(r)
    });
    if r.is_err() {
        let _ = files::remove(tmp);
    }
    r
}
/// Gives a file its name, for good.
fn rename(from: &PathBuf, to: &PathBuf) -> Result<(), String> {
    let dir = to.parent().filter(|p| !p.as_os_str().is_empty()).map_or(PathBuf::from("."), |p| p.into());
    files::rename(from, to).and_then(|()| std::fs::File::open(dir)?.sync_all()).map_err(|e| text::os(&e))
}
/// Saves with a snapshot and so many threads. The caller began the job and is thread `me`, which holds no locks.
fn save(me: usize, threads: usize) -> Result<(), String> {
    let sv = srv();
    sv.save.stop.store(false, SeqCst);
    if !frames::wait(&sv.save.stop) {
        return Err(STOPPED.into());
    }
    let (to, tmp) = paths();
    let start = clock::ticks();
    let moment = || (sv.sum(|s| &s.dirty), script::libraries(), repl::file_head(sv.feed.position()));
    let Some((snap, (dirty, libs, extra))) = sv.store.snapshot(me, moment) else {
        return Err("another snapshot is running".into());
    };
    latency::since("fork", start);
    let mut part = tmp.clone();
    part.set_extension("part");
    // Only a save that nobody stopped may take the place of the last one.
    let (stop, opt) = (&sv.save.stop, leaving());
    let write = |f: &NewFile| write_snapshot(&snap, &extra, &libs, stop, opt, threads, To::File(f));
    let r = replace(&tmp, &part, write).and_then(|()| {
        let _one = LAST_STEP.lock().unwrap();
        let r = if stop.load(SeqCst) { Err(STOPPED.into()) } else { rename(&tmp, &to) };
        if r.is_err() {
            let _ = files::remove(&tmp);
        }
        r
    });
    sv.store.end_snapshot(me, snap);
    r?;
    sv.unsaved_from.store(dirty, Relaxed);
    sv.last_save.store(clock::now_ms() as i64 / 1000, Relaxed);
    Ok(())
}
/// Saves while all other threads are stopped by this one, for commands that empty and fill the store.
pub fn save_alone() -> Result<(), String> {
    let sv = srv();
    let (to, mut tmp) = paths();
    tmp.set_extension("alone");
    sv.save.stop.store(true, SeqCst);
    let _one = LAST_STEP.lock().unwrap();
    replace(&to, &tmp, |f| {
        let mut w = Writer::new(leaving());
        head(&mut w, &vec![], &script::libraries());
        let mut p = Packer::new(w);
        let mut r = Ok(());
        for n in 0..sv.store.dbs() {
            walk(&sv.store, n, |rec, v| {
                if r.is_ok() {
                    r = p.add(n, rec, v);
                }
                if p.w.bytes().len() > 1 << 20 {
                    r = r.clone().and(f.add(p.w.bytes()).map_err(|e| e.to_string()));
                    p.w.clear();
                }
            });
        }
        r?;
        p.w.end();
        f.add(p.w.bytes()).map_err(|e| e.to_string())
    })?;
    sv.unsaved_from.store(sv.sum(|s| &s.dirty), Relaxed);
    Ok(())
}
/// SAVE, and the save before the end. False when another one runs.
pub fn now(me: usize) -> Option<Result<(), String>> {
    let st = &srv().save;
    if !st.begin(SAVE) {
        return None;
    }
    // Somebody waits for this one, so every processor may help.
    let r = save(me, srv().workers.min(32));
    st.count.fetch_add(1, Relaxed);
    st.end();
    // Who asked hears about an error. It does not stop other clients from writing.
    let before = st.failed.load(Relaxed);
    ended(&r);
    st.failed.store(before && r.is_err(), Relaxed);
    srv().look_at_disk();
    Some(r)
}
fn ended(r: &Result<(), String>) {
    let sv = srv();
    match r {
        Ok(()) => {
            log::note("DB saved on disk");
            sv.save.failed.store(false, Relaxed);
        }
        Err(e) => {
            log::warn(&format!("Error saving DB on disk: {e}"));
            sv.save.failed.store(e != STOPPED, Relaxed);
        }
    }
    sv.look_at_disk();
}
/// BGSAVE. False when one runs already, or the log gets a new base.
pub fn background() -> bool {
    let sv = srv();
    let st = &sv.save;
    if !st.begin(SAVE) {
        return false;
    }
    st.scheduled.store(false, Relaxed);
    st.since.store(clock::now_ms(), Relaxed);
    st.tried.store(clock::now_ms() / 1000, Relaxed);
    log::note("Background saving started");
    memory::thread("save", move || {
        let t = clock::mono_ms();
        let r = save(sv.workers + helper::SAVE, helpers());
        st.took.store(((clock::mono_ms() - t) / 1000) as i64, Relaxed);
        st.count.fetch_add(1, Relaxed);
        ended(&r);
        match &r {
            Ok(()) => log::note("Background saving terminated with success"),
            Err(e) if e == STOPPED => log::warn("Background saving terminated by signal 10"),
            Err(_) => log::warn("Background saving error"),
        }
        st.end();
        crate::repl::saved(r.is_ok());
    });
    true
}
/// Tells the save that runs, or shall run, to end.
pub fn cancel() {
    let st = &srv().save;
    st.scheduled.store(false, SeqCst);
    st.stop.store(true, SeqCst);
}
/// Ends the save that runs, and waits for that.
pub fn stop() {
    while srv().save.job() == SAVE {
        cancel();
        std::thread::sleep(std::time::Duration::from_micros(200));
    }
}
/// All databases were emptied. What the disk holds shall not come back. All other threads are stopped.
pub fn emptied() {
    cancel();
    if !points().is_empty() && !srv().has(gate::LOADING) {
        ended(&save_alone());
    }
}
/// Starts a save when the settings say so. Called ten times in a second.
pub fn cron() {
    let sv = srv();
    let st = &sv.save;
    if st.busy() || sv.has(gate::LOADING | gate::ASIDE | gate::PARTIAL) {
        return;
    }
    if st.scheduled.load(Relaxed) {
        background();
        return;
    }
    let now = clock::now_ms() / 1000;
    let (n, age) = (changes(), now.saturating_sub(sv.last_save.load(Relaxed) as u64));
    if n == 0 || (st.failed.load(Relaxed) && now <= st.tried.load(Relaxed) + 5) {
        return;
    }
    if let Some((secs, least)) = points().into_iter().find(|p| n >= p.1 && age > p.0) {
        log::note(&format!("{least} changes in {secs} seconds. Saving..."));
        background();
    }
}

// ---- loading

pub struct Counting<R>(pub R);
impl<R: Read> Read for Counting<R> {
    fn read(&mut self, b: &mut [u8]) -> std::io::Result<usize> {
        let n = self.0.read(b)?;
        srv().save.load.read.fetch_add(n as u64, Relaxed);
        Ok(n)
    }
}
/// Puts what a file holds into the store.
pub struct Loader<'a> {
    pub version: u32,
    pub t: &'a mut Thread,
    pub db: usize,
    /// Keys that end before this moment are left out. 0: none are.
    pub now: u64,
    /// Keys may be there already.
    pub merge: bool,
    /// What becomes of the functions that are there.
    pub libs: script::Policy,
    /// The thread is not inside a turn, and starts one now and then.
    pub turns: bool,
    /// Everything goes where clients do not see it. The libraries stay in the list.
    pub aside: bool,
    pub libraries: Vec<Vec<u8>>,
    pub aux: Vec<(Vec<u8>, Vec<u8>)>,
    pub keys: u64,
    /// Those of them that end by themselves.
    pub timed: u64,
    pub expired: u64,
    pub delay: i64,
    /// Our stream goes on where this data ends, if it says where that is.
    pub begins: bool,
    pub past: Option<repl::Past>,
    /// The workers load the data, this thread only reads it.
    crew: Option<Arc<Crew>>,
    /// This is one piece of a file. Whoever loads it adds the numbers up.
    pub part: bool,
    /// Our stream goes on, so it has to tell which keys are left out.
    pub tells: bool,
}
impl<'a> Loader<'a> {
    pub fn new(t: &'a mut Thread, turns: bool) -> Loader<'a> {
        Loader {
            version: 0,
            t,
            turns,
            aside: false,
            db: 0,
            now: clock::now_ms(),
            merge: false,
            libs: script::Policy::Flush,
            libraries: vec![],
            aux: vec![],
            keys: 0,
            timed: 0,
            expired: 0,
            delay: config::LOAD_DELAY.get(),
            begins: false,
            past: None,
            crew: None,
            part: false,
            tells: false,
        }
    }
    /// All workers load what this thread reads. They have to be running.
    pub fn call_workers(&mut self) {
        if self.turns && self.delay == 0 {
            self.crew = Some(Crew::new());
        }
    }
    /// A key is left out because its time is over. Whoever goes on from the same data has it still.
    fn leave_out(&mut self, key: &[u8]) {
        self.expired += 1;
        if !self.part {
            srv().save.load.expired.fetch_add(1, Relaxed);
        }
        if self.tells && !srv().has(gate::REPLICA) {
            // Other threads tell about other databases meanwhile.
            let mut b = feed::select(self.db as u32);
            if srv().feed.wanted(feed::STREAM) {
                crate::resp::encode(&mut b, &[b"PING", crate::entries::EXPIRED]);
            }
            let word = if srv().config.on("lazyfree-lazy-expire") { "UNLINK" } else { "DEL" };
            crate::resp::encode(&mut b, &[word.as_bytes(), key]);
            srv().feed.push_raw(self.t.id, &b);
        }
    }
}
impl rdb::Sink for Loader<'_> {
    fn version(&mut self, v: u32) -> Result<(), Error> {
        self.version = v;
        readable(v)
    }
    fn left_out(&mut self, module: &str) {
        log::warn(&format!("Left out what the module type {module} keeps beside the keys, such as an index"));
    }
    fn key(&mut self, key: Vec<u8>, value: rdb::Value, exp: Option<u64>, _: Access) -> Result<(), Error> {
        let (sv, s) = (srv(), &srv().store);
        if self.now != 0 && exp.is_some_and(|e| e <= self.now) {
            self.leave_out(&key);
            return Ok(());
        }
        let Some(v) = accept(value, self.now) else { return Ok(()) };
        if self.turns && self.keys % 64 == 0 {
            s.epochs.leave(self.t.id);
            s.collect(&mut self.t.l, self.now);
            if self.crew.is_none() {
                s.epochs.enter(self.t.id);
                crate::evict::relieve(self.t);
            }
        }
        // Who reads for the workers is in a turn only as long as it changes something itself.
        let _turn = s.epochs.turn(self.t.id);
        if self.delay != 0 {
            pause(self.delay, &|| false);
        }
        self.keys += 1;
        self.timed += exp.is_some() as u64;
        if !self.part {
            sv.save.load.keys.fetch_add(1, Relaxed);
        }
        let n = if self.aside { s.hidden(self.db) } else { self.db };
        let (k, db) = (s.key(&key), s.db(n));
        let seg = [(n as u32, db.seg_of(k.h) as u32)];
        s.lock_all(self.t.id, &seg, true, false);
        let there = db.find(s, &k).is_some();
        if there && self.merge {
            db.remove(s, &mut self.t.l, &k);
        }
        if v.kind() == densor_store::record::Kind::Stream {
            crate::changes::has_groups(self.db, &key);
        }
        if !there || self.merge {
            db.put(s, &mut self.t.l, &k, v, exp.unwrap_or(0));
        }
        s.unlock_all(&seg, true, false);
        if there && !self.merge {
            return Err(Error::Sink(format!("a key is there twice: {}", text::lossy(&key))));
        }
        Ok(())
    }
    fn select(&mut self, db: u32) -> Result<(), Error> {
        if db as usize >= srv().store.dbs() {
            return Err(Error::Sink(format!(
                "FATAL: Data file was created with a server configured to handle more than {} databases. Exiting",
                srv().store.dbs()
            )));
        }
        self.db = db as usize;
        Ok(())
    }
    fn function(&mut self, code: &[u8]) -> Result<(), Error> {
        self.libraries.push(code.to_vec());
        Ok(())
    }
    fn aux(&mut self, k: &[u8], v: &[u8]) -> Result<(), Error> {
        if frames::knows(k) {
            return Ok(());
        }
        self.aux.push((k.to_vec(), v.to_vec()));
        if self.begins {
            crate::group::read_head(k, v);
        }
        if self.begins && self.past.is_none() {
            self.past = repl::Past::of_head(&self.aux);
            if let Some(p) = &self.past {
                srv().feed.keep(crate::repl::past_kept());
                srv().feed.restart(p.at);
                self.tells = true;
            }
        }
        if self.begins {
            crate::mirror::read_head(k, v);
            crate::changes::read_head(k, v);
        }
        Ok(())
    }
    fn wants_pieces(&self) -> bool {
        self.crew.is_some()
    }
    fn piece(&mut self, p: rdb::Piece) -> Result<(), Error> {
        match self.crew.clone() {
            Some(c) => c.give(self.t, p, self.now, self.tells),
            None => p.read(self),
        }
    }
}
/// Newer forms are left alone unless `rdb-version-check` says that they may be tried.
pub fn readable(version: u32) -> Result<(), Error> {
    if rdb::known(version) || srv().config.text("rdb-version-check") == "relaxed" {
        return Ok(());
    }
    Err(Error::Sink(format!("Can't handle RDB format version {version}")))
}
/// Reads a file into the store. The numbers of the load are ready for INFO meanwhile.
/// Returns the end of the snapshot if the file has extra bytes.
pub fn load_file(l: &mut Loader, path: &std::path::Path) -> Result<Option<u64>, Error> {
    let f = std::fs::File::open(path)?;
    srv().save.load.begin(f.metadata()?.len());
    let mut input = std::io::BufReader::with_capacity(1 << 20, Counting(f));
    let end = load_from(l, &mut input)?;
    if input.fill_buf()?.is_empty() {
        return Ok(None);
    }
    if l.version < 5 {
        return Err(Error::Corrupt("Trailing data after the RDB file without a checksum"));
    }
    log::warn(&format!("Ignoring data after the RDB snapshot in {}", path.display()));
    Ok(Some(end))
}
/// Reads data in the form of a file. More may follow behind it. Returns the bytes it used.
pub fn load_from(l: &mut Loader, input: &mut dyn BufRead) -> Result<u64, Error> {
    let stays = l.turns && l.crew.is_none();
    if stays {
        srv().store.epochs.enter(l.t.id);
    }
    let end = rdb::read(input, l, config::RDB_CHECKSUM.on());
    if stays {
        srv().store.epochs.leave(l.t.id);
    }
    if let Some(c) = l.crew.take() {
        // What goes wrong in a piece stands before the place where reading ended.
        let (keys, expired) = c.finish(l.t)?;
        (l.keys, l.expired) = (l.keys + keys, l.expired + expired);
    }
    let end = end?;
    if !l.aside {
        script::load_libraries(&std::mem::take(&mut l.libraries), l.libs).map_err(Error::Sink)?;
    }
    Ok(end)
}
/// What the last save told.
pub struct Last {
    /// A standalone snapshot may have more bytes. They must never become commands in a log.
    pub trim: Option<u64>,
    /// The history that its data comes from.
    pub past: Option<repl::Past>,
}
/// Loads the last save, if there is one. It is the start of the server.
pub fn load_last(t: &mut Thread) -> Result<Option<Last>, String> {
    if let Some(r) = frames::begin(t) {
        return r.map(|past| Some(Last { past, trim: None }));
    }
    let (from, path) = (clock::mono_ms(), paths().0);
    let mut l = Loader::new(t, true);
    l.begins = true;
    l.call_workers();
    if srv().has(gate::REPLICA) {
        // The primary tells when keys are over.
        l.now = 0;
    }
    match load_file(&mut l, &path) {
        Ok(trim) => {
            log::note(&format!("Done loading RDB, keys loaded: {}, keys expired: {}.", l.keys, l.expired));
            log::note(&format!("DB loaded from disk: {:.3} seconds", (clock::mono_ms() - from) as f64 / 1000.0));
            Ok(Some(Last { past: l.past.take(), trim }))
        }
        Err(Error::Io(e)) if e.kind() == std::io::ErrorKind::NotFound => {
            // Whoever brings a file from another server sees here that it lies in another place.
            let folder = std::env::current_dir().unwrap_or_default();
            log::note(&format!("There is no {}, so the server starts without data.", folder.join(&path).display()));
            Ok(None)
        }
        Err(e @ (Error::Io(_) | Error::Sink(_))) => {
            Err(format!("Fatal error loading the DB, check server logs. {}: {e}. Exiting.", path.display()))
        }
        Err(e) => {
            let at = srv().save.load.read.load(Relaxed);
            log::warn(&format!("Internal error in RDB reading {}, before offset {at} -> {e}", path.display()));
            Err(format!("Terminating server after rdb file reading failure. {e}"))
        }
    }
}
