//! State that all threads share.
use crate::client::{Client, Info};
use crate::command::{Command, Table, flag};
use crate::config::Config;
use crate::exec::{Args, Thread};
use crate::interest::Interest;
use crate::{acl, aof, clock, config, feed, idle, latency, link, net, repl, save, script, tracking};
use densor_store::db::Store;
use std::collections::{BTreeMap, VecDeque};
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicU32, AtomicU64, Ordering::*};
use std::sync::{Arc, Mutex, OnceLock};

/// Reasons for every command to look closer, for all clients.
pub mod gate {
    pub const LOADING: u32 = 1;
    /// We follow a primary.
    pub const REPLICA: u32 = 1 << 1;
    /// There is a limit for memory.
    pub const MEMORY: u32 = 1 << 2;
    pub const MONITOR: u32 = 1 << 4;
    pub const PAUSED: u32 = 1 << 5;
    /// The last save or write to the log failed.
    pub const DISK: u32 = 1 << 6;
    pub const MIN_REPLICAS: u32 = 1 << 7;
    /// A script runs for longer than it should.
    pub const BUSY: u32 = 1 << 8;
    /// The data of a primary comes in, and clients see the old data until all of it is here.
    pub const ASIDE: u32 = 1 << 9;
    /// Some keys may still be on the server that this one takes over from.
    pub const TAKEOVER: u32 = 1 << 10;
    /// `audit-keys` names keys, and who touches one stands in the audit file.
    pub const AUDIT: u32 = 1 << 11;
    /// The data went back to the servers that it came from: see `mirror::leave`.
    pub const AWAY: u32 = 1 << 12;
    /// A part of the data is still in the last save only, see `frames`.
    pub const PARTIAL: u32 = 1 << 13;
}

/// A counter that one thread changes and all may read.
#[derive(Default)]
pub struct Count(AtomicU64);
impl From<u64> for Count {
    fn from(n: u64) -> Count {
        Count(n.into())
    }
}
impl Count {
    #[inline(always)]
    pub fn add(&self, n: u64) {
        self.0.store(self.0.load(Relaxed).wrapping_add(n), Relaxed)
    }
    #[inline(always)]
    pub fn sub(&self, n: u64) {
        self.add(n.wrapping_neg());
    }
    #[inline(always)]
    pub fn most(&self, n: u64) {
        if n > self.0.load(Relaxed) {
            self.0.store(n, Relaxed)
        }
    }
    pub fn get(&self) -> u64 {
        self.0.load(Relaxed)
    }
    pub fn clear(&self) {
        self.0.store(0, Relaxed)
    }
}
/// Buckets of a histogram: 16 for each doubling.
pub const BUCKETS: usize = 640;
#[derive(Default)]
pub struct PerCommand {
    pub calls: Count,
    pub ticks: Count,
    pub failed: Count,
    pub rejected: Count,
    times: OnceLock<Box<[AtomicU32]>>,
    /// How often each of them started again at zero.
    rounds: OnceLock<Box<[AtomicU32]>>,
}
impl PerCommand {
    #[inline]
    pub fn note(&self, v: u64) {
        let i = if v < 16 {
            v as usize
        } else {
            let e = 63 - v.leading_zeros() as usize;
            (e - 3) * 16 + (v >> (e - 4) & 15) as usize
        };
        if one_more(&self.times, i) == 0 {
            one_more(&self.rounds, i);
        }
    }
    /// Adds the counts to `into`.
    pub fn times(&self, into: &mut [u64]) {
        for (h, shift) in [(&self.times, 0), (&self.rounds, 32)] {
            if let Some(h) = h.get() {
                h.iter().zip(into.iter_mut()).for_each(|(c, o)| *o += (c.load(Relaxed) as u64) << shift);
            }
        }
    }
    pub fn clear(&self) {
        [&self.calls, &self.ticks, &self.failed, &self.rejected].iter().for_each(|c| c.clear());
        for h in [&self.times, &self.rounds].into_iter().filter_map(|h| h.get()) {
            h.iter().for_each(|c| c.store(0, Relaxed));
        }
    }
}
#[inline(always)]
fn one_more(h: &OnceLock<Box<[AtomicU32]>>, i: usize) -> u32 {
    let c = &h.get_or_init(|| (0..BUCKETS).map(|_| AtomicU32::new(0)).collect())[i.min(BUCKETS - 1)];
    let n = c.load(Relaxed).wrapping_add(1);
    c.store(n, Relaxed);
    n
}
/// Most commands there can be. Their counters are made in groups, when the first command of a group runs.
pub const COMMANDS: usize = 640;
const GROUP: usize = 8;
struct Groups([OnceLock<Box<[PerCommand; GROUP]>>; COMMANDS / GROUP]);
impl Default for Groups {
    fn default() -> Groups {
        Groups([const { OnceLock::new() }; COMMANDS / GROUP])
    }
}
/// The largest number of ticks that falls into a bucket.
pub fn bucket_top(i: usize) -> u64 {
    if i < 16 {
        return i as u64;
    }
    let (e, m) = (i / 16 + 3, (i % 16) as u64);
    ((16 + m + 1) << (e - 4)) - 1
}
/// Counters of one thread.
#[derive(Default)]
pub struct Stats {
    /// What the clients of the thread cost, while there is a limit for that, and the sum at which somebody has to look
    /// at the clients of all threads.
    pub clients: AtomicI64,
    pub clients_due: AtomicI64,
    pub hits: Count,
    pub misses: Count,
    pub expired: Count,
    pub expired_fields: Count,
    pub evicted: Count,
    pub dirty: Count,
    pub net_in: Count,
    pub net_out: Count,
    /// Room of the replies that are with the system, and that it takes at once.
    pub away: Count,
    pub reads: Count,
    pub writes: Count,
    pub turns: Count,
    /// Ticks spent in turns.
    pub busy: Count,
    /// Ticks of the longest turn, and most commands in one.
    pub longest: Count,
    pub fullest: Count,
    per: Groups,
}
impl Stats {
    /// The counters of a command.
    #[inline(always)]
    pub fn per(&self, id: usize) -> &PerCommand {
        &self.per.0[id / GROUP].get_or_init(Box::default)[id % GROUP]
    }
    /// The same for a look from outside, if the thread has them.
    pub fn known(&self, id: usize) -> Option<&PerCommand> {
        self.per.0[id / GROUP].get().map(|g| &g[id % GROUP])
    }
    /// Those of all commands.
    pub fn all(&self) -> impl Iterator<Item = &PerCommand> {
        self.per.0.iter().filter_map(|g| g.get()).flat_map(|g| g.iter())
    }
    /// The number of changes stays, because saves count from there.
    pub fn clear(&self) {
        for c in [
            &self.hits,
            &self.misses,
            &self.expired,
            &self.expired_fields,
            &self.evicted,
            &self.net_in,
            &self.net_out,
            &self.reads,
            &self.writes,
            &self.turns,
            &self.busy,
            &self.longest,
            &self.fullest,
        ] {
            c.clear();
        }
        self.all().for_each(|p| p.clear());
    }
}

pub struct Slow {
    pub id: u64,
    pub at: u64,
    pub us: u64,
    pub args: Vec<Vec<u8>>,
    pub addr: String,
    pub name: Vec<u8>,
}
/// Commands that took long, or came with or caused a lot of data.
#[derive(Default)]
pub struct SlowLog {
    pub list: Mutex<VecDeque<Slow>>,
    pub next: AtomicU64,
}
impl SlowLog {
    /// `us` is the time, or the number of bytes.
    #[cold]
    pub fn note(&self, t: &Thread, me: &Client, cmd: &Command, a: Args, us: u64, most: usize) {
        if most == 0 {
            return;
        }
        let cut = |(i, b): (usize, &&[u8])| {
            if crate::cmd::admin::secret(cmd, a, i) {
                return b"(redacted)".to_vec();
            }
            let mut v = b[..b.len().min(128)].to_vec();
            if b.len() > 128 {
                v.extend_from_slice(format!("... ({} more bytes)", b.len() - 128).as_bytes());
            }
            v
        };
        let shown = if a.len() > 32 { 31 } else { 32 };
        let mut args: Vec<Vec<u8>> = a.iter().enumerate().take(shown).map(cut).collect();
        if a.len() > 32 {
            args.push(format!("... ({} more arguments)", a.len() - 31).into_bytes());
        }
        let mut l = self.list.lock().unwrap();
        l.push_front(Slow {
            id: self.next.fetch_add(1, Relaxed),
            at: t.now / 1000,
            us,
            args,
            addr: me.info.addr.clone(),
            name: me.info.names.lock().unwrap().name.clone(),
        });
        l.truncate(most);
    }
}
/// A command ran for longer than one of the limits.
#[cold]
pub fn slow(t: &Thread, me: &Client, cmd: &Command, a: Args, ticks: u64) {
    let (sv, us, limit) = (srv(), clock::to_us(ticks), config::SLOW_TIME.get());
    if limit >= 0 && us >= limit as u64 && !cmd.has(flag::SKIP_SLOWLOG) {
        sv.slow[0].note(t, me, cmd, a, us, config::SLOW_LEN.size());
    }
    latency::add(if cmd.has(flag::FAST) { "fast-command" } else { "command" }, us / 1000);
}

/// Times in which commands wait: CLIENT PAUSE, and a planned change of the primary.
#[derive(Default)]
pub struct Pause {
    /// End in milliseconds since 1970 (0: none), and whether reads wait as well.
    parts: Mutex<[(u64, bool); 3]>,
    pub all: AtomicBool,
}
impl Pause {
    pub const CLIENT: usize = 0;
    pub const FAILOVER: usize = 1;
    /// The server is about to end.
    pub const END: usize = 2;
    /// Starts one, or makes it longer or stricter. When this returns no command that shall wait still runs. `me`: the
    /// thread, unless it is alone already.
    pub fn start(&self, who: usize, until: u64, all: bool, me: Option<usize>) {
        let mut p = self.parts.lock().unwrap();
        p[who] = (p[who].0.max(until), p[who].1 || all);
        self.all.store(p.iter().any(|x| x.1), SeqCst);
        srv().gate(gate::PAUSED, true);
        drop(p);
        drop(me.map(|me| srv().store.epochs.stop_world(me)));
    }
    /// Ends those that are over, or one of them now.
    pub fn end(&self, now: u64, who: Option<usize>) {
        let mut p = self.parts.lock().unwrap();
        if p.iter().all(|x| x.0 == 0) {
            return;
        }
        for (i, x) in p.iter_mut().enumerate() {
            if x.0 <= now || who == Some(i) {
                *x = (0, false);
            }
        }
        self.all.store(p.iter().any(|x| x.1), SeqCst);
        if p.iter().all(|x| x.0 == 0) {
            srv().gate(gate::PAUSED, false);
            net::resume();
        }
    }
    /// Milliseconds that are left, and why.
    pub fn left(&self, now: u64) -> Option<(usize, u64, bool)> {
        let p = self.parts.lock().unwrap();
        (0..3).filter(|i| p[*i].0 > now).max_by_key(|i| p[*i].0).map(|i| (i, p[i].0 - now, p[i].1))
    }
}
/// What happened in the last second and a half, sampled ten times in a second.
#[derive(Default)]
pub struct Rates {
    last: Mutex<Option<(u64, [u64; 6], VecDeque<[f64; 6]>)>>,
}
impl Rates {
    /// Takes the sums of now: commands, bytes in, bytes out, bytes of replication in and out, turns.
    pub fn sample(&self, now: u64, v: [u64; 6]) {
        let mut l = self.last.lock().unwrap();
        let Some((at, old, list)) = &mut *l else {
            *l = Some((now, v, VecDeque::new()));
            return;
        };
        let ms = now.saturating_sub(*at).max(1) as f64;
        list.push_back(std::array::from_fn(|i| v[i].saturating_sub(old[i]) as f64 * 1000.0 / ms));
        if list.len() > 16 {
            list.pop_front();
        }
        (*at, *old) = (now, v);
    }
    /// Per second.
    pub fn now(&self) -> [f64; 6] {
        let l = self.last.lock().unwrap();
        let Some((_, _, list)) = &*l else { return [0.0; 6] };
        std::array::from_fn(|i| list.iter().map(|x| x[i]).sum::<f64>() / list.len().max(1) as f64)
    }
    pub fn clear(&self) {
        *self.last.lock().unwrap() = None;
    }
}

pub struct Server {
    pub store: Store,
    pub table: Table,
    pub config: Config,
    pub gates: AtomicU32,
    pub workers: usize,
    pub stats: Box<[Stats]>,
    pub interest: Interest,
    pub tracking: tracking::Tracking,
    pub channels: crate::cmd::pubsub::Channels,
    pub feed: feed::Feed,
    pub log: aof::Log,
    pub acl: acl::Acl,
    pub scripts: script::Scripts,
    /// Slow commands, large requests, large replies.
    pub slow: [SlowLog; 3],
    pub slow_ticks: AtomicU64,
    pub monitors: Mutex<Vec<(u64, usize)>>,
    pub rates: Rates,
    pub save: save::State,
    pub repl: repl::Repl,
    pub link: link::Link,
    pub failover: crate::failover::Failover,
    pub group: crate::group::State,
    /// Nobody sees a change before it is in the stream, because others wait for its place there.
    pub hides: AtomicBool,
    /// Refused by the access rules: logins, commands, keys, channels.
    pub denied: [AtomicU64; 6],
    pub errors: Mutex<BTreeMap<String, u64>>,
    pub error_count: AtomicU64,
    pub us_per_tick: f64,
    pub started: u64,
    pub run_id: String,
    pub mail: Box<[net::Mailbox]>,
    pub clients: Box<[Mutex<idle::Clients>]>,
    pub client_count: AtomicU32,
    /// How many of them each thread has, also those that it was not told about yet.
    pub clients_of: Box<[AtomicU32]>,
    pub homes: crate::homes::Homes,
    pub next_client: AtomicU64,
    pub pause: Pause,
    pub connections: AtomicU64,
    pub refused: AtomicU64,
    token: AtomicBool,
    /// Changes since the last save.
    pub unsaved_from: AtomicU64,
    pub last_save: AtomicI64,
    pub passive_expire: AtomicBool,
}
static SERVER: OnceLock<Server> = OnceLock::new();
#[inline(always)]
pub fn srv() -> &'static Server {
    // SAFETY: `start` ran before any thread that calls this was made.
    unsafe { SERVER.get().unwrap_unchecked() }
}
pub fn ready() -> bool {
    SERVER.get().is_some()
}
/// 40 letters and digits by chance, as names of servers.
pub fn random_name(n: usize) -> String {
    let mut b = vec![0u8; n.div_ceil(2)];
    // SAFETY: the buffer has this many bytes.
    let got = unsafe { libc::getrandom(b.as_mut_ptr() as *mut _, b.len(), 0) };
    assert!(got == b.len() as isize, "the system gave no random bytes");
    crate::text::hex(&b)[..n].into()
}
/// Threads besides the workers. Their numbers follow those of the workers.
pub mod helper {
    /// Expiry, cleaning, packing.
    pub const TIDY: usize = 0;
    pub const MAIN: usize = 1;
    /// Writes and reads files.
    pub const SAVE: usize = 2;
    /// Follows a primary.
    pub const REPLICA: usize = 3;
    /// Serves the replicas of this server.
    pub const COPY: usize = 4;
    /// Hands keys over to other servers.
    pub const MOVE: usize = 5;
    /// Fetches keys that clients wait for from an older server.
    pub const FETCH: usize = 6;
    /// Finds all others there. The threads from `BRING` on bring them.
    pub const FILL: usize = 7;
    pub const BRING: usize = 8;
    /// Decides with other servers who leads.
    pub const GROUP: usize = 12;
    /// Passes changes on to the servers this one came from.
    pub const MIRROR: usize = 13;
    /// Finds older changes for clients that read them.
    pub const CHANGES: usize = 14;
    pub const ALL: usize = 15;
}
impl Server {
    /// Makes the one server of this process.
    pub fn start(config: Config) -> Result<&'static Server, String> {
        let workers = match config.num("threads") {
            0 => std::thread::available_parallelism().map_or(1, |n| n.get()).min(256),
            n => n as usize,
        };
        let threads = workers + helper::ALL;
        let renamed: Vec<_> = config
            .extra
            .read()
            .unwrap()
            .iter()
            .filter(|l| l[0].eq_ignore_ascii_case("rename-command") && l.len() == 3)
            .map(|l| (l[1].clone(), l[2].clone()))
            .collect();
        let mut handlers = crate::cmd::handlers();
        if config.text("group").is_empty() {
            // Only the servers of a group answer what clients ask a Sentinel.
            handlers.retain(|name, _| !name.starts_with("sentinel"));
        }
        let table = Table::new(&handlers, &renamed)?;
        assert!(table.all.len() <= COMMANDS);
        let limit = config.num("maxmemory");
        let memory = if limit > 0 { limit as u64 } else { crate::machine::all() };
        let stats = |_| Stats { ..Default::default() };
        let now = clock::now_ms();
        let seed = crate::frames::find(&config);
        let store = Store::new(threads, config.num("databases") as usize, memory, config.on("cluster-enabled"));
        let s = Server {
            store: store.with_seed(seed),
            stats: (0..threads).map(stats).collect(),
            table,
            gates: AtomicU32::new(gate::LOADING),
            workers,
            interest: Default::default(),
            tracking: Default::default(),
            channels: Default::default(),
            feed: feed::Feed::new(threads),
            log: Default::default(),
            acl: Default::default(),
            scripts: Default::default(),
            slow: Default::default(),
            slow_ticks: AtomicU64::new(u64::MAX),
            monitors: Default::default(),
            rates: Default::default(),
            save: Default::default(),
            repl: Default::default(),
            link: Default::default(),
            failover: Default::default(),
            group: crate::group::State::new(&config.text("group"), config.num("group-patience"))?,
            hides: Default::default(),
            denied: Default::default(),
            errors: Default::default(),
            error_count: Default::default(),
            us_per_tick: 1.0 / clock::rate(),
            started: now,
            run_id: random_name(40),
            mail: (0..threads).map(|_| net::Mailbox::new()).collect(),
            clients: (0..threads).map(|_| Default::default()).collect(),
            client_count: Default::default(),
            clients_of: (0..threads).map(|_| Default::default()).collect(),
            homes: crate::homes::Homes::new(),
            next_client: AtomicU64::new(1),
            pause: Default::default(),
            connections: Default::default(),
            refused: Default::default(),
            token: AtomicBool::new(false),
            unsaved_from: Default::default(),
            last_save: AtomicI64::new(now as i64 / 1000),
            passive_expire: AtomicBool::new(false),
            config,
        };
        assert!(SERVER.set(s).is_ok(), "one server for a process");
        let s = srv();
        s.adjust();
        s.look_at_expiry();
        Ok(s)
    }
    /// Brings what follows from settings up to date.
    pub fn adjust(&self) {
        let ticks = |us: i64| if us < 0 { u64::MAX } else { (us as f64 / self.us_per_tick) as u64 };
        let spike = config::LATENCY.get();
        let spike = if spike > 0 { ticks(spike.saturating_mul(1000)) } else { u64::MAX };
        self.slow_ticks.store(ticks(config::SLOW_TIME.get()).min(spike), Relaxed);
        self.look_at_disk();
        crate::log::LEVEL.store(config::LOG_LEVEL.get(), Relaxed);
        self.gate(gate::MEMORY, crate::evict::is_limited());
        self.log.adjust();
        repl::adjust();
    }
    /// Replies to changes before this place may go out.
    #[inline(always)]
    pub fn safe(&self) -> u64 {
        if self.group.on() { self.group.safe() } else { self.log.safe() }
    }
    /// Only the primary changes the data of this server.
    pub fn read_only(&self) -> bool {
        self.has(gate::REPLICA) && (config::REPLICA_READ_ONLY.on() || self.group.on())
    }
    /// Commands look at the reason only when there may be one.
    pub fn look_at_disk(&self) {
        self.gate(gate::DISK, save::disk_error().is_some());
    }
    pub fn gate(&self, bit: u32, on: bool) {
        if on {
            self.gates.fetch_or(bit, SeqCst);
        } else {
            self.gates.fetch_and(!bit, SeqCst);
        }
        if bit & (gate::REPLICA | gate::PAUSED | gate::LOADING) != 0 {
            self.look_at_expiry();
        }
    }
    /// The store removes keys whose time is over by itself, but not on a replica, not while clients are paused, and not
    /// before everything is loaded: what follows may give a key more time.
    pub fn look_at_expiry(&self) {
        // Of two that change something at once the last one sees both.
        static ONE: Mutex<()> = Mutex::new(());
        let _one = ONE.lock().unwrap();
        let off = self.passive_expire.load(SeqCst) || self.has(gate::REPLICA | gate::PAUSED | gate::LOADING);
        self.store.tidy.passive.store(off, SeqCst);
    }
    #[inline(always)]
    pub fn has(&self, bit: u32) -> bool {
        self.gates.load(Relaxed) & bit != 0
    }
    /// Sets the counters back, for CONFIG RESETSTAT. All other threads are stopped.
    pub fn forget(&self) {
        self.stats.iter().for_each(|s| s.clear());
        self.log.forget();
        for c in [&self.connections, &self.refused, &self.error_count, &self.save.count, &net::EVICTED] {
            c.store(0, Relaxed);
        }
        self.denied.iter().for_each(|c| c.store(0, Relaxed));
        self.store.tidy.expired.store(0, Relaxed);
        self.store.tidy.expired_fields.store(0, Relaxed);
        self.store.lazy_done.store(0, Relaxed);
        self.errors.lock().unwrap().clear();
        self.rates.clear();
        repl::forget();
    }
    pub fn expired(&self) -> u64 {
        self.sum(|s| &s.expired) + self.store.tidy.expired.load(Relaxed)
    }
    pub fn expired_fields(&self) -> u64 {
        self.sum(|s| &s.expired_fields) + self.store.tidy.expired_fields.load(Relaxed)
    }
    /// Counts an error reply by its first word.
    #[cold]
    pub fn failed(&self, e: &str) {
        self.error_count.fetch_add(1, Relaxed);
        let code = e.split(' ').next().unwrap_or("ERR");
        let mut m = self.errors.lock().unwrap();
        if let Some(n) = m.get_mut(code) {
            *n += 1;
        } else if m.len() < 128 {
            m.insert(code.into(), 1);
        }
    }
    /// Whether this server decides that keys are over. A replica waits for its primary to say so.
    #[inline(always)]
    pub fn may_expire(&self) -> bool {
        self.gates.load(Relaxed) & (gate::REPLICA | gate::PAUSED | gate::LOADING) == 0
    }
    pub fn lazy_expire(&self) -> bool {
        self.config.on("lazyfree-lazy-expire")
    }
    /// Only one script that may touch any key runs at a time. The caller holds no locks yet.
    pub fn take_token(&self, me: usize, patient: bool) -> bool {
        let mut n = 0;
        while self.token.swap(true, Acquire) {
            if !patient && self.has(gate::BUSY) {
                return false;
            }
            self.store.epochs.step_aside(me);
            densor_store::epoch::wait_open(&mut n);
        }
        true
    }
    pub fn give_token(&self) {
        self.token.store(false, Release)
    }
    pub fn sum(&self, f: impl Fn(&Stats) -> &Count) -> u64 {
        self.stats.iter().map(|s| f(s).get()).sum()
    }
    /// A connected client by its number, if it did something in the last second.
    pub fn client(&self, id: u64) -> Option<Arc<Info>> {
        self.clients.iter().find_map(|m| m.lock().unwrap().awake.get(&id).cloned())
    }
    /// The same, however long it is silent. What the answer points to stays right.
    pub fn any_client(&self, id: u64) -> Option<Arc<Info>> {
        self.client(id).or_else(|| (0..self.clients.len()).find_map(|t| idle::find(t, id)))
    }
    /// Those that do something, or did a moment ago. Nobody of the others waits, listens, or has output.
    pub fn awake(&self) -> Vec<Arc<Info>> {
        self.clients.iter().flat_map(|m| m.lock().unwrap().awake.values().cloned().collect::<Vec<_>>()).collect()
    }
    /// How many are silent.
    pub fn idle(&self) -> usize {
        self.clients.iter().map(|m| m.lock().unwrap().idle()).sum()
    }
    pub fn all_clients(&self) -> Vec<Arc<Info>> {
        let mut v = vec![];
        (0..self.clients.len()).for_each(|t| idle::all(t, &mut v));
        v.sort_by_key(|i| i.id);
        v.dedup_by_key(|i| i.id);
        v
    }
}
