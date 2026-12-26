//! State that all threads share.
use crate::client::Info;
use crate::command::Table;
use crate::config::Config;
use crate::interest::Interest;
use crate::{acl, clock, config, feed, net, script, tracking};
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
    pub const CLUSTER: u32 = 1 << 3;
    pub const MONITOR: u32 = 1 << 4;
    pub const PAUSED: u32 = 1 << 5;
    /// The last save or write to the log failed.
    pub const DISK: u32 = 1 << 6;
    pub const MIN_REPLICAS: u32 = 1 << 7;
    /// A script runs for longer than it should.
    pub const BUSY: u32 = 1 << 8;
}

/// A counter that one thread changes and all may read.
#[derive(Default)]
pub struct Count(AtomicU64);
impl Count {
    #[inline(always)]
    pub fn add(&self, n: u64) {
        self.0.store(self.0.load(Relaxed).wrapping_add(n), Relaxed)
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
}
impl PerCommand {
    #[inline]
    pub fn note(&self, v: u64) {
        let h = self.times.get_or_init(|| (0..BUCKETS).map(|_| AtomicU32::new(0)).collect());
        let i = if v < 16 {
            v as usize
        } else {
            let e = 63 - v.leading_zeros() as usize;
            (e - 3) * 16 + (v >> (e - 4) & 15) as usize
        };
        let c = &h[i.min(BUCKETS - 1)];
        c.store(c.load(Relaxed).wrapping_add(1), Relaxed);
    }
    /// Adds the counts to `into`.
    pub fn times(&self, into: &mut [u64]) {
        if let Some(h) = self.times.get() {
            h.iter().zip(into).for_each(|(c, o)| *o += c.load(Relaxed) as u64);
        }
    }
    pub fn clear(&self) {
        [&self.calls, &self.ticks, &self.failed, &self.rejected].iter().for_each(|c| c.clear());
        if let Some(h) = self.times.get() {
            h.iter().for_each(|c| c.store(0, Relaxed));
        }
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
    pub hits: Count,
    pub misses: Count,
    pub expired: Count,
    pub expired_fields: Count,
    pub evicted: Count,
    pub dirty: Count,
    pub net_in: Count,
    pub net_out: Count,
    pub reads: Count,
    pub writes: Count,
    pub per: Box<[PerCommand]>,
}

pub struct Slow {
    pub id: u64,
    pub at: u64,
    pub us: u64,
    pub args: Vec<Vec<u8>>,
    pub addr: String,
    pub name: Vec<u8>,
}
#[derive(Default)]
pub struct SlowLog {
    pub list: Mutex<VecDeque<Slow>>,
    pub next: AtomicU64,
}
impl SlowLog {
    #[cold]
    pub fn note(&self, t: &crate::exec::Thread, me: &crate::client::Client, a: crate::exec::Args, ticks: u64) {
        let us = clock::to_us(ticks);
        let limit = config::SLOW_TIME.get();
        if limit < 0 || us < limit as u64 {
            return;
        }
        let cut = |b: &&[u8]| {
            let mut v = b[..b.len().min(128)].to_vec();
            if b.len() > 128 {
                v.extend_from_slice(format!("... ({} more bytes)", b.len() - 128).as_bytes());
            }
            v
        };
        let mut args: Vec<Vec<u8>> = a.iter().take(if a.len() > 32 { 31 } else { 32 }).map(cut).collect();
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
        l.truncate(config::SLOW_LEN.size());
    }
}

/// CLIENT PAUSE and the pause of a failover.
#[derive(Default)]
pub struct Pause {
    pub until: AtomicU64,
    pub all: AtomicBool,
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
    pub acl: acl::Acl,
    pub scripts: script::Scripts,
    pub slow: SlowLog,
    pub slow_ticks: AtomicU64,
    pub errors: Mutex<BTreeMap<String, u64>>,
    pub error_count: AtomicU64,
    pub us_per_tick: f64,
    pub started: u64,
    pub run_id: String,
    pub mail: Box<[net::Mailbox]>,
    pub clients: Box<[Mutex<BTreeMap<u64, Arc<Info>>>]>,
    pub client_count: AtomicU32,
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
/// Threads besides the workers: background work, snapshots, the main thread, replication.
pub const HELPERS: usize = 6;
impl Server {
    /// Makes the one server of this process.
    pub fn start(config: Config) -> &'static Server {
        let workers = match config.num("threads") {
            0 => std::thread::available_parallelism().map_or(1, |n| n.get()).min(256),
            n => n as usize,
        };
        let threads = workers + HELPERS;
        let renamed: Vec<_> = config
            .extra
            .read()
            .unwrap()
            .iter()
            .filter(|l| l[0].eq_ignore_ascii_case("rename-command") && l.len() == 3)
            .map(|l| (l[1].clone(), l[2].clone()))
            .collect();
        let table = Table::new(&crate::cmd::handlers(), &renamed);
        let limit = config.num("maxmemory");
        let memory = if limit > 0 { limit as u64 } else { machine_memory() };
        let stats = |_| Stats { per: table.all.iter().map(|_| PerCommand::default()).collect(), ..Default::default() };
        let now = clock::now_ms();
        let s = Server {
            store: Store::new(threads, config.num("databases") as usize, memory, config.on("cluster-enabled")),
            stats: (0..threads).map(stats).collect(),
            table,
            gates: AtomicU32::new(gate::LOADING),
            workers,
            interest: Default::default(),
            tracking: Default::default(),
            channels: Default::default(),
            feed: Default::default(),
            acl: acl::Acl::new(&config),
            scripts: Default::default(),
            slow: Default::default(),
            slow_ticks: AtomicU64::new(u64::MAX),
            errors: Default::default(),
            error_count: Default::default(),
            us_per_tick: 1.0 / clock::rate(),
            started: now,
            run_id: random_name(40),
            mail: (0..workers).map(|_| net::Mailbox::new()).collect(),
            clients: (0..workers).map(|_| Default::default()).collect(),
            client_count: Default::default(),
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
        s
    }
    /// Brings what follows from settings up to date.
    pub fn adjust(&self) {
        let t = config::SLOW_TIME.get();
        self.slow_ticks.store(if t < 0 { u64::MAX } else { (t as f64 / self.us_per_tick) as u64 }, Relaxed);
        self.gate(gate::MEMORY, config::MAX_MEMORY.on());
        self.gate(gate::CLUSTER, config::CLUSTER.on());
    }
    pub fn gate(&self, bit: u32, on: bool) {
        if on {
            self.gates.fetch_or(bit, SeqCst);
        } else {
            self.gates.fetch_and(!bit, SeqCst);
        }
    }
    #[inline(always)]
    pub fn has(&self, bit: u32) -> bool {
        self.gates.load(Relaxed) & bit != 0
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
    pub fn take_token(&self, me: usize) {
        let mut n = 0;
        while self.token.swap(true, Acquire) {
            self.store.epochs.step_aside(me);
            densor_store::epoch::wait(&mut n);
        }
    }
    pub fn give_token(&self) {
        self.token.store(false, Release)
    }
    pub fn sum(&self, f: impl Fn(&Stats) -> &Count) -> u64 {
        self.stats.iter().map(|s| f(s).get()).sum()
    }
    /// A connected client by its number.
    pub fn client(&self, id: u64) -> Option<Arc<Info>> {
        self.clients.iter().find_map(|m| m.lock().unwrap().get(&id).cloned())
    }
    pub fn all_clients(&self) -> Vec<Arc<Info>> {
        let mut v: Vec<_> =
            self.clients.iter().flat_map(|m| m.lock().unwrap().values().cloned().collect::<Vec<_>>()).collect();
        v.sort_by_key(|i| i.id);
        v
    }
}
/// Memory of the machine, or of the container if that has less.
pub fn machine_memory() -> u64 {
    // SAFETY: plain questions to the system.
    let all = unsafe { libc::sysconf(libc::_SC_PHYS_PAGES) as u64 * libc::sysconf(libc::_SC_PAGESIZE) as u64 };
    let limit = std::fs::read_to_string("/sys/fs/cgroup/memory.max").ok().and_then(|s| s.trim().parse().ok());
    all.min(limit.unwrap_or(u64::MAX)).max(1 << 28)
}
