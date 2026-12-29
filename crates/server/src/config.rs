//! Settings: a table with the names every operator of Redis or Valkey knows.
use crate::text;
use std::collections::HashMap;
use std::sync::RwLock;
use std::sync::atomic::{AtomicI64, Ordering::*};

#[derive(Clone, Copy, PartialEq, Debug)]
pub enum Kind {
    Bool,
    Int,
    Memory,
    Text,
    Choice,
}
/// A value that commands read often. It follows the setting of the same name.
pub struct Fast(&'static str, AtomicI64);
impl Fast {
    #[inline(always)]
    pub fn get(&self) -> i64 {
        self.1.load(Relaxed)
    }
    #[inline(always)]
    pub fn on(&self) -> bool {
        self.get() != 0
    }
    pub fn size(&self) -> usize {
        self.get().max(0) as usize
    }
    #[cfg(test)]
    pub fn put(&self, v: i64) {
        self.1.store(v, Relaxed)
    }
}
macro_rules! fast {
    ($($n:ident $s:literal)*) => {
        $(pub static $n: Fast = Fast($s, AtomicI64::new(0));)*
        const FAST: &[&Fast] = &[$(&$n),*];
    };
}
fast! {
    PASSWORD_HASH "acl-password-hash"
    NOTIFY "notify-keyspace-events"
    HASH_ENTRIES "hash-max-listpack-entries"
    HASH_VALUE "hash-max-listpack-value"
    SET_INTS "set-max-intset-entries"
    SET_ENTRIES "set-max-listpack-entries"
    SET_VALUE "set-max-listpack-value"
    ZSET_ENTRIES "zset-max-listpack-entries"
    ZSET_VALUE "zset-max-listpack-value"
    LIST_SIZE "list-max-listpack-size"
    STREAM_BYTES "stream-node-max-bytes"
    STREAM_ENTRIES "stream-node-max-entries"
    HLL_SPARSE "hll-sparse-max-bytes"
    MAX_BULK "proto-max-bulk-len"
    CHANGES_SIZE "change-stream-size"
    QUERY_LIMIT "client-query-buffer-limit"
    MAX_CLIENTS "maxclients"
    AUDIT_SIZE "audit-file-size"
    AUDIT_STRICT "audit-strict"
    MAX_MEMORY "maxmemory"
    MAX_POLICY "maxmemory-policy"
    GUARD "memory-guard"
    GUARD_ALL "memory-guard-total"
    MAX_SAMPLES "maxmemory-samples"
    LFU_DECAY "lfu-decay-time"
    LFU_FACTOR "lfu-log-factor"
    TIMEOUT "timeout"
    KEEPALIVE "tcp-keepalive"
    SLOW_TIME "slowlog-log-slower-than"
    SLOW_LEN "slowlog-max-len"
    LATENCY "latency-monitor-threshold"
    LATENCY_TRACKING "latency-tracking"
    BUSY_TIME "busy-reply-threshold"
    APPEND_ONLY "appendonly"
    APPEND_SYNC "appendfsync"
    RDB_COMPRESS "rdbcompression"
    RDB_CHECKSUM "rdbchecksum"
    INSTANT "instant-start"
    STOP_ON_ERROR "stop-writes-on-bgsave-error"
    REPLICA_READ_ONLY "replica-read-only"
    REPLICA_STALE "replica-serve-stale-data"
    REPLICA_FLUSH "replica-lazy-flush"
    MIN_REPLICAS "min-replicas-to-write"
    MIN_LAG "min-replicas-max-lag"
    BACKLOG "repl-backlog-size"
    REPL_PING "repl-ping-replica-period"
    REPL_TIMEOUT "repl-timeout"
    TRACKING_KEYS "tracking-table-max-keys"
    PUBSUB_DEFAULT "acl-pubsub-default"
    ACL_LOG_LEN "acllog-max-len"
    DEBUG_COMMAND "enable-debug-command"
    PROTECTED "protected-mode"
    LOG_LEVEL "loglevel"
    CLUSTER "cluster-enabled"
    PACK_VALUES "value-compression"
    CLIENT_MEMORY "maxmemory-clients"
    LOWER_EXPIRE "active-expire-effort"
    FSYNC_REWRITE "no-appendfsync-on-rewrite"
    LOAD_DELAY "key-load-delay"
    SAVE_DELAY "rdb-key-save-delay"
    DEFAULT_RESP "client-default-resp"
    ERRORS_END "propagation-error-behavior"
    SINGLE_DB "single-database"
}

/// Values of `appendfsync`, by their place in the table.
pub const ALWAYS: i64 = 1;
pub const NEVER: i64 = 2;
/// Values of `propagation-error-behavior`.
pub const PANIC: i64 = 1;
pub const PANIC_REPLICA: i64 = 2;

pub struct Item {
    pub name: &'static str,
    pub alias: &'static str,
    pub kind: Kind,
    pub default: &'static str,
    range: (i64, i64),
    pub choices: Vec<&'static str>,
    flags: &'static str,
    fast: Option<&'static Fast>,
    text: RwLock<String>,
}
impl Item {
    pub fn has(&self, flag: char) -> bool {
        self.flags.contains(flag)
    }
    pub fn text(&self) -> String {
        self.text.read().unwrap().clone()
    }
    fn number(&self, s: &str) -> i64 {
        match self.kind {
            Kind::Bool => (s == "yes") as i64,
            Kind::Int if self.has('O') => i64::from_str_radix(s, 8).unwrap_or(0),
            Kind::Int | Kind::Memory => {
                // No number is above the largest one that counts here.
                let n =
                    s.trim_end_matches('%').parse().map_or(0, |n: i128| n.clamp(i64::MIN as i128, i64::MAX as i128));
                if s.ends_with('%') { -(n as i64) } else { n as i64 }
            }
            Kind::Choice => self.choices.iter().position(|c| *c == s).unwrap_or(0) as i64,
            Kind::Text if self.name == "notify-keyspace-events" => crate::notify::classes(s).unwrap_or(0),
            Kind::Text => 0,
        }
    }
    pub fn is_default(&self, v: &str) -> bool {
        let d =
            if self.has('O') { format!("{:o}", self.default.parse::<i64>().unwrap_or(0)) } else { self.default.into() };
        d == v
    }
    /// The value in its usual form, or why it cannot be used.
    pub fn check(&self, v: &str) -> Result<String, String> {
        rules(self.name, &self.text(), self.check_kind(v)?)
    }
    fn check_kind(&self, v: &str) -> Result<String, String> {
        let (low, high) = self.range;
        let within = |n: i64| {
            if n < low || n > high {
                return Err(format!("argument must be between {low} and {high} inclusive"));
            }
            Ok(())
        };
        match self.kind {
            Kind::Bool => match v.to_ascii_lowercase().as_str() {
                x @ ("yes" | "no") => Ok(x.into()),
                _ => Err("argument must be 'yes' or 'no'".into()),
            },
            Kind::Choice => {
                let l = v.to_ascii_lowercase();
                if self.has('A') {
                    let known = |w: &str| self.choices.contains(&w);
                    if l.trim().is_empty() || !l.split_whitespace().all(known) {
                        return Err(self.one_of());
                    }
                    // Always in the same order, whatever the order they came in.
                    let given = |c: &&&str| l.split_whitespace().any(|w| w == **c);
                    return Ok(self.choices.iter().filter(given).copied().collect::<Vec<_>>().join(" "));
                }
                self.choices.iter().find(|c| c.eq_ignore_ascii_case(v)).map(|c| c.to_string()).ok_or(self.one_of())
            }
            Kind::Int if self.has('O') => {
                let n = i64::from_str_radix(v, 8).map_err(|_| "argument couldn't be parsed into an integer")?;
                within(n)?;
                Ok(format!("{n:o}"))
            }
            Kind::Int => {
                let n: i64 = v.parse().map_err(|_| "argument couldn't be parsed into an integer")?;
                within(n)?;
                Ok(n.to_string())
            }
            Kind::Memory => {
                if self.has('%')
                    && let Some(n) = v.strip_suffix('%')
                {
                    return match n.parse::<i64>() {
                        Ok(n) if (0..=-low).contains(&n) => Ok(format!("{n}%")),
                        Ok(_) => Err(format!("percentage argument must be less or equal to {}", -low)),
                        _ => Err("argument must be a memory or percent value".into()),
                    };
                }
                let kind = if self.has('%') { "memory or percent" } else { "memory" };
                let n = text::memory(v.as_bytes()).ok_or(format!("argument must be a {kind} value"))?;
                if n < 0 {
                    return Err(format!("argument must be a {kind} value"));
                }
                within(n.min(i64::MAX as i128) as i64)?;
                Ok(n.to_string())
            }
            Kind::Text if self.name == "notify-keyspace-events" => crate::notify::classes(v)
                .map(crate::notify::letters)
                .ok_or("Invalid event class character. Use 'Ag$lshzxeKEtmdn'.".into()),
            Kind::Text => Ok(v.into()),
        }
    }
    fn one_of(&self) -> String {
        format!("argument(s) must be one of the following: {}", self.choices.join(", "))
    }
    /// Stores a value that went through `check`.
    pub fn put(&self, v: &str) {
        if let Some(f) = self.fast {
            f.1.store(self.number(v), Relaxed);
        }
        *self.text.write().unwrap() = v.into();
    }
}
pub struct Config {
    pub items: Vec<Item>,
    names: HashMap<&'static str, usize>,
    /// The file the server was started with.
    pub file: RwLock<Option<String>>,
    /// Lines of the file that are not settings of this table: users and renamed commands.
    pub extra: RwLock<Vec<Vec<String>>>,
    /// A line with a save point was there.
    saves: std::sync::atomic::AtomicBool,
}
impl Default for Config {
    fn default() -> Self {
        let mut items = vec![];
        for l in include_str!("config.tsv").lines() {
            let mut f = l.split('\t');
            let mut next = || f.next().unwrap_or("");
            let (names, kind, default, range, flags) = (next(), next(), next(), next(), next());
            let (name, alias) = names.split_once('/').unwrap_or((names, ""));
            let kind = match kind {
                "b" => Kind::Bool,
                "i" => Kind::Int,
                "m" => Kind::Memory,
                "e" => Kind::Choice,
                _ => Kind::Text,
            };
            let limits = range.split_once("..").map(|(a, b)| (a.parse().unwrap_or(0), b.parse().unwrap_or(i64::MAX)));
            let x = Item {
                name,
                alias,
                kind,
                default,
                range: limits.unwrap_or((0, i64::MAX)),
                choices: if kind == Kind::Choice { range.split(',').collect() } else { vec![] },
                flags,
                fast: FAST.iter().find(|f| f.0 == name || f.0 == alias).copied(),
                text: RwLock::default(),
            };
            let default = if kind == Kind::Int && x.has('O') {
                format!("{:o}", default.parse::<i64>().unwrap_or(0))
            } else {
                default.into()
            };
            x.put(&default);
            items.push(x);
        }
        let mut names = HashMap::new();
        for (i, x) in items.iter().enumerate() {
            names.insert(x.name, i);
            if !x.alias.is_empty() {
                names.insert(x.alias, i);
            }
        }
        assert!(FAST.iter().all(|f| names.contains_key(f.0)), "a setting is missing in the table");
        Config { items, names, file: Default::default(), extra: Default::default(), saves: Default::default() }
    }
}
impl Config {
    pub fn find(&self, name: &str) -> Option<&Item> {
        self.names.get(name.to_ascii_lowercase().as_str()).map(|i| &self.items[*i])
    }
    pub fn text(&self, name: &str) -> String {
        self.find(name).expect("a known setting").text()
    }
    pub fn num(&self, name: &str) -> i64 {
        let i = self.find(name).expect("a known setting");
        i.number(&i.text.read().unwrap())
    }
    pub fn on(&self, name: &str) -> bool {
        self.num(name) != 0
    }
    /// Reads one line of a file or of the command line.
    pub fn line(&self, words: &[String]) -> Result<(), String> {
        let name = words[0].to_ascii_lowercase();
        if LINES.contains(&&name[..]) || is_idle(&name) {
            self.extra.write().unwrap().push(words.to_vec());
            return Ok(());
        }
        match is_missed(&name, &words[1..].join(" ")) {
            Some(true) => return Err("Densor does not have this. Remove the line if you can do without it".into()),
            Some(false) => return Ok(()),
            None => {}
        }
        let x = self.find(&name).ok_or("Bad directive or wrong number of arguments")?;
        let value = words[1..].join(" ");
        // A `save` without a value turns snapshots off.
        if x.name == "replicaof" && words.len() != 3
            || words.len() == 1 && !x.has('A')
            || (words.len() > 2 && !(x.kind == Kind::Text || x.has('A')))
        {
            return Err("wrong number of arguments".into());
        }
        let mut new = x.check(&value)?;
        if x.name == "save" && !value.is_empty() && self.saves.swap(true, Relaxed) {
            // Several lines add up. The first one takes the place of the default.
            new = format!("{} {new}", x.text()).trim().to_string();
        }
        x.put(&new);
        Ok(())
    }
}
/// Lines of a file that are not settings.
const LINES: [&str; 5] = ["user", "role", "rename-command", "loadmodule", "include"];
/// Settings of Redis 8, Valkey and KeyDB that mean nothing here, so a file with them works as it is.
const IDLE: &str = "\
    active-client-balancing allow-rdb-resize-op allow-write-during-load aof-load-corrupt-tail-max-size \
    array-slice-size array-sparse-kmax array-sparse-kmin backup-sealed-ttl backupdirname \
    bitmap-default-roaring cluster-bus-port-protected-mode cluster-compatibility-sample-ratio \
    cluster-slot-migration-handoff-max-lag-bytes cluster-slot-migration-write-pause-timeout delete-on-evict \
    enable-async-commands enable-async-rehash enable-keydb-fastsync enable-motd flash-disable-key-cache \
    force-backlog-disk-reserve force-eviction-percent hash-max-template-entries hash-min-template-entries \
    hash-rdb-load-max-template-entries hash-rdb-load-min-template-entries \
    hash-rdb-load-template-disassembly-threshold io-threads-client-types key-memory-histograms \
    loading-process-events-interval-keys lookahead lua-replicate-commands max-rand-count max-snapshot-slip \
    maxstorage min-clients-per-thread multi-master-no-forward multithread-load-enabled off-cpu-tracking \
    overload-protect-percent prefetch-enabled rdma-completion-vector rdma-rx-size repl-backlog-disk-reserve \
    replica-full-sync-buffer-limit replica-quorum replica-weighting-factor sanitize-dump-payload \
    scratch-file-path semi-ordered-set-bucket-size server-thread-affinity server-threads \
    slowlog-entry-max-argc slowlog-entry-max-string-len soft-shutdown storage-cache-mode storage-flush-period \
    storage-provider-options stream-idmp-duration stream-idmp-maxsize stream-stats testmode \
    time-thread-priority use-fork vset-force-single-threaded-execution";
pub fn is_idle(name: &str) -> bool {
    IDLE.split(' ').any(|x| x.eq_ignore_ascii_case(name))
}
/// Others that somebody may count on. A file with one of them is refused unless it says no.
const NEEDED: [&str; 10] = [
    "active-replica",
    "db-s3-object",
    "multi-master",
    "preload-file",
    "rdma-bind",
    "rdma-port",
    "storage-provider",
    "tls-allowlist",
    "tls-expected-peer-name",
    "tls-rotation",
];
/// Whether somebody counts on one of these. None: it is another setting.
pub fn is_missed(name: &str, value: &str) -> Option<bool> {
    let off = value.split(' ').all(|w| matches!(&w.to_ascii_lowercase()[..], "" | "no" | "0"));
    NEEDED.contains(&name).then_some(!off)
}
/// Rules that only some settings have.
fn rules(name: &str, old: &str, v: String) -> Result<String, String> {
    let w: Vec<&str> = v.split_whitespace().collect();
    match name {
        "save" => {
            let fits = |(i, x): (usize, &&str)| x.parse::<i64>().is_ok_and(|n| n >= (i % 2 == 0) as i64);
            if w.len() % 2 != 0 || !w.iter().enumerate().all(fits) {
                return Err("Invalid save parameters".into());
            }
            Ok(w.join(" "))
        }
        "client-output-buffer-limit" => limits(old, &v),
        "audit-events" => crate::audit::events(&v),
        "hz" => Ok(v.parse::<i64>().unwrap_or(10).clamp(1, 500).to_string()),
        "dbfilename" | "appendfilename" if v.contains('/') => Err(format!("{name} can't be a path, just a filename")),
        "appenddirname" if v.contains('/') => Err("appenddirname can't be a path, just a dirname".into()),
        "latency-tracking-info-percentiles" => {
            let Ok(n) = w.iter().map(|x| x.parse::<f64>()).collect::<Result<Vec<_>, _>>() else {
                return Err("Invalid latency-tracking-info-percentiles parameters".into());
            };
            if n.iter().any(|x| !(0.0..=100.0).contains(x)) {
                return Err("latency-tracking-info-percentiles parameters should sit between [0.0,100.0]".into());
            }
            let l: Vec<String> = n.iter().map(|x| text::lossy(&text::show_text(*x))).collect();
            Ok(l.join(" "))
        }
        "replicaof" => match v.rsplit_once(' ') {
            Some((_, port)) if port.parse::<u16>().is_err() && !v.eq_ignore_ascii_case("no one") => {
                Err("Invalid master port".into())
            }
            _ => Ok(v),
        },
        "oom-score-adj-values" => {
            if w.len() != 3 {
                return Err("wrong number of arguments".into());
            }
            if !w.iter().all(|x| x.parse::<i64>().is_ok_and(|n| (-2000..=2000).contains(&n))) {
                return Err("Invalid oom-score-adj-values, elements must be between -2000 and 2000.".into());
            }
            Ok(w.join(" "))
        }
        _ => Ok(v),
    }
}
/// Puts new limits of some client classes into the list of all.
pub fn limits(old: &str, new: &str) -> Result<String, String> {
    let w: Vec<_> = new.split_whitespace().collect();
    if w.len() % 4 != 0 {
        return Err("Wrong number of arguments in buffer limit configuration.".into());
    }
    let mut all: Vec<Vec<String>> = old
        .split_whitespace()
        .collect::<Vec<_>>()
        .chunks(4)
        .map(|c| c.iter().map(|s| s.to_string()).collect())
        .collect();
    for c in w.chunks(4) {
        let class = match c[0].to_ascii_lowercase().as_str() {
            "normal" => 0,
            "slave" | "replica" => 1,
            "pubsub" => 2,
            _ => return Err("Invalid client class specified in buffer limit configuration.".into()),
        };
        let size = |s: &str| text::memory(s.as_bytes()).filter(|n| *n >= 0).and_then(|n| i64::try_from(n).ok());
        let (Some(hard), Some(soft), Some(secs)) = (size(c[1]), size(c[2]), size(c[3])) else {
            return Err("Error in hard, soft or soft_seconds setting in buffer limit configuration.".into());
        };
        all[class][1..].clone_from_slice(&[hard.to_string(), soft.to_string(), secs.to_string()]);
    }
    Ok(all.concat().join(" "))
}
