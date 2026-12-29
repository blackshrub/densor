//! What the server tells about itself.
use super::admin::{help, no_sub};
use super::{List, is};
use crate::client::state;
use crate::exec::{Args, Ctx, NOT_INT, Res, SYNTAX};
use crate::link::Upstream;
use crate::server::{BUCKETS, bucket_top, gate, srv};
use crate::{clock, config, latency, memory, script, text};
use densor_store::gather;
use std::fmt::{Display, Write};
use std::sync::atomic::Ordering::*;

/// The version of Redis whose commands and replies clients may expect.
pub const VERSION: &str = "7.2.4";
pub const OWN: &str = env!("CARGO_PKG_VERSION");

pub const LIST: List = &[
    ("info", |c, a| {
        c.me.show();
        let t = info(c, &a[1..]);
        c.out.verbatim("txt", t.as_bytes());
        Ok(())
    }),
    ("time", |c, _| {
        let us = c.t.now_us();
        c.out.texts(&[(us / 1_000_000).to_string(), (us % 1_000_000).to_string()]);
        Ok(())
    }),
    ("lastsave", |c, _| {
        c.out.int(c.sv.last_save.load(Relaxed));
        Ok(())
    }),
    ("role", role),
    ("lolwut", |c, _| {
        let art = "\
       o---------------o\n      / \\             / \\\n     /   \\           /   \\\n    /     o---------o     \\\n   o------+  many    +------o\n    \\     o  keys,   o     /\n     \\   / \\ little / \\   /\n      \\ /   \\ room /   \\ /\n       o-----o----o-----o\n";
        c.out.verbatim("txt", format!("{art}\nDensor ver. {OWN}\n").as_bytes());
        Ok(())
    }),
    ("memory", |c, _| Err(no_sub(c.cmd))),
    ("memory|help", help),
    ("memory|usage", memory_usage),
    ("memory|stats", memory_stats),
    ("memory|doctor", |c, _| {
        let t = memory_doctor();
        c.out.verbatim("txt", t.as_bytes());
        Ok(())
    }),
    ("memory|purge", |c, _| {
        memory::purge();
        c.out.ok();
        Ok(())
    }),
    ("memory|malloc-stats", |c, _| {
        c.out.verbatim("txt", &memory::allocator_text());
        Ok(())
    }),
    ("latency", |c, _| Err(no_sub(c.cmd))),
    ("latency|help", help),
    ("latency|latest", |c, _| {
        let all = latency::all();
        c.out.array(all.len());
        for (n, s) in all {
            let last = s.samples.back().copied().unwrap_or_default();
            c.out.array(4);
            c.out.text(n);
            [last.0, last.1, s.max].iter().for_each(|v| c.out.int(*v as i64));
        }
        Ok(())
    }),
    ("latency|history", |c, a| {
        let s = latency::all().remove(text::lossy(a[2]).as_str()).unwrap_or_default();
        c.out.array(s.samples.len());
        for (t, ms) in s.samples {
            c.out.array(2);
            c.out.int(t as i64);
            c.out.int(ms as i64);
        }
        Ok(())
    }),
    ("latency|graph", |c, a| {
        let n = text::lossy(a[2]);
        let s = latency::all().remove(n.as_str()).ok_or(format!("ERR No samples available for event '{n}'"))?;
        c.out.verbatim("txt", graph(&n, &s).as_bytes());
        Ok(())
    }),
    ("latency|reset", |c, a| {
        let n = if a.len() == 2 {
            latency::reset(None)
        } else {
            a[2..].iter().map(|e| latency::reset(Some(&text::lossy(e)))).sum()
        };
        c.out.int(n as i64);
        Ok(())
    }),
    ("latency|doctor", |c, _| {
        let t = latency_doctor();
        c.out.verbatim("txt", t.as_bytes());
        Ok(())
    }),
    ("latency|histogram", histogram),
    ("slowlog", |c, _| Err(no_sub(c.cmd))),
    ("slowlog|help", help),
    ("slowlog|get", |c, a| slow_get(c, a.get(2).copied(), 0)),
    ("slowlog|len", |c, _| {
        c.out.int(c.sv.slow[0].list.lock().unwrap().len() as i64);
        Ok(())
    }),
    ("slowlog|reset", |c, _| {
        c.sv.slow[0].list.lock().unwrap().clear();
        c.out.ok();
        Ok(())
    }),
    ("commandlog", |c, _| Err(no_sub(c.cmd))),
    ("commandlog|help", help),
    ("commandlog|get", |c, a| {
        let k = log_kind(a[3])?;
        slow_get(c, Some(a[2]), k)
    }),
    ("commandlog|len", |c, a| {
        c.out.int(c.sv.slow[log_kind(a[2])?].list.lock().unwrap().len() as i64);
        Ok(())
    }),
    ("commandlog|reset", |c, a| {
        c.sv.slow[log_kind(a[2])?].list.lock().unwrap().clear();
        c.out.ok();
        Ok(())
    }),
    ("module", |c, _| Err(no_sub(c.cmd))),
    ("module|help", help),
    ("module|list", |c, _| {
        c.out.array(0);
        Ok(())
    }),
    ("module|load", |_, _| Err(NO_MODULES.into())),
    ("module|loadex", |_, _| Err(NO_MODULES.into())),
    ("module|unload", |_, _| Err("ERR Error unloading module: no such module with that name".into())),
];
const NO_MODULES: &str = "ERR Error loading the extension. This server cannot load modules.";
fn log_kind(b: &[u8]) -> Res<usize> {
    let kinds = ["slow", "large-request", "large-reply"];
    kinds
        .iter()
        .position(|k| is(b, k))
        .ok_or("ERR type should be one of the following: slow, large-request, large-reply".into())
}
fn slow_get(c: &mut Ctx, count: Option<&[u8]>, kind: usize) -> Res {
    let n = count.map_or(Ok(10), |b| text::int(b).ok_or(NOT_INT))?;
    if n < -1 {
        return Err("ERR count should be greater than or equal to -1".into());
    }
    let l = c.sv.slow[kind].list.lock().unwrap();
    let n = if n < 0 { l.len() } else { l.len().min(n as usize) };
    c.out.array(n);
    for s in l.iter().take(n) {
        c.out.array(6);
        [s.id, s.at, s.us].iter().for_each(|v| c.out.int(*v as i64));
        c.out.texts(&s.args);
        c.out.text(&s.addr);
        c.out.bulk(&s.name);
    }
    Ok(())
}
fn role(c: &mut Ctx, _: Args) -> Res {
    let up = crate::link::upstream();
    // In a group a server can wait for the choice of a leader.
    let none = || Upstream { host: String::new(), port: 0, state: "connect", offset: -1 };
    if let Some(l) = up.or_else(|| c.sv.has(gate::REPLICA).then(none)) {
        c.out.array(5);
        c.out.text("slave");
        c.out.text(&l.host);
        c.out.int(l.port as i64);
        c.out.text(l.state);
        c.out.int(l.offset);
        return Ok(());
    }
    let l: Vec<_> = crate::repl::replicas().into_iter().filter(|r| r.online).collect();
    c.out.array(3);
    c.out.text("master");
    c.out.int(c.sv.feed.position() as i64);
    c.out.array(l.len());
    for r in l {
        c.out.texts(&[r.ip, r.port.to_string(), r.offset.to_string()]);
    }
    Ok(())
}

// ---- INFO

/// Takes the numbers, each with its name.
struct Page<'a>(&'a mut dyn FnMut(&str, &dyn Display));
impl Page<'_> {
    fn put(&mut self, k: &str, v: impl Display) {
        (self.0)(k, &v);
    }
    fn size(&mut self, k: &str, v: u64) {
        self.put(k, v);
        self.put(&format!("{k}_human"), text::human_size(v));
    }
    fn share(&mut self, k: &str, part: u64, whole: u64) {
        self.put(k, format_args!("{:.2}%", part as f64 * 100.0 / whole.max(1) as f64));
    }
}
const DEFAULT: [&str; 13] = [
    "server",
    "clients",
    "memory",
    "persistence",
    "stats",
    "replication",
    "group",
    "changes",
    "cpu",
    "module_list",
    "errorstats",
    "cluster",
    "keyspace",
];
const ALL: [&str; 16] = [
    "server",
    "tls",
    "clients",
    "memory",
    "persistence",
    "stats",
    "replication",
    "group",
    "changes",
    "cpu",
    "module_list",
    "commandstats",
    "errorstats",
    "latencystats",
    "cluster",
    "keyspace",
];
pub fn info(c: &Ctx, words: &[&[u8]]) -> String {
    let words: Vec<String> = words.iter().map(|w| text::lossy(w).to_ascii_lowercase()).collect();
    let has = |w: &str| words.iter().any(|x| x == w);
    let everything = has("everything");
    let mut o = String::new();
    // Not every server has something to say about these.
    let there = |s: &&str| (*s != "group" || c.sv.group.on()) && (*s != "changes" || crate::changes::on());
    for s in ALL.into_iter().chain(["debug"]).filter(there) {
        let usual = words.is_empty() || has("default");
        let on = has(s)
            || (usual && DEFAULT.contains(&s))
            || (has("all") && s != "module_list" && s != "debug")
            || (everything && s != "debug")
            || (s == "module_list" && has("modules"));
        if on {
            if !o.is_empty() {
                o.push_str("\r\n");
            }
            section(c, s, &mut o);
        }
    }
    o
}
fn section(c: &Ctx, name: &str, o: &mut String) {
    let mut title = name[..1].to_uppercase() + &name[1..];
    title = match name {
        "cpu" | "tls" => name.to_uppercase(),
        "module_list" => "Modules".into(),
        _ => title,
    };
    let _ = write!(o, "# {title}\r\n");
    let mut line = |k: &str, v: &dyn Display| {
        let _ = write!(o, "{k}:{v}\r\n");
    };
    let p = &mut Page(&mut line);
    match name {
        "server" => about_server(p),
        "tls" => about_tls(p),
        "clients" => about_clients(p),
        "memory" => about_memory(p),
        "persistence" => about_disk(p),
        "stats" => about_work(p),
        "replication" => crate::repl::info(&mut |k, v| p.put(k, v)),
        "group" => crate::group::info().into_iter().for_each(|(k, v)| p.put(&k, v)),
        "changes" => crate::changes::info(&mut |k, v| p.put(k, v)),
        "cpu" => about_cpu(p),
        "debug" => {
            let most =
                |f: fn(&crate::server::Stats) -> &crate::server::Count| c.sv.stats.iter().map(|s| f(s).get()).max();
            p.put("eventloop_duration_aof_sum", 0);
            p.put("eventloop_duration_cron_sum", clock::to_us(crate::cron::BUSY.load(Relaxed)));
            p.put("eventloop_duration_max", clock::to_us(most(|s| &s.longest).unwrap_or(0)));
            p.put("eventloop_cmd_per_cycle_max", most(|s| &s.fullest).unwrap_or(0));
        }
        "commandstats" => {
            for (name, [calls, us, failed, refused]) in commands() {
                let each = us as f64 / calls.max(1) as f64;
                p.put(
                    &format!("cmdstat_{name}"),
                    format_args!(
                        "calls={calls},usec={us},usec_per_call={each:.2},rejected_calls={refused},failed_calls={failed}"
                    ),
                );
            }
        }
        "errorstats" => {
            for (k, n) in c.sv.errors.lock().unwrap().iter() {
                p.put(&format!("errorstat_{}", k.replace([':', '\n', '\r'], "_")), format_args!("count={n}"));
            }
        }
        "latencystats" => {
            let t = c.sv.config.text("latency-tracking-info-percentiles");
            let want: Vec<(f64, &str)> = t.split_whitespace().filter_map(|w| Some((w.parse().ok()?, w))).collect();
            if want.is_empty() {
                return;
            }
            for cmd in &c.sv.table.all {
                let Some(h) = times(cmd.id) else { continue };
                let v: Vec<String> = want
                    .iter()
                    .map(|(q, _)| {
                        let q_text = String::from_utf8(text::show_text(*q)).unwrap();
                        format!("p{q_text}={:.3}", percentile(&h, *q) as f64 / clock::rate())
                    })
                    .collect();
                p.put(&format!("latency_percentiles_usec_{}", cmd.name), v.join(","));
            }
        }
        "cluster" => p.put("cluster_enabled", config::CLUSTER.on() as u8),
        "keyspace" => {
            for n in 0..c.s.dbs() {
                if let Some(d) = c.s.db_if(n).filter(|d| d.len() > 0) {
                    p.put(&format!("db{n}"), format_args!("keys={},expires={},avg_ttl=0", d.len(), d.timed()));
                }
            }
        }
        _ => {}
    }
}
/// Everything that needs no client to ask for it, by the names that INFO uses.
pub fn fields(f: &mut dyn FnMut(&str, &dyn Display)) {
    let p = &mut Page(f);
    let all: [fn(&mut Page); 7] =
        [about_server, about_clients, about_memory, about_disk, about_work, about_cpu, about_tls];
    all.iter().for_each(|about| about(p));
    crate::repl::info(&mut |k, v| p.put(k, v));
    crate::group::info().into_iter().for_each(|(k, v)| p.put(&k, v));
}
/// The commands that somebody sent: calls, microseconds, failures and refusals.
pub fn commands() -> Vec<(String, [u64; 4])> {
    let used = srv().table.all.iter().map(|x| (x, totals(x.id))).filter(|x| x.1[0] + x.1[2] + x.1[3] > 0);
    let name = |n: &str| n.replace(['#', ':', '\n', '\r'], "_");
    used.map(|(x, [calls, ticks, failed, no])| (name(&x.name), [calls, clock::to_us(ticks), failed, no])).collect()
}
/// Calls, ticks, failures and refusals of a command, over all threads.
fn totals(id: usize) -> [u64; 4] {
    let mut n = [0; 4];
    for s in &srv().stats {
        let Some(x) = s.known(id) else { continue };
        for (n, c) in n.iter_mut().zip([&x.calls, &x.ticks, &x.failed, &x.rejected]) {
            *n += c.get();
        }
    }
    n
}
/// How often a command took how long. None when it never ran.
pub fn times(id: usize) -> Option<Vec<u64>> {
    let mut h = vec![0; BUCKETS];
    srv().stats.iter().filter_map(|s| s.known(id)).for_each(|x| x.times(&mut h));
    h.iter().any(|n| *n > 0).then_some(h)
}
pub fn percentile(h: &[u64], q: f64) -> u64 {
    let all: u64 = h.iter().sum();
    let want = ((all as f64 * q / 100.0).ceil() as u64).max(1);
    let mut n = 0;
    for (i, c) in h.iter().enumerate() {
        n += c;
        if n >= want {
            return bucket_top(i);
        }
    }
    bucket_top(BUCKETS - 1)
}
fn about_server(p: &mut Page) {
    let sv = srv();
    let now = clock::now_us();
    let up = (now / 1000).saturating_sub(sv.started) / 1000;
    // SAFETY: the call fills the structure with texts that end with a zero.
    let os = unsafe {
        let mut u: libc::utsname = std::mem::zeroed();
        libc::uname(&mut u);
        let t = |b: &[libc::c_char]| std::ffi::CStr::from_ptr(b.as_ptr()).to_string_lossy().into_owned();
        format!("{} {} {}", t(&u.sysname), t(&u.release), t(&u.machine))
    };
    p.put("redis_version", VERSION);
    p.put("server_name", "densor");
    p.put("densor_version", OWN);
    p.put("redis_git_sha1", "00000000");
    p.put("redis_git_dirty", 0);
    p.put("redis_build_id", "0");
    p.put("redis_mode", if config::CLUSTER.on() { "cluster" } else { "standalone" });
    p.put("os", os);
    p.put("arch_bits", 64);
    p.put("monotonic_clock", format_args!("processor @ {:.0} ticks/us", clock::rate()));
    let rings = crate::ring::WORKERS.load(Relaxed) > 0;
    p.put("multiplexing_api", if rings { "io_uring" } else { "epoll" });
    p.put("atomicvar_api", "builtin");
    p.put("gcc_version", "0.0.0");
    p.put("process_id", std::process::id());
    p.put("process_supervised", "no");
    p.put("run_id", &sv.run_id);
    p.put("tcp_port", sv.config.num("port"));
    p.put("server_time_usec", now);
    p.put("uptime_in_seconds", up);
    p.put("uptime_in_days", up / 86400);
    p.put("hz", sv.config.num("hz"));
    p.put("configured_hz", sv.config.num("hz"));
    p.put("lru_clock", now / 1_000_000 & 0xFF_FFFF);
    p.put("executable", std::env::current_exe().map_or(String::new(), |e| e.display().to_string()));
    p.put("config_file", sv.config.file.read().unwrap().clone().unwrap_or_default());
    p.put("io_threads_active", 1);
    p.put("threads", sv.workers);
    if let Some(ms) = super::admin::ending() {
        p.put("shutdown_in_milliseconds", ms);
    }
}
fn about_clients(p: &mut Page) {
    let sv = srv();
    let (all, idle) = (sv.awake(), sv.idle());
    let (mut most_in, mut most_out, mut timed) = (0, 0, 0);
    for i in &all {
        most_in = most_in.max(i.unread.load(Relaxed) + i.unread_room.load(Relaxed));
        most_out = most_out.max(i.waiting.load(Relaxed));
        timed += i.waiter.lock().unwrap().as_ref().is_some_and(|w| w.until != 0) as usize;
    }
    let count = |f: u32| all.iter().filter(|i| i.flags.load(Relaxed) & f != 0).count();
    let (keys, special) = sv.interest.waiting_keys();
    p.put("connected_clients", all.len() - count(state::REPLICA).min(all.len()) + idle);
    p.put("idle_clients", idle);
    p.put("cluster_connections", 0);
    p.put("maxclients", config::MAX_CLIENTS.get());
    p.put("client_recent_max_input_buffer", most_in);
    p.put("client_recent_max_output_buffer", most_out);
    p.put("blocked_clients", sv.interest.blocked.load(Relaxed));
    p.put("tracking_clients", count(state::TRACKING));
    p.put("pubsub_clients", count(state::PUBSUB));
    p.put("watching_clients", all.iter().filter(|i| i.watched.load(Relaxed) > 0).count());
    p.put("clients_in_timeout_table", timed);
    p.put("total_watched_keys", all.iter().map(|i| i.watched.load(Relaxed) as u64).sum::<u64>());
    p.put("total_blocking_keys", keys);
    p.put("total_blocking_keys_on_nokey", special);
    if let Some((who, ms, all)) = sv.pause.left(clock::now_ms()) {
        p.put("paused_reason", ["client_pause", "failover_in_progress", "shutdown_in_progress"][who]);
        p.put("paused_actions", if all { "all" } else { "write" });
        p.put("paused_timeout_milliseconds", ms);
    }
}
fn ratio(a: u64, b: u64) -> f64 {
    a as f64 / b.max(1) as f64
}
fn about_memory(p: &mut Page) {
    let r = memory::report();
    let sv = srv();
    let (left, guard) = crate::machine::state();
    let data = r.used.saturating_sub(r.overhead);
    let limit = config::MAX_MEMORY.size() as u64;
    let less = |a: u64, b: u64| a as i64 - b as i64;
    p.size("used_memory", r.used);
    p.size("used_memory_rss", r.resident);
    p.size("used_memory_peak", r.peak);
    p.share("used_memory_peak_perc", r.used, r.peak);
    p.put("used_memory_overhead", r.overhead);
    p.put("used_memory_startup", r.start);
    p.put("used_memory_dataset", data);
    p.share("used_memory_dataset_perc", data, r.used.saturating_sub(r.start));
    p.put("allocator_allocated", r.given);
    p.put("allocator_active", r.active);
    p.put("allocator_resident", r.held);
    p.size("total_system_memory", crate::machine::all());
    p.size("available_system_memory", left);
    p.put("memory_guard", guard);
    let [eval, functions] = script::memory();
    p.put("used_memory_lua", eval);
    p.put("used_memory_vm_eval", eval);
    p.put("used_memory_lua_human", text::human_size(eval));
    p.put("used_memory_scripts_eval", script::cached().1);
    p.put("number_of_cached_scripts", script::cached().0);
    p.put("number_of_functions", script::functions().1);
    p.put("number_of_libraries", script::functions().0);
    p.put("used_memory_vm_functions", functions);
    p.size("used_memory_vm_total", eval + functions);
    p.put("used_memory_functions", script::functions().2);
    p.size("used_memory_scripts", script::cached().1 + script::functions().2);
    p.size("maxmemory", limit);
    p.put("maxmemory_policy", sv.config.text("maxmemory-policy"));
    p.put("allocator_frag_ratio", format_args!("{:.2}", ratio(r.active, r.given)));
    p.put("allocator_frag_bytes", less(r.active, r.given));
    p.put("allocator_rss_ratio", format_args!("{:.2}", ratio(r.held, r.active)));
    p.put("allocator_rss_bytes", less(r.held, r.active));
    p.put("rss_overhead_ratio", format_args!("{:.2}", ratio(r.resident, r.held)));
    p.put("rss_overhead_bytes", less(r.resident, r.held));
    p.put("mem_fragmentation_ratio", format_args!("{:.2}", ratio(r.resident, r.used)));
    p.put("mem_fragmentation_bytes", less(r.resident, r.used));
    p.put("mem_not_counted_for_evict", r.backlog + r.log + r.work + crate::memory::away());
    // Without a replica everything that is kept is for those that come back.
    let stream = sv.feed.held();
    let keeps = if crate::repl::copied() { sv.config.num("repl-backlog-size") as u64 } else { u64::MAX };
    p.put("mem_replication_backlog", stream.min(keeps));
    p.put("mem_total_replication_buffers", stream);
    p.put("mem_clients_slaves", stream.saturating_sub(keeps) + r.replicas);
    p.put("mem_clients_normal", r.clients);
    p.put("mem_cluster_links", 0);
    p.put("mem_aof_buffer", r.log);
    p.put("mem_allocator", "jemalloc-5.3.0");
    p.put("active_defrag_running", (gather::BEGAN.load(Relaxed) != 0) as u64);
    p.put("lazyfree_pending_objects", sv.store.lazy_count.load(Relaxed));
    p.put("lazyfreed_objects", sv.store.lazy_done.load(Relaxed));
}
fn about_disk(p: &mut Page) {
    let sv = srv();
    let s = &sv.save;
    let saving = s.saves();
    let now = clock::now_ms();
    p.put("loading", sv.has(gate::LOADING) as u8);
    p.put("async_loading", sv.has(gate::ASIDE) as u8);
    let start = crate::frames::left();
    p.put("instant_start_active", start.is_some() as u8);
    if let Some((left, all)) = start {
        p.put("instant_start_total_bytes", all);
        p.put("instant_start_left_bytes", left);
    }
    for k in ["current_cow_peak", "current_cow_size", "current_cow_size_age"] {
        p.put(k, 0);
    }
    let (done, total) = if s.busy() { (s.done.load(Relaxed), s.total.load(Relaxed)) } else { (0, 0) };
    p.put("current_fork_perc", format_args!("{:.2}", ratio(done, total) * 100.0));
    p.put("current_save_keys_processed", done);
    p.put("current_save_keys_total", total);
    p.put("rdb_changes_since_last_save", crate::save::changes());
    p.put("rdb_bgsave_in_progress", saving as u8);
    p.put("rdb_last_save_time", sv.last_save.load(Relaxed));
    p.put("rdb_last_bgsave_status", if s.failed.load(Relaxed) { "err" } else { "ok" });
    p.put("rdb_last_bgsave_time_sec", s.took.load(Relaxed));
    let running = if saving { now.saturating_sub(s.since.load(Relaxed)) as i64 / 1000 } else { -1 };
    p.put("rdb_current_bgsave_time_sec", running);
    p.put("rdb_saves", s.count.load(Relaxed));
    p.put("rdb_last_cow_size", 0);
    p.put("rdb_last_load_keys_expired", s.load.expired.load(Relaxed));
    p.put("rdb_last_load_keys_loaded", s.load.keys.load(Relaxed));
    sv.log.info(&mut |k, v| p.put(k, v));
    p.put("module_fork_in_progress", 0);
    p.put("module_fork_last_cow_size", 0);
    if sv.has(gate::LOADING | gate::ASIDE) {
        let l = &s.load;
        let (size, read, since) = (l.size.load(Relaxed), l.read.load(Relaxed), l.since.load(Relaxed));
        let secs = (now / 1000).saturating_sub(since);
        let left = if read == 0 { 1 } else { secs * size.saturating_sub(read) / read };
        p.put("loading_start_time", since);
        p.put("loading_total_bytes", size);
        p.put("loading_rdb_used_mem", 0);
        p.put("loading_loaded_bytes", read);
        p.put("loading_loaded_perc", format_args!("{:.2}", ratio(read, size) * 100.0));
        p.put("loading_eta_seconds", left);
    }
}
fn about_work(p: &mut Page) {
    let sv = srv();
    let r = sv.rates.now();
    let calls: u64 = sv.stats.iter().map(|s| s.all().map(|x| x.calls.get()).sum::<u64>()).sum();
    let (copied_in, copied_out) = crate::repl::bytes();
    let (turns, busy) = (sv.sum(|s| &s.turns), clock::to_us(sv.sum(|s| &s.busy)));
    let ticks: u64 = sv.stats.iter().map(|s| s.all().map(|x| x.ticks.get()).sum::<u64>()).sum();
    p.put("total_connections_received", sv.connections.load(Relaxed));
    p.put("total_commands_processed", calls);
    p.put("instantaneous_ops_per_sec", r[0] as u64);
    p.put("total_net_input_bytes", sv.sum(|s| &s.net_in));
    p.put("total_net_output_bytes", sv.sum(|s| &s.net_out));
    p.put("total_net_repl_input_bytes", copied_in);
    p.put("total_net_repl_output_bytes", copied_out);
    for (k, v) in ["input", "output", "input_repl", "output_repl"].iter().zip(&r[1..5]) {
        p.put(&format!("instantaneous_{k}_kbps"), format_args!("{:.2}", v / 1024.0));
    }
    p.put("rejected_connections", sv.refused.load(Relaxed));
    let [full, part, no] = crate::repl::syncs();
    p.put("sync_full", full);
    p.put("sync_partial_ok", part);
    p.put("sync_partial_err", no);
    p.put("expired_keys", sv.expired());
    p.put("expired_fields", sv.expired_fields());
    p.put("expired_stale_perc", "0.00");
    p.put("expired_time_cap_reached_count", 0);
    p.put("expire_cycle_cpu_milliseconds", 0);
    p.put("evicted_keys", sv.sum(|s| &s.evicted));
    p.put("evicted_clients", crate::net::EVICTED.load(Relaxed));
    p.put("evicted_scripts", sv.scripts.evicted.load(Relaxed));
    let (total, current) = crate::evict::over_for();
    p.put("total_eviction_exceeded_time", total);
    p.put("current_eviction_exceeded_time", current);
    p.put("keyspace_hits", sv.sum(|s| &s.hits));
    p.put("keyspace_misses", sv.sum(|s| &s.misses));
    p.put("pubsub_channels", sv.channels.list(false, None).len());
    p.put("pubsub_patterns", sv.channels.patterns.read().unwrap().len());
    p.put("pubsubshard_channels", sv.channels.list(true, None).len());
    p.put("latest_fork_usec", 0);
    let done = sv.save.count.load(Relaxed) + sv.log.rewrites() + crate::repl::copies();
    p.put("total_forks", done + sv.save.busy() as u64);
    p.put("migrate_cached_sockets", crate::migrate::idle());
    p.put("slave_expires_tracked_keys", sv.link.own_keys());
    for (k, n) in [
        ("hits", &gather::MOVED),
        ("misses", &gather::LEFT),
        ("key_hits", &gather::KEYS),
        ("key_misses", &gather::KEYS_LEFT),
    ] {
        p.put(&format!("active_defrag_{k}"), n.load(Relaxed));
    }
    let runs = match gather::BEGAN.load(Relaxed) {
        0 => 0,
        began => clock::mono_ms().saturating_sub(began),
    };
    p.put("total_active_defrag_time", gather::TOOK.load(Relaxed) + runs);
    p.put("current_active_defrag_time", runs);
    let [keys, items, prefixes] = sv.tracking.sizes();
    p.put("tracking_total_keys", keys);
    p.put("tracking_total_items", items);
    p.put("tracking_total_prefixes", prefixes);
    p.put("unexpected_error_replies", sv.repl.odd.load(Relaxed));
    p.put("total_error_replies", sv.error_count.load(Relaxed));
    p.put("dump_payload_sanitizations", 0);
    p.put("total_reads_processed", sv.sum(|s| &s.reads));
    p.put("total_writes_processed", sv.sum(|s| &s.writes));
    p.put("io_threaded_reads_processed", 0);
    p.put("io_threaded_writes_processed", 0);
    p.put("reply_buffer_shrinks", 0);
    p.put("reply_buffer_expands", 0);
    p.put("eventloop_cycles", turns);
    p.put("eventloop_duration_sum", busy);
    p.put("eventloop_duration_cmd_sum", clock::to_us(ticks));
    p.put("instantaneous_eventloop_cycles_per_sec", r[5].ceil() as u64);
    p.put("instantaneous_eventloop_duration_usec", busy / turns.max(1));
    for (k, n) in ["auth", "cmd", "key", "channel", "db", "tls_cert"].iter().zip(&sv.denied) {
        p.put(&format!("acl_access_denied_{k}"), n.load(Relaxed));
    }
    p.put("audit_lines", crate::audit::LINES.load(Relaxed));
    p.put("audit_errors", crate::audit::ERRORS.load(Relaxed));
    p.put("audit_left_out", crate::audit::LEFT_OUT.load(Relaxed));
}
fn about_tls(p: &mut Page) {
    for (what, serial, secs) in crate::tls::facts() {
        p.put(&format!("tls_{what}_serial"), serial);
        p.put(&format!("tls_{what}_expires_in_seconds"), secs);
    }
}
fn about_cpu(p: &mut Page) {
    let get = |who| {
        // SAFETY: the call fills the structure.
        unsafe {
            let mut r: libc::rusage = std::mem::zeroed();
            libc::getrusage(who, &mut r);
            let t = |t: libc::timeval| format!("{}.{:06}", t.tv_sec, t.tv_usec);
            (t(r.ru_stime), t(r.ru_utime))
        }
    };
    let list = [("", libc::RUSAGE_SELF), ("_children", libc::RUSAGE_CHILDREN), ("_main_thread", libc::RUSAGE_THREAD)];
    for (k, who) in list {
        let (sys, user) = get(who);
        p.put(&format!("used_cpu_sys{k}"), sys);
        p.put(&format!("used_cpu_user{k}"), user);
    }
}

// ---- MEMORY

fn memory_usage(c: &mut Ctx, a: Args) -> Res {
    let mut i = 3;
    while i < a.len() {
        if !is(a[i], "samples") || i + 1 >= a.len() {
            return Err(SYNTAX);
        }
        if text::int(a[i + 1]).ok_or(NOT_INT)? < 0 {
            return Err(SYNTAX);
        }
        i += 2;
    }
    match c.db.footprint(c.s, &c.key(a[2])) {
        Some(n) => c.out.int(n as i64),
        None => c.out.nil(),
    }
    Ok(())
}
fn memory_stats(c: &mut Ctx, _: Args) -> Res {
    c.me.show();
    let r = memory::report();
    let dbs: Vec<_> = (0..c.s.dbs()).filter_map(|n| Some((n, c.s.db_if(n).filter(|d| d.len() > 0)?))).collect();
    let keys: usize = dbs.iter().map(|d| d.1.len()).sum();
    let data = r.used.saturating_sub(r.overhead);
    let own = r.used.saturating_sub(r.start);
    let o = &mut c.out;
    o.map(27 + dbs.len());
    let mut n = |k: &str, v: u64| {
        o.text(k);
        o.int(v as i64);
    };
    n("peak.allocated", r.peak);
    n("total.allocated", r.used);
    n("startup.allocated", r.start);
    n("replication.backlog", r.backlog);
    n("clients.slaves", r.replicas);
    n("clients.normal", r.clients);
    n("cluster.links", 0);
    n("aof.buffer", r.log);
    n("lua.caches", script::cached().1);
    n("functions.caches", script::functions().2);
    for (i, d) in dbs {
        o.text(&format!("db.{i}"));
        o.map(3);
        for (k, v) in [("main", memory::index(d)), ("expires", 0), ("slot-to-keys", 0)] {
            o.text(&if k == "slot-to-keys" {
                format!("overhead.hashtable.{k}")
            } else {
                format!("overhead.hashtable.{k}")
            });
            o.int(v as i64);
        }
    }
    let mut n = |k: &str, v: i64| {
        o.text(k);
        o.int(v);
    };
    n("overhead.total", r.overhead as i64);
    n("keys.count", keys as i64);
    n("keys.bytes-per-key", if keys == 0 { 0 } else { own as i64 / keys as i64 });
    n("dataset.bytes", data as i64);
    let mut d = |k: &str, v: f64| {
        o.text(k);
        o.double(v);
    };
    d("dataset.percentage", data as f64 * 100.0 / own.max(1) as f64);
    d("peak.percentage", r.used as f64 * 100.0 / r.peak.max(1) as f64);
    let mut n = |k: &str, v: u64| {
        o.text(k);
        o.int(v as i64);
    };
    n("allocator.allocated", r.given);
    n("allocator.active", r.active);
    n("allocator.resident", r.held);
    for (k, kb, a, b) in [
        ("allocator-fragmentation.ratio", "allocator-fragmentation.bytes", r.active, r.given),
        ("allocator-rss.ratio", "allocator-rss.bytes", r.held, r.active),
        ("rss-overhead.ratio", "rss-overhead.bytes", r.resident, r.held),
        ("fragmentation", "fragmentation.bytes", r.resident, r.used),
    ] {
        o.text(k);
        o.double(ratio(a, b));
        o.text(kb);
        o.int(a as i64 - b as i64);
    }
    Ok(())
}
fn memory_doctor() -> String {
    let r = memory::report();
    if r.used < 5 << 20 {
        return "This server is empty or uses very little memory, so there is nothing to look for yet.\n".into();
    }
    let mut l = vec![];
    let over = |a: u64, b: u64, most: f64| ratio(a, b) > most && a.saturating_sub(b) > 10 << 20;
    if ratio(r.peak, r.used) > 1.5 {
        l.push("Peak memory: once this server used more than 150% of what it uses now. MEMORY PURGE gives pages nobody uses back to the system.");
    }
    if over(r.resident, r.used, 1.4) {
        l.push("Fragmentation: the process holds more than 1.4 times the memory in use. The background pass closes the gaps while the server runs.");
    }
    if over(r.active, r.given, 1.1) {
        l.push("Allocator: pages in use are more than 10% larger than what was asked for. That is usual after many values were deleted, and goes down by itself.");
    }
    if r.clients / (srv().client_count.load(Relaxed).max(1) as u64) > 200 << 10 {
        l.push("Clients: they use more than 200 KB each. Look at CLIENT LIST for one that does not read its replies.");
    }
    if script::cached().0 > 1000 {
        l.push("Scripts: more than 1000 are cached. Pass changing values as arguments instead of writing them into the text of a script.");
    }
    if l.is_empty() {
        return "No memory issue was found on this server.\n".into();
    }
    l.iter().map(|x| format!("* {x}\n")).collect()
}

// ---- LATENCY

fn ago(secs: u64) -> String {
    match secs {
        0..60 => format!("{secs}s"),
        60..3600 => format!("{}m", secs / 60),
        3600..86400 => format!("{}h", secs / 3600),
        _ => format!("{}d", secs / 86400),
    }
}
fn graph(event: &str, s: &latency::Series) -> String {
    let now = clock::now_ms() / 1000;
    let (rows, columns) = (4usize, 80);
    let v: Vec<(f64, String)> = s.samples.iter().map(|x| (x.1 as f64, ago(now.saturating_sub(x.0)))).collect();
    let max = v.iter().map(|x| x.0).fold(0.0, f64::max);
    let min = v.iter().map(|x| x.0).fold(f64::MAX, f64::min).min(max);
    let mut o = format!("{event} - high {max} ms, low {min} ms (all time high {} ms)\n", s.max);
    o.push_str(&"-".repeat(columns));
    o.push('\n');
    let marks = [b'_', b'o', b'#'];
    let steps = marks.len() * rows;
    let span = if max == min { 1.0 } else { max - min };
    for (n, part) in v.chunks(columns).enumerate() {
        if n > 0 {
            o.push('\n');
        }
        for row in 0..rows {
            for (x, _) in part {
                let step = (((x - min) * steps as f64 / span) as usize).min(steps - 1);
                let i = step as i64 - ((rows - row - 1) * marks.len()) as i64;
                o.push(match i {
                    0..3 => marks[i as usize] as char,
                    3.. => '|',
                    _ => ' ',
                });
            }
            o.push('\n');
        }
        o.push_str(&" ".repeat(part.len()));
        o.push('\n');
        for i in 0..part.iter().map(|x| x.1.len()).max().unwrap_or(0) {
            o.extend(part.iter().map(|x| x.1.as_bytes().get(i).map_or(' ', |c| *c as char)));
            o.push('\n');
        }
    }
    o
}
fn latency_doctor() -> String {
    let all = latency::all();
    if all.is_empty() && config::LATENCY.get() <= 0 {
        return "The latency monitor is off. CONFIG SET latency-monitor-threshold <milliseconds> turns it on.\n".into();
    }
    if all.is_empty() {
        return "No latency spike was seen so far.\n".into();
    }
    let mut o = String::from("Latency spikes were seen on this server:\n\n");
    for (i, (n, s)) in all.iter().enumerate() {
        let k = s.samples.len().max(1) as u64;
        let avg = s.samples.iter().map(|x| x.1).sum::<u64>() / k;
        let mad = s.samples.iter().map(|x| x.1.abs_diff(avg)).sum::<u64>() / k;
        let span = s.samples.front().map_or(0, |x| (clock::now_ms() / 1000).saturating_sub(x.0));
        let _ = writeln!(
            o,
            "{}. {n}: {k} latency spikes (average {avg}ms, mean deviation {mad}ms, period {:.2} sec). Worst all time \
             event {}ms.",
            i + 1,
            span as f64 / k as f64,
            s.max
        );
    }
    o.push_str("\nWhat to look at:\n\n");
    if all.contains_key("command") {
        o.push_str("- SLOWLOG GET shows which commands took long.\n");
        if config::SLOW_TIME.get() < 0 {
            o.push_str("- The slow log is off. CONFIG SET slowlog-log-slower-than <microseconds> turns it on.\n");
        }
    }
    if all.contains_key("fast-command") {
        o.push_str("- Even short commands were slow: other programs or virtual machines take the processor away.\n");
    }
    if all.keys().any(|k| k.starts_with("aof")) {
        o.push_str("- Writes to the log on disk were slow: use a local disk with short flush times.\n");
    }
    o
}
fn histogram(c: &mut Ctx, a: Args) -> Res {
    let mut list = vec![];
    if a.len() == 2 {
        list.extend(c.sv.table.all.iter().filter_map(|x| Some((x, times(x.id)?))));
    } else {
        for n in &a[2..] {
            let Some(x) = c.sv.table.full(n) else { continue };
            if x.subs.is_empty() {
                list.extend(times(x.id).map(|h| (x, h)));
            } else {
                list.extend(x.subs.iter().filter_map(|i| Some((&c.sv.table.all[*i], times(*i)?))));
            }
        }
    }
    c.out.map(list.len());
    for (x, h) in list {
        let all: u64 = h.iter().sum();
        let mut steps: Vec<(u64, u64)> = vec![];
        let (mut us, mut i, mut n) = (1u64, 0, 0);
        // The count of all calls up to each power of two microseconds, where it grew.
        while n < all {
            let top = (us as f64 * clock::rate()) as u64;
            while i < BUCKETS && (bucket_top(i) <= top || i == BUCKETS - 1) {
                n += h[i];
                i += 1;
            }
            if steps.last().map_or(n > 0, |s| s.1 < n) {
                steps.push((us, n));
            }
            us *= 2;
        }
        c.out.text(&x.name);
        c.out.map(2);
        c.out.text("calls");
        c.out.int(all as i64);
        c.out.text("histogram_usec");
        c.out.map(steps.len());
        for (us, n) in steps {
            c.out.int(us as i64);
            c.out.int(n as i64);
        }
    }
    Ok(())
}
