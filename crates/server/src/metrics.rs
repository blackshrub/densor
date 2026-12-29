//! The numbers of INFO as Prometheus and OpenTelemetry read them. Names, labels and units are those of redis_exporter
//! (github.com/oliver006/redis_exporter, MIT), so that dashboards and alerts made for it go on working. What only Densor
//! has begins with `densor_`.
use crate::cmd::info;
use crate::server::srv;
use crate::{clock, http, repl, text};
use std::collections::HashMap;
use std::fmt::{Display, Write};

/// What INFO calls it, then what redis_exporter calls it, when that is something else.
const GAUGES: &str = "
uptime_in_seconds
process_id
io_threads_active
connected_clients
blocked_clients
maxclients max_clients
tracking_clients
clients_in_timeout_table
pubsub_clients
watching_clients
total_watched_keys
total_blocking_keys
total_blocking_keys_on_nokey
client_recent_max_output_buffer client_recent_max_output_buffer_bytes
client_recent_max_input_buffer client_recent_max_input_buffer_bytes
allocator_active allocator_active_bytes
allocator_allocated allocator_allocated_bytes
allocator_resident allocator_resident_bytes
allocator_frag_ratio
allocator_frag_bytes
allocator_rss_ratio
allocator_rss_bytes
used_memory memory_used_bytes
used_memory_rss memory_used_rss_bytes
used_memory_peak memory_used_peak_bytes
used_memory_lua memory_used_lua_bytes
used_memory_vm_eval memory_used_vm_eval_bytes
used_memory_scripts_eval memory_used_scripts_eval_bytes
used_memory_overhead memory_used_overhead_bytes
used_memory_startup memory_used_startup_bytes
used_memory_dataset memory_used_dataset_bytes
number_of_cached_scripts
number_of_functions
number_of_libraries
used_memory_vm_functions memory_used_vm_functions_bytes
used_memory_scripts memory_used_scripts_bytes
used_memory_functions memory_used_functions_bytes
used_memory_vm_total memory_used_vm_total
maxmemory memory_max_bytes
mem_fragmentation_ratio
mem_fragmentation_bytes
mem_clients_slaves
mem_clients_normal
mem_cluster_links mem_cluster_links_bytes
mem_aof_buffer mem_aof_buffer_bytes
mem_replication_backlog mem_replication_backlog_bytes
expired_stale_perc expired_stale_percentage
mem_not_counted_for_evict mem_not_counted_for_eviction_bytes
mem_total_replication_buffers mem_total_replication_buffers_bytes
lazyfree_pending_objects
lazyfreed_objects
active_defrag_running
migrate_cached_sockets migrate_cached_sockets_total
active_defrag_hits defrag_hits
active_defrag_misses defrag_misses
active_defrag_key_hits defrag_key_hits
active_defrag_key_misses defrag_key_misses
loading loading_dump_file
async_loading
rdb_changes_since_last_save
rdb_bgsave_in_progress
rdb_last_save_time rdb_last_save_timestamp_seconds
rdb_last_bgsave_status
rdb_last_bgsave_time_sec rdb_last_bgsave_duration_sec
rdb_current_bgsave_time_sec rdb_current_bgsave_duration_sec
rdb_saves rdb_saves_total
rdb_last_cow_size rdb_last_cow_size_bytes
rdb_last_load_keys_expired rdb_last_load_expired_keys
rdb_last_load_keys_loaded rdb_last_load_loaded_keys
aof_enabled
aof_rewrite_in_progress
aof_rewrite_scheduled
aof_last_rewrite_time_sec aof_last_rewrite_duration_sec
aof_current_rewrite_time_sec aof_current_rewrite_duration_sec
aof_last_cow_size aof_last_cow_size_bytes
aof_current_size aof_current_size_bytes
aof_base_size aof_base_size_bytes
aof_pending_rewrite
aof_buffer_length
aof_pending_bio_fsync
aof_delayed_fsync
aof_last_bgrewrite_status
aof_last_write_status
module_fork_in_progress
module_fork_last_cow_size
current_eviction_exceeded_time current_eviction_exceeded_time_ms
pubsub_channels
pubsub_patterns
pubsubshard_channels
latest_fork_usec
tracking_total_keys
tracking_total_items
tracking_total_prefixes
instantaneous_eventloop_cycles_per_sec
instantaneous_eventloop_duration_usec
connected_slaves
repl_backlog_size replication_backlog_bytes
repl_backlog_active repl_backlog_is_active
repl_backlog_first_byte_offset
repl_backlog_histlen repl_backlog_history_bytes
master_repl_offset
second_repl_offset
slave_expires_tracked_keys
slave_priority
sync_full replica_resyncs_full
sync_partial_ok replica_partial_resync_accepted
sync_partial_err replica_partial_resync_denied
tls_server_cert_expires_in_seconds
tls_client_cert_expires_in_seconds
tls_ca_cert_expires_in_seconds
total_system_memory total_system_memory_bytes
maxclients config_maxclients
maxmemory config_maxmemory
repl_backlog_size config_repl_backlog_size
";
const COUNTERS: &str = "
total_connections_received connections_received_total
total_commands_processed commands_processed_total
rejected_connections rejected_connections_total
total_net_input_bytes net_input_bytes_total
total_net_output_bytes net_output_bytes_total
total_net_repl_input_bytes net_repl_input_bytes_total
total_net_repl_output_bytes net_repl_output_bytes_total
expired_fields expired_fields_total
expired_keys expired_keys_total
expired_time_cap_reached_count expired_time_cap_reached_total
expire_cycle_cpu_milliseconds expire_cycle_cpu_time_ms_total
evicted_keys evicted_keys_total
evicted_clients evicted_clients_total
evicted_scripts evicted_scripts_total
total_eviction_exceeded_time eviction_exceeded_time_ms_total
keyspace_hits keyspace_hits_total
keyspace_misses keyspace_misses_total
eventloop_cycles eventloop_cycles_total
eventloop_duration_sum eventloop_duration_sum_usec_total
eventloop_duration_cmd_sum eventloop_duration_cmd_sum_usec_total
used_cpu_sys cpu_sys_seconds_total
used_cpu_user cpu_user_seconds_total
used_cpu_sys_children cpu_sys_children_seconds_total
used_cpu_user_children cpu_user_children_seconds_total
unexpected_error_replies
total_error_replies
dump_payload_sanitizations
total_reads_processed
total_writes_processed
io_threaded_reads_processed
io_threaded_writes_processed
reply_buffer_shrinks reply_buffer_shrinks_total
reply_buffer_expands reply_buffer_expands_total
acl_access_denied_auth acl_access_denied_auth_total
acl_access_denied_cmd acl_access_denied_cmd_total
acl_access_denied_key acl_access_denied_key_total
acl_access_denied_channel acl_access_denied_channel_total
acl_access_denied_tls_cert acl_access_denied_tls_cert_total
acl_access_denied_db acl_access_denied_db_total
";

struct Out {
    text: String,
    /// OpenMetrics, and not the older format of Prometheus.
    open: bool,
}
impl Out {
    /// Begins a metric. Its samples follow at once.
    fn metric(&mut self, name: &str, counter: bool, help: &str) {
        // OpenMetrics leaves the end of the name of a counter out here, and knows no counters without that end.
        let (name, kind) = match name.strip_suffix("_total") {
            _ if !counter => (name, "gauge"),
            _ if !self.open => (name, "counter"),
            Some(short) => (short, "counter"),
            None => (name, "unknown"),
        };
        let _ = write!(self.text, "# HELP {name} {help}\n# TYPE {name} {kind}\n");
    }
    fn sample(&mut self, name: &str, labels: &[(&str, &str)], v: impl Display) {
        self.text.push_str(name);
        for (i, (k, x)) in labels.iter().enumerate() {
            let x = x.replace('\\', "\\\\").replace('"', "\\\"").replace('\n', "\\n");
            let _ = write!(self.text, "{}{k}=\"{x}\"", if i == 0 { '{' } else { ',' });
        }
        let _ = writeln!(self.text, "{} {v}", if labels.is_empty() { "" } else { "}" });
    }
    fn gauge(&mut self, name: &str, help: &str, labels: &[(&str, &str)], v: impl Display) {
        self.metric(name, false, help);
        self.sample(name, labels, v);
    }
}
pub fn page(open: bool) -> String {
    let sv = srv();
    let mut all = HashMap::new();
    info::fields(&mut |k, v| {
        all.insert(k.to_string(), v.to_string());
    });
    let get = |k: &str| all.get(k).map_or("", |v| v.as_str());
    let mut o = Out { text: String::with_capacity(64 << 10), open };
    o.gauge("redis_up", "The server answers.", &[], 1);
    o.gauge("redis_start_time_seconds", "When the server started.", &[], sv.started / 1000);
    let about =
        ["role", "redis_version", "redis_build_id", "redis_mode", "os", "maxmemory_policy", "tcp_port", "run_id"];
    let labels: Vec<_> = about.into_iter().chain(["process_id", "master_replid"]).map(|k| (k, get(k))).collect();
    o.gauge("redis_instance_info", "What this server is.", &labels, 1);
    for (list, counter) in [(GAUGES, false), (COUNTERS, true)] {
        for l in list.lines().filter(|l| !l.is_empty()) {
            let (field, name) = l.split_once(' ').unwrap_or((l, l));
            // A certificate that is not there does not end.
            if field.starts_with("tls_") && get(&field.replace("expires_in_seconds", "serial")) == "none" {
                continue;
            }
            let v = match get(field) {
                "" => continue,
                "ok" => "1",
                "err" => "0",
                v => v,
            };
            let name = format!("redis_{name}");
            o.metric(&name, counter, &format!("The field {field} of INFO."));
            o.sample(&name, &[], v);
        }
    }
    replication(&mut o, &get);
    if sv.group.on() {
        group(&mut o, &get);
    }
    if crate::changes::on() {
        changes(&mut o);
    }
    keys(&mut o);
    commands(&mut o);
    o.gauge("densor_build_info", "The version of Densor.", &[("version", get("densor_version"))], 1);
    o.gauge("densor_ready", "Whether /ready says yes.", &[], (http::state() == "ready") as u8);
    o.gauge("densor_threads", "Threads that answer requests.", &[], sv.workers);
    if !get("mirror_state").is_empty() {
        let follows = (get("mirror_state") == "following") as u8;
        o.gauge("densor_mirror_following", "Whether the servers of the mirror get every change.", &[], follows);
        for (k, help) in [
            ("waiting", "Keys whose last change is not there yet."),
            ("refused", "Keys that the servers of the mirror do not take."),
        ] {
            o.gauge(&format!("densor_mirror_keys_{k}"), help, &[], get(&format!("mirror_keys_{k}")));
        }
    }
    if crate::audit::on() {
        for (k, what) in [
            ("lines", "The number of the last line in the audit file. When it goes down, somebody changed the file."),
            ("errors", "Lines that could not be written into the audit file."),
            ("left_out", "Refusals that the audit file only counts, because there were too many."),
        ] {
            let name = format!("densor_audit_{k}_total");
            o.metric(&name, true, what);
            o.sample(&name, &[], get(&format!("audit_{k}")));
        }
    }
    if get("tls_server_alt_cert_serial") != "none" {
        let k = "tls_server_alt_cert_expires_in_seconds";
        o.gauge(&format!("densor_{k}"), &format!("The field {k} of INFO."), &[], get(k));
    }
    let name = "densor_thread_busy_seconds_total";
    o.metric(name, true, "Time that each of these threads worked. One second per second: it has no time left.");
    for (i, s) in sv.stats[..sv.workers].iter().enumerate() {
        o.sample(name, &[("thread", i.to_string().as_str())], clock::to_us(s.busy.get()) as f64 / 1e6);
    }
    if open {
        o.text.push_str("# EOF\n");
    }
    o.text
}
fn replication<'a>(o: &mut Out, get: &dyn Fn(&str) -> &'a str) {
    if get("role") == "slave" {
        let at = [("master_host", get("master_host")), ("master_port", get("master_port"))];
        let about = [at[0], at[1], ("read_only", get("slave_read_only"))];
        o.gauge("redis_slave_info", "Whom this replica follows.", &about, 1);
        let up = if get("master_link_status") == "up" { "1" } else { "0" };
        o.gauge("redis_master_link_up", "Whether the replica hears its primary.", &at, up);
        for k in ["master_last_io_seconds_ago", "master_sync_in_progress", "slave_repl_offset"] {
            o.gauge(&format!("redis_{k}"), &format!("The field {k} of INFO."), &at, get(k));
        }
    }
    let list = repl::replicas();
    for (name, help, lag) in [
        ("redis_connected_slave_offset_bytes", "How far a replica has confirmed the changes.", false),
        ("redis_connected_slave_lag_seconds", "How many seconds ago a replica confirmed something.", true),
    ] {
        o.metric(name, false, help);
        for r in &list {
            let port = r.port.to_string();
            let at = [("slave_ip", &r.ip[..]), ("slave_port", &port[..]), ("slave_state", &r.state[..])];
            if lag { o.sample(name, &at, r.lag) } else { o.sample(name, &at, r.offset) }
        }
    }
}
/// The group this server belongs to, as this server sees it.
fn group<'a>(o: &mut Out, get: &dyn Fn(&str) -> &'a str) {
    let leads = (get("group_role") == "leader") as u8;
    o.gauge("densor_group_leads", "Whether this server leads. In a group exactly one server does.", &[], leads);
    let led = !get("group_leader").is_empty() as u8;
    o.gauge("densor_group_has_leader", "Whether this server knows who leads.", &[], led);
    for (k, help) in [
        ("term", "Goes up by one or more with each new leader."),
        ("whole", "Whether this server is known to have everything that was answered."),
        ("offset", "The end of the changes that this server has."),
        ("safe_offset", "The end of the changes that more than half of the servers have."),
    ] {
        // While it loads its data it takes no part.
        let v = Some(get(&format!("group_{k}"))).filter(|v| !v.is_empty()).unwrap_or("0");
        o.gauge(&format!("densor_group_{k}"), help, &[], v);
    }
    let seats = srv().group.seats();
    o.metric("densor_group_member_up", false, "Whether the leader hears this server, as far as is known here.");
    for s in &seats {
        o.sample("densor_group_member_up", &[("member", &format!("{}:{}", s.host, s.port))], s.alive as u8);
    }
}
/// The stream of changes, and how far its groups are.
fn changes(o: &mut Out) {
    let ((bytes, ms), all) = (crate::changes::span(), crate::changes::states());
    o.gauge("densor_change_stream_bytes", "Bytes of changes that can still be read.", &[], bytes);
    let help = "Time between the oldest change that can still be read and the newest one.";
    o.gauge("densor_change_stream_span_seconds", help, &[], ms as f64 / 1000.0);
    let names = ["behind_seconds", "pending", "consumers"];
    for (i, help) in [
        "Time between the last change that a group has looked at and the newest one.",
        "Changes that consumers of a group have and did not confirm.",
        "Consumers of a group.",
    ]
    .into_iter()
    .enumerate()
    {
        let name = format!("densor_change_stream_group_{}", names[i]);
        o.metric(&name, false, help);
        for s in &all {
            let (db, key, group) = (format!("db{}", s.db), text::lossy(&s.key), text::lossy(&s.group));
            let v = [s.behind as f64 / 1000.0, s.pending as f64, s.consumers as f64][i];
            o.sample(&name, &[("db", &db), ("stream", &key), ("group", &group)], v);
        }
    }
}
fn keys(o: &mut Out) {
    let all = srv().store.sizes();
    let help = ["Keys of each database.", "Keys of each database that end by themselves."];
    for (i, name) in ["redis_db_keys", "redis_db_keys_expiring"].into_iter().enumerate() {
        o.metric(name, false, help[i]);
        for (n, v) in all.iter().enumerate() {
            o.sample(name, &[("db", format!("db{n}").as_str())], v[i]);
        }
    }
}
fn commands(o: &mut Out) {
    let sv = srv();
    let all = info::commands();
    for (name, help, i) in [
        ("redis_commands_total", "Calls of each command.", 0),
        ("redis_commands_duration_seconds_total", "Time that each command took.", 1),
        ("redis_commands_failed_calls_total", "Calls of each command that ended with an error.", 2),
        ("redis_commands_rejected_calls_total", "Calls of each command that were refused before they ran.", 3),
    ] {
        o.metric(name, true, help);
        for (cmd, n) in &all {
            let v = if i == 1 { n[1] as f64 / 1e6 } else { n[i] as f64 };
            o.sample(name, &[("cmd", cmd.as_str())], v);
        }
    }
    let name = "redis_latency_percentiles_usec";
    o.metric(name, false, "So many percent of the calls took at most this long.");
    let want = sv.config.text("latency-tracking-info-percentiles");
    for cmd in &sv.table.all {
        let Some(h) = info::times(cmd.id) else { continue };
        for q in want.split_whitespace() {
            let v = info::percentile(&h, q.parse().unwrap_or(0.0)) as f64 / clock::rate();
            o.sample(name, &[("cmd", &cmd.name[..]), ("quantile", q)], format_args!("{v:.3}"));
        }
    }
    o.metric("redis_errors_total", true, "Errors by their first word.");
    for (k, n) in sv.errors.lock().unwrap().iter() {
        o.sample("redis_errors_total", &[("err", k.replace([':', '\n', '\r'], "_").as_str())], n);
    }
}
