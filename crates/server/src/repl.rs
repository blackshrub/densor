//! Replication.
use crate::client::Client;
use crate::interest::Waiter;
use crate::resp::Out;
use crate::server::{random_name, srv};
use std::sync::Mutex;
pub struct Repl {
    /// The name of the history of changes this server is part of.
    pub id: Mutex<String>,
}
impl Default for Repl {
    fn default() -> Repl {
        Repl { id: Mutex::new(random_name(40)) }
    }
}
/// The server this one copies from.
pub struct Upstream {
    pub host: String,
    pub port: u16,
    pub state: &'static str,
    pub offset: i64,
}
/// A server that copies from this one.
pub struct Replica {
    pub ip: String,
    pub port: u16,
    pub offset: u64,
    pub online: bool,
}
pub fn upstream() -> Option<Upstream> {
    None
}
pub fn replicas() -> Vec<Replica> {
    vec![]
}
pub fn enough_replicas() -> bool {
    true
}
pub fn linked() -> bool {
    true
}
pub fn gone(_: &mut Client) {}
pub fn count_copies(o: &mut Out, _: &Waiter) {
    o.int(0)
}
/// What a file says about the place of its data in the stream of changes.
pub fn file_head(_: u64) -> crate::save::Head {
    vec![]
}
/// A save in the background ended.
pub fn saved(_: bool) {}
/// Bytes copied in and out.
pub fn bytes() -> (u64, u64) {
    (0, 0)
}
/// Full copies, continued ones, and requests to continue that were refused.
pub fn syncs() -> [u64; 3] {
    [0; 3]
}
/// Replicas that do not have every change yet.
pub fn behind() -> usize {
    0
}
pub fn new_id() {
    *srv().repl.id.lock().unwrap() = random_name(40);
}
/// Sets the counters back.
pub fn forget() {}
/// Ten times in a second.
pub fn cron() {}
/// The fields of INFO about replication.
pub fn info(f: &mut dyn FnMut(&str, String)) {
    let sv = srv();
    f("role", "master".into());
    f("connected_slaves", "0".into());
    f("master_failover_state", "no-failover".into());
    f("master_replid", sv.repl.id.lock().unwrap().clone());
    f("master_replid2", "0".repeat(40));
    f("master_repl_offset", sv.feed.position().to_string());
    f("second_repl_offset", "-1".into());
    f("repl_backlog_active", "0".into());
    f("repl_backlog_size", sv.config.num("repl-backlog-size").to_string());
    f("repl_backlog_first_byte_offset", "0".into());
    f("repl_backlog_histlen", "0".into());
}
