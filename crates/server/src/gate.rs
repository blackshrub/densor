//! Checks before a command runs, for clients or times that are not the usual ones. The order is the one of Valkey, so
//! that a client gets the same error when several apply.
use crate::client::{Client, Gate, Multi, state};
use crate::command::{Command, category, flag};
use crate::exec::{Args, NO_AUTH, Thread, queue, reject, wrong_arity};
use crate::server::{gate, srv};
use crate::{acl, config};
use std::sync::atomic::Ordering::*;

pub const OOM: &str = "OOM command not allowed when used memory > 'maxmemory'.";
pub const READ_ONLY: &str = "READONLY You can't write against a read only replica.";
pub const LOADING: &str = "LOADING Valkey is loading the dataset in memory";
const STALE: &str = "MASTERDOWN Link with MASTER is down and replica-serve-stale-data is set to 'no'.";
const FEW: &str = "NOREPLICAS Not enough good replicas to write.";
const BUSY: &str = "BUSY Valkey is busy running a script. You can only call SCRIPT KILL or SHUTDOWN NOSAVE.";
const BUSY_FUNCTION: &str = "BUSY Valkey is busy running a script. You can only call FUNCTION KILL or SHUTDOWN NOSAVE.";

/// DEBUG and MODULE work only where the settings allow them.
pub fn protected(me: &Client, cmd: &Command) -> Option<String> {
    let debug = cmd.name == "debug";
    let item = if debug { "enable-debug-command" } else { "enable-module-command" };
    let local = me.flags & state::UNIX != 0 || me.info.addr.starts_with("127.") || me.info.addr.starts_with("[::1]");
    match srv().config.text(item).as_str() {
        "yes" => None,
        "local" if local || me.info.fd < 0 => None,
        _ => Some(format!(
            "ERR {} command not allowed. If the {item} option is set to \"local\", you can run it from a local \
             connection, otherwise you need to set this option in the configuration file, and then restart the server.",
            cmd.name.to_uppercase()
        )),
    }
}
/// False: the command was answered, put aside or queued.
pub fn pass(t: &mut Thread, me: &mut Client, cmd: &'static Command, a: Args) -> bool {
    let sv = srv();
    let mut no = |me: &mut Client, e: &str| {
        reject(t, me, Some(cmd), e);
        false
    };
    if !cmd.arity_ok(a.len()) {
        return no(me, &wrong_arity(cmd));
    }
    if cmd.has(flag::PROTECTED)
        && let Some(e) = protected(me, cmd)
    {
        return no(me, &e);
    }
    let gates = sv.gates.load(Relaxed);
    let queued =
        |f: u64| cmd.has(flag::EXEC) && me.multi.as_ref().is_some_and(|m| m.queue.iter().any(|q| q.cmd.has(f)));
    let write = cmd.has(flag::WRITE) || queued(flag::WRITE);
    let read = cmd.has(flag::READONLY) || queued(flag::READONLY);
    let may_send = cmd.has(flag::MAY_REPLICATE) || queued(flag::MAY_REPLICATE);
    let no_oom = cmd.has(flag::DENYOOM) || queued(flag::DENYOOM);
    // Whether the command, and every one of the transaction it runs, has a flag.
    let all = |f: u64| {
        let odd = |m: &Multi| m.queue.iter().any(|q| !q.cmd.has(f));
        cmd.has(f) && !(cmd.has(flag::EXEC) && me.multi.as_deref().is_some_and(odd))
    };
    let (stale_ok, loading_ok) = (all(flag::STALE), all(flag::LOADING));
    let obeyed = me.flags & state::PRIMARY != 0;
    if !me.authed && !cmd.has(flag::NO_AUTH) {
        return no(me, NO_AUTH);
    }
    // These two answer with an error of their own, which does not break the transaction.
    if me.multi.is_some() && cmd.has(flag::NO_MULTI) && !matches!(cmd.name.as_str(), "multi" | "watch") {
        return no(me, "ERR Command not allowed inside a transaction");
    }
    if me.gate.0 & Gate::RULES != 0
        && let Err(e) = acl::check(me, cmd, a)
    {
        let e = acl::denied(t.now, me, cmd, a, e, if me.multi.is_some() { "multi" } else { "toplevel" });
        reject(t, me, Some(cmd), &e);
        return false;
    }
    if gates & gate::CLUSTER != 0
        && !obeyed
        && let Err(e) = crate::cluster::route(t, me, cmd, a)
    {
        if cmd.has(flag::EXEC) {
            me.end_multi();
        }
        reject(t, me, Some(cmd), &e);
        return false;
    }
    if gates & gate::MEMORY != 0 && !obeyed {
        let full = !crate::memory::make_room(t);
        t.full = full;
        if full && no_oom {
            reject(t, me, Some(cmd), OOM);
            return false;
        }
    }
    let mut no = |me: &mut Client, e: &str| {
        reject(t, me, Some(cmd), e);
        false
    };
    if gates & gate::DISK != 0
        && (write || cmd.name == "ping")
        && !obeyed
        && let Some(e) = crate::save::disk_error()
    {
        return no(me, &e);
    }
    if gates & gate::MIN_REPLICAS != 0 && write && !obeyed && !crate::repl::enough_replicas() {
        return no(me, FEW);
    }
    if gates & gate::REPLICA != 0 && write && !obeyed && config::REPLICA_READ_ONLY.on() {
        return no(me, READ_ONLY);
    }
    if me.gate.0 & Gate::PUBSUB != 0
        && !(cmd.acl & category::PUBSUB != 0 && cmd.name.ends_with("subscribe"))
        && !matches!(cmd.name.as_str(), "ping" | "quit" | "reset")
    {
        let e = format!(
            "ERR Can't execute '{}': only (P|S)SUBSCRIBE / (P|S)UNSUBSCRIBE / PING / QUIT / RESET are allowed in this \
             context",
            cmd.name
        );
        return no(me, &e);
    }
    if gates & gate::REPLICA != 0 && !stale_ok && !config::REPLICA_STALE.on() && !crate::repl::linked() {
        return no(me, STALE);
    }
    if gates & gate::LOADING != 0 && !loading_ok {
        return no(me, LOADING);
    }
    if gates & gate::BUSY != 0 && !cmd.has(flag::ALLOW_BUSY) {
        return no(me, if sv.scripts.busy_function() { BUSY_FUNCTION } else { BUSY });
    }
    if me.flags & (state::REPLICA | state::MONITOR) != 0 && (write || read || may_send) {
        return no(me, "ERR Replica can't interact with the keyspace");
    }
    if gates & gate::PAUSED != 0
        && me.flags & (state::REPLICA | state::PRIMARY) == 0
        && (sv.pause.all.load(Relaxed) || write || may_send)
    {
        me.flags |= state::PAUSED;
        return false;
    }
    if me.multi.is_some()
        && !cmd.has(flag::EXEC)
        && !matches!(cmd.name.as_str(), "discard" | "multi" | "watch" | "quit" | "reset")
    {
        queue(me, cmd, a);
        return false;
    }
    true
}
