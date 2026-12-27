//! Checks before a command runs, for clients or times that are not the usual ones. The order is the one of Valkey, so
//! that a client gets the same error when several apply.
use crate::client::{Client, Gate, state};
use crate::command::{Command, category, flag};
use crate::exec::{Args, NO_AUTH, Thread, queue, reject, wrong_arity};
use crate::server::{gate, srv};
use crate::{acl, config};
use std::sync::atomic::Ordering::*;

pub const OOM: &str = "OOM command not allowed when used memory > 'maxmemory'.";
pub const READ_ONLY: &str = "READONLY You can't write against a read only replica.";
pub const LOADING: &str = "LOADING Valkey is loading the dataset in memory";
pub const STALE: &str = "MASTERDOWN Link with MASTER is down and replica-serve-stale-data is set to 'no'.";
pub const FEW: &str = "NOREPLICAS Not enough good replicas to write.";
pub const BUSY: &str = "BUSY Valkey is busy running a script. You can only call SCRIPT KILL or SHUTDOWN NOSAVE.";
pub const BUSY_FUNCTION: &str =
    "BUSY Valkey is busy running a script. You can only call FUNCTION KILL or SHUTDOWN NOSAVE.";

/// The error for clients that would have to wait for a script.
pub fn busy() -> &'static str {
    if srv().scripts.busy_function() { BUSY_FUNCTION } else { BUSY }
}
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
    me.cmd = cmd.id as u32 + 1;
    let busy_now = t.aside || sv.has(gate::BUSY);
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
    // What the command does, and what any or all commands of the transaction do that it runs.
    let of = |cmd: &Command, a: Args| if cmd.has(flag::SCRIPT) { crate::script::flags(cmd, a) } else { cmd.flags };
    let (mut any, mut all) = (of(cmd, a), cmd.flags);
    if cmd.has(flag::SCRIPT) {
        all = any;
    }
    if cmd.has(flag::EXEC) {
        for q in me.multi.iter().flat_map(|m| &m.queue) {
            let a: Vec<&[u8]> = q.args.iter().map(|x| &x[..]).collect();
            let f = of(q.cmd, &a);
            any |= f;
            all &= f;
        }
    }
    let (write, read, may_send) = (any & flag::WRITE != 0, any & flag::READONLY != 0, any & flag::MAY_REPLICATE != 0);
    let no_oom = any & flag::DENYOOM != 0;
    let (stale_ok, loading_ok) = (all & flag::STALE != 0, all & flag::LOADING != 0);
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
    // A primary has all slots. What the server loads from its own disk is not for others.
    let routed = gates & gate::REPLICA != 0 && !obeyed && me.id != 0 && config::CLUSTER.on();
    if routed && crate::server::srv().failover.goes() {
        // The other server does not lead yet and would send the client back. Nothing changes until it does: who wants to
        // change something waits, and all others get their answer here.
        if write || may_send {
            me.flags |= state::PAUSED;
            return false;
        }
    } else if routed && let Err(e) = crate::cluster::route(me, cmd, a, write) {
        if cmd.has(flag::EXEC) {
            me.end_multi();
        }
        // Clients look at the first word of this error, also after EXEC.
        t.st.per(cmd.id).rejected.add(1);
        reject(t, me, None, &e);
        return false;
    }
    if gates & gate::MEMORY != 0 && !obeyed {
        let full = !crate::evict::make_room(t, me);
        t.full = full;
        if me.info.dead.load(Relaxed) {
            // It was one of those that had to go.
            me.flags |= state::CLOSING;
            return false;
        }
        if full && no_oom {
            if t.open {
                // The usual worker knows more ways to make room.
                me.flags |= state::LATER;
            } else {
                reject(t, me, Some(cmd), OOM);
            }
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
    if gates & gate::REPLICA != 0 && !stale_ok && !config::REPLICA_STALE.on() && !crate::link::linked() {
        return no(me, STALE);
    }
    // The commands that are loaded run as a client of the server itself.
    if gates & gate::LOADING != 0 && !loading_ok && me.id != 0 {
        return no(me, LOADING);
    }
    if gates & gate::ASIDE != 0 && any & flag::NO_ASYNC_LOADING != 0 {
        return no(me, LOADING);
    }
    // What a primary sends goes on. A change waits for the script if it has to.
    if busy_now && !cmd.has(flag::ALLOW_BUSY) && !obeyed {
        if sv.has(gate::BUSY) {
            reject(t, me, Some(cmd), busy());
        } else {
            // This thread only waits for another one. The client comes again right after that.
            me.flags |= state::PAUSED;
            sv.mail[t.id].put(crate::net::Mail::Resume);
        }
        return false;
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
    if any & flag::ADMIN != 0 && crate::audit::on() {
        record(me, cmd, a);
    }
    true
}
/// Administrative commands stand in the audit file, those of a transaction when EXEC comes.
#[cold]
fn record(me: &Client, cmd: &Command, a: Args) {
    let who = (&me.user.name[..], &me.info.addr[..], me.id);
    // A replica tells all the time how far it is.
    if cmd.has(flag::ADMIN) && !(cmd.name == "replconf" && me.flags & state::REPLICA != 0) {
        crate::audit::command(who, a, |i| crate::cmd::admin::secret(cmd, a, i));
    }
    if cmd.has(flag::EXEC) {
        for q in me.multi.iter().flat_map(|m| &m.queue).filter(|q| q.cmd.has(flag::ADMIN)) {
            let a: Vec<&[u8]> = q.args.iter().map(|x| &x[..]).collect();
            crate::audit::command(who, &a, |i| crate::cmd::admin::secret(q.cmd, &a, i));
        }
    }
}
