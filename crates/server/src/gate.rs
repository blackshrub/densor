//! Checks before a command runs, for clients or times that are not the usual ones. The order is the one of Valkey, so
//! that a client gets the same error when several apply.
use crate::client::{Client, Gate, state};
use crate::command::{Command, category, flag};
use crate::exec::{Args, NO_AUTH, Thread, queue, reject, wrong_arity};
use crate::server::{gate, srv};
use crate::{acl, config, group};
use std::sync::atomic::Ordering::*;

/// Why a command that needs memory is refused.
pub fn oom() -> &'static str {
    if crate::evict::is_machine_full() {
        "OOM command not allowed: the memory of this machine is used up."
    } else {
        "OOM command not allowed when used memory > 'maxmemory'."
    }
}
pub const READ_ONLY: &str = "READONLY You can't write against a read only replica.";
pub const LOADING: &str = "LOADING Valkey is loading the dataset in memory";
pub const STALE: &str = "MASTERDOWN Link with MASTER is down and replica-serve-stale-data is set to 'no'.";
const NO_LEADER: &str = "MASTERDOWN The group has no leader at the moment, so nobody knows which changes count.";
const CLUSTER_DOWN: &str = "CLUSTERDOWN The cluster is down";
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
/// REPLICAOF while a copy of another server goes in, also as a part of a transaction, as Sentinel sends it. None: the client
/// has to come again when the copy is complete. Otherwise see `link::gives_up`.
fn other_primary(me: &Client, cmd: &Command, a: Args) -> Option<bool> {
    let names = |cmd: &Command| matches!(cmd.name.as_str(), "replicaof" | "slaveof");
    match &me.multi {
        None if names(cmd) => crate::link::gives_up(a[1], a[2]),
        Some(m) if cmd.has(flag::EXEC) && !m.broken => {
            let q = m.queue.iter().find(|q| names(q.cmd))?;
            let rest = m.queue.iter().all(|q| q.cmd.has(flag::LOADING) || names(q.cmd));
            rest.then(|| crate::link::gives_up(&q.args[1], &q.args[2]))?
        }
        // EXEC decides.
        Some(_) if names(cmd) => Some(false),
        _ => None,
    }
}
/// Whether a command has to do with the server or the connection only. PING is none of them: who asks with it whether to
/// come here shall hear that the data is somewhere else.
fn serves_no_data(me: &Client, cmd: &Command) -> bool {
    let one = |c: &Command| c.has(flag::ADMIN | flag::LOADING) && c.acl & category::PUBSUB == 0;
    match &me.multi {
        Some(m) if cmd.has(flag::EXEC) => m.queue.iter().all(|q| one(q.cmd)),
        _ => one(cmd),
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
    let gates = sv.gates.load(Acquire);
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
    // From here on others look at the keys.
    if gates & gate::PARTIAL != 0 && me.id != 0 {
        match crate::frames::ready(t, me, cmd, a) {
            Ok(true) => {}
            Ok(false) => return false,
            Err(e) => {
                reject(t, me, Some(cmd), e);
                return false;
            }
        }
    }
    // In a group without a leader nobody knows yet whether it went back.
    let unsure = || sv.group.on() && sv.group.lacks() == group::NONE && sv.group.unsure();
    if gates & gate::AWAY != 0 && me.id != 0 && !obeyed && !serves_no_data(me, cmd) && !unsure() {
        let e = crate::mirror::elsewhere(me, cmd, a);
        if sv.group.on() {
            // The client hears it as soon as it is certain: then it may write there.
            me.net.hold.touch(sv.group.era(), gates & gate::REPLICA == 0);
        }
        if cmd.has(flag::EXEC) {
            me.end_multi();
        }
        // The first word of this error is for the client, also after EXEC.
        t.st.per(cmd.id).rejected.add(1);
        reject(t, me, None, &e);
        return false;
    }
    // A primary has all slots. What the server loads from its own disk is not for others.
    let follows = gates & gate::REPLICA != 0 && !obeyed && me.id != 0;
    let routed = follows && config::CLUSTER.on();
    let lacks = if follows && gates & gate::LOADING == 0 { sv.group.lacks() } else { group::LED };
    if lacks != group::LED {
        let slot = routed && crate::cluster::for_primary(me, cmd, a, write).is_some();
        if lacks == group::SOON {
            // There will be a leader in a moment, here or at another server. A read gets its answer when that is certain.
            if write || may_send || slot || cmd.has(flag::SEEKS) {
                me.flags |= state::PAUSED;
                return false;
            }
        } else if write || slot || any & flag::LOOKS != 0 && !stale_ok && sv.group.unsure() {
            if routed && cmd.has(flag::EXEC) {
                me.end_multi();
            }
            t.st.per(cmd.id).rejected.add(1);
            reject(t, me, None, if routed { CLUSTER_DOWN } else { NO_LEADER });
            return false;
        }
    } else if routed && sv.failover.goes() {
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
                reject(t, me, Some(cmd), oom());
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
    // A server of a group that loads its data does not know yet whether it will lead.
    let loads = gates & gate::LOADING != 0 && sv.group.on() && !loading_ok;
    if gates & gate::REPLICA != 0 && write && !obeyed && srv().read_only() && !loads {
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
    if gates & gate::LOADING != 0 && !loading_ok && me.id != 0
        || gates & gate::ASIDE != 0 && any & flag::NO_ASYNC_LOADING != 0
    {
        match other_primary(me, cmd, a) {
            Some(false) => {}
            Some(true) => {
                me.flags |= state::PAUSED;
                return false;
            }
            None => return no(me, LOADING),
        }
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
    // A command that only waits in a transaction needs no keys yet.
    if gates & gate::TAKEOVER != 0 && me.id != 0 && (me.multi.is_none() || cmd.has(flag::EXEC)) {
        match crate::takeover::ready(t, me, cmd, a) {
            Ok(true) => {}
            Ok(false) => return false,
            Err(e) => {
                reject(t, me, Some(cmd), &e);
                return false;
            }
        }
    }
    if me.multi.is_some()
        && !cmd.has(flag::EXEC)
        && !matches!(cmd.name.as_str(), "discard" | "multi" | "watch" | "quit" | "reset")
    {
        queue(me, cmd, a);
        return false;
    }
    if (any & flag::ADMIN != 0 && crate::audit::on() || gates & gate::AUDIT != 0)
        && !obeyed
        && me.id != 0
        && !t.password.as_ref().is_some_and(|result| result.recorded(me))
        && !record(me, cmd, a)
    {
        reject(t, me, Some(cmd), crate::audit::NO_LINE);
        return false;
    }
    true
}
/// Administrative commands and those that touch keys of `audit-keys` stand in the audit file, those of a transaction when
/// EXEC comes. False: there is no line, and nothing may happen without one.
#[cold]
pub fn record(me: &Client, cmd: &Command, a: Args) -> bool {
    let info = if me.flags & state::SCRIPT != 0 { srv().client(me.id) } else { None };
    let who = (&me.user.name[..], &info.as_ref().unwrap_or(&me.info).addr[..], me.id);
    let line = |cmd: &Command, a: Args| {
        // Servers of one group and replicas talk to each other all the time.
        let between = cmd.real() == "group|hear" || cmd.name == "replconf" && me.flags & state::REPLICA != 0;
        let done = !cmd.has(flag::ADMIN)
            || between
            || crate::audit::command(who, a, |i| crate::cmd::admin::secret_there(cmd, a, i));
        done && (!srv().has(gate::AUDIT) || crate::audit::touches(who, cmd, a))
    };
    let queued = || {
        me.multi.iter().flat_map(|m| &m.queue).all(|q| {
            let a: Vec<&[u8]> = q.args.iter().map(|x| &x[..]).collect();
            line(q.cmd, &a)
        })
    };
    line(cmd, a) && (!cmd.has(flag::EXEC) || queued())
}
