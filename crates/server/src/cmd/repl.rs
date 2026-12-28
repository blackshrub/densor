//! What replicas send, and commands that wait for replicas.
use super::{List, is};
use crate::client::state;
use crate::cluster::Address;
use crate::exec::{Args, Ctx, NOT_INT, Res, SYNTAX};
use crate::failover::To;
use crate::server::gate;
use crate::{acl, clock, link, log, mirror, repl, text};

pub const LIST: List = &[
    ("failover", failover),
    ("psync", |c, a| {
        if a.len() > 3 && is(a[3], "failover") && c.me.flags & state::REPLICA == 0 {
            take_over(c, a)?;
        }
        repl::sync(c, Some((a[1], a[2])))
    }),
    ("replconf", tell),
    ("replicaof", replicaof),
    ("slaveof", replicaof),
    ("sync", |c, _| repl::sync(c, None)),
    ("wait", |c, a| {
        if c.sv.has(gate::REPLICA) {
            return Err("ERR WAIT cannot be used with replica instances. Please also note that since Redis 4.0 if a \
                        replica is configured to be writable (which is not the default) writes to replicas are just \
                        local and are not propagated."
                .into());
        }
        let n = text::int(a[1]).ok_or(NOT_INT)?;
        let until = c.deadline(a[2], true)?;
        repl::wait(c, n, None, until);
        Ok(())
    }),
    ("waitaof", |c, a| {
        let here = text::int(a[1]).ok_or(NOT_INT)?;
        if !(0..=1).contains(&here) {
            return Err("ERR value is out of range, value must between 0 and 1".into());
        }
        let n = text::int(a[2]).filter(|n| *n >= 0).ok_or("ERR value is out of range, must be positive")?;
        let until = c.deadline(a[3], true)?;
        if c.sv.has(gate::REPLICA) {
            return Err("ERR WAITAOF cannot be used with replica instances. Please also note that writes to replicas \
                        are just local and are not propagated."
                .into());
        }
        if here == 1 && !c.sv.log.on() {
            return Err(repl::NO_LOG.into());
        }
        repl::wait(c, n, Some(here), until);
        Ok(())
    }),
];
fn port(b: &[u8]) -> Res<u16> {
    text::int(b).and_then(|n| u16::try_from(n).ok()).ok_or("ERR Invalid master port".into())
}
pub const IN_GROUP: &str = "ERR This server belongs to a group, which decides itself who leads";
/// FAILOVER: a replica becomes the primary, and this server follows it.
fn failover(c: &mut Ctx, a: Args) -> Res {
    if a.len() == 2 && is(a[1], "abort") {
        if !c.sv.failover.stop(c.t, "Failover manually aborted") {
            return Err("ERR No failover in progress.".into());
        }
        c.out.ok();
        return Ok(());
    }
    let (mut ms, mut force, mut to, mut i) = (0, false, To::Any, 1);
    while i < a.len() {
        if is(a[i], "timeout") && i + 1 < a.len() && ms == 0 {
            ms = text::int(a[i + 1]).ok_or(NOT_INT)?;
            if ms <= 0 {
                return Err("ERR FAILOVER timeout must be greater than 0".into());
            }
            i += 2;
        } else if is(a[i], "to") && i + 2 < a.len() && matches!(to, To::Any) {
            let n = text::int(a[i + 2]).ok_or(NOT_INT)?;
            to = To::At(text::lossy(a[i + 1]), u16::try_from(n).unwrap_or(0));
            i += 3;
        } else if is(a[i], "force") && !force {
            force = true;
            i += 1;
        } else {
            return Err(SYNTAX);
        }
    }
    if let To::At(host, port) = &to
        && mirror::is_there(host, *port)
    {
        to = To::Mirror(format!("{host}:{port}"));
    }
    c.sv.failover.begin(c, to, ms as u64, force)?;
    c.out.ok();
    Ok(())
}
/// What CLUSTER FAILOVER at a replica brings here: it wants the role of this server, or has it already. The replica
/// reads no answers, so a refusal stands only in the log here, also when its user may not use FAILOVER. The client
/// that asked the replica had its OK before.
fn role(c: &mut Ctx, v: &[u8], r: &repl::Copy) -> Res {
    let (cmd, a) = (c.sv.table.find(b"failover").expect("a known command"), [&b"failover"[..]]);
    acl::check(c.me, cmd, &a).map_err(|e| acl::why(&c.me.user, cmd, &a, e, true))?;
    let (ip, port) = r.place();
    if is(v, "hand-over") {
        let ms = c.sv.config.num("cluster-manual-failover-timeout") as u64;
        let to = r.member.as_ref().map_or(To::At(ip, port), |m| To::Member(m.number));
        return c.sv.failover.begin(c, to, ms, false);
    }
    if c.sv.group.on() {
        return Err(IN_GROUP.into());
    }
    if !is(v, "taken-over") {
        return Err("ERR Unknown word in REPLCONF densor-role".into());
    }
    c.sv.failover.stop(c.t, "A replica has taken the role already");
    if c.sv.has(gate::REPLICA) {
        return Err("ERR This server is a replica itself".into());
    }
    link::follow(c.t, &ip, port);
    log::note(&format!("The replica at {ip}:{port} has taken the role of this server, which follows it from now on."));
    // It waits for this, to be sure that the message arrived.
    r.end();
    Ok(())
}
/// The primary of this server asks it to take over.
fn take_over(c: &mut Ctx, a: Args) -> Res {
    if c.sv.group.on() {
        return Err(IN_GROUP.into());
    }
    log::note(&format!("Failover request received for replid {}.", text::lossy(a[1])));
    if !c.sv.has(gate::REPLICA) {
        return Err("ERR PSYNC FAILOVER can't be sent to a master.".into());
    }
    if !a[1].eq_ignore_ascii_case(c.sv.repl.names.lock().unwrap().id.as_bytes()) {
        return Err("ERR PSYNC FAILOVER replid must match my replid.".into());
    }
    link::catch_up(c.t, text::int(a[2]).unwrap_or(1).max(1) as u64 - 1);
    let by = super::client::line(&c.me.info, clock::now_ms());
    link::lead(c.t);
    log::note(&format!("MASTER MODE enabled (failover request from '{by}')"));
    Ok(())
}
/// REPLICAOF: copies from another server, or stops that.
fn replicaof(c: &mut Ctx, a: Args) -> Res {
    let alone = is(a[1], "no") && is(a[2], "one");
    if c.sv.group.on() && !(alone && c.sv.has(gate::AWAY)) {
        return Err(IN_GROUP.into());
    }
    if c.sv.group.on() && c.sv.has(gate::REPLICA) {
        let l = c.sv.group.seats().into_iter().find(|s| s.leads && s.alive);
        let who = l.map_or("nobody at the moment".into(), |s| format!("{}:{}", s.host, s.port));
        return Err(format!("ERR Only the leader of the group can take the data back: {who}").into());
    }
    if c.sv.has(gate::TAKEOVER) {
        return Err("ERR REPLICAOF not allowed while data comes from another server.".into());
    }
    if c.sv.failover.runs() {
        return Err("ERR REPLICAOF not allowed while failing over.".into());
    }
    let by = super::client::line(&c.me.info, clock::now_ms());
    if alone {
        if c.sv.has(gate::REPLICA) {
            // When the data went back this one goes on refusing requests: a Sentinel may have sent this.
            link::lead(c.t);
            log::note(&format!("MASTER MODE enabled (user request from '{by}')"));
        } else if mirror::stay(c.t.id) {
            log::note(&format!("This server takes requests again (user request from '{by}')"));
            if c.sv.group.on() {
                c.me.net.hold.touch(c.sv.group.era(), true);
            }
        }
        c.out.ok();
        return Ok(());
    }
    if c.me.flags & state::REPLICA != 0 {
        return Err("ERR Command is not valid when client is a replica.".into());
    }
    let port = port(a[2])?;
    let host = text::lossy(a[1]);
    if link::upstream().is_some_and(|l| l.host.eq_ignore_ascii_case(&host) && l.port == port) {
        log::note(
            "REPLICAOF would result into synchronization with the master we are already connected with. No operation performed.",
        );
        c.out.status("OK Already connected to specified master");
        return Ok(());
    }
    link::follow(c.t, &host, port);
    log::note(&format!("REPLICAOF {host}:{port} enabled (user request from '{by}')"));
    c.out.ok();
    Ok(())
}
/// REPLCONF: a replica tells about itself, before it asks for data and then from time to time.
fn tell(c: &mut Ctx, a: Args) -> Res {
    if a.len() % 2 == 0 {
        return Err(SYNTAX);
    }
    for p in a[1..].chunks(2) {
        let (what, v) = (p[0], p[1]);
        let number = || text::int(v).ok_or(NOT_INT);
        if is(what, "ack") {
            let more = |name: &str| a[3..].chunks(2).find(|m| is(m[0], name)).and_then(|m| text::int(m[1]));
            if let Some(at) = text::int(v) {
                repl::answered(c, at, more("fack"), more("held"));
            }
            return Ok(());
        }
        if is(what, "getack") {
            return Ok(());
        }
        let streams = c.me.flags & state::REPLICA != 0;
        if streams && !is(what, "densor-address") && !is(what, "densor-role") {
            continue;
        }
        let side = c.me.copy.get_or_insert_default();
        if let (true, true, Some(r)) = (streams, is(what, "densor-role"), side.copy.clone()) {
            if let Err(e) = role(c, v, &r) {
                let ((ip, port), v) = (r.place(), text::lossy(v));
                log::warn(&format!("The replica at {ip}:{port} asked for a change of roles ({v}): {}", e.0));
            }
            return Ok(());
        }
        match () {
            _ if is(what, "listening-port") => side.port = number()? as u16,
            _ if is(what, "ip-address") => {
                if v.len() > 255 {
                    let n = v.len();
                    return Err(
                        format!("ERR REPLCONF ip-address provided by replica instance is too long: {n} bytes").into()
                    );
                }
                side.ip = text::lossy(v);
            }
            _ if is(what, "capa") => {
                side.eof |= is(v, "eof");
                side.psync2 |= is(v, "psync2");
            }
            _ if is(what, "densor-group") => side.member = Some(c.sv.group.meets(v)?),
            // Which version the replica has. Who says it reads the files of today.
            _ if is(what, "version") => side.known = true,
            // Where clients find it, and in return where they find this server.
            _ if is(what, "densor-address") => {
                let told = Address::read(v);
                if let (true, Some(r)) = (streams, &side.copy) {
                    // It gets no answers any more, only changes.
                    r.moved(told);
                    return Ok(());
                }
                if told.is_none() {
                    return Err("ERR Invalid address in REPLCONF densor-address".into());
                }
                let own = Address::own();
                c.out.status(&format!("OK {}", own.line()));
                side.told = own.for_asker(told.as_ref()).line();
                side.address = told;
                return Ok(());
            }
            _ if is(what, "rdb-only") => match number()? {
                n @ (0 | 1) => side.copy_only = n == 1,
                _ => return Err("ERR value is out of range, value must between 0 and 1".into()),
            },
            _ if is(what, "rdb-filter-only") => {
                let Some(words) = text::words(v) else { return Err("ERR Missing rdb-filter-only values".into()) };
                (side.no_data, side.no_functions) = (true, true);
                for w in words {
                    if !is(&w, "functions") {
                        let w = text::lossy(&w);
                        return Err(format!("ERR Unsupported rdb-filter-only option: {w}").into());
                    }
                    side.no_functions = false;
                }
            }
            _ => {
                // Only KeyDB names itself in this way, and goes on after a refusal.
                side.keydb |= is(what, "uuid");
                return Err(format!("ERR Unrecognized REPLCONF option: {}", text::lossy(what)).into());
            }
        }
    }
    c.out.ok();
    Ok(())
}
