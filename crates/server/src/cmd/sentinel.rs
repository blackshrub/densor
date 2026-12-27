//! SENTINEL, for clients that ask a Sentinel where the primary is. The servers of a group know that themselves, so each
//! of them answers, and nobody has to run Sentinels beside a group.
use super::List;
use crate::cluster::{self, Node};
use crate::exec::{Args, Ctx, Res};
use crate::failover::To;
use crate::{clock, group, link, log, text};
use std::sync::Mutex;

const NO_NAME: &str = "ERR No such master with that name";
const FIXED: &str = "ERR The servers of a group watch each other. Whom they watch stands in the setting 'group'";

pub const LIST: List = &[
    ("sentinel", |c, _| Err(super::admin::no_sub(c.cmd))),
    ("sentinel|ckquorum", quorum),
    ("sentinel|config", fixed),
    ("sentinel|debug", fixed),
    ("sentinel|failover", failover),
    ("sentinel|flushconfig", fixed),
    ("sentinel|get-master-addr-by-name", address),
    ("sentinel|get-primary-addr-by-name", address),
    ("sentinel|help", |c, _| {
        super::admin::help_lines(
            c,
            &[
                "CKQUORUM <name>",
                "    Tell whether enough servers of the group are there to choose a leader.",
                "FAILOVER <name>",
                "    Give the role of the leader to another server, without losing a write.",
                "GET-PRIMARY-ADDR-BY-NAME <name>",
                "    Return the address and the port of the leader.",
                "MYID",
                "    Return the name of this server.",
                "PRIMARIES",
                "    Return the leader, once for each name in the setting 'group-name'.",
                "PRIMARY <name>",
                "    Return the leader.",
                "REPLICAS <name>",
                "    Return the servers that follow the leader.",
                "SENTINELS <name>",
                "    Return the other servers of the group, which can all be asked like this one.",
            ],
        )
    }),
    ("sentinel|info-cache", fixed),
    ("sentinel|is-master-down-by-addr", fixed),
    ("sentinel|is-primary-down-by-addr", fixed),
    ("sentinel|master", primary),
    ("sentinel|masters", primaries),
    ("sentinel|monitor", fixed),
    ("sentinel|myid", |c, _| {
        match nodes(c).iter().find(|n| n.me) {
            Some(n) => c.out.text(&n.id),
            None => return Err(super::cluster::NOT_FOUND.into()),
        }
        Ok(())
    }),
    ("sentinel|pending-scripts", fixed),
    ("sentinel|primaries", primaries),
    ("sentinel|primary", primary),
    ("sentinel|remove", fixed),
    ("sentinel|replicas", replicas),
    ("sentinel|reset", fixed),
    ("sentinel|sentinels", |c, a| {
        known(c, a[2])?;
        let l: Vec<_> = nodes(c).into_iter().filter(|n| !n.me).collect();
        c.out.array(l.len());
        l.iter().for_each(|n| watcher(c, n));
        Ok(())
    }),
    ("sentinel|set", fixed),
    ("sentinel|simulate-failure", fixed),
    ("sentinel|slaves", replicas),
];
fn fixed(_: &mut Ctx, _: Args) -> Res {
    Err(FIXED.into())
}
/// All servers of the group with their addresses for this client, the leader first.
fn nodes(c: &Ctx) -> Vec<Node> {
    cluster::nodes(&c.me.info)
}
/// The names that clients may use for the group.
fn names(c: &Ctx) -> Vec<String> {
    c.sv.config.text("group-name").split_whitespace().map(String::from).collect()
}
fn known(c: &Ctx, name: &[u8]) -> Res {
    let l = names(c);
    if l.iter().any(|n| n.as_bytes() == name) {
        return Ok(());
    }
    // A client with a wrong name only says that it finds no server.
    static TOLD: Mutex<Vec<Vec<u8>>> = Mutex::new(vec![]);
    let mut told = TOLD.lock().unwrap();
    if told.len() < 16 && !told.iter().any(|n| n == name) {
        told.push(name.into());
        log::warn(&format!(
            "A client asks for the leader of '{}'. The setting 'group-name' only has '{}'.",
            text::lossy(&name[..name.len().min(64)]),
            l.join(" ")
        ));
    }
    Err(NO_NAME.into())
}
/// Somebody leads, or it is about to be decided.
fn led(c: &Ctx) -> bool {
    c.sv.group.lacks() == group::LED
}
/// Whoever has to wait for a leader did so already.
fn address(c: &mut Ctx, a: Args) -> Res {
    let l = if known(c, a[2]).is_ok() && led(c) { nodes(c) } else { vec![] };
    match l.first().filter(|n| n.primary) {
        Some(n) => c.out.texts(&[n.ip.clone(), n.any_port(c.me.info.tls).to_string()]),
        None => c.out.nil_array(),
    }
    Ok(())
}
fn primary(c: &mut Ctx, a: Args) -> Res {
    known(c, a[2])?;
    let l = nodes(c);
    match l.first().filter(|n| n.primary) {
        Some(_) => leader(c, &text::lossy(a[2]), &l),
        None => return Err("ERR The group has no leader yet".into()),
    }
    Ok(())
}
fn primaries(c: &mut Ctx, _: Args) -> Res {
    let (l, names) = (nodes(c), names(c));
    let there = l.first().is_some_and(|n| n.primary);
    c.out.array(if there { names.len() } else { 0 });
    names.iter().filter(|_| there).for_each(|n| leader(c, n, &l));
    Ok(())
}
fn replicas(c: &mut Ctx, a: Args) -> Res {
    known(c, a[2])?;
    let l = nodes(c);
    let lead = l.first().filter(|n| n.primary).map(|n| (n.ip.clone(), n.any_port(c.me.info.tls)));
    let l: Vec<_> = l.iter().filter(|n| !n.primary).collect();
    c.out.array(l.len());
    l.iter().for_each(|n| follower(c, n, lead.as_ref()));
    Ok(())
}
fn put(c: &mut Ctx, l: &[(&str, String)]) {
    c.out.map(l.len());
    for (k, v) in l {
        c.out.text(k);
        c.out.text(v);
    }
}
type Fields = Vec<(&'static str, String)>;
/// What Sentinel tells about each server first. The members of a group hear each other several times in a second.
fn head(c: &Ctx, name: String, n: &Node, flags: String) -> Fields {
    let heard = if n.fails { c.sv.group.patience() as i64 } else { 0 };
    let mut l = vec![
        ("name", name),
        ("ip", n.ip.clone()),
        ("port", n.any_port(c.me.info.tls).to_string()),
        ("runid", n.id.clone()),
        ("flags", flags),
        ("link-pending-commands", "0".into()),
        ("link-refcount", "1".into()),
        ("last-ping-sent", "0".into()),
        ("last-ok-ping-reply", heard.to_string()),
        ("last-ping-reply", heard.to_string()),
    ];
    if n.fails {
        l.push(("s-down-time", heard.to_string()));
    }
    l.push(("down-after-milliseconds", c.sv.group.patience().to_string()));
    l
}
fn leader(c: &mut Ctx, name: &str, l: &[Node]) {
    let down = !led(c) || l[0].fails;
    let mut f = head(c, name.into(), &l[0], if down { "s_down,o_down,master" } else { "master" }.into());
    let others = l.iter().filter(|n| !n.me && !n.fails).count();
    f.extend([
        ("info-refresh", "0".into()),
        ("role-reported", "master".into()),
        ("role-reported-time", c.sv.group.since().to_string()),
        ("config-epoch", cluster::epoch().to_string()),
        ("num-slaves", (l.len() - 1).to_string()),
        ("num-other-sentinels", others.to_string()),
        ("quorum", (l.len() / 2 + 1).to_string()),
        ("failover-timeout", c.sv.config.text("cluster-manual-failover-timeout")),
        ("parallel-syncs", "1".into()),
    ]);
    put(c, &f);
}
fn follower(c: &mut Ctx, n: &Node, lead: Option<&(String, u16)>) {
    let flags = if n.fails { "s_down,slave,disconnected" } else { "slave" };
    let mut f = head(c, format!("{}:{}", n.ip, n.any_port(c.me.info.tls)), n, flags.into());
    let (host, port) = lead.cloned().unwrap_or(("?".into(), 0));
    f.extend([
        ("info-refresh", "0".into()),
        ("role-reported", "slave".into()),
        ("role-reported-time", c.sv.group.since().to_string()),
        ("master-link-down-time", "0".into()),
        ("master-link-status", if n.fails || lead.is_none() { "err" } else { "ok" }.into()),
        ("master-host", host),
        ("master-port", port.to_string()),
        ("slave-priority", "100".into()),
        ("slave-repl-offset", n.at.to_string()),
        ("replica-announced", "1".into()),
    ]);
    put(c, &f);
}
fn watcher(c: &mut Ctx, n: &Node) {
    let flags = if n.fails { "s_down,sentinel,disconnected" } else { "sentinel" };
    let mut f = head(c, n.id.clone(), n, flags.into());
    f.extend([("last-hello-message", "0".into()), ("voted-leader", "?".into()), ("voted-leader-epoch", "0".into())]);
    put(c, &f);
}
fn quorum(c: &mut Ctx, a: Args) -> Res {
    known(c, a[2])?;
    let l = nodes(c);
    let n = l.iter().filter(|n| !n.fails).count();
    if n > l.len() / 2 && led(c) {
        c.out.status(&format!("OK {n} usable Sentinels. Quorum and failover authorization can be reached"));
        return Ok(());
    }
    Err(format!("NOQUORUM {n} usable Sentinels. More than half of the {} servers have to agree", l.len()).into())
}
/// Both forms of the command mean the planned one here: nobody has to say that a leader is gone.
fn failover(c: &mut Ctx, a: Args) -> Res {
    known(c, a[2])?;
    if c.sv.failover.runs() {
        return Err("INPROG Failover already in progress".into());
    }
    if link::upstream().is_some() {
        // This server is as good as any other, and it can ask.
        link::ask_role().map_err(|_| "NOGOODSLAVE No suitable replica to promote")?;
    } else {
        let ms = c.sv.config.num("cluster-manual-failover-timeout") as u64;
        c.sv.failover.begin(c, To::Any, ms, false).map_err(|_| "NOGOODSLAVE No suitable replica to promote")?;
        log::note(&format!("SENTINEL FAILOVER by '{}'", super::client::line(&c.me.info, clock::now_ms())));
    }
    c.out.ok();
    Ok(())
}
