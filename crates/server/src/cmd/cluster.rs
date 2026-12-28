//! CLUSTER, for clients that expect many servers with a part of the keys each. This one has all slots.
use super::repl::IN_GROUP;
use super::{List, is};
use crate::cluster::{self, Node, SLOTS};
use crate::exec::{Args, Ctx, NOT_INT, Res, SYNTAX};
use crate::failover::To;
use crate::group::LED;
use crate::server::gate;
use crate::takeover::Address;
use crate::{client::state, clock, config, link, log, mirror, repl, text};

const OFF: &str = "ERR This instance has cluster support disabled";
const FIXED: &str = "ERR This server holds all slots by itself: slots and nodes cannot be changed";
pub const NOT_FOUND: &str = "ERR This server does not find itself in the setting 'group' yet";

pub const LIST: List = &[
    // It follows a redirect to a server that is about to get the slot. That never happens here.
    ("asking", |c, _| set(c, 0, 0)),
    ("cluster", |c, _| Err(super::admin::no_sub(c.cmd))),
    ("cluster|addslots", fixed),
    ("cluster|addslotsrange", fixed),
    ("cluster|bumpepoch", fixed),
    ("cluster|cancelslotmigrations", fixed),
    ("cluster|count-failure-reports", |c, a| {
        node(c, a[2])?;
        c.out.int(0);
        Ok(())
    }),
    ("cluster|countkeysinslot", |c, a| {
        let slot = slot(a[2])?.ok_or("ERR Invalid slot")?;
        let (now, mut n) = (c.now, 0);
        c.db.each(c.s, c.db.slot_segments(slot), |r| n += !r.expired(now) as i64);
        c.out.int(n);
        Ok(())
    }),
    ("cluster|delslots", fixed),
    ("cluster|delslotsrange", fixed),
    ("cluster|failover", failover),
    ("cluster|flushslot", missing),
    ("cluster|flushslots", fixed),
    ("cluster|forget", fixed),
    ("cluster|getkeysinslot", |c, a| {
        let (slot, most) = (slot(a[2])?, text::int(a[3]).ok_or(NOT_INT)?);
        let (Some(slot), Ok(most)) = (slot, usize::try_from(most)) else {
            return Err("ERR Invalid slot or number of keys".into());
        };
        let (now, mut l) = (c.now, vec![]);
        c.db.each(c.s, c.db.slot_segments(slot), |r| {
            if l.len() < most && !r.expired(now) {
                let mut k = vec![];
                r.put_key(&mut k);
                l.push(k);
            }
        });
        c.out.array(l.len());
        l.iter().for_each(|k| c.out.bulk(k));
        Ok(())
    }),
    ("cluster|getslotmigrations", none),
    ("cluster|help", |c, _| {
        super::admin::help_lines(
            c,
            &[
                "COUNTKEYSINSLOT <slot>",
                "    Return the number of keys in <slot>.",
                "FAILOVER [FORCE|TAKEOVER]",
                "    Make this replica the primary. FORCE and TAKEOVER do not ask the old one.",
                "GETKEYSINSLOT <slot> <count>",
                "    Return key names in a slot.",
                "INFO",
                "    Return information about the cluster.",
                "KEYSLOT <key>",
                "    Return the hash slot for <key>.",
                "MYID",
                "    Return the node id.",
                "MYSHARDID",
                "    Return the node's shard id.",
                "NODES",
                "    Return the nodes, one in a line:",
                "    <id> <ip:port@bus-port[,hostname]> <flags> <primary> <pings> <pongs> <epoch> <link> <slot> ...",
                "REPLICAS <node-id>",
                "    Return <node-id> replicas.",
                "REPLICATE <node-id>",
                "    Follow this node. Sent to the primary with the id of a replica, the two change roles.",
                "SLOTS",
                "    Return the range of slots with the addresses, ports and ids of the primary and its replicas.",
                "SHARDS",
                "    Return the range of slots and details of the nodes.",
            ],
        )
    }),
    ("cluster|info", |c, _| {
        let (l, epoch) = (nodes(c)?, cluster::epoch());
        let (n, gone) = (l.len(), l.iter().filter(|n| n.fails).count());
        let (state, ok) = if c.sv.group.lacks() == LED { ("ok", SLOTS) } else { ("fail", 0) };
        let fail = SLOTS - ok;
        let s = format!(
            "cluster_state:{state}\r\ncluster_slots_assigned:{SLOTS}\r\ncluster_slots_ok:{ok}\r\n\
             cluster_slots_pfail:0\r\ncluster_slots_fail:{fail}\r\ncluster_nodes_pfail:0\r\n\
             cluster_nodes_fail:{gone}\r\ncluster_voting_nodes_pfail:0\r\ncluster_voting_nodes_fail:0\r\n\
             cluster_known_nodes:{n}\r\ncluster_size:1\r\ncluster_current_epoch:{epoch}\r\n\
             cluster_my_epoch:{epoch}\r\ncluster_stats_messages_sent:0\r\ncluster_stats_messages_received:0\r\n\
             total_cluster_links_buffer_limit_exceeded:0\r\n"
        );
        c.out.verbatim("txt", s.as_bytes());
        Ok(())
    }),
    ("cluster|keyslot", |c, a| {
        on()?;
        c.out.int(densor_store::db::slot(a[2]) as i64);
        Ok(())
    }),
    ("cluster|links", none),
    ("cluster|meet", fixed),
    ("cluster|migrateslots", fixed),
    ("cluster|myid", |c, _| {
        let l = nodes(c)?;
        c.out.text(&l.iter().find(|n| n.me).ok_or(NOT_FOUND)?.id);
        Ok(())
    }),
    ("cluster|myshardid", |c, _| {
        let l = nodes(c)?;
        c.out.text(&shard(c, &l));
        Ok(())
    }),
    ("cluster|nodes", |c, _| {
        let (l, tls, other) = (nodes(c)?, c.me.info.tls, elsewhere(c));
        let s: String = match &other[..] {
            [] => l.iter().map(|n| n.line(tls, primary(&l)) + "\n").collect(),
            other => others_in_lines(&l[0], tls, other),
        };
        c.out.verbatim("txt", s.as_bytes());
        Ok(())
    }),
    ("cluster|replicas", replicas),
    ("cluster|replicate", replicate),
    ("cluster|reset", fixed),
    ("cluster|saveconfig", fixed),
    ("cluster|set-config-epoch", fixed),
    ("cluster|setslot", fixed),
    ("cluster|shards", shards),
    ("cluster|slaves", replicas),
    ("cluster|slot-stats", missing),
    ("cluster|slots", slots),
    ("cluster|syncslots", fixed),
    ("readonly", |c, _| set(c, state::READONLY, 0)),
    ("readwrite", |c, _| set(c, 0, state::READONLY)),
];
fn on() -> Res {
    if config::CLUSTER.on() { Ok(()) } else { Err(OFF.into()) }
}
fn fixed(_: &mut Ctx, _: Args) -> Res {
    on()?;
    Err(FIXED.into())
}
fn missing(_: &mut Ctx, a: Args) -> Res {
    on()?;
    Err(format!("ERR CLUSTER {} is not supported yet", text::lossy(a[1]).to_uppercase()).into())
}
fn none(c: &mut Ctx, _: Args) -> Res {
    on()?;
    c.out.array(0);
    Ok(())
}
/// Sets and clears flags of the client.
fn set(c: &mut Ctx, add: u32, drop: u32) -> Res {
    on()?;
    c.me.flags = c.me.flags & !drop | add;
    c.out.ok();
    Ok(())
}
/// None: there is no slot with this number.
fn slot(b: &[u8]) -> Res<Option<u16>> {
    on()?;
    let n = text::int(b).ok_or(NOT_INT)?;
    Ok((0..SLOTS).contains(&n).then_some(n as u16))
}
fn nodes(c: &Ctx) -> Res<Vec<Node>> {
    on()?;
    Ok(cluster::nodes(&c.me.info))
}
/// The servers of a shard have to agree on its name, and all of them know the one of the primary. A group has its own.
fn shard(c: &Ctx, l: &[Node]) -> String {
    if c.sv.group.on() { c.sv.group.name() } else { l[0].id.clone() }
}
/// The name of the primary.
fn primary(l: &[Node]) -> &str {
    if l[0].primary { &l[0].id } else { "-" }
}
/// All servers, and which of them has this name.
fn node(c: &Ctx, id: &[u8]) -> Res<(Vec<Node>, usize)> {
    let l = nodes(c)?;
    match l.iter().position(|n| n.id.as_bytes() == id) {
        Some(i) => Ok((l, i)),
        None => Err(format!("ERR Unknown node {}", text::lossy(id)).into()),
    }
}
fn replicas(c: &mut Ctx, a: Args) -> Res {
    let ((l, i), tls) = (node(c, a[2])?, c.me.info.tls);
    if !l[i].primary {
        return Err("ERR The specified node is not a master".into());
    }
    c.out.array(l.len() - 1);
    l[1..].iter().for_each(|n| c.out.text(&n.line(tls, primary(&l))));
    Ok(())
}
/// This replica becomes the primary. OK says that it goes on, not that it is done, as in Valkey.
fn failover(c: &mut Ctx, a: Args) -> Res {
    on()?;
    // Nobody votes here, so both words mean the same.
    let force = a.len() == 3 && (is(a[2], "force") || is(a[2], "takeover"));
    if a.len() > 2 && !force {
        return Err(SYNTAX);
    }
    if c.sv.failover.runs() {
        return Err("ERR CLUSTER FAILOVER not allowed while failing over.".into());
    }
    if !c.sv.has(gate::REPLICA) {
        return Err("ERR You should send CLUSTER FAILOVER to a replica".into());
    }
    if force && c.sv.group.on() {
        return Err(IN_GROUP.into());
    }
    if force {
        let by = super::client::line(&c.me.info, clock::now_ms());
        link::take(c.t);
        log::note(&format!("MASTER MODE enabled (CLUSTER FAILOVER without the primary from '{by}')"));
    } else {
        link::ask_role()?;
    }
    c.out.ok();
    Ok(())
}
/// There is one primary, so a replica follows the right one already, and the primary can only change roles.
fn replicate(c: &mut Ctx, a: Args) -> Res {
    on()?;
    if a.len() != 3 {
        // NO ONE empties the server in Valkey.
        return Err(FIXED.into());
    }
    let (l, i) = node(c, a[2])?;
    if l[i].me {
        return Err("ERR Can't replicate myself".into());
    }
    if !l[i].primary {
        if !l[0].me {
            return Err("ERR I can only replicate a master, not a replica.".into());
        }
        // Not the address in the list: that one is for clients.
        let to = match c.sv.group.number_of(&l[i].id) {
            Some(n) => Some(To::Member(n)),
            None => {
                let r = repl::replicas().into_iter().find(|r| cluster::id_of(&r.ip, r.port) == l[i].id);
                r.map(|r| To::At(r.ip, r.port))
            }
        };
        let to = to.ok_or("ERR The replica is not connected any more")?;
        let ms = c.sv.config.num("cluster-manual-failover-timeout") as u64;
        c.sv.failover.begin(c, to, ms, false)?;
    }
    c.out.ok();
    Ok(())
}
/// The servers of the cluster that has the data instead of this one, and first and last slot of all their parts.
fn elsewhere(c: &mut Ctx) -> Vec<(Address, Vec<(u16, u16)>)> {
    let mut l: Vec<(Address, Vec<_>)> = vec![];
    let away = c.sv.has(gate::AWAY);
    if away && c.sv.group.on() {
        c.me.net.hold.touch(c.sv.group.era(), !c.sv.has(gate::REPLICA));
    }
    for (from, to, at) in if away { mirror::parts() } else { vec![] } {
        match l.iter_mut().find(|x| x.0 == at) {
            Some(x) => x.1.push((from, to)),
            None => l.push((at, vec![(from, to)])),
        }
    }
    l
}
/// The lines of CLUSTER NODES about them. This server is one without slots.
fn others_in_lines(me: &Node, tls: bool, l: &[(Address, Vec<(u16, u16)>)]) -> String {
    let mut s = me.line(tls, "-").trim_end_matches(" 0-16383").to_string() + "\n";
    for ((host, port), parts) in l {
        let (id, now, epoch) = (cluster::id_of(host, *port), clock::now_ms(), cluster::epoch());
        let bus = port.checked_add(10000).unwrap_or(0);
        s += &format!("{id} {host}:{port}@{bus} master - 0 {now} {epoch} connected");
        parts.iter().for_each(|(a, b)| s += &if a == b { format!(" {a}") } else { format!(" {a}-{b}") });
        s.push('\n');
    }
    s
}
fn slots(c: &mut Ctx, _: Args) -> Res {
    let (mut l, tls) = (nodes(c)?, c.me.info.tls);
    let other = elsewhere(c);
    if !other.is_empty() {
        c.out.array(other.iter().map(|x| x.1.len()).sum());
        for ((host, port), (from, to)) in other.iter().flat_map(|x| x.1.iter().map(|p| (&x.0, p))) {
            c.out.array(3);
            c.out.int(*from as i64);
            c.out.int(*to as i64);
            c.out.array(4);
            c.out.text(host);
            c.out.int(*port as i64);
            c.out.text(&cluster::id_of(host, *port));
            c.out.map(0);
        }
        return Ok(());
    }
    let kind = c.sv.config.text("cluster-preferred-endpoint-type");
    if !l[0].primary {
        c.out.array(0);
        return Ok(());
    }
    // Nobody shall read from a server that is gone.
    l.retain(|n| n.primary || !n.fails);
    c.out.array(1);
    c.out.array(2 + l.len());
    c.out.int(0);
    c.out.int(SLOTS - 1);
    for n in &l {
        c.out.array(4);
        match n.endpoint() {
            Some(e) => c.out.text(e),
            None => c.out.nil(),
        }
        c.out.int(n.port(tls) as i64);
        c.out.text(&n.id);
        // What else is known about the address.
        let more = [("ip", &n.ip, kind != "ip"), ("hostname", &n.name, kind != "hostname" && !n.name.is_empty())];
        c.out.map(more.iter().filter(|m| m.2).count());
        for (k, v, _) in more.iter().filter(|m| m.2) {
            c.out.text(k);
            c.out.text(v);
        }
    }
    Ok(())
}
fn shards(c: &mut Ctx, _: Args) -> Res {
    let l = nodes(c)?;
    let other = elsewhere(c);
    if !other.is_empty() {
        c.out.array(other.len());
        let port = if c.sv.config.on("tls-replication") { "tls-port" } else { "port" };
        for ((host, n), parts) in &other {
            let id = cluster::id_of(host, *n);
            c.out.map(3);
            c.out.text("slots");
            c.out.array(2 * parts.len());
            parts.iter().flat_map(|p| [p.0, p.1]).for_each(|n| c.out.int(n as i64));
            c.out.text("nodes");
            c.out.array(1);
            c.out.map(7);
            c.out.text(port);
            c.out.int(*n as i64);
            c.out.text("replication-offset");
            c.out.int(0);
            [("id", &id[..]), ("ip", host), ("endpoint", host), ("role", "master"), ("health", "online")]
                .iter()
                .for_each(|x| [x.0, x.1].iter().for_each(|s| c.out.text(s)));
            c.out.text("id");
            c.out.text(&id);
        }
        return Ok(());
    }
    c.out.array(1);
    c.out.map(3);
    c.out.text("slots");
    if l[0].primary {
        c.out.array(2);
        c.out.int(0);
        c.out.int(SLOTS - 1);
    } else {
        c.out.array(0);
    }
    c.out.text("nodes");
    c.out.array(l.len());
    for n in &l {
        let ports: Vec<_> = [("port", n.plain), ("tls-port", n.tls)].into_iter().filter(|p| p.1 != 0).collect();
        c.out.map(6 + ports.len() + !n.name.is_empty() as usize);
        c.out.text("id");
        c.out.text(&n.id);
        for (k, p) in ports {
            c.out.text(k);
            c.out.int(p as i64);
        }
        [("ip", &n.ip[..]), ("endpoint", n.endpoint().unwrap_or("")), ("hostname", &n.name)]
            .iter()
            .filter(|x| x.0 != "hostname" || !x.1.is_empty())
            .for_each(|x| [x.0, x.1].iter().for_each(|s| c.out.text(s)));
        c.out.text("role");
        c.out.text(if n.primary { "master" } else { "replica" });
        c.out.text("replication-offset");
        c.out.int(n.at);
        c.out.text("health");
        c.out.text(if n.fails {
            "fail"
        } else if n.primary || n.at != 0 {
            "online"
        } else {
            "loading"
        });
    }
    c.out.text("id");
    c.out.text(&shard(c, &l));
    Ok(())
}
