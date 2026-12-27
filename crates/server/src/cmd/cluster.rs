//! CLUSTER, for clients that expect many servers with a part of the keys each. This one has all slots.
use super::List;
use crate::cluster::{self, Node, SLOTS};
use crate::exec::{Args, Ctx, NOT_INT, Res};
use crate::{client::state, config, text};

const OFF: &str = "ERR This instance has cluster support disabled";
const FIXED: &str = "ERR This server holds all slots by itself: slots and nodes cannot be changed";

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
    ("cluster|failover", fixed),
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
                "SLOTS",
                "    Return the range of slots with the addresses, ports and ids of the primary and its replicas.",
                "SHARDS",
                "    Return the range of slots and details of the nodes.",
            ],
        )
    }),
    ("cluster|info", |c, _| {
        let n = nodes(c)?.len();
        let s = format!(
            "cluster_state:ok\r\ncluster_slots_assigned:{SLOTS}\r\ncluster_slots_ok:{SLOTS}\r\n\
             cluster_slots_pfail:0\r\ncluster_slots_fail:0\r\ncluster_nodes_pfail:0\r\ncluster_nodes_fail:0\r\n\
             cluster_voting_nodes_pfail:0\r\ncluster_voting_nodes_fail:0\r\ncluster_known_nodes:{n}\r\n\
             cluster_size:1\r\ncluster_current_epoch:1\r\ncluster_my_epoch:1\r\ncluster_stats_messages_sent:0\r\n\
             cluster_stats_messages_received:0\r\ntotal_cluster_links_buffer_limit_exceeded:0\r\n"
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
        l.iter().filter(|n| n.me).for_each(|n| c.out.text(&n.id));
        Ok(())
    }),
    // The servers of a shard have to agree on this name, and all of them know the one of the primary.
    ("cluster|myshardid", |c, _| {
        let l = nodes(c)?;
        c.out.text(&l[0].id);
        Ok(())
    }),
    ("cluster|nodes", |c, _| {
        let (l, tls) = (nodes(c)?, c.me.info.tls);
        let s: String = l.iter().map(|n| n.line(tls, &l[0].id) + "\n").collect();
        c.out.verbatim("txt", s.as_bytes());
        Ok(())
    }),
    ("cluster|replicas", replicas),
    ("cluster|replicate", fixed),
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
    if i != 0 {
        return Err("ERR The specified node is not a master".into());
    }
    c.out.array(l.len() - 1);
    l[1..].iter().for_each(|n| c.out.text(&n.line(tls, &l[0].id)));
    Ok(())
}
fn slots(c: &mut Ctx, _: Args) -> Res {
    let (l, tls) = (nodes(c)?, c.me.info.tls);
    let kind = c.sv.config.text("cluster-preferred-endpoint-type");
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
    c.out.array(1);
    c.out.map(3);
    c.out.text("slots");
    c.out.array(2);
    c.out.int(0);
    c.out.int(SLOTS - 1);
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
        c.out.text(if n.primary || n.at != 0 { "online" } else { "loading" });
    }
    c.out.text("id");
    c.out.text(&l[0].id);
    Ok(())
}
