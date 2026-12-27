//! Cluster mode: one server with all slots and its replicas, told in the words that clients of a cluster know. There are
//! no pieces and no votes, so everything comes from what replication knows anyway.
use crate::client::{Client, Info, state};
use crate::command::{Command, category, flag};
use crate::exec::Args;
use crate::server::srv;
use crate::{clock, link, repl, text};
use densor_store::db::slot;
use std::net::IpAddr;

pub const SLOTS: i64 = 1 << 14;

/// A server as one client shall see it.
pub struct Node {
    pub id: String,
    pub ip: String,
    /// Its host name, empty if none is known.
    pub name: String,
    pub plain: u16,
    pub tls: u16,
    /// Its place in the stream of changes.
    pub at: i64,
    pub primary: bool,
    pub me: bool,
    linked: bool,
}
impl Node {
    /// The port for a client that comes the same way as the one that asks.
    pub fn port(&self, tls: bool) -> u16 {
        if tls && self.tls != 0 || self.plain == 0 { self.tls } else { self.plain }
    }
    /// Where clients shall go. None: to the address they used already.
    pub fn endpoint(&self) -> Option<&str> {
        match srv().config.text("cluster-preferred-endpoint-type").as_str() {
            "unknown-endpoint" => None,
            "hostname" if !self.name.is_empty() => Some(&self.name),
            _ => Some(&self.ip),
        }
    }
    /// Its line in CLUSTER NODES.
    pub fn line(&self, tls: bool, primary: &str) -> String {
        let c = &srv().config;
        let (port, name) = (self.port(tls), if self.name.is_empty() { "" } else { "," });
        // Nobody listens there, but parsers want a number. It is the one that Valkey would show.
        let bus = match (c.num("cluster-announce-bus-port") as u32, c.num("cluster-port") as u32) {
            (n, _) if n != 0 && self.me => n,
            (_, n) if n != 0 => n,
            _ => Some(port as u32 + 10000).filter(|n| *n < 65536).unwrap_or(0),
        };
        format!(
            "{} {}:{port}@{bus}{name}{} {}{} {} 0 {} 1 {}{}",
            self.id,
            self.ip,
            self.name,
            if self.me { "myself," } else { "" },
            if self.primary { "master" } else { "slave" },
            if self.primary { "-" } else { primary },
            if self.me { 0 } else { clock::now_ms() },
            if self.linked { "connected" } else { "disconnected" },
            if self.primary { " 0-16383" } else { "" },
        )
    }
}
/// The name of a replica. Both sides can work it out, so nobody has to store or send it.
fn id_of(ip: &str, port: u16) -> String {
    let d = aws_lc_rs::digest::digest(&aws_lc_rs::digest::SHA256, format!("{ip}:{port}").as_bytes());
    text::hex(&d.as_ref()[..20])
}
/// All servers that are known here, the primary first.
pub fn nodes(client: &Info) -> Vec<Node> {
    let (sv, c) = (srv(), &srv().config);
    let port = |l: [&str; 3]| l.iter().map(|n| c.num(n) as u16).find(|n| *n != 0).unwrap_or(0);
    let here = client.laddr.rsplit_once(':').and_then(|x| x.0.trim_matches(['[', ']']).parse::<IpAddr>().ok());
    let family = if here.is_some_and(|i| i.is_ipv6()) { "ipv6" } else { "ipv4" };
    let told = [&format!("cluster-announce-client-{family}"), "cluster-announce-ip"].map(|n| c.text(n));
    let (up, first) = (link::upstream(), sv.repl.names.lock().unwrap().id.clone());
    let at = sv.feed.position() as i64;
    let me = Node {
        id: match up {
            Some(_) => link::known_as(|ip, port| id_of(ip, port)),
            None => first.clone(),
        },
        ip: told.into_iter().find(|x| !x.is_empty()).or(here.map(|i| i.to_string())).unwrap_or_default(),
        name: c.text("cluster-announce-hostname"),
        plain: port(["cluster-announce-client-port", "cluster-announce-port", "port"]),
        tls: port(["cluster-announce-client-tls-port", "cluster-announce-tls-port", "tls-port"]),
        at,
        primary: up.is_none(),
        me: true,
        linked: true,
    };
    // Only the port that replication uses is known of another server. Those that belong together mostly listen on the
    // same ports, so the other one is taken to be ours.
    let other = |id: String, ip: String, port: u16, by_tls: bool, at: i64| {
        let name = if ip.parse::<IpAddr>().is_ok() { String::new() } else { ip.clone() };
        let (plain, tls) = if by_tls { (c.num("port") as u16, port) } else { (port, c.num("tls-port") as u16) };
        Node { id, ip, name, plain, tls, at, primary: false, me: false, linked: true }
    };
    let mut l = vec![];
    if let Some(u) = up {
        let linked = u.state == "connected";
        l.push(Node { primary: true, linked, ..other(first, u.host, u.port, c.on("tls-replication"), at) });
    }
    l.push(me);
    // Tools that only read the stream have no port. Nobody can ask them anything.
    for r in repl::replicas().into_iter().filter(|r| r.online && r.port != 0) {
        l.push(other(id_of(&r.ip, r.port), r.ip, r.port, r.tls, r.offset as i64));
    }
    l
}
fn slot_of(cmd: &Command, a: Args) -> Option<u16> {
    let mut l = vec![];
    cmd.keys(a, &mut l).ok()?;
    l.first().map(|p| slot(a[p.at]))
}
/// Asked on a replica only. Err: the primary has to answer this.
pub fn route(me: &Client, cmd: &Command, a: Args, write: bool) -> Result<(), String> {
    // A message reaches everybody only from the primary: replicas get it from there, and nothing goes the other way.
    let send = matches!(cmd.name.as_str(), "publish" | "spublish");
    if !send && (me.flags & state::READONLY != 0 && !write || cmd.acl & category::PUBSUB != 0) {
        return Ok(());
    }
    let queued = || {
        me.multi.iter().filter(|_| cmd.has(flag::EXEC)).flat_map(|m| &m.queue).find_map(|q| {
            let a: Vec<&[u8]> = q.args.iter().map(|x| &x[..]).collect();
            slot_of(q.cmd, &a)
        })
    };
    let hit = if send { Some(slot(a[1])) } else { slot_of(cmd, a).or_else(queued) };
    let (Some(slot), l) = (hit, nodes(&me.info)) else { return Ok(()) };
    if l[0].me {
        return Ok(());
    }
    Err(format!("MOVED {slot} {}:{}", l[0].endpoint().unwrap_or(""), l[0].port(me.info.tls)))
}
