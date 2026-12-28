//! Cluster mode: one server with all slots and its replicas, told in the words that clients of a cluster know. There are
//! no pieces, so everything comes from what replication or the group knows anyway.
use crate::client::{Client, Info, Queued, state};
use crate::command::{Command, category, flag};
use crate::exec::Args;
use crate::group::Seat;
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
    /// The other servers of the group do not reach it.
    pub fails: bool,
    linked: bool,
}
impl Node {
    /// The port for a client that comes the same way as the one that asks. 0: none that is known here.
    pub fn port(&self, tls: bool) -> u16 {
        if tls { self.tls } else { self.plain }
    }
    /// The same, but any port is better than none.
    pub fn any_port(&self, tls: bool) -> u16 {
        any_port(self.plain, self.tls, tls)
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
            "{} {}:{port}@{bus}{name}{} {}{}{} {} 0 {} {} {}{}",
            self.id,
            self.ip,
            self.name,
            if self.me { "myself," } else { "" },
            if self.primary { "master" } else { "slave" },
            if self.fails { ",fail" } else { "" },
            if self.primary { "-" } else { primary },
            if self.me { 0 } else { clock::now_ms() },
            epoch(),
            if self.linked { "connected" } else { "disconnected" },
            if self.primary { " 0-16383" } else { "" },
        )
    }
}
fn any_port(plain: u16, tls: u16, by_tls: bool) -> u16 {
    if by_tls && tls != 0 || plain == 0 { tls } else { plain }
}
/// How often the primary changed, as clients of a cluster count it.
pub fn epoch() -> u64 {
    srv().group.term().max(1)
}
/// What a server tells the one at the other end of the link about itself, for the clients that ask there.
#[derive(Clone, Default)]
pub struct Address {
    /// The name of this run. A server knows itself by it.
    run: String,
    plain: u16,
    tls: u16,
    /// For clients that come over IPv4, over IPv6, and for all of them.
    ips: [String; 3],
    name: String,
    /// The server that this one follows: where it is, and its run.
    of: Option<(String, u16, String)>,
}
impl Address {
    pub fn own() -> Address {
        let (sv, c) = (srv(), &srv().config);
        let port = |l: [&str; 3]| l.iter().map(|n| c.num(n) as u16).find(|n| *n != 0).unwrap_or(0);
        let ips = ["cluster-announce-client-ipv4", "cluster-announce-client-ipv6", "cluster-announce-ip"];
        // While the roles change nobody shall go to a server that does not lead yet.
        let up = if sv.failover.goes() { None } else { link::upstream() };
        Address {
            run: sv.run_id.clone(),
            plain: port(["cluster-announce-client-port", "cluster-announce-port", "port"]),
            tls: port(["cluster-announce-client-tls-port", "cluster-announce-tls-port", "tls-port"]),
            ips: ips.map(|n| c.text(n)),
            name: c.text("cluster-announce-hostname"),
            of: up.and_then(|u| Some((u.host, u.port, link::told()?.run))),
        }
    }
    /// The same for the primary, which knows that it is followed.
    pub fn for_primary() -> String {
        Address { of: None, ..Address::own() }.line()
    }
    /// What the server that asked has to hear again when it changes. That this one follows the asker is not part of it:
    /// they change places right now.
    pub fn for_asker(mut self, asker: Option<&Address>) -> Address {
        self.of = self.of.filter(|of| asker.is_none_or(|a| a.run != of.2));
        self
    }
    pub fn line(&self) -> String {
        let mut l = format!("{} {} {}", self.run, self.plain, self.tls);
        for x in self.ips.iter().chain([&self.name]) {
            l.push(' ');
            l.push_str(if x.is_empty() { "-" } else { x });
        }
        if let Some((host, port, run)) = &self.of {
            l.push_str(&format!(" of {host} {port} {run}"));
        }
        l
    }
    /// It ends up in what other clients get to read, so nothing is taken that cannot be part of an address.
    pub fn read(l: &[u8]) -> Option<Address> {
        let fine = |b: &u8| b.is_ascii_alphanumeric() || b" .:_%-".contains(b);
        let l = std::str::from_utf8(l).ok().filter(|l| l.len() <= 1024 && l.bytes().all(|b| fine(&b)))?;
        let w: Vec<&str> = l.split(' ').collect();
        let text = |i: usize| if w[i] == "-" { String::new() } else { w[i].to_string() };
        let of = match w.len() {
            7 => None,
            11 if w[7] == "of" => Some((text(8), w[9].parse().ok()?, text(10))),
            _ => return None,
        };
        let (plain, tls) = (w[1].parse().ok()?, w[2].parse().ok()?);
        Some(Address { run: text(0), plain, tls, ips: [text(3), text(4), text(5)], name: text(6), of })
    }
    pub fn port(&self, tls: bool) -> u16 {
        if tls { self.tls } else { self.plain }
    }
    fn ip(&self, v6: bool) -> Option<&String> {
        [&self.ips[v6 as usize], &self.ips[2]].into_iter().find(|x| !x.is_empty())
    }
    /// Where the primary is, when this is the address of a server that follows one. Two that follow each other stay
    /// where they are until one of them leads.
    pub fn primary(&self) -> Option<(String, u16)> {
        let sv = srv();
        let (host, port, run) = self.of.as_ref()?;
        (*run != sv.run_id && !sv.failover.goes()).then(|| (host.clone(), *port))
    }
}
pub fn is_here(host: &str) -> bool {
    host.eq_ignore_ascii_case("localhost") || host.parse::<IpAddr>().is_ok_and(|i| i.is_loopback())
}
/// The name of a replica. Both sides can work it out, so nobody has to store or send it.
pub fn id_of(ip: &str, port: u16) -> String {
    let d = aws_lc_rs::digest::digest(&aws_lc_rs::digest::SHA256, format!("{ip}:{port}").as_bytes());
    text::hex(&d.as_ref()[..20])
}
/// Where this server of the group is for all clients, as far as one address is right for all of them.
pub fn outside(s: &Seat) -> (String, u16) {
    let Some(a) = &s.told else { return (s.host.clone(), s.port) };
    let by_tls = srv().config.on("tls-replication");
    (a.ip(false).unwrap_or(&s.host).clone(), any_port(a.plain, a.tls, by_tls))
}
/// All servers that are known here, the primary first. A group has none before its first leader.
pub fn nodes(client: &Info) -> Vec<Node> {
    let (sv, own) = (srv(), Address::own());
    let here = client.laddr.rsplit_once(':').and_then(|x| x.0.trim_matches(['[', ']']).parse::<IpAddr>().ok());
    let v6 = here.is_some_and(|i| i.is_ipv6());
    let here = here.map(|i| i.to_string());
    let (up, first) = (link::upstream(), sv.repl.names.lock().unwrap().id.clone());
    let at = sv.feed.position() as i64;
    let me = Node {
        id: match up {
            Some(_) => link::known_as(|ip, port| id_of(ip, port)),
            None => first.clone(),
        },
        ip: own.ip(v6).or(here.as_ref()).cloned().unwrap_or_default(),
        name: own.name,
        plain: own.plain,
        tls: own.tls,
        at,
        primary: up.is_none(),
        me: true,
        fails: false,
        linked: true,
    };
    let other = |id: String, ip: String, port: u16, by_tls: bool, told: Option<Address>, at: i64| {
        // Of a server that tells nothing only the port that replication uses is known.
        let (plain, tls) = if by_tls { (0, port) } else { (port, 0) };
        let mut a = told.unwrap_or(Address { plain, tls, ..Default::default() });
        // The other server is on this machine, and the client knows how to get here.
        let ip = if is_here(&ip) { here.clone().unwrap_or(ip) } else { ip };
        if a.name.is_empty() && ip.parse::<IpAddr>().is_err() {
            a.name = ip.clone();
        }
        let ip = a.ip(v6).cloned().unwrap_or(ip);
        let (plain, tls) = (a.plain, a.tls);
        Node { id, ip, name: a.name, plain, tls, at, primary: false, me: false, fails: false, linked: true }
    };
    let by_tls = sv.config.on("tls-replication");
    if sv.group.on() {
        // All servers use the names from the setting. Replicas from outside are not for the clients of the group.
        let one = |s: Seat| Node {
            me: s.me,
            primary: s.leads,
            fails: !s.alive,
            linked: s.alive,
            ..other(id_of(&s.host, s.port), s.host, s.port, by_tls, s.told, s.at as i64)
        };
        return sv.group.seats().into_iter().map(one).collect();
    }
    let mut l = vec![];
    if let Some(u) = up {
        let linked = u.state == "connected";
        l.push(Node { primary: true, linked, ..other(first, u.host, u.port, by_tls, link::told(), at) });
    }
    l.push(me);
    // Tools that only read the stream have no port. Nobody can ask them anything.
    for r in repl::replicas().into_iter().filter(|r| r.online && r.port != 0) {
        l.push(other(id_of(&r.ip, r.port), r.ip, r.port, r.tls, r.address, r.offset as i64));
    }
    l
}
/// A message reaches everybody only from the primary: replicas get it from there, and nothing goes the other way.
fn sends(cmd: &Command) -> bool {
    matches!(cmd.name.as_str(), "publish" | "spublish")
}
fn slot_of(cmd: &Command, a: Args) -> Option<u16> {
    if sends(cmd) {
        return Some(slot(a[1]));
    }
    let mut l = vec![];
    cmd.keys(a, &mut l).ok()?;
    l.first().map(|p| slot(a[p.at]))
}
/// What EXEC is about to run.
fn queue<'a>(me: &'a Client, cmd: &Command) -> impl Iterator<Item = &'a Queued> + use<'a> {
    let runs = cmd.has(flag::EXEC);
    me.multi.iter().filter(move |_| runs).flat_map(|m| &m.queue)
}
/// The slot of a request, or the first one that is known of a transaction.
pub fn slot_for(me: &Client, cmd: &Command, a: Args) -> Option<u16> {
    let queued = |q: &Queued| {
        let a: Vec<&[u8]> = q.args.iter().map(|x| &x[..]).collect();
        slot_of(q.cmd, &a)
    };
    slot_of(cmd, a).or_else(|| queue(me, cmd).find_map(queued))
}
/// The slot of a request that a replica cannot answer.
pub fn for_primary(me: &Client, cmd: &Command, a: Args, write: bool) -> Option<u16> {
    // This server can have been the primary when the commands of a transaction came.
    let send = sends(cmd) || queue(me, cmd).any(|q| sends(q.cmd));
    if !send && (me.flags & state::READONLY != 0 && !write || cmd.acl & category::PUBSUB != 0) {
        return None;
    }
    slot_for(me, cmd, a)
}
/// Asked on a replica only. Err: the primary has to answer this.
pub fn route(me: &Client, cmd: &Command, a: Args, write: bool) -> Result<(), String> {
    let Some(slot) = for_primary(me, cmd, a, write) else { return Ok(()) };
    let l = nodes(&me.info);
    if l[0].me || !l[0].primary {
        return Ok(());
    }
    Err(format!("MOVED {slot} {}:{}", l[0].endpoint().unwrap_or(""), l[0].port(me.info.tls)))
}
