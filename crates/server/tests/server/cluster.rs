//! Clients of a cluster and one server that has all slots.
use super::{Client, Server, same, until};
use std::io::BufReader;
use std::net::TcpStream;
use std::sync::atomic::{AtomicBool, Ordering::SeqCst};
use std::thread::{scope, sleep};
use std::time::{Duration, Instant};

const ON: [&str; 2] = ["--cluster-enabled", "yes"];
const FIXED: &str = "ERR This server holds all slots by itself: slots and nodes cannot be changed";

/// Cluster clients come over TCP, and the server tells them the address they came to.
fn tcp(s: &Server) -> Client<TcpStream> {
    Client(BufReader::new(TcpStream::connect(("127.0.0.1", s.port)).unwrap()))
}
fn words(l: &str) -> Vec<&str> {
    l.split(' ').collect()
}
#[test]
fn one_server_has_all_slots() {
    let s = Server::start(&ON);
    let (mut c, port) = (tcp(&s), s.port);
    let mut ask = |l: &str| c.ask(&words(l));
    let id = ask("CLUSTER MYID");
    assert_eq!((id.len(), &id), (40, &s.info("master_replid")));
    assert_eq!(ask("CLUSTER MYSHARDID"), id);
    let info = ask("CLUSTER INFO");
    for l in ["state:ok", "slots_assigned:16384", "slots_ok:16384", "known_nodes:1", "size:1", "my_epoch:1"] {
        assert!(info.contains(&format!("cluster_{l}\r\n")), "{l} in {info}");
    }
    assert_eq!(ask("CLUSTER SLOTS").trim_end(), format!("0 16383 127.0.0.1 {port} {id}"));
    let line = format!("{id} 127.0.0.1:{port}@{} myself,master - 0 0 1 connected 0-16383\n", port + 10000);
    assert_eq!(ask("CLUSTER NODES"), line);
    let shards = ask("CLUSTER SHARDS");
    let start = format!("slots 0 16383 nodes id {id} port {port} ip 127.0.0.1 endpoint 127.0.0.1 role master ");
    assert!(shards.starts_with(&start) && shards.ends_with(&format!(" health online id {id}")), "{shards}");
    for (l, r) in [
        ("CLUSTER KEYSLOT foo", "12182"),
        ("CLUSTER KEYSLOT {foo}.x", "12182"),
        ("CLUSTER LINKS", ""),
        ("CLUSTER REPLICAS x", "ERR Unknown node x"),
        ("CLUSTER COUNT-FAILURE-REPORTS x", "ERR Unknown node x"),
        ("READONLY", "OK"),
        ("READWRITE", "OK"),
        ("ASKING", "OK"),
        // Keys of different slots.
        ("MSET foo 1 bar 2 hello 3", "OK"),
        ("MGET foo bar hello", "1 2 3"),
        ("MULTI", "OK"),
        ("INCR foo", "QUEUED"),
        ("INCR bar", "QUEUED"),
        ("EXEC", "2 3"),
        ("SET {foo}.over 1 PX 1", "OK"),
        ("CLUSTER COUNTKEYSINSLOT 16384", "ERR Invalid slot"),
        ("CLUSTER GETKEYSINSLOT 1 -1", "ERR Invalid slot or number of keys"),
    ] {
        assert_eq!(ask(l), r, "{l}");
    }
    assert_eq!(ask(&format!("CLUSTER REPLICAS {id}")), "");
    assert_eq!(ask(&format!("CLUSTER COUNT-FAILURE-REPORTS {id}")), "0");
    sleep(Duration::from_millis(5));
    assert_eq!(ask("CLUSTER COUNTKEYSINSLOT 12182"), "1");
    assert_eq!(ask("CLUSTER GETKEYSINSLOT 12182 10"), "foo");
    ask("SET {foo}.y 1");
    assert_eq!(ask("CLUSTER COUNTKEYSINSLOT 12182"), "2");
    assert_eq!(ask("CLUSTER GETKEYSINSLOT 12182 1").split(' ').count(), 1);
    for l in
        ["ADDSLOTS 1", "DELSLOTS 1", "SETSLOT 1 STABLE", "MEET ::1 1", "RESET SOFT", "FLUSHSLOTS", "REPLICATE NO ONE"]
    {
        assert_eq!(ask(&format!("CLUSTER {l}")), FIXED, "{l}");
    }
}
#[test]
fn a_replica_sends_clients_to_its_primary() {
    let p = Server::start(&ON);
    let port = p.port.to_string();
    let r = Server::start(&[&ON[..], &["--replicaof", "127.0.0.1", &port]].concat());
    let (mut a, mut b) = (tcp(&p), tcp(&r));
    a.ask(&["SET", "foo", "1"]);
    until("both know each other", || {
        r.info("master_link_status") == "up" && a.ask(&["CLUSTER", "SLOTS"]).contains(&r.port.to_string())
    });
    // Both tell the same story, with the same names.
    assert_eq!(a.ask(&["CLUSTER", "SLOTS"]), b.ask(&["CLUSTER", "SLOTS"]));
    let (first, second) = (a.ask(&["CLUSTER", "MYID"]), b.ask(&["CLUSTER", "MYID"]));
    assert_ne!(first, second);
    assert_eq!(b.ask(&["CLUSTER", "MYSHARDID"]), first);
    let line = a.ask(&["CLUSTER", "REPLICAS", &first]);
    assert!(line.starts_with(&format!("{second} 127.0.0.1:{}@", r.port)), "{line}");
    assert!(line.contains(&format!(" slave {first} 0 ")) && line.ends_with(" 1 connected"), "{line}");
    assert_eq!(a.ask(&["CLUSTER", "REPLICAS", &second]), "ERR The specified node is not a master");
    let nodes = b.ask(&["CLUSTER", "NODES"]);
    assert!(nodes.starts_with(&format!("{first} 127.0.0.1:{port}@")) && nodes.contains(" master - 0 "), "{nodes}");
    assert!(nodes.contains(&format!(" myself,slave {first} 0 0 1 connected\n")), "{nodes}");
    assert!(b.ask(&["CLUSTER", "INFO"]).contains("cluster_known_nodes:2\r\n"));

    let moved = format!("MOVED 12182 127.0.0.1:{port}");
    let mut ask = |l: &str| b.ask(&words(l));
    until("the key is there", || ask("READONLY") == "OK" && ask("GET foo") == "1");
    for (l, r) in [
        ("SET foo 2", &moved[..]),
        ("PUBLISH foo x", &moved),
        ("READWRITE", "OK"),
        ("GET foo", &moved),
        ("PING", "PONG"),
        ("MULTI", "OK"),
        ("GET foo", &moved),
    ] {
        assert_eq!(ask(l), r, "{l}");
    }
    assert!(ask("EXEC").starts_with("EXECABORT"));
    ask("READONLY");
    for (l, r) in [("MULTI", "OK"), ("GET foo", "QUEUED"), ("EXEC", "1")] {
        assert_eq!(ask(l), r, "{l}");
    }
}
#[test]
fn servers_tell_each_other_where_clients_find_them() {
    let p = Server::start(&[&ON[..], &["--cluster-announce-tls-port", "7001"]].concat());
    let port = p.port.to_string();
    let more = ["--cluster-announce-tls-port", "7002", "--cluster-announce-client-ipv6", "fd00::2"];
    let r = Server::start(&[&ON[..], &["--replicaof", "127.0.0.1", &port], &more].concat());
    let (mut a, mut b) = (tcp(&p), tcp(&r));
    until("both know each other", || {
        r.info("master_link_status") == "up" && a.ask(&["CLUSTER", "SLOTS"]).contains(&r.port.to_string())
    });
    for c in [&mut a, &mut b] {
        let l = c.ask(&["CLUSTER", "SHARDS"]);
        for (port, tls) in [(p.port, 7001), (r.port, 7002)] {
            assert!(l.contains(&format!(" port {port} tls-port {tls} ip 127.0.0.1 ")), "{l}");
        }
    }
    // Who comes over IPv6 is sent on over IPv6, although the servers talk over IPv4.
    let six = |s: &Server| Client(BufReader::new(TcpStream::connect(("::1", s.port)).unwrap()));
    assert_eq!(six(&r).ask(&["SET", "foo", "1"]), format!("MOVED 12182 ::1:{port}"));
    let l = six(&p).ask(&["CLUSTER", "SLOTS"]);
    assert!(l.contains(&format!(" ::1 {port} ")) && l.contains(&format!(" fd00::2 {} ", r.port)), "{l}");
    // Settings that change later.
    for (c, name) in [(&mut a, "first.example"), (&mut b, "second.example")] {
        assert_eq!(c.ask(&["CONFIG", "SET", "cluster-announce-hostname", name]), "OK");
    }
    until("both know the new names", || {
        a.ask(&["CLUSTER", "NODES"]).contains(",second.example ")
            && b.ask(&["CLUSTER", "NODES"]).contains(",first.example ")
    });
    // What cannot be an address is not passed on to clients.
    let mut tell = |l: &str| a.ask(&["REPLCONF", "densor-address", l]);
    assert!(tell("x 1 2 - - - -").starts_with("OK "));
    for l in ["", "x", "x 1 2 - - -", "x 1 2 - - - a,b", "x 1 2 - - - a\nb", "x 1 70000 - - - -", "x 1 2 - - - - of h"]
    {
        assert_eq!(tell(l), "ERR Invalid address in REPLCONF densor-address", "{l:?}");
    }
}
#[test]
fn a_replica_of_a_replica_moves_to_the_primary() {
    let p = Server::start(&ON);
    let start = |port: u16| Server::start(&[&ON[..], &["--replicaof", "127.0.0.1", &port.to_string()]].concat());
    let first = start(p.port);
    until("the first one is there", || first.info("master_link_status") == "up");
    let second = start(first.port);
    until("the second one follows the primary", || {
        second.info("master_port") == p.port.to_string() && second.info("master_link_status") == "up"
    });
    assert_eq!((p.info("connected_slaves"), first.info("connected_slaves")), ("2".into(), "0".into()));
    let to = second.client().ask(&["CONFIG", "GET", "replicaof"]);
    assert_eq!(to, format!("replicaof 127.0.0.1 {}", p.port));
    tcp(&p).ask(&["SET", "foo", "1"]);
    let mut c = tcp(&second);
    until("the key is there", || c.ask(&["READONLY"]) == "OK" && c.ask(&["GET", "foo"]) == "1");
}
#[test]
fn without_cluster_mode_all_of_it_is_refused() {
    let s = Server::start(&[]);
    let mut c = tcp(&s);
    for l in [
        "CLUSTER INFO",
        "CLUSTER NODES",
        "CLUSTER SLOTS",
        "CLUSTER SHARDS",
        "CLUSTER MYID",
        "CLUSTER LINKS",
        "CLUSTER KEYSLOT x",
        "CLUSTER COUNTKEYSINSLOT 1",
        "CLUSTER ADDSLOTS 1",
        "READONLY",
        "READWRITE",
        "ASKING",
    ] {
        assert_eq!(c.ask(&words(l)), "ERR This instance has cluster support disabled", "{l}");
    }
    assert!(c.ask(&["CLUSTER", "HELP"]).starts_with("CLUSTER <subcommand>"));
}

fn start(args: &[&str]) -> Server {
    Server::start(&[&ON[..], &["--repl-diskless-sync-delay", "0"], args].concat())
}
/// A primary and its replica.
fn pair() -> (Server, Server) {
    let p = start(&[]);
    let r = start(&["--replicaof", "127.0.0.1", &p.port.to_string()]);
    follows(&r, &p);
    (p, r)
}
fn follows(r: &Server, p: &Server) {
    until("the one leads and the other follows", || {
        (r.info("role"), p.info("role")) == ("slave".into(), "master".into())
            && r.info("master_port") == p.port.to_string()
            && r.info("master_link_status") == "up"
            && p.info("slave0").contains("state=online")
    });
}
/// Gives an order to one server, after which `first` leads and `second` follows it.
fn order(at: &Server, order: &[&str], first: &Server, second: &Server) {
    assert_eq!(tcp(at).ask(order), "OK", "{order:?}");
    follows(second, first);
}
/// The same with two servers only.
fn change(at: &Server, what: &[&str], first: &Server, second: &Server) {
    order(at, what, first, second);
    // The link stays. In a moment without it the old primary is in no list, and nobody could give it the role back.
    let begun = first.info("sync_partial_ok");
    sleep(Duration::from_millis(250));
    assert_eq!(first.info("sync_partial_ok"), begun, "{what:?}");
}
/// Asks like a client of a cluster: it goes where a server sends it and stays there. Some give up after three times.
fn go(c: &mut Client<TcpStream>, a: &[&str]) -> String {
    let mut l = c.ask(a);
    for _ in 0..3 {
        let Some(to) = l.strip_prefix("MOVED ") else { break };
        let port: u16 = to.rsplit_once(':').unwrap().1.parse().unwrap();
        *c = Client(BufReader::new(TcpStream::connect(("127.0.0.1", port)).unwrap()));
        l = c.ask(a);
    }
    l
}
/// Clients count while `f` changes the roles. `all`: no write that was answered may be lost.
fn writers(s: &Server, all: bool, f: impl FnOnce()) {
    let (over, end) = (AtomicBool::new(false), Instant::now() + Duration::from_secs(60));
    scope(|t| {
        for i in 0..4 {
            let (over, mut c) = (&over, tcp(s));
            t.spawn(move || {
                let (mut last, key) = (0, format!("count:{i}"));
                while !over.load(SeqCst) && Instant::now() < end {
                    let l = go(&mut c, &["INCR", &key]);
                    let n: usize = l.parse().unwrap_or_else(|_| panic!("{l}"));
                    assert!(!all || n == last + 1, "{key}: {n} after {last}");
                    last = n;
                    sleep(Duration::from_millis(1));
                }
                assert_eq!(go(&mut c, &["GET", &key]), last.to_string());
            });
        }
        f();
        over.store(true, SeqCst);
    });
}
#[test]
fn roles_change_and_cluster_clients_lose_nothing() {
    let (p, r) = pair();
    writers(&p, true, || {
        // The replica asks for the role, then the primary gives it away in three ways.
        change(&r, &["CLUSTER", "FAILOVER"], &r, &p);
        change(&r, &["FAILOVER"], &p, &r);
        change(&p, &["FAILOVER", "TO", "127.0.0.1", &r.port.to_string()], &r, &p);
        let id = tcp(&p).ask(&["CLUSTER", "MYID"]);
        change(&r, &["CLUSTER", "REPLICATE", &id], &p, &r);
    });
    same(&p, &r);
    let (mut a, mut b) = (tcp(&p), tcp(&r));
    until("both tell the same", || a.ask(&["CLUSTER", "SLOTS"]) == b.ask(&["CLUSTER", "SLOTS"]));
}
/// A primary that is alive follows as soon as it hears of it, and a dead one is not missed.
#[test]
fn a_replica_takes_the_role_by_force() {
    let (p, r) = pair();
    assert_eq!(tcp(&p).ask(&["CLUSTER", "FAILOVER", "FORCE"]), "ERR You should send CLUSTER FAILOVER to a replica");
    assert_eq!(tcp(&r).ask(&["CLUSTER", "FAILOVER", "NOW"]), "ERR syntax error");
    writers(&p, false, || {
        change(&r, &["CLUSTER", "FAILOVER", "FORCE"], &r, &p);
        change(&p, &["CLUSTER", "FAILOVER", "TAKEOVER"], &p, &r);
    });
    same(&p, &r);
    drop(p);
    until("the replica misses its primary", || r.info("master_link_status") == "down");
    let mut c = tcp(&r);
    assert_eq!(c.ask(&["CLUSTER", "FAILOVER"]), "ERR Master is down or failed, please use CLUSTER FAILOVER FORCE");
    assert!(c.ask(&["SET", "foo", "1"]).starts_with("MOVED "));
    assert_eq!(c.ask(&["CLUSTER", "FAILOVER", "FORCE"]), "OK");
    assert_eq!((c.ask(&["SET", "foo", "1"]), r.info("role")), ("OK".into(), "master".into()));
}
#[test]
fn replicaof_changes_the_roles_by_hand() {
    let (p, r) = pair();
    let mut c = tcp(&p);
    assert_eq!(c.ask(&["SET", "foo", "1"]), "OK");
    same(&p, &r);
    assert_eq!(tcp(&r).ask(&["REPLICAOF", "NO", "ONE"]), "OK");
    // Nobody told the primary to follow.
    sleep(Duration::from_millis(300));
    assert_eq!((p.info("role"), r.info("role")), ("master".into(), "master".into()));
    change(&p, &["REPLICAOF", "127.0.0.1", &r.port.to_string()], &r, &p);
    assert_eq!(go(&mut c, &["INCR", "foo"]), "2");
    same(&r, &p);
}
/// A user that may only copy cannot change who leads. The replica cannot know that, so it says OK.
#[test]
fn a_user_for_copies_does_not_get_the_role() {
    let p = start(&[]);
    assert_eq!(p.client().ask(&["ACL", "SETUSER", "copy", "on", ">x", "+psync", "+replconf", "+ping"]), "OK");
    let port = p.port.to_string();
    let r = start(&["--replicaof", "127.0.0.1", &port, "--primaryuser", "copy", "--primaryauth", "x"]);
    follows(&r, &p);
    assert_eq!(tcp(&r).ask(&["CLUSTER", "FAILOVER"]), "OK");
    sleep(Duration::from_millis(500));
    follows(&r, &p);
    assert_eq!(p.info("master_failover_state"), "no-failover");
    assert_eq!(tcp(&r).ask(&["CLUSTER", "FAILOVER", "FORCE"]), "OK");
    sleep(Duration::from_millis(1500));
    assert_eq!((p.info("role"), r.info("role")), ("master".into(), "master".into()));
}
#[test]
fn other_replicas_follow_the_new_primary() {
    let (p, first) = pair();
    let second = start(&["--replicaof", "127.0.0.1", &p.port.to_string()]);
    let both = || p.info("connected_slaves") == "2" && p.info("slave1").contains("state=online");
    until("both are there", || both() && second.info("master_link_status") == "up");
    let id = |s: &Server| tcp(s).ask(&["CLUSTER", "MYID"]);
    let (own, other) = (id(&p), id(&first));
    assert_eq!(tcp(&first).ask(&["CLUSTER", "REPLICATE", &own]), "OK");
    assert_eq!(tcp(&p).ask(&["CLUSTER", "REPLICATE", &own]), "ERR Can't replicate myself");
    assert_eq!(tcp(&p).ask(&["CLUSTER", "REPLICATE", "x"]), "ERR Unknown node x");
    order(&p, &["CLUSTER", "REPLICATE", &other], &first, &p);
    follows(&second, &first);
    assert_eq!(go(&mut tcp(&second), &["SET", "foo", "1"]), "OK");
    until("both follow", || first.info("connected_slaves") == "2");
    order(&second, &["CLUSTER", "FAILOVER"], &second, &first);
    follows(&p, &second);
    assert_eq!(go(&mut tcp(&p), &["INCR", "foo"]), "2");
}
/// A transaction that began before the roles changed goes to the new primary as a whole.
#[test]
fn a_transaction_ends_only_where_the_primary_is() {
    let (p, r) = pair();
    let mut open = vec![];
    for a in [&["SET", "foo", "1"][..], &["PUBLISH", "news", "1"], &["SPUBLISH", "news", "1"]] {
        for reads in [false, true] {
            let mut c = tcp(&p);
            assert_eq!(c.ask(&[if reads { "READONLY" } else { "READWRITE" }]), "OK");
            assert_eq!((c.ask(&["MULTI"]), c.ask(a)), ("OK".into(), "QUEUED".into()));
            open.push((a, reads, c));
        }
    }
    change(&r, &["CLUSTER", "FAILOVER"], &r, &p);
    for (a, reads, c) in &mut open {
        let l = c.ask(&["EXEC"]);
        assert!(l.starts_with("MOVED ") && l.ends_with(&format!(":{}", r.port)), "{a:?} {reads}: {l}");
    }
    assert_eq!(tcp(&r).ask(&["EXISTS", "foo"]), "0");
}
