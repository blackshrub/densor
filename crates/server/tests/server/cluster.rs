//! Clients of a cluster and one server that has all slots.
use super::{Client, Server, until};
use std::io::BufReader;
use std::net::TcpStream;
use std::thread::sleep;
use std::time::Duration;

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
        ["ADDSLOTS 1", "DELSLOTS 1", "SETSLOT 1 STABLE", "MEET ::1 1", "RESET SOFT", "FLUSHSLOTS", "FAILOVER FORCE"]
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
