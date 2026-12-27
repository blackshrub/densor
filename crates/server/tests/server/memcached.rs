//! Memcached clients on a port of their own.
use super::http::free_ports;
use super::*;
use std::net::TcpStream;

/// Sends the pieces one after the other, then `quit`, and gives all that comes back until the server closes.
fn talk(port: &str, pieces: &[&str]) -> String {
    let mut c = TcpStream::connect(format!("127.0.0.1:{port}")).unwrap();
    for (i, p) in pieces.iter().enumerate() {
        if i > 0 {
            sleep(Duration::from_millis(30));
        }
        c.write_all(p.as_bytes()).unwrap();
    }
    c.write_all(b"quit\r\n").unwrap();
    let mut b = String::new();
    c.read_to_string(&mut b).unwrap();
    b
}
/// Each request with its answer, on a connection of its own.
fn check<A: AsRef<str>, B: AsRef<str>>(port: &str, table: &[(A, B)]) {
    let mut wrong = vec![];
    for (send, want) in table.iter().map(|(a, b)| (a.as_ref(), b.as_ref())) {
        let got = talk(port, &[send]);
        if got != want {
            wrong.push(format!("{send:?}\n    gave {got:?}\n    not  {want:?}"));
        }
    }
    assert!(wrong.is_empty(), "\n{}", wrong.join("\n"));
}
const A: &str = "VALUE a 5 3\r\nabc\r\n";
const BAD: &str = "CLIENT_ERROR bad command line format\r\n";
const NO_NUMBER: &str = "CLIENT_ERROR cannot increment or decrement non-numeric value\r\n";
const WRONG_TYPE: &str = "SERVER_ERROR Operation against a key holding the wrong kind of value\r\n";

#[test]
fn memcached_requests_and_answers() {
    let [port] = &free_ports::<1>();
    let s = Server::start(&["--memcached-port", port]);
    s.client().ask(&["rpush", "list", "x"]);
    let long = "k".repeat(251);
    // The value of a refused request is not taken for a request.
    let long = format!("set {long} 0 0 9\r\ndelete a\n\r\nget {long}\r\nget a\r\n");
    let table = [
        ("set a 5 0 3\r\nabc\r\nget a\r\n", format!("STORED\r\n{A}END\r\n")),
        ("add a 0 0 1\r\nx\r\nadd b 0 0 1\r\ny\r\n", "NOT_STORED\r\nSTORED\r\n".into()),
        ("replace c 0 0 1\r\nx\r\nreplace b 4294967295 0 2\r\nyy\r\n", "NOT_STORED\r\nSTORED\r\n".into()),
        ("get a b c a\r\n", format!("{A}VALUE b 4294967295 2\r\nyy\r\n{A}END\r\n")),
        ("set e 0 0 0\r\n\r\nget e\r\n", "STORED\r\nVALUE e 0 0\r\n\r\nEND\r\n".into()),
        ("set q 0 0 8\r\n\r\nquit\r\n\r\nget q\r\n", "STORED\r\nVALUE q 0 8\r\n\r\nquit\r\n\r\nEND\r\n".into()),
        ("delete b\r\ndelete b\r\n", "DELETED\r\nNOT_FOUND\r\n".into()),
        ("touch a 0\r\ntouch b 9\r\n", "TOUCHED\r\nNOT_FOUND\r\n".into()),
        ("touch a x\r\n", "CLIENT_ERROR invalid exptime argument\r\n".into()),
        ("set n 0 0 1 noreply\r\n1\r\nadd n 0 0 1 noreply\r\n2\r\nget n\r\n", "VALUE n 0 1\r\n1\r\nEND\r\n".into()),
        ("touch n 9 noreply\r\ndelete n noreply\r\nset n x 0 1 noreply\r\n1\r\nget n\r\n", "END\r\n".into()),
        ("set gone 0 -1 1\r\nx\r\nget gone\r\n", "STORED\r\nEND\r\n".into()),
        ("version\r\nverbosity 1\r\nverbosity 1 noreply\r\n", "VERSION 1.6.47\r\nOK\r\n".into()),
        ("nonsense\r\nGET a\r\nnonsense noreply\r\n", "ERROR\r\n".repeat(2)),
        ("\r\nget\r\nset a 0 0\r\nset a 0 0 noreply\r\n", BAD.repeat(4)),
        ("get a\nget  a \r\n", format!("{A}END\r\n").repeat(2)),
        ("set a 0 0 3\r\nabcdef\r\nget a\r\n", format!("CLIENT_ERROR bad data chunk\r\n{BAD}{A}END\r\n")),
        ("set a x 0 1\r\n1\r\nset a 0 0 -1\r\nget a\r\n", BAD.repeat(2)),
        (
            "set n 0 0 2\r\n99\r\nincr n 2\r\ndecr n 200\r\nincr none 1\r\n",
            "STORED\r\n101\r\n0\r\nNOT_FOUND\r\n".into(),
        ),
        ("incr a 1\r\nincr n -1\r\n", format!("{NO_NUMBER}CLIENT_ERROR invalid numeric delta argument\r\n")),
        (
            "append a 1 0 2\r\nde\r\nprepend a 1 0 1\r\n-\r\nget a\r\n",
            "STORED\r\nSTORED\r\nVALUE a 5 6\r\n-abcde\r\nEND\r\n".into(),
        ),
        ("append none 0 0 1\r\nx\r\nset a 5 0 3\r\nabc\r\n", "NOT_STORED\r\nSTORED\r\n".into()),
        ("gat 100 a none\r\nmg a t\r\ngat 0 a\r\nmg a t\r\n", format!("{A}END\r\nHD t100\r\n{A}END\r\nHD t-1\r\n")),
        ("cas a 0 0 1 1\r\nx\r\ncas none 0 0 1 1\r\nx\r\n", "EXISTS\r\nNOT_FOUND\r\n".into()),
        (&long, format!("{BAD}{BAD}{A}END\r\n")),
        ("get list\r\nget a list\r\nget a\r\n", format!("{WRONG_TYPE}{WRONG_TYPE}{A}END\r\n")),
    ];
    check(port, &table);
    let big = "0123456789".repeat(30_000);
    let (x, y) = big.split_at(123_456);
    let got = talk(port, &["set h 1 0 10\r\n01234", "56789\r", "\nset big 2 0 300000\r\n", x, y, "\r\nget h big\r\n"]);
    let want = format!("STORED\r\nSTORED\r\nVALUE h 1 10\r\n0123456789\r\nVALUE big 2 300000\r\n{big}\r\nEND\r\n");
    assert!(got == want, "a value in pieces: {} bytes instead of {}", got.len(), want.len());
}

#[test]
fn memcached_shares_its_data_with_redis_clients() {
    let [port] = &free_ports::<1>();
    let s = Server::start(&["--memcached-port", port]);
    let mut c = s.client();
    c.ask(&["mset", "text", "plain", "number", "41"]);
    c.ask(&["incr", "number"]);
    let want = "VALUE text 0 5\r\nplain\r\nVALUE number 0 2\r\n42\r\nEND\r\n";
    assert_eq!(talk(port, &["get text number\r\n"]), want);
    assert_eq!(talk(port, &["set m 0 4102444800 5\r\nhello\r\n"]), "STORED\r\n");
    assert_eq!((c.ask(&["get", "m"]), c.ask(&["expiretime", "m"])), ("hello".into(), "4102444800".into()));
    assert_eq!(c.ask(&["mc.get", "m"]), "ERR unknown command 'mc.get'");

    let cas =
        || talk(port, &["gets m\r\n"]).lines().next().unwrap().rsplit(' ').next().unwrap().parse::<u64>().unwrap();
    let first = cas();
    assert_eq!(cas(), first);
    talk(port, &["set m 0 0 5\r\nworld\r\n"]);
    assert_ne!(cas(), first);

    assert_eq!(talk(port, &["set k 0 1 1\r\nx\r\nget k\r\n"]), "STORED\r\nVALUE k 0 1\r\nx\r\nEND\r\n");
    sleep(Duration::from_millis(1200));
    assert_eq!(talk(port, &["get k\r\n"]), "END\r\n");

    let r = Server::start(&[]);
    assert_eq!(r.client().ask(&["replicaof", "127.0.0.1", &s.port.to_string()]), "OK");
    until("the replica is linked", || r.info("master_link_status") == "up");
    talk(
        port,
        &["set x 7 100 1\r\nx\r\nset y 0 0 1\r\ny\r\nset z 0 0 1\r\nz\r\ndelete z\r\ntouch y 100\r\ntouch x 0\r\n"],
    );
    let state = |s: &Server| {
        let mut c = s.client();
        [&["debug", "digest"][..], &["pexpiretime", "x"], &["pexpiretime", "y"], &["exists", "z"]].map(|a| c.ask(a))
    };
    until("the replica has the same", || state(&s) == state(&r));
    assert_eq!((state(&r)[1].as_str(), state(&r)[3].as_str()), ("-1", "0"));

    c.ask(&["config", "set", "maxmemory", "1"]);
    assert_eq!(talk(port, &["set o 0 0 1\r\n1\r\n"]), "SERVER_ERROR out of memory storing object\r\n");
    c.ask(&["config", "set", "maxmemory", "0"]);
    let connect = || TcpStream::connect(format!("127.0.0.1:{port}"));
    assert_eq!(c.ask(&["config", "set", "memcached-port", "0"]), "OK");
    assert!(connect().is_err());
    assert_eq!(c.ask(&["config", "set", "memcached-port", port, "requirepass", "secret"]), "OK");
    assert_eq!(talk(port, &["get m\r\n"]), "CLIENT_ERROR unauthenticated\r\n");
    c.ask(&["config", "set", "maxclients", "1"]);
    let mut told = String::new();
    connect().unwrap().read_to_string(&mut told).unwrap();
    assert_eq!(told, "SERVER_ERROR max number of clients reached\r\n");
}

/// The number that Memcached's clients get for a key.
fn number(port: &str, key: &str) -> u64 {
    let got = talk(port, &[&format!("mg {key} c\r\n")]);
    let n = got.strip_prefix("HD c").and_then(|n| n.split_whitespace().next()?.parse().ok());
    n.unwrap_or_else(|| panic!("{got:?}"))
}

#[test]
fn memcached_meta_commands() {
    let [port] = &free_ports::<1>();
    let s = Server::start(&["--memcached-port", port]);
    let zeros = "CLIENT_ERROR opaque token too long\r\n";
    let long = format!("mg a O{}\r\n", "z".repeat(32));
    check(
        port,
        &[
            ("mn\r\nmg a v\r\nmg a v q\r\nmg a k O1 q\r\nmn\r\n", "MN\r\nEN\r\nMN\r\n"),
            ("ms a 2 F7 T100 k O1\r\nhi\r\nmg a s v f t k O2\r\n", "HD ka O1\r\nVA 2 s2 f7 t100 ka O2\r\nhi\r\n"),
            ("mg a\r\nmg a q\r\nms a 2 q\r\nho\r\nget a\r\n", "HD\r\nHD\r\nVALUE a 0 2\r\nho\r\nEND\r\n"),
            (
                "ms a 1 ME\r\nx\r\nms b 1 MR\r\nx\r\nms a 1 MA\r\n!\r\nms a 1 MP\r\n>\r\nmg a v\r\n",
                "NS\r\nNS\r\nHD\r\nHD\r\nVA 4\r\n>ho!\r\n",
            ),
            ("ms b 1 MA N0\r\nx\r\nmg b v t\r\nmd b q\r\nmd b q\r\nmn\r\n", "HD\r\nVA 1 t-1\r\nx\r\nNF\r\nMN\r\n"),
            (
                "ma n\r\nma n N0 J5 v\r\nma n v\r\nma n MD D9 v\r\nma n D100 T50 v t\r\n",
                "NF\r\nVA 1\r\n5\r\nVA 1\r\n6\r\nVA 1\r\n0\r\nVA 3 t50\r\n100\r\n",
            ),
            ("me none\r\nma a\r\n", "EN\r\nCLIENT_ERROR cannot increment or decrement non-numeric value\r\n"),
            (
                "mg a v v\r\nmg a !\r\nms a x\r\n",
                "CLIENT_ERROR duplicate flag\r\nCLIENT_ERROR invalid flag\r\nCLIENT_ERROR bad command line format\r\n",
            ),
            (&long, zeros),
            // A key that is no text comes in Base64.
            (
                "ms AGEK 1 b k\r\nx\r\nmg AGEK b k v\r\nmg ? b\r\n",
                "HD kAGEK b\r\nVA 1 kAGEK b\r\nx\r\nCLIENT_ERROR error decoding key\r\n",
            ),
        ],
    );
    assert_eq!(s.client().ask(&["strlen", "\0a\n"]), "1");
    let got = talk(port, &["me a\r\n"]);
    assert!(got.starts_with("ME a exp=-1 la=0 cas=") && got.ends_with(" size=5\r\n"), "{got}");
}

/// Of many clients that miss a value one brings it, and an answer that comes late does not take the place of a newer one.
#[test]
fn memcached_one_client_brings_the_new_value() {
    let [port, other] = &free_ports::<2>();
    let s = Server::start(&["--memcached-port", port, "--appendonly", "yes"]);
    let ask = |send: &str| talk(port, &[send]);
    // The first one that misses makes a place and is told to fill it.
    assert_eq!(
        ask("mg a N30 v t\r\nmg a N30 v\r\nmg a v\r\nget a\r\n"),
        "VA 0 t30 W\r\n\r\nVA 0 Z\r\n\r\nVA 0 Z\r\n\r\nVALUE a 0 0\r\n\r\nEND\r\n"
    );
    let place = number(port, "a");
    // Somebody deletes the key and another one makes a place again: the first one comes too late.
    assert_eq!(ask("md a\r\nmg a N30\r\n"), "HD\r\nHD W\r\n");
    assert_eq!(ask(&format!("ms a 3 C{place}\r\nold\r\n")), "EX\r\n");
    let place = number(port, "a");
    assert_eq!(ask(&format!("ms a 3 C{place} T300\r\nnew\r\nmg a v t\r\n")), "HD\r\nVA 3 t300\r\nnew\r\n");
    // Near its end one client is asked for the next value, the others go on with this one.
    assert_eq!(ask("mg a R400\r\nmg a R400\r\nmg a R200\r\n"), "HD W\r\nHD Z\r\nHD Z\r\n");
    assert_eq!(
        ask("ms a 1 T300\r\nx\r\nmg a R200\r\nmd a I T60\r\nmg a v t\r\nmg a v\r\n"),
        "HD\r\nHD\r\nHD\r\nVA 1 t60 X W\r\nx\r\nVA 1 Z X\r\nx\r\n"
    );
    // All of this is still there after a crash, with the same numbers, and at a replica.
    let mut s = s;
    let before = number(port, "a");
    s.crash();
    until("the port is open again", || TcpStream::connect(format!("127.0.0.1:{port}")).is_ok());
    let ask = |send: &str| talk(port, &[send]);
    assert_eq!((number(port, "a"), ask("mg a v\r\n").as_str()), (before, "VA 1 Z X\r\nx\r\n"));
    assert_eq!(ask(&format!("ms a 1 C{before}\r\ny\r\nmd a I\r\n")), "HD\r\nHD\r\n");
    let r = Server::start(&["--memcached-port", other, "--replicaof", &format!("127.0.0.1 {}", s.port)]);
    until("the replica is linked", || r.info("master_link_status") == "up");
    assert_eq!(number(other, "a"), number(port, "a"));
    // A replica cannot choose who brings the value.
    let read_only = "SERVER_ERROR You can't write against a read only replica.\r\n";
    assert_eq!(
        talk(other, &["mg a v\r\nmg b N30 v\r\nset a 0 0 1\r\nx\r\n"]),
        format!("VA 1 Z X\r\ny\r\nEN\r\n{read_only}")
    );
}

#[test]
fn memcached_clients_log_in() {
    let [port] = &free_ports::<1>();
    let s = Server::start(&["--memcached-port", port]);
    let mut c = s.client();
    c.ask(&["acl", "setuser", "reader", "on", ">word", "~a*", "+@read", "+mc.get"]);
    c.ask(&["mset", "a", "1", "b", "2"]);
    assert_eq!(c.ask(&["config", "set", "requirepass", "secret"]), "OK");
    let none = "CLIENT_ERROR unauthenticated\r\n";
    let wrong = "CLIENT_ERROR authentication failure\r\n";
    let got = "VALUE a 0 1\r\n1\r\nEND\r\n";
    let get = "get a\r\n";
    let as_reader = "set x 0 0 11\r\nreader word\r\n";
    check(
        port,
        &[
            (format!("{get}mg a\r\nset x 0 0 6\r\nsecreT\r\nversion\r\n"), format!("{none}{none}{wrong}{none}")),
            (format!("set x 0 0 6\r\nsecret\r\n{get}"), format!("STORED\r\n{got}")),
            (format!("set x 0 0 14\r\ndefault secret\r\n{get}"), format!("STORED\r\n{got}")),
            (format!("{as_reader}{get}"), format!("STORED\r\n{got}")),
        ],
    );
    for more in ["get b\r\n", "set a 0 0 1\r\n3\r\n", "flush_all\r\n"] {
        let got = talk(port, &[as_reader, more]);
        assert!(got.starts_with("STORED\r\nSERVER_ERROR ") && got.contains(" permissions "), "{more:?}: {got}");
    }
}

#[test]
fn memcached_numbers_of_the_server_and_an_empty_one() {
    let [port] = &free_ports::<1>();
    let s = Server::start(&["--memcached-port", port, "--maxmemory", "100mb"]);
    talk(port, &["set a 0 0 1\r\nx\r\nget a b\r\nms b 1\r\nx\r\n"]);
    let got = talk(port, &["stats\r\nstats settings\r\n"]);
    let of =
        |name: &str| got.lines().find_map(|l| l.strip_prefix(&format!("STAT {name} "))).unwrap_or("none").to_string();
    let want = [("curr_items", "2"), ("get_hits", "1"), ("get_misses", "1"), ("cmd_get", "2"), ("cmd_set", "2")];
    let settings = [("limit_maxbytes", "104857600"), ("maxbytes", "104857600"), ("tcpport", port), ("threads", "4")];
    for (name, want) in want.into_iter().chain(settings) {
        assert_eq!(of(name), want, "{name}");
    }
    assert_eq!(got.matches("END\r\n").count(), 2);
    s.client().ask(&["config", "set", "databases", "16"]);
    let send = "stats reset\r\nstats nonsense\r\nflush_all 0\r\nget a b\r\nflush_all noreply\r\nflush_all x\r\nmn\r\n";
    let want = "RESET\r\nERROR\r\nOK\r\nEND\r\nCLIENT_ERROR invalid exptime argument\r\nMN\r\n";
    assert_eq!(talk(port, &[send]), want);
}

#[test]
fn memcached_requests_wait_while_writes_are_paused() {
    let [port] = &free_ports::<1>();
    let s = Server::start(&["--memcached-port", port]);
    let mut c = s.client();
    talk(port, &["set a 0 0 1\r\n1\r\n"]);
    c.ask(&["client", "pause", "400", "write"]);
    let start = std::time::Instant::now();
    assert_eq!(talk(port, &["get a\r\nmg a v\r\n"]), "VALUE a 0 1\r\n1\r\nEND\r\nVA 1\r\n1\r\n");
    assert!(start.elapsed() < Duration::from_millis(300));
    // The first read that has something to change waits as well, and is counted once.
    let send = "mg a v\r\nincr a 1\r\nmg b N30\r\nmg b N30\r\nms a 1 q\r\n7\r\nget a\r\n";
    assert_eq!(talk(port, &[send]), "VA 1\r\n1\r\n2\r\nHD W\r\nHD Z\r\nVALUE a 0 1\r\n7\r\nEND\r\n");
    assert!(start.elapsed() > Duration::from_millis(390));
    c.ask(&["client", "pause", "300", "write"]);
    let start = std::time::Instant::now();
    let [set, get] = [frame(0x01, "a", "8", &[0; 8], 0), frame(0x0c, "a", "", &[], 0)];
    let got = answers(port, &[get.clone(), set, get]);
    let want = [(0x0c, "\0\0\0\0a7"), (0x01, ""), (0x0c, "\0\0\0\0a8"), (0x07, "")];
    assert_eq!(got, want.map(|(op, b)| (op, 0, b.to_string())));
    assert!(start.elapsed() > Duration::from_millis(290));
}

#[test]
fn memcached_clients_can_be_encrypted() {
    let ca = &crate::tls::Signer::new();
    let mut s = Server::encrypted(ca);
    let [port] = &free_ports::<1>();
    let set = ["config", "set", "tls-auth-clients", "no", "memcached-tls", "yes", "memcached-port", port];
    assert_eq!(s.client().ask(&set), "OK");
    s.port = port.parse().unwrap();
    let mut m = s.secret(&rustls::version::TLS13, ca, None).0;
    m.get_mut().write_all(b"set a 0 0 2\r\nhi\r\nget a\r\nquit\r\n").unwrap();
    let mut got = String::new();
    m.read_to_string(&mut got).unwrap();
    assert_eq!(got, "STORED\r\nVALUE a 0 2\r\nhi\r\nEND\r\n");
}

/// A request of the binary protocol.
fn frame(op: u8, key: &str, value: &str, extras: &[u8], cas: u64) -> Vec<u8> {
    let size = (extras.len() + key.len() + value.len()) as u32;
    let mut b = vec![0x80, op, 0, key.len() as u8, extras.len() as u8, 0, 0, 0];
    b.extend(size.to_be_bytes());
    b.extend(*b"mark");
    b.extend(cas.to_be_bytes());
    [extras, key.as_bytes(), value.as_bytes()].iter().for_each(|x| b.extend_from_slice(x));
    b
}
/// What comes back for the requests until the server closes: request, status and body of each answer.
fn answers(port: &str, requests: &[Vec<u8>]) -> Vec<(u8, u8, String)> {
    let mut c = TcpStream::connect(format!("127.0.0.1:{port}")).unwrap();
    c.write_all(&requests.concat()).unwrap();
    let mut b = vec![];
    c.write_all(&frame(7, "", "", &[], 0)).unwrap();
    c.read_to_end(&mut b).unwrap();
    let (mut rest, mut out) = (&b[..], vec![]);
    while !rest.is_empty() {
        assert_eq!((rest[0], &rest[12..16]), (0x81, &b"mark"[..]));
        let end = 24 + u32::from_be_bytes(rest[8..12].try_into().unwrap()) as usize;
        out.push((rest[1], rest[7], rest[24..end].iter().map(|b| *b as char).collect()));
        rest = &rest[end..];
    }
    out
}
#[test]
fn memcached_binary_requests() {
    let [port] = &free_ports::<1>();
    let s = Server::start(&["--memcached-port", port]);
    let long = "v".repeat(3_000_000);
    let of = |a: &[(u8, u8, &str)]| a.iter().map(|(op, st, b)| (*op, *st, b.to_string())).collect::<Vec<_>>();
    let five = &[0, 0, 0, 5, 0, 0, 0, 0];
    let count = [&3u64.to_be_bytes()[..], &7u64.to_be_bytes(), &[0; 4]].concat();
    let got = answers(
        port,
        &[
            // Three quiet reads and a request that does nothing: only what is there is answered.
            frame(0x11, "a", "x", five, 0),
            frame(0x09, "none", "", &[], 0),
            frame(0x0d, "a", "", &[], 0),
            frame(0x0a, "", "", &[], 0),
            frame(0x02, "a", "y", five, 0),
            frame(0x01, "a", "y", five, 99),
            frame(0x05, "n", "", &count, 0),
            frame(0x05, "n", "", &count, 0),
            frame(0x0b, "", "", &[], 0),
            frame(0x20, "", "", &[], 0),
            frame(0x11, "long", &long, five, 0),
        ],
    );
    let want = [
        (0x0d, 0, "\0\0\0\u{5}ax"),
        (0x0a, 0, ""),
        (0x02, 2, "Data exists for key."),
        (0x01, 2, "Data exists for key."),
        (0x05, 0, "\0\0\0\0\0\0\0\u{7}"),
        (0x05, 0, "\0\0\0\0\0\0\0\u{a}"),
        (0x0b, 0, "1.6.47"),
        (0x20, 0x81, "Unknown command"),
        (0x07, 0, ""),
    ];
    assert_eq!(got, of(&want));
    assert_eq!(answers(port, &[frame(0x0c, "long", "", &[], 0)])[0].2, format!("\0\0\0\u{5}long{long}"));
    assert_eq!(talk(port, &["get n\r\n"]), "VALUE n 0 2\r\n10\r\nEND\r\n");
    let mut c = s.client();
    c.ask(&["rpush", "list", "x"]);
    let e = "Operation against a key holding the wrong kind of value";
    assert_eq!(answers(port, &[frame(0x00, "list", "", &[], 0)]), of(&[(0x00, 0x84, e), (0x07, 0, "")]));

    c.ask(&["config", "set", "requirepass", "secret"]);
    let (get, no) = (frame(0x00, "n", "", &[], 0), (0x00, 0x20, "Auth failure."));
    assert_eq!(answers(port, &[get.clone(), get.clone()]), of(&[no]));
    let login = |password: &str| frame(0x21, "PLAIN", &format!("\0default\0{password}"), &[], 0);
    let wrong = [(0x20, 0, "PLAIN"), (0x21, 0x20, "Auth failure."), no];
    assert_eq!(answers(port, &[frame(0x20, "", "", &[], 0), login("wrong"), get.clone()]), of(&wrong));
    let right = [(0x21, 0, "Authenticated"), (0x00, 0, "\0\0\0\010"), (0x07, 0, "")];
    assert_eq!(answers(port, &[login("secret"), get]), of(&right));
}
