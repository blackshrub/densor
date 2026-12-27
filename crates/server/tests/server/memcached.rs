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
const A: &str = "VALUE a 5 3\r\nabc\r\n";
const BAD: &str = "CLIENT_ERROR bad command line format\r\n";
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
        ("version\r\nverbosity 1\r\nverbosity 1 noreply\r\n", "VERSION 1.6.41-densor\r\nOK\r\n".into()),
        ("nonsense\r\n\r\nget\r\nset a 0 0\r\nGET a\r\n", "ERROR\r\n".repeat(5)),
        ("get a\nget  a \r\n", format!("{A}END\r\n").repeat(2)),
        ("set a 0 0 3\r\nabcdef\r\nget a\r\n", format!("CLIENT_ERROR bad data chunk\r\nERROR\r\n{A}END\r\n")),
        ("set a x 0 1\r\n1\r\nset a 0 0 -1\r\n", BAD.repeat(2)),
        (&long, format!("{BAD}{BAD}{A}END\r\n")),
        ("get list\r\nget a list\r\nget a\r\n", format!("{WRONG_TYPE}{WRONG_TYPE}{A}END\r\n")),
    ];
    for (send, want) in &table {
        assert_eq!(talk(port, &[send]), *want, "{send:?}");
    }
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
    let get = "get m\r\nset m 0 0 1\r\n1\r\n";
    assert_eq!(talk(port, &[get]), "CLIENT_ERROR unauthenticated\r\n".repeat(2));
    c.ask(&["config", "set", "maxclients", "1"]);
    let mut told = String::new();
    connect().unwrap().read_to_string(&mut told).unwrap();
    assert_eq!(told, "SERVER_ERROR max number of clients reached\r\n");
}
