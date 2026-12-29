//! What Prometheus, load balancers and Kubernetes ask over HTTP.
use super::tls::Signer;
use super::*;
use rustls::version::TLS13;
use std::collections::HashSet;
use std::net::{TcpListener, TcpStream, UdpSocket};

/// Each port is given once: a server that is started again must find its own free. They lie below those that the system
/// gives to connections, and below those of `Server::start`.
pub fn free_ports<const N: usize>() -> [String; N] {
    static COUNT: AtomicUsize = AtomicUsize::new(0);
    std::array::from_fn(|_| {
        loop {
            let n = std::process::id() as usize * 16 + COUNT.fetch_add(1, SeqCst);
            let port = (12000 + n % 8000) as u16;
            if TcpListener::bind(("0.0.0.0", port)).is_ok() {
                break port.to_string();
            }
        }
    })
}
/// Sends this and gives all that comes back until the server closes.
fn raw(to: &str, text: &str) -> String {
    let mut c = TcpStream::connect(to).unwrap();
    c.set_read_timeout(Some(Duration::from_secs(20))).unwrap();
    c.write_all(text.as_bytes()).unwrap();
    let mut all = String::new();
    c.read_to_string(&mut all).unwrap();
    all
}
/// Status, head and body of a page. `more`: lines for the head of the request.
pub fn get(port: &str, path: &str, more: &str) -> (u16, String, String) {
    let ask = format!("GET {path} HTTP/1.1\r\nHost: x\r\nConnection: close\r\n{more}\r\n");
    parts(&raw(&format!("127.0.0.1:{port}"), &ask))
}
fn parts(all: &str) -> (u16, String, String) {
    let (head, body) = all.split_once("\r\n\r\n").expect("a whole answer");
    (head[9..12].parse().unwrap(), head.into(), body.into())
}
/// The samples of a page. Each stands below the TYPE of its name, and no name and no sample comes twice.
fn samples(text: &str, open: bool) -> HashMap<String, f64> {
    let (mut names, mut all, mut now) = (HashSet::new(), HashMap::new(), String::new());
    for l in text.lines().filter(|l| *l != "# EOF" && !l.starts_with("# HELP ")) {
        if let Some(t) = l.strip_prefix("# TYPE ") {
            let (name, kind) = t.split_once(' ').unwrap();
            assert!(names.insert(name.to_string()), "{name} comes twice");
            now = if open && kind == "counter" { format!("{name}_total") } else { name.into() };
            continue;
        }
        let (series, v) = l.rsplit_once(' ').unwrap();
        assert_eq!(series.split('{').next().unwrap(), now, "{l}");
        assert!(all.insert(series.to_string(), v.parse().expect(l)).is_none(), "{l} comes twice");
    }
    all
}

#[test]
fn both_formats_say_the_same() {
    let [port] = free_ports();
    let s = Server::start(&["--http-port", &port, "--change-stream", "changes"]);
    let mut c = s.client();
    for words in ["set a 1", "set b 1 ex 100", "get a", "get none", "lpush a x", "xgroup create changes:x* g 0"] {
        c.ask(&words.split(' ').collect::<Vec<_>>());
    }
    until("the group is counted", || s.info("change_stream_groups") == "1");
    let (code, head, old) = get(&port, "/metrics", "");
    assert_eq!(code, 200);
    assert!(head.contains("Content-Type: text/plain; version=0.0.4; charset=utf-8"), "{head}");
    let accept = "Accept: application/openmetrics-text;version=1.0.0;q=0.6,text/plain;version=0.0.4;q=0.3\r\n";
    let (code, head, new) = get(&port, "/metrics", accept);
    assert_eq!(code, 200);
    assert!(head.contains("Content-Type: application/openmetrics-text; version=1.0.0; charset=utf-8"), "{head}");
    assert!(new.ends_with("# EOF\n") && !old.contains("# EOF"));
    let (old, new) = (samples(&old, false), samples(&new, true));
    let names = |m: &HashMap<String, f64>| m.keys().cloned().collect::<HashSet<_>>();
    assert_eq!(names(&old), names(&new));
    for (k, v) in [
        ("redis_up", 1.0),
        // The group of the stream has a key too.
        ("redis_db_keys{db=\"db0\"}", 3.0),
        ("redis_db_keys_expiring{db=\"db0\"}", 1.0),
        ("redis_commands_total{cmd=\"set\"}", 2.0),
        ("redis_commands_failed_calls_total{cmd=\"lpush\"}", 1.0),
        ("redis_errors_total{err=\"WRONGTYPE\"}", 1.0),
        ("redis_keyspace_hits_total", s.info("keyspace_hits").parse().unwrap()),
        ("redis_config_maxclients", s.info("maxclients").parse().unwrap()),
        ("redis_memory_max_bytes", s.info("maxmemory").parse().unwrap()),
        ("redis_connected_slaves", 0.0),
        ("redis_rdb_last_bgsave_status", 1.0),
        ("densor_ready", 1.0),
        ("densor_change_stream_group_consumers{db=\"db0\",stream=\"changes:x*\",group=\"g\"}", 0.0),
    ] {
        assert_eq!(new.get(k), Some(&v), "{k}");
    }
    for k in [
        "redis_memory_used_bytes",
        "redis_connected_clients",
        "redis_commands_duration_seconds_total{cmd=\"set\"}",
        "densor_change_stream_bytes",
    ] {
        assert!(new[k] > 0.0, "{k}");
    }
    assert!(new.keys().any(|k| k.starts_with("redis_instance_info{role=\"master\",redis_version=")));
    // HEAD says how long the page is, and does not send it.
    let bare = raw(&format!("127.0.0.1:{port}"), "HEAD /metrics HTTP/1.0\r\n\r\n");
    assert!(
        bare.starts_with("HTTP/1.1 200 OK\r\n") && bare.ends_with("\r\n\r\n") && !bare.contains("Content-Length: 0")
    );
}
#[test]
fn what_is_no_request_gets_a_reason() {
    let [port] = free_ports();
    let _s = Server::start(&["--http-port", &port]);
    let to = format!("127.0.0.1:{port}");
    let long = format!("GET /health HTTP/1.1\r\nHost: x\r\nX: {}\r\n\r\n", "a".repeat(9000));
    for (text, code) in [
        ("GET /health\r\n\r\n", 400),
        ("GET /health HTTP/1.1\r\n\r\n", 400),
        ("GET /health HTTP/1.1\r\nHost: x\r\n folded: y\r\n\r\n", 400),
        ("GET /none HTTP/1.0\r\n\r\n", 404),
        ("POST /metrics HTTP/1.1\r\nHost: x\r\nContent-Length: 3\r\n\r\nabc", 405),
        ("GET /health?x=1 HTTP/1.0\r\n\r\n", 200),
        (&long[..], 431),
    ] {
        assert_eq!(parts(&raw(&to, text)).0, code, "{text}");
    }
    // Two requests at once, on a connection that stays open after the first.
    let two = "GET /health HTTP/1.1\r\nHost: x\r\n\r\nGET /ready HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n";
    let all = raw(&to, two);
    assert!(
        all.contains("Connection: keep-alive\r\n\r\nok\nHTTP/1.1 200 OK") && all.ends_with("\r\n\r\nready\n"),
        "{all}"
    );
}
#[test]
fn a_slow_client_holds_nobody_up() {
    let [port] = free_ports();
    let _s = Server::start(&["--http-port", &port]);
    let slow = scope(|t| {
        let slow = t.spawn(|| raw(&format!("127.0.0.1:{port}"), "GET /health HTTP/1.1\r\nHo"));
        sleep(Duration::from_millis(200));
        let since = Instant::now();
        assert_eq!(get(&port, "/health", "").2, "ok\n");
        assert!(since.elapsed() < Duration::from_secs(2));
        slow.join().unwrap()
    });
    assert_eq!(parts(&slow).0, 408);
}
#[test]
fn only_who_may_run_info_sees_numbers() {
    let [port] = free_ports();
    let s = Server::start(&["--http-port", &port]);
    let mut c = s.client();
    assert_eq!(c.ask(&["acl", "setuser", "watcher", "on", ">pw", "+info"]), "OK");
    assert_eq!(c.ask(&["acl", "setuser", "other", "on", ">pw", "+get", "~*"]), "OK");
    let with = |code: &str| get(&port, "/metrics", &format!("Authorization: Basic {code}\r\n")).0;
    assert_eq!(get(&port, "/metrics", "").0, 200);
    assert_eq!(c.ask(&["config", "set", "requirepass", "secret"]), "OK");
    let (code, head, _) = get(&port, "/metrics", "");
    assert!(code == 401 && head.contains("WWW-Authenticate: Basic"), "{head}");
    assert_eq!(with("ZGVmYXVsdDpzZWNyZXQ="), 200);
    assert_eq!(with("OnNlY3JldA=="), 200);
    assert_eq!(with("ZGVmYXVsdDp3cm9uZw=="), 401);
    assert_eq!(with("bm9ib2R5OnNlY3JldA=="), 401);
    assert_eq!(with("?"), 401);
    assert_eq!(with("d2F0Y2hlcjpwdw=="), 200);
    assert_eq!(with("b3RoZXI6cHc="), 403);
    assert_eq!([get(&port, "/health", "").0, get(&port, "/ready", "").0], [200, 200]);
}
#[test]
fn a_replica_is_ready_while_it_hears_its_primary() {
    let [a, b] = free_ports();
    let p = Server::start(&["--http-port", &a]);
    let r = Server::start(&["--http-port", &b]);
    assert_eq!((get(&a, "/ready", "").0, get(&a, "/ready", "").2), (200, "ready\n".into()));
    let at = p.port.to_string();
    r.client().ask(&["replicaof", "127.0.0.1", &at]);
    until("the replica is ready", || get(&b, "/ready", "").0 == 200);
    until("the primary counts it", || {
        let m = samples(&get(&a, "/metrics", "").2, false);
        m.keys().any(|k| k.starts_with("redis_connected_slave_lag_seconds{") && k.contains("slave_state=\"online\""))
    });
    let link = format!("redis_master_link_up{{master_host=\"127.0.0.1\",master_port=\"{at}\"}}");
    assert_eq!(samples(&get(&b, "/metrics", "").2, false)[&link], 1.0);
    drop(p);
    until("the replica misses it", || get(&b, "/ready", "").2 == "disconnected\n");
    assert_eq!([get(&b, "/ready", "").0, get(&b, "/health", "").0], [503, 200]);
    assert_eq!(samples(&get(&b, "/metrics", "").2, false)[&link], 0.0);
}
#[test]
fn a_server_that_loads_is_alive_and_not_ready() {
    let [port] = free_ports();
    let mut s = Server::start(&["--http-port", &port, "--key-load-delay", "20000"]);
    let mut c = s.client();
    for i in 0..400 {
        c.ask(&["set", &format!("key:{i}"), "x"]);
    }
    assert_eq!(c.ask(&["save"]), "OK");
    s.p.kill().unwrap();
    s.p.wait().unwrap();
    s.p = Server::run(&s.dir, &s.args);
    until("the port is open", || TcpStream::connect(format!("127.0.0.1:{port}")).is_ok());
    let (code, _, word) = get(&port, "/ready", "");
    assert_eq!((code, &word[..]), (503, "loading\n"));
    assert_eq!(get(&port, "/health", "").0, 200);
    assert_eq!(samples(&get(&port, "/metrics", "").2, false)["redis_loading_dump_file"], 1.0);
    until("everything is loaded", || get(&port, "/ready", "").0 == 200);
}
#[test]
fn the_port_changes_while_the_server_runs() {
    let [a, b] = free_ports();
    let s = Server::start(&[]);
    let mut c = s.client();
    let mut set = |p: &str| c.ask(&["config", "set", "http-port", p]);
    let closed = |p: &str| TcpStream::connect(format!("127.0.0.1:{p}")).is_err();
    assert!(closed(&a));
    assert_eq!(set(&a), "OK");
    assert_eq!(get(&a, "/health", "").0, 200);
    assert_eq!(set(&b), "OK");
    assert!(closed(&a));
    // A port that somebody else has changes nothing.
    let other = TcpListener::bind("0.0.0.0:0").unwrap();
    let e = set(&other.local_addr().unwrap().port().to_string());
    assert!(e.contains("http-port"), "{e}");
    assert_eq!(get(&b, "/health", "").0, 200);
    assert_eq!(set("0"), "OK");
    assert!(closed(&b));
}
#[test]
fn without_a_password_only_this_machine_gets_answers() {
    // The way to an address outside tells which address this machine has there. Nothing is sent.
    let u = UdpSocket::bind("0.0.0.0:0").unwrap();
    if u.connect("192.0.2.1:9").is_err() {
        return;
    }
    let [port] = free_ports();
    let s = Server::start(&["--http-port", &port]);
    let mut c = s.client();
    assert_eq!(c.ask(&["config", "set", "bind", "* -::*", "protected-mode", "yes"]), "OK");
    let far = format!("{}:{port}", u.local_addr().unwrap().ip());
    let ask = "GET /health HTTP/1.0\r\n\r\n";
    assert_eq!(parts(&raw(&far, ask)).0, 403);
    assert_eq!(get(&port, "/health", "").0, 200);
    assert_eq!(c.ask(&["config", "set", "requirepass", "secret"]), "OK");
    assert_eq!(parts(&raw(&far, ask)).0, 200);
}
#[test]
fn numbers_come_encrypted_too() {
    let ca = Signer::new();
    let s = Server::encrypted(&ca);
    let port = s.port.to_string();
    let words = ["tls-port", "0", "tls-auth-clients", "no", "http-tls", "yes", "http-port", &port];
    assert_eq!(s.client().ask(&[&["config", "set"], &words[..]].concat()), "OK");
    let mut c = s.secret(&TLS13, &ca, None);
    c.0.get_mut().write_all(b"GET /metrics HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n").unwrap();
    let mut all = vec![];
    // The end may come without the farewell of TLS. The length of the page says whether all of it is there.
    let _ = c.0.read_to_end(&mut all);
    let (code, head, body) = parts(&String::from_utf8(all).unwrap());
    assert!(code == 200 && head.contains(&format!("Content-Length: {}\r\n", body.len())), "{head}");
    let end = samples(&body, false)["redis_tls_server_cert_expires_in_seconds"];
    assert!(end > 86400.0, "{end}");
}
