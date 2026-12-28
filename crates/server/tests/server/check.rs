//! `--check`: a look at another server before somebody moves away from it.
use super::*;
use std::net::TcpListener;

/// The answer with the exit code. Everything that must stay out of it has "secret" in it.
pub fn check(to: &str, more: &[&str]) -> (String, i32) {
    let mut c = Command::new(env!("CARGO_BIN_EXE_densor-server"));
    let o = c.args(["--check", to]).args(more).env("REDISCLI_AUTH", "secretword").output().unwrap();
    let t = String::from_utf8(o.stdout).unwrap();
    assert!(t.lines().all(|l| l.len() <= 60 || l.contains("--")), "a line is too long: {t}");
    let t = t + &String::from_utf8(o.stderr).unwrap();
    assert!(!t.contains("secret"), "it tells what it saw: {t}");
    (t.split_whitespace().collect::<Vec<_>>().join(" "), o.status.code().unwrap())
}

#[test]
fn a_look_changes_nothing_and_tells_no_secrets() {
    let s = Server::start(&[]);
    let mut c = s.client();
    for i in 0..1200 {
        let v = format!("{{\"id\":{i},\"name\":\"secret name {}\",\"mail\":\"secret{i}@example.com\"}}", i * 7919);
        c.ask(&["set", &format!("secret:{i}"), &v]);
    }
    for l in [
        "expire secret:1 1000",
        "hset secret:hash secretfield secretvalue",
        "rpush secret:list secretvalue 2 3",
        "sadd secret:set secretvalue b",
        "zadd secret:zset 1.5 secretvalue",
        "xadd secret:stream 1-1 secretfield secretvalue",
        "select 3",
        "set secret:1 secretvalue",
        "select 0",
        "config set requirepass secretword",
    ] {
        c.ask(&l.split(' ').collect::<Vec<_>>());
    }
    let code = "#!lua name=lib\nredis.register_function('f', function() return 'secret' end)";
    c.ask(&["function", "load", code]);
    let mut facts = || (c.ask(&["debug", "digest"]), c.ask(&["dbsize"]), c.ask(&["config", "get", "*"]));
    let was = facts();
    let to = format!("127.0.0.1:{}", s.port);
    let (t, code) = check(&to, &[]);
    assert_eq!(code, 0, "{t}");
    for part in
        ["1,206 keys", "all of them work here", "string 99%", "all of it can move", "bytes a key there", "it loads"]
    {
        assert!(t.contains(part), "{part} is missing: {t}");
    }
    assert!(facts() == was, "something is different after the look");
    // Only a few keys, and no number for the memory.
    let (t, code) = check(&to, &["--keys", "100"]);
    assert!(code == 0 && t.contains("too few keys for a number"), "{code} {t}");
    let (t, code) = check(&to, &["--pass", "secretother"]);
    assert!(code == 2 && t.contains("password is wrong"), "{code} {t}");
}

/// A server that has commands of a module, and refuses most of what is asked with the words of Redis.
#[test]
fn what_is_missing_or_refused_is_told() {
    let l = TcpListener::bind("127.0.0.1:0").unwrap();
    let to = l.local_addr().unwrap().to_string();
    let other = std::thread::spawn(move || {
        let mut c = Client(BufReader::new(l.accept().unwrap().0));
        while let Some(words) = c.answer() {
            let calls = "cmdstat_get:calls=9\r\ncmdstat_ft.search:calls=1234,failed_calls=4\r\n\
                         cmdstat_ft.info:calls=2,failed_calls=2\r\n";
            let r = match &words[..] {
                "AUTH secretword" => "+OK\r\n".into(),
                "INFO server" => "$19\r\nredis_version:9.9\r\n\r\n".into(),
                "INFO commandstats" => format!("${}\r\n{calls}\r\n", calls.len()),
                "INFO keyspace" => "$18\r\ndb0:keys=1,expires\r\n".into(),
                "SCAN 0 COUNT 1000" => "*2\r\n$1\r\n0\r\n*1\r\n$9\r\nsecretkey\r\n".into(),
                "TYPE secretkey" => "+TSDB-TYPE\r\n".into(),
                _ => format!("-ERR unknown command, with args beginning with: {words}\r\n"),
            };
            if c.0.get_mut().write_all(r.as_bytes()).is_err() {
                break;
            }
        }
    });
    let (t, code) = check(&to, &[]);
    other.join().unwrap();
    assert_eq!(code, 1, "{t}");
    for part in [
        "Redis 9.9 at 127.0.0.1",
        "1 missing here: ft.search (1,234 calls)",
        "each time: ft.info",
        "TSDB-TYPE, 1 of 1 keys: Densor has no such type",
        "Settings not visible: the server does not know it",
    ] {
        assert!(t.contains(part), "{part} is missing: {t}");
    }
    // Nobody is there any more.
    assert_eq!(check(&to, &[]).1, 2);
}
#[test]
fn a_server_of_a_cluster_gets_the_way_of_a_cluster() {
    let s = Server::start(&["--cluster-enabled", "yes"]);
    let mut c = s.client();
    c.ask(&["set", "k", "v"]);
    c.ask(&["config", "set", "requirepass", "secretword"]);
    let at = format!("127.0.0.1:{}", s.port);
    let (t, code) = check(&at, &[]);
    assert!(t.contains("one Densor takes the data of all"), "{t}");
    assert!(
        t.contains(&format!("--cluster-enabled yes --takeover {at} --masterauth PASSWORD --takeover-pause-writes yes")),
        "{t}"
    );
    assert_eq!(code, 0, "{t}");
}
