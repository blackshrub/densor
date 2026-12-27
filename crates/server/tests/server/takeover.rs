//! Data that comes from another server while clients work here already.
use super::*;

/// The same commands go to a server that takes the data over and to one that had all of it from the start. The large
/// database 0 comes first, so what clients do in database 3 has to be fetched for them.
#[test]
fn clients_work_while_the_data_comes() {
    let (old, whole) = (Server::start(&["--threads", "2"]), Server::start(&["--threads", "2"]));
    for s in [&old, &whole] {
        for (db, n) in [("0", "150000"), ("3", "20000")] {
            s.client().ask(&["eval", load::FILL, "0", db, n]);
        }
    }
    let new = Server::start(&["--threads", "2", "--takeover", &format!("127.0.0.1:{}", old.port)]);
    let early = AtomicUsize::new(0);
    let work = |n: u64| {
        let (mut a, mut b, mut seed) = (new.client(), whole.client(), n + 1);
        let mut below = |m: u64| {
            seed ^= seed << 13;
            seed ^= seed >> 7;
            seed ^= seed << 17;
            seed % m
        };
        a.ask(&["select", "3"]);
        b.ask(&["select", "3"]);
        for i in 0..6000 {
            // Every client has keys of its own. Some do not exist anywhere.
            let mut key = || format!("k{}", below(5500) * 4 + n);
            let (k, l, v) = (key(), key(), i.to_string());
            let (k, l, v) = (&k[..], &l[..], &v[..]);
            let one: Vec<&str> = match below(14) {
                0 => vec!["get", k],
                1 => vec!["set", k, v],
                2 => vec!["set", k, v, "nx"],
                3 => vec!["del", k, l],
                4 => vec!["incr", k],
                5 => vec!["hset", k, "f", v],
                6 => vec!["lpush", k, v],
                7 => vec!["rename", k, l],
                8 => vec!["expire", k, "5000"],
                9 => vec!["mget", k, l],
                10 => vec!["persist", k],
                11 => vec!["exists", k, l],
                12 => vec!["eval", "return redis.call('strlen', KEYS[1])", "1", k],
                _ => vec![],
            };
            let many: [&[&str]; 6] = [&["multi"], &["incr", k], &["del", l], &["type", k], &["set", l, v], &["exec"]];
            for w in if one.is_empty() { many.to_vec() } else { vec![&one[..]] } {
                assert_eq!(a.ask(w), b.ask(w), "{w:?}, number {i} of client {n}");
            }
            if i % 100 == 0 && new.info("takeover_state") != "done" {
                early.fetch_add(100, SeqCst);
            }
        }
    };
    std::thread::scope(|s| (0..4).for_each(|n| drop(s.spawn(move || work(n)))));
    until("all data is there", || new.info("takeover_state") == "done");
    let digest = |s: &Server| s.client().ask(&["debug", "digest"]);
    assert_eq!(digest(&new), digest(&whole));
    eprintln!("{} commands before the end, {} keys came", early.load(SeqCst), new.info("takeover_keys"));
    assert!(early.load(SeqCst) > 0, "all data was there before the first command");
}
/// The other server takes connections and never answers.
#[test]
fn commands_go_on_without_the_other_server() {
    let old = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let from = old.local_addr().unwrap().to_string();
    let new = Server::start(&["--threads", "2", "--repl-timeout", "1", "--takeover", &from]);
    let mut c = new.client();
    assert_eq!(c.ask(&["set", "here", "1"]), "OK");
    assert!(c.ask(&["get", "there"]).contains("does not answer"));
    assert!(c.ask(&["get", "here"]).contains('1'));
    assert!(c.ask(&["swapdb", "0", "1"]).contains("not allowed"));
    assert!(c.ask(&["replicaof", "127.0.0.1", "1"]).contains("not allowed"));
    assert!(c.ask(&["sort", "here", "by", "w_*"]).contains("not allowed"));
    assert!(c.ask(&["eval", "return redis.call('get', 'there')", "0"]).contains("without naming it"));
    // Nothing is left to wait for.
    assert_eq!(c.ask(&["flushall"]), "OK");
    assert_eq!(new.info("takeover_state"), "cut_off");
    assert!(!c.ask(&["get", "there"]).contains("answer"));
}
