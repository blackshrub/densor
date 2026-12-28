//! Data that comes from another server while clients work here already.
use super::*;

/// Many small keys in the first database keep the copy busy, so what clients do in others has to be fetched for them.
const SMALL: &str = "for i = 1, tonumber(ARGV[1]) do redis.call('set', 'n' .. i, i) end";

/// A server that takes over the data of another one.
fn takes(old: &Server, more: &[&str]) -> Server {
    let from = format!("127.0.0.1:{}", old.port);
    Server::start(&[&["--threads", "2", "--takeover", &from], more].concat())
}
fn ended(new: &Server) {
    until("all data is there", || new.info("takeover_state") == "done");
}
fn digest(s: &Server) -> String {
    s.client().ask(&["debug", "digest"])
}
/// Some commands while the data comes, and the same on the old server afterwards: the answers and all data are equal.
fn like_the_old(old: &Server, new: &Server, l: &[&[&str]]) {
    let all = |s: &Server| {
        let mut c = s.client();
        l.iter().map(|w| c.ask(w)).collect::<Vec<_>>()
    };
    let answers = all(new);
    assert_ne!(new.info("takeover_state"), "done", "all data was there before the last command");
    ended(new);
    for ((w, a), b) in l.iter().zip(answers).zip(all(old)) {
        assert_eq!(a, b, "{w:?}");
    }
    assert_eq!(digest(new), digest(old));
}
/// Four clients give the same random commands to both servers and compare each answer, while something else goes on.
/// Returns how many commands there were before all data had come.
fn compare<R>(new: &Server, whole: &Server, steps: usize, f: impl FnOnce() -> R) -> usize {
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
        for i in 0..steps {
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
                let (x, y) = (a.ask(w), b.ask(w));
                if x != y {
                    let left = |c: &mut Client| [c.ask(&["exists", k]), c.ask(&["pttl", k])];
                    let (now, state) = ([left(&mut a), left(&mut b)], new.info("takeover_state"));
                    panic!("{w:?}, number {i} of client {n}: {x}, not {y}. EXISTS and PTTL: {now:?}, {state}");
                }
            }
            if i % 100 == 0 && new.info("takeover_state") != "done" {
                early.fetch_add(100, SeqCst);
            }
        }
    };
    let work = &work;
    scope(|s| {
        (0..4).for_each(|n| drop(s.spawn(move || work(n))));
        f();
    });
    early.into_inner()
}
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
    let new = takes(&old, &[]);
    let early = compare(&new, &whole, 6000, || ());
    ended(&new);
    assert_eq!(digest(&new), digest(&whole));
    eprintln!("{} commands before the end, {} keys came", early, new.info("takeover_keys"));
    assert!(early > 0, "all data was there before the first command");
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
/// Every connection of the old server is cut several times.
#[test]
fn a_cut_loses_nothing() {
    let (old, whole) = (Server::start(&["--threads", "2"]), Server::start(&["--threads", "2"]));
    for s in [&old, &whole] {
        for (db, n) in [("0", "60000"), ("3", "20000")] {
            s.client().ask(&["eval", load::FILL, "0", db, n]);
        }
    }
    let new = takes(&old, &[]);
    let mut cuts = 0;
    let early = compare(&new, &whole, 1500, || {
        for _ in 0..8 {
            sleep(Duration::from_millis(40));
            cuts += old.client().ask(&["client", "kill", "type", "normal"]).parse::<usize>().unwrap();
        }
    });
    ended(&new);
    assert_eq!(digest(&new), digest(&whole));
    assert!(early > 0 && cuts > 1, "{early} commands before the end, {cuts} connections cut");
}
/// A client removes a database that was not here yet, and one that is just coming.
#[test]
fn a_flushed_database_stays_empty() {
    let old = Server::start(&["--threads", "2"]);
    old.client().ask(&["eval", SMALL, "0", "100000"]);
    for db in ["1", "2"] {
        old.client().ask(&["eval", load::FILL, "0", db, "5000"]);
    }
    let new = takes(&old, &[]);
    until("the first keys are there", || new.info("takeover_keys").parse::<u32>().unwrap() > 2000);
    let flushed: &[&[&str]] = &[
        &["flushdb"],
        &["get", "n5"],
        &["set", "mine", "1"],
        &["select", "1"],
        &["strlen", "k10"],
        &["multi"],
        &["flushdb"],
        &["exists", "k10", "k20"],
        &["exec"],
        &["exists", "k10", "k20"],
        &["dbsize"],
        &["incr", "k10"],
    ];
    like_the_old(&old, &new, flushed);
}
/// Commands that need a key of another database as well.
#[test]
fn copy_and_move_know_the_other_database() {
    let old = Server::start(&["--threads", "2"]);
    let mut c = old.client();
    c.ask(&["eval", SMALL, "0", "100000"]);
    c.ask(&["select", "5"]);
    ["a", "b", "c", "d", "e", "f"].iter().for_each(|k| drop(c.ask(&["rpush", k, k, "of 5"])));
    c.ask(&["select", "6"]);
    ["b", "d", "f"].iter().for_each(|k| drop(c.ask(&["set", k, "of 6"])));
    let new = takes(&old, &[]);
    let l: &[&[&str]] = &[
        &["select", "5"],
        &["copy", "a", "new", "DB", "6"],
        &["copy", "a", "b", "DB", "6"],
        &["copy", "a", "b", "DB", "6", "REPLACE"],
        &["move", "c", "6"],
        &["move", "d", "6"],
        &["copy", "nothing", "x", "db", "6"],
        &["move", "nothing", "6"],
        &["copy", "a", "a", "db", "-1"],
        &["move", "a", "99"],
        &["exists", "c", "d"],
        &["select", "0"],
        &["multi"],
        &["select", "5"],
        &["move", "e", "6"],
        &["copy", "f", "f", "replace", "db", "6"],
        &["exec"],
        &["select", "6"],
        &["lrange", "new", "0", "-1"],
        &["lrange", "b", "0", "-1"],
        &["lrange", "c", "0", "-1"],
        &["get", "d"],
        &["type", "f"],
    ];
    like_the_old(&old, &new, l);
}
/// The old server wants a password, and gets a wrong one at first.
#[test]
fn a_password_that_is_wrong_is_told_soon() {
    let old = Server::start(&["--threads", "2"]);
    let mut c = old.client();
    c.ask(&["eval", load::FILL, "0", "0", "2000"]);
    let whole = c.ask(&["debug", "digest"]);
    c.ask(&["acl", "setuser", "mover", "on", ">of mover", "~*", "+@all"]);
    assert_eq!(c.ask(&["config", "set", "requirepass", "secret"]), "OK");
    for good in [&["--primaryauth", "secret"][..], &["--primaryuser", "mover", "--primaryauth", "of mover"]] {
        let new = takes(&old, good);
        ended(&new);
        assert_eq!(digest(&new), whole);
    }
    for bad in [&[][..], &["--primaryauth", "wrong"], &["--primaryuser", "nobody", "--primaryauth", "secret"]] {
        let new = takes(&old, bad);
        let word = if bad.is_empty() { "NOAUTH" } else { "WRONGPASS" };
        // The limit for a server that does not answer is a minute.
        let start = Instant::now();
        let told = new.client().ask(&["get", "k10"]);
        assert!(told.contains(word) && start.elapsed() < Duration::from_secs(5), "{told}");
        until("the reason is told", || new.info("takeover_last_error").contains(word));
        (0..20).for_each(|_| assert_eq!(new.info("takeover_state"), "connecting"));
        // It goes on by itself when somebody corrects this.
        new.client().ask(&["config", "set", "primaryuser", "", "primaryauth", "secret"]);
        ended(&new);
        assert_eq!((digest(&new), new.info("takeover_last_error")), (whole.clone(), String::new()));
    }
}
/// Who follows this server, or reads its log, has the same data as if it had always been here.
#[test]
fn a_replica_and_the_log_get_all_of_it() {
    let old = Server::start(&["--threads", "2"]);
    for (db, n) in [("0", "40000"), ("3", "4000")] {
        old.client().ask(&["eval", load::FILL, "0", db, n]);
    }
    let mut new = takes(&old, &["--appendonly", "yes", "--appendfsync", "always"]);
    let replica = Server::start(&["--threads", "2", "--replicaof", &format!("127.0.0.1 {}", new.port)]);
    let l: &[&[&str]] = &[
        &["select", "3"],
        &["del", "k1", "k2"],
        &["incr", "k10"],
        &["rename", "k3", "k4"],
        &["persist", "k7"],
        &["pexpireat", "k14", "4000000000000"],
        &["eval", "return redis.call('append', KEYS[1], 'x')", "1", "k11"],
        &["set", "k5", "new"],
        &["move", "k6", "4"],
    ];
    like_the_old(&old, &new, l);
    same(&new, &replica);
    assert_eq!(digest(&replica), digest(&old));
    // The answer comes when this and all before it is in the log.
    [&old, &new].iter().for_each(|s| assert_eq!(s.client().ask(&["set", "last", "1"]), "OK"));
    let at = new.args.iter().position(|a| a == "--takeover").unwrap();
    new.args.drain(at..at + 2);
    new.crash();
    assert_eq!(digest(&new), digest(&old));
}
/// A list that only the old server has is there at once, and one that nobody has is waited for.
#[test]
fn who_waits_for_a_list_gets_it() {
    let old = Server::start(&["--threads", "2"]);
    let mut c = old.client();
    c.ask(&["eval", SMALL, "0", "100000"]);
    c.ask(&["select", "5"]);
    c.ask(&["rpush", "list", "a", "b"]);
    c.ask(&["rpush", "target", "z"]);
    let new = takes(&old, &[]);
    let client = || {
        let mut c = new.client();
        c.ask(&["select", "5"]);
        c
    };
    let (mut c, mut first, mut second, mut third) = (client(), client(), client(), client());
    assert_eq!(c.ask(&["blpop", "list", "9"]), "list a");
    assert_eq!(c.ask(&["blpop", "none", "list", "9"]), "list b");
    first.send(&["blpop", "none", "later", "15"]);
    second.send(&["blmove", "source", "target", "left", "right", "15"]);
    third.send(&["blpop", "at the end", "15"]);
    until("three wait", || new.info("blocked_clients") == "3");
    c.ask(&["rpush", "later", "x"]);
    c.ask(&["rpush", "source", "y"]);
    assert_eq!(first.answer().unwrap(), "later x");
    assert_eq!(second.answer().unwrap(), "y");
    assert_eq!(c.ask(&["lrange", "target", "0", "-1"]), "z y");
    assert_ne!(new.info("takeover_state"), "done", "all data was there before the last command");
    ended(&new);
    c.ask(&["rpush", "at the end", "1"]);
    assert_eq!(third.answer().unwrap(), "at the end 1");
    assert_eq!(c.ask(&["dbsize"]), "1");
}
/// The old server makes all values of a request before it serves somebody else, so nobody may ask for many large ones
/// at once, also not when only small ones came until then. This one gives nothing, it only adds up what is asked for.
#[test]
fn large_values_after_small_ones_come_in_small_parts() {
    let old = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let from = old.local_addr().unwrap().to_string();
    let most = std::sync::Arc::new(AtomicUsize::new(0));
    let list = |next: &str, kind: &str, n: usize| {
        let names = (0..n).map(|i| format!("{kind}{i}")).map(|k| format!("${}\r\n{k}\r\n", k.len()));
        format!("*2\r\n$1\r\n{next}\r\n*{n}\r\n{}", names.collect::<String>())
    };
    let (small, large, sum) = (list("1", "small", 9000), list("0", "large", 400), most.clone());
    std::thread::spawn(move || {
        for s in old.incoming() {
            let (small, large, sum) = (small.clone(), large.clone(), sum.clone());
            std::thread::spawn(move || {
                let mut c = Client(BufReader::with_capacity(1 << 20, s.unwrap()));
                let (mut out, mut asked) = (String::new(), 0);
                while let Some(w) = c.answer() {
                    let size = if w.contains("large") { 100_000 } else { 60 };
                    match &w.split(' ').collect::<Vec<_>>()[..] {
                        ["SELECT", "0"] => out.push_str("+OK\r\n"),
                        ["SCAN", "0", ..] => out.push_str(&small),
                        ["SCAN", ..] => out.push_str(&large),
                        ["MEMORY", ..] => out.push_str(&format!(":{size}\r\n")),
                        ["PTTL", _] => out.push_str(":-2\r\n"),
                        ["DUMP", _] => {
                            asked += size;
                            out.push_str("$-1\r\n");
                        }
                        _ => out.push_str("-ERR not here\r\n"),
                    }
                    if c.0.buffer().is_empty() {
                        sum.fetch_max(std::mem::take(&mut asked), SeqCst);
                        let _ = c.0.get_mut().write_all(std::mem::take(&mut out).as_bytes());
                    }
                }
            });
        }
    });
    let new = Server::start(&["--threads", "2", "--takeover", &from]);
    ended(&new);
    let most = most.load(SeqCst);
    assert!((100_000..=1 << 20).contains(&most), "{most} bytes at once");
}
#[test]
fn a_smaller_server_takes_what_fits() {
    let old = Server::start(&[]);
    // No two values are alike, so little is won by packing them.
    let fill = "for i = 1, 50000 do local v = {} for j = 1, 20 do v[j] = redis.sha1hex(i .. ',' .. j) end \
                redis.call('set', 'k' .. i, table.concat(v)) end";
    old.client().ask(&["eval", fill, "0"]);
    let limit = ["--maxmemory", "16mb", "--maxmemory-policy"];
    let new = takes(&old, &[&limit[..], &["allkeys-lru"]].concat());
    until("no more fits", || new.info("takeover_state") == "full");
    let (mut c, mut o) = (new.client(), old.client());
    // It is a server like any other then: what is not here is a miss.
    assert_eq!(c.ask(&["swapdb", "0", "1"]), "OK");
    assert_eq!(c.ask(&["swapdb", "0", "1"]), "OK");
    let mut here = 0;
    for i in (1..=50000).step_by(7) {
        let k = format!("k{i}");
        let v = c.ask(&["get", &k]);
        assert!(v == "(nil)" || v == o.ask(&["get", &k]), "{k}");
        here += (v != "(nil)") as usize;
    }
    assert!((1000..6000).contains(&here), "{here} of 7143 keys are here");
    // Nothing may go here, so it waits.
    let new = takes(&old, &[&limit[..], &["noeviction"]].concat());
    let most = AtomicUsize::new(0);
    until("it says what is missing", || {
        let count = |k| new.info(k).parse::<usize>().unwrap_or(0);
        most.fetch_max(count("used_memory").saturating_sub(count("mem_not_counted_for_evict")), SeqCst);
        new.info("takeover_last_error").contains("raise maxmemory")
    });
    assert!(most.load(SeqCst) < 20 << 20, "{most:?} bytes with a limit of 16 MB");
    let mut c = new.client();
    assert_eq!((c.ask(&["get", "k49999"]), new.info("takeover_state")), (o.ask(&["get", "k49999"]), "copying".into()));
    assert_eq!(c.ask(&["config", "set", "maxmemory", "100mb"]), "OK");
    ended(&new);
    assert_eq!(digest(&new), digest(&old));
}
