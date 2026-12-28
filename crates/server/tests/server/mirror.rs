//! Another server that gets every change, as the servers do that the data came from.
use super::takeover::{Doors, cluster, digest, ended, takes};
use super::*;
use densor_store::db::slot;

/// It has everything, and nothing is on its way.
fn arrived(s: &Server) {
    let state = || (s.info("mirror_state"), s.info("mirror_keys_waiting"), s.info("mirror_last_error"));
    let start = Instant::now();
    while !matches!(state(), (a, b, _) if a == "following" && b == "0") {
        assert!(start.elapsed() < Duration::from_secs(30), "{:?}", state());
        sleep(Duration::from_millis(5));
    }
}
/// The same data is on both sides, as soon as nobody changes anything.
fn equal(s: &Server, there: &Server) {
    // Some keys may still go by themselves, at a time that differs a little.
    sleep(Duration::from_millis(150));
    arrived(s);
    let (a, b) = (digest(s), digest(there));
    if a != b {
        let l = differences(s, there);
        panic!("not the same: {}, the log says {}", l.join(""), log(s));
    }
}
fn log(s: &Server) -> String {
    let l = std::fs::read_to_string(s.dir.join("log")).unwrap();
    l.lines().filter(|l| l.contains("irror") || l.contains("data")).collect::<Vec<_>>().join("\n")
}
/// The first keys that are not the same, with what each side has.
fn differences(s: &Server, there: &Server) -> Vec<String> {
    let (mut a, mut b, mut l) = (s.client(), there.client(), vec![]);
    for db in 0..16 {
        let db = db.to_string();
        a.ask(&["select", &db]);
        b.ask(&["select", &db]);
        let mut all: Vec<String> = vec![];
        for c in [&mut a, &mut b] {
            all.extend(c.ask(&["keys", "*"]).split(' ').filter(|k| !k.is_empty()).map(String::from));
        }
        all.sort();
        all.dedup();
        for k in all {
            let one = |c: &mut Client| {
                (c.ask(&["debug", "digest-value", &k]), c.ask(&["type", &k]), c.ask(&["pexpiretime", &k]))
            };
            let (x, y) = (one(&mut a), one(&mut b));
            if x != y {
                let mut all = |c: &mut Client| {
                    let kind = c.ask(&["type", &k]);
                    let v = match &kind[..] {
                        "string" => c.ask(&["get", &k]),
                        "list" => c.ask(&["lrange", &k, "0", "-1"]),
                        "set" => c.ask(&["sort", &k, "alpha"]),
                        "zset" => c.ask(&["zrange", &k, "0", "-1", "withscores"]),
                        "hash" => c.ask(&["hgetall", &k]),
                        "stream" => c.ask(&["xinfo", "stream", &k, "full"]),
                        _ => String::new(),
                    };
                    format!("{kind} until {}: {:.400}", c.ask(&["pexpiretime", &k]), v)
                };
                l.push(format!("\n{db}/{k} HERE {}\n   THERE {}", all(&mut a), all(&mut b)));
            }
            if l.len() > 3 {
                return l;
            }
        }
    }
    l
}
/// Two servers, the first with this data and the other as its mirror.
fn pair(fill: &[&str], more: &[&str]) -> (Server, Server) {
    let (s, there) = (Server::start(&["--threads", "2"]), Server::start(&["--threads", "2"]));
    if !fill.is_empty() {
        s.client().ask(fill);
    }
    for l in more.chunks(2) {
        s.client().ask(&["config", "set", l[0], l[1]]);
    }
    assert_eq!(s.client().ask(&["config", "set", "mirror", &place(&there)]), "OK");
    (s, there)
}
fn place(s: &Server) -> String {
    format!("127.0.0.1:{}", s.port)
}

/// Clients that change keys of all types in every way, each in keys of its own and some in keys of all.
fn changes(s: &Server, steps: usize, f: impl FnOnce()) {
    changes_in(s, false, steps, f);
}
/// `one`: all in the first database, and some of them in the same slot of a cluster.
fn changes_in(s: &Server, one: bool, steps: usize, f: impl FnOnce()) {
    let work = |n: u64| {
        let (mut c, mut seed) = (s.client(), n + 77);
        let mut below = |m: u64| {
            seed ^= seed << 13;
            seed ^= seed >> 7;
            seed ^= seed << 17;
            seed % m
        };
        c.ask(&["select", ["0", "0", "3", "0"][n as usize % 4 * !one as usize]]);
        for i in 0..steps {
            let mut key = |t: &str| match one {
                true => format!("{t}{}{{{}}}", below(12), below(5)),
                false => format!("{t}{}", below(60)),
            };
            let l: [String; 14] = std::array::from_fn(|i| {
                key(["s", "s", "l", "l", "h", "h", "S", "S", "z", "z", "x", "n", "any", "any"][i])
            });
            let [s1, s2, l1, l2, h1, h2, a1, a2, z1, z2, x1, n1, any1, any2] = l.each_ref().map(|s| &s[..]);
            let (v, m) = (i.to_string(), below(20).to_string());
            let (v, m) = (&v[..], &m[..]);
            let end = (below(90) + 1).to_string();
            let long = "y".repeat(below(3000) as usize);
            let w: Vec<&str> = match below(52) {
                0 => vec!["set", s1, v],
                1 => vec!["set", s1, &long],
                2 => vec!["set", s1, v, "px", &end],
                3 => vec!["append", s1, v],
                4 => vec!["setrange", s1, "7", v],
                5 => vec!["incr", n1],
                6 => vec!["incrbyfloat", n1, "0.5"],
                7 => vec!["del", s1, l1, h1],
                8 => vec!["rpush", l1, v, m, v],
                9 => vec!["lpush", l1, v],
                10 => vec!["lpop", l1],
                11 => vec!["lmove", l1, l2, "left", "right"],
                12 => vec!["linsert", l1, "before", m, v],
                13 => vec!["ltrim", l1, "1", "-2"],
                14 => vec!["hset", h1, m, v],
                15 => vec!["hdel", h1, m],
                16 => vec!["hincrby", h2, m, "3"],
                17 => vec!["hpexpire", h1, &end, "fields", "1", m],
                18 => vec!["hpersist", h1, "fields", "1", m],
                19 => vec!["sadd", a1, m, v],
                20 => vec!["spop", a1],
                21 => vec!["smove", a1, a2, m],
                22 => vec!["sinterstore", a1, a1, a2],
                23 => vec!["sunionstore", a2, a1, a2],
                24 => vec!["zadd", z1, v, m],
                25 => vec!["zincrby", z1, "1.5", m],
                26 => vec!["zpopmin", z1],
                27 => vec!["zunionstore", z2, "2", z1, z2],
                28 => vec!["zrangestore", z1, z2, "0", "5"],
                29 => vec!["zremrangebyrank", z1, "0", "0"],
                30 => vec!["xadd", x1, "maxlen", "50", "*", "f", v],
                31 => vec!["xgroup", "create", x1, m, "0", "mkstream"],
                32 => vec!["xreadgroup", "group", m, "me", "count", "3", "streams", x1, ">"],
                33 => vec!["xack", x1, m, "1-1"],
                34 => vec!["xtrim", x1, "maxlen", "5"],
                35 => vec!["rename", any1, any2],
                36 => vec!["copy", s1, any1, "replace"],
                37 if !one => vec!["copy", h1, any1, "db", "5", "replace"],
                38 if !one => vec!["move", any1, "7"],
                39 => vec!["pexpire", any1, &end],
                40 => vec!["pexpire", l1, "900000"],
                41 => vec!["persist", any1],
                42 => vec!["persist", s1],
                43 => vec!["getex", s1, "px", &end],
                44 => vec!["sort", l1, "alpha", "store", any1],
                45 => vec!["pfadd", any2, v, m],
                46 => vec!["setbit", any1, m, "1"],
                47 => vec!["bitop", "or", any2, s1, s2],
                48 => vec!["mset", s1, v, any1, v, n1, m],
                49 => vec!["eval", BOTH, "2", s1, h1, v],
                50 => vec!["geoadd", z1, "13.3", "38.1", m],
                _ => vec![],
            };
            if w.is_empty() {
                for w in [&["multi"][..], &["incr", n1], &["set", s2, v], &["lpush", l2, v], &["exec"]] {
                    c.ask(w);
                }
            } else {
                c.ask(&w);
            }
        }
    };
    let work = &work;
    scope(|t| {
        (0..4).for_each(|n| drop(t.spawn(move || work(n))));
        f();
    });
}
const BOTH: &str = "redis.call('set', KEYS[1], ARGV[1]) return redis.call('hset', KEYS[2], 'both', ARGV[1])";

/// All types with every command that changes them, while the first copy runs and after it.
#[test]
fn every_change_goes_there() {
    let (s, there) = pair(&["eval", EVERY_TYPE, "0"], &[]);
    s.client().ask(&["function", "load", "#!lua name=l\nredis.register_function('one', function() return 1 end)"]);
    changes(&s, 6000, || ());
    equal(&s, &there);
    assert!(there.client().ask(&["dbsize"]).parse::<usize>().unwrap() > 3400);
    assert_eq!(there.client().ask(&["fcall", "one", "0"]), "1");
    assert_eq!(s.info("mirror_keys_refused"), "0");
}
/// Its connections are cut, it stands still for a while, and all of that again and again.
#[test]
fn a_cut_loses_no_change() {
    let (s, there) = pair(&["eval", EVERY_TYPE, "0"], &[]);
    let mut cuts = 0;
    changes(&s, 60_000, || {
        for i in 0..80 {
            sleep(Duration::from_millis(20));
            cuts += there.client().ask(&["client", "kill", "type", "normal"]).parse::<usize>().unwrap();
            if i % 10 == 9 {
                signal(&there, "-STOP");
                sleep(Duration::from_millis(150));
                signal(&there, "-CONT");
            }
        }
    });
    equal(&s, &there);
    assert!(cuts > 3, "{cuts} connections cut");
}
/// It ends and comes back with nothing, or with what it had some time before.
#[test]
fn a_mirror_that_forgot_something_gets_everything_again() {
    let (s, mut there) = pair(&["eval", EVERY_TYPE, "0"], &[]);
    arrived(&s);
    for saves in [false, true, true] {
        if saves {
            assert_eq!(there.client().ask(&["save"]), "OK");
        }
        changes(&s, 3000, || there.crash());
        equal(&s, &there);
    }
}
/// Everything goes away, or a database, or two change their places, while clients work.
#[test]
fn emptied_databases_are_empty_there() {
    let (s, there) = pair(&["eval", EVERY_TYPE, "0"], &[]);
    changes(&s, 12_000, || {
        let mut c = s.client();
        for l in ["flushdb", "swapdb 0 3", "flushall", "swapdb 5 0", "flushdb", "flushall"].iter().cycle().take(30) {
            sleep(Duration::from_millis(15));
            c.ask(&l.split(' ').collect::<Vec<_>>());
        }
    });
    equal(&s, &there);
}
/// Data that nobody knows here is worth more than a setting.
#[test]
fn data_of_others_stays() {
    let (s, there) = (Server::start(&["--threads", "2"]), Server::start(&["--threads", "2"]));
    there.client().ask(&["mset", "theirs", "1", "other", "2"]);
    s.client().ask(&["set", "ours", "1"]);
    assert_eq!(s.client().ask(&["config", "set", "mirror", &place(&there)]), "OK");
    until("it is refused", || s.info("mirror_state") == "refused");
    s.client().ask(&["flushall"]);
    s.client().ask(&["set", "ours", "2"]);
    assert!(s.info("mirror_last_error").starts_with("2 keys are there that did not come from here"));
    assert_eq!(there.client().ask(&["mget", "theirs", "other", "ours"]), "1 2 (nil)");
    // Whoever says so means it.
    assert_eq!(s.client().ask(&["config", "set", "mirror-overwrite", "yes"]), "OK");
    equal(&s, &there);
    assert_eq!(there.client().ask(&["mget", "theirs", "other", "ours"]), "(nil) (nil) 2");
}
/// A server that lost its data takes it away from nobody, whatever the settings say.
#[test]
fn an_empty_server_empties_no_other() {
    let there = Server::start(&["--threads", "2"]);
    let mut s = Server::start(&["--threads", "2", "--mirror", &place(&there), "--mirror-overwrite", "yes"]);
    s.client().ask(&["eval", EVERY_TYPE, "0"]);
    equal(&s, &there);
    let digest = there.client().ask(&["debug", "digest"]);
    s.crash();
    until("it is refused", || s.info("mirror_state") == "refused");
    assert!(s.info("mirror_last_error").contains("this server is empty"));
    sleep(Duration::from_millis(1500));
    assert_eq!(there.client().ask(&["debug", "digest"]), digest);
}
/// It takes nothing for a long time. What waits for it are the names of keys, and when they are too many, all keys go
/// there again. The same happens when a script writes more than anybody can read behind it.
#[test]
fn a_slow_mirror_costs_little() {
    let (s, there) = pair(&["eval", EVERY_TYPE, "0"], &[]);
    arrived(&s);
    signal(&there, "-STOP");
    let before: u64 = s.info("used_memory").parse().unwrap();
    changes(&s, 20_000, || ());
    for i in 0..10 {
        s.client().ask(&["eval", "for i = 1, 120000 do redis.call('set', ARGV[1] .. i, i) end", "0", &i.to_string()]);
        s.client().ask(&["eval", "for i = 1, 119000 do redis.call('unlink', ARGV[1] .. i) end", "0", &i.to_string()]);
    }
    until("the names are counted", || s.info("mirror_keys_waiting").parse::<u64>().unwrap() > 100);
    let more = s.info("used_memory").parse::<u64>().unwrap().saturating_sub(before);
    assert!(more < 150 << 20, "{more} bytes more");
    signal(&there, "-CONT");
    equal(&s, &there);
    s.client().ask(&["eval", "for i = 1, 300 do redis.call('set', 'long' .. i, string.rep('x', 1048576)) end", "0"]);
    equal(&s, &there);
}
/// It has no room any more. What it refused arrives as soon as there is some.
#[test]
fn a_full_mirror_gets_the_rest_later() {
    let (s, there) = pair(&["eval", EVERY_TYPE, "0"], &[]);
    arrived(&s);
    there.client().ask(&["config", "set", "maxmemory", "1mb"]);
    changes(&s, 3000, || ());
    until("it says why", || s.info("mirror_last_error").contains("OOM"));
    there.client().ask(&["config", "set", "maxmemory", "0"]);
    equal(&s, &there);
}

// ---- a cluster

/// All servers of the cluster together have what the server has.
fn equal_to_all(s: &Server, servers: &[Server]) {
    sleep(Duration::from_millis(150));
    arrived(s);
    // Digests are sums of those of the keys, and of one for the database.
    let one = |s: &Server| {
        let d = digest(s);
        assert!(d.bytes().any(|c| c != b'0'), "a server without keys");
        (0..20).map(|i| u8::from_str_radix(&d[2 * i..2 * i + 2], 16).unwrap()).collect::<Vec<_>>()
    };
    let all = servers.iter().map(one).reduce(|a, b| a.iter().zip(&b).map(|(x, y)| x ^ y).collect()).unwrap();
    if one(s) == all {
        return;
    }
    let mut l = vec![];
    let keys = |s: &Server| s.client().ask(&["keys", "*"]).split(' ').map(String::from).collect::<Vec<_>>();
    let mut seen = HashMap::<String, usize>::new();
    servers.iter().flat_map(|s| keys(s)).for_each(|k| *seen.entry(k).or_default() += 1);
    for k in keys(s) {
        match seen.remove(&k) {
            Some(1) => {}
            n => l.push(format!("{k} is there {} times", n.unwrap_or(0))),
        }
    }
    l.extend(seen.keys().map(|k| format!("{k} is only there")));
    let one = |s: &Server, k: &str| {
        let mut c = s.client();
        [&["debug", "digest-value", k][..], &["type", k], &["pexpiretime", k]].map(|w| c.ask(w))
    };
    for k in keys(s) {
        let l2 = servers.iter().map(|s| one(s, &k)).find(|x| x[1] != "none");
        if l2.as_ref() != Some(&one(s, &k)) {
            l.push(format!("{k} (slot {}): {:?} here, {l2:?} there", slot(k.as_bytes()), one(s, &k)));
        }
    }
    l.truncate(6);
    panic!("not the same: {l:#?}, the log says {}", log(s));
}
/// Slots of the first server go to the last one, some at once and some slowly.
fn slots_move(servers: &[Server], doors: &Doors) {
    let (mut from, to) = (servers[0].client(), servers[2].port.to_string());
    for slot in (0..8000).step_by(5) {
        doors.slots.lock().unwrap().1.insert(slot, 2);
        let l = from.ask(&["cluster", "getkeysinslot", &slot.to_string(), "10000"]);
        for (i, k) in l.split(' ').filter(|k| !k.is_empty()).enumerate() {
            let still = doors.slots.lock().unwrap();
            let a = from.ask(&["migrate", "127.0.0.1", &to, k, "0", "5000"]);
            assert!(matches!(&a[..], "OK" | "NOKEY"), "{a}");
            drop(still);
            if i % 4 == 0 {
                sleep(Duration::from_millis(1));
            }
        }
        let mut x = doors.slots.lock().unwrap();
        x.0[slot as usize] = 2;
        x.1.remove(&slot);
    }
}
fn doors(d: &Doors) -> String {
    format!("{},{}", d.place(0), d.place(1))
}
/// Every key goes to the server that has its slot, also while slots move, and when a server is lost with its last changes.
#[test]
fn a_cluster_gets_every_change() {
    for more in [&[][..], &["--cluster-enabled", "yes"]] {
        let (servers, d) = cluster();
        d.hold.store(false, SeqCst);
        let s = Server::start(&[&["--threads", "2"], more].concat());
        s.client().ask(&["eval", EVERY_TYPE, "0"]);
        assert_eq!(s.client().ask(&["config", "set", "mirror", &doors(&d)]), "OK");
        until("it is refused", || s.info("mirror_state") == "refused");
        assert_eq!(s.client().ask(&["config", "set", "mirror-overwrite", "yes"]), "OK");
        changes_in(&s, true, 6000, || slots_move(&servers, &d));
        equal_to_all(&s, &servers);
        // Its replica takes its place, and lacks something.
        changes_in(&s, true, 6000, || {
            d.gone[0].store(true, SeqCst);
            sleep(Duration::from_millis(300));
            servers[0].client().ask(&["eval", "for i = 1, 500 do redis.call('del', redis.call('randomkey')) end", "0"]);
            d.slots.lock().unwrap().0.iter_mut().filter(|n| **n == 0).for_each(|n| *n = 3);
        });
        equal_to_all(&s, &servers);
        assert_eq!(s.info("mirror_keys_refused"), "0");
    }
}

// ---- after a move

/// The old server has everything that was changed since, and nothing goes there that came from there.
#[test]
fn the_old_server_stays_up_to_date() {
    let old = Server::start(&["--threads", "2"]);
    old.client().ask(&["eval", load::FILL, "0", "0", "150000"]);
    old.client().ask(&["eval", EVERY_TYPE, "0"]);
    let calls = |s: &Server| s.info("total_commands_processed").parse::<u64>().unwrap();
    let new = takes(&old, &["--mirror", &place(&old)]);
    let mut early = false;
    changes(&new, 3000, || {
        sleep(Duration::from_millis(50));
        early = new.info("takeover_state") != "done";
    });
    ended(&new);
    equal(&new, &old);
    let before = calls(&old);
    changes(&new, 3000, || ());
    equal(&new, &old);
    assert!(calls(&old) > before + 3000, "commands go on as they are");
    assert!(early, "all data was there before the first changes");
    assert!(!log(&new).contains("All data goes"), "{}", log(&new));
}
#[test]
fn the_old_cluster_stays_up_to_date() {
    let (servers, d) = cluster();
    d.hold.store(false, SeqCst);
    let new = Server::start(&["--threads", "2", "--cluster-enabled", "yes", "--takeover", &doors(&d), "--mirror", &doors(&d)]);
    changes_in(&new, true, 3000, || ());
    ended(&new);
    equal_to_all(&new, &servers);
    changes_in(&new, true, 6000, || slots_move(&servers, &d));
    equal_to_all(&new, &servers);
    assert!(!log(&new).contains("All data goes"), "{}", log(&new));
}
