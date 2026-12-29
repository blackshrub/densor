//! Another server that gets every change, as the servers do that the data came from.
use super::http::{free_ports, get};
use super::memcached::talk;
use super::takeover::{Doors, cluster, digest, ended, raw, takes};
use super::*;
use densor_store::db::slot;
use std::collections::BTreeSet;
use std::net::TcpListener;

/// It has everything, and nothing is on its way.
pub fn arrived(s: &Server) {
    let state = || (s.info("mirror_state"), s.info("mirror_keys_waiting"), s.info("mirror_last_error"));
    let start = Instant::now();
    while !matches!(state(), (a, b, _) if ["following", "handed-back"].contains(&&a[..]) && b == "0") {
        assert!(start.elapsed() < Duration::from_secs(30), "{:?}", state());
        sleep(Duration::from_millis(5));
    }
}
/// The same data is on both sides, as soon as nobody changes anything.
pub fn equal(s: &Server, there: &Server) {
    // Some keys may still go by themselves, at a time that differs a little.
    sleep(Duration::from_millis(150));
    arrived(s);
    let same = || digest(s) == digest(there);
    if same() {
        return;
    }
    let l = differences(s, there);
    assert!(l.is_empty(), "not the same: {}, the log says {}", l.join(""), log(s));
    // The digest counts a key whose time is over until it is removed.
    until("both sides removed what is over", same);
}
pub fn log(s: &Server) -> String {
    let l = std::fs::read_to_string(s.dir.join("log")).unwrap();
    let ours = ["irror", "data", "left it", "has everything", "does not lead the group any more"];
    l.lines().filter(|l| ours.iter().any(|w| l.contains(w))).collect::<Vec<_>>().join("\n")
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
                let all = |c: &mut Client| {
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
pub fn place(s: &Server) -> String {
    format!("127.0.0.1:{}", s.port)
}

/// Clients that change keys of all types in every way, each in keys of its own and some in keys of all.
fn changes(s: &Server, steps: usize, f: impl FnOnce()) {
    changes_in(s, false, steps, f);
}
/// `one`: all in the first database, and some of them in the same slot of a cluster.
fn changes_in(s: &Server, one: bool, steps: usize, f: impl FnOnce()) {
    scope(|t| {
        for n in 0..4 {
            let mut c = s.client();
            c.ask(&["select", base(n, one)]);
            t.spawn(move || {
                work(n, one, steps, |l| {
                    l.iter().for_each(|w| _ = c.ask(w));
                    true
                })
            });
        }
        f();
    });
}
/// The database that such a client works in.
pub fn base(n: usize, one: bool) -> &'static str {
    ["0", "0", "3", "0"][n % 4 * !one as usize]
}
/// What one of them does: commands that belong together, one after the other, until that was enough.
pub fn work(n: usize, one: bool, steps: usize, mut ask: impl FnMut(&[&[&str]]) -> bool) {
    let mut seed = n as u64 + 77;
    let mut below = |m: u64| {
        seed ^= seed << 13;
        seed ^= seed >> 7;
        seed ^= seed << 17;
        seed % m
    };
    for i in 0..steps {
        let mut key = |t: &str| match one {
            true => format!("{t}{}{{{}}}", below(12), below(5)),
            false => format!("{t}{}", below(60)),
        };
        let l: [String; 14] =
            std::array::from_fn(|i| key(["s", "s", "l", "l", "h", "h", "S", "S", "z", "z", "x", "n", "any", "any"][i]));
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
        let more = match w.is_empty() {
            true => ask(&[&["multi"], &["incr", n1], &["set", s2, v], &["lpush", l2, v], &["exec"]]),
            false => ask(&[&w]),
        };
        if !more {
            return;
        }
    }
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
    assert!(cuts > 1, "{cuts} connections cut");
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
/// What a server knows of a stream and its readers, without the times.
fn readers(s: &Server, key: &str) -> [String; 3] {
    let mut c = s.client();
    let [waits, groups, about] =
        [&["xpending", key, "all", "-", "+", "20"][..], &["xinfo", "groups", key], &["xinfo", "stream", key]]
            .map(|x| c.ask(x));
    let waits: Vec<&str> = waits.split(' ').collect();
    let waits = waits.chunks(4).map(|x| [x[0], x[1], x[3]].join(" ")).collect::<Vec<_>>().join(", ");
    [waits, groups, about[about.find("last-generated-id").unwrap()..].into()]
}
/// Entries that are gone while a reader still has to confirm them stay noted for it: there, and in a log of commands.
#[test]
fn readers_keep_what_they_have_to_confirm() {
    let there = Server::start(&["--threads", "2"]);
    let mut s = Server::start(&["--threads", "2", "--appendonly", "yes", "--aof-use-rdb-preamble", "no"]);
    let mut c = s.client();
    for key in ["some", "cut", "deleted"] {
        (1..10).for_each(|i| _ = c.ask(&["xadd", key, &format!("{i}-1"), "f", "v"]));
        c.ask(&["xgroup", "create", key, "all", "0"]);
        c.ask(&["xreadgroup", "group", "all", "one", "count", "4", "streams", key, ">"]);
    }
    c.ask(&["xdel", "some", "3-1"]);
    c.ask(&["xtrim", "some", "maxlen", "7"]);
    c.ask(&["xtrim", "cut", "maxlen", "0"]);
    (1..10).for_each(|i| _ = c.ask(&["xdel", "deleted", &format!("{i}-1")]));
    let all = |s: &Server| ["some", "cut", "deleted"].map(|k| readers(s, k));
    let has = all(&s);
    assert_eq!(has[0][0], "1-1 one 1, 2-1 one 1, 3-1 one 1, 4-1 one 1");
    assert_eq!(c.ask(&["config", "set", "mirror", &place(&there)]), "OK");
    equal(&s, &there);
    assert_eq!(all(&there), has);
    assert_eq!(c.ask(&["config", "set", "mirror", ""]), "OK");
    c.ask(&["bgrewriteaof"]);
    until("the log is new", || s.info("aof_rewrite_in_progress") == "0" && s.info("aof_rewrite_scheduled") == "0");
    drop(c);
    s.crash();
    assert_eq!(all(&s), has);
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
/// A server that does not tell that it has keys, as Kvrocks does. It listens at this address.
fn silent(there: &Server) -> String {
    let (l, socket) = (TcpListener::bind("127.0.0.1:0").unwrap(), there.dir.join("socket"));
    let place = l.local_addr().unwrap().to_string();
    std::thread::spawn(move || {
        for c in l.incoming() {
            let (mut c, mut back) = (BufReader::new(c.unwrap()), BufReader::new(UnixStream::connect(&socket).unwrap()));
            std::thread::spawn(move || {
                loop {
                    let (mut l, mut o) = (vec![], vec![]);
                    if raw(&mut c, &mut l).is_none()
                        || back.get_mut().write_all(&l).is_err()
                        || raw(&mut back, &mut o).is_none()
                    {
                        return;
                    }
                    // The answer keeps its length.
                    while let Some(at) = o.windows(9).position(|w| w == b"db0:keys=") {
                        o[at] = b'#';
                    }
                    if c.get_mut().write_all(&o).is_err() {
                        return;
                    }
                }
            });
        }
    });
    place
}
/// What is there stays, also when somebody allowed to overwrite it before it went back.
#[test]
fn data_that_nobody_told_of_stays() {
    let (s, there) = (Server::start(&["--threads", "2"]), Server::start(&["--threads", "2"]));
    there.client().ask(&["mset", "theirs", "1", "ours", "0"]);
    s.client().ask(&["set", "ours", "1"]);
    let place = silent(&there);
    assert_eq!(s.client().ask(&["config", "set", "mirror", &place]), "OK");
    let refused = || {
        until("it is refused", || s.info("mirror_state") == "refused");
        assert!(s.info("mirror_last_error").starts_with("at least one key is there that did not come from here"));
        sleep(Duration::from_millis(300));
    };
    refused();
    assert_eq!(there.client().ask(&["mget", "theirs", "ours"]), "1 0");
    assert_eq!(s.client().ask(&["config", "set", "mirror-overwrite", "yes"]), "OK");
    equal(&s, &there);
    let port = place.rsplit(':').next().unwrap().parse().unwrap();
    assert_eq!(give_back(&s, port, &[]), "OK");
    is_back(&s);
    there.client().ask(&["mset", "ours", "2", "newer", "3"]);
    assert_eq!(s.client().ask(&["replicaof", "no", "one"]), "OK");
    refused();
    assert_eq!(there.client().ask(&["mget", "ours", "newer"]), "2 3");
    assert_eq!(s.client().ask(&["config", "get", "mirror-overwrite"]), "mirror-overwrite no");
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
pub fn equal_to_all(s: &Server, servers: &[Server]) {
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
    // One that gave its data back would not tell.
    s.client().ask(&["replicaof", "no", "one"]);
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
pub fn slots_move(servers: &[Server], doors: &Doors) {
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
pub fn doors(d: &Doors) -> String {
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

/// A one-key move can finish before the mirror thread starts reading the changes.
#[test]
fn a_small_move_keeps_its_source_only_for_the_first_reader() {
    let old = Server::start(&["--threads", "2"]);
    let mut c = old.client();
    let at = place(&old);
    for startup in [true, false] {
        assert_eq!(c.ask(&["set", "counter", "1"]), "OK");
        let options = ["--mirror", at.as_str()];
        let new = takes(&old, if startup { &options } else { &[] });
        ended(&new);
        assert_eq!(new.client().ask(&["incr", "counter"]), "2");
        if startup {
            until("the source sees the increment", || c.ask(&["get", "counter"]) == "2");
            assert!(!log(&new).contains("All data goes"), "{}", log(&new));
        } else {
            assert_eq!(c.ask(&["set", "counter", "3"]), "OK");
            assert_eq!(new.client().ask(&["config", "set", "mirror", &at]), "OK");
            until("a later mirror cannot assume the source is unchanged", || new.info("mirror_state") == "refused");
            assert_eq!(c.ask(&["get", "counter"]), "3");
        }
    }
}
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
    let new = Server::start(&[
        "--threads",
        "2",
        "--cluster-enabled",
        "yes",
        "--takeover",
        &doors(&d),
        "--mirror",
        &doors(&d),
    ]);
    changes_in(&new, true, 3000, || ());
    ended(&new);
    equal_to_all(&new, &servers);
    changes_in(&new, true, 6000, || slots_move(&servers, &d));
    equal_to_all(&new, &servers);
    assert!(!log(&new).contains("All data goes"), "{}", log(&new));
}

// ---- the way back

/// Ends a server, in order or in the middle of everything, does something, and starts it again.
pub fn again(s: &mut Server, in_order: bool, meanwhile: impl FnOnce()) {
    if in_order {
        s.client().try_ask(&["shutdown", "save"]);
    } else {
        s.p.kill().unwrap();
    }
    s.p.wait().unwrap();
    meanwhile();
    s.p = Server::run(&s.dir, &s.args);
    until("it is back", || UnixStream::connect(s.socket()).is_ok() && s.info("loading") == "0");
}
pub fn give_back(s: &Server, port: u16, more: &[&str]) -> String {
    s.client().ask(&[&["failover", "to", "127.0.0.1", &port.to_string()], more].concat())
}
pub fn is_back(s: &Server) {
    until("the data is back", || s.info("mirror_state") == "handed-back");
}
pub const AWAY: &str = "READONLY This server gave its data back to";
/// One command gives the data back. No change that was confirmed is lost, and nobody gets old data here.
#[test]
fn one_command_gives_the_data_back() {
    let there = Server::start(&["--threads", "2"]);
    let [http, cache] = free_ports();
    let mut s = Server::start(&[
        "--threads",
        "2",
        "--mirror",
        &place(&there),
        "--http-port",
        &http,
        "--memcached-port",
        &cache,
    ]);
    s.client().ask(&["eval", EVERY_TYPE, "0"]);
    let mut listens = s.client();
    listens.ask(&["subscribe", "news"]);
    let mut waits = s.client();
    waits.send(&["blpop", "nothing", "0"]);
    let last: [AtomicU64; 8] = Default::default();
    let refused: [AtomicBool; 8] = Default::default();
    let count = |i: usize, c: &mut Client| {
        let a = c.ask(&["incr", &format!("count:{i}")]);
        match a.parse() {
            Ok(n) => last[i].store(n, SeqCst),
            Err(_) => {
                assert!(a.starts_with(AWAY), "{a}");
                refused[i].store(true, SeqCst);
            }
        }
    };
    arrived(&s);
    let numbers = get(&http, "/metrics", "").2;
    for l in ["densor_mirror_following 1", "densor_mirror_keys_waiting 0", "densor_mirror_keys_refused 0"] {
        assert!(numbers.lines().any(|x| x == l), "{l}");
    }
    meanwhile(&s, count, || {
        sleep(Duration::from_millis(100));
        until("all writers have confirmed changes", || last.iter().all(|n| n.load(SeqCst) > 10));
        assert_eq!(give_back(&s, there.port, &["timeout", "10000"]), "OK");
        is_back(&s);
        sleep(Duration::from_millis(50));
        until("the old server refuses every writer", || refused.iter().all(|r| r.load(SeqCst)));
    });
    for (i, n) in last.iter().enumerate() {
        let n = n.load(SeqCst);
        assert!(n > 10);
        assert_eq!(there.client().ask(&["get", &format!("count:{i}")]), n.to_string());
    }
    assert_eq!(digest(&s), digest(&there));
    assert_eq!(listens.answer(), None);
    assert!(waits.answer().unwrap().starts_with("UNBLOCKED"));
    for start in [false, true] {
        if start {
            again(&mut s, true, || ());
        }
        let mut c = s.client();
        for l in
            [&["get", "count:0"][..], &["set", "a", "b"], &["ping"], &["publish", "news", "x"], &["subscribe", "news"]]
        {
            let a = c.ask(l);
            assert!(a.starts_with(AWAY), "{l:?}: {a}");
        }
        for l in [&["multi"][..], &["config", "get", "mirror"], &["echo", "x"]] {
            let a = c.ask(l);
            assert!(!a.starts_with(AWAY), "{l:?}: {a}");
        }
        assert!(give_back(&s, there.port, &[]).contains("already"));
        assert_eq!(s.info("mirror_state"), "handed-back");
        assert!(talk(&cache, &["get a\r\n"]).starts_with("SERVER_ERROR This server gave its data back"));
        let (code, _, text) = get(&http, "/ready", "");
        assert_eq!((code, text.trim()), (503, "handed-back"));
        assert!(get(&http, "/metrics", "").2.contains("\ndensor_mirror_following 0\n"));
    }
    assert_eq!(s.client().ask(&["replicaof", "no", "one"]), "OK");
    assert_eq!(s.client().ask(&["get", "count:0"]), last[0].load(SeqCst).to_string());
    again(&mut s, true, || ());
    assert_eq!(s.client().ask(&["ping"]), "PONG");
    assert_eq!(get(&http, "/ready", "").0, 200);
}
/// Clients of a cluster hear where to go, for each key and for all of them.
#[test]
fn clients_of_a_cluster_find_the_way_back() {
    let (servers, d) = cluster();
    d.hold.store(false, SeqCst);
    let args = ["--threads", "2", "--cluster-enabled", "yes", "--mirror-overwrite", "yes", "--mirror", &doors(&d)];
    let mut s = Server::start(&args);
    s.client().ask(&["eval", EVERY_TYPE, "0"]);
    changes_in(&s, true, 2000, || slots_move(&servers, &d));
    arrived(&s);
    let port = d.place(1).rsplit_once(':').unwrap().1.parse().unwrap();
    assert_eq!(give_back(&s, port, &[]), "OK");
    is_back(&s);
    equal_to_all(&s, &servers);
    let has: Vec<String> = d.slots.lock().unwrap().0.iter().map(|n| d.place(*n)).collect();
    for start in [false, true] {
        if start {
            again(&mut s, true, || ());
        }
        let mut c = s.client();
        for i in 0..200 {
            let k = format!("k{i}");
            let n = slot(k.as_bytes());
            let to = format!("MOVED {n} {}", has[n as usize]);
            assert_eq!(c.ask(&["get", &k]), to);
            assert_eq!([c.ask(&["multi"]), c.ask(&["set", &k, "x"])], ["OK", &to]);
            assert_eq!(c.ask(&["exec"]), "EXECABORT Transaction discarded because of previous errors.");
        }
        let all: BTreeSet<&String> = has.iter().collect();
        let (nodes, slots, shards) =
            (c.ask(&["cluster", "nodes"]), c.ask(&["cluster", "slots"]), c.ask(&["cluster", "shards"]));
        for at in all {
            let port = at.rsplit_once(':').unwrap().1;
            assert!(nodes.contains(&format!(" {at}@")) && slots.contains(port) && shards.contains(port), "{nodes}");
        }
        assert_eq!(nodes.lines().filter(|l| l.contains("myself,master - 0 0 ") && l.ends_with("connected")).count(), 1);
    }
}
/// When the data cannot go back, everything goes on here.
#[test]
fn without_the_other_server_nothing_goes_back() {
    let there = Server::start(&["--threads", "1", "--databases", "2"]);
    let s = Server::start(&["--threads", "2", "--mirror", &place(&there)]);
    s.client().ask(&["set", "a", "1"]);
    arrived(&s);
    assert!(give_back(&s, 1, &[]).starts_with("ERR FAILOVER requires connected replicas"));
    signal(&there, "-STOP");
    // It stops when the time is over, when somebody says so, and when nothing arrives any more.
    for (n, more, abort, least) in
        [(2, &["timeout", "300"][..], false, 150), (4, &[], true, 150), (6, &[], false, 4000)]
    {
        assert_eq!(s.client().ask(&["incr", "a"]), n.to_string());
        assert_eq!(give_back(&s, there.port, more), "OK");
        assert_eq!(s.client().ask(&["get", "a"]), n.to_string());
        let start = Instant::now();
        if abort {
            sleep(Duration::from_millis(200));
            assert_eq!(s.client().ask(&["failover", "abort"]), "OK");
        }
        assert_eq!(s.client().ask(&["incr", "a"]), (n + 1).to_string());
        let took = start.elapsed();
        assert!(took > Duration::from_millis(least) && took < Duration::from_millis(least + 6000), "{took:?}");
    }
    signal(&there, "-CONT");
    arrived(&s);
    assert_eq!(there.client().ask(&["get", "a"]), "7");
    // One key has no place there.
    let mut c = s.client();
    c.ask(&["select", "3"]);
    c.ask(&["set", "b", "1"]);
    until("it is refused", || s.info("mirror_keys_refused") == "1");
    let a = give_back(&s, there.port, &[]);
    assert!(a.starts_with("ERR The mirror refused 1 keys (") && a.contains("2 databases only"), "{a}");
    assert_eq!(give_back(&s, there.port, &["force"]), "OK");
    is_back(&s);
}
/// Much is still on its way to the old server, so everybody writes on until it has most of that.
#[test]
fn nobody_waits_for_what_was_left_behind() {
    let there = Server::start(&["--threads", "1"]);
    let s = Server::start(&["--threads", "2", "--mirror", &place(&there)]);
    let mut c = s.client();
    c.ask(&["set", "n", "0"]);
    arrived(&s);
    signal(&there, "-STOP");
    let large = "x".repeat(100_000);
    (0..300).for_each(|i| drop(c.ask(&["set", &format!("k{i}"), &large])));
    assert_eq!(give_back(&s, there.port, &["timeout", "20000"]), "OK");
    let start = Instant::now();
    (0..100).for_each(|_| drop(c.ask(&["incr", "n"])));
    assert!(start.elapsed() < Duration::from_secs(5), "{:?}", start.elapsed());
    assert_eq!(s.info("master_failover_state"), "waiting-for-sync");
    signal(&there, "-CONT");
    is_back(&s);
    assert_eq!([there.client().ask(&["get", "n"]), there.client().ask(&["dbsize"])], ["100", "301"]);
}
/// The data goes back only to a server that takes writes.
#[test]
fn a_server_that_takes_no_writes_gets_nothing_back() {
    let there = Server::start(&["--threads", "1"]);
    let s = Server::start(&["--threads", "2", "--mirror", &place(&there)]);
    s.client().ask(&["set", "a", "1"]);
    arrived(&s);
    // Somebody made it a replica, and nothing changed since then that would tell.
    there.client().ask(&["replicaof", "127.0.0.1", "1"]);
    assert_eq!(give_back(&s, there.port, &["timeout", "700"]), "OK");
    assert_eq!(s.client().ask(&["incr", "a"]), "2");
    let why = s.info("mirror_last_error");
    assert!(why.contains("READONLY"), "{why}");
    there.client().ask(&["replicaof", "no", "one"]);
    assert_eq!(give_back(&s, there.port, &[]), "OK");
    is_back(&s);
    assert_eq!(there.client().ask(&["get", "a"]), "2");
}
/// What is known of the servers there counts for the setting of now, and since the data came here last.
#[test]
fn an_old_state_gives_nothing_back() {
    let one = || Server::start(&["--threads", "1"]);
    let (s, a, b) = (Server::start(&["--threads", "2"]), one(), one());
    let mut c = s.client();
    c.ask(&["debug", "populate", "20000"]);
    let at_once = |c: &mut Client, first: &[&str], there: &Server| {
        assert!(c.send(first) && c.send(&["failover", "to", "127.0.0.1", &there.port.to_string()]));
        assert_eq!(c.answer().unwrap(), "OK");
        let a = c.answer().unwrap();
        assert!(a.starts_with("ERR The mirror does not have all data"), "{a}");
    };
    for there in [&a, &b] {
        at_once(&mut c, &["config", "set", "mirror", &place(there)], there);
        arrived(&s);
    }
    c.ask(&["config", "set", "mirror", "", "mirror-overwrite", "yes"]);
    sleep(Duration::from_millis(200));
    c.ask(&["set", "new", "1"]);
    at_once(&mut c, &["config", "set", "mirror", &place(&b)], &b);
    equal(&s, &b);
    assert_eq!(give_back(&s, b.port, &[]), "OK");
    is_back(&s);
    at_once(&mut c, &["replicaof", "no", "one"], &b);
}
/// What happens here before the server there was found again is not forgotten.
#[test]
fn a_restart_can_begin_with_an_emptied_database() {
    for what in [&["flushall"][..], &["flushdb"], &["swapdb", "0", "3"]] {
        let there = Server::start(&["--threads", "2"]);
        let mut s = Server::start(&["--threads", "2", "--mirror", &place(&there)]);
        s.client().ask(&["eval", EVERY_TYPE, "0"]);
        equal(&s, &there);
        again(&mut s, true, || signal(&there, "-STOP"));
        assert_eq!(s.client().ask(what), "OK");
        s.client().ask(&["set", "new", "1"]);
        signal(&there, "-CONT");
        equal(&s, &there);
        assert!(log(&s).contains("is as this server left it"), "{}", log(&s));
    }
}
/// After an end in order only new changes go there, unless somebody else wrote something. After a crash nobody knows what
/// is right, so nothing goes there until somebody says it.
#[test]
fn a_restart_goes_on_or_asks() {
    for more in [&[][..], &["--appendonly", "yes"]] {
        let there = Server::start(&["--threads", "2"]);
        let mut s = Server::start(&[&["--threads", "2", "--mirror", &place(&there)], more].concat());
        s.client().ask(&["eval", EVERY_TYPE, "0"]);
        equal(&s, &there);
        for _ in 0..2 {
            again(&mut s, true, || ());
            changes(&s, 500, || ());
            equal(&s, &there);
        }
        let l = log(&s);
        assert!(!l.contains("needs all data") && l.matches("is as this server left it").count() == 2, "{l}");
        for in_order in [true, false] {
            again(&mut s, in_order, || {
                if in_order {
                    there.client().ask(&["set", "foreign", "1"]);
                }
            });
            until("it is refused", || s.info("mirror_state") == "refused");
            s.client().ask(&["set", "mine", "1"]);
            sleep(Duration::from_millis(50));
            assert_eq!(there.client().ask(&["exists", "mine"]), "0");
            assert_eq!(s.client().ask(&["config", "set", "mirror-overwrite", "yes"]), "OK");
            equal(&s, &there);
            s.client().ask(&["del", "mine"]);
            equal(&s, &there);
        }
    }
}
