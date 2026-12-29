//! A start that serves clients while the data is still in the file.
use super::takeover::{comes, compare, digest};
use super::*;

/// Milliseconds between two parts of the file, for each thread that reads it. Clients do not wait for that.
const SLOW: &[&str] = &["--instant-start-delay", "300000"];

/// One that has saved this much in the databases 0, 3 and 9: keys of every type, large collections, keys that end, and
/// parts of the store where everything was deleted again.
fn filled(args: &[&str]) -> Server {
    let s = Server::start(args);
    let mut c = s.client();
    c.ask(&["function", "load", "#!lua name=lib\nredis.register_function('five', function() return 5 end)"]);
    for db in ["0", "3", "9"] {
        c.ask(&["eval", load::FILL, "0", db, "22000"]);
        c.ask(&["select", db]);
        for i in (0..22000).step_by(3) {
            c.ask(&["del", &format!("k{i}")]);
        }
    }
    c.ask(&["eval", load::LARGE, "0"]);
    for i in 0..60 {
        c.ask(&["set", &format!("big{i}"), &load::noise(20_000 + i * 9_000)]);
    }
    assert_eq!(c.ask(&["save"]), "OK");
    s
}
/// Another server that begins with this file.
fn with_file(from: &Server, args: &[&str]) -> Server {
    let mut s = Server::start(args);
    std::fs::copy(from.dir.join("dump.rdb"), s.dir.join("dump.rdb")).unwrap();
    s.crash();
    s
}
/// The rest of the data comes as fast as it can.
fn hurry(s: &Server) {
    assert_eq!(s.client().ask(&["config", "set", "instant-start-delay", "0"]), "OK");
}
fn whole(s: &Server) {
    hurry(s);
    until("all data is there", || !comes(s));
    // The line comes a moment later.
    until("the log says so", || log(s).contains("DB loaded from disk"));
}
fn log(s: &Server) -> String {
    std::fs::read_to_string(s.dir.join("log")).unwrap()
}

/// Everything can be read and changed at once, and the answers are those of a server that has read the whole file first.
#[test]
fn data_that_is_on_its_way_is_there_for_clients() {
    let saved = filled(&[]);
    // Finish the reference load before the other server starts serving clients from the file.
    let old = with_file(&saved, &["--instant-start", "no"]);
    let new = with_file(&saved, SLOW);
    assert!(comes(&new) && !comes(&old), "{}", log(&new));
    assert_eq!((new.info("loading"), old.info("loading")), ("0".into(), "0".into()));
    let (mut a, mut b) = (new.client(), old.client());
    let mut both = |w: &[&str]| {
        let (x, y) = (a.ask(w), b.ask(w));
        let sorted = |s: &str| {
            let mut l: Vec<String> = s.split(' ').map(|x| x.into()).collect();
            l.sort_unstable();
            l
        };
        assert!(x == y || sorted(&x) == sorted(&y), "{w:?}: {x}, not {y}");
        x
    };
    for db in ["9", "3", "0"] {
        both(&["select", db]);
        assert!(both(&["dbsize"]).parse::<usize>().unwrap() > 14_000);
    }
    both(&["copy", "k10", "k11", "db", "3", "db", "9"]);
    for i in 1..400 {
        let k = format!("k{}", i * 53);
        both(&["pexpiretime", &k]);
        match &both(&["type", &k])[..] {
            "string" => both(&["get", &k]),
            "list" => both(&["lrange", &k, "0", "-1"]),
            "set" => both(&["smembers", &k]),
            "zset" => both(&["zrange", &k, "0", "-1", "withscores"]),
            "hash" => both(&["hgetall", &k]),
            "stream" => both(&["xrange", &k, "-", "+"]),
            _ => both(&["exists", &k]),
        };
    }
    // Keys that nobody has asked for yet, in other databases too.
    both(&["mset", "k10", "1", "new", "2", "k20", "3"]);
    both(&["mget", "k10", "k40", "k50", "k70", "k80", "k100", "k110", "k130", "k140", "k160", "k170", "new", "none"]);
    both(&["incr", "k190"]);
    both(&["append", "k11", "more"]);
    both(&["rename", "k41", "k71"]);
    both(&["copy", "k101", "k101", "db", "3"]);
    both(&["copy", "k131", "k161", "db", "9", "replace"]);
    both(&["move", "k191", "3"]);
    both(&["del", "k221", "k251"]);
    both(&["sort", "k22", "alpha", "store", "sorted"]);
    both(&["sunionstore", "all", "k13", "k23", "k43", "k53"]);
    both(&["lmove", "k32", "k52", "left", "right"]);
    both(&["set", "k281", "x", "nx", "get"]);
    both(&["expire", "k311", "1000"]);
    both(&["persist", "k7"]);
    both(&["watch", "k340"]);
    both(&["multi"]);
    both(&["incr", "k340"]);
    both(&["select", "3"]);
    both(&["incr", "k340"]);
    both(&["del", "k341"]);
    both(&["exec"]);
    both(&["get", "k340"]);
    // The large ones lie in parts of their own.
    both(&["select", "9"]);
    both(&["llen", "list"]);
    both(&["lindex", "list", "20000"]);
    both(&["hget", "hash", "f39999"]);
    both(&["zcard", "zset"]);
    both(&["strlen", "big59"]);
    both(&["getrange", "big41", "1000", "1100"]);
    both(&["rpush", "list", "last"]);
    assert!(comes(&new), "all data was there before the end of this");
    whole(&new);
    both(&["fcall", "five", "0"]);
    assert_eq!(digest(&new), digest(&old));
    for db in ["0", "3", "9"] {
        let count = |s: &Server| {
            let mut c = s.client();
            c.ask(&["select", db]);
            [c.ask(&["dbsize"]), s.info(&format!("db{db}"))]
        };
        assert_eq!(count(&new), count(&old));
    }
}
/// Commands that look at all keys wait until they are there. Others are served meanwhile.
#[test]
fn what_needs_all_data_waits_for_it() {
    let saved = filled(&[]);
    let old = with_file(&saved, &["--instant-start", "no"]);
    let sorted = |a: String| {
        let mut l: Vec<String> = a.split(' ').map(|x| x.into()).collect();
        l.sort_unstable();
        l
    };
    let scan = |s: &Server| {
        let (mut c, mut at, mut all) = (s.client(), String::from("0"), vec![]);
        loop {
            let a = c.ask(&["scan", &at, "count", "1000"]);
            let mut l = a.split(' ');
            at = l.next().unwrap().into();
            all.extend(l.filter(|x| !x.is_empty()).map(|x| x.to_string()));
            if at == "0" {
                all.sort_unstable();
                return all;
            }
        }
    };
    let keys = sorted(old.client().ask(&["keys", "*"]));
    assert_eq!(keys.len(), 14_667);
    let random = "return redis.call('randomkey')";
    let first: [&[&str]; 6] = [
        &["keys", "*"],
        &["scan", "0", "count", "100000"],
        &["eval", "return #redis.call('keys', '*')", "0"],
        &["eval", random, "0"],
        &["sort", "k22", "by", "k*", "get", "#"],
        &["debug", "digest"],
    ];
    for (i, w) in first.iter().enumerate() {
        let new = with_file(&saved, SLOW);
        let mut c = new.client();
        assert!(c.send(w));
        // Whoever asks for a key is served in the meantime.
        let mut d = new.client();
        for k in [10, 20, 40, 50] {
            assert_ne!(d.ask(&["get", &format!("k{k}")]), "(nil)");
        }
        c.0.get_ref().set_read_timeout(Some(Duration::from_millis(100))).unwrap();
        assert!(comes(&new) && c.answer().is_none(), "{w:?} did not wait");
        hurry(&new);
        c.0.get_ref().set_read_timeout(Some(Duration::from_secs(60))).unwrap();
        let a = c.answer().unwrap();
        assert!(!comes(&new));
        match i {
            0 => assert_eq!(sorted(a), keys),
            1 => assert!(a.split(' ').count() == keys.len() + 1),
            2 => assert_eq!(a, keys.len().to_string()),
            3 => assert!(keys.contains(&a), "{a}"),
            4 => assert_eq!(sorted(a), sorted(old.client().ask(w))),
            _ => assert_eq!(a, digest(&old)),
        }
        assert_eq!(scan(&new), scan(&old));
    }
    // What empties a database, and what puts another one in its place.
    let new = with_file(&saved, &["--instant-start-delay", "20000"]);
    let (mut a, mut b) = (new.client(), old.client());
    for w in [&["swapdb", "0", "3"][..], &["select", "9"], &["flushdb"], &["set", "k10", "x"], &["dbsize"]] {
        assert_eq!(a.ask(w), b.ask(w), "{w:?}");
    }
    assert_eq!(digest(&new), digest(&old));
}
/// A save that is asked for in the middle has all data and all changes. Ending the server saves too, if there is news.
#[test]
fn the_end_in_the_middle_of_the_start_loses_nothing() {
    let saved = filled(&[]);
    let mut s = with_file(&saved, SLOW);
    let mut c = s.client();
    let (file, file_of) = (s.dir.join("dump.rdb"), |s: &Server| std::fs::read(s.dir.join("dump.rdb")).unwrap());
    let end = |s: &mut Server, how: &[&str]| {
        assert!(comes(s));
        s.client().try_ask(how);
        let r = s.p.wait().unwrap().code();
        assert_eq!(r, Some(0), "{}", log(s));
    };
    let again = |s: &mut Server| {
        s.p = Server::run(&s.dir, &s.args);
        assert!(s.answers());
    };
    // Nothing changed, so the file stays as it is. That takes no time.
    assert_eq!(c.ask(&["config", "set", "save", "3600 1"]), "OK");
    let before = std::fs::metadata(&file).unwrap().modified().unwrap();
    end(&mut s, &["shutdown"]);
    assert_eq!(std::fs::metadata(&file).unwrap().modified().unwrap(), before);
    assert!(file_of(&s) == file_of(&saved));
    assert!(!log(&s).contains("DB loaded from disk"));
    // Without a save, changes are lost as always.
    again(&mut s);
    assert_eq!(s.client().ask(&["set", "gone", "1"]), "OK");
    end(&mut s, &["shutdown", "nosave"]);
    assert!(file_of(&s) == file_of(&saved));
    // With changes everything is loaded first.
    again(&mut s);
    let mut c = s.client();
    assert_eq!(c.ask(&["exists", "gone"]), "0");
    assert_eq!(c.ask(&["config", "set", "save", "3600 1"]), "OK");
    assert_eq!(c.ask(&["mset", "k1", "changed", "new", "1"]), "OK");
    assert_eq!(c.ask(&["del", "k2"]), "1");
    assert!(comes(&s));
    let mut d = s.client();
    assert!(d.send(&["shutdown"]));
    until("it hurries", || {
        s.client().try_ask(&["config", "set", "instant-start-delay", "0"]).is_none_or(|a| a == "OK")
    });
    assert_eq!(s.p.wait().unwrap().code(), Some(0), "{}", log(&s));
    again(&mut s);
    // The same changes on one that had everything.
    let old = with_file(&saved, &["--instant-start", "no"]);
    let mut b = old.client();
    b.ask(&["mset", "k1", "changed", "new", "1"]);
    b.ask(&["del", "k2"]);
    assert_eq!(s.client().ask(&["mget", "k1", "k2", "new"]), "changed (nil) 1");
    // A save in the background while data still comes.
    assert!(comes(&s));
    let mut c = s.client();
    assert_eq!(c.ask(&["bgsave"]), "Background saving started");
    c.ask(&["set", "later", "1"]);
    b.ask(&["set", "later", "1"]);
    assert_eq!((s.info("rdb_bgsave_in_progress"), comes(&s)), ("1".into(), true));
    hurry(&s);
    until("the save is done", || s.info("rdb_bgsave_in_progress") == "0");
    assert_eq!((s.info("rdb_last_bgsave_status"), s.info("rdb_changes_since_last_save")), ("ok".into(), "0".into()));
    s.crash();
    whole(&s);
    assert_eq!(digest(&s), digest(&old));
}
/// Clients that ask for the same things at the same time, large ones and small ones, some of whom leave while they wait.
#[test]
fn many_clients_and_the_data_that_comes() {
    let saved = filled(&[]);
    let old = with_file(&saved, &["--instant-start", "no"]);
    let sums: Vec<String> = {
        let mut c = old.client();
        c.ask(&["select", "9"]);
        (0..60).map(|i| c.ask(&["get", &format!("big{i}")])).collect()
    };
    for round in 0..6 {
        // Nothing of the file may be in memory, in every second round.
        let args: &[&str] = if round < 4 { &[] } else { &["--instant-start-delay", "3000"] };
        let mut s = Server::start(args);
        std::fs::copy(saved.dir.join("dump.rdb"), s.dir.join("dump.rdb")).unwrap();
        s.p.kill().unwrap();
        s.p.wait().unwrap();
        if round % 2 == 0 {
            let f = format!("if={}", s.dir.join("dump.rdb").display());
            assert!(Command::new("sync").status().unwrap().success());
            let out = Command::new("dd").args([&f[..], "iflag=nocache", "count=0"]).output().unwrap();
            assert!(out.status.success());
        }
        s.p = Server::run(&s.dir, &s.args);
        assert!(s.answers());
        let at = AtomicUsize::new(round * 7);
        let ask = |i: usize, c: &mut Client| {
            let n = at.fetch_add(1, Relaxed);
            let big = n * 37 % 60;
            if i < 4 {
                c.ask(&["select", "9"]);
                assert!(c.ask(&["get", &format!("big{big}")]) == sums[big], "big{big} is another one");
            } else if i < 6 {
                c.ask(&["select", "0"]);
                let l: Vec<String> = (0..40).map(|j| format!("k{}", (n * 41 + j * 13) % 2200 * 10)).collect();
                let l: Vec<&str> = [&["mget"][..], &l.iter().map(|x| &x[..]).collect::<Vec<_>>()].concat();
                for (k, v) in l[1..].iter().zip(c.ask(&l).split(' ')) {
                    let i = k[1..].parse::<usize>().unwrap();
                    let want = if i % 3 == 0 { "(nil)".into() } else { (i * 7).to_string() };
                    assert_eq!(v, want, "{k}");
                }
            } else {
                // They do not stay for the answer.
                let mut c = s.client();
                c.ask(&["select", "9"]);
                c.send(&["mget", "big1", "big3", &format!("big{big}"), "list"]);
            }
        };
        meanwhile(&s, ask, || until("all data is there", || !comes(&s)));
        assert_eq!(digest(&s), digest(&old), "round {round}");
        assert_eq!(s.info("db0"), old.info("db0"));
    }
}
/// Random commands to one that loads and one that has loaded.
#[test]
fn random_commands_while_the_data_comes() {
    let saved = filled(&["--threads", "2"]);
    let (new, old) = (
        with_file(&saved, &["--threads", "2", "--instant-start-delay", "50000"]),
        with_file(&saved, &["--instant-start", "no"]),
    );
    let early = compare(&new, &old, "3", 1500, || ());
    whole(&new);
    assert_eq!(digest(&new), digest(&old));
    eprintln!("{early} commands before the end");
}
/// A store with fewer parts than the one that wrote the file, and the way back. Keys whose time is over do not come.
#[test]
fn the_file_of_a_larger_or_smaller_server() {
    let saved = filled(&[]);
    let old = with_file(&saved, &["--instant-start", "no"]);
    let (mut a, mut b) = (saved.client(), old.client());
    for i in (1..3000).step_by(4) {
        let k = format!("k{i}");
        assert_eq!(a.ask(&["pexpire", &k, "700"]), b.ask(&["pexpire", &k, "700"]));
    }
    assert_eq!(a.ask(&["save"]), "OK");
    sleep(Duration::from_millis(900));
    let small = with_file(&saved, &["--maxmemory", "120mb"]);
    whole(&small);
    assert_eq!(digest(&small), digest(&old));
    assert_ne!(small.info("rdb_last_load_keys_expired"), "0");
    assert_eq!(small.client().ask(&["save"]), "OK");
    let large = with_file(&small, SLOW);
    assert!(comes(&large));
    assert_eq!(large.client().ask(&["dbsize"]), old.client().ask(&["dbsize"]));
    whole(&large);
    assert_eq!(digest(&large), digest(&old));
    // A server with fewer databases cannot take it, in no way.
    let count = small.info("db9");
    assert!(count.starts_with("keys="));
}
/// A part of the file is damaged: the server ends when it finds out. The next start reads the whole file before it lets
/// anybody in, and says what is wrong.
#[test]
fn a_damaged_part_is_found() {
    let saved = filled(&[]);
    let mut s = Server::start(&[]);
    let mut b = std::fs::read(saved.dir.join("dump.rdb")).unwrap();
    let at = b.len() / 2;
    b[at] ^= 1;
    std::fs::write(s.dir.join("dump.rdb"), &b).unwrap();
    s.p.kill().unwrap();
    s.p.wait().unwrap();
    for (n, words) in ["is damaged at offset", "Terminating server after rdb file reading failure"].iter().enumerate() {
        s.p = Server::run(&s.dir, &s.args);
        assert_eq!(s.p.wait().unwrap().code(), Some(1));
        let log = log(&s);
        assert!(log.contains(words), "start {n}: {log}");
        assert_eq!(log.matches("Instant start").count(), 1);
    }
    // The map is damaged: it is no map then, and the file is read in the old way.
    let mut b = std::fs::read(saved.dir.join("dump.rdb")).unwrap();
    let at = b.windows(10).rposition(|w| w == b"densor-map").unwrap() + 40;
    b[at] ^= 1;
    let good = Server::start(&["--rdbchecksum", "no"]);
    std::fs::write(good.dir.join("dump.rdb"), &b).unwrap();
    let mut good = good;
    good.crash();
    assert!(!log(&good).contains("Instant start"));
    assert_eq!(digest(&good), digest(&saved));
}
/// A replica gets its copy when everything is there, and a client that speaks the protocol of Memcached waits like others.
#[test]
fn replicas_and_other_protocols_during_the_start() {
    let saved = filled(&[]);
    let [port] = http::free_ports::<1>();
    let new = with_file(&saved, &["--instant-start-delay", "300000", "--memcached-port", &port]);
    let text = memcached::talk(&port, &["set mc 0 0 2\r\nhi\r\nget k10 mc k20\r\n"]);
    assert!(
        text.contains("STORED") && text.contains("VALUE k10 0 2\r\n70\r\n") && text.contains("VALUE k20 0 3\r\n140"),
        "{text}"
    );
    let r = Server::start(&["--replicaof", &format!("127.0.0.1 {}", new.port), "--repl-diskless-sync-delay", "0"]);
    sleep(Duration::from_millis(300));
    assert!(comes(&new));
    assert_eq!(r.info("master_link_status"), "down");
    whole(&new);
    until("the replica has its copy", || r.info("master_link_status") == "up");
    same(&new, &r);
}
