//! A group that keeps another server up to date, also when its leader changes.
use super::group::{Three, group};
use super::http::free_ports;
use super::mirror::{
    AWAY, again, arrived, base, doors, equal, equal_to_all, give_back, is_back, log, place, slots_move, work,
};
use super::takeover::cluster;
use super::*;
use std::path::Path;

/// A connection to the leader, if one of them leads.
fn leading(sockets: &[PathBuf]) -> Option<Client> {
    let to = |p: &Path| {
        let c = UnixStream::connect(p).ok()?;
        // One that stands still answers nothing.
        c.set_read_timeout(Some(Duration::from_secs(1))).unwrap();
        let mut c = Client(BufReader::new(c));
        c.try_ask(&["role"])?.starts_with("master").then_some(c)
    };
    sockets.iter().find_map(|p| to(p))
}
/// Clients that change everything at whoever leads, while something happens to the group.
fn changes<R>(g: &mut Three, one: bool, f: impl FnOnce(&mut Three) -> R) -> R {
    let sockets: Vec<PathBuf> = g.0.iter().map(Server::socket).collect();
    let stop = AtomicBool::new(false);
    scope(|t| {
        for n in 0..4 {
            let (sockets, stop) = (&sockets, &stop);
            t.spawn(move || {
                let mut had: Option<Client> = None;
                work(n, one, usize::MAX, |l| {
                    while had.is_none() && !stop.load(Relaxed) {
                        had = leading(sockets);
                        if let Some(c) = &mut had {
                            let _ = c.try_ask(&["select", base(n, one)]);
                        } else {
                            sleep(Duration::from_millis(1));
                        }
                    }
                    let Some(c) = &mut had else { return false };
                    // What became of the last request on a connection that broke is not known.
                    let no = ["READONLY", "MOVED", "CLUSTERDOWN", "MASTERDOWN"];
                    let good = |a: Option<String>| a.is_some_and(|a| !no.iter().any(|w| a.starts_with(w)));
                    if !l.iter().all(|w| good(c.try_ask(w))) {
                        had = None;
                    }
                    !stop.load(Relaxed)
                });
            });
        }
        let r = catch_unwind(AssertUnwindSafe(|| f(g)));
        stop.store(true, Relaxed);
        r.unwrap_or_else(|e| resume_unwind(e))
    })
}
/// The leader ends in the middle of everything and starts again without its data when another one leads.
fn next(g: &mut Three, last: usize) -> usize {
    g.0[last].p.kill().unwrap();
    g.0[last].p.wait().unwrap();
    let l = g.leader(|i| i != last);
    g.0[last].crash();
    l
}
/// All know everything that the leader knows, so each of them could be the next one.
fn whole(g: &Three) {
    let has = |s: &Server| s.client().try_ask(&["group", "info"]).is_some_and(|a| a.contains("group_whole:1"));
    until("all have everything", || g.0.iter().all(has));
}
/// How often all data went there.
fn copies(g: &Three) -> usize {
    g.0.iter().map(|s| log(s).matches("All data goes to").count()).sum()
}
fn mirrored(more: &[&str]) -> (Three, Server) {
    let there = Server::start(&["--threads", "2"]);
    // On a busy machine a leader waits long for a processor.
    let patient = ["--threads", "2", "--group-patience", "1000", "--mirror", &place(&there)];
    let g = Three::start(&[&patient, more].concat());
    let mut l = 0;
    until("it is filled", || {
        l = g.leader(|_| true);
        // The lead may have changed while it was filled: what is there stays there, and a stream takes no entry twice.
        let mut c = g.0[l].client();
        [&["flushall"][..], &["eval", EVERY_TYPE, "0"]].iter().all(|w| c.try_ask(w).is_some_and(|a| a == "OK"))
    });
    arrived(&g.0[l]);
    (g, there)
}

/// Leaders die one after the other. The next one goes on where the last one was, without a new copy.
#[test]
fn the_next_leader_goes_on_with_the_mirror() {
    let (mut g, there) = mirrored(&[]);
    let mut l = g.leader(|_| true);
    for _ in 0..3 {
        changes(&mut g, false, |g| {
            for _ in 0..2 {
                sleep(Duration::from_millis(300));
                l = next(g, l);
                whole(g);
            }
        });
        equal(&g.0[l], &there);
    }
    assert_eq!(copies(&g), 1, "{}", g.0.iter().map(log).collect::<Vec<_>>().join("\n--\n"));
}
/// What a leader has in its hands when it stands still must not arrive there after what the next one sent.
#[test]
fn a_leader_that_stood_still_sends_nothing_old() {
    let (mut g, there) = mirrored(&[]);
    let mut l = g.leader(|_| true);
    for _ in 0..3 {
        changes(&mut g, false, |g| {
            for _ in 0..2 {
                sleep(Duration::from_millis(200));
                signal(&g.0[l], "-STOP");
                let n = g.leader(|i| i != l);
                sleep(Duration::from_millis(200));
                signal(&g.0[l], "-CONT");
                // Until it has heard of the new leader it says what was true before.
                let follows = |a: String| a.contains("role:slave") && a.contains("master_link_status:up");
                until("it follows", || g.0[l].client().try_ask(&["info", "replication"]).is_some_and(follows));
                l = n;
                whole(g);
            }
        });
        equal(&g.0[l], &there);
    }
    assert_eq!(copies(&g), 1, "{}", g.0.iter().map(log).collect::<Vec<_>>().join("\n--\n"));
}
#[test]
fn a_planned_change_of_the_leader_needs_no_copy_there() {
    let (mut g, there) = mirrored(&[]);
    let mut l = g.leader(|_| true);
    changes(&mut g, false, |g| {
        for _ in 0..8 {
            sleep(Duration::from_millis(100));
            until("all follow", || (0..3).all(|i| i == l || g.0[i].info("master_link_status") == "up"));
            // Who does not lead any more ends its connections, on a busy machine also before this answer went out.
            // While the disk keeps the votes waiting, the group may take the same one again. Then it is asked once more.
            let mut term = None;
            until("another one leads", || {
                let all = g.0[l].client().try_ask(&["group", "info"]).unwrap_or_default();
                let now = all.lines().find(|x| x.starts_with("group_term:")).map(String::from);
                if all.contains("group_role:leader") && now != term {
                    term = now;
                    assert!(g.0[l].client().try_ask(&["failover"]).is_none_or(|a| a == "OK"));
                }
                match (0..3).find(|i| *i != l && group(&g.0[*i], "role") == "leader") {
                    Some(i) => l = i,
                    None => return false,
                }
                true
            });
        }
    });
    equal(&g.0[l], &there);
    assert_eq!(copies(&g), 1, "{}", g.0.iter().map(log).collect::<Vec<_>>().join("\n--\n"));
}
/// Whole databases go away or change their places, and libraries come and go, right before a leader ends.
#[test]
fn nothing_comes_back_there_when_the_leader_ends() {
    let (mut g, there) = mirrored(&[]);
    let mut l = g.leader(|_| true);
    let library = |i: usize| format!("#!lua name=l{i}\nredis.register_function('f{i}', function() return {i} end)");
    changes(&mut g, false, |g| {
        for (i, what) in ["flushdb", "swapdb 0 3", "flushall", "flushdb", "swapdb 5 0", "flushall"].iter().enumerate() {
            sleep(Duration::from_millis(150));
            let mut c = g.0[l].client();
            assert_eq!(c.ask(&["function", "load", &library(i)]), format!("l{i}"));
            if i % 2 == 1 {
                assert_eq!(c.ask(&["function", "delete", &format!("l{}", i - 1)]), "OK");
            }
            assert_eq!(c.ask(&what.split(' ').collect::<Vec<_>>()), "OK");
            l = next(g, l);
            whole(g);
        }
    });
    equal(&g.0[l], &there);
    for i in 0..6 {
        let [here, there] = [&g.0[l], &there].map(|s| s.client().ask(&["fcall", &format!("f{i}"), "0"]));
        assert_eq!(here, there, "library {i}");
        assert_eq!(here == i.to_string(), i % 2 == 1, "library {i}: {here}");
    }
}
/// The server there ends as well, and comes back with nothing or with what it had some time before.
#[test]
fn the_next_leader_sees_that_the_mirror_forgot_something() {
    let (mut g, mut there) = mirrored(&[]);
    let mut l = g.leader(|_| true);
    for round in 0..4 {
        if round % 2 == 1 {
            assert_eq!(there.client().ask(&["save"]), "OK");
        }
        changes(&mut g, false, |g| {
            sleep(Duration::from_millis(150));
            match round {
                0 | 1 => {
                    there.crash();
                    l = next(g, l);
                }
                2 => {
                    g.0[l].p.kill().unwrap();
                    g.0[l].p.wait().unwrap();
                    there.crash();
                    let n = g.leader(|i| i != l);
                    g.0[l].crash();
                    l = n;
                }
                // It is away while two leaders end.
                _ => {
                    there.p.kill().unwrap();
                    for _ in 0..2 {
                        sleep(Duration::from_millis(100));
                        l = next(g, l);
                        whole(g);
                    }
                    there.crash();
                }
            }
            whole(g);
        });
        equal(&g.0[l], &there);
    }
}
/// A copy of everything that a leader did not finish begins again with the next one.
#[test]
fn a_copy_that_was_cut_off_begins_again() {
    let there = Server::start(&["--threads", "2"]);
    let mut g = Three::start(&["--threads", "2"]);
    let mut l = g.leader(|_| true);
    g.0[l].client().ask(&["eval", load::FILL, "0", "0", "150000"]);
    g.0[l].client().ask(&["eval", EVERY_TYPE, "0"]);
    whole(&g);
    for s in &mut g.0 {
        assert_eq!(s.client().ask(&["config", "set", "mirror", &place(&there)]), "OK");
        s.args.extend(["--mirror".into(), place(&there)]);
    }
    changes(&mut g, false, |g| {
        for i in 0..3 {
            // One that was complete at the end of its leader does not begin again.
            until("it copies", || {
                ["All data goes to", "has everything up to"].iter().any(|x| log(&g.0[l]).contains(x))
            });
            sleep(Duration::from_millis(i * 40));
            signal(&there, "-STOP");
            l = next(g, l);
            signal(&there, "-CONT");
            whole(g);
        }
    });
    equal(&g.0[l], &there);
    assert!(copies(&g) > 1, "no copy was cut off");
}
/// Some keys are there, and no sign of life has told the others yet that these came from here.
#[test]
fn a_leader_ends_right_after_its_copy_began() {
    let there = Server::start(&["--threads", "2"]);
    let mut g = Three::start(&["--threads", "2", "--group-patience", "1500"]);
    let mut l = g.leader(|_| true);
    g.0[l].client().ask(&["eval", load::FILL, "0", "0", "30000"]);
    whole(&g);
    for s in &mut g.0 {
        s.args.extend(["--mirror".into(), place(&there)]);
    }
    for i in (1..3).map(|i| (l + i) % 3).chain([l]) {
        assert_eq!(g.0[i].client().ask(&["config", "set", "mirror", &place(&there)]), "OK");
    }
    let mut c = there.client();
    until("the first keys are there", || c.ask(&["dbsize"]) != "0");
    l = next(&mut g, l);
    whole(&g);
    equal(&g.0[l], &there);
}
/// A cluster gets everything from a group, while the leaders end and while slots move there.
#[test]
fn a_cluster_gets_every_change_of_a_group() {
    let (servers, d) = cluster();
    d.hold.store(false, SeqCst);
    let to = doors(&d);
    let args = ["--threads", "2", "--cluster-enabled", "yes", "--mirror-overwrite", "yes", "--mirror", &to];
    let mut g = Three::start(&args);
    let mut l = 0;
    // On a busy machine the first leader may not stay one.
    until("it is filled", || {
        l = g.leader(|_| true);
        // The lead may have changed while it was filled: what is there stays there, and a stream takes no entry twice.
        let mut c = g.0[l].client();
        [&["flushall"][..], &["eval", EVERY_TYPE, "0"]].iter().all(|w| c.try_ask(w).is_some_and(|a| a == "OK"))
    });
    for moves in [false, true] {
        changes(&mut g, true, |g| {
            scope(|t| {
                if moves {
                    t.spawn(|| slots_move(&servers, &d));
                }
                for _ in 0..2 {
                    sleep(Duration::from_millis(300));
                    l = next(g, l);
                    whole(g);
                }
            });
        });
        equal_to_all(&g.0[l], &servers);
    }
}

// ---- the way back

fn is_away(s: &Server) -> bool {
    s.client().try_ask(&["get", "count:0"]).is_some_and(|a| a.starts_with(AWAY))
}
/// The next leader knows it, and the last one hears it when it comes back with nothing.
fn next_away(g: &mut Three, last: usize) {
    g.0[last].p.kill().unwrap();
    g.leader(|i| i != last);
    again(&mut g.0[last], false, || ());
}
/// Clients that count at the leader until they hear that the data went back, or the leader is gone. Returns the last
/// number that each was told, and whether one heard it.
fn until_away(s: &Server, f: impl FnOnce()) -> (Vec<i64>, bool) {
    scope(|t| {
        let one = |i: usize| {
            let mut c = s.client();
            move || {
                let mut last = 0;
                while let Some(a) = c.try_ask(&["incr", &format!("count:{i}")]) {
                    match a.parse() {
                        Ok(n) => last = n,
                        Err(_) => {
                            assert!(a.starts_with(AWAY), "{a}");
                            return (last, true);
                        }
                    }
                }
                (last, false)
            }
        };
        let all: Vec<_> = (0..8).map(|i| t.spawn(one(i))).collect();
        f();
        let all: Vec<_> = all.into_iter().map(|c| c.join().unwrap()).collect();
        (all.iter().map(|x| x.0).collect(), all.iter().any(|x| x.1))
    })
}
/// What a client counted there. One that never got an answer has no key.
fn counted(there: &Server, i: usize) -> i64 {
    let n = there.client().ask(&["get", &format!("count:{i}")]);
    if n == "(nil)" { 0 } else { n.parse().unwrap() }
}
/// Every server of the group knows it, also the next leader, and after a start of one or all of them. One command at the
/// leader takes the data home, for all of them.
#[test]
fn a_group_gives_its_data_back() {
    for more in [&[][..], &["--appendonly", "yes"]] {
        let (mut g, there, l, last) = loop {
            let (g, there) = mirrored(more);
            let l = g.leader(|_| true);
            let (last, heard) = until_away(&g.0[l], || {
                sleep(Duration::from_millis(100));
                assert_eq!(give_back(&g.0[l], there.port, &["timeout", "10000"]), "OK");
            });
            if heard {
                break (g, there, l, last);
            }
            // On a busy machine the group may have taken another leader in this moment.
            until("it says so", || log(&g.0[l]).contains("does not lead the group any more"));
        };
        for (i, n) in last.iter().enumerate() {
            assert_eq!(counted(&there, i), *n);
        }
        is_back(&g.0[l]);
        let all = |g: &Three| until("all know it", || g.0.iter().all(is_away));
        all(&g);
        next_away(&mut g, l);
        all(&g);
        for i in 0..3 {
            again(&mut g.0[i], false, || ());
            all(&g);
        }
        // All at once.
        g.0.iter_mut().for_each(|s| s.p.kill().unwrap());
        g.0.iter_mut().for_each(|s| again(s, false, || ()));
        let (l, f) = loop {
            let l = g.leader(|_| true);
            all(&g);
            let (f, only) = ((l + 1) % 3, "ERR Only the leader of the group can take the data back: ");
            let no = g.0[f].client().ask(&["replicaof", "no", "one"]);
            assert!(no.starts_with(only), "{no}");
            assert!(is_away(&g.0[f]) && is_away(&g.0[l]));
            let back = g.0[l].client().ask(&["replicaof", "no", "one"]);
            if back.starts_with(only) {
                // On a busy machine the group may have taken another leader in this moment.
                continue;
            }
            assert_eq!(back, "OK");
            assert_eq!(no, format!("{only}127.0.0.1:{}", g.0[l].port));
            break (l, f);
        };
        assert!(g.0[l].client().ask(&["replicaof", "no", "one"]).starts_with("ERR"));
        assert_eq!(g.0[l].client().ask(&["set", "home", "1"]), "OK");
        g.agree("home");
        g.0[f].crash();
        g.agree("home");
        let l = next(&mut g, l);
        assert_eq!(g.0[l].client().ask(&["get", "home"]), "1");
        g.agree("home");
        // The servers there have newer data than this group.
        until("it is refused", || g.0[l].info("mirror_state") == "refused");
    }
}
/// The leader ends in the moment of the way back. Either all of it happened or nothing, and no answer was wrong.
#[test]
fn a_way_back_happens_for_all_or_for_none() {
    let mut went = 0;
    for wait in [0, 1, 2, 4, 8, 16] {
        let (mut g, there) = mirrored(&[]);
        let l = g.leader(|_| true);
        let id = g.0[l].p.id().to_string();
        let (last, heard) = until_away(&g.0[l], || {
            sleep(Duration::from_millis(50));
            assert_eq!(give_back(&g.0[l], there.port, &["timeout", "10000"]), "OK");
            sleep(Duration::from_millis(wait));
            assert!(Command::new("kill").args(["-KILL", &id]).status().unwrap().success());
        });
        next_away(&mut g, l);
        whole(&g);
        let l = g.leader(|_| true);
        let away = is_away(&g.0[l]);
        assert!(away || !heard, "a client heard it, and the next leader knows nothing of it");
        went += away as usize;
        if !away {
            arrived(&g.0[l]);
        }
        until("all know it", || {
            // This leader may end before it is done.
            let leads = |s: &Server| s.client().try_ask(&["role"]).is_some_and(|a| a.starts_with("master"));
            if let Some(l) = (0..3).find(|i| leads(&g.0[*i]) && !is_away(&g.0[*i])) {
                let port = there.port.to_string();
                let _ = g.0[l].client().try_ask(&["failover", "to", "127.0.0.1", &port, "timeout", "10000"]);
            }
            g.0.iter().all(is_away)
        });
        for (i, n) in last.iter().enumerate() {
            let now = counted(&there, i);
            assert!((*n..=*n + 1).contains(&now), "client {i}: {n} answered, {now} there");
        }
    }
    println!("{went} of 6 were back before the leader ended");
}
/// Replicas hear it as well, also from a copy of everything. One that somebody makes a primary stays closed, and hears
/// when the data comes home.
#[test]
fn replicas_know_that_the_data_went_back() {
    let there = Server::start(&["--threads", "2"]);
    let s = Server::start(&["--threads", "2", "--mirror", &place(&there)]);
    let of = format!("127.0.0.1 {}", s.port);
    let mut r = Server::start(&["--threads", "2", "--replicaof", &of]);
    assert_eq!(s.client().ask(&["set", "count:0", "7"]), "OK");
    until("the replica has it", || r.client().ask(&["get", "count:0"]) == "7");
    arrived(&s);
    assert_eq!(give_back(&s, there.port, &["timeout", "10000"]), "OK");
    is_back(&s);
    until("the replica knows it", || is_away(&r));
    let late = Server::start(&["--threads", "2", "--replicaof", &of]);
    until("a new one hears it", || is_away(&late));
    again(&mut r, false, || ());
    assert!(is_away(&r));
    // As a Sentinel does it.
    assert_eq!(r.client().ask(&["replicaof", "no", "one"]), "OK");
    assert_eq!(r.info("role"), "master");
    assert!(is_away(&r));
    // Whoever means it says it once more.
    assert_eq!(r.client().ask(&["replicaof", "no", "one"]), "OK");
    assert_eq!(r.client().ask(&["get", "count:0"]), "7");
    let port = s.port.to_string();
    assert_eq!(r.client().ask(&["replicaof", "127.0.0.1", &port]), "OK");
    until("it hears it again", || is_away(&r));
    assert_eq!(s.client().ask(&["replicaof", "no", "one"]), "OK");
    assert_eq!(s.client().ask(&["set", "home", "1"]), "OK");
    for x in [&r, &late] {
        until("it hears that the data is home", || x.client().ask(&["get", "home"]) == "1");
    }
}
/// A server that has a mirror already becomes the first one of a group: nothing has to go there again.
#[test]
fn a_server_with_a_mirror_becomes_a_group() {
    let ports = free_ports::<3>();
    let list = ports.iter().map(|p| format!("127.0.0.1:{p}")).collect::<Vec<_>>().join(" ");
    let there = Server::start(&["--threads", "2"]);
    let to = place(&there);
    let mut s = Server::at(ports[0].parse().ok(), &["--threads", "2", "--mirror", &to]);
    s.client().ask(&["eval", EVERY_TYPE, "0"]);
    equal(&s, &there);
    s.client().try_ask(&["shutdown", "save"]);
    s.p.wait().unwrap();
    // A busy disk can hold up a server for a second while it writes the copy that it got.
    let args = ["--group", &list, "--group-patience", "1500"];
    s.args.extend(args.map(String::from));
    s.p = Server::run(&s.dir, &s.args);
    assert!(s.answers());
    let new = |p: &String| Server::at(p.parse().ok(), &[&args[..], &["--threads", "2", "--mirror", &to]].concat());
    let mut g = Three([s].into_iter().chain(ports[1..].iter().map(new)).collect());
    let mut l = g.leader(|_| true);
    assert_eq!(l, 0, "only this one has data");
    // A leader that ends before it looked at the mirror leaves nobody who knows it: the next one would not touch it.
    arrived(&g.0[l]);
    whole(&g);
    changes(&mut g, false, |g| {
        sleep(Duration::from_millis(200));
        l = next(g, l);
        whole(g);
    });
    equal(&g.0[l], &there);
    assert!(log(&g.0[0]).contains("is as this server left it"), "{}", log(&g.0[0]));
    assert_eq!(copies(&g), 1, "{}", g.0.iter().map(log).collect::<Vec<_>>().join("\n--\n"));
}
