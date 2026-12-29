//! Servers that agree which of them leads.
use super::*;
use crate::http::free_ports;
use crate::tls::Signer;

/// Three servers that are a group.
pub struct Three(pub Vec<Server>);
impl Three {
    pub fn start(args: &[&str]) -> Three {
        let ports = free_ports::<3>();
        let list = ports.iter().map(|p| format!("127.0.0.1:{p}")).collect::<Vec<_>>().join(" ");
        let all = [&["--group", &list, "--group-patience", "300"], args].concat();
        Three(ports.iter().map(|p| Server::at(p.parse().ok(), &all)).collect())
    }
    /// Waits until one of those that `may` leads, and tells which one.
    pub fn leader(&self, may: impl Fn(usize) -> bool) -> usize {
        let mut l = None;
        until("somebody leads", || {
            l = (0..3).filter(|i| may(*i)).find(|i| group(&self.0[*i], "role") == "leader");
            l.is_some()
        });
        l.unwrap()
    }
    /// Waits until all servers have the same.
    pub fn agree(&self, key: &str) {
        let of = |s: &Server| s.client().try_ask(&["get", key]);
        until("all have the same", || of(&self.0[0]) == of(&self.0[1]) && of(&self.0[1]) == of(&self.0[2]));
    }
}
/// A line of GROUP INFO.
pub fn group(s: &Server, field: &str) -> String {
    let all = s.client().ask(&["group", "info"]);
    let line = all.lines().find_map(|l| l.strip_prefix("group_")?.strip_prefix(field)?.strip_prefix(':'));
    line.unwrap_or("").trim().into()
}
/// More than the strict log's backlog can arrive while a previous save delays the first increment.
#[test]
fn a_group_can_write_while_the_log_waits_for_a_save() {
    let g = Three::start(&["--appendfsync", "always", "--group-patience", "1000"]);
    let s = &g.0[g.leader(|_| true)];
    let mut c = s.client();
    assert_eq!(c.ask(&["mset", "one", "1", "two", "2", "three", "3"]), "OK");
    assert_eq!(c.ask(&["config", "set", "rdb-key-save-delay", "20000000"]), "OK");
    assert!(c.ask(&["bgsave"]).contains("started"));
    assert_eq!(c.ask(&["config", "set", "appendonly", "yes"]), "OK");
    c.0.get_mut().set_read_timeout(Some(Duration::from_secs(5))).unwrap();
    let request = wire(&["set", "large", &"x".repeat(4 << 20)]);
    for i in 1..=65 {
        c.0.get_mut().write_all(request.as_bytes()).unwrap();
        assert_eq!(c.answer().as_deref(), Some("OK"), "write {i}");
    }
    assert_eq!(c.ask(&["waitaof", "1", "0", "25"]), "0 0");
    assert_eq!(s.info("rdb_bgsave_in_progress"), "1");
}

/// Clients that count, each with a key of its own, until the server is gone. Returns the last number each was told.
fn count(s: &Server, f: impl FnOnce()) -> Vec<i64> {
    scope(|t| {
        let all: Vec<_> = (0..8)
            .map(|i| {
                let mut c = s.client();
                t.spawn(move || {
                    let key = format!("count:{i}");
                    let mut last = 0;
                    while let Some(a) = c.try_ask(&["incr", &key]) {
                        last = a.parse().unwrap_or_else(|_| panic!("{a}"));
                    }
                    last
                })
            })
            .collect();
        f();
        all.into_iter().map(|c| c.join().unwrap()).collect()
    })
}
/// A leader that dies takes no answered change with it.
#[test]
fn a_group_keeps_what_it_answered() {
    let mut g = Three::start(&[]);
    let mut first = g.leader(|_| true);
    for round in 0..4 {
        let mut p = std::mem::replace(&mut g.0[first].p, Command::new("true").spawn().unwrap());
        let last = count(&g.0[first], || {
            sleep(Duration::from_millis(300));
            p.kill().unwrap();
            p.wait().unwrap();
        });
        let next = g.leader(|i| i != first);
        let mut c = g.0[next].client();
        for (i, n) in last.iter().enumerate() {
            let now: i64 = c.ask(&["get", &format!("count:{i}")]).parse().unwrap();
            assert!(*n > 0 && (*n..=*n + 1).contains(&now), "round {round}, client {i}: {n} answered, {now} there");
        }
        g.0[first].crash();
        first = next;
        let key = format!("after:{round}");
        assert_eq!(c.ask(&["set", &key, "yes"]), "OK");
        until("the server is back", || {
            g.0.iter().all(|s| group(s, "whole") == "1" && s.client().ask(&["get", &key]) == "yes")
        });
    }
}
/// A leader that stood still does not know that another one took its place. It must not answer with what it has.
#[test]
fn a_leader_that_stood_still_says_nothing_old() {
    let g = Three::start(&[]);
    for round in 0..4 {
        let old = g.leader(|_| true);
        assert_eq!(g.0[old].client().ask(&["set", "x", "old"]), "OK");
        g.agree("x");
        // Its last answer is over, so nothing waits there that could hold up others.
        let mut there = g.0[old].client();
        assert_eq!(there.ask(&["get", "x"]), "old");
        signal(&g.0[old], "-STOP");
        let new = g.leader(|i| i != old);
        assert_eq!(g.0[new].client().ask(&["set", "x", "new"]), "OK");
        // These come after the answer to that. The second one asks in a way that only a leader answers.
        let mut late = g.0[old].client();
        assert!(there.send(&["get", "x"]) && late.send(&["getex", "x"]));
        signal(&g.0[old], "-CONT");
        let a = [there.answer(), late.answer().filter(|a| !a.starts_with("READONLY"))];
        assert_eq!(a, [None, None], "round {round}");
        g.agree("x");
        assert_eq!(g.0[old].client().ask(&["get", "x"]), "new");
    }
}
/// With a log everything that was answered is there again after all servers died, also when only two of them come back.
/// Without one, two servers cannot know what the third one confirmed.
#[test]
fn two_servers_know_what_all_three_had() {
    for log in ["yes", "no"] {
        let mut g = Three::start(&["--appendonly", log]);
        let mut c = g.0[g.leader(|_| true)].client();
        for i in 0..200 {
            assert_eq!(c.ask(&["incr", "n"]), (i + 1).to_string());
        }
        g.0.iter_mut().for_each(|s| s.p.kill().unwrap());
        g.0.iter_mut().take(2).for_each(Server::crash);
        if log == "yes" {
            let l = g.leader(|i| i < 2);
            assert_eq!(g.0[l].client().ask(&["incr", "n"]), "201");
            g.0[2].crash();
            g.agree("n");
            assert_eq!(g.0[2].client().ask(&["get", "n"]), "201");
        } else {
            sleep(Duration::from_millis(1500));
            assert!(g.0.iter().take(2).all(|s| group(s, "role") == "waits"));
            g.0[2].crash();
            // Nothing is left anywhere, and all three together know that.
            g.leader(|_| true);
        }
    }
}
/// Servers join one after the other. A list that differs too much from the last one is refused.
#[test]
fn a_group_changes_step_by_step() {
    let ports = free_ports::<5>();
    let name = |i: usize| format!("127.0.0.1:{}", ports[i]);
    let list = |l: &[usize]| l.iter().map(|i| name(*i)).collect::<Vec<_>>().join(" ");
    let start = |i: usize, l: &[usize]| {
        Server::at(ports[i].parse().ok(), &["--group", &list(l), "--group-patience", "300", "--appendonly", "yes"])
    };
    let mut l: Vec<Server> = (0..3).map(|i| start(i, &[0, 1, 2])).collect();
    let leads = |l: &[Server]| l.iter().position(|s| group(s, "role") == "leader");
    until("somebody leads", || leads(&l).is_some());
    assert_eq!(l[leads(&l).unwrap()].client().ask(&["set", "a", "1"]), "OK");
    // Two of three others at once: this server alone may not know everything.
    let mut c = l[0].args.clone();
    let at = c.iter().position(|a| a == "--group").unwrap() + 1;
    c[at] = list(&[0, 3, 4]);
    l[0].p.kill().unwrap();
    l[0].p.wait().unwrap();
    let mut p = Server::run(&l[0].dir, &c);
    assert!(!p.wait().unwrap().success());
    let log = std::fs::read_to_string(l[0].dir.join("log")).unwrap();
    assert!(log.contains("add, remove or replace one server"), "{log}");
    // One more is fine. Those with the new list decide as soon as they are enough.
    for i in 0..3 {
        l[i].args[at] = list(&[0, 1, 2, 3]);
        l[i].crash();
    }
    l.push(start(3, &[0, 1, 2, 3]));
    let has = |s: &Server| s.client().try_ask(&["get", "a"]).is_some_and(|a| a == "1");
    until("all have it", || l.iter().all(|s| has(s) && group(s, "whole") == "1"));
}
/// Asks the servers like a client that knows Sentinels: each of them tells where the leader is.
fn sought(g: &Three, name: &str) -> Option<usize> {
    let ask = |s: &Server| {
        let mut c = Client(BufReader::new(UnixStream::connect(s.socket()).ok()?));
        c.try_ask(&["sentinel", "get-master-addr-by-name", name])
    };
    let a = g.0.iter().find_map(ask)?;
    g.0.iter().position(|s| a == format!("127.0.0.1 {}", s.port))
}
/// Clients that count and look for the leader again whenever they have to. No answer may be lost or counted twice.
/// Returns how often a client never heard what became of its request.
fn count_everywhere(g: &Three, name: &str, f: impl FnOnce()) -> usize {
    let (stop, unknown) = (AtomicBool::new(false), AtomicUsize::new(0));
    scope(|t| {
        for i in 0..8 {
            let (stop, unknown) = (&stop, &unknown);
            t.spawn(move || {
                let (key, mut last, mut open) = (format!("{name}:{i}"), 0, 0);
                while !stop.load(Relaxed) {
                    let Some(mut c) = sought(g, "mymaster")
                        .map(|l| g.0[l].socket())
                        .and_then(|p| UnixStream::connect(p).ok().map(|s| Client(BufReader::new(s))))
                    else {
                        sleep(Duration::from_millis(1));
                        continue;
                    };
                    while !stop.load(Relaxed) {
                        match c.try_ask(&["incr", &key]) {
                            None => {
                                open += 1;
                                unknown.fetch_add(1, Relaxed);
                                break;
                            }
                            Some(a) if a.starts_with("READONLY") => break,
                            Some(a) => {
                                let n: i64 = a.parse().unwrap_or_else(|_| panic!("{a}"));
                                assert!(
                                    (last + 1..=last + 1 + open).contains(&n),
                                    "{key}: {n} after {last}, {open} open"
                                );
                                (last, open) = (n, 0);
                            }
                        }
                    }
                }
                assert!(last > 0, "{key} never counted");
            });
        }
        let r = catch_unwind(AssertUnwindSafe(f));
        stop.store(true, Relaxed);
        r.unwrap_or_else(|e| resume_unwind(e))
    });
    unknown.into_inner()
}
/// Clients that know Sentinels need none here, and each planned change of the leader loses nothing, however it is asked
/// for.
#[test]
fn every_server_tells_where_the_leader_is() {
    let mut g = Three::start(&["--group-name", "mymaster other"]);
    let first = g.leader(|_| true);
    until("all know it", || g.0.iter().all(|s| s.info("role") != "" && group(s, "leader") != ""));
    let name = |i: usize| format!("127.0.0.1 {}", g.0[i].port);
    for s in &g.0 {
        let mut c = s.client();
        assert_eq!(c.ask(&["sentinel", "get-primary-addr-by-name", "other"]), name(first));
        assert_eq!(c.ask(&["sentinel", "get-master-addr-by-name", "nobody"]), "(nil)");
        assert!(c.ask(&["sentinel", "master", "nobody"]).starts_with("ERR No such master"));
        until("all are heard", || c.ask(&["sentinel", "ckquorum", "mymaster"]).starts_with("OK 3 usable"));
        assert_eq!(c.ask(&["sentinel", "masters"]).matches(" flags master ").count(), 2);
        assert_eq!(c.ask(&["sentinel", "replicas", "mymaster"]).matches(" flags slave ").count(), 2);
        assert_eq!(c.ask(&["sentinel", "sentinels", "mymaster"]).matches(" flags sentinel ").count(), 2);
    }
    // They hear of the next leader as well.
    let mut ears: Vec<_> = g.0.iter().map(Server::client).collect();
    ears.iter_mut().for_each(|c| assert!(c.ask(&["subscribe", "+switch-master"]).starts_with("subscribe")));
    let unknown = count_everywhere(&g, "count", || {
        let mut now = first;
        for (n, ways) in
            ["failover", "failover to", "sentinel failover here", "sentinel failover there"].iter().enumerate()
        {
            sleep(Duration::from_millis(100));
            let (next, last) = ((now + 1) % 3, now);
            let port = g.0[next].port.to_string();
            let a = match n {
                0 => g.0[now].client().ask(&["failover"]),
                1 => g.0[now].client().ask(&["failover", "to", "127.0.0.1", &port, "timeout", "5000"]),
                2 => g.0[now].client().ask(&["sentinel", "failover", "mymaster"]),
                _ => {
                    until("the follower has everything", || g.0[next].info("master_link_status") == "up");
                    g.0[next].client().ask(&["sentinel", "failover", "mymaster"])
                }
            };
            assert_eq!(a, "OK", "{ways}");
            now = g.leader(|i| i != last);
            assert!(n % 2 == 0 || now == next, "{ways}: {now} leads, not {next}");
            until("all follow", || (0..3).all(|i| i == now || g.0[i].info("master_link_status") == "up"));
            for c in &mut ears {
                let a = c.answer().unwrap();
                assert_eq!(a, format!("message +switch-master mymaster {} {}", name(last), name(now)), "{ways}");
                assert!(c.answer().unwrap().starts_with("message +switch-master other"));
            }
        }
    });
    assert!(unknown < 64, "{unknown}");
    drop(ears);
    // The end of a leader is a planned change too.
    let mut l = 0;
    count_everywhere(&g, "end", || {
        sleep(Duration::from_millis(100));
        l = g.leader(|_| true);
        signal(&g.0[l], "-TERM");
        until("another one leads", || {
            (0..3).any(|i| i != l && UnixStream::connect(g.0[i].socket()).is_ok() && group(&g.0[i], "role") == "leader")
        });
        sleep(Duration::from_millis(100));
        let log = std::fs::read_to_string(g.0[l].dir.join("log")).unwrap();
        assert!(log.contains("is synced, failing over"), "{log}");
    });
    g.0[l].p.wait().unwrap();
    g.0[l].crash();
    g.agree("end:0");
}
/// A leader alone cannot promise anything. Who writes waits for a moment, and then hears why.
#[test]
fn without_a_leader_requests_hear_why() {
    let g = Three::start(&[]);
    let l = g.leader(|_| true);
    assert_eq!(g.0[l].client().ask(&["set", "a", "1"]), "OK");
    g.agree("a");
    let others: Vec<_> = (0..3).filter(|i| *i != l).collect();
    others.iter().for_each(|i| signal(&g.0[*i], "-STOP"));
    until("it does not lead any more", || group(&g.0[l], "role") == "waits");
    // A connection from before that moment ends, so the first word may be lost.
    let (start, mut a) = (Instant::now(), None);
    until("there is an answer", || {
        a = g.0[l].client().try_ask(&["set", "a", "2"]);
        a.is_some()
    });
    assert!(a.as_ref().unwrap().starts_with("MASTERDOWN The group has no leader"), "{a:?}");
    assert!(start.elapsed() < Duration::from_secs(5));
    let mut c = g.0[l].client();
    // What counted before can still be read, and nobody asks for more than that.
    assert_eq!(c.ask(&["get", "a"]), "1");
    assert_eq!(c.ask(&["sentinel", "get-master-addr-by-name", "mymaster"]), "(nil)");
    assert!(c.ask(&["sentinel", "ckquorum", "mymaster"]).starts_with("NOQUORUM"));
    assert!(c.ask(&["role"]).starts_with("slave  0 connect"));
    others.iter().for_each(|i| signal(&g.0[*i], "-CONT"));
    let l = g.leader(|_| true);
    assert_eq!(g.0[l].client().ask(&["set", "a", "3"]), "OK");
}
/// Clients of a cluster see the group as one shard, the same from each server.
#[test]
fn clients_of_a_cluster_find_the_leader() {
    // On a busy machine the group would take another leader between two questions.
    let mut g = Three::start(&["--cluster-enabled", "yes", "--group-patience", "1500"]);
    let l = g.leader(|_| true);
    until("all know all", || {
        g.0.iter().all(|s| s.client().ask(&["cluster", "slots"]).matches("127.0.0.1").count() == 3)
    });
    let ids: Vec<_> = g.0.iter().map(|s| s.client().ask(&["cluster", "myid"])).collect();
    let shard = g.0[0].client().ask(&["cluster", "myshardid"]);
    let (port, f) = (g.0[l].port, (l + 1) % 3);
    for s in &g.0 {
        let mut c = s.client();
        assert_eq!(c.ask(&["cluster", "myshardid"]), shard);
        assert!(c.ask(&["cluster", "slots"]).starts_with(&format!("0 16383 127.0.0.1 {port} {}", ids[l])));
        let nodes = c.ask(&["cluster", "nodes"]);
        for (i, id) in ids.iter().enumerate() {
            let line = nodes.lines().find(|x| x.starts_with(id)).unwrap();
            assert!(line.contains(&format!("127.0.0.1:{}@", g.0[i].port)), "{nodes}");
            assert_eq!(line.contains("master - "), i == l, "{nodes}");
        }
        assert!(c.ask(&["cluster", "info"]).starts_with("cluster_state:ok"));
    }
    assert_eq!(g.0[f].client().ask(&["set", "a", "1"]), format!("MOVED 15495 127.0.0.1:{port}"));
    assert_eq!(g.0[f].client().ask(&["cluster", "failover", "takeover"]).split(' ').next(), Some("ERR"));
    // A follower asks for the role, and a server that is gone is not offered to anybody.
    until("it has everything", || g.0[f].info("master_link_status") == "up");
    assert_eq!(g.0[f].client().ask(&["cluster", "failover"]), "OK");
    until("it leads", || group(&g.0[f], "role") == "leader");
    g.0[l].p.kill().unwrap();
    g.0[l].p.wait().unwrap();
    // The number alone would not do: a port can be the same as the last slot.
    let there = format!(" 127.0.0.1 {} ", g.0[l].port);
    for i in (0..3).filter(|i| *i != l) {
        until("nobody is sent there", || !g.0[i].client().ask(&["cluster", "slots"]).contains(&there));
        let nodes = g.0[i].client().ask(&["cluster", "nodes"]);
        assert!(nodes.lines().find(|x| x.starts_with(&ids[l])).unwrap().contains("slave,fail"), "{nodes}");
    }
    g.0[l].crash();
    until("it is back", || g.0.iter().all(|s| s.client().ask(&["cluster", "slots"]).contains(&there)));
}
/// A load balancer needs one page to find the leader.
#[test]
fn a_page_tells_who_leads() {
    let (ports, http) = (free_ports::<3>(), free_ports::<3>());
    let list = ports.iter().map(|p| format!("127.0.0.1:{p}")).collect::<Vec<_>>().join(" ");
    let start = |i: usize| {
        let all = ["--group", &list, "--group-patience", "300", "--http-port", &http[i]];
        Server::at(ports[i].parse().ok(), &all)
    };
    let g = Three((0..3).map(start).collect());
    let l = g.leader(|_| true);
    until("all know it", || g.0.iter().all(|s| group(s, "whole") == "1"));
    for i in 0..3 {
        let page = |path| {
            let (code, _, body) = crate::http::get(&http[i], path, "");
            (code, body.trim().to_string())
        };
        let (word, codes) = if i == l { ("leader", (200, 503)) } else { ("follower", (503, 200)) };
        assert_eq!(page("/leader"), (codes.0, word.into()));
        assert_eq!(page("/follower"), (codes.1, word.into()));
        let all = page("/metrics").1;
        let has = |line: String| assert!(all.lines().any(|l| l == line), "{line} is not in {all}");
        has(format!("densor_group_leads {}", (i == l) as u8));
        has("densor_group_has_leader 1".into());
        has("densor_group_whole 1".into());
        // On a busy server one of them can be silent for longer than the patience of this group.
        let up = |p: &String| format!("densor_group_member_up{{member=\"127.0.0.1:{p}\"}} 1");
        until("all are heard", || {
            let all = page("/metrics").1;
            ports.iter().all(|p| all.lines().any(|l| l == up(p)))
        });
    }
}
/// After an orderly end two servers are enough to begin again: they know that nothing is missing.
#[test]
fn who_ended_in_order_knows_everything() {
    for how in [["--appendonly", "yes"], ["--save", "3600 1"]] {
        let mut g = Three::start(&how);
        assert_eq!(g.0[g.leader(|_| true)].client().ask(&["set", "a", "1"]), "OK");
        g.agree("a");
        g.0.iter().for_each(|s| signal(s, "-TERM"));
        g.0.iter_mut().for_each(|s| assert!(s.p.wait().unwrap().success()));
        let two: Vec<_> = (0..2).collect();
        two.iter().for_each(|i| g.0[*i].crash());
        two.iter().for_each(|i| until("it is whole", || group(&g.0[*i], "whole") == "1"));
        let l = g.leader(|i| i < 2);
        assert_eq!(g.0[l].client().ask(&["append", "a", "2"]), "2", "{how:?}");
        // That was the last word about an orderly end.
        let file = std::fs::read_to_string(g.0[l].dir.join("densor-group")).unwrap();
        assert!(!file.contains("\nend "), "{file}");
    }
}
/// The first leader decides what data the group has, so two servers with different data need a decision. What a server had
/// before stays in a file.
#[test]
fn nobody_loses_the_data_it_had_before() {
    let ports = free_ports::<3>();
    let list = ports.iter().map(|p| format!("127.0.0.1:{p}")).collect::<Vec<_>>().join(" ");
    let mut l: Vec<_> = (0..3)
        .map(|i| {
            let s = Server::at(ports[i].parse().ok(), &["--save", "3600 1"]);
            if i < 2 {
                assert_eq!(s.client().ask(&["set", &format!("own:{i}"), "1"]), "OK");
            }
            s
        })
        .collect();
    let restart = |s: &mut Server| {
        signal(s, "-TERM");
        assert!(s.p.wait().unwrap().success());
        s.crash();
    };
    for s in &mut l {
        s.args.extend(["--group", &list, "--group-patience", "300"].map(String::from));
        restart(s);
    }
    until("both see it", || (0..2).all(|i| group(&l[i], "other_data_at") != ""));
    sleep(Duration::from_millis(1000));
    assert!(l.iter().all(|s| group(s, "role") == "waits"));
    // The first one stays as it is. The second one begins without its data.
    std::fs::rename(l[1].dir.join("dump.rdb"), l[1].dir.join("old.rdb")).unwrap();
    l[1].p.kill().unwrap();
    l[1].p.wait().unwrap();
    let _ = std::fs::remove_file(l[1].dir.join("dump.rdb"));
    l[1].crash();
    let g = Three(l);
    assert_eq!(g.leader(|_| true), 0);
    g.agree("own:0");
    assert_eq!(g.0[1].client().ask(&["get", "own:0"]), "1");
    // Now one that comes back from somewhere else, with data of its own.
    let mut l = g.0;
    let mut alone = Server::at(None, &["--save", "3600 1"]);
    assert_eq!(alone.client().ask(&["set", "own:2", "1"]), "OK");
    signal(&alone, "-TERM");
    alone.p.wait().unwrap();
    l[2].p.kill().unwrap();
    l[2].p.wait().unwrap();
    std::fs::remove_file(l[2].dir.join("densor-group")).unwrap();
    std::fs::copy(alone.dir.join("dump.rdb"), l[2].dir.join("dump.rdb")).unwrap();
    l[2].crash();
    let there = || l[2].client().try_ask(&["get", "own:0"]).is_some_and(|a| a == "1");
    until("it has the data of the group", there);
    let kept = |d: &PathBuf| {
        std::fs::read_dir(d)
            .unwrap()
            .any(|e| e.unwrap().file_name().to_string_lossy().starts_with("dump.rdb.before-group-"))
    };
    assert!(kept(&l[2].dir) && !kept(&l[1].dir));
}
/// The servers of a group log in, and what they say to each other is encrypted, as between a primary and its replicas.
#[test]
fn a_group_talks_encrypted_and_logs_in() {
    let (ca, ports) = (Signer::new(), free_ports::<6>());
    let list = ports[..3].iter().map(|p| format!("127.0.0.1:{p}")).collect::<Vec<_>>().join(" ");
    let start = |i: usize| {
        let files = ca.settings(&format!("group-{}", ports[i]));
        let rights = ["--user", "default", "on", "nopass", "~*", "&*", "+@all", "-psync", "-group|hear"];
        let friend = ["--user", "friend", "on", ">secret", "+psync", "+replconf", "+ping", "+group"];
        let login = ["--primaryuser", "friend", "--primaryauth", "secret"];
        let all = ["--group", &list, "--group-patience", "300", "--tls-port", &ports[i], "--tls-replication", "yes"];
        let files = files.iter().map(|s| s.as_str()).collect::<Vec<_>>();
        Server::at(ports[i + 3].parse().ok(), &[&all[..], &rights, &friend, &login, &files].concat())
    };
    let mut g = Three((0..3).map(start).collect());
    let first = g.leader(|_| true);
    let mut p = std::mem::replace(&mut g.0[first].p, Command::new("true").spawn().unwrap());
    let last = count(&g.0[first], || {
        sleep(Duration::from_millis(200));
        p.kill().unwrap();
        p.wait().unwrap();
    });
    let next = g.leader(|i| i != first);
    for (i, n) in last.iter().enumerate() {
        let now: i64 = g.0[next].client().ask(&["get", &format!("count:{i}")]).parse().unwrap();
        assert!(*n > 0 && (*n..=*n + 1).contains(&now), "client {i}: {n} answered, {now} there");
    }
    // Nobody else has a say in who leads.
    let a = g.0[next].client().ask(&["group", "hear", "x", "127.0.0.1:1", "9", "1", "1", "hello"]);
    assert!(a.starts_with("NOPERM"), "{a}");
    g.0[first].crash();
    g.agree("count:0");
}
