//! Servers that agree which of them leads.
use super::*;
use crate::http::free_ports;

/// Three servers that are a group.
struct Three(Vec<Server>);
impl Three {
    fn start(args: &[&str]) -> Three {
        let ports = free_ports::<3>();
        let list = ports.iter().map(|p| format!("127.0.0.1:{p}")).collect::<Vec<_>>().join(" ");
        let all = [&["--group", &list, "--group-patience", "300"], args].concat();
        Three(ports.iter().map(|p| Server::at(p.parse().ok(), &all)).collect())
    }
    /// Waits until one of those that `may` leads, and tells which one.
    fn leader(&self, may: impl Fn(usize) -> bool) -> usize {
        let mut l = None;
        until("somebody leads", || {
            l = (0..3).filter(|i| may(*i)).find(|i| group(&self.0[*i], "role") == "leader");
            l.is_some()
        });
        l.unwrap()
    }
    /// Waits until all servers have the same.
    fn agree(&self, key: &str) {
        let of = |s: &Server| s.client().ask(&["get", key]);
        until("all have the same", || of(&self.0[0]) == of(&self.0[1]) && of(&self.0[1]) == of(&self.0[2]));
    }
}
/// A line of GROUP INFO.
fn group(s: &Server, field: &str) -> String {
    let all = s.client().ask(&["group", "info"]);
    let line = all.lines().find_map(|l| l.strip_prefix("group_")?.strip_prefix(field)?.strip_prefix(':'));
    line.unwrap_or("").trim().into()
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
/// Sends a signal to a server.
fn signal(s: &Server, name: &str) {
    assert!(Command::new("kill").args([name, &s.p.id().to_string()]).status().unwrap().success());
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
    until("all have it", || l.iter().all(|s| s.client().ask(&["get", "a"]) == "1" && group(s, "whole") == "1"));
}
