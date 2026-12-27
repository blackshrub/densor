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
