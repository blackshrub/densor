//! Change Stream: files of the log that stay for clients which read older changes.
use crate::*;
use std::collections::BTreeMap;

/// The files of the log that only have changes, and what is in them.
fn files(s: &Server) -> BTreeMap<String, Vec<u8>> {
    let all = std::fs::read_dir(s.dir.join("appendonlydir")).unwrap().map(|e| e.unwrap());
    all.map(|e| (e.file_name().into_string().unwrap(), e.path()))
        .filter(|(n, _)| n.ends_with(".incr.aof"))
        .map(|(n, p)| (n, std::fs::read(p).unwrap()))
        .collect()
}
fn rewrite(s: &Server) {
    let mut c = s.client();
    let done = || s.info("aof_rewrite_in_progress") == "0" && s.info("aof_rewrite_scheduled") == "0";
    until("no other rewrite runs", done);
    assert!(c.ask(&["bgrewriteaof"]).starts_with("Background append only file rewriting"));
    until("the log has a new base", done);
    assert_eq!(s.info("aof_last_bgrewrite_status"), "ok");
}

/// The list of the log names the files that stay, so a start neither refuses them nor removes them.
#[test]
fn files_that_stay_for_the_stream_survive_a_restart() {
    let mut s = Server::start(&["--appendonly", "yes", "--appendfsync", "always", "--change-stream", "changes"]);
    let mut old: BTreeMap<String, Vec<u8>> = BTreeMap::new();
    for round in ["1", "2", "3"] {
        let mut c = s.client();
        let fill = "for i = 1, 500 do redis.call('set', ARGV[1] .. ':' .. i, i) end";
        assert_eq!(c.ask(&["eval", fill, "0", round]), "(nil)");
        assert_eq!(c.ask(&["incr", "rounds"]), round);
        rewrite(&s);
        assert_eq!(c.ask(&["rpush", "after", round]), round);
        let (now, digest) = (files(&s), c.ask(&["debug", "digest"]));
        assert_eq!(now.len(), old.len() + 1 + (round == "1") as usize, "{:?}", now.keys());
        for (name, b) in &old {
            assert!(now[name].starts_with(b), "{name} is another file");
        }
        // The first time it ends as it should, then without a word.
        if round == "1" {
            c.send(&["shutdown"]);
            until("it ends", || s.p.try_wait().unwrap().is_some());
        }
        s.crash();
        let mut c = s.client();
        assert_eq!(c.ask(&["debug", "digest"]), digest);
        assert_eq!(c.ask(&["dbsize"]), (round.parse::<usize>().unwrap() * 500 + 2).to_string());
        old = files(&s);
        for (name, b) in &now {
            assert!(old.get(name).is_some_and(|n| n.starts_with(b)), "{name} is gone or shorter");
        }
    }
    let log = std::fs::read_to_string(s.dir.join("log")).unwrap();
    assert!(!log.contains("does not account for") && !log.contains("can't be read"), "{log}");

    // Without the stream nobody needs them, and the next start does not miss them.
    assert_eq!(s.client().ask(&["config", "set", "change-stream", ""]), "OK");
    until("the older files are gone", || files(&s).len() == 1);
    s.crash();
    assert_eq!(s.client().ask(&["dbsize"]), "1502");
}
/// What the entries say, without their IDs.
fn read(c: &mut Client, words: &[&str]) -> Vec<String> {
    let all = c.ask(words);
    let mut v = vec![];
    for part in all.split(" command ").skip(1) {
        // The ID of the next entry is at the end.
        let words: Vec<&str> = part.split(' ').collect();
        let has_id = |w: &&str| w.split_once('-').is_some_and(|(a, b)| (a.len(), b.is_empty()) == (13, false));
        let n = words.len() - words.last().is_some_and(has_id) as usize;
        v.push(words[..n].join(" "));
    }
    v
}
#[test]
fn changes_are_read_as_a_stream() {
    let s = Server::start(&["--change-stream", "changes"]);
    let mut c = s.client();
    assert_eq!(c.ask(&["set", "a:1", "x"]), "OK");
    assert_eq!(c.ask(&["mset", "a:2", "y", "b:1", "z"]), "OK");
    assert_eq!(c.ask(&["del", "a:1", "b:1"]), "2");
    assert_eq!(c.ask(&["incr", "n"]), "1");
    let all =
        ["set key a:1 arg1 x", "set key a:2 arg1 y", "set key b:1 arg1 z", "del key a:1", "del key b:1", "incr key n"];
    assert_eq!(read(&mut c, &["xrange", "changes", "-", "+"]), all);
    let back: Vec<&str> = all.iter().rev().copied().collect();
    assert_eq!(read(&mut c, &["xrevrange", "changes", "+", "-"]), back);
    assert_eq!(read(&mut c, &["xrevrange", "changes", "+", "-", "count", "2"]), back[..2]);
    assert_eq!(read(&mut c, &["xread", "count", "3", "streams", "changes", "0"]), all[..3]);
    assert_eq!(read(&mut c, &["xread", "streams", "changes:b:*", "0"]), [all[2], all[4]]);
    // Reading changes nothing, and other databases have changes of their own.
    assert_eq!(c.ask(&["select", "1"]), "OK");
    assert!(read(&mut c, &["xrange", "changes", "-", "+"]).is_empty());
    assert_eq!(c.ask(&["select", "0"]), "OK");
    assert_eq!(read(&mut c, &["xread", "streams", "changes", "+"]), ["incr key n"]);
    assert_eq!(c.ask(&["xread", "block", "20", "streams", "changes", "$"]), "(nil)");
    assert!(c.ask(&["xrange", "changes", "1-1", "+"]).contains("the change stream begins at"));

    // Whoever waits gets the next change that fits, and a transaction as a whole.
    let mut waits = s.client();
    assert!(waits.send(&["xread", "block", "0", "streams", "changes:t*", "$"]));
    until("it waits", || s.info("blocked_clients") == "1");
    for words in [&["multi"][..], &["set", "other", "1"], &["set", "t1", "1"], &["set", "t2", "2"], &["exec"]] {
        c.ask(words);
    }
    let got = waits.answer().unwrap();
    assert!(got.contains("key t1 arg1 1") && got.contains("key t2 arg1 2") && !got.contains("other"), "{got}");

    // A client that goes away while it waits leaves nothing behind.
    let mut gone = s.client();
    assert!(gone.send(&["xread", "block", "0", "streams", "changes", "$"]));
    until("it waits", || s.info("blocked_clients") == "1");
    drop(gone);
    until("it is gone", || s.info("blocked_clients") == "0");
    assert_eq!(c.ask(&["ping"]), "PONG");
}
/// The IDs of entries stay after a restart, and a reader goes on where it was.
#[test]
fn readers_go_on_after_a_restart() {
    let mut s = Server::start(&["--appendonly", "yes", "--change-stream", "changes"]);
    let mut c = s.client();
    for i in 0..300 {
        assert_eq!(c.ask(&["set", &format!("k{i}"), &"v".repeat(3000)]), "OK");
        if i == 150 {
            rewrite(&s);
        }
    }
    let before = c.ask(&["xrange", "changes", "-", "+"]);
    let id = before.split(' ').next().unwrap().to_string();
    s.crash();
    let mut c = s.client();
    until("the older files are known", || c.ask(&["xrange", "changes", "-", "+"]) == before);
    assert_eq!(c.ask(&["set", "new", "1"]), "OK");
    let after = read(&mut c, &["xread", "streams", "changes", &id]);
    assert_eq!((after.len(), after.last().unwrap().as_str()), (300, "set key new arg1 1"));
}
/// Entries that an answer has, as pairs of an ID and what it says.
fn entries(text: &str) -> Vec<(String, String)> {
    let mut v: Vec<(String, String)> = vec![];
    for w in text.split(' ').filter(|w| !w.is_empty()) {
        match w.split_once('-') {
            Some((a, b)) if a.len() == 13 && !b.is_empty() && b.bytes().all(|c| c.is_ascii_digit()) => {
                v.push((w.into(), String::new()))
            }
            _ => {
                if let Some((_, s)) = v.last_mut() {
                    *s += if s.is_empty() { "" } else { " " };
                    *s += w;
                }
            }
        }
    }
    v
}
/// Consumers share the changes, confirm them, take over what another one left, and all of it survives a restart.
#[test]
fn groups_share_the_changes() {
    let mut s = Server::start(&["--appendonly", "yes", "--appendfsync", "always", "--change-stream", "changes"]);
    let mut c = s.client();
    c.ask(&["set", "before", "1"]);
    // Nobody has to make the stream first.
    assert_eq!(c.ask(&["xinfo", "groups", "changes"]), "");
    assert_eq!(c.ask(&["xgroup", "create", "changes", "g", "$"]), "OK");
    assert_eq!(c.ask(&["xgroup", "create", "changes:b*", "only", "0"]), "OK");
    assert!(c.ask(&["xgroup", "create", "changes", "g", "$"]).starts_with("BUSYGROUP"));
    for i in 1..=6 {
        c.ask(&["set", &format!("k{i}"), &i.to_string()]);
    }
    let read = |c: &mut Client, who: &str, n: &str, id: &str| {
        entries(&c.ask(&["xreadgroup", "group", "g", who, "count", n, "streams", "changes", id]))
    };
    let (a, b) = (read(&mut c, "a", "2", ">"), read(&mut c, "b", "2", ">"));
    let said = |l: &[(String, String)]| l.iter().map(|x| x.1.clone()).collect::<Vec<_>>();
    assert_eq!(said(&a), ["command set key k1 arg1 1", "command set key k2 arg1 2"]);
    assert_eq!(said(&b), ["command set key k3 arg1 3", "command set key k4 arg1 4"]);
    // What a consumer has not confirmed it can read again. That stops no transaction of others.
    let mut other = s.client();
    assert_eq!(other.ask(&["watch", "changes"]), "OK");
    assert_eq!(read(&mut c, "a", "10", "0"), a);
    assert_eq!(
        (other.ask(&["multi"]), other.ask(&["ping"]), other.ask(&["exec"])),
        ("OK".into(), "QUEUED".into(), "PONG".into())
    );
    assert_eq!(c.ask(&["xack", "changes", "g", &a[0].0]), "1");
    assert_eq!(read(&mut c, "a", "10", "0"), a[1..]);
    assert!(c.ask(&["xpending", "changes", "g"]).starts_with(&format!("3 {} {}", a[1].0, b[1].0)));
    // Another one takes it over, by name or because it waited for too long.
    assert_eq!(entries(&c.ask(&["xclaim", "changes", "g", "b", "0", &a[1].0])), a[1..]);
    assert_eq!(c.ask(&["xclaim", "changes", "g", "a", "3600000", &a[1].0]), "");
    let all = c.ask(&["xautoclaim", "changes", "g", "d", "0", "-", "count", "2"]);
    assert!(all.starts_with(&b[1].0), "the next one to look at comes first: {all}");
    assert_eq!(said(&entries(&all))[1..], [a[1].1.clone(), b[0].1.clone()]);
    assert_eq!(c.ask(&["xautoclaim", "changes", "g", "d", "0", &b[1].0, "justid"]).trim(), format!("0-0 {}", b[1].0));
    // A part of the stream has groups of its own.
    let only = ["xreadgroup", "group", "only", "x", "noack", "streams", "changes:b*", ">"];
    assert_eq!(said(&entries(&c.ask(&only))), ["command set key before arg1 1"]);
    assert_eq!(c.ask(&only), "(nil)");

    // The groups come back with the log, and with a snapshot under it.
    let pending = |c: &mut Client| {
        let l = c.ask(&["xpending", "changes", "g", "-", "+", "10"]);
        l.split(' ').enumerate().filter(|(i, _)| i % 4 != 2).map(|x| x.1.to_string()).collect::<Vec<_>>()
    };
    let was = pending(&mut c);
    assert_eq!(was.len(), 9, "{was:?}");
    for round in 0..2 {
        s.crash();
        c = s.client();
        assert_eq!(pending(&mut c), was, "round {round}");
        until("the older files are known", || c.ask(&["xrange", "changes", "-", "+", "count", "1"]).contains("before"));
        rewrite(&s);
    }
    assert_eq!(said(&read(&mut c, "d", "10", "0")), ["command set key k2 arg1 2", &b[0].1, &b[1].1]);
    assert_eq!(said(&read(&mut c, "a", "10", ">")), ["command set key k5 arg1 5", "command set key k6 arg1 6"]);
    // What groups do is no change of data, or their readers would have work for ever.
    assert_eq!(c.ask(&["xreadgroup", "group", "g", "a", "streams", "changes", ">"]), "(nil)");
    assert!(!c.ask(&["xrange", "changes", "-", "+"]).contains("xgroup"));

    // Those who wait get one change each, and hear when their group goes.
    let mut waits: Vec<Client> = (0..3).map(|_| s.client()).collect();
    for (i, w) in waits.iter_mut().enumerate() {
        w.send(&["xreadgroup", "group", "g", &format!("w{i}"), "count", "1", "block", "0", "streams", "changes", ">"]);
        until("it waits", || s.info("blocked_clients") == (i + 1).to_string());
    }
    c.ask(&["set", "one", "1"]);
    assert!(waits[0].answer().unwrap().ends_with("command set key one arg1 1"));
    c.ask(&["set", "two", "2"]);
    assert!(waits[1].answer().unwrap().ends_with("command set key two arg1 2"));
    assert_eq!(c.ask(&["xgroup", "destroy", "changes", "g"]), "1");
    assert!(waits[2].answer().unwrap().starts_with("NOGROUP"));
}
/// Only the server writes to the stream, and what cannot be answered is an error that says why.
#[test]
fn the_stream_can_only_be_read() {
    let s = Server::start(&["--change-stream", "changes"]);
    let mut c = s.client();
    c.ask(&["set", "k", "1"]);
    for words in [
        &["xadd", "changes", "*", "a", "b"][..],
        &["xdel", "changes", "1-1"],
        &["xtrim", "changes:k*", "maxlen", "0"],
        &["xsetid", "changes", "1-1"],
    ] {
        assert!(c.ask(words).contains("written by the server itself"), "{words:?}");
    }
    assert!(c.ask(&["xlen", "changes"]).contains("XINFO STREAM"));
    assert!(c.ask(&["xread", "streams", "changes", "k", "0", "0"]).contains("read by itself"));
    let late = format!("{}-0", 4_000_000_000_000u64);
    for words in [&["xread", "streams", "changes", &late][..], &["xgroup", "create", "changes", "g", &late]] {
        assert!(c.ask(words).contains("ahead of the time"), "{words:?}");
    }
    c.ask(&["multi"]);
    c.ask(&["xrange", "changes", "-", "+"]);
    assert!(c.ask(&["exec"]).contains("cannot be read in a transaction"));
    // First and last entry are known, and what nobody counts is not there.
    let info = c.ask(&["xinfo", "stream", "changes"]);
    assert!(info.contains("last-generated-id") && info.contains("groups 0 first-entry") && !info.contains("length"));
    assert_eq!(info.matches("command set key k arg1 1").count(), 2, "{info}");
    // The name must be free. Clients that wait hear that the stream is off.
    c.ask(&["rpush", "list", "1"]);
    assert!(c.ask(&["config", "set", "change-stream", "list"]).contains("has other data in the key 'list'"));
    assert_eq!(c.ask(&["config", "get", "change-stream"]), "change-stream changes");
    let mut w = s.client();
    w.send(&["xread", "block", "0", "streams", "changes", "$"]);
    until("it waits", || s.info("blocked_clients") == "1");
    assert_eq!(c.ask(&["config", "set", "change-stream", ""]), "OK");
    assert!(w.answer().unwrap().contains("turned off"));
}
/// Whoever may not read a key learns nothing about it here either.
#[test]
fn rights_count_for_the_stream() {
    let s = Server::start(&["--change-stream", "changes"]);
    let mut c = s.client();
    c.ask(&["mset", "a1", "1", "b1", "2"]);
    c.ask(&["acl", "setuser", "part", "on", "nopass", "+@all", "~changes:a*", "~changes:b?"]);
    c.ask(&["acl", "setuser", "all", "on", "nopass", "+@all", "~changes"]);
    let mut u = s.client();
    u.ask(&["auth", "part", "x"]);
    assert_eq!(read(&mut u, &["xread", "streams", "changes:a*", "0"]), ["set key a1 arg1 1"]);
    assert_eq!(read(&mut u, &["xread", "streams", "changes:b1", "0"]), ["set key b1 arg1 2"]);
    assert_eq!(read(&mut u, &["xread", "streams", "changes:b?", "0"]), ["set key b1 arg1 2"]);
    for key in ["changes", "changes:*", "changes:b*"] {
        assert!(u.ask(&["xread", "streams", key, "0"]).starts_with("NOPERM"), "{key}");
    }
    u.ask(&["auth", "all", "x"]);
    assert_eq!(read(&mut u, &["xread", "streams", "changes", "0"]).len(), 2);
}
/// Removals that nobody asked for say why they happened.
#[test]
fn removals_have_a_reason() {
    let s = Server::start(&["--change-stream", "changes"]);
    let mut c = s.client();
    c.ask(&["set", "short", "1", "px", "20"]);
    c.ask(&["hset", "h", "a", "1", "b", "2"]);
    c.ask(&["hpexpire", "h", "20", "fields", "1", "a"]);
    c.ask(&["set", "gone", "1"]);
    c.ask(&["del", "gone"]);
    until("both are over", || c.ask(&["exists", "short"]) == "0" && c.ask(&["hlen", "h"]) == "1");
    let all = read(&mut c, &["xrange", "changes", "-", "+"]);
    let has = |s: &str| all.iter().any(|x| x == s);
    assert!(has("del key short reason expired") && has("hdel key h arg1 a reason expired"), "{all:?}");
    assert!(has("del key gone"), "{all:?}");
    // The groups stay when memory is full, all else may go.
    assert_eq!(c.ask(&["xgroup", "create", "changes", "g", "$"]), "OK");
    c.ask(&["config", "set", "maxmemory-policy", "allkeys-random", "maxmemory", "1"]);
    until("the rest is gone", || c.ask(&["dbsize"]) == "1");
    assert_eq!(c.ask(&["type", "changes"]), "stream");
    assert!(c.ask(&["xrange", "changes", "-", "+"]).contains("reason evicted"));
}

/// All that a server shows of the changes from an ID on, in every database, with the IDs.
fn all(s: &Server, from: &str) -> String {
    let mut c = s.client();
    ["0", "1"].map(|db| c.ask(&["select", db]) + &c.ask(&["xrange", "changes", from, "+"])).join("|")
}
/// Waits until a replica has everything that its primary has.
fn follows(replica: &Server, primary: &Server) {
    until("the replica has everything", || {
        replica.info("master_link_status") == "up"
            && replica.info("slave_repl_offset") == primary.info("master_repl_offset")
    });
}
fn first(s: &Server) -> String {
    s.client().ask(&["xrange", "changes", "-", "+", "count", "1"]).split(' ').next().unwrap().into()
}
fn some_changes(i: usize, c: &mut Client) {
    let key = format!("load:{i}");
    c.ask(&["append", &key, "x"]);
    c.ask(&["multi"]);
    c.ask(&["set", &format!("{key}:big"), &"v".repeat(2000)]);
    c.ask(&["select", "1"]);
    c.ask(&["incr", &key]);
    c.ask(&["select", "0"]);
    c.ask(&["exec"]);
    c.ask(&["del", &format!("{key}:big"), "nothing"]);
}
/// Waits until the log of a replica has its base. What came between the copy and that is only in memory.
fn logs_all(replica: &Server) {
    let says = "Changes are safe in the append-only log from now on";
    until("its log is whole", || std::fs::read_to_string(replica.dir.join("log")).unwrap().contains(says));
}
/// A change has the same ID on every server, also when a replica came late, was gone for a while, or began again.
#[test]
fn replicas_show_the_same_changes() {
    let on = ["--appendonly", "yes", "--change-stream", "changes"];
    let s = Server::start(&on);
    let to = format!("127.0.0.1 {}", s.port);
    let mut r = meanwhile(&s, some_changes, || {
        let r = Server::start(&[&on[..], &["--replicaof", &to]].concat());
        until("it follows", || r.info("master_link_status") == "up");
        logs_all(&r);
        r
    });
    follows(&r, &s);
    assert!(all(&r, "-") == all(&s, &first(&r)), "the copy shows something else");
    let last = s.client().ask(&["xrevrange", "changes", "+", "-", "count", "1"]);
    let from = last.split(' ').next().unwrap();
    meanwhile(&s, some_changes, || until("there are more changes", || all(&r, from).len() > 1 << 20));
    let was = all(&s, from);

    // It goes on with a part of the stream, and what it has from before the crash is still there.
    meanwhile(&s, some_changes, || r.crash());
    follows(&r, &s);
    let now = all(&s, from);
    assert!(now.len() > was.len());
    until("the older files are known", || !all(&r, from).contains("begins at"));
    assert!(all(&r, from) == now, "after a crash the replica shows something else");
    // A new base of the log is no change, and the places stay the same.
    rewrite(&r);
    s.client().ask(&["set", "last", "1"]);
    follows(&r, &s);
    assert!(all(&r, from) == all(&s, from));
}
/// Consumers go on at the server that takes over: nothing is missing, nothing comes twice.
#[test]
fn groups_go_on_after_a_takeover() {
    let on = ["--change-stream", "changes"];
    let s = Server::start(&on);
    let r = Server::start(&[&on[..], &["--replicaof", &format!("127.0.0.1 {}", s.port)]].concat());
    until("it follows", || r.info("master_link_status") == "up");
    let mut c = s.client();
    assert_eq!(c.ask(&["xgroup", "create", "changes:job:*", "g", "$"]), "OK");
    let next = |c: &mut Client, id: &str, n: &str| {
        let words = ["xreadgroup", "group", "g", "w", "count", n, "streams", "changes:job:*", id];
        entries(&c.ask(&words))
    };
    (0..50).for_each(|i| assert_eq!(c.ask(&["set", &format!("job:{i}"), "1"]), "OK"));
    let done = next(&mut c, ">", "20");
    done.iter().for_each(|e| assert_eq!(c.ask(&["xack", "changes:job:*", "g", &e.0]), "1"));
    let left = next(&mut c, ">", "5");
    follows(&r, &s);
    drop(s);
    let mut c = r.client();
    assert!(c.ask(&["xreadgroup", "group", "g", "w", "streams", "changes:job:*", ">"]).starts_with("READONLY"));
    assert_eq!(c.ask(&["replicaof", "no", "one"]), "OK");
    c.ask(&["set", "job:50", "1"]);
    assert_eq!(next(&mut c, "0", "100"), left);
    let rest = next(&mut c, ">", "100");
    let all: Vec<_> = done.iter().chain(&left).chain(&rest).map(|e| e.1.clone()).collect();
    assert_eq!(all, (0..=50).map(|i| format!("command set key job:{i} arg1 1")).collect::<Vec<_>>());
    let ids: Vec<_> = done.iter().chain(&left).chain(&rest).map(|e| &e.0).collect();
    let number = |id: &String| id.split_once('-').map(|(a, b)| (a.parse::<u64>().unwrap(), b.parse::<u64>().unwrap()));
    assert!(ids.windows(2).all(|w| number(w[0]) < number(w[1])), "{ids:?}");
}
/// Says where two streams differ.
fn same(now: &str, was: &str) {
    if now != was {
        let at = now.bytes().zip(was.bytes()).take_while(|(a, b)| a == b).count();
        let part = |t: &str| {
            let l = t.as_bytes();
            String::from_utf8_lossy(&l[at.saturating_sub(80).min(l.len())..(at + 80).min(l.len())]).into_owned()
        };
        panic!("{} bytes, not {}, other from {at}: {:?}, not {:?}", now.len(), was.len(), part(now), part(was));
    }
}
/// A primary of another kind writes no marks with the time. Its changes can be read here all the same, and they keep
/// their IDs.
#[test]
fn changes_of_a_primary_without_marks() {
    let s = Server::start(&[]);
    let to = format!("127.0.0.1 {}", s.port);
    let mut r = Server::start(&["--appendonly", "yes", "--change-stream", "changes", "--replicaof", &to]);
    until("it follows", || r.info("master_link_status") == "up");
    logs_all(&r);
    let mut c = s.client();
    (0..1500).for_each(|i| assert_eq!(c.ask(&["set", &format!("k{i}"), &"v".repeat(2000)]), "OK"));
    follows(&r, &s);
    let was = all(&r, "-");
    assert_eq!(was.matches("command set key k").count(), 1500);
    let id = |n: usize| was.match_indices(" command set").nth(n).map(|x| was[..x.0].rsplit(['K', ' ']).next().unwrap());
    let (id, last) = (id(1300).unwrap(), id(1499).unwrap());
    assert_eq!(r.client().ask(&["xrange", "changes", id, "+"]).matches("command set").count(), 200);
    // Who asks at once waits for the older files, in both directions.
    r.crash();
    same(&all(&r, "-"), &was);
    r.crash();
    let back = r.client().ask(&["xrevrange", "changes", "+", "-"]);
    assert_eq!(back.matches("command set key k").count(), 1500);
    follows(&r, &s);
    let mut c = r.client();
    assert_eq!(c.ask(&["xrange", "changes", id, "+"]).matches("command set").count(), 200);
    // Once it leads, its own changes come behind them.
    assert_eq!(c.ask(&["replicaof", "no", "one"]), "OK");
    c.ask(&["set", "new", "1"]);
    assert_eq!(read(&mut c, &["xread", "streams", "changes", last]), ["set key new arg1 1"]);
}
/// The stream of another primary has other changes in the same places.
#[test]
fn a_replica_changes_its_primary() {
    let both = ["a", "b"].map(|_| Server::start(&["--repl-diskless-sync-delay", "0"]));
    let r = Server::start(&["--change-stream", "changes"]);
    // Somebody waits all the time, so what was read last stays at hand.
    let mut waits = r.client();
    waits.send(&["xread", "block", "0", "streams", "changes:none", "$"]);
    for (s, v) in both.iter().zip(["a", "b"]) {
        assert_eq!(r.client().ask(&["replicaof", "127.0.0.1", &s.port.to_string()]), "OK");
        until("it follows", || r.info("master_link_status") == "up" && s.info("connected_slaves") == "1");
        let mut c = s.client();
        (0..700).for_each(|i| assert_eq!(c.ask(&["set", &format!("k{i}"), &v.repeat(2000)]), "OK"));
        follows(&r, s);
        for _ in 0..2 {
            let now = all(&r, "-");
            assert_eq!(now.matches(&format!(" arg1 {v}")).count(), 700, "from {v}: {}", &now[..200.min(now.len())]);
            assert_eq!(now.matches("command set").count(), 700);
        }
    }
}
/// In a group nobody sees a change that can still be taken back.
#[test]
fn a_group_shows_only_what_stays() {
    let g = crate::group::Three::start(&["--change-stream", "changes", "--group-patience", "1000"]);
    let l = g.leader(|_| true);
    let mut c = g.0[l].client();
    (0..20).for_each(|i| assert_eq!(c.ask(&["set", &format!("k{i}"), "1"]), "OK"));
    let shows = |s: &Server| s.client().try_ask(&["xrange", "changes", "-", "+"]).unwrap_or_default();
    let has = |s: &Server| read(&mut s.client(), &["xrange", "changes", "-", "+"]).len();
    until("all show the same", || g.0.iter().all(|s| has(s) == 20 && shows(s) == shows(&g.0[l])));
    let was = shows(&g.0[l]);

    let signal = |i: usize, what: &str| {
        assert!(Command::new("kill").args([what, &g.0[i].p.id().to_string()]).status().unwrap().success())
    };
    let others: Vec<usize> = (0..3).filter(|i| *i != l).collect();
    others.iter().for_each(|i| signal(*i, "-STOP"));
    // The signal comes to one thread after the other.
    let stands = |i: &usize| {
        let all = std::fs::read_dir(format!("/proc/{}/task", g.0[*i].p.id())).unwrap();
        all.map(|t| std::fs::read_to_string(t.unwrap().path().join("stat")).unwrap())
            .all(|s| s.rsplit_once(')').unwrap().1.starts_with(" T"))
    };
    until("they stand still", || others.iter().all(stands));
    c.send(&["set", "alone", "1"]);
    let start = Instant::now();
    while start.elapsed() < Duration::from_millis(1500) {
        assert!(!shows(&g.0[l]).contains("alone"), "a change that nobody confirmed");
    }
    others.iter().for_each(|i| signal(*i, "-CONT"));
    // They choose one leader after the other now, and who stops leading ends its connections.
    let write = |key: &str| {
        let ok = || g.0[g.leader(|_| true)].client().try_ask(&["set", key, "1"]).as_deref() == Some("OK");
        until("a leader takes it", ok);
        g.agree(key);
    };
    write("after");
    // Who was ahead alone may have to take a whole copy, and its stream begins there. From then on all have the same.
    write("last");
    let there = g.0[0].client().ask(&["get", "alone"]) == "1";
    until("all show the same", || {
        let place = |s: &Server| {
            let id = first(s);
            id.split_once('-').map(|(ms, at)| (ms.parse::<u64>().unwrap(), at.parse::<u64>().unwrap()))
        };
        let Some((ms, at)) = g.0.iter().map(place).collect::<Option<Vec<_>>>().and_then(|l| l.into_iter().max()) else {
            return false;
        };
        let now: Vec<String> = g.0.iter().map(|s| all(s, &format!("{ms}-{at}"))).collect();
        now[0].contains("key last") && now.iter().all(|n| *n == now[0])
    });
    let whole = g.0.iter().map(shows).find(|n| n.starts_with(&was)).expect("one that has everything");
    assert_eq!(whole.contains("alone"), there, "{whole}");
}
/// A group for which nothing comes stays where the stream is, also when all that was there before is gone.
#[test]
fn a_group_without_news_keeps_its_place() {
    let on = ["--change-stream", "changes", "--change-stream-size", "4mb", "--appendonly", "yes"];
    let mut s = Server::start(&on);
    let mut c = s.client();
    assert_eq!(c.ask(&["xgroup", "create", "changes:rare:*", "g", "$"]), "OK");
    let read = ["xreadgroup", "group", "g", "w", "streams", "changes:rare:*", ">"];
    let fill = |c: &mut Client| {
        (0..100).for_each(|i| assert_eq!(c.ask(&["set", &format!("k{i}"), &"v".repeat(20_000)]), "OK"))
    };
    // One consumer asks again and again, then another one waits all the time.
    for _ in 0..12 {
        fill(&mut c);
        rewrite(&s);
        assert_eq!(c.ask(&read), "(nil)");
    }
    let mut waits = s.client();
    waits.send(&["xreadgroup", "group", "g", "x", "block", "0", "streams", "changes:rare:*", ">"]);
    until("it waits", || s.info("blocked_clients") == "1");
    for _ in 0..12 {
        fill(&mut c);
        rewrite(&s);
    }
    until("the oldest changes are gone", || c.ask(&["xrange", "changes", "1-1", "+"]).contains("begins at"));
    c.ask(&["set", "rare:1", "1"]);
    assert!(waits.answer().unwrap().ends_with("command set key rare:1 arg1 1"));
    // The place is in the log, so it stays after a restart.
    s.crash();
    let mut c = s.client();
    c.ask(&["set", "rare:2", "1"]);
    until("the older files are known", || !c.ask(&["xrange", "changes", "-", "+", "count", "1"]).is_empty());
    let got = c.ask(&read);
    assert!(got.ends_with("command set key rare:2 arg1 1"), "{got}");
}
/// INFO says how far each group is.
#[test]
fn info_about_the_stream_and_its_groups() {
    let mut s = Server::start(&["--change-stream", "changes", "--appendonly", "yes"]);
    let mut c = s.client();
    assert_eq!(s.info("change_stream"), "changes");
    assert_eq!(c.ask(&["xgroup", "create", "changes", "all", "$"]), "OK");
    assert_eq!(c.ask(&["xgroup", "create", "changes:rare:*", "some", "$"]), "OK");
    let line = |s: &Server, i: usize| s.info(&format!("change_stream_group{i}"));
    let behind = |l: &str| l.rsplit_once("behind_ms=").map_or(-1, |x| x.1.parse::<i64>().unwrap());
    until("both are there", || s.info("change_stream_groups") == "2");
    c.ask(&["set", "a", "1"]);
    sleep(Duration::from_millis(300));
    c.ask(&["set", "a", "2"]);
    until("it is behind", || behind(&line(&s, 0)) >= 300);
    let one = line(&s, 0);
    assert!(one.starts_with("db=0,stream=changes,group=all,consumers=0,pending=0,last_id="), "{one}");
    assert!(line(&s, 1).contains("stream=changes:rare:*,group=some,"));
    // Whoever has read everything is not behind, even if nothing was for it.
    assert!(c.ask(&["xreadgroup", "group", "all", "w", "streams", "changes", ">"]).contains("arg1 2"));
    assert_eq!(c.ask(&["xreadgroup", "group", "some", "w", "streams", "changes:rare:*", ">"]), "(nil)");
    let mut waits = s.client();
    waits.send(&["xreadgroup", "group", "some", "w", "block", "0", "streams", "changes:rare:*", ">"]);
    c.ask(&["set", "a", "3"]);
    until("only the first is behind", || behind(&line(&s, 1)) == 0 && line(&s, 0).contains("consumers=1,pending=2,"));
    // They are known after a start too, before anybody reads.
    s.crash();
    until("both are there again", || s.info("change_stream_groups") == "2");
    assert!(line(&s, 0).contains("group=all,consumers=1,pending=2,"));
    let mut c = s.client();
    assert_eq!(c.ask(&["config", "set", "change-stream", ""]), "OK");
    assert_eq!(s.info("change_stream"), "");
}
/// What memory has no more comes from the file that is being written, between the checksums in it, and one change can be
/// larger than everything that is read at a time.
#[test]
fn older_changes_come_from_the_file_that_is_written() {
    let s = Server::start(&["--appendonly", "yes", "--change-stream", "changes"]);
    let mut c = s.client();
    let value = |i: usize| format!("{i}:{}", "v".repeat(60_000 + i));
    let big = "b".repeat(20 << 20);
    for i in 0..500 {
        assert_eq!(c.ask(&["set", "k", &value(i)]), "OK");
        if i == 250 {
            assert_eq!(c.ask(&["set", "big", &big]), "OK");
        }
    }
    until("checksums are in the file", || {
        files(&s).len() == 1 && files(&s).values().all(|b| b.windows(5).filter(|w| *w == b"#SUM:").count() > 1)
    });
    let (mut from, mut all) = ("0".to_string(), vec![]);
    loop {
        let l = entries(&c.ask(&["xread", "count", "70", "streams", "changes", &from]));
        let Some(last) = l.last() else { break };
        from = last.0.clone();
        all.extend(l.into_iter().map(|e| e.1));
    }
    let mut should: Vec<String> = (0..500).map(|i| format!("command set key k arg1 {}", value(i))).collect();
    should.insert(251, format!("command set key big arg1 {big}"));
    assert_eq!(all.len(), should.len());
    assert!(all.iter().zip(&should).all(|(a, b)| a == b), "an entry says something else");
}

/// An answer with all of its bytes.
enum Reply {
    Text(Vec<u8>),
    List(Vec<Reply>),
}
impl Reply {
    fn list(self) -> Vec<Reply> {
        if let Reply::List(l) = self { l } else { vec![] }
    }
    fn text(self) -> Vec<u8> {
        if let Reply::Text(b) = self { b } else { vec![] }
    }
}
/// Reads an answer with any bytes in it.
fn reply(c: &mut Client) -> Reply {
    let mut l = String::new();
    c.0.read_line(&mut l).unwrap();
    let n = l[1..].trim_end().parse::<i64>().unwrap_or(0).max(0) as usize;
    match l.as_bytes()[0] {
        b'$' if !l.starts_with("$-1") => {
            let mut b = vec![0; n + 2];
            c.0.read_exact(&mut b).unwrap();
            b.truncate(n);
            Reply::Text(b)
        }
        b'*' => Reply::List((0..n).map(|_| reply(c)).collect()),
        _ => Reply::Text(l.trim_end().into()),
    }
}
/// A request with any bytes in it, behind others.
fn add(b: &mut Vec<u8>, words: &[impl AsRef<[u8]>]) {
    b.extend(format!("*{}\r\n", words.len()).as_bytes());
    for w in words.iter().map(|w| w.as_ref()) {
        b.extend([format!("${}\r\n", w.len()).as_bytes(), w, b"\r\n"].concat());
    }
}
fn bytes(c: &mut Client, words: &[impl AsRef<[u8]>]) -> Reply {
    let mut b = vec![];
    add(&mut b, words);
    c.0.get_mut().write_all(&b).unwrap();
    reply(c)
}
fn right(said: &Reply, words: &str) {
    if let Reply::Text(b) = said {
        assert!(!b.starts_with(b"-"), "{words}: {}", String::from_utf8_lossy(b));
    }
}
/// Every command that writes, in the words of a client. A line that begins with `1:` is for database 1.
const WRITES: &str = "
set s v | set s:nx v nx | set s:ex v ex 5000 | setnx s:2 v | setex s:3 5000 v | psetex s:4 5000000 v | getset s w
append s more | setrange s 10 far | incr n | incrby n 5 | decr n | decrby n 2 | incrbyfloat f 1.5 | getex s ex 4000
getex s persist | mset m1 a m2 b | msetnx m3 a m4 b | msetex 2 mx1 a mx2 b ex 5000 | msetex 1 mx1 c xx keepttl
increx ix ex 5000 byint 3 | set d1 v | delifeq d1 v | set d2 v | delex d2 ifeq v | set d3 v | getdel d3 | set lock me
setbit bits 100 1 | bitfield bits set u8 0 200 incrby i5 8 3 | bitop or bits2 bits s | bitop not bits3 bits
pfadd h1 a b c | pfadd h2 c d | pfmerge h3 h1 h2
hset h a 1 b 2 c 3 | hsetnx h d 4 | hmset h e 5 f 6 | hincrby h a 4 | hincrbyfloat h b 0.5 | hdel h c
hexpire h 5000 fields 1 a | hpexpire h 5000000 fields 1 b | hexpireat h 4000000000 fields 1 d
hpexpireat h 4000000000000 fields 1 e | hpersist h fields 1 e | hsetex h ex 5000 fields 2 g 7 i 8
hgetex h ex 6000 fields 1 g | hgetdel h fields 1 i
rpush l a b c d e f g h | lpush l z | rpushx l y | lpushx l x | linsert l before c b2 | lset l 0 first | lrem l 1 d
ltrim l 0 8 | lpop l | rpop l 2 | rpush l2 1 2 3 4 5 6 7 8 9 | lmove l l2 left right | rpoplpush l2 l
lmpop 2 none l2 left count 2 | blpop l2 0 | brpop l2 0 | blmove l2 l right left 0 | brpoplpush l2 l 0
blmpop 0 1 l2 left count 1 | sort l alpha store sorted
sadd a 1 2 3 4 5 6 | sadd b 4 5 6 7 | sadd words x y z u v w | srem a 1 | spop words 2 | smove words a none
smove b a 7 | sinterstore si a b | sunionstore su a b | sdiffstore sd a b | sadd one x | spop one
zadd z 1 a 2 b 3 c 4 d 5 e 6 f 7 g 8 h 9 i | zadd z xx ch incr 2 a | zincrby z 1.5 b | zrem z c | zpopmin z | zpopmax z 1
zmpop 1 z min count 1 | bzpopmin z 0 | bzpopmax z 0 | bzmpop 0 1 z max count 1 | zadd y 1 a 2 b 3 c 4 d 5 e 6 f
zremrangebyscore y 1 1 | zremrangebyrank y 0 0 | zadd lex 0 a 0 b 0 c 0 d | zremrangebylex lex [a [b
zunionstore zu 2 y z weights 2 1 | zinterstore zi 2 y y aggregate max | zdiffstore zd 2 y lex
zrangestore zr y 0 1 | geoadd g 13.361389 38.115556 Palermo 15.087269 37.502669 Catania
geosearchstore g2 g fromlonlat 15 37 byradius 200 km storedist | georadius g 15 37 200 km store g3
georadiusbymember g Palermo 200 km store g4
xadd x 1-1 f v | xadd x 1-2 f v2 g w | xadd x * f any | xadd x maxlen 4 5000000000000-0 f v | xgroup create x gr 0
xgroup createconsumer x gr idle | xgroup delconsumer x gr idle | xreadgroup group gr me count 3 streams x >
xack x gr 1-1 | xclaim x gr you 0 1-2 | xautoclaim x gr me 0 1-2 count 1 | xgroup create x gone $ | xgroup destroy x gone
xgroup create new gr $ mkstream | xgroup setid x gr 1-2 | xdel x 1-1 | xackdel x gr ids 1 1-2 | xadd x 5000000000001-0 a b
xadd x 5000000000002-0 a b | xdelex x delref ids 1 5000000000001-0 | xsetid x 5000000000009-0 | xtrim x maxlen 2
expire s 5000 | pexpire f 5000000 | expireat n 4000000000 | pexpireat l 4000000000000 | persist l
copy s s:copy | copy z1:none none | rename s:2 s:renamed | renamenx s:3 s:first | unlink s:4 | del m1 m2 nothing
set away 1 | move away 1 | copy l l:other db 1 | 1: rpush l:other more | 1: set only1 v | 1: move only1 0
eval #big 1 big | eval #big 1 big:gone | del big:gone | set soon v px 1 | hset soon:h a 1 b 2 | hpexpire soon:h 1 fields 1 a
1: hset one f v | swapdb 0 1 | set after swap | 1: append s back | swapdb 0 1 | 1: flushdb | 1: set last v
";
/// The same for clients of Memcached.
const MEMCACHED: &str = "set mc 5 0 5|value|append mc 0 0 4|more|touch mc 5000|gat 6000 mc|ms mc2 2|10|incr mc2 5|ma mc2 D7\
    |mg mc2 v T900|ms mc3 1|x|md mc3|set mc4 0 0 1|x|delete mc4|";
/// A copy of a server can be made from its changes alone, with every command that writes.
#[test]
fn a_copy_can_be_made_from_the_changes() {
    let [port] = &super::http::free_ports::<1>();
    let s = Server::start(&["--change-stream", "changes", "--databases", "2", "--memcached-port", port]);
    let to = Server::start(&["--databases", "2"]);
    let away = Server::start(&[]);
    let mut c = s.client();
    let big = "for i = 1, 3000 do local v = i .. string.rep('v', i % 90) for _, x in ipairs({{'hset', ':h', i}, \
        {'sadd', ':s'}, {'zadd', ':z', i / 7}, {'rpush', ':l'}, {'xadd', ':x', '1-' .. i, 'f'}}) do redis.call(x[1], \
        KEYS[1] .. x[2], unpack({x[3] or v, x[3] and v, x[4] and v}, 1, x[4] and 3 or x[3] and 2 or 1)) end end";
    fn run(c: &mut Client, words: &[&[u8]]) {
        right(&bytes(c, words), &String::from_utf8_lossy(&words.join(&b' ')));
    }
    // Twice, so that the second time most keys are there. The first time each line of it is a transaction.
    for round in 0..2 {
        c.ask(&["flushall"]);
        for line in WRITES.lines() {
            let blocks = line.contains("0 | b") || line.contains("swapdb") || line.contains("soon");
            if round == 0 && !blocks {
                c.ask(&["multi"]);
            }
            for l in line.split('|').map(str::trim).filter(|l| !l.is_empty()) {
                let (db, l) = l.strip_prefix("1: ").map_or(("0", l), |l| ("1", l));
                c.ask(&["select", db]);
                run(&mut c, &l.split(' ').map(|w| if w == "#big" { big } else { w }.as_bytes()).collect::<Vec<_>>());
                c.ask(&["select", "0"]);
            }
            if round == 0 && !blocks {
                let said = c.ask(&["exec"]);
                assert!(!said.contains("ERR") && !said.contains("WRONGTYPE"), "{line}: {said}");
            }
        }
    }
    let said = super::memcached::talk(port, &[&MEMCACHED.replace('|', "\r\n")]);
    assert!(!said.contains("ERR"), "{said}");
    for (name, key) in [("restore", "l:again"), ("restore-asking", "h:again")] {
        let was = bytes(&mut c, &["dump", &key[..1]]).text();
        run(&mut c, &[name.as_bytes(), key.as_bytes(), b"0", &was]);
    }
    run(&mut c, &["migrate", "127.0.0.1", &away.port.to_string(), "lock", "0", "5000"].map(str::as_bytes));
    let mut waits = s.client();
    waits.send(&["blpop", "later", "0"]);
    until("it waits", || s.info("blocked_clients") == "1");
    c.ask(&["rpush", "later", "1", "2"]);
    assert_eq!(waits.answer().unwrap(), "later 1");
    until("what is over is gone", || c.ask(&["exists", "soon"]) == "0" && c.ask(&["hexists", "soon:h", "a"]) == "0");

    // Not tried: they need a cluster, are for tests, or change no key.
    let but =
        ["cluster|flushslot", "pfdebug", "function|delete", "function|flush", "function|load", "function|restore"];
    let (all, done) = (c.ask(&["command", "list", "filterby", "aclcat", "write"]), c.ask(&["info", "commandstats"]));
    let tried = |w: &str| done.contains(&format!("cmdstat_{w}:"));
    let missing: Vec<&str> = all.split(' ').filter(|w| !tried(w) && !but.contains(w)).collect();
    assert!(missing.is_empty(), "nobody tries {missing:?}");

    // The IDs give one order for the changes of both databases. What is about both comes in both, with the same ID.
    let mut changes = BTreeMap::new();
    for db in ["0", "1"] {
        c.ask(&["select", db]);
        let mut from = b"0".to_vec();
        loop {
            let words = [&b"xread"[..], b"count", b"1000", b"streams", b"changes", &from];
            let Some(Reply::List(mut stream)) = bytes(&mut c, &words).list().pop() else { break };
            for e in stream.pop().unwrap().list() {
                let mut e = e.list();
                let (fields, id) = (e.pop().unwrap().list(), e.pop().unwrap().text());
                let text = String::from_utf8(id.clone()).unwrap();
                let (ms, place) = text.split_once('-').unwrap();
                let place = (ms.parse::<u64>().unwrap(), place.parse::<u64>().unwrap());
                let fields: Vec<Vec<u8>> = fields.into_iter().map(Reply::text).collect();
                changes.entry(place).or_insert((db, fields));
                from = id;
            }
        }
    }
    let mut c2 = to.client();
    let mut orders: Vec<Vec<Vec<u8>>> = vec![];
    for (db, f) in changes.into_values() {
        let (mut words, mut key, mut db) = (vec![], None, db.as_bytes().to_vec());
        for p in f.chunks_exact(2) {
            match &p[0][..] {
                b"key" => key = Some(p[1].clone()),
                b"reason" => {}
                b"database" => db = p[1].clone(),
                _ => words.push(p[1].clone()),
            }
        }
        // The key is the first word behind the command, but for two of them.
        if let Some(k) = key {
            words.insert(if [&b"xgroup"[..], b"bitop"].contains(&&words[0][..]) { 2 } else { 1 }, k);
        }
        orders.extend([vec![b"select".to_vec(), db], words]);
    }
    // Many at once, so that it takes a moment only.
    for l in orders.chunks(200) {
        let mut b = vec![];
        l.iter().for_each(|w| add(&mut b, w));
        c2.0.get_mut().write_all(&b).unwrap();
        l.iter().for_each(|w| right(&reply(&mut c2), &String::from_utf8_lossy(&w.join(&b' '))));
    }
    for db in ["0", "1"] {
        (c.ask(&["select", db]), c2.ask(&["select", db]));
        let keys = c.ask(&["keys", "*"]);
        for k in keys.split(' ').filter(|k| !k.is_empty()) {
            let mut look = |words: &[&str]| assert_eq!(c2.ask(words), c.ask(words), "{words:?} in database {db}");
            look(&["type", k]);
            look(&["debug", "digest-value", k]);
            look(&["pexpiretime", k]);
        }
        let hash = ["hpexpiretime", "h", "fields", "6", "a", "b", "d", "e", "f", "g"];
        for words in [&["dbsize"][..], &hash, &["xpending", "x", "gr"], &["xinfo", "groups", "x"]] {
            assert_eq!(c2.ask(words), c.ask(words), "{words:?} in database {db}");
        }
    }
    assert!(to.client().ask(&["debug", "digest"]) == s.client().ask(&["debug", "digest"]));
}
