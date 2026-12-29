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
    let mut s = Server::start(&["--change-stream", "changes"]);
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
