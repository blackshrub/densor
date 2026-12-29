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
