//! `--audit-file`: who logged in, was refused or ran an administrative command, and `--check-audit`, which proves it.
use super::*;

/// What the check says, with its exit code.
fn check(file: &PathBuf, key: &[&str]) -> (String, i32) {
    let mut c = Command::new(env!("CARGO_BIN_EXE_densor-server"));
    let o = c.arg("--check-audit").args(key).arg(file).output().unwrap();
    (String::from_utf8([o.stdout, o.stderr].concat()).unwrap(), o.status.code().unwrap())
}
/// Ends the server in the usual way and gives the lines that it wrote.
fn end(s: &mut Server) -> Vec<String> {
    s.client().send(&["shutdown", "nosave"]);
    s.p.wait().unwrap();
    std::fs::read_to_string(s.dir.join("audit.log")).unwrap().lines().map(String::from).collect()
}
#[test]
fn audit_tells_who_did_what_and_shows_every_change() {
    let mut s = Server::start(&["--audit-file", "audit.log"]);
    let file = s.dir.join("audit.log");
    let mut c = s.client();
    c.ask(&["acl", "setuser", "alice", "on", ">secretword", "~a:*", "+@all"]);
    assert!(c.ask(&["auth", "alice", "wrongword"]).contains("WRONGPASS"));
    assert_eq!(c.ask(&["auth", "alice", "secretword"]), "OK");
    assert_eq!(c.ask(&["config", "set", "masterauth", "secretword"]), "OK");
    assert!(c.ask(&["get", "b:1"]).contains("NOPERM"));
    for words in [&["multi"][..], &["config", "set", "maxmemory-samples", "7"], &["exec"]] {
        c.ask(words);
    }
    assert_eq!(s.info("audit_errors"), "0");
    s.crash();
    let l = end(&mut s);
    let has = |words: &[&str]| {
        let at = l.iter().position(|l| words.iter().all(|w| l.contains(w)));
        at.unwrap_or_else(|| panic!("no line with {words:?}: {l:#?}"))
    };
    has(&[r#""event":"denied","user":"alice""#, r#""reason":"auth""#]);
    has(&[r#""event":"denied","user":"alice""#, r#""reason":"key","object":"b:1""#]);
    has(&[r#""event":"command","user":"alice""#, r#"["config","set","masterauth","(redacted)"]"#]);
    has(&[r#""event":"command","user":"alice""#, r#""maxmemory-samples","7""#]);
    has(&[r#""event":"start""#]);
    // A user without any limit takes the short way through the server.
    has(&[r#""event":"command","user":"default""#, r#"["acl","setuser","alice","on","(redacted)","~a:*","+@all"]"#]);
    let all = l.concat();
    assert!(!all.contains("secretword") && !all.contains("wrongword"), "a password: {l:#?}");

    let (t, code) = check(&file, &[]);
    assert_eq!(code, 0, "{t}");
    let key = t.lines().find_map(|l| l.strip_prefix("key ")).unwrap().trim();
    assert_eq!(check(&file, &["--key", key]).1, 0);
    assert_eq!(check(&s.dir.join("none"), &[]).1, 2);
    let wrong = |n: usize, key: &[&str], change: &dyn Fn(&mut Vec<String>)| {
        let mut l = l.clone();
        change(&mut l);
        std::fs::write(&file, l.join("\n") + "\n").unwrap();
        let (t, code) = check(&file, key);
        assert!(code == 1 && t.contains(&format!("line {n} is wrong")), "line {n}, {code}: {t}");
    };
    let at = has(&[r#""event":"login""#]);
    wrong(1, &["--key", "00"], &|_| ());
    wrong(at + 1, &[], &|l| l[at] = l[at].replace("alice", "alicf"));
    wrong(at + 1, &[], &|l| drop(l.remove(at)));
    wrong(at + 1, &[], &|l| l.swap(at, at + 1));
    // The seal of another server.
    let theirs = end(&mut Server::start(&["--audit-file", "audit.log"]));
    let seal = |l: &[String]| l.iter().position(|l| l.contains(r#""event":"seal""#)).unwrap();
    let signature = |l: &str| l.split('"').nth(13).unwrap().to_string();
    let (i, new) = (seal(&l), signature(&theirs[seal(&theirs)]));
    wrong(i + 1, &[], &|l| l[i] = l[i].replace(&signature(&l[i]), &new));
}

/// Lines of the record so far.
fn lines(s: &Server) -> Vec<String> {
    std::fs::read_to_string(s.dir.join("audit.log")).unwrap().lines().map(String::from).collect()
}
#[test]
fn audit_tells_who_touched_a_watched_key() {
    let mut s = Server::start(&["--audit-file", "audit.log", "--audit-keys", "patient:* card:?"]);
    let mut c = s.client();
    c.ask(&["mset", "patient:1", "secretvalue", "other", "2", "card:7", "secretvalue"]);
    c.ask(&["get", "other"]);
    c.ask(&["get", "card:10"]);
    c.ask(&["get", "patient:1"]);
    for words in [&["multi"][..], &["hset", "patient:2", "name", "secretvalue"], &["exec"]] {
        c.ask(words);
    }
    c.ask(&["eval", "redis.call('slowlog', 'len') return redis.call('get', KEYS[1])", "1", "patient:3"]);
    c.ask(&["config", "set", "audit-keys", ""]);
    c.ask(&["get", "patient:4"]);
    c.ask(&["config", "set", "audit-events", "login"]);
    c.ask(&["config", "get", "port"]);
    assert!(c.ask(&["config", "set", "audit-events", "login lunch"]).contains("must be one of"));
    let l = end(&mut s);
    let keys: Vec<&str> =
        l.iter().filter_map(|l| Some(l.split_once(r#""event":"access""#)?.1.split_once(r#""command":"#)?.1)).collect();
    let keys: Vec<&str> = keys.iter().map(|l| l.split_once(r#","before""#).unwrap().0).collect();
    let want = [
        r#""mset","keys":["patient:1","card:7"]"#,
        r#""get","keys":["patient:1"]"#,
        r#""hset","keys":["patient:2"]"#,
        r#""eval","keys":["patient:3"]"#,
        r#""get","keys":["patient:3"]"#,
    ];
    assert_eq!(keys, want, "{l:#?}");
    assert!(!l.concat().contains("secretvalue"));
    let words: Vec<&String> = l.iter().filter(|l| l.contains(r#""event":"command""#)).collect();
    assert!(words[0].contains(r#"["slowlog","len"]"#), "a script leaves lines too: {words:#?}");
    assert!(words.last().unwrap().contains(r#"["config","set","audit-events","login"]"#), "{words:#?}");
    assert_eq!(check(&s.dir.join("audit.log"), &[]).1, 0);
}
#[test]
fn audit_puts_long_files_aside_and_counts_a_flood_of_refusals() {
    let mut s = Server::start(&["--audit-file", "audit.log", "--audit-file-size", "100kb"]);
    let (mut c, mut flood) = (s.client(), s.client());
    assert_eq!(c.ask(&["config", "set", "requirepass", "p"]), "OK");
    for _ in 0..3000 {
        flood.ask(&["auth", "wrong"]);
    }
    let info = c.ask(&["info", "stats"]);
    let left: u64 = info.lines().find_map(|l| l.strip_prefix("audit_left_out:")?.parse().ok()).unwrap();
    assert!((1900..=2000).contains(&left), "{left} refusals without a line");
    let old = s.dir.join("audit.log.000001");
    until("the long file is put aside", || old.exists());
    c.ask(&["config", "set", "maxmemory-samples", "6"]);
    // A flood that takes longer than a second has a line for each second, and the last one can be in the next file.
    let said = |s: &Server| {
        let all = std::fs::read_to_string(&old).unwrap() + &std::fs::read_to_string(s.dir.join("audit.log")).unwrap();
        let l = all.split(r#""event":"left-out","denied":"#).skip(1).map(|l| l.split(',').next().unwrap());
        l.map(|n| n.parse::<u64>().unwrap()).sum::<u64>()
    };
    // What a server counted in its last second goes with it when it is killed.
    until("the last second has its line", || said(&s) == left);
    s.crash();
    let l = lines(&s);
    assert!(l[0].contains(r#""event":"begin""#) && l.last().unwrap().contains(r#""event":"start""#), "{l:#?}");
    until("a seal", || lines(&s).last().unwrap().contains(r#""event":"seal""#));
    let mut c = Command::new(env!("CARGO_BIN_EXE_densor-server"));
    let o = c.arg("--check-audit").arg(&old).arg(s.dir.join("audit.log")).output().unwrap();
    let t = String::from_utf8(o.stdout).unwrap();
    assert!(o.status.success() && t.starts_with("whole: line 1 to "), "{t}");
    assert_eq!(said(&s), left);
}
#[test]
fn audit_strict_refuses_what_would_be_missing() {
    let mut s = Server::start(&["--audit-file", "audit.log", "--audit-keys", "patient:*"]);
    let mut c = s.client();
    c.ask(&["acl", "setuser", "alice", "on", ">p", "~*", "+@all"]);
    // No file of this process can grow any more.
    let limit =
        |n: &str| Command::new("prlimit").args(["--pid", &s.p.id().to_string(), &format!("--fsize={n}")]).status();
    if !limit("1:unlimited").is_ok_and(|s| s.success()) {
        return;
    }
    assert_eq!(c.ask(&["config", "set", "maxmemory-samples", "6"]), "OK", "without audit-strict everything goes on");
    c.ask(&["config", "set", "audit-strict", "yes"]);
    for words in [&["config", "get", "port"][..], &["auth", "alice", "p"], &["set", "patient:1", "x"]] {
        assert!(c.ask(words).contains("MISCONF The audit file"), "{words:?}");
    }
    assert_eq!(c.ask(&["set", "other", "x"]), "OK");
    limit("unlimited:unlimited").unwrap();
    assert_eq!(c.ask(&["auth", "alice", "p"]), "OK");
    assert_eq!(c.ask(&["get", "patient:1"]), "(nil)");
    end(&mut s);
    assert_eq!(check(&s.dir.join("audit.log"), &[]).1, 0);
}

#[test]
fn audit_tells_who_logged_in_over_http() {
    let [port] = &crate::http::free_ports::<1>();
    let mut s = Server::start(&["--audit-file", "audit.log", "--http-port", port]);
    s.client().ask(&["config", "set", "requirepass", "secretword"]);
    let get = |login: &str| crate::http::get(port, "/metrics", &format!("Authorization: Basic {login}\r\n")).0;
    // default:secretword, default:wrongword
    let (right, wrong) = ("ZGVmYXVsdDpzZWNyZXR3b3Jk", "ZGVmYXVsdDp3cm9uZ3dvcmQ=");
    assert_eq!([get(right), get(right), get(wrong), get(right)], [200, 200, 401, 200]);
    s.client().ask(&["auth", "secretword"]);
    let mut c = s.client();
    c.ask(&["auth", "secretword"]);
    c.send(&["shutdown", "nosave"]);
    s.p.wait().unwrap();
    let l = lines(&s);
    let count = |event: &str| {
        let from = r#""address":"127.0.0.1"#;
        l.iter().filter(|l| l.contains(&format!(r#""event":"{event}""#)) && l.contains(from)).count()
    };
    // The same user from the same address stands there once an hour, however often its numbers are asked for.
    assert_eq!((count("login"), count("denied")), (1, 1), "{l:#?}");
    assert!(!l.concat().contains("secretword") && !l.concat().contains("wrongword"), "a password: {l:#?}");
}
