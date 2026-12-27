//! `--audit-file`: who logged in, was refused or ran an administrative command, and `--check-audit`, which proves it.
use super::*;

/// What the check says, with its exit code.
fn check(file: &PathBuf, key: &[&str]) -> (String, i32) {
    let mut c = Command::new(env!("CARGO_BIN_EXE_densor-server"));
    let o = c.arg("--check-audit").arg(file).args(key).output().unwrap();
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
    has(&[r#""event":"command","user":"default""#, r#"["acl","setuser","(redacted)""#]);
    let all = l.concat();
    assert!(!all.contains("secretword") && !all.contains("wrongword"), "a password: {l:#?}");

    let (t, code) = check(&file, &[]);
    assert_eq!(code, 0, "{t}");
    let key = t.lines().find_map(|l| l.strip_prefix("key ")).unwrap().trim();
    assert_eq!(check(&file, &[key]).1, 0);
    assert_eq!(check(&s.dir.join("none"), &[]).1, 2);
    let wrong = |n: usize, key: &[&str], change: &dyn Fn(&mut Vec<String>)| {
        let mut l = l.clone();
        change(&mut l);
        std::fs::write(&file, l.join("\n") + "\n").unwrap();
        let (t, code) = check(&file, key);
        assert!(code == 1 && t.contains(&format!("line {n} is wrong")), "line {n}, {code}: {t}");
    };
    let at = has(&[r#""event":"login""#]);
    wrong(1, &["00"], &|_| ());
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
