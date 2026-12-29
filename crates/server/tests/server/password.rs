//! Passwords across file formats, protocols and a restart.
use super::*;

const PREFIX: &str = "#$argon2id$v=19$m=19456,t=2,p=1$";

fn record(s: &Server, user: &str) -> String {
    let line = s.client().ask(&["acl", "list"]);
    let start = line.find(&format!("user {user} ")).unwrap();
    line[start..].split_whitespace().find(|p| p.starts_with(PREFIX)).unwrap().into()
}

#[test]
fn both_kinds_of_password_survive_an_acl_save_and_restart() {
    let mut s = Server::start(&[]);
    let file = s.dir.join("users.acl");
    std::fs::write(&file, "").unwrap();
    s.args.extend(["--aclfile", "users.acl"].map(String::from));
    s.crash();
    let mut c = s.client();
    assert_eq!(c.ask(&["multi"]), "OK");
    assert_eq!(c.ask(&["acl", "load"]), "QUEUED");
    assert_eq!(c.ask(&["exec"]), "OK");
    assert_eq!(c.ask(&["config", "get", "acl-password-hash"]), "acl-password-hash sha256");
    assert_eq!(c.ask(&["acl", "setuser", "reader", "on", "+ping", ">first"]), "OK");
    assert_eq!(c.ask(&["config", "set", "acl-password-hash", "argon2id"]), "OK");
    assert_eq!(c.ask(&["acl", "setuser", "reader", ">second", ">second"]), "OK");
    let hash = record(&s, "reader");
    let shown = c.ask(&["acl", "getuser", "reader"]);
    assert!(shown.contains(&hash[1..]) && shown.matches("$argon2id$").count() == 1, "{shown}");
    assert_eq!(c.ask(&["acl", "setuser", "other", "on", ">second"]), "OK");
    assert_ne!(hash, record(&s, "other"));
    for bad in [hash.replace("19456", "4194304"), hash.replace("t=2", "t=3"), hash[..hash.len() - 1].into()] {
        assert!(c.ask(&["acl", "setuser", "reader", "resetpass", &bad]).starts_with("ERR"));
        assert_eq!(record(&s, "reader"), hash);
    }
    assert_eq!(c.ask(&["acl", "save"]), "OK");
    let saved = std::fs::read_to_string(&file).unwrap();
    assert!(saved.contains(&hash) && !saved.contains("second") && !saved.contains("first"));
    assert_eq!(c.ask(&["acl", "load"]), "OK");
    s.crash();
    let mut admin = s.client();
    for p in ["first", "second", "second"] {
        let mut client = s.client();
        assert!(client.send(&["auth", "reader", p]) && client.send(&["ping"]));
        assert_eq!(client.answer().as_deref(), Some("OK"));
        assert_eq!(client.answer().as_deref(), Some("PONG"));
    }
    assert_eq!(admin.ask(&["acl", "setuser", "reader", "<second"]), "OK");
    assert!(s.client().ask(&["auth", "reader", "second"]).starts_with("WRONGPASS"));
    assert_eq!(s.client().ask(&["auth", "reader", "first"]), "OK");
    assert_eq!(admin.ask(&["acl", "setuser", "reader", &hash]), "OK");
    assert_eq!(s.client().ask(&["auth", "reader", "second"]), "OK");
    assert_eq!(admin.ask(&["acl", "setuser", "reader", &format!("!{}", &hash[1..])]), "OK");
    assert!(s.client().ask(&["auth", "reader", "second"]).starts_with("WRONGPASS"));
}

#[test]
fn logins_keep_their_protocol_and_order() {
    let [http, mc] = http::free_ports();
    let s = Server::start(&["--acl-password-hash", "argon2id", "--http-port", &http, "--memcached-port", &mc]);
    let mut a = s.client();
    assert_eq!(a.ask(&["acl", "setuser", "reader", "on", ">word", "~*", "+@all"]), "OK");
    assert_eq!(a.ask(&["set", "test", "v"]), "OK");
    assert_eq!(a.ask(&["config", "set", "requirepass", "admin"]), "OK");
    assert_eq!(a.ask(&["auth", "admin"]), "OK");
    let mut client = s.client();
    assert!(client.send(&["hello", "2", "auth", "reader", "word", "setname", "app"]));
    assert!(client.send(&["client", "getname"]));
    assert!(client.answer().unwrap().contains("proto 2"));
    assert_eq!(client.answer().as_deref(), Some("app"));
    for user in ["reader", "missing"] {
        let mut bad = s.client();
        assert!(bad.send(&["auth", user, "wrong"]) && bad.send(&["get", "test"]));
        assert!(bad.answer().unwrap().starts_with("WRONGPASS"));
        assert!(bad.answer().unwrap().starts_with("NOAUTH"));
    }
    assert_eq!(a.ask(&["acl", "setuser", "reader", "resetpass", ">word"]), "OK");
    let got = memcached::talk(&mc, &["set x 0 0 11\r\nreader word\r\nget test\r\n"]);
    assert_eq!(got, "STORED\r\nVALUE test 0 1\r\nv\r\nEND\r\n");
    assert_eq!(a.ask(&["acl", "setuser", "reader", "resetpass", ">word"]), "OK");
    assert_eq!(http::get(&http, "/metrics", "Authorization: Basic cmVhZGVyOndvcmQ=\r\n").0, 200);
    assert_eq!(http::get(&http, "/metrics", "Authorization: Basic cmVhZGVyOmJhZA==\r\n").0, 401);
    assert_eq!(a.ask(&["acl", "setuser", "reader", "off"]), "OK");
    assert!(s.client().ask(&["auth", "reader", "word"]).starts_with("WRONGPASS"));
}

#[test]
fn removing_a_password_revokes_every_imported_copy() {
    let s = Server::start(&["--acl-password-hash", "argon2id"]);
    let mut c = s.client();
    assert_eq!(c.ask(&["acl", "setuser", "source", "on", ">word"]), "OK");
    let hash = record(&s, "source");
    assert_eq!(c.ask(&["config", "set", "acl-password-hash", "sha256"]), "OK");
    assert_eq!(c.ask(&["acl", "setuser", "reader", "on", ">word", &hash]), "OK");
    assert_eq!(c.ask(&["acl", "setuser", "reader", "<word"]), "OK");
    assert!(s.client().ask(&["auth", "reader", "word"]).starts_with("WRONGPASS"));
    assert_eq!(c.ask(&["acl", "deluser", "source"]), "1");
    assert_eq!(c.ask(&["multi"]), "OK");
    assert_eq!(c.ask(&["auth", "reader", "wrong"]), "QUEUED");
    let reply = c.ask(&["exec"]);
    assert!(reply.starts_with("WRONGPASS"), "{reply}");
}

#[test]
fn a_replica_can_authenticate_after_a_cold_start() {
    let p = Server::start(&["--acl-password-hash", "argon2id", "--repl-diskless-sync-delay", "0"]);
    let mut admin = p.client();
    assert_eq!(admin.ask(&["acl", "setuser", "copy", "on", ">secret", "+psync", "+replconf", "+ping"]), "OK");
    assert_eq!(admin.ask(&["set", "source", "value"]), "OK");
    let r = Server::start(&["--primaryuser", "copy", "--primaryauth", "secret"]);
    let mut replica = r.client();
    assert_eq!(replica.ask(&["replicaof", "127.0.0.1", &p.port.to_string()]), "OK");
    until("replica received data", || replica.ask(&["get", "source"]) == "value");
}

#[test]
fn a_deferred_edit_has_one_redacted_audit_record() {
    let s = Server::start(&["--acl-password-hash", "argon2id", "--audit-file", "audit.log"]);
    assert_eq!(s.client().ask(&["acl", "setuser", "reader", "on", ">testword"]), "OK");
    let lines = std::fs::read_to_string(s.dir.join("audit.log")).unwrap();
    assert!(!lines.contains("testword"));
    assert_eq!(lines.matches(r#"["acl","setuser","reader","on","(redacted)"]"#).count(), 1);
}

#[test]
fn editing_another_account_does_not_interrupt_a_login() {
    let s = Server::start(&["--acl-password-hash", "argon2id"]);
    assert_eq!(s.client().ask(&["acl", "setuser", "reader", "on", ">word", "+ping"]), "OK");
    let mut client = s.client();
    let mut admin = s.client();
    let stop = AtomicBool::new(false);
    scope(|t| {
        let edit = t.spawn(|| {
            while !stop.load(Relaxed) {
                assert_eq!(admin.ask(&["acl", "setuser", "other", "on"]), "OK");
            }
        });
        let reply = client.try_ask(&["auth", "reader", "word"]);
        stop.store(true, Relaxed);
        edit.join().unwrap();
        assert_eq!(reply.as_deref(), Some("OK"));
    });
    assert_eq!(client.ask(&["ping"]), "PONG");
}
