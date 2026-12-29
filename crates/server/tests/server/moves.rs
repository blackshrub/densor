//! Data that comes from Garnet and Kvrocks, which do not give every key in one piece, and goes back there. A relay in front of
//! a server of this program answers some commands as they do.
use super::check::check;
use super::takeover::{Words, digest, ended, raw};
use super::*;
use std::net::{TcpListener, TcpStream};
use std::sync::Arc;

/// What the relay answers itself. It may ask the server behind it.
type Says = fn(&[&str], &mut Client) -> Option<String>;
/// Gives its address.
fn disguise(s: &Server, says: Says) -> String {
    let (l, behind) = (TcpListener::bind("127.0.0.1:0").unwrap(), Arc::new(s.dir.join("socket")));
    let place = l.local_addr().unwrap().to_string();
    std::thread::spawn(move || {
        for c in l.incoming() {
            let behind = behind.clone();
            std::thread::spawn(move || pass(c.unwrap(), &behind, says));
        }
    });
    place
}
fn pass(c: TcpStream, behind: &std::path::Path, says: Says) -> Option<()> {
    let mut c = BufReader::with_capacity(1 << 20, c);
    let (mut back, mut out) = (Client(BufReader::new(UnixStream::connect(behind).ok()?)), vec![]);
    loop {
        let mut l = vec![];
        raw(&mut c, &mut l)?;
        let words = Client(BufReader::new(Words(&l))).answer()?;
        match says(&words.split(' ').collect::<Vec<_>>(), &mut back) {
            Some(text) => out.extend(text.into_bytes()),
            None => {
                back.0.get_mut().write_all(&l).ok()?;
                raw(&mut back.0, &mut out)?;
            }
        }
        if c.buffer().is_empty() {
            c.get_mut().write_all(&std::mem::take(&mut out)).ok()?;
        }
    }
}
fn bulk(s: &str) -> String {
    format!("${}\r\n{s}\r\n", s.len())
}
fn unknown(w: &[&str]) -> String {
    format!("-ERR unknown command `{}`, with args beginning with: `{}`\r\n", w[0], w[1..].join("`, `"))
}
/// One database for all numbers, a DUMP that nobody should use, and types that nobody else has.
fn kvrocks(w: &[&str], _: &mut Client) -> Option<String> {
    Some(match w {
        ["AUTH", ..] | ["SELECT", _] => "+OK\r\n".into(),
        ["INFO", "server"] => bulk("kvrocks_version:2.17.0\r\n"),
        ["CONFIG", "GET", "redis-databases"] => format!("*2\r\n{}{}", bulk("redis-databases"), bulk("0")),
        ["TYPE", "guess"] => "+hyperloglog\r\n".into(),
        ["TYPE", "json"] => "+ReJSON-RL\r\n".into(),
        ["TYPE", "bits"] => "+bitmap\r\n".into(),
        ["DUMP", ..] => "-ERR its texts are not the same any more\r\n".into(),
        ["HPEXPIRETIME" | "ZPEXPIRETIME", ..] => unknown(w),
        _ => return None,
    })
}
/// DUMP for strings only, and members of sorted sets that end.
fn garnet(w: &[&str], back: &mut Client) -> Option<String> {
    Some(match w {
        ["AUTH", ..] => "+OK\r\n".into(),
        ["INFO", ..] => bulk(&(back.try_ask(w)? + "garnet_version:2.2.15\r\n")),
        ["DUMP", k] if back.try_ask(&["type", k])? != "string" => "$-1\r\n".into(),
        ["CLIENT", "PAUSE", ..] => "-ERR unknown subcommand 'PAUSE'.\r\n".into(),
        ["ZPEXPIRETIME", k, _, n, ..] => {
            let one = if *k == "ending" { ":1900000000000\r\n" } else { ":-1\r\n" };
            format!("*{n}\r\n{}", one.repeat(n.parse().unwrap()))
        }
        _ => return None,
    })
}
/// A HyperLogLog with the element `a`, as Garnet 2.2.15 keeps it.
const GUESS: &str = "local function many(x, n) return string.rep(string.char(x), n) end
return redis.call('set', KEYS[1], many(0, 4) .. 'LLYH' .. many(0, 7) .. string.char(128, 130, 0) .. many(255, 86) ..
  string.char(0x90, 5, 0xed) .. many(255, 41) .. many(0, 126))";

fn moves(from: &str, more: &[&str]) -> Server {
    Server::start(&[&["--threads", "2", "--takeover", from], more].concat())
}
fn count(s: &Server, field: &str) -> usize {
    s.info(field).parse().unwrap()
}

#[test]
fn the_time_a_request_takes_does_not_shorten_the_life_of_a_key() {
    let old = Server::start(&["--threads", "2"]);
    let mut c = old.client();
    let end = "4102444800123";
    assert_eq!(c.ask(&["set", "key", "v", "pxat", end]), "OK");
    assert_eq!(c.ask(&["rpush", "list", "v"]), "1");
    assert_eq!(c.ask(&["pexpireat", "list", end]), "1");
    let from = disguise(&old, |w, _| match w {
        ["DUMP", "list"] => Some("$-1\r\n".into()),
        ["PTTL" | "PEXPIRETIME", "key" | "list"] => {
            sleep(Duration::from_millis(25));
            None
        }
        _ => None,
    });
    let new = moves(&from, &[]);
    ended(&new);
    for k in ["key", "list"] {
        assert_eq!(new.client().ask(&["pexpiretime", k]), end, "{k}");
    }
    // An older server only tells how long a key has left.
    let from = disguise(&old, |w, _| match w {
        ["PEXPIRETIME", _] => Some(unknown(w)),
        ["DUMP", "list"] => Some("$-1\r\n".into()),
        _ => None,
    });
    let new = moves(&from, &[]);
    ended(&new);
    for k in ["key", "list"] {
        let got = new.client().ask(&["pexpiretime", k]).parse::<i64>().unwrap();
        assert!(got.abs_diff(end.parse().unwrap()) < 5000, "{k} {got}");
    }
}
/// Every type is read with the commands for it when DUMP is not allowed, while clients work here already.
#[test]
fn every_type_comes_without_dump() {
    let (old, whole) = (Server::start(&["--threads", "2"]), Server::start(&["--threads", "2"]));
    for s in [&old, &whole] {
        let mut c = s.client();
        for (db, n) in [("0", "30000"), ("3", "20000")] {
            c.ask(&["eval", load::FILL, "0", db, n]);
        }
        c.ask(&["select", "5"]);
        assert_eq!(c.ask(&["eval", EVERY_TYPE, "0"]), "OK");
        for l in [
            "hset ends a 1 b 2 c 3",
            "hpexpireat ends 4102444800000 fields 2 a b",
            "xgroup create k:6 all 0",
            "xgroup create k:6 new $",
            "xgroup createconsumer k:6 all idle",
            "xreadgroup group all ann count 1 streams k:6 >",
            "xadd gone 5-5 a 1",
            "xdel gone 5-5",
            "xadd many * a 1",
            "xgroup create many all 0",
        ] {
            c.ask(&l.split(' ').collect::<Vec<_>>());
        }
        for i in 0..300 {
            c.ask(&["xadd", "many", "*", "field", &i.to_string()]);
        }
        c.ask(&["xreadgroup", "group", "all", "ann", "count", "200", "streams", "many", ">"]);
        c.ask(&["xreadgroup", "group", "all", "bob", "count", "50", "streams", "many", ">"]);
        c.ask(&["acl", "setuser", "mover", "on", ">of mover", "~*", "+@all", "-dump"]);
    }
    let from = format!("127.0.0.1:{}", old.port);
    let user = ["--primaryuser", "mover", "--primaryauth", "of mover"];
    let new = moves(&from, &user);
    ended(&new);
    assert_eq!((digest(&new), count(&new, "takeover_keys_refused")), (digest(&old), 0));
    for (k, g) in [("k:6", "all"), ("k:6", "new"), ("many", "all"), ("gone", "all")] {
        let of = |s: &Server| {
            let mut c = s.client();
            c.ask(&["select", "5"]);
            [&["xinfo", "groups", k][..], &["xpending", k, g], &["xlen", k]].map(|w| c.ask(w))
        };
        assert_eq!(of(&new), of(&old), "{k} {g}");
    }
    let ends = |s: &Server| {
        let mut c = s.client();
        c.ask(&["select", "5"]);
        [&["hpexpiretime", "ends", "fields", "3", "a", "b", "c"][..], &["pexpiretime", "k:5"]].map(|w| c.ask(w))
    };
    assert_eq!(ends(&new)[0], "4102444800000 4102444800000 -1");
    assert_eq!(ends(&new)[1], ends(&old)[1]);

    let new = moves(&from, &user);
    let early = super::takeover::compare(&new, &whole, "3", 3000, || ());
    ended(&new);
    assert!(early > 0, "all data was there before the first command");
}
#[test]
fn kvrocks_has_one_database_for_all_numbers() {
    let old = Server::start(&["--threads", "2"]);
    let mut o = old.client();
    o.ask(&["eval", load::FILL, "0", "0", "3000"]);
    for l in ["set phone 0812", "sadd codes 01 1 -0", "setbit bits 7 1", "set guess x", "set json {}"] {
        o.ask(&l.split(' ').collect::<Vec<_>>());
    }
    // A name that ends a line: it must not go there in a command that the server does not know.
    o.ask(&["hset", "odd", "a\r\nb", "1", "+OK\r\n", "2"]);
    let from = disguise(&old, kvrocks);

    let (t, code) = check(&from, &[]);
    for part in [
        "Kvrocks 2.17.0 at 127.0.0.1",
        "1 of 1 hyperloglog keys: this server gives nobody the contents",
        "1 of 1 ReJSON-RL keys: its type is ReJSON-RL, which does not exist here",
        "Databases Kvrocks has one for all numbers of SELECT",
        "Here all of it has to fit into memory",
        "docs/SWITCHING.md, for what cannot move",
    ] {
        assert!(code == 1 && t.contains(part), "{part} is missing: {t}");
    }

    let new = moves(&from, &[]);
    until("two keys are left", || new.info("takeover_last_error").starts_with("2 keys do not come, such as '"));
    assert_eq!((new.info("takeover_state"), count(&new, "takeover_keys_refused")), ("copying".into(), 2));
    let mut c = new.client();
    for (w, part) in [
        (["get", "guess"], "gives nobody the contents of a HyperLogLog"),
        (["type", "json"], "its type is ReJSON-RL"),
        (["select", "3"], "Use that one, or set single-database yes"),
    ] {
        let told = c.ask(&w);
        assert!(told.starts_with("ERR ") && told.contains(part), "{w:?}: {told}");
    }
    assert_eq!(c.ask(&["get", "phone"]), "0812");
    // Whoever still needs them reads them there. Then they go, and all is here.
    o.ask(&["del", "guess", "json"]);
    ended(&new);
    assert_eq!((digest(&new), count(&new, "takeover_keys_refused")), (digest(&old), 0));

    // Programs may go on with their number.
    assert_eq!(c.ask(&["config", "set", "single-database", "yes"]), "OK");
    let replica = Server::start(&["--threads", "2", "--replicaof", &format!("127.0.0.1 {}", new.port)]);
    let mut other = new.client();
    assert_eq!(other.ask(&["select", "9"]), "OK");
    assert_eq!((other.ask(&["get", "phone"]), other.ask(&["set", "mine", "1"])), ("0812".into(), "OK".into()));
    other.ask(&["multi"]);
    other.ask(&["select", "4"]);
    other.ask(&["incr", "mine"]);
    assert_eq!((other.ask(&["exec"]), c.ask(&["get", "mine"])), ("OK 2".into(), "2".into()));
    for w in [&["move", "mine", "2"][..], &["copy", "mine", "yours", "db", "2"], &["swapdb", "0", "1"]] {
        assert_eq!(c.ask(w), "ERR This is not allowed with single-database yes");
    }
    assert_eq!(c.ask(&["select", "-1"]), "ERR DB index is out of range");
    same(&new, &replica);
    assert_eq!(replica.client().ask(&["get", "mine"]), "2");
}
#[test]
fn garnet_counts_and_measures_in_its_own_way() {
    let old = Server::start(&["--threads", "2"]);
    let mut o = old.client();
    o.ask(&["eval", load::FILL, "0", "0", "3000"]);
    o.ask(&["eval", GUESS, "1", "guess"]);
    // Two places as Garnet 2.2.15 keeps them, and a time in microseconds.
    let [there, here] = ["3476004292229755", "3479099956230698"];
    for l in [&format!("zadd geo:1 {there} Palermo"), "zadd times 1790000000000000 a", "zadd ending 1 a 2 b"] {
        o.ask(&l.split(' ').collect::<Vec<_>>());
    }
    let from = disguise(&old, garnet);

    let (t, code) = check(&from, &[]);
    for part in [
        "1 of 303 zset keys: some of its members end by themselves",
        "Positions 2 sorted sets look like those of GEOADD",
    ] {
        assert!(code == 1 && t.contains(part), "{part} is missing: {t}");
    }
    o.ask(&["zrem", "ending", "b"]);

    let new = moves(&from, &[]);
    until("three keys are left", || count(&new, "takeover_keys_refused") == 3);
    let mut c = new.client();
    let told = c.ask(&["zscore", "geo:1", "Palermo"]);
    assert!(told.contains("Set garnet-geo-keys to patterns"), "{told}");
    assert!(c.ask(&["zcard", "ending"]).contains("some of its members end by themselves"));
    o.ask(&["del", "ending"]);
    assert_eq!(c.ask(&["config", "set", "garnet-geo-keys", "none geo:*"]), "OK");
    until("it comes as soon as somebody asks again", || new.client().ask(&["zscore", "geo:1", "Palermo"]) == here);
    ended(&new);
    assert_eq!(c.ask(&["zscore", "times", "a"]), "1790000000000000");
    assert!(c.ask(&["geopos", "geo:1", "Palermo"]).starts_with("13.36138"));

    // The element that came with it is not counted again.
    assert_eq!(["a", "b"].map(|x| c.ask(&["pfadd", "guess", x])), ["0", "1"]);
    c.ask(&["pfadd", "fresh", "a", "c"]);
    assert_eq!(c.ask(&["pfcount", "guess", "fresh"]), "3");
    c.ask(&["eval", "return redis.call('set', 'usual', 'HYLL\\1' .. string.rep('\\0', 11) .. '\\127\\255')", "0"]);
    assert_eq!(c.ask(&["pfcount", "usual"]), "0");
    assert!(c.ask(&["pfmerge", "both", "usual", "guess"]).contains("came from Garnet"));
    c.ask(&["del", "usual"]);
    let replica = Server::start(&["--threads", "2", "--replicaof", &format!("127.0.0.1 {}", new.port)]);
    same(&new, &replica);
    assert_eq!(c.ask(&["debug", "reload"]), "OK");
    assert_eq!((c.ask(&["pfcount", "guess"]), replica.client().ask(&["pfcount", "guess"])), ("2".into(), "2".into()));
    drop(replica);

    // The way back: both have their own form there again, also after a change.
    c.ask(&["geoadd", "geo:1", "15.087269", "37.502669", "Catania"]);
    c.ask(&["config", "set", "mirror-overwrite", "yes"]);
    assert_eq!(c.ask(&["config", "set", "mirror", &from]), "OK");
    until("the mirror follows", || new.info("mirror_state") == "following");
    c.ask(&["pfadd", "guess", "d"]);
    c.ask(&["zincrby", "times", "1", "a"]);
    until("the last change is there", || o.ask(&["zscore", "times", "a"]) == "1790000000000001");
    assert_eq!((o.ask(&["zscore", "geo:1", "Palermo"]), o.ask(&["strlen", "guess"])), (there.into(), "12304".into()));
    assert_eq!(count(&new, "mirror_keys_refused"), 0);
    let again = moves(&from, &["--garnet-geo-keys", "geo:*"]);
    ended(&again);
    let mut c = again.client();
    assert_eq!((c.ask(&["zscore", "geo:1", "Palermo"]), c.ask(&["pfcount", "guess"])), (here.into(), "3".into()));
    assert_eq!(["a", "b", "d", "e"].map(|x| c.ask(&["pfadd", "guess", x])), ["0", "0", "0", "1"]);
}
/// A server that cannot keep writes waiting says so at once, and no key comes.
#[test]
fn garnet_cannot_keep_writes_waiting() {
    let old = Server::start(&["--threads", "2"]);
    old.client().ask(&["set", "a", "1"]);
    let new = moves(&disguise(&old, garnet), &["--takeover-pause-writes", "yes"]);
    until("the reason is told", || new.info("takeover_last_error").contains("PAUSE"));
    let told = new.client().ask(&["get", "a"]);
    assert!(told.contains("unknown subcommand 'PAUSE'") && count(&new, "takeover_keys") == 0, "{told}");
    new.client().ask(&["config", "set", "takeover-pause-writes", "no"]);
    ended(&new);
    assert_eq!(new.client().ask(&["get", "a"]), "1");
}
