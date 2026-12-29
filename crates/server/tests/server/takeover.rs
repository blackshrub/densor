//! Data that comes from another server while clients work here already.
use super::*;
use densor_store::db::slot;
use std::collections::BTreeMap;
use std::net::{TcpListener, TcpStream};
use std::sync::{Arc, Mutex};

/// Many small keys in the first database keep the copy busy, so what clients do in others has to be fetched for them.
const SMALL: &str = "for i = 1, tonumber(ARGV[1]) do redis.call('set', 'n' .. i, i) end";

/// A server that takes over the data of another one.
pub fn takes(old: &Server, more: &[&str]) -> Server {
    let from = format!("127.0.0.1:{}", old.port);
    Server::start(&[&["--threads", "2", "--takeover", &from], more].concat())
}
pub fn ended(new: &Server) {
    until("all data is there", || new.info("takeover_state") == "done");
}
pub fn digest(s: &Server) -> String {
    s.client().ask(&["debug", "digest"])
}
/// Some commands while the data comes, and the same on the old server afterwards: the answers and all data are equal.
fn like_the_old(old: &Server, new: &Server, l: &[&[&str]]) {
    let all = |s: &Server| {
        let mut c = s.client();
        l.iter().map(|w| c.ask(w)).collect::<Vec<_>>()
    };
    let answers = all(new);
    assert_ne!(new.info("takeover_state"), "done", "all data was there before the last command");
    ended(new);
    for ((w, a), b) in l.iter().zip(answers).zip(all(old)) {
        assert_eq!(a, b, "{w:?}");
    }
    assert_eq!(digest(new), digest(old));
}
/// Whether a part of the data is still on its way.
pub fn comes(s: &Server) -> bool {
    s.info("instant_start_active") == "1" || !matches!(&s.info("takeover_state")[..], "" | "done")
}
/// Four clients give the same random commands to both servers and compare each answer, while something else goes on.
/// Returns how many commands there were before all data had come.
pub fn compare<R>(new: &Server, whole: &Server, db: &str, steps: usize, f: impl FnOnce() -> R) -> usize {
    let early = AtomicUsize::new(0);
    let work = |n: u64| {
        let (mut a, mut b, mut seed) = (new.client(), whole.client(), n + 1);
        let mut below = |m: u64| {
            seed ^= seed << 13;
            seed ^= seed >> 7;
            seed ^= seed << 17;
            seed % m
        };
        a.ask(&["select", db]);
        b.ask(&["select", db]);
        for i in 0..steps {
            // Every client has keys of its own. Some do not exist anywhere.
            let mut key = || format!("k{}", below(5500) * 4 + n);
            let (k, l, v) = (key(), key(), i.to_string());
            let (k, l, v) = (&k[..], &l[..], &v[..]);
            let one: Vec<&str> = match below(14) {
                0 => vec!["get", k],
                1 => vec!["set", k, v],
                2 => vec!["set", k, v, "nx"],
                3 => vec!["del", k, l],
                4 => vec!["incr", k],
                5 => vec!["hset", k, "f", v],
                6 => vec!["lpush", k, v],
                7 => vec!["rename", k, l],
                8 => vec!["expire", k, "5000"],
                9 => vec!["mget", k, l],
                10 => vec!["persist", k],
                11 => vec!["exists", k, l],
                12 => vec!["eval", "return redis.call('strlen', KEYS[1])", "1", k],
                _ => vec![],
            };
            let many: [&[&str]; 6] = [&["multi"], &["incr", k], &["del", l], &["type", k], &["set", l, v], &["exec"]];
            for w in if one.is_empty() { many.to_vec() } else { vec![&one[..]] } {
                let (x, y) = (a.ask(w), b.ask(w));
                if x != y {
                    let left = |c: &mut Client| [c.ask(&["exists", k]), c.ask(&["pttl", k])];
                    let (now, state) = ([left(&mut a), left(&mut b)], new.info("takeover_state"));
                    panic!("{w:?}, number {i} of client {n}: {x}, not {y}. EXISTS and PTTL: {now:?}, {state}");
                }
            }
            if i % 100 == 0 && comes(new) {
                early.fetch_add(100, SeqCst);
            }
        }
    };
    let work = &work;
    scope(|s| {
        (0..4).for_each(|n| drop(s.spawn(move || work(n))));
        f();
    });
    early.into_inner()
}
/// The same commands go to a server that takes the data over and to one that had all of it from the start. The large
/// database 0 comes first, so what clients do in database 3 has to be fetched for them.
#[test]
fn clients_work_while_the_data_comes() {
    let (old, whole) = (Server::start(&["--threads", "2"]), Server::start(&["--threads", "2"]));
    for s in [&old, &whole] {
        for (db, n) in [("0", "150000"), ("3", "20000")] {
            s.client().ask(&["eval", load::FILL, "0", db, n]);
        }
    }
    let new = takes(&old, &[]);
    let early = compare(&new, &whole, "3", 6000, || ());
    ended(&new);
    assert_eq!(digest(&new), digest(&whole));
    eprintln!("{} commands before the end, {} keys came", early, new.info("takeover_keys"));
    assert!(early > 0, "all data was there before the first command");
}
/// The other server takes connections and never answers.
#[test]
fn commands_go_on_without_the_other_server() {
    let old = TcpListener::bind("127.0.0.1:0").unwrap();
    let from = old.local_addr().unwrap().to_string();
    let new = Server::start(&["--threads", "2", "--repl-timeout", "1", "--takeover", &from]);
    let mut c = new.client();
    assert_eq!(c.ask(&["set", "here", "1"]), "OK");
    assert!(c.ask(&["get", "there"]).contains("does not answer"));
    assert!(c.ask(&["get", "here"]).contains('1'));
    assert!(c.ask(&["swapdb", "0", "1"]).contains("not allowed"));
    assert!(c.ask(&["replicaof", "127.0.0.1", "1"]).contains("not allowed"));
    assert!(c.ask(&["sort", "here", "by", "w_*"]).contains("not allowed"));
    assert!(c.ask(&["eval", "return redis.call('get', 'there')", "0"]).contains("without naming it"));
    // Nothing is left to wait for.
    assert_eq!(c.ask(&["flushall"]), "OK");
    assert_eq!(new.info("takeover_state"), "cut_off");
    assert!(!c.ask(&["get", "there"]).contains("answer"));
}
/// A long command serves other clients in between. What they ask for may be a key that it keeps locked itself.
#[test]
fn nobody_waits_for_the_request_below() {
    let old = TcpListener::bind("127.0.0.1:0").unwrap();
    let from = old.local_addr().unwrap().to_string();
    let new = Server::start(&["--threads", "1", "--takeover", &from]);
    for k in ["to", "a", "b"] {
        assert_eq!(new.client().ask(&["set", k, &"x".repeat(4 << 20)]), "OK");
    }
    let between = AtomicUsize::new(0);
    let again = |i: usize, c: &mut Client| {
        if i > 0 {
            assert_eq!(c.ask(&["exists", "to"]), "1");
            between.fetch_add(1, SeqCst);
        } else {
            sleep(Duration::from_millis(1));
            c.ask(&["get", "a"]);
        }
    };
    meanwhile(&new, again, || {
        let mut c = new.client();
        (0..60).for_each(|_| assert_eq!(c.ask(&["bitop", "or", "to", "a", "b"]), (4 << 20).to_string()));
    });
    assert!(between.into_inner() > 60);
    assert_ne!(new.info("takeover_state"), "done");
}
/// Every connection of the old server is cut several times.
#[test]
fn a_cut_loses_nothing() {
    let (old, whole) = (Server::start(&["--threads", "2"]), Server::start(&["--threads", "2"]));
    for s in [&old, &whole] {
        for (db, n) in [("0", "60000"), ("3", "20000")] {
            s.client().ask(&["eval", load::FILL, "0", db, n]);
        }
    }
    let new = takes(&old, &[]);
    let mut cuts = 0;
    let early = compare(&new, &whole, "3", 1500, || {
        for _ in 0..8 {
            sleep(Duration::from_millis(40));
            cuts += old.client().ask(&["client", "kill", "type", "normal"]).parse::<usize>().unwrap();
        }
    });
    ended(&new);
    assert_eq!(digest(&new), digest(&whole));
    assert!(early > 0 && cuts > 1, "{early} commands before the end, {cuts} connections cut");
}
/// A client removes a database that was not here yet, and one that is just coming.
#[test]
fn a_flushed_database_stays_empty() {
    let old = Server::start(&["--threads", "2"]);
    old.client().ask(&["eval", SMALL, "0", "100000"]);
    for db in ["1", "2"] {
        old.client().ask(&["eval", load::FILL, "0", db, "5000"]);
    }
    let new = takes(&old, &[]);
    until("the first keys are there", || new.info("takeover_keys").parse::<u32>().unwrap() > 2000);
    let flushed: &[&[&str]] = &[
        &["flushdb"],
        &["get", "n5"],
        &["set", "mine", "1"],
        &["select", "1"],
        &["strlen", "k10"],
        &["multi"],
        &["flushdb"],
        &["exists", "k10", "k20"],
        &["exec"],
        &["exists", "k10", "k20"],
        &["dbsize"],
        &["incr", "k10"],
    ];
    like_the_old(&old, &new, flushed);
}
/// Commands that need a key of another database as well.
#[test]
fn copy_and_move_know_the_other_database() {
    let old = Server::start(&["--threads", "2"]);
    let mut c = old.client();
    c.ask(&["eval", SMALL, "0", "100000"]);
    c.ask(&["select", "5"]);
    ["a", "b", "c", "d", "e", "f"].iter().for_each(|k| drop(c.ask(&["rpush", k, k, "of 5"])));
    c.ask(&["select", "6"]);
    ["b", "d", "f"].iter().for_each(|k| drop(c.ask(&["set", k, "of 6"])));
    let new = takes(&old, &[]);
    let l: &[&[&str]] = &[
        &["select", "5"],
        &["copy", "a", "new", "DB", "6"],
        &["copy", "a", "b", "DB", "4", "DB", "6"],
        &["copy", "a", "b", "DB", "6"],
        &["copy", "a", "b", "DB", "6", "REPLACE"],
        &["move", "c", "6"],
        &["move", "d", "6"],
        &["copy", "nothing", "x", "db", "6"],
        &["move", "nothing", "6"],
        &["copy", "a", "a", "db", "-1"],
        &["move", "a", "99"],
        &["exists", "c", "d"],
        &["select", "0"],
        &["multi"],
        &["select", "5"],
        &["move", "e", "6"],
        &["copy", "f", "f", "replace", "db", "6"],
        &["exec"],
        &["select", "6"],
        &["lrange", "new", "0", "-1"],
        &["lrange", "b", "0", "-1"],
        &["lrange", "c", "0", "-1"],
        &["get", "d"],
        &["type", "f"],
    ];
    like_the_old(&old, &new, l);
}
/// The old server wants a password, and gets a wrong one at first.
#[test]
fn a_password_that_is_wrong_is_told_soon() {
    let old = Server::start(&["--threads", "2"]);
    let mut c = old.client();
    c.ask(&["eval", load::FILL, "0", "0", "2000"]);
    let whole = c.ask(&["debug", "digest"]);
    c.ask(&["acl", "setuser", "mover", "on", ">of mover", "~*", "+@all"]);
    assert_eq!(c.ask(&["config", "set", "requirepass", "secret"]), "OK");
    for good in [&["--primaryauth", "secret"][..], &["--primaryuser", "mover", "--primaryauth", "of mover"]] {
        let new = takes(&old, good);
        ended(&new);
        assert_eq!(digest(&new), whole);
    }
    for bad in [&[][..], &["--primaryauth", "wrong"], &["--primaryuser", "nobody", "--primaryauth", "secret"]] {
        let new = takes(&old, bad);
        let word = if bad.is_empty() { "NOAUTH" } else { "WRONGPASS" };
        // The limit for a server that does not answer is a minute.
        let start = Instant::now();
        let told = new.client().ask(&["get", "k10"]);
        assert!(told.contains(word) && start.elapsed() < Duration::from_secs(5), "{told}");
        until("the reason is told", || new.info("takeover_last_error").contains(word));
        (0..20).for_each(|_| assert_eq!(new.info("takeover_state"), "connecting"));
        // It goes on by itself when somebody corrects this.
        new.client().ask(&["config", "set", "primaryuser", "", "primaryauth", "secret"]);
        ended(&new);
        assert_eq!((digest(&new), new.info("takeover_last_error")), (whole.clone(), String::new()));
    }
}
/// Who follows this server, or reads its log, has the same data as if it had always been here.
#[test]
fn a_replica_and_the_log_get_all_of_it() {
    let old = Server::start(&["--threads", "2"]);
    for (db, n) in [("0", "40000"), ("3", "4000")] {
        old.client().ask(&["eval", load::FILL, "0", db, n]);
    }
    let mut new = takes(&old, &["--appendonly", "yes", "--appendfsync", "always"]);
    let replica = Server::start(&["--threads", "2", "--replicaof", &format!("127.0.0.1 {}", new.port)]);
    let l: &[&[&str]] = &[
        &["select", "3"],
        &["del", "k1", "k2"],
        &["incr", "k10"],
        &["rename", "k3", "k4"],
        &["persist", "k7"],
        &["pexpireat", "k14", "4000000000000"],
        &["eval", "return redis.call('append', KEYS[1], 'x')", "1", "k11"],
        &["set", "k5", "new"],
        &["move", "k6", "4"],
    ];
    like_the_old(&old, &new, l);
    same(&new, &replica);
    assert_eq!(digest(&replica), digest(&old));
    // The answer comes when this and all before it is in the log.
    [&old, &new].iter().for_each(|s| assert_eq!(s.client().ask(&["set", "last", "1"]), "OK"));
    let at = new.args.iter().position(|a| a == "--takeover").unwrap();
    new.args.drain(at..at + 2);
    new.crash();
    assert_eq!(digest(&new), digest(&old));
}
/// A list that only the old server has is there at once, and one that nobody has is waited for.
#[test]
fn who_waits_for_a_list_gets_it() {
    let old = Server::start(&["--threads", "2"]);
    let mut c = old.client();
    c.ask(&["eval", SMALL, "0", "100000"]);
    c.ask(&["select", "5"]);
    c.ask(&["rpush", "list", "a", "b"]);
    c.ask(&["rpush", "target", "z"]);
    let new = takes(&old, &[]);
    let client = || {
        let mut c = new.client();
        c.ask(&["select", "5"]);
        c
    };
    let (mut c, mut first, mut second, mut third) = (client(), client(), client(), client());
    assert_eq!(c.ask(&["blpop", "list", "9"]), "list a");
    assert_eq!(c.ask(&["blpop", "none", "list", "9"]), "list b");
    first.send(&["blpop", "none", "later", "15"]);
    second.send(&["blmove", "source", "target", "left", "right", "15"]);
    third.send(&["blpop", "at the end", "15"]);
    until("three wait", || new.info("blocked_clients") == "3");
    c.ask(&["rpush", "later", "x"]);
    c.ask(&["rpush", "source", "y"]);
    assert_eq!(first.answer().unwrap(), "later x");
    assert_eq!(second.answer().unwrap(), "y");
    assert_eq!(c.ask(&["lrange", "target", "0", "-1"]), "z y");
    assert_ne!(new.info("takeover_state"), "done", "all data was there before the last command");
    ended(&new);
    c.ask(&["rpush", "at the end", "1"]);
    assert_eq!(third.answer().unwrap(), "at the end 1");
    assert_eq!(c.ask(&["dbsize"]), "1");
}
/// The old server makes all values of a request before it serves somebody else, so nobody may ask for many large ones
/// at once, also not when only small ones came until then. This one gives nothing, it only adds up what is asked for.
#[test]
fn large_values_after_small_ones_come_in_small_parts() {
    let old = TcpListener::bind("127.0.0.1:0").unwrap();
    let from = old.local_addr().unwrap().to_string();
    let most = Arc::new(AtomicUsize::new(0));
    let list = |next: &str, kind: &str, n: usize| {
        let names = (0..n).map(|i| format!("{kind}{i}")).map(|k| format!("${}\r\n{k}\r\n", k.len()));
        format!("*2\r\n$1\r\n{next}\r\n*{n}\r\n{}", names.collect::<String>())
    };
    let (small, large, sum) = (list("1", "small", 9000), list("0", "large", 400), most.clone());
    std::thread::spawn(move || {
        for s in old.incoming() {
            let (small, large, sum) = (small.clone(), large.clone(), sum.clone());
            std::thread::spawn(move || {
                let mut c = Client(BufReader::with_capacity(1 << 20, s.unwrap()));
                let (mut out, mut asked) = (String::new(), 0);
                while let Some(w) = c.answer() {
                    let size = if w.contains("large") { 100_000 } else { 60 };
                    match &w.split(' ').collect::<Vec<_>>()[..] {
                        ["SELECT", "0"] => out.push_str("+OK\r\n"),
                        ["SCAN", "0", ..] => out.push_str(&small),
                        ["SCAN", ..] => out.push_str(&large),
                        ["MEMORY", ..] => out.push_str(&format!(":{size}\r\n")),
                        ["PTTL", _] => out.push_str(":-2\r\n"),
                        ["DUMP", _] => {
                            asked += size;
                            out.push_str("$-1\r\n");
                        }
                        _ => out.push_str("-ERR not here\r\n"),
                    }
                    if c.0.buffer().is_empty() {
                        sum.fetch_max(std::mem::take(&mut asked), SeqCst);
                        let _ = c.0.get_mut().write_all(std::mem::take(&mut out).as_bytes());
                    }
                }
            });
        }
    });
    let new = Server::start(&["--threads", "2", "--takeover", &from]);
    ended(&new);
    let most = most.load(SeqCst);
    assert!((100_000..=1 << 20).contains(&most), "{most} bytes at once");
}
#[test]
fn a_smaller_server_takes_what_fits() {
    let old = Server::start(&[]);
    // No two values are alike, so little is won by packing them.
    let fill = "for i = 1, 50000 do local v = {} for j = 1, 20 do v[j] = redis.sha1hex(i .. ',' .. j) end \
                redis.call('set', 'k' .. i, table.concat(v)) end";
    old.client().ask(&["eval", fill, "0"]);
    let limit = ["--maxmemory", "16mb", "--maxmemory-policy"];
    let new = takes(&old, &[&limit[..], &["allkeys-lru"]].concat());
    until("no more fits", || new.info("takeover_state") == "full");
    let (mut c, mut o) = (new.client(), old.client());
    // It is a server like any other then: what is not here is a miss.
    assert_eq!(c.ask(&["swapdb", "0", "1"]), "OK");
    assert_eq!(c.ask(&["swapdb", "0", "1"]), "OK");
    let mut here = 0;
    for i in (1..=50000).step_by(7) {
        let k = format!("k{i}");
        let v = c.ask(&["get", &k]);
        assert!(v == "(nil)" || v == o.ask(&["get", &k]), "{k}");
        here += (v != "(nil)") as usize;
    }
    assert!((1000..6000).contains(&here), "{here} of 7143 keys are here");
    // Nothing may go here, so it waits.
    let new = takes(&old, &[&limit[..], &["noeviction"]].concat());
    let most = AtomicUsize::new(0);
    until("it says what is missing", || {
        let count = |k| new.info(k).parse::<usize>().unwrap_or(0);
        most.fetch_max(count("used_memory").saturating_sub(count("mem_not_counted_for_evict")), SeqCst);
        new.info("takeover_last_error").contains("raise maxmemory")
    });
    assert!(most.load(SeqCst) < 20 << 20, "{most:?} bytes with a limit of 16 MB");
    let mut c = new.client();
    assert_eq!((c.ask(&["get", "k49999"]), new.info("takeover_state")), (o.ask(&["get", "k49999"]), "copying".into()));
    assert_eq!(c.ask(&["config", "set", "maxmemory", "100mb"]), "OK");
    ended(&new);
    assert_eq!(digest(&new), digest(&old));
}

/// What the doors of a cluster know: which of them has each slot, and where some are on their way to.
pub struct Doors {
    pub slots: Mutex<(Vec<usize>, BTreeMap<u16, usize>)>,
    ports: Vec<u16>,
    /// The sockets of the servers behind them. Two doors may lead to the same one, as to a primary and its replica.
    behind: Vec<PathBuf>,
    pub gone: Vec<AtomicBool>,
    /// Nobody gets more than the first part of their lists.
    pub hold: AtomicBool,
}
impl Doors {
    pub fn place(&self, n: usize) -> String {
        format!("127.0.0.1:{}", self.ports[n])
    }
    /// First and last slot of each part, and the door.
    fn parts(&self) -> Vec<(usize, usize, usize)> {
        let (l, mut parts) = (&self.slots.lock().unwrap().0, vec![]);
        for (i, n) in l.iter().enumerate() {
            match parts.last_mut() {
                Some((_, last, m)) if m == n => *last = i,
                _ => parts.push((i, i, *n)),
            }
        }
        parts
    }
    /// The answer to one command, as a server of a cluster gives it. `l` is the command as it came.
    fn answer(&self, me: usize, asking: bool, w: &[&str], l: &[u8], back: &mut Client) -> Option<Vec<u8>> {
        let bulk = |s: &str| format!("${}\r\n{s}\r\n", s.len());
        let keys = match w[0] {
            "PTTL" | "PEXPIRETIME" | "DUMP" | "MEMORY" => w[w.len() - 1].to_string(),
            "ASKING" | "SELECT" | "CLUSTER" | "SCAN" | "INFO" | "CLIENT" | "TIME" | "PING" => String::new(),
            _ => back.try_ask(&[&["command", "getkeys"], w].concat())?,
        };
        let keys: Vec<&str> = keys.split(' ').filter(|k| !k.is_empty() && !keys.starts_with("ERR ")).collect();
        // Nothing moves while this looks for a key and then for its value.
        let slots = if keys.is_empty() { None } else { Some(self.slots.lock().unwrap()) };
        if let Some((has, goes)) = slots.as_deref() {
            let slot = slot(keys[0].as_bytes());
            if keys.iter().any(|k| densor_store::db::slot(k.as_bytes()) != slot) {
                return Some(b"-CROSSSLOT Keys in request don't hash to the same slot\r\n".into());
            }
            let (first, next) = (has[slot as usize], goes.get(&slot).copied());
            match (first == me, next) {
                (true, Some(n)) => {
                    // Only a migrating slot needs a lookup while the cluster map is locked.
                    let mut there = 0;
                    for k in &keys {
                        there += (back.try_ask(&["exists", k])? == "1") as usize;
                    }
                    if there == 0 {
                        return Some(format!("-ASK {slot} {}\r\n", self.place(n)).into());
                    }
                    if there < keys.len() {
                        return Some(b"-TRYAGAIN Some keys are gone\r\n".into());
                    }
                }
                (true, _) => {}
                (false, Some(n)) if n == me && asking => {}
                _ => return Some(format!("-MOVED {slot} {}\r\n", self.place(first)).into()),
            }
        }
        let text = match w {
            ["ASKING"] | ["SELECT", "0"] => "+OK\r\n".into(),
            ["SELECT", _] => "-ERR SELECT is not allowed in cluster mode\r\n".into(),
            ["CLUSTER", "SLOTS"] => {
                let one = |(from, to, n): &(usize, usize, usize)| {
                    let host = if *n == me { "$-1\r\n".into() } else { bulk("127.0.0.1") };
                    format!("*3\r\n:{from}\r\n:{to}\r\n*3\r\n{host}:{}\r\n{}", self.ports[*n], bulk(&n.to_string()))
                };
                let l = self.parts();
                format!("*{}\r\n{}", l.len(), l.iter().map(one).collect::<String>())
            }
            ["CLUSTER", "NODES"] => {
                let slots = self.slots.lock().unwrap();
                let l = slots.1.iter().filter_map(|(slot, to)| match () {
                    _ if slots.0[*slot as usize] == me => Some(format!(" [{slot}->-{to}]")),
                    _ if *to == me => Some(format!(" [{slot}-<-{}]", slots.0[*slot as usize])),
                    _ => None,
                });
                let (l, p) = (l.collect::<String>(), self.ports[me]);
                bulk(&format!("{me} 127.0.0.1:{p}@1 myself,master - 0 0 1 connected 0-1{l}\n"))
            }
            _ => {
                while w[0] == "SCAN" && w[1] != "0" && self.hold.load(SeqCst) {
                    if self.gone[me].load(SeqCst) {
                        return None;
                    }
                    sleep(Duration::from_millis(1));
                }
                let mut o = vec![];
                return (back.0.get_mut().write_all(l).is_ok() && raw(&mut back.0, &mut o).is_some()).then_some(o);
            }
        };
        Some(text.into())
    }
    fn serve(&self, me: usize, c: TcpStream) {
        let (mut c, mut out, mut asking) = (Client(BufReader::with_capacity(1 << 20, c)), vec![], false);
        // The server behind it may have ended with its test.
        let Ok(back) = UnixStream::connect(&self.behind[me]) else { return };
        let mut back = Client(BufReader::new(back));
        loop {
            let mut l = vec![];
            if raw(&mut c.0, &mut l).is_none() || self.gone[me].load(SeqCst) {
                return;
            }
            let words = Client(BufReader::new(Words(&l))).answer().unwrap();
            let w: Vec<&str> = words.split(' ').collect();
            let Some(b) = self.answer(me, asking, &w, &l, &mut back) else { return };
            asking = w == ["ASKING"];
            out.extend(b);
            if c.0.buffer().is_empty() && c.0.get_mut().write_all(&std::mem::take(&mut out)).is_err() {
                return;
            }
        }
    }
}
/// Bytes that are read as if they came from a server.
pub struct Words<'a>(pub &'a [u8]);
impl Read for Words<'_> {
    fn read(&mut self, b: &mut [u8]) -> std::io::Result<usize> {
        self.0.read(b)
    }
}
impl Write for Words<'_> {
    fn write(&mut self, _: &[u8]) -> std::io::Result<usize> {
        unreachable!("nobody asks here")
    }
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}
/// Passes on one answer as it is.
pub fn raw(r: &mut impl BufRead, o: &mut Vec<u8>) -> Option<()> {
    let from = o.len();
    r.read_until(b'\n', o).ok().filter(|n| *n > 0)?;
    let n = String::from_utf8_lossy(&o[from + 1..]).trim_end().parse::<i64>().unwrap_or(-1);
    match o[from] {
        b'$' if n >= 0 => {
            let at = o.len();
            o.resize(at + n as usize + 2, 0);
            r.read_exact(&mut o[at..]).ok()
        }
        b'*' => (0..n).try_for_each(|_| raw(r, o)),
        _ => Some(()),
    }
}
/// Three servers with a part of the slots each. The last door leads to the first server too, and has no slots yet.
pub fn cluster() -> (Vec<Server>, Arc<Doors>) {
    let servers: Vec<Server> = (0..3).map(|_| Server::start(&["--threads", "2", "--cluster-enabled", "yes"])).collect();
    let l: Vec<TcpListener> = (0..4).map(|_| TcpListener::bind("127.0.0.1:0").unwrap()).collect();
    // The last one has few, so its list is read long before those of the others.
    let has: Vec<usize> = (0..1 << 14).map(|slot| slot / 8000).collect();
    scope(|s| {
        for (n, server) in servers.iter().enumerate() {
            let has = &has;
            s.spawn(move || {
                let mut c = server.client();
                c.ask(&["eval", load::FILL, "0", "0", KEYS]);
                let all = c.ask(&["keys", "*"]);
                let others: Vec<&str> = all.split(' ').filter(|k| has[slot(k.as_bytes()) as usize] != n).collect();
                others.chunks(1000).for_each(|l| drop(c.ask(&[&["del"], l].concat())));
            });
        }
    });
    let doors = Arc::new(Doors {
        slots: Mutex::new((has, BTreeMap::new())),
        ports: l.iter().map(|x| x.local_addr().unwrap().port()).collect(),
        behind: [0, 1, 2, 0].map(|n: usize| servers[n].dir.join("socket")).to_vec(),
        gone: (0..4).map(|_| AtomicBool::new(false)).collect(),
        hold: AtomicBool::new(true),
    });
    for (n, l) in l.into_iter().enumerate() {
        let doors = doors.clone();
        std::thread::spawn(move || {
            for c in l.incoming() {
                let doors = doors.clone();
                std::thread::spawn(move || doors.serve(n, c.unwrap()));
            }
        });
    }
    (servers, doors)
}
pub const KEYS: &str = "24000";
/// Clients work at one server while the data of a whole cluster comes there, and something happens to the cluster.
fn one_from_many(f: impl FnOnce(&[Server], &Doors, &Server)) {
    let ((servers, doors), whole) = (cluster(), Server::start(&["--threads", "2"]));
    whole.client().ask(&["eval", load::FILL, "0", "0", KEYS]);
    // Nobody is at the first address, and one that answers is enough. A connection has it, so no other test gets it.
    let held = TcpStream::connect(("127.0.0.1", doors.ports[1])).unwrap();
    let nobody = held.local_addr().unwrap();
    let from = format!("{nobody},{}", doors.place(1));
    let new = Server::start(&["--threads", "2", "--cluster-enabled", "yes", "--takeover", &from]);
    let early = compare(&new, &whole, "0", 4000, || {
        until("the lists begin", || new.info("takeover_keys").parse::<usize>().unwrap() > 1000);
        f(&servers, &doors, &new);
        doors.hold.store(false, SeqCst);
    });
    ended(&new);
    assert_eq!(digest(&new), digest(&whole), "{}", std::fs::read_to_string(new.dir.join("log")).unwrap());
    assert!(early > 0, "all data was there before the first command");
}
/// Many slots go from the first server of the cluster to the last one. Some arrive at once, others are on their way for a
/// while: then a part of their keys is here and a part there.
#[test]
fn a_cluster_comes_as_one_server() {
    one_from_many(|servers, doors, new| {
        let mut c = new.client();
        assert_eq!((c.ask(&["select", "1"]), c.ask(&["get", "k1"])), ("OK".into(), "(nil)".into()));
        assert_eq!(c.ask(&["select", "0"]), "OK");
        let (mut from, to) = (servers[0].client(), servers[2].port.to_string());
        let mut go = |slot: u16, most: usize| {
            doors.slots.lock().unwrap().1.insert(slot, 2);
            let l = from.ask(&["cluster", "getkeysinslot", &slot.to_string(), "1000"]);
            let l: Vec<String> = l.split(' ').filter(|k| !k.is_empty()).take(most).map(str::to_string).collect();
            for k in &l {
                let _still = doors.slots.lock().unwrap();
                assert_eq!(from.ask(&["migrate", "127.0.0.1", &to, k, "0", "5000"]), "OK");
            }
            l
        };
        let arrived = |slot: u16| {
            let mut x = doors.slots.lock().unwrap();
            (x.0[slot as usize], _) = (2, x.1.remove(&slot));
        };
        let gone: Vec<String> = (0..8000).step_by(4).flat_map(|slot| go(slot, 1)).collect();
        for slot in (0..8000).step_by(8) {
            go(slot, 1000);
            arrived(slot);
        }
        // The rest stays on its way until these keys were found at the other server.
        let alone = |k: &str| k[1..].parse::<u32>().unwrap() >= 22100;
        let l: Vec<&String> = gone.iter().filter(|k| slot(k.as_bytes()) % 8 == 4 && alone(k)).collect();
        assert!(l.len() > 20, "{}", l.len());
        for k in l {
            assert_eq!(c.ask(&["exists", k]), "1", "{k}");
        }
        for slot in (4..8000).step_by(8) {
            go(slot, 1000);
            arrived(slot);
        }
    });
}
/// One server of the cluster is lost, and after a while its replica takes its place.
#[test]
fn a_cluster_loses_a_server_meanwhile() {
    one_from_many(|_, doors, new| {
        doors.gone[0].store(true, SeqCst);
        // Those of the others come all the time. No other client asks for these.
        let mut c = new.client();
        for k in (22100..24000).map(|i| format!("k{i}")).filter(|k| slot(k.as_bytes()) >= 8000) {
            assert_eq!(c.ask(&["exists", &k]), "1", "{k}");
        }
        doors.slots.lock().unwrap().0.iter_mut().filter(|n| **n == 0).for_each(|n| *n = 3);
    });
}
/// A program that still writes to the old server waits, and what it wrote before is here.
#[test]
fn late_writes_wait_there() {
    let old = Server::start(&["--threads", "2"]);
    old.client().ask(&["eval", load::FILL, "0", "0", "50000"]);
    let (count, stop) = (AtomicU64::new(0), AtomicBool::new(false));
    scope(|s| {
        let writer = s.spawn(|| {
            let mut c = old.client();
            while !stop.load(SeqCst) && c.ask(&["incr", "count"]) != "" {
                count.fetch_add(1, SeqCst);
            }
        });
        until("it writes", || count.load(SeqCst) > 1000);
        let new = takes(&old, &["--takeover-pause-writes", "yes"]);
        let mut c = new.client();
        let here = c.ask(&["get", "count"]);
        assert_eq!(here, count.load(SeqCst).to_string());
        ended(&new);
        // Also when the pause ends, it is not over.
        assert_eq!(old.client().ask(&["client", "unpause"]), "OK");
        sleep(Duration::from_millis(2500));
        let then = count.load(SeqCst);
        sleep(Duration::from_millis(300));
        assert_eq!((count.load(SeqCst), old.client().ask(&["get", "count"])), (then, then.to_string()));
        assert_eq!(
            (c.ask(&["get", "count"]), c.ask(&["incr", "count"])),
            (here.clone(), (here.parse::<u64>().unwrap() + 1).to_string())
        );
        drop(new);
        stop.store(true, SeqCst);
        old.client().ask(&["client", "unpause"]);
        writer.join().unwrap();
    });
    let new =
        Server::start(&["--takeover", "memcached://127.0.0.1:1", "--takeover-pause-writes", "yes", "--port", "0"]);
    until("it says that this is not possible", || {
        std::fs::read_to_string(new.dir.join("log"))
            .unwrap()
            .contains("Memcached has no command for takeover-pause-writes")
    });
}
/// From the end of the move on the old server gets the changes of the new one. A write that somebody left there would come
/// in between.
#[test]
fn who_still_waits_is_sent_away() {
    let old = Server::start(&["--threads", "2"]);
    let mut there = old.client();
    there.ask(&["rpush", "l", "0"]);
    // The data comes only when the second address answers, so that the pause is there before the end.
    assert_eq!(there.ask(&["client", "pause", "20000", "write"]), "OK");
    let (mut waits, mut reads) = (old.client(), old.client());
    waits.send(&["rpush", "l", "late"]);
    reads.ask(&["get", "l:none"]);
    let at = format!("127.0.0.1:{}", old.port);
    let new = takes(&old, &["--takeover-pause-writes", "yes", "--mirror", &at]);
    let mut c = new.client();
    assert_eq!(c.ask(&["rpush", "l", "1"]), "2");
    until("the old server gets the changes", || new.info("mirror_state") == "following");
    until("the change is there", || there.ask(&["lrange", "l", "0", "-1"]) == "0 1");
    assert_eq!(waits.try_ask(&["ping"]), None, "it hears that its write was not done");
    assert_eq!(reads.ask(&["ping"]), "PONG");
    assert_eq!(there.ask(&["set", "k", "v"]), "OK", "the pause is over");
}
/// When the old server does not let its writes wait, nothing is read from it.
#[test]
fn without_the_pause_no_key_comes() {
    let old = Server::start(&["--threads", "1"]);
    let mut c = old.client();
    c.ask(&["set", "k", "v"]);
    assert_eq!(c.ask(&["acl", "setuser", "reader", "on", ">pw", "~*", "&*", "+@all", "-client|pause"]), "OK");
    let new = takes(&old, &["--takeover-pause-writes", "yes", "--masteruser", "reader", "--masterauth", "pw"]);
    let (mut c, start) = (new.client(), Instant::now());
    for _ in 0..40 {
        let e = c.ask(&["get", "k"]);
        assert!(e.contains("refuses: its writes do not wait there: NOPERM"), "{e}");
        sleep(Duration::from_millis(10));
    }
    assert!(start.elapsed().as_secs() < 30, "nobody has to wait for an answer that is known");
    assert_ne!(new.info("takeover_state"), "done");
}
/// Two servers that have nothing to do with each other.
#[test]
fn several_servers_have_to_be_a_cluster() {
    let old = [0, 1].map(|_| Server::start(&["--threads", "1"]));
    let from = old.iter().map(|s| format!("127.0.0.1:{}", s.port)).collect::<Vec<_>>().join(",");
    let new = Server::start(&["--threads", "2", "--takeover", &from]);
    until("it says so", || new.info("takeover_last_error").contains("belongs to no cluster"));
    assert!(new.client().ask(&["get", "k"]).contains("belongs to no cluster"));
}
