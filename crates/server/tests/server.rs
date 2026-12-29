//! The server as a whole: started as a process of its own, and asked through a socket.
use std::collections::{HashMap, HashSet};
use std::io::{BufRead, BufReader, Read, Write};
use std::os::unix::net::UnixStream;
use std::panic::{AssertUnwindSafe, catch_unwind, resume_unwind};
use std::path::PathBuf;
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering::*};
use std::thread::{scope, sleep};
use std::time::{Duration, Instant};

#[path = "server/audit.rs"]
mod audit;
#[path = "server/changes.rs"]
mod changes;
#[path = "server/check.rs"]
mod check;
#[path = "server/cluster.rs"]
mod cluster;
#[path = "server/flows.rs"]
mod flows;
#[path = "server/group.rs"]
mod group;
#[path = "server/http.rs"]
mod http;
#[path = "server/idle.rs"]
mod idle;
#[path = "server/instant.rs"]
mod instant;
#[path = "server/load.rs"]
mod load;
#[path = "server/memcached.rs"]
mod memcached;
#[path = "server/mirror.rs"]
mod mirror;
#[path = "server/mirrors.rs"]
mod mirrors;
#[path = "server/moves.rs"]
mod moves;
#[path = "server/password.rs"]
mod password;
#[path = "server/takeover.rs"]
mod takeover;
#[path = "server/tls.rs"]
mod tls;

struct Server {
    p: Child,
    dir: PathBuf,
    port: u16,
    args: Vec<String>,
}
impl Server {
    /// Starts one with a folder and a port of its own on this machine.
    fn start(args: &[&str]) -> Server {
        Server::at(None, args)
    }
    /// The same with a port that others have to know before.
    fn at(port: Option<u16>, args: &[&str]) -> Server {
        static COUNT: AtomicUsize = AtomicUsize::new(0);
        loop {
            let (n, id) = (COUNT.fetch_add(1, SeqCst), std::process::id());
            let dir = std::env::temp_dir().join(format!("densor-test-{id}-{n}"));
            std::fs::create_dir_all(&dir).unwrap();
            let port = port.unwrap_or(20000 + ((id as usize * 32 + n) % 12000) as u16);
            let args = args.iter().map(|a| a.to_string()).chain(["--port".into(), port.to_string()]).collect();
            let mut s = Server { p: Server::run(&dir, &args), dir, port, args };
            // Another program may have this port.
            if s.answers() || !std::fs::read_to_string(s.dir.join("log")).unwrap().contains("Address already in use") {
                return s;
            }
        }
    }
    fn run(dir: &PathBuf, args: &Vec<String>) -> Child {
        let log = std::fs::File::options().create(true).append(true).open(dir.join("log")).unwrap();
        Command::new(env!("CARGO_BIN_EXE_densor-server"))
            .args(["--unixsocket", "socket", "--save", "", "--threads", "4", "--enable-debug-command", "yes"])
            .args(args)
            .args(std::env::var("DENSOR_ARGS").unwrap_or_default().split_whitespace())
            .current_dir(dir)
            .stdout(Stdio::from(log))
            .spawn()
            .unwrap()
    }
    /// Waits until it answers. False: it ended.
    fn answers(&mut self) -> bool {
        let mut there = true;
        until("the server answers", || {
            there = self.p.try_wait().unwrap().is_none();
            !there || UnixStream::connect(self.socket()).is_ok() && self.client().ask(&["ping"]) == "PONG"
        });
        there
    }
    /// Ends it in the middle of everything, and starts it again.
    fn crash(&mut self) {
        self.p.kill().unwrap();
        self.p.wait().unwrap();
        self.p = Server::run(&self.dir, &self.args);
        assert!(self.answers(), "it does not start again");
    }
    fn socket(&self) -> PathBuf {
        self.dir.join("socket")
    }
    fn client(&self) -> Client {
        let c = UnixStream::connect(self.socket()).unwrap();
        // Who waits longer than this waits for ever.
        c.set_read_timeout(Some(Duration::from_secs(60))).unwrap();
        Client(BufReader::new(c))
    }
    fn info(&self, field: &str) -> String {
        let all = self.client().ask(&["info", "all"]);
        let line = all.lines().find_map(|l| l.strip_prefix(field)?.strip_prefix(':'));
        line.unwrap_or("").trim().into()
    }
}
impl Drop for Server {
    fn drop(&mut self) {
        let _ = (self.p.kill(), self.p.wait());
        if std::thread::panicking() {
            println!(
                "---- {}\n{}",
                self.dir.display(),
                std::fs::read_to_string(self.dir.join("log")).unwrap_or_default()
            );
        }
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}
/// A request as clients send it.
fn wire(words: &[&str]) -> String {
    let head = format!("*{}\r\n", words.len());
    words.iter().fold(head, |b, w| b + &format!("${}\r\n{w}\r\n", w.len()))
}
struct Client<S = UnixStream>(BufReader<S>);
impl<S: Read + Write> Client<S> {
    /// False when the server is gone.
    fn send(&mut self, words: &[&str]) -> bool {
        self.0.get_mut().write_all(wire(words).as_bytes()).is_ok()
    }
    /// The answer as text. Nothing when the server is gone.
    fn answer(&mut self) -> Option<String> {
        let mut l = String::new();
        self.0.read_line(&mut l).ok().filter(|n| *n > 0)?;
        let (kind, rest) = (l.as_bytes()[0], l[1..].trim_end());
        Some(match kind {
            b'$' if rest == "-1" => "(nil)".into(),
            b'$' => {
                let mut b = vec![0; rest.parse::<usize>().unwrap() + 2];
                self.0.read_exact(&mut b).ok()?;
                String::from_utf8_lossy(&b[..b.len() - 2]).into_owned()
            }
            b'*' if rest == "-1" => "(nil)".into(),
            b'*' | b'>' | b'%' => {
                let n = rest.parse().unwrap_or(0) * if kind == b'%' { 2 } else { 1 };
                let l: Option<Vec<_>> = (0..n).map(|_| self.answer()).collect();
                l?.join(" ")
            }
            b'_' => "(nil)".into(),
            _ => rest.into(),
        })
    }
    fn try_ask(&mut self, words: &[&str]) -> Option<String> {
        if self.send(words) { self.answer() } else { None }
    }
    #[track_caller]
    fn ask(&mut self, words: &[&str]) -> String {
        self.try_ask(words).expect("an answer")
    }
}
#[track_caller]
fn until(what: &str, mut f: impl FnMut() -> bool) {
    let start = Instant::now();
    while !f() {
        assert!(start.elapsed() < Duration::from_secs(60), "waited too long until {what}");
        sleep(Duration::from_millis(5));
    }
}
/// Eight clients that do the same again and again, while something else goes on.
fn meanwhile<R>(s: &Server, again: impl Fn(usize, &mut Client) + Sync, f: impl FnOnce() -> R) -> R {
    let stop = AtomicBool::new(false);
    scope(|t| {
        for i in 0..8 {
            let (mut c, again, stop) = (s.client(), &again, &stop);
            t.spawn(move || {
                while !stop.load(Relaxed) {
                    again(i, &mut c);
                }
            });
        }
        // The clients also end when `f` fails.
        let r = catch_unwind(AssertUnwindSafe(f));
        stop.store(true, Relaxed);
        r.unwrap_or_else(|e| resume_unwind(e))
    })
}
/// Many clients that count in keys of their own and in some that all share, while something else goes on. One of them
/// reads the big key all the time, which takes so long that at any moment others wait for its lock.
fn under_load<R>(s: &Server, f: impl FnOnce() -> R) -> R {
    s.client().ask(&["eval", "for i = 1, 5000 do redis.call('zadd', 'big', 'nx', 0, i) end", "0"]);
    let again = |i: usize, c: &mut Client| {
        let mine = format!("mine:{i}");
        c.ask(&["incr", &mine]);
        if i == 0 {
            c.ask(&["zintercard", "2", "big", "big"]);
        } else {
            c.ask(&["zincrby", "big", "1", &mine]);
        }
        c.ask(&["rpush", "shared", &mine]);
        c.ask(&["ltrim", "shared", "-100", "-1"]);
    };
    meanwhile(s, again, f)
}

#[test]
fn exec_conditions_do_not_count_as_reads() {
    let s = Server::start(&["--notify-keyspace-events", "Em"]);
    let (mut c, mut events) = (s.client(), s.client());
    let channel = "__keyevent@0__:keymiss";
    assert_eq!(events.ask(&["subscribe", channel]), format!("subscribe {channel} 1"));
    assert_eq!(c.ask(&["set", "present", "v"]), "OK");
    let counts = || (s.info("keyspace_hits"), s.info("keyspace_misses"));
    let before = counts();
    for (condition, reply) in [
        (&["exec", "ifeq", "present", "v", "ifne", "missing", "v"][..], "PONG"),
        (&["exec", "ifeq", "absent", "v"], "(nil)"),
    ] {
        assert_eq!(c.ask(&["multi"]), "OK");
        assert_eq!(c.ask(&["ping"]), "QUEUED");
        assert_eq!(c.ask(condition), reply);
    }
    assert_eq!(counts(), before);
    assert_eq!(c.ask(&["get", "other"]), "(nil)");
    assert_eq!(events.answer().unwrap(), format!("message {channel} other"));
}

/// Every change is in the first snapshot of the log or in the changes after it, also one that waited for a lock while
/// the snapshot was taken.
#[test]
fn log_begins_under_load() {
    let s = Server::start(&["--appendonly", "no"]);
    let mut c = s.client();
    for _ in 0..12 {
        under_load(&s, || {
            sleep(Duration::from_millis(5));
            assert_eq!(c.ask(&["config", "set", "appendonly", "yes"]), "OK");
            until("the log is whole", || s.info("aof_rewrite_in_progress") == "0" && s.info("aof_enabled") == "1");
        });
        let before = c.ask(&["debug", "digest"]);
        assert_eq!(c.ask(&["debug", "loadaof"]), "OK");
        assert_eq!(c.ask(&["debug", "digest"]), before);
        assert_eq!(c.ask(&["config", "set", "appendonly", "no"]), "OK");
    }
}
/// Clients that count, each with a key of its own, until they get the answer that `ends` knows. Returns the last number
/// each was told before.
fn count_until(s: &Server, ends: fn(&str) -> bool, f: impl FnOnce()) -> Vec<usize> {
    scope(|t| {
        let all: Vec<_> = (0..8)
            .map(|i| {
                let mut c = s.client();
                t.spawn(move || {
                    let (mut last, key) = (0, format!("count:{i}"));
                    loop {
                        let a = c.ask(&["incr", &key]);
                        match a.parse() {
                            _ if last > 0 && ends(&a) => return last,
                            Ok(n) => last = n,
                            Err(_) => panic!("{a}"),
                        }
                    }
                })
            })
            .collect();
        f();
        all.into_iter().map(|t| t.join().unwrap()).collect()
    })
}
/// The replica has everything, and all of it is the same. A key that goes by itself between the two questions makes a
/// difference that does not stay.
fn same(s: &Server, r: &Server) {
    let digests = || {
        until("the replica is there", || s.info("master_repl_offset") == r.info("slave_repl_offset"));
        (s.client().ask(&["debug", "digest"]), r.client().ask(&["debug", "digest"]))
    };
    let first = digests();
    if first.0 != first.1 {
        eprintln!("not the same at first: {first:?}");
        until("both have the same", || matches!(digests(), (a, b) if a == b));
    }
}

/// Acts as a replica until it has the whole copy. The copy, and the name and the place of the stream.
fn take_copy(s: &Server, port: &str, more: &[&str]) -> (Client, Vec<u8>, String, usize) {
    let mut c = s.client();
    c.ask(&["REPLCONF", "listening-port", port]);
    c.ask(more);
    c.ask(&["REPLCONF", "capa", "eof", "capa", "psync2"]);
    assert!(c.send(&["PSYNC", "?", "-1"]));
    let (mut l, mut first) = (String::new(), String::new());
    while !l.starts_with("$EOF:") {
        l.clear();
        c.0.read_line(&mut l).unwrap();
        if l.starts_with("+FULLRESYNC") {
            first = l.clone();
        }
    }
    let (mark, mut all) = (l.trim_end()[5..].as_bytes().to_vec(), vec![]);
    while !all.ends_with(&mark) {
        let mut b = [0];
        c.0.read_exact(&mut b).unwrap();
        all.push(b[0]);
    }
    until("the server sent all", || s.info("slave0").contains("state=online"));
    let w: Vec<&str> = first.split_whitespace().collect();
    (c, all, w[1].into(), w[2].parse().unwrap())
}
/// A server that cannot read a copy leaves without a word. It gets older files then, and KeyDB gets them at once.
#[test]
fn who_cannot_read_a_copy_gets_an_older_one() {
    let s = Server::start(&["--repl-diskless-sync-delay", "0"]);
    s.client().ask(&["RPUSH", "l", "a", "b"]);
    let copy = |port: &str, more: &[&str]| {
        let (c, all, ..) = take_copy(&s, port, more);
        drop(c);
        until("the replica is gone", || s.info("connected_slaves") == "0");
        String::from_utf8_lossy(&all[..9]).into_owned()
    };
    let nothing = ["REPLCONF", "capa", "eof"];
    let seen: Vec<String> = (0..4).map(|_| copy("7001", &nothing)).collect();
    assert_eq!(seen, ["REDIS0011", "REDIS0010", "REDIS0009", "REDIS0011"]);
    assert_eq!(copy("7002", &["REPLCONF", "uuid", "x"]), "REDIS0009");
    // Who names its version reads what this server writes.
    let seen: Vec<String> = (0..2).map(|_| copy("7003", &["REPLCONF", "version", "9.2.2"])).collect();
    assert_eq!(seen, ["REDIS0011", "REDIS0011"]);
    s.client().ask(&["CONFIG", "SET", "rdb-save-version", "9"]);
    assert_eq!(copy("7001", &nothing), "REDIS0009");
}

/// The replica that shall lead loses its link. It may come back and go on, and nobody waits for ever when it does not.
#[test]
fn a_change_of_roles_waits_for_a_replica_that_comes_back() {
    let s = Server::start(&["--repl-diskless-sync-delay", "0"]);
    let (c, _, name, at) = take_copy(&s, "7001", &["REPLCONF", "ip-address", "127.0.0.1"]);
    let mut other = s.client();
    assert_eq!(other.ask(&["SET", "a", "1"]), "OK");
    assert_eq!(other.ask(&["FAILOVER", "TO", "127.0.0.1", "7001"]), "OK");
    assert_eq!(s.info("master_failover_state"), "waiting-for-sync");
    drop(c);
    until("the replica is gone", || s.info("connected_slaves") == "0");
    let back = |port: &str, name: &str, at: &str| {
        let mut c = s.client();
        c.ask(&["REPLCONF", "listening-port", port, "ip-address", "127.0.0.1"]);
        c.ask(&["REPLCONF", "capa", "eof", "capa", "psync2"]);
        let l = c.ask(&["PSYNC", name, at]);
        (c, l)
    };
    let (c, l) = back("7001", &name, &(at + 1).to_string());
    assert_eq!(l, format!("CONTINUE {name}"));
    // Writes would wait for a whole copy.
    assert_eq!(back("7002", "?", "-1").1, "NOMASTERLINK Can't SYNC while failing over");
    drop(c);
    until("nobody waits any more", || s.info("master_failover_state") == "no-failover");
    assert_eq!((other.ask(&["SET", "a", "2"]), s.info("role")), ("OK".into(), "master".into()));
}

#[test]
fn answered_writes_survive_a_kill() {
    let mut s = Server::start(&["--appendonly", "yes", "--appendfsync", "everysec"]);
    for round in 0..3 {
        // What each client was told last.
        let told: Vec<_> = (0..8).map(|_| AtomicUsize::new(0)).collect();
        let key = |i: usize| format!("count:{round}:{i}");
        scope(|t| {
            for (i, told) in told.iter().enumerate() {
                let (mut c, key) = (s.client(), key(i));
                t.spawn(move || {
                    while let Some(n) = c.try_ask(&["incr", &key]) {
                        told.store(n.parse().unwrap(), SeqCst);
                    }
                });
            }
            sleep(Duration::from_millis(400));
            unsafe { libc::kill(s.p.id() as i32, libc::SIGKILL) };
        });
        s.crash();
        let mut c = s.client();
        for (i, told) in told.iter().enumerate() {
            let (told, there) = (told.load(SeqCst), c.ask(&["get", &key(i)]).parse::<usize>().unwrap());
            assert!(told > 0 && (told..=told + 1).contains(&there), "answered {told}, there are {there}");
        }
    }
}
/// With a log that goes to the disk once a second, replies wait until the file has the change and never for the disk, which
/// takes three seconds here.
#[test]
fn a_slow_disk_delays_no_reply() {
    let s = Server::start(&["--appendonly", "yes", "--appendfsync", "everysec"]);
    let mut c = s.client();
    // Whoever writes has the files so long that all others come meanwhile.
    assert_eq!(c.ask(&["debug", "aof-flush-sleep", "5000"]), "OK");
    assert_eq!(c.ask(&["debug", "aof-sync-sleep", "3000000"]), "OK");
    let (late, all) = (AtomicUsize::new(0), AtomicUsize::new(0));
    let again = |i: usize, c: &mut Client| {
        let start = Instant::now();
        c.ask(&["incr", &format!("count:{i}")]);
        late.fetch_add((start.elapsed() > Duration::from_millis(400)) as usize, Relaxed);
        all.fetch_add(1, Relaxed);
    };
    meanwhile(&s, again, || sleep(Duration::from_secs(10)));
    let (late, all) = (late.into_inner(), all.into_inner());
    // Each client would wait once for each of the three times that the disk gets everything.
    assert!(late < 8, "{late} of {all} replies came late");
    println!("{late} of {all} replies came late");
}
/// Keys of every type, small ones and large ones, some with an end far away.
const EVERY_TYPE: &str = "
for i = 1, 3500 do
  local k, t, w = 'k:' .. i, i % 7, {}
  for j = 1, i % 50 < 2 and 300 or i % 6 + 1 do w[j] = (i * 7919 + j * 104729) % 1000003 end
  if t == 0 then redis.call('set', k, string.rep('v', i % 900) .. i) end
  if t == 1 then redis.call('set', k, i) end
  if t == 2 then redis.call('rpush', k, unpack(w)) end
  if t == 3 then redis.call('sadd', k, unpack(w)) end
  for j, x in ipairs(w) do
    if t == 4 then redis.call('zadd', k, x + 0.5, 'm' .. x) end
    if t == 5 then redis.call('hset', k, 'f' .. x, x) end
    if t == 6 then redis.call('xadd', k, i .. '-' .. j, 'f', x) end
  end
  if i % 5 == 0 then redis.call('pexpireat', k, 4102444800000) end
end
for j = 1, 4000 do
  redis.call('rpush', 'large:list', j)
  redis.call('sadd', 'large:set', 'm' .. j)
  redis.call('zadd', 'large:zset', j, 'm' .. j)
  redis.call('hset', 'large:hash', 'f' .. j, j)
end
return 'OK'";
/// The sum of the first numbers of all pairs, or a pair that is not one.
const PAIRS: &str = "
local sum = 0
for n = 0, 999 do
  local x, y = redis.call('get', 'x:' .. n), redis.call('get', 'y:' .. n)
  if x ~= y then return 'pair ' .. n .. ' is ' .. tostring(x) .. ' and ' .. tostring(y) end
  sum = sum + (x or 0)
end
return sum";
/// Several threads write a file or a copy together. All keys are in it as they were at one moment, also while others write.
#[test]
fn many_threads_save_one_moment() {
    // A save that somebody waits for has eight threads then, the others two.
    let mut s = Server::start(&["--threads", "8", "--repl-diskless-sync-delay", "0"]);
    let mut c = s.client();
    c.ask(&["debug", "populate", "200000", "text", "40"]);
    for db in ["0", "3", "9"] {
        c.ask(&["select", db]);
        assert_eq!(c.ask(&["eval", EVERY_TYPE, "0"]), "OK");
    }
    let still = c.ask(&["debug", "digest"]);
    for how in ["save", "bgsave"] {
        let told = AtomicUsize::new(0);
        let raise = |i: usize, c: &mut Client| {
            let n = (told.load(Relaxed) * 8 + i) % 1000;
            for words in [&["select", "5"][..], &["multi"], &["incr", &format!("x:{n}")], &["incr", &format!("y:{n}")]]
            {
                c.ask(words);
            }
            assert_eq!(c.ask(&["exec"]).split(' ').count(), 2);
            told.fetch_add(1, SeqCst);
        };
        let (least, most) = meanwhile(&s, raise, || {
            until("there are pairs", || told.load(SeqCst) > 2000);
            let least = told.load(SeqCst);
            let answer = s.client().ask(&[how]);
            assert!(["OK", "Background saving started"].contains(&&answer[..]), "{answer}");
            until("the file is there", || s.info("rdb_bgsave_in_progress") == "0");
            assert_eq!(s.info("rdb_last_bgsave_status"), "ok");
            (least, told.load(SeqCst) + 8)
        });
        s.crash();
        let mut c = s.client();
        c.ask(&["select", "5"]);
        let sum = c.ask(&["eval", PAIRS, "0"]);
        assert!(sum.parse().is_ok_and(|n: usize| (least..=most).contains(&n)), "{how}: {sum}, not {least} to {most}");
        c.ask(&["flushdb"]);
        assert_eq!(c.ask(&["debug", "digest"]), still, "after {how}");
    }
    for direct in ["yes", "no"] {
        assert_eq!(s.client().ask(&["config", "set", "repl-diskless-sync", direct]), "OK");
        let r = Server::start(&[]);
        assert_eq!(r.client().ask(&["replicaof", "127.0.0.1", &s.port.to_string()]), "OK");
        under_load(&s, || until("the replica has a copy", || r.info("master_link_status") == "up"));
        same(&s, &r);
    }
}
#[test]
fn a_replica_goes_on_after_cuts() {
    let (s, r) = (Server::start(&["--repl-diskless-sync-delay", "0"]), Server::start(&[]));
    assert_eq!(r.client().ask(&["replicaof", "127.0.0.1", &s.port.to_string()]), "OK");
    let up = || r.info("master_link_status") == "up";
    under_load(&s, || {
        until("the replica has a copy", up);
        for _ in 0..10 {
            assert_eq!(r.client().ask(&["client", "kill", "type", "master"]), "1");
            sleep(Duration::from_millis(30));
            until("the replica is back", up);
        }
    });
    same(&s, &r);
    assert_eq!((&s.info("sync_full")[..], &s.info("sync_partial_ok")[..]), ("1", "10"));
}
/// The first copy may take minutes. A server that is told to follow another one meanwhile does that at once.
#[test]
fn another_primary_ends_a_copy() {
    let fill = |s: &Server, name: &str| s.client().ask(&["debug", "populate", "1000", name, "10000"]);
    let debug = ["--enable-debug-command", "yes", "--repl-diskless-sync-delay", "0", "--rdbcompression", "no"];
    // One sends its keys slowly, and the replica takes them from the connection. The other time the replica is slow, with a file.
    let slow = [["--rdb-key-save-delay", "20000"], ["--rdbcompression", "no"]];
    let replica = [["--repl-diskless-load", "flush-before-load"], ["--key-load-delay", "20000"]];
    for (slow, replica) in slow.iter().zip(&replica) {
        let (a, b) = (Server::start(&[&debug[..], slow].concat()), Server::start(&debug));
        let r = Server::start(replica);
        fill(&a, "a");
        fill(&b, "b");
        let mut c = r.client();
        let follow = |c: &mut Client, s: &Server| c.ask(&["replicaof", "127.0.0.1", &s.port.to_string()]);
        let goes_in = || until("a copy goes in", || r.info("loading") == "1");
        assert_eq!(follow(&mut c, &a), "OK");
        goes_in();
        // Nobody gets an empty primary, and who says the same again changes nothing.
        assert!(c.ask(&["replicaof", "no", "one"]).starts_with("LOADING"));
        assert_eq!(follow(&mut c, &a), "OK Already connected to specified master");
        assert!(c.ask(&["get", "a:1"]).starts_with("LOADING"));
        assert_eq!(r.info("loading"), "1");
        assert_eq!(c.ask(&["config", "set", "key-load-delay", "0"]), "OK");
        let begun = Instant::now();
        assert_eq!(follow(&mut c, &b), "OK");
        assert!(begun.elapsed() < Duration::from_secs(5), "{:?}", begun.elapsed());
        until("the replica has the other data", || r.info("master_link_status") == "up");
        same(&b, &r);
        // The same as a part of a transaction, which is how Sentinel asks for it.
        assert_eq!(c.ask(&["config", "set", replica[0].trim_start_matches('-'), replica[1]]), "OK");
        assert_eq!(follow(&mut c, &a), "OK");
        goes_in();
        assert_eq!(c.ask(&["multi"]), "OK");
        assert_eq!(c.ask(&["slaveof", "127.0.0.1", &b.port.to_string()]), "QUEUED");
        assert_eq!(c.ask(&["client", "kill", "type", "pubsub"]), "QUEUED");
        let begun = Instant::now();
        assert_eq!(c.ask(&["exec"]), "OK 0");
        assert!(begun.elapsed() < Duration::from_secs(5), "{:?}", begun.elapsed());
        assert_eq!(c.ask(&["config", "set", "key-load-delay", "0"]), "OK");
        until("the replica has the other data again", || r.info("master_link_status") == "up");
        same(&b, &r);
    }
}
/// A primary that moves its writes to a replica holds them until it hears that the replica has everything.
#[test]
fn a_replica_says_soon_that_it_has_everything() {
    let (s, r) = (Server::start(&["--repl-diskless-sync-delay", "0"]), Server::start(&[]));
    assert_eq!(r.client().ask(&["replicaof", "127.0.0.1", &s.port.to_string()]), "OK");
    let heard = || s.info("slave0").contains(&format!("offset={},", s.info("master_repl_offset")));
    until("the replica has a copy", || r.info("master_link_status") == "up" && heard());
    let (mut c, start) = (s.client(), Instant::now());
    for i in 0..10 {
        assert_eq!(c.ask(&["set", "k", &i.to_string()]), "OK");
        until("the primary has heard of it", heard);
    }
    // A replica that tells it once a second would need ten.
    assert!(start.elapsed() < Duration::from_secs(5), "{:?}", start.elapsed());
}
/// Sends a signal to a server. After a stop nothing runs in it any more when this returns.
fn signal(s: &Server, name: &str) {
    let id = s.p.id().to_string();
    assert!(Command::new("kill").args([name, &id]).status().unwrap().success());
    let state = |t: std::fs::DirEntry| std::fs::read_to_string(t.path().join("stat")).unwrap_or_default();
    let still = |t: std::fs::DirEntry| state(t).rsplit(") ").next().is_some_and(|x| x.starts_with('T'));
    let all_still = || std::fs::read_dir(format!("/proc/{id}/task")).unwrap().all(|t| still(t.unwrap()));
    if name == "-STOP" {
        until("it stands still", all_still);
    }
}
/// Ending a server while its log gets the first base would lose data, so it refuses that once. Whoever insists is obeyed.
#[test]
fn an_end_that_was_refused_can_be_forced() {
    let mut s = Server::start(&[]);
    let mut c = s.client();
    (0..3).for_each(|i| assert_eq!(c.ask(&["set", &i.to_string(), "x"]), "OK"));
    assert_eq!(c.ask(&["config", "set", "rdb-key-save-delay", "10000000", "appendonly", "yes"]), "OK");
    until("the first base is on its way", || s.info("aof_rewrite_in_progress") == "1");
    signal(&s, "-TERM");
    until("it refuses", || std::fs::read_to_string(s.dir.join("log")).unwrap().contains("can't exit"));
    until("it goes on", || s.client().try_ask(&["set", "after", "1"]).is_some_and(|a| a == "OK"));
    assert_eq!(s.client().ask(&["config", "set", "shutdown-on-sigterm", "force"]), "OK");
    signal(&s, "-TERM");
    until("it ends", || s.p.try_wait().unwrap().is_some());
}
#[test]
fn a_planned_failover_loses_nothing() {
    let (s, r) = (Server::start(&["--repl-diskless-sync-delay", "0"]), Server::start(&[]));
    assert_eq!(r.client().ask(&["replicaof", "127.0.0.1", &s.port.to_string()]), "OK");
    until("the replica has a copy", || r.info("master_link_status") == "up");
    let told = count_until(
        &s,
        |a| a.starts_with("READONLY"),
        || {
            sleep(Duration::from_millis(200));
            assert_eq!(s.client().ask(&["failover"]), "OK");
            until("the other one leads", || r.info("role") == "master" && s.info("master_link_status") == "up");
        },
    );
    let mut c = r.client();
    for (i, told) in told.iter().enumerate() {
        assert_eq!(c.ask(&["get", &format!("count:{i}")]), told.to_string());
    }
    same(&r, &s);
}
#[test]
fn keys_that_change_move_whole() {
    let (s, to) = (Server::start(&[]), Server::start(&[]));
    // A counter that begins again was moved.
    let told = count_until(
        &s,
        |a| a == "1",
        || {
            let mut c = s.client();
            sleep(Duration::from_millis(100));
            for i in 0..8 {
                let r = c.ask(&["migrate", "127.0.0.1", &to.port.to_string(), &format!("count:{i}"), "0", "5000"]);
                assert_eq!(r, "OK");
            }
        },
    );
    let mut c = to.client();
    for (i, told) in told.iter().enumerate() {
        assert_eq!(c.ask(&["get", &format!("count:{i}")]), told.to_string());
    }
}
/// Memory stays below the limit while many threads write, also after the limit was lowered. What goes is sent to a
/// replica, which ends up with the same keys.
#[test]
fn memory_stays_below_the_limit() {
    const MB: u64 = 1 << 20;
    // Between two looks at the sum every thread may add a little, see `step` in evict.rs.
    const SLACK: u64 = 512 << 10;
    let s =
        Server::start(&["--maxmemory", "48mb", "--maxmemory-policy", "allkeys-lru", "--repl-diskless-sync-delay", "0"]);
    let r = Server::start(&[]);
    assert_eq!(r.client().ask(&["replicaof", "127.0.0.1", &s.port.to_string()]), "OK");
    until("the replica has a copy", || r.info("master_link_status") == "up");
    let stop = AtomicBool::new(false);
    // The changes that wait for the replica do not count.
    let used = |c: &mut Client| {
        let all = c.ask(&["info", "memory"]);
        let field = |n: &str| all.lines().find_map(|l| l.strip_prefix(n)).unwrap().trim().parse::<u64>().unwrap();
        field("used_memory:") - field("mem_not_counted_for_evict:")
    };
    scope(|t| {
        for i in 0..8usize {
            let (mut c, stop) = (s.client(), &stop);
            t.spawn(move || {
                let mut n = i;
                while !stop.load(Relaxed) {
                    n = n.wrapping_mul(6364136223846793005).wrapping_add(1442695040888963407 + i);
                    let k = format!("k:{}", (n >> 33) % 200_000);
                    // Hexadecimal digits: packing makes half of them.
                    let v: String = (0..[10, 60, 60, 400, 3000][(n >> 40) % 5] / 10)
                        .map(|x| format!("{:010x}", (n ^ x).wrapping_mul(0x9E37_79B9_7F4A_7C15) >> 24))
                        .collect();
                    let a = match n >> 50 & 7 {
                        0 => c.ask(&["rpush", &format!("list:{}", (n >> 33) % 100), &v, &v, &v]),
                        1 | 2 => c.ask(&["get", &k]),
                        _ => c.ask(&["set", &k, &v]),
                    };
                    assert!(!a.starts_with("OOM"), "{a}");
                }
            });
        }
        let looks = catch_unwind(AssertUnwindSafe(|| {
            let mut c = s.client();
            until("memory is full", || s.info("evicted_keys").parse::<u64>().unwrap() > 1000);
            let mut top = 0;
            for _ in 0..300 {
                top = top.max(used(&mut c));
            }
            assert!(top <= 48 * MB + SLACK && top > 46 * MB, "{top} bytes with a limit of 48 MB");
            assert_eq!(c.ask(&["config", "set", "maxmemory", "32mb"]), "OK");
            until("memory is below the new limit", || used(&mut c) <= 32 * MB + SLACK);
            let top = (0..300).map(|_| used(&mut c)).max().unwrap();
            assert!(top <= 32 * MB + SLACK, "{top} bytes with a limit of 32 MB");
        }));
        stop.store(true, Relaxed);
        looks.unwrap_or_else(|e| resume_unwind(e));
    });
    same(&s, &r);
    assert_eq!(r.info("evicted_keys"), "0");
}
/// Data that is larger than the limit, but not when it is packed, comes in at full speed: no write is refused, and no
/// key goes.
#[test]
fn what_fits_packed_stays() {
    const KEYS: usize = 60_000;
    for policy in ["noeviction", "allkeys-lru"] {
        let s = Server::start(&["--maxmemory", "14mb", "--maxmemory-policy", policy]);
        orders(&s, KEYS);
        let size: usize = s.client().ask(&["strlen", "order:1"]).parse().unwrap();
        assert!(size * KEYS > 21 << 20, "{size} bytes for each are not more than fit");
        assert_eq!((s.client().ask(&["dbsize"]), s.info("evicted_keys")), (KEYS.to_string(), "0".into()), "{policy}");
    }
}
/// Writes so many records that look alike, of about 380 bytes each, as fast as four clients can.
fn orders(s: &Server, keys: usize) {
    scope(|t| {
        for part in 0..4 {
            let mut c = s.client();
            t.spawn(move || {
                let mut x = part as u64 + 1;
                let mut any = |n: u64| {
                    (x ^= x << 13, x ^= x >> 7, x ^= x << 17);
                    x % n
                };
                let mine: Vec<usize> = (0..keys).filter(|i| i % 4 == part).collect();
                for l in mine.chunks(32) {
                    for i in l {
                        let v = format!(
                            r#"{{"id":{i},"customer":{{"name":"Customer {}","email":"user{}@example.com","active":{}}},"#,
                            any(100_000),
                            any(1_000_000),
                            any(2) == 0,
                        ) + &format!(
                            r#""address":{{"street":"{} Main Street","city":"City {}","country":"Country {}"}},"#,
                            any(1000),
                            any(500),
                            any(100),
                        ) + &format!(
                            r#""order":{{"status":"delivered","currency":"EUR","total":{}.{:02},"items":{}}},"#,
                            any(5000),
                            any(100),
                            any(20),
                        ) + r#""tags":["online","returning"],"note":"Leave the parcel at the front desk, please","#
                            + r#""history":[{"event":"created"},{"event":"paid"},{"event":"shipped"}]}"#;
                        c.send(&["set", &format!("order:{i}"), &v]);
                    }
                    l.iter().for_each(|_| assert_eq!(c.answer().unwrap(), "OK"));
                }
            });
        }
    });
}
/// The most memory that the process had while this ran.
fn most_memory(s: &Server, f: impl FnOnce()) -> u64 {
    let stop = AtomicBool::new(false);
    scope(|t| {
        let look = t.spawn(|| {
            let mut most = 0;
            while !stop.load(Relaxed) {
                let l = std::fs::read_to_string(format!("/proc/{}/statm", s.p.id())).unwrap();
                most = most.max(l.split(' ').nth(1).unwrap().parse::<u64>().unwrap() * 4096);
                sleep(Duration::from_millis(2));
            }
            most
        });
        let r = catch_unwind(AssertUnwindSafe(f));
        stop.store(true, Relaxed);
        r.unwrap_or_else(|e| resume_unwind(e));
        look.join().unwrap()
    })
}
/// Without a limit in the settings the machine has one. Data that fits when it is packed gets in, however fast it comes, also
/// with the copy that a replica takes.
#[test]
fn a_small_machine_gets_more_in() {
    const MB: u64 = 1 << 20;
    let small = ["--memory-guard-total", "96mb"];
    let s = Server::start(&small);
    let most = most_memory(&s, || orders(&s, 250_000));
    assert!(most < 96 * MB, "{} MB of 96", most / MB);
    assert_eq!((s.client().ask(&["dbsize"]), s.info("evicted_keys")), ("250000".into(), "0".into()));
    let r = Server::start(&small);
    let most = most_memory(&r, || {
        assert_eq!(r.client().ask(&["replicaof", "127.0.0.1", &s.port.to_string()]), "OK");
        until("the replica has a copy", || r.info("master_link_status") == "up");
    });
    assert!(most < 96 * MB, "{} MB of 96 in the replica", most / MB);
    same(&s, &r);
}
/// A server that has used up its machine refuses to write instead of being killed, and goes on when there is room again.
/// With a policy that lets keys go, they do.
#[test]
fn a_full_machine_ends_no_server() {
    const MB: u64 = 1 << 20;
    let fill = |policy: &str, alone: bool| {
        let s = Server::start(&["--memory-guard-total", "80mb", "--maxmemory-policy", policy]);
        let mut c = s.client();
        assert_eq!(c.ask(&["debug", "pause-cron", if alone { "1" } else { "0" }]), "OK");
        assert_eq!(c.ask(&["set", "first", "one"]), "OK");
        let mut n = 7u64;
        let mut value = || {
            let mut digits = || {
                n = n.wrapping_mul(6364136223846793005).wrapping_add(1442695040888963407);
                format!("{:016x}", n)
            };
            (0..32).map(|_| digits()).collect::<String>()
        };
        let mut last = String::new();
        let most = most_memory(&s, || {
            for i in 0..250_000 {
                last = c.ask(&["set", &format!("k:{i}"), &value()]);
                if last != "OK" {
                    break;
                }
            }
        });
        assert!(most < 80 * MB, "{} MB of 80, {policy}, alone: {alone}", most / MB);
        if policy == "allkeys-lru" {
            assert_eq!(last, "OK");
            assert!(s.info("evicted_keys").parse::<u64>().unwrap() > 1000);
            return;
        }
        assert_eq!(last, "OOM command not allowed: the memory of this machine is used up.");
        // At the edge a little is freed now and then, so there is room for a few more.
        let mut more = 0;
        until("nothing has room", || {
            more += 1;
            c.ask(&["set", &format!("more:{more}"), &value()]) != "OK" && s.info("memory_guard") == "full"
        });
        assert_eq!(c.ask(&["get", "first"]), "one");
        assert_eq!((c.ask(&["del", "first"]), c.ask(&["flushall"])), ("1".into(), "OK".into()));
        until("it takes writes again", || c.ask(&["set", "again", "two"]) == "OK");
        assert_eq!(c.ask(&["debug", "pause-cron", "0"]), "OK");
        assert_eq!(c.ask(&["config", "set", "memory-guard", "no"]), "OK");
        until("the guard is off", || s.info("memory_guard") == "off");
    };
    // Without the thread that looks ten times a second the others have to do it.
    scope(|t| {
        for policy in ["noeviction", "allkeys-lru"] {
            for alone in [false, true] {
                t.spawn(move || fill(policy, alone));
            }
        }
    });
}
/// What packing frees goes back to the system, also when the clients are quiet and only some pieces of a run were freed.
#[test]
fn the_process_gets_smaller_too() {
    let s = Server::start(&[]);
    let mut c = s.client();
    let number = |name: &str| s.info(name).parse::<u64>().unwrap();
    let empty = (number("used_memory"), number("used_memory_rss"));
    let fill = "for i = KEYS[1] + 0, KEYS[1] + 9999 do local x = redis.sha1hex(i) \
                redis.call('rpush', 'events', '{\"id\":\"' .. x .. '\",\"type\":\"PushEvent\",\"owner\":\"user-' .. i % 977 .. \
                '\",\"public\":true,\"created_at\":\"2026-12-27T00:00:00Z\",\"payload\":{\"size\":' .. i % 7 .. ',\"ref\":\"main\"}}') \
                redis.call('sadd', 'names', x) redis.call('zadd', 'ranks', i * 31 % 100003, x) end";
    for i in 0..20 {
        c.ask(&["eval", fill, "1", &(i * 10_000).to_string()]);
    }
    let (raw, digest) = (number("used_memory"), c.ask(&["debug", "digest"]));
    let begin = Instant::now();
    loop {
        // What the process holds, and room between pieces in use.
        let (used, held) = (number("used_memory") - empty.0, number("used_memory_rss") - empty.1);
        let (loose, moved) = (number("allocator_frag_bytes"), number("active_defrag_hits"));
        let now = format!("{raw} bytes became {used}, the process has {held}, {loose} are loose, {moved} pieces moved");
        if used < raw * 3 / 4 && moved > 0 && held < used * 5 / 4 + (12 << 20) && loose < used / 4 + (2 << 20) {
            println!("{now} after {:.1?}", begin.elapsed());
            break;
        }
        assert!(begin.elapsed() < Duration::from_secs(25), "{now}");
        sleep(Duration::from_millis(500));
    }
    assert_eq!(c.ask(&["debug", "digest"]), digest);
    let threads = || std::fs::read_dir(format!("/proc/{}/task", s.p.id())).unwrap().count();
    let all = threads();
    assert_eq!(c.ask(&["config", "set", "jemalloc-bg-thread", "no"]), "OK");
    until("the threads of the allocator are gone", || threads() < all);
    let few = threads();
    assert_eq!(c.ask(&["config", "set", "jemalloc-bg-thread", "yes"]), "OK");
    until("one of them is back", || threads() > few);
}
/// FLUSHALL SYNC answers when the memory is free, and other clients are served all the time.
#[test]
fn an_emptied_server_has_its_memory_back() {
    let s = Server::start(&[]);
    let mut c = s.client();
    let empty: u64 = s.info("used_memory").parse().unwrap();
    let fill = "for i = 1, 200000 do redis.call('set', KEYS[1] .. i, i) end \
                for i = 1, 300 do for f = 1, 200 do redis.call('hset', 'h' .. i, f, KEYS[1] .. f) end end";
    for i in 0..4 {
        c.ask(&["eval", fill, "1", &format!("a long name for a key {i} ")]);
    }
    let number = |name: &str| s.info(name).parse::<u64>().unwrap();
    let full = number("used_memory");
    let done = AtomicBool::new(false);
    let slowest = scope(|t| {
        let (mut other, done) = (s.client(), &done);
        let others = t.spawn(move || {
            let mut slowest = Duration::ZERO;
            while !done.load(SeqCst) {
                let begin = Instant::now();
                assert_eq!(other.ask(&["incr", "n"]).parse::<u64>().map(|n| n > 0), Ok(true));
                slowest = slowest.max(begin.elapsed());
            }
            slowest
        });
        sleep(Duration::from_millis(20));
        assert_eq!(c.ask(&["flushall", "sync"]), "OK");
        // Garbage of the script goes a moment later.
        let left = number("used_memory") - number("used_memory_vm_total");
        done.store(true, SeqCst);
        assert!(left < empty + (1 << 20), "{full} bytes, then {left}, and {empty} at the start");
        others.join().unwrap()
    });
    assert!(slowest < Duration::from_millis(200), "somebody waited {slowest:?}");
    let begin = Instant::now();
    while number("used_memory") > empty + (1 << 20) {
        assert!(begin.elapsed() < Duration::from_secs(5), "{} bytes stay, {empty} at the start", number("used_memory"));
        sleep(Duration::from_millis(100));
    }
}
#[test]
fn only_who_may_ends_the_server() {
    let open = ["--enable-debug-command", "no", "--slowlog-log-slower-than", "0"];
    let mut s = Server::start(&open);
    let mut c = s.client();
    for words in [&["debug", "help"][..], &["debug", "segfault"], &["debug", "panic"]] {
        assert!(c.ask(words).starts_with("ERR DEBUG command not allowed."), "{words:?} ran");
    }
    // The password in a command that was slow stays out of the list.
    c.ask(&["migrate", "127.0.0.1", "1", "missing", "0", "1000", "auth", "secret"]);
    let list = c.ask(&["slowlog", "get"]);
    assert!(list.contains("migrate 127.0.0.1") && !list.contains("secret"), "{list}");
    assert!(s.p.try_wait().unwrap().is_none(), "the server is gone");
    drop(s);

    // A thread that fails ends the server with a report, instead of leaving the others to wait for it.
    let mut s = Server::start(&[]);
    s.client().try_ask(&["debug", "panic"]);
    until("the server ends", || s.p.try_wait().unwrap().is_some());
    let log = std::fs::read_to_string(s.dir.join("log")).unwrap();
    assert!(log.contains("BUG REPORT START") && log.contains("STACK TRACE"), "{log}");
}
#[test]
fn a_rewritten_file_says_the_same() {
    let dir = std::env::temp_dir().join(format!("densor-conf-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let file = dir.join("conf").to_string_lossy().into_owned();
    std::fs::write(&file, "# a comment\nmaxmemory 1gb\n").unwrap();
    // The name of the file comes first, as for everybody who starts the server by hand.
    let dirs = dir.to_string_lossy().into_owned();
    let start = |more: &[&str]| {
        let mut p = Command::new(env!("CARGO_BIN_EXE_densor-server"));
        p.arg(&file).args(["--port", "0", "--unixsocket", "socket", "--threads", "2", "--dir", &dirs]).args(more);
        let log = std::fs::File::options().create(true).append(true).open(dir.join("log")).unwrap();
        Server { p: p.current_dir(&dir).stdout(log).spawn().unwrap(), dir: dir.clone(), port: 0, args: vec![] }
    };
    let host = "127.0.0.1 1\nmaxmemory 5\n#";
    let mut s = start(&["--maxmemory-policy allkeys-lru", "--shutdown-on-sigterm", "force now nosave"]);
    assert!(s.answers());
    let mut c = s.client();
    let ask = |c: &mut Client, name: &str| c.ask(&["config", "get", name]);
    assert_eq!(ask(&mut c, "maxmemory-policy"), "maxmemory-policy allkeys-lru");
    assert_eq!(ask(&mut c, "shutdown-on-sigterm"), "shutdown-on-sigterm nosave now force");
    c.ask(&["config", "set", "maxmemory", "18446744073709551615"]);
    c.ask(&["replicaof", host, "1"]);
    assert_eq!(c.ask(&["config", "rewrite"]), "OK");
    c.try_ask(&["shutdown", "nosave"]);
    s.p.wait().unwrap();
    std::mem::forget(s);
    let mut s = start(&[]);
    assert!(s.answers());
    let mut c = s.client();
    assert_eq!(ask(&mut c, "maxmemory"), "maxmemory 18446744073709551615");
    assert_eq!(ask(&mut c, "maxmemory-policy"), "maxmemory-policy allkeys-lru");
    assert_eq!(ask(&mut c, "replicaof"), format!("replicaof {host} 1"));
    assert!(std::fs::read_to_string(&file).unwrap().starts_with("# a comment"));
}

/// A client that keeps what it reads, and drops what the server says has changed.
struct Keeper {
    c: Client,
    /// Another connection that hears the news for it.
    news: Option<Client>,
    asks: bool,
    kept: HashMap<usize, String>,
    told: usize,
}
impl Keeper {
    fn new(s: &Server, kind: usize) -> Keeper {
        let (mut c, mut news) = (s.client(), None);
        c.ask(&["hello", "3"]);
        let mut a = vec!["client", "tracking", "on"];
        let id;
        match kind {
            0 => {}
            1 => a.extend(["bcast", "prefix", "k:"]),
            2 => a.push("optin"),
            _ => {
                let mut n = s.client();
                id = n.ask(&["client", "id"]);
                n.ask(&["subscribe", "__redis__:invalidate"]);
                a.extend(["redirect", &id]);
                news = Some(n);
            }
        }
        assert_eq!(c.ask(&a), "OK");
        Keeper { c, news, asks: kind == 2, kept: HashMap::new(), told: 0 }
    }
    fn hears(&mut self, words: &str) {
        let keys = words.trim_start_matches("message __redis__:").strip_prefix("invalidate ").expect("news of keys");
        self.told += 1;
        if keys == "(nil)" {
            return self.kept.clear();
        }
        for k in keys.split(' ') {
            self.kept.remove(&k[2..].parse().unwrap());
        }
    }
    /// The answer to a question. News that come before it count at once.
    fn ask(&mut self, words: &[&str]) -> String {
        self.c.send(words);
        self.answer()
    }
    fn answer(&mut self) -> String {
        while self.c.0.fill_buf().unwrap()[0] == b'>' {
            let news = self.c.answer().unwrap();
            self.hears(&news);
        }
        self.c.answer().unwrap()
    }
    /// After this it knows all that was answered to others before `f`.
    fn listen<R>(&mut self, f: impl FnOnce() -> R) -> R {
        // The server may be busy with an earlier question when the one that counts comes in.
        self.news.as_mut().unwrap_or(&mut self.c).send(&["ping", "first"]);
        let r = f();
        let Some(mut n) = self.news.take() else {
            let last = self.ask(&["ping"]);
            assert_eq!([last, self.answer()], ["first", "PONG"]);
            return r;
        };
        n.send(&["ping"]);
        loop {
            let a = n.answer().unwrap();
            match &a[..] {
                "pong first" => {}
                "pong " => break,
                _ => self.hears(&a),
            }
        }
        self.news = Some(n);
        r
    }
    fn read(&mut self, i: usize) {
        if self.kept.contains_key(&i) {
            return;
        }
        if self.asks {
            assert_eq!(self.ask(&["client", "caching", "yes"]), "OK");
        }
        // It may change again before the answer comes. Then this is gone by then.
        self.kept.insert(i, String::new());
        let v = self.ask(&["get", &format!("k:{i}")]);
        if let Some(x) = self.kept.get_mut(&i) {
            *x = v;
        }
    }
}
/// Keeps the thread of a client busy for so many milliseconds. Others go on.
fn busy(c: &mut Client, ms: u32) {
    let s = format!("local t = os.clock() while os.clock() < t + {} do end return 'done'", f64::from(ms) / 1000.0);
    c.send(&["eval", &s, "0"]);
}
/// The log begins with a snapshot, for which all threads stop at once. When a script takes long at that moment, the others
/// wait for it, and their clients are answered nevertheless.
#[test]
fn a_script_and_a_new_log_keep_nobody_waiting() {
    let s = Server::start(&["--busy-reply-threshold", "5"]);
    let mut c = s.client();
    for round in 0..25 {
        until("the last log is done", || s.info("aof_rewrite_in_progress") == "0");
        let mut script = s.client();
        c.ask(&["config", "set", "appendonly", "yes"]);
        script.send(&["eval", "while true do end", "0"]);
        // Some of them for every thread, before and while the threads stop.
        let mut others: Vec<_> = (0..12)
            .map(|i| {
                let mut c = s.client();
                c.0.get_ref().set_read_timeout(Some(Duration::from_secs(10))).unwrap();
                c.send(&["ping"]);
                sleep(Duration::from_millis(i / 4));
                c
            })
            .collect();
        for (i, c) in others.iter_mut().enumerate() {
            let a = c.answer();
            assert!(
                a.is_some_and(|a| a == "PONG" || a.starts_with("BUSY")),
                "round {round}: client {i} gets no answer"
            );
        }
        until("the script can be ended", || others[0].ask(&["script", "kill"]) == "OK");
        assert!(script.answer().unwrap().contains("killed"));
        assert_eq!(c.ask(&["config", "set", "appendonly", "no"]), "OK");
    }
}
/// The one thread of a server works for one client for a long time, and another one gets its replies meanwhile. It moves
/// a member from one set to the other and back, which the long commands must see in exactly one of them.
#[test]
fn a_long_request_delays_only_its_sender() {
    scope(|x| {
        x.spawn(|| delays_only_its_sender("io_uring"));
        x.spawn(|| delays_only_its_sender("epoll"));
    });
}
fn delays_only_its_sender(how: &str) {
    let s = Server::start(&["--threads", "1", "--event-loop", how]);
    let mut c = s.client();
    c.ask(&["eval", "for i = 1, 300000 do redis.call('set', 'key:' .. i, i) end", "0"]);
    for k in ["a", "b"] {
        let fill = "for i = 1, 200000, 1000 do local t = {} for j = i, i + 999 do t[#t + 1] = j t[#t + 1] = \
                    KEYS[1] .. j end redis.call('zadd', KEYS[1], unpack(t)) end return redis.call('zcard', KEYS[1])";
        assert_eq!(c.ask(&["eval", fill, "1", k]), "200000");
    }
    c.ask(&["zadd", "a", "7", "it"]);
    let long: [(&[&str], &str); 6] = [
        (&["keys", "nobody:*"], ""),
        (&["zunionstore", "sum", "2", "a", "b"], "400001"),
        (&["zunionstore", "sum", "2", "b", "a", "aggregate", "max"], "400001"),
        (&["sort", "b", "alpha", "limit", "0", "200000", "store", "sorted"], "200000"),
        (&["eval", "for i = 1, 30000000 do end return 'done'", "0"], "done"),
        (&["eval", "for i = 1, 100000 do redis.call('incr', 'm') end return redis.call('getdel', 'm')", "0"], "100000"),
    ];
    for (words, reply) in long {
        let (mut slow, done, mut n) = (s.client(), AtomicBool::new(false), 0);
        slow.send(words);
        scope(|x| {
            x.spawn(|| {
                let a = slow.answer().unwrap();
                done.store(true, SeqCst);
                assert_eq!(a, reply, "{words:?}");
            });
            while !done.load(SeqCst) {
                let (from, to) = if n % 4 == 0 { ("a", "b") } else { ("b", "a") };
                for w in [&["multi"][..], &["zrem", from, "it"], &["zadd", to, "7", "it"], &["exec"]] {
                    c.send(w);
                }
                (0..3).for_each(|_| drop(c.answer()));
                assert_eq!(c.answer().unwrap(), "1 1");
                assert_eq!(c.ask(&["zcard", "b"]), if to == "b" { "200001" } else { "200000" });
                n += 2;
            }
        });
        if n % 4 != 0 {
            c.ask(&["zrem", "b", "it"]);
            c.ask(&["zadd", "a", "7", "it"]);
        }
        assert!(n >= 10, "only {n} requests of another client got a reply during {words:?}");
    }
}
/// What serves others during a long request is made at that moment, and knows the time from the start.
#[test]
fn a_key_that_comes_during_a_long_request_keeps_its_end() {
    let s = Server::start(&["--threads", "1"]);
    let (mut first, mut slow, mut c) = (s.client(), s.client(), s.client());
    [&mut slow, &mut c].iter_mut().for_each(|c| drop(c.ask(&["ping"])));
    // Both are there when the thread looks again.
    first.send(&["debug", "sleep", "0.05"]);
    sleep(Duration::from_millis(20));
    busy(&mut slow, 100);
    c.send(&["set", "k", "v", "ex", "1000"]);
    c.send(&["pttl", "k"]);
    assert_eq!(c.answer().unwrap(), "OK");
    let left: i64 = c.answer().unwrap().parse().unwrap();
    assert!((990_000..=1_000_000).contains(&left), "{left} ms are left");
    assert_eq!(slow.answer().unwrap(), "done");
    assert_eq!(c.ask(&["exists", "k"]), "1");
}
/// A command may give the lock of its keys back before it ends. Whoever reads them then, without a lock, must not wait.
#[test]
fn a_key_can_be_read_after_every_long_command() {
    // Nobody sees a change here that the disk does not have.
    let s = Server::start(&["--appendonly", "yes", "--appendfsync", "always"]);
    let mut c = s.client();
    let fill = "for i = 1, 20 do redis.call('sadd', 'few', i) end
    for i = 1, 12000 do redis.call('sadd', 'many', i) redis.call('zadd', 'ranks', i, i) end";
    c.ask(&["eval", fill, "0"]);
    let more = "for i = 1, 12000 do redis.call('sadd', 'few', i) end";
    for l in [
        &["sort", "few"][..],
        &["sort", "many"],
        &["sort", "ranks", "alpha", "desc"],
        &["sort", "many", "store", "many"],
        &["eval", more, "0"],
        &["sunionstore", "few", "few"],
        &["zunionstore", "ranks", "1", "ranks"],
    ] {
        c.ask(l);
        for k in ["few", "many", "ranks"] {
            assert_eq!(c.ask(&["ttl", k]), "-1", "after {l:?}");
        }
    }
}
/// Whoever has seen the reply to QUIT can count on it that nobody finds that client any more.
#[test]
fn nobody_finds_a_client_after_quit() {
    let s = Server::start(&["--threads", "4"]);
    let (mut reader, mut writer) = (s.client(), s.client());
    reader.ask(&["hello", "3"]);
    for round in 0..500 {
        let mut ears = s.client();
        let id = ears.ask(&["client", "id"]);
        assert_eq!(reader.ask(&["client", "tracking", "on", "redirect", &id]), "OK");
        reader.ask(&["get", "k"]);
        assert_eq!(ears.ask(&["quit"]), "OK");
        writer.ask(&["set", "k", "1"]);
        let news = reader.answer().unwrap();
        assert_eq!(news, format!("tracking-redir-broken {id}"), "round {round}");
        assert_eq!(writer.ask(&["client", "list", "id", &id]), "", "round {round}");
        assert_eq!(reader.ask(&["client", "tracking", "off"]), "OK");
    }
}
/// With a limit that leaves room for a few hundred keys only, no write is refused as long as a key may go.
#[test]
fn a_small_limit_refuses_nothing() {
    let s = Server::start(&["--maxmemory-policy", "allkeys-lru"]);
    let mut c = s.client();
    for round in 0..3 {
        c.ask(&["flushall", "sync"]);
        let limit = s.info("used_memory").parse::<u64>().unwrap() + 100_000;
        c.ask(&["config", "set", "maxmemory", &limit.to_string()]);
        for i in 0..20_000 {
            assert_eq!(c.ask(&["set", &format!("{round}:{i}"), "x"]), "OK", "write {i} of round {round}");
        }
        let keys: u64 = c.ask(&["dbsize"]).parse().unwrap();
        assert!((100..5000).contains(&keys), "{keys} keys are left");
        c.ask(&["config", "set", "maxmemory", "0"]);
    }
}
/// News of a change go out before the reply to whoever made it, and in before a question that was asked later.
#[test]
fn news_come_before_replies() {
    let ms = Duration::from_millis;
    let s = Server::start(&["--threads", "2"]);
    let mut k = Keeper::new(&s, 0);
    // Who shares a thread with it?
    let (mut near, mut far) = (vec![], vec![]);
    let thread = |info: String| info.trim().rsplit_once("io-thread=").unwrap().1.to_string();
    let home = thread(s.client().ask(&["client", "list", "id", &k.ask(&["client", "id"])]));
    while near.len() < 2 || far.is_empty() {
        let mut c = s.client();
        let list = if thread(c.ask(&["client", "info"])) == home { &mut near } else { &mut far };
        list.push(c);
        assert!(near.len() + far.len() < 50, "{} near, {} far", near.len(), far.len());
    }
    for i in 0..15 {
        k.read(i);
        // The thread finds two requests at once, and the first of them takes until after the change.
        busy(&mut near[0], 20);
        sleep(ms(5));
        busy(&mut near[1], 20);
        k.listen(|| {
            near[0].answer();
            sleep(ms(5));
            far[0].ask(&["set", &format!("k:{i}"), "new"]);
        });
        assert!(!k.kept.contains_key(&i), "round {i}: it heard of the change after the reply");
        near[1].answer();
    }
    // To tell of many keys takes a while.
    let mut k = Keeper::new(&s, 1);
    let words: Vec<String> = (0..20_000).flat_map(|i| [format!("k:{i}"), "new".into()]).collect();
    let words: Vec<&str> = ["mset"].into_iter().chain(words.iter().map(|w| &w[..])).collect();
    for i in 0..10 {
        k.kept = (0..20_000).map(|i| (i, String::new())).collect();
        // One of the two has another thread than the one that listens.
        k.listen(|| if i % 2 == 0 { &mut near[0] } else { &mut far[0] }.ask(&words));
        assert!(k.kept.is_empty(), "round {i}: {} keys were not told of before the reply", k.kept.len());
    }
}
/// Whoever keeps what it read hears of every change, and before the reply to anything it asks after the change was
/// answered.
#[test]
fn who_keeps_a_key_hears_of_every_change() {
    const KEYS: usize = 64;
    let s = Server::start(&["--maxmemory", "4mb", "--maxmemory-policy", "allkeys-lru"]);
    // Each key has one writer, which counts its changes. The last one that was answered:
    let latest: Vec<AtomicU64> = (0..KEYS).map(|_| AtomicU64::new(0)).collect();
    let stop = AtomicBool::new(false);
    let keepers: Vec<Keeper> = scope(|t| {
        for w in 0..4 {
            let (mut c, stop, latest) = (s.client(), &stop, &latest);
            t.spawn(move || {
                let other = format!("other:{w}");
                for n in 1u64.. {
                    if stop.load(Relaxed) {
                        break;
                    }
                    let i = n as usize * 7 % (KEYS / 4) * 4 + w;
                    let (k, v) = (format!("k:{i}"), format!("{n}:{}", "x".repeat(n as usize * 13 % 900)));
                    // Another kind of change each time a key has its turn.
                    let done = match (n + n / 16) % 8 {
                        0 => c.ask(&["del", &k]),
                        1 => {
                            c.ask(&["multi"]);
                            c.ask(&["set", &k, &v]);
                            c.ask(&["exec"])
                        }
                        2 => c.ask(&["eval", "return redis.call('set', KEYS[1], ARGV[1])", "1", &k, &v]),
                        3 => c.ask(&["set", &k, &v, "px", "2"]),
                        4 => {
                            c.ask(&["set", &other, &v]);
                            c.ask(&["rename", &other, &k])
                        }
                        _ => c.ask(&["set", &k, &v]),
                    };
                    // What it renames may have had to go by then.
                    if done != "ERR no such key" {
                        latest[i].store(n, SeqCst);
                    }
                }
            });
        }
        let (mut c, stop_) = (s.client(), &stop);
        t.spawn(move || {
            let v = load::noise(1000);
            for n in 1.. {
                c.ask(&["set", &format!("filler:{n}"), &v]);
                if n % 30_000 == 0 {
                    c.ask(&["flushall"]);
                }
                if stop_.load(Relaxed) {
                    break;
                }
            }
        });
        let keepers: Vec<_> = (0..8)
            .map(|kind| {
                let (s, stop, latest) = (&s, &stop, &latest);
                t.spawn(move || {
                    let (mut k, mut x) = (Keeper::new(s, kind % 4), kind as u64 + 1);
                    let mut any = || {
                        (x ^= x << 13, x ^= x >> 7, x ^= x << 17);
                        x as usize % KEYS
                    };
                    while !stop.load(Relaxed) {
                        k.read(any());
                        k.read(any());
                        let i = any();
                        let must = k.listen(|| latest[i].load(SeqCst));
                        let has = k.kept.get(&i).and_then(|v| v.split(':').next()?.parse().ok());
                        assert!(has.is_none_or(|n: u64| n >= must), "kind {kind} kept {has:?} of k:{i}, not {must}");
                    }
                    k
                })
            })
            .collect();
        sleep(Duration::from_secs(4));
        until("room had to be made", || s.info("evicted_keys") != "0");
        stop.store(true, Relaxed);
        keepers.into_iter().map(|k| k.join().unwrap()).collect()
    });
    let mut c = s.client();
    let mut now = || (0..KEYS).map(|i| c.ask(&["get", &format!("k:{i}")])).collect::<Vec<_>>();
    // What is over goes when somebody looks.
    now();
    let now = now();
    let mut kept = 0;
    for (kind, mut k) in keepers.into_iter().enumerate() {
        k.listen(|| ());
        assert!(k.told > 100, "kind {kind} heard {} times", k.told);
        kept += k.kept.len();
        k.kept.iter().for_each(|(i, v)| assert_eq!(*v, now[*i], "kind {kind} kept another k:{i}"));
    }
    println!("{kept} keys kept, evicted {}, expired {}", s.info("evicted_keys"), s.info("expired_keys"));
    assert!(kept > 0 && s.info("evicted_keys") != "0" && s.info("expired_keys") != "0");
}
/// Very many keys are over at the same moment. All threads remove them, and whoever has to know hears of each one once.
#[test]
fn all_threads_remove_what_is_over() {
    const EACH: usize = 100_000;
    const FEW: usize = 40;
    const FILL: &str = "for i = 1, ARGV[2] do redis.call('set', KEYS[1] .. i, ARGV[1], 'px', 1) end";
    let v = load::noise(100);
    for l in ["io_uring", "epoll"] {
        let s = Server::start(&[
            "--event-loop",
            l,
            "--notify-keyspace-events",
            "Ex",
            "--client-output-buffer-limit",
            "pubsub 0 0 0",
        ]);
        let r = Server::start(&["--replicaof", &format!("127.0.0.1 {}", s.port)]);
        until("the copy is complete", || r.info("master_link_status") == "up");
        let (mut c, mut news, mut knows) = (s.client(), s.client(), s.client());
        assert_eq!(c.ask(&["debug", "set-active-expire", "0"]), "OK");
        for part in ["a:", "b:", "c:", "d:"] {
            c.ask(&["eval", FILL, "1", part, &v, &EACH.to_string()]);
        }
        let now = || std::time::UNIX_EPOCH.elapsed().unwrap().as_millis();
        let end = now() + 4000; // enough for the clients below, also on a busy machine
        let at = end.to_string();
        // Some wait for something in a key that goes, and one knows what was in others.
        let mut wait: Vec<Client> = (0..FEW)
            .map(|i| {
                let (mut c, k) = (s.client(), format!("stream:{i}"));
                c.ask(&["xgroup", "create", &k, "g", "$", "mkstream"]);
                assert_eq!(c.ask(&["pexpireat", &k, &at]), "1");
                c.send(&["xreadgroup", "group", "g", "me", "block", "0", "streams", &k, ">"]);
                c
            })
            .collect();
        knows.ask(&["hello", "3"]);
        assert_eq!(knows.ask(&["client", "tracking", "on"]), "OK");
        for i in 0..FEW {
            let k = format!("known:{i}");
            c.ask(&["set", &k, "v", "pxat", &at]);
            assert_eq!(knows.ask(&["get", &k]), "v");
        }
        news.ask(&["subscribe", "__keyevent@0__:expired"]);
        until("all are over", || now() > end);
        let all = 4 * EACH + 2 * FEW;
        assert_eq!(c.ask(&["dbsize"]), all.to_string());
        assert_eq!(c.ask(&["debug", "set-active-expire", "1"]), "OK");
        let mut heard = HashSet::new();
        while heard.len() < all {
            let m = news.answer().unwrap();
            let k = m.strip_prefix("message __keyevent@0__:expired ").expect(&m).to_string();
            assert!(heard.insert(k), "{l}: twice: {m}");
        }
        assert_eq!((c.ask(&["dbsize"]), s.info("expired_keys")), ("0".into(), all.to_string()), "{l}");
        wait.iter_mut().for_each(|c| assert!(c.answer().unwrap().starts_with("NOGROUP"), "{l}"));
        let mut known: HashSet<String> = (0..FEW).map(|i| format!("known:{i}")).collect();
        while !known.is_empty() {
            let m = knows.answer().unwrap();
            m.strip_prefix("invalidate ").expect(&m).split(' ').for_each(|k| assert!(known.remove(k), "{l}: {m}"));
        }
        until("the replica removed them", || r.client().ask(&["dbsize"]) == "0");
    }
}
#[test]
fn settings_files_of_others_work() {
    let dir = std::env::temp_dir().join(format!("densor-test-{}-settings", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let start = |file: &str| {
        std::fs::write(dir.join("server.conf"), file).unwrap();
        let mut c = Command::new(env!("CARGO_BIN_EXE_densor-server"));
        c.arg("server.conf").current_dir(&dir).stdout(Stdio::piped()).stderr(Stdio::piped()).spawn().unwrap()
    };
    // Redis 8.12 and KeyDB 6.3 write such lines.
    let ours =
        "port 0\nunixsocket socket\nsave \"\"\nbackupdirname \"backupdir\"\nserver-threads 2\nactive-replica no\n";
    let mut p = start(ours);
    until("the server answers", || UnixStream::connect(dir.join("socket")).is_ok());
    let mut c = Client(BufReader::new(UnixStream::connect(dir.join("socket")).unwrap()));
    assert_eq!(
        (c.ask(&["config", "set", "maxmemory", "100mb"]), c.ask(&["config", "rewrite"])),
        ("OK".into(), "OK".into())
    );
    let new = std::fs::read_to_string(dir.join("server.conf")).unwrap();
    assert!(
        ["backupdirname \"backupdir\"", "active-replica no", "maxmemory 100mb"].iter().all(|l| new.contains(l)),
        "{new}"
    );
    p.kill().unwrap();
    let said = String::from_utf8(p.wait_with_output().unwrap().stdout).unwrap();
    assert!(said.contains("These settings have no effect here: backupdirname, server-threads\n"), "{said}");
    // What somebody may count on is not left out unseen.
    let said = String::from_utf8(start("active-replica yes\n").wait_with_output().unwrap().stderr).unwrap();
    assert!(said.contains("active-replica yes") && said.contains("Densor does not have this"), "{said}");
}

/// Requests of one client for one key that follow each other share a lock. Nobody else may notice: the replies are those
/// of requests sent one by one, whatever stands between them, and afterwards the key is free.
#[test]
fn requests_for_one_key_in_a_row() {
    let mut s = Server::start(&["--appendonly", "yes", "--appendfsync", "always"]);
    let rows = [
        "set k 1|incr k|get k|append k 0|get k|strlen k|decr k",
        "set k v|get|get k|set k|get k|lpush k x|get k|set k w|getdel k|get k",
        "del k|rpush k a|rpush k b|lpush k c|llen k|lrange k 0 -1|lpop k|rpop k|lpop k|llen k|exists k",
        "set k v px 1|debug sleep 0.01|get k|set k v|pttl k|get k",
        "set k 1|multi|incr k|incr k|get k|exec|get k|incr k",
        "set k 1|eval return(redis.call('incr',KEYS[1])) 1 k|get k|incr k|get k",
        "set k 1|select 1|get k|set k 5|get k|select 0|get k|incr k",
        "hset k f v|hget k f|hset k f w|hget k f|del k|hget k f|set k v|hget k f|get k",
        "set k v|get k|nosuch k|get k|set k w|get k|get k|get k",
    ];
    for row in rows {
        let all: Vec<Vec<&str>> = row.split('|').map(|r| r.split(' ').collect()).collect();
        let (mut one, mut many) = (s.client(), s.client());
        let by_one: Vec<String> = all.iter().map(|r| one.ask(r)).collect();
        for c in [&mut one, &mut many] {
            c.ask(&["select", "1"]);
            c.ask(&["del", "k"]);
            c.ask(&["select", "0"]);
            c.ask(&["del", "k"]);
        }
        let text: String = all.iter().map(|r| wire(r)).collect();
        many.0.get_mut().write_all(text.as_bytes()).unwrap();
        let at_once: Vec<String> = all.iter().map(|_| many.answer().unwrap()).collect();
        assert_eq!(by_one, at_once, "{row}");
        assert_eq!(one.ask(&["set", "k", "free"]), "OK");
        one.ask(&["del", "k"]);
    }
    // Whoever waits for the key is served in the middle.
    let mut waits = s.client();
    waits.send(&["blpop", "k", "0"]);
    until("it waits", || s.info("blocked_clients") == "1");
    let mut c = s.client();
    let text = wire(&["rpush", "k", "a"]) + &wire(&["rpush", "k", "b"]) + &wire(&["llen", "k"]);
    c.0.get_mut().write_all(text.as_bytes()).unwrap();
    assert_eq!([c.answer().unwrap(), c.answer().unwrap(), c.answer().unwrap()], ["1", "1", "1"]);
    assert_eq!(waits.answer().unwrap(), "k a");
    // Many at once: no change is lost, and every client sees the counter go up.
    std::thread::scope(|t| {
        for _ in 0..6 {
            t.spawn(|| {
                let (mut c, mut last) = (s.client(), 0);
                let text: String = (0..16).map(|i| wire(&[if i % 3 == 1 { "get" } else { "incr" }, "n"])).collect();
                for _ in 0..300 {
                    c.0.get_mut().write_all(text.as_bytes()).unwrap();
                    for i in 0..16 {
                        let n: u64 = c.answer().unwrap().parse().unwrap();
                        assert!(if i % 3 == 1 { n >= last } else { n > last }, "{n} after {last}");
                        last = n;
                    }
                }
            });
        }
    });
    let n = (6 * 300 * (0..16).filter(|i| i % 3 != 1).count()).to_string();
    assert_eq!(s.client().ask(&["get", "n"]), n);
    s.crash();
    assert_eq!(s.client().ask(&["get", "n"]), n);
}
