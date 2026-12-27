//! The server as a whole: started as a process of its own, and asked through a socket.
use std::io::{BufRead, BufReader, Read, Write};
use std::os::unix::net::UnixStream;
use std::panic::{AssertUnwindSafe, catch_unwind, resume_unwind};
use std::path::PathBuf;
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering::*};
use std::thread::{scope, sleep};
use std::time::{Duration, Instant};

struct Server {
    p: Child,
    dir: PathBuf,
    port: u16,
    args: Vec<String>,
}
impl Server {
    /// Starts one with a folder and a port of its own on this machine.
    fn start(args: &[&str]) -> Server {
        static COUNT: AtomicUsize = AtomicUsize::new(0);
        loop {
            let (n, id) = (COUNT.fetch_add(1, SeqCst), std::process::id());
            let dir = std::env::temp_dir().join(format!("densor-test-{id}-{n}"));
            std::fs::create_dir_all(&dir).unwrap();
            let port = 20000 + ((id as usize * 32 + n) % 12000) as u16;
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
        Client(BufReader::new(UnixStream::connect(self.socket()).unwrap()))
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
struct Client(BufReader<UnixStream>);
impl Client {
    /// False when the server is gone.
    fn send(&mut self, words: &[&str]) -> bool {
        let mut b = format!("*{}\r\n", words.len());
        words.iter().for_each(|w| b.push_str(&format!("${}\r\n{w}\r\n", w.len())));
        self.0.get_mut().write_all(b.as_bytes()).is_ok()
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
            b'*' => {
                let l: Option<Vec<_>> = (0..rest.parse().unwrap_or(0)).map(|_| self.answer()).collect();
                l?.join(" ")
            }
            _ => rest.into(),
        })
    }
    fn try_ask(&mut self, words: &[&str]) -> Option<String> {
        if self.send(words) { self.answer() } else { None }
    }
    fn ask(&mut self, words: &[&str]) -> String {
        self.try_ask(words).expect("an answer")
    }
}
fn until(what: &str, mut f: impl FnMut() -> bool) {
    let start = Instant::now();
    while !f() {
        assert!(start.elapsed() < Duration::from_secs(20), "waited too long until {what}");
        sleep(Duration::from_millis(5));
    }
}
/// Many clients that count in keys of their own and in some that all share, while something else goes on. One of them
/// reads the big key all the time, which takes so long that at any moment others wait for its lock.
fn under_load<R>(s: &Server, f: impl FnOnce() -> R) -> R {
    let stop = AtomicBool::new(false);
    s.client().ask(&["eval", "for i = 1, 5000 do redis.call('zadd', 'big', 'nx', 0, i) end", "0"]);
    scope(|t| {
        for i in 0..8 {
            let (mut c, stop) = (s.client(), &stop);
            t.spawn(move || {
                let mine = format!("mine:{i}");
                while !stop.load(Relaxed) {
                    c.ask(&["incr", &mine]);
                    if i == 0 {
                        c.ask(&["zintercard", "2", "big", "big"]);
                    } else {
                        c.ask(&["zincrby", "big", "1", &mine]);
                    }
                    c.ask(&["rpush", "shared", &mine]);
                    c.ask(&["ltrim", "shared", "-100", "-1"]);
                }
            });
        }
        // The clients also end when `f` fails.
        let r = catch_unwind(AssertUnwindSafe(f));
        stop.store(true, Relaxed);
        r.unwrap_or_else(|e| resume_unwind(e))
    })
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
/// The replica has everything, and all of it is the same.
fn same(s: &Server, r: &Server) {
    until("the replica is there", || s.info("master_repl_offset") == r.info("slave_repl_offset"));
    assert_eq!(s.client().ask(&["debug", "digest"]), r.client().ask(&["debug", "digest"]));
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
