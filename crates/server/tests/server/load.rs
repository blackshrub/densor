//! A start with a file. One thread reads it and all workers load it.
use super::*;

/// Fills a database with keys of all types. Some of them end one day.
pub const FILL: &str = r#"
redis.call('select', ARGV[1])
for i = 1, tonumber(ARGV[2]) do
  local k, t = 'k' .. i, i % 10
  if t == 0 then redis.call('set', k, i * 7)
  elseif t == 1 then redis.call('set', k, string.rep('x', i % 300) .. i)
  elseif t == 2 then redis.call('rpush', k, i, 'b', i * 2)
  elseif t == 3 then redis.call('sadd', k, i, i + 1, i % 7)
  elseif t == 4 then redis.call('sadd', k, 'a' .. i, 'b')
  elseif t == 5 then redis.call('zadd', k, i, 'm' .. i, 2.5, 'b')
  elseif t == 6 then redis.call('hset', k, 'f', i, 'g', 'v' .. i)
  elseif t == 7 then redis.call('xadd', k, i .. '-1', 'f', i)
  elseif t == 8 then redis.call('set', k, redis.sha1hex(i))
  else redis.call('hset', k, 'f', i, 'g', i) redis.call('hpexpire', k, 9999999, 'fields', 1, 'f') end
  if i % 7 == 0 then redis.call('pexpire', k, 9999999 + i) end
end
"#;
/// Collections that are larger than a piece of the file.
pub const LARGE: &str = r#"
for i = 1, 40000 do
  redis.call('rpush', 'list', 'entry ' .. redis.sha1hex(i))
  redis.call('hset', 'hash', 'f' .. i, redis.sha1hex(i))
  redis.call('zadd', 'zset', i / 3, 'm' .. i)
  redis.call('sadd', 'set', 'm' .. i)
end
"#;
/// Text that cannot be packed.
pub fn noise(len: usize) -> String {
    let mut n = 88172645463325252u64;
    let next = |_| {
        n ^= n << 13;
        n ^= n >> 7;
        n ^= n << 17;
        (b'!' + (n >> 32) as u8 % 90) as char
    };
    (0..len).map(next).collect()
}
/// Waits for the rest of the data after an instant start.
fn all_there(s: &Server) {
    until("all data is there", || !super::takeover::comes(s));
}
/// What the server wrote about its last start with a file.
fn told(s: &Server) -> String {
    all_there(s);
    // Instant start clears its active flag before writing the final two lines.
    let mut log = String::new();
    until("the load summary is in the log", || {
        log = std::fs::read_to_string(s.dir.join("log")).unwrap();
        log.contains("DB loaded from disk")
    });
    let line = log.lines().rfind(|l| l.contains("Done loading RDB")).unwrap_or_default();
    line.split_once("keys loaded: ").unwrap_or_default().1.into()
}

#[test]
fn a_start_loads_all_there_is() {
    let mut s = Server::start(&[]);
    let mut c = s.client();
    let lib = "#!lua name=lib\nredis.register_function('five', function() return 5 end)";
    assert_eq!(c.ask(&["function", "load", lib]), "lib");
    let mut keys = 0;
    for db in ["0", "3", "9"] {
        assert_eq!(c.ask(&["eval", FILL, "0", db, "67000"]), "(nil)");
        c.ask(&["select", db]);
        if db == "3" {
            c.ask(&["eval", LARGE, "0"]);
            // One is larger than what is read at once, the other than what a piece may hold.
            assert_eq!(c.ask(&["set", "long", &noise(3 << 20)]), "OK");
            assert_eq!(c.ask(&["set", "longer", &noise(17 << 20)]), "OK");
        }
        keys += c.ask(&["dbsize"]).parse::<u64>().unwrap();
    }
    let digest = c.ask(&["debug", "digest"]);
    // The file has them, but their time is over when it is loaded.
    c.ask(&["debug", "set-active-expire", "0"]);
    c.ask(&["eval", "for i = 1, 1000 do redis.call('set', 'gone' .. i, i, 'px', 1) end", "0"]);
    assert_eq!(c.ask(&["save"]), "OK");
    s.crash();
    assert_eq!(told(&s), format!("{keys}, keys expired: 1000."));
    let mut c = s.client();
    assert_eq!(c.ask(&["debug", "digest"]), digest);
    assert_eq!(c.ask(&["fcall", "five", "0"]), "5");

    // The file becomes the base of a log, and the next start reads it from there. Its changes come after all of it.
    s.args.extend(["--appendonly", "yes", "--appendfsync", "always"].map(String::from));
    s.crash();
    let mut c = s.client();
    assert_eq!(c.ask(&["debug", "digest"]), digest);
    c.ask(&["eval", "for i = 1, 67000, 3 do redis.call('del', 'k' .. i) end", "0"]);
    c.ask(&["set", "k2", "new"]);
    let digest = c.ask(&["debug", "digest"]);
    s.crash();
    let mut c = s.client();
    // The base file still has the keys whose time is over. A digest stops the thread that removes them.
    until("the keys that are over are gone", || s.info("expired_keys") == "1000");
    assert_eq!(c.ask(&["debug", "digest"]), digest);
    assert_eq!(c.ask(&["get", "k2"]), "new");
}

/// However many load a file: what they say about a damaged one is the same.
#[test]
fn a_damaged_file_gives_one_error() {
    let s = Server::start(&[]);
    let mut c = s.client();
    c.ask(&["eval", FILL, "0", "0", "60000"]);
    assert_eq!(c.ask(&["save"]), "OK");
    let good = std::fs::read(s.dir.join("dump.rdb")).unwrap();
    let dir = s.dir.join("damaged");
    std::fs::create_dir(&dir).unwrap();
    let error = |args: &[&str]| {
        let _ = std::fs::remove_file(dir.join("log"));
        let args = args.iter().chain(&["--port", "0", "--instant-start", "no"]).map(|a| a.to_string()).collect();
        let mut p = Server::run(&dir, &args);
        until("the server ends", || p.try_wait().unwrap().is_some());
        let log = std::fs::read_to_string(dir.join("log")).unwrap();
        let lines = log.lines().filter_map(|l| Some(l.split_once(" # ")?.1)).filter(|l| l.contains("rror"));
        (p.wait().unwrap().code(), lines.collect::<Vec<_>>().join("\n"))
    };
    // With a damaged version number an old reader would skip the checksum entirely.
    let mut bad = good.clone();
    bad[5..9].copy_from_slice(b"0001");
    std::fs::write(dir.join("dump.rdb"), bad).unwrap();
    assert_eq!(error(&[]).0, Some(1));
    let mut different = std::collections::HashSet::new();
    for part in 1..16 {
        let (mut bad, at) = (good.clone(), good.len() / 16 * part);
        bad[at] ^= 0xff;
        std::fs::write(dir.join("dump.rdb"), bad).unwrap();
        let one = error(&["--threads", "1"]);
        assert_eq!(one.0, Some(1), "byte {at}: {}", one.1);
        assert_eq!(error(&["--threads", "4"]), one, "byte {at}");
        // With a delay for each key the thread that reads does all of it.
        let alone = error(&["--key-load-delay", "-1000000000"]);
        let what = |e: &str| e.lines().map(|l| l.split_once(" -> ").map_or(l, |l| l.1).to_string()).collect::<Vec<_>>();
        assert_eq!(what(&alone.1), what(&one.1), "byte {at}");
        different.insert(what(&one.1));
    }
    assert!(different.len() > 2, "all are found by the checksum: {different:?}");
}

#[test]
fn a_start_with_little_room_ends() {
    const MB: u64 = 1 << 20;
    let mut s = Server::start(&[]);
    let mut c = s.client();
    let fill = "for i = 1, 200000 do
        redis.call('set', 'k' .. i, redis.sha1hex(i) .. redis.sha1hex(-i) .. redis.sha1hex(i / 3) .. redis.sha1hex(i / 7))
    end";
    c.ask(&["eval", fill, "0"]);
    assert_eq!(c.ask(&["save"]), "OK");
    let number = |s: &Server, n: &str| s.info(n).parse::<u64>().unwrap();
    let used = |s: &Server| number(s, "used_memory") - number(s, "mem_not_counted_for_evict");
    s.args.extend(["--maxmemory", "12mb", "--maxmemory-policy", "allkeys-lru"].map(String::from));
    s.crash();
    all_there(&s);
    let (now, peak, keys) = (used(&s), number(&s, "used_memory_peak"), s.client().ask(&["dbsize"]));
    // The most is for all that is in use: also what the threads pack with, which has nothing to do with the limit.
    assert!(now < 18 * MB && peak < 30 * MB, "{keys} keys, {now} bytes, at most {peak}");
    assert!((10_000..190_000).contains(&keys.parse::<u32>().unwrap()), "{keys} keys");
    *s.args.last_mut().unwrap() = "noeviction".into();
    s.crash();
    let mut c = s.client();
    assert_eq!(c.ask(&["dbsize"]), "200000");
    // Before that everything is packed that may get smaller.
    until("writes are refused", || c.ask(&["set", "one", "more"]).starts_with("OOM"));
}

/// A key that went while a log is read would come back with nothing but what the log changes.
#[test]
fn a_log_finds_all_its_keys() {
    let mut s = Server::start(&["--appendonly", "yes", "--appendfsync", "always"]);
    let mut c = s.client();
    let fill = "for i = 1, 20000 do redis.call('set', 'c' .. i, 1000) end
    for i = 1, 150000 do
        redis.call('set', 'k' .. i, redis.sha1hex(i) .. redis.sha1hex(-i) .. redis.sha1hex(i / 3) .. redis.sha1hex(i / 7))
    end";
    c.ask(&["eval", fill, "0"]);
    let before = s.info("aof_rewrites");
    c.ask(&["bgrewriteaof"]);
    until("the log has a new base", || s.info("aof_rewrites") != before && s.info("aof_rewrite_in_progress") == "0");
    c.ask(&["eval", "for i = 1, 20000 do redis.call('incr', 'c' .. i) end", "0"]);
    s.args.extend(["--maxmemory", "12mb", "--maxmemory-policy", "allkeys-lru"].map(String::from));
    s.crash();
    let wrong = "local n = 0
    for i = 1, 20000 do
        local v = redis.call('get', 'c' .. i)
        if v and v ~= '1001' then n = n + 1 end
    end
    return n";
    assert_eq!(s.client().ask(&["eval", wrong, "0"]), "0");
    until("keys go when the log is read", || s.info("evicted_keys") != "0");
}

/// The replica has the same data as the file its primary starts with, and so also what had to go from it meanwhile.
#[test]
fn a_replica_hears_what_its_primary_left_out() {
    let mut s = Server::start(&["--repl-diskless-sync-delay", "0", "--repl-ping-replica-period", "3600"]);
    let r = Server::start(&["--threads", "2"]);
    let fill = "for i = 1, 150000 do
        redis.call('set', 'k' .. i, redis.sha1hex(i) .. redis.sha1hex(-i) .. redis.sha1hex(i / 3) .. redis.sha1hex(i / 7))
    end";
    s.client().ask(&["eval", fill, "0"]);
    assert_eq!(r.client().ask(&["replicaof", "127.0.0.1", &s.port.to_string()]), "OK");
    let digest = |s: &Server| s.client().ask(&["debug", "digest"]);
    // Full copies, and how often the replica could go on.
    let copies = |s: &Server| {
        until("the replica is there", || s.info("connected_slaves") == "1" && r.info("master_link_status") == "up");
        until("both have the same", || digest(s) == digest(&r));
        (s.info("sync_full"), s.info("sync_partial_ok"))
    };
    let (once, never) = (|| "1".to_string(), || "0".to_string());
    assert_eq!(copies(&s), (once(), never()));
    assert_eq!(s.client().ask(&["save"]), "OK");
    s.crash();
    assert_eq!(copies(&s), (never(), once()), "nothing went");
    assert_eq!(s.client().ask(&["save"]), "OK");
    s.args.extend(["--maxmemory", "12mb", "--maxmemory-policy", "allkeys-lru"].map(String::from));
    s.crash();
    until("keys go", || s.info("evicted_keys") != "0");
    // Nobody heard of keys that went while the file was read, so the replica gets everything. When the values were not
    // packed before the end of the file, all of them go afterwards, and it hears of each.
    let how = copies(&s);
    assert!(how == (once(), never()) || how == (never(), once()), "{how:?}");
    assert_ne!(r.client().ask(&["dbsize"]), "150000");
}

/// A lost manifest, or just its last line, must not turn an existing log into an empty one.
#[test]
fn an_incomplete_manifest_preserves_the_log() {
    let mut s = Server::start(&["--appendonly", "yes", "--appendfsync", "always"]);
    assert_eq!(s.client().ask(&["set", "kept", "yes"]), "OK");
    s.p.kill().unwrap();
    s.p.wait().unwrap();
    let dir = s.dir.join("appendonlydir");
    let manifest = dir.join("appendonly.aof.manifest");
    let file = dir.join("appendonly.aof.1.incr.aof");
    let list = std::fs::read_to_string(&manifest).unwrap();
    let changes = std::fs::read(&file).unwrap();
    assert!(!changes.is_empty());
    let retired = list.replace("type i", "type h");
    for broken in [None, list.split_inclusive('\n').next(), Some(&list[..list.len() - 3]), Some(&retired)] {
        if let Some(line) = broken {
            std::fs::write(&manifest, line).unwrap();
        } else {
            std::fs::remove_file(&manifest).unwrap();
        }
        s.p = Server::run(&s.dir, &s.args);
        until("the server ends", || s.p.try_wait().unwrap().is_some());
        assert_eq!(s.p.wait().unwrap().code(), Some(1));
        assert_eq!(std::fs::read(&file).unwrap(), changes);
    }
    // A whole but older list omits changes written after rotation.
    std::fs::write(&manifest, &list).unwrap();
    let newer = dir.join("appendonly.aof.2.incr.aof");
    let added = wire(&["set", "another", "key"]);
    std::fs::write(&newer, &added).unwrap();
    s.p = Server::run(&s.dir, &s.args);
    until("the server ends", || s.p.try_wait().unwrap().is_some());
    assert!(std::fs::read_to_string(s.dir.join("log")).unwrap().contains("appendonly.aof.2.incr.aof"));
    assert_eq!(std::fs::read_to_string(&newer).unwrap(), added);
    let previous = dir.join("appendonly.aof.0.base.rdb");
    std::fs::write(&previous, "old base").unwrap();
    std::fs::write(
        manifest,
        list + "file appendonly.aof.2.incr.aof seq 2 type i\nfile appendonly.aof.0.base.rdb seq 1 type h\n",
    )
    .unwrap();
    s.p = Server::run(&s.dir, &s.args);
    assert!(s.answers());
    assert_eq!(s.client().ask(&["mget", "kept", "another"]), "yes key");
    assert!(previous.exists());
    assert!(s.client().ask(&["bgrewriteaof"]).starts_with("Background"));
    until("a new base replaces the old one", || !previous.exists());
}

/// An empty increment is normal after rotation. An RDB base must hold at least the file header and end.
#[test]
fn an_empty_snapshot_cannot_stand_in_for_a_log_base() {
    let mut s = Server::start(&["--appendonly", "yes"]);
    s.p.kill().unwrap();
    s.p.wait().unwrap();
    let base = s.dir.join("appendonlydir/appendonly.aof.1.base.rdb");
    let good = std::fs::read(&base).unwrap();
    let mut old = good.clone();
    old[5..9].copy_from_slice(b"0001");
    for bad in [&b""[..], &b"#"[..], &good[..good.len() - 1], &old] {
        std::fs::write(&base, bad).unwrap();
        s.p = Server::run(&s.dir, &s.args);
        until("the server ends", || s.p.try_wait().unwrap().is_some());
        assert_eq!(s.p.wait().unwrap().code(), Some(1));
        assert_eq!(std::fs::read(&base).unwrap(), bad);
    }
    let mut tail = good;
    tail.extend(wire(&["incr", "after"]).as_bytes());
    std::fs::write(&base, tail).unwrap();
    s.p = Server::run(&s.dir, &s.args);
    assert!(s.answers());
    assert_eq!(s.client().ask(&["get", "after"]), "1");
}

/// Only a log can have commands after its snapshot, including when a save becomes the first base.
#[test]
fn a_snapshot_does_not_turn_trailing_bytes_into_commands() {
    let mut s = Server::start(&["--instant-start", "no"]);
    assert_eq!(s.client().ask(&["set", "before", "yes"]), "OK");
    assert_eq!(s.client().ask(&["save"]), "OK");
    let path = s.dir.join("dump.rdb");
    let mut dump = std::fs::read(&path).unwrap();
    dump.extend(wire(&["incr", "after"]).as_bytes());
    std::fs::write(&path, &dump).unwrap();
    s.args.extend(["--appendonly".to_owned(), "yes".to_owned()]);
    for _ in 0..2 {
        s.crash();
        assert_eq!(s.client().ask(&["mget", "before", "after"]), "yes (nil)");
        assert_eq!(std::fs::read(&path).unwrap(), dump);
    }
}

/// A short write leaves the client waiting for the retry. Other writers hear why the log stopped.
#[test]
fn a_failed_log_write_gets_no_early_reply() {
    let mut s = Server::start(&["--appendonly", "yes", "--appendfsync", "everysec"]);
    let mut c = s.client();
    assert_eq!(c.ask(&["set", "before", "one"]), "OK");
    let file = s.dir.join("appendonlydir/appendonly.aof.1.incr.aof");
    let stop = std::fs::metadata(&file).unwrap().len() + 5;
    let limit = |n: &str| {
        Command::new("prlimit").args(["--pid", &s.p.id().to_string(), &format!("--fsize={n}:unlimited")]).status()
    };
    if !limit(&stop.to_string()).is_ok_and(|r| r.success()) {
        return;
    }
    let mut blocked = s.client();
    assert!(blocked.send(&["blpop", "queue", "0"]));
    until("the reader waits", || s.info("blocked_clients") == "1");
    assert_eq!(c.ask(&["multi"]), "OK");
    assert_eq!(c.ask(&["incr", "during"]), "QUEUED");
    assert_eq!(c.ask(&["eval", "return redis.call('incr', KEYS[1])", "1", "during"]), "QUEUED");
    assert_eq!(c.ask(&["rpush", "queue", "value"]), "QUEUED");
    assert!(c.send(&["exec"]) && c.send(&["get", "during"]));
    until("the log cannot grow", || s.info("aof_last_write_status") == "err");
    assert_eq!(std::fs::metadata(&file).unwrap().len(), stop);
    assert_eq!(s.client().ask(&["get", "before"]), "one");
    assert!(s.client().ask(&["set", "refused", "three"]).starts_with("MISCONF"));
    for client in [&mut c, &mut blocked] {
        client.0.get_mut().set_read_timeout(Some(Duration::from_millis(100))).unwrap();
        assert_eq!(client.answer(), None);
        client.0.get_mut().set_read_timeout(Some(Duration::from_secs(10))).unwrap();
    }
    assert!(limit("unlimited").unwrap().success());
    assert_eq!(c.answer().as_deref(), Some("1 2 1"));
    assert_eq!(c.answer().as_deref(), Some("2"));
    assert_eq!(blocked.answer().as_deref(), Some("queue value"));

    // The write also survives if the connection is gone when the retry succeeds.
    assert!(limit(&stop.to_string()).unwrap().success());
    assert!(c.send(&["incr", "left"]));
    until("a second short write", || s.info("aof_last_write_status") == "err");
    drop(c);
    assert!(limit("unlimited").unwrap().success());
    until("the disk takes writes", || s.info("aof_last_write_status") == "ok");
    s.crash();
    assert_eq!(s.client().ask(&["mget", "before", "during", "refused", "left"]), "one 2 (nil) 1");
    assert_eq!(s.client().ask(&["exists", "queue"]), "0");
}

/// The server takes writes during activation. Only a published log counts for WAITAOF, even after a retry.
#[test]
fn waitaof_needs_a_published_base() {
    for mode in ["everysec", "always"] {
        let mut s = Server::start(&["--appendfsync", mode, "--rdb-key-save-delay", "5000"]);
        let mut c = s.client();
        assert_eq!(c.ask(&["debug", "populate", "100"]), "OK");
        let manifest = s.dir.join("appendonlydir/appendonly.aof.manifest");
        // Fail the first rename, after both temporary files have been written.
        std::fs::create_dir_all(&manifest).unwrap();
        if mode == "everysec" {
            assert!(c.ask(&["bgsave"]).contains("started"));
        }
        assert_eq!(c.ask(&["config", "set", "appendonly", "yes"]), "OK");
        assert_eq!(c.ask(&["select", "2"]), "OK");
        if mode == "always" {
            until("the first increment is open", || s.dir.join("appendonlydir/temp-appendonly.aof.incr").exists());
        }
        assert_eq!(c.ask(&["incr", "waiting"]), "1");
        assert_eq!(c.ask(&["waitaof", "1", "0", "25"]), "0 0");
        until("the first publication failed", || {
            std::fs::read_to_string(s.dir.join("log")).unwrap().contains("Fail to write the AOF manifest")
        });
        assert_eq!(c.ask(&["waitaof", "1", "0", "25"]), "0 0");
        std::fs::remove_dir(&manifest).unwrap();
        assert_eq!(c.ask(&["waitaof", "1", "0", "10000"]), "1 0");
        assert!(manifest.is_file());
        s.args.extend(["--appendonly", "yes"].map(String::from));
        s.crash();
        let mut after = s.client();
        assert_eq!(after.ask(&["select", "2"]), "OK");
        assert_eq!(after.ask(&["get", "waiting"]), "1");
    }
}

/// A new log cannot answer a wait for the old one. Waiting for replicas alone does not need this log.
#[test]
fn waitaof_ends_when_the_log_is_switched_off() {
    let s = Server::start(&["--appendonly", "yes", "--appendfsync", "no"]);
    let (mut local, mut remote, mut c) = (s.client(), s.client(), s.client());
    let id = remote.ask(&["client", "id"]);
    assert_eq!(local.ask(&["incr", "k"]), "1");
    assert!(local.send(&["waitaof", "1", "0", "2000"]));
    assert!(remote.send(&["waitaof", "0", "1", "0"]));
    until("both clients wait", || s.info("blocked_clients") == "2");
    assert_eq!(c.ask(&["multi"]), "OK");
    for on in ["no", "yes"] {
        assert_eq!(c.ask(&["config", "set", "appendonly", on]), "QUEUED");
    }
    assert_eq!(c.ask(&["exec"]), "OK OK");
    assert_eq!(local.answer().unwrap(), "ERR WAITAOF cannot be used when numlocal is set but appendonly is disabled.");
    assert_eq!(c.ask(&["client", "unblock", &id, "error"]), "1");
    assert!(remote.answer().unwrap().starts_with("UNBLOCKED"));
}

/// A command can still parse after a bit changes in its value. Never repair such a log by truncation.
#[test]
fn a_checksum_catches_a_changed_value_in_the_log() {
    let mut s = Server::start(&["--appendonly", "yes", "--aof-timestamp-enabled", "yes"]);
    let file = s.dir.join("appendonlydir/appendonly.aof.1.incr.aof");
    let value = "7".repeat(70_000);
    assert_eq!(s.client().ask(&["set", "number", &value]), "OK");
    s.p.kill().unwrap();
    s.p.wait().unwrap();
    let mut data = std::fs::read(&file).unwrap();
    let start = data.windows(6).position(|x| x == b"777777").unwrap();
    data[start] ^= 1;
    std::fs::write(&file, &data).unwrap();
    s.p = Server::run(&s.dir, &s.args);
    until("the checksum stops the server", || s.p.try_wait().unwrap().is_some());
    assert_eq!(s.p.wait().unwrap().code(), Some(1));
    let log = std::fs::read_to_string(s.dir.join("log")).unwrap();
    assert!(log.contains("AOF checksum mismatch") && log.contains("remove its #SUM records"));
    assert_eq!(std::fs::read(&file).unwrap(), data);

    // After an intentional edit, remove the stale checksum at the record boundary.
    let end = start + value.len() + 2;
    assert!(data[end..].starts_with(b"#SUM:"));
    std::fs::write(file, &data[..end]).unwrap();
    s.p = Server::run(&s.dir, &s.args);
    assert!(s.answers());
    assert_eq!(s.client().ask(&["getrange", "number", "0", "1"]), "67");
}

/// An old increment is no longer needed to restore the data, but readers still get changes from it.
#[test]
fn a_damaged_file_cannot_rewrite_the_history_of_a_key() {
    let mut s = Server::start(&["--appendonly", "yes", "--appendfsync", "always", "--change-stream", "changes"]);
    let mut c = s.client();
    assert_eq!(c.ask(&["set", "k", "original"]), "OK");
    assert_eq!(c.ask(&["set", "large", &"x".repeat(1_050_000)]), "OK");
    assert!(c.ask(&["bgrewriteaof"]).starts_with("Background"));
    until("log rewritten", || s.info("aof_rewrite_in_progress") == "0" && s.info("aof_rewrite_scheduled") == "0");
    assert_eq!(s.info("aof_last_bgrewrite_status"), "ok");
    assert_eq!(c.ask(&["set", "tail", "new"]), "OK");
    let first = ["xrange", "changes", "-", "+", "count", "1"];
    let entry = c.ask(&first);
    assert!(entry.contains("original"));
    let id = entry.split_whitespace().next().unwrap();
    s.crash();
    assert_eq!(s.client().ask(&first), entry);
    s.p.kill().unwrap();
    s.p.wait().unwrap();
    let file = s.dir.join("appendonlydir/appendonly.aof.1.incr.aof");
    let mut data = std::fs::read(&file).unwrap();
    let at = data.windows(8).position(|w| w == b"original").unwrap();
    assert!(data[at..].windows(5).any(|w| w == b"#SUM:"));
    data[at] ^= 1;
    std::fs::write(&file, &data).unwrap();
    s.p = Server::run(&s.dir, &s.args);
    assert!(s.answers());
    let mut c = s.client();
    assert_eq!(c.ask(&["mget", "k", "tail"]), "original new");
    let now = c.ask(&first);
    assert!(now.contains("key tail"), "{now}");
    assert!(c.ask(&["xread", "count", "1", "streams", "changes", id]).contains("begins at"));
    let log = std::fs::read_to_string(s.dir.join("log")).unwrap();
    assert!(log.contains("checksum mismatch"), "{log}");
    assert_eq!(std::fs::read(file).unwrap(), data);
}

/// The unsealed tail of an old file counts towards the next checksum, but a torn annotation or transaction does not.
#[test]
fn the_log_continues_the_checksum_of_a_recovered_tail() {
    for tail in ["#SUM:1234".to_string(), wire(&["multi"]) + &wire(&["incr", "first"])] {
        let mut s = Server::start(&["--appendonly", "yes", "--appendfsync", "always"]);
        let file = s.dir.join("appendonlydir/appendonly.aof.1.incr.aof");
        s.p.kill().unwrap();
        s.p.wait().unwrap();
        let old = wire(&["incr", "first"]);
        std::fs::write(&file, old.clone() + &tail).unwrap();
        s.p = Server::run(&s.dir, &s.args);
        assert!(s.answers());
        assert_eq!(s.client().ask(&["get", "first"]), "1");
        let value = "x#SUM:1234567890abcdef\r\n".repeat(3500);
        assert_eq!(s.client().ask(&["set", "second", &value]), "OK");
        let data = std::fs::read_to_string(&file).unwrap();
        let (first, _) = data.split_once("\r\n#SUM:").unwrap();
        let prefix = format!("{first}\r\n");
        assert!(prefix.starts_with(&old));
        let sum = densor_crc64::crc64(0, prefix.as_bytes());
        assert!(data.starts_with(&format!("{prefix}#SUM:{sum:016x}\r\n")));
        s.crash();
        assert_eq!(s.client().ask(&["get", "first"]), "1");
        assert_eq!(s.client().ask(&["get", "second"]), value);
    }
}

/// Milliseconds matter for a conditional update, even when the key lasts for decades.
#[test]
fn exact_expiries_survive_updates_and_restart() {
    for log in ["no", "yes"] {
        let mut s = Server::start(&["--threads", "2", "--appendonly", log]);
        let mut c = s.client();
        let (short, long) = ("2673053460479", "2673053460480");
        assert_eq!(c.ask(&["set", "k", "a", "pxat", short]), "OK");
        assert_eq!(c.ask(&["pexpiretime", "k"]), short);
        assert_eq!(c.ask(&["pexpireat", "k", short, "gt"]), "0");
        assert_eq!(c.ask(&["pexpireat", "k", long, "nx"]), "0");
        assert_eq!(c.ask(&["pexpireat", "k", long, "xx", "gt"]), "1");
        assert_eq!(c.ask(&["pexpiretime", "k"]), long);
        assert_eq!(c.ask(&["pexpireat", "k", short, "lt"]), "1");
        assert_eq!(c.ask(&["getex", "k", "pxat", long]), "a");
        assert_eq!(c.ask(&["copy", "k", "copy"]), "1");
        assert_eq!(c.ask(&["persist", "copy"]), "1");
        assert_eq!(c.ask(&["pexpiretime", "copy"]), "-1");
        assert_eq!(c.ask(&["set", "k", "b", "pxat", short]), "OK");
        assert_eq!(c.ask(&["set", "k", "c", "pxat", long]), "OK");
        let restore = "return redis.call('restore',KEYS[2],ARGV[1],redis.call('dump',KEYS[1]),'absttl')";
        assert_eq!(c.ask(&["eval", restore, "2", "k", "restored", short]), "OK");
        assert_eq!(c.ask(&["hset", "h", "a", "one", "b", "two"]), "2");
        for (f, end) in [("a", short), ("b", long)] {
            assert_eq!(c.ask(&["hpexpireat", "h", end, "fields", "1", f]), "1");
        }
        assert_eq!(c.ask(&["set", "last", "z", "pxat", &i64::MAX.to_string()]), "OK");
        let check = |c: &mut Client| {
            assert_eq!(c.ask(&["mget", "k", "copy", "restored"]), "c a c");
            assert_eq!(c.ask(&["pexpiretime", "k"]), long);
            assert_eq!(c.ask(&["pexpiretime", "restored"]), short);
            assert_eq!(c.ask(&["hpexpiretime", "h", "fields", "2", "a", "b"]), format!("{short} {long}"));
            assert_eq!(c.ask(&["pexpiretime", "last"]), i64::MAX.to_string());
            assert_eq!(c.ask(&["expiretime", "last"]), "9223372036854776");
        };
        check(&mut c);
        if log == "no" {
            assert_eq!(c.ask(&["save"]), "OK");
        }
        drop(c);
        s.crash();
        check(&mut s.client());
    }
}

/// After a shutdown by signal fails, a command can retry it and then exit without saving.
/// A late reply from the first attempt must never reach the next one.
#[test]
fn a_failed_shutdown_cannot_refuse_the_next_request() {
    let mut s = Server::start(&["--threads", "2", "--shutdown-on-sigterm", "save"]);
    std::fs::create_dir(s.dir.join("dump.rdb")).unwrap();
    let mut c = s.client();
    assert_eq!(c.ask(&["set", "k", "v"]), "OK");
    let _others: Vec<_> = (0..256).map(|_| s.client()).collect();
    let log = s.dir.join("log");
    signal(&s, "-TERM");
    let start = Instant::now();
    while !std::fs::read_to_string(&log).unwrap().contains("Error trying to save the DB") {
        assert!(start.elapsed() < Duration::from_secs(10));
        std::thread::yield_now();
    }
    assert!(c.ask(&["shutdown", "save"]).contains("Errors trying to SHUTDOWN"));
    assert_eq!(c.ask(&["get", "k"]), "v");
    assert_eq!(c.try_ask(&["shutdown", "nosave"]), None);
    until("the server ends", || s.p.try_wait().unwrap().is_some());
    assert!(s.p.wait().unwrap().success());
}

/// A worker that gets the same job twice must see the same delivery count after a crash or a promotion.
#[test]
fn stream_deliveries_reach_both_the_log_and_the_replica() {
    deliveries("q");
}

#[test]
fn change_stream_deliveries_reach_both_the_log_and_the_replica() {
    deliveries("changes");
    deliveries("changes:job:*");
}

fn deliveries(k: &str) {
    let mut s =
        Server::start(&["--appendonly", "yes", "--repl-diskless-sync-delay", "0", "--change-stream", "changes"]);
    let r = Server::start(&["--replicaof", "127.0.0.1", &s.port.to_string(), "--change-stream", "changes"]);
    until("the replica is ready", || r.info("master_link_status") == "up");
    let mut c = s.client();
    if k == "q" {
        assert_eq!(c.ask(&["xgroup", "create", k, "g", "0", "mkstream"]), "OK");
        assert_eq!(c.ask(&["xadd", k, "1-0", "job", "a"]), "1-0");
    } else {
        assert_eq!(c.ask(&["xgroup", "create", k, "g", "$"]), "OK");
        assert_eq!(c.ask(&["set", "job:1", "a"]), "OK");
    }
    let read = |c: &mut Client, name: &str, from: &str| c.ask(&["xreadgroup", "group", "g", name, "streams", k, from]);
    let first = read(&mut c, "worker", ">");
    assert!(first.ends_with(" a"), "{first}");
    assert_eq!(read(&mut c, "worker", "0"), first);
    read(&mut c, "idle", "0");
    c.ask(&["xclaim", k, "g", "other", "3600000", first.split_whitespace().nth(1).unwrap()]);
    c.ask(&["xautoclaim", k, "g", "last", "3600000", "0-0"]);
    let group = c.ask(&["xinfo", "groups", k]);
    assert!(group.contains("consumers 4 pending 1"), "{group}");
    assert!(group.ends_with(if k == "q" { "entries-read 1 lag 0" } else { "entries-read (nil) lag (nil)" }), "{group}");
    let check = |s: &Server| {
        let mut c = s.client();
        let p = c.ask(&["xpending", k, "g", "-", "+", "1"]);
        assert!(p.contains(" worker ") && p.ends_with(" 2"), "{p}");
        assert_eq!(c.ask(&["xinfo", "groups", k]), group);
        let who = c.ask(&["xinfo", "consumers", k, "g"]);
        for name in ["idle", "other", "last", "worker"] {
            let n = (name == "worker") as u8;
            assert!(who.contains(&format!("name {name} pending {n} ")), "{who}");
        }
    };
    check(&s);
    assert_eq!(c.ask(&["wait", "1", "10000"]), "1");
    assert_eq!(c.ask(&["waitaof", "1", "0", "10000"]), "1 0");
    check(&r);
    drop(r);
    s.crash();
    check(&s);
    assert!(s.client().ask(&["bgrewriteaof"]).starts_with("Background"));
    until("log rewritten", || s.info("aof_rewrite_in_progress") == "0" && s.info("aof_rewrite_scheduled") == "0");
    assert_eq!(s.info("aof_last_bgrewrite_status"), "ok");
    s.crash();
    check(&s);
}

/// A counter set by the client can already be at the largest value that fits in the log.
#[test]
fn stream_counts_at_the_limit_survive_a_restart() {
    let mut s = Server::start(&["--appendonly", "yes"]);
    let mut c = s.client();
    for id in ["1-0", "2-0"] {
        assert_eq!(c.ask(&["xadd", "q", id, "job", "a"]), id);
    }
    let limit = i64::MAX.to_string();
    assert_eq!(c.ask(&["xgroup", "create", "q", "g", "1-0", "entriesread", &limit]), "OK");
    assert_eq!(c.ask(&["xreadgroup", "group", "g", "w", "streams", "q", ">"]), "q 2-0 job a");
    assert_eq!(c.ask(&["xclaim", "q", "g", "w", "0", "2-0", "retrycount", &limit]), "2-0 job a");
    assert_eq!(c.ask(&["xreadgroup", "group", "g", "w", "streams", "q", "0"]), "q 2-0 job a");
    let check = |c: &mut Client| {
        assert!(c.ask(&["xpending", "q", "g", "-", "+", "1"]).ends_with(&format!(" {limit}")));
        assert!(c.ask(&["xinfo", "groups", "q"]).ends_with("last-delivered-id 2-0 entries-read (nil) lag 0"));
    };
    check(&mut c);
    s.crash();
    check(&mut s.client());
}
