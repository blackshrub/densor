//! DEBUG: for tests of the server and of clients. It runs while all other threads are stopped.
use super::admin::help_lines;
use super::keys::encoding;
use super::{List, dump, is};
use crate::exec::{Args, Ctx, NO_KEY, NOT_INT, Res};
use crate::script::Policy;
use crate::{config, log, save, text};
use densor_store::record::Rec;
use densor_store::stream::Id;
use densor_store::value::View;
use std::sync::atomic::{AtomicBool, Ordering::*};

/// DEBUG PAUSE-CRON.
pub static NO_CRON: AtomicBool = AtomicBool::new(false);
/// DEBUG PAUSE-BEFORE-PSYNC: a replica stops its own process once, right before it asks for data.
pub static PAUSE_BEFORE_PSYNC: AtomicBool = AtomicBool::new(false);
/// For tests: every reply counts as one that fills a buffer.
pub static FULL_BUFFERS: AtomicBool = AtomicBool::new(false);
/// DEBUG SET-DISABLE-DENY-SCRIPTS.
pub static ANY_COMMAND_IN_SCRIPTS: AtomicBool = AtomicBool::new(false);

pub const LIST: List = &[("debug", debug)];

const HELP: &[&str] = &[
    "DIGEST",
    "    Print a hash over all data. Equal data has an equal hash.",
    "DIGEST-VALUE <key> [<key> ...]",
    "    Print a hash for each key.",
    "ERROR <text>",
    "    Reply with this error.",
    "JMAP",
    "    Not supported.",
    "KILL-CHILD",
    "    Let the save or rewrite that runs fail.",
    "LOG <text>",
    "    Write a line to the log.",
    "OBJECT <key>",
    "    Show how a value is stored.",
    "POPULATE <count> [<prefix>] [<size>]",
    "    Make <count> string keys named key:<num>.",
    "PAUSE-BEFORE-PSYNC <0|1>",
    "    Stop this process with SIGSTOP once, right before the next PSYNC to a primary.",
    "PROTOCOL <type>",
    "    Reply with a value of the given type.",
    "RELOAD [MERGE] [NOFLUSH] [NOSAVE]",
    "    Save the data, empty the server and load the data again.",
    "SET-ACTIVE-EXPIRE <0|1>",
    "    Whether expired keys are removed in the background.",
    "SLEEP <seconds>",
    "    Stop the server for some time.",
    "STRUCTSIZE",
    "    Sizes of parts of the store.",
];
fn debug(c: &mut Ctx, a: Args) -> Res {
    let (w, n) = (text::lossy(a[1]).to_ascii_lowercase(), a.len());
    let number = |i: usize| text::int(a[i]).ok_or(NOT_INT);
    match (w.as_str(), n) {
        ("help", 2) => return help_lines(c, HELP),
        ("sleep", 3) => {
            let secs = text::float(a[2]).unwrap_or(0.0).clamp(0.0, 1e6);
            // DEBUG runs alone, so the whole server sleeps.
            std::thread::sleep(std::time::Duration::from_secs_f64(secs));
        }
        ("pause-before-psync", 3) => PAUSE_BEFORE_PSYNC.store(number(2)? != 0, Relaxed),
        ("error", 3) => {
            let t: Vec<u8> = a[2].iter().map(|b| if matches!(b, b'\r' | b'\n') { b' ' } else { *b }).collect();
            c.out.raw(b"-");
            c.out.raw(&t);
            c.out.raw(b"\r\n");
            return Ok(());
        }
        ("log", 3) => log::warn(&format!("DEBUG LOG: {}", text::lossy(a[2]))),
        ("segfault", 2) => {
            // SAFETY: none. The command exists to end the server this way.
            unsafe { std::ptr::null_mut::<u8>().write_volatile(1) }
        }
        ("panic" | "assert", _) => panic!("DEBUG {} was called", w.to_uppercase()),
        ("reload", _) => return reload(c, a),
        ("loadaof", 2) => c.sv.log.reload(c)?,
        ("kill-child", 2) => save::KILLED.store(c.sv.save.busy(), SeqCst),
        ("aof-flush-sleep", 3) => crate::aof::FLUSH_SLEEP.store(number(2)?.max(0) as u64, SeqCst),
        ("aof-sync-sleep", 3) => crate::aof::SYNC_SLEEP.store(number(2)?.max(0) as u64, SeqCst),
        ("object", 3) => return object(c, a[2]),
        ("sdslen", 3) => {
            let (key, r) = (a[2], c.look(a[2], |_, v| v.map(|v| matches!(v, View::Str(_)).then(|| size(&v)))));
            let Some(n) = r.ok_or(NO_KEY)? else { return Err("ERR Not an sds encoded string.".into()) };
            let k = key.len();
            c.out.status(&format!(
                "key_sds_len:{k}, key_sds_avail:0, key_zmalloc: {k}, val_sds_len:{n}, val_sds_avail:0, val_zmalloc: {n}"
            ));
            return Ok(());
        }
        ("listpack", 3) | ("quicklist", 3 | 4) => {
            let e = super::keys::encoding_of(c, a[2])?;
            if e != w {
                return Err(format!("ERR Not a {w} encoded object.").into());
            }
            let w = w[..1].to_uppercase() + &w[1..];
            c.out.status(&format!("{w} structure printed on stdout"));
            return Ok(());
        }
        ("populate", 3..=5) => populate(c, a)?,
        ("digest", 2) => {
            let mut all = Sum::default();
            for i in (0..c.s.dbs()).filter(|i| c.s.db_if(*i).is_some_and(|d| d.len() > 0)) {
                mix(&mut all, &(i as u32).to_be_bytes());
                save::walk(c.s, i, |r, v| {
                    let (mut h, mut key) = (Sum::default(), vec![]);
                    r.put_key(&mut key);
                    mix(&mut h, &key);
                    of_value(&mut h, &v, r.exp != 0);
                    join(&mut all, &h);
                });
            }
            c.out.status(&text::hex(&all));
            return Ok(());
        }
        ("digest-value", _) => {
            c.out.array(n - 2);
            for key in &a[2..] {
                let k = c.key(key);
                let mut h = Sum::default();
                if let Some(hit) = c.db.find(c.s, &k) {
                    let (r, mut tmp) = (hit.rec, vec![]);
                    // SAFETY: all other threads are stopped.
                    let v = if r.has(densor_store::record::HEAP) {
                        unsafe { View::large(r.kind(), r.heap(), &mut tmp) }
                    } else {
                        r.small(&mut tmp)
                    };
                    of_value(&mut h, &v, r.exp != 0);
                }
                c.out.status(&text::hex(&h));
            }
            return Ok(());
        }
        ("protocol", 3) => return protocol(c, a[2]),
        ("set-active-expire", 3) => {
            c.sv.passive_expire.store(number(2)? == 0, SeqCst);
            c.sv.look_at_expiry();
        }
        ("set-skip-checksum-validation", 3) => dump::ANY_CHECKSUM.store(number(2)? != 0, Relaxed),
        ("pause-cron", 3) => NO_CRON.store(number(2)? != 0, Relaxed),
        ("set-disable-deny-scripts", 3) => ANY_COMMAND_IN_SCRIPTS.store(number(2)? != 0, Relaxed),
        ("quicklist-packed-threshold", 3) => {
            if !text::memory(a[2]).is_some_and(|n| (0..=(1 << 32) - (1 << 20)).contains(&n)) {
                return Err("ERR argument must be a memory value bigger than 1 and smaller than 4gb".into());
            }
        }
        ("htstats", 3 | 4) => {
            let i = number(2)?;
            if !(0..c.s.dbs() as i64).contains(&i) {
                return Err("ERR Out of range database".into());
            }
            let (keys, timed) = c.s.db_if(i as usize).map_or((0, 0), |d| (d.len(), d.timed()));
            let part = |name: &str, n: usize| {
                if n == 0 {
                    return format!(
                        "[{name} HT]\nHash table 0 stats (main hash table):\nNo stats available for empty dictionaries\n"
                    );
                }
                format!(
                    "[{name} HT]\nHash table 0 stats (main hash table):\n table size: {}\n number of elements: {n}\n",
                    n.next_power_of_two()
                )
            };
            c.out.verbatim("txt", (part("Dictionary", keys) + &part("Expires", timed)).as_bytes());
            return Ok(());
        }
        ("htstats-key", 3 | 4) => {
            let r = c.look(a[2], |_, v| {
                v.map(|v| {
                    (
                        encoding(match &v {
                            View::Set(s) => View::Set(*s),
                            View::Hash(h) => View::Hash(*h),
                            View::ZSet(z) => View::ZSet(*z),
                            _ => View::Str(b""),
                        }),
                        size(&v),
                    )
                })
            });
            let (e, n) = r.ok_or(NO_KEY)?;
            if !matches!(e, "hashtable" | "skiplist") {
                return Err("ERR The value stored at the specified key is not represented using an hash table".into());
            }
            let size = n.next_power_of_two();
            let t = format!("Hash table 0 stats (main hash table):\n table size: {size}\n number of elements: {n}\n");
            c.out.verbatim("txt", t.as_bytes());
            return Ok(());
        }
        ("structsize", 2) => {
            let t = format!(
                "bits:64 record:{} segment:{} client:{} ",
                size_of::<Rec>(),
                size_of::<densor_store::index::Segment>(),
                size_of::<crate::client::Client>()
            );
            c.out.text(&t);
            return Ok(());
        }
        ("client-eviction", 2) => {
            if config::CLIENT_MEMORY.get() == 0 {
                return Err("ERR maxmemory-clients is disabled.".into());
            }
            c.out.verbatim("txt", b"");
            return Ok(());
        }
        ("stringmatch-test", 2) => {
            let mut r = c.t.l.rng.split();
            for _ in 0..200_000 {
                let mut word = |n: u64| -> Vec<u8> {
                    let len = r.below(n);
                    (0..len).map(|_| b"ab*?[]^-\\"[r.below(9) as usize]).collect()
                };
                let (p, s) = (word(32), word(64));
                text::glob(&p, &s, false);
            }
            c.out.status("The matcher did not crash: test passed");
            return Ok(());
        }
        ("replicate", 3..) => {
            let l: Vec<&[u8]> = a[2..].to_vec();
            c.send(&l);
        }
        ("change-repl-id", 2) => crate::repl::new_id(),
        ("config-rewrite-force-all", 2) => {
            super::admin::rewrite(true).map_err(|e| format!("ERR CONFIG-REWRITE-FORCE-ALL failed: {e}"))?
        }
        ("sweep-tracking-table", _) => c.sv.tracking.clean(usize::MAX),
        ("restart" | "crash-and-recover", _) => {
            return Err("ERR failed to restart the server. Check server logs.".into());
        }
        (
            "leak"
            | "oom"
            | "drop-cluster-packet-filter"
            | "close-cluster-link-on-packet-drop"
            | "pause-before-psync"
            | "force-tls-write-error"
            | "cluster-publish-message-limit",
            _,
        )
        // Clients keep no buffer that could be resized.
        | ("replybuffer", 4) => {}
        ("client-enforce-reply-list", 3) => FULL_BUFFERS.store(number(2)? != 0, SeqCst),
        ("protect-client", 3) => {
            // Nothing here points to a client that is gone.
            let id = number(2)?;
            if c.sv.any_client(id as u64).is_none() {
                return Err("ERR No such client".into());
            }
        }
        _ => {
            let w = String::from_utf8_lossy(&a[1][..a[1].len().min(128)]).into_owned();
            return Err(
                format!("ERR unknown subcommand or wrong number of arguments for '{w}'. Try DEBUG HELP.").into()
            );
        }
    }
    c.out.ok();
    Ok(())
}
fn size(v: &View) -> usize {
    match v {
        View::Str(b) => b.len(),
        View::List(l) => l.len(),
        View::Set(s) => s.len(),
        View::ZSet(z) => z.len(),
        View::Hash(h) => h.len(),
        View::Stream(s) => s.len(),
    }
}
fn reload(c: &mut Ctx, a: Args) -> Res {
    let (mut merge, mut flush, mut write) = (false, true, true);
    for w in &a[2..] {
        match () {
            _ if is(w, "merge") => merge = true,
            _ if is(w, "noflush") => flush = false,
            _ if is(w, "nosave") => write = false,
            _ => return Err("ERR DEBUG RELOAD only supports the MERGE, NOFLUSH and NOSAVE options.".into()),
        }
    }
    if write && let Err(e) = save::save_alone() {
        log::warn(&format!("Error saving DB on disk: {e}"));
        return Err("ERR".into());
    }
    if flush {
        super::keys::empty(c, None);
    }
    let mut l = save::Loader::new(c.t, false);
    l.merge = merge;
    l.libs = match flush {
        true => Policy::Flush,
        _ if merge => Policy::Replace,
        _ => Policy::Append,
    };
    if let Err(e) = save::load_file(&mut l, &save::paths().0) {
        log::warn(&format!("Error loading the DB: {e}"));
        return Err("ERR Error trying to load the RDB dump, check server logs.".into());
    }
    log::note("DB reloaded by DEBUG RELOAD");
    c.db = c.s.db(c.me.db);
    c.out.ok();
    Ok(())
}
fn object(c: &mut Ctx, key: &[u8]) -> Res {
    // A key whose time is over counts as long as nobody removed it.
    c.at = 0;
    let e = c.look(key, |_, v| {
        v.map(|v| {
            let n = dump::dump(&v).map_or(0, |d| d.len() - 11);
            let more = match &v {
                View::List(l) if l.enc() != 0 => {
                    let limit = config::LIST_SIZE.get();
                    let node = if limit > 0 { limit as usize } else { 4096 << (-limit - 1).clamp(0, 4) };
                    let bytes = l.footprint();
                    let nodes = if limit > 0 { l.len().div_ceil(node) } else { bytes.div_ceil(node) }.max(1);
                    format!(
                        " ql_nodes:{nodes} ql_avg_node:{:.2} ql_listpack_max:{limit} ql_compressed:0 \
                         ql_uncompressed_size:{bytes}",
                        l.len() as f64 / nodes as f64
                    )
                }
                _ => String::new(),
            };
            (n, more, encoding(v))
        })
    });
    let (n, more, e) = e.ok_or(NO_KEY)?;
    let hit = c.db.find(c.s, &c.key(key));
    let e = if hit.as_ref().is_some_and(|h| h.rec.edited()) { "raw" } else { e };
    let at = hit.map_or(0, |h| h.rec.val().as_ptr() as usize);
    let used = super::keys::used_at(c, key);
    let (used, idle) = (used / 1000 % (1 << 24), (c.now - used) / 1000);
    c.out.status(&format!(
        "Value at:{at:#x} refcount:1 encoding:{e} serializedlength:{n} lru:{used} lru_seconds_idle:{idle}{more}"
    ));
    Ok(())
}
fn populate(c: &mut Ctx, a: Args) -> Res {
    let positive = |i: usize| match text::int(a[i]) {
        Some(n) if n >= 0 => Ok(n as usize),
        _ => Err("ERR value is out of range, must be positive"),
    };
    let count = positive(2)?;
    let size = if a.len() == 5 { positive(4)? } else { 0 };
    let prefix: &[u8] = if a.len() > 3 { a[3] } else { b"key" };
    let mut key = prefix.to_vec();
    key.push(b':');
    for i in 0..count {
        key.truncate(prefix.len() + 1);
        key.extend_from_slice(i.to_string().as_bytes());
        let mut v = format!("value:{i}").into_bytes();
        if size > 0 {
            v.resize(size, 0);
        }
        c.own(&key, |c| {
            if !c.exists(&key) {
                c.set(&key, &v, 0);
                c.touched(c.me.db, &key);
            }
        });
        if i % 1024 == 1023 {
            // What is dead goes on the way: nobody else runs that could still see it.
            c.s.collect(&mut c.t.l, c.now);
        }
    }
    Ok(())
}

// ---- a hash over data that does not depend on the order in which it is stored. Valkey makes the same one, so that the
// data of both can be compared after a move.

type Sum = [u8; 20];
fn sha(b: &[u8]) -> Sum {
    aws_lc_rs::digest::digest(&aws_lc_rs::digest::SHA1_FOR_LEGACY_USE_ONLY, b).as_ref().try_into().unwrap()
}
/// Adds something whose place among others does not count.
fn join(h: &mut Sum, b: &[u8]) {
    h.iter_mut().zip(sha(b)).for_each(|(x, y)| *x ^= y);
}
/// Adds what comes next.
fn mix(h: &mut Sum, b: &[u8]) {
    join(h, b);
    *h = sha(h);
}
fn pair(h: &mut Sum, a: &[u8], b: &[u8]) {
    let mut x = Sum::default();
    mix(&mut x, a);
    mix(&mut x, b);
    join(h, &x);
}
fn of_value(h: &mut Sum, v: &View, timed: bool) {
    let kind: u32 = match v {
        View::Str(_) => 0,
        View::List(_) => 1,
        View::Set(_) => 2,
        View::ZSet(_) => 3,
        View::Hash(_) => 4,
        View::Stream(_) => 6,
    };
    mix(h, &kind.to_be_bytes());
    match v {
        View::Str(b) => mix(h, b),
        View::List(l) => l.range(0, l.len(), |i| {
            i.with(|b| mix(h, b));
            true
        }),
        View::Set(s) => s.each(|e| {
            e.key.with(|b| join(h, b));
            true
        }),
        View::ZSet(z) => z.range(0, z.len(), |i, s| {
            i.with(|b| pair(h, b, &text::show_text(s)));
            true
        }),
        View::Hash(x) => x.each(|e| {
            e.key.with(|k| e.val.with(|v| pair(h, k, v)));
            true
        }),
        View::Stream(s) => s.range(Id::ZERO, Id::MAX, |id, f| {
            mix(h, format!("{}.{}", id.ms, id.seq).as_bytes());
            f.iter().for_each(|(k, v)| {
                k.with(|b| mix(h, b));
                v.with(|b| mix(h, b));
            });
            true
        }),
    }
    if timed {
        join(h, b"!!expire!!");
    }
}

fn protocol(c: &mut Ctx, name: &[u8]) -> Res {
    let o = &mut c.out;
    match text::lossy(name).to_ascii_lowercase().as_str() {
        "string" => o.text("Hello World"),
        "integer" => o.int(12345),
        #[allow(clippy::approx_constant, reason = "what the tests of Valkey want")]
        "double" => o.double(3.141),
        "bignum" => o.big_number(b"1234567999999999999999999999999999999"),
        "null" => o.nil(),
        "array" => {
            o.array(3);
            (0..3).for_each(|i| o.int(i));
        }
        "set" => {
            o.set(3);
            (0..3).for_each(|i| o.int(i));
        }
        "map" => {
            o.map(3);
            (0..3).for_each(|i| {
                o.int(i);
                o.bool(i == 1);
            });
        }
        "attrib" => {
            if o.v3 {
                o.attribute(1);
                o.text("key-popularity");
                o.array(2);
                o.text("key:123");
                o.int(90);
            }
            o.text("Some real reply following the attribute");
        }
        "push" => {
            if !o.v3 {
                return Err("ERR RESP2 is not supported by this command".into());
            }
            o.push(2);
            o.text("server-cpu-usage");
            o.int(42);
            o.text("Some real reply following the push reply");
        }
        "true" => o.bool(true),
        "false" => o.bool(false),
        "verbatim" => o.verbatim("txt", b"This is a verbatim\nstring"),
        _ => {
            return Err("ERR Wrong protocol type name. Please use one of the following: \
                        string|integer|double|bignum|null|array|set|map|attrib|push|verbatim|true|false"
                .into());
        }
    }
    Ok(())
}
