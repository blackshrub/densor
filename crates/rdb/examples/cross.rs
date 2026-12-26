//! Compares this crate with a running server in both directions. Started by cross.sh: `cross <name> <port> <dir>`.
use densor_rdb::*;
use std::collections::BTreeMap;
use std::io::{BufRead, BufReader, Read, Write};
use std::net::TcpStream;

#[derive(Debug, Clone, PartialEq)]
enum R {
    S(Vec<u8>),
    I(i64),
    Nil,
    A(Vec<R>),
    E(String),
}

impl R {
    fn s(self) -> Vec<u8> {
        match self {
            R::S(s) => s,
            R::I(i) => i.to_string().into_bytes(),
            r => panic!("no string: {r:?}"),
        }
    }
    fn a(self) -> Vec<R> {
        if let R::A(a) = self { a } else { panic!("no array: {self:?}") }
    }
    fn n(self) -> i64 {
        String::from_utf8(self.s()).unwrap().parse().unwrap()
    }
    fn id(self) -> StreamId {
        let s = String::from_utf8(self.s()).unwrap();
        let (a, b) = s.split_once('-').unwrap();
        StreamId { ms: a.parse().unwrap(), seq: b.parse().unwrap() }
    }
    /// A field of a flat name and value list. Redis 8 renamed `pel` to `pending`.
    fn get(&self, names: &[&str]) -> R {
        let R::A(a) = self else { panic!("no map") };
        let at = a.chunks(2).find(|c| names.iter().any(|n| c[0] == R::S(n.as_bytes().to_vec())));
        at.unwrap_or_else(|| panic!("{names:?} missing"))[1].clone()
    }
}

struct Client(BufReader<TcpStream>);

impl Client {
    fn cmd<T: AsRef<[u8]>>(&mut self, args: &[T]) -> R {
        let mut b = format!("*{}\r\n", args.len()).into_bytes();
        for a in args {
            b.extend_from_slice(format!("${}\r\n", a.as_ref().len()).as_bytes());
            b.extend_from_slice(a.as_ref());
            b.extend_from_slice(b"\r\n");
        }
        self.0.get_mut().write_all(&b).unwrap();
        self.reply()
    }
    /// A command in words that must succeed.
    fn ok(&mut self, line: &str) -> R {
        let r = self.cmd(&line.split(' ').collect::<Vec<_>>());
        assert!(!matches!(r, R::E(_)), "{line:.80}: {r:?}");
        r
    }
    fn reply(&mut self) -> R {
        let mut l = String::new();
        self.0.read_line(&mut l).unwrap();
        let (t, v) = l.trim_end().split_at(1);
        match (t, v) {
            ("+", _) => R::S(v.into()),
            ("-", _) => R::E(v.into()),
            (":", _) => R::I(v.parse().unwrap()),
            (_, "-1") => R::Nil,
            ("$", _) => {
                let mut b = vec![0; v.parse::<usize>().unwrap() + 2];
                self.0.read_exact(&mut b).unwrap();
                b.truncate(b.len() - 2);
                R::S(b)
            }
            _ => R::A((0..v.parse().unwrap()).map(|_| self.reply()).collect()),
        }
    }

    /// The value as the server tells it.
    fn ask(&mut self, k: &[u8]) -> Value {
        let list = |r: R| r.a().into_iter().map(R::s).collect::<Vec<_>>();
        let t = String::from_utf8(self.cmd(&[&b"TYPE"[..], k]).s()).unwrap();
        norm(match &t[..] {
            "string" => Value::Str(self.cmd(&[&b"GET"[..], k]).s()),
            "list" => Value::List(list(self.cmd(&[&b"LRANGE"[..], k, b"0", b"-1"]))),
            "set" => Value::Set(list(self.cmd(&[&b"SMEMBERS"[..], k]))),
            "zset" => {
                let v = list(self.cmd(&[&b"ZRANGE"[..], k, b"0", b"-1", b"WITHSCORES"]));
                let score = |s: &[u8]| std::str::from_utf8(s).unwrap().parse().unwrap();
                Value::ZSet(v.chunks(2).map(|c| (c[0].clone(), score(&c[1]))).collect())
            }
            "hash" => {
                let v = list(self.cmd(&[&b"HGETALL"[..], k]));
                let n = (v.len() / 2).to_string();
                let mut q: Vec<&[u8]> = vec![b"HPEXPIRETIME", k, b"FIELDS", n.as_bytes()];
                q.extend(v.chunks(2).map(|c| &c[0][..]));
                let times = match self.cmd(&q) {
                    R::A(t) => t.into_iter().map(|t| u64::try_from(t.n()).ok()).collect(),
                    _ => vec![None; v.len() / 2],
                };
                Value::Hash(v.chunks(2).zip(times).map(|(c, t)| (c[0].clone(), c[1].clone(), t)).collect())
            }
            _ => {
                let x = self.cmd(&[&b"XINFO"[..], b"STREAM", k, b"FULL", b"COUNT", b"0"]);
                let entry = |e: R| {
                    let mut e = e.a().into_iter();
                    let (id, f) = (e.next().unwrap().id(), list(e.next().unwrap()));
                    (id, f.chunks(2).map(|c| (c[0].clone().into(), c[1].clone())).collect())
                };
                let group = |g: R| {
                    let names: Vec<Vec<u8>> = g.get(&["consumers"]).a().iter().map(|c| c.get(&["name"]).s()).collect();
                    let pending = |p: R| {
                        let p = p.a();
                        let owner = p[1].clone().s();
                        let consumer = names.iter().position(|n| *n == owner).map(|i| i as u32);
                        Pending {
                            id: p[0].clone().id(),
                            delivery_ms: p[2].clone().n() as u64,
                            count: p[3].clone().n() as u64,
                            consumer,
                        }
                    };
                    let consumer = |c: R| Consumer {
                        name: c.get(&["name"]).s(),
                        seen_ms: c.get(&["seen-time"]).n() as u64,
                        active_ms: u64::try_from(c.get(&["active-time"]).n()).ok(),
                    };
                    Group {
                        name: g.get(&["name"]).s(),
                        last_id: g.get(&["last-delivered-id"]).id(),
                        entries_read: Some(g.get(&["entries-read"])).filter(|r| *r != R::Nil).map(|r| r.n() as u64),
                        pending: g.get(&["pel", "pending"]).a().into_iter().map(pending).collect(),
                        consumers: g.get(&["consumers"]).a().into_iter().map(consumer).collect(),
                    }
                };
                Value::Stream(Box::new(Stream {
                    entries: x.get(&["entries"]).a().into_iter().map(entry).collect(),
                    last_id: x.get(&["last-generated-id"]).id(),
                    first_id: x.get(&["recorded-first-entry-id"]).id(),
                    max_deleted_id: x.get(&["max-deleted-entry-id"]).id(),
                    entries_added: x.get(&["entries-added"]).n() as u64,
                    groups: x.get(&["groups"]).a().into_iter().map(group).collect(),
                }))
            }
        })
    }
}

fn norm(mut v: Value) -> Value {
    match &mut v {
        Value::Set(s) => s.sort(),
        Value::Hash(h) => h.sort(),
        Value::ZSet(z) => z.sort_by(|a, b| a.0.cmp(&b.0)),
        _ => {}
    }
    v
}

#[derive(Default)]
struct Db {
    db: u32,
    keys: BTreeMap<(u32, Vec<u8>), (Value, Option<u64>)>,
    functions: Vec<Vec<u8>>,
}

impl Sink for Db {
    fn key(&mut self, k: Vec<u8>, v: Value, e: Option<u64>, _: Access) -> Result<(), Error> {
        self.keys.insert((self.db, k), (norm(v), e));
        Ok(())
    }
    fn select(&mut self, db: u32) -> Result<(), Error> {
        self.db = db;
        Ok(())
    }
    fn function(&mut self, code: &[u8]) -> Result<(), Error> {
        self.functions.push(code.to_vec());
        Ok(())
    }
}

/// Every key of the server equals what was read, and there are no others.
fn compare(c: &mut Client, d: &Db, what: &str) {
    for db in [0, 3] {
        c.ok(&format!("SELECT {db}"));
        assert_eq!(c.ok("DBSIZE").n() as usize, d.keys.keys().filter(|k| k.0 == db).count(), "{what}: keys of db {db}");
        for ((_, k), (v, e)) in d.keys.iter().filter(|(k, _)| k.0 == db) {
            let name = String::from_utf8_lossy(k);
            assert!(c.ask(k) == *v, "{what}: {name}\n{:.600}\n{:.600}", format!("{:?}", c.ask(k)), format!("{v:?}"));
            assert_eq!(u64::try_from(c.cmd(&[&b"PEXPIRETIME"[..], &k[..]]).n()).ok(), *e, "{what}: expiry of {name}");
        }
    }
    assert_eq!(c.ok("FUNCTION LIST").a().len(), d.functions.len(), "{what}: functions");
    c.ok("SELECT 0");
}

fn fill(c: &mut Client, name: &str, field_ttl: bool) {
    let at = 4_102_444_800_000u64;
    let words = |n: usize, f: &dyn Fn(usize) -> String| (0..n).map(f).collect::<Vec<_>>().join(" ");
    for (k, v) in [
        ("s1", "hello"),
        ("s2", "12"),
        ("s3", "-70000"),
        ("s4", "3000000000"),
        ("s5", "007"),
        ("s6", &"x".repeat(9000)),
    ] {
        c.ok(&format!("SET {k} {v}"));
    }
    let noise: Vec<u8> = (0..70_000u32).map(|i| (i.wrapping_mul(2_654_435_761) >> 13) as u8).collect();
    c.cmd(&[&b"SET"[..], b"binary", &noise]);
    c.ok("RPUSH l1 a 1 300 -5000 bb 99999999999");
    c.ok(&format!("RPUSH l2 {}", words(3000, &|i| format!("{i}-{}", "e".repeat(i % 90)))));
    c.cmd(&[&b"RPUSH"[..], b"l2", &noise, b"after"]);
    c.ok("SADD set1 1 2 -70000");
    c.ok(&format!("SADD set2 {}", words(1000, &|i| (i * i).to_string())));
    c.ok("SADD set3 a b 3");
    c.ok(&format!("SADD set4 {}", words(1000, &|i| format!("m{i}"))));
    c.ok("ZADD z1 1.5 a 2 b inf c -inf d 1e300 e 0.1 f 3e-9 g -7000 7");
    c.ok(&format!("ZADD z2 {}", words(500, &|i| format!("{} m{i}", i as f64 / 7.0))));
    c.ok("HSET h1 a 1 b xyz 5 -300");
    c.ok(&format!("HSET h2 {}", words(700, &|i| format!("f{i} {i}"))));
    c.ok(&format!("HSET h3 f {} g 1", "v".repeat(100)));
    if field_ttl {
        c.ok("HSET t1 a 1 b 2 c 3");
        c.ok(&format!("HSET t2 {}", words(700, &|i| format!("f{i} {i}"))));
        for (k, n) in [("t1", 2), ("t2", 90)] {
            for i in 0..n {
                let f = if n == 2 { ["c", "a"][i].to_string() } else { format!("f{}", i * 7) };
                c.ok(&format!("HPEXPIREAT {k} {} FIELDS 1 {f}", at + 1000 - i as u64));
            }
        }
    }
    for i in 0..250 {
        let more = if i % 50 == 49 { " extra 1 name x".to_string() } else { format!(" name {}", "n".repeat(i % 80)) };
        c.ok(&format!("XADD x1 {}-{} n {i}{more}", 1000 + i / 3, i + 1));
    }
    c.ok("XDEL x1 1000-1 1010-32 1010-33");
    c.ok("XGROUP CREATE x1 g1 0");
    c.ok("XGROUP CREATE x1 g2 $");
    c.ok("XREADGROUP GROUP g1 c1 COUNT 30 STREAMS x1 >");
    c.ok("XREADGROUP GROUP g1 c2 COUNT 5 STREAMS x1 >");
    c.ok("XGROUP CREATECONSUMER x1 g1 idle");
    c.ok("XACK x1 g1 1000-2");
    c.ok("XADD x2 5-5 a b");
    c.ok("XDEL x2 5-5");
    for k in ["s1", "l2", "set1", "z2", "h1", "x1"] {
        c.ok(&format!("PEXPIREAT {k} {}", at + k.len() as u64));
    }
    if name == "redis" {
        c.ok("XADD nack 1-1 f v");
        c.ok("XADD nack 1-2 f v");
        c.ok("XGROUP CREATE nack g 0");
        c.ok("XREADGROUP GROUP g c STREAMS nack >");
        c.ok("XNACK nack g FAIL IDS 1 1-1");
        c.ok("XADD idmp IDMP p1 i1 * f v");
        c.ok("CONFIG SET hash-max-template-entries 100 hash-min-template-entries 2");
        for i in 0..3 {
            c.ok(&format!("HSET tmpl{i} name n{i} size {i}"));
            c.ok(&format!("HSET big{i} name {} size {i}", "b".repeat(80)));
        }
    }
    let code = "#!lua name=lib1\nredis.register_function('f1', function(keys, args) return 1 end)";
    assert!(!matches!(c.cmd(&["FUNCTION", "LOAD", code]), R::E(_)));
    c.ok("SELECT 3");
    c.ok("SET other db");
    c.ok("SELECT 0");
}

fn main() {
    let a: Vec<String> = std::env::args().collect();
    let (name, dir) = (&a[1][..], &a[3]);
    let addr = format!("127.0.0.1:{}", a[2]);
    let stream = (0..100).find_map(|_| {
        std::thread::sleep(std::time::Duration::from_millis(50));
        TcpStream::connect(&addr).ok()
    });
    let mut c = Client(BufReader::new(stream.expect("server does not start")));
    let target = match name {
        "redis" => Target::Redis,
        "valkey" => Target::Valkey,
        _ => Target::Common,
    };
    fill(&mut c, name, target != Target::Common);
    c.ok("SAVE");
    let path = format!("{dir}/dump.rdb");
    let file = std::fs::read(&path).unwrap();
    let mut d = Db::default();
    assert_eq!(read(&mut &file[..], &mut d, true).unwrap(), file.len() as u64);
    compare(&mut c, &d, "saved by the server");
    println!(
        "{name}: read its file ({}, {} bytes, {} keys)",
        String::from_utf8_lossy(&file[..9]),
        file.len(),
        d.keys.len()
    );

    // An entry without owner has no form in version 11.
    let writable = |v: &Value| !matches!(v, Value::Stream(s) if s.groups.iter().any(|g| g.pending.iter().any(|p| p.consumer.is_none())));
    let mut n = 0;
    for ((_, k), (v, _)) in d.keys.iter().filter(|(k, _)| k.0 == 0) {
        let name = String::from_utf8_lossy(k);
        assert!(norm(restore(&c.cmd(&[&b"DUMP"[..], &k[..]]).s()).unwrap()) == *v, "DUMP of {name}");
        for compress in [false, true].into_iter().filter(|_| writable(v)) {
            let p = v.with_ref(|v| dump(v, Options { target, compress })).unwrap();
            let r = c.cmd(&[&b"RESTORE"[..], b"copy", b"0", &p[..], b"REPLACE"]);
            assert_eq!(r, R::S(b"OK".to_vec()), "RESTORE of {name}");
            assert!(c.ask(b"copy") == *v, "{name} after RESTORE");
            n += 1;
        }
    }
    println!("{name}: DUMP read, {n} payloads accepted by RESTORE");

    let has_ttl = |v: &Value| matches!(v, Value::Hash(h) if h.iter().any(|f| f.2.is_some()));
    for (target, compress) in [(Target::Common, false), (Target::Common, true), (target, true)] {
        d.keys.retain(|_, (v, _)| writable(v));
        let mut w = Writer::new(Options { target, compress });
        w.aux(b"redis-ver", b"7.2.4");
        d.functions.iter().for_each(|f| w.function(f));
        let mut part = Db { functions: d.functions.clone(), ..Db::default() };
        for db in [0, 3] {
            w.select(db);
            w.resize(10, 1);
            for ((i, k), (v, e)) in
                d.keys.iter().filter(|(k, v)| k.0 == db && (target != Target::Common || !has_ttl(&v.0)))
            {
                v.with_ref(|v| w.key(k, v, *e, Access::Unknown)).unwrap();
                part.keys.insert((*i, k.clone()), (v.clone(), *e));
            }
        }
        w.end();
        std::fs::write(&path, w.bytes()).unwrap();
        c.ok("DEBUG RELOAD NOSAVE");
        compare(&mut c, &part, "written here");
        println!(
            "{name}: loaded {} with LZF {compress}, {} keys",
            String::from_utf8_lossy(&w.bytes()[..9]),
            part.keys.len()
        );
    }
}
