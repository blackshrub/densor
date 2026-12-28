//! Round trips, old formats and damaged input. The allocator here records the largest request.
use densor_rdb::*;
use std::alloc::{GlobalAlloc, Layout, System};
use std::cell::Cell;
use std::io::{BufReader, Cursor};

struct Watch;
thread_local!(static MAX: Cell<usize> = const { Cell::new(0) });
unsafe impl GlobalAlloc for Watch {
    unsafe fn alloc(&self, l: Layout) -> *mut u8 {
        let _ = MAX.try_with(|m| m.set(m.get().max(l.size())));
        unsafe { System.alloc(l) }
    }
    unsafe fn dealloc(&self, p: *mut u8, l: Layout) {
        unsafe { System.dealloc(p, l) }
    }
}
#[global_allocator]
static A: Watch = Watch;

struct Rng(u64);
impl Rng {
    fn n(&mut self, n: usize) -> usize {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        (self.0 >> 11) as usize % n.max(1)
    }
    fn s(&mut self, max: usize) -> Vec<u8> {
        match self.n(4) {
            0 => ((self.n(1 << 40) as i64 - (1 << 39)) >> self.n(40)).to_string().into_bytes(),
            1 => vec![b'a' + self.n(26) as u8; self.n(max)],
            _ => (0..self.n(max)).map(|_| self.n(256) as u8).collect(),
        }
    }
    fn set(&mut self, n: usize, max: usize) -> Vec<Vec<u8>> {
        let mut v: Vec<_> = (0..n).map(|_| self.s(max)).collect();
        v.sort();
        v.dedup();
        v
    }
    fn value(&mut self, kind: usize, ttl: bool) -> Value {
        let n = 1 + [3, 20, 200, 900][self.n(4)] * (1 + self.n(3)) / 2;
        let max = [8, 60, 90, 9000][if n > 100 { self.n(3) } else { self.n(4) }];
        match kind {
            0 => Value::Str(self.s(max * 3)),
            1 => Value::List((0..n).map(|_| self.s(max)).collect()),
            2 => Value::Set(self.set(n, max)),
            3 => Value::Set((0..n as i64).map(|i| (i * i * i * 7 - 5000).to_string().into_bytes()).collect()),
            4 => {
                let sp = [0.0, -1.5, 1e300, 3e-9, f64::INFINITY, f64::NEG_INFINITY, 0.1, 1e18];
                Value::ZSet(self.set(n, max).into_iter().map(|m| (m, sp[self.n(8)] * (1 + self.n(3)) as f64)).collect())
            }
            5 => {
                let at = |r: &mut Rng| (ttl && r.n(3) == 0).then(|| 1 + r.n(1 << 42) as u64);
                Value::Hash(self.set(n, max).into_iter().map(|f| (f, self.s(max), at(self))).collect())
            }
            _ => {
                let mut st = Stream::default();
                for i in 0..n as u64 {
                    let k = 1 + self.n(3) * (i as usize % 7 / 6);
                    let id = StreamId { ms: 5 + i / 3, seq: if i % 3 == 0 { 9 } else { 10 + i } };
                    st.entries.push((id, (0..k).map(|j| (format!("f{j}").into_bytes().into(), self.s(max))).collect()));
                }
                st.entries_added = n as u64 + 4;
                st.first_id = st.entries[0].0;
                st.last_id = st.entries[n - 1].0;
                st.max_deleted_id = StreamId { ms: 1, seq: 2 };
                let pend =
                    |i: usize| Pending { id: st.entries[i].0, delivery_ms: 77, count: 2, consumer: Some(i as u32 % 2) };
                let cons = |s: &str, a| Consumer { name: s.into(), seen_ms: 1 << 41, active_ms: a };
                st.groups = vec![
                    Group {
                        name: b"g".to_vec(),
                        last_id: st.last_id,
                        entries_read: Some(3),
                        pending: (0..n / 2).map(pend).collect(),
                        consumers: vec![cons("a", Some(5)), cons("b", None)],
                    },
                    Group { name: b"h".to_vec(), ..Group::default() },
                ];
                Value::Stream(Box::new(st))
            }
        }
    }
}

/// Order carries no meaning in sets, hashes and sorted sets.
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
struct Got(Vec<(Vec<u8>, Value, Option<u64>, Access)>, Vec<String>);
impl Sink for Got {
    fn key(&mut self, k: Vec<u8>, v: Value, e: Option<u64>, a: Access) -> Result<(), Error> {
        self.0.push((k, norm(v), e, a));
        Ok(())
    }
    fn select(&mut self, db: u32) -> Result<(), Error> {
        self.1.push(format!("db{db}"));
        Ok(())
    }
    fn function(&mut self, c: &[u8]) -> Result<(), Error> {
        self.1.push(String::from_utf8_lossy(c).into());
        Ok(())
    }
    fn left_out(&mut self, module: &str) {
        self.1.push(format!("without {module}"));
    }
}

/// A server with modules writes what they keep beside the keys, and that must not stop the keys. A value of a module
/// is refused, because without it a key would be missing.
#[test]
fn modules() {
    // The number of a module type holds its name in 54 bits, here "scdtype00" and "ReJSON-RL" as Redis 8 writes them.
    let number = |name: &str| {
        const SET: &str = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_";
        let id = name.chars().fold(0, |n, c| n << 6 | SET.find(c).unwrap() as u64) << 10 | 1;
        [&[0x81][..], &id.to_be_bytes()].concat()
    };
    let beside = [&[247][..], &number("scdtype00"), &[2, 1, 2, 7, 0]].concat();
    let document = [&b"\x07\x03doc"[..], &number("ReJSON-RL"), b"\x05\x07{\"a\":1}\x00"].concat();
    let file = |parts: &[&[u8]]| [b"REDIS0011", &parts.concat()[..], &[255], &[0; 8]].concat();
    let mut got = Got::default();
    read(&mut &file(&[&beside, b"\xfe\x00\x00\x01k\x01v"])[..], &mut got, true).unwrap();
    assert_eq!((got.0.len(), &got.1[..]), (1, &["without scdtype00".into(), "db0".to_string()][..]));
    let refused = read(&mut &file(&[b"\xfe\x00", &document])[..], &mut Got::default(), true).unwrap_err();
    assert_eq!(refused.to_string(), "not supported in RDB data: module type ReJSON-RL");
    // The same with pieces, wherever the input buffer ends. The keys before the refused value come all the same.
    let key = &b"\x00\x01k\x01v"[..];
    let whole = file(&[b"\xfe\x00", key, &beside, key]);
    let bad = file(&[b"\xfe\x00", key, &beside, key, &document, key]);
    for size in 1..100 {
        let (end, got) = flat(&whole, size, true, true);
        assert_eq!(
            (end, got.keys.len(), got.other),
            (Ok(whole.len() as u64), 2, vec![b"scdtype00".to_vec()]),
            "{size}"
        );
        assert!(!got.sizes.is_empty());
        let (end, got) = flat(&bad, size, true, true);
        assert_eq!((end, got.keys.len()), (Err(refused.to_string()), 2), "{size}");
    }
}

/// What is left of a value in a file of an older version.
fn aged(v: Value, target: Target) -> Value {
    let Value::Stream(mut s) = v else { return norm(v) };
    if target.version() < 11 {
        s.groups.iter_mut().flat_map(|g| &mut g.consumers).for_each(|c| c.active_ms = Some(c.seen_ms));
    }
    if target.version() < 10 {
        s.first_id = s.entries.first().map_or(StreamId::default(), |e| e.0);
        s.max_deleted_id = StreamId::default();
        s.entries_added = s.entries.len() as u64;
        // A group that has read everything has read as many as there are.
        let (last, first, all) = (s.last_id, s.first_id, s.entries_added);
        for g in &mut s.groups {
            g.entries_read = match () {
                () if g.last_id == last => Some(all),
                () if g.last_id < first => Some(0),
                () if g.last_id == first => Some(1),
                () => None,
            };
        }
    }
    norm(Value::Stream(s))
}

#[test]
fn round_trips() {
    let mut r = Rng(42);
    for target in [Target::Redis5, Target::Redis70, Target::Common, Target::Redis, Target::Valkey] {
        for compress in [false, true] {
            let opt = Options { target, compress };
            let (mut w, mut part, mut want) = (Writer::new(opt), Writer::fragment(opt), vec![]);
            w.aux(b"k", b"v");
            w.select(300);
            w.resize(70000, 1);
            w.function(b"code");
            let mut file = vec![];
            for i in 0..210 {
                let v = r.value(i % 7, matches!(target, Target::Redis | Target::Valkey));
                let back = restore(&v.with_ref(|v| dump(v, opt)).unwrap()).unwrap();
                assert_eq!(norm(back), aged(v.clone(), target), "{i}");
                let e = (i % 3 == 0).then_some(i as u64 + (1 << 40));
                let a = [Access::Unknown, Access::Freq(9), Access::IdleSecs(500)][i % 3];
                let k = format!("key{i}").into_bytes();
                match i % 2 {
                    0 => v.with_ref(|v| w.key(&k, v, e, a)).unwrap(),
                    _ => w.key_encoded(&k, &v.with_ref(|v| encode(v, opt)).unwrap(), e, a).unwrap(),
                }
                want.push((k, aged(v, target), e, a));
                if i % 40 == 0 {
                    file.extend_from_slice(w.bytes());
                    w.clear();
                }
            }
            part.key(b"part", ValueRef::Str(b"1"), None, Access::Unknown).unwrap();
            want.push((b"part".to_vec(), Value::Str(b"1".to_vec()), None, Access::Unknown));
            file.extend_from_slice(w.bytes());
            w.clear();
            w.pass(part.bytes().len() as u64, crc64(0, part.bytes()));
            file.extend_from_slice(part.bytes());
            w.end();
            file.extend_from_slice(w.bytes());
            assert_eq!(w.total(), file.len() as u64);
            let size = file.len() as u64;
            file.extend_from_slice(b"*1\r\n");
            for cap in [1, 7, 100, 4096, 1 << 20] {
                let (mut got, mut input) = (Got::default(), BufReader::with_capacity(cap, Cursor::new(&file)));
                assert_eq!(read(&mut input, &mut got, true).unwrap(), size);
                assert_eq!(got.1, if target == Target::Redis5 { &["db300"][..] } else { &["db300", "code"] });
                assert!(got.0 == want);
                let mut rest = vec![];
                std::io::Read::read_to_end(&mut input, &mut rest).unwrap();
                assert_eq!(rest, b"*1\r\n");
            }
            file[size as usize / 2] ^= 4;
            assert!(read(&mut &file[..], &mut Got::default(), true).is_err());
        }
    }
}

fn payload(body: &[u8], version: u16) -> Vec<u8> {
    let mut p = body.to_vec();
    p.extend_from_slice(&version.to_le_bytes());
    let c = crc64(0, &p);
    p.extend_from_slice(&c.to_le_bytes());
    p
}

fn hash(v: &[(&str, &str, Option<u64>)]) -> Value {
    Value::Hash(v.iter().map(|(a, b, t)| (a.as_bytes().to_vec(), b.as_bytes().to_vec(), *t)).collect())
}

#[test]
fn other_forms() {
    let list = |v: &[&str]| v.iter().map(|s| s.as_bytes().to_vec()).collect::<Vec<_>>();
    let ok = |b: &[u8], v: u16| restore(&payload(b, v)).unwrap();
    // ziplist with "a", 1, 300, "b" as a string of 23 bytes
    let zl = b"\x17\x17\0\0\0\x13\0\0\0\x04\0\0\x01a\x03\xf2\x02\xc0\x2c\x01\x04\x01b\xff";
    assert_eq!(ok(&[&[10], &zl[..]].concat(), 6), Value::List(list(&["a", "1", "300", "b"])));
    assert_eq!(ok(&[&[14, 1], &zl[..]].concat(), 9), Value::List(list(&["a", "1", "300", "b"])));
    assert_eq!(ok(&[&[13], &zl[..]].concat(), 9), hash(&[("a", "1", None), ("300", "b", None)]));
    assert!(restore(&payload(&[&[12], &zl[..]].concat(), 9)).is_err());
    // What KeyDB 6.3.4 answers to DUMP: a field of its own behind the value.
    let keydb = b"\x00\x05hello\xfa\x0bmvcc-tstamp\x1418446744073709551615\x09\x00Ld\xe0\x8d\x93I\x1c!";
    assert_eq!(restore(keydb).unwrap(), Value::Str(b"hello".to_vec()));
    assert!(restore(&payload(b"\x00\x05hello\xfa\x0bmvcc-tstamp", 9)).is_err());
    assert_eq!(
        ok(
            b"\x09\x0b\x02\x01a\x01\0b\x01c\x01\x01dx\xff"
                .as_slice()
                .split_at(1)
                .0
                .iter()
                .copied()
                .chain(*b"\x0d\x02\x01a\x01\0b\x01c\x01\x01dx\xff")
                .collect::<Vec<_>>()
                .as_slice(),
            2
        ),
        hash(&[("a", "b", None), ("c", "d", None)])
    );
    assert_eq!(ok(b"\x01\x02\x01a\xc0\xff", 1), Value::List(list(&["a", "-1"])));
    assert_eq!(
        ok(b"\x03\x02\x01a\x031.5\x01b\xff", 1),
        Value::ZSet(vec![(b"a".to_vec(), 1.5), (b"b".to_vec(), f64::NEG_INFINITY)])
    );
    // Written by Redis 8.12: field expiry in both forms, shared field names, a stream with a nacked entry.
    let t = 4_102_444_800_000;
    let abc = hash(&[("a", "1", Some(t)), ("c", "3", Some(t + 500)), ("b", "2", None)]);
    assert_eq!(ok(b"\x19\0\xd8\xc3,\xbb\x03\0\0,,\0\0\0\x09\0\x81a\x02\x01\x01\xf4\0\xd8\xc3,\xbb\x03\0\0\x09\x81c\x02\x03\x01\xf4\xf4\xd9\xc3,\xbb\x03\0\0\x09\x81b\x02\x02\x01\0\x01\xff", 17), abc);
    assert_eq!(
        ok(b"\x18\0\xd8\xc3,\xbb\x03\0\0\x02\x01\x01a\xc0\x01\0\x01b\x01x", 17),
        hash(&[("a", "1", Some(t)), ("b", "x", None)])
    );
    let hex =
        |s: &str| (0..s.len() / 2).map(|i| u8::from_str_radix(&s[2 * i..2 * i + 2], 16).unwrap()).collect::<Vec<_>>();
    assert_eq!(
        ok(&hex("1d0013130000000300826661038266620382666303ff141400000004000001000182783003f270110104ff"), 17),
        hash(&[("fa", "0", None), ("fb", "x0", None), ("fc", "70000", None)])
    );
    let mut got = Got::default();
    let file = hex("524544495330303137f20102026661026662fe001e0241300d0d0000000300010105010601ffff0000000000000000");
    assert_eq!(read(&mut &file[..], &mut got, true).unwrap(), file.len() as u64);
    assert_eq!(got.0[0].1, hash(&[("fa", "5", None), ("fb", "6", None)]));
    let (one, two, at) = ("0000000000000001", "0000000000000002", "83b03db2a2010000");
    let node = "28280000000f00020100010101816602000102010001000181760204010201000101018176020401ff";
    let fixed = hex(&format!(
        "1b0110{one}{one}{node}020102010100000201016701020202{one}{one}{0}01{one}{two}{at}0101026331{at}{at}01{one}{two}01{one}{one}40644064000000",
        "0".repeat(16)
    ));
    if let Ok(Value::Stream(s)) = restore(&payload(&fixed, 17)) {
        assert_eq!(s.groups[0].pending.iter().map(|p| p.consumer).collect::<Vec<_>>(), [None, Some(0)]);
    } else {
        panic!("nacked stream: {:?}", restore(&payload(&fixed, 17)));
    }
    // The same stream as Redis 5 (type 15) and 7.0 (type 19) stored it: fewer counters, no active time.
    let tail = format!("{one}{two}{at}0101026331{at}01{one}{two}");
    for (t, counters, read) in [("0f", "", ""), ("13", "0101000002", "02")] {
        let old = ok(&hex(&format!("{t}0110{one}{one}{node}020102{counters}0101670102{read}01{tail}")), 9);
        let Value::Stream(s) = old else { panic!("no stream") };
        assert_eq!(
            (s.first_id, s.last_id, s.entries_added),
            (StreamId { ms: 1, seq: 1 }, StreamId { ms: 1, seq: 2 }, 2)
        );
        let g = &s.groups[0];
        assert_eq!((g.entries_read, g.pending[0].consumer), (Some(2), Some(0)));
        assert_eq!(g.consumers[0].active_ms, Some(g.consumers[0].seen_ms));
    }
    let err = |b: &[u8], v: u16| restore(&payload(b, v)).unwrap_err().to_string();
    let set = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_";
    let id = b"ReJSON-RL".iter().fold(0u64, |id, c| id << 6 | set.iter().position(|s| s == c).unwrap() as u64) << 10;
    assert!(err(&[&[7, 0x81], &id.to_be_bytes()[..]].concat(), 11).ends_with("module type ReJSON-RL"));
    assert!(err(b"\x17\x01", 81).contains("path hash"));
    for b in [
        &b"\x02\x02\x01a\x01a"[..],
        b"\x02\0",
        b"\x04\x02\x01a\x01b\x01a\x01b",
        b"\x14\x07\x07\0\0\0\0\0\xff",
        b"\0\xc3\x04\x81\0\0\x7f\xff\xff\xff\xff\xff",
        b"\x01\x81\0\0\x7f\xff\xff\xff\xff\xff",
    ] {
        assert!(restore(&payload(b, 11)).is_err(), "{b:?}");
    }
    assert!(hash(&[("a", "1", Some(5))]).with_ref(|v| dump(v, Options::default())).is_err());
    let mut w = Writer::new(Options::default());
    assert!(w.key(b"k", ValueRef::List(2, &|f| f(b"x")), None, Access::Unknown).is_err());
    assert_eq!(w.total(), 9);
}

#[test]
fn damaged_input() {
    let mut r = Rng(7);
    let opts = [(Target::Redis, false), (Target::Valkey, true), (Target::Common, false)]
        .map(|(target, compress)| Options { target, compress });
    let mut seeds = vec![];
    while seeds.len() < 400 {
        let opt = opts[seeds.len() % 3];
        let v = r.value(seeds.len() % 7, opt.target != Target::Common);
        let d = v.with_ref(|v| dump(v, opt)).unwrap();
        if d.len() < 6000 {
            seeds.push(d);
        } else {
            r.n(2);
        }
    }
    let (mut accepted, rounds) = (0, 400_000);
    for i in 0..rounds {
        let d = &seeds[i % seeds.len()];
        let (mut b, ver) = (d[..d.len() - 10].to_vec(), u16::from_le_bytes([d[d.len() - 10], d[d.len() - 9]]));
        for _ in 0..1 + r.n(3) {
            let (at, k) = (r.n(b.len()), r.n(8));
            match k {
                0 => b[at] = [0, 0xff, 0x7f, 0x80, 0x81, 0xc3, 0xfe, 0xf0][r.n(8)],
                1 => b[at] ^= 1 << r.n(8),
                2 => b[at] = b[at].wrapping_add(1),
                3 if b.len() > 2 => b.truncate(at.max(1)),
                4 => drop(b.splice(at..at, [r.n(256) as u8])),
                5 if b.len() > 2 => drop(b.remove(at)),
                6 => b[0] = r.n(34) as u8,
                _ => b[at] = r.n(256) as u8,
            }
        }
        let p = payload(&b, ver);
        MAX.set(0);
        if let Ok(v) = restore(&p) {
            accepted += 1;
            // A server must be able to save again whatever a client restored, apart from the documented case.
            let owned = |s: &Stream| s.groups.iter().all(|g| g.pending.iter().all(|p| p.consumer.is_some()));
            if !matches!(&v, Value::Stream(s) if !owned(s)) {
                let again = restore(&v.with_ref(|v| dump(v, opts[1])).unwrap()).unwrap();
                assert!(norm(again) == norm(v));
            }
            MAX.set(0);
        }
        assert!(MAX.get() <= 100 * p.len() + 4096, "{} bytes for a payload of {}: {:?}", MAX.get(), p.len(), &p[..20]);
        let file =
            [if ver >= 80 { &b"VALKEY080"[..] } else { b"REDIS0012" }, &b[..1], b"\x01k", &b[1..], &[255; 9]].concat();
        let _ = read(&mut BufReader::with_capacity(1 + r.n(300), &file[..]), &mut Got::default(), r.n(2) == 0);
    }
    println!("{accepted} of {rounds} damaged payloads were still valid");
    assert!(accepted > 100 && accepted < rounds);
}

// ---- pieces

/// Keys with their database, and what else a file says.
#[derive(Default)]
struct Flat {
    /// Take pieces, and keep their sizes.
    cut: bool,
    sizes: Vec<usize>,
    db: u32,
    keys: Vec<(u32, Vec<u8>, Value, Option<u64>, Access)>,
    other: Vec<Vec<u8>>,
}
impl Sink for Flat {
    fn wants_pieces(&self) -> bool {
        self.cut
    }
    fn piece(&mut self, p: densor_rdb::Piece) -> Result<(), Error> {
        self.sizes.push(p.size());
        p.read(self)
    }
    fn key(&mut self, k: Vec<u8>, v: Value, e: Option<u64>, a: Access) -> Result<(), Error> {
        self.keys.push((self.db, k, norm(v), e, a));
        Ok(())
    }
    fn select(&mut self, db: u32) -> Result<(), Error> {
        self.db = db;
        Ok(())
    }
    fn left_out(&mut self, module: &str) {
        self.other.push(module.into());
    }
    fn function(&mut self, c: &[u8]) -> Result<(), Error> {
        self.other.push(c.to_vec());
        Ok(())
    }
    fn aux(&mut self, k: &[u8], v: &[u8]) -> Result<(), Error> {
        self.other.push([k, v].concat());
        Ok(())
    }
}

fn string(b: &[u8]) -> Vec<u8> {
    let n = b.len();
    let mut s = match n {
        0..=63 => vec![n as u8],
        64..=16383 => vec![0x40 | (n >> 8) as u8, n as u8],
        _ => [&[0x80][..], &(n as u32).to_be_bytes()].concat(),
    };
    s.extend_from_slice(b);
    s
}

/// The records of a file with keys of all kinds in several databases. Values longer than `most` are left out.
fn records(r: &mut Rng, opt: Options, n: usize, most: usize) -> (Vec<u8>, Vec<Vec<u8>>) {
    const LIST: &[u8] = &[17, 0, 0, 0, 13, 0, 0, 0, 2, 0, 0, 1, b'a', 3, 1, b'5', 255];
    let old: [(u8, Vec<u8>); 11] = [
        (1, [vec![2], string(b"x"), string(b"x")].concat()),
        (2, [vec![2], string(b"x"), vec![0xc1, 1, 2]].concat()),
        (
            3,
            [vec![3], string(b"x"), vec![3], b"1.5".to_vec(), string(b"y"), vec![254], string(b"z"), vec![255]]
                .concat(),
        ),
        (4, [vec![1], string(b"f"), string(&[b'v'; 100])].concat()),
        (5, [vec![1], string(b"m"), 2.5f64.to_le_bytes().to_vec()].concat()),
        (9, string(&[1, 1, b'k', 1, 0, b'v', 255])),
        (10, string(LIST)),
        (11, string(&[2, 0, 0, 0, 1, 0, 0, 0, 7, 0])),
        (12, string(LIST)),
        (13, string(LIST)),
        (14, [vec![2], string(LIST), string(LIST)].concat()),
    ];
    let mut out = vec![[vec![250], string(b"redis-ver"), string(b"7.2.0")].concat(), vec![254, 0], vec![251, 60, 9]];
    let mut version = 0;
    for i in 0..n {
        match i % 40 {
            13 => out.push(vec![254, (i % 16) as u8]),
            21 => out.push([vec![245], string(format!("code{i}").as_bytes())].concat()),
            33 => out.push(vec![244, 5, 1, 0]),
            _ => {}
        }
        let mut b = match i % 7 {
            1 => [vec![252], (i as i64 + (1 << 40)).to_le_bytes().to_vec()].concat(),
            2 => [vec![253], 2_000_000_000i32.to_le_bytes().to_vec()].concat(),
            3 => vec![249, 77],
            4 => vec![248, 0x41, 2],
            5 => [vec![252], (-1i64).to_le_bytes().to_vec(), vec![249, 3]].concat(),
            _ => vec![],
        };
        let d = r.value(i % 9 % 7, opt.target != Target::Common).with_ref(|v| dump(v, opt)).unwrap();
        // A value says the first version that knows its type.
        version = version.max(u16::from_le_bytes([d[d.len() - 10], d[d.len() - 9]]));
        let (t, body) = match i % 3 {
            0 => (old[i / 3 % 11].0, &old[i / 3 % 11].1[..]),
            _ if d.len() > most => continue,
            _ => (d[0], &d[1..d.len() - 10]),
        };
        b.push(t);
        b.extend(string(format!("key{i}").as_bytes()));
        b.extend_from_slice(body);
        out.push(b);
    }
    let head = if version >= 80 { format!("VALKEY{version:03}") } else { format!("REDIS{version:04}") };
    (head.into_bytes(), out)
}

fn file(head: &[u8], records: &[Vec<u8>]) -> Vec<u8> {
    let mut b = [head, &records.concat(), &[255]].concat();
    b.extend(densor_rdb::crc64(0, &b).to_le_bytes());
    b
}

/// Reads through an input buffer of `size` bytes.
fn flat(b: &[u8], size: usize, cut: bool, check: bool) -> (Result<u64, String>, Flat) {
    let mut f = Flat { cut, ..Flat::default() };
    let r = read(&mut std::io::BufReader::with_capacity(size, b), &mut f, check);
    (r.map_err(|e| e.to_string()), f)
}

const KINDS: [(Target, bool); 3] = [(Target::Redis, false), (Target::Valkey, true), (Target::Common, false)];

#[test]
fn pieces_hold_the_same() {
    let mut r = Rng(11);
    for (target, compress) in KINDS {
        let (head, mut all) = records(&mut r, Options { target, compress }, 900, usize::MAX);
        // Longer than a piece, longer than the input buffer, and too long for a piece.
        for (i, n) in [300_000, 3_000_000, 17 << 20].into_iter().enumerate() {
            let name = string(format!("long{i}").as_bytes());
            let when = (1i64 << 41).to_le_bytes();
            all.insert(100 + i, [&[252][..], &when, &[249, 8, 0], &name, &string(&vec![b'a' + i as u8; n])].concat());
            let rows = (0..n / 100).flat_map(|k| string(format!("{k:099}").as_bytes()));
            let count = ((n / 100) as u32).to_be_bytes();
            let name = string(format!("rows{i}").as_bytes());
            all.push([&[2][..], &name, &[0x80], &count, &rows.collect::<Vec<u8>>()].concat());
        }
        let b = file(&head, &all);
        let (end, mut want) = flat(&b, 1 << 20, false, true);
        assert_eq!(end, Ok(b.len() as u64));
        assert!(want.keys.len() > 600 && want.sizes.is_empty());
        want.keys.sort_by(|a, b| a.1.cmp(&b.1));
        for size in [13, 4096, 1 << 20] {
            let (end, mut got) = flat(&b, size, true, true);
            assert_eq!(end, Ok(b.len() as u64));
            assert!(got.sizes.len() > 20 && got.sizes.iter().all(|n| *n < 20 << 20), "{:?}", got.sizes);
            got.keys.sort_by(|a, b| a.1.cmp(&b.1));
            assert!(got.keys == want.keys, "input buffer of {size}");
            assert_eq!(got.other, want.other);
        }
    }
}

#[test]
fn damaged_pieces_give_the_same_error() {
    let mut r = Rng(12);
    let files = KINDS.map(|(target, compress)| {
        let (head, all) = records(&mut r, Options { target, compress }, 150, 200);
        file(&head, &all)
    });
    let (mut bad, mut good) = (0, 0);
    for i in 0..12_000 {
        let mut b = files[i % 3].clone();
        for _ in 0..1 + r.n(3) {
            let at = 9 + r.n(b.len() - 9);
            match r.n(5) {
                0 => b[at] = [0, 0xff, 0x7f, 0x80, 0x81, 0xc3, 0xfe, 0xfc][r.n(8)],
                1 => b[at] ^= 1 << r.n(8),
                2 => b[at] = b[at].wrapping_add(1),
                3 => b.truncate(at + 1),
                _ => drop(b.splice(at..at, [r.n(256) as u8])),
            }
        }
        let (check, size) = (i % 4 == 0, [16, 700, 1 << 20][r.n(3)]);
        let ((want, mut a), (got, mut b)) = (flat(&b, size, false, check), flat(&b, size, true, check));
        assert_eq!(got, want, "{i}");
        if want.is_err() {
            bad += 1;
            continue;
        }
        good += 1;
        for f in [&mut a, &mut b] {
            f.keys.sort_by_cached_key(|k| format!("{k:?}"));
        }
        assert!(a.keys == b.keys && a.other == b.other, "{i}");
    }
    assert!(bad > 1000 && good > 1000, "{bad} {good}");
}
