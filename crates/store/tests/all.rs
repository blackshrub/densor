//! The whole store: against a model, with many threads at once, and with the background pass and snapshots running.
use densor_store::bytes::{Item, Rng};
use densor_store::db::{Local, Store};
use densor_store::epoch::{self, Pause};
use densor_store::gather::{self, Pass};
use densor_store::list::List;
use densor_store::map::{Hash, Set};
use densor_store::record::{Kind, Rec};
use densor_store::tidy::Gone;
use densor_store::value::{Text, Value, View};
use densor_store::zset::ZSet;
use std::alloc::{Layout, alloc};
use std::collections::{BTreeMap, HashMap};
use std::ptr::NonNull;
use std::sync::Mutex;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering::*};
use std::time::{Duration, Instant};

mod common;
use common::{locked, now};

/// Moves some pieces of large values, over and over again. Here the allocator always knows a better place.
fn gather(s: &Store, l: &mut Local, p: &mut Pass) {
    let anywhere = |_: *const u8, n: usize| {
        // SAFETY: the size is not zero.
        NonNull::new(unsafe { alloc(Layout::from_size_align(n, 8).unwrap()) })
    };
    let _ = gather::BETTER.set(anywhere);
    if !s.gather(l, p) {
        *p = Pass::default();
    }
}

#[derive(Clone, Debug, PartialEq)]
enum Model {
    Str(Vec<u8>),
    List(Vec<Vec<u8>>),
    Set(BTreeMap<Vec<u8>, ()>),
    Hash(BTreeMap<Vec<u8>, Vec<u8>>),
    ZSet(BTreeMap<Vec<u8>, f64>),
}
fn model(v: View) -> Model {
    match v {
        View::Str(b) => Model::Str(b.to_vec()),
        View::List(x) => {
            let mut o = vec![];
            x.range(0, usize::MAX, |i| {
                o.push(i.to_vec());
                true
            });
            Model::List(o)
        }
        View::Set(x) => {
            let mut o = BTreeMap::new();
            x.each(|e| o.insert(e.key.to_vec(), ()).is_none());
            Model::Set(o)
        }
        View::Hash(x) => {
            let mut o = BTreeMap::new();
            x.each(|e| o.insert(e.key.to_vec(), e.val.to_vec()).is_none());
            Model::Hash(o)
        }
        View::ZSet(x) => {
            let mut o = BTreeMap::new();
            x.range(0, usize::MAX, |i, s| o.insert(i.to_vec(), s).is_none());
            Model::ZSet(o)
        }
        View::Stream(_) => unreachable!(),
    }
}
type World = HashMap<Vec<u8>, (Model, u64)>;
fn read_all(s: &Store, me: usize, n: usize) -> World {
    let mut o = World::new();
    s.epochs.enter(me);
    if let Some(db) = s.db_if(n) {
        db.each(s, 0..db.segments().len(), |r| {
            let mut k = vec![];
            r.put_key(&mut k);
            let v = if r.has(32) {
                std::mem::ManuallyDrop::new(unsafe { Value::large(r.kind(), r.heap()) }).with(model)
            } else {
                model(r.small(&mut vec![]))
            };
            assert!(o.insert(k, (v, r.exp)).is_none(), "a key came twice");
        });
    }
    s.epochs.leave(me);
    o
}
fn word(r: &mut Rng) -> Vec<u8> {
    let n = [1, 3, 8, 20, 60, 300][r.below(6) as usize];
    (0..n)
        .flat_map(|_| [&b"alpha"[..], b"beta", b"17", b"x", b"{\"id\":"][r.below(5) as usize].to_vec())
        .take(n)
        .collect()
}

fn against_model(seed: u64, steps: usize) {
    let s = Store::new(2, 4, 1 << 30, seed % 2 == 1);
    let (mut l, mut r) = (s.local(0), Rng::new(seed));
    let mut worlds: Vec<World> = vec![World::new(), World::new()];
    let (base, mut snap, mut pass) = (now(), None, Pass::default());
    for step in 0..steps {
        let n = r.below(2) as usize;
        let key = match r.below(3) {
            0 => format!("user:{:06}", r.below(400)).into_bytes(),
            1 => format!("k{}", r.below(300)).into_bytes(),
            _ => format!("doc:{:08x}-aaaa-bbbb-cccc-{:012x}", r.below(200), 7).into_bytes(),
        };
        let w = &mut worlds[n];
        let old = w.get(&key).cloned();
        let (a, b) = (word(&mut r), word(&mut r));
        let count = [1, 2, 30, 200][r.below(4) as usize];
        locked(&s, &mut l, n, &key, |db, l, k| match r.below(12) {
            0 | 1 => {
                let v = if r.below(10) == 0 { a.repeat(17000 / a.len() + 1) } else { a.clone() };
                let exp = if r.below(3) == 0 { base + 1_000_000 + r.below(9) } else { 0 };
                db.set(&s, l, k, &v, exp);
                w.insert(key.clone(), (Model::Str(v), exp));
            }
            2 => {
                let many = a.repeat(count);
                let x = db.update::<Text, _>(&s, l, k, 0, |t, _| t.push(&many));
                match old {
                    None => drop(w.insert(key.clone(), (Model::Str(many), 0))),
                    Some((Model::Str(mut v), e)) => {
                        v.extend(many);
                        w.insert(key.clone(), (Model::Str(v), e));
                    }
                    _ => assert!(x.is_err()),
                }
            }
            3 | 4 => {
                let x = db.update::<List, _>(&s, l, k, 0, |t, _| {
                    (0..count).for_each(|i| t.push(Item::new(if i % 2 == 0 { &a } else { &b }), i % 3 == 0))
                });
                let (mut v, e) = match old {
                    None => (vec![], 0),
                    Some((Model::List(v), e)) => (v, e),
                    _ => return assert!(x.is_err()),
                };
                (0..count).for_each(|i| {
                    let x = if i % 2 == 0 { a.clone() } else { b.clone() };
                    if i % 3 == 0 { v.insert(0, x) } else { v.push(x) }
                });
                w.insert(key.clone(), (Model::List(v), e));
            }
            5 | 6 => {
                let from = r.below(500);
                let name = |i: usize| format!("field{}", from + i as u64).into_bytes();
                let x = db.update::<Hash, _>(&s, l, k, 0, |t, _| {
                    (0..count).for_each(|i| assert!(t.set(Item::new(&name(i)), Item::new(&b), 0) || t.len() > 0))
                });
                let (mut v, e) = match old {
                    None => (BTreeMap::new(), 0),
                    Some((Model::Hash(v), e)) => (v, e),
                    _ => return assert!(x.is_err()),
                };
                (0..count).for_each(|i| drop(v.insert(name(i), b.clone())));
                w.insert(key.clone(), (Model::Hash(v), e));
            }
            7 => {
                let from = r.below(500);
                let name = |i: usize| format!("{}", from + i as u64).into_bytes();
                let x = db.update::<ZSet, _>(&s, l, k, 0, |t, _| {
                    for i in 0..count {
                        t.set(Item::new(&name(i)), i as f64 / 3.0);
                    }
                });
                let (mut v, e) = match old {
                    None => (BTreeMap::new(), 0),
                    Some((Model::ZSet(v), e)) => (v, e),
                    _ => return assert!(x.is_err()),
                };
                for i in 0..count {
                    v.insert(name(i), i as f64 / 3.0);
                }
                w.insert(key.clone(), (Model::ZSet(v), e));
            }
            8 => {
                let x = db.update::<Set, _>(&s, l, k, 0, |t, _| {
                    if r.below(2) == 0 { t.add(Item::new(&a)) } else { t.remove(Item::new(&a)) }
                });
                let (mut v, e) = match old {
                    None => (BTreeMap::new(), 0),
                    Some((Model::Set(v), e)) => (v, e),
                    _ => return assert!(x.is_err()),
                };
                // The same coin as above, seen from the result.
                match db.read(&s, k, 0, true, |v| v.map(|v| model(v.0))) {
                    Some(Model::Set(now)) if now.contains_key(&a) => drop(v.insert(a.clone(), ())),
                    _ => drop(v.remove(&a)),
                }
                if v.is_empty() { drop(w.remove(&key)) } else { drop(w.insert(key.clone(), (Model::Set(v), e))) }
            }
            9 => {
                let exp = if r.below(2) == 0 { 0 } else { base + 2_000_000 + r.below(1000) };
                assert_eq!(db.set_exp(&s, l, k, exp), old.is_some());
                if let Some(x) = w.get_mut(&key) {
                    x.1 = exp;
                }
            }
            10 => {
                if let Some((v, e)) = db.pull(&s, l, k) {
                    let (m, we) = w.remove(&key).unwrap();
                    assert!(v.with(model) == m && e == we);
                    if r.below(2) == 0 {
                        db.put(&s, l, k, v, e);
                        w.insert(key.clone(), (m, e));
                    }
                } else {
                    assert!(old.is_none());
                }
            }
            _ => {
                assert_eq!(db.remove(&s, l, k), old.is_some());
                w.remove(&key);
            }
        });
        s.epochs.enter(0);
        let k = s.key(&key);
        let got = s.db(n).read(&s, &k, 0, false, |v| v.map(|(v, e)| (model(v), e)));
        s.epochs.leave(0);
        assert_eq!(got.as_ref(), worlds[n].get(&key), "step {step}");
        if step % 5 == 0 {
            // Time runs fast here, so that nothing waits long.
            s.tidy(&mut l, base + step as u64 * 10);
            gather(&s, &mut l, &mut pass);
        }
        if step % 997 == 0 {
            if let Some((x, copy)) = snap.take() {
                let mut got: Vec<World> = vec![World::new(), World::new()];
                let x: densor_store::snap::Snapshot = x;
                while x.next(
                    &s,
                    |n, r: &Rec, v| {
                        let mut k = vec![];
                        r.put_key(&mut k);
                        assert!(got[n].insert(k, (model(v), r.exp)).is_none());
                    },
                    |_, _| (),
                ) {}
                let copy: Vec<World> = copy;
                for n in 0..2 {
                    assert_eq!(got[n].len(), copy[n].len());
                    assert!(got[n] == copy[n], "snapshot differs");
                }
                s.end_snapshot(0, x);
            } else {
                snap = s.snapshot(0, || worlds.clone());
                assert!(s.snapshot(0, || ()).is_none());
            }
        }
        if step % 4001 == 0 {
            let _w = s.epochs.stop_world(0);
            s.swap(0, 1);
            worlds.swap(0, 1);
            if step % 3 == 0 {
                assert_eq!(s.flush(1), worlds[1].len());
                worlds[1].clear();
            }
        }
        if step % 1999 == 0 {
            for (n, w) in worlds.iter().enumerate() {
                assert!(read_all(&s, 0, n) == *w, "step {step}");
                assert_eq!(s.db(n).len(), w.len());
                assert_eq!(s.db(n).timed(), w.values().filter(|x| x.1 != 0).count());
                // Every key exactly once, whatever the size of a step.
                let (mut c, mut seen) = (0, HashMap::new());
                loop {
                    s.epochs.enter(0);
                    c = s.db(n).scan(&s, c, 1 + r.below(50) as usize, |r| {
                        let mut k = vec![];
                        r.put_key(&mut k);
                        *seen.entry(k).or_insert(0) += 1;
                    });
                    s.epochs.leave(0);
                    assert!(c < 1 << 31);
                    if c == 0 {
                        break;
                    }
                }
                assert!(seen.len() == w.len() && seen.values().all(|x| *x == 1));
            }
        }
    }
}
#[test]
fn model_a() {
    against_model(1, 30_000)
}
#[test]
fn model_b() {
    against_model(2, 30_000)
}

/// A value that tells which key it belongs to and whether it is complete.
fn proof(key: u64, turn: u64, long: usize) -> Vec<u8> {
    let mut v = format!("{{\"key\":{key},\"turn\":{turn},\"body\":\"").into_bytes();
    v.extend((0..long).map(|i| b'a' + ((key ^ turn) as usize + i) as u8 % 26));
    v.extend_from_slice(format!("\",\"end\":{}}}", key.wrapping_mul(31) ^ turn).as_bytes());
    v
}
fn check(key: u64, v: &[u8]) -> u64 {
    let t = std::str::from_utf8(v).unwrap();
    let field = |n: &str| {
        t.split(&format!("\"{n}\":")).nth(1).unwrap().split([',', '}']).next().unwrap().parse::<u64>().unwrap()
    };
    assert_eq!(field("key"), key, "value of another key");
    let turn = field("turn");
    assert_eq!(field("end"), key.wrapping_mul(31) ^ turn, "torn value: {t}");
    let body = t.split("\"body\":\"").nth(1).unwrap().split('"').next().unwrap();
    assert!(
        body.bytes().enumerate().all(|(i, c)| c == b'a' + ((key ^ turn) as usize + i) as u8 % 26),
        "torn value: {t}"
    );
    turn
}
#[test]
fn many_threads() {
    const KEYS: u64 = 120_000;
    let s = Store::new(8, 1, 1 << 30, false);
    s.arena.poison.store(true, Relaxed);
    let last: Vec<AtomicU64> = (0..KEYS).map(|_| AtomicU64::new(0)).collect();
    let (stop, reads, writes, snaps) =
        (AtomicBool::new(false), AtomicU64::new(0), AtomicU64::new(0), AtomicU64::new(0));
    let name = |k: u64| format!("item:{k:08}").into_bytes();
    std::thread::scope(|x| {
        for id in 0..3usize {
            let (s, last, stop, writes) = (&s, &last, &stop, &writes);
            x.spawn(move || {
                let (mut l, mut r, mut n) = (s.local(id), Rng::new(id as u64), 0);
                while !stop.load(Relaxed) {
                    // Each key has one writer.
                    let k = r.below(KEYS / 3) * 3 + id as u64;
                    n += 1;
                    let long = [30, 30, 30, 31, 200, 1500][r.below(6) as usize];
                    let turn = last[k as usize].load(Relaxed) + 1;
                    locked(s, &mut l, 0, &name(k), |db, l, key| {
                        if r.below(50) == 0 {
                            db.remove(s, l, key);
                        }
                        let v = proof(k, turn, long);
                        if k % 5 == 0 && long < 1000 {
                            // A small hash is read where it lies.
                            let mut h = Hash::default();
                            h.set(Item::new(b"proof"), Item::new(&v), 0);
                            db.put(s, l, key, Value::Hash(h), 0)
                        } else {
                            db.set(s, l, key, &v, 0)
                        }
                    });
                    last[k as usize].store(turn, Release);
                    if n % 64 == 0 {
                        s.collect(&mut l, now());
                    }
                }
                writes.fetch_add(n, Relaxed);
            });
        }
        for id in 3..5usize {
            let (s, last, stop, reads) = (&s, &last, &stop, &reads);
            x.spawn(move || {
                let (mut r, mut n) = (Rng::new(id as u64), 0);
                while !stop.load(Relaxed) {
                    let k = r.below(KEYS);
                    let (name, least) = (name(k), last[k as usize].load(Acquire));
                    s.epochs.enter(id);
                    let v = s.db(0).read(s, &s.key(&name), 0, false, |v| match v {
                        Some((View::Str(b), _)) => Some(b.to_vec()),
                        Some((View::Hash(h), _)) => h.get(Item::new(b"proof"), |e| {
                            let first = e.val.to_vec();
                            if n % 16 == 0 {
                                // Slow readers: the memory must not be used again while they look at it.
                                std::thread::sleep(Duration::from_micros(300));
                                assert!(e.val.to_vec() == first, "memory was used again too early");
                            }
                            first
                        }),
                        _ => None,
                    });
                    s.epochs.leave(id);
                    // A finished write is seen by every later read. Only a key that is being removed may be missing.
                    match v {
                        Some(v) => assert!(check(k, &v) >= least, "an old value came back"),
                        None => assert!(least == 0 || last[k as usize].load(Acquire) >= least),
                    }
                    n += 1;
                }
                reads.fetch_add(n, Relaxed);
            });
        }
        for id in 5..7usize {
            let (s, stop) = (&s, &stop);
            x.spawn(move || {
                let (mut l, mut pass) = (s.local(id), Pass::default());
                while !stop.load(Relaxed) {
                    let more = s.tidy(&mut l, now());
                    gather(s, &mut l, &mut pass);
                    if !more {
                        s.tidy.rest(Duration::from_millis(5));
                    }
                }
            });
        }
        let (s, stop, snaps) = (&s, &stop, &snaps);
        x.spawn(move || {
            while !stop.load(Relaxed) {
                let Some((x, _)) = s.snapshot(7, || ()) else { continue };
                let t = Instant::now();
                while x.next(
                    s,
                    |_, r, v| {
                        let mut k = vec![];
                        r.put_key(&mut k);
                        let k = std::str::from_utf8(&k).unwrap()[5..].parse().unwrap();
                        match v {
                            View::Str(b) => check(k, b),
                            View::Hash(h) => h.get(Item::new(b"proof"), |e| check(k, &e.val.to_vec())).unwrap(),
                            _ => panic!(),
                        };
                    },
                    |_, _| (),
                ) {}
                s.end_snapshot(7, x);
                snaps.fetch_add(1, Relaxed);
                // Cleaning waits while a snapshot runs, so leave it some time.
                std::thread::sleep(t.elapsed() * 3);
            }
        });
        std::thread::sleep(Duration::from_secs(6));
        stop.store(true, Relaxed);
    });
    println!(
        "{} writes, {} reads, {} snapshots, {} blocks",
        writes.load(Relaxed),
        reads.load(Relaxed),
        snaps.load(Relaxed),
        s.arena.in_use.load(Relaxed)
    );
    // A busy machine makes few of them in this time.
    assert!(snaps.load(Relaxed) > 0);
    assert!(s.arena.in_use.load(Relaxed) < 200, "dead records are not cleaned");
}

/// Money moves between accounts. Whoever looks at all of them at one moment must see the same total.
#[test]
fn transfers() {
    const N: u64 = 200;
    let s = Store::new(8, 1, 1 << 30, false);
    s.arena.poison.store(true, Relaxed);
    let name = |k: u64| format!("account:{k}").into_bytes();
    let amount = |v: Option<(View, u64)>| {
        if let Some((View::Hash(h), _)) = v {
            h.get(Item::new(b"amount"), |e| std::str::from_utf8(&e.val.to_vec()).unwrap().parse::<i64>().unwrap())
                .unwrap()
        } else {
            panic!("no account")
        }
    };
    let mut l = s.local(0);
    let fill = vec![b'x'; 900];
    for k in 0..N {
        locked(&s, &mut l, 0, &name(k), |db, l, key| {
            db.update::<Hash, _>(&s, l, key, 0, |h, _| {
                h.set(Item::new(b"amount"), Item::new(b"1000"), 0);
                // Every second account is a large object.
                h.set(Item::new(b"note"), Item::new(&fill[..if k % 2 == 0 { 900 } else { 40 }]), 0);
                h.set(Item::new(b"more"), Item::new(&fill[..if k % 2 == 0 { 900 } else { 4 }]), 0);
            })
        })
        .unwrap();
    }
    let (stop, moved, checked) = (AtomicBool::new(false), AtomicU64::new(0), AtomicU64::new(0));
    std::thread::scope(|x| {
        for id in 0..4usize {
            let (s, stop, moved) = (&s, &stop, &moved);
            x.spawn(move || {
                let (mut l, mut r, mut n) = (s.local(id), Rng::new(id as u64 + 70), 0);
                while !stop.load(Relaxed) {
                    let (a, b, m) = (r.below(N), r.below(N), r.below(100) as i64);
                    if a == b {
                        continue;
                    }
                    s.epochs.enter(id);
                    let db = s.db(0);
                    let (na, nb) = (name(a), name(b));
                    let (ka, kb) = (s.key(&na), s.key(&nb));
                    let mut segs = vec![(0, db.seg_of(ka.h) as u32), (0, db.seg_of(kb.h) as u32)];
                    segs.sort_unstable();
                    segs.dedup();
                    s.lock_all(id, &segs, true, true);
                    for (k, m) in [(&ka, -m), (&kb, m)] {
                        let v = db.read(s, k, 0, true, amount) + m;
                        db.update::<Hash, _>(s, &mut l, k, 0, |h, _| {
                            h.set(Item::new(b"amount"), Item::new(v.to_string().as_bytes()), 0)
                        })
                        .unwrap();
                    }
                    s.unlock_all(&segs, true, true);
                    s.epochs.leave(id);
                    n += 1;
                    if n % 32 == 0 {
                        s.collect(&mut l, now());
                    }
                }
                moved.fetch_add(n, Relaxed);
            });
        }
        let (s, stop, checked) = (&s, &stop, &checked);
        x.spawn(move || {
            let (mut l, mut pass) = (s.local(5), Pass::default());
            while !stop.load(Relaxed) {
                s.tidy(&mut l, now());
                gather(s, &mut l, &mut pass);
            }
        });
        x.spawn(move || {
            while !stop.load(Relaxed) {
                let (x, _) = s.snapshot(6, || ()).unwrap();
                let (mut sum, mut n) = (0, 0);
                while x.next(
                    s,
                    |_, _, v| {
                        sum += amount(Some((v, 0)));
                        n += 1;
                    },
                    |_, _| (),
                ) {}
                assert_eq!((n, sum), (N, N as i64 * 1000), "a snapshot saw half a transfer");
                s.end_snapshot(6, x);
                checked.fetch_add(1, Relaxed);
                std::thread::sleep(Duration::from_millis(2));
            }
        });
        std::thread::sleep(Duration::from_secs(4));
        stop.store(true, Relaxed);
    });
    println!("{} transfers, {} snapshots", moved.load(Relaxed), checked.load(Relaxed));
    assert!(checked.load(Relaxed) > 20);
}

fn json(i: u64, r: &mut Rng) -> Vec<u8> {
    let (names, towns) = (
        ["Budi", "Sari", "Agus", "Dewi", "Rina", "Joko", "Tono", "Maya"],
        ["Jakarta", "Bandung", "Surabaya", "Medan", "Malang"],
    );
    let n = |r: &mut Rng, m: usize| r.below(m as u64) as usize;
    format!(
        "{{\"id\":{i},\"name\":\"{} {}\",\"email\":\"user{i}@example.com\",\"address\":{{\"city\":\"{}\",\"postcode\":\"{}\"}},\"active\":{},\"score\":{},\"created_at\":\"2026-{:02}-{:02}T{:02}:{:02}:00Z\",\"tags\":[\"member\",\"newsletter\"]}}",
        names[n(r, 8)], names[n(r, 8)], towns[n(r, 5)], 10000 + n(r, 80000), n(r, 2) == 1, n(r, 100000), 1 + n(r, 12), 1 + n(r, 28), n(r, 24), n(r, 60)
    )
    .into_bytes()
}
#[test]
fn packs_by_itself() {
    let s = Store::new(2, 1, 1 << 30, false);
    let (mut l, mut r, n) = (s.local(0), Rng::new(5), 120_000u64);
    let (mut docs, mut raw) = (vec![], 0);
    for i in 0..n {
        let v = json(i, &mut r);
        raw += v.len();
        locked(&s, &mut l, 0, format!("profile:{i}").as_bytes(), |db, l, k| db.set(&s, l, k, &v, 0));
        docs.push(v);
    }
    // One large hash and one long list of the same kind of values.
    for i in 0..3000u64 {
        locked(&s, &mut l, 0, b"big:hash", |db, l, k| {
            db.update::<Hash, _>(&s, l, k, 0, |h, _| {
                h.set(Item::new(i.to_string().as_bytes()), Item::new(&docs[i as usize]), 0)
            })
        })
        .unwrap();
        locked(&s, &mut l, 0, b"big:list", |db, l, k| {
            db.update::<List, _>(&s, l, k, 0, |h, _| h.push(Item::new(&docs[i as usize]), false))
        })
        .unwrap();
    }
    let before = s.live();
    let (t, base) = (Instant::now(), now());
    let mut idle = 0;
    while idle < 20 {
        idle = if s.tidy(&mut l, base + t.elapsed().as_millis() as u64 * 5) { 0 } else { idle + 1 };
        if idle > 0 {
            std::thread::sleep(Duration::from_millis(20));
        }
    }
    let live = s.live() as f64;
    println!(
        "{:.1} MB of values: {:.1} MB before, {:.1} MB packed in {:.2?}",
        raw as f64 / 1e6,
        before as f64 / 1e6,
        live / 1e6,
        t.elapsed()
    );
    println!(
        "blocks {}, used {:.1} MB, dead {:.1} MB",
        s.arena.in_use.load(Relaxed),
        s.tidy.used.load(Relaxed) as f64 / 1e6,
        s.tidy.dead.load(Relaxed) as f64 / 1e6
    );
    s.epochs.enter(0);
    let db = s.db(0);
    for (i, d) in docs.iter().enumerate() {
        let k = format!("profile:{i}").into_bytes();
        db.read(&s, &s.key(&k), 0, false, |v| assert!(matches!(v, Some((View::Str(b), 0)) if b == d)));
    }
    for (key, kind) in [(&b"big:hash"[..], Kind::Hash), (b"big:list", Kind::List)] {
        let k = s.key(key);
        let size = db.footprint(&s, &k).unwrap();
        let raw: usize = docs[..3000].iter().map(|d| d.len()).sum();
        println!("{}: {:.2} MB for {:.2} MB", kind.name(), size as f64 / 1e6, raw as f64 / 1e6);
        assert!(size * 2 < raw);
        db.read(&s, &k, 0, false, |v| match v.unwrap().0 {
            View::Hash(h) => (0..3000).for_each(|i| {
                assert!(h.get(Item::new(i.to_string().as_bytes()), |e| e.val.to_vec() == docs[i]).unwrap())
            }),
            View::List(x) => (0..3000).step_by(37).for_each(|i| assert!(x.get(i, |e| e.to_vec() == docs[i]).unwrap())),
            _ => panic!(),
        });
    }
    s.epochs.leave(0);
    assert!(live < raw as f64 * 0.45, "not half the size");
}

#[test]
fn expires() {
    let s = Store::new(1, 1, 1 << 30, false);
    let told: &'static Mutex<(usize, usize, usize)> = Box::leak(Box::default());
    let _ = s.tidy.hook.set(Box::new(|_, g| {
        let mut t = told.lock().unwrap();
        match g {
            Gone::Expired(_) => t.0 += 1,
            Gone::Fields(_, f, whole) => {
                t.1 += f.len();
                t.2 += whole as usize;
            }
            Gone::Evicted(_) => panic!(),
        }
    }));
    let (mut l, t0) = (s.local(0), now());
    for i in 0..50_000u64 {
        let exp = if i % 5 == 0 { 0 } else { t0 + 1000 + i % 1000 };
        locked(&s, &mut l, 0, format!("s:{i}").as_bytes(), |db, l, k| db.set(&s, l, k, b"value of a session", exp));
    }
    for i in 0..500u64 {
        let many = if i % 2 == 0 { 3 } else { 300 };
        locked(&s, &mut l, 0, format!("h:{i}").as_bytes(), |db, l, k| {
            db.update::<Hash, _>(&s, l, k, 0, |h, _| {
                for f in 0..many {
                    h.set(Item::Int(f), Item::new(b"v"), if f % 2 == 0 || i % 10 == 0 { t0 + 1500 } else { 0 });
                }
            })
        })
        .unwrap();
    }
    let step = |l: &mut Local, at| {
        for i in 0..60 {
            s.tidy(l, at + i * 60);
        }
    };
    step(&mut l, t0 - 60_000);
    assert_eq!((s.db(0).len(), s.db(0).timed()), (50_500, 40_000));
    s.epochs.enter(0);
    let seen = |at| {
        (0..1000u64)
            .filter(|i| s.db(0).read(&s, &s.key(format!("s:{i}").as_bytes()), at, false, |v| v.is_some()))
            .count()
    };
    assert_eq!((seen(t0), seen(t0 + 1500), seen(t0 + 3000)), (1000, 600, 200));
    s.epochs.leave(0);
    step(&mut l, t0 + 3000);
    assert_eq!((s.db(0).len(), s.db(0).timed()), (10_000 + 450, 0));
    // 50 hashes lose all 3 fields, 200 lose 2 of 3, 250 lose 150 of 300.
    assert_eq!(*told.lock().unwrap(), (40_000, 150 + 400 + 37_500, 50));
}

#[test]
fn hidden_databases() {
    let s = Store::new(2, 3, 1 << 30, false);
    let mut l = s.local(0);
    let mut fill = |n: usize, what: &str, count: usize| {
        for i in 0..count {
            let v = format!("{what} value {i}");
            locked(&s, &mut l, n, format!("{what}:{i}").as_bytes(), |db, l, k| db.set(&s, l, k, v.as_bytes(), 0));
        }
    };
    let there = |n: usize, what: &str, count: usize| {
        s.epochs.enter(0);
        let all = (0..count).all(|i| {
            let (key, v) = (format!("{what}:{i}"), format!("{what} value {i}"));
            let is = |x: Option<(View, u64)>| matches!(x, Some((View::Str(b), 0)) if b == v.as_bytes());
            s.db(n).read(&s, &s.key(key.as_bytes()), 0, false, is)
        });
        s.epochs.leave(0);
        all && s.db(n).len() == count
    };
    let (seen, hidden) = (1, s.hidden(1));
    fill(seen, "old", 1000);
    fill(hidden, "new", 5000);
    assert_eq!((s.dbs(), hidden), (3, 4));
    assert!(there(seen, "old", 1000) && there(hidden, "new", 5000));
    // The new data take the place of the old, which goes.
    let both = s.live();
    let world = s.epochs.stop_world(0);
    s.swap(seen, hidden);
    s.discard();
    drop(world);
    assert!(s.live() < both && s.db_if(hidden).is_none() && s.db(seen).number.load(Relaxed) == 1);
    assert!(there(seen, "new", 5000));
    // New data that turn out to be of no use go, and nobody sees a change.
    fill(hidden, "bad", 100);
    let world = s.epochs.stop_world(0);
    s.discard();
    drop(world);
    for i in 0..60 {
        s.tidy(&mut l, now() + i * 60);
    }
    assert!(there(seen, "new", 5000) && s.db_if(hidden).is_none());
}

/// Who waits for the lock of a segment in order to write keeps new readers out of it. When the databases change their
/// places meanwhile it goes to another segment, and nobody would ever let readers into this one again.
#[test]
fn a_writer_that_goes_elsewhere_keeps_nobody_out() {
    let s = Store::new(3, 2, 1 << 30, false);
    let seg = 5;
    let held = AtomicBool::new(false);
    std::thread::scope(|x| {
        x.spawn(|| {
            s.epochs.enter(0);
            let g = &s.db(0).segments()[seg];
            g.lock_shared();
            held.store(true, SeqCst);
            while !s.epochs.stopping() {
                std::thread::yield_now();
            }
            // The writer sees it too, and gives up its place.
            std::thread::sleep(Duration::from_millis(50));
            g.unlock_shared();
            s.epochs.leave(0);
        });
        x.spawn(|| {
            while !held.load(SeqCst) {
                std::thread::yield_now();
            }
            s.epochs.enter(1);
            let one = [(0, seg as u32)];
            s.lock_all(1, &one, true, true);
            s.unlock_all(&one, true, true);
            s.epochs.leave(1);
        });
        while !held.load(SeqCst) {
            std::thread::yield_now();
        }
        std::thread::sleep(Duration::from_millis(20));
        let world = s.epochs.stop_world(2);
        s.swap(0, 1);
        drop(world);
    });
    for n in 0..2 {
        let g = &s.db(n).segments()[seg];
        assert!(g.try_lock_shared(), "nobody can read in database {n} any more");
        g.unlock_shared();
    }
}

/// Whoever stops the world can read everything, also where a writer waited when it had to step aside.
#[test]
fn a_stopped_writer_keeps_no_reader_out() {
    static PARKED: AtomicBool = AtomicBool::new(false);
    let s = Store::new(3, 1, 1 << 30, false);
    let (g, e) = (&s.db(0).segments()[0], &s.epochs);
    let can_read = std::thread::scope(|t| {
        let reader = e.turn(0);
        g.lock_shared();
        t.spawn(|| {
            let _turn = e.turn(1);
            // Whoever waits for a lock is open for others then, and whoever has stepped aside is not.
            epoch::open(true);
            epoch::meanwhile(|p| {
                PARKED.fetch_or(p == Pause::Waits, SeqCst);
                false
            });
            g.lock(false);
            g.unlock(false);
        });
        while g.try_lock_shared() {
            g.unlock_shared();
            std::thread::yield_now();
        }
        let stop = t.spawn(|| {
            let _turn = e.turn(2);
            let _alone = e.stop_world(2);
            g.try_lock_shared().then(|| g.unlock_shared()).is_some()
        });
        while !PARKED.load(SeqCst) {
            std::thread::yield_now();
        }
        g.unlock_shared();
        drop(reader);
        stop.join().unwrap()
    });
    assert!(can_read, "the writer that waits has left its sign");
}
