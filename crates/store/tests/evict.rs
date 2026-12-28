//! Which keys go when memory is short, and how the memory of emptied databases becomes free.
use densor_store::bytes::{Item, Rng};
use densor_store::db::{Local, Store};
use densor_store::evict::{Picks, Rule};
use densor_store::map::Hash;
use densor_store::value::{Value, View};
use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::atomic::{AtomicBool, Ordering::*};

mod common;
use common::{locked, now};

/// Removes keys until at most `most` bytes are in use. Tells how many went. None: nothing else may go.
fn evict(s: &Store, l: &mut Local, p: &mut Picks, rule: Rule, timed: bool, most: u64) -> Option<usize> {
    let mut n = 0;
    while s.live() > most {
        s.epochs.enter(l.id);
        let db = s.db(0);
        p.average = s.live() / db.len().max(1) as u64;
        let more = s.pick(l, rule, timed, 64, p);
        for i in 0..p.len() {
            let seg = db.seg_of(p.key(i).1.h);
            db.lock(s, seg, false);
            n += db.let_go(s, l, p, i).is_some() as usize;
            db.unlock(seg, false);
        }
        s.epochs.leave(l.id);
        s.collect(l, now());
        if !more || timed && s.db(0).timed() == 0 {
            return None;
        }
    }
    Some(n)
}
fn is_there(s: &Store, k: &[u8]) -> bool {
    s.epochs.enter(0);
    let r = s.db(0).read(s, &s.key(k), 0, false, |v| v.is_some());
    s.epochs.leave(0);
    r
}

/// Most requests are for few keys, and many keys are asked for only once. With the same memory there have to be clearly
/// fewer misses than with an exact LRU.
#[test]
fn misses_less_than_lru() {
    const KEYS: usize = 60_000;
    const REQUESTS: usize = 900_000;
    let mut sum = 0.0;
    let shares: Vec<f64> = (1..=KEYS)
        .map(|i| {
            sum += 1.0 / (i as f64).powf(0.9);
            sum
        })
        .collect();
    let mut r = Rng::new(3);
    let mut once = KEYS as u64;
    let trace: Vec<u64> = (0..REQUESTS)
        .map(|_| {
            if r.below(10) == 0 {
                once += 1;
                return once;
            }
            let x = r.below(1 << 40) as f64 / (1u64 << 40) as f64 * sum;
            shares.partition_point(|s| *s < x) as u64
        })
        .collect();
    let s = Store::new(1, 1, 1 << 30, false);
    s.evict.on.store(true, Relaxed);
    // Only the choice counts here, not the room that packing makes.
    s.tidy.plain.store(true, Relaxed);
    let (mut l, mut p) = (s.local(0), Picks::default());
    let value = |k: u64| vec![b'x'; 200 + k as usize % 200];
    const ROOM: u64 = 6 << 20;
    let mut ours = 0;
    for (i, k) in trace.iter().enumerate() {
        let name = format!("key:{k:010}").into_bytes();
        if !is_there(&s, &name) {
            ours += 1;
            evict(&s, &mut l, &mut p, Rule::Reads, false, ROOM - 600);
            locked(&s, &mut l, 0, &name, |db, l, key| db.set(&s, l, key, &value(*k), 0));
        }
        assert!(s.live() <= ROOM);
        if i % 256 == 0 {
            s.tidy(&mut l, now());
        }
    }
    // The other side: exact order of use, and not a byte more for a key than it takes here.
    let (mut order, mut at) = (BTreeMap::new(), HashMap::new());
    let (mut used, mut lru) = (0, 0);
    for (i, k) in trace.iter().enumerate() {
        if let Some(old) = at.insert(*k, i) {
            order.remove(&old);
        } else {
            lru += 1;
            used += value(*k).len() as u64 + 14 + 11;
        }
        order.insert(i, *k);
        while used > ROOM {
            let (_, k) = order.pop_first().unwrap();
            at.remove(&k);
            used -= value(k).len() as u64 + 14 + 11;
        }
    }
    println!("misses: {ours}, exact LRU {lru}, {:.3}", ours as f64 / lru as f64);
    assert!((ours as f64) < lru as f64 * 0.975);
}

/// Large values that nobody reads go before small ones, and are not kept because they are new.
#[test]
fn large_values_have_to_earn_their_room() {
    let s = Store::new(1, 1, 1 << 30, false);
    s.evict.on.store(true, Relaxed);
    let mut l = s.local(0);
    let names: Vec<_> = (0..40_000).map(|i| format!("k:{i}").into_bytes()).collect();
    for (i, k) in names.iter().enumerate() {
        let v = vec![b'v'; if i % 10 == 0 { 3000 } else { 100 }];
        locked(&s, &mut l, 0, k, |db, l, k| db.set(&s, l, k, &v, 0));
    }
    // Every other large value is read three times.
    for _ in 0..3 {
        names.iter().step_by(20).for_each(|k| assert!(is_there(&s, k)));
    }
    // Room for the large values that were read and nearly all of the small ones.
    let most = s.live() * 65 / 100;
    evict(&s, &mut l, &mut Picks::default(), Rule::Reads, false, most).unwrap();
    let left = |from: usize, step: usize| names.iter().skip(from).step_by(step).filter(|k| is_there(&s, k)).count();
    let (read, unread, small) = (left(0, 20), left(10, 20), left(1, 10));
    println!("left: {read} of 2000 large that were read, {unread} of 2000 that were not, {small} of 4000 small");
    assert!(read > 1950 && unread < 200 && small > 3700);
}

/// The keys that expire first go first, also when most records in the log are old versions of keys.
#[test]
fn what_expires_first_goes_first() {
    let s = Store::new(1, 1, 1 << 30, false);
    let (mut l, t0) = (s.local(0), now() + 3_600_000);
    const N: u64 = 30_000;
    // Every key gets a late expiry in the end, and has had an early one before.
    for round in 0..3 {
        for i in 0..N {
            let exp = if round == 2 { t0 + 1_000_000 + i * 1000 } else { t0 + i };
            locked(&s, &mut l, 0, format!("t:{i}").as_bytes(), |db, l, k| db.set(&s, l, k, &[b'v'; 100], exp));
        }
        for i in 0..N / 10 {
            locked(&s, &mut l, 0, format!("stays:{i}").as_bytes(), |db, l, k| db.set(&s, l, k, &[b'v'; 100], 0));
        }
    }
    let mut p = Picks::default();
    let most = s.live() * 6 / 10;
    let n = evict(&s, &mut l, &mut p, Rule::Soonest, true, most).unwrap() as u64;
    let left: Vec<u64> = (0..N).filter(|i| is_there(&s, format!("t:{i}").as_bytes())).collect();
    assert_eq!(left.len() as u64 + n, N);
    // Of the keys that should all be gone or all be left, one in fifty may be on the wrong side.
    let wrong = left.iter().filter(|i| **i < n).count();
    println!("{n} went, {wrong} on the wrong side");
    assert!(wrong as u64 * 50 < n);
    // Keys without an expiry never go, and it is told when there are no others.
    assert_eq!(evict(&s, &mut l, &mut p, Rule::Soonest, true, 0), None);
    assert_eq!((s.db(0).len() as u64, s.db(0).timed()), (N / 10, 0));
}
#[test]
fn only_keys_with_an_expiry() {
    for rule in [Rule::Random, Rule::Reads] {
        let s = Store::new(1, 1, 1 << 30, false);
        s.evict.on.store(true, Relaxed);
        let (mut l, at) = (s.local(0), now() + 3_600_000);
        for i in 0..20_000u64 {
            let exp = if i % 4 == 0 { at } else { 0 };
            locked(&s, &mut l, 0, format!("k:{i}").as_bytes(), |db, l, k| db.set(&s, l, k, &[b'v'; 100], exp));
        }
        let mut p = Picks::default();
        let some = s.live() * 9 / 10;
        assert!(evict(&s, &mut l, &mut p, rule, true, some).is_some_and(|n| n < 2500), "{rule:?}");
        assert_eq!(evict(&s, &mut l, &mut p, rule, true, 0), None, "{rule:?}");
        assert_eq!((s.db(0).len(), s.db(0).timed()), (15_000, 0), "{rule:?}");
        assert!((0..20_000).all(|i| is_there(&s, format!("k:{i}").as_bytes()) == (i % 4 != 0)));
    }
}

/// Several threads free a database that was emptied while others write into the new one and read from it.
#[test]
fn emptied_databases_become_free() {
    let s = Store::new(5, 2, 1 << 30, false);
    let stop = AtomicBool::new(false);
    let big = |l: &mut Local, name: &str| {
        locked(&s, l, 0, name.as_bytes(), |db, l, k| {
            let mut h = Hash::default();
            for f in 0..500 {
                h.set(Item::Int(f), Item::new(&[b'v'; 50]), 0);
            }
            db.put(&s, l, k, Value::Hash(h), 0)
        })
    };
    std::thread::scope(|x| {
        for id in 1..4 {
            let (s, stop) = (&s, &stop);
            x.spawn(move || {
                let l = s.local(id);
                while !stop.load(Relaxed) {
                    if !s.free_some(&l, 100_000) {
                        std::thread::yield_now();
                    }
                }
            });
        }
        let mut l = s.local(0);
        for round in 0..30u64 {
            for i in 0..2000 {
                let k = format!("{round}:{i}");
                locked(&s, &mut l, 0, k.as_bytes(), |db, l, key| db.set(&s, l, key, k.as_bytes(), 0));
                if i % 20 == 0 {
                    big(&mut l, &format!("{round}:h:{i}"));
                }
            }
            assert_eq!(s.db(0).len(), 2100);
            let before = s.touched();
            let world = s.epochs.stop_world(0);
            assert_eq!(s.flush(0), 2100);
            drop(world);
            assert_eq!((s.db(0).len(), s.live(), s.flushes.load(Relaxed)), (0, 0, round + 1));
            assert!(before > 0 && s.touched() == 0);
            if round % 3 == 0 {
                let begin = std::time::Instant::now();
                while !s.is_free(round + 1) {
                    assert!(begin.elapsed().as_secs() < 20, "the memory does not become free");
                    s.free_some(&l, 100_000);
                }
                assert!(!s.is_freeing());
                l = s.local(0);
            }
        }
        stop.store(true, Relaxed);
    });
    let l = s.local(4);
    while s.free_some(&l, usize::MAX) {}
    assert!(!s.is_freeing());
    // The thread that wrote may still hold the blocks it had open.
    assert!(s.arena.in_use.load(Relaxed) <= 2, "{} blocks are left", s.arena.in_use.load(Relaxed));
}

/// Walks look only at segments that hold something. A snapshot has to contain what was there when it began, and
/// nothing of what came later, wherever that is.
#[test]
fn walks_find_the_few_keys_of_a_large_index() {
    let s = Store::new(3, 1, 64 << 30, false);
    let (mut l, mut r) = (s.local(0), Rng::new(9));
    let name = |i: u64| format!("few:{i}").into_bytes();
    for round in 0..40u64 {
        let old: HashSet<Vec<u8>> = (0..round).map(name).collect();
        for k in &old {
            locked(&s, &mut l, 0, k, |db, l, key| db.set(&s, l, key, b"old", 0));
        }
        let db = s.db(0);
        let mut seen = HashSet::new();
        s.epochs.enter(0);
        db.each(&s, 0..db.segments().len(), |r| {
            let mut k = vec![];
            r.put_key(&mut k);
            assert!(seen.insert(k));
        });
        assert_eq!(seen, old);
        let (mut at, mut scanned) = (0, HashSet::new());
        loop {
            at = db.scan(&s, at, 7, |r| {
                let mut k = vec![];
                r.put_key(&mut k);
                scanned.insert(k);
            });
            if at == 0 {
                break;
            }
        }
        assert_eq!(scanned, old);
        let some = db.random(&s, &mut r, |r| {
            let mut k = vec![];
            r.put_key(&mut k);
            k
        });
        assert_eq!(some.is_some_and(|k| old.contains(&k)), round > 0);
        s.epochs.leave(0);
        let (x, _) = s.snapshot(1, || ()).unwrap();
        for i in 0..round + 20 {
            locked(&s, &mut l, 0, &name(i), |db, l, key| match i % 3 {
                0 => db.set(&s, l, key, b"new", 0),
                _ => drop(db.remove(&s, l, key)),
            });
        }
        let mut saved = HashSet::new();
        while x.next(
            &s,
            |_, r, v| {
                let mut k = vec![];
                r.put_key(&mut k);
                assert!(matches!(v, View::Str(b"old")) && saved.insert(k));
            },
            |_, _| (),
        ) {}
        s.end_snapshot(1, x);
        assert_eq!(saved, old);
        for i in 0..round + 20 {
            locked(&s, &mut l, 0, &name(i), |db, l, key| db.remove(&s, l, key));
        }
        assert_eq!((s.db(0).len(), s.db(0).next_busy(0)), (0, None));
        s.tidy(&mut l, now());
    }
}

/// Values stay as they were written when that is asked for, and become small when it no longer is.
#[test]
fn packs_only_when_it_may() {
    let s = Store::new(1, 1, 1 << 30, false);
    let mut l = s.local(0);
    let value =
        |i: u64| format!("{{\"user\":{i},\"plan\":\"business\",\"country\":\"Indonesia\",\"active\":true}}").repeat(3);
    for i in 0..30_000 {
        locked(&s, &mut l, 0, format!("u:{i}").as_bytes(), |db, l, k| db.set(&s, l, k, value(i).as_bytes(), 0));
    }
    locked(&s, &mut l, 0, b"large", |db, l, k| db.set(&s, l, k, value(1).repeat(500).as_bytes(), 0));
    let (before, mut at) = (s.live(), now());
    let mut work = |l: &mut Local| {
        for _ in 0..400 {
            at += 60;
            s.tidy(l, at);
        }
    };
    s.tidy.plain.store(true, Relaxed);
    work(&mut l);
    assert_eq!(s.live(), before);
    s.tidy.plain.store(false, Relaxed);
    work(&mut l);
    println!("{before} bytes, then {}", s.live());
    assert!(s.live() < before / 2);
    s.epochs.enter(0);
    for i in 0..30_000 {
        let k = format!("u:{i}").into_bytes();
        let is = |v: Option<(View, u64)>| matches!(v, Some((View::Str(b), 0)) if b == value(i).as_bytes());
        assert!(s.db(0).read(&s, &s.key(&k), 0, false, is));
    }
    s.epochs.leave(0);
}

/// The memory of the index comes back when its keys have gone: all of it when they were evicted, because others may need
/// it now, and all but a little when they were deleted, because their like may come again.
#[test]
fn an_empty_index_is_small() {
    let s = Store::new(1, 1, 1 << 30, false);
    let (mut l, mut p) = (s.local(0), Picks::default());
    let index = |s: &Store| s.db(0).segments().iter().map(|g| g.footprint()).sum::<usize>();
    let empty = index(&s);
    for keys in [500, 30_000] {
        let fill = |l: &mut Local| {
            (0..keys).for_each(|i| {
                locked(&s, l, 0, format!("key:{i}").as_bytes(), |db, l, k| db.set(&s, l, k, b"v", 0));
            });
            index(&s)
        };
        let full = fill(&mut l);
        assert!(full > empty + keys * 8, "{full} bytes for {keys} keys");
        assert_eq!(evict(&s, &mut l, &mut p, Rule::Reads, false, 0), Some(keys));
        assert_eq!((s.db(0).len(), index(&s)), (0, empty));
        fill(&mut l);
        for i in 0..keys {
            assert!(locked(&s, &mut l, 0, format!("key:{i}").as_bytes(), |db, l, k| db.remove(&s, l, k)));
        }
        let left = index(&s) - empty;
        assert!(left <= 64 * s.db(0).segments().len(), "{left} bytes are left of {full}");
        s.collect(&mut l, now());
    }
}
