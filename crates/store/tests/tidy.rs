//! The background work that threads take over from the background thread: they do it in short steps, between other
//! things, and others may change or empty everything in the meantime.
use densor_store::arena::BLOCK;
use densor_store::bytes::{Item, Rng};
use densor_store::db::{Local, Store};
use densor_store::map::Set;
use densor_store::tidy::Help;
use densor_store::value::View;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering::*};
use std::thread::{scope, sleep};
use std::time::{Duration, Instant};

mod common;
use common::{locked, now};

/// Always another value, whose length changes as well.
fn value(key: u64, turn: u64) -> Vec<u8> {
    let long = 30 + (key * 7 + turn * 131) % 200;
    format!("{key}:{turn}:{}", "x".repeat(long as usize)).into_bytes()
}
fn write(s: &Store, l: &mut Local, db: usize, key: u64, turn: u64) {
    locked(s, l, db, format!("key:{key}").as_bytes(), |db, l, k| db.set(s, l, k, &value(key, turn), 0));
}
fn is_there(s: &Store, l: &Local, db: usize, key: u64, turn: u64) {
    s.epochs.enter(l.id);
    let k = format!("key:{key}").into_bytes();
    s.db(db).read(s, &s.key(&k), 0, false, |v| {
        assert!(matches!(v, Some((View::Str(b), 0)) if b == value(key, turn)), "key {key} is wrong")
    });
    s.epochs.leave(l.id);
}
fn blocks(s: &Store) -> usize {
    s.arena.in_use.load(Relaxed) as usize
}
/// Lets the background thread work until there is nothing left to do.
fn clean(s: &Store, l: &mut Local) {
    let mut quiet = 0;
    while quiet < 5 {
        quiet = if s.tidy(l, now()) { 0 } else { quiet + 1 };
        sleep(Duration::from_millis(if quiet > 0 { 60 } else { 0 }));
    }
}

/// There is no background thread at all. Threads that write as fast as they can clear away what they leave behind.
#[test]
fn threads_that_write_clean_up_alone() {
    const KEYS: u64 = 50_000;
    let s = Store::new(4, 1, 1 << 30, false);
    let (most, turns) = (AtomicU64::new(0), 60);
    scope(|x| {
        for id in 0..4 {
            let (s, most) = (&s, &most);
            x.spawn(move || {
                let mut l = s.local(id);
                for turn in 0..turns {
                    for key in (id as u64 * KEYS / 4..(id as u64 + 1) * KEYS / 4).step_by(1) {
                        write(s, &mut l, 0, key, turn);
                        let much = s.tidy.press.load(Relaxed) > 0 || s.is_helping(&l);
                        if key % 16 == 0 && (much || key % 4096 == 0) {
                            s.help(&mut l, now(), Help::CLEAN);
                        }
                        if key % 64 == 0 {
                            s.collect(&mut l, now());
                        }
                    }
                    most.fetch_max(blocks(s) as u64, Relaxed);
                }
                while s.is_helping(&l) {
                    s.help(&mut l, now(), Help::CLEAN);
                }
                s.collect(&mut l, now());
            });
        }
    });
    let (l, live) = (s.local(0), s.live() as usize);
    (0..KEYS).for_each(|key| is_there(&s, &l, 0, key, turns - 1));
    // Without that it would be 60 times as much as is alive.
    println!("{} MB alive, at most {} MB in blocks", live >> 20, most.load(Relaxed) * 2);
    assert!(most.load(Relaxed) as usize * BLOCK < live * 3 / 2 + 80 * BLOCK / 2, "dead records pile up");
}

/// What a thread wrote before it became quiet lies in a block that is still its own.
#[test]
fn a_block_of_a_quiet_thread_is_cleaned() {
    let s = Store::new(2, 1, 1 << 30, false);
    let (mut a, mut b) = (s.local(0), s.local(1));
    // Not as much as a block holds.
    let n = 7000;
    (0..n).for_each(|key| write(&s, &mut a, 0, key, 0));
    let first = s.arena.newest();
    for turn in 1..4 {
        (0..n).for_each(|key| write(&s, &mut b, 0, key, turn));
    }
    clean(&s, &mut b);
    let live = s.live() as usize;
    assert!(
        s.arena.newest() > first && blocks(&s) * BLOCK <= live + 3 * BLOCK,
        "{} blocks for {live} bytes",
        blocks(&s)
    );
    // The thread goes on, with a block that is new or has long been somebody else's.
    (0..n).step_by(2).for_each(|key| write(&s, &mut a, 0, key, 9));
    (0..n).for_each(|key| is_there(&s, &a, 0, key, if key % 2 == 0 { 9 } else { 3 }));
    clean(&s, &mut b);
    (0..n).for_each(|key| is_there(&s, &a, 0, key, if key % 2 == 0 { 9 } else { 3 }));
}

/// A database is emptied while threads are in the middle of blocks that belong to it, and others fill new ones.
#[test]
fn databases_go_while_threads_clean_them() {
    let (s, stop, met) = (Store::new(5, 2, 1 << 30, false), AtomicBool::new(false), AtomicU64::new(0));
    // Whoever reads from a block that was given back too early finds nothing but this.
    s.arena.poison.store(true, Relaxed);
    scope(|x| {
        for id in 1..4 {
            let (s, stop, met) = (&s, &stop, &met);
            x.spawn(move || {
                let mut l = s.local(id);
                while !stop.load(Relaxed) {
                    let what = if id == 1 { Help::CLEAN } else { Help::ALL };
                    let did = s.help(&mut l, now(), what) | s.free_some(&l, 100_000);
                    if s.is_helping(&l) && s.flushes.load(Relaxed) % 2 == 1 {
                        met.fetch_add(1, Relaxed);
                    }
                    s.collect(&mut l, now());
                    if !did {
                        std::thread::yield_now();
                    }
                }
                while s.is_helping(&l) {
                    s.help(&mut l, now(), Help::ALL);
                }
                s.collect(&mut l, now());
            });
        }
        let mut l = s.local(0);
        let (keys, begin) = (30_000, Instant::now());
        // The other database stays. Its records must survive all this.
        (0..keys).for_each(|key| write(&s, &mut l, 1, key, 0));
        let mut r = Rng::new(3);
        for round in 0..40 {
            for turn in 0..3 {
                (0..keys).for_each(|key| write(&s, &mut l, 0, key, turn));
                (0..keys).step_by(3).for_each(|key| write(&s, &mut l, 1, key, round * 3 + turn));
                s.collect(&mut l, now());
            }
            sleep(Duration::from_micros(r.below(3000)));
            let world = s.epochs.stop_world(0);
            s.flush(0);
            drop(world);
            assert_eq!(s.db(0).len(), 0);
            (0..keys)
                .step_by(97)
                .for_each(|key| is_there(&s, &l, 1, key, if key % 3 == 0 { round * 3 + 2 } else { 0 }));
        }
        stop.store(true, Relaxed);
        println!("40 rounds in {:.2?}, {} times in the middle of a block", begin.elapsed(), met.load(Relaxed));
    });
    assert!(met.load(Relaxed) > 0, "nobody was in the middle of a block");
    let mut l = s.local(4);
    clean(&s, &mut l);
    (0..30_000).for_each(|key| is_there(&s, &l, 1, key, if key % 3 == 0 { 119 } else { 0 }));
    let live = s.live() as usize;
    assert!(blocks(&s) * BLOCK <= live * 5 / 4 + 12 * BLOCK, "{} blocks for {live} bytes", blocks(&s));
}

/// Two threads with nothing else to do pack what a third one writes. The background thread only ends the lessons.
#[test]
fn idle_threads_pack() {
    let (s, stop) = (Store::new(4, 1, 1 << 30, false), AtomicBool::new(false));
    let n = 150_000u64;
    let text = |i: u64| {
        let (a, b) = (i.wrapping_mul(0x9E37_79B9_7F4A_7C15) >> 40, i * 7919 % 100_003);
        format!(
            "{{\"id\":{i},\"owner\":\"user-{a}\",\"state\":\"active\",\"amount\":{b},\"currency\":\"IDR\",\"note\":\"none\"}}"
        )
    };
    scope(|x| {
        for id in 1..3 {
            let (s, stop) = (&s, &stop);
            x.spawn(move || {
                let mut l = s.local(id);
                while !stop.load(Relaxed) {
                    if !s.help(&mut l, now(), Help::ALL) {
                        sleep(Duration::from_micros(200));
                    }
                    s.collect(&mut l, now());
                }
                while s.is_helping(&l) {
                    s.help(&mut l, now(), Help::ALL);
                }
            });
        }
        let mut l = s.local(0);
        let mut raw = 0;
        for i in 0..n {
            let (k, v) = (format!("order:{i}"), text(i));
            raw += v.len();
            locked(&s, &mut l, 0, k.as_bytes(), |db, l, k| db.set(&s, l, k, v.as_bytes(), 0));
            if i % 1000 == 0 {
                s.collect(&mut l, now());
                sleep(Duration::from_millis(1));
            }
        }
        let begin = Instant::now();
        while s.live() as usize > raw * 6 / 10 {
            assert!(begin.elapsed().as_secs() < 20, "{} bytes of {raw} are left", s.live());
            s.tidy(&mut s.local(3), now());
            sleep(Duration::from_millis(5));
        }
        println!("{raw} bytes became {} in {:.2?} after the last one was written", s.live(), begin.elapsed());
        stop.store(true, Relaxed);
    });
    s.epochs.enter(0);
    for i in 0..n {
        let k = format!("order:{i}").into_bytes();
        s.db(0).read(&s, &s.key(&k), 0, false, |v| {
            assert!(matches!(v, Some((View::Str(b), 0)) if b == text(i).as_bytes()))
        });
    }
    s.epochs.leave(0);
}

/// The cleaner is in the middle of its work when a snapshot begins, and goes on. Then the large values whose records it
/// moved change, or go. The snapshot still holds what was there when it began.
#[test]
fn a_snapshot_keeps_large_values_whose_records_move() {
    // The cleaner may just have finished a block when the snapshot begins, and then it moves nothing until the end of it.
    assert!((0..20).any(|_| cleaned_during_a_snapshot()), "no record was moved while the snapshot ran");
}
fn cleaned_during_a_snapshot() -> bool {
    const LARGE: usize = 200;
    let s = Store::new(1, 1, 1 << 30, false);
    let mut l = s.local(0);
    let name = |i: usize| format!("set:{i}").into_bytes();
    let grow = |l: &mut Local, i: usize, members: std::ops::Range<usize>| {
        locked(&s, l, 0, &name(i), |db, l, k| {
            db.update::<Set, _>(&s, l, k, 0, |t, _| {
                members.for_each(|m| {
                    t.add(Item::new(format!("member:{m}").as_bytes()));
                })
            })
            .unwrap()
        })
    };
    let places = |l: &Local| -> Vec<usize> {
        s.epochs.enter(l.id);
        let p = (0..LARGE).map(|i| s.db(0).head(&s, &s.key(&name(i)), 0, false).unwrap().p as usize).collect();
        s.epochs.leave(l.id);
        p
    };
    let moved = |a: &[usize], b: &[usize]| a.iter().zip(b).filter(|(a, b)| a != b).count();
    // They lie between small records that are all replaced, so that their blocks are worth cleaning.
    for i in 0..LARGE {
        grow(&mut l, i, 0..500);
        (0..400).for_each(|key| write(&s, &mut l, 0, (i * 400 + key) as u64, 0));
    }
    (0..LARGE * 400).for_each(|key| write(&s, &mut l, 0, key as u64, 1));
    let first = places(&l);
    while moved(&first, &places(&l)) == 0 {
        s.tidy(&mut l, now());
    }
    let before = places(&l);
    let (snap, _) = s.snapshot(0, || ()).unwrap();
    clean(&s, &mut l);
    if moved(&before, &places(&l)) == 0 {
        s.end_snapshot(0, snap);
        return false;
    }
    for i in 0..LARGE {
        if i % 2 == 0 {
            grow(&mut l, i, 500..520)
        } else {
            assert!(locked(&s, &mut l, 0, &name(i), |db, l, k| db.remove(&s, l, k)));
        }
    }
    let mut sizes = vec![];
    while snap.next(
        &s,
        |_, _, v| {
            if let View::Set(x) = v {
                sizes.push(x.len())
            }
        },
        |_, _| (),
    ) {}
    s.end_snapshot(0, snap);
    assert_eq!(sizes, vec![500; LARGE], "the snapshot holds what came after it");
    true
}
