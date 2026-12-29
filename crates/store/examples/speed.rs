//! Speed and memory of the store without a server: speed KEYS THREADS [value bytes]
use densor_store::bytes::Rng;
use densor_store::db::{Key, Store};
use densor_store::index::prefetch;
use densor_store::value::View;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering::*};
use std::time::{Duration, Instant};

mod prof;

#[cfg(feature = "jemalloc")]
#[global_allocator]
static ALLOC: tikv_jemallocator::Jemalloc = tikv_jemallocator::Jemalloc;

fn rss() -> f64 {
    let s = std::fs::read_to_string("/proc/self/statm").unwrap();
    s.split(' ').nth(1).unwrap().parse::<f64>().unwrap() * 4096.0
}
/// Processor time in seconds (own, kernel) and page faults so far.
fn usage() -> [f64; 3] {
    // SAFETY: the call fills the structure.
    let u = unsafe {
        let mut u: libc::rusage = std::mem::zeroed();
        libc::getrusage(libc::RUSAGE_SELF, &mut u);
        u
    };
    let s = |t: libc::timeval| t.tv_sec as f64 + t.tv_usec as f64 / 1e6;
    [s(u.ru_utime), s(u.ru_stime), u.ru_minflt as f64]
}
fn name(i: u64, b: &mut [u8; 16]) {
    b[..4].copy_from_slice(b"key:");
    let mut n = i;
    for c in b[4..].iter_mut().rev() {
        *c = b'0' + (n % 10) as u8;
        n /= 10;
    }
}
fn main() {
    let a: Vec<u64> = std::env::args().skip(1).map(|x| x.parse().unwrap()).collect();
    let (n, threads, size) = (a[0], a[1] as usize, a.get(2).copied().unwrap_or(64) as usize);
    let s = Store::new(threads + 2, 1, 188 << 30, false);
    let (stop, before) = (AtomicBool::new(false), rss());
    const BATCH: usize = 64;
    // `sets` in 100 commands write, the rest reads. With `count` every key once, else for two seconds.
    let run = |sets: u64, count: Option<u64>| {
        let (done, t, u) = (AtomicU64::new(0), Instant::now(), usage());
        std::thread::scope(|x| {
            for id in 0..threads {
                let (s, done) = (&s, &done);
                x.spawn(move || {
                    let (mut l, mut r) = (s.local(id), Rng::new(id as u64 + 99));
                    let (mut val, mut names, mut out) =
                        (vec![0u8; size], vec![[0u8; 16]; BATCH], Vec::<u8>::with_capacity(1 << 16));
                    let (mut i, mut ops) = (n / threads as u64 * id as u64, 0u64);
                    let end = count.map(|_| i + n / threads as u64);
                    loop {
                        if end.is_some_and(|e| i >= e)
                            || (end.is_none() && ops % 4096 == 0 && t.elapsed() > Duration::from_secs(2))
                        {
                            break;
                        }
                        for b in names.iter_mut() {
                            name(if end.is_some() { i } else { r.below(n) }, b);
                            i += 1;
                        }
                        s.epochs.enter(id);
                        let db = s.db(0);
                        let keys: [Key; BATCH] = std::array::from_fn(|j| {
                            let k = s.key(&names[j]);
                            prefetch(db.seg(k.h) as *const _ as *const u8);
                            k
                        });
                        if keys.iter().fold(false, |far, k| db.seg(k.h).prefetch(k.h) | far) {
                            keys.iter().for_each(|k| db.seg(k.h).prefetch_leaf(k.h));
                            keys.iter().for_each(|k| db.seg(k.h).prefetch_place(k.h));
                        }
                        keys.iter().for_each(|k| db.seg(k.h).prefetch_record(&s.arena, k.h));
                        for k in &keys {
                            if end.is_some() || r.below(100) < sets {
                                val.chunks_mut(8).for_each(|c| c.copy_from_slice(&r.next().to_le_bytes()[..c.len()]));
                                let seg = db.seg_of(k.h);
                                db.lock(s, seg, false);
                                db.set(s, &mut l, k, &val, 0);
                                db.unlock(seg, false);
                            } else {
                                db.read(s, k, 1, false, |v| {
                                    if let Some((View::Str(b), _)) = v { out.extend_from_slice(b) } else { panic!() }
                                });
                            }
                        }
                        out.clear();
                        s.epochs.leave(id);
                        s.collect(&mut l, 1);
                        ops += BATCH as u64;
                    }
                    done.fetch_add(ops, Relaxed);
                });
            }
        });
        let (ops, now) = (done.load(Relaxed) as f64, usage());
        let ns = |i: usize| (now[i] - u[i]) * 1e9 / ops;
        println!("    {:.0} ns own + {:.0} ns kernel for each command, {:.0} page faults", ns(0), ns(1), now[2] - u[2]);
        ops / t.elapsed().as_secs_f64() / 1e6
    };
    std::thread::scope(|x| {
        x.spawn(|| {
            let mut l = s.local(threads);
            while !stop.load(Relaxed) {
                if std::env::var("NOTIDY").is_ok()
                    || !s.tidy(&mut l, std::time::SystemTime::UNIX_EPOCH.elapsed().unwrap().as_millis() as u64)
                {
                    s.tidy.rest(Duration::from_millis(20));
                }
            }
        });
        let profile = std::env::var("PROF").is_ok();
        let run = |what: &str, sets, count| {
            if profile {
                prof::start();
            }
            let r = run(sets, count);
            if profile {
                prof::report(what);
            }
            r
        };
        let fill = run("fill", 100, Some(n));
        std::thread::sleep(Duration::from_millis(1500));
        let each = |x: f64| x / n as f64;
        println!("{n} keys, {threads} threads, {size} byte values: fill {fill:.1} M/s");
        println!(
            "bytes for each key: {:.1} in all, records {:.1}, index {:.1}",
            each(rss() - before),
            each(s.live() as f64),
            each(s.db(0).index_bytes() as f64)
        );
        println!("reads {:.1} M/s", run("reads", 0, None));
        println!("half writes {:.1} M/s", run("half", 50, None));
        println!("writes {:.1} M/s", run("writes", 100, None));
        stop.store(true, Relaxed);
    });
}
