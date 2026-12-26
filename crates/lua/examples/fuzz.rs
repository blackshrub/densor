//! Looks for panics, hangs and lost objects.
//! `fuzz run SECONDS [SEED]` runs damaged versions of the test scripts on eight threads. A worker
//! that hangs leaves its scripts in a file for `fuzz replay FILE`.
//! `fuzz stress` repeats the test scripts with so little memory that the collector never rests.
//! `fuzz probe N` runs line N of `hostile.txt` and shows what it cost.
use densor_lua::redis::{Reply, from_lua};
use densor_lua::{Host, Limits, Value, Vm};
use std::any::Any;
use std::cell::RefCell;
use std::collections::BTreeMap;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::Mutex;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

/// Values on the edge of what the libraries accept.
const EDGES: &[&str] = &[
    "0",
    "-1",
    "1",
    "32",
    "255",
    "256",
    "1e308",
    "(0/0)",
    "(1/0)",
    "-2^31",
    "2^31",
    "2^32",
    "2^53",
    "-2^63",
    "nil",
    "''",
    "{}",
    "true",
    "('x'):rep(300)",
    "function(...) return ... end",
    "setmetatable({},{__index=error})",
    "...",
];

thread_local! {
    static PANIC: RefCell<String> = const { RefCell::new(String::new()) };
}

static LAST: Mutex<String> = Mutex::new(String::new());

/// Stops a script when its time is over.
struct Deadline(Instant);

impl Host for Deadline {
    fn on_hook(&mut self) -> Result<(), String> {
        if Instant::now() < self.0 { Ok(()) } else { Err("killed".into()) }
    }
    fn as_any(&mut self) -> &mut dyn Any {
        self
    }
}

fn run(vm: &mut Vm, src: &str, millis: u64) -> Result<Reply, String> {
    let mut host = Deadline(Instant::now() + Duration::from_millis(millis));
    let r = match vm.compile("@user_script", src.as_bytes()) {
        Ok(f) => {
            let r = vm.call(&f, &[], &mut host);
            vm.release(f);
            r
        }
        Err(e) => Err(e),
    };
    match r {
        Ok(v) => Ok(from_lua(vm, v.first().copied().unwrap_or(Value::Nil), 3)),
        Err(e) => Err(String::from_utf8_lossy(&vm.error_text(&e)).into_owned()),
    }
}

fn corpus() -> Vec<String> {
    let mut all: Vec<String> = include_str!("exprs.txt").lines().map(|l| format!("return {l}")).collect();
    all.extend(include_str!("code.txt").lines().map(str::to_string));
    all.extend(include_str!("scripts.txt").split("----").map(str::to_string));
    all.retain(|s| !s.trim().is_empty());
    all
}

fn tokens(s: &str) -> Vec<&str> {
    let word = |c: u8| c.is_ascii_alphanumeric() || c == b'_';
    let (b, mut out, mut i) = (s.as_bytes(), Vec::new(), 0);
    while i < b.len() {
        let from = i;
        i += 1;
        while i < b.len() && (!s.is_char_boundary(i) || word(b[from]) && word(b[i])) {
            i += 1;
        }
        out.push(&s[from..i]);
    }
    out
}

fn pick(rng: &mut u64, n: usize) -> usize {
    *rng ^= *rng << 13;
    *rng ^= *rng >> 7;
    *rng ^= *rng << 17;
    (*rng >> 11) as usize % n
}

fn damage(rng: &mut u64, pool: &[Vec<&str>]) -> String {
    let mut t = pool[pick(rng, pool.len())].clone();
    for _ in 0..=pick(rng, 4) {
        let len = t.len();
        if len == 0 {
            break;
        }
        let i = pick(rng, len);
        let edge = EDGES[pick(rng, EDGES.len())];
        match pick(rng, 7) {
            0 => t[i] = edge,
            1 => {
                let end = (i + 1 + pick(rng, 8)).min(len);
                t.drain(i..end);
            }
            2 => {
                let word = t[i];
                t.insert(pick(rng, len), word);
            }
            3 => t.swap(i, pick(rng, len)),
            4 => {
                let other = &pool[pick(rng, pool.len())];
                let from = pick(rng, other.len());
                let end = (from + 1 + pick(rng, 12)).min(other.len());
                drop(t.splice(i..i, other[from..end].iter().copied()));
            }
            _ => {
                let number = (0..len).map(|k| (i + k) % len).find(|&j| t[j].as_bytes()[0].is_ascii_digit());
                if let Some(j) = number {
                    t[j] = edge;
                }
            }
        }
    }
    t.concat()
}

fn small() -> Vm {
    Vm::new(Limits { memory: 16 << 20, ..Limits::default() })
}

fn show(r: &Result<Reply, String>) -> String {
    match r {
        Ok(Reply::Bulk(b)) => format!("Bulk {:?}", String::from_utf8_lossy(b)),
        r => format!("{r:?}"),
    }
}

fn fuzz(seconds: usize, seed: u64) {
    let texts = corpus();
    let pool: Vec<Vec<&str>> = texts.iter().map(|t| tokens(t)).collect();
    let end = Instant::now() + Duration::from_secs(seconds as u64);
    let found = Mutex::new(BTreeMap::<String, (String, String)>::new());
    // What a worker has run in its present interpreter, and how much it has run in all.
    let workers: Vec<(Mutex<Vec<String>>, AtomicU64)> = (0..8).map(|_| Default::default()).collect();
    std::panic::set_hook(Box::new(|i| {
        let text = i.to_string().replace('\n', " ");
        LAST.lock().unwrap().clone_from(&text);
        PANIC.set(text);
    }));
    let report = || {
        let found = found.lock().unwrap();
        for (at, (what, src)) in found.iter() {
            let src: String = src.chars().take(240).collect();
            println!("PANIC {at} {what:.200}\n  {src:?}");
        }
        let runs: u64 = workers.iter().map(|w| w.1.load(Ordering::Relaxed)).sum();
        println!("{runs} runs, {} places that panic, peak {} MB", found.len(), peak());
    };
    std::thread::scope(|s| {
        let mut threads = Vec::new();
        for (id, (log, runs)) in workers.iter().enumerate() {
            let (pool, found) = (&pool, &found);
            let last = std::env::temp_dir().join(format!("fuzz-{id}.lua"));
            let work = move || {
                let mut rng = 0x9E37_79B9_7F4A_7C15 ^ ((seed * 8 + id as u64 + 1) << 32);
                while Instant::now() < end {
                    let mut vm = small();
                    log.lock().unwrap().clear();
                    for _ in 0..50 {
                        let src = damage(&mut rng, pool);
                        // The only trace that a stack overflow leaves.
                        let _ = std::fs::write(&last, &src);
                        log.lock().unwrap().push(src.clone());
                        let quiet = pick(&mut rng, 4) == 0;
                        let r = catch_unwind(AssertUnwindSafe(|| {
                            let _ = run(&mut vm, &src, 20);
                            if quiet {
                                vm.rest();
                            }
                        }));
                        runs.fetch_add(1, Ordering::Relaxed);
                        if r.is_err() {
                            let what = PANIC.take();
                            let at = what.split_whitespace().nth(2).unwrap_or("?").to_string();
                            let mut found = found.lock().unwrap();
                            if found.get(&at).is_none_or(|f| f.1.len() > src.len()) {
                                found.insert(at, (what, src));
                            }
                            break;
                        }
                    }
                }
            };
            let thread = std::thread::Builder::new().stack_size(2 << 20).spawn_scoped(s, work);
            threads.push(thread.expect("thread"));
        }
        // A worker that stands still is in native code that never calls the hook.
        let mut seen = [(0, Instant::now(), false); 8];
        while Instant::now() < end {
            std::thread::sleep(Duration::from_millis(200));
            for (id, seen) in seen.iter_mut().enumerate() {
                let runs = workers[id].1.load(Ordering::Relaxed);
                if runs != seen.0 {
                    *seen = (runs, Instant::now(), false);
                } else if !seen.2 && seen.1.elapsed() > Duration::from_secs(4) {
                    seen.2 = true;
                    let log = workers[id].0.lock().unwrap();
                    let file = std::env::temp_dir().join(format!("fuzz-hang-{id}.txt"));
                    let _ = std::fs::write(&file, log.join("\n----\n"));
                    let what = if threads[id].is_finished() { "DEAD" } else { "HANG" };
                    println!("{what} {} {:?} {}", file.display(), log.last(), LAST.lock().unwrap());
                }
            }
        }
        if seen.iter().any(|s| s.2) {
            report();
            std::process::exit(3);
        }
    });
    report();
}

fn replay(file: &str) {
    let mut vm = small();
    let scripts = std::fs::read_to_string(file).expect("a file with scripts");
    for src in scripts.split("\n----\n") {
        println!("{:.100}", show(&run(&mut vm, src, 20)));
    }
}

fn stress() {
    let base = Vm::new(Limits::default()).memory_used();
    let (mut same, mut full, mut bad) = (0, 0, 0);
    for src in corpus() {
        let want = show(&run(&mut Vm::new(Limits::default()), &src, 5000));
        for slack in [6 << 10, 20 << 10, 100 << 10] {
            let mut vm = Vm::new(Limits { memory: base + slack, ..Limits::default() });
            let got = show(&run(&mut vm, &src, 5000));
            if got == want {
                same += 1;
            } else if got.contains("not enough memory") {
                full += 1;
            } else {
                bad += 1;
                println!("{slack} {src:.110}\n  want {want:.140}\n  got  {got:.140}");
            }
        }
    }
    println!("stress over {base} bytes: {same} same, {full} out of memory, {bad} differ");
}

fn probe(n: usize) {
    let src = include_str!("hostile.txt").lines().nth(n).expect("a line of hostile.txt");
    let start = Instant::now();
    let mut vm = Vm::new(Limits { memory: 64 << 20, ..Limits::default() });
    let text = match run(&mut vm, src, 1000) {
        Ok(Reply::Bulk(b)) if b.len() > 60 => format!("Bulk of {}", b.len()),
        Ok(Reply::Array(a)) => format!("Array of {}", a.len()),
        r => show(&r),
    };
    println!("{n} {} ms {} MB {text:.90}", start.elapsed().as_millis(), peak());
}

/// The most memory this process has used, in MB.
fn peak() -> usize {
    let status = std::fs::read_to_string("/proc/self/status").unwrap_or_default();
    let line = status.lines().find_map(|l| l.strip_prefix("VmHWM:"));
    line.and_then(|l| l.trim().trim_end_matches(" kB").parse::<usize>().ok()).unwrap_or(0) / 1024
}

fn main() {
    let args: Vec<String> = std::env::args().collect();
    let mode = args.get(1).map_or("run", String::as_str);
    let n = args.get(2).and_then(|n| n.parse().ok()).unwrap_or(10);
    let file = args.get(2).map_or("", String::as_str);
    let seed = args.get(3).and_then(|n| n.parse().ok()).unwrap_or(0);
    std::thread::scope(|s| {
        // No more stack than a server thread may have.
        let job = move || match mode {
            "stress" => stress(),
            "probe" => probe(n),
            "replay" => replay(file),
            _ => fuzz(n, seed),
        };
        let small = std::thread::Builder::new().stack_size(2 << 20);
        small.spawn_scoped(s, job).expect("thread").join().expect("no panic");
    });
}
