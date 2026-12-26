//! A small sampling profiler: a timer signal notes where the program is, `report` names the places with addr2line.
use std::collections::HashMap;
use std::sync::atomic::{AtomicUsize, Ordering::*};

const MOST: usize = 1 << 16;
static AT: [AtomicUsize; MOST] = [const { AtomicUsize::new(0) }; MOST];
static N: AtomicUsize = AtomicUsize::new(0);

extern "C" fn tick(_: i32, _: *mut libc::siginfo_t, ctx: *mut libc::c_void) {
    // SAFETY: the kernel hands a valid context to a handler with SA_SIGINFO.
    let ip = unsafe { (*(ctx as *const libc::ucontext_t)).uc_mcontext.gregs[libc::REG_RIP as usize] } as usize;
    let i = N.fetch_add(1, Relaxed);
    if i < MOST {
        AT[i].store(ip, Relaxed);
    }
}
pub fn start() {
    // SAFETY: plain system calls with valid arguments; the handler only touches atomics.
    unsafe {
        let mut a: libc::sigaction = std::mem::zeroed();
        a.sa_sigaction = tick as *const () as usize;
        a.sa_flags = libc::SA_SIGINFO | libc::SA_RESTART;
        libc::sigaction(libc::SIGPROF, &a, std::ptr::null_mut());
    }
    N.store(0, Relaxed);
    timer(997);
}
fn timer(us: i64) {
    let t = libc::timeval { tv_sec: 0, tv_usec: us };
    // SAFETY: as above.
    unsafe {
        libc::setitimer(libc::ITIMER_PROF, &libc::itimerval { it_interval: t, it_value: t }, std::ptr::null_mut())
    };
}
/// Prints the busiest functions and lines since `start`.
pub fn report(what: &str) {
    timer(0);
    let n = N.load(Relaxed).min(MOST);
    let maps = std::fs::read_to_string("/proc/self/maps").unwrap();
    let exe = std::env::current_exe().unwrap();
    let base = maps
        .lines()
        .find(|l| l.ends_with(exe.to_str().unwrap()))
        .map(|l| usize::from_str_radix(l.split('-').next().unwrap(), 16).unwrap())
        .unwrap_or(0);
    let mut hits: HashMap<usize, usize> = HashMap::new();
    AT[..n].iter().for_each(|a| *hits.entry(a.load(Relaxed)).or_default() += 1);
    let list: Vec<_> = hits.into_iter().collect();
    let out = std::process::Command::new("addr2line")
        .args(["-f", "-C", "-i", "-a", "-e"])
        .arg(&exe)
        .args(list.iter().map(|x| format!("{:x}", x.0.wrapping_sub(base))))
        .output()
        .unwrap();
    let text = String::from_utf8_lossy(&out.stdout).to_string();
    let (mut names, mut lines): (HashMap<String, usize>, HashMap<String, usize>) = Default::default();
    let mut i = 0;
    let mut rows = text.lines().peekable();
    while let Some(a) = rows.next() {
        if !a.starts_with("0x") {
            continue;
        }
        let (count, mut first, mut seen) = (list[i].1, true, vec![]);
        i += 1;
        while rows.peek().is_some_and(|l| !l.starts_with("0x")) {
            let f = rows.next().unwrap().to_string();
            let at =
                rows.next().unwrap_or("").rsplit('/').next().unwrap_or("").split(" (").next().unwrap_or("").to_string();
            if first {
                *lines.entry(format!("{at} {}", f.split("::").last().unwrap_or(""))).or_default() += count;
                first = false;
            }
            if !seen.contains(&f) {
                *names.entry(f.clone()).or_default() += count;
                seen.push(f);
            }
        }
    }
    println!("--- {what}: {n} samples");
    for (title, map, most) in [("functions, with what they call inline", names, 14), ("lines", lines, 16)] {
        let mut v: Vec<_> = map.into_iter().collect();
        v.sort_by_key(|x| std::cmp::Reverse(x.1));
        println!(
            "{title}: {}",
            v.iter()
                .take(most)
                .map(|x| format!("{:.0}% {}", x.1 as f64 * 100.0 / n.max(1) as f64, x.0))
                .collect::<Vec<_>>()
                .join(" | ")
        );
    }
}
