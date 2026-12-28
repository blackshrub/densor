//! The main thread: new connections, what happens ten times in a second, and the end of the server.
use crate::client::Info;
use crate::exec::Why;
use crate::net::Mail;
use crate::server::{Pause, gate, helper, srv};
use crate::{clock, cmd, config, log, memory, mirror, net, repl, save, text};
use std::sync::Mutex;
use std::sync::atomic::{AtomicI32, AtomicPtr, AtomicU64, Ordering::*};

/// How the server shall end.
#[derive(Default, Clone, Copy)]
pub struct Ending {
    /// Save, do not save, or save when save points are set.
    pub save: Option<bool>,
    /// Without waiting for replicas.
    pub now: bool,
    /// Also when something goes wrong.
    pub force: bool,
}
static REQUEST: Mutex<Option<Ending>> = Mutex::new(None);
/// Until when to wait for replicas, in milliseconds since 1970.
static UNTIL: AtomicU64 = AtomicU64::new(0);
static SIGNAL: AtomicI32 = AtomicI32::new(0);
static WAKE: AtomicI32 = AtomicI32::new(-1);

/// Lets the main thread look around at once.
pub fn wake() {
    let one = 1u64;
    // SAFETY: also used by the signal handler, where `write` is allowed.
    unsafe { libc::write(WAKE.load(Relaxed), &one as *const u64 as *const _, 8) };
}
pub fn end(e: Ending) {
    let mut r = REQUEST.lock().unwrap();
    if r.is_none() {
        *r = Some(e);
    }
    drop(r);
    wake();
}
/// SHUTDOWN ABORT. False when no end is planned.
pub fn go_on() -> bool {
    if REQUEST.lock().unwrap().take().is_none() {
        return false;
    }
    log::note("Shutdown manually aborted.");
    stay();
    true
}
pub fn left() -> Option<u64> {
    let t = UNTIL.load(Relaxed);
    (t != 0).then(|| t.saturating_sub(clock::now_ms()))
}
/// The server does not end after all: commands go on, and who asked for the end hears about it.
fn stay() {
    let sv = srv();
    UNTIL.store(0, Relaxed);
    // The next signal counts like the first one, also when it is here already.
    let _ = SIGNAL.compare_exchange(-1, 0, SeqCst, SeqCst);
    sv.pause.end(clock::now_ms(), Some(Pause::END));
    sv.log.go_on();
    sv.group.reopen();
    let mine = |i: &Info| i.waiter.lock().unwrap().clone().filter(|w| w.why == Why::End);
    for i in sv.awake() {
        if let Some(w) = mine(&i).filter(|w| w.cancel()) {
            let b = w.answer(Some("ERR Errors trying to SHUTDOWN. Check logs."));
            sv.mail[i.thread()].put(Mail::Woken { id: i.id, b, sent: 0 });
        }
    }
}
extern "C" fn on_signal(n: libc::c_int) {
    if SIGNAL.swap(n, SeqCst) != 0 && n == libc::SIGINT {
        // SAFETY: a handler may call both. The name stays for good.
        unsafe {
            libc::unlink(TEMP.load(SeqCst));
            libc::_exit(1);
        }
    }
    wake();
}
/// The file of a save that goes on. The working folder is the one it is in.
static TEMP: AtomicPtr<libc::c_char> = AtomicPtr::new(c"".as_ptr() as *mut _);
pub fn catch_signals() {
    let temp = std::ffi::CString::new(format!("temp-{}.rdb", std::process::id())).unwrap();
    TEMP.store(temp.into_raw(), SeqCst);
    // SAFETY: plain calls. The handler only uses what is allowed there.
    unsafe {
        WAKE.store(libc::eventfd(0, libc::EFD_CLOEXEC | libc::EFD_NONBLOCK), SeqCst);
        libc::signal(libc::SIGPIPE, libc::SIG_IGN);
        libc::signal(libc::SIGHUP, libc::SIG_IGN);
        // A file that may not grow any more gives an error to the one who writes, and not the end of the server.
        libc::signal(libc::SIGXFSZ, libc::SIG_IGN);
        for n in [libc::SIGTERM, libc::SIGINT] {
            let mut a: libc::sigaction = std::mem::zeroed();
            a.sa_sigaction = on_signal as *const () as usize;
            libc::sigaction(n, &a, std::ptr::null_mut());
        }
    }
}
/// Raises the limit for open files as far as `maxclients` needs. Returns for how many clients it is enough.
pub fn allow_files() -> i64 {
    const OWN: u64 = 32 + 1024;
    let want = config::MAX_CLIENTS.get() as u64 + OWN;
    // SAFETY: the calls read and write a structure of ours.
    unsafe {
        let mut r: libc::rlimit = std::mem::zeroed();
        libc::getrlimit(libc::RLIMIT_NOFILE, &mut r);
        if r.rlim_cur < want {
            let up = libc::rlimit { rlim_cur: want, rlim_max: r.rlim_max.max(want) };
            if libc::setrlimit(libc::RLIMIT_NOFILE, &up) != 0 {
                let up = libc::rlimit { rlim_cur: r.rlim_max.min(want), rlim_max: r.rlim_max };
                libc::setrlimit(libc::RLIMIT_NOFILE, &up);
            }
            libc::getrlimit(libc::RLIMIT_NOFILE, &mut r);
        }
        (r.rlim_cur.saturating_sub(OWN)).min(i64::MAX as u64) as i64
    }
}
/// Tells the kernel how soon this process may go when the memory of the machine is short.
pub fn oom_score() -> Result<(), String> {
    static FIRST: std::sync::OnceLock<i64> = std::sync::OnceLock::new();
    let sv = srv();
    const PATH: &str = "/proc/self/oom_score_adj";
    let first =
        *FIRST.get_or_init(|| std::fs::read_to_string(PATH).ok().and_then(|t| t.trim().parse().ok()).unwrap_or(0));
    let t = sv.config.text("oom-score-adj-values");
    let v: Vec<i64> = t.split_whitespace().filter_map(|w| w.parse().ok()).collect();
    let own = v.get(sv.has(gate::REPLICA) as usize).copied().unwrap_or(0);
    static CHANGED: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);
    let n = match sv.config.text("oom-score-adj").as_str() {
        "no" if !CHANGED.swap(false, SeqCst) => return Ok(()),
        "no" => first,
        "absolute" => own,
        _ => first + own,
    };
    CHANGED.store(sv.config.text("oom-score-adj") != "no", SeqCst);
    std::fs::write(PATH, n.clamp(-1000, 1000).to_string()).map_err(|e| {
        log::warn(&format!("Unable to write oom_score_adj: {}", text::os(&e)));
        "Failed to apply new oom_score_adj configuration, check server logs.".into()
    })
}
/// Time spent on regular work, in ticks.
pub static BUSY: AtomicU64 = AtomicU64::new(0);
/// Ten times in a second.
fn tick() {
    let start = clock::ticks();
    work();
    BUSY.fetch_add(clock::ticks().wrapping_sub(start), Relaxed);
}
fn work() {
    let (sv, now) = (srv(), clock::now_ms());
    if cmd::debug::NO_CRON.load(Relaxed) {
        return;
    }
    let calls = sv.stats.iter().map(|s| s.all().map(|x| x.calls.get()).sum::<u64>()).sum();
    let (copied_in, copied_out) = repl::bytes();
    // Of one worker, on average.
    let turns = sv.sum(|s| &s.turns) / sv.workers as u64;
    sv.rates.sample(now, [calls, sv.sum(|s| &s.net_in), sv.sum(|s| &s.net_out), copied_in, copied_out, turns]);
    memory::used();
    crate::machine::look();
    sv.pause.end(now, None);
    save::cron();
    crate::tls::look_again();
    sv.log.cron();
    repl::cron();
    sv.tracking.rest();
    memory::purge_loose();
}
/// Takes new connections. Waits for them, or for a call to look around, at most this long.
fn look(ms: i32) {
    let mut p: Vec<libc::pollfd> = net::LISTENERS
        .lock()
        .unwrap()
        .iter()
        .map(|l| l.fd)
        .chain([WAKE.load(Relaxed)])
        .map(|fd| libc::pollfd { fd, events: libc::POLLIN, revents: 0 })
        .collect();
    // SAFETY: the list lives through the call.
    unsafe { libc::poll(p.as_mut_ptr(), p.len() as u64, ms) };
    let mut n = 0u64;
    // SAFETY: empties a counter of ours.
    unsafe { libc::read(WAKE.load(Relaxed), &mut n as *mut u64 as *mut _, 8) };
    let l = net::LISTENERS.lock().unwrap();
    l.iter().filter(|l| p.iter().any(|p| p.fd == l.fd && p.revents != 0)).for_each(net::take_new);
}
/// While this thread waits for others: who is new may bring the command that ends the wait.
fn meanwhile(_: densor_store::epoch::Pause) -> bool {
    look(0);
    if let Some(e) = *REQUEST.lock().unwrap()
        && e.save == Some(false)
        && srv().has(gate::BUSY)
    {
        leave();
    }
    false
}
/// The end while a script runs that cannot be stopped, and without a save.
fn leave() -> ! {
    crate::audit::end();
    remove_files();
    log::warn("Densor is now ready to exit, bye bye...");
    std::process::exit(0)
}
/// Runs until the server ends.
pub fn run() -> ! {
    let mut next = clock::mono_ms();
    densor_store::epoch::meanwhile(meanwhile);
    loop {
        look(next.saturating_sub(clock::mono_ms()).min(100) as i32);
        match SIGNAL.load(SeqCst) {
            0 | -1 => {}
            n => {
                let (name, item) = if n == libc::SIGINT {
                    ("SIGINT", "shutdown-on-sigint")
                } else {
                    ("SIGTERM", "shutdown-on-sigterm")
                };
                log::warn(&format!("Received {name} scheduling shutdown..."));
                let t = srv().config.text(item);
                let has = |w: &str| t.split_whitespace().any(|x| x == w);
                let save = if has("save") { Some(true) } else { has("nosave").then_some(false) };
                end(Ending { save, now: has("now"), force: has("force") });
                // A second one of the same kind counts again only after this one is over.
                SIGNAL.store(-1, SeqCst);
            }
        }
        let now = clock::mono_ms();
        if now >= next {
            tick();
            next = now.max(next + 100);
        }
        let r = *REQUEST.lock().unwrap();
        // What a signal asked for belongs to the work that DEBUG PAUSE-CRON holds up.
        let held = SIGNAL.load(SeqCst) == -1 && cmd::debug::NO_CRON.load(Relaxed);
        if let Some(e) = r.filter(|_| !held) {
            try_to_end(e);
        }
    }
}
fn try_to_end(e: Ending) {
    let (sv, now) = (srv(), clock::now_ms());
    if sv.has(gate::BUSY) {
        if e.save == Some(false) {
            leave();
        }
        // The script has to end first. One that changed something is not cut off in the middle.
        sv.scripts.stop();
        return;
    }
    let me = sv.workers + helper::MAIN;
    if UNTIL.load(Relaxed) == 0 {
        let secs = sv.config.num("shutdown-timeout") as u64;
        UNTIL.store(now + secs * 1000, Relaxed);
        if !e.now && secs > 0 && sv.group.on() && sv.failover.leave(me, secs * 1000) {
            log::note("Another server of the group takes over before this one ends.");
        }
        // From here on no write is answered that the last save would not hold.
        sv.pause.start(Pause::END, u64::MAX, false, Some(me));
        if !e.now && secs > 0 && repl::behind() > 0 {
            repl::ask_all(me);
            log::note("Waiting for replicas before shutting down.");
        }
        if !e.now && secs > 0 && mirror::behind() {
            log::note("Waiting for the mirror before shutting down.");
        }
    }
    if !e.now && now < UNTIL.load(Relaxed) && (repl::behind() > 0 || mirror::behind() || sv.failover.runs()) {
        return;
    }
    // Nobody can call it off any more.
    if REQUEST.lock().unwrap().take().is_none() {
        return;
    }
    repl::last_words();
    if finish(e, me) {
        log::warn("Densor is now ready to exit, bye bye...");
        std::process::exit(0);
    }
    log::warn("Errors trying to shut down the server. Check the logs for more information.");
    REQUEST.lock().unwrap().take();
    stay();
}
fn finish(e: Ending, me: usize) -> bool {
    let sv = srv();
    if sv.save.saves() {
        log::warn("There is a child saving an .rdb. Killing it!");
        save::stop();
        repl::stop();
    }
    if sv.log.rewriting() {
        // Without its first base the log is of no use, and the data would be lost.
        if sv.log.unborn() && !e.force {
            log::warn("Writing initial AOF, can't exit.");
            return false;
        }
        if sv.log.unborn() {
            log::warn("Writing initial AOF. Exit anyway.");
        }
        log::warn("There is a child rewriting the AOF. Killing it!");
        sv.log.stop_rewrite();
    }
    let closed = sv.group.close();
    let mut kept = sv.log.close() && config::APPEND_ONLY.on() && !sv.has(gate::LOADING);
    let mut wants = e.save.unwrap_or(!save::points().is_empty()) && !sv.has(gate::LOADING);
    if wants && e.save.is_none() && sv.has(gate::PARTIAL) && save::changes() == 0 {
        log::note("The data did not change since the start, so the last save stays as it is.");
        wants = false;
    }
    if wants {
        log::note("Saving the final RDB snapshot before exiting.");
        if !matches!(save::now(me), Some(Ok(()))) {
            if !e.force {
                log::warn("Error trying to save the DB, can't exit.");
                return false;
            }
            log::warn("Error trying to save the DB. Exit anyway.");
        } else {
            // With a log the next start does not look at this file.
            kept |= !config::APPEND_ONLY.on();
        }
    }
    if sv.group.on() && closed && kept {
        sv.group.ended(sv.feed.position());
    }
    if kept {
        mirror::ended();
    }
    crate::audit::end();
    remove_files();
    true
}
/// The last things before the end.
fn remove_files() {
    let sv = srv();
    // Who hears that this server ended must not reach it any more. The system would close these last.
    // SAFETY: nobody else uses the descriptors, and the list forgets them.
    for l in net::LISTENERS.lock().unwrap().drain(..) {
        unsafe { libc::close(l.fd) };
    }
    let pid = sv.config.text("pidfile");
    if !pid.is_empty() {
        log::note("Removing the pid file.");
        let _ = std::fs::remove_file(pid);
    }
    let path = sv.config.text("unixsocket");
    if !path.is_empty() {
        log::note("Removing the unix socket file.");
        let _ = std::fs::remove_file(path);
    }
}
