//! When the server fails by itself: it writes down what happened and where, and ends.
use crate::{clock, log, server};
use std::sync::atomic::{AtomicBool, Ordering::SeqCst};

static ONCE: AtomicBool = AtomicBool::new(false);

fn report(what: &str) {
    if ONCE.swap(true, SeqCst) {
        return;
    }
    let me = std::thread::current().name().unwrap_or("?").to_string();
    let (v, up) = (env!("CARGO_PKG_VERSION"), if server::ready() { clock::now_ms() } else { 0 });
    // The names of the functions take a moment. What is known without them is written first.
    log::warn(&format!("=== BUG REPORT START: Densor {v}, thread {me}, time {up} ===\n{what}"));
    let trace = std::backtrace::Backtrace::force_capture();
    log::warn(&format!(
        "------ STACK TRACE ------\n{trace}\n=== BUG REPORT END ===\n\
         Please send it to https://github.com/blackshrub/densor/issues with what the server was asked to do."
    ));
}
extern "C" fn on_fault(sig: i32, info: *mut libc::siginfo_t, _: *mut libc::c_void) {
    // SAFETY: the system gives a valid `info`. The fault may have left a lock behind that the report needs: then the
    // alarm ends the process.
    unsafe {
        libc::alarm(10);
        report(&format!("The server crashed by signal {sig} at address {:?}", (*info).si_addr()));
        // The handler is gone by now, so this ends the process the usual way.
        libc::raise(sig);
    }
}
/// Room for the report of the calling thread, also when its own stack is full. For threads that stay: it is never given
/// back, and takes no memory until it is used.
pub fn enter() {
    const ROOM: usize = 256 << 10;
    // SAFETY: new memory that nobody else has.
    unsafe {
        let how = libc::MAP_PRIVATE | libc::MAP_ANONYMOUS | libc::MAP_NORESERVE;
        let p = libc::mmap(std::ptr::null_mut(), ROOM, libc::PROT_READ | libc::PROT_WRITE, how, -1, 0);
        if p != libc::MAP_FAILED {
            libc::sigaltstack(&libc::stack_t { ss_sp: p, ss_flags: 0, ss_size: ROOM }, std::ptr::null_mut());
        }
    }
}
/// From now on a thread that fails ends the server: the others would only wait for it.
pub fn watch() {
    enter();
    std::panic::set_hook(Box::new(|i| {
        report(&i.to_string());
        std::process::abort();
    }));
    for sig in [libc::SIGSEGV, libc::SIGBUS, libc::SIGFPE, libc::SIGILL, libc::SIGABRT] {
        // SAFETY: the structure is filled as the system wants it.
        unsafe {
            let mut a: libc::sigaction = std::mem::zeroed();
            a.sa_sigaction = on_fault as extern "C" fn(i32, *mut libc::siginfo_t, *mut libc::c_void) as usize;
            a.sa_flags = libc::SA_SIGINFO | libc::SA_RESETHAND | libc::SA_ONSTACK | libc::SA_NODEFER;
            libc::sigaction(sig, &a, std::ptr::null_mut());
        }
    }
}
