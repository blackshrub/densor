//! Finds what makes others wait, however busy the machine is: it counts the cycles that a thread works between two looks at
//! the network, while it holds locks of segments, in one turn, and while it has stopped all other threads. With the feature
//! `steps` each one above `DENSOR_STEPS` thousand cycles goes to the error output, on a quiet machine also each one that took
//! `DENSOR_STEPS_US` microseconds by the clock. Without the feature nothing is left of this.
#[cfg(feature = "steps")]
mod on {
    use std::cell::Cell;
    use std::panic::Location;
    use std::sync::OnceLock;

    type Place = Option<&'static Location<'static>>;
    /// Cycles of this thread, and the clock.
    #[derive(Clone, Copy)]
    struct Time(u64, u64);
    const NEVER: Time = Time(0, 0);
    type Since = Cell<(Time, Place)>;
    thread_local! {
        static COUNTER: i32 = counter();
        static LOOK: Cell<Time> = const { Cell::new(NEVER) };
        static WHAT: Cell<(&'static str, u32)> = const { Cell::new(("", 0)) };
        static LOCKS: Cell<u32> = const { Cell::new(0) };
        static LOCKED: Since = const { Cell::new((NEVER, None)) };
        static STOPPED: Since = const { Cell::new((NEVER, None)) };
        static TURN: Since = const { Cell::new((NEVER, None)) };
        /// The last mark, and the longest time between two of them since the last look, by the clock.
        static MARK: Cell<u64> = const { Cell::new(0) };
        static WORST: Cell<(u64, Place)> = const { Cell::new((0, None)) };
    }
    /// A counter of the cycles that this thread works, without those of the system.
    fn counter() -> i32 {
        // Type and size, cycles, two fields that stay 0, how to read it, and what does not count. See `perf_event_open`.
        let mut a = [0u64; 16];
        (a[0], a[5]) = (128 << 32, 1 << 5 | 1 << 6);
        // SAFETY: the structure is as long as it says.
        unsafe { libc::syscall(libc::SYS_perf_event_open, a.as_ptr(), 0, -1, -1, 0) as i32 }
    }
    fn time() -> Time {
        let mut n = 0u64;
        // SAFETY: reads 8 bytes.
        COUNTER.try_with(|fd| unsafe { libc::read(*fd, &mut n as *mut u64 as *mut _, 8) }).ok();
        Time(n, clock())
    }
    /// Whether the thread looks at the network now and then.
    fn looks() -> bool {
        LOOK.get().1 != 0
    }
    fn clock() -> u64 {
        #[cfg(target_arch = "x86_64")]
        // SAFETY: every x86-64 processor has this instruction.
        return unsafe { core::arch::x86_64::_rdtsc() };
        #[cfg(not(target_arch = "x86_64"))]
        0
    }
    /// Steps of the clock in a microsecond.
    fn per_us() -> u64 {
        static RATE: OnceLock<u64> = OnceLock::new();
        *RATE.get_or_init(|| {
            let (t, a) = (std::time::Instant::now(), clock());
            std::thread::sleep(std::time::Duration::from_millis(5));
            (clock().wrapping_sub(a) / t.elapsed().as_micros() as u64).max(1)
        })
    }
    fn tell(what: &str, since: Time, from: Place) {
        static LEAST: OnceLock<(u64, u64)> = OnceLock::new();
        let env = |k: &str, no: u64| std::env::var(k).ok().and_then(|n| n.parse().ok()).unwrap_or(no);
        let least = LEAST.get_or_init(|| (env("DENSOR_STEPS", 100), env("DENSOR_STEPS_US", u64::MAX)));
        let now = time();
        let (took, us) = (now.0.wrapping_sub(since.0) / 1000, now.1.wrapping_sub(since.1) / per_us());
        if took >= least.0 || us >= least.1 {
            let thread = std::thread::current().name().unwrap_or("").to_string();
            let (cmd, n) = WHAT.get();
            let mut from = from.map_or(String::new(), |l| format!(" from {l}"));
            if let (t, Some(l)) = WORST.get()
                && looks()
            {
                let file = l.file().rsplit('/').next().unwrap();
                from.push_str(&format!(" ({} before {file}:{})", t / per_us(), l.line()));
            }
            eprintln!("steps: {took} {us} us {what}{from}, thread {thread}, {n} commands, last {cmd}");
        }
    }
    /// A place in the work between two looks: the finder tells before which one the most time went.
    #[track_caller]
    pub fn mark() {
        let (now, last) = (clock(), MARK.get());
        if looks() && now.wrapping_sub(last) > WORST.get().0 {
            WORST.set((now - last, Some(Location::caller())));
        }
        MARK.set(now);
    }
    /// The thread is about to look at the network.
    #[track_caller]
    pub fn look() {
        mark();
        if looks() {
            tell("without a look at the network", LOOK.get(), None);
        }
    }
    /// It looks whether there is something new, in the middle of its work.
    #[track_caller]
    pub fn looks_free() {
        let what = WHAT.get();
        look();
        looked();
        WHAT.set(what);
    }
    /// It did.
    pub fn looked() {
        WHAT.set(("", 0));
        WORST.set((0, None));
        LOOK.set(time());
        MARK.set(clock());
    }
    /// A command begins.
    #[track_caller]
    pub fn runs(name: &'static str) {
        mark();
        WHAT.set((name, WHAT.get().1 + 1));
    }
    #[track_caller]
    pub fn locked() {
        if LOCKS.replace(LOCKS.get() + 1) == 0 && !looks() {
            LOCKED.set((time(), Some(Location::caller())));
        }
    }
    pub fn unlocked() {
        LOCKS.set(LOCKS.get().saturating_sub(1));
        if LOCKS.get() == 0 && !looks() {
            tell("with a lock", LOCKED.get().0, LOCKED.get().1);
        }
    }
    /// A turn begins: nobody can stop the world before it is over. What a worker does counts from look to look.
    #[track_caller]
    pub fn begins() {
        if !looks() {
            TURN.set((time(), Some(Location::caller())));
        }
    }
    pub fn ends() {
        if !looks() {
            tell("in one turn", TURN.get().0, TURN.get().1);
        }
    }
    #[track_caller]
    pub fn stopped() {
        STOPPED.set((time(), Some(Location::caller())));
    }
    pub fn goes_on() {
        tell("while all others stood still", STOPPED.get().0, STOPPED.get().1);
    }
}
#[cfg(not(feature = "steps"))]
mod on {
    #[inline(always)]
    pub fn mark() {}
    #[inline(always)]
    pub fn look() {}
    #[inline(always)]
    pub fn looks_free() {}
    #[inline(always)]
    pub fn looked() {}
    #[inline(always)]
    pub fn runs(_: &'static str) {}
    #[inline(always)]
    pub fn locked() {}
    #[inline(always)]
    pub fn unlocked() {}
    #[inline(always)]
    pub fn begins() {}
    #[inline(always)]
    pub fn ends() {}
    #[inline(always)]
    pub fn stopped() {}
    #[inline(always)]
    pub fn goes_on() {}
}
pub use on::*;
