//! Finds what makes others wait, however busy the machine is: it counts the cycles that a thread works between two looks at
//! the network, while it holds locks of segments, and while it has stopped all other threads. With the feature `steps` each
//! one above `DENSOR_STEPS` thousand cycles goes to the error output, with its cycles in the system beside its own. Without
//! the feature nothing is left of this.
#[cfg(feature = "steps")]
mod on {
    use std::cell::Cell;
    use std::panic::Location;
    use std::sync::OnceLock;

    /// Cycles of the program, and of the system for it.
    #[derive(Clone, Copy, Default)]
    struct Time(u64, u64);
    impl Time {
        fn since(self, t: Time) -> Time {
            Time(self.0.wrapping_sub(t.0), self.1.wrapping_sub(t.1))
        }
    }
    type Place = Option<&'static Location<'static>>;
    thread_local! {
        static COUNTERS: (i32, i32) = (counter(1 << 5 | 1 << 6), counter(1 << 4 | 1 << 6));
        static LOOK: Cell<Option<Time>> = const { Cell::new(None) };
        static WHAT: Cell<(&'static str, u32)> = const { Cell::new(("", 0)) };
        static LOCKS: Cell<u32> = const { Cell::new(0) };
        static LOCKED: Cell<(Time, Place)> = const { Cell::new((Time(0, 0), None)) };
        static STOPPED: Cell<(Time, Place)> = const { Cell::new((Time(0, 0), None)) };
        /// The last mark, and the longest time between two of them since the last look.
        static MARK: Cell<Time> = const { Cell::new(Time(0, 0)) };
        static WORST: Cell<(Time, Place)> = const { Cell::new((Time(0, 0), None)) };
    }
    /// A counter of cycles of this thread. `without`: what does not count, see `perf_event_open`.
    fn counter(without: u64) -> i32 {
        // Type and size, cycles, two fields that stay 0, how to read it, and the switches.
        let mut a = [0u64; 16];
        a[0] = 128 << 32;
        a[5] = without;
        // SAFETY: the structure is as long as it says.
        unsafe { libc::syscall(libc::SYS_perf_event_open, a.as_ptr(), 0, -1, -1, 0) as i32 }
    }
    fn time() -> Time {
        let read = |fd: i32| {
            let mut n = 0u64;
            // SAFETY: reads 8 bytes.
            unsafe { libc::read(fd, &mut n as *mut u64 as *mut _, 8) };
            n
        };
        COUNTERS.try_with(|c| Time(read(c.0), read(c.1))).unwrap_or_default()
    }
    fn tell(what: &str, since: Time, from: Place) {
        static LEAST: OnceLock<u64> = OnceLock::new();
        let least =
            LEAST.get_or_init(|| std::env::var("DENSOR_STEPS").ok().and_then(|n| n.parse().ok()).unwrap_or(100));
        let took = time().since(since);
        if took.0 / 1000 >= *least || took.1 / 1000 >= 5 * *least {
            let thread = std::thread::current().name().unwrap_or("").to_string();
            let (cmd, n) = WHAT.get();
            let mut from = from.map_or(String::new(), |l| format!(" from {l}"));
            if let (t, Some(l)) = WORST.get()
                && LOOK.get().is_some()
            {
                let file = l.file().rsplit('/').next().unwrap();
                from.push_str(&format!(" ({}+{} before {file}:{})", t.0 / 1000, t.1 / 1000, l.line()));
            }
            eprintln!(
                "steps: {}+{} {what}{from}, thread {thread}, {n} commands, last {cmd}",
                took.0 / 1000,
                took.1 / 1000
            );
        }
    }
    /// A place in the work between two looks: the finder tells before which one the most time went.
    #[track_caller]
    pub fn mark() {
        if LOOK.get().is_some() {
            let took = time().since(MARK.get());
            let worst = WORST.get().0;
            if took.0 + took.1 > worst.0 + worst.1 {
                WORST.set((took, Some(Location::caller())));
            }
            MARK.set(time());
        }
    }
    /// The thread is about to look at the network.
    #[track_caller]
    pub fn look() {
        mark();
        if let Some(t) = LOOK.get() {
            tell("without a look at the network", t, None);
        }
    }
    /// It did.
    pub fn looked() {
        WHAT.set(("", 0));
        WORST.set((Time(0, 0), None));
        LOOK.set(Some(time()));
        MARK.set(time());
    }
    /// A command begins.
    #[track_caller]
    pub fn runs(name: &'static str) {
        mark();
        WHAT.set((name, WHAT.get().1 + 1));
    }
    #[track_caller]
    pub fn locked() {
        if LOCKS.replace(LOCKS.get() + 1) == 0 {
            LOCKED.set((time(), Some(Location::caller())));
        }
    }
    pub fn unlocked() {
        LOCKS.set(LOCKS.get().saturating_sub(1));
        if LOCKS.get() == 0 {
            tell("with a lock", LOCKED.get().0, LOCKED.get().1);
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
    pub fn looked() {}
    #[inline(always)]
    pub fn runs(_: &'static str) {}
    #[inline(always)]
    pub fn locked() {}
    #[inline(always)]
    pub fn unlocked() {}
    #[inline(always)]
    pub fn stopped() {}
    #[inline(always)]
    pub fn goes_on() {}
}
pub use on::*;
