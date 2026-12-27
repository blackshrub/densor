//! Workers keep out of each other's way.
//!
//! The system looks for a free processor when a thread wakes up. On a busy machine it soon gives up, and then two workers
//! share one processor for up to a quarter of a second while another has nothing to do: the requests of both wait. So
//! every worker has a home, the processor where it ran last, and one that meets another there moves to a free one. No
//! worker is tied to its home: the system may still take it away from a processor that other programs keep busy.
use std::mem::{size_of, zeroed};
use std::sync::atomic::AtomicU32;
use std::sync::atomic::Ordering::Relaxed;

const MOST: usize = libc::CPU_SETSIZE as usize;

/// For every processor the worker that lives there, counted from 1.
pub struct Homes([AtomicU32; MOST]);

#[derive(Debug, PartialEq)]
enum Step {
    Stay,
    /// This processor is free and now belongs to the worker.
    Go(usize),
}
impl Homes {
    pub const fn new() -> Homes {
        Homes([const { AtomicU32::new(0) }; MOST])
    }
    /// A worker that has something to do calls this now and then. `awake` tells whether another one has as well. True when
    /// it moved.
    pub fn look(&self, me: usize, home: &mut usize, awake: impl Fn(usize) -> bool) -> bool {
        // SAFETY: only asks for a number.
        let here = unsafe { libc::sched_getcpu() } as usize;
        if here >= MOST || self.0[here].load(Relaxed) == me as u32 + 1 {
            return false;
        }
        // SAFETY: a set of processors is numbers only, and the calls get its size.
        unsafe {
            let mut may: libc::cpu_set_t = zeroed();
            if libc::sched_getaffinity(0, size_of::<libc::cpu_set_t>(), &mut may) != 0 {
                return false;
            }
            let Step::Go(to) = self.step(me, home, here, |c| libc::CPU_ISSET(c, &may), awake) else { return false };
            let mut only: libc::cpu_set_t = zeroed();
            libc::CPU_SET(to, &mut only);
            // The first call moves the thread, the second one lets the system choose again from now on.
            libc::sched_setaffinity(0, size_of::<libc::cpu_set_t>(), &only);
            libc::sched_setaffinity(0, size_of::<libc::cpu_set_t>(), &may);
        }
        true
    }
    fn step(
        &self,
        me: usize,
        home: &mut usize,
        here: usize,
        may: impl Fn(usize) -> bool,
        awake: impl Fn(usize) -> bool,
    ) -> Step {
        let id = me as u32 + 1;
        let take = |c: usize, from: u32| self.0[c].compare_exchange(from, id, Relaxed, Relaxed).is_ok();
        let owner = self.0[here].load(Relaxed);
        let (to, step) = if owner == 0 || !awake(owner as usize - 1) {
            // Whoever sleeps finds out when it comes back.
            (take(here, owner).then_some(here), Step::Stay)
        } else if *home != here && may(*home) && self.0[*home].load(Relaxed) == id {
            return Step::Go(*home);
        } else {
            let to = (0..MOST).map(|i| (here + 1 + i) % MOST).find(|c| may(*c) && take(*c, 0));
            (to, to.map_or(Step::Stay, Step::Go))
        };
        if let Some(to) = to {
            let _ = self.0[*home].compare_exchange(id, 0, Relaxed, Relaxed);
            *home = to;
        }
        step
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    use std::cell::Cell;

    #[test]
    fn two_workers_do_not_stay_on_one_processor() {
        let (h, asleep) = (Homes::new(), Cell::new(usize::MAX));
        let (may, awake) = (|c: usize| (4..8).contains(&c), |w: usize| w != asleep.get());
        let mut homes = [0; 4];
        let mut go = |me: usize, here: usize| h.step(me, &mut homes[me], here, may, awake);
        assert_eq!(go(0, 4), Step::Stay);
        // Another one is at work here: the next free processor.
        assert_eq!(go(1, 4), Step::Go(5));
        assert_eq!(go(2, 4), Step::Go(6));
        assert_eq!(go(3, 6), Step::Go(7));
        // The system puts two together again: back to the own home.
        assert_eq!(go(1, 4), Step::Go(5));
        // Worker 0 sleeps, so its processor has room, and it takes the free one when it is back.
        asleep.set(0);
        assert_eq!(go(1, 4), Step::Stay);
        asleep.set(usize::MAX);
        assert_eq!(go(0, 4), Step::Go(5));
        // More workers than processors: they share.
        let mut fifth = 0;
        assert_eq!(h.step(4, &mut fifth, 5, may, awake), Step::Stay);
    }
}
