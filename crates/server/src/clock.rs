//! Time: the wall clock in milliseconds, and a counter of the processor for short measurements.
use std::sync::OnceLock;

fn read(clock: libc::clockid_t) -> u64 {
    let mut t = libc::timespec { tv_sec: 0, tv_nsec: 0 };
    // SAFETY: the call fills the structure.
    unsafe { libc::clock_gettime(clock, &mut t) };
    t.tv_sec as u64 * 1_000_000_000 + t.tv_nsec as u64
}
/// Microseconds since 1970.
pub fn now_us() -> u64 {
    read(libc::CLOCK_REALTIME) / 1000
}
/// Milliseconds since 1970.
pub fn now_ms() -> u64 {
    read(libc::CLOCK_REALTIME) / 1_000_000
}
/// Milliseconds of a clock that never goes back.
pub fn mono_ms() -> u64 {
    read(libc::CLOCK_MONOTONIC) / 1_000_000
}
/// The same, and it also counts the time in which the machine slept.
pub fn alive_ms() -> u64 {
    read(libc::CLOCK_BOOTTIME) / 1_000_000
}
#[inline(always)]
pub fn ticks() -> u64 {
    #[cfg(target_arch = "x86_64")]
    // SAFETY: every x86-64 processor has this instruction.
    unsafe {
        core::arch::x86_64::_rdtsc()
    }
    #[cfg(target_arch = "aarch64")]
    {
        let t: u64;
        // SAFETY: the virtual counter may be read by programs.
        unsafe { core::arch::asm!("mrs {}, cntvct_el0", out(reg) t) };
        t
    }
    #[cfg(not(any(target_arch = "x86_64", target_arch = "aarch64")))]
    read(libc::CLOCK_MONOTONIC)
}
static RATE: OnceLock<f64> = OnceLock::new();
/// Ticks in a microsecond. The first call takes 10 ms.
pub fn rate() -> f64 {
    *RATE.get_or_init(|| {
        let (a, t) = (read(libc::CLOCK_MONOTONIC), ticks());
        std::thread::sleep(std::time::Duration::from_millis(10));
        (ticks() - t) as f64 * 1000.0 / (read(libc::CLOCK_MONOTONIC) - a) as f64
    })
}
pub fn to_us(ticks: u64) -> u64 {
    (ticks as f64 / rate()) as u64
}
