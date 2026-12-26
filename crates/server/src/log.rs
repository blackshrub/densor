//! The log for people: one line for each thing worth knowing.
use crate::server::{gate, srv};
use std::io::Write;
use std::sync::Mutex;
use std::sync::atomic::{AtomicI64, Ordering::*};

static FILE: Mutex<Option<std::fs::File>> = Mutex::new(None);
pub static LEVEL: AtomicI64 = AtomicI64::new(2);
/// Sends the log to a file from now on. An empty name means the standard output.
pub fn to_file(path: &str) -> std::io::Result<()> {
    let f = if path.is_empty() {
        None
    } else {
        Some(std::fs::OpenOptions::new().create(true).append(true).open(path)?)
    };
    *FILE.lock().unwrap() = f;
    Ok(())
}
/// Date and time parts of a moment in UTC: year, month, day, hour, minute, second.
pub fn date(secs: i64) -> (i64, usize, i64, i64, i64, i64) {
    let (days, s) = (secs.div_euclid(86400), secs.rem_euclid(86400));
    let z = days + 719468;
    let era = z.div_euclid(146097);
    let doe = z.rem_euclid(146097);
    let yoe = (doe - doe / 1460 + doe / 36524 - doe / 146096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    (yoe + era * 400 + (m <= 2) as i64, m as usize, doy - (153 * mp + 2) / 5 + 1, s / 3600, s / 60 % 60, s % 60)
}
const MONTHS: [&str; 12] = ["Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec"];
fn line(level: i64, mark: char, s: &str) {
    if level < LEVEL.load(Relaxed) {
        return;
    }
    let ms = crate::clock::now_ms();
    let (y, m, d, h, min, sec) = date(ms as i64 / 1000);
    let role = if crate::server::ready() && srv().has(gate::REPLICA) { 'S' } else { 'M' };
    let t = format!(
        "{}:{role} {d:02} {} {y} {h:02}:{min:02}:{sec:02}.{:03} {mark} {s}\n",
        std::process::id(),
        MONTHS[m - 1],
        ms % 1000
    );
    let mut f = FILE.lock().unwrap_or_else(|e| e.into_inner());
    let _ = match &mut *f {
        Some(f) => f.write_all(t.as_bytes()),
        None => std::io::stdout().write_all(t.as_bytes()),
    };
}
pub fn debug(s: &str) {
    line(0, '.', s)
}
pub fn verbose(s: &str) {
    line(1, '-', s)
}
pub fn note(s: &str) {
    line(2, '*', s)
}
pub fn warn(s: &str) {
    line(3, '#', s)
}
