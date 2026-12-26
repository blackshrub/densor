//! Moments in which something took longer than `latency-monitor-threshold`.
use crate::{clock, config};
use std::collections::{BTreeMap, VecDeque};
use std::sync::Mutex;

const SAMPLES: usize = 160;
#[derive(Default, Clone)]
pub struct Series {
    /// Second since 1970 and milliseconds, one for each second at most.
    pub samples: VecDeque<(u64, u64)>,
    pub max: u64,
}
static EVENTS: Mutex<BTreeMap<&'static str, Series>> = Mutex::new(BTreeMap::new());

#[cold]
pub fn add(event: &'static str, ms: u64) {
    let limit = config::LATENCY.get();
    if limit <= 0 || ms < limit as u64 {
        return;
    }
    let now = clock::now_ms() / 1000;
    let mut m = EVENTS.lock().unwrap();
    let s = m.entry(event).or_default();
    s.max = s.max.max(ms);
    match s.samples.back_mut() {
        Some(x) if x.0 == now => x.1 = x.1.max(ms),
        _ => s.samples.push_back((now, ms)),
    }
    if s.samples.len() > SAMPLES {
        s.samples.pop_front();
    }
}
/// Notes the time since `start`, a value of `clock::ticks`.
pub fn since(event: &'static str, start: u64) {
    if config::LATENCY.get() > 0 {
        add(event, clock::to_us(clock::ticks().wrapping_sub(start)) / 1000);
    }
}
pub fn all() -> BTreeMap<&'static str, Series> {
    EVENTS.lock().unwrap().clone()
}
/// Forgets one event or all. Returns how many there were.
pub fn reset(event: Option<&str>) -> usize {
    let mut m = EVENTS.lock().unwrap();
    match event {
        Some(e) => m.remove(e).is_some() as usize,
        None => std::mem::take(&mut *m).len(),
    }
}
