//! What is left of the memory of this machine, or of the group of processes that the system lets this server run in, such
//! as a container.
//!
//! A server without `maxmemory` grows until nothing is left, and then the system kills it, also when its data would have
//! had room once it was packed. So this server looks ten times a second how much there is, and each thread does the same
//! after a part of what is left. When little is left, every thread packs before it writes more, see `evict`. When all is packed and almost nothing is left, commands that need more
//! are refused, or keys go if the policy allows that. The server stays and goes on answering.
use crate::{clock, config, evict, log, memory, server, text};
use std::fs::read_to_string;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering::*};
use std::sync::{Mutex, MutexGuard};

/// Memory in all, and how much of it this server could still get.
#[derive(Clone, Copy, Debug, PartialEq)]
struct Room {
    all: u64,
    left: u64,
}
/// A group of processes with a limit of its own: its folder, and whether that has the form of today.
#[derive(Debug, PartialEq)]
struct Group {
    dir: PathBuf,
    new: bool,
}
/// The number behind a name. `/proc/meminfo` counts in kB.
fn number(text: &str, name: &str) -> Option<u64> {
    let mut w = text.lines().find_map(|l| l.strip_prefix(name))?.split_whitespace();
    let n: u64 = w.next()?.parse().ok()?;
    Some(if w.next() == Some("kB") { n * 1024 } else { n })
}
impl Room {
    fn of_machine() -> Option<Room> {
        let t = read_to_string("/proc/meminfo").ok()?;
        let all = number(&t, "MemTotal:")?;
        Some(Room { all, left: (number(&t, "MemAvailable:")? + kept_files()).min(all) })
    }
}
/// ZFS keeps files in memory and gives that back when somebody needs it, but the system does not call it available.
fn kept_files() -> u64 {
    let t = read_to_string("/proc/spl/kstat/zfs/arcstats").unwrap_or_default();
    let of = |name: &str| {
        let mut l = t.lines().map(|l| l.split_whitespace());
        l.find_map(|mut w| (w.next() == Some(name)).then(|| w.last()?.parse::<u64>().ok())?).unwrap_or(0)
    };
    of("size").saturating_sub(of("c_min"))
}
impl Group {
    /// All that this process is in: its own first, then those around it. `text`: what the system says about them.
    fn all(text: &str, root: &Path) -> Vec<Group> {
        let mut l = vec![];
        for line in text.lines() {
            let mut p = line.splitn(3, ':').skip(1);
            let (kinds, path) = (p.next().unwrap_or(""), p.next().unwrap_or(""));
            let (root, new) = match kinds {
                "" => (root.to_path_buf(), true),
                k if k.split(',').any(|k| k == "memory") => (root.join("memory"), false),
                _ => continue,
            };
            // In a container the path may be the one that the machine around it knows.
            let own = Some(root.join(path.trim_start_matches('/'))).filter(|p| p.is_dir()).unwrap_or(root.clone());
            l.extend(own.ancestors().take_while(|p| p.starts_with(&root)).map(|p| Group { dir: p.into(), new }));
        }
        l.retain(|g| g.number(g.limits()[0]).is_some() || g.dir.join(g.limits()[0]).exists());
        l
    }
    fn limits(&self) -> &'static [&'static str] {
        if self.new { &["memory.max", "memory.high"] } else { &["memory.limit_in_bytes"] }
    }
    fn number(&self, file: &str) -> Option<u64> {
        read_to_string(self.dir.join(file)).ok()?.trim().parse().ok()
    }
    /// None without a limit.
    fn room(&self) -> Option<Room> {
        let all = self.limits().iter().filter_map(|f| self.number(f)).min()?;
        let used = self.number(if self.new { "memory.current" } else { "memory.usage_in_bytes" })?;
        let mut left = all.saturating_sub(used);
        if is_little(all, left) {
            // Files that the system keeps in memory make room when somebody needs it.
            let t = read_to_string(self.dir.join("memory.stat")).unwrap_or_default();
            let files = if self.new {
                ["inactive_file ", "active_file "]
            } else {
                ["total_inactive_file ", "total_active_file "]
            };
            left += files.iter().filter_map(|n| number(&t, n)).sum::<u64>();
        }
        Some(Room { all, left: left.min(all) })
    }
}
fn is_little(all: u64, left: u64) -> bool {
    left < all / 4
}
/// So much stays free at the end, and twice as much when packing begins. Every thread has blocks that it fills and others
/// that it empties, and needs new ones in a moment.
fn spare(all: u64, threads: usize) -> u64 {
    let moves = (32 + 8 * threads as u64) << 20;
    (all / 64).max(moves).min(all / 8)
}
/// What the process has of the memory: all, what of that is no data, and the data in bytes that count for the limit.
#[derive(Clone, Copy)]
struct Own {
    all: u64,
    other: u64,
    data: u64,
}
impl Own {
    fn now() -> Own {
        let data = memory::counted();
        Own { all: memory::resident(), other: memory::bare() + memory::used().saturating_sub(data), data }
    }
    /// How much of the machine's memory a byte of data takes.
    fn cost(&self) -> f64 {
        (self.all.saturating_sub(self.other) as f64 / self.data.max(1) as f64).clamp(1.0, Cost::MOST)
    }
}
/// Little is left. Both numbers are in bytes that count for the limit.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct Guard {
    /// From here on values are packed before more is written,
    pub packs: u64,
    /// and here there is no more room.
    pub ends: u64,
    /// This server has most of the memory. When others have it, it helps nobody that this one refuses to write.
    pub mine: bool,
}
/// None: there is plenty. `cost`: see `Cost`.
fn bounds(r: Room, own: Own, cost: f64, threads: usize) -> Option<Guard> {
    if !is_little(r.all, r.left) || own.all < r.all / 32 {
        return None;
    }
    let up_to = |spare: u64| ((own.all + r.left).saturating_sub(spare + own.other) as f64 / cost).max(1.0) as u64;
    let spare = spare(r.all, threads);
    Some(Guard { packs: up_to(2 * spare), ends: up_to(spare), mine: own.all > r.all / 2 })
}
/// What a byte of data takes, at the best of the last half minutes. What was freed goes back to the system with a delay: in
/// that time it looks like more.
struct Cost {
    least: [f64; 2],
    since: u64,
}
impl Cost {
    const HALF: u64 = 30_000;
    const MOST: f64 = 2.0;
    fn look(&mut self, now: u64, cost: f64) -> f64 {
        if now >= self.since + Cost::HALF {
            self.least = [Cost::MOST, self.least[0]];
            self.since = now;
        }
        self.least[0] = self.least[0].min(cost);
        self.least[0].min(self.least[1])
    }
}
struct Watch {
    groups: Option<Vec<Group>>,
    cost: Cost,
    /// When what was freed may be given back again.
    purges: u64,
    /// When it looked, and what the process had then.
    looked: u64,
    own: u64,
    told: u64,
}
static WATCH: Mutex<Watch> = Mutex::new(Watch {
    groups: None,
    cost: Cost { least: [Cost::MOST; 2], since: 0 },
    purges: 0,
    looked: 0,
    own: 0,
    told: 0,
});
/// See `Guard`. 0 as the first: there is plenty.
static PACKS: AtomicU64 = AtomicU64::new(0);
static ENDS: AtomicU64 = AtomicU64::new(0);
static MINE: AtomicBool = AtomicBool::new(false);
static ALL: AtomicU64 = AtomicU64::new(0);
static LEFT: AtomicU64 = AtomicU64::new(0);
/// When somebody looked last, by `clock::mono_ms`.
static LOOKED: AtomicU64 = AtomicU64::new(0);

/// Memory of the machine, or of the group with the least.
pub fn all() -> u64 {
    if ALL.load(Relaxed) == 0 {
        let least = rooms(&mut WATCH.lock().unwrap()).iter().map(|r| r.all).min();
        ALL.store(least.unwrap_or(1 << 30).max(1 << 28), Relaxed);
    }
    ALL.load(Relaxed)
}
/// None: there is plenty.
#[inline(always)]
pub fn guard() -> Option<Guard> {
    let packs = PACKS.load(Acquire);
    if packs == 0 { None } else { Some(Guard { packs, ends: ENDS.load(Relaxed), mine: MINE.load(Relaxed) }) }
}
fn rooms(w: &mut Watch) -> Vec<Room> {
    let groups = w.groups.get_or_insert_with(|| {
        Group::all(&read_to_string("/proc/self/cgroup").unwrap_or_default(), Path::new("/sys/fs/cgroup"))
    });
    let mut l: Vec<_> = Room::of_machine().into_iter().chain(groups.iter().filter_map(Group::room)).collect();
    if config::GUARD_ALL.on() {
        let all = config::GUARD_ALL.size() as u64;
        l.push(Room { all, left: all.saturating_sub(memory::resident()) });
    }
    l
}
/// Looks how much is left. Ten times in a second, or once when there is plenty and little has changed.
pub fn look() {
    look_with(WATCH.lock().unwrap());
}
/// The same by a thread that has taken all it may before it looks again. The one that looks ten times a second gets no
/// processor for a while when many others want it, and much is written in that time.
pub fn look_too() {
    let wait = if guard().is_some() { 200 } else { 10 };
    if config::GUARD.on()
        && clock::mono_ms() >= LOOKED.load(Relaxed) + wait
        && let Ok(w) = WATCH.try_lock()
    {
        look_with(w);
    }
}
/// What a thread may take before it looks again while there is plenty: all of them together a quarter of what is left. In
/// steps of two, so that it does not change all the time.
pub fn plenty() -> u64 {
    1 << (LEFT.load(Relaxed) / 4 / server::srv().workers as u64).max(1 << 20).ilog2()
}
fn look_with(mut w: MutexGuard<Watch>) {
    let (now, on) = (clock::mono_ms().max(1), config::GUARD.on());
    LOOKED.store(now, Relaxed);
    let has = memory::resident();
    if guard().is_none() && now < w.looked + 1000 && has.abs_diff(w.own) < LEFT.load(Relaxed) / 64 {
        return;
    }
    (w.looked, w.own) = (now, has);
    let (mut rooms_now, mut own) = (rooms(&mut w), Own::now());
    let mut cost = w.cost.look(now, own.cost());
    let threads = server::srv().workers;
    let close = |l: &[Room], own: &Own| l.iter().any(|r| own.all > r.all / 2 && r.left < spare(r.all, threads) / 2);
    if on && now >= w.purges && close(&rooms_now, &own) {
        // What was freed goes back at once instead of after some seconds.
        memory::purge();
        w.purges = now + (10 * (clock::mono_ms() - now)).max(100);
        (rooms_now, own) = (rooms(&mut w), Own::now());
        if close(&rooms_now, &own) {
            // That was not it: the data takes more than before, with holes between what is left of it.
            w.cost.least = [own.cost(); 2];
            cost = own.cost();
        }
    }
    let least = |f: fn(&Room) -> u64| rooms_now.iter().map(f).min().unwrap_or(1 << 30);
    ALL.store(least(|r| r.all).max(1 << 28), Relaxed);
    LEFT.store(least(|r| r.left), Relaxed);
    let found = rooms_now.iter().filter(|_| on).filter_map(|r| Some((r, bounds(*r, own, cost, threads)?)));
    let found = found.min_by_key(|(_, g)| g.packs);
    let packs = found.map_or(0, |(_, g)| {
        ENDS.store(g.ends, Relaxed);
        MINE.store(g.mine, Relaxed);
        g.packs
    });
    // Room that is ready ahead of time gets smaller with what is left.
    server::srv().store.arena.keep(found.map_or(u64::MAX, |(r, _)| r.left / 32));
    if (PACKS.swap(packs, SeqCst) != 0) != (packs != 0) {
        evict::adjust();
    } else if packs != 0 {
        // The threads look again whether there is room.
        evict::look_again();
    }
    if let Some((r, g)) = found
        && own.data > g.packs
        && (w.told == 0 || now >= w.told + 60_000)
    {
        w.told = now;
        let left = text::human_size(r.left);
        let all = text::human_size(r.all);
        log::warn(&if own.data < g.ends {
            format!("Only {left} of {all} memory is left. Values are packed before more is written.")
        } else {
            format!("Only {left} of {all} memory is left, and all values are packed. There is no room for more data.")
        });
    }
}
/// For INFO: how much is left, and what follows from that.
pub fn state() -> (u64, &'static str) {
    let used = memory::counted();
    let word = match guard() {
        _ if !config::GUARD.on() => "off",
        None => "quiet",
        Some(g) if used > g.ends => "full",
        Some(g) if used > g.packs => "packs",
        Some(_) => "near",
    };
    (LEFT.load(Relaxed), word)
}

#[cfg(test)]
mod tests {
    use super::*;
    const GB: u64 = 1 << 30;

    #[test]
    fn numbers_of_the_system() {
        let t = "MemTotal:       131892704 kB\nMemFree:        1 kB\nMemAvailable:   126015284 kB\n";
        assert_eq!(number(t, "MemTotal:"), Some(131892704 * 1024));
        assert_eq!(number(t, "MemAvailable:"), Some(126015284 * 1024));
        assert_eq!(number("anon 5\ninactive_file 70\nactive_file 8\n", "active_file "), Some(8));
        assert_eq!(number(t, "SwapTotal:"), None);
    }
    #[test]
    fn groups_around_this_one() {
        let d = std::env::temp_dir().join(format!("densor-machine-{}", std::process::id()));
        let put = |at: &str, what: &[(&str, &str)]| {
            std::fs::create_dir_all(d.join(at)).unwrap();
            what.iter().for_each(|(n, t)| std::fs::write(d.join(at).join(n), t).unwrap());
        };
        put("a/b", &[("memory.max", "max\n"), ("memory.high", "max\n"), ("memory.current", "50\n")]);
        put(
            "a",
            &[
                ("memory.max", "1000\n"),
                ("memory.high", "800\n"),
                ("memory.current", "700\n"),
                ("memory.stat", "anon 1\ninactive_file 30\nactive_file 20\n"),
            ],
        );
        let of = |text: &str| Group::all(text, &d);
        let l = of("0::/a/b\n");
        assert_eq!(l.iter().map(|g| g.dir.clone()).collect::<Vec<_>>(), [d.join("a/b"), d.join("a")]);
        assert_eq!(l[0].room(), None);
        assert_eq!(l[1].room(), Some(Room { all: 800, left: 150 }));
        // The path of the machine around a container.
        put("", &[("memory.max", "2000\n"), ("memory.current", "100\n")]);
        assert_eq!(of("0::/docker/77\n")[0].room(), Some(Room { all: 2000, left: 1900 }));
        // The form of before.
        put("memory/x", &[("memory.limit_in_bytes", "4000\n"), ("memory.usage_in_bytes", "3900\n")]);
        put("memory/x", &[("memory.stat", "total_inactive_file 300\ntotal_active_file 5\n")]);
        assert_eq!(of("5:cpu:/x\n4:memory:/x\n")[0].room(), Some(Room { all: 4000, left: 405 }));
        std::fs::remove_dir_all(&d).unwrap();
    }
    #[test]
    fn where_it_begins_and_ends() {
        let find = |all, left, own, other, cost| {
            let g = bounds(Room { all, left }, Own { all: own, other, data: 0 }, cost, 16);
            g.map(|g| (g.packs, g.ends, g.mine))
        };
        // Plenty, and a server that has little of what is used.
        assert_eq!(find(128 * GB, 40 * GB, 80 * GB, 0, 1.0), None);
        assert_eq!(find(128 * GB, 10 * GB, 3 * GB, 0, 1.0), None);
        // It has a part of it, and then most of it.
        assert_eq!(find(128 * GB, 10 * GB, 30 * GB, 0, 1.0), Some((36 * GB, 38 * GB, false)));
        assert_eq!(find(128 * GB, 10 * GB, 110 * GB, 0, 1.0), Some((116 * GB, 118 * GB, true)));
        assert_eq!(find(128 * GB, 10 * GB, 110 * GB, 0, 2.0), Some((58 * GB, 59 * GB, true)));
        // What waits for replicas takes room from the data.
        assert_eq!(find(128 * GB, 10 * GB, 110 * GB, 16 * GB, 2.0), Some((50 * GB, 51 * GB, true)));
        // Nothing is left.
        assert!(find(GB, 0, GB, 0, 1.0).unwrap().1 < GB);
        // The threads of a small server need more of it.
        assert_eq!((spare(2 * GB, 8), spare(2 * GB, 1), spare(GB / 4, 8)), (96 << 20, 40 << 20, 32 << 20));
    }
    #[test]
    fn freed_memory_does_not_look_like_cost() {
        let cost = |all: u64, data| Own { all: all + 10, other: 10, data }.cost();
        let mut c = Cost { least: [Cost::MOST; 2], since: 0 };
        assert_eq!(c.look(1, cost(110, 100)), 1.1);
        // Half of the data goes, and the system has not got it back yet.
        assert_eq!(c.look(2, cost(110, 50)), 1.1);
        assert_eq!(c.look(Cost::HALF + 1, cost(110, 50)), 1.1);
        // It stays that way.
        assert_eq!(c.look(2 * Cost::HALF + 2, cost(110, 55)), 2.0);
        assert_eq!(c.look(2 * Cost::HALF + 3, cost(75, 50)), 1.5);
        assert_eq!((cost(900, 1), cost(5, 10), cost(0, 0)), (Cost::MOST, 1.0, 1.0));
    }
}
