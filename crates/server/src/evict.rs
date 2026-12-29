//! Keeps memory below the limit by removing keys that the policy lets go.
//!
//! Every thread pays for what it writes: before it uses more room it removes as much, so there is no thread that all
//! others wait for, and memory stays below the limit instead of being brought back after it was passed.
//!
//! Clients can have a limit of their own, `maxmemory-clients`. Above it those that cost the most are ended.
use crate::client::{Client, Info, state};
use crate::cmd::client;
use crate::exec::{self, Thread, Why};
use crate::interest::Waiter;
use crate::server::{gate, srv};
use crate::{clock, config, latency, log, machine, memory, net};
use densor_store::epoch::{self, wait};
use densor_store::evict::Rule;
use densor_store::tidy::Help;
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicU64, Ordering::*};
use std::sync::{Arc, Mutex};
use std::time::Duration;

/// Milliseconds after which a command goes on although memory is still over the limit, if something was removed.
const SLICE: u64 = 1;
/// Memory is over the limit by more than one command wants to make good.
static BEHIND: AtomicBool = AtomicBool::new(false);
/// Bytes that threads are about to free. Two that look at the same time do not both make good all that is too much.
static GOING: AtomicI64 = AtomicI64::new(0);
/// Keys went since memory was last well below the limit: the data is larger than that, also when it is packed.
static TOO_MUCH: AtomicBool = AtomicBool::new(false);
/// Since when memory has been over the limit, and for how long before that.
static OVER_SINCE: AtomicU64 = AtomicU64::new(0);
static OVER_FOR: AtomicU64 = AtomicU64::new(0);
/// See `keep_all`.
static KEEPS: AtomicBool = AtomicBool::new(false);

/// How keys are chosen, and whether only keys with an expiry may go. None: nothing is removed.
fn rule() -> Option<(Rule, bool)> {
    // The order of the names in config.tsv.
    Some(match config::MAX_POLICY.get() {
        0 | 1 => (Rule::Reads, true),
        2 => (Rule::Random, true),
        3 => (Rule::Soonest, true),
        4 | 5 => (Rule::Reads, false),
        6 => (Rule::Random, false),
        _ => return None,
    })
}
#[derive(Clone, Copy, PartialEq)]
struct Limits {
    /// From here on values are packed before more is written.
    packs: u64,
    /// From here on that takes as long as it needs, and nothing more is taken when it does not help.
    ends: u64,
    /// This server takes all that comes, after it has packed: a replica follows its primary, and when others have used up
    /// the machine it helps nobody to refuse.
    open: bool,
}
/// What `maxmemory` says, or the machine if it has less. None: there is no limit.
fn limits() -> Option<Limits> {
    let (max, free, near) = (config::MAX_MEMORY.size() as u64, ignores(), machine::guard());
    if max != 0 && !free {
        let ends = near.filter(|g| g.mine).map_or(max, |g| g.ends.min(max));
        let packs = near.map_or(ends, |g| g.packs).min(ends - ends / 32);
        return Some(Limits { packs, ends, open: false });
    }
    near.map(|g| Limits { packs: g.packs, ends: g.ends, open: free || !g.mine })
}
/// Whether commands have to look for room at all.
pub fn is_limited() -> bool {
    config::MAX_MEMORY.on() || machine::guard().is_some()
}
/// The memory that this server may count on.
pub fn reach() -> usize {
    let all = machine::all() as usize;
    if config::MAX_MEMORY.on() { all.min(config::MAX_MEMORY.size()) } else { all }
}
/// After a change of the limit or the policy.
pub fn adjust() {
    let (sv, on) = (srv(), is_limited());
    let s = &sv.store;
    s.evict.on.store(on && rule().is_some(), Relaxed);
    s.evict.forget();
    TOO_MUCH.store(false, Relaxed);
    sv.gate(gate::MEMORY, on);
    look_again();
    if on {
        BEHIND.store(true, Relaxed);
        s.tidy.wake();
    }
}
/// Every thread looks for room before its next command.
pub fn look_again() {
    ROOM.store(0, SeqCst);
}
/// Any key may go, and some went because the data does not fit.
pub fn is_full() -> bool {
    TOO_MUCH.load(Relaxed) && rule().is_some_and(|r| !r.1)
}
/// While a log is read no key goes: it has changes for keys that it expects to be there. Values are packed all the same.
pub fn keep_all(on: bool) {
    KEEPS.store(on, SeqCst);
    if !on && is_limited() {
        look_again();
        BEHIND.store(true, Relaxed);
        srv().store.tidy.wake();
    }
}
/// What every thread may take or give back before it looks at the sum of all again. The last look decides for all: a
/// thread that was quiet must not go on with what it was told when there was more room. With 0 all look at once.
static ROOM: AtomicU64 = AtomicU64::new(0);
/// More than there is.
const NO_LIMIT: u64 = 1 << 62;
/// The least of it, also when memory is full.
fn step(limit: u64) -> u64 {
    (limit / 512 / srv().workers as u64).clamp(2 << 10, 1 << 20)
}
/// Makes sure that a command of `me` has room. False when memory is over the limit and nothing may go. This client may
/// be one that has to.
#[inline(always)]
pub fn make_room(t: &mut Thread, me: &Client) -> bool {
    has_room(t) || look(t, Some(me))
}
/// A replica leaves it to its primary which keys go, and takes all that comes.
fn ignores() -> bool {
    srv().has(gate::REPLICA) && srv().config.on("replica-ignore-maxmemory")
}
/// What counts for the limit, when that is more than the limit and this server keeps to it.
pub fn over() -> Option<u64> {
    let limit = limits()?.ends;
    Some(memory::counted()).filter(|n| *n > limit)
}
/// Whether the limit that nobody may pass now is that of the machine.
pub fn is_machine_full() -> bool {
    let max = config::MAX_MEMORY.size() as u64;
    machine::guard().is_some_and(|g| g.mine && (max == 0 || g.ends < max))
}
/// Packs for a moment when the machine has little left. For threads that bring in what nobody refuses, such as the data of
/// a primary.
#[inline(always)]
pub fn relieve(t: &mut Thread) {
    if (machine::guard().is_some() || !config::MAX_MEMORY.on()) && !has_room(t) {
        let _turn = srv().store.epochs.turn(t.id);
        look(t, None);
    }
}
/// The same at the end of a turn, for what the replies took.
#[inline(always)]
pub fn make_good(t: &mut Thread) {
    let _ = has_room(t) || look(t, None);
}
/// For a thread that loads a file, in a turn: makes room when memory is over the limit. Gives what is in use when nothing
/// more should be loaded now, because there will be more room in a moment.
pub fn room_comes(t: &mut Thread) -> Option<u64> {
    over()?;
    look(t, None);
    over().filter(|_| t.room_comes)
}
#[inline(always)]
fn has_room(t: &Thread) -> bool {
    let (room, moved) = (room(), memory::own(&t.l).wrapping_sub(t.looked));
    (moved.wrapping_add(room as i64) as u64) < 2 * room
}
/// So much each thread may take before it looks again.
#[inline(always)]
pub fn room() -> u64 {
    ROOM.load(Relaxed)
}
#[cold]
fn look(t: &mut Thread, me: Option<&Client>) -> bool {
    // A script that this thread runs may hold the locks of any key.
    if !t.aside {
        machine::look_too();
    }
    let limits = limits();
    // What packs and removes is shared by all that this thread does.
    let open = epoch::open(false);
    t.room_comes = false;
    let (ok, room) = look_for(t, limits, me);
    epoch::open(open);
    t.looked = memory::own(&t.l);
    if room == 0 {
        // This thread looks again before its next command.
        t.looked = t.looked.wrapping_add(i64::MAX);
    } else if room != ROOM.load(Relaxed) {
        ROOM.store(room, SeqCst);
        if self::limits() != limits {
            look_again();
        }
    }
    ok
}
/// Makes room if it has to. Tells whether there is some, and how much each thread may take before it looks again.
/// `me`: the client whose command this thread is about to run.
fn look_for(t: &mut Thread, limits: Option<Limits>, me: Option<&Client>) -> (bool, u64) {
    let sv = srv();
    let Some(Limits { packs, ends: limit, open }) = limits else {
        // A replica may become a primary at any moment.
        let room = if config::GUARD.on() { machine::plenty() } else { NO_LIMIT };
        return (true, if config::MAX_MEMORY.on() { 0 } else { room });
    };
    if t.aside || sv.has(gate::PAUSED) {
        return (true, 0);
    }
    let (rule, step) = (rule().filter(|_| !KEEPS.load(Relaxed) && !open), step(limit));
    let want = if rule.is_some() { step } else { 0 };
    // First what others are about to free, then what is in use: so nothing they free meanwhile counts as missing.
    let (mut going, mut used) = (GOING.load(Relaxed), memory::counted());
    // In the middle of another request nothing may wait, or take long.
    let usual = !t.open;
    if used + want > limit && sv.store.is_freeing() && !usual {
        sv.store.tidy.wake();
        return (true, 0);
    }
    if used + want > limit && sv.store.is_freeing() {
        used = memory::apart(|| help(t, limit.saturating_sub(want)));
        if used + want > limit && sv.store.is_freeing() {
            // The rest will be free soon. No key has to go for it.
            t.room_comes = true;
            sv.store.tidy.wake();
            return (true, 0);
        }
    }
    if used + want > limit && config::CLIENT_MEMORY.on() && usual {
        // Clients that have to go come first. What they take is no longer counted then. The replies of the one at work
        // were not counted yet.
        if let Some(c) = me {
            c.show_output();
            c.info.count(cost(&c.info));
        }
        end_clients(t);
        (going, used) = (GOING.load(Relaxed), memory::counted());
    }
    // Before a write is refused all that may get smaller does, and most of it before the first key goes. A cache that lets
    // keys go all the time does not wait for that.
    let all = rule.is_none() || !TOO_MUCH.load(Relaxed) && sv.store.packs_much();
    // It begins a little earlier, so that what is written meanwhile has room.
    let early = if all { limit - packs } else { 0 };
    if used + want > limit && (all || sv.store.packing_pays()) && !usual {
        sv.store.tidy.hurry(t.now);
        return (open || used <= limit, 0);
    }
    if used + want + early > limit && (all || sv.store.packing_pays()) && usual {
        sv.store.tidy.hurry(t.now);
        if all || sv.store.may_pack(&t.l, t.now) {
            // It was written faster than it is packed. No key has to go for that.
            let more;
            (used, more) = memory::apart(|| pack(t, limit.saturating_sub(want), early, all));
            if used + want > limit && more {
                t.room_comes = true;
                return (true, 0);
            }
        }
    }
    if used + want <= limit {
        settled();
        if used < limit - limit / 8 && TOO_MUCH.load(Relaxed) {
            TOO_MUCH.store(false, Relaxed);
        }
        // In steps of two, so that the number does not change all the time for all threads.
        let most = (limit - used) / sv.workers as u64 / 2;
        return (true, (step << (most / step).max(1).ilog2()).min(1 << 20));
    }
    let mut ok = open || used <= limit;
    if let Some(rule) = rule {
        // Others may be at it, but every thread makes room for its own command.
        let (over, least) = ((used + want - limit) as i64, if me.is_some() { step as i64 } else { 0 });
        let mut now = GOING.load(Relaxed);
        let need = loop {
            let need = (over - now.max(going)).max(least);
            if need == 0 {
                t.room_comes = true;
                return (true, 0);
            }
            match GOING.compare_exchange(now, now + need, Relaxed, Relaxed) {
                Ok(_) => break need as u64,
                Err(n) => now = n,
            }
        };
        // Now and then it looks again whether that much has to go, if it is a lot.
        let looks = if need > 4 * step { need / 4 } else { need };
        let freed = memory::apart(|| free(t, rule, (need, looks), (used, limit.saturating_sub(want))));
        GOING.fetch_sub(need.saturating_sub(freed) as i64, Relaxed);
        ok |= freed > 0;
        t.room_comes = freed > 0;
    }
    if ok && !BEHIND.load(Relaxed) {
        return (true, step);
    }
    if used > limit {
        let _ = OVER_SINCE.compare_exchange(0, clock::mono_ms().max(1), Relaxed, Relaxed);
    }
    // Another look with the next command.
    (ok, 0)
}
/// Waits a moment for other threads. What this one takes and frees now is not that of its clients, so it does not serve
/// them meanwhile.
fn stand_by(t: &Thread, n: &mut u32) {
    srv().store.epochs.step_aside(t.id);
    wait(n);
}
/// Frees what is dead already, until no more than `most` is in use or for as long as one command may take. Gives what is
/// in use then.
fn help(t: &mut Thread, most: u64) -> u64 {
    /// Elements of a value that is freed in a moment.
    const QUICK: usize = 20_000;
    let s = &srv().store;
    let (begin, mut n) = (clock::mono_ms(), 0);
    loop {
        s.epochs.renew(t.id);
        if !s.free_some(&t.l, QUICK) {
            // Another thread is at it, or was in the middle of its work when the memory became free.
            stand_by(t, &mut n);
        }
        let used = memory::counted();
        if used <= most || !s.is_freeing() || clock::mono_ms() - begin > SLICE {
            return used;
        }
    }
}
/// Packs values until `early` less than `most` is in use or for as long as one command may take, which is longer above
/// `most`. Gives what is in use then, and whether there will be more room soon. `all`: it does everything that may help,
/// and waits for what others are at.
fn pack(t: &mut Thread, most: u64, early: u64, all: bool) -> (u64, bool) {
    let (s, begin) = (&srv().store, clock::mono_ms());
    loop {
        // A turn with many commands would take long now, and others wait for its end. This thread looks at nothing.
        s.epochs.renew(t.id);
        let now = clock::now_ms();
        s.collect(&mut t.l, now);
        let mut more = s.help(&mut t.l, now, if all { Help::PACK_ALL } else { Help::PACK });
        if !more && s.packs_soon(now, all) {
            std::thread::sleep(Duration::from_micros(100));
            more = true;
        }
        let used = memory::counted();
        let slice = if used > most { 10 * SLICE } else { SLICE };
        if !more || used + early <= most || clock::mono_ms() - begin > slice {
            return (used, more);
        }
    }
}
/// Memory is below the limit.
fn settled() {
    if OVER_SINCE.load(Relaxed) != 0 {
        let since = OVER_SINCE.swap(0, Relaxed);
        OVER_FOR.fetch_add(if since == 0 { 0 } else { clock::mono_ms().saturating_sub(since) }, Relaxed);
    }
    if BEHIND.load(Relaxed) {
        BEHIND.store(false, Relaxed);
    }
}
/// For how long memory has been over the limit in all, and this time.
pub fn over_for() -> (u64, u64) {
    let since = OVER_SINCE.load(Relaxed);
    let now = if since == 0 { 0 } else { clock::mono_ms().saturating_sub(since) };
    (OVER_FOR.load(Relaxed) + now, now)
}
/// Removes keys until `want` bytes are free, or no more than `most` is in use, which it looks up every `looks` bytes:
/// more may go with a key than its record, such as notes for clients that keep it. Tells how many it freed. When that
/// takes long a background thread does the rest. The thread is inside a turn and holds no lock. `GOING` has `want` in it
/// already, and gets back what is freed.
fn free(t: &mut Thread, (rule, timed): (Rule, bool), (want, looks): (u64, u64), (used, most): (u64, u64)) -> u64 {
    let sv = srv();
    let s = &sv.store;
    let all =
        |f: &dyn Fn(&densor_store::db::Db) -> usize| (0..s.dbs()).filter_map(|n| s.db_if(n)).map(f).sum::<usize>();
    let (keys, may_go) = (all(&|d| d.len()), if timed { all(&|d| d.timed()) } else { 1 });
    if keys == 0 || may_go == 0 {
        return 0;
    }
    let mut p = std::mem::take(&mut t.picks);
    p.average = (used.saturating_sub(memory::at_start()) / keys as u64).max(16);
    let begin = clock::mono_ms();
    let (mut freed, mut next_look, mut n) = (0, looks, 0);
    let left = |freed: u64| want.saturating_sub(freed) as i64;
    let done = loop {
        if freed >= want {
            break true;
        }
        if freed >= next_look {
            if memory::counted() <= most {
                break true;
            }
            next_look = freed + looks;
        }
        let ms = clock::mono_ms() - begin;
        if ms >= SLICE && freed > 0 || ms >= 1000 {
            break false;
        }
        let some = ((want - freed).min(looks) / p.average + 1).min(64) as usize;
        if !s.pick(&mut t.l, rule, timed, some, &mut p) {
            break false;
        }
        let (before, mut stay) = (freed, 0);
        for i in 0..p.len() {
            let (db, k) = p.key(i);
            if !crate::changes::may_go(k.b) {
                stay += 1;
                continue;
            }
            let Some(number) = s.owner(db).map(|d| d.number.load(Relaxed) as usize) else { continue };
            // A key that somebody is busy with stays.
            let gone = exec::try_locked(t, number, &k, |t, db| {
                let Some(bytes) = db.let_go(s, &mut t.l, &p, i) else { return 0 };
                t.st.evicted.add(1);
                exec::key_gone(t, number, k.b, false);
                exec::commit(t);
                bytes as u64
            });
            freed += gone.unwrap_or(0);
        }
        GOING.fetch_sub(left(before) - left(freed), Relaxed);
        if stay > 0 && stay == p.len() {
            // Perhaps nothing else is left.
            break false;
        }
        if p.is_empty() {
            if t.open {
                break false;
            }
            stand_by(t, &mut n);
        }
    };
    p.clear();
    t.picks = p;
    if !t.ready.is_empty() {
        exec::serve(t);
    }
    latency::add("eviction-cycle", clock::mono_ms() - begin);
    if freed > 0 && !TOO_MUCH.load(Relaxed) {
        TOO_MUCH.store(true, Relaxed);
    }
    if !done {
        BEHIND.store(true, Relaxed);
        s.tidy.wake();
    }
    freed
}
/// Goes on with what the commands left over. For the background thread, between two turns. True when there is more.
pub fn behind(t: &mut Thread) -> bool {
    if !BEHIND.load(Relaxed) || srv().has(gate::LOADING) {
        return false;
    }
    let s = &srv().store;
    s.epochs.enter(t.id);
    t.sync_clock();
    let more = look(t, None) && BEHIND.load(Relaxed) && is_limited();
    s.epochs.leave(t.id);
    if std::mem::take(&mut t.pushed) {
        // Replicas hear of the keys that went.
        crate::repl::wake();
    }
    if !more {
        BEHIND.store(false, Relaxed);
    }
    more
}

// ---- clients that wait until the memory of an emptied database is free

static WAITERS: Mutex<Vec<Arc<Waiter>>> = Mutex::new(vec![]);
/// A client waits now.
pub fn waits(w: &Arc<Waiter>) {
    WAITERS.lock().unwrap().push(w.clone());
    serve_waiters();
}
pub fn serve_waiters() {
    let sv = srv();
    WAITERS.lock().unwrap().retain(|w| {
        let Why::Free(n) = w.why else { return false };
        if w.over() {
            return false;
        }
        if !sv.store.is_free(n) || !w.cancel() {
            return true;
        }
        sv.mail[w.info.thread()].put(net::Mail::Woken { id: w.info.id, b: w.answer(None), sent: 0 });
        false
    });
}

// ---- clients

/// Bytes of clients that have to go and are not closed yet. No key goes for them.
static LEAVING: AtomicI64 = AtomicI64::new(0);
pub fn leaving() -> u64 {
    LEAVING.load(Relaxed).max(0) as u64
}
/// The memory of a client is free.
pub fn has_left(i: &Info) {
    LEAVING.fetch_sub(i.leaving.swap(0, Relaxed), Relaxed);
}
/// What all clients together may cost, or 0 for no limit.
fn client_limit() -> i64 {
    let v = config::CLIENT_MEMORY.get();
    let v = if v < 0 { (config::MAX_MEMORY.size() as i128 * -v as i128 / 100) as i64 } else { v };
    // With less than this nobody could repair the setting.
    if v == 0 { 0 } else { v.max(128 << 10) }
}
fn cost(i: &Info) -> i64 {
    let f = i.flags.load(Relaxed);
    let copy = f & (state::REPLICA | state::MONITOR) == state::REPLICA;
    if copy || f & state::PRIMARY != 0 || i.dead.load(Relaxed) { 0 } else { i.memory() as i64 }
}
/// Counts what a client costs now. When all of them cost too much, those that cost the most are ended. False when
/// this client was one of them.
pub fn client_fits(t: &mut Thread, i: &Info) -> bool {
    i.count(cost(i));
    if t.st.clients.load(Relaxed) >= t.st.clients_due.load(Relaxed) {
        end_clients(t);
    }
    !i.dead.load(Relaxed)
}
/// The next client that is counted anywhere has somebody look at all of them.
pub fn look_at_clients() {
    srv().stats.iter().for_each(|s| s.clients_due.store(i64::MIN, Relaxed));
}
/// After a change of the limit.
pub fn limit_clients(t: &mut Thread) {
    if client_limit() != 0 {
        srv().awake().iter().for_each(|i| i.count(cost(i)));
        look_at_clients();
        end_clients(t);
    }
}
fn end_clients(t: &mut Thread) {
    static ONE: Mutex<()> = Mutex::new(());
    let _one = ONE.lock().unwrap();
    let limit = client_limit();
    let idle = || (srv().idle() * crate::idle::COST) as i64;
    let mut sum =
        srv().stats.iter().map(|s| s.clients.load(Relaxed)).sum::<i64>() + if limit == 0 { 0 } else { idle() };
    if limit != 0 && sum > limit {
        let mut all = srv().all_clients();
        // The client of a script that takes long can only be ended when the script is over. No other goes for it.
        let busy: Vec<u64> = srv().scripts.running.lock().unwrap().iter().map(|r| r.client).collect();
        all.retain(|i| i.flags.load(Relaxed) & state::NO_EVICT == 0 && i.counted.load(Relaxed) > 0);
        all.sort_by_key(|i| std::cmp::Reverse(i.counted.load(Relaxed)));
        for i in all {
            if sum <= limit {
                break;
            }
            sum -= i.counted.load(Relaxed);
            if busy.contains(&i.id) {
                continue;
            }
            log::note(&format!("Evicting client: {}", client::line(&i, t.now)));
            net::EVICTED.fetch_add(1, Relaxed);
            if i.shelf.is_none() && !*i.given_back.lock().unwrap() {
                let n = i.counted.load(Relaxed);
                i.leaving.store(n, Relaxed);
                LEAVING.fetch_add(n, Relaxed);
            }
            client::end(t, &i);
            i.count(0);
        }
    }
    if limit != 0 && sum > limit {
        // Nobody else can go now.
        return look_at_clients();
    }
    let due = if limit == 0 { i64::MAX } else { t.st.clients.load(Relaxed) + limit / 4096 };
    t.st.clients_due.store(due, Relaxed);
}

/// Tells the log about a limit that is below what is in use.
pub fn warn_about(limit: u64) {
    let used = memory::used();
    if limit != 0 && limit < used {
        log::warn(&format!(
            "WARNING: the new maxmemory value set via CONFIG SET ({limit}) is smaller than the current memory usage \
             ({used}). This will result in key eviction and/or the inability to accept new write commands depending \
             on the maxmemory-policy."
        ));
    }
}
