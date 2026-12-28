//! FAILOVER: a replica takes over the role of this server, and no change is lost. Clients that want to write wait until
//! the replica has every change. Then this server follows it, and the clients hear that this one only answers reads.
//! In a group this server asks the others to choose that replica, and follows whoever leads then.
use crate::exec::{Ctx, Res, Thread};
use crate::repl::Replica;
use crate::server::{Pause, gate, srv};
use crate::{clock, cron, link, log, mirror, repl};
use std::sync::Mutex;
use std::sync::atomic::{AtomicU8, Ordering::*};

const NONE: u8 = 0;
/// Lets the commands end that run at the moment.
const STARTS: u8 = 1;
/// Waits until the replica has every change.
const WAITS: u8 = 2;
/// Asks the replica to take over.
const GOES: u8 = 3;
/// Lets the mirror come closer while everybody still writes.
const NEARS: u8 = 4;
/// So long at most, when there is no limit for all of it. Otherwise half of that.
const NEAR: u64 = 10_000;

/// Who shall take over.
#[derive(Default, Clone)]
pub enum To {
    #[default]
    Any,
    At(String, u16),
    /// A member of the group, by its number.
    Member(usize),
    /// The servers that get every change, by the address that was given for them.
    Mirror(String),
}
impl To {
    fn is(&self, r: &Replica) -> bool {
        let g = &srv().group;
        let at = |host: &str, port| r.port == port && r.ip.eq_ignore_ascii_case(host);
        match self {
            To::Any => true,
            To::At(host, port) => at(host, *port) || r.member.is_some_and(|i| g.is_at(i, host, *port)),
            To::Member(i) => r.member == Some(*i),
            To::Mirror(_) => false,
        }
    }
    fn name(&self) -> String {
        match self {
            To::Any => "any replica".into(),
            To::At(host, port) => format!("{host}:{port}"),
            To::Member(i) => srv().group.name_of(*i),
            To::Mirror(name) => name.clone(),
        }
    }
}
/// The replicas that can take over. In a group only its servers can.
fn candidates() -> Vec<Replica> {
    let mut l = repl::replicas();
    l.retain(|r| !srv().group.on() || r.member.is_some());
    l
}
#[derive(Default)]
struct Plan {
    to: To,
    /// When to stop waiting (0: never), and whether to go on with what the replica has then.
    until: u64,
    force: bool,
    /// Since when no replica is here that could take over (0: one is), and how long to wait for one.
    gone: u64,
    wait: u64,
    /// So many keys had not arrived at the mirror when somebody looked last.
    left: u64,
    /// When writes have to wait although much is still on its way there.
    near: u64,
}
/// How long to wait for a replica that is not connected any more. Writes wait all that time.
const GONE: u64 = 5000;
/// The same when this server is about to end.
const GONE_AT_END: u64 = 500;
#[derive(Default)]
pub struct Failover {
    stage: AtomicU8,
    plan: Mutex<Plan>,
}
impl Failover {
    /// From the first moment to the last.
    pub fn runs(&self) -> bool {
        self.stage.load(SeqCst) != NONE
    }
    /// This server follows already, and the other one does not lead yet.
    pub fn goes(&self) -> bool {
        self.stage.load(SeqCst) == GOES
    }
    pub fn word(&self) -> &'static str {
        match self.stage.load(SeqCst) {
            NONE => "no-failover",
            GOES => "failover-in-progress",
            _ => "waiting-for-sync",
        }
    }
    /// Gives no answer: a replica that asked for this reads none.
    pub fn begin(&self, c: &mut Ctx, to: To, ms: u64, force: bool) -> Res {
        let back = matches!(to, To::Mirror(_));
        {
            let mut p = self.plan.lock().unwrap();
            if self.runs() {
                return Err("ERR FAILOVER already in progress.".into());
            }
            if c.sv.has(gate::REPLICA) {
                return Err("ERR FAILOVER is not valid when server is a replica.".into());
            }
            if c.sv.has(gate::AWAY) {
                return Err("ERR This server gave its data back already".into());
            }
            if back {
                mirror::may_end(force)?;
            }
            let l = candidates();
            if l.is_empty() && !back {
                return Err("ERR FAILOVER requires connected replicas.".into());
            }
            if force && !back && c.sv.group.on() {
                return Err(
                    "ERR FORCE is not possible in a group: when its leader is gone the others choose one".into()
                );
            }
            if force && !back && (ms == 0 || matches!(to, To::Any)) {
                return Err("ERR FAILOVER with force option requires both a timeout and target HOST and IP.".into());
            }
            if !back && !matches!(to, To::Any) {
                let r = l.iter().find(|r| to.is(r)).ok_or("ERR FAILOVER target HOST and PORT is not a replica.")?;
                if !r.online {
                    return Err("ERR FAILOVER target replica is not online.".into());
                }
            }
            log::note(&format!("FAILOVER requested to {}.", to.name()));
            let near = c.now + if ms == 0 { NEAR } else { ms / 2 };
            *p =
                Plan { to, until: if ms == 0 { 0 } else { c.now + ms }, force, wait: GONE, near, ..Default::default() };
            if back {
                mirror::ask();
            }
            self.stage.store(if back { NEARS } else { STARTS }, SeqCst);
        }
        if back {
            self.nears(c.t);
            return Ok(());
        }
        // Nothing changes any more when this returns, so what the replicas need is certain.
        c.sv.pause.start(Pause::FAILOVER, u64::MAX, false, (!c.t.alone()).then_some(c.t.id));
        repl::ask_now(c.t);
        self.waits();
        Ok(())
    }
    /// This server is about to end, so another one of its group shall lead. Only for the main thread, `me`. False when
    /// there is none that could.
    pub fn leave(&self, me: usize, ms: u64) -> bool {
        let now = clock::now_ms();
        {
            let mut p = self.plan.lock().unwrap();
            if self.runs() {
                return true;
            }
            if srv().has(gate::REPLICA) || !candidates().iter().any(|r| r.online) {
                return false;
            }
            *p = Plan { until: now + ms, wait: GONE_AT_END, ..Default::default() };
            self.stage.store(STARTS, SeqCst);
        }
        srv().pause.start(Pause::FAILOVER, u64::MAX, false, Some(me));
        repl::ask_all(me);
        self.waits();
        true
    }
    fn waits(&self) {
        if self.stage.compare_exchange(STARTS, WAITS, SeqCst, SeqCst).is_err() {
            srv().pause.end(clock::now_ms(), Some(Pause::FAILOVER));
        }
        if srv().group.on() {
            srv().group.call();
        }
        mirror::wake();
    }
    /// Writes begin to wait when only little is missing at the mirror.
    fn nears(&self, t: &Thread) {
        let late = self.plan.lock().unwrap().near <= clock::now_ms();
        if (late || mirror::is_near()) && self.stage.compare_exchange(NEARS, STARTS, SeqCst, SeqCst).is_ok() {
            srv().pause.start(Pause::FAILOVER, u64::MAX, false, (!t.alone()).then_some(t.id));
            self.waits();
        }
    }
    /// The same for the mirror. True when this is not about it.
    pub fn others(&self, t: &mut Thread) -> bool {
        match self.stage.load(Relaxed) {
            NEARS => {
                self.nears(t);
                return false;
            }
            WAITS => {}
            _ => return true,
        }
        let mut p = self.plan.lock().unwrap();
        if self.stage.load(SeqCst) != WAITS || !matches!(p.to, To::Mirror(_)) {
            return true;
        }
        let (now, ready, all) = (clock::now_ms(), mirror::may_end(true).is_ok(), mirror::all_there());
        let left = mirror::info().map_or(0, |x| x.1);
        // Without a limit writes wait only as long as something still arrives there.
        let goes_on = p.until != 0 || left < std::mem::replace(&mut p.left, left);
        p.gone = match p.gone {
            _ if ready && goes_on => 0,
            0 => now,
            since => since,
        };
        let late = p.until != 0 && p.until <= now;
        let why = match () {
            _ if all || late && p.force => {
                drop(p);
                self.gives_back(t);
                return false;
            }
            _ if late => "The mirror never caught up before timeout",
            _ if p.gone != 0 && now >= p.gone + p.wait => "The mirror does not answer",
            _ => return false,
        };
        drop(p);
        self.stop(t, why);
        false
    }
    fn gives_back(&self, t: &mut Thread) {
        {
            let _alone = (!t.alone()).then(|| srv().store.epochs.stop_world(t.id));
            let mut p = self.plan.lock().unwrap();
            // Somebody may have stopped it meanwhile.
            if self.stage.load(SeqCst) != WAITS || !matches!(p.to, To::Mirror(_)) || srv().has(gate::REPLICA) {
                return;
            }
            mirror::leave(t.id);
            *p = Plan::default();
            self.stage.store(NONE, SeqCst);
        }
        link::unblock(t);
        srv().pause.end(clock::now_ms(), Some(Pause::FAILOVER));
        cron::wake();
    }
    /// Goes on when a replica has everything, or the time is over. The thread holds no lock.
    pub fn look(&self, t: &mut Thread) {
        if !matches!(self.stage.load(Relaxed), NEARS | WAITS) {
            return;
        }
        if !self.others(t) {
            return;
        }
        let g = &srv().group;
        if g.on() && !g.is_its(t) {
            // Roles change only there.
            return g.call();
        }
        let r = {
            let mut p = self.plan.lock().unwrap();
            if self.stage.load(SeqCst) != WAITS {
                return;
            }
            // In a group the next leader has to have the whole stream, and each answer has to be out.
            let end = srv().feed.position();
            let (now, at) = (clock::now_ms(), if g.on() { end } else { repl::needed() });
            let late = p.until != 0 && p.until <= now;
            let mut l = candidates();
            l.retain(|r| r.online && p.to.is(r));
            p.gone = if !l.is_empty() {
                0
            } else if p.gone == 0 {
                now
            } else {
                p.gone
            };
            let gone = p.gone != 0 && now >= p.gone + p.wait;
            let ready = l.into_iter().find(|r| r.offset >= at && (!g.on() || g.safe() >= at));
            let (host, port, member) = match (ready, &p.to) {
                (Some(r), _) => {
                    log::note(&format!("Failover target {}:{} is synced, failing over.", r.ip, r.port));
                    (r.ip, r.port, r.member)
                }
                (None, To::At(host, port)) if late && p.force => {
                    log::note(&format!("FAILOVER to {host}:{port} time out exceeded, failing over."));
                    (host.clone(), *port, None)
                }
                _ if late => {
                    drop(p);
                    self.stop(t, "Replica never caught up before timeout");
                    return;
                }
                _ if gone => {
                    drop(p);
                    self.stop(t, "The replica left and did not come back");
                    return;
                }
                _ => return,
            };
            p.to = To::At(host.clone(), port);
            self.stage.store(GOES, SeqCst);
            (host, port, member)
        };
        match r {
            (.., Some(i)) if g.on() => g.give(t, i),
            (host, port, _) => link::follow(t, &host, port),
        }
    }
    /// This server does not lead its group any more. If that was planned, the clients go on waiting for the next one.
    pub fn lost_role(&self, t: &mut Thread) {
        if self.runs() && !self.goes() {
            self.stop(t, "This server does not lead the group any more");
        }
    }
    /// The other one leads now.
    pub fn done(&self, t: &mut Thread) {
        {
            let mut p = self.plan.lock().unwrap();
            if !self.goes() {
                return;
            }
            *p = Plan::default();
            self.stage.store(NONE, SeqCst);
        }
        link::unblock(t);
        srv().pause.end(clock::now_ms(), Some(Pause::FAILOVER));
        // The end of the server may wait for this.
        cron::wake();
    }
    /// Everything stays as it was. False when there was no failover.
    pub fn stop(&self, t: &mut Thread, why: &str) -> bool {
        let was = {
            let mut p = self.plan.lock().unwrap();
            if srv().group.on() && self.goes() {
                // The others choose already.
                return false;
            }
            let was = self.stage.swap(NONE, SeqCst);
            if was == NONE {
                return false;
            }
            log::note(&format!("FAILOVER to {} aborted: {why}", std::mem::take(&mut *p).to.name()));
            was
        };
        if was == GOES {
            link::lead(t);
        }
        srv().pause.end(clock::now_ms(), Some(Pause::FAILOVER));
        cron::wake();
        true
    }
}
