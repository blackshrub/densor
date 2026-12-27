//! FAILOVER: a replica takes over the role of this server, and no change is lost. Clients that want to write wait until
//! the replica has every change. Then this server follows it, and the clients hear that this one only answers reads.
use crate::exec::{Ctx, Res, Thread};
use crate::server::{Pause, gate, srv};
use crate::{clock, link, log, repl};
use std::sync::Mutex;
use std::sync::atomic::{AtomicU8, Ordering::*};

const NONE: u8 = 0;
/// Lets the commands end that run at the moment.
const STARTS: u8 = 1;
/// Waits until the replica has every change.
const WAITS: u8 = 2;
/// Asks the replica to take over.
const GOES: u8 = 3;

#[derive(Default)]
struct Plan {
    to: Option<(String, u16)>,
    /// When to stop waiting (0: never), and whether to go on with what the replica has then.
    until: u64,
    force: bool,
    /// Since when no replica is here that could take over (0: one is).
    gone: u64,
}
/// How long to wait for a replica that is not connected any more. Writes wait all that time.
const GONE: u64 = 5000;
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
    pub fn begin(&self, c: &mut Ctx, to: Option<(String, u16)>, ms: u64, force: bool) -> Res {
        {
            let mut p = self.plan.lock().unwrap();
            if self.runs() {
                return Err("ERR FAILOVER already in progress.".into());
            }
            if c.sv.has(gate::REPLICA) {
                return Err("ERR FAILOVER is not valid when server is a replica.".into());
            }
            let l = repl::replicas();
            if l.is_empty() {
                return Err("ERR FAILOVER requires connected replicas.".into());
            }
            if force && (ms == 0 || to.is_none()) {
                return Err("ERR FAILOVER with force option requires both a timeout and target HOST and IP.".into());
            }
            match &to {
                Some((host, port)) => {
                    let r = l.iter().find(|r| r.port == *port && r.ip.eq_ignore_ascii_case(host));
                    let r = r.ok_or("ERR FAILOVER target HOST and PORT is not a replica.")?;
                    if !r.online {
                        return Err("ERR FAILOVER target replica is not online.".into());
                    }
                    log::note(&format!("FAILOVER requested to {host}:{port}."));
                }
                None => log::note("FAILOVER requested to any replica."),
            }
            *p = Plan { to, until: if ms == 0 { 0 } else { c.now + ms }, force, gone: 0 };
            self.stage.store(STARTS, SeqCst);
        }
        // Nothing changes any more when this returns, so what the replicas need is certain.
        c.sv.pause.start(Pause::FAILOVER, u64::MAX, false, (!c.t.alone()).then_some(c.t.id));
        repl::ask_now(c.t);
        if self.stage.compare_exchange(STARTS, WAITS, SeqCst, SeqCst).is_err() {
            c.sv.pause.end(c.now, Some(Pause::FAILOVER));
        }
        Ok(())
    }
    /// Goes on when a replica has everything, or the time is over. The thread holds no lock.
    pub fn look(&self, t: &mut Thread) {
        if self.stage.load(Relaxed) != WAITS {
            return;
        }
        let (host, port) = {
            let mut p = self.plan.lock().unwrap();
            if self.stage.load(SeqCst) != WAITS {
                return;
            }
            let (now, at) = (clock::now_ms(), repl::needed());
            let late = p.until != 0 && p.until <= now;
            let mut l = repl::replicas();
            l.retain(|r| r.online);
            if let Some((host, port)) = &p.to {
                l.retain(|r| r.port == *port && r.ip.eq_ignore_ascii_case(host));
            }
            p.gone = if !l.is_empty() {
                0
            } else if p.gone == 0 {
                now
            } else {
                p.gone
            };
            let gone = p.gone != 0 && now >= p.gone + GONE;
            let ready = l.into_iter().find(|r| r.offset >= at);
            let to = match (ready, &p.to) {
                (Some(r), _) => {
                    log::note(&format!("Failover target {}:{} is synced, failing over.", r.ip, r.port));
                    (r.ip, r.port)
                }
                (None, Some(to)) if late && p.force => {
                    log::note(&format!("FAILOVER to {}:{} time out exceeded, failing over.", to.0, to.1));
                    to.clone()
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
            p.to = Some(to.clone());
            self.stage.store(GOES, SeqCst);
            to
        };
        link::follow(t, &host, port);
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
    }
    /// Everything stays as it was. False when there was no failover.
    pub fn stop(&self, t: &mut Thread, why: &str) -> bool {
        let was = {
            let mut p = self.plan.lock().unwrap();
            let was = self.stage.swap(NONE, SeqCst);
            if was == NONE {
                return false;
            }
            match std::mem::take(&mut *p).to {
                Some((host, port)) => log::note(&format!("FAILOVER to {host}:{port} aborted: {why}")),
                None => log::note(&format!("FAILOVER to any replica aborted: {why}")),
            }
            was
        };
        if was == GOES {
            link::lead(t);
        }
        srv().pause.end(clock::now_ms(), Some(Pause::FAILOVER));
        true
    }
}
