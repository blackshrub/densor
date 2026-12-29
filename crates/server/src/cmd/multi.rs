//! Transactions.
use super::{List, is};
use crate::client::{Multi, state};
use crate::command::conditions;
use crate::exec::{Args, Ctx, Res, call};
use crate::server::gate;
use crate::{acl, client::Gate};
use densor_store::epoch::worked;
use std::sync::atomic::Ordering::*;

pub const LIST: List = &[
    ("multi", |c, _| {
        if c.me.multi.is_some() {
            return Err("ERR MULTI calls can not be nested".into());
        }
        c.me.multi = Some(Box::<Multi>::default());
        c.me.regate();
        c.out.ok();
        Ok(())
    }),
    ("discard", |c, _| {
        if c.me.multi.is_none() {
            return Err("ERR DISCARD without MULTI".into());
        }
        c.me.end_multi();
        c.out.ok();
        Ok(())
    }),
    ("watch", watch),
    ("unwatch", |c, _| {
        c.me.unwatch();
        c.out.ok();
        Ok(())
    }),
    ("exec", exec),
];
fn watch(c: &mut Ctx, a: Args) -> Res {
    if c.me.multi.is_some() {
        return Err("ERR WATCH inside MULTI is not allowed".into());
    }
    if c.me.spoiled.load(Relaxed) {
        // The transaction will fail anyway.
        c.out.ok();
        return Ok(());
    }
    let db = c.me.db as u32;
    for k in &a[1..] {
        if !c.me.watch.iter().any(|w| w.db == db && w.key == *k) {
            // While a script is slow its keys cannot be looked at. EXEC fails then if the key was over.
            let look = !c.t.aside && !c.sv.has(gate::BUSY);
            let stale = look && c.db.head(c.s, &c.key(k), 0, c.held).is_some_and(|r| r.expired(c.now));
            c.sv.interest.watch(c.me, db, k, stale);
        }
    }
    c.out.ok();
    Ok(())
}
/// Whether the keys are as the arguments of EXEC want them.
fn as_wanted(c: &mut Ctx, a: Args) -> Res<bool> {
    let keys = conditions(a).ok_or("ERR invalid check condition syntax")?;
    for i in keys {
        let (how, key) = (a[i - 1], a[i]);
        let (there, ok) = if is(how, "ifeq") || is(how, "ifne") {
            c.text_until(key, false, |_, v| {
                let equal = v.is_some_and(|(value, _)| value == a[i + 1]);
                (v.is_some(), equal == is(how, "ifeq"))
            })?
        } else {
            let there = c.exists(key);
            (there, there == is(how, "xx"))
        };
        if !there && c.db.timed_ever() {
            c.over(key);
        }
        if !ok {
            return Ok(false);
        }
    }
    Ok(true)
}
fn exec(c: &mut Ctx, a: Args) -> Res {
    let Some(m) = c.me.multi.take() else { return Err("ERR EXEC without MULTI".into()) };
    // A watched key whose time ran out counts as changed, even when nobody removed it yet.
    let gone = c.me.watch.iter().any(|w| {
        let db = c.s.db(w.db as usize);
        !w.stale.load(SeqCst) && db.head(c.s, &c.s.key(&w.key), 0, c.held).is_some_and(|r| r.expired(c.now))
    });
    let spoiled = c.me.spoiled.load(Relaxed) || gone;
    c.me.end_multi();
    if m.broken {
        return Err("EXECABORT Transaction discarded because of previous errors.".into());
    }
    if spoiled {
        c.out.nil_array();
        return Ok(());
    }
    if a.len() > 1 {
        match as_wanted(c, a) {
            Ok(true) => {}
            Ok(false) => {
                c.out.nil_array();
                return Ok(());
            }
            Err(e) => {
                let e = e.0.strip_prefix("ERR ").unwrap_or(&e.0).to_string();
                return Err(format!("EXECABORT Transaction discarded because of: {e}").into());
            }
        }
    }
    c.out.array(m.queue.len());
    let flags = c.me.flags;
    c.me.flags |= state::NO_BLOCK;
    c.t.depth += 1;
    // Other replies follow each of them.
    c.out.flows = false;
    std::mem::swap(&mut c.out, &mut c.me.out);
    for q in &m.queue {
        let a: Vec<&[u8]> = q.args.iter().map(|x| &x[..]).collect();
        if c.me.gate.0 & Gate::RULES != 0
            && let Err(e) = acl::check(c.me, q.cmd, &a)
        {
            // The rules may have changed since the command was queued.
            acl::denied(c.t.now, c.me, q.cmd, &a, e, "multi");
            let e = format!(
                "NOPERM ACLs rules changed between the moment the transaction was accumulated and the EXEC call. \
                 This command is no longer allowed for the following reason: {}",
                match e {
                    acl::Denied::Command => "no permission to execute the command or subcommand",
                    acl::Denied::Key(_) => "no permission to touch the specified keys",
                    acl::Denied::Channel(_) => "no permission to access one of the channels used as arguments",
                    acl::Denied::Db(_) => "no permission to access the database",
                }
            );
            c.sv.failed(&e);
            c.me.out.error(&e);
            continue;
        }
        call(c.t, c.me, q.cmd, &a);
        worked(4);
    }
    std::mem::swap(&mut c.out, &mut c.me.out);
    c.t.depth -= 1;
    if flags & state::NO_BLOCK == 0 {
        c.me.flags &= !state::NO_BLOCK;
    }
    Ok(())
}
