//! Commands about the connection.
use super::admin::{help, no_sub};
use super::{List, is};
use crate::client::{Client, Info, state};
use crate::config;
use crate::exec::{Args, Ctx, Fail, NOT_INT, Res, SYNTAX, Thread, wrong_arity};
use crate::net::{Mail, post};
use crate::server::{Pause, srv};
use crate::text;
use std::sync::atomic::Ordering::*;

pub const LIST: List = &[
    ("ping", |c, a| {
        if a.len() > 2 {
            return Err(wrong_arity(c.cmd).into());
        }
        if !c.out.v3 && c.me.subscriptions() > 0 {
            c.out.texts(&[b"pong", a.get(1).copied().unwrap_or(b"")]);
            return Ok(());
        }
        match a.get(1) {
            Some(b) => c.out.bulk(b),
            None => c.out.status("PONG"),
        }
        Ok(())
    }),
    ("echo", |c, a| {
        c.out.bulk(a[1]);
        Ok(())
    }),
    ("quit", |c, _| {
        c.out.ok();
        end_after_reply(c.me);
        Ok(())
    }),
    ("hello", hello),
    ("auth", |c, a| {
        if a.len() > 3 {
            return Err(SYNTAX);
        }
        if a.len() == 2 && c.sv.acl.default_user().no_pass() {
            return Err("ERR AUTH <password> called without any password configured for the default user. Are you \
                        sure your configuration is correct?"
                .into());
        }
        let (user, pass) = if a.len() == 2 { (&b"default"[..], a[1]) } else { (a[1], a[2]) };
        if !login(c, a[0], user, pass)? {
            return Ok(());
        }
        c.out.ok();
        Ok(())
    }),
    ("reset", reset),
    ("client", |c, _| Err(no_sub(c.cmd))),
    ("client|help", help),
    ("client|id", |c, _| {
        c.out.int(c.me.id as i64);
        Ok(())
    }),
    ("client|getname", |c, _| {
        let n = c.me.info.names.lock().unwrap().name.clone();
        if n.is_empty() {
            c.out.nil()
        } else {
            c.out.bulk(&n)
        }
        Ok(())
    }),
    ("client|setname", |c, a| {
        set_name(c, a[2])?;
        c.out.ok();
        Ok(())
    }),
    ("client|setinfo", |c, a| {
        let (ver, name) = (is(a[2], "lib-ver"), is(a[2], "lib-name"));
        if !ver && !name {
            return Err(format!("ERR Unrecognized option '{}'", text::lossy(a[2])).into());
        }
        if !plain(a[3]) {
            let what = if ver { "lib-ver" } else { "lib-name" };
            return Err(format!("ERR {what} cannot contain spaces, newlines or special characters.").into());
        }
        let mut n = c.me.info.names.lock().unwrap();
        *(if ver { &mut n.lib_ver } else { &mut n.lib_name }) = a[3].to_vec();
        drop(n);
        c.out.ok();
        Ok(())
    }),
    ("client|info", |c, _| {
        c.me.show();
        let l = line(&c.me.info, c.now);
        c.out.verbatim("txt", format!("{l}\n").as_bytes());
        Ok(())
    }),
    ("client|list", |c, a| {
        c.me.show();
        let mut f = Filter { me: c.me.id, ..Default::default() };
        f.read(a)?;
        let l: String = c.sv.all_clients().iter().filter(|i| f.fits(i, c.now)).map(|i| line(i, c.now) + "\n").collect();
        c.out.verbatim("txt", l.as_bytes());
        Ok(())
    }),
    ("client|kill", kill),
    ("client|reply", |c, a| {
        let all = state::REPLY_OFF | state::REPLY_SKIP | state::REPLY_SKIP_NEXT;
        match () {
            _ if is(a[2], "on") => {
                c.me.flags &= !all;
                c.out.ok();
            }
            _ if is(a[2], "off") => c.me.flags |= state::REPLY_OFF,
            _ if is(a[2], "skip") => {
                if c.me.flags & state::REPLY_OFF == 0 {
                    c.me.flags |= state::REPLY_SKIP_NEXT
                }
            }
            _ => return Err(SYNTAX),
        }
        Ok(())
    }),
    ("client|no-evict", |c, a| switch(c, a[2], state::NO_EVICT)),
    ("client|no-touch", |c, a| switch(c, a[2], state::NO_TOUCH)),
    ("client|pause", |c, a| {
        let all = match a.get(3) {
            None => true,
            Some(w) if is(w, "all") => true,
            Some(w) if is(w, "write") => false,
            _ => return Err("ERR CLIENT PAUSE mode must be WRITE or ALL".into()),
        };
        let until = c.deadline(a[2], true)?;
        let me = (!c.t.alone()).then_some(c.t.id);
        c.sv.pause.start(Pause::CLIENT, if until == 0 { c.now } else { until }, all, me);
        c.out.ok();
        Ok(())
    }),
    ("client|unpause", |c, _| {
        c.sv.pause.end(c.now, Some(Pause::CLIENT));
        c.out.ok();
        Ok(())
    }),
    ("client|unblock", |c, a| {
        let error = match a.get(3) {
            None => false,
            Some(w) if is(w, "timeout") => false,
            Some(w) if is(w, "error") => true,
            _ => return Err("ERR CLIENT UNBLOCK reason should be TIMEOUT or ERROR".into()),
        };
        let id = text::int(a[2]).ok_or(NOT_INT)?;
        let w = c.sv.client(id as u64).and_then(|i| i.waiter.lock().unwrap().clone());
        let done = w.is_some_and(|w| {
            let hit = w.cancel();
            if hit {
                let error = error.then_some("UNBLOCKED client unblocked via CLIENT UNBLOCK");
                w.count(c.t, error);
                let b = w.answer(error);
                post(c.t, w.info.thread(), Mail::Woken { id: id as u64, b, sent: 0 });
            }
            hit
        });
        c.out.int(done as i64);
        Ok(())
    }),
    ("client|tracking", tracking),
    ("client|caching", |c, a| {
        let f = c.me.flags;
        if f & state::TRACKING == 0 {
            return Err(
                "ERR CLIENT CACHING can be called only when the client is in tracking mode with OPTIN or OPTOUT \
                        mode enabled"
                    .into(),
            );
        }
        match () {
            _ if is(a[2], "yes") && f & state::OPT_IN == 0 => {
                return Err("ERR CLIENT CACHING YES is only valid when tracking is enabled in OPTIN mode.".into());
            }
            _ if is(a[2], "no") && f & state::OPT_OUT == 0 => {
                return Err("ERR CLIENT CACHING NO is only valid when tracking is enabled in OPTOUT mode.".into());
            }
            _ if is(a[2], "yes") || is(a[2], "no") => c.me.flags |= state::CACHING,
            _ => return Err(SYNTAX),
        }
        c.out.ok();
        Ok(())
    }),
    ("client|getredir", |c, _| {
        c.out.int(c.me.info.redir.load(Relaxed));
        Ok(())
    }),
    ("client|trackinginfo", |c, _| {
        let f = c.me.flags;
        let given = f & state::CACHING != 0;
        let words = [
            (true, if f & state::TRACKING != 0 { "on" } else { "off" }),
            (f & state::BCAST != 0, "bcast"),
            (f & state::OPT_IN != 0, "optin"),
            (f & state::OPT_IN != 0 && given, "caching-yes"),
            (f & state::OPT_OUT != 0, "optout"),
            (f & state::OPT_OUT != 0 && given, "caching-no"),
            (f & state::NO_LOOP != 0, "noloop"),
            (f & state::BROKEN_REDIR != 0, "broken_redirect"),
        ];
        c.out.map(3);
        c.out.text("flags");
        c.out.set(words.iter().filter(|w| w.0).count());
        words.iter().filter(|w| w.0).for_each(|w| c.out.text(w.1));
        c.out.text("redirect");
        c.out.int(c.me.info.redir.load(Relaxed));
        c.out.text("prefixes");
        let mut l = c.me.prefixes.clone();
        l.sort();
        c.out.texts(&l);
        Ok(())
    }),
    ("client|capa", |c, _| {
        // Every ability we do not know is left aside, as the protocol asks for.
        c.out.ok();
        Ok(())
    }),
];
/// The connection ends when the reply is out. The client may see the reply before this thread hears that it went out, and
/// from then on nobody may find the client any more.
pub fn end_after_reply(me: &mut Client) {
    me.flags |= state::CLOSING;
    me.net.closing = true;
    me.info.dead.store(true, SeqCst);
}
fn tracking(c: &mut Ctx, a: Args) -> Res {
    let (mut to, mut new, mut prefixes) = (None, 0, vec![]);
    let mut i = 3;
    while i < a.len() {
        let more = i + 1 < a.len();
        match () {
            _ if is(a[i], "redirect") && more => {
                i += 1;
                if to.is_some() {
                    return Err("ERR A client can only redirect to a single other client".into());
                }
                let id = text::int(a[i]).ok_or(NOT_INT)?;
                let there =
                    c.sv.any_client(id as u64).ok_or("ERR The client ID you want redirect to does not exist")?;
                to = Some(there);
            }
            _ if is(a[i], "bcast") => new |= state::BCAST,
            _ if is(a[i], "optin") => new |= state::OPT_IN,
            _ if is(a[i], "optout") => new |= state::OPT_OUT,
            _ if is(a[i], "noloop") => new |= state::NO_LOOP,
            _ if is(a[i], "prefix") && more => {
                i += 1;
                prefixes.push(a[i]);
            }
            _ => return Err(SYNTAX),
        }
        i += 1;
    }
    if is(a[2], "off") {
        c.sv.tracking.forget(c.me);
        c.out.ok();
        return Ok(());
    } else if !is(a[2], "on") {
        return Err(SYNTAX);
    }
    let now = c.me.flags;
    let has = |f: u32, bits: u32| f & bits != 0;
    if !has(new, state::BCAST) && !prefixes.is_empty() {
        return Err("ERR PREFIX option requires BCAST mode to be enabled".into());
    }
    if has(now, state::TRACKING) && has(now, state::BCAST) != has(new, state::BCAST) {
        return Err("ERR You can't switch BCAST mode on/off before disabling tracking for this client, and then \
                    re-enabling it with a different mode."
            .into());
    }
    if has(new, state::BCAST) && has(new, state::OPT_IN | state::OPT_OUT) {
        return Err("ERR OPTIN and OPTOUT are not compatible with BCAST".into());
    }
    if has(new, state::OPT_IN) && has(new, state::OPT_OUT) {
        return Err("ERR You can't specify both OPTIN mode and OPTOUT mode".into());
    }
    if has(new, state::OPT_IN) && has(now, state::OPT_OUT) || has(new, state::OPT_OUT) && has(now, state::OPT_IN) {
        return Err("ERR You can't switch OPTIN/OPTOUT mode before disabling tracking for this client, and then \
                    re-enabling it with a different mode."
            .into());
    }
    let meets = |x: &[u8], y: &[u8]| x.starts_with(y) || y.starts_with(x);
    for (i, x) in prefixes.iter().enumerate() {
        let old = c.me.prefixes.iter().find(|y| meets(x, y)).map(|y| (&y[..], "an existing prefix"));
        let twice = || prefixes[i + 1..].iter().find(|y| meets(x, y)).map(|y| (*y, "another provided prefix"));
        if let Some((y, what)) = old.or_else(twice) {
            let (x, y) = (text::lossy(x), text::lossy(y));
            return Err(format!(
                "ERR Prefix '{x}' overlaps with {what} '{y}'. Prefixes for a single client must not overlap."
            )
            .into());
        }
    }
    if has(new, state::BCAST) && prefixes.is_empty() {
        prefixes.push(b"");
    }
    let old = state::BROKEN_REDIR | state::BCAST | state::OPT_IN | state::OPT_OUT | state::NO_LOOP;
    c.me.flags = now & !old | state::TRACKING | new;
    // The reply waits until every thread knows that somebody wants to hear of changes.
    c.t.settle |= c.sv.tracking.begin(c.me, to, &prefixes);
    c.out.ok();
    Ok(())
}
fn plain(b: &[u8]) -> bool {
    b.iter().all(|c| (b'!'..=b'~').contains(c))
}
fn switch(c: &mut Ctx, w: &[u8], bit: u32) -> Res {
    match () {
        _ if is(w, "on") => c.me.flags |= bit,
        _ if is(w, "off") => {
            c.me.flags &= !bit;
            crate::evict::look_at_clients();
        }
        _ => return Err(SYNTAX),
    }
    c.out.ok();
    Ok(())
}
fn check_name(b: &[u8]) -> Res {
    if plain(b) {
        return Ok(());
    }
    Err("ERR Client names cannot contain spaces, newlines or special characters.".into())
}
fn set_name(c: &mut Ctx, b: &[u8]) -> Res {
    check_name(b)?;
    c.me.info.names.lock().unwrap().name = b.to_vec();
    Ok(())
}
fn login(c: &mut Ctx, word: &[u8], user: &[u8], pass: &[u8]) -> Res<bool> {
    match crate::acl::password::login(c, user, pass)? {
        None if c.block.is_some() => Ok(false),
        Some(u) => {
            if !crate::audit::login((&u.name[..], &c.me.info.addr[..], c.me.id)) {
                return Err(crate::audit::NO_LINE.into());
            }
            c.me.out.v3 = c.out.v3;
            c.me.login(u);
            Ok(true)
        }
        None => {
            crate::acl::refused(c.t.now, c.me, word, user);
            Err("WRONGPASS invalid username-password pair or user is disabled.".into())
        }
    }
}
fn hello(c: &mut Ctx, a: Args) -> Res {
    let mut version = None;
    if let Some(v) = a.get(1) {
        let v = text::int(v).ok_or("ERR Protocol version is not an integer or out of range")?;
        if !(2..=3).contains(&v) {
            return Err("NOPROTO unsupported protocol version".into());
        }
        version = Some(v);
    }
    let (mut user, mut name, mut i) = (None, None, 2);
    while i < a.len() {
        let more = a.len() - 1 - i;
        if is(a[i], "auth") && more >= 2 {
            user = Some((a[i + 1], a[i + 2]));
            i += 3;
        } else if is(a[i], "setname") && more >= 1 {
            check_name(a[i + 1])?;
            name = Some(a[i + 1]);
            i += 2;
        } else {
            return Err(format!("ERR Syntax error in HELLO option '{}'", text::lossy(a[i])).into());
        }
    }
    if let Some((u, p)) = user
        && !login(c, a[0], u, p)?
    {
        return Ok(());
    }
    if !c.me.authed {
        return Err("NOAUTH HELLO must be called with the client already authenticated, otherwise the HELLO <proto> \
                    AUTH <user> <pass> option can be used to authenticate the client and select the RESP protocol \
                    version at the same time"
            .into());
    }
    if let Some(n) = name {
        set_name(c, n)?;
    }
    if let Some(v) = version {
        c.out.v3 = v == 3;
        c.me.out.v3 = v == 3;
        c.me.regate();
    }
    let v = if c.out.v3 { 3 } else { 2 };
    c.out.map(7);
    let mut text = |k: &str, v: &str| {
        c.out.text(k);
        c.out.text(v);
    };
    text("server", "redis");
    text("version", super::info::VERSION);
    c.out.text("proto");
    c.out.int(v);
    c.out.text("id");
    c.out.int(c.me.id as i64);
    let mut text = |k: &str, v: &str| {
        c.out.text(k);
        c.out.text(v);
    };
    text("mode", if config::CLUSTER.on() { "cluster" } else { "standalone" });
    text("role", if c.sv.has(crate::server::gate::REPLICA) { "replica" } else { "master" });
    c.out.text("modules");
    c.out.array(0);
    Ok(())
}
fn reset(c: &mut Ctx, _: Args) -> Res {
    if c.me.flags & (state::REPLICA | state::PRIMARY) != 0 {
        return Err("ERR can only reset normal client connections".into());
    }
    if c.me.flags & state::MONITOR != 0 {
        super::admin::end_monitor(c.me.id);
    }
    c.sv.tracking.forget(c.me);
    c.me.end_multi();
    super::pubsub::leave_all(c.me);
    c.me.flags &= !(state::MONITOR
        | state::ASKING
        | state::READONLY
        | state::REPLY_OFF
        | state::REPLY_SKIP
        | state::REPLY_SKIP_NEXT
        | state::NO_TOUCH
        | state::NO_EVICT);
    c.me.db = 0;
    c.me.info.names.lock().unwrap().name.clear();
    c.out.v3 = config::DEFAULT_RESP.get() == 3;
    c.me.out.v3 = c.out.v3;
    let u = c.sv.acl.default_user();
    let authed = u.logs_in_alone();
    c.me.set_user(u, authed);
    c.out.status("RESET");
    Ok(())
}

// ---- lists of clients

/// The class of a client in lists and limits.
fn class(flags: u32) -> &'static str {
    match () {
        _ if flags & state::PRIMARY != 0 => "master",
        _ if flags & state::REPLICA != 0 && flags & state::MONITOR == 0 => "replica",
        _ if flags & state::PUBSUB != 0 => "pubsub",
        _ => "normal",
    }
}
fn letters(f: u32) -> String {
    let all = [
        (state::MONITOR, 'O'),
        (state::REPLICA, 'S'),
        (state::PRIMARY, 'M'),
        (state::PUBSUB, 'P'),
        (state::MULTI, 'x'),
        (state::BLOCKED | state::PAUSED, 'b'),
        (state::TRACKING, 't'),
        (state::BROKEN_REDIR, 'R'),
        (state::BCAST, 'B'),
        (state::DIRTY, 'd'),
        (state::CLOSING, 'c'),
        (state::UNIX, 'U'),
        (state::READONLY, 'r'),
        (state::NO_EVICT, 'e'),
        (state::NO_TOUCH, 'T'),
        (state::IMPORT, 'I'),
    ];
    let s: String = all.iter().filter(|x| f & x.0 != 0).map(|x| x.1).collect();
    if s.is_empty() { "N".into() } else { s }
}
/// One client as CLIENT LIST shows it.
pub fn line(i: &Info, now: u64) -> String {
    let n = i.names.lock().unwrap().clone();
    let g = |x: &std::sync::atomic::AtomicU64| x.load(Relaxed);
    let f = i.flags.load(Relaxed);
    let secs = |t: u64| now.saturating_sub(t) / 1000;
    let waiting = g(&i.waiting);
    let direct = waiting.min(16 << 10);
    let cmd = match i.cmd.load(Relaxed) {
        0 => "NULL",
        n => &srv().table.all[n as usize - 1].name,
    };
    let room = g(&i.out_room);
    format!(
        "id={} addr={} laddr={} fd={} name={} age={} idle={} flags={} db={} sub={} psub={} ssub={} multi={} watch={} \
         qbuf={} qbuf-free={} argv-mem={} multi-mem={} rbs={room} rbp={room} obl={direct} oll={} omem={} tot-mem={} \
         events={} cmd={cmd} user={} redir={} resp={} lib-name={} lib-ver={} tot-net-in={} tot-net-out={} tot-cmds={} io-thread={}",
        i.id,
        i.addr,
        i.laddr,
        i.fd,
        text::lossy(&n.name),
        secs(i.since),
        secs(g(&i.last)),
        letters(f),
        i.db.load(Relaxed),
        i.channels.load(Relaxed),
        i.patterns.load(Relaxed),
        i.shards.load(Relaxed),
        i.queued.load(Relaxed),
        i.watched.load(Relaxed),
        g(&i.unread),
        g(&i.unread_room),
        g(&i.args),
        g(&i.multi_bytes),
        (waiting - direct).div_ceil(16 << 10),
        waiting - direct,
        i.memory(),
        if f & state::WRITES != 0 { "rw" } else { "r" },
        n.user,
        i.redir.load(Relaxed),
        i.resp.load(Relaxed),
        text::lossy(&n.lib_name),
        text::lossy(&n.lib_ver),
        i.net_in.get(),
        i.net_out.get(),
        i.commands.get(),
        i.thread.load(Relaxed),
    )
}
/// Which clients CLIENT LIST and CLIENT KILL mean. Every condition exists with `not-` in front as well.
#[derive(Default)]
struct Filter {
    me: u64,
    skip_me: bool,
    ids: Option<Vec<i64>>,
    not_ids: Vec<i64>,
    /// Name of the condition, its value, and whether it is turned around.
    rules: Vec<(String, String, bool)>,
}
impl Filter {
    fn read(&mut self, a: Args) -> Res {
        let mut i = 2;
        while i < a.len() {
            let w = text::lossy(a[i]).to_ascii_lowercase();
            let (w, not) = w.strip_prefix("not-").map_or((&w[..], false), |w| (w, true));
            if w == "id" {
                i += 1;
                let from = i;
                let list = if not { &mut self.not_ids } else { self.ids.get_or_insert_default() };
                while let Some(n) = a.get(i).and_then(|b| text::int(b)) {
                    if n < 1 {
                        return Err("ERR client-id should be greater than 0".into());
                    }
                    list.push(n);
                    i += 1;
                }
                if from == i {
                    return Err(match a.len() > i {
                        true if self.skip_me => "ERR client-id should be greater than 0".into(),
                        true => "ERR Invalid client ID".into(),
                        _ => SYNTAX,
                    });
                }
                continue;
            }
            let Some(v) = a.get(i + 1).map(|b| text::lossy(b)) else { return Err(SYNTAX) };
            let positive = |what: &str| match text::int(v.as_bytes()) {
                None => Err(Fail(format!("ERR {what} is not an integer or out of range").into())),
                Some(n) if n <= 0 => Err(Fail(format!("ERR {what} should be greater than 0").into())),
                _ => Ok(()),
            };
            match w {
                "type"
                    if !["normal", "slave", "replica", "pubsub", "master", "primary"]
                        .contains(&v.to_ascii_lowercase().as_str()) =>
                {
                    return Err(format!("ERR Unknown client type '{v}'").into());
                }
                "user" if !srv().acl.knows(v.as_bytes()) => return Err(format!("ERR No such user '{v}'").into()),
                "flags" if !v.chars().all(|c| "OSMPxbtRBdcuAUreThIiEHN".contains(c)) => {
                    let place = if not { "the NOT-FLAGS" } else { "the provided" };
                    return Err(format!("ERR Unknown flags found in {place} filter: {v}").into());
                }
                "maxage" if !not => positive("maxage")?,
                "idle" if !not => positive("idle")?,
                "db" => {
                    let (what, n) = (if not { "NOT-DB" } else { "DB" }, text::int(v.as_bytes()));
                    let n = n.ok_or(format!("ERR {what} is not an integer or out of range"))?;
                    let most = srv().store.dbs() as i64 - 1;
                    if !(0..=most).contains(&n) {
                        return Err(format!("ERR {what} number should be between 0 and {most}").into());
                    }
                }
                "skipme" if !not => {
                    self.skip_me = match () {
                        _ if v.eq_ignore_ascii_case("yes") => true,
                        _ if v.eq_ignore_ascii_case("no") => false,
                        _ => return Err(SYNTAX),
                    };
                    i += 2;
                    continue;
                }
                "type" | "user" | "flags" | "addr" | "laddr" | "name" | "lib-name" | "lib-ver" | "ip" | "capa" => {}
                _ => return Err(SYNTAX),
            }
            self.rules.push((w.into(), v, not));
            i += 2;
        }
        Ok(())
    }
    fn fits(&self, i: &Info, now: u64) -> bool {
        let id = i.id as i64;
        if i.dead.load(SeqCst)
            || self.ids.as_ref().is_some_and(|l| !l.contains(&id))
            || self.not_ids.contains(&id)
            || (self.skip_me && i.id == self.me)
        {
            return false;
        }
        let (f, n) = (i.flags.load(Relaxed), i.names.lock().unwrap().clone());
        self.rules.iter().all(|(w, v, not)| {
            let hit = match w.as_str() {
                "type" => {
                    let v = v.to_ascii_lowercase();
                    let v = match v.as_str() {
                        "slave" => "replica",
                        "primary" => "master",
                        v => v,
                    };
                    class(f) == v
                }
                "user" => n.user == *v,
                "flags" => {
                    let l = letters(f);
                    v.chars().all(|c| l.contains(c))
                }
                "addr" => i.addr == *v,
                "laddr" => i.laddr == *v,
                "ip" => i.addr.rsplit_once(':').is_some_and(|x| x.0.trim_matches(['[', ']']) == v),
                "name" => n.name == v.as_bytes(),
                "lib-name" => n.lib_name == v.as_bytes(),
                "lib-ver" => n.lib_ver == v.as_bytes(),
                "db" => i.db.load(Relaxed).to_string() == *v,
                "maxage" => (now.saturating_sub(i.since) / 1000) as i64 >= v.parse().unwrap_or(i64::MAX),
                "idle" => (now.saturating_sub(i.last.load(Relaxed)) / 1000) as i64 >= v.parse().unwrap_or(i64::MAX),
                _ => false,
            };
            hit != *not
        })
    }
}
/// Ends the connection of another client. From now on nobody finds it any more.
pub fn end(t: &mut Thread, i: &Info) {
    i.dead.store(true, SeqCst);
    if i.flags.load(Relaxed) & state::PRIMARY != 0 {
        srv().link.ended.store(i.id, SeqCst);
    }
    i.hang_up();
    srv().clients[i.thread()].lock().unwrap().awake.remove(&i.id);
    if let Some(w) = i.waiter.lock().unwrap().clone() {
        w.cancel();
    }
    post(t, i.thread(), Mail::Kill { id: i.id });
}
fn kill(c: &mut Ctx, a: Args) -> Res {
    let mut f = Filter { me: c.me.id, ..Default::default() };
    let old = a.len() == 3;
    if old {
        f.rules.push(("addr".into(), text::lossy(a[2]), false));
    } else {
        f.skip_me = true;
        f.read(a)?;
    }
    c.me.show();
    let (mut n, mut replicas) = (0, vec![]);
    for i in c.sv.all_clients() {
        if !f.fits(&i, c.now) {
            continue;
        }
        n += 1;
        if i.flags.load(Relaxed) & state::REPLICA != 0 {
            replicas.push(i.id);
        }
        if i.id == c.me.id {
            end_after_reply(c.me);
        } else {
            end(c.t, &i);
        }
        if old {
            break;
        }
    }
    if !replicas.is_empty() && !c.t.open {
        crate::repl::wait_until_gone(&replicas);
    }
    match (old, n) {
        (true, 0) => return Err("ERR No such client".into()),
        (true, _) => c.out.ok(),
        _ => c.out.int(n),
    }
    Ok(())
}
