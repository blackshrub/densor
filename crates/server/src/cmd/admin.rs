//! Commands for operators: settings, saves, the end of the server, and MONITOR.
use super::{List, is};
use crate::client::{Client, state};
use crate::command::{Command, flag};
use crate::config::{self, Item};
use crate::cron::{self, Ending};
use crate::exec::{Args, Block, Ctx, Fail, Nil, Res, SYNTAX, Thread, Why};
use crate::net::{self, Mail};
use crate::server::{gate, srv};
use crate::{log, memory, save, text};
use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::Ordering::*;

pub const LIST: List = &[
    ("config", |c, _| Err(no_sub(c.cmd))),
    ("config|help", help),
    ("config|get", |c, a| {
        let mut hits = BTreeMap::new();
        for p in &a[2..] {
            let exact = !p.iter().any(|b| matches!(b, b'*' | b'?' | b'['));
            for i in &c.sv.config.items {
                for n in [i.name, i.alias].into_iter().filter(|n| !n.is_empty()) {
                    if (exact || !i.has('H')) && text::glob(p, n.as_bytes(), true) {
                        hits.insert(n, i.text());
                    }
                }
            }
        }
        c.out.map(hits.len());
        for (n, v) in hits {
            c.out.text(n);
            c.out.text(&v);
        }
        Ok(())
    }),
    ("config|set", config_set),
    ("config|resetstat", |c, _| {
        c.sv.forget();
        memory::forget_peak();
        c.out.ok();
        Ok(())
    }),
    ("config|rewrite", |c, _| {
        if c.sv.config.file.read().unwrap().is_none() {
            return Err("ERR The server is running without a config file".into());
        }
        if let Err(e) = rewrite(false) {
            log::warn(&format!("CONFIG REWRITE failed: {e}"));
            return Err(format!("ERR Rewriting config file: {e}").into());
        }
        log::warn("CONFIG REWRITE executed with success.");
        c.out.ok();
        Ok(())
    }),
    ("save", |c, _| match save::now(c.t.id) {
        None => Err("ERR Background save already in progress".into()),
        Some(Err(_)) => Err("ERR The data could not be saved. Check server logs.".into()),
        Some(Ok(())) => {
            c.out.ok();
            Ok(())
        }
    }),
    ("bgsave", |c, a| {
        let st = &c.sv.save;
        let later = match a.get(1) {
            None => false,
            Some(w) if is(w, "schedule") && a.len() == 2 => true,
            Some(w) if is(w, "cancel") => {
                if a.len() != 2 {
                    return Err("ERR Cancel cannot be combined with other options".into());
                }
                let what = match () {
                    _ if st.saves() => "Background saving cancelled",
                    _ if st.scheduled.load(SeqCst) => "Scheduled background saving cancelled",
                    _ => return Err("ERR Background saving is currently not in progress or scheduled".into()),
                };
                save::cancel();
                c.out.status(what);
                return Ok(());
            }
            _ => return Err(SYNTAX),
        };
        if save::background() {
            c.out.status("Background saving started");
        } else if st.saves() {
            return Err("ERR Background save already in progress".into());
        } else if later {
            st.scheduled.store(true, SeqCst);
            c.out.status("Background saving scheduled");
        } else {
            return Err("ERR Another child process is active (AOF?): can't BGSAVE right now. Use BGSAVE SCHEDULE in \
                        order to schedule a BGSAVE whenever possible."
                .into());
        }
        Ok(())
    }),
    ("bgrewriteaof", |c, _| c.sv.log.background(c)),
    ("shutdown", |c, a| {
        let mut e = Ending::default();
        let mut abort = false;
        for w in &a[1..] {
            match () {
                _ if is(w, "nosave") && e.save != Some(true) => e.save = Some(false),
                _ if is(w, "save") && e.save != Some(false) => e.save = Some(true),
                _ if is(w, "now") => e.now = true,
                _ if is(w, "force") => e.force = true,
                _ if is(w, "abort") => abort = true,
                _ => return Err(SYNTAX),
            }
        }
        if abort {
            if a.len() > 2 {
                return Err(SYNTAX);
            }
            if !cron::go_on() {
                return Err("ERR No shutdown in progress.".into());
            }
            c.out.ok();
            return Ok(());
        }
        if !e.now && !c.may_block() {
            return Err("ERR SHUTDOWN without NOW or ABORT isn't allowed for DENY BLOCKING client".into());
        }
        if e.save != Some(false) && (c.t.aside || c.sv.has(gate::BUSY)) {
            return Err(crate::gate::busy().into());
        }
        log::warn("User requested shutdown...");
        c.block = Some(Box::new(Block { keys: vec![], until: 0, nil: Nil::Bulk, why: Why::End(e), args: None }));
        Ok(())
    }),
    ("monitor", |c, _| {
        if !c.may_block() {
            return Err("ERR MONITOR isn't allowed for DENY BLOCKING client".into());
        }
        if c.me.flags & state::MONITOR == 0 {
            c.me.flags |= state::MONITOR;
            c.sv.monitors.lock().unwrap().push((c.me.id, c.me.info.thread()));
            c.sv.gate(gate::MONITOR, true);
            c.me.regate();
        }
        c.out.ok();
        Ok(())
    }),
];
/// A container command without a subcommand.
pub fn no_sub(c: &Command) -> Fail {
    crate::exec::wrong_arity(c).into()
}
pub fn help(c: &mut Ctx, _: Args) -> Res {
    let p = c.cmd.parent.unwrap();
    let mut l = vec![];
    for i in &c.sv.table.all[p].subs {
        let s = &c.sv.table.all[*i];
        if s.short() != "help" {
            l.push(s.short().to_uppercase());
            l.push(format!("    {}", s.doc().get("s").text()));
        }
    }
    help_lines(c, &l)
}
pub fn help_lines<S: AsRef<str>>(c: &mut Ctx, l: &[S]) -> Res {
    let name = &c.sv.table.all[c.cmd.parent.unwrap_or(c.cmd.id)].name;
    c.out.array(l.len() + 3);
    c.out.status(&format!("{} <subcommand> [<arg> [value] [opt] ...]. Subcommands are:", name.to_uppercase()));
    l.iter().for_each(|x| c.out.status(x.as_ref()));
    c.out.status("HELP");
    c.out.status("    Print this help.");
    Ok(())
}

// ---- settings

fn config_set(c: &mut Ctx, a: Args) -> Res {
    if a.len() % 2 != 0 {
        return Err(SYNTAX);
    }
    let failed = |n: &str, e: &str| -> Fail {
        format!("ERR CONFIG SET failed (possibly related to argument '{n}') - {e}").into()
    };
    let mut list: Vec<(&Item, String)> = vec![];
    for p in a[2..].chunks(2) {
        let n = text::lossy(p[0]);
        let Some(i) = c.sv.config.find(&n) else {
            return Err(format!("ERR Unknown option or number of arguments for CONFIG SET - '{n}'").into());
        };
        let local = c.me.flags & state::UNIX != 0 || c.me.info.addr.starts_with("127.");
        let open = match c.sv.config.text("enable-protected-configs").as_str() {
            "yes" => true,
            "local" => local,
            _ => false,
        };
        // The take-over begins with the server, and can only be ended.
        if i.has('I') || i.name == "takeover" && !p[1].is_empty() {
            return Err(failed(&n, "can't set immutable config"));
        }
        if i.has('P') && !open {
            return Err(failed(&n, "can't set protected config"));
        }
        if i.has('L') && c.sv.has(gate::LOADING | gate::ASIDE) {
            return Err(crate::gate::LOADING.into());
        }
        if list.iter().any(|x| std::ptr::eq(x.0, i)) {
            return Err(failed(&n, "duplicate parameter"));
        }
        list.push((i, text::lossy(p[1])));
    }
    // Nothing changes unless every value is right.
    for (i, v) in &mut list {
        *v = i.check(v).map_err(|e| failed(i.name, &e))?;
    }
    let old: Vec<String> = list.iter().map(|x| x.0.text()).collect();
    list.iter().for_each(|(i, v)| i.put(v));
    c.sv.adjust();
    for (n, (i, _)) in list.iter().enumerate() {
        let Err(e) = apply(c, i.name) else { continue };
        log::warn(&format!(
            "Failed applying new configuration. Possibly related to new {} setting. Restoring previous settings.",
            i.name
        ));
        list.iter().zip(&old).for_each(|(x, v)| x.0.put(v));
        c.sv.adjust();
        for (x, _) in &list[..=n] {
            let _ = apply(c, x.name);
        }
        return Err(failed(i.name, &e));
    }
    c.out.ok();
    Ok(())
}
/// Makes the new value of a setting count, for those that are more than a value.
fn apply(c: &mut Ctx, name: &str) -> Result<(), String> {
    let sv = c.sv;
    match name {
        "port" => net::relisten().map_err(|_| "Unable to listen on this port. Check server logs.".into()),
        "memcached-port" | "memcached-tls" => {
            // It may be the first that needs the certificates.
            if !crate::tls::configure() {
                return Err("Unable to update TLS configuration. Check server logs.".into());
            }
            net::relisten().map_err(|_| "Unable to listen on this port. Check server logs.".into())
        }
        "tls-auto-reload-interval" => Ok(()),
        "takeover" => {
            crate::takeover::emptied(None);
            Ok(())
        }
        "mirror" => crate::mirror::adjust(),
        "change-stream" | "change-stream-size" => {
            if name == "change-stream" {
                crate::changes::is_free(c.t)?;
            }
            crate::changes::adjust(c.t);
            Ok(())
        }
        n if n.starts_with("tls-") => {
            if !crate::tls::configure() {
                return Err("Unable to update TLS configuration. Check server logs.".into());
            }
            match n {
                "tls-port" => net::relisten().map_err(|_| "Unable to listen on this port. Check server logs.".into()),
                _ => Ok(()),
            }
        }
        "bind" => {
            net::relisten().map_err(|_| "Failed to bind to specified addresses.")?;
            crate::http::relisten()
        }
        "http-port" | "http-tls" => {
            // It may be the first that needs the certificates.
            if !crate::tls::configure() {
                return Err("Unable to update TLS configuration. Check server logs.".into());
            }
            crate::http::relisten()
        }
        "dir" => enter_dir(),
        "audit-events" | "audit-keys" => {
            crate::audit::configure();
            Ok(())
        }
        "tracking-table-max-keys" => {
            sv.tracking.limit();
            Ok(())
        }
        "maxclients" => {
            let (want, most) = (config::MAX_CLIENTS.get(), cron::allow_files());
            if most < want {
                return Err(format!(
                    "The operating system is not able to handle the specified number of clients, try with {most}"
                ));
            }
            Ok(())
        }
        "client-output-buffer-limit" => {
            net::read_output_limits();
            Ok(())
        }
        "oom-score-adj" | "oom-score-adj-values" => cron::oom_score(),
        "acl-password-hash" => {
            sv.acl.changed();
            Ok(())
        }
        "requirepass" => {
            sv.acl.set_password(&sv.config.text("requirepass"));
            Ok(())
        }
        "maxmemory" | "maxmemory-policy" => {
            crate::evict::adjust();
            if name == "maxmemory" {
                crate::evict::warn_about(config::MAX_MEMORY.size() as u64);
                // Its limit may be a part of this one.
                crate::evict::limit_clients(c.t);
            }
            Ok(())
        }
        "maxmemory-clients" => {
            crate::evict::limit_clients(c.t);
            Ok(())
        }
        "value-compression" => {
            sv.store.tidy.plain.store(!config::PACK_VALUES.on(), Relaxed);
            Ok(())
        }
        "jemalloc-bg-thread" => {
            crate::memory::background(sv.config.on("jemalloc-bg-thread"));
            Ok(())
        }
        "appendonly" => sv.log.switch(c),
        "aof-disable-auto-gc" => {
            sv.log.clean();
            Ok(())
        }
        _ => Ok(()),
    }
}
/// Goes to the folder of the setting `dir`, which then holds the full path.
pub fn enter_dir() -> Result<(), String> {
    let i = srv().config.find("dir").expect("a known setting");
    std::env::set_current_dir(i.text()).map_err(|e| text::os(&e))?;
    if let Ok(d) = std::env::current_dir() {
        i.put(&d.to_string_lossy());
    }
    Ok(())
}
const MARK: &str = "# Generated by CONFIG REWRITE";
/// The lines that stand for a setting in a file.
fn lines(i: &Item, v: &str) -> Vec<String> {
    let w: Vec<&str> = v.split_whitespace().collect();
    let several = |n: usize| w.chunks(n).map(|c| format!("{} {}", i.name, c.join(" "))).collect::<Vec<_>>();
    // A word that the file would read in another way is written in quotes.
    let word = |w: &str| {
        let plain = w.bytes().all(|b| b.is_ascii_graphic() && !matches!(b, b'"' | b'\'' | b'\\'));
        if plain && !w.is_empty() { w.to_string() } else { text::quoted(w.as_bytes()) }
    };
    match i.name {
        "save" if w.is_empty() => vec!["save \"\"".into()],
        "replicaof" => {
            v.rsplit_once(' ').map(|(host, port)| format!("replicaof {} {port}", word(host))).into_iter().collect()
        }
        "save" => several(2),
        "client-output-buffer-limit" => several(4),
        _ if i.kind == config::Kind::Memory && !v.ends_with('%') => {
            let n: u64 = v.parse().unwrap_or(0);
            let unit = [(1 << 30, "gb"), (1 << 20, "mb"), (1 << 10, "kb")].iter().find(|u| n > 0 && n % u.0 == 0);
            vec![unit.map_or(format!("{} {v}", i.name), |u| format!("{} {}{}", i.name, n / u.0, u.1))]
        }
        _ if i.kind == config::Kind::Text && (!i.has('A') || w.is_empty()) => {
            vec![format!("{} {}", i.name, text::quoted(v.as_bytes()))]
        }
        _ => vec![format!("{} {}", i.name, w.iter().map(|w| word(w)).collect::<Vec<_>>().join(" "))],
    }
}
/// Writes the settings of now into the file the server was started with. Comments and order stay.
pub fn rewrite(all: bool) -> Result<(), String> {
    let conf = &srv().config;
    let Some(path) = conf.file.read().unwrap().clone() else { return Err("no config file".into()) };
    let size = || std::fs::metadata(&path).map_or(0, |m| m.len());
    let old = match std::fs::read_to_string(&path) {
        // What was not read would be lost.
        Ok(t) if (t.len() as u64) < size() => return Err("the old file could not be read in full".into()),
        Ok(t) => t,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => String::new(),
        Err(e) => return Err(text::os(&e)),
    };
    // Every setting with the lines of the file that name it.
    let mut out: Vec<Option<String>> = vec![];
    let mut places: BTreeMap<String, Vec<usize>> = BTreeMap::new();
    let mut marked = false;
    for l in old.lines() {
        let t = l.trim();
        if t == MARK {
            marked = true;
        }
        if !t.is_empty() && !t.starts_with('#') {
            match text::words(t.as_bytes()) {
                Some(w) if !w.is_empty() => {
                    let n = text::lossy(&w[0]).to_ascii_lowercase();
                    let n = conf.find(&n).map_or(n, |i| i.name.to_string());
                    places.entry(n).or_default().push(out.len());
                }
                _ => {
                    out.push(Some(format!("# ??? {t}")));
                    continue;
                }
            }
        }
        out.push(Some(t.to_string()));
    }
    let mut put = |name: &str, new: Vec<String>, always: bool| {
        let mut old = places.remove(name).unwrap_or_default().into_iter();
        if old.len() == 0 && !always {
            return;
        }
        for l in new {
            match old.next() {
                Some(i) => out[i] = Some(l),
                None => {
                    if !marked {
                        out.push(Some(MARK.into()));
                        marked = true;
                    }
                    out.push(Some(l));
                }
            }
        }
        // Lines that are left over say something that is not true any more.
        old.for_each(|i| out[i] = None);
    };
    for i in &conf.items {
        let v = i.text();
        // An empty value of a setting that nobody set says nothing.
        put(i.name, lines(i, &v), all || !i.is_default(&v));
    }
    // With an ACL file the users are there.
    let acl = &srv().acl;
    let show = conf.text("aclfile").is_empty() && !acl.untouched(&conf.text("requirepass"));
    let users: Vec<String> = if show { acl.lines().iter().map(|l| crate::acl::for_file(l)).collect() } else { vec![] };
    for kind in ["role", "user"] {
        let mine = |l: &&String| l.split(' ').next() == Some(kind);
        put(kind, users.iter().filter(mine).cloned().collect(), true);
    }
    let mut text = String::new();
    let mut empty = true;
    for l in out.into_iter().flatten() {
        if l.is_empty() && empty {
            continue;
        }
        empty = l.is_empty();
        text.push_str(&l);
        text.push('\n');
    }
    let to = std::path::PathBuf::from(&path);
    let tmp = std::path::PathBuf::from(format!("{path}.{}", std::process::id()));
    save::replace(&to, &tmp, |f| f.add(text.as_bytes()).map_err(|e| text::os(&e)))
}

// ---- MONITOR

/// Arguments that nobody else may see: passwords, and what may hold one.
pub fn secret(cmd: &Command, a: Args, i: usize) -> bool {
    match cmd.real() {
        _ if i == 0 => false,
        "auth" => true,
        "hello" => a[..i].iter().rposition(|w| is(w, "auth")).is_some_and(|k| k > 1 && i - k <= 2),
        "acl|setuser" => i > 1,
        "config|set" => i > 2 && i % 2 == 1 && srv().config.find(&text::lossy(a[i - 1])).is_some_and(|x| x.has('S')),
        "migrate" => is(a[i - 1], "auth") || is(a[i - 1], "auth2") || (i > 1 && is(a[i - 2], "auth2")),
        _ => false,
    }
}
/// The same for the audit file. Which user got which rights has to stand there, and their passwords have not: a word that
/// is no rule may be a password whose first character was forgotten.
pub fn secret_there(cmd: &Command, a: Args, i: usize) -> bool {
    const RULES: [&str; 14] = [
        "on",
        "off",
        "reset",
        "nopass",
        "resetpass",
        "allkeys",
        "resetkeys",
        "allcommands",
        "nocommands",
        "allchannels",
        "resetchannels",
        "alldbs",
        "resetdbs",
        "clearselectors",
    ];
    if cmd.real() != "acl|setuser" {
        return secret(cmd, a, i);
    }
    i > 2
        && !matches!(a[i].first(), Some(b'+' | b'-' | b'~' | b'%' | b'&' | b'('))
        && !RULES.iter().any(|r| is(a[i], r))
}
/// Shows a command to everybody who listens with MONITOR.
#[cold]
pub fn monitor(t: &mut Thread, me: &Client, cmd: &Command, a: Args) {
    if !cmd.has(flag::SKIP_MONITOR | flag::ADMIN) {
        show(t, me, cmd, a);
    }
}
/// Shows a request to all clients that watch, if there are any.
pub fn show(t: &mut Thread, me: &Client, cmd: &Command, a: Args) {
    if !srv().has(gate::MONITOR) {
        return;
    }
    let us = t.moment();
    let from = match () {
        _ if me.flags & state::SCRIPT != 0 => "lua".into(),
        _ if me.flags & state::UNIX != 0 => format!("unix:{}", me.info.addr.trim_end_matches(":0")),
        _ => me.info.addr.clone(),
    };
    let mut s = format!("+{}.{:06} [{} {from}]", us / 1_000_000, us % 1_000_000, me.db);
    for (i, x) in a.iter().enumerate() {
        s.push(' ');
        s.push_str(&if secret(cmd, a, i) { "\"(redacted)\"".into() } else { text::quoted(x) });
    }
    s.push_str("\r\n");
    let b: Arc<[u8]> = s.into_bytes().into();
    let mut by: BTreeMap<usize, Vec<u64>> = BTreeMap::new();
    srv().monitors.lock().unwrap().iter().for_each(|m| by.entry(m.1).or_default().push(m.0));
    for (thread, ids) in by {
        net::post(t, thread, Mail::Raw { ids, b: b.clone() });
    }
}
pub fn end_monitor(id: u64) {
    let mut l = srv().monitors.lock().unwrap();
    l.retain(|m| m.0 != id);
    if l.is_empty() {
        srv().gate(gate::MONITOR, false);
    }
}
/// Milliseconds until the server ends, once that is decided.
pub fn ending() -> Option<u64> {
    cron::left()
}
