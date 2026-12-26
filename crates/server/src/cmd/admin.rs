//! Commands about the connection and the server.
use super::{List, is};
use crate::client::{Client, state};
use crate::command::Command;
use crate::config;
use crate::exec::{Args, Ctx, Fail, Res, SYNTAX, Thread};

pub const LIST: List = &[
    ("ping", |c, a| {
        if a.len() > 2 {
            return Err(crate::exec::wrong_arity(c.cmd).into());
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
        c.me.flags |= state::CLOSING;
        c.me.net.closing = true;
        Ok(())
    }),
    ("config", |c, _| Err(no_sub(c.cmd))),
    ("config|help", help),
    ("config|get", |c, a| {
        let mut hits = std::collections::BTreeMap::new();
        for p in &a[2..] {
            let p = p.to_ascii_lowercase();
            for i in &c.sv.config.items {
                for n in [i.name, i.alias] {
                    if !n.is_empty() && !i.has('H') && crate::text::glob(&p, n.as_bytes(), true) {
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
    ("config|set", |c, a| {
        if a.len() % 2 != 0 {
            return Err(crate::exec::wrong_arity(c.cmd).into());
        }
        for p in a[2..].chunks(2) {
            let n = crate::text::lossy(p[0]);
            let Some(i) = c.sv.config.find(&n) else {
                return Err(format!("ERR Unknown option or number of arguments for CONFIG SET - '{n}'").into());
            };
            let v = i.check(&crate::text::lossy(p[1]));
            let v = v.map_err(|e| {
                Fail(format!("ERR CONFIG SET failed (possibly related to argument '{n}') - {e}").into())
            })?;
            i.put(&v);
        }
        c.sv.adjust();
        c.out.ok();
        Ok(())
    }),
    ("info", |c, _| {
        c.out.verbatim(
            "txt",
            format!("# Server\r\nredis_version:7.2.4\r\nprocess_id:{}\r\n", std::process::id()).as_bytes(),
        );
        Ok(())
    }),
    ("command", |c, _| {
        c.out.array(0);
        Ok(())
    }),
    ("shutdown", |_, _| std::process::exit(0)),
    ("client", |c, _| Err(no_sub(c.cmd))),
    ("client|reply", |c, a| {
        match () {
            _ if is(a[2], "on") => {
                c.me.flags &= !(state::REPLY_OFF | state::REPLY_SKIP | state::REPLY_SKIP_NEXT);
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
];
/// A container command without a subcommand.
pub fn no_sub(c: &Command) -> Fail {
    crate::exec::wrong_arity(c).into()
}
pub fn help(c: &mut Ctx, _: Args) -> Res {
    let p = c.cmd.parent.unwrap();
    let name = c.sv.table.all[p].name.to_uppercase();
    let mut lines = vec![format!("{name} <subcommand> [<arg> [value] [opt] ...]. Subcommands are:")];
    for i in &c.sv.table.all[p].subs {
        let s = &c.sv.table.all[*i];
        lines.push(s.short().to_uppercase());
        lines.push(format!("    {}", s.doc.get("s").text()));
    }
    c.out.array(lines.len());
    lines.iter().for_each(|l| c.out.status(l));
    Ok(())
}
pub fn monitor(_: &mut Thread, _: &Client, _: &Command, _: Args) {}
pub fn end_monitor(_: u64) {}
pub const _UNUSED: i64 = config::Kind::Int as i64;
