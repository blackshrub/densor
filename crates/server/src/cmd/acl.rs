//! ACL: users, roles and their rights.
use super::List;
use super::admin::{help_lines, no_sub};
use super::client::{end, end_after_reply};
use super::is;
use crate::acl::{self, User};
use crate::client::Info;
use crate::command::category;
use crate::exec::{Args, Ctx, NOT_INT, Res, wrong_arity};
use crate::text;
use std::sync::atomic::Ordering::*;

const NO_FILE: &str = "ERR This Redis instance is not configured to use an ACL file. You may want to specify users via \
                       the ACL SETUSER command and then issue a CONFIG REWRITE (assuming you have a Redis \
                       configuration file set) in order to store users in the Redis configuration.";

pub const LIST: List = &[
    ("acl", |c, _| Err(no_sub(c.cmd))),
    ("acl|help", |c, _| {
        help_lines(
            c,
            &[
                "CAT [<category>]",
                "    List all commands that belong to <category>, or all command categories",
                "    when no category is specified.",
                "DELROLE <role> [<role> ...]",
                "    Delete a list of roles. None of them may be assigned to a user.",
                "DELUSER <username> [<username> ...]",
                "    Delete a list of users.",
                "DIGEST",
                "    Return one fingerprint of all rules, to compare servers with.",
                "DRYRUN <username> <command> [<arg> ...]",
                "    Returns whether the user can execute the given command without executing the command.",
                "GENPASS [<bits>]",
                "    Generate a secure 256-bit user password. The optional `bits` argument can",
                "    be used to specify a different size.",
                "GETROLE <role>",
                "    Get the role's details.",
                "GETUSER <username>",
                "    Get the user's details.",
                "LIST",
                "    Show users and roles in config file format.",
                "LOAD",
                "    Reload users from the ACL file.",
                "LOG [<count> | RESET]",
                "    Show the ACL log entries.",
                "ROLES",
                "    List all the role names.",
                "SAVE",
                "    Save the current config to the ACL file.",
                "SETROLE <role> <attribute> [<attribute> ...]",
                "    Create or modify a role with the specified attributes.",
                "SETUSER <username> <attribute> [<attribute> ...]",
                "    Create or modify a user with the specified attributes.",
                "USERS",
                "    List all the registered usernames.",
                "WHOAMI",
                "    Return the current connection username.",
            ],
        )
    }),
    ("acl|cat", |c, a| {
        if a.len() == 2 {
            let names: Vec<&str> = category::NAMES.iter().map(|n| n.1).collect();
            c.out.texts(&names);
            return Ok(());
        }
        only(c, a, 3)?;
        let name = text::lossy(a[2]).to_ascii_lowercase();
        let Some(n) = category::NAMES.iter().find(|n| n.1 == name) else {
            return Err(format!("ERR Unknown category '{}'", text::lossy(&a[2][..a[2].len().min(128)])).into());
        };
        let l: Vec<&str> = c.sv.table.all.iter().filter(|x| x.acl & n.0 != 0).map(|x| x.real()).collect();
        c.out.texts(&l);
        Ok(())
    }),
    ("acl|whoami", |c, _| {
        let n = c.me.user.name.clone();
        c.out.bulk(&n);
        Ok(())
    }),
    ("acl|users", |c, _| {
        c.out.texts(&c.sv.acl.names(false));
        Ok(())
    }),
    ("acl|roles", |c, _| {
        c.out.texts(&c.sv.acl.names(true));
        Ok(())
    }),
    ("acl|list", |c, _| {
        c.out.texts(&c.sv.acl.lines());
        Ok(())
    }),
    ("acl|digest", |c, _| {
        c.out.text(&c.sv.acl.digest());
        Ok(())
    }),
    ("acl|getuser", |c, a| {
        if !c.sv.acl.show_user(a[2], &mut c.out) {
            c.out.nil_array();
        }
        Ok(())
    }),
    ("acl|getrole", |c, a| {
        if !c.sv.acl.show_role(a[2], &mut c.out) {
            c.out.nil_array();
        }
        Ok(())
    }),
    ("acl|setuser", |c, a| {
        let old = c.sv.acl.user(a[2]);
        c.sv.acl.set_user(a[2], &a[3..], &c.sv.table).map_err(|e| format!("ERR {e}"))?;
        if let (Some(old), Some(new)) = (old, c.sv.acl.user(a[2]))
            && old.loses_channels(&new)
        {
            stop_listening(c);
        }
        c.t.settle = true;
        c.out.ok();
        Ok(())
    }),
    ("acl|setrole", |c, a| {
        c.sv.acl.set_role(a[2], &a[3..], &c.sv.table).map_err(|e| format!("ERR {e}"))?;
        c.t.settle = true;
        stop_listening(c);
        c.out.ok();
        Ok(())
    }),
    ("acl|deluser", |c, a| {
        if a[2..].contains(&&b"default"[..]) {
            return Err("ERR The 'default' user cannot be removed".into());
        }
        let gone: Vec<u64> = a[2..].iter().filter_map(|n| c.sv.acl.user(n)).map(|u| u.number()).collect();
        c.out.count(c.sv.acl.delete_users(&a[2..]));
        close_all(c, |i| gone.contains(&i.user.load(Relaxed)));
        c.t.settle = true;
        Ok(())
    }),
    ("acl|delrole", |c, a| {
        let n = c.sv.acl.delete_roles(&a[2..]).map_err(|e| format!("ERR {e}"))?;
        c.out.count(n);
        Ok(())
    }),
    ("acl|load", |c, _| {
        let file = c.sv.config.text("aclfile");
        if file.is_empty() {
            return Err(NO_FILE.into());
        }
        c.sv.acl.load(&file, &c.sv.table).map_err(|e| format!("ERR {e}"))?;
        let left = c.sv.acl.numbers();
        // Zero is work of the server itself.
        close_all(c, |i| {
            let n = i.user.load(Relaxed);
            n != 0 && !left.contains(&n)
        });
        stop_listening(c);
        c.t.settle = true;
        c.out.ok();
        Ok(())
    }),
    ("acl|save", |c, _| {
        let file = c.sv.config.text("aclfile");
        if file.is_empty() {
            return Err(NO_FILE.into());
        }
        c.sv.acl.save(&file).map_err(|e| {
            crate::log::warn(&format!("Saving the ACL file '{file}' failed: {e}"));
            "ERR There was an error trying to save the ACLs. Please check the server logs for more information"
        })?;
        c.out.ok();
        Ok(())
    }),
    ("acl|genpass", |c, a| {
        only(c, a, 3)?;
        let bits = a.get(2).map_or(Some(256), |b| text::int(b)).ok_or(NOT_INT)?;
        if !(1..=4096).contains(&bits) {
            return Err("ERR ACL GENPASS argument must be the number of bits for the output password, a positive \
                        number up to 4096"
                .into());
        }
        let n = (bits as usize).div_ceil(4);
        let mut b = vec![0; n.div_ceil(2)];
        ring::rand::SecureRandom::fill(&ring::rand::SystemRandom::new(), &mut b)
            .map_err(|_| "ERR The system could not supply random bytes")?;
        c.out.text(&text::hex(&b)[..n]);
        Ok(())
    }),
    ("acl|log", |c, a| {
        only(c, a, 3)?;
        let n = match a.get(2) {
            None => 10,
            Some(w) if is(w, "reset") => {
                c.sv.acl.clear_log();
                c.out.ok();
                return Ok(());
            }
            Some(w) => text::int(w).ok_or(NOT_INT)?.max(0),
        };
        c.sv.acl.show_log(n as usize, c.now, &mut c.out);
        Ok(())
    }),
    ("acl|dryrun", |c, a| {
        let u = c.sv.acl.user(a[2]).ok_or_else(|| format!("ERR User '{}' not found", text::lossy(a[2])))?;
        let l = &a[3..];
        let t = &c.sv.table;
        let cmd = t.find(l[0]).and_then(|x| match l.get(1) {
            Some(w) if !x.subs.is_empty() => t.sub(x, w),
            _ => Some(x),
        });
        let cmd = cmd.ok_or_else(|| format!("ERR Command '{}' not found", text::lossy(l[0])))?;
        if !cmd.arity_ok(l.len()) {
            return Err(wrong_arity(cmd).into());
        }
        match u.check(cmd, l, c.me.db) {
            Ok(()) => c.out.ok(),
            Err(e) => c.out.text(&acl::why(&u, cmd, l, e, true)),
        }
        Ok(())
    }),
];
/// At most so many words.
fn only(_: &Ctx, a: Args, most: usize) -> Res {
    if a.len() <= most {
        return Ok(());
    }
    let sub = text::lossy(&a[1][..a[1].len().min(128)]);
    Err(format!("ERR unknown subcommand or wrong number of arguments for '{sub}'. Try ACL HELP.").into())
}
/// Closes connections, this one after its reply.
fn close_all(c: &mut Ctx, f: impl Fn(&Info) -> bool) {
    for i in c.sv.all_clients() {
        if !f(&i) {
            continue;
        }
        if i.id == c.me.id { end_after_reply(c.me) } else { end(c.t, &i) }
    }
}
/// Closes connections that listen to channels their user may not hear any more.
fn stop_listening(c: &mut Ctx) {
    let users: std::collections::HashMap<u64, std::sync::Arc<User>> = c.sv.acl.everyone();
    let mut gone = vec![];
    c.sv.channels.each(|name, pattern, id| {
        let Some(i) = c.sv.client(id) else { return };
        if users.get(&i.user.load(Relaxed)).is_some_and(|u| !u.may_hear(name, pattern)) {
            gone.push(id);
        }
    });
    if !gone.is_empty() {
        close_all(c, |i| gone.contains(&i.id));
    }
}
