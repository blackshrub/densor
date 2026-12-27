//! What clients on `memcached-port` ask for. `net.rs` reads their lines and calls these commands, whose replies are in
//! Memcached's form.
use super::strings::{Expiry, If, store};
use super::{List, keys};
use crate::exec::{Args, Ctx, NOT_INT, Res, SYNTAX};
use crate::memcached::{cas, moment, number, pack, unpack};
use crate::notify::GENERIC;
use std::io::Write;

pub const LIST: List = &[("mc.get", get), ("mc.store", put), ("mc.delete", delete), ("mc.touch", touch)];

/// Clients on other ports could not read the replies.
fn check_port(c: &Ctx) -> Res {
    if c.me.info.mc { Ok(()) } else { Err(format!("ERR unknown command '{}'", c.cmd.name).into()) }
}
/// mc.get key [cas]
fn get(c: &mut Ctx, a: Args) -> Res {
    check_port(c)?;
    c.text(a[1], |out, v| {
        let Some(v) = v else { return };
        let (flags, data) = unpack(v);
        out.raw(b"VALUE ");
        out.raw(a[1]);
        let _ = write!(out.b, " {flags} {}", data.len());
        if a.len() > 2 {
            let _ = write!(out.b, " {}", cas(v));
        }
        out.raw(b"\r\n");
        out.raw(data);
        out.raw(b"\r\n");
    })
}
/// mc.store key set|add|replace flags exptime data
fn put(c: &mut Ctx, a: Args) -> Res {
    check_port(c)?;
    let [key, how, flags, exptime, data] = a[1..] else { return Err(SYNTAX) };
    let (flags, exptime) = (number(flags).ok_or(NOT_INT)?, number(exptime).ok_or(NOT_INT)?);
    let cond = match how {
        b"add" => If::Absent,
        b"replace" => If::Present,
        _ => If::Always,
    };
    let exp = match moment(exptime, c.now) {
        0 => Expiry::None,
        at => Expiry::At(at),
    };
    let done = store(c, key, &pack(flags, data), exp, cond, false)?;
    c.out.raw(if done { b"STORED\r\n" } else { b"NOT_STORED\r\n" });
    Ok(())
}
/// mc.delete key
fn delete(c: &mut Ctx, a: Args) -> Res {
    check_port(c)?;
    let there = c.remove(a[1]);
    if there {
        c.changed(GENERIC, "del", a[1]);
        c.send(&[b"DEL", a[1]]);
    }
    c.out.raw(if there { b"DELETED\r\n" } else { b"NOT_FOUND\r\n" });
    Ok(())
}
/// mc.touch key exptime
fn touch(c: &mut Ctx, a: Args) -> Res {
    check_port(c)?;
    let at = moment(number(a[2]).ok_or(NOT_INT)?, c.now);
    let Some(before) = c.expiry(a[1]) else {
        c.out.raw(b"NOT_FOUND\r\n");
        return Ok(());
    };
    if at != 0 {
        keys::expire_at(c, a[1], at);
    } else if before != 0 {
        c.set_expiry(a[1], 0);
        c.changed(GENERIC, "persist", a[1]);
        c.send(&[b"PERSIST", a[1]]);
    }
    c.out.raw(b"TOUCHED\r\n");
    Ok(())
}
