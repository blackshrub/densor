//! Values in the form of a file: DUMP and RESTORE.
use super::{List, is};
use crate::exec::{Args, Ctx, NOT_INT, Nil, Res, SYNTAX, Why};
use crate::{log, migrate, notify, save, text};
use densor_rdb as rdb;
use std::sync::atomic::{AtomicBool, Ordering::*};

/// DEBUG SET-SKIP-CHECKSUM-VALIDATION, for tests that damage values on purpose.
pub static ANY_CHECKSUM: AtomicBool = AtomicBool::new(false);

pub const LIST: List = &[
    ("dump", |c, a| {
        let r = c.look(a[1], |o, v| {
            let Some(v) = v else {
                o.nil();
                return Ok(());
            };
            o.bulk(&dump(&v)?);
            Ok(())
        });
        r.map_err(|e: String| format!("ERR {e}").into())
    }),
    ("restore", restore),
    ("restore-asking", restore),
    ("migrate", |c, a| {
        let p = migrate::plan(a)?;
        if !p.keys.iter().any(|k| c.exists(k)) {
            c.out.status("NOKEY");
            return Ok(());
        }
        if !c.may_block() {
            return migrate::now(c, &p);
        }
        c.wait_for(&[], 0, Nil::Bulk, Why::Move);
        Ok(())
    }),
];
/// A value as DUMP gives it. Only hashes with fields that expire need the newer form, and older servers an older one.
pub fn dump(v: &densor_store::value::View) -> Result<Vec<u8>, String> {
    let newer = matches!(v, densor_store::value::View::Hash(h) if h.min_exp() != u64::MAX);
    save::lend(v, |x| rdb::dump(x, form(newer))).map_err(|e| e.to_string())
}
/// The same for one that comes from another server.
pub fn pack(v: &rdb::Value) -> Result<Vec<u8>, String> {
    let newer = matches!(v, rdb::Value::Hash(l) if l.iter().any(|x| x.2.is_some()));
    v.with_ref(|x| rdb::dump(x, form(newer))).map_err(|e| e.to_string())
}
fn form(newer: bool) -> rdb::Options {
    let mut opt = save::leaving();
    if opt.target.version() >= 11 {
        opt.target = if newer { rdb::Target::Valkey } else { rdb::Target::Common };
    }
    opt
}
fn restore(c: &mut Ctx, a: Args) -> Res {
    let (mut replace, mut absolute, mut used, mut i) = (false, false, false, 4);
    while i < a.len() {
        let more = i + 1 < a.len();
        match () {
            _ if is(a[i], "replace") => replace = true,
            _ if is(a[i], "absttl") => absolute = true,
            _ if is(a[i], "idletime") && more && !used => {
                if text::int(a[i + 1]).ok_or(NOT_INT)? < 0 {
                    return Err("ERR Invalid IDLETIME value, must be >= 0".into());
                }
                (used, i) = (true, i + 1);
            }
            _ if is(a[i], "freq") && more && !used => {
                if !(0..256).contains(&text::int(a[i + 1]).ok_or(NOT_INT)?) {
                    return Err("ERR Invalid FREQ value, must be >= 0 and <= 255".into());
                }
                (used, i) = (true, i + 1);
            }
            _ => return Err(SYNTAX),
        }
        i += 1;
    }
    let key = a[1];
    if !replace && c.exists(key) {
        return Err("BUSYKEY Target key name already exists.".into());
    }
    let ttl = text::int(a[2]).ok_or(NOT_INT)?;
    if ttl < 0 {
        return Err("ERR Invalid TTL value, must be >= 0".into());
    }
    if !absolute && ttl.checked_add(c.now as i64).is_none() {
        return Err("ERR invalid expire time in 'restore' command".into());
    }
    let v = match read(a[3]) {
        Ok(v) => v,
        Err(rdb::Error::Checksum | rdb::Error::Unsupported(_) | rdb::Error::Sink(_)) => {
            return Err("ERR DUMP payload version or checksum are wrong".into());
        }
        Err(e) => {
            log::verbose(&format!("Internal error in RDB of a RESTORE command -> {e}"));
            return Err("ERR Bad data format".into());
        }
    };
    let exp = match ttl as u64 {
        0 => 0,
        t if absolute => t,
        t => c.now.saturating_add(t),
    };
    let gone = replace && c.remove(key);
    let v = if exp != 0 && exp <= c.now { None } else { save::accept(v, c.now) };
    let Some(v) = v else {
        if gone {
            c.send(&[if c.sv.config.on("lazyfree-lazy-server-del") { b"UNLINK" } else { b"DEL" }, key]);
            c.changed(notify::GENERIC, "del", key);
        }
        c.out.ok();
        return Ok(());
    };
    c.put(key, v, exp);
    if exp != 0 && !absolute && c.t.feeding {
        let at = exp.to_string();
        let mut l: Vec<&[u8]> = a.to_vec();
        l[2] = at.as_bytes();
        l.push(b"ABSTTL");
        c.send(&l);
    }
    c.changed(notify::GENERIC, "restore", key);
    c.out.ok();
    Ok(())
}
pub fn read(b: &[u8]) -> Result<rdb::Value, rdb::Error> {
    if let [.., low, high, _, _, _, _, _, _, _, _] = *b {
        save::readable(u16::from_le_bytes([low, high]).into())?;
    }
    if !ANY_CHECKSUM.load(Relaxed) || b.len() < 10 {
        return rdb::restore(b);
    }
    let mut b = b.to_vec();
    let n = b.len() - 8;
    let sum = rdb::crc64(0, &b[..n]).to_le_bytes();
    b[n..].copy_from_slice(&sum);
    rdb::restore(&b)
}
