//! SORT.
use super::{List, is};
use crate::client::Gate;
use crate::exec::{Args, Ctx, NOT_INT, Res, SYNTAX, WRONG_TYPE};
use crate::notify::{GENERIC, LIST as LIST_CLASS};
use crate::text;
use densor_store::bytes::Item;
use densor_store::epoch::worked;
use densor_store::list::List as Items;
use densor_store::record::Kind;
use densor_store::value::{Value, View};
use std::cmp::Ordering;

pub const LIST: List = &[("sort", |c, a| sort(c, a, true, true)), ("sort_ro", |c, a| sort(c, a, false, true))];

/// Whether BY or GET name keys that the arguments do not list.
pub fn looks_elsewhere(a: Args) -> bool {
    a.windows(2).skip(2).any(|w| (is(w[0], "by") && w[1].contains(&b'*')) || (is(w[0], "get") && w[1] != b"#"))
}

/// The value that a pattern such as `weight_*` or `user_*->age` names for an element.
fn lookup(c: &mut Ctx, pattern: &[u8], x: &[u8]) -> Option<Vec<u8>> {
    if pattern == b"#" {
        return Some(x.to_vec());
    }
    let star = pattern.iter().position(|b| *b == b'*')?;
    let arrow = pattern[star + 1..].windows(2).position(|w| w == b"->").map(|i| star + 1 + i);
    let arrow = arrow.filter(|i| i + 2 < pattern.len());
    let end = arrow.unwrap_or(pattern.len());
    let key = [&pattern[..star], x, &pattern[star + 1..end]].concat();
    let now = c.now;
    c.look(&key, |_, v| match (v, arrow) {
        (Some(View::Str(b)), None) => Some(b.to_vec()),
        (Some(View::Hash(h)), Some(i)) => {
            h.get(Item::new(&pattern[i + 2..]), |e| (e.exp == 0 || e.exp > now).then(|| e.val.to_vec())).flatten()
        }
        _ => None,
    })
}
/// A number the way `strtod` reads it.
fn weight(b: &[u8]) -> Option<f64> {
    let b = b.trim_ascii_start();
    if b.is_empty() { Some(0.0) } else { text::float(b) }
}
/// `share`: others may use the keys while it works.
fn sort(c: &mut Ctx, a: Args, may_store: bool, share: bool) -> Res {
    let (mut down, mut alpha, mut skip, mut most, mut i) = (false, false, 0i64, -1i64, 2);
    let (mut by, mut get, mut into) = (None, vec![], None);
    while i < a.len() {
        let (w, left) = (a[i], a.len() - i - 1);
        match () {
            _ if is(w, "asc") => down = false,
            _ if is(w, "desc") => down = true,
            _ if is(w, "alpha") => alpha = true,
            _ if is(w, "limit") && left >= 2 => {
                (skip, most) = (text::int(a[i + 1]).ok_or(NOT_INT)?, text::int(a[i + 2]).ok_or(NOT_INT)?);
                i += 2;
            }
            _ if may_store && is(w, "store") && left >= 1 => {
                into = Some(a[i + 1]);
                i += 1;
            }
            _ if is(w, "by") && left >= 1 => {
                if a[i + 1].contains(&b'*') {
                    elsewhere(c, a, "BY")?;
                }
                by = Some(a[i + 1]);
                i += 1;
            }
            _ if is(w, "get") && left >= 1 => {
                if a[i + 1] != b"#" {
                    elsewhere(c, a, "GET")?;
                }
                get.push(a[i + 1]);
                i += 1;
            }
            _ => return Err(SYNTAX),
        }
        i += 1;
    }
    let far = looks_elsewhere(a);
    let mut keep = by.is_some_and(|p| !p.contains(&b'*'));
    let mut list: Vec<Vec<u8>> = vec![];
    let kind = c.kind(a[1]);
    // A set has no order of its own: what is written down has to be the same everywhere.
    if keep && kind == Some(Kind::Set) && (into.is_some() || c.me.flags & crate::client::state::SCRIPT != 0) {
        (keep, alpha, by) = (false, true, None);
    }
    c.look(a[1], |_, v| {
        let mut add = |x: Item| {
            list.push(x.to_vec());
            true
        };
        match v {
            None => {}
            Some(View::List(l)) => l.range(0, l.len(), &mut add),
            Some(View::Set(s)) => s.each(|e| add(e.key)),
            Some(View::ZSet(z)) => z.range(0, z.len(), |m, _| add(m)),
            _ => return Err(WRONG_TYPE),
        }
        Ok(())
    })?;
    // What follows is about copies, unless other keys are looked at.
    let mut apart = None;
    if !far {
        match into {
            None => c.release(),
            Some(_) if share => apart = c.apart(&a[1..2], list.len()),
            _ => {}
        }
    }
    let list = arrange(c, list, Order { by, alpha, down, keep, set: kind == Some(Kind::Set), skip, most });
    if c.again(&a[1..2], apart) {
        return sort(c, a, may_store, false);
    }
    let list = list?;
    let from = list.len().min(skip.max(0) as usize);
    let n = if most < 0 { list.len() - from } else { (list.len() - from).min(most as usize) };
    let list = &list[from..from + n];
    let Some(to) = into else {
        c.out.array(n * get.len().max(1));
        for x in list {
            if get.is_empty() {
                c.out.bulk(x);
            }
            for p in &get {
                match lookup(c, p, x) {
                    Some(v) => c.out.bulk(&v),
                    None => c.out.nil(),
                }
            }
            worked(1);
        }
        return Ok(());
    };
    let mut new = Items::default();
    for x in list {
        if get.is_empty() {
            new.push(Item::new(x), false);
        }
        for p in &get {
            let v = lookup(c, p, x).unwrap_or_default();
            new.push(Item::new(&v), false);
        }
    }
    super::list::fit(&mut new);
    let n = new.len();
    c.own(to, |c| {
        if n > 0 {
            c.put(to, Value::List(new), 0);
            c.changed(LIST_CLASS, "sortstore", to);
            c.dirty += n as u64 - 1;
        } else if c.remove(to) {
            c.changed(GENERIC, "del", to);
        }
    });
    c.out.count(n);
    Ok(())
}
/// The order that a SORT asks for.
struct Order<'a> {
    by: Option<&'a [u8]>,
    alpha: bool,
    down: bool,
    /// As they are.
    keep: bool,
    set: bool,
    skip: i64,
    most: i64,
}
fn arrange(c: &mut Ctx, mut list: Vec<Vec<u8>>, o: Order) -> Res<Vec<Vec<u8>>> {
    let Order { by, alpha, down, skip, most, .. } = o;
    if o.keep {
        if down && !o.set {
            list.reverse();
        }
        return Ok(list);
    }
    let mut bad = false;
    // The weight of an element: a number, or a text that may be missing.
    let mut w: Vec<(f64, Option<Vec<u8>>, Vec<u8>)> = Vec::with_capacity(list.len());
    for x in list {
        let (mut n, mut t) = (0.0, None);
        match by {
            None if !alpha => match weight(&x) {
                Some(v) => n = v,
                None => bad = true,
            },
            None => {}
            Some(p) => {
                t = lookup(c, p, &x);
                if let (false, Some(b)) = (alpha, &t) {
                    match weight(b) {
                        Some(v) => n = v,
                        None => bad = true,
                    }
                }
            }
        }
        w.push((n, t, x));
        worked(1);
    }
    if bad {
        return Err("ERR One or more scores can't be converted into double".into());
    }
    let order = |x: &(f64, Option<Vec<u8>>, Vec<u8>), y: &(f64, Option<Vec<u8>>, Vec<u8>)| {
        worked(1);
        let o = match (alpha, by.is_some()) {
            (false, _) => x.0.partial_cmp(&y.0).unwrap_or(Ordering::Equal).then_with(|| x.2.cmp(&y.2)),
            (true, true) => x.1.cmp(&y.1),
            (true, false) => x.2.cmp(&y.2),
        };
        if down { o.reverse() } else { o }
    };
    let end = (skip.max(0) as usize).saturating_add(most.max(0) as usize);
    if most >= 0 && end > 0 && end < w.len() / 4 && !(alpha && by.is_some()) {
        w.select_nth_unstable_by(end - 1, order);
        w.truncate(end);
    }
    w.sort_by(order);
    Ok(w.into_iter().map(|w| w.2).collect())
}
/// BY and GET read keys that no rule can check beforehand.
fn elsewhere(c: &Ctx, a: Args, option: &str) -> Res {
    if crate::config::CLUSTER.on() {
        return Err(format!("ERR {option} option of SORT denied in Cluster mode.").into());
    }
    if c.me.gate.0 & Gate::RULES != 0 && !c.me.user.reads_all_keys(c.cmd, a, c.me.db) {
        return Err(format!("ERR {option} option of SORT denied due to insufficient ACL permissions.").into());
    }
    Ok(())
}
