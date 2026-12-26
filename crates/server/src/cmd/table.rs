//! COMMAND: what clients can learn about the commands.
use super::admin::help;
use super::{List, is};
use crate::command::{Begin, Command, Find, Place, category, flag};
use crate::exec::{Args, Ctx, Res, SYNTAX};
use crate::json::Json;
use crate::resp::Out;
use crate::server::srv;
use crate::text;

pub const LIST: List = &[
    ("command", |c, _| {
        all(c);
        Ok(())
    }),
    ("command|help", help),
    ("command|count", |c, _| {
        c.out.count(srv().table.all.iter().filter(|x| x.parent.is_none()).count());
        Ok(())
    }),
    ("command|info", |c, a| {
        if a.len() == 2 {
            all(c);
            return Ok(());
        }
        c.out.array(a.len() - 2);
        for n in &a[2..] {
            match c.sv.table.full(n) {
                Some(x) => info(&mut c.out, x),
                None => c.out.nil(),
            }
        }
        Ok(())
    }),
    ("command|docs", |c, a| {
        let t = &c.sv.table;
        let l: Vec<&Command> = if a.len() == 2 {
            t.all.iter().filter(|x| x.parent.is_none()).collect()
        } else {
            a[2..].iter().filter_map(|n| t.full(n)).collect()
        };
        c.out.map(l.len());
        for x in l {
            c.out.text(&x.name);
            docs(&mut c.out, x);
        }
        Ok(())
    }),
    ("command|getkeys", |c, a| get_keys(c, a, false)),
    ("command|getkeysandflags", |c, a| get_keys(c, a, true)),
    ("command|list", |c, a| {
        let filter = match a.len() {
            2 => None,
            5 if is(a[2], "filterby") => Some((a[3], a[4])),
            _ => return Err(SYNTAX),
        };
        let class = |n: &[u8]| category::NAMES.iter().find(|x| is(n, x.1)).map_or(0, |x| x.0);
        let mut names: Vec<&str> = vec![];
        for x in &c.sv.table.all {
            let hit = match filter {
                None => true,
                Some((k, _)) if is(k, "module") => false,
                Some((k, v)) if is(k, "aclcat") => x.acl & class(v) != 0,
                Some((k, v)) if is(k, "pattern") => text::glob(v, x.name.as_bytes(), true),
                _ => return Err(SYNTAX),
            };
            if hit {
                names.push(&x.name);
            }
        }
        c.out.texts(&names);
        Ok(())
    }),
];
fn all(c: &mut Ctx) {
    let l: Vec<&Command> = c.sv.table.all.iter().filter(|x| x.parent.is_none()).collect();
    c.out.array(l.len());
    l.into_iter().for_each(|x| info(&mut c.out, x));
}
/// First key, last key and step in the form of the days before key specifications, and whether they tell not all.
fn span(x: &Command) -> ((i64, i64, i64), bool) {
    let simple = |i: usize| match (&x.specs[i].begin, x.specs[i].find) {
        (Begin::At(at), Find::Range(last, step, _)) => {
            Some((*at as i64, if last < 0 { last } else { *at as i64 + last }, step as i64))
        }
        _ => None,
    };
    let odd = |i: usize| x.specs[i].flags.iter().any(|f| f == "INCOMPLETE");
    if x.specs.is_empty() {
        return ((0, 0, 0), false);
    }
    if let (1, Some(s)) = (x.specs.len(), simple(0)) {
        return (s, odd(0));
    }
    let (mut first, mut last, mut movable) = (i64::MAX, 0i64, false);
    for i in 0..x.specs.len() {
        match simple(i) {
            Some((a, b, 1)) if last == 0 || last == a - 1 => {
                movable |= odd(i);
                first = first.min(a);
                last = (last as u64).max(b as u64) as i64;
            }
            _ => movable = true,
        }
    }
    (if first == i64::MAX { (0, 0, 0) } else { (first, last, 1) }, movable)
}
fn statuses<'a>(o: &mut Out, l: impl Iterator<Item = &'a str>) {
    let l: Vec<&str> = l.collect();
    o.set(l.len());
    l.iter().for_each(|f| o.status(f));
}
/// Key flags as clients see them: what happens to the key in capitals, the rest in small letters.
fn key_flags(o: &mut Out, l: &[String], place: bool) {
    let l: Vec<String> = l
        .iter()
        .filter(|f| !place || !matches!(f.as_str(), "INCOMPLETE" | "VARIABLE_FLAGS"))
        .map(|f| if f.len() == 2 { f.clone() } else { f.to_ascii_lowercase() })
        .collect();
    statuses(o, l.iter().map(|f| &f[..]));
}
fn info(o: &mut Out, x: &Command) {
    let ((first, last, step), movable) = span(x);
    let flags = x.flags & !flag::MOVABLE | if movable { flag::MOVABLE } else { 0 };
    let secret = flag::MAY_REPLICATE
        | flag::SENTINEL
        | flag::ONLY_SENTINEL
        | flag::PROTECTED
        | flag::ARBITRARY
        | flag::ALL_DBS;
    o.array(10);
    o.text(&x.name);
    o.int(x.arity as i64);
    statuses(o, flag::NAMES.iter().filter(|f| flags & f.0 & !secret != 0).map(|f| f.1));
    [first, last, step].iter().for_each(|n| o.int(*n));
    let classes: Vec<String> =
        category::NAMES.iter().filter(|k| x.acl & k.0 != 0).map(|k| format!("@{}", k.1)).collect();
    statuses(o, classes.iter().map(|k| &k[..]));
    let tips = x.doc.get("t").list();
    o.set(tips.len());
    tips.iter().for_each(|t| o.text(t.text()));
    o.set(x.specs.len());
    for s in &x.specs {
        o.map(if s.notes.is_empty() { 3 } else { 4 });
        if !s.notes.is_empty() {
            o.text("notes");
            o.text(&s.notes);
        }
        o.text("flags");
        key_flags(o, &s.flags, false);
        let kind = |o: &mut Out, name: &str, kind: &str, n: usize| {
            o.text(name);
            o.map(2);
            o.text("type");
            o.text(kind);
            o.text("spec");
            o.map(n);
        };
        let num = |o: &mut Out, name: &str, n: i64| {
            o.text(name);
            o.int(n);
        };
        match &s.begin {
            Begin::At(i) => {
                kind(o, "begin_search", "index", 1);
                num(o, "index", *i as i64);
            }
            Begin::Word(w, from) => {
                kind(o, "begin_search", "keyword", 2);
                o.text("keyword");
                o.text(w);
                num(o, "startfrom", *from);
            }
            Begin::Unknown => kind(o, "begin_search", "unknown", 0),
        }
        match s.find {
            Find::Range(last, step, limit) => {
                kind(o, "find_keys", "range", 3);
                num(o, "lastkey", last);
                num(o, "keystep", step as i64);
                num(o, "limit", limit as i64);
            }
            Find::Count(at, first, step) => {
                kind(o, "find_keys", "keynum", 3);
                num(o, "keynumidx", at as i64);
                num(o, "firstkey", first as i64);
                num(o, "keystep", step as i64);
            }
            Find::Unknown => kind(o, "find_keys", "unknown", 0),
        }
    }
    o.set(x.subs.len());
    x.subs.iter().for_each(|i| info(o, &srv().table.all[*i]));
}
fn docs(o: &mut Out, x: &Command) {
    let d = &x.doc;
    // Name for clients, field of our table.
    let texts = [("summary", "s"), ("since", "v"), ("group", "g"), ("complexity", "o")];
    let more = [("deprecated_since", "d"), ("replaced_by", "r")];
    let (flags, history, args) = (d.get("y"), d.get("h"), d.get("x"));
    let there = |k: &&(&str, &str)| !d.get(k.1).is_null();
    let lists = [flags, history, args].iter().filter(|j| !j.list().is_empty()).count();
    let n = texts.iter().filter(there).count() + more.iter().filter(there).count() + lists;
    o.map(n + !x.subs.is_empty() as usize);
    let put = |o: &mut Out, l: &[(&str, &str)]| {
        for (name, k) in l.iter().filter(there) {
            o.text(name);
            o.text(d.get(k).text());
        }
    };
    put(o, &texts);
    if !flags.list().is_empty() {
        o.text("doc_flags");
        statuses(o, flags.list().iter().map(|f| f.text()));
    }
    put(o, &more);
    if !history.list().is_empty() {
        o.text("history");
        o.set(history.list().len());
        for h in history.list() {
            o.array(2);
            h.list().iter().for_each(|t| o.text(t.text()));
        }
    }
    if !args.list().is_empty() {
        o.text("arguments");
        arguments(o, args.list());
    }
    if !x.subs.is_empty() {
        o.text("subcommands");
        o.map(x.subs.len());
        for i in &x.subs {
            let s = &srv().table.all[*i];
            o.text(&s.name);
            docs(o, s);
        }
    }
}
fn arguments(o: &mut Out, l: &[Json]) {
    o.array(l.len());
    for a in l {
        let kind = a.get("t").text();
        let group = matches!(kind, "oneof" | "block");
        let texts = [("token", "k"), ("summary", "s"), ("since", "v"), ("deprecated_since", "d")];
        let there = |k: &&(&str, &str)| !a.get(k.1).is_null();
        let (key, flags) = (a.get("i"), a.get("f").list());
        let n = 3 + !key.is_null() as usize + texts.iter().filter(there).count() + !flags.is_empty() as usize;
        o.map(n);
        o.text("name");
        o.text(a.get("n").text());
        o.text("type");
        o.text(kind);
        if !group {
            let shown = if a.get("w").is_null() { a.get("n") } else { a.get("w") };
            o.text("display_text");
            o.text(shown.text());
        }
        if !key.is_null() {
            o.text("key_spec_index");
            o.int(key.num());
        }
        for (name, k) in texts.iter().filter(there) {
            o.text(name);
            o.text(a.get(k).text());
        }
        if !flags.is_empty() {
            o.text("flags");
            statuses(o, flags.iter().map(|f| f.text()));
        }
        if group {
            o.text("arguments");
            arguments(o, a.get("x").list());
        }
    }
}
fn get_keys(c: &mut Ctx, a: Args, with_flags: bool) -> Res {
    let a = &a[2..];
    let mut x = c.sv.table.find(a[0]).ok_or("ERR Invalid command specified")?;
    if !x.subs.is_empty() && a.len() > 1 {
        x = c.sv.table.sub(x, a[1]).ok_or("ERR Invalid command specified")?;
    }
    if x.specs.is_empty() {
        return Err("ERR The command has no key arguments".into());
    }
    if !x.arity_ok(a.len()) {
        return Err("ERR Invalid number of arguments specified for command".into());
    }
    let mut l: Vec<Place> = vec![];
    if x.keys(a, &mut l).is_err() || l.is_empty() {
        if x.has(flag::NO_MANDATORY_KEYS) {
            c.out.array(0);
            return Ok(());
        }
        return Err("ERR Invalid arguments specified for command".into());
    }
    c.out.array(l.len());
    for p in l {
        if !with_flags {
            c.out.bulk(a[p.at]);
            continue;
        }
        c.out.array(2);
        c.out.bulk(a[p.at]);
        match flags_by_arguments(x, a) {
            Some(f) => statuses(&mut c.out, f.iter().copied()),
            None => key_flags(&mut c.out, &x.specs[p.spec].flags, true),
        }
    }
    Ok(())
}
/// For commands whose options decide whether they read or write.
fn flags_by_arguments(x: &Command, a: Args) -> Option<&'static [&'static str]> {
    match x.real() {
        "set" if a.iter().skip(3).any(|w| is(w, "get")) => Some(&["RW", "access", "update"]),
        "set" => Some(&["OW", "update"]),
        "bitfield" => {
            let (mut i, mut reads) = (2, true);
            while i < a.len() {
                match () {
                    _ if is(a[i], "get") => i += 3,
                    _ if is(a[i], "set") || is(a[i], "incrby") => {
                        reads = false;
                        i += 4
                    }
                    _ => i += 2,
                }
            }
            Some(if reads { &["RO", "access"] } else { &["RW", "access", "update"] })
        }
        _ => None,
    }
}
