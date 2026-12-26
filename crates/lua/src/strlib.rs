//! The string library: pattern matching and `string.format` as `lstrlib.c` does them.

use crate::num::{fmt_e, fmt_g, non_finite, to_i64};
use crate::value::*;
use crate::vm::*;

const UNFINISHED: isize = -1;
const POSITION: isize = -2;
/// Nested matches; each one costs native stack.
const MAX_DEPTH: u32 = 1000;
/// Matcher steps between two calls of the host hook.
const STEPS: u32 = 1 << 20;

enum Stop {
    Msg(&'static str),
    /// The host ended the script.
    Host(String),
}
type P<T> = Result<T, Stop>;

fn stopped(vm: &mut Vm, e: Stop) -> LuaError {
    match e {
        Stop::Msg(m) => vm.error(m),
        Stop::Host(m) => LuaError { fatal: true, ..vm.raise(m) },
    }
}

#[derive(Clone, Copy)]
enum Cap {
    Text(usize, usize),
    Pos(usize),
}

struct Matcher<'a> {
    src: &'a [u8],
    pat: &'a [u8],
    host: &'a mut dyn Host,
    caps: [(usize, isize); 32],
    level: usize,
    depth: u32,
    steps: u32,
}

fn class(c: u8, cl: u8) -> bool {
    let hit = match cl.to_ascii_lowercase() {
        b'a' => c.is_ascii_alphabetic(),
        b'c' => c.is_ascii_control(),
        b'd' => c.is_ascii_digit(),
        b'l' => c.is_ascii_lowercase(),
        b'p' => c.is_ascii_punctuation(),
        b's' => crate::num::is_space(c),
        b'u' => c.is_ascii_uppercase(),
        b'w' => c.is_ascii_alphanumeric(),
        b'x' => c.is_ascii_hexdigit(),
        b'z' => c == 0,
        _ => return cl == c,
    };
    hit != cl.is_ascii_uppercase()
}

impl<'a> Matcher<'a> {
    fn new(src: &'a [u8], pat: &'a [u8], host: &'a mut dyn Host) -> Self {
        // C reads patterns up to the first NUL.
        let pat = pat.split(|c| *c == 0).next().unwrap_or_default();
        Matcher { src, pat, host, caps: [(0, 0); 32], level: 0, depth: 0, steps: STEPS }
    }
    fn step(&mut self) -> P<()> {
        self.steps -= 1;
        if self.steps == 0 {
            self.steps = STEPS;
            self.host.on_hook().map_err(Stop::Host)?;
        }
        Ok(())
    }
    /// Counts bytes that were read in one go.
    fn spend(&mut self, n: usize) -> P<()> {
        self.steps = self.steps.saturating_sub(n as u32).max(1);
        self.step()
    }
    fn class_end(&self, p: usize) -> P<usize> {
        match self.pat[p] {
            b'%' if p + 1 >= self.pat.len() => Err(Stop::Msg("malformed pattern (ends with '%')")),
            b'%' => Ok(p + 2),
            b'[' => {
                let mut q = p + 1;
                if self.pat.get(q) == Some(&b'^') {
                    q += 1;
                }
                loop {
                    let Some(&c) = self.pat.get(q) else { return Err(Stop::Msg("malformed pattern (missing ']')")) };
                    q += 1;
                    if c == b'%' && q < self.pat.len() {
                        q += 1;
                    }
                    if self.pat.get(q) == Some(&b']') {
                        return Ok(q + 1);
                    }
                }
            }
            _ => Ok(p + 1),
        }
    }
    /// `end` is the closing bracket.
    fn set(&self, c: u8, mut p: usize, end: usize) -> bool {
        let mut hit = true;
        if self.pat[p + 1] == b'^' {
            hit = false;
            p += 1;
        }
        p += 1;
        while p < end {
            if self.pat[p] == b'%' {
                p += 1;
                if class(c, self.pat[p]) {
                    return hit;
                }
            } else if self.pat[p + 1] == b'-' && p + 2 < end {
                p += 2;
                if self.pat[p - 2] <= c && c <= self.pat[p] {
                    return hit;
                }
            } else if self.pat[p] == c {
                return hit;
            }
            p += 1;
        }
        !hit
    }
    #[inline]
    fn single(&self, s: usize, p: usize, ep: usize) -> bool {
        let Some(&c) = self.src.get(s) else { return false };
        match self.pat[p] {
            b'.' => true,
            b'%' => class(c, self.pat[p + 1]),
            b'[' => self.set(c, p, ep - 1),
            x => x == c,
        }
    }
    fn go(&mut self, s: usize, p: usize) -> P<Option<usize>> {
        if self.depth >= MAX_DEPTH {
            return Err(Stop::Msg("pattern too complex"));
        }
        self.depth += 1;
        let r = self.run(s, p);
        self.depth -= 1;
        r
    }
    fn run(&mut self, mut s: usize, mut p: usize) -> P<Option<usize>> {
        loop {
            self.step()?;
            let Some(&c) = self.pat.get(p) else { return Ok(Some(s)) };
            let c2 = self.pat.get(p + 1).copied();
            match (c, c2) {
                (b'(', Some(b')')) => return self.open(s, p + 2, POSITION),
                (b'(', _) => return self.open(s, p + 1, UNFINISHED),
                (b')', _) => return self.close(s, p + 1),
                (b'%', Some(b'b')) => {
                    let Some(e) = self.balance(s, p + 2)? else { return Ok(None) };
                    s = e;
                    p += 4;
                    continue;
                }
                (b'%', Some(b'f')) => {
                    p += 2;
                    if self.pat.get(p) != Some(&b'[') {
                        return Err(Stop::Msg("missing '[' after '%f' in pattern"));
                    }
                    let ep = self.class_end(p)?;
                    let before = if s == 0 { 0 } else { self.src[s - 1] };
                    let here = self.src.get(s).copied().unwrap_or(0);
                    if self.set(before, p, ep - 1) || !self.set(here, p, ep - 1) {
                        return Ok(None);
                    }
                    p = ep;
                    continue;
                }
                (b'%', Some(d)) if d.is_ascii_digit() => {
                    let i = (d as usize).wrapping_sub(b'1' as usize);
                    if i >= self.level || self.caps[i].1 == UNFINISHED {
                        return Err(Stop::Msg("invalid capture index"));
                    }
                    let (from, len) = (self.caps[i].0, self.caps[i].1.max(0) as usize);
                    self.spend(len >> 4)?;
                    if self.src.len() - s < len || self.src[from..from + len] != self.src[s..s + len] {
                        return Ok(None);
                    }
                    s += len;
                    p += 2;
                    continue;
                }
                (b'$', None) => return Ok((s == self.src.len()).then_some(s)),
                _ => {}
            }
            let ep = self.class_end(p)?;
            match self.pat.get(ep) {
                Some(b'?') => {
                    if self.single(s, p, ep)
                        && let Some(r) = self.go(s + 1, ep + 1)?
                    {
                        return Ok(Some(r));
                    }
                    p = ep + 1;
                }
                Some(b'*') => return self.max_expand(s, p, ep),
                Some(b'+') => return if self.single(s, p, ep) { self.max_expand(s + 1, p, ep) } else { Ok(None) },
                Some(b'-') => loop {
                    if let Some(r) = self.go(s, ep + 1)? {
                        return Ok(Some(r));
                    }
                    if !self.single(s, p, ep) {
                        return Ok(None);
                    }
                    s += 1;
                },
                _ => {
                    if !self.single(s, p, ep) {
                        return Ok(None);
                    }
                    s += 1;
                    p = ep;
                }
            }
        }
    }
    fn max_expand(&mut self, s: usize, p: usize, ep: usize) -> P<Option<usize>> {
        let mut e = s;
        while self.single(e, p, ep) {
            e += 1;
        }
        loop {
            if let Some(r) = self.go(e, ep + 1)? {
                return Ok(Some(r));
            }
            if e == s {
                return Ok(None);
            }
            e -= 1;
        }
    }
    fn open(&mut self, s: usize, p: usize, what: isize) -> P<Option<usize>> {
        if self.level >= 32 {
            return Err(Stop::Msg("too many captures"));
        }
        self.caps[self.level] = (s, what);
        self.level += 1;
        let r = self.go(s, p)?;
        if r.is_none() {
            self.level -= 1;
        }
        Ok(r)
    }
    fn close(&mut self, s: usize, p: usize) -> P<Option<usize>> {
        let Some(l) = self.caps[..self.level].iter().rposition(|c| c.1 == UNFINISHED) else {
            return Err(Stop::Msg("invalid pattern capture"));
        };
        self.caps[l].1 = (s - self.caps[l].0) as isize;
        let r = self.go(s, p)?;
        if r.is_none() {
            self.caps[l].1 = UNFINISHED;
        }
        Ok(r)
    }
    fn balance(&mut self, s: usize, p: usize) -> P<Option<usize>> {
        let (Some(&b), Some(&e)) = (self.pat.get(p), self.pat.get(p + 1)) else {
            return Err(Stop::Msg("unbalanced pattern"));
        };
        if self.src.get(s) != Some(&b) {
            return Ok(None);
        }
        let (src, mut depth) = (self.src, 1);
        for (i, &c) in src.iter().enumerate().skip(s + 1) {
            if c == e {
                depth -= 1;
                if depth == 0 {
                    self.spend(i - s)?;
                    return Ok(Some(i + 1));
                }
            } else if c == b {
                depth += 1;
            }
        }
        self.spend(src.len() - s)?;
        Ok(None)
    }
    fn cap(&self, i: usize, s: usize, e: usize) -> P<Cap> {
        if i >= self.level {
            return if i == 0 { Ok(Cap::Text(s, e)) } else { Err(Stop::Msg("invalid capture index")) };
        }
        match self.caps[i] {
            (_, UNFINISHED) => Err(Stop::Msg("unfinished capture")),
            (at, POSITION) => Ok(Cap::Pos(at + 1)),
            (at, len) => Ok(Cap::Text(at, at + len as usize)),
        }
    }
    fn caps(&self, s: usize, e: usize, whole: bool) -> P<Vec<Cap>> {
        let n = if self.level == 0 && whole { 1 } else { self.level };
        (0..n).map(|i| self.cap(i, s, e)).collect()
    }
    /// First match at or after `s`: its start, end and captures.
    fn search(&mut self, mut s: usize, p: usize, whole: bool) -> P<Option<(usize, usize, Vec<Cap>)>> {
        let anchored = p == 1;
        loop {
            self.level = 0;
            if let Some(e) = self.go(s, p)? {
                return Ok(Some((s, e, self.caps(s, e, whole)?)));
            }
            if s >= self.src.len() || anchored {
                return Ok(None);
            }
            s += 1;
        }
    }
}

fn cap_value(vm: &mut Vm, src: &[u8], c: Cap) -> Value {
    match c {
        Cap::Text(a, b) => vm.string(&src[a..b]),
        Cap::Pos(n) => Value::Num(n as f64),
    }
}
/// As `cap_value` for a subject that is on the heap.
fn heap_cap(vm: &mut Vm, src: StrRef, c: Cap) -> Value {
    match c {
        Cap::Text(a, b) if b - a == vm.heap.text(src).len() => Value::Str(src),
        Cap::Text(a, b) => {
            let t = vm.heap.text(src)[a..b].to_vec();
            vm.string_owned(t)
        }
        Cap::Pos(n) => Value::Num(n as f64),
    }
}

fn plain_find(src: &[u8], pat: &[u8], from: usize, host: &mut dyn Host) -> P<Option<usize>> {
    let Some(&first) = pat.first() else { return Ok(Some(from)) };
    let (mut at, mut cost) = (from, 0);
    while at + pat.len() <= src.len() {
        let Some(i) = src[at..=src.len() - pat.len()].iter().position(|c| *c == first) else { return Ok(None) };
        at += i;
        if src[at..at + pat.len()] == *pat {
            return Ok(Some(at));
        }
        at += 1;
        cost += 1 + pat.len() / 16;
        if cost > STEPS as usize {
            cost = 0;
            host.on_hook().map_err(Stop::Host)?;
        }
    }
    Ok(None)
}

fn find(vm: &mut Vm, h: &mut dyn Host, a: Args, is_find: bool) -> Res {
    let (s, p) = (vm.arg_str(a, 0)?, vm.arg_str(a, 1)?);
    let init = vm.opt_int(a, 2, 1)?;
    let plain = vm.arg(a, 3).truthy();
    let (src, pat) = (vm.heap.text(s), vm.heap.text(p));
    let from = (Vm::rel(init, src.len()) - 1).clamp(0, src.len() as i64) as usize;
    let special = pat.iter().take_while(|c| **c != 0).any(|c| b"^$*+?.([%-".contains(c));
    let found = if is_find && (plain || !special) {
        plain_find(src, pat, from, h).map(|r| r.map(|at| (at, at + pat.len(), Vec::new())))
    } else {
        let skip = usize::from(pat.first() == Some(&b'^'));
        Matcher::new(src, pat, h).search(from, skip, !is_find)
    };
    let end = found.as_ref().ok().and_then(Option::as_ref).map_or(src.len(), |f| f.1);
    vm.work(end.saturating_sub(from));
    match found {
        Err(e) => Err(stopped(vm, e)),
        Ok(None) => {
            vm.ret(Value::Nil);
            Ok(())
        }
        Ok(Some((b, e, caps))) => {
            if is_find {
                vm.ret.extend([Value::Num((b + 1) as f64), Value::Num(e as f64)]);
            }
            for c in caps {
                let v = heap_cap(vm, s, c);
                vm.ret(v);
            }
            Ok(())
        }
    }
}

fn gsub(vm: &mut Vm, h: &mut dyn Host, a: Args) -> Res {
    let (s, p) = (vm.arg_str(a, 0)?, vm.arg_str(a, 1)?);
    let (src, pat) = (vm.heap.text(s).to_vec(), vm.heap.text(p).to_vec());
    let repl = vm.arg(a, 2);
    let max = vm.opt_int(a, 3, src.len() as i64 + 1)?;
    let text = match repl {
        Value::Str(_) | Value::Num(_) => {
            let r = vm.arg_str(a, 2)?;
            Some(vm.heap.text(r).to_vec())
        }
        Value::Func(_) | Value::Native(_) | Value::Table(_) => None,
        _ => return Err(vm.arg_error(3, "string/function/table expected")),
    };
    let anchor = usize::from(pat.first() == Some(&b'^'));
    let (mut out, mut at, mut n) = (Vec::new(), 0, 0);
    let mut steps = STEPS;
    while n < max {
        let mut m = Matcher::new(&src, &pat, h);
        m.steps = steps;
        let hit = m.go(at, anchor).and_then(|e| match e {
            None => Ok(None),
            Some(e) => {
                if let Some(t) = &text {
                    let mut it = t.iter();
                    while let Some(&c) = it.next() {
                        let d = if c == b'%' { it.next().copied().unwrap_or(0) } else { 0 };
                        match (c, d) {
                            (b'%', b'0') => out.extend_from_slice(&src[at..e]),
                            (b'%', b'1'..=b'9') => match m.cap((d - b'1') as usize, at, e)? {
                                Cap::Text(x, y) => out.extend_from_slice(&src[x..y]),
                                Cap::Pos(p) => out.extend_from_slice(p.to_string().as_bytes()),
                            },
                            (b'%', d) => out.push(d),
                            (c, _) => out.push(c),
                        }
                    }
                    return Ok(Some((e, Vec::new())));
                }
                m.caps(at, e, true).map(|c| Some((e, c)))
            }
        });
        steps = m.steps;
        let hit = hit.map_err(|e| stopped(vm, e))?;
        if let Some((e, caps)) = &hit {
            n += 1;
            if text.is_none() {
                let vals: Vec<Value> = caps.iter().map(|c| cap_value(vm, &src, *c)).collect();
                let v = if let Value::Table(_) = repl {
                    vm.index(h, repl, vals[0], None)?
                } else {
                    vm.call_one(h, repl, &vals)?
                };
                if !v.truthy() {
                    out.extend_from_slice(&src[at..*e]);
                } else if !vm.push_text(&mut out, v) {
                    return Err(vm.error(format!("invalid replacement value (a {})", v.type_name())));
                }
            }
            vm.check_mem(out.len())?;
        }
        match hit {
            Some((e, _)) if e > at => at = e,
            _ if at < src.len() => {
                out.push(src[at]);
                at += 1;
            }
            _ => break,
        }
        if anchor == 1 {
            break;
        }
    }
    out.extend_from_slice(&src[at..]);
    vm.check_mem(out.len())?;
    let v = vm.string_owned(out);
    vm.ret(v);
    vm.num(n as f64)
}

#[derive(Default)]
struct Spec {
    left: bool,
    plus: bool,
    space: bool,
    alt: bool,
    zero: bool,
    width: usize,
    prec: Option<usize>,
}

impl Spec {
    /// Pads `sign` + `body`; zeros go between the two.
    fn pad(&self, out: &mut Vec<u8>, sign: &str, body: &[u8], zero: bool) {
        let fill = self.width.saturating_sub(sign.len() + body.len());
        let zero = zero && self.zero && !self.left;
        let spaces = if self.left || zero { 0 } else { fill };
        out.resize(out.len() + spaces, b' ');
        out.extend_from_slice(sign.as_bytes());
        out.resize(out.len() + if zero { fill } else { 0 }, b'0');
        out.extend_from_slice(body);
        out.resize(out.len() + if self.left { fill } else { 0 }, b' ');
    }
    fn sign(&self, neg: bool) -> &'static str {
        match (neg, self.plus, self.space) {
            (true, ..) => "-",
            (_, true, _) => "+",
            (_, _, true) => " ",
            _ => "",
        }
    }
    fn int(&self, out: &mut Vec<u8>, sign: &str, mut digits: String) {
        if self.prec == Some(0) && digits == "0" {
            digits.clear();
        }
        let missing = self.prec.unwrap_or(0).saturating_sub(digits.len());
        self.pad(out, sign, ("0".repeat(missing) + &digits).as_bytes(), self.prec.is_none());
    }
    fn float(&self, out: &mut Vec<u8>, conv: u8, x: f64) {
        let prec = self.prec.unwrap_or(6);
        let mut s = match conv.to_ascii_lowercase() {
            _ if !x.is_finite() => non_finite(x).to_string(),
            b'e' => fmt_e(x, prec),
            b'g' => fmt_g(x, prec, self.alt),
            _ => format!("{x:.prec$}"),
        };
        if conv.is_ascii_uppercase() {
            s.make_ascii_uppercase();
        }
        let body = s.strip_prefix('-');
        self.pad(out, self.sign(body.is_some()), body.unwrap_or(&s).as_bytes(), x.is_finite());
    }
}

fn format(vm: &mut Vm, _: &mut dyn Host, a: Args) -> Res {
    let f = vm.arg_str(a, 0)?;
    let fmt = vm.heap.text(f).to_vec();
    let (mut out, mut i, mut arg) = (Vec::new(), 0, 0);
    while i < fmt.len() {
        if fmt[i] != b'%' {
            out.push(fmt[i]);
            i += 1;
            continue;
        }
        i += 1;
        if fmt.get(i) == Some(&b'%') {
            out.push(b'%');
            i += 1;
            continue;
        }
        arg += 1;
        if arg >= a.len() {
            return Err(vm.arg_error(arg + 1, "no value"));
        }
        let (mut sp, start) = (Spec::default(), i);
        while let Some(c) = fmt.get(i) {
            match c {
                b'-' => sp.left = true,
                b'+' => sp.plus = true,
                b' ' => sp.space = true,
                b'#' => sp.alt = true,
                b'0' => sp.zero = true,
                _ => break,
            }
            i += 1;
        }
        if i - start >= 6 {
            return Err(vm.error("invalid format (repeated flags)"));
        }
        let two = |i: &mut usize| {
            let mut v = 0;
            for _ in 0..2 {
                if let Some(d) = fmt.get(*i).filter(|c| c.is_ascii_digit()) {
                    v = v * 10 + (d - b'0') as usize;
                    *i += 1;
                }
            }
            v
        };
        sp.width = two(&mut i);
        if fmt.get(i) == Some(&b'.') {
            i += 1;
            sp.prec = Some(two(&mut i));
        }
        if fmt.get(i).is_some_and(u8::is_ascii_digit) {
            return Err(vm.error("invalid format (width or precision too long)"));
        }
        let conv = fmt.get(i).copied().unwrap_or(0);
        i += 1;
        match conv {
            b'c' => {
                let c = vm.arg_int(a, arg)? as u8;
                let from = out.len();
                sp.pad(&mut out, "", &[c], false);
                // C measures the result up to the first NUL.
                if c == 0 {
                    let keep = out[from..].iter().position(|c| *c == 0).unwrap_or(0);
                    out.truncate(from + keep);
                }
            }
            b'd' | b'i' => {
                let n = vm.arg_int(a, arg)?;
                sp.int(&mut out, sp.sign(n < 0), n.unsigned_abs().to_string());
            }
            b'o' | b'u' | b'x' | b'X' => {
                let x = vm.arg_num(a, arg)?;
                let n = if x >= 9_223_372_036_854_775_808.0 { x as u64 } else { to_i64(x) as u64 };
                let (pre, digits) = match conv {
                    b'o' => (if sp.alt { "0" } else { "" }, format!("{n:o}")),
                    b'x' => (if sp.alt { "0x" } else { "" }, format!("{n:x}")),
                    b'X' => (if sp.alt { "0X" } else { "" }, format!("{n:X}")),
                    _ => ("", n.to_string()),
                };
                sp.int(&mut out, if n == 0 { "" } else { pre }, digits);
            }
            b'e' | b'E' | b'f' | b'g' | b'G' => {
                let x = vm.arg_num(a, arg)?;
                sp.float(&mut out, conv, x);
            }
            b'q' => {
                let s = vm.arg_str(a, arg)?;
                out.push(b'"');
                for &c in vm.heap.text(s) {
                    match c {
                        b'"' | b'\\' | b'\n' => out.extend_from_slice(&[b'\\', c]),
                        b'\r' => out.extend_from_slice(b"\\r"),
                        0 => out.extend_from_slice(b"\\000"),
                        _ => out.push(c),
                    }
                }
                out.push(b'"');
            }
            b's' => {
                let s = vm.arg_str(a, arg)?;
                let t = vm.heap.text(s);
                if sp.prec.is_none() && t.len() >= 100 {
                    out.extend_from_slice(t);
                } else {
                    let t = t.split(|c| *c == 0).next().unwrap_or_default();
                    sp.pad(&mut out, "", &t[..t.len().min(sp.prec.unwrap_or(t.len()))], false);
                }
            }
            0 => return Err(vm.error("invalid option '%' to 'format'")),
            c => return Err(vm.error([b"invalid option '%", &[c][..], b"' to 'format'"].concat())),
        }
        vm.check_mem(out.len())?;
    }
    let v = vm.string_owned(out);
    vm.ret(v);
    Ok(())
}

fn map(vm: &mut Vm, a: Args, f: fn(&mut Vec<u8>)) -> Res {
    let s = vm.arg_str(a, 0)?;
    let mut b = vm.heap.text(s).to_vec();
    vm.check_mem(b.len())?;
    f(&mut b);
    let v = vm.string_owned(b);
    vm.ret(v);
    Ok(())
}

const STRING: &[(&str, NativeFn)] = &[
    ("len", |vm, _, a| {
        let s = vm.arg_str(a, 0)?;
        vm.num(vm.heap.text(s).len() as f64)
    }),
    // Compiled code cannot be loaded, for safety. This is enough for a program to find that out.
    ("dump", |vm, _, a| match vm.arg(a, 0) {
        Value::Func(_) => vm.ret_str(b"\x1bLua"),
        Value::Native(_) => Err(vm.error("unable to dump given function")),
        _ => Err(vm.type_arg(a, 0, "function")),
    }),
    ("sub", |vm, _, a| {
        let s = vm.arg_str(a, 0)?;
        let len = vm.heap.text(s).len();
        let from = Vm::rel(vm.arg_int(a, 1)?, len).max(1) as usize;
        let to = Vm::rel(vm.opt_int(a, 2, -1)?, len).min(len as i64) as usize;
        let v = heap_cap(vm, s, if from <= to { Cap::Text(from - 1, to) } else { Cap::Text(0, 0) });
        vm.ret(v);
        Ok(())
    }),
    ("upper", |vm, _, a| map(vm, a, |b| b.make_ascii_uppercase())),
    ("lower", |vm, _, a| map(vm, a, |b| b.make_ascii_lowercase())),
    ("reverse", |vm, _, a| map(vm, a, |b| b.reverse())),
    ("rep", |vm, _, a| {
        let s = vm.arg_str(a, 0)?;
        let n = vm.arg_int(a, 1)?.max(0) as usize;
        let total = vm.heap.text(s).len().saturating_mul(n);
        vm.check_mem(total)?;
        let b = if total == 0 { Vec::new() } else { vm.heap.text(s).repeat(n) };
        let v = vm.string_owned(b);
        vm.ret(v);
        Ok(())
    }),
    ("byte", |vm, _, a| {
        let s = vm.arg_str(a, 0)?;
        let len = vm.heap.text(s).len();
        let from = Vm::rel(vm.opt_int(a, 1, 1)?, len);
        let to = Vm::rel(vm.opt_int(a, 2, from)?, len).min(len as i64);
        let from = from.max(1);
        if to - from >= 7990 {
            return Err(vm.error("stack overflow (string slice too long)"));
        }
        for i in from..=to {
            let c = vm.heap.text(s)[i as usize - 1];
            vm.ret(Value::Num(f64::from(c)));
        }
        Ok(())
    }),
    ("char", |vm, _, a| {
        let mut b = Vec::with_capacity(a.len());
        for i in 0..a.len() {
            match u8::try_from(vm.arg_int(a, i)?) {
                Ok(c) => b.push(c),
                Err(_) => return Err(vm.arg_error(i + 1, "invalid value")),
            }
        }
        vm.ret_str(&b)
    }),
    ("format", format),
    ("find", |vm, h, a| find(vm, h, a, true)),
    ("match", |vm, h, a| find(vm, h, a, false)),
    ("gsub", gsub),
    ("gmatch", |vm, _, a| {
        let (s, p) = (vm.arg_str(a, 0)?, vm.arg_str(a, 1)?);
        let f = vm.native(
            |vm, h, a| {
                let (Value::Str(s), Value::Str(p), Value::Num(at)) =
                    (vm.upvalue(a, 0), vm.upvalue(a, 1), vm.upvalue(a, 2))
                else {
                    return Ok(());
                };
                let src = vm.heap.text(s);
                if at as usize > src.len() {
                    vm.ret(Value::Nil);
                    return Ok(());
                }
                let found = Matcher::new(src, vm.heap.text(p), h).search(at as usize, 0, true);
                let end = found.as_ref().ok().and_then(Option::as_ref).map_or(src.len(), |f| f.1);
                vm.work(end.saturating_sub(at as usize));
                match found {
                    Err(e) => return Err(stopped(vm, e)),
                    Ok(None) => vm.ret(Value::Nil),
                    Ok(Some((b, e, caps))) => {
                        vm.set_upvalue(a, 2, Value::Num((e + usize::from(b == e)) as f64));
                        for c in caps {
                            let v = heap_cap(vm, s, c);
                            vm.ret(v);
                        }
                    }
                }
                Ok(())
            },
            &[Value::Str(s), Value::Str(p), Value::Num(0.0)],
        );
        vm.ret(f);
        Ok(())
    }),
];

pub(crate) fn open(vm: &mut Vm) {
    let (g, t, m) = (vm.globals, vm.table(), vm.table());
    vm.register(t, STRING);
    let gmatch = vm.get_name(t, "gmatch");
    vm.set_name(t, "gfind", gmatch);
    vm.set_name(g, "string", Value::Table(t));
    vm.set_name(m, "__index", Value::Table(t));
    vm.string_meta = Some(m);
}
