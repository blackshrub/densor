//! `cjson`, after lua-cjson 2.1.0 as Redis ships it.

use crate::num::{fmt_g, push_num, strtod};
use crate::value::*;
use crate::vm::*;

/// Both directions recurse, so a script cannot raise the depth limits past this.
const MAX_DEPTH: i64 = 2000;

/// Settings live in a table shared by the functions of one `cjson` instance, at these positions.
const CONVERT: usize = 1;
const RATIO: usize = 2;
const SAFE: usize = 3;
const ENC_DEPTH: usize = 4;
const DEC_DEPTH: usize = 5;
const ENC_INVALID: usize = 6;
const DEC_INVALID: usize = 7;
const KEEP: usize = 8;
const PRECISION: usize = 9;
const DEFAULTS: [i64; 9] = [0, 2, 10, 1000, 1000, 0, 1, 1, 14];

fn setting(vm: &Vm, a: Args, i: usize) -> i64 {
    let Value::Table(t) = vm.upvalue(a, 0) else { return 0 };
    if let Value::Num(n) = vm.heap.tab(t).get(Value::Num(i as f64)) { n as i64 } else { 0 }
}
fn store(vm: &mut Vm, a: Args, i: usize, v: i64) {
    if let Value::Table(t) = vm.upvalue(a, 0) {
        vm.heap.set(t, Value::Num(i as f64), Value::Num(v as f64));
    }
}

/// Bytes that a JSON text cannot hold as they are.
const ESCAPED: [bool; 256] = {
    let (mut t, mut i) = ([false; 256], 0);
    while i < 256 {
        t[i] = i < 32 || i == 127 || matches!(i as u8, b'"' | b'\\' | b'/');
        i += 1;
    }
    t
};

struct Enc {
    out: Vec<u8>,
    cfg: [i64; 10],
}

fn refuse(vm: &mut Vm, v: Value, why: &str) -> LuaError {
    vm.error(format!("Cannot serialise {}: {why}", v.type_name()))
}

impl Enc {
    /// False when the text does not fit in `room` bytes.
    fn string(&mut self, s: &[u8], room: usize) -> bool {
        const HEX: &[u8; 16] = b"0123456789abcdef";
        self.out.push(b'"');
        for mut rest in s.chunks(1 << 16) {
            if self.out.len() + rest.len() > room {
                return false;
            }
            while let Some(i) = rest.iter().position(|c| ESCAPED[usize::from(*c)]) {
                self.out.extend_from_slice(&rest[..i]);
                let c = rest[i];
                rest = &rest[i + 1..];
                let short = match c {
                    b'"' | b'\\' | b'/' => c,
                    8 => b'b',
                    b'\t' => b't',
                    b'\n' => b'n',
                    12 => b'f',
                    b'\r' => b'r',
                    _ => {
                        let (hi, lo) = (HEX[usize::from(c >> 4)], HEX[usize::from(c & 15)]);
                        self.out.extend_from_slice(&[b'\\', b'u', b'0', b'0', hi, lo]);
                        continue;
                    }
                };
                self.out.extend_from_slice(&[b'\\', short]);
            }
            self.out.extend_from_slice(rest);
        }
        self.out.push(b'"');
        true
    }
    fn text(&mut self, vm: &mut Vm, s: StrRef) -> Res {
        let room = vm.heap.limit.saturating_sub(vm.heap.bytes);
        let text = vm.heap.text(s);
        let len = text.len();
        if !self.string(text, room) {
            return vm.check_mem(usize::MAX);
        }
        vm.work(len);
        Ok(())
    }
    fn number(&mut self, vm: &mut Vm, v: Value, n: f64) -> Res {
        match self.cfg[ENC_INVALID] {
            0 if !n.is_finite() => return Err(refuse(vm, v, "must not be NaN or Inf")),
            1 if n.is_nan() => self.out.extend_from_slice(b"nan"),
            2 if !n.is_finite() => self.out.extend_from_slice(b"null"),
            _ if self.cfg[PRECISION] == 14 => push_num(&mut self.out, n),
            _ => self.out.extend_from_slice(fmt_g(n, self.cfg[PRECISION] as usize, false).as_bytes()),
        }
        Ok(())
    }
    /// The highest index when the table is an array, else `None`.
    fn array_len(&self, vm: &mut Vm, t: TabRef) -> Res<Option<usize>> {
        let (mut max, mut items, mut k) = (0f64, 0f64, Value::Nil);
        while let Ok(Some((key, _))) = vm.heap.tab(t).next(k) {
            match key {
                Value::Num(n) if n >= 1.0 && n.floor() == n => max = max.max(n),
                _ => return Ok(None),
            }
            items += 1.0;
            k = key;
        }
        let ratio = self.cfg[RATIO] as f64;
        if ratio > 0.0 && max > items * ratio && max > self.cfg[SAFE] as f64 {
            if self.cfg[CONVERT] == 0 {
                return Err(refuse(vm, Value::Table(t), "excessively sparse array"));
            }
            return Ok(None);
        }
        Ok(Some(max as usize).filter(|n| *n > 0))
    }
    fn value(&mut self, vm: &mut Vm, h: &mut dyn Host, v: Value, depth: i64) -> Res {
        match v {
            Value::Str(s) => self.text(vm, s)?,
            Value::Num(n) => self.number(vm, v, n)?,
            Value::Bool(b) => self.out.extend_from_slice(if b { b"true" } else { b"false" }),
            Value::Nil | Value::Null => self.out.extend_from_slice(b"null"),
            Value::Table(t) => {
                let depth = depth + 1;
                if depth > self.cfg[ENC_DEPTH].min(MAX_DEPTH) {
                    return Err(vm.error(format!("Cannot serialise, excessive nesting ({depth})")));
                }
                vm.check_mem(self.out.len())?;
                let size = vm.heap.tab(t).arr.len() + vm.heap.tab(t).nodes_len();
                vm.tick(h, 4 + size as i64)?;
                if let Some(n) = self.array_len(vm, t)? {
                    self.out.push(b'[');
                    for i in 1..=n {
                        if i > 1 {
                            self.out.push(b',');
                        }
                        let v = vm.heap.tab(t).get(Value::Num(i as f64));
                        self.value(vm, h, v, depth)?;
                        if i % 4096 == 0 {
                            vm.check_mem(self.out.len())?;
                            vm.tick(h, 4096)?;
                        }
                    }
                    self.out.push(b']');
                } else {
                    self.out.push(b'{');
                    let mut k = Value::Nil;
                    while let Ok(Some((key, v))) = vm.heap.tab(t).next(k) {
                        if !k.is_nil() {
                            self.out.push(b',');
                        }
                        match key {
                            Value::Str(s) => self.text(vm, s)?,
                            Value::Num(n) => {
                                self.out.push(b'"');
                                self.number(vm, key, n)?;
                                self.out.push(b'"');
                            }
                            _ => return Err(refuse(vm, key, "table key must be a number or string")),
                        }
                        self.out.push(b':');
                        self.value(vm, h, v, depth)?;
                        k = key;
                    }
                    self.out.push(b'}');
                }
            }
            _ => return Err(refuse(vm, v, "type not supported")),
        }
        Ok(())
    }
}

#[derive(Clone, Copy, PartialEq)]
enum T {
    ObjBegin,
    ObjEnd,
    ArrBegin,
    ArrEnd,
    Str,
    Num(f64),
    Bool(bool),
    Null,
    Colon,
    Comma,
    End,
    Bad(&'static str),
}

struct Dec {
    s: Vec<u8>,
    at: usize,
    /// Where the current token starts, or where it went wrong.
    index: usize,
    text: Vec<u8>,
    invalid_numbers: bool,
    max_depth: i64,
}

impl Dec {
    fn byte(&self, i: usize) -> u8 {
        self.s.get(i).copied().unwrap_or(0)
    }
    fn bad(&mut self, why: &'static str) -> T {
        self.index = self.at;
        T::Bad(why)
    }
    fn odd_number(&self) -> bool {
        let p = self.at + usize::from(self.byte(self.at) == b'-');
        let word = |w: &[u8]| self.s.len() >= p + 3 && self.s[p..p + 3].eq_ignore_ascii_case(w);
        match (self.byte(p), self.byte(p + 1)) {
            _ if self.byte(self.at) == b'+' => true,
            (b'0', n) => n | 0x20 == b'x' || n.is_ascii_digit(),
            _ => word(b"inf") || word(b"nan"),
        }
    }
    fn number(&mut self) -> T {
        match strtod(&self.s[self.at..]) {
            Some((n, len)) => {
                self.at += len;
                T::Num(n)
            }
            None => self.bad("invalid number"),
        }
    }
    fn hex4(&self, at: usize) -> Option<u32> {
        (at..at + 4).try_fold(0, |v, i| Some(v * 16 + (self.byte(i) as char).to_digit(16)?))
    }
    fn unicode(&mut self) -> Option<()> {
        let mut c = self.hex4(self.at + 2)?;
        let mut len = 6;
        if c & 0xF800 == 0xD800 {
            if c & 0x400 != 0 || self.byte(self.at + 6) != b'\\' || self.byte(self.at + 7) != b'u' {
                return None;
            }
            let low = self.hex4(self.at + 8).filter(|l| l & 0xFC00 == 0xDC00)?;
            c = ((c & 0x3FF) << 10 | low & 0x3FF) + 0x10000;
            len = 12;
        }
        self.text.extend_from_slice(char::from_u32(c)?.encode_utf8(&mut [0; 4]).as_bytes());
        self.at += len;
        Some(())
    }
    fn string(&mut self) -> T {
        self.text.clear();
        self.at += 1;
        loop {
            match self.byte(self.at) {
                b'"' => break,
                0 => return self.bad("unexpected end of string"),
                b'\\' => {
                    let c = match self.byte(self.at + 1) {
                        b'u' => {
                            if self.unicode().is_none() {
                                return self.bad("invalid unicode escape code");
                            }
                            continue;
                        }
                        b'b' => 8,
                        b't' => b'\t',
                        b'n' => b'\n',
                        b'f' => 12,
                        b'r' => b'\r',
                        c @ (b'"' | b'\\' | b'/') => c,
                        _ => return self.bad("invalid escape code"),
                    };
                    self.text.push(c);
                    self.at += 2;
                }
                c => {
                    self.text.push(c);
                    self.at += 1;
                }
            }
        }
        self.at += 1;
        T::Str
    }
    fn next(&mut self) -> T {
        while matches!(self.byte(self.at), b' ' | b'\t' | b'\n' | b'\r') {
            self.at += 1;
        }
        self.index = self.at;
        let c = self.byte(self.at);
        let one = match c {
            b'{' => T::ObjBegin,
            b'}' => T::ObjEnd,
            b'[' => T::ArrBegin,
            b']' => T::ArrEnd,
            b':' => T::Colon,
            b',' => T::Comma,
            0 => return T::End,
            b'"' => return self.string(),
            b'-' | b'0'..=b'9' => {
                if !self.invalid_numbers && self.odd_number() {
                    return self.bad("invalid number");
                }
                return self.number();
            }
            b't' | b'f' | b'n' | b'i' | b'I' | b'N' | b'+' => {
                for (w, t) in [(&b"true"[..], T::Bool(true)), (b"false", T::Bool(false)), (b"null", T::Null)] {
                    if self.s[self.at..].starts_with(w) {
                        self.at += w.len();
                        return t;
                    }
                }
                if self.invalid_numbers && self.odd_number() {
                    return self.number();
                }
                return self.bad("invalid token");
            }
            _ => return self.bad("invalid token"),
        };
        self.at += 1;
        one
    }
    fn fail<X>(&self, vm: &mut Vm, want: &str, t: T) -> Res<X> {
        let found = match t {
            T::ObjBegin => "T_OBJ_BEGIN",
            T::ObjEnd => "T_OBJ_END",
            T::ArrBegin => "T_ARR_BEGIN",
            T::ArrEnd => "T_ARR_END",
            T::Str => "T_STRING",
            T::Num(_) => "T_NUMBER",
            T::Bool(_) => "T_BOOLEAN",
            T::Null => "T_NULL",
            T::Colon => "T_COLON",
            T::Comma => "T_COMMA",
            T::End => "T_END",
            T::Bad(why) => why,
        };
        Err(vm.error(format!("Expected {want} but found {found} at character {}", self.index + 1)))
    }
    fn value(&mut self, vm: &mut Vm, t: T, depth: i64) -> Res<Value> {
        let array = match t {
            T::Str => return Ok(vm.string(&self.text)),
            T::Num(n) => return Ok(Value::Num(n)),
            T::Bool(b) => return Ok(Value::Bool(b)),
            T::Null => return Ok(Value::Null),
            T::ObjBegin => false,
            T::ArrBegin => true,
            _ => return self.fail(vm, "value", t),
        };
        let depth = depth + 1;
        if depth > self.max_depth.min(MAX_DEPTH) {
            return Err(vm.error(format!("Found too many nested data structures ({depth}) at character {}", self.at)));
        }
        vm.check_mem(0)?;
        let tab = vm.table();
        let end = if array { T::ArrEnd } else { T::ObjEnd };
        let mut t = self.next();
        if t == end {
            return Ok(Value::Table(tab));
        }
        let mut i = 0.0;
        loop {
            i += 1.0;
            let mut key = Value::Num(i);
            if !array {
                if t != T::Str {
                    return self.fail(vm, "object key string", t);
                }
                key = vm.string(&self.text);
                t = self.next();
                if t != T::Colon {
                    return self.fail(vm, "colon", t);
                }
                t = self.next();
            }
            let v = self.value(vm, t, depth)?;
            vm.heap.set(tab, key, v);
            vm.check_mem(0)?;
            t = self.next();
            if t == end {
                return Ok(Value::Table(tab));
            }
            if t != T::Comma {
                return self.fail(vm, if array { "comma or array end" } else { "comma or object end" }, t);
            }
            t = self.next();
        }
    }
}

fn most(vm: &mut Vm, a: Args, n: usize) -> Res {
    if a.len() > n { Err(vm.arg_error(n + 1, "found too many arguments")) } else { Ok(()) }
}
fn int_option(vm: &mut Vm, a: Args, i: usize, slot: usize, min: i64, max: i64) -> Res {
    if !vm.arg(a, i).is_nil() {
        let v = vm.arg_int(a, i)?;
        if v < min || v > max {
            return Err(vm.arg_error(1, &format!("expected integer between {min} and {max}")));
        }
        store(vm, a, slot, v);
    }
    vm.num(setting(vm, a, slot) as f64)
}
fn enum_option(vm: &mut Vm, a: Args, i: usize, slot: usize, words: &[&str]) -> Res {
    match vm.arg(a, i) {
        Value::Nil => {}
        Value::Bool(b) => store(vm, a, slot, i64::from(b)),
        _ => {
            let s = vm.arg_str(a, i)?;
            let text = String::from_utf8_lossy(vm.heap.text(s)).into_owned();
            let Some(v) = words.iter().position(|w| *w == text) else {
                return Err(vm.arg_error(i + 1, &format!("invalid option '{text}'")));
            };
            store(vm, a, slot, v as i64);
        }
    }
    match setting(vm, a, slot) {
        v @ (0 | 1) => vm.ret(Value::Bool(v == 1)),
        v => return vm.ret_str(words.get(v as usize).unwrap_or(&"").as_bytes()),
    }
    Ok(())
}

const JSON: &[(&str, NativeFn)] = &[
    ("encode", |vm, h, a| {
        if a.len() != 1 {
            return Err(vm.arg_error(1, "expected 1 argument"));
        }
        let mut cfg = [0; 10];
        (1..10).for_each(|i| cfg[i] = setting(vm, a, i));
        let mut e = Enc { out: Vec::new(), cfg };
        e.value(vm, h, vm.arg(a, 0), 0)?;
        vm.check_mem(e.out.len())?;
        let v = vm.string_owned(e.out);
        vm.ret(v);
        Ok(())
    }),
    ("decode", |vm, _, a| {
        if a.len() != 1 {
            return Err(vm.arg_error(1, "expected 1 argument"));
        }
        let s = vm.arg_str(a, 0)?;
        let s = vm.heap.text(s).to_vec();
        vm.work(s.len() << 3);
        if s.len() >= 2 && (s[0] == 0 || s[1] == 0) {
            return Err(vm.error("JSON parser does not support UTF-16 or UTF-32"));
        }
        let (invalid_numbers, max_depth) = (setting(vm, a, DEC_INVALID) != 0, setting(vm, a, DEC_DEPTH));
        let mut d = Dec { s, at: 0, index: 0, text: Vec::new(), invalid_numbers, max_depth };
        let t = d.next();
        let v = d.value(vm, t, 0)?;
        let t = d.next();
        if t != T::End {
            return d.fail(vm, "the end", t);
        }
        vm.ret(v);
        Ok(())
    }),
    ("encode_sparse_array", |vm, _, a| {
        most(vm, a, 3)?;
        enum_option(vm, a, 0, CONVERT, &["off", "on"])?;
        int_option(vm, a, 1, RATIO, 0, i64::from(i32::MAX))?;
        int_option(vm, a, 2, SAFE, 0, i64::from(i32::MAX))
    }),
    ("encode_max_depth", |vm, _, a| {
        most(vm, a, 1).and_then(|()| int_option(vm, a, 0, ENC_DEPTH, 1, i64::from(i32::MAX)))
    }),
    ("decode_max_depth", |vm, _, a| {
        most(vm, a, 1).and_then(|()| int_option(vm, a, 0, DEC_DEPTH, 1, i64::from(i32::MAX)))
    }),
    ("encode_number_precision", |vm, _, a| most(vm, a, 1).and_then(|()| int_option(vm, a, 0, PRECISION, 1, 14))),
    ("encode_keep_buffer", |vm, _, a| most(vm, a, 1).and_then(|()| enum_option(vm, a, 0, KEEP, &["off", "on"]))),
    ("encode_invalid_numbers", |vm, _, a| {
        most(vm, a, 1).and_then(|()| enum_option(vm, a, 0, ENC_INVALID, &["off", "on", "null"]))
    }),
    ("decode_invalid_numbers", |vm, _, a| {
        most(vm, a, 1).and_then(|()| enum_option(vm, a, 0, DEC_INVALID, &["off", "on"]))
    }),
    ("new", |vm, _, _| {
        let t = instance(vm);
        vm.ret(Value::Table(t));
        Ok(())
    }),
];

fn instance(vm: &mut Vm) -> TabRef {
    let (t, cfg) = (vm.table(), vm.table());
    for (i, v) in DEFAULTS.iter().enumerate() {
        vm.heap.set(cfg, Value::Num((i + 1) as f64), Value::Num(*v as f64));
    }
    for (name, f) in JSON {
        let f = vm.native(*f, &[Value::Table(cfg)]);
        vm.set_name(t, name, f);
    }
    vm.set_name(t, "null", Value::Null);
    let (name, version) = (vm.string(b"cjson"), vm.string(b"2.1.0"));
    vm.set_name(t, "_NAME", name);
    vm.set_name(t, "_VERSION", version);
    t
}

pub(crate) fn open(vm: &mut Vm) {
    let t = instance(vm);
    vm.set_global("cjson", Value::Table(t));
}
