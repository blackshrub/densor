//! Conversion between Lua values and server replies, after `script_lua.c`.

use crate::value::{TabRef, Value};
use crate::vm::Vm;

/// A reply in RESP2 or RESP3.
#[derive(Clone, Debug, PartialEq)]
pub enum Reply {
    Int(i64),
    Bulk(Vec<u8>),
    Status(Vec<u8>),
    /// Error text with its code, without the leading `-`.
    Error(Vec<u8>),
    Nil,
    Array(Vec<Reply>),
    Double(f64),
    Bool(bool),
    Map(Vec<(Reply, Reply)>),
    Set(Vec<Reply>),
    BigNumber(Vec<u8>),
    /// The three letter format and the text.
    Verbatim(Vec<u8>, Vec<u8>),
}

/// Containers inside each other that a script may return.
const MAX_DEPTH: u32 = 1000;

/// What `redis.call` returns for a reply. A null is `false` in RESP2 and `nil` in RESP3.
pub fn to_lua(vm: &mut Vm, r: &Reply, resp: u8) -> Value {
    match r {
        Reply::Int(n) => Value::Num(*n as f64),
        Reply::Bulk(b) => vm.string(b),
        Reply::Nil if resp < 3 => Value::Bool(false),
        Reply::Nil => Value::Nil,
        Reply::Bool(b) => Value::Bool(*b),
        Reply::Status(s) => {
            let s = vm.string(s);
            wrap(vm, "ok", s)
        }
        Reply::Error(s) => {
            let s = vm.string(s);
            wrap(vm, "err", s)
        }
        Reply::Double(d) => wrap(vm, "double", Value::Num(*d)),
        Reply::BigNumber(s) => {
            let s = vm.string(s);
            wrap(vm, "big_number", s)
        }
        Reply::Verbatim(format, text) => {
            let (f, s) = (vm.string(format), vm.string(text));
            let t = vm.table();
            vm.set_name(t, "string", s);
            vm.set_name(t, "format", f);
            wrap(vm, "verbatim_string", Value::Table(t))
        }
        Reply::Array(items) => {
            let t = vm.table();
            for (i, r) in items.iter().enumerate() {
                let v = to_lua(vm, r, resp);
                vm.set(t, Value::Num((i + 1) as f64), v);
            }
            Value::Table(t)
        }
        Reply::Map(items) => {
            let t = vm.table();
            for (k, v) in items {
                let (k, v) = (to_lua(vm, k, resp), to_lua(vm, v, resp));
                vm.set(t, k, v);
            }
            wrap(vm, "map", Value::Table(t))
        }
        Reply::Set(items) => {
            let t = vm.table();
            for k in items {
                let k = to_lua(vm, k, resp);
                vm.set(t, k, Value::Bool(true));
            }
            wrap(vm, "set", Value::Table(t))
        }
    }
}

fn wrap(vm: &mut Vm, name: &str, v: Value) -> Value {
    let t = vm.table();
    vm.set_name(t, name, v);
    Value::Table(t)
}

/// The reply for the value a script returned. `resp` is what the script chose with `redis.setresp`.
pub fn from_lua(vm: &mut Vm, v: Value, resp: u8) -> Reply {
    let mut room = vm.heap.limit;
    let reply = convert(vm, v, resp, 0, &mut room);
    if room == 0 {
        return Reply::Error(b"ERR the reply of the script is larger than its memory limit".to_vec());
    }
    reply
}

/// A line of the protocol cannot hold line breaks.
fn one_line(b: &[u8]) -> Vec<u8> {
    b.iter().map(|c| if matches!(c, b'\r' | b'\n') { b' ' } else { *c }).collect()
}

/// `room` is what the reply may still take, in bytes: a few tables that hold each other twice
/// describe a reply without end.
fn convert(vm: &mut Vm, v: Value, resp: u8, depth: u32, room: &mut usize) -> Reply {
    let text = if let Value::Str(s) = v { vm.heap.text(s).len() } else { 0 };
    *room = room.saturating_sub(text + 2 * size_of::<Reply>());
    if *room == 0 {
        return Reply::Nil;
    }
    if depth > MAX_DEPTH {
        return Reply::Error(b"ERR reached lua stack limit".to_vec());
    }
    match v {
        Value::Str(s) => Reply::Bulk(vm.heap.text(s).to_vec()),
        Value::Num(n) => Reply::Int(crate::num::to_i64(n)),
        Value::Bool(b) if resp >= 3 => Reply::Bool(b),
        Value::Bool(true) => Reply::Int(1),
        Value::Table(t) => table(vm, t, resp, depth + 1, room),
        _ => Reply::Nil,
    }
}

fn table(vm: &mut Vm, t: TabRef, resp: u8, depth: u32, room: &mut usize) -> Reply {
    let mut field = |vm: &mut Vm, t, name| {
        let v = vm.get_name(t, name);
        let text = vm.bytes(v).map(<[u8]>::to_vec);
        *room = room.saturating_sub(text.as_ref().map_or(0, Vec::len));
        text
    };
    if let Some(e) = field(vm, t, "err") {
        return Reply::Error(one_line(&e));
    }
    if let Some(s) = field(vm, t, "ok") {
        return Reply::Status(one_line(&s));
    }
    if let Value::Num(d) = vm.get_name(t, "double") {
        return Reply::Double(d);
    }
    if let Some(s) = field(vm, t, "big_number") {
        return Reply::BigNumber(one_line(&s));
    }
    if let Value::Table(v) = vm.get_name(t, "verbatim_string")
        && let (Some(f), Some(s)) = (field(vm, v, "format"), field(vm, v, "string"))
    {
        return Reply::Verbatim(f, s);
    }
    if let Value::Table(m) = vm.get_name(t, "map") {
        let (mut out, mut k) = (Vec::new(), Value::Nil);
        while let Some((key, v)) = vm.table_next(m, k) {
            out.push((convert(vm, key, resp, depth, room), convert(vm, v, resp, depth, room)));
            if *room == 0 {
                break;
            }
            k = key;
        }
        return Reply::Map(out);
    }
    if let Value::Table(m) = vm.get_name(t, "set") {
        let (mut out, mut k) = (Vec::new(), Value::Nil);
        while let Some((key, _)) = vm.table_next(m, k) {
            out.push(convert(vm, key, resp, depth, room));
            if *room == 0 {
                break;
            }
            k = key;
        }
        return Reply::Set(out);
    }
    let mut out = Vec::new();
    loop {
        let v = vm.get(t, Value::Num((out.len() + 1) as f64));
        if v.is_nil() || *room == 0 {
            return Reply::Array(out);
        }
        out.push(convert(vm, v, resp, depth, room));
    }
}
