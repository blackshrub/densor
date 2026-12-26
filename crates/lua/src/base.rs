//! Argument checks and the base, coroutine, table, math and os libraries.

use crate::num::{is_space, to_i64};
use crate::value::*;
use crate::vm::*;

/// `LUAI_MAXCSTACK`: the most values one call may return or unpack.
const MAX_RESULTS: usize = 8000;

impl Vm {
    /// `luaL_argerror`; `i` counts from 1.
    pub fn arg_error(&mut self, mut i: usize, msg: &str) -> LuaError {
        let name = self.callee_name();
        if let Some(("method", n)) = &name {
            i -= 1;
            if i == 0 {
                return self.error([b"calling '", &n[..], format!("' on bad self ({msg})").as_bytes()].concat());
            }
        }
        let n = name.map_or_else(|| b"?".to_vec(), |n| n.1);
        self.error([format!("bad argument #{i} to '").as_bytes(), &n, format!("' ({msg})").as_bytes()].concat())
    }
    pub(crate) fn type_arg(&mut self, a: Args, i: usize, want: &str) -> LuaError {
        let got = if i < a.len() { self.arg(a, i).type_name() } else { "no value" };
        self.arg_error(i + 1, &format!("{want} expected, got {got}"))
    }
    pub fn arg_any(&mut self, a: Args, i: usize) -> Res<Value> {
        if i < a.len() { Ok(self.arg(a, i)) } else { Err(self.arg_error(i + 1, "value expected")) }
    }
    pub fn arg_num(&mut self, a: Args, i: usize) -> Res<f64> {
        self.to_number(self.arg(a, i)).ok_or_else(|| self.type_arg(a, i, "number"))
    }
    pub fn arg_int(&mut self, a: Args, i: usize) -> Res<i64> {
        self.arg_num(a, i).map(to_i64)
    }
    pub fn opt_int(&mut self, a: Args, i: usize, default: i64) -> Res<i64> {
        if self.arg(a, i).is_nil() { Ok(default) } else { self.arg_int(a, i) }
    }
    pub fn arg_str(&mut self, a: Args, i: usize) -> Res<StrRef> {
        match self.arg(a, i) {
            Value::Str(s) => Ok(s),
            Value::Num(n) => {
                let mut b = Vec::new();
                crate::num::push_num(&mut b, n);
                Ok(self.heap.str(&b))
            }
            _ => Err(self.type_arg(a, i, "string")),
        }
    }
    pub fn arg_table(&mut self, a: Args, i: usize) -> Res<TabRef> {
        if let Value::Table(t) = self.arg(a, i) { Ok(t) } else { Err(self.type_arg(a, i, "table")) }
    }
    pub(crate) fn num(&mut self, n: f64) -> Res {
        self.ret(Value::Num(n));
        Ok(())
    }
    /// Position in a string as C code reads it: negative counts from the end.
    pub(crate) fn rel(pos: i64, len: usize) -> i64 {
        if pos < 0 { (pos + len as i64 + 1).max(0) } else { pos }
    }
    /// Starts `math.random` again from a seed.
    pub fn seed_random(&mut self, seed: i32) {
        self.rng = u64::from(seed as u32) << 16 | 0x330E;
    }
    pub(crate) fn tostr(&mut self, h: &mut dyn Host, v: Value) -> Res<Value> {
        let f = self.metamethod(v, Tm::ToString);
        if !f.is_nil() {
            return self.call_one(h, f, &[v]);
        }
        let addr = |i: u32| 0x5500_0000_0000u64 + u64::from(i) * 64;
        let text = match v {
            Value::Str(_) => return Ok(v),
            Value::Num(n) => {
                let mut b = Vec::new();
                crate::num::push_num(&mut b, n);
                return Ok(self.string(&b));
            }
            Value::Nil => "nil".to_string(),
            Value::Bool(b) => b.to_string(),
            Value::Table(TabRef(i)) => format!("table: {:#x}", addr(i)),
            Value::Func(FuncRef(i)) => format!("function: {:#x}", addr(i)),
            Value::Native(NatRef(i)) => format!("function: {:#x}", addr(i) + (1 << 40)),
            Value::Thread(CoRef(i)) => format!("thread: {:#x}", addr(i)),
            Value::Null => "userdata: (nil)".to_string(),
        };
        Ok(self.string(text.as_bytes()))
    }
}

fn load_result(vm: &mut Vm, r: Res<Value>) -> Res {
    match r {
        Ok(f) => vm.ret(f),
        Err(e) if e.fatal => return Err(e),
        Err(e) => {
            vm.ret(Value::Nil);
            vm.ret(e.value);
        }
    }
    Ok(())
}

fn protected(vm: &mut Vm, r: Res) -> Res {
    match r {
        Ok(()) => vm.ret.insert(0, Value::Bool(true)),
        Err(e) if e.fatal => return Err(e),
        Err(e) => {
            vm.fault_at = None;
            vm.ret.extend([Value::Bool(false), e.value])
        }
    }
    Ok(())
}

/// The Lua function an environment call is about: a function value or a call level.
fn env_target(vm: &mut Vm, a: Args, default: Option<i64>) -> Res<Option<Value>> {
    let v = vm.arg(a, 0);
    if matches!(v, Value::Func(_) | Value::Native(_)) {
        return Ok(Some(v));
    }
    let level = if let Some(d) = default { vm.opt_int(a, 0, d)? } else { vm.arg_int(a, 0)? };
    if level < 0 {
        return Err(vm.arg_error(1, "level must be non-negative"));
    }
    if level == 0 {
        return Ok(None);
    }
    match vm.frame_at(level as usize) {
        Some(f) => Ok(Some(Value::Func(FuncRef(vm.st.frames[f].func)))),
        None => Err(vm.arg_error(1, "invalid level")),
    }
}

fn strtoul(s: &[u8], base: u32) -> Option<f64> {
    let s = s.split(|c| *c == 0).next().unwrap_or_default();
    let mut i = s.iter().take_while(|c| is_space(**c)).count();
    let neg = s.get(i) == Some(&b'-');
    i += usize::from(matches!(s.get(i), Some(b'-' | b'+')));
    if base == 16 && s.len() > i + 2 && s[i..i + 2].eq_ignore_ascii_case(b"0x") && s[i + 2].is_ascii_hexdigit() {
        i += 2;
    }
    let digits = s[i..].iter().map_while(|c| (*c as char).to_digit(base));
    let n = digits.clone().count();
    let v = digits.fold(0u64, |a, d| a.saturating_mul(u64::from(base)).saturating_add(u64::from(d)));
    let rest = s[i + n..].iter().all(|c| is_space(*c));
    (n > 0 && rest).then_some(if neg { v.wrapping_neg() } else { v } as f64)
}

type Lib = &'static [(&'static str, NativeFn)];

const BASE: Lib = &[
    ("assert", |vm, _, a| {
        if vm.arg_any(a, 0)?.truthy() {
            (0..a.len()).for_each(|i| vm.ret(vm.arg(a, i)));
            return Ok(());
        }
        let msg = if vm.arg(a, 1).is_nil() {
            b"assertion failed!".to_vec()
        } else {
            let s = vm.arg_str(a, 1)?;
            vm.heap.text(s).to_vec()
        };
        Err(vm.error(msg))
    }),
    ("error", |vm, _, a| {
        let level = vm.opt_int(a, 1, 1)?;
        let mut value = vm.arg(a, 0);
        if matches!(value, Value::Str(_) | Value::Num(_)) && level > 0 {
            let mut b = vm.position(level as usize);
            vm.push_text(&mut b, value);
            value = vm.string_owned(b);
        }
        Err(LuaError { value, fatal: false })
    }),
    ("getmetatable", |vm, _, a| {
        let v = vm.arg_any(a, 0)?;
        let hidden = vm.metamethod(v, Tm::Metatable);
        let m = vm.meta_of(v).map_or(Value::Nil, Value::Table);
        vm.ret(if hidden.is_nil() { m } else { hidden });
        Ok(())
    }),
    ("setmetatable", |vm, _, a| {
        let t = vm.arg_table(a, 0)?;
        let m = match vm.arg(a, 1) {
            Value::Nil if a.len() > 1 => None,
            Value::Table(m) => Some(m),
            _ => return Err(vm.arg_error(2, "nil or table expected")),
        };
        if !vm.metamethod(Value::Table(t), Tm::Metatable).is_nil() {
            return Err(vm.error("cannot change a protected metatable"));
        }
        vm.check_writable(t)?;
        vm.set_metatable(t, m);
        vm.ret(Value::Table(t));
        Ok(())
    }),
    ("pairs", |vm, _, a| {
        let t = vm.arg_table(a, 0)?;
        vm.ret.extend([Value::Native(NatRef(vm.next_fn)), Value::Table(t), Value::Nil]);
        Ok(())
    }),
    ("ipairs", |vm, _, a| {
        let t = vm.arg_table(a, 0)?;
        vm.ret.extend([Value::Native(NatRef(vm.ipairs_fn)), Value::Table(t), Value::Num(0.0)]);
        Ok(())
    }),
    ("next", |vm, _, a| {
        let t = vm.arg_table(a, 0)?;
        let k = vm.heap.key(vm.arg(a, 1));
        let entry = vm.heap.tab(t).next_at(k);
        vm.work(4 * entry.map_or(0, |e| e.0));
        match entry.map(|e| e.1) {
            Ok(Some((k, v))) => vm.ret.extend([k, v]),
            Ok(None) => vm.ret(Value::Nil),
            Err(()) => return Err(vm.raise("invalid key to 'next'")),
        }
        Ok(())
    }),
    ("pcall", |vm, h, a| {
        let f = vm.arg_any(a, 0)?;
        let r = vm.call_range(h, f, a.base + 1, a.n - 1);
        protected(vm, r)
    }),
    ("xpcall", |vm, h, a| {
        let handler = vm.arg_any(a, 1)?;
        let mut r = vm.call_value(h, vm.arg(a, 0), &[]);
        if let Err(e) = &mut r
            && !e.fatal
        {
            match vm.call_one(h, handler, &[e.value]) {
                Ok(v) => e.value = v,
                Err(x) if x.fatal => return Err(x),
                Err(_) => e.value = vm.string(b"error in error handling"),
            }
        }
        protected(vm, r)
    }),
    ("rawequal", |vm, _, a| {
        if let Value::Str(s) = vm.arg(a, 0) {
            vm.work(vm.heap.text(s).len());
        }
        let (x, y) = (vm.arg_any(a, 0)?, vm.arg_any(a, 1)?);
        vm.ret(Value::Bool(vm.heap.eq(x, y)));
        Ok(())
    }),
    ("rawget", |vm, _, a| {
        let (t, k) = (vm.arg_table(a, 0)?, vm.arg_any(a, 1)?);
        let v = vm.heap.get(t, k);
        vm.ret(v);
        Ok(())
    }),
    ("rawset", |vm, _, a| {
        let (t, k, v) = (vm.arg_table(a, 0)?, vm.arg_any(a, 1)?, vm.arg_any(a, 2)?);
        vm.check_writable(t)?;
        vm.check_key(k)?;
        vm.heap.set(t, k, v);
        vm.ret(Value::Table(t));
        Ok(())
    }),
    ("select", |vm, _, a| {
        if let Value::Str(s) = vm.arg(a, 0)
            && vm.heap.text(s).first() == Some(&b'#')
        {
            return vm.num(a.len() as f64 - 1.0);
        }
        let n = vm.arg_int(a, 0)?;
        let from = if n < 0 { a.len() as i64 + n } else { n.min(a.len() as i64) };
        if from < 1 {
            return Err(vm.arg_error(1, "index out of range"));
        }
        (from as usize..a.len()).for_each(|i| vm.ret(vm.arg(a, i)));
        Ok(())
    }),
    ("tonumber", |vm, _, a| {
        let base = vm.opt_int(a, 1, 10)?;
        let v = if base == 10 {
            let v = vm.arg_any(a, 0)?;

            vm.to_number(v)
        } else {
            let s = vm.arg_str(a, 0)?;
            vm.work(vm.heap.text(s).len() << 5);
            if !(2..=36).contains(&base) {
                return Err(vm.arg_error(2, "base out of range"));
            }
            strtoul(vm.heap.text(s), base as u32)
        };
        vm.ret(v.map_or(Value::Nil, Value::Num));
        Ok(())
    }),
    ("tostring", |vm, h, a| {
        let v = vm.arg_any(a, 0)?;
        let v = vm.tostr(h, v)?;
        vm.ret(v);
        Ok(())
    }),
    ("type", |vm, _, a| {
        let t = vm.arg_any(a, 0)?.type_name();
        vm.ret_str(t.as_bytes())
    }),
    ("unpack", |vm, _, a| {
        let t = vm.arg_table(a, 0)?;
        let from = i64::from(vm.opt_int(a, 1, 1)? as i32);
        let len = vm.heap.tab(t).len() as i64;
        let to = i64::from(vm.opt_int(a, 2, len)? as i32);
        if to - from + 1 > (MAX_RESULTS - a.len()) as i64 {
            return Err(vm.error("too many results to unpack"));
        }
        for i in from..=to {
            let v = vm.heap.tab(t).get(Value::Num(i as f64));
            vm.ret(v);
        }
        Ok(())
    }),
    ("loadstring", |vm, _, a| {
        let s = vm.arg_str(a, 0)?;
        let name = if vm.arg(a, 1).is_nil() { s } else { vm.arg_str(a, 1)? };
        let (src, name) = (vm.heap.text(s).to_vec(), vm.heap.text(name).to_vec());
        let r = vm.load(&name, &src);
        load_result(vm, r)
    }),
    ("load", |vm, h, a| {
        let f = vm.arg(a, 0);
        if !matches!(f, Value::Func(_) | Value::Native(_)) {
            return Err(vm.type_arg(a, 0, "function"));
        }
        let name = if vm.arg(a, 1).is_nil() {
            b"=(load)".to_vec()
        } else {
            let s = vm.arg_str(a, 1)?;
            vm.heap.text(s).to_vec()
        };
        let mut src = Vec::new();
        loop {
            let piece = match vm.call_one(h, f, &[]) {
                Ok(p) => p,
                Err(e) => return load_result(vm, Err(e)),
            };
            match piece {
                Value::Nil => break,
                Value::Str(_) | Value::Num(_) => {
                    let before = src.len();
                    vm.push_text(&mut src, piece);
                    if src.len() == before {
                        break;
                    }
                    vm.check_mem(src.len())?;
                }
                _ => {
                    let e = vm.error("reader function must return a string");
                    return load_result(vm, Err(e));
                }
            }
        }
        let r = vm.load(&name, &src);
        load_result(vm, r)
    }),
    ("getfenv", |vm, _, a| {
        let env = match env_target(vm, a, Some(1))? {
            Some(Value::Func(f)) => vm.heap.funcs.items[f.0 as usize].env,
            _ => vm.globals,
        };
        vm.ret(Value::Table(env));
        Ok(())
    }),
    ("setfenv", |vm, _, a| {
        let env = vm.arg_table(a, 1)?;
        match env_target(vm, a, None)? {
            // Level 0 would replace the globals of every later script: accepted without effect.
            None => {}
            Some(Value::Func(f)) => {
                vm.heap.funcs.items[f.0 as usize].env = env;
                vm.ret(Value::Func(f));
            }
            Some(_) => return Err(vm.error("'setfenv' cannot change environment of given object")),
        }
        Ok(())
    }),
    ("collectgarbage", |vm, _, a| {
        let opt = if vm.arg(a, 0).is_nil() {
            b"collect".to_vec()
        } else {
            let s = vm.arg_str(a, 0)?;
            vm.heap.text(s).to_vec()
        };
        let v = match &opt[..] {
            b"collect" | b"step" => {
                vm.collect_garbage();
                if opt == b"step" { Value::Bool(true) } else { Value::Num(0.0) }
            }
            b"count" => Value::Num(vm.memory_used() as f64 / 1024.0),
            b"stop" | b"restart" => Value::Num(0.0),
            b"setpause" | b"setstepmul" => Value::Num(200.0),
            _ => return Err(vm.arg_error(1, &format!("invalid option '{}'", String::from_utf8_lossy(&opt)))),
        };
        vm.ret(v);
        Ok(())
    }),
];

fn arg_co(vm: &mut Vm, a: Args) -> Res<CoRef> {
    if let Value::Thread(c) = vm.arg(a, 0) { Ok(c) } else { Err(vm.arg_error(1, "coroutine expected")) }
}
fn new_co(vm: &mut Vm, a: Args) -> Res<CoRef> {
    let f = vm.arg(a, 0);
    if !matches!(f, Value::Func(_)) {
        return Err(vm.arg_error(1, "Lua function expected"));
    }
    vm.check_mem(8192)?;
    Ok(vm.new_coroutine(f))
}
fn args_vec(vm: &Vm, a: Args, from: usize) -> Vec<Value> {
    (from..a.len()).map(|i| vm.arg(a, i)).collect()
}

const COROUTINE: &[(&str, NativeFn)] = &[
    ("create", |vm, _, a| {
        let c = new_co(vm, a)?;
        vm.ret(Value::Thread(c));
        Ok(())
    }),
    ("resume", |vm, h, a| {
        let c = arg_co(vm, a)?;
        let args = args_vec(vm, a, 1);
        let r = vm.resume(h, c, &args).map(|_| ());
        if r.is_err() {
            vm.ret.clear();
        }
        protected(vm, r)
    }),
    ("wrap", |vm, _, a| {
        let c = new_co(vm, a)?;
        let f = vm.native(
            |vm, h, a| {
                let Value::Thread(c) = vm.upvalue(a, 0) else { return Ok(()) };
                let args = args_vec(vm, a, 0);
                match vm.resume(h, c, &args) {
                    Ok(_) => Ok(()),
                    Err(e) => {
                        vm.ret.clear();
                        let mut b = vm.position(1);
                        Err(if !e.fatal && vm.push_text(&mut b, e.value) { vm.raise(b) } else { e })
                    }
                }
            },
            &[Value::Thread(c)],
        );
        vm.ret(f);
        Ok(())
    }),
    ("status", |vm, _, a| {
        let c = arg_co(vm, a)?;
        let s = if c.0 == vm.co { Status::Running } else { vm.heap.cos.items[c.0 as usize].status };
        vm.ret_str(match s {
            Status::Suspended => b"suspended",
            Status::Running => b"running",
            Status::Normal => b"normal",
            Status::Dead => b"dead",
        })
    }),
    ("running", |vm, _, _| {
        let v = if vm.st.parent == NONE { Value::Nil } else { Value::Thread(CoRef(vm.co)) };
        vm.ret(v);
        Ok(())
    }),
];

fn at(vm: &Vm, t: TabRef, i: i64) -> Value {
    vm.heap.tab(t).get(Value::Num(i as f64))
}
fn put(vm: &mut Vm, t: TabRef, i: i64, v: Value) {
    vm.heap.set(t, Value::Num(i as f64), v);
}
fn sort_less(vm: &mut Vm, h: &mut dyn Host, f: Value, x: Value, y: Value) -> Res<bool> {
    if f.is_nil() { vm.less(h, x, y) } else { Ok(vm.call_one(h, f, &[x, y])?.truthy()) }
}
/// The quicksort of `ltablib.c`, so equal elements end up in the same order.
fn sort(vm: &mut Vm, h: &mut dyn Host, t: TabRef, f: Value, mut l: i64, mut u: i64) -> Res {
    let swap = |vm: &mut Vm, i, j| {
        let (x, y) = (at(vm, t, i), at(vm, t, j));
        put(vm, t, i, y);
        put(vm, t, j, x);
    };
    while l < u {
        vm.tick(h, u - l)?;
        if sort_less(vm, h, f, at(vm, t, u), at(vm, t, l))? {
            swap(vm, l, u);
        }
        if u - l == 1 {
            break;
        }
        let mut i = (l + u) / 2;
        if sort_less(vm, h, f, at(vm, t, i), at(vm, t, l))? {
            swap(vm, i, l);
        } else if sort_less(vm, h, f, at(vm, t, u), at(vm, t, i))? {
            swap(vm, i, u);
        }
        if u - l == 2 {
            break;
        }
        let pivot = at(vm, t, i);
        // The comparison function may take the pivot out of the table while it is still needed here.
        vm.temps.push(pivot);
        swap(vm, i, u - 1);
        i = l;
        let mut j = u - 1;
        loop {
            i += 1;
            while sort_less(vm, h, f, at(vm, t, i), pivot)? {
                if i > u {
                    return Err(vm.error("invalid order function for sorting"));
                }
                i += 1;
            }
            j -= 1;
            while sort_less(vm, h, f, pivot, at(vm, t, j))? {
                if j < l {
                    return Err(vm.error("invalid order function for sorting"));
                }
                j -= 1;
            }
            if j < i {
                break;
            }
            swap(vm, i, j);
        }
        vm.temps.pop();
        swap(vm, u - 1, i);
        if i - l < u - i {
            (j, i, l) = (l, i - 1, i + 1);
        } else {
            (j, i, u) = (i + 1, u, i - 1);
        }
        sort(vm, h, t, f, j, i)?;
    }
    Ok(())
}

const TABLE: &[(&str, NativeFn)] = &[
    ("concat", |vm, _, a| {
        let t = vm.arg_table(a, 0)?;
        let sep = if vm.arg(a, 1).is_nil() {
            Vec::new()
        } else {
            let s = vm.arg_str(a, 1)?;
            vm.heap.text(s).to_vec()
        };
        let from = i64::from(vm.opt_int(a, 2, 1)? as i32);
        let len = vm.heap.tab(t).len() as i64;
        let to = i64::from(vm.opt_int(a, 3, len)? as i32);
        let mut out = Vec::new();
        for i in from..=to {
            vm.work(32);
            let v = at(vm, t, i);
            if !vm.push_text(&mut out, v) {
                return Err(vm.error(format!("invalid value ({}) at index {i} in table for 'concat'", v.type_name())));
            }
            if i < to {
                out.extend_from_slice(&sep);
            }
            vm.check_mem(out.len())?;
        }
        let v = vm.string_owned(out);
        vm.ret(v);
        Ok(())
    }),
    ("insert", |vm, h, a| {
        let t = vm.arg_table(a, 0)?;
        let mut end = vm.heap.tab(t).len() as i64 + 1;
        let pos = match a.len() {
            2 => end,
            3 => i64::from(vm.arg_int(a, 1)? as i32),
            _ => return Err(vm.error("wrong number of arguments to 'insert'")),
        };
        vm.check_writable(t)?;
        end = end.max(pos);
        for i in (pos + 1..=end).rev() {
            let v = at(vm, t, i - 1);
            put(vm, t, i, v);
            vm.tick(h, 1)?;
            vm.check_mem(0)?;
        }
        put(vm, t, pos, vm.arg(a, a.len() - 1));
        Ok(())
    }),
    ("remove", |vm, h, a| {
        let t = vm.arg_table(a, 0)?;
        let end = vm.heap.tab(t).len() as i64;
        let pos = i64::from(vm.opt_int(a, 1, end)? as i32);
        if pos < 1 || pos > end {
            return Ok(());
        }
        vm.check_writable(t)?;
        let gone = at(vm, t, pos);
        for i in pos..end {
            let v = at(vm, t, i + 1);
            put(vm, t, i, v);
        }
        vm.tick(h, end - pos)?;
        put(vm, t, end, Value::Nil);
        vm.ret(gone);
        Ok(())
    }),
    ("sort", |vm, h, a| {
        let t = vm.arg_table(a, 0)?;
        let f = vm.arg(a, 1);
        if !matches!(f, Value::Nil | Value::Func(_) | Value::Native(_)) {
            return Err(vm.type_arg(a, 1, "function"));
        }
        vm.check_writable(t)?;
        let n = vm.heap.tab(t).len() as i64;
        sort(vm, h, t, f, 1, n)
    }),
    ("getn", |vm, _, a| {
        let t = vm.arg_table(a, 0)?;
        vm.num(vm.heap.tab(t).len() as f64)
    }),
    ("setn", |vm, _, a| {
        vm.arg_table(a, 0)?;
        Err(vm.error("'setn' is obsolete"))
    }),
    ("maxn", |vm, _, a| {
        let t = vm.arg_table(a, 0)?;
        let (mut max, mut k) = (0.0, Value::Nil);
        let size = vm.heap.tab(t).arr.len() + vm.heap.tab(t).nodes_len();
        vm.work(size << 6);
        while let Ok(Some((key, _))) = vm.heap.tab(t).next(k) {
            if let Value::Num(n) = key {
                max = f64::max(max, n);
            }
            k = key;
        }
        vm.num(max)
    }),
    ("foreach", |vm, h, a| each(vm, h, a, false)),
    ("foreachi", |vm, h, a| each(vm, h, a, true)),
];

fn each(vm: &mut Vm, h: &mut dyn Host, a: Args, ordered: bool) -> Res {
    let (t, f) = (vm.arg_table(a, 0)?, vm.arg(a, 1));
    if !matches!(f, Value::Func(_) | Value::Native(_)) {
        return Err(vm.type_arg(a, 1, "function"));
    }
    let (n, mut i, mut k) = (vm.heap.tab(t).len(), 0, Value::Nil);
    loop {
        let entry = if ordered {
            i += 1;
            (i <= n).then(|| (Value::Num(i as f64), at(vm, t, i as i64)))
        } else {
            vm.heap.tab(t).next(k).ok().flatten()
        };
        let Some((key, v)) = entry else { return Ok(()) };
        k = key;
        let r = vm.call_one(h, f, &[key, v])?;
        if !r.is_nil() {
            vm.ret(r);
            return Ok(());
        }
    }
}

macro_rules! math { ($($name:literal $x:ident $e:expr),*) => { &[$(($name, |vm, _, a| { let $x = vm.arg_num(a, 0)?; vm.num($e) })),*] } }
const MATH1: &[(&str, NativeFn)] = math!("abs" x x.abs(), "ceil" x x.ceil(), "floor" x x.floor(), "sqrt" x x.sqrt(),
    "sin" x x.sin(), "cos" x x.cos(), "tan" x x.tan(), "asin" x x.asin(), "acos" x x.acos(), "atan" x x.atan(),
    "sinh" x x.sinh(), "cosh" x x.cosh(), "tanh" x x.tanh(), "exp" x x.exp(), "log" x x.ln(), "log10" x x.log10(),
    "deg" x x / (std::f64::consts::PI / 180.0), "rad" x x * (std::f64::consts::PI / 180.0));

fn fold(vm: &mut Vm, a: Args, better: fn(f64, f64) -> bool) -> Res {
    let mut best = vm.arg_num(a, 0)?;
    for i in 1..a.len() {
        let n = vm.arg_num(a, i)?;
        if better(n, best) {
            best = n;
        }
    }
    vm.num(best)
}

const MATH: &[(&str, NativeFn)] = &[
    ("max", |vm, _, a| fold(vm, a, |n, best| n > best)),
    ("min", |vm, _, a| fold(vm, a, |n, best| n < best)),
    ("fmod", |vm, _, a| {
        let (x, y) = (vm.arg_num(a, 0)?, vm.arg_num(a, 1)?);
        vm.num(x % y)
    }),
    ("mod", |vm, _, a| {
        let (x, y) = (vm.arg_num(a, 0)?, vm.arg_num(a, 1)?);
        vm.num(x % y)
    }),
    ("pow", |vm, _, a| {
        let (x, y) = (vm.arg_num(a, 0)?, vm.arg_num(a, 1)?);
        vm.num(x.powf(y))
    }),
    ("atan2", |vm, _, a| {
        let (x, y) = (vm.arg_num(a, 0)?, vm.arg_num(a, 1)?);
        vm.num(x.atan2(y))
    }),
    ("modf", |vm, _, a| {
        let x = vm.arg_num(a, 0)?;
        vm.num(x.trunc())?;
        vm.num(if x.is_infinite() { 0f64.copysign(x) } else { (x - x.trunc()).copysign(x) })
    }),
    ("frexp", |vm, _, a| {
        let x = vm.arg_num(a, 0)?;
        let (mut m, mut e) = (x, 0i64);
        if x != 0.0 && x.is_finite() {
            // Subnormal numbers need scaling before the exponent bits mean anything.
            let sub = x.abs() < f64::MIN_POSITIVE;
            let y = if sub { x * 2f64.powi(54) } else { x };
            e = (y.to_bits() >> 52 & 0x7FF) as i64 - 1022;
            m = f64::from_bits(y.to_bits() & !(0x7FF << 52) | 1022 << 52);
            e -= if sub { 54 } else { 0 };
        }
        vm.num(m)?;
        vm.num(e as f64)
    }),
    ("ldexp", |vm, _, a| {
        let (x, e) = (vm.arg_num(a, 0)?, vm.arg_int(a, 1)?.clamp(-3000, 3000) as i32);
        // In steps, so that neither factor overflows before the product does.
        vm.num(x * 2f64.powi(e / 3) * 2f64.powi(e / 3) * 2f64.powi(e - e / 3 * 2))
    }),
    ("random", |vm, _, a| {
        vm.rng = vm.rng.wrapping_mul(0x5_DEEC_E66D).wrapping_add(0xB) & 0xFFFF_FFFF_FFFF;
        let max = f64::from(i32::MAX);
        let r = ((vm.rng >> 17) % i32::MAX as u64) as f64 / max;
        let (lo, hi) = match a.len() {
            0 => return vm.num(r),
            1 => (1, vm.arg_int(a, 0)? as i32),
            2 => (vm.arg_int(a, 0)? as i32, vm.arg_int(a, 1)? as i32),
            _ => return Err(vm.error("wrong number of arguments")),
        };
        if lo > hi {
            return Err(vm.arg_error(a.len(), "interval is empty"));
        }
        vm.num((r * (f64::from(hi) - f64::from(lo) + 1.0)).floor() + f64::from(lo))
    }),
    ("randomseed", |vm, _, a| {
        let s = vm.arg_int(a, 0)?;
        vm.seed_random(s as i32);
        Ok(())
    }),
];

pub(crate) fn open(vm: &mut Vm) {
    let g = vm.globals;
    vm.register(g, BASE);
    vm.set_name(g, "_G", Value::Table(g));
    let version = vm.string(b"Lua 5.1");
    vm.set_name(g, "_VERSION", version);
    if let Value::Native(n) = vm.get_name(g, "next") {
        vm.next_fn = n.0;
    }
    let iter = vm.native(
        |vm, _, a| {
            let t = vm.arg_table(a, 0)?;
            let i = vm.arg_int(a, 1)? + 1;
            let v = at(vm, t, i);
            if v.is_nil() {
                vm.ret(v);
            } else {
                vm.ret.extend([Value::Num(i as f64), v]);
            }
            Ok(())
        },
        &[],
    );
    // Only reached from native code: the VM handles the call itself.
    let yielder = vm.native(|vm, _, _| Err(vm.raise("attempt to yield across metamethod/C-call boundary")), &[]);
    if let (Value::Native(i), Value::Native(y)) = (iter, yielder) {
        (vm.ipairs_fn, vm.yield_fn) = (i.0, y.0);
    }
    let libs: [(&str, &[Lib]); 4] = [
        ("coroutine", &[COROUTINE]),
        ("table", &[TABLE]),
        ("math", &[MATH1, MATH]),
        (
            "os",
            &[&[("clock", |vm, _, _| {
                static START: std::sync::OnceLock<std::time::Instant> = std::sync::OnceLock::new();
                vm.num(START.get_or_init(std::time::Instant::now).elapsed().as_secs_f64())
            })]],
        ),
    ];
    for (name, fns) in libs {
        let t = vm.table();
        fns.iter().for_each(|f| vm.register(t, f));
        vm.set_name(g, name, Value::Table(t));
        if name == "coroutine" {
            vm.set_name(t, "yield", yielder);
        }
        if name == "math" {
            vm.set_name(t, "pi", Value::Num(std::f64::consts::PI));
            vm.set_name(t, "huge", Value::Num(f64::INFINITY));
        }
    }
    // The state `lrand48` has before anybody seeds it.
    vm.rng = 0x1234_ABCD_330E;
}
