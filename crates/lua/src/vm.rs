//! The virtual machine: host interface, calls, metamethods and the instruction loop.

use crate::compile::{Ins, K, Op, Proto, compile};
use crate::value::*;
use std::any::Any;

/// What the embedding server gives to scripts.
pub trait Host {
    /// Runs about every [`Limits::hook_interval`] instructions. An error stops the script with this
    /// message, and no `pcall` can catch it.
    fn on_hook(&mut self) -> Result<(), String> {
        Ok(())
    }
    /// The object native functions downcast to reach the server.
    fn as_any(&mut self) -> &mut dyn Any;
}

/// A host for scripts that need none.
pub struct NoHost;
impl Host for NoHost {
    fn as_any(&mut self) -> &mut dyn Any {
        self
    }
}

#[derive(Clone, Copy, Debug)]
pub struct Limits {
    /// Bytes all strings, tables, functions and stacks may take together.
    pub memory: usize,
    /// Nested Lua calls.
    pub call_depth: usize,
    /// Instructions between two calls of [`Host::on_hook`]; counted on loops and calls.
    pub hook_interval: u32,
}
impl Default for Limits {
    fn default() -> Self {
        Limits { memory: 512 << 20, call_depth: 16_000, hook_interval: 100_000 }
    }
}

/// A raised error: any Lua value. `fatal` ones pass through every `pcall`.
#[derive(Clone, Copy, Debug)]
pub struct LuaError {
    pub value: Value,
    pub fatal: bool,
}
pub type Res<T = ()> = Result<T, LuaError>;

/// A function written in Rust. Results go out through [`Vm::ret`].
pub type NativeFn = fn(&mut Vm, &mut dyn Host, Args) -> Res;

/// Where the arguments of a running native function are.
#[derive(Clone, Copy)]
pub struct Args {
    pub(crate) base: usize,
    pub(crate) n: usize,
    pub(crate) me: NatRef,
}
impl Args {
    #[allow(clippy::len_without_is_empty)]
    pub fn len(self) -> usize {
        self.n
    }
}

/// A value the host keeps alive between calls. Give it back with [`Vm::release`].
#[derive(Debug, PartialEq, Eq)]
pub struct Func(u32);

pub(crate) struct Native {
    pub f: NativeFn,
    pub upvals: Vec<Value>,
}
impl Default for Native {
    fn default() -> Self {
        Native { f: |_, _, _| Ok(()), upvals: Vec::new() }
    }
}

#[derive(Clone, Copy)]
pub(crate) struct Frame {
    pub func: u32,
    pub proto: u32,
    pub base: u32,
    pub pc: u32,
    /// Where the function value was; results go there.
    slot: u32,
    /// Results wanted, -1 for all of them.
    want: i32,
    varargs: u32,
    /// Frames replaced by tail calls, which still count as levels.
    pub tails: u32,
    /// Returning from it leaves `run`.
    pub fresh: bool,
    /// Called by a native function, which counts as a level of its own.
    pub via_native: bool,
}

#[derive(Clone, Copy, PartialEq, Eq, Default)]
pub(crate) enum Status {
    #[default]
    Suspended,
    Running,
    Normal,
    Dead,
}

/// Everything that is switched when another coroutine runs.
#[derive(Default)]
pub(crate) struct Coroutine {
    pub stack: Vec<Value>,
    pub frames: Vec<Frame>,
    /// Open upvalues as (stack index, upvalue), ascending.
    open: Vec<(u32, u32)>,
    top: usize,
    /// End of the arguments of the running native function.
    native_top: usize,
    pub status: Status,
    pub parent: u32,
    depth: u32,
    pending: (usize, i32),
}
impl Coroutine {
    pub fn bytes(&self) -> usize {
        160 + self.stack.capacity() * 16 + self.frames.capacity() * 40
    }
    fn live_top(&self, heap: &Heap) -> usize {
        let f = self.frames.last().map_or(0, |f| f.base as usize + heap.protos.items[f.proto as usize].stack as usize);
        f.max(self.native_top)
    }
    pub fn mark(&mut self, heap: &mut Heap) {
        if self.status == Status::Dead {
            return;
        }
        let top = self.live_top(heap).max(self.top).min(self.stack.len());
        self.stack[..top].iter().for_each(|v| heap.mark(*v));
        // Slots above may name freed objects later on, so they must not survive a collection.
        self.stack[top..].fill(Value::Nil);
        self.frames.iter().for_each(|f| heap.mark(Value::Func(FuncRef(f.func))));
        // The next closure over the same local finds these through `open`, even if no closure is left.
        self.open.iter().for_each(|o| heap.mark_upval(o.1));
        if self.parent != NONE {
            heap.mark(Value::Thread(CoRef(self.parent)));
        }
    }
}

enum Exit {
    Done,
    Yield,
}

macro_rules! events { ($($v:ident $s:literal),*) => {
    #[derive(Clone, Copy)]
    pub(crate) enum Tm { $($v),* }
    const EVENTS: &[&str] = &[$($s),*];
} }
events!(Index "__index", NewIndex "__newindex", Call "__call", Add "__add", Sub "__sub", Mul "__mul", Div "__div",
    Mod "__mod", Pow "__pow", Unm "__unm", Len "__len", Eq "__eq", Lt "__lt", Le "__le", Concat "__concat",
    ToString "__tostring", Metatable "__metatable");

/// Nesting of native calls into Lua, as `LUAI_MAXCCALLS`.
const MAX_NATIVE: u32 = 200;
const MAX_STACK: usize = 1_000_000;
const WINDOW: usize = 256;

/// A Lua state: heap, globals and libraries.
pub struct Vm {
    pub(crate) heap: Heap,
    pub(crate) st: Coroutine,
    pub(crate) co: u32,
    pub(crate) ret: Vec<Value>,
    pub(crate) globals: TabRef,
    pub(crate) string_meta: Option<TabRef>,
    pub(crate) next_fn: u32,
    pub(crate) ipairs_fn: u32,
    pub(crate) yield_fn: u32,
    /// The running native function was called by Lua code, not by another native function.
    pub(crate) from_lua: bool,
    /// Native code is running, so errors of the machine itself carry no position.
    in_native: bool,
    pub(crate) temps: Vec<Value>,
    pub(crate) rng: u64,
    tm: Vec<StrRef>,
    pins: Vec<Value>,
    free_pins: Vec<u32>,
    limits: Limits,
    /// A cell, so that code which only reads the heap can charge its work.
    budget: std::cell::Cell<i64>,
    depth: u32,
    scratch: Vec<u8>,
    /// The chunk and line that raised the error on its way out.
    pub(crate) fault_at: Option<(Vec<u8>, u32)>,
}

pub(crate) fn lua_mod(a: f64, b: f64) -> f64 {
    a - (a / b).floor() * b
}

impl Vm {
    /// A state with all libraries loaded.
    pub fn new(limits: Limits) -> Vm {
        let mut heap = Heap::new(limits.memory);
        let globals = heap.new_table(0, 0);
        let tm: Vec<StrRef> = EVENTS.iter().map(|e| heap.str(e.as_bytes())).collect();
        let main = heap.cos.alloc(Coroutine { parent: NONE, ..Coroutine::default() });
        let st = Coroutine { parent: NONE, status: Status::Running, ..Coroutine::default() };
        let mut vm = Vm {
            heap,
            st,
            co: main,
            ret: Vec::new(),
            globals,
            string_meta: None,
            next_fn: NONE,
            ipairs_fn: NONE,
            yield_fn: NONE,
            from_lua: false,
            in_native: true,
            temps: Vec::new(),
            rng: 0,
            tm,
            pins: Vec::new(),
            free_pins: Vec::new(),
            limits,
            budget: std::cell::Cell::new(i64::from(limits.hook_interval)),
            depth: 0,
            scratch: Vec::new(),
            fault_at: None,
        };
        crate::base::open(&mut vm);
        crate::strlib::open(&mut vm);
        crate::json::open(&mut vm);
        crate::msgpack::open(&mut vm);
        crate::binlib::open(&mut vm);
        vm
    }

    /// Compiles a chunk. `name` follows Lua: `@user_script` shows as `user_script` in messages.
    pub fn compile(&mut self, name: &str, source: &[u8]) -> Res<Func> {
        let f = self.load(name.as_bytes(), source)?;
        Ok(self.pin(f))
    }
    pub(crate) fn load(&mut self, name: &[u8], source: &[u8]) -> Res<Value> {
        self.work(source.len() << 9);
        let proto = compile(&mut self.heap, name, source).map_err(|m| self.raise(m))?;
        Ok(Value::Func(FuncRef(self.heap.funcs.alloc(Closure { proto, env: self.globals, upvals: Box::default() }))))
    }
    /// Keeps a value alive until [`Vm::release`].
    pub fn pin(&mut self, v: Value) -> Func {
        if let Some(i) = self.free_pins.pop() {
            self.pins[i as usize] = v;
            return Func(i);
        }
        self.pins.push(v);
        Func((self.pins.len() - 1) as u32)
    }
    pub fn pinned(&self, f: &Func) -> Value {
        self.pins.get(f.0 as usize).copied().unwrap_or_default()
    }
    pub fn release(&mut self, f: Func) {
        if let Some(p) = self.pins.get_mut(f.0 as usize) {
            *p = Value::Nil;
            self.free_pins.push(f.0);
        }
    }
    /// Runs a function. The results stay valid until the next call unless they are pinned.
    pub fn call(&mut self, f: &Func, args: &[Value], host: &mut dyn Host) -> Res<Vec<Value>> {
        self.budget.set(i64::from(self.limits.hook_interval));
        self.st.top = 0;
        self.fault_at = None;
        let r = self.call_value(host, self.pinned(f), args);
        self.temps.clear();
        r.map(|()| std::mem::take(&mut self.ret))
    }
    /// Frees everything the host has not pinned and no global reaches.
    pub fn collect_garbage(&mut self) {
        // Over the limit or not, there is nobody to tell here.
        let _ = self.gc_now(0);
    }
    /// The same, and gives back the room that the garbage took. For a quiet moment between two calls.
    pub fn rest(&mut self) {
        if self.st.stack.len() > 4096 {
            self.st.stack = vec![];
        }
        self.collect_garbage();
        self.heap.fit();
        for v in [&mut self.temps, &mut self.ret] {
            v.shrink_to(64);
        }
        self.scratch.shrink_to(1024);
    }
    pub fn memory_used(&self) -> usize {
        self.heap.bytes
    }
    /// Bytes that were taken since the last collection.
    pub fn garbage(&self) -> usize {
        self.heap.bytes.saturating_sub(self.heap.kept)
    }
    pub fn set_limits(&mut self, limits: Limits) {
        self.limits = limits;
        self.heap.set_limit(limits.memory);
    }

    pub fn globals(&self) -> TabRef {
        self.globals
    }
    pub fn set_global(&mut self, name: &str, v: Value) {
        self.heap.set_name(self.globals, name, v);
    }
    pub fn string(&mut self, b: &[u8]) -> Value {
        self.work(b.len());
        Value::Str(self.heap.str(b))
    }
    pub fn string_owned(&mut self, b: Vec<u8>) -> Value {
        self.work(b.len());
        Value::Str(self.heap.str_owned(b))
    }
    /// Lets long texts count towards the hook like the instructions that would take as long.
    #[inline(always)]
    pub(crate) fn work(&self, bytes: usize) {
        self.budget.set(self.budget.get() - (bytes >> 5) as i64);
    }
    /// The bytes of a string value.
    pub fn bytes(&self, v: Value) -> Option<&[u8]> {
        if let Value::Str(s) = v { Some(self.heap.text(s)) } else { None }
    }
    pub fn table(&mut self) -> TabRef {
        self.heap.new_table(0, 0)
    }
    /// A table with room for `n` numbered entries.
    pub fn list(&mut self, n: usize) -> TabRef {
        self.heap.new_table(n, 0)
    }
    /// The chunk and the line that raised the error which the last [`Vm::call`] returned.
    pub fn error_line(&self) -> Option<(&[u8], u32)> {
        self.fault_at.as_ref().map(|(chunk, line)| (&chunk[..], *line))
    }
    /// Raw read.
    pub fn get(&mut self, t: TabRef, k: Value) -> Value {
        self.heap.get(t, k)
    }
    pub fn get_name(&mut self, t: TabRef, name: &str) -> Value {
        let k = self.string(name.as_bytes());
        self.heap.get(t, k)
    }
    /// Raw write that ignores the read-only mark. A nil or NaN key is ignored.
    pub fn set(&mut self, t: TabRef, k: Value, v: Value) {
        if !k.is_nil() && !matches!(k, Value::Num(n) if n.is_nan()) {
            self.heap.set(t, k, v);
        }
    }
    pub fn set_name(&mut self, t: TabRef, name: &str, v: Value) {
        self.heap.set_name(t, name, v);
    }
    pub fn table_len(&self, t: TabRef) -> usize {
        self.heap.tab(t).len()
    }
    /// The entry after `k`; start with nil.
    pub fn table_next(&mut self, t: TabRef, k: Value) -> Option<(Value, Value)> {
        let k = self.heap.key(k);
        self.heap.tab(t).next(k).ok().flatten()
    }
    pub fn set_readonly(&mut self, t: TabRef, on: bool) {
        let t = self.heap.tab_mut(t);
        t.readonly = on;
        t.special = on || t.meta != NONE;
    }
    pub fn is_readonly(&self, t: TabRef) -> bool {
        self.heap.tab(t).readonly
    }
    pub fn set_metatable(&mut self, t: TabRef, m: Option<TabRef>) {
        let t = self.heap.tab_mut(t);
        t.meta = m.map_or(NONE, |m| m.0);
        t.special = t.readonly || m.is_some();
    }
    pub fn metatable(&self, t: TabRef) -> Option<TabRef> {
        Some(self.heap.tab(t).meta).filter(|m| *m != NONE).map(TabRef)
    }
    pub fn native(&mut self, f: NativeFn, upvals: &[Value]) -> Value {
        self.heap.bytes += 40 + upvals.len() * 16;
        Value::Native(NatRef(self.heap.nats.alloc(Native { f, upvals: upvals.to_vec() })))
    }
    /// Adds functions to a table.
    pub fn register(&mut self, t: TabRef, fns: &[(&str, NativeFn)]) {
        for (name, f) in fns {
            let v = self.native(*f, &[]);
            self.heap.set_name(t, name, v);
        }
    }

    #[inline]
    pub fn arg(&self, a: Args, i: usize) -> Value {
        if i < a.n { self.st.stack[a.base + i] } else { Value::Nil }
    }
    pub fn upvalue(&self, a: Args, i: usize) -> Value {
        self.heap.nats.items[a.me.0 as usize].upvals.get(i).copied().unwrap_or_default()
    }
    pub fn set_upvalue(&mut self, a: Args, i: usize, v: Value) {
        if let Some(u) = self.heap.nats.items[a.me.0 as usize].upvals.get_mut(i) {
            *u = v;
        }
    }
    /// Adds one result of the running native function. Call it after any [`Vm::call_value`].
    #[inline]
    pub fn ret(&mut self, v: Value) {
        self.ret.push(v);
    }
    pub(crate) fn ret_str(&mut self, b: &[u8]) -> Res {
        let v = self.string(b);
        self.ret.push(v);
        Ok(())
    }
    /// An error with exactly this text.
    pub fn raise(&mut self, msg: impl AsRef<[u8]>) -> LuaError {
        LuaError { value: self.string(msg.as_ref()), fatal: false }
    }
    /// An error with the position of the calling script line in front, as `luaL_error`.
    pub fn error(&mut self, msg: impl AsRef<[u8]>) -> LuaError {
        let text = [&self.position(1), msg.as_ref()].concat();
        self.raise(text)
    }
    /// An error raised by the code of the top Lua frame.
    fn fault(&mut self, msg: impl AsRef<[u8]>) -> LuaError {
        let at = self.st.frames.last().filter(|_| !self.in_native).map(|f| self.line_of(f)).unwrap_or_default();
        self.raise([&at, msg.as_ref()].concat())
    }
    fn line_of(&self, f: &Frame) -> Vec<u8> {
        let p = &self.heap.protos.items[f.proto as usize];
        let line = p.lines.get((f.pc as usize).saturating_sub(1)).copied().unwrap_or(0);
        [&p.chunk, format!(":{line}: ").as_bytes()].concat()
    }
    /// The Lua frame at a call level, where 1 is the caller of the running native function.
    pub(crate) fn frame_at(&self, level: usize) -> Option<usize> {
        let (mut at, mut left) = (self.st.frames.len(), level);
        if !self.from_lua {
            left = left.checked_sub(1)?;
        }
        while at > 0 && left > 0 {
            at -= 1;
            left -= 1;
            if left == 0 {
                return Some(at);
            }
            let f = &self.st.frames[at];
            left = left.checked_sub(f.tails as usize + usize::from(f.via_native)).filter(|l| *l > 0)?;
        }
        None
    }
    pub(crate) fn position(&self, level: usize) -> Vec<u8> {
        self.frame_at(level).map(|i| self.line_of(&self.st.frames[i])).unwrap_or_default()
    }
    /// Text of an error for the host: strings and numbers as they are, else the type.
    pub fn error_text(&self, e: &LuaError) -> Vec<u8> {
        match e.value {
            Value::Str(s) => self.heap.text(s).to_vec(),
            Value::Num(n) => {
                let mut b = Vec::new();
                crate::num::push_num(&mut b, n);
                b
            }
            v => format!("(error object is a {} value)", v.type_name()).into_bytes(),
        }
    }
    /// Fails when `extra` more bytes would pass the memory limit.
    #[inline]
    pub fn check_mem(&mut self, extra: usize) -> Res {
        if self.heap.bytes.saturating_add(extra) > self.heap.limit {
            Err(self.raise("not enough memory"))
        } else {
            Ok(())
        }
    }
    pub(crate) fn tick(&mut self, host: &mut dyn Host, cost: i64) -> Res {
        self.budget.set(self.budget.get() - cost);
        if self.budget.get() < 0 {
            self.budget.set(i64::from(self.limits.hook_interval));
            host.on_hook().map_err(|m| LuaError { fatal: true, ..self.raise(m) })?;
        }
        Ok(())
    }

    fn gc(&mut self, top: usize) {
        self.st.top = top;
        let mut st = std::mem::take(&mut self.st);
        st.mark(&mut self.heap);
        self.st = st;
        let roots = [Value::Table(self.globals), Value::Thread(CoRef(self.co))];
        let natives = [self.next_fn, self.ipairs_fn, self.yield_fn].map(|n| Value::Native(NatRef(n)));
        let meta = self.string_meta.map(Value::Table);
        let names = self.tm.iter().map(|s| Value::Str(*s));
        for v in roots.into_iter().chain(natives).chain(meta).chain(names) {
            self.heap.mark(v);
        }
        self.pins.iter().chain(&self.temps).chain(&self.ret).for_each(|v| self.heap.mark(*v));
        self.heap.collect(self.st.bytes());
    }
    #[inline(always)]
    fn maybe_gc(&mut self, top: usize) -> Res {
        if self.heap.bytes > self.heap.gc_at { self.gc_now(top) } else { Ok(()) }
    }
    #[cold]
    fn gc_now(&mut self, top: usize) -> Res {
        let saved = self.st.top;
        self.gc(top.max(self.st.live_top(&self.heap)));
        self.st.top = saved;
        self.work(self.heap.bytes);
        self.check_mem(0)
    }

    #[inline(always)]
    fn ensure_stack(&mut self, slots: usize) -> Res {
        if slots + WINDOW > self.st.stack.len() { self.grow_stack(slots + WINDOW) } else { Ok(()) }
    }
    #[cold]
    fn grow_stack(&mut self, need: usize) -> Res {
        if need > MAX_STACK {
            return Err(self.fault("stack overflow"));
        }
        let size = (self.st.stack.len() * 2).clamp(need + 64, MAX_STACK.max(need + 64));
        let more = (size - self.st.stack.len()) * 16;
        self.check_mem(more)?;
        self.heap.bytes += more;
        self.st.stack.resize(size, Value::Nil);
        Ok(())
    }

    #[inline(always)]
    fn push_frame(&mut self, f: FuncRef, slot: usize, n: usize, want: i32, fresh: bool) -> Res {
        let proto = self.heap.funcs.items[f.0 as usize].proto;
        let p = &self.heap.protos.items[proto as usize];
        let (params, vararg) = (p.params as usize, p.vararg);
        let base = if vararg { slot + 1 + n } else { slot + 1 };
        self.ensure_stack(base)?;
        if self.st.frames.len() >= self.limits.call_depth {
            return Err(self.fault("stack overflow"));
        }
        let mut varargs = 0;
        if vararg {
            varargs = n.saturating_sub(params) as u32;
            for j in 0..params {
                self.st.stack[base + j] = if j < n { self.st.stack[slot + 1 + j] } else { Value::Nil };
            }
        } else {
            for j in n..params {
                self.st.stack[base + j] = Value::Nil;
            }
        }
        let (slot, base) = (slot as u32, base as u32);
        self.st.frames.push(Frame {
            func: f.0,
            proto,
            base,
            pc: 0,
            slot,
            want,
            varargs,
            tails: 0,
            fresh,
            via_native: fresh && self.in_native,
        });
        Ok(())
    }
    /// Puts the results at `slot`, padded or cut to `want`.
    fn place_ret(&mut self, slot: usize, want: i32) -> Res {
        let n = if want < 0 { self.ret.len() } else { want as usize };
        self.ensure_stack(slot + n)?;
        for j in 0..n {
            self.st.stack[slot + j] = self.ret.get(j).copied().unwrap_or_default();
        }
        self.ret.clear();
        self.st.top = slot + n;
        Ok(())
    }
    fn run_native(&mut self, host: &mut dyn Host, me: NatRef, slot: usize, n: usize, from_lua: bool) -> Res {
        let saved = (self.st.native_top, self.from_lua, self.in_native);
        self.st.native_top = slot + 1 + n;
        self.from_lua = from_lua;
        self.in_native = true;
        self.ret.clear();
        let r = (self.heap.nats.items[me.0 as usize].f)(self, host, Args { base: slot + 1, n, me });
        (self.st.native_top, self.from_lua, self.in_native) = saved;
        r
    }
    /// Replaces a callable object at `slot` by its `__call` function, with itself as first argument.
    fn resolve_call(&mut self, slot: usize, n: usize, reg: Option<u16>) -> Res {
        let v = self.st.stack[slot];
        let f = self.metamethod(v, Tm::Call);
        if !matches!(f, Value::Func(_) | Value::Native(_)) {
            return Err(self.type_error("call", v, reg));
        }
        self.ensure_stack(slot + n + 2)?;
        self.st.stack.copy_within(slot..=slot + n, slot + 1);
        self.st.stack[slot] = f;
        Ok(())
    }
    /// Calls from native code. The results are in `ret` until something else is called.
    pub fn call_value(&mut self, host: &mut dyn Host, f: Value, args: &[Value]) -> Res {
        let slot = self.st.live_top(&self.heap);
        self.ensure_stack(slot + args.len() + 1)?;
        self.st.stack[slot] = f;
        self.st.stack[slot + 1..=slot + args.len()].copy_from_slice(args);
        self.call_at(host, slot, args.len())
    }
    /// Takes the results of the last [`Vm::call_value`], so that a native function can return
    /// something else. Pin what has to live through another call.
    pub fn take_results(&mut self) -> Vec<Value> {
        std::mem::take(&mut self.ret)
    }
    /// As `call_value`, with the arguments taken from the stack.
    pub(crate) fn call_range(&mut self, host: &mut dyn Host, f: Value, from: usize, n: usize) -> Res {
        let slot = self.st.live_top(&self.heap).max(from + n);
        self.ensure_stack(slot + n + 1)?;
        self.st.stack[slot] = f;
        self.st.stack.copy_within(from..from + n, slot + 1);
        self.call_at(host, slot, n)
    }
    fn call_at(&mut self, host: &mut dyn Host, slot: usize, mut n: usize) -> Res {
        if self.depth >= MAX_NATIVE {
            return Err(self.fault("C stack overflow"));
        }
        // Native code that calls back in a loop must not keep the hook waiting.
        self.tick(host, 8)?;
        self.depth += 1;
        let frames = self.st.frames.len();
        let saved = (self.st.top, self.from_lua, self.in_native);
        let r = loop {
            match self.st.stack[slot] {
                Value::Func(f) => {
                    break self
                        .push_frame(f, slot, n, -1, true)
                        .and_then(|()| {
                            self.in_native = false;
                            self.run(host)
                        })
                        .map(|_| {
                            self.ret.clear();
                            self.ret.extend_from_slice(&self.st.stack[slot..self.st.top]);
                        });
                }
                Value::Native(f) => break self.run_native(host, f, slot, n, !self.in_native),
                _ => {
                    if let Err(e) = self.resolve_call(slot, n, None) {
                        break Err(e);
                    }
                    n += 1;
                }
            }
        };
        self.depth -= 1;
        (self.st.top, self.from_lua, self.in_native) = saved;
        if r.is_err() {
            if self.fault_at.is_none()
                && let Some(f) = self.st.frames.last()
            {
                let p = &self.heap.protos.items[f.proto as usize];
                let line = p.lines.get((f.pc as usize).saturating_sub(1)).copied().unwrap_or(0);
                self.fault_at = Some((p.chunk.to_vec(), line as u32));
            }
            self.st.frames.truncate(frames);
            self.close_upvals(slot);
            self.ret.clear();
        }
        r
    }

    /// Starts or continues a coroutine. `Ok(false)` means it finished.
    pub(crate) fn resume(&mut self, host: &mut dyn Host, co: CoRef, args: &[Value]) -> Res<bool> {
        let status = if co.0 == self.co { Status::Running } else { self.heap.cos.items[co.0 as usize].status };
        if status != Status::Suspended {
            let what = if status == Status::Dead { "dead" } else { "non-suspended" };
            return Err(self.raise(format!("cannot resume {what} coroutine")));
        }
        if self.depth >= MAX_NATIVE {
            return Err(self.raise("C stack overflow"));
        }
        let (parent, from_lua) = (self.co, self.from_lua);
        self.st.status = Status::Normal;
        self.switch(co.0);
        self.depth += 1;
        (self.st.parent, self.st.status, self.st.depth) = (parent, Status::Running, self.depth);
        self.ret.clear();
        self.ret.extend_from_slice(args);
        let r = if self.st.frames.is_empty() {
            let f = self.st.stack[0];
            self.place_ret(1, -1).and_then(|()| match f {
                Value::Func(f) => self.push_frame(f, 0, args.len(), -1, true),
                _ => Ok(()),
            })
        } else {
            let (slot, want) = self.st.pending;
            self.place_ret(slot, want)
        };
        self.in_native = false;
        let r = r.and_then(|()| self.run(host)).map(|e| matches!(e, Exit::Yield));
        self.in_native = true;
        if let Ok(false) = r {
            self.ret.clear();
            self.ret.extend_from_slice(&self.st.stack[..self.st.top]);
        }
        if let Ok(true) = r {
            self.st.status = Status::Suspended;
        } else {
            self.close_upvals(0);
            let held = self.st.bytes();
            self.st = Coroutine { status: Status::Dead, ..Coroutine::default() };
            self.heap.bytes = self.heap.bytes.saturating_sub(held);
        }
        self.st.parent = NONE;
        self.depth -= 1;
        self.switch(parent);
        self.st.status = Status::Running;
        self.from_lua = from_lua;
        r
    }
    fn switch(&mut self, to: u32) {
        let next = std::mem::take(&mut self.heap.cos.items[to as usize]);
        self.heap.cos.items[self.co as usize] = std::mem::replace(&mut self.st, next);
        self.co = to;
    }
    pub(crate) fn new_coroutine(&mut self, f: Value) -> CoRef {
        let co = Coroutine { stack: vec![f], top: 1, parent: NONE, ..Coroutine::default() };
        self.heap.bytes += co.bytes();
        CoRef(self.heap.cos.alloc(co))
    }

    fn find_upval(&mut self, idx: u32) -> u32 {
        let at = self.st.open.partition_point(|o| o.0 < idx);
        if let Some(o) = self.st.open.get(at).filter(|o| o.0 == idx) {
            return o.1;
        }
        self.heap.bytes += 24;
        let u = self.heap.upvals.alloc(Upval::Open { co: self.co, idx });
        self.st.open.insert(at, (idx, u));
        u
    }
    #[inline(always)]
    fn close_upvals(&mut self, from: usize) {
        while let Some((idx, u)) = self.st.open.last().copied().filter(|o| o.0 as usize >= from) {
            self.heap.upvals.items[u as usize] = Upval::Closed(self.st.stack[idx as usize]);
            self.st.open.pop();
        }
    }
    fn upval_get(&self, u: u32) -> Value {
        match self.heap.upvals.items[u as usize] {
            Upval::Closed(v) => v,
            Upval::Open { co, idx } if co == self.co => self.st.stack[idx as usize],
            Upval::Open { co, idx } => {
                self.heap.cos.items[co as usize].stack.get(idx as usize).copied().unwrap_or_default()
            }
        }
    }
    fn upval_set(&mut self, u: u32, v: Value) {
        match &mut self.heap.upvals.items[u as usize] {
            Upval::Closed(c) => *c = v,
            Upval::Open { co, idx } => {
                let st = if *co == self.co { &mut self.st } else { &mut self.heap.cos.items[*co as usize] };
                if let Some(s) = st.stack.get_mut(*idx as usize) {
                    *s = v;
                }
            }
        }
    }
    fn make_closure(&mut self, func: u32, child: usize, base: usize) -> Value {
        let c = &self.heap.funcs.items[func as usize];
        let (env, parent) = (c.env, c.proto);
        let proto = self.heap.protos.items[parent as usize].protos[child];
        let n = self.heap.protos.items[proto as usize].upvals.len();
        let mut ups = Vec::with_capacity(n);
        for j in 0..n {
            let (_, local, idx) = self.heap.protos.items[proto as usize].upvals[j];
            ups.push(if local {
                self.find_upval((base + idx as usize) as u32)
            } else {
                self.heap.funcs.items[func as usize].upvals[idx as usize]
            });
        }
        self.heap.bytes += 40 + n * 4;
        Value::Func(FuncRef(self.heap.funcs.alloc(Closure { proto, env, upvals: ups.into() })))
    }

    pub(crate) fn meta_of(&self, v: Value) -> Option<TabRef> {
        match v {
            Value::Table(t) => self.metatable(t),
            Value::Str(_) => self.string_meta,
            _ => None,
        }
    }
    pub(crate) fn metamethod(&self, v: Value, e: Tm) -> Value {
        self.meta_of(v).map_or(Value::Nil, |m| self.heap.tab(m).get_str(self.tm[e as usize]))
    }
    pub(crate) fn call_one(&mut self, host: &mut dyn Host, f: Value, args: &[Value]) -> Res<Value> {
        self.call_value(host, f, args)?;
        let v = self.ret.first().copied().unwrap_or_default();
        self.ret.clear();
        Ok(v)
    }
    /// `obj[key]` with metamethods. `reg` is the operand, to name it in an error.
    pub(crate) fn index(
        &mut self,
        host: &mut dyn Host,
        mut obj: Value,
        key: Value,
        mut reg: Option<u16>,
    ) -> Res<Value> {
        for _ in 0..100 {
            let f = if let Value::Table(t) = obj {
                let v = self.heap.get(t, key);
                if !v.is_nil() || self.heap.tab(t).meta == NONE {
                    return Ok(v);
                }
                let f = self.metamethod(obj, Tm::Index);
                if f.is_nil() {
                    return Ok(f);
                }
                f
            } else {
                let f = self.metamethod(obj, Tm::Index);
                if f.is_nil() {
                    return Err(self.type_error("index", obj, reg));
                }
                f
            };
            if matches!(f, Value::Func(_) | Value::Native(_)) {
                return self.call_one(host, f, &[obj, key]);
            }
            (obj, reg) = (f, None);
        }
        Err(self.fault("loop in gettable"))
    }
    pub(crate) fn check_key(&mut self, k: Value) -> Res {
        match k {
            Value::Nil => Err(self.fault("table index is nil")),
            Value::Num(n) if n.is_nan() => Err(self.fault("table index is NaN")),
            _ => Ok(()),
        }
    }
    pub(crate) fn check_writable(&mut self, t: TabRef) -> Res {
        if self.heap.tab(t).readonly { Err(self.fault("Attempt to modify a readonly table")) } else { Ok(()) }
    }
    pub(crate) fn set_index(
        &mut self,
        host: &mut dyn Host,
        mut obj: Value,
        k: Value,
        v: Value,
        mut reg: Option<u16>,
    ) -> Res {
        for _ in 0..100 {
            let f = if let Value::Table(t) = obj {
                self.check_writable(t)?;
                let f = if self.heap.tab(t).meta != NONE && self.heap.get(t, k).is_nil() {
                    self.metamethod(obj, Tm::NewIndex)
                } else {
                    Value::Nil
                };
                if f.is_nil() {
                    self.check_key(k)?;
                    self.heap.set(t, k, v);
                    return Ok(());
                }
                f
            } else {
                let f = self.metamethod(obj, Tm::NewIndex);
                if f.is_nil() {
                    return Err(self.type_error("index", obj, reg));
                }
                f
            };
            if matches!(f, Value::Func(_) | Value::Native(_)) {
                return self.call_value(host, f, &[obj, k, v]);
            }
            (obj, reg) = (f, None);
        }
        Err(self.fault("loop in settable"))
    }
    pub(crate) fn to_number(&self, v: Value) -> Option<f64> {
        match v {
            Value::Num(n) => Some(n),
            Value::Str(s) => {
                // The number in a long text takes time to read.
                let b = self.heap.text(s);
                self.work(b.len() << 5);
                crate::num::str2d(b)
            }
            _ => None,
        }
    }
    fn arith(&mut self, host: &mut dyn Host, i: Ins, x: Value, y: Value) -> Res<Value> {
        if let (Some(a), Some(b)) = (self.to_number(x), self.to_number(y)) {
            return Ok(Value::Num(match i.op {
                Op::Add => a + b,
                Op::Sub => a - b,
                Op::Mul => a * b,
                Op::Div => a / b,
                Op::Mod => lua_mod(a, b),
                Op::Pow => a.powf(b),
                _ => -a,
            }));
        }
        let e = match i.op {
            Op::Add => Tm::Add,
            Op::Sub => Tm::Sub,
            Op::Mul => Tm::Mul,
            Op::Div => Tm::Div,
            Op::Mod => Tm::Mod,
            Op::Pow => Tm::Pow,
            _ => Tm::Unm,
        };
        let f = Some(self.metamethod(x, e)).filter(|f| !f.is_nil()).unwrap_or_else(|| self.metamethod(y, e));
        if !f.is_nil() {
            return self.call_one(host, f, &[x, y]);
        }
        let (bad, reg) = if self.to_number(x).is_none() { (x, i.b) } else { (y, i.c) };
        Err(self.type_error("perform arithmetic on", bad, Some(reg)))
    }
    fn concat(&mut self, host: &mut dyn Host, base: usize, from: usize, to: usize) -> Res<Value> {
        let mut buf = std::mem::take(&mut self.scratch);
        buf.clear();
        let mut plain = true;
        for v in &self.st.stack[base + from..=base + to] {
            match *v {
                Value::Str(s) => buf.extend_from_slice(self.heap.text(s)),
                Value::Num(n) => crate::num::push_num(&mut buf, n),
                _ => plain = false,
            }
            if !plain || buf.len() > self.heap.limit {
                break;
            }
        }
        if plain {
            self.work(buf.len());
            let r = self.check_mem(buf.len());
            let v = r.map(|()| Value::Str(self.heap.str(&buf)));
            if buf.capacity() < 1 << 16 {
                self.scratch = buf;
            }
            return v;
        }
        self.scratch = buf;
        let mut acc = self.st.stack[base + to];
        let mut acc_reg = Some(to as u16);
        for j in (from..to).rev() {
            let left = self.st.stack[base + j];
            let text = |v| matches!(v, Value::Str(_) | Value::Num(_));
            if text(left) && text(acc) {
                let mut b = Vec::new();
                self.push_text(&mut b, left);
                self.push_text(&mut b, acc);
                self.check_mem(b.len())?;
                acc = self.string_owned(b);
            } else {
                let f = Some(self.metamethod(left, Tm::Concat)).filter(|f| !f.is_nil());
                let f = f.unwrap_or_else(|| self.metamethod(acc, Tm::Concat));
                if f.is_nil() {
                    let (bad, reg) = if text(left) { (acc, acc_reg) } else { (left, Some(j as u16)) };
                    return Err(self.type_error("concatenate", bad, reg));
                }
                acc = self.call_one(host, f, &[left, acc])?;
            }
            acc_reg = None;
        }
        Ok(acc)
    }
    /// Appends the text of a string or number.
    pub(crate) fn push_text(&self, out: &mut Vec<u8>, v: Value) -> bool {
        match v {
            Value::Str(s) => out.extend_from_slice(self.heap.text(s)),
            Value::Num(n) => crate::num::push_num(out, n),
            _ => return false,
        }
        true
    }
    /// Compares two texts. For long ones that is work the hook has to know about.
    fn order(&mut self, x: StrRef, y: StrRef) -> std::cmp::Ordering {
        let (x, y) = (self.heap.text(x), self.heap.text(y));
        let (order, len) = (x.cmp(y), x.len().min(y.len()));
        self.work(len);
        order
    }
    pub(crate) fn less(&mut self, host: &mut dyn Host, a: Value, b: Value) -> Res<bool> {
        match (a, b) {
            (Value::Num(x), Value::Num(y)) => Ok(x < y),
            (Value::Str(x), Value::Str(y)) => Ok(self.order(x, y).is_lt()),
            _ => match self.order_tm(host, a, b, Tm::Lt)? {
                Some(r) => Ok(r),
                None => Err(self.compare_error(a, b)),
            },
        }
    }
    fn less_eq(&mut self, host: &mut dyn Host, a: Value, b: Value) -> Res<bool> {
        match (a, b) {
            (Value::Num(x), Value::Num(y)) => Ok(x <= y),
            (Value::Str(x), Value::Str(y)) => Ok(self.order(x, y).is_le()),
            _ => {
                if let Some(r) = self.order_tm(host, a, b, Tm::Le)? {
                    return Ok(r);
                }
                match self.order_tm(host, b, a, Tm::Lt)? {
                    Some(r) => Ok(!r),
                    None => Err(self.compare_error(a, b)),
                }
            }
        }
    }
    /// Order and equality metamethods only apply when both sides have the same type and function.
    fn order_tm(&mut self, host: &mut dyn Host, a: Value, b: Value, e: Tm) -> Res<Option<bool>> {
        let (f, g) = (self.metamethod(a, e), self.metamethod(b, e));
        if f.is_nil() || !self.heap.eq(f, g) || a.type_name() != b.type_name() {
            return Ok(None);
        }
        Ok(Some(self.call_one(host, f, &[a, b])?.truthy()))
    }
    fn compare_error(&mut self, a: Value, b: Value) -> LuaError {
        let (x, y) = (a.type_name(), b.type_name());
        self.fault(if x == y {
            format!("attempt to compare two {x} values")
        } else {
            format!("attempt to compare {x} with {y}")
        })
    }
    pub(crate) fn equals(&mut self, host: &mut dyn Host, a: Value, b: Value) -> Res<bool> {
        if self.heap.eq(a, b) {
            return Ok(true);
        }
        if let (Value::Table(_), Value::Table(_)) = (a, b) {
            return Ok(self.order_tm(host, a, b, Tm::Eq)?.unwrap_or(false));
        }
        Ok(false)
    }
    /// `luaG_typeerror`: names the operand when the code shows where it came from.
    fn type_error(&mut self, what: &str, v: Value, reg: Option<u16>) -> LuaError {
        let t = v.type_name();
        let name = reg.filter(|r| *r < K).and_then(|r| self.operand_name(self.st.frames.last()?, r));
        let msg = match name {
            Some((kind, n)) => {
                [format!("attempt to {what} {kind} '").as_bytes(), &n, format!("' (a {t} value)").as_bytes()].concat()
            }
            None => format!("attempt to {what} a {t} value").into_bytes(),
        };
        self.fault(msg)
    }
    fn operand_name(&self, f: &Frame, reg: u16) -> Option<(&'static str, Vec<u8>)> {
        let p = &self.heap.protos.items[f.proto as usize];
        let cl = &self.heap.funcs.items[f.func as usize];
        let mut pc = (f.pc as usize).checked_sub(1)?;
        let mut reg = reg as usize;
        let konst = |k: usize| match p.consts.get(k) {
            Some(Value::Str(s)) => self.heap.text(*s).split(|c| *c == 0).next().unwrap_or_default().to_vec(),
            _ => b"?".to_vec(),
        };
        let _ = cl;
        loop {
            let live = p.locals.iter().filter(|l| l.1 as usize <= pc && pc < l.2 as usize);
            if let Some(l) = live.clone().nth(reg) {
                return Some(("local", self.heap.text(l.0).to_vec()));
            }
            let i = p.code[Self::setter(p, pc, reg)?];
            pc = Self::setter(p, pc, reg)?;
            return Some(match i.op {
                Op::GetGlobal => ("global", konst(i.x() as usize)),
                Op::Move if i.b < u16::from(i.a) => {
                    reg = i.b as usize;
                    continue;
                }
                Op::GetTable => ("field", if i.c >= K { konst((i.c - K) as usize) } else { b"?".to_vec() }),
                Op::GetField => ("field", konst(i.c as usize)),
                Op::GetUpval => ("upvalue", self.heap.text(p.upvals.get(i.b as usize)?.0).to_vec()),
                Op::Method => ("method", if i.c >= K { konst((i.c - K) as usize) } else { b"?".to_vec() }),
                _ => return None,
            });
        }
    }
    /// The last instruction before `last` that changes a register, following forward jumps.
    fn setter(p: &Proto, last: usize, reg: usize) -> Option<usize> {
        let (mut pc, mut found) = (0, None);
        while pc < last {
            let i = p.code[pc];
            let a = i.a as usize;
            let hit = match i.op {
                Op::LoadNil => a <= reg && reg <= i.b as usize,
                Op::Method => reg == a || reg == a + 1,
                Op::Call | Op::TailCall | Op::Vararg => reg >= a,
                Op::TForLoop => reg >= a + 2,
                Op::ForLoop | Op::ForPrep => reg >= a && reg <= a + 3,
                Op::Jmp => {
                    let dest = pc as i64 + 1 + i64::from(i.x());
                    if dest > pc as i64 && dest <= last as i64 {
                        pc = dest as usize;
                        continue;
                    }
                    false
                }
                Op::SetGlobal | Op::SetUpval | Op::SetTable | Op::SetField | Op::Eq | Op::Lt | Op::Le | Op::Test => {
                    false
                }
                Op::Return | Op::SetList | Op::Close => false,
                _ => reg == a,
            };
            if hit {
                found = Some(pc);
            }
            pc += 1;
        }
        found
    }
    /// How the calling script names the running native function: ("global", "tonumber").
    pub(crate) fn callee_name(&self) -> Option<(&'static str, Vec<u8>)> {
        let f = self.st.frames.last().filter(|_| self.from_lua)?;
        let i = self.heap.protos.items[f.proto as usize].code[(f.pc as usize).checked_sub(1)?];
        if !matches!(i.op, Op::Call | Op::TailCall | Op::TForLoop) {
            return None;
        }
        self.operand_name(f, u16::from(i.a))
    }

    /// Everything a call instruction needs beyond the common case.
    fn call_slow(&mut self, host: &mut dyn Host, slot: usize, mut n: usize, want: i32, reg: u16) -> Res<bool> {
        let mut named = Some(reg);
        loop {
            match self.st.stack[slot] {
                Value::Func(f) => return self.push_frame(f, slot, n, want, false).map(|()| false),
                Value::Native(f) if f.0 == self.yield_fn => {
                    if self.st.parent == NONE || self.st.depth != self.depth {
                        return Err(self.raise("attempt to yield across metamethod/C-call boundary"));
                    }
                    self.ret.clear();
                    self.ret.extend_from_slice(&self.st.stack[slot + 1..=slot + n]);
                    self.st.pending = (slot, want);
                    return Ok(true);
                }
                Value::Native(f) => {
                    self.run_native(host, f, slot, n, true)?;
                    self.place_ret(slot, want)?;
                    let top = self.st.top;
                    return self.maybe_gc(top).map(|()| false);
                }
                _ => {
                    self.resolve_call(slot, n, named)?;
                    named = None;
                    n += 1;
                }
            }
        }
    }
    fn set_list(&mut self, i: Ins, base: usize) -> Res {
        let at = base + i.a as usize;
        let Value::Table(t) = self.st.stack[at] else { return Ok(()) };
        let n = if i.b == 0 { self.st.top - at - 1 } else { i.b as usize };
        let first = (i.c as usize - 1) * 50;
        self.check_mem(n * 16)?;
        let before = self.heap.tab(t).arr.len();
        if first + n > before {
            let nodes = self.heap.tab(t).nodes_len();
            self.heap.tab_mut(t).resize(first + n, nodes);
            self.heap.bytes += (first + n - before) * 16;
        }
        let (tab, stack) = (self.heap.tab_mut(t), &self.st.stack);
        tab.arr[first..first + n].copy_from_slice(&stack[at + 1..=at + n]);
        self.maybe_gc(0)
    }

    fn run(&mut self, host: &mut dyn Host) -> Res<Exit> {
        'frame: loop {
            let fi = self.st.frames.len() - 1;
            let Frame { func, proto, base, pc, varargs, .. } = self.st.frames[fi];
            let (base, mut pc) = (base as usize, pc as usize);
            let p = &self.heap.protos.items[proto as usize];
            let cl = &self.heap.funcs.items[func as usize];
            let (code, consts) = (&p.code[..], &p.consts[..]);
            let tabs = &mut self.heap.tabs.items[..];
            let upvals = &mut self.heap.upvals.items[..];
            let (low, high) = self.st.stack.split_at_mut(base);
            // A register number is a byte and the window has 256 slots: no bounds checks below.
            let Some(regs) = high.first_chunk_mut::<WINDOW>() else { return Err(self.fault("stack overflow")) };
            macro_rules! reg {
                ($r:expr) => {
                    regs[($r) as u8 as usize]
                };
            }
            macro_rules! rk {
                ($x:expr) => {
                    if $x < K { reg!($x) } else { consts[($x - K) as usize] }
                };
            }
            macro_rules! save {
                () => {
                    self.st.frames[fi].pc = pc as u32
                };
            }
            macro_rules! arith {
                ($i:ident, $x:ident, $y:ident, $e:expr) => {{
                    let (a, b) = (rk!($i.b), rk!($i.c));
                    if let (Value::Num($x), Value::Num($y)) = (a, b) {
                        reg!($i.a) = Value::Num($e);
                    } else {
                        save!();
                        let v = self.arith(host, $i, a, b)?;
                        self.st.stack[base + $i.a as usize] = v;
                        continue 'frame;
                    }
                }};
            }
            // The jump after a comparison is taken here when the comparison holds.
            macro_rules! branch {
                ($cond:expr) => {
                    if $cond {
                        let off = code[pc].x();
                        pc = (pc as i64 + 1 + i64::from(off)) as usize;
                        if off < 0 {
                            self.budget.set(self.budget.get() + i64::from(off));
                            if self.budget.get() < 0 {
                                save!();
                                self.tick(host, 0)?;
                                continue 'frame;
                            }
                        }
                    } else {
                        pc += 1;
                    }
                };
            }
            macro_rules! slow_branch {
                ($i:ident, $e:expr) => {{
                    save!();
                    if $e? != ($i.a != 0) {
                        self.st.frames[fi].pc += 1;
                    }
                    continue 'frame;
                }};
            }
            macro_rules! get {
                ($i:ident, $obj:expr, $key:expr, $name:expr) => {{
                    let (obj, key) = ($obj, $key);
                    save!();
                    let v = self.index(host, obj, key, $name)?;
                    self.st.stack[base + $i.a as usize] = v;
                    self.maybe_gc(0)?;
                    continue 'frame;
                }};
            }
            macro_rules! put {
                ($obj:expr, $key:expr, $val:expr, $name:expr) => {{
                    let (obj, key, val) = ($obj, $key, $val);
                    save!();
                    self.set_index(host, obj, key, val, $name)?;
                    self.maybe_gc(0)?;
                    continue 'frame;
                }};
            }
            loop {
                let i = code[pc];
                pc += 1;
                match i.op {
                    Op::Move => reg!(i.a) = reg!(i.b),
                    Op::LoadK => reg!(i.a) = consts[i.x() as usize],
                    Op::LoadBool => {
                        reg!(i.a) = Value::Bool(i.b != 0);
                        pc += usize::from(i.c != 0);
                    }
                    Op::LoadNil => regs[i.a as usize..=i.b as u8 as usize].fill(Value::Nil),
                    Op::GetUpval => {
                        let u = cl.upvals[i.b as usize];
                        reg!(i.a) = match upvals[u as usize] {
                            Upval::Closed(v) => v,
                            Upval::Open { co, idx } if co == self.co && (idx as usize) < base => low[idx as usize],
                            _ => {
                                save!();
                                let v = self.upval_get(u);
                                self.st.stack[base + i.a as usize] = v;
                                continue 'frame;
                            }
                        };
                    }
                    Op::SetUpval => {
                        let (u, v) = (cl.upvals[i.b as usize], reg!(i.a));
                        if let Upval::Closed(c) = &mut upvals[u as usize] {
                            *c = v;
                        } else {
                            save!();
                            self.upval_set(u, v);
                            continue 'frame;
                        }
                    }
                    Op::GetGlobal => {
                        let key = consts[i.x() as usize];
                        if let Value::Str(s) = key {
                            let v = tabs[cl.env.0 as usize].get_str(s);
                            if !v.is_nil() {
                                reg!(i.a) = v;
                                continue;
                            }
                        }
                        get!(i, Value::Table(cl.env), key, None)
                    }
                    Op::GetField => {
                        let (obj, key) = (reg!(i.b), consts[i.c as usize]);
                        if let (Value::Table(t), Value::Str(s)) = (obj, key) {
                            let t = &tabs[t.0 as usize];
                            let v = t.get_str(s);
                            if !v.is_nil() || !t.special {
                                reg!(i.a) = v;
                                continue;
                            }
                        }
                        get!(i, obj, key, Some(i.b))
                    }
                    Op::GetTable => {
                        let (obj, key) = (reg!(i.b), rk!(i.c));
                        if let Value::Table(t) = obj
                            && !matches!(key, Value::Str(s) if s.is_long())
                        {
                            let t = &tabs[t.0 as usize];
                            let v = t.get(key);
                            if !v.is_nil() || !t.special {
                                reg!(i.a) = v;
                                continue;
                            }
                        }
                        get!(i, obj, key, Some(i.b))
                    }
                    Op::SetGlobal => {
                        let (key, v) = (consts[i.x() as usize], reg!(i.a));
                        if let Value::Str(s) = key {
                            let t = &mut tabs[cl.env.0 as usize];
                            if !t.special
                                && let Some(n) = t.find_str(s)
                            {
                                *t.node_val(n) = v;
                                continue;
                            }
                        }
                        put!(Value::Table(cl.env), key, v, None)
                    }
                    Op::SetField => {
                        let (obj, key, v) = (reg!(i.a), consts[i.b as usize], rk!(i.c));
                        if let (Value::Table(t), Value::Str(s)) = (obj, key) {
                            let t = &mut tabs[t.0 as usize];
                            if !t.special
                                && let Some(n) = t.find_str(s)
                            {
                                *t.node_val(n) = v;
                                continue;
                            }
                        }
                        put!(obj, key, v, Some(u16::from(i.a)))
                    }
                    Op::SetTable => {
                        let (obj, key, v) = (reg!(i.a), rk!(i.b), rk!(i.c));
                        if let Value::Table(t) = obj
                            && !matches!(key, Value::Str(s) if s.is_long())
                        {
                            let t = &mut tabs[t.0 as usize];
                            if !t.special
                                && let Some(s) = t.slot(key)
                            {
                                *s = v;
                                continue;
                            }
                        }
                        put!(obj, key, v, Some(u16::from(i.a)))
                    }
                    Op::NewTable => {
                        save!();
                        let t = self.heap.new_table(i.b as usize, i.c as usize);
                        self.st.stack[base + i.a as usize] = Value::Table(t);
                        self.maybe_gc(0)?;
                        continue 'frame;
                    }
                    Op::Method => {
                        let (obj, key) = (reg!(i.b), rk!(i.c));
                        reg!(i.a + 1) = obj;
                        if let (Value::Table(t), Value::Str(s)) = (obj, key) {
                            let v = tabs[t.0 as usize].get_str(s);
                            if !v.is_nil() {
                                reg!(i.a) = v;
                                continue;
                            }
                        }
                        get!(i, obj, key, Some(i.b))
                    }
                    Op::Add => arith!(i, x, y, x + y),
                    Op::Sub => arith!(i, x, y, x - y),
                    Op::Mul => arith!(i, x, y, x * y),
                    Op::Div => arith!(i, x, y, x / y),
                    Op::Mod => arith!(i, x, y, lua_mod(x, y)),
                    Op::Pow => arith!(i, x, y, x.powf(y)),
                    Op::Unm => {
                        let v = reg!(i.b);
                        if let Value::Num(n) = v {
                            reg!(i.a) = Value::Num(-n);
                        } else {
                            save!();
                            let v = self.arith(host, i, v, v)?;
                            self.st.stack[base + i.a as usize] = v;
                            continue 'frame;
                        }
                    }
                    Op::Not => reg!(i.a) = Value::Bool(!reg!(i.b).truthy()),
                    Op::Len => match reg!(i.b) {
                        Value::Table(t) => reg!(i.a) = Value::Num(tabs[t.0 as usize].len() as f64),
                        v => {
                            save!();
                            let n = if let Value::Str(s) = v {
                                Value::Num(self.heap.text(s).len() as f64)
                            } else {
                                let f = self.metamethod(v, Tm::Len);
                                if f.is_nil() {
                                    return Err(self.type_error("get length of", v, Some(i.b)));
                                }
                                self.call_one(host, f, &[v])?
                            };
                            self.st.stack[base + i.a as usize] = n;
                            continue 'frame;
                        }
                    },
                    Op::Concat => {
                        save!();
                        let v = self.concat(host, base, i.b as usize, i.c as usize)?;
                        self.st.stack[base + i.a as usize] = v;
                        self.maybe_gc(0)?;
                        continue 'frame;
                    }
                    Op::Jmp => {
                        let off = i.x();
                        pc = (pc as i64 + i64::from(off)) as usize;
                        if off < 0 {
                            self.budget.set(self.budget.get() + i64::from(off));
                            if self.budget.get() < 0 {
                                save!();
                                self.tick(host, 0)?;
                                continue 'frame;
                            }
                        }
                    }
                    Op::Eq => {
                        let (x, y) = (rk!(i.b), rk!(i.c));
                        let same = x.same(y);
                        let sure = same
                            || match (x, y) {
                                (Value::Str(a), Value::Str(b)) => !a.is_long() && !b.is_long(),
                                (Value::Table(a), Value::Table(b)) => {
                                    !tabs[a.0 as usize].special || !tabs[b.0 as usize].special
                                }
                                _ => true,
                            };
                        if !sure {
                            if let (Value::Str(a), Value::Str(b)) = (x, y) {
                                let (a, b) = (self.heap.text(a).len(), self.heap.text(b).len());
                                self.work(if a == b { a } else { 0 });
                            }
                            slow_branch!(i, self.equals(host, x, y))
                        }
                        branch!(same == (i.a != 0))
                    }
                    Op::Lt => {
                        let (x, y) = (rk!(i.b), rk!(i.c));
                        let (Value::Num(a), Value::Num(b)) = (x, y) else { slow_branch!(i, self.less(host, x, y)) };
                        branch!((a < b) == (i.a != 0))
                    }
                    Op::Le => {
                        let (x, y) = (rk!(i.b), rk!(i.c));
                        let (Value::Num(a), Value::Num(b)) = (x, y) else { slow_branch!(i, self.less_eq(host, x, y)) };
                        branch!((a <= b) == (i.a != 0))
                    }
                    Op::Test => branch!(reg!(i.a).truthy() == (i.c != 0)),
                    Op::TestSet => {
                        let v = reg!(i.b);
                        let hit = v.truthy() == (i.c != 0);
                        if hit {
                            reg!(i.a) = v;
                        }
                        branch!(hit)
                    }
                    Op::Call => {
                        save!();
                        let (f, slot) = (reg!(i.a), base + i.a as usize);
                        let n = if i.b == 0 { self.st.top - slot - 1 } else { i.b as usize - 1 };
                        let want = i32::from(i.c) - 1;
                        if let Value::Func(f) = f {
                            self.push_frame(f, slot, n, want, false)?;
                            self.tick(host, 8)?;
                        } else if self.call_slow(host, slot, n, want, u16::from(i.a))? {
                            return Ok(Exit::Yield);
                        }
                        continue 'frame;
                    }
                    Op::TailCall => {
                        save!();
                        let (f, slot) = (reg!(i.a), base + i.a as usize);
                        let n = if i.b == 0 { self.st.top - slot - 1 } else { i.b as usize - 1 };
                        if let Value::Func(f) = f {
                            self.close_upvals(base);
                            let old = self.st.frames[fi];
                            let to = old.slot as usize;
                            self.st.stack.copy_within(slot..=slot + n, to);
                            self.st.frames.pop();
                            self.push_frame(f, to, n, old.want, old.fresh)?;
                            self.st.frames[fi].tails = old.tails.saturating_add(1);
                            self.tick(host, 8)?;
                        } else if self.call_slow(host, slot, n, -1, u16::from(i.a))? {
                            return Ok(Exit::Yield);
                        }
                        continue 'frame;
                    }
                    Op::Return => {
                        let from = base + i.a as usize;
                        let n = if i.b == 0 { self.st.top - from } else { i.b as usize - 1 };
                        if !self.st.open.is_empty() {
                            self.close_upvals(base);
                        }
                        let Some(f) = self.st.frames.pop() else { return Ok(Exit::Done) };
                        let slot = f.slot as usize;
                        if f.want == 1 {
                            self.st.stack[slot] = if n > 0 { self.st.stack[from] } else { Value::Nil };
                        } else if f.want < 0 {
                            self.st.stack.copy_within(from..from + n, slot);
                            self.st.top = slot + n;
                        } else {
                            for j in 0..f.want as usize {
                                self.st.stack[slot + j] = if j < n { self.st.stack[from + j] } else { Value::Nil };
                            }
                        }
                        if f.fresh {
                            return Ok(Exit::Done);
                        }
                        continue 'frame;
                    }
                    Op::ForPrep => {
                        let v = [reg!(i.a), reg!(i.a + 1), reg!(i.a + 2)];
                        if let [Value::Num(from), Value::Num(_), Value::Num(step)] = v {
                            reg!(i.a) = Value::Num(from - step);
                            pc = (pc as i64 + i64::from(i.x())) as usize;
                            continue;
                        }
                        save!();
                        for (j, what) in ["initial value", "limit", "step"].iter().enumerate() {
                            match self.to_number(v[j]) {
                                Some(n) => self.st.stack[base + i.a as usize + j] = Value::Num(n),
                                None => return Err(self.fault(format!("'for' {what} must be a number"))),
                            }
                        }
                        // All three are numbers now: run the instruction again.
                        self.st.frames[fi].pc -= 1;
                        continue 'frame;
                    }
                    Op::ForLoop => {
                        if let (Value::Num(at), Value::Num(end), Value::Num(step)) =
                            (reg!(i.a), reg!(i.a + 1), reg!(i.a + 2))
                        {
                            let at = at + step;
                            if if step > 0.0 { at <= end } else { end <= at } {
                                reg!(i.a) = Value::Num(at);
                                reg!(i.a + 3) = Value::Num(at);
                                let off = i.x();
                                pc = (pc as i64 + i64::from(off)) as usize;
                                self.budget.set(self.budget.get() + i64::from(off));
                                if self.budget.get() < 0 {
                                    save!();
                                    self.tick(host, 0)?;
                                    continue 'frame;
                                }
                            }
                        }
                    }
                    Op::TForLoop => {
                        if let (Value::Native(f), Value::Table(t)) = (reg!(i.a), reg!(i.a + 1)) {
                            let (t, at) = (&tabs[t.0 as usize], reg!(i.a + 2));
                            let step = if f.0 == self.next_fn {
                                t.next_at(at).ok().map(|(skipped, entry)| {
                                    self.budget.set(self.budget.get() - (skipped >> 3) as i64);
                                    entry
                                })
                            } else if let (true, Value::Num(n)) = (f.0 == self.ipairs_fn, at) {
                                let k = Value::Num(n + 1.0);
                                Some(Some((k, t.get(k))).filter(|e| !e.1.is_nil()))
                            } else {
                                None
                            };
                            if let Some(entry) = step {
                                if let Some((k, v)) = entry {
                                    reg!(i.a + 2) = k;
                                    reg!(i.a + 3) = k;
                                    if i.c >= 2 {
                                        reg!(i.a + 4) = v;
                                        for j in 2..i.c {
                                            reg!(u16::from(i.a) + 3 + j) = Value::Nil;
                                        }
                                    }
                                } else {
                                    pc += 1;
                                }
                                continue;
                            }
                        }
                        save!();
                        let at = base + i.a as usize;
                        let f = self.st.stack[at];
                        if let Value::Native(f) = f {
                            self.st.stack.copy_within(at..at + 3, at + 3);
                            self.run_native(host, f, at + 3, 2, true)?;
                        } else {
                            if !matches!(f, Value::Func(_)) && self.metamethod(f, Tm::Call).is_nil() {
                                return Err(self.type_error("call", f, None));
                            }
                            self.call_range(host, f, at + 1, 2)?;
                        }
                        self.place_ret(at + 3, i32::from(i.c))?;
                        let first = self.st.stack[at + 3];
                        if first.is_nil() {
                            self.st.frames[fi].pc += 1;
                        } else {
                            self.st.stack[at + 2] = first;
                        }
                        self.maybe_gc(0)?;
                        continue 'frame;
                    }
                    Op::SetList => {
                        save!();
                        self.set_list(i, base)?;
                        continue 'frame;
                    }
                    Op::Close => {
                        save!();
                        self.close_upvals(base + i.a as usize);
                        continue 'frame;
                    }
                    Op::Closure => {
                        save!();
                        let v = self.make_closure(func, i.x() as usize, base);
                        self.st.stack[base + i.a as usize] = v;
                        self.maybe_gc(0)?;
                        continue 'frame;
                    }
                    Op::Vararg => {
                        save!();
                        let have = varargs as usize;
                        let n = if i.b == 0 { have } else { i.b as usize - 1 };
                        let to = base + i.a as usize;
                        self.ensure_stack(to + n)?;
                        for j in 0..n {
                            self.st.stack[to + j] = if j < have { self.st.stack[base - have + j] } else { Value::Nil };
                        }
                        if i.b == 0 {
                            self.st.top = to + n;
                        }
                        continue 'frame;
                    }
                }
            }
        }
    }
}
