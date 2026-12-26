//! Values and the heap that owns every collectable object.
//!
//! References are plain indices into arenas. A stale one can only reach another object of the same
//! kind, never freed memory, and every access is bounds checked.

pub(crate) const NONE: u32 = u32::MAX;
/// Set in a string reference whose text is not interned, so equality must compare the bytes.
const LONG: u32 = 1 << 31;
const SHORT_MAX: usize = 40;

/// A Lua string. Only valid for the [`crate::Vm`] that made it.
#[derive(Clone, Copy, Debug)]
pub struct StrRef {
    pub(crate) idx: u32,
    pub(crate) hash: u32,
}

impl StrRef {
    #[inline(always)]
    pub(crate) fn is_long(self) -> bool {
        self.idx & LONG != 0
    }
}

macro_rules! refs { ($($(#[$m:meta])* $n:ident),*) => { $($(#[$m])* #[derive(Clone, Copy, Debug, PartialEq, Eq)]
    pub struct $n(pub(crate) u32);)* } }
refs!(
    /// A Lua table.
    TabRef,
    /// A function written in Lua.
    FuncRef,
    /// A function written in Rust.
    NatRef,
    /// A coroutine.
    CoRef
);

/// Any Lua value. `Null` is the light userdata that `cjson.null` is.
#[derive(Clone, Copy, Debug, Default)]
pub enum Value {
    #[default]
    Nil,
    Bool(bool),
    Num(f64),
    Str(StrRef),
    Table(TabRef),
    Func(FuncRef),
    Native(NatRef),
    Thread(CoRef),
    Null,
}

impl Value {
    #[inline(always)]
    pub fn is_nil(self) -> bool {
        matches!(self, Value::Nil)
    }
    #[inline(always)]
    pub fn truthy(self) -> bool {
        !matches!(self, Value::Nil | Value::Bool(false))
    }
    pub fn type_name(self) -> &'static str {
        match self {
            Value::Nil => "nil",
            Value::Bool(_) => "boolean",
            Value::Num(_) => "number",
            Value::Str(_) => "string",
            Value::Table(_) => "table",
            Value::Func(_) | Value::Native(_) => "function",
            Value::Thread(_) => "thread",
            Value::Null => "userdata",
        }
    }
    /// Identity, which is full equality for everything except strings that are not interned.
    #[inline(always)]
    pub(crate) fn same(self, o: Value) -> bool {
        match (self, o) {
            (Value::Num(a), Value::Num(b)) => a == b,
            (Value::Str(a), Value::Str(b)) => a.idx == b.idx,
            (Value::Nil, Value::Nil) | (Value::Null, Value::Null) => true,
            (Value::Bool(a), Value::Bool(b)) => a == b,
            (Value::Table(a), Value::Table(b)) => a == b,
            (Value::Func(a), Value::Func(b)) => a == b,
            (Value::Native(a), Value::Native(b)) => a == b,
            (Value::Thread(a), Value::Thread(b)) => a == b,
            _ => false,
        }
    }
}

/// Slots with a free list. `state` is 0 for free, 1 for allocated and 2 for marked by the collector.
pub(crate) struct Arena<T> {
    pub items: Vec<T>,
    state: Vec<u8>,
    free: Vec<u32>,
}

impl<T: Default> Arena<T> {
    fn new() -> Self {
        Arena { items: Vec::new(), state: Vec::new(), free: Vec::new() }
    }
    #[inline]
    pub fn alloc(&mut self, v: T) -> u32 {
        if let Some(i) = self.free.pop() {
            self.items[i as usize] = v;
            self.state[i as usize] = 1;
            return i;
        }
        self.items.push(v);
        self.state.push(1);
        (self.items.len() - 1) as u32
    }
    fn mark(&mut self, i: u32) -> bool {
        let s = &mut self.state[i as usize];
        let new = *s == 1;
        if new {
            *s = 2;
        }
        new
    }
    fn dead(&self, i: u32) -> bool {
        self.state[i as usize] != 2
    }
    fn sweep(&mut self, size: impl Fn(&T) -> usize) -> usize {
        let mut live = 0;
        for i in 0..self.items.len() {
            match self.state[i] {
                1 => {
                    self.items[i] = T::default();
                    self.state[i] = 0;
                    self.free.push(i as u32);
                }
                2 => {
                    self.state[i] = 1;
                    live += size(&self.items[i]);
                }
                _ => {}
            }
        }
        live
    }
}

#[derive(Default)]
pub(crate) struct StrObj {
    data: Box<[u8]>,
    next: u32,
    hash: u32,
    interned: bool,
}

#[derive(Clone, Copy)]
struct Node {
    key: Value,
    val: Value,
    next: u32,
}

const FREE_NODE: Node = Node { key: Value::Nil, val: Value::Nil, next: NONE };

/// Same layout and growth rules as `ltable.c`, so `#` on tables with holes and the order of `pairs`
/// match what scripts see on Redis.
pub(crate) struct Table {
    pub arr: Vec<Value>,
    nodes: Vec<Node>,
    last_free: u32,
    pub meta: u32,
    pub readonly: bool,
    /// Has a metatable or is read-only: every fast path steps aside.
    pub special: bool,
}

impl Default for Table {
    fn default() -> Self {
        Table { arr: Vec::new(), nodes: Vec::new(), last_free: 0, meta: NONE, readonly: false, special: false }
    }
}

fn ceil_log2(x: usize) -> usize {
    x.next_power_of_two().trailing_zeros() as usize
}

/// The positive integer a key stands for, if it could live in an array part.
#[inline(always)]
fn array_index(k: Value) -> Option<usize> {
    if let Value::Num(n) = k {
        let i = n as u32;
        if f64::from(i) == n && i > 0 && i <= 1 << 26 {
            return Some(i as usize);
        }
    }
    None
}

impl Table {
    fn bytes(&self) -> usize {
        96 + self.arr.capacity() * 16 + self.nodes.capacity() * 40
    }
    #[inline(always)]
    fn main_pos(&self, k: Value) -> usize {
        let size = self.nodes.len();
        let modulo = |h: u32| h as usize % ((size - 1) | 1);
        match k {
            Value::Str(s) => s.hash as usize & (size - 1),
            Value::Num(0.0) => 0,
            Value::Num(n) => {
                let b = n.to_bits();
                modulo((b as u32).wrapping_add((b >> 32) as u32))
            }
            Value::Bool(b) => usize::from(b) & (size - 1),
            Value::Table(TabRef(i)) | Value::Func(FuncRef(i)) | Value::Native(NatRef(i)) | Value::Thread(CoRef(i)) => {
                modulo(i.wrapping_mul(0x9E37_79B1) >> 4)
            }
            Value::Nil | Value::Null => 0,
        }
    }
    #[inline(always)]
    pub fn find_str(&self, s: StrRef) -> Option<usize> {
        let mask = self.nodes.len().checked_sub(1)?;
        let mut i = s.hash as usize & mask;
        loop {
            let n = &self.nodes[i];
            if let Value::Str(k) = n.key
                && k.idx == s.idx
            {
                return Some(i);
            }
            if n.next == NONE {
                return None;
            }
            i = n.next as usize;
        }
    }
    fn find(&self, k: Value) -> Option<usize> {
        if self.nodes.is_empty() {
            return None;
        }
        let mut i = self.main_pos(k);
        loop {
            let n = &self.nodes[i];
            if n.key.same(k) {
                return Some(i);
            }
            if n.next == NONE {
                return None;
            }
            i = n.next as usize;
        }
    }
    #[inline(always)]
    pub fn node_val(&mut self, i: usize) -> &mut Value {
        &mut self.nodes[i].val
    }
    #[inline(always)]
    pub fn get_str(&self, s: StrRef) -> Value {
        self.find_str(s).map_or(Value::Nil, |i| self.nodes[i].val)
    }
    /// `k` must have gone through [`Heap::key`] when it is a string.
    #[inline(always)]
    pub fn get(&self, k: Value) -> Value {
        match k {
            Value::Str(s) => self.get_str(s),
            Value::Nil => Value::Nil,
            _ => {
                if let Some(i) = array_index(k)
                    && i <= self.arr.len()
                {
                    return self.arr[i - 1];
                }
                self.find(k).map_or(Value::Nil, |i| self.nodes[i].val)
            }
        }
    }
    /// The slot of an existing key.
    #[inline(always)]
    pub fn slot(&mut self, k: Value) -> Option<&mut Value> {
        if let Some(i) = array_index(k)
            && i <= self.arr.len()
        {
            return Some(&mut self.arr[i - 1]);
        }
        let i = if let Value::Str(s) = k { self.find_str(s) } else { self.find(k) }?;
        Some(&mut self.nodes[i].val)
    }
    fn set(&mut self, k: Value, v: Value) {
        if let Some(s) = self.slot(k) {
            *s = v;
        } else {
            self.insert(k, v);
        }
    }
    fn insert(&mut self, k: Value, v: Value) {
        if self.nodes.is_empty() {
            self.rehash(k);
            return self.set(k, v);
        }
        let mut mp = self.main_pos(k);
        if !self.nodes[mp].val.is_nil() {
            let Some(free) = self.free_pos() else {
                self.rehash(k);
                return self.set(k, v);
            };
            let mut other = self.main_pos(self.nodes[mp].key);
            if other != mp {
                // The node here is a guest of another chain: move it out, take its place.
                while self.nodes[other].next != mp as u32 {
                    other = self.nodes[other].next as usize;
                }
                self.nodes[other].next = free as u32;
                self.nodes[free] = self.nodes[mp];
                self.nodes[mp] = FREE_NODE;
            } else {
                self.nodes[free].next = self.nodes[mp].next;
                self.nodes[mp].next = free as u32;
                mp = free;
            }
        }
        self.nodes[mp].key = k;
        self.nodes[mp].val = v;
    }
    fn free_pos(&mut self) -> Option<usize> {
        while self.last_free > 0 {
            self.last_free -= 1;
            if self.nodes[self.last_free as usize].key.is_nil() {
                return Some(self.last_free as usize);
            }
        }
        None
    }
    fn rehash(&mut self, extra: Value) {
        let mut nums = [0usize; 32];
        let mut ints = 0;
        let mut total = 1;
        let (mut lo, mut lg) = (0, 0);
        while lo < self.arr.len() {
            let hi = (1usize << lg).min(self.arr.len());
            let c = self.arr[lo..hi].iter().filter(|v| !v.is_nil()).count();
            nums[lg] += c;
            ints += c;
            total += c;
            lo = hi;
            lg += 1;
        }
        let live = self.nodes.iter().filter(|n| !n.val.is_nil()).inspect(|_| total += 1).map(|n| n.key);
        for k in live.chain([extra]) {
            if let Some(i) = array_index(k) {
                nums[ceil_log2(i)] += 1;
                ints += 1;
            }
        }
        let (mut acc, mut in_arr, mut size, mut p) = (0, 0, 0, 1usize);
        for n in nums {
            if p / 2 >= ints {
                break;
            }
            acc += n;
            if n > 0 && acc > p / 2 {
                size = p;
                in_arr = acc;
            }
            if acc == ints {
                break;
            }
            p *= 2;
        }
        self.resize(size, total - in_arr);
    }
    fn set_nodes(&mut self, n: usize) -> Vec<Node> {
        let size = if n == 0 { 0 } else { n.next_power_of_two() };
        self.last_free = size as u32;
        std::mem::replace(&mut self.nodes, vec![FREE_NODE; size])
    }
    pub fn resize(&mut self, na: usize, nh: usize) {
        let tail = if na < self.arr.len() { self.arr.split_off(na) } else { Vec::new() };
        self.arr.reserve_exact(na - self.arr.len());
        self.arr.resize(na, Value::Nil);
        let old = self.set_nodes(nh);
        for (i, v) in tail.into_iter().enumerate().filter(|(_, v)| !v.is_nil()) {
            self.set(Value::Num((na + i + 1) as f64), v);
        }
        for n in old.iter().rev().filter(|n| !n.val.is_nil()) {
            self.set(n.key, n.val);
        }
    }
    pub fn nodes_len(&self) -> usize {
        self.nodes.len()
    }
    pub fn len(&self) -> usize {
        let n = self.arr.len();
        if n > 0 && self.arr[n - 1].is_nil() {
            let (mut i, mut j) = (0, n);
            while j - i > 1 {
                let m = (i + j) / 2;
                if self.arr[m - 1].is_nil() { j = m } else { i = m }
            }
            return i;
        }
        if self.nodes.is_empty() {
            return n;
        }
        let has = |i: usize| !self.get(Value::Num(i as f64)).is_nil();
        let (mut i, mut j) = (n, n + 1);
        while has(j) {
            i = j;
            j *= 2;
        }
        while j - i > 1 {
            let m = (i + j) / 2;
            if has(m) { i = m } else { j = m }
        }
        i
    }
    /// The entry after `k`, or `Err` when `k` is not a key of this table.
    pub fn next(&self, k: Value) -> Result<Option<(Value, Value)>, ()> {
        let mut i = match k {
            Value::Nil => 0,
            _ => match array_index(k).filter(|i| *i <= self.arr.len()) {
                Some(i) => i,
                None => self.find(k).ok_or(())? + self.arr.len() + 1,
            },
        };
        while i < self.arr.len() {
            if !self.arr[i].is_nil() {
                return Ok(Some((Value::Num((i + 1) as f64), self.arr[i])));
            }
            i += 1;
        }
        let rest = &self.nodes[i - self.arr.len()..];
        Ok(rest.iter().find(|n| !n.val.is_nil()).map(|n| (n.key, n.val)))
    }
}

pub(crate) struct Closure {
    pub proto: u32,
    pub env: TabRef,
    pub upvals: Box<[u32]>,
}
impl Default for Closure {
    fn default() -> Self {
        Closure { proto: 0, env: TabRef(0), upvals: Box::default() }
    }
}

#[derive(Clone, Copy)]
pub(crate) enum Upval {
    Open { co: u32, idx: u32 },
    Closed(Value),
}
impl Default for Upval {
    fn default() -> Self {
        Upval::Closed(Value::Nil)
    }
}

pub(crate) struct Heap {
    pub strs: Arena<StrObj>,
    buckets: Vec<u32>,
    interned: usize,
    pub tabs: Arena<Table>,
    pub funcs: Arena<Closure>,
    pub nats: Arena<crate::vm::Native>,
    pub upvals: Arena<Upval>,
    pub cos: Arena<crate::vm::Coroutine>,
    pub protos: Arena<crate::compile::Proto>,
    pub bytes: usize,
    pub gc_at: usize,
    pub limit: usize,
    gray: Vec<Value>,
    weak: Vec<(u32, bool, bool)>,
    mode_key: Option<StrRef>,
}

pub(crate) fn lua_hash(s: &[u8]) -> u32 {
    let step = (s.len() >> 5) + 1;
    let (mut h, mut l) = (s.len() as u32, s.len());
    while l >= step {
        h ^= (h << 5).wrapping_add(h >> 2).wrapping_add(u32::from(s[l - 1]));
        l -= step;
    }
    h
}

const GC_MIN: usize = 1 << 20;

impl Heap {
    pub fn new(limit: usize) -> Heap {
        let mut h = Heap {
            strs: Arena::new(),
            buckets: vec![NONE; 1024],
            interned: 0,
            tabs: Arena::new(),
            funcs: Arena::new(),
            nats: Arena::new(),
            upvals: Arena::new(),
            cos: Arena::new(),
            protos: Arena::new(),
            bytes: 0,
            gc_at: 0,
            limit,
            gray: Vec::new(),
            weak: Vec::new(),
            mode_key: None,
        };
        h.schedule_gc();
        h.mode_key = Some(h.str(b"__mode"));
        h
    }
    /// Next collection at twice the live size, but always before the memory limit is reached.
    fn schedule_gc(&mut self) {
        let room = self.limit.saturating_sub(self.bytes) / 2;
        self.gc_at = self.bytes + room.min(self.bytes.max(GC_MIN));
    }
    #[inline(always)]
    pub fn text(&self, s: StrRef) -> &[u8] {
        &self.strs.items[(s.idx & !LONG) as usize].data
    }
    fn lookup(&self, b: &[u8], hash: u32) -> Option<StrRef> {
        let mut i = self.buckets[hash as usize & (self.buckets.len() - 1)];
        while i != NONE {
            let o = &self.strs.items[i as usize];
            if o.hash == hash && *o.data == *b {
                return Some(StrRef { idx: i, hash });
            }
            i = o.next;
        }
        None
    }
    fn link(&mut self, i: u32) {
        let mask = self.buckets.len() - 1;
        let o = &mut self.strs.items[i as usize];
        o.interned = true;
        o.next = std::mem::replace(&mut self.buckets[o.hash as usize & mask], i);
        self.interned += 1;
        if self.interned > self.buckets.len() {
            let size = self.buckets.len() * 2;
            self.relink(size);
        }
    }
    fn relink(&mut self, size: usize) {
        self.buckets.clear();
        self.buckets.resize(size, NONE);
        self.interned = 0;
        for (i, o) in self.strs.items.iter_mut().enumerate().filter(|(_, o)| o.interned) {
            o.next = std::mem::replace(&mut self.buckets[o.hash as usize & (size - 1)], i as u32);
            self.interned += 1;
        }
    }
    fn add_str(&mut self, data: Box<[u8]>, hash: u32) -> StrRef {
        self.bytes += data.len() + 48;
        let short = data.len() <= SHORT_MAX;
        let idx = self.strs.alloc(StrObj { data, next: NONE, hash, interned: false });
        if short {
            self.link(idx);
            return StrRef { idx, hash };
        }
        StrRef { idx: idx | LONG, hash }
    }
    pub fn str(&mut self, b: &[u8]) -> StrRef {
        let hash = lua_hash(b);
        if b.len() <= SHORT_MAX
            && let Some(s) = self.lookup(b, hash)
        {
            return s;
        }
        self.add_str(b.into(), hash)
    }
    pub fn str_owned(&mut self, b: Vec<u8>) -> StrRef {
        if b.len() <= SHORT_MAX {
            return self.str(&b);
        }
        let hash = lua_hash(&b);
        self.add_str(b.into_boxed_slice(), hash)
    }
    /// Table keys compare by identity, so a long string is interned the first time it is used as one.
    #[inline(always)]
    pub fn key(&mut self, k: Value) -> Value {
        match k {
            Value::Str(s) if s.idx & LONG != 0 => Value::Str(self.intern_long(s)),
            _ => k,
        }
    }
    pub fn intern_long(&mut self, s: StrRef) -> StrRef {
        let idx = s.idx & !LONG;
        if self.strs.items[idx as usize].interned {
            return StrRef { idx, hash: s.hash };
        }
        if let Some(o) = self.lookup(&self.strs.items[idx as usize].data, s.hash) {
            return o;
        }
        self.link(idx);
        StrRef { idx, hash: s.hash }
    }
    #[inline(always)]
    pub fn eq(&self, a: Value, b: Value) -> bool {
        if let (Value::Str(x), Value::Str(y)) = (a, b) {
            return x.idx == y.idx || (x.idx | y.idx) & LONG != 0 && x.hash == y.hash && self.text(x) == self.text(y);
        }
        a.same(b)
    }
    pub fn new_table(&mut self, na: usize, nh: usize) -> TabRef {
        let mut t = Table::default();
        if na + nh > 0 {
            t.resize(na, nh);
        }
        self.bytes += t.bytes();
        TabRef(self.tabs.alloc(t))
    }
    #[inline(always)]
    pub fn tab(&self, t: TabRef) -> &Table {
        &self.tabs.items[t.0 as usize]
    }
    #[inline(always)]
    pub fn tab_mut(&mut self, t: TabRef) -> &mut Table {
        &mut self.tabs.items[t.0 as usize]
    }
    pub fn get(&mut self, t: TabRef, k: Value) -> Value {
        let k = self.key(k);
        self.tab(t).get(k)
    }
    /// Raw write. The key must be neither nil nor NaN.
    pub fn set(&mut self, t: TabRef, k: Value, v: Value) {
        let k = self.key(k);
        let t = &mut self.tabs.items[t.0 as usize];
        if let Some(s) = t.slot(k) {
            *s = v;
            return;
        }
        let before = t.bytes();
        t.insert(k, v);
        self.bytes = (self.bytes + t.bytes()).saturating_sub(before);
    }
    pub fn set_name(&mut self, t: TabRef, name: &str, v: Value) {
        let k = Value::Str(self.str(name.as_bytes()));
        self.set(t, k, v);
    }
    pub fn mark(&mut self, v: Value) {
        let new = match v {
            Value::Str(s) => {
                self.strs.mark(s.idx & !LONG);
                false
            }
            Value::Table(t) => self.tabs.mark(t.0),
            Value::Func(f) => self.funcs.mark(f.0),
            Value::Native(n) => self.nats.mark(n.0),
            Value::Thread(c) => self.cos.mark(c.0),
            _ => false,
        };
        if new {
            self.gray.push(v);
        }
    }
    pub fn mark_proto(&mut self, p: u32) {
        if self.protos.mark(p) {
            let pr = std::mem::take(&mut self.protos.items[p as usize]);
            pr.consts.iter().for_each(|k| self.mark(*k));
            pr.names().for_each(|s| self.mark(Value::Str(s)));
            pr.protos.iter().for_each(|c| self.mark_proto(*c));
            self.protos.items[p as usize] = pr;
        }
    }
    fn mark_table(&mut self, i: u32) {
        let t = std::mem::take(&mut self.tabs.items[i as usize]);
        let (mut wk, mut wv) = (false, false);
        if t.meta != NONE {
            self.mark(Value::Table(TabRef(t.meta)));
            // The metatable may be the table itself, which is taken out right now.
            let meta = if t.meta == i { &t } else { &self.tabs.items[t.meta as usize] };
            if let Some(Value::Str(m)) = self.mode_key.map(|k| meta.get_str(k)) {
                wk = self.text(m).contains(&b'k');
                wv = self.text(m).contains(&b'v');
            }
        }
        if wk || wv {
            self.weak.push((i, wk, wv));
        }
        if !wv {
            t.arr.iter().for_each(|v| self.mark(*v));
        }
        for n in t.nodes.iter().filter(|n| !n.key.is_nil()) {
            // A key without a value stays valid for `next`; strings are values and never weak.
            if !wk || matches!(n.key, Value::Str(_)) {
                self.mark(n.key);
            }
            if !wv || matches!(n.val, Value::Str(_)) {
                self.mark(n.val);
            }
        }
        self.tabs.items[i as usize] = t;
    }
    /// Marks everything reachable from the marked roots, then frees the rest.
    pub fn collect(&mut self, extra_bytes: usize) {
        if let Some(k) = self.mode_key {
            self.mark(Value::Str(k));
        }
        while let Some(v) = self.gray.pop() {
            match v {
                Value::Table(t) => self.mark_table(t.0),
                Value::Func(f) => {
                    let c = std::mem::take(&mut self.funcs.items[f.0 as usize]);
                    self.mark(Value::Table(c.env));
                    self.mark_proto(c.proto);
                    for u in &c.upvals {
                        if self.upvals.mark(*u)
                            && let Upval::Closed(v) = self.upvals.items[*u as usize]
                        {
                            self.mark(v);
                        }
                    }
                    self.funcs.items[f.0 as usize] = c;
                }
                Value::Native(n) => {
                    let ups = std::mem::take(&mut self.nats.items[n.0 as usize].upvals);
                    ups.iter().for_each(|v| self.mark(*v));
                    self.nats.items[n.0 as usize].upvals = ups;
                }
                Value::Thread(c) => {
                    let mut co = std::mem::take(&mut self.cos.items[c.0 as usize]);
                    co.mark(self);
                    self.cos.items[c.0 as usize] = co;
                }
                _ => {}
            }
        }
        for (i, wk, wv) in std::mem::take(&mut self.weak) {
            let mut t = std::mem::take(&mut self.tabs.items[i as usize]);
            let gone = |v: Value| match v {
                Value::Table(r) => self.tabs.dead(r.0),
                Value::Func(r) => self.funcs.dead(r.0),
                Value::Native(r) => self.nats.dead(r.0),
                Value::Thread(r) => self.cos.dead(r.0),
                _ => false,
            };
            if wv {
                t.arr.iter_mut().filter(|v| gone(**v)).for_each(|v| *v = Value::Nil);
            }
            for n in &mut t.nodes {
                if wk && gone(n.key) || wv && gone(n.val) {
                    // `Null` keeps the slot used, so chains through it stay intact.
                    n.val = Value::Nil;
                    n.key = Value::Null;
                }
            }
            self.tabs.items[i as usize] = t;
        }
        let mut live = extra_bytes + self.strs.sweep(|s| s.data.len() + 48);
        live += self.tabs.sweep(Table::bytes);
        live += self.funcs.sweep(|c| 40 + c.upvals.len() * 4);
        live += self.nats.sweep(|n| 40 + n.upvals.len() * 16);
        live += self.upvals.sweep(|_| 24);
        live += self.cos.sweep(crate::vm::Coroutine::bytes);
        live += self.protos.sweep(crate::compile::Proto::bytes);
        let size = self.buckets.len();
        self.relink(size);
        self.bytes = live;
        self.schedule_gc();
    }
}
