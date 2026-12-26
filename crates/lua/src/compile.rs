//! One pass compiler to register code, after `lparser.c` and `lcode.c`: same register use, same
//! evaluation order, same limits and same error texts.

use crate::lex::{Kw, Lexeme, Lexer, Tok, chunk_id, tok_text};
use crate::value::{Heap, StrRef, Value};
use std::collections::HashMap;

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
#[rustfmt::skip]
pub(crate) enum Op {
    Move, LoadK, LoadBool, LoadNil, GetUpval, GetGlobal, GetTable, GetField, SetGlobal, SetUpval, SetTable, SetField,
    NewTable, Method, Add, Sub, Mul, Div, Mod, Pow, Unm, Not, Len, Concat, Jmp, Eq, Lt, Le, Test, TestSet, Call,
    TailCall, Return, ForLoop, ForPrep, TForLoop, SetList, Close, Closure, Vararg,
}

/// Operands from this value on name a constant, below it a register.
pub(crate) const K: u16 = 256;

#[derive(Clone, Copy, Debug)]
pub(crate) struct Ins {
    pub op: Op,
    pub a: u8,
    pub b: u16,
    pub c: u16,
}

impl Ins {
    fn new(op: Op, a: u32, b: u32, c: u32) -> Ins {
        Ins { op, a: a as u8, b: b as u16, c: c as u16 }
    }
    fn wide(op: Op, a: u32, x: i32) -> Ins {
        Ins::new(op, a, x as u32 & 0xFFFF, x as u32 >> 16)
    }
    /// The 32 bit operand that jumps and constant loads keep in `b` and `c`.
    #[inline(always)]
    pub fn x(self) -> i32 {
        (u32::from(self.b) | u32::from(self.c) << 16) as i32
    }
}

#[derive(Default)]
pub(crate) struct Proto {
    pub code: Vec<Ins>,
    pub consts: Vec<Value>,
    pub protos: Vec<u32>,
    pub lines: Vec<u32>,
    pub locals: Vec<(StrRef, u32, u32)>,
    /// For each upvalue: its name, whether it is a local of the enclosing function, and its index there.
    pub upvals: Vec<(StrRef, bool, u8)>,
    pub chunk: std::sync::Arc<[u8]>,
    pub params: u8,
    pub vararg: bool,
    pub stack: u8,
}

impl Proto {
    pub fn bytes(&self) -> usize {
        200 + self.code.len() * 10 + self.consts.len() * 16 + self.locals.len() * 16 + self.upvals.len() * 12
    }
    pub fn names(&self) -> impl Iterator<Item = StrRef> {
        self.locals.iter().map(|l| l.0).chain(self.upvals.iter().map(|u| u.0))
    }
}

const NO_JUMP: i32 = -1;
const MAX_LEVELS: u32 = 200;

#[derive(Clone, Copy, PartialEq)]
enum E {
    Void,
    Nil,
    True,
    False,
    K(u32),
    Num(f64),
    Local(u32),
    Upval(u32),
    Global(u32),
    Index(u32, u32),
    Jmp(i32),
    Reloc(i32),
    Reg(u32),
    Call(i32),
    Vararg(i32),
}

#[derive(Clone, Copy)]
struct Exp {
    k: E,
    t: i32,
    f: i32,
}

fn exp(k: E) -> Exp {
    Exp { k, t: NO_JUMP, f: NO_JUMP }
}

struct Block {
    breaks: i32,
    actives: usize,
    upval: bool,
    is_loop: bool,
}

struct Func {
    p: Proto,
    kmap: HashMap<(u8, u64), u32>,
    active: Vec<usize>,
    blocks: Vec<Block>,
    free: u32,
    jpc: i32,
    last_target: i32,
    line: u32,
    defined: u32,
    too_complex: bool,
}

impl Func {
    fn pc(&self) -> i32 {
        self.p.code.len() as i32
    }
    fn emit(&mut self, i: Ins) -> i32 {
        let (list, here) = (std::mem::replace(&mut self.jpc, NO_JUMP), self.pc());
        self.patch_aux(list, here, None, here);
        self.p.code.push(i);
        self.p.lines.push(self.line);
        here
    }
    fn op(&mut self, op: Op, a: u32, b: u32, c: u32) -> i32 {
        self.emit(Ins::new(op, a, b, c))
    }
    fn load_nil(&mut self, from: u32, n: u32) {
        if self.pc() > self.last_target
            && let Some(p) = self.p.code.last_mut().filter(|p| p.op == Op::LoadNil)
            && u32::from(p.a) <= from
            && from <= u32::from(p.b) + 1
        {
            p.b = p.b.max((from + n - 1) as u16);
            return;
        }
        self.op(Op::LoadNil, from, from + n - 1, 0);
    }
    fn jump(&mut self) -> i32 {
        let jpc = std::mem::replace(&mut self.jpc, NO_JUMP);
        let mut j = self.emit(Ins::wide(Op::Jmp, 0, NO_JUMP));
        self.concat(&mut j, jpc);
        j
    }
    fn cond_jump(&mut self, op: Op, a: u32, b: u32, c: u32) -> i32 {
        self.op(op, a, b, c);
        self.jump()
    }
    fn label(&mut self) -> i32 {
        self.last_target = self.pc();
        self.pc()
    }
    fn dest(&self, pc: i32) -> i32 {
        let off = self.p.code[pc as usize].x();
        if off == NO_JUMP { NO_JUMP } else { pc + 1 + off }
    }
    fn fix(&mut self, pc: i32, dest: i32) {
        let i = &mut self.p.code[pc as usize];
        *i = Ins::wide(i.op, u32::from(i.a), dest - (pc + 1));
    }
    fn concat(&mut self, l1: &mut i32, l2: i32) {
        if l2 == NO_JUMP {
            return;
        }
        if *l1 == NO_JUMP {
            *l1 = l2;
            return;
        }
        // Goes only as far as the shorter list, or a long chain of `elseif` takes quadratic time.
        let (mut a, mut b) = (*l1, l2);
        loop {
            let (next_a, next_b) = (self.dest(a), self.dest(b));
            if next_a == NO_JUMP {
                return self.fix(a, l2);
            }
            if next_b == NO_JUMP {
                self.fix(b, *l1);
                *l1 = l2;
                return;
            }
            (a, b) = (next_a, next_b);
        }
    }
    /// The instruction that controls a jump: the test before it, if there is one.
    fn control(&mut self, pc: i32) -> &mut Ins {
        let at = pc as usize;
        let tested = at >= 1
            && matches!(self.p.code[at - 1].op, Op::Eq | Op::Lt | Op::Le | Op::Test | Op::TestSet | Op::TForLoop);
        &mut self.p.code[if tested { at - 1 } else { at }]
    }
    fn need_value(&mut self, mut list: i32) -> bool {
        while list != NO_JUMP {
            if self.control(list).op != Op::TestSet {
                return true;
            }
            list = self.dest(list);
        }
        false
    }
    fn patch_test(&mut self, node: i32, reg: Option<u32>) -> bool {
        let i = self.control(node);
        if i.op != Op::TestSet {
            return false;
        }
        match reg {
            Some(r) if r != u32::from(i.b) => i.a = r as u8,
            _ => *i = Ins::new(Op::Test, u32::from(i.b), 0, u32::from(i.c)),
        }
        true
    }
    fn patch_aux(&mut self, mut list: i32, vtarget: i32, reg: Option<u32>, dtarget: i32) {
        while list != NO_JUMP {
            let next = self.dest(list);
            let value = self.patch_test(list, reg);
            self.fix(list, if value { vtarget } else { dtarget });
            list = next;
        }
    }
    fn patch(&mut self, list: i32, target: i32) {
        if target == self.pc() { self.patch_here(list) } else { self.patch_aux(list, target, None, target) }
    }
    fn patch_here(&mut self, list: i32) {
        self.label();
        let mut j = self.jpc;
        self.concat(&mut j, list);
        self.jpc = j;
    }
    fn reserve(&mut self, n: u32) {
        let top = self.free + n;
        if top >= 250 {
            // Reported at the end of the statement; registers wrap harmlessly until then.
            self.too_complex = true;
            self.free = self.active.len() as u32;
            return;
        }
        self.p.stack = self.p.stack.max(top as u8);
        self.free = top;
    }
    fn free_reg(&mut self, r: u32) {
        if r < u32::from(K) && r >= self.active.len() as u32 && self.free > 0 {
            self.free -= 1;
        }
    }
    fn free_exp(&mut self, e: &Exp) {
        if let E::Reg(r) = e.k {
            self.free_reg(r);
        }
    }
    fn konst(&mut self, key: (u8, u64), v: Value) -> u32 {
        let k = &mut self.p.consts;
        *self.kmap.entry(key).or_insert_with(|| {
            k.push(v);
            (k.len() - 1) as u32
        })
    }
    fn str_k(&mut self, s: StrRef) -> u32 {
        self.konst((0, u64::from(s.idx)), Value::Str(s))
    }
    fn set_returns(&mut self, e: &mut Exp, n: i32) {
        match e.k {
            E::Call(pc) => self.p.code[pc as usize].c = (n + 1) as u16,
            E::Vararg(pc) => {
                self.p.code[pc as usize].b = (n + 1) as u16;
                self.p.code[pc as usize].a = self.free as u8;
                self.reserve(1);
            }
            _ => {}
        }
    }
    fn set_one(&mut self, e: &mut Exp) {
        match e.k {
            E::Call(pc) => e.k = E::Reg(u32::from(self.p.code[pc as usize].a)),
            E::Vararg(pc) => {
                self.p.code[pc as usize].b = 2;
                e.k = E::Reloc(pc);
            }
            _ => {}
        }
    }
    fn discharge_vars(&mut self, e: &mut Exp) {
        match e.k {
            E::Local(r) => e.k = E::Reg(r),
            E::Upval(i) => e.k = E::Reloc(self.op(Op::GetUpval, 0, i, 0)),
            E::Global(k) => e.k = E::Reloc(self.emit(Ins::wide(Op::GetGlobal, 0, k as i32))),
            E::Index(t, k) => {
                self.free_reg(k);
                self.free_reg(t);
                let (op, k) = self.field_op(k, Op::GetField, Op::GetTable);
                e.k = E::Reloc(self.op(op, 0, t, k));
            }
            _ => self.set_one(e),
        }
    }
    fn field_op(&self, k: u32, field: Op, table: Op) -> (Op, u32) {
        let c = k.wrapping_sub(u32::from(K));
        if matches!(self.p.consts.get(c as usize), Some(Value::Str(_))) { (field, c) } else { (table, k) }
    }
    fn put_reg(&mut self, e: &mut Exp, r: u32) {
        self.discharge_vars(e);
        match e.k {
            E::Nil => self.load_nil(r, 1),
            E::True | E::False => {
                self.op(Op::LoadBool, r, u32::from(e.k == E::True), 0);
            }
            E::K(k) => {
                self.emit(Ins::wide(Op::LoadK, r, k as i32));
            }
            E::Num(n) => {
                let k = self.konst(num_key(n), Value::Num(n));
                self.emit(Ins::wide(Op::LoadK, r, k as i32));
            }
            E::Reloc(pc) => self.p.code[pc as usize].a = r as u8,
            E::Reg(s) if s != r => {
                self.op(Op::Move, r, s, 0);
            }
            E::Reg(_) => {}
            _ => return,
        }
        e.k = E::Reg(r);
    }
    fn exp_to_reg(&mut self, e: &mut Exp, r: u32) {
        self.put_reg(e, r);
        if let E::Jmp(pc) = e.k {
            let mut t = e.t;
            self.concat(&mut t, pc);
            e.t = t;
        }
        if e.t != e.f {
            let (mut pf, mut pt) = (NO_JUMP, NO_JUMP);
            if self.need_value(e.t) || self.need_value(e.f) {
                let fj = if matches!(e.k, E::Jmp(_)) { NO_JUMP } else { self.jump() };
                self.label();
                pf = self.op(Op::LoadBool, r, 0, 1);
                self.label();
                pt = self.op(Op::LoadBool, r, 1, 0);
                self.patch_here(fj);
            }
            let end = self.label();
            self.patch_aux(e.f, end, Some(r), pf);
            self.patch_aux(e.t, end, Some(r), pt);
        }
        *e = exp(E::Reg(r));
    }
    fn next_reg(&mut self, e: &mut Exp) {
        self.discharge_vars(e);
        self.free_exp(e);
        self.reserve(1);
        self.exp_to_reg(e, self.free.saturating_sub(1));
    }
    fn any_reg(&mut self, e: &mut Exp) -> u32 {
        self.discharge_vars(e);
        if let E::Reg(r) = e.k {
            if e.t == e.f {
                return r;
            }
            if r >= self.active.len() as u32 {
                self.exp_to_reg(e, r);
                return r;
            }
        }
        self.next_reg(e);
        if let E::Reg(r) = e.k { r } else { 0 }
    }
    fn settle(&mut self, e: &mut Exp) {
        if e.t != e.f {
            self.any_reg(e);
        } else {
            self.discharge_vars(e)
        }
    }
    fn rk(&mut self, e: &mut Exp) -> u32 {
        self.settle(e);
        if e.t == e.f {
            let k = match e.k {
                E::K(k) => Some(k),
                E::Num(n) => Some(self.konst(num_key(n), Value::Num(n))),
                E::Nil => Some(self.konst((2, 0), Value::Nil)),
                E::True => Some(self.konst((2, 1), Value::Bool(true))),
                E::False => Some(self.konst((2, 2), Value::Bool(false))),
                _ => None,
            };
            if let Some(k) = k.filter(|k| *k < 65535 - u32::from(K)) {
                e.k = E::K(k);
                return k + u32::from(K);
            }
        }
        self.any_reg(e)
    }
    fn store(&mut self, var: &Exp, e: &mut Exp) {
        match var.k {
            E::Local(r) => {
                self.free_exp(e);
                return self.exp_to_reg(e, r);
            }
            E::Upval(i) => {
                let r = self.any_reg(e);
                self.op(Op::SetUpval, r, i, 0);
            }
            E::Global(k) => {
                let r = self.any_reg(e);
                self.emit(Ins::wide(Op::SetGlobal, r, k as i32));
            }
            E::Index(t, k) => {
                let v = self.rk(e);
                let (op, k) = self.field_op(k, Op::SetField, Op::SetTable);
                self.op(op, t, k, v);
            }
            _ => {}
        }
        self.free_exp(e);
    }
    fn method(&mut self, e: &mut Exp, name: StrRef) {
        let r = self.any_reg(e);
        self.free_exp(e);
        let func = self.free;
        self.reserve(2);
        let mut key = exp(E::K(self.str_k(name)));
        let k = self.rk(&mut key);
        self.op(Op::Method, func, r, k);
        self.free_exp(&key);
        e.k = E::Reg(func);
    }
    fn jump_cond(&mut self, e: &mut Exp, cond: bool) -> i32 {
        if let E::Reloc(pc) = e.k {
            let i = self.p.code[pc as usize];
            if i.op == Op::Not {
                self.p.code.pop();
                self.p.lines.pop();
                return self.cond_jump(Op::Test, u32::from(i.b), 0, u32::from(!cond));
            }
        }
        if !matches!(e.k, E::Reg(_)) {
            self.reserve(1);
            self.put_reg(e, self.free.saturating_sub(1));
        }
        self.free_exp(e);
        let E::Reg(r) = e.k else { return NO_JUMP };
        self.cond_jump(Op::TestSet, 255, r, u32::from(cond))
    }
    fn go_if(&mut self, e: &mut Exp, cond: bool) {
        self.discharge_vars(e);
        let pc = match e.k {
            E::K(_) | E::Num(_) | E::True if cond => NO_JUMP,
            E::Nil | E::False if !cond => NO_JUMP,
            E::Jmp(pc) => {
                if cond {
                    let i = self.control(pc);
                    i.a = u8::from(i.a == 0);
                }
                pc
            }
            _ => self.jump_cond(e, !cond),
        };
        let (mut out, here) = if cond { (e.f, e.t) } else { (e.t, e.f) };
        self.concat(&mut out, pc);
        self.patch_here(here);
        (e.t, e.f) = if cond { (NO_JUMP, out) } else { (out, NO_JUMP) };
    }
    fn not(&mut self, e: &mut Exp) {
        self.discharge_vars(e);
        match e.k {
            E::Nil | E::False => e.k = E::True,
            E::K(_) | E::Num(_) | E::True => e.k = E::False,
            E::Jmp(pc) => {
                let i = self.control(pc);
                i.a = u8::from(i.a == 0);
            }
            _ => {
                if !matches!(e.k, E::Reg(_)) {
                    self.reserve(1);
                    self.put_reg(e, self.free.saturating_sub(1));
                }
                self.free_exp(e);
                if let E::Reg(r) = e.k {
                    e.k = E::Reloc(self.op(Op::Not, 0, r, 0));
                }
            }
        }
        std::mem::swap(&mut e.t, &mut e.f);
        for mut l in [e.f, e.t] {
            while l != NO_JUMP {
                self.patch_test(l, None);
                l = self.dest(l);
            }
        }
    }
    fn arith(&mut self, op: Op, a: &mut Exp, b: &mut Exp) {
        if let (E::Num(x), E::Num(y), true) = (a.k, b.k, a.t == a.f && b.t == b.f) {
            let r = match op {
                Op::Add => x + y,
                Op::Sub => x - y,
                Op::Mul => x * y,
                Op::Div if y != 0.0 => x / y,
                Op::Mod if y != 0.0 => crate::vm::lua_mod(x, y),
                Op::Pow => x.powf(y),
                Op::Unm => -x,
                _ => f64::NAN,
            };
            if !r.is_nan() {
                a.k = E::Num(r);
                return;
            }
        }
        let unary = matches!(op, Op::Unm | Op::Len);
        let c = if unary { 0 } else { self.rk(b) };
        let r = if unary { self.any_reg(a) } else { self.rk(a) };
        if r > c {
            self.free_exp(a);
            self.free_exp(b);
        } else {
            self.free_exp(b);
            self.free_exp(a);
        }
        a.k = E::Reloc(self.op(op, 0, r, c));
        (a.t, a.f) = (NO_JUMP, NO_JUMP);
    }
    fn compare(&mut self, op: Op, cond: bool, a: &mut Exp, b: &mut Exp) {
        let (mut x, mut y) = (self.rk(a), self.rk(b));
        self.free_exp(b);
        self.free_exp(a);
        let mut want = cond;
        if !cond && op != Op::Eq {
            (x, y) = (y, x);
            want = true;
        }
        *a = exp(E::Jmp(self.cond_jump(op, u32::from(want), x, y)));
    }
    fn set_list(&mut self, base: u32, total: u32, pending: u32) -> bool {
        let batch = (total - 1) / 50 + 1;
        self.op(Op::SetList, base, pending, batch);
        self.free = base + 1;
        batch <= 65535
    }
}

#[derive(Clone, Copy, PartialEq)]
enum Bin {
    Arith(Op),
    Concat,
    Cmp(Op, bool),
    And,
    Or,
}

fn binary(t: Tok) -> Option<(Bin, u32, u32)> {
    Some(match t {
        Tok::Ch(b'+') => (Bin::Arith(Op::Add), 6, 6),
        Tok::Ch(b'-') => (Bin::Arith(Op::Sub), 6, 6),
        Tok::Ch(b'*') => (Bin::Arith(Op::Mul), 7, 7),
        Tok::Ch(b'/') => (Bin::Arith(Op::Div), 7, 7),
        Tok::Ch(b'%') => (Bin::Arith(Op::Mod), 7, 7),
        Tok::Ch(b'^') => (Bin::Arith(Op::Pow), 10, 9),
        Tok::Concat => (Bin::Concat, 5, 4),
        Tok::Ne => (Bin::Cmp(Op::Eq, false), 3, 3),
        Tok::Eq => (Bin::Cmp(Op::Eq, true), 3, 3),
        Tok::Ch(b'<') => (Bin::Cmp(Op::Lt, true), 3, 3),
        Tok::Le => (Bin::Cmp(Op::Le, true), 3, 3),
        Tok::Ch(b'>') => (Bin::Cmp(Op::Lt, false), 3, 3),
        Tok::Ge => (Bin::Cmp(Op::Le, false), 3, 3),
        Tok::Kw(Kw::And) => (Bin::And, 2, 2),
        Tok::Kw(Kw::Or) => (Bin::Or, 1, 1),
        _ => return None,
    })
}

type Res<T> = Result<T, Vec<u8>>;

struct Parser<'a> {
    lx: Lexer<'a>,
    heap: &'a mut Heap,
    t: Lexeme,
    ahead: Option<Lexeme>,
    last_line: u32,
    stack: Vec<Func>,
    levels: u32,
    chunk: std::sync::Arc<[u8]>,
}

/// Compiles a chunk and returns the index of its main function.
pub(crate) fn compile(heap: &mut Heap, name: &[u8], src: &[u8]) -> Res<u32> {
    let chunk = chunk_id(name);
    let t = Lexeme { tok: Tok::Eof, num: 0.0, s: heap.str(b"") };
    let lx = Lexer::new(chunk.clone(), src);
    let mut p = Parser { lx, heap, t, ahead: None, last_line: 1, stack: Vec::new(), levels: 0, chunk: chunk.into() };
    p.open_func(0);
    p.fs().p.vararg = true;
    p.next()?;
    p.chunk()?;
    p.check(Tok::Eof)?;
    p.close_func()
}

impl Parser<'_> {
    fn fs(&mut self) -> &mut Func {
        self.stack.last_mut().expect("a function is open while parsing")
    }
    fn open_func(&mut self, defined: u32) {
        let p = Proto { chunk: self.chunk.clone(), stack: 2, ..Proto::default() };
        let line = self.last_line;
        self.stack.push(Func {
            p,
            kmap: HashMap::new(),
            active: Vec::new(),
            blocks: Vec::new(),
            free: 0,
            jpc: NO_JUMP,
            last_target: -1,
            line,
            defined,
            too_complex: false,
        });
    }
    fn close_func(&mut self) -> Res<u32> {
        self.remove_vars(0);
        self.fs().op(Op::Return, 0, 1, 0);
        self.complex()?;
        let f = self.stack.pop().ok_or_else(Vec::new)?;
        self.heap.bytes += f.p.bytes();
        if self.heap.bytes > self.heap.limit {
            return Err(b"not enough memory".to_vec());
        }
        Ok(self.heap.protos.alloc(f.p))
    }
    fn next(&mut self) -> Res<()> {
        self.last_line = self.lx.line;
        self.t = match self.ahead.take() {
            Some(t) => t,
            None => self.lx.next(self.heap)?,
        };
        let line = self.last_line;
        self.fs().line = line;
        Ok(())
    }
    fn error<T>(&self, msg: &str) -> Res<T> {
        Err(self.lx.error_near(msg, self.t.tok))
    }
    fn complex(&mut self) -> Res<()> {
        if self.fs().too_complex { self.error("function or expression too complex") } else { Ok(()) }
    }
    fn limit<T>(&mut self, max: u32, what: &str) -> Res<T> {
        let line = self.fs().defined;
        let who = if line == 0 { "main function".to_string() } else { format!("function at line {line}") };
        Err(self.lx.message(&format!("{who} has more than {max} {what}")))
    }
    fn check(&self, t: Tok) -> Res<()> {
        if self.t.tok != t { self.error(&format!("'{}' expected", tok_text(t))) } else { Ok(()) }
    }
    fn test_next(&mut self, t: Tok) -> Res<bool> {
        let hit = self.t.tok == t;
        if hit {
            self.next()?;
        }
        Ok(hit)
    }
    fn check_next(&mut self, t: Tok) -> Res<()> {
        self.check(t)?;
        self.next()
    }
    fn check_match(&mut self, what: Tok, who: Tok, line: u32) -> Res<()> {
        if self.test_next(what)? {
            return Ok(());
        }
        if line == self.lx.line {
            return self.check(what);
        }
        self.error(&format!("'{}' expected (to close '{}' at line {line})", tok_text(what), tok_text(who)))
    }
    fn name(&mut self) -> Res<StrRef> {
        self.check(Tok::Name)?;
        let s = self.t.s;
        self.next()?;
        Ok(s)
    }
    fn enter(&mut self) -> Res<()> {
        self.levels += 1;
        if self.levels > MAX_LEVELS { Err(self.lx.message("chunk has too many syntax levels")) } else { Ok(()) }
    }
    fn new_local(&mut self, s: StrRef, pending: usize) -> Res<()> {
        if self.fs().active.len() + pending + 1 > 200 {
            return self.limit(200, "local variables");
        }
        self.fs().p.locals.push((s, 0, 0));
        Ok(())
    }
    fn new_hidden(&mut self, name: &str, pending: usize) -> Res<()> {
        let s = self.heap.str(name.as_bytes());
        self.new_local(s, pending)
    }
    /// Starts the scope of the `n` locals declared last.
    fn adjust_locals(&mut self, n: usize) {
        let f = self.fs();
        let (pc, first) = (f.pc() as u32, f.p.locals.len() - n);
        for i in first..first + n {
            f.p.locals[i].1 = pc;
            f.active.push(i);
        }
    }
    fn remove_vars(&mut self, to: usize) {
        let f = self.fs();
        let pc = f.pc() as u32;
        while f.active.len() > to {
            if let Some(i) = f.active.pop() {
                f.p.locals[i].2 = pc;
            }
        }
    }
    fn enter_block(&mut self, is_loop: bool) {
        let f = self.fs();
        let actives = f.active.len();
        f.blocks.push(Block { breaks: NO_JUMP, actives, upval: false, is_loop });
    }
    fn leave_block(&mut self) {
        let Some(b) = self.fs().blocks.pop() else { return };
        self.remove_vars(b.actives);
        let f = self.fs();
        if b.upval {
            f.op(Op::Close, b.actives as u32, 0, 0);
        }
        f.free = f.active.len() as u32;
        f.patch_here(b.breaks);
    }
    fn find_var(&mut self, level: usize, s: StrRef, base: bool) -> Res<Option<E>> {
        let f = &mut self.stack[level];
        if let Some(r) = (0..f.active.len()).rev().find(|i| f.p.locals[f.active[*i]].0.idx == s.idx) {
            if !base && let Some(b) = f.blocks.iter_mut().rev().find(|b| b.actives <= r) {
                b.upval = true;
            }
            return Ok(Some(E::Local(r as u32)));
        }
        if let Some(i) = f.p.upvals.iter().position(|u| u.0.idx == s.idx) {
            return Ok(Some(E::Upval(i as u32)));
        }
        if level == 0 {
            return Ok(None);
        }
        let (local, idx) = match self.find_var(level - 1, s, false)? {
            Some(E::Local(r)) => (true, r),
            Some(E::Upval(i)) => (false, i),
            _ => return Ok(None),
        };
        let f = &mut self.stack[level];
        if f.p.upvals.len() >= 60 {
            return self.limit(60, "upvalues");
        }
        f.p.upvals.push((s, local, idx as u8));
        Ok(Some(E::Upval(f.p.upvals.len() as u32 - 1)))
    }
    fn single_var(&mut self) -> Res<Exp> {
        let s = self.name()?;
        let level = self.stack.len() - 1;
        let k = match self.find_var(level, s, true)? {
            Some(k) => k,
            None => E::Global(self.fs().str_k(s)),
        };
        Ok(exp(k))
    }
    fn field(&mut self, v: &mut Exp) -> Res<()> {
        let t = self.fs().any_reg(v);
        self.next()?;
        let s = self.name()?;
        let mut key = exp(E::K(self.fs().str_k(s)));
        v.k = E::Index(t, self.fs().rk(&mut key));
        Ok(())
    }
    fn index(&mut self) -> Res<Exp> {
        self.next()?;
        let mut e = self.expr()?;
        self.fs().settle(&mut e);
        self.check_next(Tok::Ch(b']'))?;
        Ok(e)
    }
    fn constructor(&mut self) -> Res<Exp> {
        let line = self.lx.line;
        let pc = self.fs().op(Op::NewTable, 0, 0, 0);
        let mut t = exp(E::Reloc(pc));
        self.fs().next_reg(&mut t);
        let E::Reg(base) = t.k else { return Ok(t) };
        let (mut na, mut nh, mut pending, mut v) = (0u32, 0u32, 0u32, exp(E::Void));
        self.check_next(Tok::Ch(b'{'))?;
        while self.t.tok != Tok::Ch(b'}') {
            if v.k != E::Void {
                self.fs().next_reg(&mut v);
                v.k = E::Void;
                if pending == 50 {
                    if !self.fs().set_list(base, na, pending) {
                        return self.error("table constructor too long");
                    }
                    pending = 0;
                }
            }
            let named = self.t.tok == Tok::Name && {
                let ahead = self.lx.next(self.heap)?;
                self.ahead = Some(ahead);
                ahead.tok == Tok::Ch(b'=')
            };
            if named || self.t.tok == Tok::Ch(b'[') {
                let reg = self.fs().free;
                let mut key = if named {
                    let s = self.name()?;
                    exp(E::K(self.fs().str_k(s)))
                } else {
                    self.index()?
                };
                nh += 1;
                self.check_next(Tok::Ch(b'='))?;
                let k = self.fs().rk(&mut key);
                let mut val = self.expr()?;
                let f = self.fs();
                let v = f.rk(&mut val);
                let (op, k) = f.field_op(k, Op::SetField, Op::SetTable);
                f.op(op, base, k, v);
                f.free = reg;
            } else {
                v = self.expr()?;
                na += 1;
                pending += 1;
            }
            if !self.test_next(Tok::Ch(b','))? && !self.test_next(Tok::Ch(b';'))? {
                break;
            }
        }
        self.check_match(Tok::Ch(b'}'), Tok::Ch(b'{'), line)?;
        let f = self.fs();
        if pending > 0 {
            if matches!(v.k, E::Call(_) | E::Vararg(_)) {
                f.set_returns(&mut v, -1);
                f.set_list(base, na, 0);
                na -= 1;
            } else {
                if v.k != E::Void {
                    f.next_reg(&mut v);
                }
                f.set_list(base, na, pending);
            }
        }
        f.p.code[pc as usize].b = size_hint(na);
        f.p.code[pc as usize].c = size_hint(nh);
        Ok(t)
    }
    fn body(&mut self, is_method: bool, line: u32) -> Res<Exp> {
        self.open_func(line);
        self.check_next(Tok::Ch(b'('))?;
        let mut n = 0;
        if is_method {
            self.new_hidden("self", 0)?;
            self.adjust_locals(1);
        }
        if self.t.tok != Tok::Ch(b')') {
            loop {
                match self.t.tok {
                    Tok::Name => {
                        let s = self.name()?;
                        self.new_local(s, n)?;
                        n += 1;
                    }
                    Tok::Dots => {
                        self.next()?;
                        self.fs().p.vararg = true;
                    }
                    _ => return self.error("<name> or '...' expected"),
                }
                if self.fs().p.vararg || !self.test_next(Tok::Ch(b','))? {
                    break;
                }
            }
        }
        self.adjust_locals(n);
        let f = self.fs();
        let params = f.active.len() as u32;
        f.p.params = params as u8;
        f.reserve(params);
        self.check_next(Tok::Ch(b')'))?;
        self.chunk()?;
        self.check_match(Tok::Kw(Kw::End), Tok::Kw(Kw::Function), line)?;
        let p = self.close_func()?;
        let f = self.fs();
        f.p.protos.push(p);
        let at = f.p.protos.len() as i32 - 1;
        Ok(exp(E::Reloc(f.emit(Ins::wide(Op::Closure, 0, at)))))
    }
    fn expr_list(&mut self) -> Res<(u32, Exp)> {
        let (mut n, mut e) = (1, self.expr()?);
        while self.test_next(Tok::Ch(b','))? {
            self.fs().next_reg(&mut e);
            e = self.expr()?;
            n += 1;
        }
        Ok((n, e))
    }
    fn call_args(&mut self, f: &mut Exp) -> Res<()> {
        let line = self.lx.line;
        let mut args = match self.t.tok {
            Tok::Ch(b'(') => {
                if line != self.last_line {
                    return self.error("ambiguous syntax (function call x new statement)");
                }
                self.next()?;
                let mut a = exp(E::Void);
                if self.t.tok != Tok::Ch(b')') {
                    a = self.expr_list()?.1;
                    self.fs().set_returns(&mut a, -1);
                }
                self.check_match(Tok::Ch(b')'), Tok::Ch(b'('), line)?;
                a
            }
            Tok::Ch(b'{') => self.constructor()?,
            Tok::Str => {
                let s = self.t.s;
                self.next()?;
                exp(E::K(self.fs().str_k(s)))
            }
            _ => return self.error("function arguments expected"),
        };
        let E::Reg(base) = f.k else { return Ok(()) };
        let fs = self.fs();
        let n = if matches!(args.k, E::Call(_) | E::Vararg(_)) {
            0
        } else {
            if args.k != E::Void {
                fs.next_reg(&mut args);
            }
            fs.free.wrapping_sub(base)
        };
        *f = exp(E::Call(fs.op(Op::Call, base, n, 2)));
        if let Some(l) = fs.p.lines.last_mut() {
            *l = line;
        }
        fs.free = base + 1;
        Ok(())
    }
    fn primary(&mut self) -> Res<Exp> {
        let line = self.lx.line;
        let mut v = match self.t.tok {
            Tok::Ch(b'(') => {
                self.next()?;
                let mut e = self.expr()?;
                self.check_match(Tok::Ch(b')'), Tok::Ch(b'('), line)?;
                self.fs().discharge_vars(&mut e);
                e
            }
            Tok::Name => self.single_var()?,
            _ => return self.error("unexpected symbol"),
        };
        loop {
            match self.t.tok {
                Tok::Ch(b'.') => self.field(&mut v)?,
                Tok::Ch(b'[') => {
                    let t = self.fs().any_reg(&mut v);
                    let mut key = self.index()?;
                    v = exp(E::Index(t, self.fs().rk(&mut key)));
                }
                Tok::Ch(b':') => {
                    self.next()?;
                    let s = self.name()?;
                    self.fs().method(&mut v, s);
                    self.call_args(&mut v)?;
                }
                Tok::Ch(b'(' | b'{') | Tok::Str => {
                    self.fs().next_reg(&mut v);
                    self.call_args(&mut v)?;
                }
                _ => return Ok(v),
            }
        }
    }
    fn simple(&mut self) -> Res<Exp> {
        let k = match self.t.tok {
            Tok::Num => E::Num(self.t.num),
            Tok::Str => {
                let s = self.t.s;
                E::K(self.fs().str_k(s))
            }
            Tok::Kw(Kw::Nil) => E::Nil,
            Tok::Kw(Kw::True) => E::True,
            Tok::Kw(Kw::False) => E::False,
            Tok::Dots => {
                if !self.fs().p.vararg {
                    return self.error("cannot use '...' outside a vararg function");
                }
                E::Vararg(self.fs().op(Op::Vararg, 0, 1, 0))
            }
            Tok::Ch(b'{') => return self.constructor(),
            Tok::Kw(Kw::Function) => {
                self.next()?;
                let line = self.lx.line;
                return self.body(false, line);
            }
            _ => return self.primary(),
        };
        self.next()?;
        Ok(exp(k))
    }
    fn expr(&mut self) -> Res<Exp> {
        self.sub_expr(0)
    }
    fn sub_expr(&mut self, limit: u32) -> Res<Exp> {
        self.enter()?;
        let unary = match self.t.tok {
            Tok::Kw(Kw::Not) => Some(Op::Not),
            Tok::Ch(b'-') => Some(Op::Unm),
            Tok::Ch(b'#') => Some(Op::Len),
            _ => None,
        };
        let mut a = if let Some(op) = unary {
            self.next()?;
            let mut e = self.sub_expr(8)?;
            let f = self.fs();
            match op {
                Op::Not => f.not(&mut e),
                Op::Unm => {
                    let mut zero = exp(E::Num(0.0));
                    f.arith(op, &mut e, &mut zero);
                }
                _ => {
                    let mut void = exp(E::Void);
                    f.arith(op, &mut e, &mut void);
                }
            }
            e
        } else {
            self.simple()?
        };
        while let Some((op, _, right)) = binary(self.t.tok).filter(|b| b.1 > limit) {
            self.next()?;
            let f = self.fs();
            match op {
                Bin::And => f.go_if(&mut a, true),
                Bin::Or => f.go_if(&mut a, false),
                Bin::Concat => f.next_reg(&mut a),
                Bin::Arith(_) if matches!(a.k, E::Num(_)) && a.t == a.f => {}
                _ => {
                    f.rk(&mut a);
                }
            }
            let mut b = self.sub_expr(right)?;
            let f = self.fs();
            match op {
                Bin::And => {
                    f.discharge_vars(&mut b);
                    f.concat(&mut b.f, a.f);
                    a = b;
                }
                Bin::Or => {
                    f.discharge_vars(&mut b);
                    f.concat(&mut b.t, a.t);
                    a = b;
                }
                Bin::Concat => {
                    f.settle(&mut b);
                    let E::Reg(ra) = a.k else { continue };
                    if let E::Reloc(pc) = b.k
                        && f.p.code[pc as usize].op == Op::Concat
                    {
                        f.free_exp(&a);
                        f.p.code[pc as usize].b = ra as u16;
                        a.k = E::Reloc(pc);
                    } else {
                        f.next_reg(&mut b);
                        let E::Reg(rb) = b.k else { continue };
                        f.free_exp(&b);
                        f.free_exp(&a);
                        a = exp(E::Reloc(f.op(Op::Concat, 0, ra, rb)));
                    }
                }
                Bin::Arith(op) => f.arith(op, &mut a, &mut b),
                Bin::Cmp(op, cond) => f.compare(op, cond, &mut a, &mut b),
            }
        }
        self.levels -= 1;
        Ok(a)
    }
    fn block_follow(&self) -> bool {
        matches!(self.t.tok, Tok::Eof | Tok::Kw(Kw::Else | Kw::Elseif | Kw::End | Kw::Until))
    }
    fn block(&mut self) -> Res<()> {
        self.enter_block(false);
        self.chunk()?;
        self.leave_block();
        Ok(())
    }
    fn chunk(&mut self) -> Res<()> {
        self.enter()?;
        let mut last = false;
        while !last && !self.block_follow() {
            last = self.statement()?;
            self.test_next(Tok::Ch(b';'))?;
            self.complex()?;
            let f = self.fs();
            f.free = f.active.len() as u32;
        }
        self.levels -= 1;
        Ok(())
    }
    fn cond(&mut self) -> Res<i32> {
        let mut e = self.expr()?;
        if e.k == E::Nil {
            e.k = E::False;
        }
        self.fs().go_if(&mut e, true);
        Ok(e.f)
    }
    fn statement(&mut self) -> Res<bool> {
        let line = self.lx.line;
        let Tok::Kw(kw) = self.t.tok else {
            self.expr_stat()?;
            return Ok(false);
        };
        match kw {
            Kw::If => {
                let mut out = NO_JUMP;
                loop {
                    self.next()?;
                    let no = self.cond()?;
                    self.check_next(Tok::Kw(Kw::Then))?;
                    self.block()?;
                    let more = matches!(self.t.tok, Tok::Kw(Kw::Elseif | Kw::Else));
                    let f = self.fs();
                    if more {
                        let j = f.jump();
                        f.concat(&mut out, j);
                        f.patch_here(no);
                    } else {
                        f.concat(&mut out, no);
                    }
                    if self.t.tok != Tok::Kw(Kw::Elseif) {
                        break;
                    }
                }
                if self.test_next(Tok::Kw(Kw::Else))? {
                    self.block()?;
                }
                self.fs().patch_here(out);
                self.check_match(Tok::Kw(Kw::End), Tok::Kw(Kw::If), line)?;
            }
            Kw::While => {
                self.next()?;
                let start = self.fs().label();
                let no = self.cond()?;
                self.enter_block(true);
                self.check_next(Tok::Kw(Kw::Do))?;
                self.block()?;
                let f = self.fs();
                let j = f.jump();
                f.patch(j, start);
                self.check_match(Tok::Kw(Kw::End), Tok::Kw(Kw::While), line)?;
                self.leave_block();
                self.fs().patch_here(no);
            }
            Kw::Do => {
                self.next()?;
                self.block()?;
                self.check_match(Tok::Kw(Kw::End), Tok::Kw(Kw::Do), line)?;
            }
            Kw::For => self.for_stat(line)?,
            Kw::Repeat => {
                let start = self.fs().label();
                self.enter_block(true);
                self.enter_block(false);
                self.next()?;
                self.chunk()?;
                self.check_match(Tok::Kw(Kw::Until), Tok::Kw(Kw::Repeat), line)?;
                let mut no = self.cond()?;
                if self.fs().blocks.last().is_some_and(|b| b.upval) {
                    // The body's locals must be closed on both ways out.
                    self.break_stat()?;
                    self.fs().patch_here(no);
                    self.leave_block();
                    no = self.fs().jump();
                } else {
                    self.leave_block();
                }
                self.fs().patch(no, start);
                self.leave_block();
            }
            Kw::Function => {
                self.next()?;
                let mut v = self.single_var()?;
                let mut method = false;
                while self.t.tok == Tok::Ch(b'.') {
                    self.field(&mut v)?;
                }
                if self.t.tok == Tok::Ch(b':') {
                    method = true;
                    self.field(&mut v)?;
                }
                let mut b = self.body(method, line)?;
                let f = self.fs();
                f.store(&v, &mut b);
                if let Some(l) = f.p.lines.last_mut() {
                    *l = line;
                }
            }
            Kw::Local => {
                self.next()?;
                if self.test_next(Tok::Kw(Kw::Function))? {
                    let s = self.name()?;
                    self.new_local(s, 0)?;
                    let r = self.fs().free;
                    self.fs().reserve(1);
                    self.adjust_locals(1);
                    let line = self.lx.line;
                    let mut b = self.body(false, line)?;
                    self.fs().store(&exp(E::Local(r)), &mut b);
                    let f = self.fs();
                    let pc = f.pc() as u32;
                    if let Some(l) = f.active.last() {
                        f.p.locals[*l].1 = pc;
                    }
                } else {
                    let mut names = Vec::new();
                    loop {
                        names.push(self.name()?);
                        if !self.test_next(Tok::Ch(b','))? {
                            break;
                        }
                    }
                    let (n, mut e) = if self.test_next(Tok::Ch(b'='))? { self.expr_list()? } else { (0, exp(E::Void)) };
                    self.adjust_assign(names.len() as u32, n, &mut e);
                    for (i, s) in names.iter().enumerate() {
                        self.new_local(*s, i)?;
                    }
                    self.adjust_locals(names.len());
                }
            }
            Kw::Return => {
                self.next()?;
                self.return_stat()?;
                return Ok(true);
            }
            Kw::Break => {
                self.next()?;
                self.break_stat()?;
                return Ok(true);
            }
            _ => self.expr_stat()?,
        }
        Ok(false)
    }
    fn break_stat(&mut self) -> Res<()> {
        let f = self.fs();
        let Some(at) = f.blocks.iter().rposition(|b| b.is_loop) else { return self.error("no loop to break") };
        if f.blocks[at + 1..].iter().any(|b| b.upval) {
            f.op(Op::Close, f.blocks[at].actives as u32, 0, 0);
        }
        let j = f.jump();
        let mut l = f.blocks[at].breaks;
        f.concat(&mut l, j);
        f.blocks[at].breaks = l;
        Ok(())
    }
    fn return_stat(&mut self) -> Res<()> {
        let (mut first, mut n) = (self.fs().active.len() as u32, 0);
        if !self.block_follow() && self.t.tok != Tok::Ch(b';') {
            let (count, mut e) = self.expr_list()?;
            let f = self.fs();
            if matches!(e.k, E::Call(_) | E::Vararg(_)) {
                f.set_returns(&mut e, -1);
                if let (E::Call(pc), 1) = (e.k, count) {
                    f.p.code[pc as usize].op = Op::TailCall;
                }
                n = -1;
            } else if count == 1 {
                first = f.any_reg(&mut e);
                n = 1;
            } else {
                f.next_reg(&mut e);
                n = count as i32;
            }
        }
        self.fs().op(Op::Return, first, (n + 1) as u32, 0);
        Ok(())
    }
    fn adjust_assign(&mut self, vars: u32, exps: u32, e: &mut Exp) {
        let f = self.fs();
        let extra = vars as i32 - exps as i32;
        if matches!(e.k, E::Call(_) | E::Vararg(_)) {
            let extra = (extra + 1).max(0);
            f.set_returns(e, extra);
            if extra > 1 {
                f.reserve(extra as u32 - 1);
            }
            return;
        }
        if e.k != E::Void {
            f.next_reg(e);
        }
        if extra > 0 {
            let r = f.free;
            f.reserve(extra as u32);
            f.load_nil(r, extra as u32);
        }
    }
    fn expr_stat(&mut self) -> Res<()> {
        let v = self.primary()?;
        if let E::Call(pc) = v.k {
            self.fs().p.code[pc as usize].c = 1;
            return Ok(());
        }
        let mut vars = vec![v];
        loop {
            let last = vars[vars.len() - 1];
            if !matches!(last.k, E::Local(_) | E::Upval(_) | E::Global(_) | E::Index(..)) {
                return self.error("syntax error");
            }
            if !self.test_next(Tok::Ch(b','))? {
                break;
            }
            let v = self.primary()?;
            if let E::Local(r) = v.k {
                self.check_conflict(&mut vars, r);
            }
            if vars.len() as u32 > MAX_LEVELS - self.levels {
                return self.limit(MAX_LEVELS - self.levels, "variables in assignment");
            }
            vars.push(v);
        }
        self.check_next(Tok::Ch(b'='))?;
        let (n, mut e) = self.expr_list()?;
        let count = vars.len() as u32;
        if n == count {
            self.fs().set_one(&mut e);
            if let Some(v) = vars.pop() {
                self.fs().store(&v, &mut e);
            }
        } else {
            self.adjust_assign(count, n, &mut e);
            if n > count {
                let f = self.fs();
                f.free = f.free.saturating_sub(n - count);
            }
        }
        while let Some(v) = vars.pop() {
            let f = self.fs();
            let mut e = exp(E::Reg(f.free.saturating_sub(1)));
            f.store(&v, &mut e);
        }
        Ok(())
    }
    /// `t[i], t = ...`: a table or key that is also assigned to must be saved first.
    fn check_conflict(&mut self, vars: &mut [Exp], r: u32) {
        let f = self.fs();
        let (extra, mut hit) = (f.free, false);
        for v in vars {
            if let E::Index(t, k) = &mut v.k {
                for x in [t, k] {
                    if *x == r {
                        *x = extra;
                        hit = true;
                    }
                }
            }
        }
        if hit {
            f.op(Op::Move, f.free, r, 0);
            f.reserve(1);
        }
    }
    fn for_stat(&mut self, line: u32) -> Res<()> {
        self.enter_block(true);
        self.next()?;
        let first = self.name()?;
        let base = self.fs().free;
        let mut names = vec![first];
        let numeric = self.t.tok == Tok::Ch(b'=');
        if numeric {
            for (i, n) in ["(for index)", "(for limit)", "(for step)"].iter().enumerate() {
                self.new_hidden(n, i)?;
            }
            self.next()?;
            let mut e = self.expr()?;
            self.fs().next_reg(&mut e);
            self.check_next(Tok::Ch(b','))?;
            let mut e = self.expr()?;
            self.fs().next_reg(&mut e);
            let mut step = if self.test_next(Tok::Ch(b','))? { self.expr()? } else { exp(E::Num(1.0)) };
            self.fs().next_reg(&mut step);
        } else if matches!(self.t.tok, Tok::Ch(b',') | Tok::Kw(Kw::In)) {
            for (i, n) in ["(for generator)", "(for state)", "(for control)"].iter().enumerate() {
                self.new_hidden(n, i)?;
            }
            while self.test_next(Tok::Ch(b','))? {
                names.push(self.name()?);
            }
            self.check_next(Tok::Kw(Kw::In))?;
            let (n, mut e) = self.expr_list()?;
            self.adjust_assign(3, n, &mut e);
            let f = self.fs();
            f.free = f.free.min(base + 3);
            // Calling the iterator needs room for the function and two arguments.
            f.p.stack = f.p.stack.max((f.free + 3).min(255) as u8);
        } else {
            return self.error("'=' or 'in' expected");
        }
        self.adjust_locals(3);
        self.check_next(Tok::Kw(Kw::Do))?;
        let f = self.fs();
        let prep = if numeric { f.emit(Ins::wide(Op::ForPrep, base, NO_JUMP)) } else { f.jump() };
        self.enter_block(false);
        for (i, s) in names.iter().enumerate() {
            self.new_local(*s, i)?;
        }
        self.adjust_locals(names.len());
        self.fs().reserve(names.len() as u32);
        self.block()?;
        self.leave_block();
        let f = self.fs();
        f.patch_here(prep);
        let end = if numeric {
            f.emit(Ins::wide(Op::ForLoop, base, NO_JUMP))
        } else {
            f.op(Op::TForLoop, base, 0, names.len() as u32)
        };
        if let Some(l) = f.p.lines.last_mut() {
            *l = line;
        }
        if numeric {
            f.fix(end, prep + 1);
        } else {
            let j = f.jump();
            f.patch(j, prep + 1);
        }
        self.check_match(Tok::Kw(Kw::End), Tok::Kw(Kw::For), line)?;
        self.leave_block();
        Ok(())
    }
}

/// Zero and minus zero share one constant, whichever comes first, as in the C compiler.
fn num_key(n: f64) -> (u8, u64) {
    (1, if n == 0.0 { 0 } else { n.to_bits() })
}

/// Table sizes in the code go through the 8 bit float format of Lua 5.1, which rounds them up.
fn size_hint(n: u32) -> u16 {
    let (mut x, mut e) = (n, 0);
    while x >= 16 {
        x = (x + 1) >> 1;
        e += 1;
    }
    (x << e).min(65535) as u16
}
