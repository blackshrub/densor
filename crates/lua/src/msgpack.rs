//! `cmsgpack`, after lua-cmsgpack 0.4.0 as Redis ships it.

use crate::value::*;
use crate::vm::*;

const MAX_NESTING: u32 = 16;
/// Nested containers accepted when decoding; each one costs native stack.
const MAX_DEPTH: u32 = 1000;

fn head(out: &mut Vec<u8>, n: usize, fix: u8, fix_max: usize, tags: [u8; 3]) {
    if n <= fix_max {
        out.push(fix | n as u8);
    } else if n <= 0xFF && tags[0] != 0 {
        out.extend_from_slice(&[tags[0], n as u8]);
    } else if n <= 0xFFFF {
        out.push(tags[1]);
        out.extend_from_slice(&(n as u16).to_be_bytes());
    } else {
        out.push(tags[2]);
        out.extend_from_slice(&(n as u32).to_be_bytes());
    }
}

fn pack_num(out: &mut Vec<u8>, x: f64) {
    let i = x as i64;
    if i as f64 != x || x >= 9_223_372_036_854_775_808.0 {
        if f64::from(x as f32) == x {
            out.push(0xca);
            out.extend_from_slice(&(x as f32).to_be_bytes());
        } else {
            out.push(0xcb);
            out.extend_from_slice(&x.to_be_bytes());
        }
        return;
    }
    let b = i.to_be_bytes();
    let (tag, len) = match i {
        -32..=127 => return out.push(i as u8),
        128..=0xFF => (0xcc, 1),
        0x100..=0xFFFF => (0xcd, 2),
        0x1_0000..=0xFFFF_FFFF => (0xce, 4),
        0x1_0000_0000.. => (0xcf, 8),
        -128..=-33 => (0xd0, 1),
        -32768..=-129 => (0xd1, 2),
        -2_147_483_648..=-32769 => (0xd2, 4),
        _ => (0xd3, 8),
    };
    out.push(tag);
    out.extend_from_slice(&b[8 - len..]);
}

fn pack(vm: &mut Vm, h: &mut dyn Host, out: &mut Vec<u8>, v: Value, level: u32) -> Res {
    match v {
        Value::Str(s) => {
            let len = vm.heap.text(s).len();
            vm.check_mem(out.len() + len)?;
            vm.work(len);
            let t = vm.heap.text(s);
            head(out, t.len(), 0xa0, 31, [0xd9, 0xda, 0xdb]);
            out.extend_from_slice(t);
        }
        Value::Bool(b) => out.push(if b { 0xc3 } else { 0xc2 }),
        Value::Num(n) => pack_num(out, n),
        Value::Table(t) if level < MAX_NESTING => {
            vm.check_mem(out.len())?;
            let size = vm.heap.tab(t).arr.len() + vm.heap.tab(t).nodes_len();
            vm.tick(h, 4 + size as i64)?;
            let (mut max, mut n, mut array, mut k) = (0f64, 0usize, true, Value::Nil);
            while let Ok(Some((key, _))) = vm.heap.tab(t).next(k) {
                match key {
                    Value::Num(x) if x > 0.0 && x.floor() == x => max = max.max(x),
                    _ => array = false,
                }
                n += 1;
                k = key;
            }
            if array && max == n as f64 {
                head(out, n, 0x90, 15, [0, 0xdc, 0xdd]);
                for i in 1..=n {
                    let v = vm.heap.tab(t).get(Value::Num(i as f64));
                    pack(vm, h, out, v, level + 1)?;
                }
            } else {
                head(out, n, 0x80, 15, [0, 0xde, 0xdf]);
                k = Value::Nil;
                while let Ok(Some((key, v))) = vm.heap.tab(t).next(k) {
                    pack(vm, h, out, key, level + 1)?;
                    pack(vm, h, out, v, level + 1)?;
                    k = key;
                }
            }
        }
        _ => out.push(0xc0),
    }
    Ok(())
}

struct Cur {
    s: Vec<u8>,
    at: usize,
}

impl Cur {
    fn take(&mut self, vm: &mut Vm, n: usize) -> Res<&[u8]> {
        if self.s.len() - self.at < n {
            return Err(vm.error("Missing bytes in input."));
        }
        self.at += n;
        Ok(&self.s[self.at - n..self.at])
    }
    fn uint(&mut self, vm: &mut Vm, n: usize) -> Res<u64> {
        Ok(self.take(vm, n)?.iter().fold(0, |v, b| v << 8 | u64::from(*b)))
    }
    fn value(&mut self, vm: &mut Vm, depth: u32) -> Res<Value> {
        let tag = self.uint(vm, 1)? as u8;
        let num = |n: f64| Ok(Value::Num(n));
        match tag {
            0..=0x7f => num(f64::from(tag)),
            0xe0..=0xff => num(f64::from(tag as i8)),
            0xc0 => Ok(Value::Nil),
            0xc2 | 0xc3 => Ok(Value::Bool(tag == 0xc3)),
            0xca => num(f64::from(f32::from_bits(self.uint(vm, 4)? as u32))),
            0xcb => num(f64::from_bits(self.uint(vm, 8)?)),
            0xcc..=0xcf => num(self.uint(vm, 1 << (tag - 0xcc))? as f64),
            0xd0..=0xd3 => {
                let n = 1 << (tag - 0xd0);
                let shift = 64 - n as u32 * 8;
                num(((self.uint(vm, n)? << shift) as i64 >> shift) as f64)
            }
            0xa0..=0xbf | 0xd9..=0xdb => {
                let n = if tag < 0xc0 { u64::from(tag & 31) } else { self.uint(vm, 1 << (tag - 0xd9))? };
                let b = self.take(vm, n as usize)?.to_vec();
                Ok(vm.string_owned(b))
            }
            0x80..=0x9f | 0xdc..=0xdf => {
                let n = if tag < 0xa0 { u64::from(tag & 15) } else { self.uint(vm, if tag & 1 == 0 { 2 } else { 4 })? };
                let map = !(0x90..=0xdd).contains(&tag);
                if depth >= MAX_DEPTH {
                    let kind = if map { "hash" } else { "array" };
                    return Err(vm.error(format!("stack overflow (in function mp_decode_to_lua_{kind})")));
                }
                let t = vm.table();
                for i in 1..=n {
                    let k = if map { self.value(vm, depth + 1)? } else { Value::Num(i as f64) };
                    let v = self.value(vm, depth + 1)?;
                    vm.check_key(k)?;
                    vm.heap.set(t, k, v);
                    vm.check_mem(0)?;
                }
                Ok(Value::Table(t))
            }
            _ => Err(vm.error("Bad data format in input.")),
        }
    }
}

fn unpack(vm: &mut Vm, a: Args, limit: i64, offset: i64) -> Res {
    let s = vm.arg_str(a, 0)?;
    let len = vm.heap.text(s).len() as i64;
    if offset < 0 || limit < 0 {
        return Err(vm.error(format!("Invalid request to unpack with offset of {offset} and limit of {len}.")));
    }
    if offset > len {
        return Err(vm.error(format!("Start offset {offset} greater than input length {len}.")));
    }
    let from = offset as usize;
    let mut c = Cur { s: vm.heap.take_text(s), at: from };
    let r = values(vm, &mut c, limit == 0 && offset == 0, limit);
    vm.work((c.at - from) << 3);
    vm.heap.put_text(s, c.s);
    r
}

fn values(vm: &mut Vm, c: &mut Cur, all: bool, limit: i64) -> Res {
    let mut out = Vec::new();
    while c.at < c.s.len() && (all || (out.len() as i64) < limit) {
        if out.len() >= 7990 {
            return Err(vm.error("stack overflow (in function mp_unpack_full)"));
        }
        out.push(c.value(vm, 0)?);
    }
    if !all {
        vm.num(if c.at == c.s.len() { -1.0 } else { c.at as f64 })?;
    }
    vm.ret.extend(out);
    Ok(())
}

const MSGPACK: &[(&str, NativeFn)] = &[
    ("pack", |vm, h, a| {
        if a.len() == 0 {
            return Err(vm.arg_error(0, "MessagePack pack needs input."));
        }
        let mut out = Vec::new();
        for i in 0..a.len() {
            pack(vm, h, &mut out, vm.arg(a, i), 0)?;
        }
        vm.check_mem(out.len())?;
        let v = vm.string_owned(out);
        vm.ret(v);
        Ok(())
    }),
    ("unpack", |vm, _, a| unpack(vm, a, 0, 0)),
    ("unpack_one", |vm, _, a| {
        let offset = vm.opt_int(a, 1, 0)? as i32;
        unpack(vm, a, 1, i64::from(offset))
    }),
    ("unpack_limit", |vm, _, a| {
        let (limit, offset) = (vm.arg_int(a, 1)? as i32, vm.opt_int(a, 2, 0)? as i32);
        unpack(vm, a, i64::from(limit), i64::from(offset))
    }),
];

pub(crate) fn open(vm: &mut Vm) {
    let t = vm.table();
    vm.register(t, MSGPACK);
    let (name, version) = (vm.string(b"cmsgpack"), vm.string(b"lua-cmsgpack 0.4.0"));
    vm.set_name(t, "_NAME", name);
    vm.set_name(t, "_VERSION", version);
    vm.set_global("cmsgpack", Value::Table(t));
}
