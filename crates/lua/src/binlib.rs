//! `struct` and `bit`, after the versions Redis ships.

use crate::value::*;
use crate::vm::*;

struct Fmt {
    s: Vec<u8>,
    at: usize,
    big: bool,
    align: usize,
}

impl Fmt {
    fn new(vm: &mut Vm, a: Args) -> Res<Fmt> {
        let s = vm.arg_str(a, 0)?;
        let s = vm.heap.text(s).split(|c| *c == 0).next().unwrap_or_default().to_vec();
        vm.work(s.len() << 3);
        Ok(Fmt { s, at: 0, big: false, align: 1 })
    }
    fn num(&mut self, vm: &mut Vm, default: usize) -> Res<usize> {
        if !self.s.get(self.at).is_some_and(u8::is_ascii_digit) {
            return Ok(default);
        }
        let mut n = 0usize;
        while let Some(d) = self.s.get(self.at).filter(|c| c.is_ascii_digit()) {
            n = n * 10 + (d - b'0') as usize;
            if n > i32::MAX as usize {
                return Err(vm.error("integral size overflow"));
            }
            self.at += 1;
        }
        Ok(n)
    }
    /// The next option and its size.
    fn next(&mut self, vm: &mut Vm) -> Res<Option<(u8, usize)>> {
        let Some(&c) = self.s.get(self.at) else { return Ok(None) };
        self.at += 1;
        let size = match c {
            b'b' | b'B' | b'x' => 1,
            b'h' | b'H' => 2,
            b'f' => 4,
            b'l' | b'L' | b'T' | b'd' => 8,
            b'c' => self.num(vm, 1)?,
            b'i' | b'I' => {
                let n = self.num(vm, 4)?;
                if n > 32 {
                    return Err(vm.error(format!("integral size {n} is larger than limit of 32")));
                }
                n
            }
            _ => 0,
        };
        Ok(Some((c, size)))
    }
    fn gap(&self, pos: usize, c: u8, size: usize) -> usize {
        if size == 0 || c == b'c' {
            return 0;
        }
        let size = size.min(self.align);
        size.wrapping_sub(pos & size.wrapping_sub(1)) & size.wrapping_sub(1)
    }
    fn control(&mut self, vm: &mut Vm, c: u8) -> Res {
        match c {
            b' ' => {}
            b'>' => self.big = true,
            b'<' => self.big = false,
            b'!' => {
                let n = self.num(vm, 8)?;
                if !n.is_power_of_two() {
                    return Err(vm.error(format!("alignment {n} is not a power of 2")));
                }
                self.align = n;
            }
            _ => return Err(vm.arg_error(1, &format!("invalid format option '{}'", c as char))),
        }
        Ok(())
    }
}

fn unpack(vm: &mut Vm, mut f: Fmt, data: &[u8], mut pos: usize) -> Res {
    let mut out: Vec<Value> = Vec::new();
    while let Some((c, mut size)) = f.next(vm)? {
        pos = pos.wrapping_add(f.gap(pos, c, size));
        if size > data.len() || pos > data.len() - size {
            return Err(vm.arg_error(2, "data string too short"));
        }
        if out.len() >= 7990 {
            return Err(vm.error("stack overflow (too many results)"));
        }
        match c {
            b'b' | b'B' | b'h' | b'H' | b'l' | b'L' | b'T' | b'i' | b'I' => {
                let b = &data[pos..pos + size];
                let add = |v: u64, x: &u8| v << 8 | u64::from(*x);
                let mut v = if f.big { b.iter().fold(0, add) } else { b.iter().rev().fold(0, add) };
                out.push(Value::Num(if c.is_ascii_lowercase() {
                    let mask = u64::MAX.wrapping_shl((size as u32 * 8).wrapping_sub(1));
                    if v & mask != 0 {
                        v |= mask;
                    }
                    v as i64 as f64
                } else {
                    v as f64
                }));
            }
            b'f' | b'd' => {
                let mut b = [0; 8];
                b[..size].copy_from_slice(&data[pos..pos + size]);
                if f.big {
                    b[..size].reverse();
                }
                let v = u64::from_le_bytes(b);
                out.push(Value::Num(if c == b'f' { f64::from(f32::from_bits(v as u32)) } else { f64::from_bits(v) }));
            }
            b'c' => {
                if size == 0 {
                    let Some(n) = out.pop().and_then(|v| vm.to_number(v)) else {
                        return Err(vm.error("format 'c0' needs a previous size"));
                    };
                    size = n as usize;
                    if size > data.len() || pos > data.len() - size {
                        return Err(vm.arg_error(2, "data string too short"));
                    }
                }
                out.push(vm.string(&data[pos..pos + size]));
            }
            b's' => {
                let Some(n) = data[pos..].iter().position(|c| *c == 0) else {
                    vm.work((data.len() - pos) << 2);
                    return Err(vm.error("unfinished string in data"));
                };
                out.push(vm.string(&data[pos..pos + n]));
                size = n + 1;
            }
            b'x' => {}
            _ => f.control(vm, c)?,
        }
        pos += size;
    }
    vm.ret.extend(out);
    vm.num((pos + 1) as f64)
}

const STRUCT: &[(&str, NativeFn)] = &[
    ("pack", |vm, _, a| {
        let mut f = Fmt::new(vm, a)?;
        let (mut out, mut arg, mut total) = (Vec::new(), 1, 0);
        while let Some((c, mut size)) = f.next(vm)? {
            let gap = f.gap(total, c, size);
            total += gap;
            out.resize(out.len() + gap, 0);
            let from = out.len();
            match c {
                b'b' | b'B' | b'h' | b'H' | b'l' | b'L' | b'T' | b'i' | b'I' => {
                    let n = vm.arg_num(a, arg)?;
                    let v = if n < 0.0 { n as i64 as u64 } else { n as u64 };
                    out.extend((0..size).map(|i| if i < 8 { (v >> (i * 8)) as u8 } else { 0 }));
                    if f.big {
                        out[from..].reverse();
                    }
                    arg += 1;
                }
                b'x' => out.push(0),
                b'f' | b'd' => {
                    let n = vm.arg_num(a, arg)?;
                    if c == b'f' {
                        out.extend((n as f32).to_le_bytes())
                    } else {
                        out.extend(n.to_le_bytes())
                    }
                    if f.big {
                        out[from..].reverse();
                    }
                    arg += 1;
                }
                b'c' | b's' => {
                    let s = vm.arg_str(a, arg)?;
                    arg += 1;
                    let t = vm.heap.text(s);
                    if size == 0 {
                        size = t.len();
                    }
                    if t.len() < size {
                        return Err(vm.arg_error(arg + 1, "string too short"));
                    }
                    out.extend_from_slice(&t[..size]);
                    if c == b's' {
                        out.push(0);
                        size += 1;
                    }
                }
                _ => f.control(vm, c)?,
            }
            total += size;
            vm.check_mem(out.len())?;
        }
        let v = vm.string_owned(out);
        vm.ret(v);
        Ok(())
    }),
    ("unpack", |vm, _, a| {
        let f = Fmt::new(vm, a)?;
        let s = vm.arg_str(a, 1)?;
        let pos = vm.opt_int(a, 2, 1)?;
        if pos == 0 {
            return Err(vm.arg_error(3, "offset must be 1 or greater"));
        }
        // Lent, not copied: a script may read a long text piece by piece.
        let data = vm.heap.take_text(s);
        // As in C, a negative offset is a very large one.
        let r = unpack(vm, f, &data, (pos as usize).wrapping_sub(1));
        vm.heap.put_text(s, data);
        r
    }),
    ("size", |vm, _, a| {
        let mut f = Fmt::new(vm, a)?;
        let mut pos = 0usize;
        while let Some((c, size)) = f.next(vm)? {
            pos += f.gap(pos, c, size);
            match c {
                b's' => return Err(vm.arg_error(1, "option 's' has no fixed size")),
                b'c' if size == 0 => return Err(vm.arg_error(1, "option 'c0' has no fixed size")),
                c if !c.is_ascii_alphanumeric() => f.control(vm, c)?,
                _ => {}
            }
            pos += size;
        }
        vm.num(pos as f64)
    }),
];

fn bits(vm: &mut Vm, a: Args, i: usize) -> Res<u32> {
    // Adding 2^52 + 2^51 leaves the rounded integer in the low bits.
    Ok((vm.arg_num(a, i)? + 6_755_399_441_055_744.0).to_bits() as u32)
}
fn fold(vm: &mut Vm, a: Args, f: fn(u32, u32) -> u32) -> Res {
    let mut v = bits(vm, a, 0)?;
    for i in 1..a.len() {
        v = f(v, bits(vm, a, i)?);
    }
    vm.num(f64::from(v as i32))
}
fn shift(vm: &mut Vm, a: Args, f: fn(u32, u32) -> u32) -> Res {
    let (v, n) = (bits(vm, a, 0)?, bits(vm, a, 1)? & 31);
    vm.num(f64::from(f(v, n) as i32))
}

const BIT: &[(&str, NativeFn)] = &[
    ("tobit", |vm, _, a| bits(vm, a, 0).and_then(|v| vm.num(f64::from(v as i32)))),
    ("bnot", |vm, _, a| bits(vm, a, 0).and_then(|v| vm.num(f64::from(!v as i32)))),
    ("bswap", |vm, _, a| bits(vm, a, 0).and_then(|v| vm.num(f64::from(v.swap_bytes() as i32)))),
    ("band", |vm, _, a| fold(vm, a, |x, y| x & y)),
    ("bor", |vm, _, a| fold(vm, a, |x, y| x | y)),
    ("bxor", |vm, _, a| fold(vm, a, |x, y| x ^ y)),
    ("lshift", |vm, _, a| shift(vm, a, |v, n| v << n)),
    ("rshift", |vm, _, a| shift(vm, a, |v, n| v >> n)),
    ("arshift", |vm, _, a| shift(vm, a, |v, n| (v as i32 >> n) as u32)),
    ("rol", |vm, _, a| shift(vm, a, u32::rotate_left)),
    ("ror", |vm, _, a| shift(vm, a, u32::rotate_right)),
    ("tohex", |vm, _, a| {
        let v = bits(vm, a, 0)?;
        let n = if a.len() < 2 { 8 } else { bits(vm, a, 1)? as i32 };
        let text = if n < 0 { format!("{v:08X}") } else { format!("{v:08x}") };
        vm.ret_str(&text.as_bytes()[8 - n.unsigned_abs().min(8) as usize..])
    }),
];

pub(crate) fn open(vm: &mut Vm) {
    for (name, fns) in [("struct", STRUCT), ("bit", BIT)] {
        let t = vm.table();
        vm.register(t, fns);
        vm.set_global(name, Value::Table(t));
    }
}
