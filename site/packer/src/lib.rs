//! Weighs records the way the server does: learns a dictionary from them and packs them with it. It runs in the browser of
//! the visitor, so the records stay there. The code that learns and packs is the one of the server.
#[path = "../../../crates/store/src/learn.rs"]
mod learn;
#[path = "../../../crates/store/src/pack.rs"]
#[allow(dead_code)]
mod pack;
#[path = "../../../crates/store/src/phrases.rs"]
#[allow(dead_code)]
mod phrases;

/// Numbers as `bytes.rs` of the server writes them, which needs the system for other things.
mod bytes {
    pub fn put_var(o: &mut Vec<u8>, mut n: u64) {
        while n > 127 {
            o.push(n as u8 | 128);
            n >>= 7;
        }
        o.push(n as u8);
    }
    pub fn get_var(b: &[u8], at: &mut usize) -> u64 {
        let (mut n, mut shift) = (0, 0);
        loop {
            let c = b[*at];
            *at += 1;
            n |= ((c & 127) as u64) << shift;
            if c < 128 {
                return n;
            }
            shift += 7;
        }
    }
}

use learn::{ROOM, Samples};
use std::cell::RefCell;
use zstd_safe::zstd_sys as sys;

#[derive(Default)]
struct State {
    text: Vec<u8>,
    /// Records, their bytes, what they take packed, bytes of the dictionaries.
    sums: [u32; 4],
    /// What each record takes.
    sizes: Vec<u32>,
    lines: Vec<(usize, usize)>,
    /// The dictionary that each record was packed with.
    ids: Vec<usize>,
    parts: Vec<u32>,
}
thread_local! {
    static STATE: RefCell<State> = RefCell::new(State::default());
}

/// Room for so many bytes of text, one record on each line.
#[unsafe(no_mangle)]
pub extern "C" fn room(n: usize) -> *mut u8 {
    STATE.with_borrow_mut(|s| {
        s.text = vec![0; n];
        s.text.as_mut_ptr()
    })
}
/// Packs the text. Each half of the records is packed with what the other half taught, as records that arrive later are.
#[unsafe(no_mangle)]
pub extern "C" fn weigh() -> *const u32 {
    STATE.with_borrow_mut(|s| {
        s.weigh();
        s.sums.as_ptr()
    })
}
/// What each record takes, in the order of the text.
#[unsafe(no_mangle)]
pub extern "C" fn sizes() -> *const u32 {
    STATE.with_borrow(|s| s.sizes.as_ptr())
}
/// Which bytes of a record only this record has: how many lengths follow, then lengths, own and shared in turns.
#[unsafe(no_mangle)]
pub extern "C" fn parts(record: usize) -> *const u32 {
    STATE.with_borrow_mut(|s| {
        s.parts = vec![0];
        if let Some(&(from, to)) = s.lines.get(record) {
            let found = split(s.ids[record], &s.text[from..to]);
            s.parts.extend(found);
        }
        s.parts[0] = s.parts.len() as u32 - 1;
        s.parts.as_ptr()
    })
}

impl State {
    fn weigh(&mut self) {
        // Dictionaries come and go here as in the thread of the server that learns.
        pack::alone();
        let mut at = 0;
        self.lines.clear();
        for line in self.text.split(|&b| b == b'\n') {
            let n = line.strip_suffix(b"\r").unwrap_or(line).len();
            if n > 0 {
                self.lines.push((at, at + n));
            }
            at += line.len() + 1;
        }
        for id in std::mem::take(&mut self.ids).into_iter().collect::<std::collections::BTreeSet<_>>() {
            if id != 0 {
                pack::drop_dict(id);
            }
        }
        let halves = [self.learn(1), self.learn(0)];
        let mut out = vec![];
        (self.sizes, self.sums) = (vec![], [self.lines.len() as u32, 0, 0, 0]);
        for (i, &(from, to)) in self.lines.iter().enumerate() {
            let (v, id) = (&self.text[from..to], halves[i % 2]);
            out.clear();
            let n = if id != 0 && pack::pack(id, v, &mut out) { out.len() } else { v.len() };
            self.ids.push(id);
            self.sizes.push(n as u32);
            self.sums[1] += v.len() as u32;
            self.sums[2] += n as u32;
        }
        self.sums[3] = halves.iter().map(|&id| if id == 0 { 0 } else { pack::raw(id).len() as u32 }).sum();
    }
    /// A dictionary from every second record.
    fn learn(&self, rest: usize) -> usize {
        let mut x = Samples { all: vec![], sizes: vec![], volume: u64::MAX, out: Vec::with_capacity(ROOM) };
        for &(from, to) in self.lines.iter().skip(rest).step_by(2) {
            x.all.extend_from_slice(&self.text[from..to]);
            x.sizes.push(to - from);
        }
        if x.sizes.len() < 8 || !x.teach(0, 0) && x.out.is_empty() {
            return 0;
        }
        pack::add_dict(x.out).unwrap_or(0)
    }
}
/// How the packer cuts a record up: bytes that it writes down, and bytes that it knows already, in turns.
fn split(id: usize, v: &[u8]) -> Vec<u32> {
    if id == 0 {
        return vec![v.len() as u32];
    }
    let d = pack::raw(id);
    if phrases::is_list(d) {
        let mut b = vec![];
        if !pack::pack(id, v, &mut b) {
            return vec![v.len() as u32];
        }
        // Behind the numbers of the list and of the bytes. A short phrase saves nothing.
        let mut at = 0;
        bytes::get_var(&b, &mut at);
        bytes::get_var(&b, &mut at);
        let mut l = vec![0];
        for n in phrases::lengths(d, &b[at..]) {
            // Bytes of its own stand at even places, bytes that it knows at odd ones.
            if (n >= 4) == (l.len() % 2 == 1) {
                l.push(0);
            }
            *l.last_mut().unwrap() += n as u32;
        }
        return l;
    }
    let mut all = vec![sys::ZSTD_Sequence { offset: 0, litLength: 0, matchLength: 0, rep: 0 }; v.len() + 16];
    // SAFETY: there is room for as many as there are bytes, and the context ends here.
    let n = unsafe {
        let c = sys::ZSTD_createCCtx();
        sys::ZSTD_CCtx_setParameter(c, sys::ZSTD_cParameter::ZSTD_c_compressionLevel, 3);
        sys::ZSTD_CCtx_loadDictionary(c, d.as_ptr().cast(), d.len());
        #[allow(deprecated)]
        let n = sys::ZSTD_generateSequences(c, all.as_mut_ptr(), all.len(), v.as_ptr().cast(), v.len());
        sys::ZSTD_freeCCtx(c);
        n
    };
    // SAFETY: it only looks at the number.
    if unsafe { sys::ZSTD_isError(n) } != 0 {
        return vec![v.len() as u32];
    }
    all[..n].iter().flat_map(|x| [x.litLength, x.matchLength]).collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    fn text(n: usize) -> String {
        let mut t = String::new();
        for i in 0..n {
            let name = ["anna", "budi", "chen", "dewi"][i % 4];
            t += &format!(
                "{{\"id\":{},\"user\":\"{name}{}\",\"event\":\"page_view\",\"path\":\"/orders/{}\"}}\n",
                i * 7919,
                i * 31 % 997,
                i * 13 % 5000
            );
        }
        t
    }
    fn run(t: &str) -> (Vec<u32>, Vec<Vec<u32>>) {
        // SAFETY: the pointers are those of the functions above, and nothing else runs in this thread.
        unsafe {
            std::ptr::copy_nonoverlapping(t.as_ptr(), room(t.len()), t.len());
            let sums = std::slice::from_raw_parts(weigh(), 4).to_vec();
            let cut = |i| {
                let p = parts(i);
                std::slice::from_raw_parts(p.add(1), *p as usize).to_vec()
            };
            (sums.clone(), (0..sums[0] as usize).map(cut).collect())
        }
    }
    #[test]
    fn records_with_a_common_form_get_small() {
        let t = text(2000);
        let (sums, parts) = run(&t);
        assert_eq!((sums[0], sums[1] as usize), (2000, t.len() - 2000));
        assert!(sums[2] * 2 < sums[1], "{sums:?}");
        for (line, p) in t.lines().zip(&parts) {
            assert_eq!(p.iter().sum::<u32>() as usize, line.len(), "{line} {p:?}");
        }
        let own: u32 = parts.iter().flat_map(|p| p.iter().step_by(2)).sum();
        assert!(own * 3 < sums[1], "{own} of {sums:?}");
    }
    #[test]
    fn few_or_strange_records_do_no_harm() {
        for t in ["", "\n\n", "one", "a\r\nb\r\n", &"x\n".repeat(50), &text(9)] {
            let (sums, _) = run(t);
            assert!(sums[2] <= sums[1], "{t:?} {sums:?}");
        }
    }
}
