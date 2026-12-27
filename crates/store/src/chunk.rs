//! A shared, growing piece of memory: 16 bytes of header, then the content. Copies are only made when a piece that
//! somebody else still holds is changed, so a snapshot of a large collection costs one counter for each piece.
use crate::{gather, pack};
use std::alloc::{Layout, alloc, dealloc, handle_alloc_error, realloc};
use std::ptr::NonNull;
use std::sync::atomic::{AtomicU32, Ordering::*, fence};

#[repr(C)]
struct Head {
    refs: AtomicU32,
    len: u32,
    cap: u32,
    /// Number of entries in the low 24 bits, flags above.
    meta: AtomicU32,
}
const HEAD: usize = size_of::<Head>();
const COUNT: u32 = (1 << 24) - 1;
/// The content is packed.
pub const PACKED: u32 = 1 << 24;
/// Entries carry an expiry of their own.
pub const TIMED: u32 = 1 << 25;
/// The background pass saw this piece and nobody changed it since.
pub const COOL: u32 = 1 << 26;
/// Packing was tried and does not pay.
pub const DENSE: u32 = 1 << 27;
/// The background pass was asked to look at this string.
pub const ASKED: u32 = 1 << 28;

pub struct Chunk(NonNull<Head>);
unsafe impl Send for Chunk {}
unsafe impl Sync for Chunk {}

/// Room the allocator would give anyway: four sizes for each doubling.
pub fn good_size(n: usize) -> usize {
    if n <= 128 {
        return n.next_multiple_of(16);
    }
    n.next_multiple_of((n - 1).next_power_of_two() / 8)
}
fn layout(cap: usize) -> Layout {
    Layout::from_size_align(HEAD + cap, 8).unwrap()
}

impl Chunk {
    pub fn with_room(room: usize) -> Chunk {
        let cap = good_size(HEAD + room) - HEAD;
        assert!(cap < u32::MAX as usize, "value too large");
        // SAFETY: the layout is not empty; the header is written before use.
        unsafe {
            let p = alloc(layout(cap)) as *mut Head;
            let Some(p) = NonNull::new(p) else { handle_alloc_error(layout(cap)) };
            p.write(Head { refs: AtomicU32::new(1), len: 0, cap: cap as u32, meta: AtomicU32::new(0) });
            Chunk(p)
        }
    }
    pub fn new(b: &[u8], n: usize) -> Chunk {
        let mut c = Chunk::with_room(b.len());
        c.push(b);
        c.set_count(n);
        c
    }
    #[inline(always)]
    fn head(&self) -> &Head {
        // SAFETY: a live chunk has a valid header.
        unsafe { self.0.as_ref() }
    }
    #[inline(always)]
    fn data(&self) -> *mut u8 {
        // SAFETY: the content starts right behind the header, in the same allocation.
        unsafe { (self.0.as_ptr() as *mut u8).add(HEAD) }
    }
    #[inline(always)]
    pub fn len(&self) -> usize {
        self.head().len as usize
    }
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
    pub fn room(&self) -> usize {
        self.head().cap as usize
    }
    /// Memory of this piece with its header.
    pub fn footprint(&self) -> usize {
        HEAD + self.room()
    }
    /// The content as it is stored. See `open` for pieces that may be packed.
    #[inline(always)]
    pub fn raw(&self) -> &[u8] {
        // SAFETY: `len` bytes are always initialised.
        unsafe { std::slice::from_raw_parts(self.data(), self.len()) }
    }
    #[inline(always)]
    pub fn count(&self) -> usize {
        (self.meta() & COUNT) as usize
    }
    #[inline(always)]
    pub fn has(&self, flag: u32) -> bool {
        self.meta() & flag != 0
    }
    #[inline(always)]
    fn meta(&self) -> u32 {
        self.head().meta.load(Relaxed)
    }
    /// The content, unpacked into `tmp` when needed.
    #[inline(always)]
    pub fn open<'a>(&'a self, tmp: &'a mut Vec<u8>) -> &'a [u8] {
        if !self.has(PACKED) {
            return self.raw();
        }
        tmp.clear();
        pack::unpack(self.raw(), tmp);
        tmp
    }
    /// Length of the content when it is not packed.
    pub fn full_len(&self) -> usize {
        if self.has(PACKED) { pack::len(self.raw()) } else { self.len() }
    }
    pub fn is_shared(&self) -> bool {
        self.head().refs.load(Acquire) != 1
    }
    pub fn same(&self, o: &Chunk) -> bool {
        self.0 == o.0
    }
    pub fn into_raw(self) -> u64 {
        let p = self.0.as_ptr() as u64;
        std::mem::forget(self);
        p
    }
    /// # Safety
    /// `p` comes from `into_raw`, and the count it stands for is taken over.
    pub unsafe fn from_raw(p: u64) -> Chunk {
        Chunk(NonNull::new(p as *mut Head).expect("chunk"))
    }

    /// Makes this handle the only one, unpacked, with room for `room` bytes. Every change starts here.
    fn own(&mut self, room: usize) -> &mut Head {
        if self.has(PACKED) || self.is_shared() {
            let mut tmp = vec![];
            let meta = self.meta() & !(PACKED | COOL | DENSE);
            let b = self.open(&mut tmp);
            let mut c = Chunk::with_room(room.max(b.len()));
            c.push(b);
            // SAFETY: `c` was just made, nobody else has it.
            unsafe { *c.0.as_mut().meta.get_mut() = meta };
            *self = c;
        } else if room > self.room() {
            // A growing piece gets a little more than it needs, large ones an eighth.
            let cap = good_size(HEAD + room + if room > 4096 { room / 8 } else { 0 }) - HEAD;
            assert!(cap < u32::MAX as usize, "value too large");
            // SAFETY: allocated with the same layout; the only handle is `self`.
            unsafe {
                let p = realloc(self.0.as_ptr() as *mut u8, layout(self.room()), HEAD + cap) as *mut Head;
                let Some(mut p) = NonNull::new(p) else { handle_alloc_error(layout(cap)) };
                p.as_mut().cap = cap as u32;
                self.0 = p;
            }
        }
        // SAFETY: the count is 1 and we hold `&mut`.
        let h = unsafe { self.0.as_mut() };
        *h.meta.get_mut() &= !(COOL | DENSE);
        h
    }
    pub fn unpack(&mut self) {
        if self.has(PACKED) {
            self.own(0);
        }
    }
    pub fn set_count(&mut self, n: usize) {
        debug_assert!(n <= COUNT as usize);
        let h = self.own(0);
        let m = h.meta.get_mut();
        *m = *m & !COUNT | n as u32;
    }
    /// Flags that do not change the content. The caller holds the lock of the key.
    pub fn mark(&self, flag: u32, on: bool) {
        let m = &self.head().meta;
        if on {
            m.fetch_or(flag, Relaxed)
        } else {
            m.fetch_and(!flag, Relaxed)
        };
    }
    pub fn push(&mut self, b: &[u8]) {
        let n = if self.has(PACKED) { self.full_len() } else { self.len() };
        self.own(n + b.len());
        // SAFETY: `own` made the room and the handle is the only one.
        unsafe {
            std::ptr::copy_nonoverlapping(b.as_ptr(), self.data().add(n), b.len());
            self.0.as_mut().len = (n + b.len()) as u32;
        }
    }
    /// The content for changes that keep the length.
    pub fn bytes_mut(&mut self) -> &mut [u8] {
        self.own(0);
        // SAFETY: the only handle, `len` bytes are initialised.
        unsafe { std::slice::from_raw_parts_mut(self.data(), self.len()) }
    }
    /// Appends zeros until the content has `n` bytes.
    pub fn grow_to(&mut self, n: usize) {
        let old = self.full_len();
        if n > old {
            self.own(n);
            // SAFETY: room was made.
            unsafe {
                std::ptr::write_bytes(self.data().add(old), 0, n - old);
                self.0.as_mut().len = n as u32;
            }
        }
    }
    /// Replaces `del` bytes at `at` by the pieces of `ins`.
    pub fn splice(&mut self, at: usize, del: usize, ins: &[&[u8]]) {
        let add: usize = ins.iter().map(|b| b.len()).sum();
        self.unpack();
        let old = self.len();
        assert!(at + del <= old);
        let new = old - del + add;
        self.own(new);
        // SAFETY: inside the room made above; the tail moves first.
        unsafe {
            let p = self.data().add(at);
            std::ptr::copy(p.add(del), p.add(add), old - at - del);
            let mut q = p;
            for b in ins {
                std::ptr::copy_nonoverlapping(b.as_ptr(), q, b.len());
                q = q.add(b.len());
            }
            self.0.as_mut().len = new as u32;
        }
        self.shrink();
    }
    fn shrink(&mut self) {
        let want = good_size(HEAD + self.len()) - HEAD;
        if want * 2 < self.room() {
            let mut c = Chunk::with_room(self.len());
            c.push(self.raw());
            // SAFETY: `c` was just made.
            unsafe { *c.0.as_mut().meta.get_mut() = self.meta() };
            *self = c;
        }
    }
    /// A copy without spare room in a better place, if there is one, see `gather`.
    pub fn moved(&self) -> Option<Chunk> {
        let cap = good_size(HEAD + self.len()) - HEAD;
        let p = gather::BETTER.get()?(self.0.as_ptr() as *const u8, layout(cap).size())?.cast::<Head>();
        let (len, meta) = (self.len() as u32, AtomicU32::new(self.meta()));
        // SAFETY: nobody else knows the room, and it has the size that `drop` will name.
        unsafe {
            p.write(Head { refs: AtomicU32::new(1), len, cap: cap as u32, meta });
            std::ptr::copy_nonoverlapping(self.data(), p.add(1).as_ptr() as *mut u8, self.len());
        }
        Some(Chunk(p))
    }
    /// The packed copy of this piece, or None when that does not pay.
    pub fn packed(&self, dict: usize) -> Option<Chunk> {
        let mut out = vec![];
        if self.has(PACKED) || !pack::pack(dict, self.raw(), &mut out) {
            return None;
        }
        let mut c = Chunk::new(&out, 0);
        // SAFETY: `c` was just made.
        unsafe { *c.0.as_mut().meta.get_mut() = self.meta() & !COOL | PACKED };
        if c.footprint() * 8 > self.footprint() * 7 { None } else { Some(c) }
    }
}
impl Clone for Chunk {
    fn clone(&self) -> Chunk {
        self.head().refs.fetch_add(1, Relaxed);
        Chunk(self.0)
    }
}
impl Drop for Chunk {
    fn drop(&mut self) {
        if self.head().refs.fetch_sub(1, Release) == 1 {
            fence(Acquire);
            // SAFETY: the last handle is gone.
            unsafe { dealloc(self.0.as_ptr() as *mut u8, layout(self.room())) }
        }
    }
}

/// What small collections (a vector of bytes) and pieces of large ones have in common.
pub trait Buf {
    fn splice_at(&mut self, at: usize, del: usize, ins: &[&[u8]]);
}
impl Buf for Chunk {
    fn splice_at(&mut self, at: usize, del: usize, ins: &[&[u8]]) {
        self.splice(at, del, ins)
    }
}
impl Buf for Vec<u8> {
    fn splice_at(&mut self, at: usize, del: usize, ins: &[&[u8]]) {
        let (add, old): (usize, usize) = (ins.iter().map(|b| b.len()).sum(), self.len());
        if add > del {
            self.resize(old + add - del, 0);
        }
        self.copy_within(at + del..old, at + add);
        let mut q = at;
        for b in ins {
            self[q..q + b.len()].copy_from_slice(b);
            q += b.len();
        }
        self.truncate(old + add - del);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn splices_like_a_vector() {
        let mut r = crate::bytes::Rng::new(7);
        let (mut a, mut b, mut c) = (Chunk::new(&[], 0), vec![], vec![]);
        let mut kept: Vec<(Chunk, Vec<u8>)> = vec![];
        for i in 0..20_000 {
            let at = r.below(b.len() as u64 + 1) as usize;
            let del = r.below((b.len() - at).min(90) as u64 + 1) as usize;
            let ins: Vec<u8> = (0..r.below(if b.len() > 3000 { 40 } else { 100 })).map(|x| (x + i) as u8).collect();
            a.splice(at, del, &[&ins[..ins.len() / 2], &ins[ins.len() / 2..]]);
            Vec::splice(&mut b, at..at + del, ins.iter().copied());
            c.splice_at(at, del, &[&ins]);
            assert!(a.raw() == b && b == c);
            if i % 500 == 0 {
                kept.push((a.clone(), b.clone()));
                if let Some(p) = a.packed(0) {
                    a = p;
                }
            }
        }
        assert!(kept.iter().all(|(a, b)| a.raw() == b));
    }
}
