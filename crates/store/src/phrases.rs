//! Small values as a row of numbers: each one stands for a phrase that the server learned from its own data, or for
//! bytes that came earlier in the same value. To read a value is one short copy for each number, a fraction of the work
//! of a general decoder. A number has one byte (the phrases used most) or two:
//!   0ppppppp                    phrase p
//!   1ppppppp 0ppppppp           phrase 128 + p, the lower seven bits first
//!   1ddddddd 1lllllDD           l + 4 bytes from d bytes back in this value, D are the upper bits of d
use std::mem::MaybeUninit;

/// The longest phrase, and the longest piece from earlier in the value.
pub(crate) const LONGEST: usize = 64;
/// So many phrases take one byte, and so many more take two.
const FEW: usize = 128;
const MANY: usize = 16384;
pub(crate) const MOST: usize = FEW + MANY;
/// A piece of the value itself: how far back it begins (9 bits) and its length less `LEAST` (5 bits), above this bit.
const BACK: usize = 0x8000;
const FAR: usize = 511;
const LEAST: usize = 4;
const STRETCH: usize = LEAST + 31;
/// A copy takes so many bytes at once, twice when it has to.
const STEP: usize = 32;
/// What a list of phrases begins with. No dictionary of zstd begins like this.
const MARK: &[u8; 4] = b"phr1";
/// Room behind the end that `read` writes to.
pub(crate) const SPARE: usize = 5 * LONGEST;

/// Whether these bytes are a list of phrases.
pub(crate) fn is_list(raw: &[u8]) -> bool {
    raw.starts_with(MARK)
}
/// The lengths of the pieces of a packed value, in order. Only the page of the project shows them.
#[allow(dead_code)]
pub(crate) fn lengths(raw: &[u8], b: &[u8]) -> Vec<usize> {
    let (mut i, mut l) = (0, vec![]);
    while i < b.len() {
        let x = b[i] as usize | (*b.get(i + 1).unwrap_or(&0) as usize) << 8;
        let two = x & 0x80 != 0;
        i += 1 + two as usize;
        l.push(match x {
            _ if !two => raw[6 + (x & 0x7f)] as usize,
            _ if x < BACK => raw[6 + FEW + (x & 0x7f | x >> 8 << 7)] as usize,
            _ => (x >> 10 & 31) + LEAST,
        });
    }
    l
}
/// The number for a phrase: two bytes, or one if it is below `FEW`.
fn number(id: usize) -> usize {
    if id < FEW { id } else { (id - FEW) & 0x7f | 0x80 | (id - FEW) >> 7 << 8 }
}
/// The phrases, for reading.
pub(crate) struct Phrases<'a> {
    /// For each number: where its phrase begins, above the length in the lowest byte. A number with two bytes is its own
    /// place, so half of the table stays empty, in runs of 512 bytes.
    at: Box<[u32]>,
    /// All of them, and `SPARE` more bytes.
    text: &'a [u8],
}
impl<'a> Phrases<'a> {
    /// `raw`: the mark, their number, their lengths, their bytes, and `SPARE` more.
    pub(crate) fn new(raw: &'a [u8]) -> Option<Phrases<'a>> {
        let n = u16::from_le_bytes(*raw.strip_prefix(MARK)?.first_chunk()?) as usize;
        let (lens, text) = raw[6..].split_at_checked(n)?;
        let sum = lens.iter().map(|n| *n as usize).sum::<usize>();
        if n > MOST || sum + SPARE != text.len() || lens.iter().any(|n| *n as usize > LONGEST) {
            return None;
        }
        let mut at = vec![0; (number(n.max(1) - 1) + 1).next_power_of_two()].into_boxed_slice();
        let mut from = 0;
        for (id, n) in lens.iter().enumerate() {
            at[number(id)] = (from << 8) | *n as u32;
            from += *n as u32;
        }
        Some(Phrases { at, text })
    }
    /// Bytes beside the list itself.
    pub(crate) fn weight(&self) -> usize {
        size_of_val(&self.at[..])
    }
    /// Reads a value of `n` bytes into `out`, which has `SPARE` more. False when it is none.
    pub(crate) fn read(&self, b: &[u8], out: &mut [MaybeUninit<u8>], n: usize) -> bool {
        assert!(out.len() >= n + SPARE);
        let (mut i, mut o) = (0, 0);
        // Four numbers at a time: they have at most eight bytes, and what they stand for at most `4 * LONGEST`.
        while o <= n {
            let rest = &b[i..];
            let Some(x) = rest.first_chunk() else {
                let mut x = head(rest);
                let mut left = rest.len();
                while left > 0 && o <= n {
                    // SAFETY: `o` is at most `n`, and `out` has `SPARE` more.
                    let Some(len) = (unsafe { self.step(x as usize, out.as_mut_ptr(), o) }) else { return false };
                    let two = x as usize >> 7 & 1;
                    if two == left {
                        // The second byte is missing.
                        return false;
                    }
                    (o, left, x) = (o + len, left - 1 - two, x >> (8 << two));
                }
                return left == 0 && o == n;
            };
            let mut x = u64::from_le_bytes(*x);
            for _ in 0..4 {
                // SAFETY: at most `n + 3 * LONGEST` bytes are there already, and `out` has `SPARE` more than `n`.
                let Some(len) = (unsafe { self.step(x as usize, out.as_mut_ptr(), o) }) else { return false };
                o += len;
                let two = x & 0x80 != 0;
                i += 1 + two as usize;
                x = if two { x >> 16 } else { x >> 8 };
            }
        }
        false
    }
    /// Writes what the first number in `x` stands for to the place `o` of `out`, and tells its length. None when it goes
    /// back too far.
    ///
    /// # Safety
    /// There is room for `2 * STEP` bytes from `o` on.
    #[inline(always)]
    unsafe fn step(&self, x: usize, out: *mut MaybeUninit<u8>, o: usize) -> Option<usize> {
        type Piece = [MaybeUninit<u8>; STEP];
        // The first byte decides about the second one with its sign.
        let x = x & x as i8 as u16 as usize;
        let a = self.at[x & (self.at.len() - 1)] as usize;
        let back = x >= BACK;
        let far = if back { x & 0x7f | x >> 1 & 0x180 } else { 0 };
        let len = if back { (x >> 10 & 31) + LEAST } else { a & 0xff };
        // One question for the processor to guess, and it is always no.
        if back & ((far > o) | (len > far)) {
            return None;
        }
        // SAFETY: a phrase has `SPARE` bytes behind it, and what is behind a piece of the value lies in `out`, whether it
        // was written or not: the first `len` bytes were. Both copies end before `o + 2 * STEP`, and no length is larger.
        unsafe {
            let to = out.add(o);
            let s =
                if back { to.sub(far) as *const _ } else { self.text.as_ptr().add(a >> 8) as *const MaybeUninit<u8> };
            (to as *mut Piece).write_unaligned((s as *const Piece).read_unaligned());
            if len > STEP {
                (to.add(STEP) as *mut Piece).write_unaligned((s.add(STEP) as *const Piece).read_unaligned());
            }
        }
        Some(len)
    }
}

fn mix(x: u64) -> u64 {
    let x = x.wrapping_mul(0x9E37_79B9_7F4A_7C15);
    x ^ x >> 32
}
fn head(b: &[u8]) -> u64 {
    match b.first_chunk() {
        Some(x) => u64::from_le_bytes(*x),
        // Two pieces that overlap, or the first, the middle and the last byte.
        None if b.len() >= 4 => {
            let (a, z) = (b.first_chunk().unwrap(), b.last_chunk().unwrap());
            u32::from_le_bytes(*a) as u64 | (u32::from_le_bytes(*z) as u64) << (8 * (b.len() - 4))
        }
        None if b.is_empty() => 0,
        None => {
            b[0] as u64
                | (b[b.len() / 2] as u64) << (8 * (b.len() / 2))
                | (b[b.len() - 1] as u64) << (8 * (b.len() - 1))
        }
    }
}
/// Where a search in `three` and `four` begins.
fn place(x: u32) -> usize {
    (x.wrapping_mul(0x9E37_79B1) >> 20) as usize
}
/// So many bytes are the same at the beginning.
fn same(a: &[u8], b: &[u8]) -> usize {
    let most = a.len().min(b.len());
    let mut n = 0;
    while n + 8 <= most {
        let x =
            u64::from_le_bytes(a[n..n + 8].try_into().unwrap()) ^ u64::from_le_bytes(b[n..n + 8].try_into().unwrap());
        if x != 0 {
            return n + x.trailing_zeros() as usize / 8;
        }
        n += 8;
    }
    n + a[n..most].iter().zip(&b[n..most]).take_while(|(a, b)| a == b).count()
}
/// The phrases, for writing. They are in order, so the longest one that a text begins with is the last one that is not
/// behind the text, or one that this one begins with.
pub(crate) struct Finder<'a> {
    text: &'a [u8],
    /// For each phrase: where it begins and its length, and the longest one that it begins with.
    all: Vec<(u32, u16, u16)>,
    /// For the first two bytes: their phrase, or that of the first one.
    two: Box<[u16; 1 << 16]>,
    /// Phrases of three bytes: these, a 1 above them, and the number. Four of them share a place.
    three: Box<[[(u32, u16); WAYS]; PLACES]>,
    /// What begins with the same four bytes: these, then where its part of `heads` begins and how long that is.
    four: Box<[[(u32, u16, u16); WAYS]; PLACES]>,
    /// Up to eight bytes that phrases begin with, the first one highest, in order.
    heads: Vec<u64>,
    tails: Vec<Head>,
    /// Phrases of more than eight bytes in order: the eight bytes after the first eight, and the number.
    long: Vec<(u64, u16)>,
}
/// All of a place are compared at once: a search that stops at the right one costs the processor a wrong guess.
const WAYS: usize = 4;
const PLACES: usize = 1 << 12;
/// So many heads are compared at once.
const ROW: usize = 8;
/// What is known about eight bytes at the beginning.
#[derive(Clone, Copy, Default)]
struct Head {
    /// Their number, if they are fewer than eight.
    len: u8,
    /// The longest phrase when the first four, five, six, seven or all of them fit.
    fits: [u16; 5],
    /// The longer phrases: where they begin in `long`, and how many.
    long: (u16, u16),
}
/// The first eight bytes as a number in the order of the bytes.
fn order(b: &[u8]) -> u64 {
    head(b).swap_bytes()
}
/// One step through a value.
#[derive(Clone, Copy)]
pub(crate) enum Part {
    Phrase(u32),
    Back(u32),
}
/// The number for a piece of the value.
fn piece(far: usize, len: usize) -> Part {
    Part::Back((BACK | (len - LEAST) << 10 | (far & 0x180) << 1 | 0x80 | far & 0x7f) as u32)
}
/// How a value is cut. What it takes to find that stays for the next one.
#[derive(Default)]
pub(crate) struct Cut {
    /// For every place: the last one before it with the same four bytes, plus 1.
    before: Vec<u16>,
    known: Vec<Place>,
    pub(crate) parts: Vec<(u32, Part)>,
}
/// So many bytes of a value are worth one byte of the short form.
const WORTH: i16 = 3;
/// So many phrases that fit at a place are tried: when a list is learned, for a value, and when there is much to do.
const LEARNING: usize = 3;
pub(crate) const CAREFUL: usize = 2;
pub(crate) const QUICK: usize = 1;
/// What is known about a place in a value.
#[derive(Clone, Copy, Default)]
struct Place {
    /// The longest phrase that fits, 0 when nobody asked yet.
    len: u8,
    /// The length of a piece from earlier, and how far back it is.
    back: u8,
    id: u16,
    far: u16,
    gain: i16,
}
impl<'a> Finder<'a> {
    pub(crate) fn new(raw: &'a [u8]) -> Option<Finder<'a>> {
        let n = u16::from_le_bytes(*raw.strip_prefix(MARK)?.first_chunk()?) as usize;
        let (sizes, text) = raw[6..].split_at_checked(n)?;
        let mut f = Finder {
            text,
            all: vec![],
            two: vec![0; 1 << 16].into_boxed_slice().try_into().unwrap(),
            three: vec![[(0, 0); WAYS]; PLACES].into_boxed_slice().try_into().unwrap(),
            four: vec![[(0, 0, 0); WAYS]; PLACES].into_boxed_slice().try_into().unwrap(),
            heads: vec![],
            tails: vec![],
            long: vec![],
        };
        let mut at = 0;
        for n in sizes {
            text.get(at..at + *n as usize)?;
            f.all.push((at as u32, *n as u16, 0));
            at += *n as usize;
        }
        let phrase = |id: usize| &text[f.all[id].0 as usize..][..f.all[id].1 as usize];
        let mut sorted: Vec<usize> = (0..n).filter(|id| f.all[*id].1 > 0).collect();
        sorted.sort_unstable_by(|a, b| phrase(*a).cmp(phrase(*b)));
        // Those that the present one begins with, the longest last.
        let mut open: Vec<usize> = vec![];
        let mut ups = vec![0; n];
        let mut one = [None; 256];
        for &id in &sorted {
            let p = phrase(id);
            while open.last().is_some_and(|x| !p.starts_with(phrase(*x))) {
                open.pop();
            }
            ups[id] = open.last().map_or(id, |x| *x) as u16;
            open.push(id);
            if p.len() == 1 {
                one[p[0] as usize] = Some(id as u16);
            }
            let fits = |n: usize| open.iter().rev().find(|x| phrase(**x).len() <= n).map_or(0, |x| *x as u16);
            if p.len() == 3 {
                // One that finds no room is not used.
                let x = head(p) as u32 | 1 << 24;
                if let Some(free) = f.three[place(x)].iter_mut().find(|x| x.0 == 0) {
                    *free = (x, id as u16);
                }
            } else if p.len() > 3 {
                let short = &p[..p.len().min(8)];
                let fits = [4, 5, 6, 7, 8].map(fits);
                let same = f.heads.last() == Some(&order(short))
                    && f.tails.last().is_some_and(|x| x.len as usize == short.len());
                if !same {
                    let x = head(&p[..4]) as u32;
                    if let Some(slot) = f.four[place(x)].iter_mut().find(|s| s.2 == 0 || s.0 == x) {
                        if slot.2 == 0 {
                            *slot = (x, f.heads.len() as u16, 0);
                        }
                        slot.2 += 1;
                    }
                    f.heads.push(order(short));
                    f.tails.push(Head { len: short.len() as u8, fits, long: (f.long.len() as u16, 0) });
                }
                if p.len() > 8 {
                    f.tails.last_mut().unwrap().long.1 += 1;
                    f.long.push((order(&p[8..]), id as u16));
                }
            }
        }
        f.heads.extend([u64::MAX; ROW]);
        for (i, x) in f.two.iter_mut().enumerate() {
            *x = one[i & 0xff]?;
        }
        for &id in sorted.iter().filter(|x| f.all[**x].1 == 2) {
            f.two[head(&text[f.all[id].0 as usize..][..2]) as usize] = id as u16;
        }
        f.all.iter_mut().zip(ups).for_each(|(x, up)| x.2 = up);
        Some(f)
    }
    /// The longest phrase that `b` begins with: its length and number.
    #[inline(always)]
    fn longest(&self, b: &[u8]) -> (u32, u32) {
        let x = head(b);
        let (mut from, mut many) = (0, 0);
        for &(key, at, n) in &self.four[place(x as u32)] {
            // An empty one looks like four zeros, and adds nothing.
            let same = ((key == x as u32) as u16).wrapping_neg();
            from |= at & same;
            many |= n & same;
        }
        if many != 0 && b.len() >= 4 {
            let key = x.swap_bytes();
            let heads = &self.heads[from as usize..];
            let i = if many as usize <= ROW {
                let row: &[u64; ROW] = heads.first_chunk().unwrap();
                (0..ROW).map(|i| ((row[i] <= key) & (i < many as usize)) as usize).sum()
            } else {
                heads[..many as usize].partition_point(|h| *h <= key)
            };
            // The first one may be behind the text: it still has the same four bytes.
            let i = i.max(1) - 1;
            let t = &self.tails[from as usize + i];
            let fit = ((heads[i] ^ key).leading_zeros() as usize / 8).min(b.len()).min(t.len as usize);
            let mut id = t.fits[fit - 4];
            if fit == 8 && t.long.1 != 0 {
                id = self.longer(b, t.long, id);
            }
            return (self.all[id as usize].1 as u32, id as u32);
        }
        // At most three bytes.
        let mut id = self.two[x as usize & 0xffff];
        let x = x as u32 & 0xff_ffff | 1 << 24;
        for &(key, three) in &self.three[place(x)] {
            id ^= (id ^ three) & ((key == x) as u16).wrapping_neg();
        }
        // Behind the end there are zeros, which may be a part of the phrase.
        while self.all[id as usize].1 as usize > b.len() {
            id = self.all[id as usize].2;
        }
        (self.all[id as usize].1 as u32, id as u32)
    }
    /// The longest one of those with the same first eight bytes, or `id`.
    fn longer(&self, b: &[u8], (from, many): (u16, u16), id: u16) -> u16 {
        let long = &self.long[from as usize..][..many as usize];
        let rest = &b[8..];
        let key = order(rest);
        let phrase =
            |id: u16| &self.text[self.all[id as usize].0 as usize + 8..][..self.all[id as usize].1 as usize - 8];
        // The last one that is not behind the key. The processor cannot guess the way there, so it has none to guess.
        let (mut i, mut n) = (0, long.len());
        while n > 1 {
            let half = n / 2;
            i += half & ((long[i + half].0 <= key) as usize).wrapping_neg();
            n -= half;
        }
        if long[i].0 == key {
            // More than one may have these bytes as well.
            i = long[..=i].partition_point(|x| x.0 < key || phrase(x.1) <= rest).wrapping_sub(1);
        }
        let Some(&(_, mut last)) = long.get(i).filter(|x| x.0 <= key) else { return id };
        let fit = same(phrase(last), rest) + 8;
        while self.all[last as usize].1 as usize > fit {
            last = self.all[last as usize].2;
        }
        last
    }
    /// What fits best at a place, and what that is worth.
    #[inline(always)]
    fn at(&self, v: &[u8], at: usize, before: &[u16], known: &mut [Place]) -> Place {
        let k = known[at];
        if k.len != 0 {
            return k;
        }
        let (len, id) = self.longest(&v[at..]);
        let mut k = Place {
            len: len as u8,
            back: 0,
            id: id as u16,
            far: 0,
            gain: len as i16 - WORTH * (1 + (id >= FEW as u32) as i16),
        };
        let from = *before.get(at).unwrap_or(&0) as usize;
        if from != 0 && at + 1 - from <= FAR {
            let far = at + 1 - from;
            let len = same(&v[from - 1..], &v[at..]).min(STRETCH).min(far);
            if len >= LEAST {
                (k.back, k.far, k.gain) = (len as u8, far as u16, k.gain.max(len as i16 - 2 * WORTH));
            }
        }
        known[at] = k;
        k
    }
    fn look_back(&self, v: &[u8], c: &mut Cut) {
        assert!(v.len() < 1 << 16);
        let mut seen = [0u16; 1024];
        c.before.clear();
        c.before.resize(v.len(), 0);
        for ((i, x), b) in v.windows(4).enumerate().zip(&mut c.before) {
            let x = u32::from_le_bytes([x[0], x[1], x[2], x[3]]);
            *b = std::mem::replace(&mut seen[(x.wrapping_mul(0x9E37_79B1) >> 22) as usize], i as u16 + 1);
        }
    }
    /// Finds a way through `v` that takes few bytes: at each place it looks one step ahead, for so many phrases.
    pub(crate) fn cut(&self, v: &[u8], tries: usize, c: &mut Cut) {
        c.parts.clear();
        self.look_back(v, c);
        c.known.clear();
        c.known.resize(v.len() + 1, Place::default());
        // Behind the end: nothing is better.
        c.known[v.len()] = Place { len: 1, gain: 2 * WORTH, ..Place::default() };
        let mut at = 0;
        while at < v.len() {
            let k = self.at(v, at, &c.before, &mut c.known);
            let (mut len, mut id) = (k.len as usize, k.id as u32);
            let mut best = (i16::MIN, 0, Part::Phrase(0));
            if k.back != 0 {
                let len = k.back as usize;
                best = (
                    len as i16 - 2 * WORTH + self.at(v, at + len, &c.before, &mut c.known).gain,
                    len,
                    piece(k.far as usize, len),
                );
            }
            for _ in 0..tries {
                let gain = len as i16 - WORTH * (1 + (id >= FEW as u32) as i16)
                    + self.at(v, at + len, &c.before, &mut c.known).gain;
                if gain > best.0 {
                    best = (gain, len, Part::Phrase(id));
                }
                if len == 1 {
                    break;
                }
                id = self.all[id as usize].2 as u32;
                len = self.all[id as usize].1 as usize;
            }
            c.parts.push((best.1 as u32, best.2));
            at += best.1;
        }
    }
    /// Appends the short form of `v`.
    pub(crate) fn write(&self, v: &[u8], tries: usize, c: &mut Cut, out: &mut Vec<u8>) {
        self.cut(v, tries, c);
        let from = out.len();
        out.resize(from + 2 * c.parts.len(), 0);
        let mut at = from;
        for &(_, p) in &c.parts {
            let x = match p {
                Part::Phrase(id) => number(id as usize) as u32,
                Part::Back(x) => x,
            };
            // A number of one byte has a zero above it, which the next one covers.
            out[at..at + 2].copy_from_slice(&(x as u16).to_le_bytes());
            at += 1 + (x as usize >> 7 & 1);
        }
        out.truncate(at);
    }
}

/// Phrases have at most so many bytes on average.
const AVERAGE: usize = 10;
/// Learns up to `most` phrases from values that lie one after the other in `all`, of which `enough` bytes are used. Two
/// that often follow each other become a longer one, round after round. None when most of the data is in values that are
/// too long for phrases.
pub(crate) fn learn(all: &[u8], sizes: &[usize], enough: usize, most: usize) -> Option<Vec<u8>> {
    use std::collections::HashMap;
    type Map<V> = HashMap<u64, V, std::hash::BuildHasherDefault<Same>>;
    #[derive(Default)]
    struct Same(u64);
    impl std::hash::Hasher for Same {
        fn finish(&self) -> u64 {
            self.0
        }
        fn write(&mut self, _: &[u8]) {}
        fn write_u64(&mut self, x: u64) {
            self.0 = x
        }
    }
    let hash = |b: &[u8]| b.chunks(8).fold(b.len() as u64, |h, c| mix(h.rotate_left(23) ^ head(c)));
    const ROUNDS: usize = 8;
    /// Without new pairs: which ones are used most?
    const LAST: usize = 2;
    let most = most.clamp(512, MOST);
    let mut at = 0;
    let mut l: Vec<&[u8]> =
        sizes.iter().map(|n| (&all[at..at + n], at += n).0).filter(|v| v.len() <= crate::pack::SMALL).collect();
    let sum: usize = l.iter().map(|v| v.len()).sum();
    if sum < all.len() / 2 || sum == 0 {
        return None;
    }
    // From everywhere in the samples.
    let every = sum.div_ceil(enough);
    l = l.into_iter().step_by(every).collect();
    let (all, sizes) = (&l.concat()[..], l.iter().map(|v| v.len()).collect::<Vec<_>>());
    // What each phrase was worth at best. One that a longer one replaced stays: new data may not have that one.
    let mut worth: Map<(u64, u32, u32)> = Map::default();
    let singles: Vec<u8> = (0..=255).collect();
    let mut raw = [&MARK[..], &256u16.to_le_bytes(), &[1; 256], &singles].concat();
    let mut c = Cut::default();
    for round in 0..ROUNDS {
        let f = Finder::new(&raw).unwrap();
        let mut n: Map<(u32, u32, u32)> = Map::default();
        let mut at = 0;
        for size in &sizes {
            let end = at + size;
            f.cut(&all[at..end], LEARNING, &mut c);
            let mut before = None;
            for &(len, p) in &c.parts {
                let to = at + len as usize;
                if let Part::Phrase(_) = p {
                    let mut note = |from: usize| {
                        n.entry(hash(&all[from..to])).or_insert((0, from as u32, (to - from) as u32)).0 += 1;
                    };
                    note(at);
                    if let Some(from) = before.filter(|from| to - from <= LONGEST && round + LAST < ROUNDS) {
                        note(from);
                    }
                    before = Some(at);
                } else {
                    before = None;
                }
                at = to;
            }
        }
        for (h, &(count, at, len)) in n.iter().filter(|x| x.1.0 >= 3 && x.1.2 > 1) {
            let w = worth.entry(*h).or_insert((0, at, len));
            w.0 = w.0.max(count as u64 * (len as u64 - 1));
        }
        let mut l: Vec<_> = worth.values().copied().collect();
        l.sort_unstable_by_key(|x| (std::cmp::Reverse(x.0), x.1));
        // Long ones take memory too.
        let mut room = most * AVERAGE;
        l.retain(|x| (room > x.2 as usize, room = room.saturating_sub(x.2 as usize)).0);
        l.truncate(most - 256);
        // The ones used most come first.
        let used = |at: u32, len: u32| n.get(&hash(&all[at as usize..(at + len) as usize])).map_or(0, |x| x.0);
        let mut rows: Vec<(u32, u32, u32)> = l.iter().map(|&(_, at, len)| (used(at, len), at, len)).collect();
        for b in 0..=255u8 {
            rows.push((n.get(&hash(&[b])).map_or(0, |x| x.0), u32::MAX - b as u32, 1));
        }
        rows.sort_unstable_by_key(|x| (std::cmp::Reverse(x.0), x.1));
        raw = [&MARK[..], &(rows.len() as u16).to_le_bytes()].concat();
        raw.extend(rows.iter().map(|x| x.2 as u8));
        for &(_, at, len) in &rows {
            if at > u32::MAX - 256 {
                raw.push((u32::MAX - at) as u8);
            } else {
                raw.extend_from_slice(&all[at as usize..(at + len) as usize]);
            }
        }
    }
    Some(raw)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::mem::MaybeUninit;
    struct Random(u64);
    impl Random {
        fn below(&mut self, n: u64) -> u64 {
            self.0 ^= self.0 << 13;
            self.0 ^= self.0 >> 7;
            self.0 ^= self.0 << 17;
            self.0 % n
        }
        fn word(&mut self, letters: u64, most: u64) -> Vec<u8> {
            (0..1 + self.below(most)).map(|_| self.below(letters) as u8).collect()
        }
        fn record(&mut self) -> Vec<u8> {
            let city = ["Jakarta", "Bandung", "Surabaya", "Medan"][self.below(4) as usize];
            let (id, at) = (self.below(1 << 40), 1_700_000_000 + self.below(1 << 24));
            let name = String::from_utf8(self.word(26, 9).iter().map(|b| b + b'a').collect()).unwrap();
            format!(r#"{{"id":{id},"name":"{name}","mail":"{name}@example.com","city":"{city}","at":{at},"tags":["new","{city}"]}}"#).into()
        }
    }
    fn read(p: &Phrases, b: &[u8], n: usize) -> Option<Vec<u8>> {
        let mut out = vec![MaybeUninit::new(0u8); n + SPARE];
        // SAFETY: all of it has been written.
        p.read(b, &mut out, n).then(|| out[..n].iter().map(|b| unsafe { b.assume_init() }).collect())
    }
    #[test]
    fn the_longest_phrase_is_found() {
        let mut r = Random(88172645463325252);
        for letters in [2, 3, 20] {
            // Zero is a letter too: what is behind the end of a text looks like it.
            let mut l: Vec<Vec<u8>> = (0..=255).map(|b| vec![b]).collect();
            l.extend((0..3000).map(|i| r.word(letters, if i % 2 == 0 { 9 } else { LONGEST as u64 })));
            l.sort();
            l.dedup();
            let mut raw = [&MARK[..], &(l.len() as u16).to_le_bytes()].concat();
            raw.extend(l.iter().map(|x| x.len() as u8));
            raw.extend(l.concat());
            let f = Finder::new(&raw).unwrap();
            let mut missed = 0;
            for i in 0..20000 {
                // Half of the texts begin with a phrase.
                let mut b = if i % 2 == 0 { l[i / 2 % l.len()].clone() } else { vec![] };
                b.extend(r.word(letters, 70));
                b.truncate(if i % 3 == 0 { 1 + i / 3 % 12 } else { 99 });
                let (len, id) = f.longest(&b);
                let right =
                    (1..=b.len().min(LONGEST)).rev().find(|n| l.binary_search(&b[..*n].to_vec()).is_ok()).unwrap();
                assert!(b.starts_with(&l[id as usize]) && l[id as usize].len() == len as usize, "{b:?}");
                missed += (len as usize != right) as usize;
            }
            // Some find no room in the tables.
            assert!(missed < 200, "{missed} of 20000 with {letters} letters");
        }
    }
    #[test]
    fn a_value_comes_back() {
        let mut r = Random(42);
        let l: Vec<Vec<u8>> = (0..4000).map(|_| r.record()).collect();
        let sizes: Vec<usize> = l.iter().map(|v| v.len()).collect();
        for most in [600, MOST] {
            let list = learn(&l.concat(), &sizes, 1 << 20, most).unwrap();
            let whole = [&list[..], &[0; SPARE]].concat();
            let (f, p, mut c) = (Finder::new(&list).unwrap(), Phrases::new(&whole).unwrap(), Cut::default());
            for tries in [QUICK, CAREFUL] {
                let (mut long, mut short) = (0, 0);
                for i in 0..3000 {
                    // Data like the samples, data that is nothing like them, and very short values.
                    let v = match i % 4 {
                        0 | 1 => r.record(),
                        2 => r.word(256, 900),
                        _ => r.record()[..i % 29].to_vec(),
                    };
                    let mut b = vec![];
                    f.write(&v, tries, &mut c, &mut b);
                    assert_eq!(read(&p, &b, v.len()).as_ref(), Some(&v));
                    // A value of another length is none.
                    assert_eq!(read(&p, &b, v.len() + 1), None);
                    assert!(v.is_empty() || read(&p, &b, v.len() - 1).is_none());
                    if i % 4 < 2 {
                        (long, short) = (long + v.len(), short + b.len());
                    }
                }
                assert!(short * 3 < long, "{long} bytes became {short} with {most} phrases");
            }
        }
    }
    #[test]
    fn foreign_bytes_are_refused_or_read() {
        let mut r = Random(7);
        let l: Vec<Vec<u8>> = (0..300).map(|_| r.record()).collect();
        let list = learn(&l.concat(), &l.iter().map(|v| v.len()).collect::<Vec<_>>(), 1 << 20, 700).unwrap();
        let whole = [&list[..], &[0; SPARE]].concat();
        let (f, p, mut c) = (Finder::new(&list).unwrap(), Phrases::new(&whole).unwrap(), Cut::default());
        for i in 0..100_000 {
            let mut b = vec![];
            if i % 2 == 0 {
                b = r.word(256, 40);
            } else {
                f.write(&l[i % 300], CAREFUL, &mut c, &mut b);
                let at = r.below(b.len() as u64) as usize;
                b[at] ^= 1 << r.below(8);
                b.truncate(b.len() - r.below(3) as usize);
            }
            // Whatever it says, it writes only where there is room.
            let n = r.below(400) as usize;
            read(&p, &b, n);
            read(&p, &b, l[i % 300].len());
        }
    }
    #[test]
    fn long_values_get_no_phrases() {
        assert_eq!(learn(&[7; 5000], &[2500, 2500], 1 << 20, MOST), None);
        assert_eq!(learn(&[], &[], 1 << 20, MOST), None);
    }
}
