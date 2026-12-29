//! Learning phrases or a dictionary from samples of the data. The page of the project runs this file, `pack.rs` and
//! `phrases.rs` in the browser as well.
use crate::{pack, phrases};

/// The largest dictionary for zstd. A list of phrases has as many of them as fit into about as much, see `ROOM`.
const LARGEST: usize = 112 << 10;
/// Room for each of them.
pub const ROOM: usize = 192 << 10;
/// More samples than this make phrases no better.
const ENOUGH: usize = 1 << 20;
/// What a dictionary is made from: samples that lie one after the other, and their sizes. `out` has room for it.
pub struct Samples {
    pub all: Vec<u8>,
    pub sizes: Vec<usize>,
    pub volume: u64,
    pub out: Vec<u8>,
}
impl Samples {
    /// Makes dictionaries, and puts the best into `out` if it beats the one in use on samples that it has not seen. True
    /// when it is so much better than `base` that values packed with that one are worth the work again.
    pub fn teach(&mut self, old: usize, base: usize) -> bool {
        let Samples { all, sizes, volume, out: result } = self;
        let known = sizes.len() - sizes.len() / 10;
        let split = sizes[..known].iter().sum();
        let size = (*volume as usize / 100).min(split / 8).clamp(4 << 10, LARGEST);
        let mut out = vec![];
        // Bytes that the other samples and their part of the dictionary take.
        let mut total = |id: usize| {
            let (mut at, mut sum) = (split, 0);
            for n in &sizes[known..] {
                out.clear();
                // Without a dictionary nothing is packed.
                sum += if id != 0 && pack::pack(id, &all[at..at + n], &mut out) { out.len() } else { *n };
                at += n;
            }
            sum + (pack::weight(id) as u128 * (at - split) as u128 / *volume as u128) as usize
        };
        let (enough, much) = (total(old) * 97 / 100, total(base) * 9 / 10);
        let mut best = usize::MAX;
        let mut attempt = |raw: Vec<u8>, best: &mut usize, more: usize| {
            let Some(id) = pack::add_dict(raw) else { return usize::MAX };
            let n = total(id);
            if n + more < *best {
                *best = n;
                result.clear();
                result.extend_from_slice(pack::raw(id));
            }
            pack::drop_dict(id);
            n
        };
        // Phrases are read in a third of the time: zstd has to save a twentieth more to be the better one.
        let list = phrases::learn(&all[..split], &sizes[..known], ENOUGH, size * phrases::MOST / LARGEST);
        let few = list.map_or(usize::MAX, |l| attempt(l, &mut best, 0));
        for k in [300, 1000, 100, 2000].into_iter().take(if all.len() > 1 << 20 { 4 } else { 2 }) {
            let Some(d) = pack::train(&all[..split], &sizes[..known], size, k) else { continue };
            let more = if best == few { few / 20 } else { 0 };
            if attempt(d, &mut best, more) > few {
                // The others are hardly better than this one.
                break;
            }
        }
        if best >= enough {
            result.clear();
        }
        !result.is_empty() && best < much
    }
}
