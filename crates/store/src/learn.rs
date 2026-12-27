//! Learning a dictionary from samples of the data. The page of the project runs this file and `pack.rs` in the browser as well.
use crate::pack;

/// The largest dictionary.
pub const LARGEST: usize = 112 << 10;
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
        let mut total = |id: usize| {
            let (mut at, mut sum) = (split, 0);
            for n in &sizes[known..] {
                out.clear();
                // Without a dictionary nothing is packed.
                sum += if id != 0 && pack::pack(id, &all[at..at + n], &mut out) { out.len() } else { *n };
                at += n;
            }
            sum
        };
        let (mut best, much) = (total(old) * 97 / 100, total(base) * 9 / 10);
        for k in [300, 1000, 100, 2000].into_iter().take(if all.len() > 1 << 20 { 4 } else { 2 }) {
            let Some(d) = pack::train(&all[..split], &sizes[..known], size, k) else { continue };
            let Some(id) = pack::add_dict(d) else { continue };
            let n = total(id);
            if n < best {
                best = n;
                result.clear();
                result.extend_from_slice(pack::raw(id));
            }
            pack::drop_dict(id);
        }
        !result.is_empty() && best < much
    }
}
