//! SORT.
use super::{List, is};
use crate::exec::Args;
pub const LIST: List = &[];
/// Whether BY or GET name keys that the arguments do not list.
pub fn looks_elsewhere(a: Args) -> bool {
    a.windows(2).skip(2).any(|w| (is(w[0], "by") && w[1].contains(&b'*')) || (is(w[0], "get") && w[1] != b"#"))
}
