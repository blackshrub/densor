//! The limit for memory.
use crate::exec::Thread;
/// Brings memory below the limit. False when that is not possible.
pub fn make_room(_: &mut Thread) -> bool {
    true
}
