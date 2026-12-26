//! The one stream of changes, in one order, for the log on disk and for replicas.
use crate::exec::Effects;
#[derive(Default)]
pub struct Feed {}
impl Feed {
    #[inline(always)]
    pub fn on(&self) -> bool {
        false
    }
    pub fn push(&self, _: &Effects) -> u64 {
        0
    }
    /// Everything up to here is as safe as the settings ask for.
    #[inline(always)]
    pub fn safe(&self) -> u64 {
        u64::MAX
    }
}
