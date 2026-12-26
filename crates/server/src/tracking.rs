//! Tells clients when a key they cached has changed.
use crate::client::Client;
use crate::exec::Thread;
#[derive(Default)]
pub struct Tracking {}
impl Tracking {
    #[inline(always)]
    pub fn active(&self) -> bool {
        false
    }
    pub fn changed(&self, _: &mut Thread, _: &[u8], _: u64, _: bool) {}
    pub fn flushed(&self, _: &mut Thread, _: u64) {}
    pub fn forget(&self, _: &mut Client) {}
}
