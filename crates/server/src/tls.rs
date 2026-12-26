//! Encrypted connections.
pub struct Session;
impl Session {
    pub fn read(&mut self, _: i32, _: &mut [u8]) -> isize {
        0
    }
    pub fn write(&mut self, _: i32, _: &[u8]) -> isize {
        -1
    }
    pub fn waits_to_write(&self) -> bool {
        false
    }
}
