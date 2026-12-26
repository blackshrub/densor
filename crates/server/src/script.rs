//! Scripts and functions.
#[derive(Default)]
pub struct Scripts {}
impl Scripts {
    pub fn busy_function(&self) -> bool {
        false
    }
}
pub struct Lua;
/// Bytes that scripts and functions use.
pub fn memory() -> u64 {
    0
}
/// The source of every library of functions.
pub fn libraries() -> Vec<Vec<u8>> {
    vec![]
}
pub fn load_libraries(_: Vec<Vec<u8>>) -> Result<(), String> {
    Ok(())
}
/// Number of scripts that are kept, and their bytes.
pub fn cached() -> (usize, u64) {
    (0, 0)
}
/// Number of libraries, functions and their bytes.
pub fn functions() -> (usize, usize, u64) {
    (0, 0, 0)
}
