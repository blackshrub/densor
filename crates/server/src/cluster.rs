//! Cluster mode.
use crate::client::Client;
use crate::command::Command;
use crate::exec::{Args, Thread};
/// Err: another server has the key.
pub fn route(_: &mut Thread, _: &mut Client, _: &'static Command, _: Args) -> Result<(), String> {
    Ok(())
}
