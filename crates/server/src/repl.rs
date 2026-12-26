//! Replication.
use crate::client::Client;
use crate::interest::Waiter;
pub fn enough_replicas() -> bool {
    true
}
pub fn linked() -> bool {
    true
}
pub fn gone(_: &mut Client) {}
pub fn count_copies(c: &mut Client, _: &Waiter) {
    c.out.int(0)
}
