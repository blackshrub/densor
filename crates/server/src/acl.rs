//! Users and what they may do.
use crate::client::Client;
use crate::command::Command;
use crate::config::Config;
use crate::exec::Args;
use std::sync::Arc;
pub struct User {
    pub name: String,
}
impl User {
    pub fn may_all(&self) -> bool {
        true
    }
    pub fn logs_in_alone(&self) -> bool {
        true
    }
}
pub struct Acl {
    default: Arc<User>,
}
impl Acl {
    pub fn new(_: &Config) -> Acl {
        Acl { default: Arc::new(User { name: "default".into() }) }
    }
    pub fn default_user(&self) -> Arc<User> {
        self.default.clone()
    }
}
pub enum Denied {
    Command,
}
pub fn check(_: &Client, _: &Command, _: Args) -> Result<(), Denied> {
    Ok(())
}
pub fn denied(_: u64, _: &Client, _: &Command, _: Args, _: Denied, _: &str) -> String {
    "NOPERM".into()
}
