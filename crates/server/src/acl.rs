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
    /// Whether the user may read every key with this command.
    pub fn reads_all_keys(&self, _: &Command) -> bool {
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
    pub fn login(&self, _: &[u8], _: &[u8]) -> Option<Arc<User>> {
        Some(self.default.clone())
    }
    pub fn knows(&self, name: &[u8]) -> bool {
        name == b"default"
    }
    pub fn default_user(&self) -> Arc<User> {
        self.default.clone()
    }
    /// The setting `requirepass` is the password of the default user.
    pub fn set_password(&self, _: &str) {}
    /// The users as lines of a file of settings.
    pub fn lines(&self) -> Vec<String> {
        vec!["user default on nopass sanitize-payload ~* &* +@all".into()]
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
/// A login failed.
pub fn refused(_: u64, _: &Client, _: &[u8]) {}
