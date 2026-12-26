//! The one stream of changes, in one order, for the log on disk and for replicas.
use crate::exec::{Ctx, Effects, Res};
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
    /// Bytes sent so far.
    pub fn position(&self) -> u64 {
        0
    }
    pub fn backlog_bytes(&self) -> u64 {
        0
    }
    pub fn log_bytes(&self) -> u64 {
        0
    }
    pub fn disk_error(&self) -> Option<String> {
        None
    }
    /// The log is written anew.
    pub fn rewriting(&self) -> bool {
        false
    }
    /// Writes everything that waits, at the end of the server.
    pub fn close(&self) -> Result<(), String> {
        Ok(())
    }
    /// The fields of INFO that tell about the log.
    pub fn info(&self, f: &mut dyn FnMut(&str, String)) {
        for (k, v) in [
            ("aof_enabled", "0"),
            ("aof_rewrite_in_progress", "0"),
            ("aof_rewrite_scheduled", "0"),
            ("aof_last_rewrite_time_sec", "-1"),
            ("aof_current_rewrite_time_sec", "-1"),
            ("aof_last_bgrewrite_status", "ok"),
            ("aof_rewrites", "0"),
            ("aof_rewrites_consecutive_failures", "0"),
            ("aof_last_write_status", "ok"),
            ("aof_last_cow_size", "0"),
        ] {
            f(k, v.into());
        }
    }
}
/// Reads the log at the start. False when there is none.
pub fn load() -> Result<bool, String> {
    Ok(false)
}
/// DEBUG LOADAOF.
pub fn reload(_: &mut Ctx) -> Res {
    Err("ERR Error trying to load the AOF files, check server logs.".into())
}
/// CONFIG SET appendonly.
pub fn switch(c: &mut Ctx) -> Result<(), String> {
    if c.sv.config.on("appendonly") { Err("Unable to turn on AOF. Check server logs.".into()) } else { Ok(()) }
}
