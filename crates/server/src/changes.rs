//! Change Stream: what changes in a database, as a stream that clients read like any other. It is the stream that the log
//! and the replicas get, so nothing is written twice: marks in it say the time, and files of the log that a newer base
//! replaced stay for readers, see `history.rs`.
use crate::exec::Thread;
use crate::server::{helper, srv};
use crate::{clock, config, feed, memory, repl};

/// The time of the last mark, in what a file says at its beginning. Times never go back, also after a restart.
const HEAD: &str = "densor-time";

pub fn on() -> bool {
    !srv().config.text("change-stream").is_empty()
}
/// So many bytes of older changes stay in files.
pub fn size() -> u64 {
    if on() { config::CHANGES_SIZE.size() as u64 } else { 0 }
}
/// So many stay in memory. Without a log there is nothing else.
pub fn memory() -> u64 {
    match (on(), srv().log.on()) {
        (false, _) => 0,
        (_, true) => 16 << 20,
        (_, false) => 64 << 20,
    }
}
/// Readers can begin at this place. All other threads are stopped.
pub fn mark(me: usize) {
    let sv = srv();
    if sv.feed.wanted(feed::STREAM) {
        sv.feed.mark(me, clock::now_ms());
    }
}
pub fn head() -> Option<(&'static str, String)> {
    Some(srv().feed.times.last()).filter(|ms| *ms > 0).map(|ms| (HEAD, ms.to_string()))
}
pub fn read_head(k: &[u8], v: &[u8]) {
    if k == HEAD.as_bytes()
        && let Some(ms) = std::str::from_utf8(v).ok().and_then(|v| v.parse().ok())
    {
        srv().feed.times.heard(ms);
    }
}
/// Something new is in the stream.
#[inline]
pub fn wake() {}
/// The data is there, and nobody is served yet.
pub fn start() {
    if on() {
        adjust(&Thread::new(srv().workers + helper::CHANGES));
        drop(memory::thread("changes-files", || srv().log.look_back()));
    }
}
/// The setting has another value, or the server starts.
pub fn adjust(t: &Thread) {
    let sv = srv();
    let (on, was) = (on(), sv.feed.wanted(feed::STREAM));
    if on != was {
        let _alone = sv.store.epochs.stop_world(t.id);
        if on {
            repl::want(feed::STREAM);
            mark(t.id);
        } else {
            repl::no_more(feed::STREAM);
        }
    }
    sv.feed.times.space(size().max(memory()));
    repl::keep();
    if !on {
        sv.log.clean();
    }
}
