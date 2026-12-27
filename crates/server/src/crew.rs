//! Loads a file with all workers. One thread reads it and passes on pieces of whole records. The workers load them one
//! after the other and look after their clients in between.
use crate::exec::Thread;
use crate::net::{Mail, Worker};
use crate::save::Loader;
use crate::server::srv;
use crate::{config, evict};
use densor_rdb::{Error, Piece};
use std::collections::VecDeque;
use std::sync::atomic::Ordering::*;
use std::sync::{Arc, Condvar, Mutex, MutexGuard};

/// So many bytes may wait for each worker. When there are more, the thread that reads loads a piece itself.
const WAITING: usize = 512 << 10;
/// The same for all of them, and never more than a sixteenth of the limit for memory.
fn waiting() -> usize {
    let (all, limit) = (WAITING * srv().workers, config::MAX_MEMORY.size());
    if limit == 0 { all } else { all.min(limit as usize / 16) }
}
/// Over the limit for memory nothing more is loaded as long as every turn makes at least so much room.
const PROGRESS: u64 = 64 << 10;

struct Job {
    piece: Piece,
    /// Its place among all pieces, and how much of the file was read when it was made.
    n: u64,
    read: u64,
    /// See `Loader`.
    now: u64,
    tells: bool,
}
#[derive(Default)]
struct State {
    waiting: VecDeque<Job>,
    bytes: usize,
    made: u64,
    at_work: usize,
    /// Workers that take no piece before somebody calls them.
    idle: Vec<usize>,
    keys: u64,
    expired: u64,
    /// The first error in the order of the file: number of the piece, what was read, the error.
    failed: Option<(u64, u64, Error)>,
}
pub struct Crew {
    state: Mutex<State>,
    /// A piece is loaded.
    done: Condvar,
}
impl Crew {
    pub fn new() -> Arc<Crew> {
        let state = State { idle: (0..srv().workers).collect(), ..State::default() };
        Arc::new(Crew { state: Mutex::new(state), done: Condvar::new() })
    }
    /// Passes on a piece. An error only says that one came before, `finish` tells which.
    pub fn give(self: &Arc<Crew>, t: &mut Thread, piece: Piece, now: u64, tells: bool) -> Result<(), Error> {
        let load = &srv().save.load;
        let mut s = self.state.lock().unwrap();
        if s.failed.is_some() {
            return Err(Error::Truncated);
        }
        let (n, read) = (s.made, load.read.load(Relaxed));
        s.made += 1;
        s.bytes += piece.size();
        load.pieces.fetch_add(piece.size() as u64, Relaxed);
        s.waiting.push_back(Job { piece, n, read, now, tells });
        let (full, idle) = (s.bytes > waiting(), s.idle.pop());
        drop(s);
        if let Some(w) = idle {
            self.call(w, u64::MAX);
        }
        if full && evict::over().is_some() {
            // The workers make room first.
            drop(self.wait(|s| s.bytes <= waiting()));
        } else if full {
            self.help(t);
        }
        Ok(())
    }
    /// This worker takes a piece as soon as it has time, and goes on while there are more. `used`: the memory in use
    /// when it was over the limit and left its turn to `evict::make_good`.
    fn call(self: &Arc<Crew>, worker: usize, used: u64) {
        let me = self.clone();
        let job = move |w: &mut Worker| match evict::over() {
            Some(now) if now.saturating_add(PROGRESS) <= used => me.call(w.t.id, now),
            _ if me.work(&mut w.t) => me.call(w.t.id, u64::MAX),
            _ => {}
        };
        srv().mail[worker].put(Mail::Run(Box::new(job)));
    }
    /// Loads the next piece. The thread is in a turn. False: nothing waits.
    fn work(&self, t: &mut Thread) -> bool {
        let load = &srv().save.load;
        let mut s = self.state.lock().unwrap();
        let Some(j) = s.waiting.pop_front() else {
            if t.id < srv().workers {
                s.idle.push(t.id);
            }
            return false;
        };
        s.bytes -= j.piece.size();
        s.at_work += 1;
        drop(s);
        let mut l = Loader::new(t, true);
        (l.part, l.now, l.tells) = (true, j.now, j.tells);
        let r = j.piece.read(&mut l);
        let (keys, expired, size) = (l.keys, l.expired, j.piece.size() as u64);
        drop(j.piece);
        load.pieces.fetch_sub(size, Relaxed);
        load.keys.fetch_add(keys, Relaxed);
        load.expired.fetch_add(expired, Relaxed);
        let mut s = self.state.lock().unwrap();
        (s.keys, s.expired, s.at_work) = (s.keys + keys, s.expired + expired, s.at_work - 1);
        if let Err(e) = r {
            // Everything before this piece was taken already, so nothing that waits can hold an earlier error.
            s.waiting.clear();
            s.bytes = 0;
            if s.failed.as_ref().is_none_or(|f| j.n < f.0) {
                s.failed = Some((j.n, j.read, e));
            }
        }
        drop(s);
        self.done.notify_one();
        true
    }
    /// The same for the thread that reads. It is in a turn only now: whoever stops the world waits for the end of all
    /// turns, and this thread may wait for the workers.
    fn help(&self, t: &mut Thread) -> bool {
        let _turn = srv().store.epochs.turn(t.id);
        self.work(t)
    }
    /// Waits for the workers. As long as there are pieces, at least one of them is called.
    fn wait(&self, ends: impl Fn(&State) -> bool) -> MutexGuard<'_, State> {
        self.done.wait_while(self.state.lock().unwrap(), |s| !ends(s)).unwrap()
    }
    /// Loads what still waits and waits for the others. Returns the keys loaded and left out, or the first error.
    pub fn finish(&self, t: &mut Thread) -> Result<(u64, u64), Error> {
        while evict::over().is_none() && self.help(t) {}
        let mut s = self.wait(|s| s.at_work == 0 && s.waiting.is_empty());
        let load = &srv().save.load;
        load.pieces.store(0, Relaxed);
        if let Some((_, read, e)) = s.failed.take() {
            // The log tells up to where the file was read.
            load.read.store(read, Relaxed);
            return Err(e);
        }
        Ok((s.keys, s.expired))
    }
}
