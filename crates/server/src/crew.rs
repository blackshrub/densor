//! Loads a file with all workers. One thread reads it and passes on pieces of whole records. The workers load them one
//! after the other and look after their clients in between.
use crate::exec::Thread;
use crate::net::{Mail, Worker};
use crate::save::Loader;
use crate::server::srv;
use crate::{clock, evict};
use densor_rdb::{Error, Piece};
use std::collections::VecDeque;
use std::sync::atomic::{AtomicBool, Ordering::*};
use std::sync::{Arc, Condvar, Mutex, MutexGuard};

/// So many bytes may wait for each worker. When there are more, the thread that reads loads a piece itself.
const WAITING: usize = 512 << 10;
/// The same for all of them, and never more than a sixteenth of the memory.
fn waiting() -> usize {
    (WAITING * srv().workers).min(evict::reach() / 16)
}
/// Milliseconds for which a worker waits when there should be more room soon and none comes. After that this load does not
/// wait again: it is better to pass the limit for a moment than not to start.
const PATIENCE: u64 = 10_000;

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
    /// See `PATIENCE`.
    hasty: AtomicBool,
}
impl Crew {
    pub fn new() -> Arc<Crew> {
        let state = State { idle: (0..srv().workers).collect(), ..State::default() };
        Arc::new(Crew { state: Mutex::new(state), done: Condvar::new(), hasty: AtomicBool::new(false) })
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
            self.call(w, None);
        }
        if full && evict::over().is_some() {
            // The workers make room first.
            drop(self.wait(|s| s.bytes <= waiting()));
        } else if full {
            self.help(t);
        }
        Ok(())
    }
    /// This worker takes a piece as soon as it has time, and goes on while there are more. Over the limit for memory it
    /// makes room instead, as long as that helps. `waits`: the least that was in use meanwhile, and when that was.
    fn call(self: &Arc<Crew>, worker: usize, waits: Option<(u64, u64)>) {
        let me = self.clone();
        let job = move |w: &mut Worker| {
            let used = if me.hasty.load(Relaxed) { None } else { evict::room_comes(&mut w.t) };
            if let Some(used) = used {
                let now = clock::mono_ms();
                let (least, since) = waits.filter(|x| x.0 <= used).unwrap_or((used, now));
                if now - since < PATIENCE {
                    return me.call(w.t.id, Some((least, since)));
                }
                me.hasty.store(true, Relaxed);
            }
            if me.work(&mut w.t) {
                me.call(w.t.id, None);
            }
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
