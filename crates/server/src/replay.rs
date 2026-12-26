//! Runs commands that come from a file or from another server, not from a client.
use crate::client::{Client, state};
use crate::exec::{Args, Thread, request};
use crate::resp::{Limits, Parsed, parse};
use crate::server::srv;
use crate::{config, log, save, text};
use densor_rdb::Error;
use std::fs::File;
use std::io::{BufRead, BufReader, Read};
use std::path::Path;
use std::sync::atomic::Ordering::*;

/// Commands that run before others get a chance to stop all threads.
const TURN: usize = 256;
const CHUNK: usize = 4 << 20;

pub struct Runner<'a> {
    pub t: &'a mut Thread,
    pub me: Client,
    /// The thread is not inside a turn, and makes its own.
    turns: bool,
    args: Vec<&'static [u8]>,
    /// Where the commands come from, for messages.
    from: &'static str,
}
/// How a file ended.
#[derive(Debug, PartialEq, Clone, Copy)]
pub enum End {
    /// With a whole command, or with room that was made for more.
    Whole,
    /// In the middle of a command.
    Short,
    /// In the middle of a transaction.
    Multi,
}
impl<'a> Runner<'a> {
    pub fn new(t: &'a mut Thread, turns: bool, from: &'static str) -> Runner<'a> {
        Runner { t, me: Client::inner(state::PRIMARY), turns, args: vec![], from }
    }
    /// Changes from elsewhere are in some stream already, so none of this goes to ours.
    fn turn<R>(&mut self, f: impl FnOnce(&mut Self) -> R) -> R {
        if !self.turns {
            return f(self);
        }
        let s = &srv().store;
        s.epochs.enter(self.t.id);
        self.t.sync_clock();
        self.t.feeding = false;
        let r = f(self);
        s.epochs.leave(self.t.id);
        s.collect(&mut self.t.l, self.t.now);
        r
    }
    /// Runs one command. True when it gave an error, which never happens to a change that worked at its origin.
    pub fn run(&mut self, a: Args) -> bool {
        request(self.t, &mut self.me, None, a);
        let failed = self.me.out.b.first() == Some(&b'-');
        if failed {
            let e = text::lossy(self.me.out.b[1..].trim_ascii_end());
            let name = text::lossy(&a[0][..a[0].len().min(64)]);
            log::warn(&format!(
                "== CRITICAL == This server is sending an error to its {}: '{e}' after processing the command '{name}'",
                self.from
            ));
        }
        self.me.out.b.clear();
        failed
    }
    /// Runs the request at these places of `b`.
    fn run_at(&mut self, b: &[u8], places: &[(u32, u32)]) -> bool {
        let mut args = std::mem::take(&mut self.args);
        args.extend(places.iter().map(|p| {
            // SAFETY: the list is emptied below, before `b` goes away.
            unsafe { std::mem::transmute::<&[u8], &'static [u8]>(&b[p.0 as usize..p.1 as usize]) }
        }));
        let failed = self.run(&args);
        args.clear();
        self.args = args;
        failed
    }

    /// Reads a file of the log. It may start with data in the form of an RDB file. Returns the place up to which it
    /// makes sense.
    pub fn file(&mut self, name: &str, path: &Path) -> Result<(u64, End), String> {
        let open = |e: std::io::Error| match e.kind() {
            std::io::ErrorKind::NotFound => format!("The append log file {name} doesn't exist: {}", text::os(&e)),
            _ => format!("Fatal error: can't open the append log file {name} for reading: {}", text::os(&e)),
        };
        let f = File::open(path).map_err(open)?;
        let mut input = BufReader::with_capacity(1 << 20, save::Counting(f));
        self.me = Client::inner(state::PRIMARY);
        let head = input.fill_buf().map_err(open)?;
        let mut at = 0;
        if head.starts_with(b"REDIS") || head.starts_with(b"VALKEY") {
            let old = !name.ends_with(".rdb");
            log::note(match old {
                true => "Reading RDB preamble from AOF file...",
                false => "Reading RDB base file on AOF loading...",
            });
            let mut l = save::Loader::new(self.t, self.turns);
            // The changes that follow decide what becomes of a key whose time is over.
            l.now = 0;
            at = save::load_from(&mut l, &mut input).map_err(|e| match e {
                Error::Sink(e) => e,
                e => format!("Error reading the RDB base file {name}, AOF loading aborted: {e}"),
            })?;
            if old {
                log::note("Reading the remaining AOF tail...");
            }
        }
        let (good, end) = self.commands(&mut input, name, at)?;
        if end == End::Multi {
            log::warn(&format!("Revert incomplete MULTI/EXEC transaction in AOF file {name}"));
        }
        self.me.end_multi();
        Ok((good, end))
    }
    fn commands(&mut self, input: &mut impl Read, name: &str, start: u64) -> Result<(u64, End), String> {
        let io = |e: std::io::Error| {
            format!("Unrecoverable error reading the append only file {name}: {}", text::os(&e))
        };
        let format = || {
            format!(
                "Bad file format reading the append only file {name}: make a backup of your AOF file, then use \
                 ./valkey-check-aof --fix <filename.manifest>"
            )
        };
        let lim = Limits { bulk: u32::MAX as usize, line: 64 << 10, trusted: true };
        let mut places = vec![];
        // `b` holds the file from `base` on. Everything before `at` ran, and everything before `good` makes sense.
        let (mut b, mut base, mut at, mut need) = (Vec::with_capacity(CHUNK), start, 0, 1);
        let mut good = start;
        let mut empty = false;
        loop {
            if b.len() - at < need {
                b.drain(..at);
                (base, at) = (base + at as u64, 0);
                let want = need.max(CHUNK) - b.len();
                input.take(want as u64).read_to_end(&mut b).map_err(io)?;
                if b.len() < need {
                    break;
                }
            }
            need = self.turn(|r| {
                for _ in 0..TURN {
                    let Some(first) = b.get(at) else { return Ok(1) };
                    match first {
                        b'*' => {
                            places.clear();
                            match parse(&b, at, &mut places, &lim) {
                                Parsed::Done(end) if !places.is_empty() => {
                                    let word = &b[places[0].0 as usize..places[0].1 as usize];
                                    if srv().table.find(word).is_none() {
                                        let word = text::lossy(word);
                                        return Err(format!(
                                            "Unknown command '{word}' reading the append only file {name}"
                                        ));
                                    }
                                    if r.run_at(&b, &places) && word.eq_ignore_ascii_case(b"select") {
                                        return Err(format!("The append only file {name} needs more databases"));
                                    }
                                    at = end;
                                }
                                Parsed::More(n) => return Ok(n),
                                _ => return Err(format()),
                            }
                        }
                        // A note, such as the time.
                        b'#' => match b[at..].iter().position(|c| *c == b'\n') {
                            Some(n) => at += n + 1,
                            None => return Ok(b.len() - at + 1),
                        },
                        // Room for more, that a server left behind which could not clean up.
                        0 => {
                            empty = true;
                            return Ok(usize::MAX);
                        }
                        _ => return Err(format()),
                    }
                    if r.me.multi.is_none() {
                        good = base + at as u64;
                    }
                }
                Ok(1)
            })?;
            if empty {
                break;
            }
            let delay = config::LOAD_DELAY.get();
            if delay != 0 {
                save::pause(delay, &|| false);
            }
        }
        if empty {
            loop {
                if b[at..].iter().any(|c| *c != 0) {
                    return Err(format());
                }
                b.clear();
                at = 0;
                if input.take(CHUNK as u64).read_to_end(&mut b).map_err(io)? == 0 {
                    break;
                }
            }
        }
        Ok((good, match () {
            _ if b.len() > at => End::Short,
            _ if self.me.multi.is_some() => End::Multi,
            _ => End::Whole,
        }))
    }
}
/// Forgets what the commands of a file did to the statistics.
pub fn quiet(t: &Thread) {
    t.st.clear();
    srv().save.load.read.store(0, Relaxed);
}
