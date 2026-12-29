//! Runs commands that come from a file or from another server, not from a client.
use crate::client::{Client, state};
use crate::exec::{Args, Thread, request};
use crate::repl::Past;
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

/// Bytes of one increment since its last checksum, including any notes and database changes.
#[derive(Clone, Copy, Default)]
pub struct Checksum {
    pub bytes: u64,
    pub crc: u64,
}
impl Checksum {
    pub fn add(&mut self, data: &[u8]) {
        self.bytes += data.len() as u64;
        self.crc = densor_crc64::crc64(self.crc, data);
    }
    /// Finishes the bytes before a #SUM line and starts the next part, also for archived changes.
    pub fn finish(&mut self, data: &[u8], value: &[u8]) -> bool {
        self.add(data);
        let expected = value
            .strip_suffix(b"\r")
            .filter(|v| v.len() == 16)
            .and_then(|v| std::str::from_utf8(v).ok())
            .and_then(|v| u64::from_str_radix(v, 16).ok());
        expected == Some(std::mem::take(self).crc)
    }
}

pub struct Runner<'a> {
    pub t: &'a mut Thread,
    pub me: Client,
    /// The thread is not inside a turn, and makes its own.
    turns: bool,
    args: Vec<&'static [u8]>,
    /// Who we are for the other side, and who it is for us, for messages.
    names: (&'static str, &'static str),
    /// The history that the commands belong to, and how far they ran. They go to our stream as they are then.
    pub past: Option<Past>,
    /// Commands of a transaction that is not complete.
    open: Vec<u8>,
    inside: bool,
}
/// An error where nobody reads one: in the stream between a primary and a replica, or in the log.
#[cold]
pub fn odd((we, they): (&str, &str), e: &str, name: &str) {
    log::warn(&format!(
        "== CRITICAL == This {we} is sending an error to its {they}: '{e}' after processing the command '{name}'"
    ));
    srv().repl.odd.fetch_add(1, Relaxed);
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
    pub fn new(t: &'a mut Thread, turns: bool, names: (&'static str, &'static str)) -> Runner<'a> {
        let me = Client::inner(state::PRIMARY);
        Runner { t, me, turns, args: vec![], names, past: None, open: vec![], inside: false }
    }
    /// Changes from elsewhere are in some stream already, so none of this goes to ours.
    fn turn<R>(&mut self, f: impl FnOnce(&mut Self) -> R) -> R {
        if !self.turns {
            return f(self);
        }
        let s = &srv().store;
        s.epochs.enter(self.t.id);
        self.t.quiet = true;
        self.t.sync_clock();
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
            self.failed(a[0]);
        }
        self.me.out.b.clear();
        failed
    }
    #[cold]
    fn failed(&self, name: &[u8]) {
        let e = text::lossy(self.me.out.b[1..].trim_ascii_end());
        let name = text::lossy(&name[..name.len().min(64)]);
        let (we, they) = self.names;
        odd(self.names, &e, &name);
        let (all, replica) = (config::ERRORS_END.get(), we == "replica");
        // A replica that clients may write to can differ from its primary.
        if (!replica && all == config::PANIC)
            || (replica && matches!(all, config::PANIC | config::PANIC_REPLICA) && config::REPLICA_READ_ONLY.on())
        {
            log::warn(&format!(
                "This {we} panicked sending an error to its {they} after processing the command '{name}'"
            ));
            std::process::exit(1);
        }
    }
    /// The commands in `b` ran. They go to our stream as they are, as soon as no transaction is open.
    pub fn pass_on(&mut self, b: &[u8]) {
        match self.me.multi.is_some() && self.past.is_some() {
            true => self.open.extend_from_slice(b),
            false => self.push(b),
        }
    }
    /// Whether the last command began a transaction. What ran before it, `b`, counts also when the rest never comes.
    pub fn begins(&mut self, b: &[u8]) -> bool {
        let open = self.me.multi.is_some();
        let new = !std::mem::replace(&mut self.inside, open) && open;
        if new {
            self.push(b);
        }
        new
    }
    /// The leader of a new term begins here. `before` ran already.
    pub fn term(&mut self, term: u64, before: &[u8], entry: &[u8]) {
        self.pass_on(before);
        let at = self.past.as_ref().map(|p| p.at);
        self.pass_on(entry);
        if let Some(at) = at {
            srv().group.begins(term, at);
        }
    }
    fn push(&mut self, b: &[u8]) {
        let Some(p) = &mut self.past else { return };
        let (feed, id) = (&srv().feed, self.t.id);
        let mut n = b.len();
        if !self.open.is_empty() {
            let mut all = std::mem::take(&mut self.open);
            all.extend_from_slice(b);
            n = all.len();
            feed.push_raw(id, &all);
        } else if n > 0 {
            feed.push_raw(id, b);
        }
        (p.at, p.db) = (p.at + n as u64, self.me.db);
    }
    /// The commands that follow in a log belong to this place of this history. It is the start of the server.
    fn go_on_with(&mut self, new: Past) {
        let feed = &srv().feed;
        if self.past.as_ref().is_none_or(|p| p.at != new.at) {
            feed.keep(crate::repl::past_kept());
            feed.restart(new.at);
        }
        self.past = Some(new);
    }
    /// Forgets what is not complete.
    pub fn cut(&mut self) {
        self.open = vec![];
        self.inside = false;
        self.me.end_multi();
    }
    /// Runs the request at these places of `b`.
    pub fn run_at(&mut self, b: &[u8], places: &[(u32, u32)]) -> bool {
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
    pub fn file(&mut self, name: &str, path: &Path) -> Result<(u64, End, Checksum), String> {
        let open = |e: std::io::Error| match e.kind() {
            std::io::ErrorKind::NotFound => format!("The append log file {name} doesn't exist: {}", text::os(&e)),
            _ => format!("Fatal error: can't open the append log file {name} for reading: {}", text::os(&e)),
        };
        let f = File::open(path).map_err(open)?;
        let mut input = BufReader::with_capacity(1 << 20, save::Counting(f));
        self.me = Client::inner(state::PRIMARY);
        let head = input.fill_buf().map_err(open)?;
        let mut at = 0;
        if name.ends_with(".base.rdb") || head.starts_with(b"REDIS") || head.starts_with(b"VALKEY") {
            let old = !name.ends_with(".rdb");
            log::note(match old {
                true => "Reading RDB preamble from AOF file...",
                false => "Reading RDB base file on AOF loading...",
            });
            let mut l = save::Loader::new(self.t, self.turns);
            l.call_workers();
            // The changes that follow decide what becomes of a key whose time is over.
            l.now = 0;
            at = save::load_from(&mut l, &mut input).map_err(|e| match e {
                Error::Sink(e) => e,
                e => format!("Error reading the RDB base file {name}, AOF loading aborted: {e}"),
            })?;
            if name.ends_with(".base.rdb") && l.version < 5 && !input.fill_buf().map_err(open)?.is_empty() {
                return Err(format!("Trailing data after the RDB base file {name}"));
            }
            let aux = std::mem::take(&mut l.aux);
            drop(l);
            if self.turns {
                aux.iter().for_each(|(k, v)| crate::group::read_head(k, v));
                if let Some(p) = Past::of_head(&aux) {
                    self.go_on_with(p);
                }
                aux.iter().for_each(|(k, v)| crate::mirror::read_head(k, v));
                aux.iter().for_each(|(k, v)| crate::changes::read_head(k, v));
            }
            if old {
                log::note("Reading the remaining AOF tail...");
            }
        }
        let (good, end, sum) = self.commands(&mut input, name, at)?;
        if end == End::Multi {
            log::warn(&format!("Revert incomplete MULTI/EXEC transaction in AOF file {name}"));
        }
        self.cut();
        Ok((good, end, sum))
    }
    fn commands(&mut self, input: &mut impl Read, name: &str, start: u64) -> Result<(u64, End, Checksum), String> {
        let io =
            |e: std::io::Error| format!("Unrecoverable error reading the append only file {name}: {}", text::os(&e));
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
        let (mut sum, mut before_multi) = (Checksum::default(), Checksum::default());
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
            let mut checked = at;
            need = self.turn(|r| {
                // Commands from here on ran and are not in our stream yet.
                let mut from = at;
                let mut need = 1;
                for _ in 0..TURN {
                    let Some(first) = b.get(at) else { break };
                    match first {
                        b'*' => {
                            places.clear();
                            match parse(&b, at, &mut places, &lim) {
                                Parsed::Done(end) if !places.is_empty() => {
                                    let word = &b[places[0].0 as usize..places[0].1 as usize];
                                    if srv().table.find(word).is_none() {
                                        let word = text::lossy(word);
                                        return Err(format!(
                                            "Unknown command '{word}' reading the append only file {name}: unknown command '{word}'"
                                        ));
                                    }
                                                                        if let Some(term) = crate::group::term_of(&b, &places).filter(|_| r.turns) {
                                        r.term(term, &b[from..at], &b[at..end]);
                                        (from, at) = (end, end);
                                        good = base + at as u64;
                                        continue;
                                    }
                                    if let Some(n) = crate::mirror::note_of(&b, &places).filter(|_| r.turns) {
                                        let begun = r.past.as_ref().map_or(0, |p| p.at);
                                        crate::mirror::turns(n, begun + (end - from) as u64);
                                    }
                                    if let Some(ms) = crate::feed::time_of(&b, &places) {
                                        srv().feed.times.heard(ms);
                                    }
                                    if r.run_at(&b, &places) && word.eq_ignore_ascii_case(b"select") {
                                        return Err(format!("The append only file {name} needs more databases"));
                                    }
                                    if r.begins(&b[from..at]) {
                                        // A torn transaction goes away as a whole, including its checksum contribution.
                                        sum.add(&b[checked..at]);
                                        before_multi = sum;
                                        checked = at;
                                        from = at;
                                    }
                                    at = end;
                                }
                                Parsed::More(n) => {
                                    need = n;
                                    break;
                                }
                                _ => return Err(format()),
                            }
                        }
                        // A note, such as the time.
                        b'#' => match b[at..].iter().position(|c| *c == b'\n') {
                            Some(n) => {
                                let line = &b[at..at + n];
                                if let Some(value) = line.strip_prefix(b"#SUM:") {
                                    if !sum.finish(&b[checked..at], value) {
                                        return Err(format!(
                                            "AOF checksum mismatch in {name} at byte {}. Restore this file from a trusted copy. \
                                             If you changed this file yourself, remove its #SUM records.",
                                            base + at as u64
                                        ));
                                    }
                                    checked = at + n + 1;
                                }
                                let note = Past::of_line(line).filter(|_| r.turns);
                                // A file may say first which database its changes are for. The stream did not.
                                if !note.iter().zip(&r.past).any(|(n, p)| n.at == p.at) {
                                    r.pass_on(&b[from..at]);
                                }
                                                                if let Some(p) = note {
                                    r.go_on_with(Past { db: r.me.db, ..p });
                                }
                                if r.turns {
                                    crate::group::read_line(&b[at..at + n]);
                                    crate::mirror::read_line(&b[at..at + n]);
                                    crate::changes::read_line(&b[at..at + n]);
                                }
                                at += n + 1;
                                from = at;
                            }
                            None => {
                                need = b.len() - at + 1;
                                break;
                            }
                        },
                        // Room for more, that a server left behind which could not clean up.
                        0 => {
                            empty = true;
                            break;
                        }
                        _ => return Err(format()),
                    }
                    if r.me.multi.is_none() {
                        good = base + at as u64;
                    }
                }
                r.pass_on(&b[from..at]);
                Ok(need)
            })?;
            sum.add(&b[checked..at]);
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
        Ok((
            good,
            match () {
                _ if b.len() > at => End::Short,
                _ if self.me.multi.is_some() => End::Multi,
                _ => End::Whole,
            },
            if self.me.multi.is_some() { before_multi } else { sum },
        ))
    }
}
/// Forgets what the commands of a file did to the statistics.
pub fn quiet(t: &Thread) {
    t.st.clear();
    srv().save.load.read.store(0, Relaxed);
}
