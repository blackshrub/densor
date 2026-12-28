//! Long replies that are made while they are sent, a page at a time. A reply of a gigabyte then needs the memory of a few
//! pages, and the other clients of the thread get their turn between two of them.
use crate::client::Hold;
use crate::clock;
use crate::command::Command;
use crate::net::others_wait;
use crate::resp::{FULL, Out, PIECE, TURN, head};
use crate::server::srv;
use densor_store::bytes::Item;
use densor_store::db;
use densor_store::epoch::worked;
use densor_store::value::{Value, View};
use std::collections::VecDeque;

/// Makes the rest of a reply.
pub trait Source: Send {
    /// Writes about a page. False: nothing follows.
    fn more(&mut self, o: &mut Out) -> bool;
}

/// The reply that a client gets right now. Its next requests wait for the end of it.
#[derive(Default)]
pub struct Flow {
    /// Pages that are ready, and the bytes in them.
    pages: VecDeque<Vec<u8>>,
    bytes: usize,
    source: Option<Box<dyn Source>>,
    /// The worker has it in its list of those that go on.
    pub queued: bool,
    /// The client says that it has no more requests than those it sent.
    pub last: bool,
    /// News that came meanwhile. They follow the reply.
    pub news: Vec<u8>,
    pub hold: Hold,
    pub written: usize,
    /// The command and its words, when some of the work is still to do, with the time of its first part and of the others.
    pub cmd: Option<(&'static Command, Vec<Vec<u8>>)>,
    pub ticks: (u64, u64),
}
impl Flow {
    /// The reply in `o` is long. Its first page stays there.
    pub fn begin(o: &mut Out) -> Box<Flow> {
        let mut f = Box::<Flow>::default();
        if let Some(x) = o.more.take() {
            (f.pages, f.source) = (x.pages.into(), x.source);
        }
        if let Some(first) = f.pages.pop_front() {
            f.pages.push_back(std::mem::replace(&mut o.b, first));
        }
        f.bytes = f.pages.iter().map(|p| p.len()).sum();
        f
    }
    /// The next page has to be made, for which there must be room.
    pub fn makes(&self) -> bool {
        self.pages.is_empty() && self.source.is_some()
    }
    /// Only others get their turn: nothing is missing.
    pub fn is_empty(&self) -> bool {
        self.pages.is_empty() && self.source.is_none()
    }
    /// Puts the next page into the empty output. False: that was the last one.
    pub fn more(&mut self, o: &mut Out) -> bool {
        if self.makes() {
            if !self.source.as_mut().unwrap().more(o) {
                self.source = None;
            }
            // Something in it was longer than a page.
            let Some(x) = o.more.take() else { return self.source.is_some() };
            self.pages = x.pages.into();
            self.pages.push_back(std::mem::take(&mut o.b));
            self.bytes = self.pages.iter().map(|p| p.len()).sum();
        }
        if let Some(p) = self.pages.pop_front() {
            self.bytes -= p.len();
            o.b = p;
        }
        !self.is_empty()
    }
    /// Bytes that wait for the client.
    pub fn waits(&self) -> usize {
        self.bytes + self.news.len()
    }
}
impl Drop for Flow {
    fn drop(&mut self) {
        crate::tracking::sent(&mut self.hold);
    }
}

// ---- replies from a value

/// Where a page ends: when it is full, or when others wait and this thread has worked on it for some microseconds.
struct End(usize, u64);
impl End {
    const LEAST: f64 = 20.0;
    fn new(o: &Out) -> End {
        End(o.at() + FULL, clock::ticks())
    }
    fn is_full(&self, o: &Out) -> bool {
        o.at() >= self.0
    }
    fn is_here(&self, o: &Out) -> bool {
        self.is_full(o) || others_wait(self.1, End::LEAST)
    }
}

/// Writes a part of a value.
trait Part: Send + 'static {
    /// Writes about a page. False: nothing follows.
    fn write(&mut self, v: View, o: &mut Out) -> bool;
}
/// A value as it was when the reply began: whoever changes it makes a copy of what changes.
struct Held<P> {
    v: Option<Value>,
    part: P,
}
impl<P: Part> Source for Held<P> {
    fn more(&mut self, o: &mut Out) -> bool {
        self.part.write(self.v.as_ref().unwrap().view(), o)
    }
}
impl<P> Drop for Held<P> {
    fn drop(&mut self) {
        if let Some(v) = self.v.take() {
            srv().store.let_loose(v);
        }
    }
}
/// Writes the first page of what `part` has to say about `v`. The others follow while it is sent, or at once if this
/// reply has to stay in one piece.
fn begin(o: &mut Out, v: View, mut part: impl Part) {
    while part.write(v, o) {
        if o.flows
            && let Some(v) = db::keep(&v)
        {
            o.more.get_or_insert_default().source = Some(Box::new(Held { v: Some(v), part }));
            return;
        }
        worked(256);
    }
}

/// Members of a large set, or fields and values of a large hash.
struct Entries {
    next: usize,
    keys: bool,
    vals: bool,
    tmp: Vec<u8>,
}
impl Part for Entries {
    fn write(&mut self, v: View, o: &mut Out) -> bool {
        let (end, keys, vals) = (End::new(o), self.keys, self.vals);
        while !end.is_here(o) {
            let there = match v {
                View::Set(s) => s.bucket(self.next, &mut self.tmp, |e| o.item(e.key)),
                View::Hash(h) => h.bucket(self.next, &mut self.tmp, |e| {
                    if keys {
                        o.item(e.key);
                    }
                    if vals {
                        o.item(e.val);
                    }
                }),
                _ => false,
            };
            if !there {
                return false;
            }
            self.next += 1;
        }
        true
    }
}
pub fn entries(o: &mut Out, v: View, keys: bool, vals: bool) {
    begin(o, v, Entries { next: 0, keys, vals, tmp: vec![] })
}

/// Entries of a list or a sorted set, by their number.
struct Range {
    from: usize,
    left: usize,
    back: bool,
    scores: bool,
}
impl Part for Range {
    fn write(&mut self, v: View, o: &mut Out) -> bool {
        let (from, left, back, scores, end) = (self.from, self.left, self.back, self.scores, End::new(o));
        let mut n = 0;
        // The clock is read now and then.
        let on = |o: &Out, n: usize| if n % 32 == 0 { !end.is_here(o) } else { !end.is_full(o) };
        match v {
            View::List(l) => {
                l.range(from, left, |x| {
                    o.item(x);
                    n += 1;
                    on(o, n)
                });
            }
            View::ZSet(z) => {
                let one = |m: Item, s: f64| {
                    crate::cmd::zset::show(o, m, s, scores);
                    n += 1;
                    on(o, n)
                };
                if back {
                    z.range_back(from, left, one)
                } else {
                    z.range(from, left, one)
                };
            }
            _ => {}
        }
        self.left -= n;
        self.from = if back { from.wrapping_sub(n) } else { from + n };
        n > 0 && self.left > 0
    }
}
/// `n` entries from number `from` on, or from there to the front.
pub fn range(o: &mut Out, v: View, from: usize, n: usize, back: bool, scores: bool) {
    begin(o, v, Range { from, left: n, back, scores })
}

/// The rest of a string.
struct Bytes(usize);
impl Part for Bytes {
    fn write(&mut self, v: View, o: &mut Out) -> bool {
        let View::Str(b) = v else { return false };
        let end = b.len().min(self.0 + TURN.saturating_sub(o.b.len()));
        o.raw(&b[self.0..end]);
        self.0 = end;
        if end == b.len() {
            o.raw(b"\r\n");
        }
        end < b.len()
    }
}
pub fn text(o: &mut Out, b: &[u8]) {
    if !o.flows || b.len() <= PIECE {
        return o.bulk(b);
    }
    match db::keep(&View::Str(b)) {
        None => o.bulk(b),
        Some(v) => {
            head(&mut o.b, b'$', b.len() as i64);
            o.more.get_or_insert_default().source = Some(Box::new(Held { v: Some(v), part: Bytes(0) }));
        }
    }
}
