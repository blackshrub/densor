//! What the files of the log hold of the stream of changes, for clients that read what is not in memory any more, see
//! `changes.rs`. Files that a newer base replaced stay for them, up to `change-stream-size`.
use crate::feed::{self, GAP, LONG, Point, UNKNOWN};
use crate::repl::Past;
use crate::replay::Checksum;
use crate::resp::{Limits, Parsed, parse};
use crate::text;
use std::collections::VecDeque;
use std::fs::File;
use std::io::{Error, ErrorKind};
use std::os::unix::fs::FileExt;
use std::path::Path;
use std::sync::Arc;

/// A file with a part of the stream.
pub struct Piece {
    name: String,
    file: Arc<File>,
    /// What follows such a place of the stream begins there in the file. The file has notes of its own in between.
    seams: Vec<(u64, u64)>,
}
impl Piece {
    pub fn from(&self) -> u64 {
        self.seams[0].0
    }
    fn seam(&mut self, at: u64, offset: u64) {
        match self.seams.last_mut() {
            Some(l) if l.0 == at => l.1 = offset,
            _ => self.seams.push((at, offset)),
        }
    }
}
/// The files that have the stream without a gap, oldest first. The last one gets what comes.
#[derive(Default)]
pub struct Pieces {
    list: VecDeque<Piece>,
    /// Files from before the start of the server that nobody looked at yet, and how long they were.
    pub before: Vec<(String, u64)>,
}
impl Pieces {
    /// This file goes on with the stream from here.
    pub fn begin(&mut self, name: &str, file: &Arc<File>, at: u64, offset: u64) {
        self.list.push_back(Piece { name: name.into(), file: file.clone(), seams: vec![(at, offset)] });
    }
    /// The file that gets what comes has something else in front of this place.
    pub fn seam(&mut self, at: u64, offset: u64) {
        if let Some(p) = self.list.back_mut() {
            p.seam(at, offset);
        }
    }
    pub fn rename(&mut self, name: &str) {
        if let Some(p) = self.list.back_mut() {
            p.name = name.into();
        }
    }
    pub fn from(&self) -> Option<u64> {
        self.list.front().map(|p| p.from())
    }
    /// The file that has what follows a place, where in the file, and up to which place it goes on like that.
    pub fn find(&self, at: u64) -> Option<(Arc<File>, u64, u64)> {
        let i = self.list.partition_point(|p| p.from() <= at).checked_sub(1)?;
        let (p, next) = (&self.list[i], self.list.get(i + 1).map_or(u64::MAX, |n| n.from()));
        let j = p.seams.partition_point(|s| s.0 <= at);
        let (from, offset) = p.seams[j - 1];
        Some((p.file.clone(), offset + (at - from), p.seams.get(j).map_or(next, |s| s.0.min(next))))
    }
    /// Forgets the oldest while the others have `keep` bytes before `end`.
    pub fn trim(&mut self, end: u64, keep: u64) {
        while self.list.len() > 1 && end.saturating_sub(self.list[1].from()) >= keep {
            self.list.pop_front();
            self.before.clear();
        }
        if keep == 0 {
            self.before.clear();
        }
    }
    pub fn has(&self, name: &str) -> bool {
        self.list.iter().any(|p| p.name == name) || self.before.iter().any(|b| b.0 == name)
    }
    /// Puts an older file in front. False: something is missing between them.
    pub fn join(&mut self, old: Piece, end: u64) -> bool {
        let Some(first) = self.list.front_mut().filter(|p| p.from() == end) else { return false };
        if first.name == old.name {
            // The same file went on after the start.
            first.seams.splice(0..0, old.seams);
        } else {
            self.list.push_front(old);
        }
        true
    }
    pub fn clear(&mut self) {
        self.list.clear();
        self.before.clear();
    }
}
/// What a file from before the start has of the stream.
pub struct Seen {
    pub piece: Piece,
    pub points: VecDeque<Point>,
    /// The place behind it.
    pub end: u64,
    /// It has the stream from its first change on, so an older file can lie before it.
    pub whole: bool,
}
/// Looks through the first `size` bytes of a file. None: it does not say which places its changes have.
pub fn look(path: &Path, name: &str, size: u64) -> Result<Option<Seen>, Error> {
    const CHUNK: usize = 1 << 20;
    const LIMITS: Limits = Limits { bulk: u32::MAX as usize, line: 64 << 10, trusted: true };
    let file = Arc::new(File::open(path)?);
    let mut piece = Piece { name: name.into(), file: file.clone(), seams: vec![] };
    let (mut points, mut db, mut at, mut whole) = (VecDeque::<Point>::new(), UNKNOWN, None::<u64>, true);
    // `b` holds the file from `base` on. Everything before `i` was looked at.
    let (mut b, mut base, mut i, mut need) = (vec![], 0u64, 0usize, 1usize);
    // The time of the last mark, and whether what follows belongs to the command before it.
    let (mut ms, mut open, mut ping) = (None::<u64>, false, false);
    let mut places = vec![];
    let (mut sum, mut checked) = (Checksum::default(), 0);
    loop {
        if b.len() - i < need {
            sum.add(&b[checked..i]);
            checked = 0;
            b.drain(..i);
            (base, i) = (base + i as u64, 0);
            let have = b.len();
            let n = ((need.max(CHUNK) - have) as u64).min(size - base - have as u64) as usize;
            b.resize(have + n, 0);
            file.read_exact_at(&mut b[have..], base + have as u64)?;
            if b.len() < need {
                break;
            }
        }
        need = 1;
        places.clear();
        match b[i] {
            b'*' => match parse(&b, i, &mut places, &LIMITS) {
                Parsed::Done(end) if !places.is_empty() => {
                    let word = |i: usize| &b[places[i].0 as usize..places[i].1 as usize];
                    let chosen = (places.len() == 2 && word(0).eq_ignore_ascii_case(b"select"))
                        .then(|| text::int(word(1)))
                        .flatten();
                    match (chosen, at) {
                        (Some(n), _) => db = n as u32,
                        // Changes without a place, or with one that nobody knows.
                        (None, None) => whole = false,
                        _ => {}
                    }
                    if let Some(at) = &mut at {
                        let mark = feed::time_of(&b, &places);
                        ms = ms.max(mark);
                        // See `changes::came`.
                        let gap = if mark.is_some() { GAP } else { LONG };
                        if let Some(ms) = ms.filter(|_| mark.is_some() || !open && !ping)
                            && points.back().is_none_or(|p| *at >= p.at + gap)
                        {
                            points.push_back(Point { at: *at, ms, db });
                        }
                        *at += (end - i) as u64;
                    }
                    ping = word(0).eq_ignore_ascii_case(b"ping");
                    open = !word(0).eq_ignore_ascii_case(b"exec") && (open || word(0).eq_ignore_ascii_case(b"multi"));
                    i = end;
                }
                Parsed::More(n) => need = n,
                _ => return Err(Error::new(ErrorKind::InvalidData, "a change that makes no sense")),
            },
            b'#' => match b[i..].iter().position(|c| *c == b'\n') {
                Some(n) => {
                    let line = &b[i..i + n];
                    if let Some(value) = line.strip_prefix(b"#SUM:") {
                        if !sum.finish(&b[checked..i], value) {
                            let at = base + i as u64;
                            return Err(Error::new(
                                ErrorKind::InvalidData,
                                format!("AOF checksum mismatch at byte {at}"),
                            ));
                        }
                        checked = i + n + 1;
                    }
                    if let Some(p) = Past::of_line(line)
                        && at != Some(p.at)
                    {
                        // What was before belongs to another history, or to none.
                        whole &= at.is_none();
                        piece.seams.clear();
                        points.clear();
                        ms = None;
                        at = Some(p.at);
                    }
                    ms = ms.max(crate::changes::of_line(line));
                    i += n + 1;
                    if let Some(at) = at {
                        piece.seam(at, base + i as u64);
                    }
                }
                None => need = b.len() - i + 1,
            },
            // Room that a server left behind which could not clean up.
            _ => break,
        }
    }
    Ok(at.map(|end| Seen { piece, points, end, whole }))
}

#[cfg(test)]
mod tests {
    use super::*;
    fn all(p: &Pieces, from: u64, to: u64) -> String {
        let (mut at, mut s) = (from, String::new());
        while at < to {
            let (f, offset, end) = p.find(at).unwrap();
            let mut b = vec![0; (end.min(to) - at) as usize];
            f.read_exact_at(&mut b, offset).unwrap();
            s.push_str(std::str::from_utf8(&b).unwrap());
            at = end.min(to);
        }
        s
    }
    #[test]
    fn files_from_before_the_start() {
        let dir = std::env::temp_dir().join(format!("densor-history-{}", std::process::id()));
        let _ = std::fs::create_dir(&dir);
        let id = "a".repeat(40);
        let mark = |ms: u64| format!("*2\r\n$4\r\nPING\r\n$25\r\ndensor-time {ms:013}\r\n");
        let del = "*2\r\n$3\r\nDEL\r\n$1\r\na\r\n".to_string();
        let select = "*2\r\n$6\r\nSELECT\r\n$1\r\n3\r\n".to_string();
        // The first one names its place late, the second one begins with a database that is no part of the stream.
        let (one, two) = (mark(5) + &select + &del, mark(7) + &del);
        let first = format!("{del}#ID:{id}:1000\r\n{one}");
        let at = 1000 + one.len() as u64;
        let second = format!("{select}#ID:{id}:{at}\r\n#TERMS:x\r\n{two}#TS:17\r\n{del}#ID:{id}:");
        let end = at + (two.len() + del.len()) as u64;
        let second = format!("{second}{end}\r\n{del}*2\r\n$3\r\nDE");
        let end = end + del.len() as u64;
        let write = |name: &str, s: &str| {
            std::fs::write(dir.join(name), s).unwrap();
            look(&dir.join(name), name, s.len() as u64).unwrap()
        };
        let (a, b) = (write("a", &first).unwrap(), write("b", &second).unwrap());
        assert!(!a.whole && b.whole && write("c", &del).is_none());
        assert_eq!((a.end, a.piece.from(), b.end, b.piece.from()), (at, 1000, end, at));
        assert_eq!(a.points, [Point { at: 1000, ms: 5, db: UNKNOWN }]);
        assert_eq!(b.points, [Point { at, ms: 7, db: 3 }]);

        let mut p = Pieces::default();
        let live = Arc::new(File::open(dir.join("b")).unwrap());
        p.begin("b", &live, end, second.len() as u64 - 11);
        p.before = vec![("a".into(), 1), ("b".into(), 2)];
        assert!(p.join(b.piece, end) && p.list.len() == 1 && p.has("a"));
        p.before.clear();
        assert!(!p.has("a") && p.join(a.piece, at) && p.list.len() == 2 && p.has("a"));
        assert_eq!(all(&p, 1000, end), format!("{one}{two}{del}{del}"));
        assert_eq!(all(&p, at + 5, end - 3), format!("{two}{del}{del}")[5..two.len() + 2 * del.len() - 3]);
        assert!(p.find(999).is_none());
        p.trim(end, end - at + 1);
        assert_eq!(p.from(), Some(1000));
        p.trim(end, end - at);
        assert_eq!(p.from(), Some(at));
        // Without marks the file says the time, and there are places to begin all the same, but not in a transaction and
        // not behind what belongs to the next change.
        let big = format!("*2\r\n$3\r\nDEL\r\n${LONG}\r\n{}\r\n", "x".repeat(LONG as usize));
        let (multi, exec) = ("*1\r\n$5\r\nMULTI\r\n", "*1\r\n$4\r\nEXEC\r\n");
        let gone = "*2\r\n$4\r\nPING\r\n$14\r\ndensor-expired\r\n";
        // So long that only the PING behind it makes the way long enough.
        let near = format!("*2\r\n$3\r\nDEL\r\n${}\r\n{}\r\n", LONG - 60, "x".repeat(LONG as usize - 60));
        let s = format!("{multi}{big}{del}{exec}{del}{near}{gone}{del}{del}");
        let e = write("e", &format!("{select}#ID:{id}:50\r\n#TIME:9\r\n{s}")).unwrap();
        let place = |n: usize| 50 + n as u64;
        let (one, two) = (multi.len() + big.len() + del.len() + exec.len(), del.len() + near.len());
        let two = one + two + gone.len() + del.len();
        assert_eq!(e.points, [50, place(one), place(two)].map(|at| Point { at, ms: 9, db: 3 }));
        // A file with another place in the middle has only what follows.
        let broken = write("d", &format!("#ID:{id}:1\r\n{del}#ID:{id}:9\r\n{del}")).unwrap();
        assert!(!broken.whole && broken.piece.from() == 9);
        ["a", "b", "c", "d", "e"].iter().for_each(|n| std::fs::remove_file(dir.join(n)).unwrap());
        std::fs::remove_dir(&dir).unwrap();
    }
}
