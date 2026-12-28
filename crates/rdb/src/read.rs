use crate::legacy::{intset, ziplist, zipmap};
use crate::listpack::{Item, Iter, parse_score};
use crate::{Consumer, Error, Group, Pending, Stream, StreamEntry, StreamId, Value, crc64, lzf};
use std::borrow::Cow;
use std::collections::{HashMap, HashSet};
use std::io::{BufRead, ErrorKind, Read};
use std::sync::Arc;

/// What the file says about the last use of a key.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum Access {
    #[default]
    Unknown,
    IdleSecs(u64),
    /// The logarithmic counter of the LFU policies.
    Freq(u8),
}

/// Receives the content of a file in the order in which it is stored. An error stops [`read`].
pub trait Sink {
    /// The version of the file. An error stops the reader.
    fn version(&mut self, _version: u32) -> Result<(), Error> {
        Ok(())
    }
    fn key(&mut self, key: Vec<u8>, value: Value, expire_ms: Option<u64>, access: Access) -> Result<(), Error>;
    fn select(&mut self, db: u32) -> Result<(), Error>;
    /// Source of a function library.
    fn function(&mut self, code: &[u8]) -> Result<(), Error>;
    fn aux(&mut self, _key: &[u8], _value: &[u8]) -> Result<(), Error> {
        Ok(())
    }
    /// What a module type keeps beside the keys, such as the definition of an index, was passed over.
    fn left_out(&mut self, _module: &str) {}
    /// Number of keys and of keys with expiry that follow. Only a hint, never reserve memory from it unchecked.
    fn resize(&mut self, _keys: u64, _expires: u64) -> Result<(), Error> {
        Ok(())
    }
    fn slot(&mut self, _slot: u64, _keys: u64, _expires: u64) -> Result<(), Error> {
        Ok(())
    }
    /// Whether keys shall come as pieces that other threads can decode.
    fn wants_pieces(&self) -> bool {
        false
    }
    /// Takes records of the database that was selected last. What cannot be in a piece comes one by one as without
    /// them.
    fn piece(&mut self, piece: Piece) -> Result<(), Error> {
        piece.read(self)
    }
}

/// A piece has about so many bytes, or one longer record.
const PIECE: usize = 256 << 10;
/// A record that crosses the end of the input buffer goes into a piece up to this size. It is in memory twice then.
const LONG: usize = 16 << 20;

/// Whole records of one database as they stand in the file. Any thread can decode them.
pub struct Piece {
    b: Vec<u8>,
    db: u32,
    version: u32,
    valkey: bool,
}

impl Piece {
    /// Records from a file of this version, where a map says that they are whole.
    pub fn new(b: Vec<u8>, db: u32, version: u32) -> Piece {
        Piece { b, db, version, valkey: version >= 80 }
    }

    pub fn read<S: Sink + ?Sized>(&self, sink: &mut S) -> Result<(), Error> {
        sink.select(self.db)?;
        let mut p = Parser::of_file(self.valkey, self.version);
        let (mut m, mut next) = (Mem { b: &self.b, pos: 0 }, Next::default());
        while m.pos < self.b.len() {
            let e = p.event(&mut m)?;
            next.apply(e, &mut p, sink)?;
        }
        Ok(())
    }

    /// The bytes of the records.
    pub fn size(&self) -> usize {
        self.b.len()
    }
}

const DUP: Error = Error::Corrupt("Duplicate elements detected");
const EMPTY: Error = Error::Corrupt("Empty collection");
/// Largest string that compression may announce: what the length field of LZF holds, and for RESTORE the
/// largest value a client can store.
const FILE_STRING: usize = u32::MAX as usize;
const DUMP_STRING: usize = 512 << 20;

/// Where the bytes come from. The slice lives until the next call.
trait Source {
    fn bytes(&mut self, n: usize) -> Result<&[u8], Error>;
    fn vec(&mut self, n: usize) -> Result<Vec<u8>, Error>;
}

struct Mem<'a> {
    b: &'a [u8],
    pos: usize,
}

impl Source for Mem<'_> {
    #[inline]
    fn bytes(&mut self, n: usize) -> Result<&[u8], Error> {
        let s = self.b[self.pos..].get(..n).ok_or(Error::Truncated)?;
        self.pos += n;
        Ok(s)
    }

    #[inline]
    fn vec(&mut self, n: usize) -> Result<Vec<u8>, Error> {
        Ok(self.bytes(n)?.to_vec())
    }
}

/// For a record that crosses the end of the input buffer. Memory grows with the bytes that arrive.
struct Pipe<'a> {
    input: &'a mut dyn BufRead,
    tmp: Vec<u8>,
    crc: Option<u64>,
    used: u64,
    /// Everything stays in `tmp`, which may grow to this size.
    keeps: Option<usize>,
}

impl Source for Pipe<'_> {
    fn bytes(&mut self, n: usize) -> Result<&[u8], Error> {
        match self.keeps {
            None => self.tmp.clear(),
            Some(most) if n > most.saturating_sub(self.tmp.len()) => return Err(Error::Truncated),
            Some(_) => {}
        }
        let from = self.tmp.len();
        while self.tmp.len() - from < n {
            wait(self.input)?;
            let b = self.input.fill_buf()?;
            let b = &b[..b.len().min(from + n - self.tmp.len())];
            if b.is_empty() {
                return Err(Error::Truncated);
            }
            self.tmp.extend_from_slice(b);
            self.crc = self.crc.map(|c| crc64(c, b));
            let k = b.len();
            self.input.consume(k);
            self.used += k as u64;
        }
        Ok(&self.tmp[from..])
    }

    fn vec(&mut self, n: usize) -> Result<Vec<u8>, Error> {
        self.bytes(n)?;
        let mut v = std::mem::take(&mut self.tmp);
        v.shrink_to_fit();
        Ok(v)
    }
}

/// Waits for input, again after a signal.
fn wait(input: &mut dyn BufRead) -> Result<(), Error> {
    loop {
        match input.fill_buf() {
            Ok(_) => return Ok(()),
            Err(e) if e.kind() == ErrorKind::Interrupted => {}
            Err(e) => return Err(e.into()),
        }
    }
}

enum Len {
    N(u64),
    Enc(u8),
}

#[inline]
fn raw_len(s: &mut impl Source) -> Result<Len, Error> {
    let b = byte(s)?;
    Ok(match (b >> 6, b) {
        (0, _) => Len::N(u64::from(b)),
        (1, _) => Len::N(u64::from(b & 63) << 8 | u64::from(byte(s)?)),
        (_, 0x80) => Len::N(u64::from(u32::from_be_bytes(array(s)?))),
        (_, 0x81) => Len::N(u64::from_be_bytes(array(s)?)),
        (3, _) => Len::Enc(b & 63),
        _ => return Err(Error::Corrupt("Unknown RDB length encoding")),
    })
}

fn len(s: &mut impl Source) -> Result<u64, Error> {
    match raw_len(s)? {
        Len::N(n) => Ok(n),
        Len::Enc(_) => Err(Error::Corrupt("Unknown RDB length encoding")),
    }
}

#[inline]
fn byte(s: &mut impl Source) -> Result<u8, Error> {
    Ok(s.bytes(1)?[0])
}

fn array<const N: usize>(s: &mut impl Source) -> Result<[u8; N], Error> {
    let mut a = [0; N];
    a.copy_from_slice(s.bytes(N)?);
    Ok(a)
}

fn millis(s: &mut impl Source) -> Result<i64, Error> {
    Ok(i64::from_le_bytes(array(s)?))
}

fn raw_id(s: &mut impl Source) -> Result<StreamId, Error> {
    Ok(split_id(&array(s)?))
}

fn split_id(b: &[u8; 16]) -> StreamId {
    let v = u128::from_be_bytes(*b);
    StreamId { ms: (v >> 64) as u64, seq: v as u64 }
}

fn len_id(s: &mut impl Source) -> Result<StreamId, Error> {
    Ok(StreamId { ms: len(s)?, seq: len(s)? })
}

/// Reserve for `n` announced elements, but little: the vector grows with what is really read.
fn some<T>(n: u64) -> Vec<T> {
    Vec::with_capacity(n.min(64) as usize)
}

fn unique<'a>(n: usize, items: impl Iterator<Item = &'a [u8]> + Clone) -> Result<(), Error> {
    // Sorted input needs no table, and a few elements are compared faster than hashed.
    if items.clone().is_sorted_by(|a, b| a < b) {
        return Ok(());
    }
    let dup = if n <= 8 {
        items.clone().enumerate().any(|(i, a)| items.clone().skip(i + 1).any(|b| a == b))
    } else {
        let mut seen = HashSet::with_capacity(n);
        !items.clone().all(|i| seen.insert(i))
    };
    if dup { Err(DUP) } else { Ok(()) }
}

/// The nine letters that a module type has as its name, which its number holds.
fn module(id: u64) -> String {
    const SET: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_";
    (1..=9).map(|i| SET[(id >> (64 - 6 * i) & 63) as usize] as char).collect()
}

enum Event {
    Key(Vec<u8>, Value),
    Expire(Option<u64>),
    Access(Access),
    Select(u32),
    Resize(u64, u64),
    Slot(u64, u64, u64),
    Aux(Vec<u8>, Vec<u8>),
    Function(Vec<u8>),
    Template(u64, Vec<Vec<u8>>),
    LeftOut(String),
    End,
}

struct Parser {
    /// Types from 22 on mean different things in Redis and in Valkey (version 80 and later).
    valkey: bool,
    version: u32,
    max_string: usize,
    /// Field names that hashes of Redis 8 refer to by number.
    templates: HashMap<u64, Vec<Vec<u8>>>,
}

/// Whether this version was there when the reader was made: up to Redis 8.12 and Valkey 9.2.
pub fn known(version: u32) -> bool {
    matches!(version, 1..=17 | 80 | 81)
}
/// Reads one file and stops after its checksum, so that a stream may follow. Returns the bytes used.
pub fn read(input: &mut dyn BufRead, sink: &mut dyn Sink, check_crc: bool) -> Result<u64, Error> {
    let mut head = [0; 9];
    input.read_exact(&mut head)?;
    let valkey = head.starts_with(b"VALKEY");
    if head.starts_with(b"VCS") {
        return Err(Error::Unsupported("compressed file of Valkey (VCS)".into()));
    }
    let digits = &head[if valkey { 6 } else { 5 }..];
    if !(valkey || head.starts_with(b"REDIS")) || !digits.iter().all(u8::is_ascii_digit) {
        return Err(Error::Corrupt("Wrong signature trying to load DB from file"));
    }
    let version = digits.iter().fold(0, |n, d| n * 10 + u32::from(d - b'0'));
    if version == 0 || valkey != (version >= 80) {
        return Err(Error::Unsupported(format!("RDB version {version}")));
    }
    sink.version(version)?;
    let mut r = Reader {
        p: Parser::of_file(valkey, version),
        next: Next::default(),
        piece: vec![],
        db: 0,
        crc: check_crc.then(|| crc64(0, &head)),
        used: 9,
    };
    let end = r.run(input, sink);
    // Also before an error: an earlier record may be broken, and that is what counts then.
    r.give(sink)?;
    end.map(|()| r.used)
}

/// What the file said about the key that comes next.
#[derive(Default)]
struct Next {
    expire: Option<u64>,
    access: Access,
}

impl Next {
    fn is_empty(&self) -> bool {
        self.expire.is_none() && self.access == Access::Unknown
    }

    /// False at the end of the file.
    #[inline]
    fn apply<S: Sink + ?Sized>(&mut self, e: Event, p: &mut Parser, sink: &mut S) -> Result<bool, Error> {
        match e {
            Event::Key(k, v) => sink.key(k, v, self.expire.take(), std::mem::take(&mut self.access))?,
            Event::Expire(at) => self.expire = at,
            Event::Access(a) => self.access = a,
            Event::Select(db) => sink.select(db)?,
            Event::Resize(n, e) => sink.resize(n, e)?,
            Event::Slot(s, n, e) => sink.slot(s, n, e)?,
            Event::Aux(k, v) => sink.aux(&k, &v)?,
            Event::Function(code) => sink.function(&code)?,
            Event::Template(id, names) => drop(p.templates.insert(id, names)),
            Event::LeftOut(module) => sink.left_out(&module),
            Event::End => return Ok(false),
        }
        Ok(true)
    }
}

/// Where the reader of a file is.
struct Reader {
    p: Parser,
    next: Next,
    /// Records for the next piece, and their database.
    piece: Vec<u8>,
    db: u32,
    crc: Option<u64>,
    used: u64,
}

impl Reader {
    fn run(&mut self, input: &mut dyn BufRead, sink: &mut dyn Sink) -> Result<(), Error> {
        let pieces = sink.wants_pieces();
        let mut more = true;
        while more {
            wait(input)?;
            let avail = input.fill_buf()?;
            let (mut m, mut whole) = (Mem { b: avail, pos: 0 }, 0);
            while more {
                if pieces && self.next.is_empty() {
                    let end = self.p.skim(&mut m, PIECE.saturating_sub(self.piece.len()));
                    self.piece.extend_from_slice(&avail[whole..m.pos]);
                    whole = m.pos;
                    if self.piece.len() >= PIECE {
                        self.give(sink)?;
                        continue;
                    }
                    if matches!(end, Err(Error::Truncated)) {
                        break;
                    }
                }
                match self.p.event(&mut m) {
                    Ok(e) => (more, whole) = (self.apply(e, sink)?, m.pos),
                    Err(Error::Truncated) => break,
                    Err(e) => return Err(e),
                }
            }
            self.crc = self.crc.map(|c| crc64(c, &avail[..whole]));
            self.used += whole as u64;
            input.consume(whole);
            if more {
                more = self.crossing(input, sink)?;
            }
        }
        if self.p.version >= 5 {
            let mut sum = [0; 8];
            input.read_exact(&mut sum)?;
            self.used += 8;
            let sum = u64::from_le_bytes(sum);
            // Zero means that the writer had checksums turned off.
            if sum != 0 && self.crc.is_some_and(|c| c != sum) {
                return Err(Error::Checksum);
            }
        }
        Ok(())
    }

    /// Reads one record that is not whole in the input buffer. False at the end of the file.
    fn crossing(&mut self, input: &mut dyn BufRead, sink: &mut dyn Sink) -> Result<bool, Error> {
        let mut seen = vec![];
        if sink.wants_pieces() && self.next.is_empty() {
            let (from, tmp) = (self.piece.len(), std::mem::take(&mut self.piece));
            let mut pipe = Pipe { input: &mut *input, tmp, crc: None, used: 0, keeps: Some(from + LONG) };
            let r = self.p.record(&mut pipe);
            self.piece = pipe.tmp;
            if r.is_ok() {
                self.crc = self.crc.map(|c| crc64(c, &self.piece[from..]));
                self.used += (self.piece.len() - from) as u64;
                return Ok(true);
            }
            seen = self.piece.split_off(from);
        }
        // What was taken from the input in vain comes once more.
        let mut input = (&seen[..]).chain(input);
        let mut pipe = Pipe { input: &mut input, tmp: vec![], crc: self.crc, used: self.used, keeps: None };
        let end = self.used + seen.len() as u64;
        let mut more = true;
        while more {
            let e = self.p.event(&mut pipe)?;
            more = self.apply(e, sink)?;
            if pipe.used >= end {
                break;
            }
        }
        (self.crc, self.used) = (pipe.crc, pipe.used);
        Ok(more)
    }

    fn apply(&mut self, e: Event, sink: &mut dyn Sink) -> Result<bool, Error> {
        // These change what the sink does with the keys that follow, not with those before.
        if matches!(e, Event::Select(_) | Event::Aux(..) | Event::Function(_)) {
            self.give(sink)?;
        }
        if let Event::Select(db) = e {
            self.db = db;
        }
        self.next.apply(e, &mut self.p, sink)
    }

    fn give(&mut self, sink: &mut dyn Sink) -> Result<(), Error> {
        if self.piece.is_empty() {
            return Ok(());
        }
        let b = std::mem::replace(&mut self.piece, Vec::with_capacity(PIECE + PIECE / 8));
        sink.piece(Piece { b, db: self.db, version: self.p.version, valkey: self.p.valkey })
    }
}

/// Decodes a DUMP payload.
pub fn restore(payload: &[u8]) -> Result<Value, Error> {
    let (body, foot) = payload.split_last_chunk::<10>().ok_or(Error::Truncated)?;
    let (ver, sum) = foot.split_at(2);
    let version = u32::from(u16::from_le_bytes([ver[0], ver[1]]));
    if crc64(crc64(0, body), ver).to_le_bytes() != sum {
        return Err(Error::Checksum);
    }
    if version == 0 {
        return Err(Error::Unsupported("DUMP version 0".into()));
    }
    let mut p = Parser { valkey: version >= 80, version, max_string: DUMP_STRING, templates: HashMap::new() };
    let mut m = Mem { b: body, pos: 0 };
    let t = byte(&mut m)?;
    let v = p.value(t, &mut m)?;
    // KeyDB has fields of its own behind the value, such as the time of the last change.
    while body.get(m.pos) == Some(&250) {
        m.pos += 1;
        (p.string(&mut m)?, p.string(&mut m)?);
    }
    if m.pos == body.len() { Ok(v) } else { Err(Error::Corrupt("Bytes after the value")) }
}

impl Parser {
    fn of_file(valkey: bool, version: u32) -> Parser {
        Parser { valkey, version, max_string: FILE_STRING, templates: HashMap::new() }
    }

    /// Passes over whole records until they have so many bytes. The error tells what came before that: with
    /// `Truncated` a record that is not whole, else something for `event`. The place is behind the last whole record.
    fn skim(&self, m: &mut Mem, most: usize) -> Result<(), Error> {
        let end = m.pos + most;
        while m.pos < end {
            let start = m.pos;
            if let Err(e) = self.record(m) {
                m.pos = start;
                return Err(e);
            }
        }
        Ok(())
    }

    /// Passes over a key with its value and what is said about it before, and decodes nothing. An error is no verdict:
    /// it means that `event` has to look at it.
    fn record(&self, s: &mut impl Source) -> Result<(), Error> {
        const OTHER: Error = Error::Corrupt("not for a piece");
        let t = loop {
            match byte(s)? {
                253 => drop(s.bytes(4)?),
                252 => drop(s.bytes(8)?),
                249 => drop(byte(s)?),
                248 => drop(len(s)?),
                t => break t,
            }
        };
        let timed = t == 22 && self.valkey;
        if !matches!(t, 0..=5 | 9..=14 | 16..=18 | 20) && !timed {
            return Err(OTHER);
        }
        self.pass(s)?;
        if matches!(t, 0 | 9..=13 | 16 | 17 | 20) {
            return self.pass(s);
        }
        for _ in 0..len(s)? {
            if t == 18 {
                len(s)?;
            }
            self.pass(s)?;
            match t {
                3 => match byte(s)? {
                    253..=255 => {}
                    n => drop(s.bytes(n as usize)?),
                },
                4 => self.pass(s)?,
                5 => drop(s.bytes(8)?),
                22 => {
                    self.pass(s)?;
                    s.bytes(8)?;
                }
                _ => {}
            }
        }
        Ok(())
    }

    /// Passes over a string.
    #[inline]
    fn pass(&self, s: &mut impl Source) -> Result<(), Error> {
        let n = match raw_len(s)? {
            Len::N(n) => n,
            Len::Enc(e @ 0..=2) => 1 << e,
            Len::Enc(3) => {
                let packed = len(s)?;
                len(s)?;
                packed
            }
            Len::Enc(_) => return Err(Error::Corrupt("Unknown RDB string encoding type")),
        };
        s.bytes(usize::try_from(n).map_err(|_| Error::Truncated)?).map(drop)
    }

    #[inline]
    fn event(&mut self, s: &mut impl Source) -> Result<Event, Error> {
        let t = byte(s)?;
        if t < 240 {
            let key = self.string(s)?;
            return Ok(Event::Key(key, self.value(t, s)?));
        }
        let at = |ms: i64| Event::Expire(if ms == -1 { None } else { Some(ms.max(0) as u64) });
        Ok(match t {
            255 => Event::End,
            254 => Event::Select(u32::try_from(len(s)?).map_err(|_| Error::Corrupt("Impossible database number"))?),
            253 => at(i64::from(i32::from_le_bytes(array(s)?)) * 1000),
            252 => at(millis(s)?),
            251 => Event::Resize(len(s)?, len(s)?),
            250 => Event::Aux(self.string(s)?, self.string(s)?),
            249 => Event::Access(Access::Freq(byte(s)?)),
            248 => Event::Access(Access::IdleSecs(len(s)?)),
            247 => {
                let id = len(s)?;
                self.skip_module(s)?;
                Event::LeftOut(module(id))
            }
            245 => Event::Function(self.string(s)?),
            244 => Event::Slot(len(s)?, len(s)?, len(s)?),
            242 if !self.valkey && self.version > 11 => {
                let (id, n) = (len(s)?, len(s)?);
                let mut names = some(n);
                for _ in 0..n {
                    names.push(self.string(s)?);
                }
                unique(names.len(), names.iter().map(|n| &n[..]))?;
                Event::Template(id, names)
            }
            _ => return Err(Error::Unsupported(format!("RDB opcode {t} in version {}", self.version))),
        })
    }

    /// Module data carries its own type marks, so it can be passed over without the module.
    fn skip_module(&self, s: &mut impl Source) -> Result<(), Error> {
        loop {
            match len(s)? {
                0 => return Ok(()),
                1 | 2 => drop(len(s)?),
                3 => drop(s.bytes(4)?),
                4 => drop(s.bytes(8)?),
                5 => drop(self.blob(s)?),
                _ => return Err(Error::Corrupt("Unknown opcode in module data")),
            }
        }
    }

    #[inline]
    fn string(&self, s: &mut impl Source) -> Result<Vec<u8>, Error> {
        match raw_len(s)? {
            Len::N(n) => s.vec(usize::try_from(n).map_err(|_| Error::Truncated)?),
            Len::Enc(e) => self.encoded(e, s),
        }
    }

    /// Like `string`, without a copy when the bytes are stored plainly.
    fn blob<'s>(&self, s: &'s mut impl Source) -> Result<Cow<'s, [u8]>, Error> {
        Ok(match raw_len(s)? {
            Len::N(n) => Cow::Borrowed(s.bytes(usize::try_from(n).map_err(|_| Error::Truncated)?)?),
            Len::Enc(e) => Cow::Owned(self.encoded(e, s)?),
        })
    }

    fn encoded(&self, e: u8, s: &mut impl Source) -> Result<Vec<u8>, Error> {
        let v = match e {
            0 => i64::from(byte(s)? as i8),
            1 => i64::from(i16::from_le_bytes(array(s)?)),
            2 => i64::from(i32::from_le_bytes(array(s)?)),
            3 => {
                let (packed, full) = (len(s)?, len(s)?);
                let full = usize::try_from(full).ok().filter(|n| *n <= self.max_string && *n > 0);
                let full = full.ok_or(Error::Corrupt("Compressed string announces an impossible length"))?;
                return lzf::decompress(s.bytes(usize::try_from(packed).map_err(|_| Error::Truncated)?)?, full);
            }
            _ => return Err(Error::Corrupt("Unknown RDB string encoding type")),
        };
        Ok(Item::Int(v).to_vec())
    }

    #[inline]
    fn value(&mut self, t: u8, s: &mut impl Source) -> Result<Value, Error> {
        if t == 0 { Ok(Value::Str(self.string(s)?)) } else { self.collection(t, s) }
    }

    fn collection(&mut self, t: u8, s: &mut impl Source) -> Result<Value, Error> {
        let v = match (t, self.valkey) {
            (1 | 2, _) => {
                let n = len(s)?;
                let mut v = some(n);
                for _ in 0..n {
                    v.push(self.string(s)?);
                }
                if t == 1 { Value::List(v) } else { Value::Set(v) }
            }
            (3 | 5, _) => {
                let n = len(s)?;
                let mut v = some(n);
                for _ in 0..n {
                    let member = self.string(s)?;
                    let score = if t == 5 { f64::from_le_bytes(array(s)?) } else { text_score(s)? };
                    v.push((member, score));
                }
                Value::ZSet(v)
            }
            (4, _) | (22, true) => {
                let n = len(s)?;
                let mut v = some(n);
                for _ in 0..n {
                    let (field, value) = (self.string(s)?, self.string(s)?);
                    let at = if t == 4 { -1 } else { millis(s)? };
                    if at < -1 {
                        return Err(Error::Corrupt("Impossible expire time of a hash field"));
                    }
                    v.push((field, value, (at >= 0).then_some(at as u64)));
                }
                Value::Hash(v)
            }
            (6, _) => return Err(Error::Unsupported("module type of a Redis 4 release candidate".into())),
            (7, _) => return Err(Error::Unsupported(format!("module type {}", module(len(s)?)))),
            (9, _) => {
                let mut v = vec![];
                zipmap(&self.blob(s)?, |k, x| {
                    v.push((k.to_vec(), x.to_vec(), None));
                    Ok(())
                })?;
                Value::Hash(v)
            }
            (10 | 12 | 13, _) => {
                let mut v = vec![];
                let r = ziplist(&self.blob(s)?, |i| {
                    v.push(i.to_vec());
                    Ok(())
                });
                r.map_err(|e| if t == 12 { Error::Corrupt("Zset ziplist integrity check failed") } else { e })?;
                match t {
                    10 => Value::List(v),
                    12 => Value::ZSet(pairs(v, |m, s| Ok((m, parse_score(&s)?)))?),
                    _ => Value::Hash(pairs(v, |k, x| Ok((k, x, None)))?),
                }
            }
            (11, _) => Value::Set(intset(&self.blob(s)?)?),
            (14 | 18, _) => {
                let mut v = vec![];
                for _ in 0..len(s)? {
                    if t == 14 {
                        ziplist(&self.blob(s)?, |i| {
                            v.push(i.to_vec());
                            Ok(())
                        })?;
                        continue;
                    }
                    match len(s)? {
                        // Only a large element has a node of its own.
                        1 => v.push(Some(self.string(s)?).filter(|e| !e.is_empty()).ok_or(EMPTY)?),
                        2 => all(&self.blob(s)?, &mut v)?,
                        _ => return Err(Error::Corrupt("Quicklist integrity check failed")),
                    }
                }
                Value::List(v)
            }
            (16, _) => {
                let b = self.blob(s)?;
                let mut it = Iter::new(&b)?;
                let mut v = Vec::with_capacity(it.hint() / 2);
                while let Some(k) = it.next()? {
                    v.push((k.to_vec(), it.need()?.to_vec(), None));
                }
                Value::Hash(v)
            }
            (17, _) => {
                let b = self.blob(s)?;
                let mut it = Iter::new(&b)?;
                let mut v = Vec::with_capacity(it.hint() / 2);
                while let Some(m) = it.next()? {
                    v.push((m.to_vec(), it.need()?.score()?));
                }
                Value::ZSet(v)
            }
            (20, _) => {
                let mut v = vec![];
                all(&self.blob(s)?, &mut v)?;
                Value::Set(v)
            }
            (15 | 19 | 21, _) | (26 | 27, false) => return self.stream(t, s),
            (22 | 24, false) => {
                // The final form stores times relative to the smallest one, with 0 for none.
                let base = if t == 24 { millis(s)?.wrapping_sub(1) as u64 } else { 0 };
                let n = len(s)?;
                let mut v = some(n);
                for _ in 0..n {
                    let ttl = len(s)?;
                    let at = if ttl == 0 { None } else { Some(field_time(base.wrapping_add(ttl))?) };
                    v.push((self.string(s)?, self.string(s)?, at));
                }
                Value::Hash(v)
            }
            (23 | 25, false) => {
                if t == 25 {
                    millis(s)?;
                }
                let (b, mut v) = (self.blob(s)?, vec![]);
                let mut it = Iter::new(&b)?;
                while let Some(k) = it.next()? {
                    let (k, x, at) = (k.to_vec(), it.need()?.to_vec(), it.need()?.int()? as u64);
                    v.push((k, x, if at == 0 { None } else { Some(field_time(at)?) }));
                }
                Value::Hash(v)
            }
            (29..=32, false) => self.template_hash(t, s)?,
            (23, true) => return Err(Error::Unsupported("path hash of Valkey 9.2".into())),
            _ => return Err(Error::Unsupported(format!("value type {t} in version {}", self.version))),
        };
        let n = match &v {
            Value::List(v) => v.len(),
            Value::Set(v) => {
                unique(v.len(), v.iter().map(|m| &m[..]))?;
                v.len()
            }
            Value::ZSet(v) => {
                if v.iter().any(|m| m.1.is_nan()) {
                    return Err(Error::Corrupt("Zset with NAN score detected"));
                }
                unique(v.len(), v.iter().map(|m| &m.0[..]))?;
                v.len()
            }
            Value::Hash(v) => {
                unique(v.len(), v.iter().map(|m| &m.0[..]))?;
                v.len()
            }
            Value::Str(_) | Value::Stream(_) => 1,
        };
        if n == 0 { Err(EMPTY) } else { Ok(v) }
    }

    /// A hash whose names are stored once for many hashes (Redis 8, off by default there).
    fn template_hash(&self, t: u8, s: &mut impl Source) -> Result<Value, Error> {
        const BAD: Error = Error::Corrupt("Hash template integrity check failed");
        let mut own = vec![];
        if t % 2 == 1 {
            if len(s)? != 0 {
                return Err(BAD);
            }
            all(&self.blob(s)?, &mut own)?;
        }
        let mut values = vec![];
        let id = if t < 31 {
            let b = self.blob(s)?;
            let mut it = Iter::new(&b)?;
            let id = it.need()?.int()? as u64;
            while let Some(v) = it.next()? {
                values.push(v.to_vec());
            }
            id
        } else {
            let id = if t == 32 { len(s)? } else { 0 };
            let n = if t == 32 { self.templates.get(&id).ok_or(BAD)?.len() } else { own.len() };
            for _ in 0..n {
                values.push(self.string(s)?);
            }
            id
        };
        let names = if t % 2 == 1 { &own } else { self.templates.get(&id).ok_or(BAD)? };
        if names.len() != values.len() || (t % 2 == 1 && id != 0) {
            return Err(BAD);
        }
        Ok(Value::Hash(names.iter().cloned().zip(values).map(|(k, v)| (k, v, None)).collect()))
    }

    fn stream(&self, t: u8, s: &mut impl Source) -> Result<Value, Error> {
        const BAD: Error = Error::Corrupt("Stream integrity check failed");
        let mut st = Stream::default();
        for _ in 0..len(s)? {
            let master = split_id(self.string(s)?.as_slice().try_into().map_err(|_| BAD)?);
            let bad = |_| Error::Corrupt("Stream listpack integrity check failed");
            node(&self.blob(s)?, master, &mut st.entries).map_err(bad)?;
        }
        let ids = st.entries.iter().map(|e| e.0);
        if len(s)? != st.entries.len() as u64 || !ids.clone().is_sorted_by(|a, b| a < b) {
            return Err(BAD);
        }
        st.last_id = len_id(s)?;
        let first = ids.clone().next().unwrap_or_default();
        let last = st.entries.last().map(|e| e.0).unwrap_or_default();
        if last > st.last_id {
            return Err(BAD);
        }
        (st.first_id, st.entries_added) = (first, st.entries.len() as u64);
        if t >= 19 {
            (st.first_id, st.max_deleted_id, st.entries_added) = (len_id(s)?, len_id(s)?, len(s)?);
        }
        for _ in 0..len(s)? {
            let mut g = Group { name: self.string(s)?, last_id: len_id(s)?, ..Group::default() };
            g.entries_read = match () {
                () if t >= 19 => Some(len(s)?).filter(|n| *n != u64::MAX),
                // Old files do not say it. It is certain at both ends of the stream.
                () if g.last_id == st.last_id => Some(st.entries_added),
                () if g.last_id < first => Some(0),
                () if g.last_id == first => Some(1),
                () => None,
            };
            for _ in 0..len(s)? {
                let (id, at, count) = (raw_id(s)?, millis(s)?.max(0) as u64, len(s)?);
                g.pending.push(Pending { id, delivery_ms: at, count, consumer: None });
            }
            g.pending.sort_by_key(|p| p.id);
            if !g.pending.is_sorted_by(|a, b| a.id < b.id) {
                return Err(BAD);
            }
            let mut left = g.pending.len();
            for c in 0..len(s)? {
                let (name, seen) = (self.string(s)?, millis(s)?.max(0) as u64);
                let active = if t >= 21 { u64::try_from(millis(s)?).ok() } else { Some(seen) };
                g.consumers.push(Consumer { name, seen_ms: seen, active_ms: active });
                for _ in 0..len(s)? {
                    let id = raw_id(s)?;
                    let at = g.pending.binary_search_by_key(&id, |p| p.id).map_err(|_| BAD)?;
                    if let Some(old) = g.pending[at].consumer.replace(c as u32) {
                        return Err(Error::Corrupt(match old == c as u32 {
                            true => "Duplicated consumer PEL entry detected",
                            false => "Stream entry is pending for two consumers",
                        }));
                    }
                    left -= 1;
                }
            }
            if t == 27 {
                for _ in 0..len(s)? {
                    let id = raw_id(s)?;
                    let at = g.pending.binary_search_by_key(&id, |p| p.id).map_err(|_| BAD)?;
                    if g.pending[at].consumer.is_some() || left == 0 {
                        return Err(BAD);
                    }
                    left -= 1;
                }
            }
            if left != 0 {
                return Err(BAD);
            }
            unique(g.consumers.len(), g.consumers.iter().map(|c| &c.name[..]))
                .map_err(|_| Error::Corrupt("Duplicate stream consumer detected"))?;
            st.groups.push(g);
        }
        unique(st.groups.len(), st.groups.iter().map(|g| &g.name[..]))?;
        if t >= 26 {
            // Idempotency ids of XADD: limits, then producers with the ids they used. Nothing here keeps them.
            len_id(s)?;
            for _ in 0..len(s)? {
                self.blob(s)?;
                for _ in 0..len(s)? {
                    self.blob(s)?;
                    len_id(s)?;
                }
            }
            len_id(s)?;
        }
        Ok(Value::Stream(Box::new(st)))
    }
}

/// Field times have 48 bits in Redis.
fn field_time(at: u64) -> Result<u64, Error> {
    if at >> 48 == 0 { Ok(at) } else { Err(Error::Corrupt("Impossible expire time of a hash field")) }
}

fn text_score(s: &mut impl Source) -> Result<f64, Error> {
    match byte(s)? {
        253 => Err(Error::Corrupt("Zset with NAN score detected")),
        254 => Ok(f64::INFINITY),
        255 => Ok(f64::NEG_INFINITY),
        n => parse_score(s.bytes(n as usize)?),
    }
}

fn all(lp: &[u8], out: &mut Vec<Vec<u8>>) -> Result<(), Error> {
    let mut it = Iter::new(lp)?;
    out.reserve(it.hint());
    while let Some(i) = it.next()? {
        out.push(i.to_vec());
    }
    Ok(())
}

fn pairs<T>(v: Vec<Vec<u8>>, f: impl Fn(Vec<u8>, Vec<u8>) -> Result<T, Error>) -> Result<Vec<T>, Error> {
    let (mut it, mut out) = (v.into_iter(), vec![]);
    while let Some(a) = it.next() {
        out.push(f(a, it.next().ok_or(Error::Corrupt("Ziplist integrity check failed: odd number of elements"))?)?);
    }
    Ok(out)
}

fn node(lp: &[u8], master: StreamId, out: &mut Vec<StreamEntry>) -> Result<(), Error> {
    const BAD: Error = Error::Corrupt("Stream listpack integrity check failed");
    let mut it = Iter::new(lp)?;
    let (mut live, mut dead, fields) = (it.need()?.int()?, it.need()?.int()?, it.need()?.int()?);
    let mut names: Vec<Arc<[u8]>> = vec![];
    for _ in 0..fields {
        names.push(it.need()?.to_vec().into());
    }
    if it.need()?.int()? != 0 {
        return Err(BAD);
    }
    while let Some(flags) = it.next()? {
        let (flags, ms, seq) = (flags.int()?, it.need()?.int()?, it.need()?.int()?);
        let id = StreamId { ms: master.ms.wrapping_add(ms as u64), seq: master.seq.wrapping_add(seq as u64) };
        let mut fv = vec![];
        let count = if flags & 2 != 0 {
            fv.reserve(names.len().min(it.hint()));
            for n in &names {
                fv.push((n.clone(), it.need()?.to_vec()));
            }
            fields + 3
        } else {
            let n = it.need()?.int()?;
            for _ in 0..n {
                fv.push((it.need()?.to_vec().into(), it.need()?.to_vec()));
            }
            n.wrapping_mul(2).wrapping_add(4)
        };
        if it.need()?.int()? != count {
            return Err(BAD);
        }
        if flags & 1 != 0 {
            dead -= 1;
        } else {
            if fv.is_empty() {
                return Err(BAD);
            }
            live -= 1;
            out.push((id, fv));
        }
    }
    if live != 0 || dead != 0 { Err(BAD) } else { Ok(()) }
}
