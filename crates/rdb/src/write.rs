use crate::listpack::Builder;
use crate::lzf::Lzf;
use crate::read::Access;
use crate::{Error, Group, StreamId, Value, crc64, joined, parse_int};

/// Calls the function once per element, in order. It must give the same elements when it runs again, because a
/// value that turns out too large for the packed form is written a second time.
pub type Items<'a> = &'a dyn Fn(&mut dyn FnMut(&[u8]));
pub type Scored<'a> = &'a dyn Fn(&mut dyn FnMut(&[u8], f64));
/// Field, value, expiry in unix ms.
pub type Fields<'a> = &'a dyn Fn(&mut dyn FnMut(&[u8], &[u8], Option<u64>));
pub type StreamEntries<'a> = &'a dyn Fn(&mut dyn FnMut(StreamId, &[(&[u8], &[u8])]));

/// A borrowed value: the number of elements and a function that walks over them.
#[derive(Clone, Copy)]
pub enum ValueRef<'a> {
    Str(&'a [u8]),
    List(usize, Items<'a>),
    Set(usize, Items<'a>),
    ZSet(usize, Scored<'a>),
    Hash(usize, Fields<'a>),
    Stream(StreamRef<'a>),
}

#[derive(Clone, Copy)]
pub struct StreamRef<'a> {
    pub len: usize,
    pub entries: StreamEntries<'a>,
    pub last_id: StreamId,
    pub first_id: StreamId,
    pub max_deleted_id: StreamId,
    pub entries_added: u64,
    pub groups: &'a [Group],
}

/// Who must be able to load a hash with field expiry. Everything else is the same for all.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum Target {
    /// Version 11: Redis 7.2 and later and every Valkey. A hash with field expiry is refused.
    #[default]
    Common,
    /// Version 10: Redis 7.0.
    Redis70,
    /// Version 9: Redis 5.0 to 6.2 and KeyDB. Functions are left out, these servers have none.
    Redis5,
    /// Version 12: Redis 7.4 and later.
    Redis,
    /// Version 80: Valkey 9 and later.
    Valkey,
}

impl Target {
    pub fn version(self) -> u32 {
        match self {
            Target::Common => 11,
            Target::Redis70 => 10,
            Target::Redis5 => 9,
            Target::Redis => 12,
            Target::Valkey => 80,
        }
    }
}

#[derive(Clone, Copy, Debug, Default)]
pub struct Options {
    pub target: Target,
    /// LZF for strings over 20 bytes.
    pub compress: bool,
}

// Limits of the packed forms in the default configuration of Redis 7.2.
const HASH_MAX: usize = 512;
const ZSET_MAX: usize = 128;
const SET_MAX: usize = 128;
const INTSET_MAX: usize = 512;
const ITEM_MAX: usize = 64;
const LIST_NODE: usize = 8192;
const STREAM_NODE: usize = 4096;
const STREAM_ENTRIES: usize = 100;
/// A listpack counts its bytes in 32 bits. XADD of Redis has the same limit.
const STREAM_ENTRY_MAX: usize = 1 << 30;

fn put_len(n: u64, out: &mut Vec<u8>) {
    match n {
        0..64 => out.push(n as u8),
        64..16384 => out.extend_from_slice(&[0x40 | (n >> 8) as u8, n as u8]),
        _ => match u32::try_from(n) {
            Ok(n) => {
                out.push(0x80);
                out.extend_from_slice(&n.to_be_bytes());
            }
            Err(_) => {
                out.push(0x81);
                out.extend_from_slice(&n.to_be_bytes());
            }
        },
    }
}

fn put_id(id: StreamId, out: &mut Vec<u8>) {
    put_len(id.ms, out);
    put_len(id.seq, out);
}

fn raw_id(id: StreamId) -> [u8; 16] {
    (u128::from(id.ms) << 64 | u128::from(id.seq)).to_be_bytes()
}

fn put_str(s: &[u8], lzf: &mut Option<Lzf>, out: &mut Vec<u8>) {
    if s.len() <= 11
        && let Some(v) = parse_int(s).and_then(|v| i32::try_from(v).ok())
    {
        let b = v.to_le_bytes();
        let (t, n) = if i8::try_from(v).is_ok() {
            (0xc0, 1)
        } else if i16::try_from(v).is_ok() {
            (0xc1, 2)
        } else {
            (0xc2, 4)
        };
        out.push(t);
        return out.extend_from_slice(&b[..n]);
    }
    if s.len() > 20
        && let Some(z) = lzf
    {
        // The compressed length stands in front, so leave room for the longest form and close the gap after.
        let at = out.len();
        out.extend_from_slice(&[0; 19]);
        if z.compress(s, out) {
            let mut head = Vec::with_capacity(19);
            head.push(0xc3);
            put_len((out.len() - at - 19) as u64, &mut head);
            put_len(s.len() as u64, &mut head);
            out.splice(at..at + 19, head);
            return;
        }
        out.truncate(at);
    }
    put_len(s.len() as u64, out);
    out.extend_from_slice(s);
}

fn put_member(m: &[u8], s: f64, lp: &mut Builder) {
    lp.push(m);
    if s.fract() == 0.0 && s.abs() < 9e15 {
        lp.int(s as i64);
    } else if s.is_finite() && !(1e-5..1e17).contains(&s.abs()) {
        lp.push(format!("{s:e}").as_bytes());
    } else {
        lp.push(s.to_string().as_bytes());
    }
}

thread_local! {
    /// The table of the last value that was encoded alone. To make a new one takes longer than most values do.
    static TABLE: std::cell::Cell<Option<Lzf>> = const { std::cell::Cell::new(None) };
}
struct Encoder {
    opt: Options,
    lp: Builder,
    body: Vec<u8>,
    lzf: Option<Lzf>,
}

const COUNT: Error = Error::Invalid("number of elements differs from the announced one");
const EMPTY: Error = Error::Invalid("empty collection");

fn check(announced: usize, seen: usize) -> Result<(), Error> {
    if announced == seen { Ok(()) } else { Err(COUNT) }
}

impl Encoder {
    fn new(opt: Options) -> Self {
        let lzf = opt.compress.then(|| TABLE.take().unwrap_or_else(Lzf::new));
        Encoder { opt, lp: Builder::default(), body: vec![], lzf }
    }

    /// Appends type, key (for a file) and value.
    fn put(&mut self, key: Option<&[u8]>, v: ValueRef<'_>, out: &mut Vec<u8>) -> Result<(), Error> {
        let at = out.len();
        out.push(0);
        if let Some(k) = key {
            put_str(k, &mut self.lzf, out);
        }
        out[at] = match v {
            ValueRef::Str(s) => {
                put_str(s, &mut self.lzf, out);
                0
            }
            ValueRef::List(0, _) | ValueRef::Set(0, _) | ValueRef::ZSet(0, _) | ValueRef::Hash(0, _) => {
                return Err(EMPTY);
            }
            ValueRef::List(n, f) => self.list(n, f, out)?,
            ValueRef::Set(n, f) => self.set(n, f, out)?,
            ValueRef::ZSet(n, f) => self.zset(n, f, out)?,
            ValueRef::Hash(n, f) => self.hash(n, f, out)?,
            ValueRef::Stream(s) => self.stream(s, out)?,
        };
        Ok(())
    }

    fn put_lp(&mut self, out: &mut Vec<u8>) {
        put_str(self.lp.finish(), &mut self.lzf, out);
    }

    /// Whether the reader knows a form that came with this version.
    fn since(&self, version: u32) -> bool {
        self.opt.target.version() >= version
    }

    fn list(&mut self, n: usize, f: Items<'_>, out: &mut Vec<u8>) -> Result<u8, Error> {
        if !self.since(10) {
            put_len(n as u64, out);
            let mut seen = 0;
            f(&mut |s| {
                seen += 1;
                put_str(s, &mut self.lzf, out);
            });
            check(n, seen)?;
            return Ok(1);
        }
        let mut body = std::mem::take(&mut self.body);
        body.clear();
        self.lp.clear();
        let (mut nodes, mut seen) = (0, 0);
        f(&mut |s| {
            seen += 1;
            let large = s.len() > LIST_NODE;
            if self.lp.count > 0 && (large || self.lp.buf.len() + s.len() + 11 > LIST_NODE) {
                body.push(2);
                self.put_lp(&mut body);
                self.lp.clear();
                nodes += 1;
            }
            if large {
                body.push(1);
                put_str(s, &mut self.lzf, &mut body);
                nodes += 1;
            } else {
                self.lp.push(s);
            }
        });
        if self.lp.count > 0 {
            body.push(2);
            self.put_lp(&mut body);
            nodes += 1;
        }
        put_len(nodes, out);
        out.extend_from_slice(&body);
        self.body = body;
        check(n, seen)?;
        Ok(18)
    }

    fn set(&mut self, n: usize, f: Items<'_>, out: &mut Vec<u8>) -> Result<u8, Error> {
        if n <= INTSET_MAX {
            let (mut ints, mut seen, mut small) = (Vec::with_capacity(n), 0, n <= SET_MAX && self.since(11));
            self.lp.clear();
            f(&mut |s| {
                if ints.len() == seen {
                    ints.extend(parse_int(s));
                }
                seen += 1;
                small &= s.len() <= ITEM_MAX && seen <= n;
                if small {
                    self.lp.push(s);
                }
            });
            check(n, seen)?;
            if ints.len() == n {
                ints.sort_unstable();
                if !ints.is_sorted_by(|a, b| a < b) {
                    return Err(Error::Invalid("duplicate member"));
                }
                let fits = |bits: u32| ints[0] >= -1 << (bits - 1) && ints[n - 1] < 1 << (bits - 1);
                let width = if fits(16) {
                    2
                } else if fits(32) {
                    4
                } else {
                    8
                };
                self.body.clear();
                self.body.extend_from_slice(&(width as u32).to_le_bytes());
                self.body.extend_from_slice(&(n as u32).to_le_bytes());
                ints.iter().for_each(|v| self.body.extend_from_slice(&v.to_le_bytes()[..width]));
                put_str(&self.body, &mut self.lzf, out);
                return Ok(11);
            }
            if small {
                self.put_lp(out);
                return Ok(20);
            }
        }
        put_len(n as u64, out);
        let mut seen = 0;
        f(&mut |s| {
            seen += 1;
            put_str(s, &mut self.lzf, out);
        });
        check(n, seen)?;
        Ok(2)
    }

    fn zset(&mut self, n: usize, f: Scored<'_>, out: &mut Vec<u8>) -> Result<u8, Error> {
        let (mut seen, mut nan) = (0, false);
        if n <= ZSET_MAX && self.since(10) {
            // Servers trust the order of the packed form, so it is made sure here.
            let (mut small, mut sorted) = (true, true);
            let (mut last, mut prev) = (Vec::new(), f64::NEG_INFINITY);
            self.lp.clear();
            f(&mut |m, s| {
                nan |= s.is_nan();
                sorted &= seen == 0 || prev < s || (prev == s && last[..] < *m);
                last.clear();
                last.extend_from_slice(m);
                prev = s;
                seen += 1;
                small &= m.len() <= ITEM_MAX && seen <= n;
                if small {
                    put_member(m, s, &mut self.lp);
                }
            });
            check(n, seen)?;
            if nan {
                return Err(Error::Invalid("score is not a number"));
            }
            if small {
                if !sorted {
                    let mut all: Vec<(f64, Vec<u8>)> = Vec::with_capacity(n);
                    f(&mut |m, s| all.push((s, m.to_vec())));
                    all.sort_by(|a, b| a.partial_cmp(b).unwrap_or(std::cmp::Ordering::Equal));
                    self.lp.clear();
                    all.iter().for_each(|(s, m)| put_member(m, *s, &mut self.lp));
                }
                self.put_lp(out);
                return Ok(17);
            }
            seen = 0;
        }
        put_len(n as u64, out);
        f(&mut |m, s| {
            seen += 1;
            nan |= s.is_nan();
            put_str(m, &mut self.lzf, out);
            out.extend_from_slice(&s.to_le_bytes());
        });
        check(n, seen)?;
        if nan { Err(Error::Invalid("score is not a number")) } else { Ok(5) }
    }

    fn hash(&mut self, n: usize, f: Fields<'_>, out: &mut Vec<u8>) -> Result<u8, Error> {
        let (at, mut seen, mut small, mut first) = (out.len(), 0, n <= HASH_MAX && self.since(10), None::<u64>);
        if small {
            self.lp.clear();
            f(&mut |k, v, t| {
                seen += 1;
                first = first.into_iter().chain(t).min();
                small &= k.len() <= ITEM_MAX && v.len() <= ITEM_MAX && seen <= n;
                if small {
                    self.lp.push(k);
                    self.lp.push(v);
                }
            });
            check(n, seen)?;
            if small && first.is_none() {
                self.put_lp(out);
                return Ok(16);
            }
        }
        if first.is_none() {
            put_len(n as u64, out);
            seen = 0;
            f(&mut |k, v, t| {
                seen += 1;
                first = first.into_iter().chain(t).min();
                put_str(k, &mut self.lzf, out);
                put_str(v, &mut self.lzf, out);
            });
            check(n, seen)?;
            if first.is_none() {
                return Ok(4);
            }
            out.truncate(at);
        }
        let first = first.unwrap_or(0);
        match self.opt.target {
            Target::Common | Target::Redis70 | Target::Redis5 => {
                return Err(Error::Invalid("a hash has fields that expire, which files of this version cannot say"));
            }
            Target::Valkey => put_len(n as u64, out),
            Target::Redis => out.extend_from_slice(&first.to_le_bytes()),
        }
        if self.opt.target == Target::Redis && small {
            // Redis expects the fields sorted by time, those without one (0) last.
            let mut all = Vec::with_capacity(n);
            f(&mut |k, v, t| all.push((t.unwrap_or(u64::MAX), k.to_vec(), v.to_vec())));
            all.sort_by_key(|e| e.0);
            self.lp.clear();
            for (t, k, v) in &all {
                self.lp.push(k);
                self.lp.push(v);
                self.lp.int(if *t == u64::MAX { 0 } else { *t as i64 });
            }
            self.put_lp(out);
            return Ok(25);
        }
        let valkey = self.opt.target == Target::Valkey;
        if !valkey {
            put_len(n as u64, out);
        }
        f(&mut |k, v, t| {
            if !valkey {
                put_len(t.map_or(0, |t| t.saturating_sub(first) + 1), out);
            }
            put_str(k, &mut self.lzf, out);
            put_str(v, &mut self.lzf, out);
            if valkey {
                out.extend_from_slice(&t.map_or(-1, |t| t as i64).to_le_bytes());
            }
        });
        Ok(if valkey { 22 } else { 24 })
    }

    fn stream(&mut self, s: StreamRef<'_>, out: &mut Vec<u8>) -> Result<u8, Error> {
        let mut body = std::mem::take(&mut self.body);
        body.clear();
        self.lp.clear();
        let (mut nodes, mut seen, mut count, mut good) = (0, 0, 0, true);
        let (mut master, mut last) = (StreamId::default(), None);
        let mut names: Vec<Vec<u8>> = vec![];
        (s.entries)(&mut |id, fields| {
            seen += 1;
            good &= last < Some(id) && !fields.is_empty();
            last = Some(id);
            let size: usize = fields.iter().map(|(k, v)| k.len() + v.len()).sum();
            if count == STREAM_ENTRIES || (count > 0 && self.lp.buf.len() + size > STREAM_NODE) {
                self.end_node(count, master, &mut body);
                nodes += 1;
                count = 0;
            }
            let lp = &mut self.lp;
            if count == 0 {
                master = id;
                names = fields.iter().map(|f| f.0.to_vec()).collect();
                lp.clear();
                for v in [1, 0, fields.len() as i64] {
                    lp.int(v);
                }
                names.iter().for_each(|n| lp.push(n));
                lp.int(0);
            }
            count += 1;
            good &= size < STREAM_ENTRY_MAX;
            let same = names.len() == fields.len() && names.iter().zip(fields).all(|(a, b)| a == b.0);
            lp.int(if same { 2 } else { 0 });
            lp.int(id.ms.wrapping_sub(master.ms) as i64);
            lp.int(id.seq.wrapping_sub(master.seq) as i64);
            if !same {
                lp.int(fields.len() as i64);
            }
            for (k, v) in fields {
                if !same {
                    lp.push(k);
                }
                lp.push(v);
            }
            lp.int(if same { fields.len() + 3 } else { 2 * fields.len() + 4 } as i64);
        });
        if count > 0 {
            self.end_node(count, master, &mut body);
            nodes += 1;
        }
        put_len(nodes, out);
        out.extend_from_slice(&body);
        self.body = body;
        check(s.len, seen)?;
        if !good || last > Some(s.last_id) {
            return Err(Error::Invalid("stream entries out of order, without fields or over 1 GB"));
        }
        put_len(s.len as u64, out);
        put_id(s.last_id, out);
        if self.since(10) {
            put_id(s.first_id, out);
            put_id(s.max_deleted_id, out);
            put_len(s.entries_added, out);
        }
        put_len(s.groups.len() as u64, out);
        for g in s.groups {
            put_str(&g.name, &mut self.lzf, out);
            put_id(g.last_id, out);
            if self.since(10) {
                put_len(g.entries_read.unwrap_or(u64::MAX), out);
            }
            put_len(g.pending.len() as u64, out);
            let mut owned = vec![vec![]; g.consumers.len()];
            for p in &g.pending {
                let list = p.consumer.and_then(|c| owned.get_mut(c as usize));
                list.ok_or(Error::Invalid("pending entry without a consumer"))?.push(raw_id(p.id));
                out.extend_from_slice(&raw_id(p.id));
                out.extend_from_slice(&p.delivery_ms.to_le_bytes());
                put_len(p.count, out);
            }
            put_len(g.consumers.len() as u64, out);
            for (c, ids) in g.consumers.iter().zip(&owned) {
                put_str(&c.name, &mut self.lzf, out);
                out.extend_from_slice(&c.seen_ms.to_le_bytes());
                if self.since(11) {
                    out.extend_from_slice(&c.active_ms.unwrap_or(u64::MAX).to_le_bytes());
                }
                put_len(ids.len() as u64, out);
                ids.iter().for_each(|id| out.extend_from_slice(id));
            }
        }
        Ok(match self.opt.target {
            Target::Redis5 => 15,
            Target::Redis70 => 19,
            _ => 21,
        })
    }

    fn end_node(&mut self, count: usize, master: StreamId, body: &mut Vec<u8>) {
        self.lp.buf[6] = count as u8; // the first element, always one byte because a node has at most 100 entries
        body.push(16);
        body.extend_from_slice(&raw_id(master));
        self.put_lp(body);
    }
}

/// Builds a file in memory. Write [`Writer::bytes`] out and call [`Writer::clear`] whenever it is large enough.
pub struct Writer {
    enc: Encoder,
    out: Vec<u8>,
    crc: u64,
    total: u64,
}

impl Writer {
    pub fn new(opt: Options) -> Self {
        let mut w = Self::fragment(opt);
        let v = opt.target.version();
        w.out.extend_from_slice(if v >= 80 { format!("VALKEY{v:03}") } else { format!("REDIS{v:04}") }.as_bytes());
        w
    }

    /// Without header, for a thread that prepares records which another writer counts with [`Writer::pass`].
    pub fn fragment(opt: Options) -> Self {
        Writer { enc: Encoder::new(opt), out: vec![], crc: 0, total: 0 }
    }

    pub fn aux(&mut self, key: &[u8], value: &[u8]) {
        self.out.push(250);
        put_str(key, &mut self.enc.lzf, &mut self.out);
        put_str(value, &mut self.enc.lzf, &mut self.out);
    }

    /// A word that only this program knows, with its value as it is. Returns the place of the value in the file.
    pub fn plain_aux(&mut self, key: &[u8], value: &[u8]) -> u64 {
        self.out.push(250);
        put_len(key.len() as u64, &mut self.out);
        self.out.extend_from_slice(key);
        put_len(value.len() as u64, &mut self.out);
        let at = self.total();
        self.out.extend_from_slice(value);
        at
    }

    pub fn select(&mut self, db: u32) {
        self.out.push(254);
        put_len(u64::from(db), &mut self.out);
    }

    pub fn resize(&mut self, keys: u64, expires: u64) {
        self.out.push(251);
        put_len(keys, &mut self.out);
        put_len(expires, &mut self.out);
    }

    pub fn function(&mut self, code: &[u8]) {
        if !self.enc.since(10) {
            return;
        }
        self.out.push(245);
        put_str(code, &mut self.enc.lzf, &mut self.out);
    }

    fn prefix(&mut self, expire_ms: Option<u64>, access: Access) {
        if let Some(t) = expire_ms {
            self.out.push(252);
            self.out.extend_from_slice(&t.to_le_bytes());
        }
        match access {
            Access::Unknown => {}
            Access::IdleSecs(n) => {
                self.out.push(248);
                put_len(n, &mut self.out);
            }
            Access::Freq(n) => self.out.extend_from_slice(&[249, n]),
        }
    }

    /// Adds a key. After an error the output is as before the call.
    pub fn key(&mut self, key: &[u8], v: ValueRef<'_>, expire_ms: Option<u64>, access: Access) -> Result<(), Error> {
        let at = self.out.len();
        self.prefix(expire_ms, access);
        self.enc.put(Some(key), v, &mut self.out).inspect_err(|_| self.out.truncate(at))
    }

    /// Adds a key whose value comes from [`encode`], or from a DUMP payload without its last ten bytes.
    pub fn key_encoded(
        &mut self,
        key: &[u8],
        value: &[u8],
        expire_ms: Option<u64>,
        access: Access,
    ) -> Result<(), Error> {
        let (&t, body) = value.split_first().ok_or(EMPTY)?;
        let target = self.enc.opt.target;
        let known = match target {
            Target::Redis5 => t <= 15,
            Target::Redis70 => t <= 19,
            Target::Common => t <= 21,
            Target::Valkey => t <= 22,
            Target::Redis => t <= 21 || matches!(t, 24 | 25),
        };
        if !known {
            return Err(Error::Invalid("value type is not part of the version of this file"));
        }
        self.prefix(expire_ms, access);
        self.out.push(t);
        put_str(key, &mut self.enc.lzf, &mut self.out);
        self.out.extend_from_slice(body);
        Ok(())
    }

    /// Counts so many bytes of whole records made by [`Writer::fragment`] with the same options, which the caller writes
    /// out himself behind everything before. `sum` is their own checksum. No other bytes may wait here.
    pub fn pass(&mut self, len: u64, sum: u64) {
        debug_assert!(self.out.is_empty());
        self.crc = joined(self.crc, sum, len);
        self.total += len;
    }
    /// The checksum of what was written out.
    pub fn sum(&self) -> u64 {
        self.crc
    }

    /// Adds the end mark and the checksum.
    pub fn end(&mut self) {
        self.out.push(255);
        let sum = crc64(self.crc, &self.out);
        self.out.extend_from_slice(&sum.to_le_bytes());
    }

    pub fn bytes(&self) -> &[u8] {
        &self.out
    }

    /// Forgets the bytes of a fragment, which has no checksum, and keeps the room for the next ones.
    pub fn reset(&mut self) {
        self.out.clear();
        self.out.shrink_to(4 << 20);
    }

    /// Forgets the bytes, which the caller has written out, and keeps the checksum over them.
    pub fn clear(&mut self) {
        self.crc = crc64(self.crc, &self.out);
        self.total += self.out.len() as u64;
        self.out.clear();
    }

    /// Size of the file so far.
    pub fn total(&self) -> u64 {
        self.total + self.out.len() as u64
    }
}

/// The type byte and the value as they stand in a file, for [`Writer::key_encoded`].
pub fn encode(v: ValueRef<'_>, opt: Options) -> Result<Vec<u8>, Error> {
    let (mut out, mut e) = (vec![], Encoder::new(opt));
    let r = e.put(None, v, &mut out);
    if e.lzf.is_some() {
        TABLE.set(e.lzf.take());
    }
    r.map(|_| out)
}

/// A DUMP payload, version 11 unless a hash has field expiry or the reader is older.
pub fn dump(v: ValueRef<'_>, opt: Options) -> Result<Vec<u8>, Error> {
    let mut out = encode(v, opt)?;
    let version = if out[0] > 21 { opt.target.version() } else { opt.target.version().min(11) };
    out.extend_from_slice(&(version as u16).to_le_bytes());
    let sum = crc64(0, &out);
    out.extend_from_slice(&sum.to_le_bytes());
    Ok(out)
}

impl Value {
    /// Lends the value to the writer.
    pub fn with_ref<R>(&self, f: impl FnOnce(ValueRef<'_>) -> R) -> R {
        match self {
            Value::Str(s) => f(ValueRef::Str(s)),
            Value::List(v) => f(ValueRef::List(v.len(), &|g| v.iter().for_each(|s| g(s)))),
            Value::Set(v) => f(ValueRef::Set(v.len(), &|g| v.iter().for_each(|s| g(s)))),
            Value::ZSet(v) => f(ValueRef::ZSet(v.len(), &|g| v.iter().for_each(|(m, s)| g(m, *s)))),
            Value::Hash(v) => f(ValueRef::Hash(v.len(), &|g| v.iter().for_each(|(k, x, t)| g(k, x, *t)))),
            Value::Stream(s) => f(ValueRef::Stream(StreamRef {
                len: s.entries.len(),
                entries: &|g| {
                    let mut fields = vec![];
                    for (id, e) in &s.entries {
                        fields.clear();
                        fields.extend(e.iter().map(|(k, v)| (&k[..], &v[..])));
                        g(*id, &fields);
                    }
                },
                last_id: s.last_id,
                first_id: s.first_id,
                max_deleted_id: s.max_deleted_id,
                entries_added: s.entries_added,
                groups: &s.groups,
            })),
        }
    }
}
