//! Reads and writes RDB files and DUMP payloads of Redis and Valkey.
//!
//! [`read`] takes every version from 1 on, [`Writer`] writes version 11 unless a hash has field expiry.
//! Input is treated as hostile: a length is compared with the bytes that are there before memory is reserved.
#![forbid(unsafe_code)]

mod legacy;
mod listpack;
mod lzf;
mod read;
mod write;

pub use densor_crc64::{crc64, joined};
pub use read::{Access, Piece, Sink, known, read, restore};
pub use write::{Fields, Items, Options, Scored, StreamEntries, StreamRef, Target, ValueRef, Writer, dump, encode};

use std::fmt;
use std::sync::Arc;

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct StreamId {
    pub ms: u64,
    pub seq: u64,
}

#[derive(Clone, Debug, PartialEq)]
pub enum Value {
    Str(Vec<u8>),
    List(Vec<Vec<u8>>),
    Set(Vec<Vec<u8>>),
    ZSet(Vec<(Vec<u8>, f64)>),
    /// Field, value, expiry in unix ms.
    Hash(Vec<(Vec<u8>, Vec<u8>, Option<u64>)>),
    Stream(Box<Stream>),
}

/// Id, then fields with values. Names are shared: a file stores them once for about 100 entries, and copies would
/// let a small payload fill the memory.
pub type StreamEntry = (StreamId, Vec<(Arc<[u8]>, Vec<u8>)>);

#[derive(Clone, Debug, Default, PartialEq)]
pub struct Stream {
    pub entries: Vec<StreamEntry>,
    pub last_id: StreamId,
    pub first_id: StreamId,
    pub max_deleted_id: StreamId,
    pub entries_added: u64,
    pub groups: Vec<Group>,
}

#[derive(Clone, Debug, Default, PartialEq)]
pub struct Group {
    pub name: Vec<u8>,
    pub last_id: StreamId,
    /// `None` when the server could not tell (stored as -1).
    pub entries_read: Option<u64>,
    /// Sorted by id.
    pub pending: Vec<Pending>,
    pub consumers: Vec<Consumer>,
}

#[derive(Clone, Copy, Debug, PartialEq)]
pub struct Pending {
    pub id: StreamId,
    pub delivery_ms: u64,
    pub count: u64,
    /// Index in [`Group::consumers`]. `None` only after XNACK of Redis 8. Version 11 has no form for it, so the
    /// writer refuses it: give such an entry an owner or drop it before the value is kept.
    pub consumer: Option<u32>,
}

#[derive(Clone, Debug, Default, PartialEq)]
pub struct Consumer {
    pub name: Vec<u8>,
    pub seen_ms: u64,
    /// `None` when the consumer never got an entry.
    pub active_ms: Option<u64>,
}

#[derive(Debug)]
pub enum Error {
    Io(std::io::Error),
    /// The input ends inside a value.
    Truncated,
    Corrupt(&'static str),
    Checksum,
    /// A valid file with something this crate does not load, such as a module type (with its name).
    Unsupported(String),
    /// The caller of the writer passed a value that has no valid RDB form.
    Invalid(&'static str),
    /// For a sink that wants to stop.
    Sink(String),
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Error::Io(e) => write!(f, "RDB input: {e}"),
            Error::Truncated => f.write_str("Unexpected EOF reading RDB data"),
            Error::Corrupt(s) => f.write_str(s),
            Error::Checksum => f.write_str("RDB CRC error"),
            Error::Unsupported(s) => write!(f, "not supported in RDB data: {s}"),
            Error::Invalid(s) => write!(f, "value cannot be written as RDB: {s}"),
            Error::Sink(s) => f.write_str(s),
        }
    }
}

impl std::error::Error for Error {}

impl From<std::io::Error> for Error {
    fn from(e: std::io::Error) -> Self {
        if e.kind() == std::io::ErrorKind::UnexpectedEof { Error::Truncated } else { Error::Io(e) }
    }
}

/// Decimal text of an integer without the formatting machinery, which is slow for millions of small values.
pub(crate) fn int_text(v: i64, buf: &mut [u8; 20]) -> &[u8] {
    let (mut n, mut i) = (v.unsigned_abs(), 20);
    loop {
        i -= 1;
        buf[i] = b'0' + (n % 10) as u8;
        n /= 10;
        if n == 0 {
            break;
        }
    }
    if v < 0 {
        i -= 1;
        buf[i] = b'-';
    }
    &buf[i..]
}

/// The integer whose decimal text is exactly `s`.
pub(crate) fn parse_int(s: &[u8]) -> Option<i64> {
    let (neg, digits) = match s {
        [b'-', rest @ ..] => (true, rest),
        _ => (false, s),
    };
    if digits.is_empty() || digits.len() > 19 || (digits[0] == b'0' && (neg || digits.len() > 1)) {
        return None;
    }
    let mut n = 0u64;
    for &c in digits {
        let d = c.wrapping_sub(b'0');
        if d > 9 {
            return None;
        }
        n = n * 10 + u64::from(d); // 19 digits fit
    }
    if neg { 0i64.checked_sub_unsigned(n) } else { i64::try_from(n).ok() }
}
