//! The commands, by the kind of data they work on.
use crate::exec::{Handler, NOT_INT, Res};
use densor_store::bytes::Rng;
use std::collections::HashMap;

pub mod admin;
pub mod client;
pub mod debug;
pub mod dump;
pub mod hash;
pub mod info;
pub mod keys;
pub mod list;
pub mod multi;
pub mod pubsub;
pub mod set;
pub mod sort;
pub mod strings;
pub mod table;
pub mod zset;

pub type List = &'static [(&'static str, Handler)];
pub fn handlers() -> HashMap<&'static str, Handler> {
    let all: &[List] = &[
        admin::LIST,
        client::LIST,
        debug::LIST,
        dump::LIST,
        hash::LIST,
        info::LIST,
        keys::LIST,
        list::LIST,
        multi::LIST,
        pubsub::LIST,
        set::LIST,
        sort::LIST,
        strings::LIST,
        table::LIST,
        zset::LIST,
    ];
    let mut m = HashMap::new();
    for (n, h) in all.iter().flat_map(|l| l.iter()) {
        assert!(m.insert(*n, *h).is_none(), "{n} is there twice");
    }
    m
}
/// Up to `count` different numbers below `n`, in the order in which chance picks them.
pub fn pick(r: &mut Rng, n: usize, count: usize) -> Vec<usize> {
    if count * 3 >= n {
        let mut v: Vec<usize> = (0..n).collect();
        for i in 0..count.min(n) {
            v.swap(i, i + r.below((n - i) as u64) as usize);
        }
        v.truncate(count);
        return v;
    }
    let mut seen = std::collections::HashSet::new();
    let mut v = vec![];
    while v.len() < count {
        let x = r.below(n as u64) as usize;
        if seen.insert(x) {
            v.push(x);
        }
    }
    v
}
/// The count of SRANDMEMBER and its relatives. Negative: the same one may come again.
pub fn sample_size(b: &[u8]) -> Res<i64> {
    let n = crate::text::int(b).ok_or(NOT_INT)?;
    if n < -(i64::MAX / 2) || n > i64::MAX / 2 { Err("ERR value is out of range".into()) } else { Ok(n) }
}
/// Compares a word of a request with a keyword in small letters.
#[inline(always)]
pub fn is(a: &[u8], word: &str) -> bool {
    a.eq_ignore_ascii_case(word.as_bytes())
}
