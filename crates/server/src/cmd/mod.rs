//! The commands, by the kind of data they work on.
use crate::exec::{Handler, NOT_INT, Res};
use densor_store::bytes::Rng;
use std::collections::HashMap;

/// Compiles loops twice, once for any processor and once for those with AVX2, and picks when they are called.
macro_rules! wide {
    ($($(#[$m:meta])* fn $n:ident($($a:ident: $t:ty),*) $(-> $r:ty)? $b:block)*) => {$(
        $(#[$m])*
        fn $n($($a: $t),*) $(-> $r)? {
            #[inline(always)]
            fn plain($($a: $t),*) $(-> $r)? $b
            #[cfg(target_arch = "x86_64")]
            {
                #[target_feature(enable = "avx2,popcnt,bmi1,bmi2")]
                fn fast($($a: $t),*) $(-> $r)? {
                    plain($($a),*)
                }
                use std::is_x86_feature_detected as has;
                if has!("avx2") && has!("popcnt") && has!("bmi1") && has!("bmi2") {
                    // SAFETY: the processor knows these instructions.
                    return unsafe { fast($($a),*) };
                }
            }
            plain($($a),*)
        }
    )*};
}

pub mod acl;
pub mod admin;
pub mod bits;
pub mod client;
pub mod cluster;
pub mod debug;
pub mod dump;
pub mod geo;
pub mod group;
pub mod hash;
pub mod hll;
pub mod info;
pub mod keys;
pub mod list;
pub mod memcached;
pub mod multi;
pub mod pubsub;
pub mod repl;
pub mod script;
pub mod sentinel;
pub mod set;
pub mod sort;
pub mod stream;
pub mod strings;
pub mod table;
pub mod zset;

pub type List = &'static [(&'static str, Handler)];
pub fn handlers() -> HashMap<&'static str, Handler> {
    let all: &[List] = &[
        acl::LIST,
        admin::LIST,
        bits::LIST,
        client::LIST,
        cluster::LIST,
        debug::LIST,
        dump::LIST,
        geo::LIST,
        group::LIST,
        hash::LIST,
        hll::LIST,
        info::LIST,
        keys::LIST,
        list::LIST,
        memcached::LIST,
        multi::LIST,
        pubsub::LIST,
        repl::LIST,
        script::LIST,
        sentinel::LIST,
        set::LIST,
        sort::LIST,
        stream::LIST,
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
/// The options EX, PX, EXAT and PXAT of a command. One of them at most, but the same one may come again: then its last
/// value counts, as in Redis.
#[derive(Default)]
pub struct Time<'a>(Option<(usize, &'a [u8])>);
impl<'a> Time<'a> {
    /// Takes the option at `i` and moves `i` to its value. False: it is another word or does not fit here.
    pub fn take(&mut self, a: &[&'a [u8]], i: &mut usize) -> bool {
        let Some(n) = ["ex", "px", "exat", "pxat"].iter().position(|w| is(a[*i], w)) else { return false };
        let fits = self.0.is_none_or(|(was, _)| was == n) && *i + 1 < a.len();
        if fits {
            *i += 1;
            self.0 = Some((n, a[*i]));
        }
        fits
    }
    pub fn none(&self) -> bool {
        self.0.is_none()
    }
    /// The value, the milliseconds in its unit, and whether it counts from now.
    pub fn parts(&self) -> Option<(&'a [u8], i64, bool)> {
        self.0.map(|(n, v)| (v, [1000, 1][n % 2], n < 2))
    }
    /// It came as a moment in milliseconds, the form that goes to replicas and to the log.
    pub fn exact(&self) -> bool {
        self.0.is_some_and(|(n, _)| n == 3)
    }
}
/// Compares a word of a request with a keyword in small letters.
#[inline(always)]
pub fn is(a: &[u8], word: &str) -> bool {
    a.eq_ignore_ascii_case(word.as_bytes())
}
