//! Events about keys, sent to channels when `notify-keyspace-events` asks for them.
use crate::cmd::pubsub::publish;
use crate::config;
use crate::exec::Thread;

pub const KEYSPACE: i64 = 1; // K
pub const KEYEVENT: i64 = 1 << 1; // E
pub const GENERIC: i64 = 1 << 2; // g
pub const STRING: i64 = 1 << 3; // $
pub const LIST: i64 = 1 << 4; // l
pub const SET: i64 = 1 << 5; // s
pub const HASH: i64 = 1 << 6; // h
pub const ZSET: i64 = 1 << 7; // z
pub const EXPIRED: i64 = 1 << 8; // x
pub const EVICTED: i64 = 1 << 9; // e
pub const STREAM: i64 = 1 << 10; // t
pub const MISS: i64 = 1 << 11; // m
pub const NEW: i64 = 1 << 12; // n
const LETTERS: &[(char, i64)] = &[
    ('g', GENERIC),
    ('$', STRING),
    ('l', LIST),
    ('s', SET),
    ('h', HASH),
    ('z', ZSET),
    ('x', EXPIRED),
    ('e', EVICTED),
    ('t', STREAM),
    ('d', 1 << 13),
];
fn all() -> i64 {
    LETTERS.iter().fold(0, |x, l| x | l.1)
}
/// Reads the letters of the setting.
pub fn classes(s: &str) -> Option<i64> {
    s.chars().try_fold(0, |x, c| {
        Some(
            x | match c {
                'A' => all(),
                'K' => KEYSPACE,
                'E' => KEYEVENT,
                'm' => MISS,
                'n' => NEW,
                _ => LETTERS.iter().find(|l| l.0 == c)?.1,
            },
        )
    })
}
/// The letters for a set of classes, in the usual order.
pub fn letters(f: i64) -> String {
    let mut s = String::new();
    if f & all() == all() {
        s.push('A');
    } else {
        s.extend(LETTERS.iter().filter(|l| f & l.1 != 0).map(|l| l.0));
    }
    for (c, x) in [('K', KEYSPACE), ('E', KEYEVENT), ('m', MISS), ('n', NEW)] {
        if f & x != 0 {
            s.push(c);
        }
    }
    s
}
pub fn event(t: &mut Thread, db: usize, class: i64, event: &str, key: &[u8]) {
    let f = config::NOTIFY.get();
    if f & class == 0 {
        return;
    }
    if f & KEYSPACE != 0 {
        let mut ch = format!("__keyspace@{db}__:").into_bytes();
        ch.extend_from_slice(key);
        publish(t, &ch, event.as_bytes(), false);
    }
    if f & KEYEVENT != 0 {
        publish(t, format!("__keyevent@{db}__:{event}").as_bytes(), key, false);
    }
}
