//! What the tests of the store share.
use densor_store::db::{Db, Key, Local, Store};
use std::time::{SystemTime, UNIX_EPOCH};

pub fn now() -> u64 {
    SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_millis() as u64
}
/// Runs `f` with the writer lock of a key, inside a turn.
pub fn locked<R>(s: &Store, l: &mut Local, n: usize, key: &[u8], f: impl FnOnce(&Db, &mut Local, &Key) -> R) -> R {
    s.epochs.enter(l.id);
    let (db, k) = (s.db(n), s.key(key));
    let seg = db.seg_of(k.h);
    db.lock(s, seg, false);
    let r = f(db, l, &k);
    db.unlock(seg, false);
    s.epochs.leave(l.id);
    r
}
