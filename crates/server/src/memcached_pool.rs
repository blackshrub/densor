//! Memcached servers as the place that data comes from. Their clients spread the keys over all of them, so each is asked.
use crate::certs::to_base64;
use crate::memcached::Item;
use crate::migrate::Wire;
use crate::server::srv;
use crate::{clock, cmd, takeover};
use densor_store::value::View;
use std::io::{Error, ErrorKind};
use std::time::{Duration, Instant};

/// A cache does not let its clients wait for longer.
const WAIT: Duration = Duration::from_secs(1);
/// Keys that a server is asked for at once. It reads no more requests while it cannot send its answers.
const PART: usize = 64;
/// The longest that a key can be there, as text.
const LONGEST: usize = 250;

struct Member {
    host: String,
    port: u16,
    link: Option<Link>,
    /// It did not answer, and is not asked again before that.
    again: Instant,
}
struct Link {
    w: Wire,
    /// Before 1.6: it has no meta commands, and tells the end of a key only in the list of all.
    old: bool,
}
/// What one server has for a key.
struct Copy {
    b: Vec<u8>,
    end: Option<u64>,
    /// Seconds since it was used.
    age: Option<u64>,
}
pub struct Pool(Vec<Member>);

/// A value as DUMP gives it, and its end if the server tells it.
pub type Found = (Vec<u8>, Option<u64>);

impl Pool {
    pub fn new(all: Vec<(String, u16)>) -> Self {
        let again = Instant::now();
        Pool(all.into_iter().map(|(host, port)| Member { host, port, link: None, again }).collect())
    }
    /// The value of each key. A server that does not answer counts as empty, as it does for the clients of Memcached.
    pub fn values(&mut self, keys: &[&[u8]]) -> Vec<Option<Found>> {
        keys.chunks(PART).flat_map(|keys| self.part(keys)).collect()
    }
    fn part(&mut self, keys: &[&[u8]]) -> Vec<Option<Found>> {
        let mut found: Vec<Vec<Copy>> = keys.iter().map(|_| vec![]).collect();
        // They work at the same time.
        for m in &mut self.0 {
            m.link.take_if(|l| l.ask(keys).is_err());
        }
        for m in &mut self.0 {
            for (copies, new) in found.iter_mut().zip(m.answers(keys)) {
                copies.extend(new);
            }
        }
        // A key that changed its server has an old value where it was before. The one used last counts, and none when
        // nobody knows which that is.
        let best = |mut l: Vec<Copy>| {
            if l.iter().any(|x| x.age.is_none() && x.b != l[0].b) {
                return None;
            }
            l.sort_by_key(|x| x.age);
            l.into_iter().next().map(|x| (x.b, x.end))
        };
        found.into_iter().map(best).collect()
    }
}
impl Member {
    fn answers(&mut self, keys: &[&[u8]]) -> Vec<Option<Copy>> {
        let start = Instant::now();
        // It may have ended the connection, for example after a long rest.
        if let Some(mut l) = self.link.take()
            && let Ok(all) = l.answers(keys)
        {
            self.link = Some(l);
            return all;
        }
        if start < self.again {
            return vec![];
        }
        let new = Link::open(&self.host, self.port, WAIT).and_then(|mut l| {
            l.ask(keys)?;
            Ok((l.answers(keys)?, l))
        });
        match new {
            Ok((all, l)) => {
                self.link = Some(l);
                all
            }
            Err(e) => {
                // One that takes long to fail is asked less often.
                self.again = Instant::now() + (start.elapsed() * 10).max(WAIT);
                takeover::trouble("A Memcached server does not answer", format!("{}:{}: {e}", self.host, self.port));
                vec![]
            }
        }
    }
}
fn wrong(line: &[u8]) -> Error {
    Error::other(String::from_utf8_lossy(line).trim_end().to_string())
}
/// `VERSION 1.5.22 Ubuntu`
fn version(l: &[u8]) -> Option<Vec<u32>> {
    let v = str::from_utf8(l).ok()?.strip_prefix("VERSION ")?.split(' ').next()?;
    Some(v.split('.').map_while(|n| n.parse().ok()).collect())
}
impl Link {
    fn open(host: &str, port: u16, wait: Duration) -> Result<Self, Error> {
        let c = &srv().config;
        let mut w = Wire::to(host, port, wait, c.on("tls-replication"))?;
        // One that wants a login closes when a first line is shorter than any login.
        w.send(b"mn        \r\n", wait)?;
        let mut l = w.line()?;
        if l == b"CLIENT_ERROR unauthenticated" {
            let login = format!("{} {}", c.text("primaryuser"), c.text("primaryauth"));
            w.send(format!("set login 0 0 {}\r\n{login}\r\nmn\r\n", login.len()).as_bytes(), wait)?;
            l = w.line()?;
            if l == b"STORED" {
                l = w.line()?;
            }
        }
        match &l[..] {
            b"MN" => return Ok(Link { w, old: false }),
            b"EN" | b"ERROR" => w.send(b"version\r\n", wait)?,
            l => return Err(wrong(l)),
        }
        let l = w.line()?;
        if version(&l).is_some_and(|v| v >= vec![1, 5, 6]) {
            return Ok(Link { w, old: true });
        }
        Err(Error::other(format!("Memcached 1.5.6 or newer is needed, and this is {}", String::from_utf8_lossy(&l))))
    }
    /// The request for the value of a key, if that can be there at all. The old server shall not count it as a use.
    fn request(&self, k: &[u8]) -> Option<Vec<u8>> {
        let plain = k.iter().all(|c| *c > b' ' && *c != 127);
        let key = if plain { k.to_vec() } else { to_base64(k).into_bytes() };
        if key.is_empty() || key.len() > LONGEST || self.old && !plain {
            return None;
        }
        Some(match (self.old, plain) {
            (true, _) => [b"get ", &key[..], b"\r\n"].concat(),
            (false, true) => [b"mg ", &key[..], b" u v f t l\r\n"].concat(),
            (false, false) => [b"mg ", &key[..], b" b u v f t l\r\n"].concat(),
        })
    }
    fn ask(&mut self, keys: &[&[u8]]) -> Result<(), Error> {
        let all: Vec<u8> = keys.iter().filter_map(|k| self.request(k)).flatten().collect();
        self.w.send(&all, WAIT)
    }
    fn answers(&mut self, keys: &[&[u8]]) -> Result<Vec<Option<Copy>>, Error> {
        keys.iter().map(|k| if self.request(k).is_some() { self.answer() } else { Ok(None) }).collect()
    }
    fn answer(&mut self) -> Result<Option<Copy>, Error> {
        let l = self.w.line()?;
        if l == if self.old { &b"END"[..] } else { b"EN" } {
            return Ok(None);
        }
        if l.starts_with(b"CLIENT_ERROR") || l.starts_with(b"SERVER_ERROR") {
            // That is about this key alone.
            takeover::trouble("A Memcached server does not give a key", wrong(&l).to_string());
            return Ok(None);
        }
        let text = str::from_utf8(&l).map_err(|_| ErrorKind::InvalidData);
        let (mut item, mut age, mut end) = (Item::new(0, b""), None, None);
        let size = if self.old {
            // VALUE key flags size
            let mut words = l.strip_prefix(b"VALUE ").ok_or_else(|| wrong(&l))?.rsplit(|c| *c == b' ');
            let mut number = || str::from_utf8(words.next()?).ok()?.parse::<u32>().ok();
            let size = number();
            item.flags = number().ok_or_else(|| wrong(&l))?;
            size
        } else {
            let mut words = text?.strip_prefix("VA ").ok_or_else(|| wrong(&l))?.split(' ').filter(|w| !w.is_empty());
            let size = words.next().and_then(|n| n.parse().ok());
            end = Some(0);
            for x in words {
                let n = x[1..].parse::<i64>().unwrap_or(0);
                match x.as_bytes()[0] {
                    b'f' => item.flags = n as u32,
                    b'l' => age = Some(n as u64),
                    b't' if n >= 0 => end = Some(clock::now_ms() + n.max(1) as u64 * 1000),
                    // Out of date, and that somebody was asked for a new value.
                    b'X' => (item.stale, item.own) = (true, Some(cmd::memcached::fresh())),
                    b'Z' => (item.sent, item.own) = (true, Some(cmd::memcached::fresh())),
                    _ => {}
                }
            }
            // That may have been us, so the first client here is asked again.
            item.sent &= !item.stale;
            size
        };
        item.data = self.w.bytes(size.ok_or_else(|| wrong(&l))? as usize)?.into();
        if self.old && self.w.line()? != b"END" {
            return Err(ErrorKind::InvalidData.into());
        }
        let b = cmd::dump::dump(&View::Str(&item.stored())).map_err(Error::other)?;
        Ok(Some(Copy { b, end, age }))
    }
}
/// A key in the list of a server.
pub struct Listed {
    pub key: Vec<u8>,
    /// About so many bytes.
    pub size: usize,
    /// Where it comes only from here. 0: it has none.
    pub end: Option<u64>,
}
/// Goes through the keys of one server. `each` says whether to go on. Returns whether the list may miss some.
pub fn list(host: &str, port: u16, each: &mut dyn FnMut(Vec<Listed>) -> bool) -> Result<bool, Error> {
    let wait = Duration::from_secs(10);
    let Link { mut w, old } = Link::open(host, port, wait)?;
    // Its clock may differ from ours.
    let mut ahead = 0;
    if old {
        w.send(b"stats\r\n", wait)?;
        while let l = w.line()?
            && l != b"END"
        {
            let time = str::from_utf8(&l).ok().and_then(|l| l.strip_prefix("STAT time ")?.parse::<i64>().ok());
            ahead = time.map_or(ahead, |n| n * 1000 - clock::now_ms() as i64);
        }
    }
    // This way misses no key that is used meanwhile. Older ones know only the other.
    w.send(b"lru_crawler metadump hash\r\n", wait)?;
    let mut l = w.line()?;
    let misses = l.starts_with(b"BADCLASS");
    if misses {
        w.send(b"lru_crawler metadump all\r\n", wait)?;
        l = w.line()?;
    }
    if l == b"OK" {
        l = w.line()?;
    }
    let mut keys = vec![];
    loop {
        let last = l == b"END" || l.starts_with(b"NOTSTARTED");
        if !last {
            let mut words = l.strip_prefix(b"key=").ok_or_else(|| wrong(&l))?.split(|c| *c == b' ');
            let key = plain(words.next().unwrap_or_default());
            let (mut size, mut end) = (0, 0);
            for x in words.filter_map(|w| str::from_utf8(w).ok()?.split_once('=')) {
                match x.0 {
                    "size" => size = x.1.parse().unwrap_or(0),
                    "exp" => end = x.1.parse::<i64>().unwrap_or(0),
                    _ => {}
                }
            }
            let end = if end > 0 { (end * 1000 - ahead).max(1) as u64 } else { 0 };
            keys.push(Listed { key, size, end: old.then_some(end) });
        }
        if (last || keys.len() == 1000) && !each(std::mem::take(&mut keys)) || last {
            return Ok(misses);
        }
        l = w.line()?;
    }
}
/// A key with `%0A` for a line feed, for example.
fn plain(b: &[u8]) -> Vec<u8> {
    let (mut out, mut i) = (vec![], 0);
    while i < b.len() {
        let code = b.get(i + 1..i + 3).and_then(|h| u8::from_str_radix(str::from_utf8(h).ok()?, 16).ok());
        match code.filter(|_| b[i] == b'%') {
            Some(c) => (out.push(c), i += 3),
            None => (out.push(b[i]), i += 1),
        };
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn memcached_keys_from_a_list_are_plain() {
        for (b, want) in [("a%20b%0a", "a b\n"), ("%", "%"), ("a%2", "a%2"), ("%zz", "%zz"), ("%25", "%")] {
            assert_eq!(plain(b.as_bytes()), want.as_bytes());
        }
    }
    #[test]
    fn memcached_versions_are_read() {
        assert_eq!(version(b"VERSION 1.5.22 Ubuntu"), Some(vec![1, 5, 22]));
        assert!(
            version(b"VERSION 1.5.22").unwrap() > vec![1, 5, 6] && version(b"VERSION 1.4.39").unwrap() < vec![1, 5, 6]
        );
        assert_eq!(version(b"ERROR"), None);
    }
}
