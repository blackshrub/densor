//! `--audit-file`: who logged in, who was refused, who ran administrative commands and who touched the keys that
//! `audit-keys` names, one JSON line each. A line holds the SHA-384 of the line before it, and a moment later a seal
//! follows, signed with ML-DSA-65. Without the key nobody can change, remove or add a line before a seal, and
//! `--check-audit` names the first line that is wrong.
//!
//! The file alone cannot show that its end was cut off behind a seal: `audit_lines` in INFO, noted at another place, does.
//! And who can read the key beside the file can write a new record.
use crate::command::Command;
use crate::server::{gate, srv};
use crate::{config, log, memory, text};
use aws_lc_rs::digest::{SHA384, digest};
use aws_lc_rs::signature::{KeyPair, ML_DSA_65, ML_DSA_65_SIGNING, PqdsaKeyPair, UnparsedPublicKey};
use std::fs::File;
use std::io::{BufRead, BufReader, Error, ErrorKind, Read, Write};
use std::os::unix::fs::{FileExt, OpenOptionsExt};
use std::str::from_utf8;
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicU64, Ordering::Relaxed};
use std::sync::{Arc, Condvar, Mutex, RwLock};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

/// No line is longer, because words are cut.
const LONGEST: u64 = 1 << 16;
const WORDS: usize = 32;
const BYTES: usize = 128;
/// A line without a seal waits this long for others, and a busy server seals no more often than this. A seal is long.
const SOON: Duration = Duration::from_secs(1);
const PACE: Duration = Duration::from_secs(10);
/// Refusals that get a line of their own: so many at once, then one each second. A stranger who tries passwords all day
/// must not fill the disk. The others are counted.
const REFUSALS: u64 = 1000;
/// A login over HTTP comes with each request. It is told once in an hour for each user and address.
const AGAIN: Duration = Duration::from_secs(3600);
/// What `audit-events` can name.
const EVENTS: [&str; 3] = ["login", "denied", "command"];
const LOGIN: u32 = 1;
const DENIED: u32 = 2;
const COMMAND: u32 = 4;
pub const NO_LINE: &str =
    "MISCONF The audit file cannot be written, and audit-strict lets nothing happen that would be missing there.";
const HELP: &str = "Usage: densor-server --check-audit [--key KEY] FILE ...

Tells whether somebody changed, removed or added a line in a record that
--audit-file wrote. Give the files of one record in their order, the oldest
first. KEY is the fingerprint of its key, as this check prints it. Note it at
another place: with it you also find a record that somebody wrote with a key
of their own.
";

/// Lines that could not be written, and seals that did not reach the disk.
pub static ERRORS: AtomicU64 = AtomicU64::new(0);
/// The number of the last line, and the refusals that got none.
pub static LINES: AtomicU64 = AtomicU64::new(0);
pub static LEFT_OUT: AtomicU64 = AtomicU64::new(0);
static ON: AtomicBool = AtomicBool::new(false);
static WHAT: AtomicU32 = AtomicU32::new(0);
static KEYS: RwLock<Vec<Vec<u8>>> = RwLock::new(Vec::new());
static AUDIT: Mutex<Option<Audit>> = Mutex::new(None);
/// A line came that needs a seal.
static WORK: Condvar = Condvar::new();

/// The name of a user, the address of the client and its number.
pub type Who<'a> = (&'a [u8], &'a str, u64);

struct Audit {
    name: String,
    file: Arc<File>,
    key: PqdsaKeyPair,
    /// The length of all whole lines.
    len: u64,
    /// Number and hash of the last line.
    n: u64,
    before: String,
    /// When the first line came that no seal covers yet, and when the last seal was made.
    since: Option<Instant>,
    sealed: Option<Instant>,
    /// Refusals that may still get a line, as of this moment, and those that no line tells of yet.
    room: (u64, Instant),
    left: u64,
}
impl Audit {
    fn add(&mut self, event: &str, more: &str) -> Result<(), String> {
        self.write(&now(), event, more)
    }
    fn write(&mut self, time: &str, event: &str, more: &str) -> Result<(), String> {
        let (n, before) = (self.n + 1, &self.before);
        let mut l = format!(r#"{{"n":{n},"time":"{time}","event":"{event}"{more},"before":"{before}"}}"#);
        let hash = hash(l.as_bytes());
        l.push('\n');
        let mut f = &*self.file;
        if let Err(e) = f.write_all(l.as_bytes()) {
            // A part of a line would break the chain.
            let _ = f.set_len(self.len);
            return Err(text::os(&e));
        }
        (self.n, self.before, self.len) = (n, hash, self.len + l.len() as u64);
        LINES.store(n, Relaxed);
        self.wants_seal();
        Ok(())
    }
    fn wants_seal(&mut self) {
        if self.since.is_none() {
            self.since = Some(Instant::now());
            WORK.notify_one();
        }
    }
    /// How long the lines without a seal still wait. None: there are none.
    fn rest(&self) -> Option<Duration> {
        let pace = self.sealed.map_or(Duration::ZERO, |t| PACE.saturating_sub(t.elapsed()));
        Some(SOON.saturating_sub(self.since?.elapsed()).max(pace))
    }
    fn seal(&mut self) -> Result<(), String> {
        // When it fails, the next try comes a second later.
        self.since = Some(Instant::now());
        if self.left > 0 {
            self.add("left-out", &format!(r#","denied":{}"#, self.left))?;
            self.left = 0;
        }
        let (time, mut s) = (now(), vec![0; ML_DSA_65_SIGNING.signature_len()]);
        let what = signed(self.n + 1, &time, &self.before);
        let n = self.key.sign(&what, &mut s).map_err(|_| "the seal cannot be signed")?;
        self.write(&time, "seal", &format!(r#","signature":"{}""#, text::hex(&s[..n])))?;
        (self.since, self.sealed) = (None, Some(Instant::now()));
        Ok(())
    }
    /// Whether one more refusal gets a line.
    fn may_tell(&mut self) -> bool {
        let secs = self.room.1.elapsed().as_secs();
        self.room = ((self.room.0 + secs).min(REFUSALS), self.room.1 + Duration::from_secs(secs));
        if self.room.0 == 0 {
            self.left += 1;
            LEFT_OUT.fetch_add(1, Relaxed);
            self.wants_seal();
            return false;
        }
        self.room.0 -= 1;
        true
    }
    /// Puts a file that has grown long aside, under the next free number. The record goes on in a new one.
    fn turn(&mut self) -> Result<(), String> {
        let os = |e: Error| text::os(&e);
        self.file.sync_data().map_err(os)?;
        let n = older(&self.name).map_or(1, |(n, _)| n + 1);
        std::fs::rename(&self.name, format!("{}.{n:06}", self.name)).map_err(os)?;
        (self.file, self.len) = (Arc::new(create(&self.name).map_err(os)?), 0);
        self.begin("")
    }
    fn begin(&mut self, more: &str) -> Result<(), String> {
        let public = text::hex(self.key.public_key().as_ref());
        self.add("begin", &format!(r#","key":"{public}"{more}"#))
    }
}
/// The newest of the files that were put aside, with its number.
fn older(name: &str) -> Option<(u64, String)> {
    let path = std::path::Path::new(name);
    let dir = path.parent().filter(|d| !d.as_os_str().is_empty()).unwrap_or(std::path::Path::new("."));
    let start = format!("{}.", path.file_name()?.to_str()?);
    let number = |f: std::fs::DirEntry| {
        let n = f.file_name().to_str()?.strip_prefix(&start)?.parse::<u64>().ok()?;
        Some((n, f.path().to_str()?.to_string()))
    };
    std::fs::read_dir(dir).ok()?.flatten().filter_map(number).max()
}
fn create(name: &str) -> std::io::Result<File> {
    File::options().read(true).append(true).create(true).mode(0o600).open(name)
}
fn hash(b: &[u8]) -> String {
    text::hex(digest(&SHA384, b).as_ref())
}
/// What a seal signs: its own number and time, and the hash of the line before it, as they are written there. The first
/// word keeps the signature from being used for anything else.
fn signed(n: u64, time: &str, before: &str) -> Vec<u8> {
    format!("densor-audit-1 {n} {time} {before}").into_bytes()
}
fn now() -> String {
    time(SystemTime::now().duration_since(UNIX_EPOCH).unwrap_or_default().as_millis() as u64)
}
/// A moment in milliseconds, as RFC 3339 writes it.
fn time(ms: u64) -> String {
    let (y, m, d, h, min, s) = log::date((ms / 1000) as i64);
    format!("{y}-{m:02}-{d:02}T{h:02}:{min:02}:{s:02}.{:03}Z", ms % 1000)
}
/// A word as JSON text. What is too long is cut and says so, as in the slow log.
fn short(b: &[u8]) -> String {
    let mut o = String::from("\"");
    for c in text::lossy(&b[..b.len().min(BYTES)]).chars() {
        match c {
            '"' | '\\' => o.extend(['\\', c]),
            c if c.is_control() => o.push_str(&format!("\\u{:04x}", c as u32)),
            c => o.push(c),
        }
    }
    if b.len() > BYTES {
        o.push_str(&format!("... ({} more bytes)", b.len() - BYTES));
    }
    o.push('"');
    o
}

// ---- the server writes

/// Opens the file that the settings name. The server does not start without it.
pub fn start(name: &str) -> Result<(), String> {
    if !name.is_empty() {
        let a = open(name)?;
        let key = hash(a.key.public_key().as_ref());
        log::note(&format!("The audit file {name} goes on with line {}. The fingerprint of its key: {key}", a.n));
        *AUDIT.lock().unwrap() = Some(a);
        ON.store(true, Relaxed);
        configure();
        memory::try_thread("audit", work).map_err(|e| text::os(&e))?;
    }
    Ok(())
}
/// `audit-events` or `audit-keys` changed.
pub fn configure() {
    let c = &srv().config;
    let events = c.text("audit-events").to_ascii_lowercase();
    let bit = |w| EVENTS.iter().position(|e| *e == w).map_or(0, |i| 1 << i);
    WHAT.store(events.split_whitespace().map(bit).sum(), Relaxed);
    let keys: Vec<Vec<u8>> = c.text("audit-keys").split_whitespace().map(|w| w.into()).collect();
    let any = !keys.is_empty() && on();
    *KEYS.write().unwrap() = keys;
    srv().gate(gate::AUDIT, any);
}
/// The value of `audit-events`, if it makes sense.
pub fn events(v: &str) -> Result<String, String> {
    let mut l: Vec<String> = v.split_whitespace().map(str::to_ascii_lowercase).collect();
    if l.iter().any(|w| !EVENTS.contains(&&w[..])) {
        return Err(format!("argument(s) must be one of the following: {}", EVENTS.join(", ")));
    }
    l.sort();
    l.dedup();
    Ok(l.join(" "))
}
/// Goes on where the record ends, or begins one.
fn open(name: &str) -> Result<Audit, String> {
    let os = |e: Error| text::os(&e);
    let key = key(&format!("{name}.key"))?;
    let public = text::hex(key.public_key().as_ref());
    let file = create(name).map_err(os)?;
    let size = file.metadata().map_err(os)?.len();
    let mut a = Audit {
        name: name.into(),
        file: Arc::new(file),
        key,
        len: 0,
        n: 0,
        before: "0".repeat(96),
        since: None,
        sealed: None,
        room: (REFUSALS, Instant::now()),
        left: 0,
    };
    let whose = |f: &File| {
        let mut first = Vec::new();
        BufReader::new(f).take(LONGEST).read_until(b'\n', &mut first).map_err(os)?;
        let key = first.strip_suffix(b"\n").and_then(|l| Some(field(parts(l)?.more, "key")?.to_string()));
        Ok::<_, String>((first, key))
    };
    let other = || format!("{name}.key is not the key that sealed it. Move the file away to begin a new one");
    let end = |f: &File, size: u64| {
        let from = size.saturating_sub(4 * LONGEST);
        let mut b = vec![0; (size - from) as usize];
        f.read_exact_at(&mut b, from).map_err(os)?;
        let (to, n, hash) = last(&b).ok_or("its last lines are damaged. Move the file away to begin a new one")?;
        Ok::<_, String>((from + to as u64, n, hash))
    };
    let mut goes_on = false;
    match whose(&a.file)? {
        (_, Some(k)) if k != public => return Err(other()),
        (_, Some(_)) => {
            (a.len, a.n, a.before) = end(&a.file, size)?;
            goes_on = true;
        }
        // Empty, or a crash came before the first line was whole. An older file may have been put aside just before.
        (l, None) if l.is_empty() || l.starts_with(br#"{"n":"#) && !l.ends_with(b"\n") => {
            if let Some((_, old)) = older(name) {
                let f = File::open(&old).map_err(os)?;
                if whose(&f)?.1.is_some_and(|k| k != public) {
                    return Err(other());
                }
                (_, a.n, a.before) = end(&f, f.metadata().map_err(os)?.len()).map_err(|e| format!("{old}: {e}"))?;
            }
        }
        _ => return Err("it holds something else than an audit record".into()),
    }
    let torn = if a.len < size { r#","torn":true"# } else { "" };
    if a.len < size {
        a.file.set_len(a.len).map_err(os)?;
    }
    if goes_on {
        a.add("start", torn)?
    } else {
        a.begin(torn)?
    }
    Ok(a)
}
/// The key beside the file. The first start makes it.
fn key(path: &str) -> Result<PqdsaKeyPair, String> {
    let bad = |e: &str| format!("{path}: {e}");
    let os = |e: Error| bad(&text::os(&e));
    match std::fs::read(path) {
        Ok(b) => PqdsaKeyPair::from_pkcs8(&ML_DSA_65_SIGNING, &b).map_err(|_| bad("it holds no ML-DSA-65 key")),
        Err(e) if e.kind() == ErrorKind::NotFound => {
            let key = PqdsaKeyPair::generate(&ML_DSA_65_SIGNING).map_err(|_| bad("no key can be made"))?;
            let b = key.to_pkcs8v1().map_err(|_| bad("no key can be made"))?;
            // Under another name first: a crash must not leave a part of a key.
            let new = format!("{path}.new");
            let mut f = File::options().write(true).create(true).truncate(true).mode(0o600).open(&new).map_err(os)?;
            f.write_all(b.as_ref()).and_then(|()| f.sync_all()).map_err(os)?;
            std::fs::rename(&new, path).map_err(os)?;
            Ok(key)
        }
        Err(e) => Err(os(e)),
    }
}
/// Where the last whole line ends, its number and its hash. Behind it may stand what a crash left: a part of a line, or
/// one line that is none.
fn last(b: &[u8]) -> Option<(usize, u64, String)> {
    let end = |b: &[u8]| b.iter().rposition(|c| *c == b'\n');
    let mut to = end(b)?;
    for _ in 0..2 {
        let from = end(&b[..to]).map_or(0, |i| i + 1);
        if let Some(p) = parts(&b[from..to]) {
            return Some((to + 1, p.n, hash(&b[from..to])));
        }
        to = from.checked_sub(1)?;
    }
    None
}
#[inline]
pub fn on() -> bool {
    ON.load(Relaxed)
}
pub fn commands() -> bool {
    wants(COMMAND)
}
fn wants(event: u32) -> bool {
    on() && WHAT.load(Relaxed) & event != 0
}
/// False: there is no line, and `audit-strict` wants that the login fails.
pub fn login(who: Who) -> bool {
    !wants(LOGIN) || add("login", who, "")
}
/// The same for a login that comes with each request over HTTP.
pub fn login_again(who: Who) -> bool {
    static TOLD: Mutex<Vec<(Vec<u8>, String, Instant)>> = Mutex::new(Vec::new());
    if !wants(LOGIN) {
        return true;
    }
    let ip = who.1.rsplit_once(':').map_or(who.1, |(ip, _)| ip);
    let mut told = TOLD.lock().unwrap();
    told.retain(|x| x.2.elapsed() < AGAIN);
    if told.iter().any(|x| x.0 == who.0 && x.1 == ip) {
        return true;
    }
    let done = login(who);
    if done && told.len() < 1000 {
        told.push((who.0.into(), ip.into(), Instant::now()));
    }
    done
}
pub fn denied(who: Who, reason: &str, object: &[u8]) {
    if wants(DENIED) {
        let l = format!(r#"{},"reason":"{reason}","object":{}"#, by(who), short(object));
        with(|a| if a.may_tell() { a.add("denied", &l) } else { Ok(()) });
    }
}
/// `secret` tells which words nobody else may see. False: see `login`.
pub fn command(who: Who, a: &[&[u8]], secret: impl Fn(usize) -> bool) -> bool {
    if !commands() {
        return true;
    }
    let word = |(i, w): (usize, &&[u8])| if secret(i) { "\"(redacted)\"".into() } else { short(w) };
    add("command", who, &format!(r#","words":[{}]"#, list(a.iter().enumerate().map(word), a.len(), "arguments")))
}
/// Somebody reads or changes keys. Those that `audit-keys` names get a line, with their names and never with their values.
pub fn touches(who: Who, cmd: &Command, a: &[&[u8]]) -> bool {
    let mut places = Vec::new();
    if cmd.keys(a, &mut places).is_err() {
        return true;
    }
    let watched = KEYS.read().unwrap();
    let hit = |k: &&[u8]| watched.iter().any(|p| text::glob(p, k, false));
    let k: Vec<&[u8]> = places.iter().filter_map(|p| a.get(p.at).copied()).filter(hit).collect();
    drop(watched);
    let l = || list(k.iter().map(|k| short(k)), k.len(), "keys");
    k.is_empty() || add("access", who, &format!(r#","command":"{}","keys":[{}]"#, cmd.real(), l()))
}
fn list(words: impl Iterator<Item = String>, all: usize, what: &str) -> String {
    let mut w: Vec<String> = words.take(WORDS).collect();
    if all > WORDS {
        w[WORDS - 1] = format!("\"... ({} more {what})\"", all - WORDS + 1);
    }
    w.join(",")
}
fn by(who: Who) -> String {
    format!(r#","user":{},"address":{},"client":{}"#, short(who.0), short(who.1.as_bytes()), who.2)
}
/// A line about a client. It stands in the file before the client gets its answer.
fn add(event: &str, who: Who, more: &str) -> bool {
    let l = by(who) + more;
    with(|a| a.add(event, &l)) || !config::AUDIT_STRICT.on()
}
fn with(f: impl FnOnce(&mut Audit) -> Result<(), String>) -> bool {
    let Some(Err(e)) = AUDIT.lock().unwrap().as_mut().map(f) else { return true };
    failed(&e);
    false
}
/// The server goes on. INFO counts what is missing, and the log names the first time.
fn failed(e: &str) {
    if ERRORS.fetch_add(1, Relaxed) == 0 {
        log::warn(&format!("The audit file misses a line, audit_errors in INFO counts them: {e}"));
    }
}
/// Seals what has none, in a thread of its own: nobody else waits for the signature or for the disk.
fn work() {
    loop {
        let a = AUDIT.lock().unwrap();
        match a.as_ref().and_then(Audit::rest) {
            None => drop(WORK.wait(a).unwrap()),
            Some(Duration::ZERO) => {
                drop(a);
                seal();
            }
            Some(d) => {
                drop(a);
                std::thread::sleep(d);
            }
        }
    }
}
/// The server ends.
pub fn end() {
    if on() {
        seal();
    }
}
fn seal() {
    let mut done = None;
    with(|a| {
        if a.since.is_some() {
            a.seal()?;
            done = Some(a.file.clone());
            let most = config::AUDIT_SIZE.size() as u64;
            if most > 0 && a.len >= most {
                a.turn()?;
            }
        }
        Ok(())
    });
    // Without the lock: nobody who writes a line has to wait for the disk.
    if let Some(Err(e)) = done.map(|f| f.sync_data()) {
        failed(&text::os(&e));
    }
}

// ---- the check

struct Line<'a> {
    n: u64,
    time: &'a str,
    event: &'a str,
    /// What the event says.
    more: &'a str,
    before: &'a str,
}
/// Words of clients have no quotation mark without a backslash, so nothing in them looks like a part of the line.
fn parts(l: &[u8]) -> Option<Line<'_>> {
    let (n, l) = from_utf8(l).ok()?.strip_prefix(r#"{"n":"#)?.split_once(r#","time":""#)?;
    let (time, l) = l.split_once(r#"","event":""#)?;
    let (l, before) = l.strip_suffix(r#""}"#)?.rsplit_once(r#","before":""#)?;
    let (event, more) = l.split_once('"')?;
    (before.len() == 96).then_some(Line { n: n.parse().ok()?, time, event, more, before })
}
fn field<'a>(more: &'a str, name: &str) -> Option<&'a str> {
    Some(more.split_once(&format!(r#","{name}":""#))?.1.split_once('"')?.0)
}
/// The bytes that `text::hex` wrote. Written in any other way they count as changed.
fn unhex(s: &str) -> Option<Vec<u8>> {
    let byte = |c: &[u8]| u8::from_str_radix(from_utf8(c).ok()?, 16).ok();
    let b: Vec<u8> = s.as_bytes().chunks(2).filter_map(byte).collect();
    (text::hex(&b) == s).then_some(b)
}
#[derive(Default)]
struct Found {
    /// The first line that was given, and the last.
    first: u64,
    lines: u64,
    seals: u64,
    /// The line of the last seal, and what stands before it.
    seal: u64,
    last: String,
    /// The fingerprint of the key, and the key.
    print: String,
    key: Vec<u8>,
    /// The hash of the last line, and what it is.
    before: String,
    now: String,
    /// The last line has no end.
    open: bool,
}
enum Wrong {
    Read(Error),
    Line(u64, String),
}
impl Found {
    /// Reads the next file of the record.
    fn read(&mut self, mut r: impl BufRead, want: Option<&str>) -> Result<(), Wrong> {
        let bad = |n: u64, e: &str| Err(Wrong::Line(n, e.into()));
        if self.open {
            return bad(self.lines + 1, "it has no end, and another file follows");
        }
        let (mut l, mut begins) = (Vec::new(), true);
        loop {
            l.clear();
            r.by_ref().take(LONGEST).read_until(b'\n', &mut l).map_err(Wrong::Read)?;
            let n = self.lines + 1;
            if l.last() == Some(&b'\n') {
                l.pop();
            } else if !begins && (l.len() as u64) < LONGEST {
                self.open = !l.is_empty();
                return Ok(());
            }
            let Some(p) = parts(&l) else {
                return bad(n, "it is no line of an audit record");
            };
            if self.lines == 0 && p.n > 0 {
                // What stands in older files is not proven by these.
                (self.first, self.lines) = (p.n, p.n - 1);
                self.before = if p.n == 1 { "0".repeat(96) } else { p.before.into() };
            } else if p.n != n {
                let e =
                    format!("it has the number {}, so a line was removed, added or moved, or a file is missing", p.n);
                return bad(n, &e);
            }
            let n = p.n;
            if p.before != self.before {
                return match n {
                    1 => bad(1, "it is not the first line of a record"),
                    _ => bad(n - 1, &format!("the hash in line {n} does not fit it")),
                };
            }
            if begins {
                let key = field(p.more, "key").filter(|_| p.event == "begin").and_then(unhex).unwrap_or_default();
                if n == self.first {
                    (self.print, self.key) = (hash(&key), key);
                    if want.is_some_and(|w| !w.eq_ignore_ascii_case(&self.print)) {
                        return bad(n, &format!("its key is {} and not the one you gave", self.print));
                    }
                } else if key != self.key {
                    return bad(n, "it begins a file with another key");
                }
                begins = false;
            }
            if p.event == "seal" {
                let s = field(p.more, "signature").and_then(unhex).unwrap_or_default();
                let key = UnparsedPublicKey::new(&ML_DSA_65, &self.key);
                if key.verify(&signed(n, p.time, p.before), &s).is_err() {
                    return bad(n, "its signature is not from the key of this record");
                }
                (self.seals, self.seal, self.last) = (self.seals + 1, n, std::mem::take(&mut self.now));
            }
            self.now = format!("line {n}, {}, {}", p.time, p.event);
            (self.lines, self.before) = (n, hash(&l));
        }
    }
}
/// `--check-audit [--key KEY] FILE ...`. 0: whole, 1: a line is wrong, 2: a file cannot be read.
pub fn run(args: &[String]) -> i32 {
    let (key, files) = match args {
        [k, key, files @ ..] if k == "--key" => (Some(&key[..]), files),
        _ => (None, args),
    };
    if files.is_empty() || files[0].starts_with("--") {
        eprint!("{HELP}");
        return 2;
    }
    let mut f = Found::default();
    for name in files {
        match File::open(name).map_err(Wrong::Read).and_then(|r| f.read(BufReader::new(r), key)) {
            Ok(()) => {}
            Err(Wrong::Line(n, e)) => {
                println!("{name}: line {n} is wrong: {e}");
                return 1;
            }
            Err(Wrong::Read(e)) => {
                eprintln!("{name} cannot be read: {}", text::os(&e));
                return 2;
            }
        }
    }
    if f.seal == 0 {
        println!("{}: line {} is wrong: no seal follows it, so nothing is proven", files[0], f.first);
        return 1;
    }
    println!("whole: line {} to {}", f.first, f.seal);
    println!("events       {}\nseals        {}", f.lines + 1 - f.first - f.seals, f.seals);
    println!("key          {}\nlast sealed  {}", f.print, f.last);
    if f.first > 1 {
        println!("not proven   line 1 to {}, in files that you did not give", f.first - 1);
    }
    if f.lines > f.seal {
        println!("not proven   line {} to {}, written after the last seal", f.seal + 1, f.lines);
    }
    if f.open {
        println!("not proven   line {}, it has no end: a crash, or it is being written", f.lines + 1);
    }
    if key.is_none() {
        println!("Compare the key with the one you noted, or give it with --key.");
    }
    0
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Lines and seals of a record, or its first wrong line.
    fn look(files: &[&[u8]]) -> Result<(u64, u64), u64> {
        let mut f = Found::default();
        match files.iter().try_for_each(|b| f.read(*b, None)) {
            Ok(()) => Ok((f.lines, f.seals)),
            Err(Wrong::Line(n, _)) => Err(n),
            Err(Wrong::Read(e)) => panic!("{e}"),
        }
    }
    #[test]
    fn audit_lines_are_json() {
        assert_eq!(time(1_798_396_800_123), "2026-12-27T18:40:00.123Z");
        assert_eq!(short(b"a\"b\\c\n\xff"), "\"a\\\"b\\\\c\\u000a\u{fffd}\"");
        assert_eq!(short(&[b'x'; 130]), format!("\"{}... (2 more bytes)\"", "x".repeat(128)));
    }
    #[test]
    fn audit_goes_on_after_a_crash_and_shows_each_changed_byte() {
        let dir = std::env::temp_dir().join(format!("densor-audit-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let name = dir.join("log").to_str().unwrap().to_string();
        let read = || std::fs::read(&name).unwrap();
        let mut a = open(&name).unwrap();
        a.add("login", "").unwrap();
        a.seal().unwrap();
        a.add("login", "").unwrap();
        (&*a.file).write_all(b"{\"n\":5,\"ti").unwrap();
        assert_eq!(look(&[&read()]), Ok((4, 1)));
        let mut a = open(&name).unwrap();
        a.seal().unwrap();
        let b = read();
        assert_eq!(look(&[&b]), Ok((6, 2)));
        assert!(text::lossy(&b).contains(r#""event":"start","torn":true"#));
        for i in (0..b.len()).step_by(41) {
            let (mut c, line) = (b.clone(), b[..i].iter().filter(|c| **c == b'\n').count() as u64 + 1);
            c[i] ^= 1;
            let found = look(&[&c]);
            // A seal that is no seal any more proves nothing about the lines above it, and the check says so.
            let fine =
                matches!(found, Err(n) if n == line || n + 1 == line) || line == 6 && matches!(found, Ok((_, 1)));
            assert!(fine, "byte {i} in line {line}: {found:?}");
        }
        // A file that has grown long is put aside, and a crash may come before the next one has a line.
        a.turn().unwrap();
        std::fs::write(&name, "{\"n\":7,").unwrap();
        a = open(&name).unwrap();
        a.seal().unwrap();
        let (old, new) = (std::fs::read(format!("{name}.000001")).unwrap(), read());
        assert_eq!(old, b);
        assert_eq!((look(&[&old, &new]), look(&[&new])), (Ok((8, 3)), Ok((8, 1))));
        assert_eq!(look(&[&new, &old]), Err(9));
        a.room.0 = 1;
        assert!(a.may_tell() && !a.may_tell() && !a.may_tell());
        a.seal().unwrap();
        assert!(text::lossy(&read()).contains(r#""event":"left-out","denied":2,"#));
        assert_eq!(look(&[&old, &read()]), Ok((10, 4)));
        // Another key, and a file that is none of ours.
        std::fs::remove_file(format!("{name}.key")).unwrap();
        assert!(open(&name).is_err());
        std::fs::write(&name, "port 6379\n").unwrap();
        assert!(open(&name).is_err());
        assert_eq!(read(), b"port 6379\n");
        std::fs::remove_dir_all(&dir).unwrap();
    }
}
