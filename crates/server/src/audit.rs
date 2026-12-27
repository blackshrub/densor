//! `--audit-file`: who logged in, who was refused and who ran administrative commands, one JSON line each. A line holds
//! the SHA-384 of the line before it, and about a second later a seal follows, signed with ML-DSA-65. Without the key
//! nobody can change, remove or add a line before a seal, and `--check-audit` names the first line that is wrong.
//!
//! The file alone cannot show that its end was cut off behind a seal, so note the last sealed line at another place. And
//! who can read the key beside the file can write a new record.
use crate::{log, text};
use aws_lc_rs::digest::{SHA384, digest};
use aws_lc_rs::signature::{KeyPair, ML_DSA_65, ML_DSA_65_SIGNING, PqdsaKeyPair, UnparsedPublicKey};
use std::fs::File;
use std::io::{BufRead, BufReader, Error, ErrorKind, Read, Write};
use std::os::unix::fs::{FileExt, OpenOptionsExt};
use std::str::from_utf8;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering::Relaxed};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

/// No line is longer, because words are cut.
const LONGEST: u64 = 1 << 16;
const WORDS: usize = 32;
const BYTES: usize = 128;
const HELP: &str = "Usage: densor-server --check-audit FILE [KEY]

Tells whether somebody changed, removed or added a line in a record that
--audit-file wrote. KEY is the fingerprint of its key, as this check prints
it. Note it at another place: with it you also find a record that somebody
wrote with a key of their own.
";

/// Lines that could not be written, and seals that did not reach the disk.
pub static ERRORS: AtomicU64 = AtomicU64::new(0);
static ON: AtomicBool = AtomicBool::new(false);
static AUDIT: Mutex<Option<Audit>> = Mutex::new(None);

/// The name of a user, the address of the client and its number.
pub type Who<'a> = (&'a [u8], &'a str, u64);

struct Audit {
    file: Arc<File>,
    key: PqdsaKeyPair,
    /// The length of all whole lines.
    len: u64,
    /// Number and hash of the last line.
    n: u64,
    before: String,
    /// When the first line came that no seal covers yet.
    since: Option<Instant>,
}
impl Audit {
    fn add(&mut self, event: &str, more: &str) -> Result<(), String> {
        let now = SystemTime::now().duration_since(UNIX_EPOCH).unwrap_or_default().as_millis() as u64;
        let (n, before, time) = (self.n + 1, &self.before, time(now));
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
        self.since.get_or_insert_with(Instant::now);
        Ok(())
    }
    fn seal(&mut self) -> Result<(), String> {
        // When it fails, the next try comes a second later.
        self.since = Some(Instant::now());
        let mut s = vec![0; ML_DSA_65_SIGNING.signature_len()];
        let n = self.key.sign(&signed(&self.before), &mut s).map_err(|_| "the seal cannot be signed")?;
        self.add("seal", &format!(r#","signature":"{}""#, text::hex(&s[..n])))?;
        self.since = None;
        Ok(())
    }
}
fn hash(b: &[u8]) -> String {
    text::hex(digest(&SHA384, b).as_ref())
}
/// What a seal signs: the hash of the line before it as it is written there. The first word keeps the signature from
/// being used for anything else.
fn signed(before: &str) -> Vec<u8> {
    [&b"densor-audit-1"[..], before.as_bytes()].concat()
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
        *AUDIT.lock().unwrap() = Some(open(name)?);
        ON.store(true, Relaxed);
    }
    Ok(())
}
/// Goes on where the record ends, or begins one.
fn open(name: &str) -> Result<Audit, String> {
    let os = |e: Error| text::os(&e);
    let key = key(&format!("{name}.key"))?;
    let public = text::hex(key.public_key().as_ref());
    let file = File::options().read(true).append(true).create(true).mode(0o600).open(name).map_err(os)?;
    let size = file.metadata().map_err(os)?.len();
    let mut first = Vec::new();
    BufReader::new(&file).take(LONGEST).read_until(b'\n', &mut first).map_err(os)?;
    let mut a = Audit { file: Arc::new(file), key, len: 0, n: 0, before: "0".repeat(96), since: None };
    match first.strip_suffix(b"\n").and_then(|l| field(parts(l)?.more, "key")) {
        Some(k) if k != public => {
            return Err(format!("{name}.key is not the key that sealed it. Move the file away to begin a new one"));
        }
        Some(_) => {
            let from = size.saturating_sub(4 * LONGEST);
            let mut b = vec![0; (size - from) as usize];
            a.file.read_exact_at(&mut b, from).map_err(os)?;
            let (to, n, hash) = last(&b).ok_or("its last lines are damaged. Move the file away to begin a new one")?;
            (a.len, a.n, a.before) = (from + to as u64, n, hash);
        }
        // Empty, or a crash came before the first line was whole.
        None if first.is_empty() || first.starts_with(br#"{"n":1,"#) && !first.ends_with(b"\n") => {}
        None => return Err("it holds something else than an audit record".into()),
    }
    let torn = if a.len < size { r#","torn":true"# } else { "" };
    if a.len < size {
        a.file.set_len(a.len).map_err(os)?;
    }
    let (event, more) =
        if a.n == 0 { ("begin", format!(r#","key":"{public}"{torn}"#)) } else { ("start", torn.to_string()) };
    a.add(event, &more)?;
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
pub fn login(who: Who) {
    add("login", who, "");
}
pub fn denied(who: Who, reason: &str, object: &[u8]) {
    if on() {
        add("denied", who, &format!(r#","reason":"{reason}","object":{}"#, short(object)));
    }
}
/// `secret` tells which words nobody else may see.
pub fn command(who: Who, a: &[&[u8]], secret: impl Fn(usize) -> bool) {
    let mut w: Vec<String> = a.iter().take(WORDS).map(|x| short(x)).collect();
    (0..w.len()).filter(|i| secret(*i)).for_each(|i| w[i] = "\"(redacted)\"".into());
    if a.len() > WORDS {
        w[WORDS - 1] = format!("\"... ({} more arguments)\"", a.len() - WORDS + 1);
    }
    add("command", who, &format!(r#","words":[{}]"#, w.join(",")));
}
/// A line about a client. It stands in the file before the client gets its answer.
fn add(event: &str, who: Who, more: &str) {
    if on() {
        let (user, address, id) = (short(who.0), short(who.1.as_bytes()), who.2);
        with(|a| a.add(event, &format!(r#","user":{user},"address":{address},"client":{id}{more}"#)));
    }
}
fn with(f: impl FnOnce(&mut Audit) -> Result<(), String>) {
    if let Some(Err(e)) = AUDIT.lock().unwrap().as_mut().map(f) {
        failed(&e);
    }
}
/// The server goes on. INFO counts what is missing, and the log names the first time.
fn failed(e: &str) {
    if ERRORS.fetch_add(1, Relaxed) == 0 {
        log::warn(&format!("The audit file misses a line, audit_errors in INFO counts them: {e}"));
    }
}
/// About ten times a second: no line stays without a seal much longer than a second.
pub fn tick() {
    seal(Duration::from_secs(1));
}
/// The server ends.
pub fn end() {
    seal(Duration::ZERO);
}
fn seal(after: Duration) {
    if !on() {
        return;
    }
    let mut done = None;
    with(|a| {
        if a.since.is_some_and(|t| t.elapsed() >= after) {
            a.seal()?;
            done = Some(a.file.clone());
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
    lines: u64,
    seals: u64,
    /// The line of the last seal, and what stands before it.
    seal: u64,
    last: String,
    key: String,
    /// The last line has no end.
    open: bool,
}
enum Wrong {
    Read(Error),
    Line(u64, String),
}
fn check(mut r: impl BufRead, want: Option<&str>) -> Result<Found, Wrong> {
    let bad = |n: u64, e: &str| Err(Wrong::Line(n, e.into()));
    let mut f = Found::default();
    let (mut key, mut before, mut last, mut l) = (Vec::new(), "0".repeat(96), String::new(), Vec::new());
    loop {
        l.clear();
        r.by_ref().take(LONGEST).read_until(b'\n', &mut l).map_err(Wrong::Read)?;
        let n = f.lines + 1;
        if l.last() == Some(&b'\n') {
            l.pop();
        } else if n > 1 && (l.len() as u64) < LONGEST {
            f.open = !l.is_empty();
            return if f.seal > 0 { Ok(f) } else { bad(1, "no seal follows it, so nothing is proven") };
        }
        let Some(p) = parts(&l) else {
            return bad(n, "it is no line of an audit record");
        };
        if p.n != n {
            return bad(n, &format!("it has the number {}, so a line was removed, added or moved", p.n));
        }
        if p.before != before {
            return match n {
                1 => bad(1, "it is not the first line of a record"),
                _ => bad(n - 1, &format!("the hash in line {n} does not fit it")),
            };
        }
        if n == 1 {
            key = field(p.more, "key").and_then(unhex).unwrap_or_default();
            f.key = hash(&key);
            if want.is_some_and(|w| !w.eq_ignore_ascii_case(&f.key)) {
                return bad(1, &format!("its key is {} and not the one you gave", f.key));
            }
        }
        if p.event == "seal" {
            let s = field(p.more, "signature").and_then(unhex).unwrap_or_default();
            if UnparsedPublicKey::new(&ML_DSA_65, &key).verify(&signed(p.before), &s).is_err() {
                return bad(n, "its signature is not from the key in line 1");
            }
            (f.seals, f.seal, f.last) = (f.seals + 1, n, std::mem::take(&mut last));
        }
        last = format!("line {n}, {}, {}", p.time, p.event);
        (f.lines, before) = (n, hash(&l));
    }
}
/// `--check-audit FILE [KEY]`. 0: whole, 1: a line is wrong, 2: the file cannot be read.
pub fn run(args: &[String]) -> i32 {
    let Some(name) = args.first() else {
        eprint!("{HELP}");
        return 2;
    };
    let key = args.get(1).map(|k| &k[..]);
    match File::open(name).map_err(Wrong::Read).and_then(|f| check(BufReader::new(f), key)) {
        Ok(f) => {
            println!("{name}: whole up to line {}", f.seal);
            println!("events       {}\nseals        {}", f.lines - f.seals, f.seals);
            println!("key          {}\nlast sealed  {}", f.key, f.last);
            if f.lines > f.seal {
                println!("not proven   line {} to {}, written after the last seal", f.seal + 1, f.lines);
            }
            if f.open {
                println!("not proven   line {}, it has no end: a crash, or it is being written", f.lines + 1);
            }
            if key.is_none() {
                println!("Compare the key with the one you noted, or give it after the name of the file.");
            }
            0
        }
        Err(Wrong::Line(n, e)) => {
            println!("{name}: line {n} is wrong: {e}");
            1
        }
        Err(Wrong::Read(e)) => {
            eprintln!("{name} cannot be read: {}", text::os(&e));
            2
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Lines and seals of a record, or its first wrong line.
    fn look(b: &[u8]) -> Result<(u64, u64), u64> {
        match check(b, None) {
            Ok(f) => Ok((f.lines, f.seals)),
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
        assert_eq!(look(&read()), Ok((4, 1)));
        let mut a = open(&name).unwrap();
        a.seal().unwrap();
        let b = read();
        assert_eq!(look(&b), Ok((6, 2)));
        assert!(text::lossy(&b).contains(r#""event":"start","torn":true"#));
        // All but the last line: the time in a seal is proven by the line after it.
        let end = b[..b.len() - 1].iter().rposition(|c| *c == b'\n').unwrap();
        for i in (0..end).step_by(41) {
            let (mut c, line) = (b.clone(), b[..i].iter().filter(|c| **c == b'\n').count() as u64 + 1);
            c[i] ^= 1;
            assert!(
                matches!(look(&c), Err(n) if n == line || n + 1 == line),
                "byte {i} in line {line}: {:?}",
                look(&c)
            );
        }
        // Another key, and a file that is none of ours.
        std::fs::remove_file(format!("{name}.key")).unwrap();
        assert!(open(&name).is_err());
        std::fs::write(&name, "port 6379\n").unwrap();
        assert!(open(&name).is_err());
        assert_eq!(read(), b"port 6379\n");
        std::fs::remove_dir_all(&dir).unwrap();
    }
}
