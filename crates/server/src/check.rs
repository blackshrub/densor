//! `--check`: looks at a running server that speaks the protocol of Redis, and tells whether what is used there works
//! here, and how much memory the same data needs. Nothing changes there: only commands that read are sent, few at once.
//! A sample of the data goes into a second process of this program, which ends with this one.
//!
//! The answer names commands, types, settings and libraries. It never holds a key, a value, a password or code.
use crate::command::Table;
use crate::config::{Config, is_missed};
use crate::migrate::{Answer, Wire};
use crate::text::{self, lossy};
use crate::{cmd, garnet, pieces, resp, takeover, tls};
use std::collections::BTreeMap;
use std::io::{BufRead, BufReader, Error, ErrorKind, IsTerminal, Read, Write};
use std::net::{TcpStream, ToSocketAddrs};
use std::os::unix::fs::DirBuilderExt;
use std::os::unix::net::UnixStream;
use std::os::unix::process::CommandExt;
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

const HELP: &str = "Usage: densor-server --check HOST:PORT [--OPTION VALUE ...]

Looks at a running Redis, Valkey, KeyDB, Dragonfly, Garnet or Kvrocks and
tells whether what is used there works in Densor, and how much memory the
same data needs. It only reads. A sample of the keys goes into a second
Densor on this machine, which is gone afterwards.

  --user NAME      who asks, when the server has users
  --pass WORD      the password. The variable REDISCLI_AUTH is safer: other
                   users of this machine can see a command line
  --keys N         how many keys to look at, 20000 when not given
  --tls            encrypted. The system knows whom to trust, or:
  --cacert FILE    trust who has a certificate signed by this one
  --cert FILE, --key FILE   a certificate of your own, if the server wants one

Exit code: 0 nothing is missing here, 1 something is, 2 it could not look at
the commands or at the data. Settings without effect do not count.";

/// Requests on their way at one time, and bytes of values. The other server has to work for its clients.
const AT_ONCE: usize = 16;
const BYTES_AT_ONCE: u64 = 1 << 20;
/// Larger values stay where they are: to hand one out keeps a server with one thread from all others.
const LARGE: u64 = 1 << 20;
/// The second process gets no more than this.
const ENOUGH: usize = 256 << 20;
/// So many bytes of values show how well their kind packs.
const MODEL: usize = 64 << 20;
/// Below this many keys their memory says little.
const FEW: usize = 1000;
const PATIENCE: Duration = Duration::from_secs(30);
const TYPES: [&str; 6] = ["string", "list", "set", "zset", "hash", "stream"];
/// What only servers say to each other.
const BETWEEN: [&str; 5] = ["replconf", "psync", "sync", "dfly", "rreplay"];
/// Modules that come with the servers, whether they are used or not, and how their commands begin.
const BUNDLED: [(&str, &str); 6] = [
    ("rejson", "json."),
    ("json", "json."),
    ("search", "ft."),
    ("timeseries", "ts."),
    ("bf", "bf. cf. cms. topk. tdigest."),
    ("vectorset", "v"),
];

/// What the command line asks for.
#[derive(Default)]
struct Wish {
    host: String,
    port: u16,
    user: String,
    pass: String,
    keys: usize,
    /// Files with the certificates to trust, the own one and its key. Empty names: none.
    tls: Option<[String; 3]>,
}
impl Wish {
    fn read(args: &[String]) -> Result<Wish, String> {
        let mut w = Wish { port: 6379, keys: 20_000, ..Default::default() };
        w.pass = std::env::var("REDISCLI_AUTH").unwrap_or_default();
        let (mut files, mut tls, mut place) = (<[String; 3]>::default(), false, vec![]);
        let mut l = args.iter();
        while let Some(a) = l.next() {
            let Some(name) = a.strip_prefix("--") else {
                place.push(&a[..]);
                continue;
            };
            if name == "tls" {
                tls = true;
                continue;
            }
            let v = l.next().ok_or(format!("--{name} needs a value."))?.clone();
            match name {
                "user" => w.user = v,
                "pass" => w.pass = v,
                "keys" => w.keys = v.parse().ok().filter(|n| *n > 0).ok_or("--keys needs a number.")?,
                "cacert" => files[0] = v,
                "cert" => files[1] = v,
                "key" => files[2] = v,
                _ => return Err(format!("--check has no option --{name}.")),
            }
        }
        let (host, port) = match place[..] {
            [h, p] => (h, Some(p)),
            // An address of version 6 has colons of its own.
            [h] if h.starts_with('[') || h.matches(':').count() == 1 => match h.rsplit_once(':') {
                Some((h, p)) if !p.ends_with(']') => (h, Some(p)),
                _ => (h, None),
            },
            [h] => (h, None),
            _ => return Err("--check needs one server, as HOST:PORT.".into()),
        };
        if let Some(p) = port {
            w.port = p.parse().map_err(|_| format!("{p} is not a port."))?;
        }
        w.host = host.trim_start_matches('[').trim_end_matches(']').into();
        w.tls = tls.then_some(files);
        Ok(w)
    }
}
/// Gives the exit code.
pub fn run(args: &[String]) -> i32 {
    if matches!(args.first().map(|a| &a[..]), None | Some("-h" | "--help")) {
        println!("{HELP}");
        return if args.is_empty() { 2 } else { 0 };
    }
    let w = match Wish::read(args) {
        Ok(w) => w,
        Err(e) => {
            eprintln!("{e}\n\n{HELP}");
            return 2;
        }
    };
    match look(&w) {
        Ok((answer, code)) => {
            print!("{answer}");
            code
        }
        Err(e) => {
            eprintln!("Could not look at {}:{}: {e}", w.host, w.port);
            2
        }
    }
}

enum Reply {
    Nil,
    Text(Vec<u8>),
    No(String),
    List(Vec<Reply>),
}
impl Reply {
    fn text(&self) -> String {
        if let Reply::Text(t) = self { lossy(t) } else { String::new() }
    }
    fn num(&self) -> Option<i64> {
        if let Reply::Text(t) = self { text::int(t) } else { None }
    }
    /// The values of a list of names and values.
    fn pairs(&self) -> Vec<(String, &Reply)> {
        let Reply::List(l) = self else { return vec![] };
        l.chunks_exact(2).map(|p| (p[0].text(), &p[1])).collect()
    }
    /// Why there is no answer. A server repeats what it was asked in some errors, so its own words stay out.
    fn refusal(&self) -> Option<&'static str> {
        let Reply::No(e) = self else { return None };
        Some(match e.split(' ').next() {
            Some("NOPERM") => "the user has no right to it",
            Some("NOAUTH") => "it wants a password: --pass or REDISCLI_AUTH",
            Some("WRONGPASS") => "the user or the password is wrong",
            _ if e.to_ascii_lowercase().contains("unknown") => "the server does not know it",
            _ => "the server answers with an error",
        })
    }
}
fn why(e: Error) -> String {
    match e.kind() {
        ErrorKind::WouldBlock | ErrorKind::TimedOut => "it gives no answer".into(),
        ErrorKind::UnexpectedEof => "it closed the connection".into(),
        _ => text::os(&e),
    }
}
struct Client<S>(BufReader<S>);
impl Client<tls::Stream> {
    fn connect(w: &Wish) -> Result<Self, String> {
        let mut last = "the name has no address".to_string();
        for a in (&w.host[..], w.port).to_socket_addrs().map_err(|e| text::os(&e))? {
            let to = match TcpStream::connect_timeout(&a, Duration::from_secs(5)) {
                Ok(s) => s,
                Err(e) => {
                    last = why(e);
                    continue;
                }
            };
            let set = to.set_read_timeout(Some(PATIENCE)).and(to.set_write_timeout(Some(PATIENCE)));
            set.and(to.set_nodelay(true)).map_err(why)?;
            let s = match &w.tls {
                None => tls::Stream::new(to, None),
                Some(files) => tls::Stream::visit(to, &w.host, files),
            };
            return Ok(Client(BufReader::new(s.map_err(why)?)));
        }
        Err(last)
    }
}
impl<S: Read + Write> Client<S> {
    fn all(&mut self, l: &[Vec<&[u8]>]) -> Result<Vec<Reply>, String> {
        let mut answers = vec![];
        for part in l.chunks(AT_ONCE) {
            let mut b = vec![];
            part.iter().for_each(|words| resp::encode(&mut b, words));
            let s = self.0.get_mut();
            s.write_all(&b).and_then(|_| s.flush()).map_err(why)?;
            for _ in part {
                answers.push(self.answer(0)?);
            }
        }
        Ok(answers)
    }
    fn ask(&mut self, words: &str) -> Result<Reply, String> {
        Ok(self.all(&[words.split(' ').map(str::as_bytes).collect()])?.remove(0))
    }
    fn answer(&mut self, depth: usize) -> Result<Reply, String> {
        let (closed, odd) = (|| why(ErrorKind::UnexpectedEof.into()), || "it does not speak the protocol of Redis");
        let mut l = vec![];
        if (&mut self.0).take(1 << 16).read_until(b'\n', &mut l).map_err(why)? == 0 {
            return Err(closed());
        }
        let (kind, rest) = l.strip_suffix(b"\r\n").and_then(|l| l.split_first()).ok_or_else(odd)?;
        let n = if b"$=*~>%".contains(kind) { text::int(rest).ok_or_else(odd)? } else { 0 };
        Ok(match kind {
            b'-' => Reply::No(lossy(rest)),
            b'+' | b':' | b',' | b'#' | b'(' => Reply::Text(rest.to_vec()),
            _ if n < 0 || *kind == b'_' => Reply::Nil,
            b'$' | b'=' => {
                let mut b = vec![];
                (&mut self.0).take(n as u64 + 2).read_to_end(&mut b).map_err(why)?;
                b.strip_suffix(b"\r\n").filter(|b| b.len() == n as usize).ok_or_else(closed)?;
                b.truncate(n as usize);
                Reply::Text(b)
            }
            b'*' | b'~' | b'>' | b'%' if depth < 8 => {
                let n = if *kind == b'%' { n.saturating_mul(2) } else { n };
                Reply::List((0..n).map(|_| self.answer(depth + 1)).collect::<Result<_, _>>()?)
            }
            _ => return Err(odd().into()),
        })
    }
    /// One part of INFO. None: the server does not tell it.
    fn info(&mut self, part: &str) -> Result<Option<Vec<(String, String)>>, String> {
        let Reply::Text(t) = self.ask(&format!("INFO {part}"))? else { return Ok(None) };
        let pair = |l: &str| l.split_once(':').map(|(a, b)| (a.trim().to_string(), b.trim().to_string()));
        Ok(Some(lossy(&t).lines().filter(|l| !l.starts_with('#')).filter_map(pair).collect()))
    }
}
/// `calls=5,usec=20`
fn field(l: &str, name: &str) -> Option<u64> {
    l.split(',').find_map(|p| p.strip_prefix(name)?.strip_prefix('=')?.parse().ok())
}

/// A server of this program for the sample, that nobody else can reach. It has no files, and ends with this process.
struct Second {
    p: Child,
    c: Client<UnixStream>,
}
impl Drop for Second {
    fn drop(&mut self) {
        let _ = (self.p.kill(), self.p.wait());
    }
}
impl Second {
    fn start(databases: usize) -> Result<Second, String> {
        let dir = std::env::temp_dir().join(format!("densor-check-{}", std::process::id()));
        let wrong = |e: Error| format!("a second Densor in {} does not start: {}", dir.display(), text::os(&e));
        std::fs::DirBuilder::new().mode(0o700).create(&dir).map_err(wrong)?;
        let r = Second::enter(&dir, databases, &wrong);
        // The connection stays without the name of the socket.
        let _ = std::fs::remove_dir_all(&dir);
        r
    }
    fn enter(dir: &std::path::Path, databases: usize, wrong: &dyn Fn(Error) -> String) -> Result<Second, String> {
        let (socket, log) = (dir.join("socket"), dir.join("log"));
        let mut c = Command::new(std::env::current_exe().map_err(wrong)?);
        c.args(["--port", "0", "--save", "", "--threads", "2", "--databases", &databases.to_string(), "--dir"]);
        c.arg(dir).arg("--unixsocket").arg(&socket).env_remove("REDISCLI_AUTH").stdin(Stdio::null());
        c.stdout(std::fs::File::create(&log).map_err(wrong)?).stderr(Stdio::null());
        // SAFETY: one plain call in the new process, before it becomes the server.
        unsafe {
            c.pre_exec(|| {
                libc::prctl(libc::PR_SET_PDEATHSIG, libc::SIGKILL);
                Ok(())
            })
        };
        let mut p = c.spawn().map_err(wrong)?;
        let start = Instant::now();
        loop {
            if let Ok(s) = UnixStream::connect(&socket) {
                let mut new = Second { p, c: Client(BufReader::new(s)) };
                let s = new.c.0.get_ref();
                s.set_read_timeout(Some(PATIENCE)).and(s.set_write_timeout(Some(PATIENCE))).map_err(wrong)?;
                new.c.ask("PING")?;
                return Ok(new);
            }
            if p.try_wait().map_err(wrong)?.is_some() || start.elapsed() > PATIENCE {
                let _ = (p.kill(), p.wait());
                let l = std::fs::read(&log).unwrap_or_default();
                return Err(wrong(Error::other(lossy(&l).lines().last().unwrap_or("it says nothing").to_string())));
            }
            std::thread::sleep(Duration::from_millis(10));
        }
    }
    /// The memory in use, once it has been the same for so long: values are packed a moment after they came.
    fn used(&mut self, quiet: Duration) -> Result<u64, String> {
        let (start, mut since, mut was) = (Instant::now(), Instant::now(), 0u64);
        loop {
            let l = self.c.info("memory")?.unwrap_or_default();
            let now = l.iter().find(|x| x.0 == "used_memory").and_then(|x| x.1.parse().ok()).unwrap_or(0);
            if was.abs_diff(now) > now / 1000 {
                (since, was) = (Instant::now(), now);
            }
            if since.elapsed() >= quiet || start.elapsed() > PATIENCE {
                return Ok(now);
            }
            std::thread::sleep(Duration::from_millis(100));
        }
    }
}

/// The keys of one type in the sample.
#[derive(Default)]
struct Kind {
    keys: usize,
    /// Taken by the second process.
    moved: usize,
    large: usize,
    /// Not given out there, or not taken here, and why.
    kept: BTreeMap<&'static str, usize>,
    refused: BTreeMap<String, usize>,
}
#[derive(Default)]
struct Sample {
    kinds: BTreeMap<String, Kind>,
    keys: usize,
    /// Bytes that the moved keys take there, unless the server does not tell.
    there: u64,
    untold: bool,
    /// Name, time to live and value of what moved, to put it in again.
    again: Vec<(Vec<u8>, String, Vec<u8>)>,
    /// Bytes that went through the connection.
    came: usize,
    hidden: Option<&'static str>,
    /// How to read a server whose DUMP does not know all types, or changes what it gives.
    by_type: Option<(Wire, pieces::Way)>,
    /// Sorted sets that look like positions of Garnet.
    places: usize,
}
impl Sample {
    fn take(&mut self, c: &mut Client<tls::Stream>, s: &mut Second, names: &[Vec<u8>]) -> Result<(), String> {
        let about = |k| [vec![&b"TYPE"[..], k], vec![b"PTTL", k], vec![b"MEMORY", b"USAGE", k]];
        let l = c.all(&names.iter().flat_map(|k| about(&k[..])).collect::<Vec<_>>())?;
        let (mut batch, mut size) = (vec![], 0);
        for (k, a) in names.iter().zip(l.chunks_exact(3)) {
            let (kind, ttl, bytes) = (a[0].text(), a[1].num().unwrap_or(-1), a[2].num().map(|n| n as u64));
            self.hidden = self.hidden.or(a[0].refusal());
            // It is gone since its name came.
            if kind.is_empty() || kind == "none" || ttl == -2 {
                continue;
            }
            self.keys += 1;
            let here = self.kinds.entry(kind.clone()).or_default();
            here.keys += 1;
            if self.by_type.is_none() && !TYPES.contains(&&kind[..]) {
                continue;
            }
            if bytes.is_some_and(|n| n > LARGE) {
                here.large += 1;
                continue;
            }
            // Of values that nobody knows the size of, one at a time.
            if !batch.is_empty() && (batch.len() == AT_ONCE || bytes.is_none_or(|n| size + n > BYTES_AT_ONCE)) {
                self.copy(c, s, &std::mem::take(&mut batch))?;
                size = 0;
            }
            size += bytes.unwrap_or(0);
            // Nothing may end before its memory was counted.
            let ttl = if ttl < 0 { 0 } else { ttl.max(3_600_000) };
            batch.push((k, kind, ttl.to_string(), bytes));
        }
        self.copy(c, s, &batch)
    }
    fn copy(
        &mut self,
        c: &mut Client<tls::Stream>,
        s: &mut Second,
        l: &[(&Vec<u8>, String, String, Option<u64>)],
    ) -> Result<(), String> {
        let values = match &mut self.by_type {
            None => c.all(&l.iter().map(|x| vec![&b"DUMP"[..], x.0]).collect::<Vec<_>>())?,
            Some((w, way)) => {
                let got = pieces::read(w, &l.iter().map(|x| &x.0[..]).collect::<Vec<_>>(), *way).map_err(why)?;
                let mut all = vec![];
                for (x, got) in l.iter().zip(got) {
                    all.push(packed(got, &mut self.places).unwrap_or_else(|e| {
                        *self.kinds.get_mut(&x.1).unwrap().refused.entry(e).or_default() += 1;
                        Reply::Nil
                    }));
                }
                all
            }
        };
        let mut given = vec![];
        for (x, v) in l.iter().zip(&values) {
            if let Reply::Text(v) = v {
                self.came += v.len();
                given.push((x, v));
            } else if let Some(e) = v.refusal() {
                *self.kinds.get_mut(&x.1).unwrap().kept.entry(e).or_default() += 1;
            }
        }
        let put: Vec<_> = given.iter().map(|(x, v)| vec![&b"RESTORE"[..], x.0, x.2.as_bytes(), v]).collect();
        for ((x, v), r) in given.iter().zip(s.c.all(&put)?) {
            let here = self.kinds.get_mut(&x.1).unwrap();
            match r {
                // A scan may give a name twice.
                Reply::No(e) if e.starts_with("BUSYKEY") => {}
                Reply::No(e) => *here.refused.entry(e.strip_prefix("ERR ").unwrap_or(&e).into()).or_default() += 1,
                _ => {
                    here.moved += 1;
                    self.there += x.3.unwrap_or(0);
                    self.untold |= x.3.is_none();
                    if self.came < MODEL {
                        self.again.push((x.0.clone(), x.2.clone(), v.to_vec()));
                    }
                }
            }
        }
        Ok(())
    }
    /// Puts the sample in again under other names, until there are as many keys as the other server has, or enough to
    /// learn from: a few values of a kind pack much less well than all of them will. Gives the number of keys.
    fn repeat(&self, s: &mut Second, total: usize) -> Result<usize, String> {
        let (mut n, mut bytes) = (self.moved(), self.came);
        for round in 1.. {
            for part in self.again.chunks(AT_ONCE) {
                if n >= total || bytes >= MODEL {
                    return Ok(n);
                }
                let name = |k: &[u8]| [k, format!("~{round}").as_bytes()].concat();
                let names: Vec<Vec<u8>> = part.iter().map(|x| name(&x.0)).collect();
                let put = names.iter().zip(part).map(|(k, x)| vec![&b"RESTORE"[..], k, x.1.as_bytes(), &x.2]);
                s.c.all(&put.collect::<Vec<_>>())?;
                n += part.len();
                bytes += part.iter().map(|x| x.2.len()).sum::<usize>();
            }
            if self.again.is_empty() {
                break;
            }
        }
        Ok(n)
    }
    fn moved(&self) -> usize {
        self.kinds.values().map(|k| k.moved).sum()
    }
}

/// The answer, no wider than 60 signs.
/// A value that came in parts, as DUMP would give it.
fn packed(got: pieces::Got, places: &mut usize) -> Result<Reply, String> {
    let Some((mut v, _)) = got? else { return Ok(Reply::Nil) };
    match garnet::come_as(None, &mut v) {
        // Nobody can tell from outside. It stays as it is, and the page asks for names.
        Err(e) if e == garnet::ASKS => *places += 1,
        r => drop(r?),
    }
    let opt = densor_rdb::Options { target: densor_rdb::Target::Valkey, ..Default::default() };
    v.with_ref(|x| densor_rdb::dump(x, opt)).map(Reply::Text).map_err(|e| e.to_string())
}

#[derive(Default)]
struct Page(String);
impl Page {
    fn say(&mut self, name: &str, words: &str) {
        let mut l = format!("{name:<10}");
        for w in words.split(' ') {
            if l.len() + w.len() >= 60 && l.trim() != name {
                self.0 += &(l + "\n");
                l = " ".repeat(10);
            }
            l += " ";
            l += w;
        }
        self.0 += &(l + "\n");
    }
}
/// 12400000 as 12,400,000
fn count(n: impl TryInto<u64>) -> String {
    let t = n.try_into().unwrap_or(0).to_string();
    let part = |(i, c)| if i > 0 && (t.len() - i) % 3 == 0 { format!(",{c}") } else { format!("{c}") };
    t.char_indices().map(part).collect()
}
fn calls(n: u64) -> String {
    if n == 1 { "1 call".into() } else { count(n) + " calls" }
}
fn size(n: f64) -> String {
    let (n, unit) = [(40, "TB"), (30, "GB"), (20, "MB"), (10, "KB")]
        .into_iter()
        .map(|(bits, unit)| (n / (1u64 << bits) as f64, unit))
        .find(|x| x.0 >= 1.0)
        .unwrap_or((n, "bytes"));
    if n < 10.0 && unit != "bytes" { format!("{n:.1} {unit}") } else { format!("{n:.0} {unit}") }
}
fn some_of(l: &[String], most: usize) -> String {
    let more = if l.len() > most { format!(" and {} more", l.len() - most) } else { String::new() };
    l[..l.len().min(most)].join(", ") + &more
}

/// A command that was used there, how often, and whether it ever worked.
type Used = (String, u64, bool);
/// A connection of somebody who may ask.
fn enter(w: &Wish) -> Result<Client<tls::Stream>, String> {
    let mut c = Client::connect(w)?;
    if !w.pass.is_empty() {
        let (user, pass) = (w.user.as_bytes(), w.pass.as_bytes());
        let words = if user.is_empty() { vec![&b"AUTH"[..], pass] } else { vec![b"AUTH", user, pass] };
        if let Some(e) = c.all(&[words])?[0].refusal() {
            return Err(e.into());
        }
    }
    Ok(c)
}
/// Asks everything, and gives the answer with the exit code.
fn look(w: &Wish) -> Result<(String, i32), String> {
    let mut c = enter(w)?;
    let first = c.ask("INFO server")?;
    if let (Reply::No(e), Some(why)) = (&first, first.refusal())
        && e.starts_with("NOAUTH")
    {
        return Err(why.into());
    }
    // Else each value that is read counts as used, and stays longer than others when memory gets short there.
    c.ask("CLIENT NO-TOUCH ON")?;
    let (table, known) = (Table::new(&cmd::handlers(), &[])?, Config::default());
    let (mut p, mut missing, mut blind) = (Page::default(), false, false);

    let mut facts = BTreeMap::new();
    for part in ["server", "memory", "replication"] {
        facts.extend(c.info(part)?.unwrap_or_default());
    }
    let fact = |k: &str| facts.get(k).map_or("", |v| &v[..]);
    let (product, version) = product(&facts);
    let space = c.info("keyspace")?;
    let mut spaces: Vec<(usize, u64)> = space
        .iter()
        .flatten()
        .filter_map(|(k, v)| Some((k.strip_prefix("db")?.parse().ok()?, field(v, "keys")?)))
        .collect();
    let total: u64 = spaces.iter().map(|x| x.1).sum();
    // Some do not count their keys: then what a scan finds has to do.
    let counted = total > 0 || space.is_some() && product != "Kvrocks";
    if !counted {
        spaces = vec![(0, 0)];
    }

    // ---- commands
    let stats = c.info("commandstats")?.unwrap_or_default();
    let mut used: Vec<Used> = stats
        .iter()
        .filter_map(|(k, v)| {
            let (n, failed) = (field(v, "calls")?, field(v, "failed_calls").unwrap_or(0));
            Some((k.strip_prefix("cmdstat_")?.to_ascii_lowercase(), n, n > failed))
        })
        .filter(|x| x.1 > 0)
        .collect();
    used.sort_by_key(|x| std::cmp::Reverse(x.1));
    let lacking: Vec<_> = used.iter().filter(|x| table.full(x.0.as_bytes()).is_none()).collect();
    let (gone, idle): (Vec<&Used>, Vec<&Used>) =
        lacking.iter().copied().partition(|x| x.2 && !BETWEEN.contains(&&x.0[..]));
    let days = fact("uptime_in_seconds").parse::<u64>().ok().map(|s| match s {
        0..120 => " since its start".into(),
        120..7200 => format!(" in {} minutes", s / 60),
        7200..172_800 => format!(" in {} hours", s / 3600),
        _ => format!(" in {} days", s / 86400),
    });
    let first = format!("{} different ones used{}", used.len(), days.unwrap_or_default());
    if used.is_empty() {
        blind = true;
        p.say("Commands", "not visible: the server does not tell which ones are used");
    } else if gone.is_empty() {
        p.say("Commands", &format!("{first}, all of them work here"));
    } else {
        missing = true;
        let l: Vec<_> = gone.iter().map(|x| format!("{} ({})", x.0, calls(x.1))).collect();
        p.say("Commands", &format!("{first}, {} missing here: {}", gone.len(), some_of(&l, 20)));
    }
    if !idle.is_empty() {
        let l: Vec<_> = idle.iter().map(|x| x.0.clone()).collect();
        p.say("", &format!("not needed here, only for servers or failed there each time: {}", some_of(&l, 10)));
    }

    // ---- data
    let mut second = Second::start(spaces.iter().map(|x| x.0 + 1).max().unwrap_or(1).max(16))?;
    let before = second.used(Duration::from_millis(300))?;
    let (mut s, mut at, mut whole, mut one) = (Sample::default(), 0, true, false);
    if ["Garnet", "Kvrocks"].contains(&&product[..]) {
        let mut c = enter(w)?;
        c.ask("CLIENT NO-TOUCH ON")?;
        let mut wire = Wire::over(c.0.into_inner());
        let name = format!("{}_version:", product.to_ascii_lowercase());
        one = takeover::nature(&mut wire, &name, PATIENCE).map_err(why)?.one;
        let way = pieces::Way::of(&mut wire, product == "Garnet", PATIENCE).map_err(why)?;
        s.by_type = Some((wire, way));
    }
    let terminal = std::io::stderr().is_terminal();
    for (db, keys) in spaces {
        if db != at {
            let to = format!("SELECT {db}");
            if let Some(e) = c.ask(&to)?.refusal() {
                (s.hidden, whole) = (Some(e), false);
                continue;
            }
            second.c.ask(&to)?;
            if let Some((w, _)) = &mut s.by_type {
                if let Answer::Error(e) = w.ask(&[b"SELECT", db.to_string().as_bytes()], PATIENCE).map_err(why)? {
                    return Err(e);
                }
            }
            at = db;
        }
        // Each database gives its share of the sample.
        let share = if total == 0 { w.keys } else { (w.keys as u128 * keys as u128 / total as u128) as usize + 1 };
        let (mut cursor, mut n) = (b"0".to_vec(), 0);
        loop {
            let r = c.all(&[vec![b"SCAN", &cursor, b"COUNT", b"1000"]])?.remove(0);
            s.hidden = s.hidden.or(r.refusal());
            let Reply::List(l) = r else { break };
            let [Reply::Text(next), Reply::List(names)] = &l[..] else { break };
            let names = names.iter().filter_map(|k| if let Reply::Text(k) = k { Some(k.clone()) } else { None });
            let names: Vec<_> = names.collect();
            let some = names.len().min(share - n);
            s.take(&mut c, &mut second, &names[..some])?;
            (n, cursor) = (n + some, next.clone());
            if terminal {
                eprint!("\r{} keys looked at ", count(s.keys));
            }
            if cursor == b"0" && some == names.len() {
                break;
            }
            if n >= share || s.came > ENOUGH {
                whole = false;
                break;
            }
        }
    }
    if terminal {
        eprint!("\r{:40}\r", "");
    }
    let total = if counted { total } else { s.keys as u64 };
    let mut kinds: Vec<_> = s.kinds.iter().collect();
    kinds.sort_by_key(|k| std::cmp::Reverse(k.1.keys));
    let sum = |f: fn(&Kind) -> usize| s.kinds.values().map(f).sum::<usize>();
    let (kept, large) = (sum(|k| k.kept.values().sum()), sum(|k| k.large));
    let mut lost = vec![];
    for (name, k) in &kinds {
        if s.by_type.is_none() && !TYPES.contains(&&name[..]) {
            lost.push(format!("{name}, {} of {} keys: Densor has no such type", count(k.keys), count(s.keys)));
        }
        for (e, n) in &k.refused {
            lost.push(format!("{} of {} {name} keys: {e}", count(*n), count(k.keys)));
        }
    }
    let shares = kinds.iter().map(|(name, k)| match k.keys * 100 / s.keys {
        0 => format!("{name} under 1%"),
        n => format!("{name} {n}%"),
    });
    let shares = shares.collect::<Vec<_>>().join(", ");
    match (s.keys, s.hidden) {
        (0, Some(e)) => p.say("Data", &format!("not visible: {e}")),
        (0, None) => p.say("Data", "there are no keys"),
        _ if !lost.is_empty() => p.say("Data", &shares),
        _ if s.moved() == 0 => p.say("Data", &format!("{shares}. Whether they can move is not visible")),
        _ if whole && kept + large == 0 => p.say("Data", &format!("{shares}, all of it can move")),
        _ => p.say("Data", &format!("{shares}, all of the {} tried can move", count(s.moved()))),
    }
    blind |= s.hidden.is_some() || s.keys > 0 && s.moved() == 0;
    missing |= !lost.is_empty();
    lost.iter().for_each(|l| p.say("", &format!("cannot move: {l}")));
    for (name, k) in &kinds {
        for (e, n) in &k.kept {
            p.say("", &format!("{} {name} keys not tried, DUMP: {e}", count(*n)));
        }
    }
    if large > 0 {
        p.say("", &format!("{} keys above 1 MB not tried, so that the server does not have to wait", count(large)));
    }
    if s.places > 0 {
        let some = if s.places == 1 { "1 sorted set looks".into() } else { count(s.places) + " sorted sets look" };
        let what = "like those of GEOADD, which Garnet keeps in another way. Name them in garnet-geo-keys, or a key that \
                    does not exist if none of them is one";
        p.say("Positions", &format!("{some} {what}"));
    }
    let numbers = one && used.iter().any(|x| x.0 == "select");
    if one {
        let more = if numbers { ", and with single-database yes all numbers lead there too" } else { "" };
        p.say("Databases", &format!("{product} has one for all numbers of SELECT. Its data goes to 0 here{more}"));
    }

    // ---- memory
    let (n, disk) = (s.moved(), product == "Kvrocks");
    if n < FEW {
        p.say("Memory", &format!("too few keys for a number: {}", count(n)));
    } else {
        let full = s.repeat(&mut second, total as usize)?;
        let here = second.used(Duration::from_secs(2))?.saturating_sub(before) as f64 / full as f64;
        let all = fact("used_memory").parse::<f64>().ok().filter(|_| counted).map(|b| b / total as f64);
        let sample =
            format!("{} of your {} keys", count(n), if counted { count(total) } else { "unknown number of".into() });
        match (!s.untold).then_some(s.there as f64 / n as f64).or(all) {
            Some(there) => {
                let (on, within) = if disk { (" on its disk", " in memory") } else { ("", "") };
                let each = format!("{there:.0} bytes a key there{on}, {here:.0} here{within}");
                let (a, b) = (size(there * total as f64), size(here * total as f64));
                p.say("Memory", &each);
                if counted {
                    p.say("", &format!("{a} there becomes {b}"));
                }
            }
            None => p.say("Memory", &format!("{here:.0} bytes a key here, not visible there")),
        }
        if disk {
            // It does not count what was not written to a file yet.
            let all = space.iter().flatten().find(|x| x.0 == "used_db_size").and_then(|x| x.1.parse().ok());
            let all = all.filter(|b| *b >= 1e6).map(|b| format!(", {} of it with everything", size(b)));
            let all = all.unwrap_or_default();
            p.say("", &format!("Kvrocks keeps its data on disk{all}. Here all of it has to fit into memory"));
        }
        let how = match fact("used_memory").parse::<f64>() {
            _ if disk => String::new(),
            Ok(_) if s.untold => ". There: all memory divided by all keys".into(),
            Ok(b) => format!(". In use there with everything: {}", size(b)),
            Err(_) => String::new(),
        };
        let first = if disk { ", the first in its order" } else { "" };
        let often = if full > n { ", repeated with other names" } else { "" };
        p.say("", &format!("(estimated from {sample}{first}{often}{how})"));
    }

    // ---- what else is there
    let r = c.ask("MODULE LIST")?;
    if let Reply::List(l) = &r {
        let name = |m: &Reply| m.pairs().iter().find(|x| x.0 == "name").map(|x| x.1.text());
        // Scripts are a module in some servers, and a part of this one.
        let calls = |m: &str| {
            let begins = BUNDLED.iter().find(|b| b.0.eq_ignore_ascii_case(m))?.1;
            Some(lacking.iter().any(|x| begins.split(' ').any(|b| x.0.starts_with(b))))
        };
        let (idle, busy): (Vec<_>, Vec<_>) =
            l.iter().filter_map(name).filter(|m| m != "lua").partition(|m| calls(m) == Some(false));
        if !busy.is_empty() {
            missing = true;
            p.say("Modules", &format!("Densor loads none, and these are there: {}", some_of(&busy, 10)));
        }
        if !idle.is_empty() {
            let seen = if used.is_empty() { "not visible whether they are used" } else { "not used" };
            p.say(if busy.is_empty() { "Modules" } else { "" }, &format!("{seen}: {}", some_of(&idle, 10)));
        }
    } else if let Some(e) = r.refusal() {
        p.say("Modules", &format!("not visible: {e}"));
    }

    let r = c.ask("FUNCTION LIST WITHCODE")?;
    if let Reply::List(l) = &r
        && !l.is_empty()
    {
        let mut bad = vec![];
        for lib in l {
            let of = |k: &str| lib.pairs().into_iter().find(|x| x.0 == k).map(|x| x.1.text()).unwrap_or_default();
            if let Reply::No(e) = &second.c.all(&[vec![b"FUNCTION", b"LOAD", of("library_code").as_bytes()]])?[0] {
                // What stands behind "near" is code.
                let e = e.strip_prefix("ERR ").unwrap_or(e).split(" near ").next().unwrap_or("");
                bad.push(format!("{}: {e}", of("library_name")));
            }
        }
        let n = match l.len() {
            1 => "1 library, it loads".to_string(),
            2 => "2 libraries, both load".into(),
            n => format!("{n} libraries, all load"),
        };
        missing |= !bad.is_empty();
        p.say("Functions", &if bad.is_empty() { n } else { format!("{} of {} do not load here", bad.len(), l.len()) });
        bad.iter().take(10).for_each(|b| p.say("", b));
    } else if let Some(e) = r.refusal() {
        p.say("Functions", &format!("not visible: {e}"));
    }

    let r = c.ask("CONFIG GET *")?;
    let (mut idle, mut missed) = (vec![], vec![]);
    for (name, value) in r.pairs() {
        match is_missed(&name, &value.text()) {
            Some(true) => missed.push(name),
            None if known.find(&name).is_none() && !value.text().is_empty() => idle.push(name),
            _ => {}
        }
    }
    match r.refusal() {
        Some(e) => p.say("Settings", &format!("not visible: {e}")),
        None if idle.is_empty() && missed.is_empty() => p.say("Settings", "all of them are known here"),
        None if idle.is_empty() => {}
        None => p.say("Settings", &format!("{} without effect here: {}", idle.len(), some_of(&idle, 10))),
    }
    if !missed.is_empty() {
        missing = true;
        p.say(
            if idle.is_empty() { "Settings" } else { "" },
            &format!("in use there and not here: {}", some_of(&missed, 10)),
        );
    }
    let cluster = [fact("redis_mode"), fact("server_mode")].contains(&"cluster");
    if cluster {
        p.say("Cluster", "this is one of its servers. Check each primary, because one Densor takes the data of all");
    }
    if matches!(fact("role"), "slave" | "replica") {
        p.say("Note", "this is a replica. What applications ask is counted on its primary: check that one too");
    }

    let keys = if counted { format!("{} keys", count(total)) } else { "number of keys not visible".into() };
    let head = format!("{} at {}:{}, {keys}\n\n", format!("{product} {version}").trim(), w.host, w.port);
    let next = if !lost.is_empty() {
        "docs/SWITCHING.md, for what cannot move".into()
    } else if w.tls.is_some() {
        "docs/SWITCHING.md, for a server with TLS".into()
    } else {
        let user = if w.user.is_empty() { "" } else { " --masteruser NAME" };
        let pass = if w.pass.is_empty() { "" } else { " --masterauth PASSWORD" };
        let (host, port) = (&w.host, w.port);
        let begin =
            if cluster { "densor-server --port 6380 --cluster-enabled yes" } else { "densor-server --port 6380" };
        if cluster || ["Dragonfly", "Garnet", "Kvrocks"].contains(&&product[..]) {
            let wait = "\n      From then on writes wait there until they come here.";
            let more = match &product[..] {
                "Garnet" if s.places > 0 => " --garnet-geo-keys 'PATTERNS'".into(),
                "Garnet" => String::new(),
                _ if numbers => format!(" --takeover-pause-writes yes --single-database yes{wait}"),
                _ => format!(" --takeover-pause-writes yes{wait}"),
            };
            format!("{begin} --takeover {host}:{port}{user}{pass}{more}")
        } else {
            format!("{begin} --replicaof {host} {port}{user}{pass}")
        }
    };
    let code = if missing { 1 } else { 2 * blind as i32 };
    Ok((format!("{head}{}\nNext: {next}\n", p.0), code))
}
/// Name and version. Most say that they are a Redis, and say who they are in a field of their own.
fn product(facts: &BTreeMap<String, String>) -> (String, String) {
    let name = facts.get("server_name").map_or("", |v| v);
    for (n, shown) in [
        ("dragonfly", "Dragonfly"),
        ("garnet", "Garnet"),
        ("kvrocks", "Kvrocks"),
        ("valkey", "Valkey"),
        ("densor", "Densor"),
    ] {
        if let Some(v) = facts.get(&format!("{n}_version")) {
            return (shown.into(), v.trim_start_matches("df-").trim_start_matches('v').into());
        }
    }
    let version = facts.get("redis_version").cloned().unwrap_or_default();
    if facts.get("executable").is_some_and(|f| f.contains("keydb")) {
        return ("KeyDB".into(), version);
    }
    match name.get(..1) {
        Some(c) => (c.to_uppercase() + &name[1..], version),
        None if version.is_empty() => ("A server".into(), version),
        None => ("Redis".into(), version),
    }
}
