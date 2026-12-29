//! A small HTTP server beside the database: numbers for Prometheus, and the state for load balancers and Kubernetes.
//! It has threads of its own that can wait, so nothing here holds up a request to the database.
use crate::acl::User;
use crate::server::{gate, srv};
use crate::tls::Stream;
use crate::{certs, cmd, crash, link, log, memory, metrics, mirror, net, text};
use std::io::{ErrorKind, Read, Write};
use std::net::{Shutdown, SocketAddr, TcpListener, TcpStream};
use std::os::fd::{AsRawFd, FromRawFd};
use std::sync::atomic::{AtomicUsize, Ordering::*};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

/// So long may a whole request take to come, and its whole answer to leave.
const READ: Duration = Duration::from_secs(5);
const WRITE: Duration = Duration::from_secs(10);
/// The longest request. Nothing here takes one with a body.
const HEAD: usize = 8 << 10;
/// The most connections at once. Who comes then waits for a place.
const MOST: usize = 32;
static GUESTS: AtomicUsize = AtomicUsize::new(0);
static OPEN: Mutex<Vec<Arc<TcpListener>>> = Mutex::new(Vec::new());

// ---- what is served

/// `right`: the command that a user must be allowed to run to see it. None: everybody sees it.
struct Page {
    path: &'static str,
    right: Option<&'static str>,
    make: fn(&Request) -> Reply,
}
const PAGES: &[Page] = &[
    Page { path: "/health", right: None, make: health },
    Page { path: "/ready", right: None, make: ready },
    Page { path: "/leader", right: None, make: |_| role(true) },
    Page { path: "/follower", right: None, make: |_| role(false) },
    Page { path: "/metrics", right: Some("info"), make: numbers },
];
fn health(_: &Request) -> Reply {
    Reply::words(200, "ok")
}
fn ready(_: &Request) -> Reply {
    let s = state();
    Reply::words(if s == "ready" { 200 } else { 503 }, s)
}
/// For a load balancer that sends all requests to the server that leads, or reads to the others.
fn role(leads: bool) -> Reply {
    let word = match state() {
        "ready" if srv().has(gate::REPLICA) => "follower",
        // For a moment two servers can think that they lead. Only one of them is sure.
        "ready" if srv().group.leads() => "leader",
        "ready" => "unsure",
        s => s,
    };
    Reply::words(if word == if leads { "leader" } else { "follower" } { 200 } else { 503 }, word)
}
/// Whether requests get their data here, and if not, why.
pub fn state() -> &'static str {
    let sv = srv();
    if sv.has(gate::LOADING) {
        "loading"
    } else if cmd::admin::ending().is_some() {
        "stopping"
    } else if sv.has(gate::AWAY) {
        if mirror::is_certain() { "handed-back" } else { "handing-back" }
    } else if sv.has(gate::REPLICA) && !link::is_up() {
        "disconnected"
    } else {
        "ready"
    }
}
fn numbers(r: &Request) -> Reply {
    let open = r.field("accept").is_some_and(|a| a.to_ascii_lowercase().contains("application/openmetrics-text"));
    let kind = match open {
        true => "application/openmetrics-text; version=1.0.0; charset=utf-8",
        false => "text/plain; version=0.0.4; charset=utf-8",
    };
    Reply { code: 200, kind, more: "", body: metrics::page(open) }
}
fn answer(r: &Request) -> Reply {
    let Some(p) = PAGES.iter().find(|p| p.path == r.path) else { return Reply::error(404) };
    if !["GET", "HEAD"].contains(&r.method) {
        return Reply { more: "Allow: GET, HEAD\r\n", ..Reply::error(405) };
    }
    match p.right.map(|c| login(r, c)) {
        Some(Err(no)) => no,
        _ => (p.make)(r),
    }
}
/// The user who asks. The others get what to send them instead.
fn login(r: &Request, right: &str) -> Result<Arc<User>, Reply> {
    let sv = srv();
    let cmd = sv.table.find(right.as_bytes()).expect("a known command");
    let may = |u: &User| u.check(cmd, &[right.as_bytes()], 0).is_ok();
    let ask = || Reply { more: "WWW-Authenticate: Basic realm=\"Densor\", charset=\"UTF-8\"\r\n", ..Reply::error(401) };
    let Some(v) = r.field("authorization") else {
        return Some(sv.acl.default_user()).filter(|u| u.logs_in_alone() && may(u)).ok_or_else(ask);
    };
    let (name, pass) = basic(v).unwrap_or_default();
    let Some(u) = crate::acl::password::http(&name, pass).map_err(|_| Reply::error(503))? else {
        sv.denied[0].fetch_add(1, Relaxed);
        crate::audit::denied((&name, r.from, 0), "auth", b"http");
        return Err(ask());
    };
    if may(&u) {
        return if crate::audit::login_again((&u.name, r.from, 0)) { Ok(u) } else { Err(Reply::error(503)) };
    }
    sv.denied[1].fetch_add(1, Relaxed);
    crate::audit::denied((&name, r.from, 0), "command", right.as_bytes());
    Err(Reply::error(403))
}
/// Name and password. No name stands for the default user, as with AUTH.
fn basic(v: &str) -> Option<(Vec<u8>, Vec<u8>)> {
    let (kind, code) = v.split_once(' ')?;
    let all = certs::base64(code.trim().as_bytes()).filter(|_| kind.eq_ignore_ascii_case("basic"))?;
    let at = all.iter().position(|b| *b == b':')?;
    let name = if at == 0 { b"default".to_vec() } else { all[..at].to_vec() };
    Some((name, all[at + 1..].to_vec()))
}

// ---- requests and answers

pub struct Request<'a> {
    pub method: &'a str,
    /// Without what follows a question mark.
    pub path: &'a str,
    /// The address of the client.
    pub from: &'a str,
    /// HTTP/1.0, which closes after each answer unless it is asked not to.
    old: bool,
    fields: Vec<(&'a str, &'a str)>,
}
impl<'a> Request<'a> {
    /// `head`: with the empty line at its end. None: this is not a request of HTTP/1.
    fn read(head: &'a [u8]) -> Option<Request<'a>> {
        let mut lines = std::str::from_utf8(head).ok()?.strip_suffix("\r\n\r\n")?.split("\r\n");
        let first: Vec<&str> = lines.next()?.split(' ').collect();
        let [method, target, version] = first[..] else { return None };
        let old = version == "HTTP/1.0";
        if !old && version != "HTTP/1.1" || !target.starts_with('/') {
            return None;
        }
        let mut fields = vec![];
        for l in lines {
            let (name, v) = l.split_once(':')?;
            let odd = |b: u8| b.is_ascii_control() && b != b'\t';
            if name.is_empty() || !name.bytes().all(|b| b.is_ascii_graphic()) || v.bytes().any(odd) {
                return None;
            }
            fields.push((name, v.trim_matches([' ', '\t'])));
        }
        let hosts = fields.iter().filter(|f| f.0.eq_ignore_ascii_case("host")).count();
        let path = target.split('?').next()?;
        (hosts == 1 || old && hosts == 0).then_some(Request { method, path, from: "", old, fields })
    }
    pub fn field(&self, name: &str) -> Option<&'a str> {
        self.fields.iter().find(|f| f.0.eq_ignore_ascii_case(name)).map(|f| f.1)
    }
    /// Whether another request may follow on this connection. After a body, which nobody reads, none can.
    fn goes_on(&self) -> bool {
        let says =
            |w: &str| self.field("connection").is_some_and(|v| v.split(',').any(|x| x.trim().eq_ignore_ascii_case(w)));
        let body = self.field("transfer-encoding").is_some() || self.field("content-length").is_some_and(|n| n != "0");
        !body && !says("close") && (!self.old || says("keep-alive"))
    }
}
pub struct Reply {
    pub code: u16,
    pub kind: &'static str,
    /// More lines for the head, each with its end.
    pub more: &'static str,
    pub body: String,
}
impl Reply {
    fn words(code: u16, body: &str) -> Reply {
        Reply { code, kind: "text/plain; charset=utf-8", more: "", body: format!("{body}\n") }
    }
    fn error(code: u16) -> Reply {
        Reply::words(code, name_of(code))
    }
}
fn name_of(code: u16) -> &'static str {
    match code {
        200 => "OK",
        400 => "Bad Request",
        401 => "Unauthorized",
        403 => "Forbidden",
        404 => "Not Found",
        405 => "Method Not Allowed",
        408 => "Request Timeout",
        431 => "Request Header Fields Too Large",
        _ => "Service Unavailable",
    }
}

// ---- connections

/// Opens the port that the settings ask for, after it closed the one before. When that fails nothing is open.
pub fn relisten() -> Result<(), String> {
    let c = &srv().config;
    let mut now = OPEN.lock().unwrap();
    for l in now.drain(..) {
        // SAFETY: a plain call. The thread that waits there wakes up and ends.
        unsafe { libc::shutdown(l.as_raw_fd(), libc::SHUT_RDWR) };
    }
    let (port, tls) = (c.num("http-port") as u16, c.on("http-tls"));
    let mut new = vec![];
    for (ip, optional) in net::addresses(c).into_iter().filter(|_| port != 0) {
        match net::resolve(&ip, port).and_then(|a| net::listen(a, 128)) {
            // SAFETY: a new descriptor that nobody else knows.
            Ok(fd) => new.push(Arc::new(unsafe { TcpListener::from_raw_fd(fd) })),
            Err(e) if optional && net::is_missing(&e) => {}
            Err(e) => return Err(format!("Unable to listen on {ip} port {port}: {}", text::os(&e))),
        }
    }
    if new.is_empty() {
        return Ok(());
    }
    *now = new.clone();
    log::note(&format!("Answering {} for monitoring on port {port}", if tls { "HTTPS" } else { "HTTP" }));
    memory::thread("http", move || {
        crash::enter();
        take_in(&new, tls)
    });
    Ok(())
}
/// Takes in who comes, until the port is closed.
fn take_in(ports: &[Arc<TcpListener>], tls: bool) {
    let one = |l: &Arc<TcpListener>| libc::pollfd { fd: l.as_raw_fd(), events: libc::POLLIN, revents: 0 };
    let mut list: Vec<_> = ports.iter().map(one).collect();
    loop {
        // SAFETY: the list lives longer than the call.
        unsafe { libc::poll(list.as_mut_ptr(), list.len() as libc::nfds_t, -1) };
        for (l, _) in ports.iter().zip(&list).filter(|x| x.1.revents != 0) {
            // Rare, and over in seconds: each of them has little time.
            while GUESTS.load(SeqCst) >= MOST {
                std::thread::sleep(Duration::from_millis(10));
            }
            match l.accept() {
                Ok((to, from)) => {
                    GUESTS.fetch_add(1, SeqCst);
                    let place = Place;
                    // Without a thread the connection closes, and the place is free again.
                    let _ = memory::try_thread("http-guest", move || {
                        let _place = place;
                        serve(to, from, tls)
                    });
                }
                Err(e) if e.raw_os_error() == Some(libc::EINVAL) => return,
                Err(e) if matches!(e.kind(), ErrorKind::WouldBlock | ErrorKind::Interrupted) => {}
                // Too many open files, for example. That may pass.
                Err(_) => std::thread::sleep(Duration::from_millis(100)),
            }
        }
    }
}
struct Place;
impl Drop for Place {
    fn drop(&mut self) {
        GUESTS.fetch_sub(1, SeqCst);
    }
}
/// Answers one client, request after request.
fn serve(to: TcpStream, from: SocketAddr, tls: bool) {
    let peer = from.to_string();
    let stranger = net::is_stranger(&peer);
    // Before the handshake of an encrypted connection nobody could read a reason.
    if stranger && tls {
        return;
    }
    let _ = (to.set_nodelay(true), to.set_read_timeout(Some(READ)), to.set_write_timeout(Some(WRITE)));
    let Ok(mut s) = Stream::serve(to, tls, Instant::now() + READ) else { return };
    let mut came = vec![];
    loop {
        let (mut more, mut bare) = (false, false);
        let reply = match wait_for(&mut s, &mut came) {
            Ok(None) => return,
            Err(code) => Reply::error(code),
            Ok(Some(_)) if stranger => Reply::words(
                403,
                "Protected mode is on and the default user has no password, so only this machine gets answers. \
                 Set a password for the default user.",
            ),
            Ok(Some(n)) => {
                let reply = match Request::read(&came[..n]) {
                    Some(mut r) => {
                        r.from = &peer;
                        // When places get rare nobody keeps one without a question.
                        more = r.goes_on() && GUESTS.load(SeqCst) <= MOST / 4 * 3;
                        bare = r.method == "HEAD";
                        answer(&r)
                    }
                    None => Reply::error(400),
                };
                came.drain(..n);
                reply
            }
        };
        if !send(&mut s, &reply, more, bare) {
            return;
        }
        if !more {
            return leave(&s.to);
        }
    }
}
/// What is left of the time. The limits of a socket count for each call, these count for all of them together.
fn left(until: Instant) -> Option<Duration> {
    until.checked_duration_since(Instant::now()).filter(|d| !d.is_zero())
}
/// Reads until a request is complete and gives its length, or the status that says what is wrong with it. None: nobody
/// is there any more, or has nothing to ask.
fn wait_for(s: &mut Stream, came: &mut Vec<u8>) -> Result<Option<usize>, u16> {
    let until = Instant::now() + READ;
    let mut part = [0; 4096];
    loop {
        let end = came.windows(4).position(|w| w == b"\r\n\r\n").map(|n| n + 4);
        if end.unwrap_or(came.len()) > HEAD {
            return Err(431);
        }
        if end.is_some() {
            return Ok(end);
        }
        let n = left(until).ok_or(ErrorKind::TimedOut.into()).and_then(|d| {
            s.to.set_read_timeout(Some(d))?;
            s.read(&mut part)
        });
        match n {
            Ok(0) => return Ok(None),
            Ok(n) => came.extend_from_slice(&part[..n]),
            Err(e) => match e.kind() {
                ErrorKind::Interrupted => {}
                ErrorKind::WouldBlock | ErrorKind::TimedOut if !came.is_empty() => return Err(408),
                _ => return Ok(None),
            },
        }
    }
}
/// `more`: the connection stays open. `bare`: only the head was asked for.
fn send(s: &mut Stream, r: &Reply, more: bool, bare: bool) -> bool {
    let mut all = format!(
        "HTTP/1.1 {} {}\r\nContent-Type: {}\r\nContent-Length: {}\r\nCache-Control: no-store\r\nConnection: {}\r\n{}\r\n",
        r.code,
        name_of(r.code),
        r.kind,
        r.body.len(),
        if more { "keep-alive" } else { "close" },
        r.more
    );
    if !bare {
        all.push_str(&r.body);
    }
    let (until, mut b) = (Instant::now() + WRITE, all.as_bytes());
    while !b.is_empty() {
        let n = left(until).ok_or(ErrorKind::TimedOut.into()).and_then(|d| {
            s.to.set_write_timeout(Some(d))?;
            s.write(b)
        });
        match n {
            Ok(n) if n > 0 => b = &b[n..],
            Err(e) if e.kind() == ErrorKind::Interrupted => {}
            _ => return false,
        }
    }
    s.flush().is_ok()
}
/// Closes in a way that lets the last answer arrive: the system throws it away when something came that nobody read.
fn leave(mut to: &TcpStream) {
    let _ = to.shutdown(Shutdown::Write);
    let (until, mut rest) = (Instant::now() + Duration::from_secs(1), [0; 4096]);
    while let Some(d) = left(until) {
        let _ = to.set_read_timeout(Some(d));
        if !to.read(&mut rest).is_ok_and(|n| n > 0) {
            break;
        }
    }
}
