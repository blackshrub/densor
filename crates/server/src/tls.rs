//! Encrypted connections: TLS 1.3 and 1.2.
//!
//! A session knows nothing of sockets. It turns bytes that came into what the other side said, and what is to be said
//! into bytes that can go out. Both ways of waiting for clients use it, and so do the links to other servers.
use crate::certs::{self, About};
use crate::config::Config;
use crate::server::srv;
use crate::{clock, log, text};
use rustls::client::danger::{HandshakeSignatureValid, ServerCertVerified, ServerCertVerifier};
use rustls::client::{ClientConnectionData, UnbufferedClientConnection, verify_server_cert_signed_by_trust_anchor};
use rustls::crypto::{ActiveKeyExchange, CompletedKeyExchange, CryptoProvider, SupportedKxGroup, aws_lc_rs};
use rustls::crypto::{verify_tls12_signature, verify_tls13_signature};
use rustls::pki_types::{CertificateDer, PrivateKeyDer, PrivatePkcs1KeyDer, PrivatePkcs8KeyDer, PrivateSec1KeyDer};
use rustls::pki_types::{ServerName, UnixTime};
use rustls::server::{
    ClientHello, NoServerSessionStorage, ParsedCertificate, ResolvesServerCert, ServerConnectionData,
    ServerSessionMemoryCache, UnbufferedServerConnection, WebPkiClientVerifier,
};
use rustls::sign::CertifiedKey;
use rustls::unbuffered::{ConnectionState, EncodeError, EncryptError, UnbufferedStatus};
use rustls::{
    ClientConfig, DigitallySignedStruct, Error, NamedGroup, ProtocolVersion, RootCertStore, ServerConfig,
    SignatureScheme, SupportedCipherSuite, SupportedProtocolVersion,
};
use std::cell::Cell;
use std::io::{Read, Write};
use std::net::TcpStream;
use std::os::fd::AsRawFd;
use std::path::Path;
use std::sync::atomic::{AtomicU64, Ordering::*};
use std::sync::{Arc, RwLock};

// ---- one connection

enum End {
    Server(UnbufferedServerConnection),
    Client(UnbufferedClientConnection),
}
pub struct Session {
    end: End,
    /// The start of a record whose end has not come yet.
    rest: Vec<u8>,
    /// Bytes to send that the system does not have yet, from byte `sent` on.
    wire: Vec<u8>,
    sent: usize,
    /// Room for `recv`.
    came: Vec<u8>,
    /// The first bytes came.
    began: bool,
    /// There was an error: nothing more is said or heard.
    broken: bool,
    /// Both sides know who they talk to: commands may come, and replies may go.
    pub ready: bool,
    /// The other side said that nothing more comes.
    pub over: bool,
    /// Who reads looks at the time after each part of a record, so that nobody can send one for hours.
    timed: bool,
}
/// How much is sealed at once at most, so that nobody waits long for it.
pub const PIECE: usize = 256 << 10;
/// What a record needs besides its content, at most, and how much content it can have.
const FRAME: usize = 32;
const RECORD: usize = 16 << 10;
/// A quiet connection keeps at most so many bytes for its next reply.
const KEPT: usize = 512;
/// The first byte of every connection.
const HANDSHAKE: u8 = 0x16;

/// The two kinds of a connection, as far as it is the same for both.
trait Side {
    type Data;
    fn step<'c, 'i>(&'c mut self, b: &'i mut [u8]) -> UnbufferedStatus<'c, 'i, Self::Data>;
}
impl Side for UnbufferedServerConnection {
    type Data = ServerConnectionData;
    fn step<'c, 'i>(&'c mut self, b: &'i mut [u8]) -> UnbufferedStatus<'c, 'i, ServerConnectionData> {
        self.process_tls_records(b)
    }
}
impl Side for UnbufferedClientConnection {
    type Data = ClientConnectionData;
    fn step<'c, 'i>(&'c mut self, b: &'i mut [u8]) -> UnbufferedStatus<'c, 'i, ClientConnectionData> {
        self.process_tls_records(b)
    }
}
/// What there is to say once that may be.
#[derive(Clone, Copy)]
enum Say<'a> {
    Nothing,
    Text(&'a [u8]),
    Bye,
}
/// Where the results of `walk` go.
struct Marks<'a> {
    wire: &'a mut Vec<u8>,
    ready: &'a mut bool,
    over: &'a mut bool,
}
/// Adds what `f` writes. It gets the room it asks for: first `room`, then what it says that it needs.
fn put(wire: &mut Vec<u8>, mut room: usize, mut f: impl FnMut(&mut [u8]) -> Result<usize, Option<usize>>) -> bool {
    let at = wire.len();
    loop {
        wire.resize(at + room, 0);
        let r = f(&mut wire[at..]);
        wire.truncate(at + *r.as_ref().unwrap_or(&0));
        match r {
            Ok(_) => return true,
            Err(Some(n)) if n > room => room = n,
            Err(_) => return false,
        }
    }
}
/// Goes through the whole records in `b`, adds their content to `plain`, and tells with how many bytes it is done.
fn walk<S: Side>(end: &mut S, b: &mut [u8], plain: &mut Vec<u8>, say: Say, m: Marks) -> (usize, Result<(), Error>) {
    let encode = |e| if let EncodeError::InsufficientSize(x) = e { Some(x.required_size) } else { None };
    let encrypt = |e| if let EncryptError::InsufficientSize(x) = e { Some(x.required_size) } else { None };
    let mut at = 0;
    loop {
        let UnbufferedStatus { mut discard, state } = end.step(&mut b[at..]);
        let (mut done, mut wrong) = (false, None);
        match state {
            Ok(ConnectionState::ReadTraffic(mut t)) => {
                while let Some(r) = t.next_record() {
                    match r {
                        Ok(r) => {
                            discard += r.discard;
                            plain.extend_from_slice(r.payload);
                        }
                        Err(e) => wrong = Some(e),
                    }
                }
            }
            Ok(ConnectionState::EncodeTlsData(mut x)) => {
                put(m.wire, 2 << 10, |b| x.encode(b).map_err(encode));
            }
            Ok(ConnectionState::TransmitTlsData(x)) => x.done(),
            Ok(ConnectionState::WriteTraffic(mut t)) => {
                *m.ready = true;
                match say {
                    Say::Text(s) if !s.is_empty() => {
                        let room = s.len() + (s.len() / RECORD + 1) * FRAME;
                        put(m.wire, room, |b| t.encrypt(s, b).map_err(encrypt));
                    }
                    Say::Bye => {
                        put(m.wire, 2 * FRAME, |b| t.queue_close_notify(b).map_err(encrypt));
                    }
                    _ => {}
                }
                done = true;
            }
            Ok(ConnectionState::PeerClosed) => *m.over = true,
            // More has to come first. Data before the end of the handshake is never asked for.
            Ok(_) => done = true,
            Err(e) => wrong = Some(e),
        }
        at += discard;
        if let Some(e) = wrong {
            // The other side hears why, if there is a word for it.
            loop {
                match end.step(&mut b[at..]).state {
                    Ok(ConnectionState::EncodeTlsData(mut x)) => {
                        put(m.wire, 2 * FRAME, |b| x.encode(b).map_err(encode));
                    }
                    Ok(ConnectionState::TransmitTlsData(x)) => x.done(),
                    _ => return (at, Err(e)),
                }
            }
        }
        if done {
            return (at, Ok(()));
        }
    }
}
impl Session {
    fn new(end: End) -> Session {
        let (rest, wire, came) = (vec![], vec![], vec![]);
        Session { end, rest, wire, sent: 0, came, began: false, broken: false, ready: false, over: false, timed: false }
    }
    /// For a client that came. None: this server has no certificate.
    pub fn accept() -> Option<Session> {
        let keys = keys()?;
        UnbufferedServerConnection::new(keys.server.clone()).ok().map(|c| Session::new(End::Server(c)))
    }
    /// To another server, which this one talks to first.
    pub fn connect(host: &str) -> Result<Session, String> {
        let keys = keys().ok_or("no certificate is configured")?;
        let host = host.trim_start_matches('[').trim_end_matches(']').to_string();
        // Only its certificate counts, not its name, which clusters and replicas often do not know.
        let name = ServerName::try_from(host).unwrap_or(ServerName::try_from("localhost").unwrap());
        let c = UnbufferedClientConnection::new(keys.client.clone(), name).map_err(|e| e.to_string())?;
        let mut s = Session::new(End::Client(c));
        s.open(&mut [], &mut vec![])?;
        Ok(s)
    }
    /// One step of the conversation: `came` is new from the other side, `say` is for it.
    fn go(&mut self, came: &mut [u8], plain: &mut Vec<u8>, say: Say, to: Option<&mut Vec<u8>>) -> Result<(), String> {
        if self.broken {
            return Err("there was an error before".into());
        }
        // rustls remembers places in the bytes that it is not done with. They have to be there each time, also when
        // there is only something to say.
        let mut rest = std::mem::take(&mut self.rest);
        let alone = rest.is_empty();
        if !alone {
            rest.extend_from_slice(came);
        }
        let b = if alone { &mut *came } else { &mut rest[..] };
        let m = Marks { wire: to.unwrap_or(&mut self.wire), ready: &mut self.ready, over: &mut self.over };
        let (n, r) = match &mut self.end {
            End::Server(c) => walk(c, b, plain, say, m),
            End::Client(c) => walk(c, b, plain, say, m),
        };
        KNOWS_FAST.set(false);
        self.broken = r.is_err();
        if !self.broken && !self.over {
            if alone {
                rest.extend_from_slice(&came[n..]);
            } else {
                rest.drain(..n);
            }
            if rest.capacity() > 4 * rest.len() + 4096 {
                rest.shrink_to_fit();
            }
            self.rest = rest;
        }
        r.map_err(|e| e.to_string())
    }
    /// Takes bytes that came, and adds what the other side said to `plain`. After an error the connection is of no use,
    /// but there may be something to send.
    pub fn open(&mut self, came: &mut [u8], plain: &mut Vec<u8>) -> Result<(), String> {
        if let (false, Some(&b)) = (self.began, came.first()) {
            self.began = true;
            if b != HANDSHAKE {
                // It would not understand an answer.
                return Err("the first bytes are not those of a TLS connection".into());
            }
        }
        self.go(came, plain, Say::Nothing, None)
    }
    /// For those that have a connection of their own: reads what is there, and adds what was said to `plain`. Tells
    /// how many bytes that were: 0 at the end, and after each step of the handshake.
    pub fn recv(&mut self, fd: i32, plain: &mut Vec<u8>) -> std::io::Result<usize> {
        let (mut b, was, greeted) = (std::mem::take(&mut self.came), plain.len(), self.ready);
        b.resize(PIECE / 4, 0);
        let r = loop {
            // SAFETY: the buffer has this size.
            let n = unsafe { libc::recv(fd, b.as_mut_ptr() as *mut _, b.len(), 0) };
            if n < 0 {
                break Err(std::io::Error::last_os_error());
            }
            let r = self.open(&mut b[..n as usize], plain);
            self.over |= n == 0;
            // An answer that belongs to the handshake, or the reason why there is none.
            self.flush(fd);
            match r {
                Err(e) => break Err(std::io::Error::new(std::io::ErrorKind::InvalidData, e)),
                Ok(()) if plain.len() > was || self.over => break Ok(plain.len() - was),
                Ok(()) if !greeted || self.timed => break Ok(0),
                Ok(()) => {}
            }
        };
        self.came = b;
        r
    }
    /// Something is there to send although nobody said anything: a part of the handshake, or the end of what was said.
    pub fn waits_to_write(&self) -> bool {
        self.sent < self.wire.len()
    }
    /// Adds what waited to `wire`, and then `b` in encrypted form.
    pub fn seal(&mut self, b: &[u8], wire: &mut Vec<u8>) {
        if self.waits_to_write() {
            wire.extend_from_slice(&self.wire[self.sent..]);
        }
        (self.wire, self.sent) = (vec![], 0);
        if !b.is_empty() {
            let _ = self.go(&mut [], &mut vec![], Say::Text(b), Some(wire));
        }
    }
    /// Sends what waits. False when the connection takes no more, or is gone: see the error of the system.
    pub fn flush(&mut self, fd: i32) -> bool {
        while self.waits_to_write() {
            let b = &self.wire[self.sent..];
            // SAFETY: the bytes stay where they are during the call.
            let n = unsafe { libc::send(fd, b.as_ptr() as *const _, b.len(), libc::MSG_NOSIGNAL) };
            if n < 0 {
                return false;
            }
            self.sent += n as usize;
        }
        self.wire.clear();
        if self.wire.capacity() > KEPT {
            self.wire = vec![];
        }
        self.sent = 0;
        true
    }
    /// Sends `b`, in the way of `send`: tells how many bytes of it were taken, and gives -1 when the connection takes no
    /// more or is gone. What was taken may still wait here.
    pub fn write(&mut self, fd: i32, b: &[u8]) -> isize {
        if !self.flush(fd) {
            return -1;
        }
        let n = b.len().min(PIECE / 4);
        if n > 0 {
            let _ = self.go(&mut [], &mut vec![], Say::Text(&b[..n]), None);
            let gone = |e: Option<i32>| !matches!(e, Some(libc::EAGAIN | libc::EINTR));
            if !self.flush(fd) && gone(std::io::Error::last_os_error().raw_os_error()) {
                return -1;
            }
        }
        n as isize
    }
    /// Tells the other side that nothing more comes, if it takes that at once.
    pub fn bye(&mut self, fd: i32) {
        if self.ready {
            let _ = self.go(&mut [], &mut vec![], Say::Bye, None);
        }
        self.flush(fd);
    }
    /// The certificate of the other side, which has been checked.
    pub fn peer(&self) -> Option<About> {
        let all = match &self.end {
            End::Server(c) => c.peer_certificates(),
            End::Client(c) => c.peer_certificates(),
        };
        certs::about(all?.first()?)
    }
}
/// A connection for a thread that can wait for it, encrypted or not. It gives up after the time that is set for `to`.
pub struct Stream {
    pub to: TcpStream,
    tls: Option<Box<Session>>,
    /// What came and was not read yet, from byte `at` on.
    plain: Vec<u8>,
    at: usize,
}
impl Stream {
    /// `name`: of the other server, when the connection shall be encrypted.
    pub fn new(to: TcpStream, name: Option<&String>) -> std::io::Result<Stream> {
        let s = Stream { to, tls: None, plain: vec![], at: 0 };
        let Some(name) = name else { return Ok(s) };
        s.greet(Session::connect(name).map_err(std::io::Error::other)?, None)
    }
    /// For who has no settings, only files with the certificates to trust, an own one and its key. Empty names: none.
    pub fn visit(to: TcpStream, host: &str, files: &[String; 3]) -> std::io::Result<Stream> {
        let t = guest(host, files).map_err(std::io::Error::other)?;
        Stream { to, tls: None, plain: vec![], at: 0 }.greet(t, None)
    }
    /// For a client that came. `until`: the handshake has to be done by then.
    pub fn serve(to: TcpStream, secret: bool, until: std::time::Instant) -> std::io::Result<Stream> {
        let s = Stream { to, tls: None, plain: vec![], at: 0 };
        if !secret {
            return Ok(s);
        }
        let mut t = Session::accept().ok_or(std::io::Error::other("no certificate is configured"))?;
        t.timed = true;
        s.greet(t, Some(until))
    }
    fn greet(self, mut t: Session, until: Option<std::time::Instant>) -> std::io::Result<Stream> {
        let (fd, mut s) = (self.to.as_raw_fd(), self);
        while !t.ready || t.waits_to_write() {
            if until.is_some_and(|u| std::time::Instant::now() > u) {
                return Err(std::io::ErrorKind::TimedOut.into());
            }
            if !t.flush(fd) {
                return Err(std::io::Error::last_os_error());
            }
            if !t.ready {
                t.recv(fd, &mut s.plain)?;
            }
            if t.over {
                return Err(std::io::ErrorKind::UnexpectedEof.into());
            }
        }
        s.tls = Some(Box::new(t));
        Ok(s)
    }
}
impl Read for Stream {
    fn read(&mut self, b: &mut [u8]) -> std::io::Result<usize> {
        let Some(t) = &mut self.tls else { return self.to.read(b) };
        if self.at == self.plain.len() {
            self.plain.clear();
            self.at = 0;
            t.recv(self.to.as_raw_fd(), &mut self.plain)?;
            if self.plain.is_empty() && !t.over {
                return Err(std::io::ErrorKind::Interrupted.into());
            }
        }
        let n = b.len().min(self.plain.len() - self.at);
        b[..n].copy_from_slice(&self.plain[self.at..self.at + n]);
        self.at += n;
        Ok(n)
    }
}
impl Write for Stream {
    fn write(&mut self, b: &[u8]) -> std::io::Result<usize> {
        let Some(t) = &mut self.tls else { return self.to.write(b) };
        usize::try_from(t.write(self.to.as_raw_fd(), b)).map_err(|_| std::io::Error::last_os_error())
    }
    fn flush(&mut self) -> std::io::Result<()> {
        let fd = self.to.as_raw_fd();
        match self.tls.as_mut().is_none_or(|t| t.flush(fd)) {
            true => Ok(()),
            false => Err(std::io::Error::last_os_error()),
        }
    }
}

// ---- the settings

/// Certificates and rules that count for new connections.
struct Keys {
    server: Arc<ServerConfig>,
    client: Arc<ClientConfig>,
    cert: Option<About>,
    alt: Option<About>,
    own: Option<About>,
    ca: Option<About>,
    /// What the files held.
    seen: Vec<Vec<u8>>,
}
static KEYS: RwLock<Option<Arc<Keys>>> = RwLock::new(None);
/// When the files were last looked at.
static LOOKED: AtomicU64 = AtomicU64::new(0);

fn keys() -> Option<Arc<Keys>> {
    KEYS.read().unwrap().clone()
}
/// Whether anything here uses TLS.
pub fn wanted(c: &Config) -> bool {
    let on = |port, tls| c.num(port) != 0 && c.on(tls);
    on("http-port", "http-tls")
        || on("memcached-port", "memcached-tls")
        || c.num("tls-port") != 0
        || c.on("tls-replication")
        || c.on("tls-cluster")
}
/// Reads the settings and files. When something is wrong with them the log says what, and all stays as it was.
pub fn configure() -> bool {
    let c = &srv().config;
    if !wanted(c) {
        return true;
    }
    match load(c) {
        Ok(k) => {
            *KEYS.write().unwrap() = Some(Arc::new(k));
            LOOKED.store(clock::mono_ms(), Relaxed);
            true
        }
        Err(e) => {
            log::warn(&e);
            false
        }
    }
}
/// Looks whether the files changed, as often as the settings say.
pub fn look_again() {
    let c = &srv().config;
    let every = c.num("tls-auto-reload-interval") as u64 * 1000;
    if every == 0 || !wanted(c) || clock::mono_ms() < LOOKED.load(Relaxed) + every {
        return;
    }
    LOOKED.store(clock::mono_ms(), Relaxed);
    if keys().is_some_and(|k| k.seen == look(c)) {
        return log::debug("TLS reload skipped: materials unchanged");
    }
    log::note("TLS materials changed, reloading in background");
    if configure() {
        log::note("TLS materials reloaded successfully");
    } else {
        log::warn("Background TLS reload failed");
    }
}
/// Fingerprints of all files that count.
fn look(c: &Config) -> Vec<Vec<u8>> {
    let one = |b: Vec<u8>| ::aws_lc_rs::digest::digest(&::aws_lc_rs::digest::SHA256, &b).as_ref().to_vec();
    let mut all: Vec<Vec<u8>> = ["", "alt-", "client-"]
        .iter()
        .flat_map(|x| [format!("tls-{x}cert-file"), format!("tls-{x}key-file")])
        .chain(["tls-ca-cert-file".into()])
        .map(|n| one(std::fs::read(c.text(&n)).unwrap_or_default()))
        .collect();
    all.extend(files(&c.text("tls-ca-cert-dir")).into_iter().map(|f| one(std::fs::read(f).unwrap_or_default())));
    all
}
fn files(dir: &str) -> Vec<std::path::PathBuf> {
    if dir.is_empty() {
        return vec![];
    }
    let hidden = |p: &Path| p.file_name().is_some_and(|n| n.as_encoded_bytes().starts_with(b"."));
    let list = std::fs::read_dir(dir).into_iter().flatten().flatten().map(|e| e.path());
    let mut l: Vec<_> = list.filter(|p| !hidden(p) && p.is_file()).collect();
    l.sort();
    l
}
fn load(c: &Config) -> Result<Keys, String> {
    let t = |n: &str| c.text(n);
    if t("tls-cert-file").is_empty() {
        return Err("No tls-cert-file configured!".into());
    }
    if t("tls-key-file").is_empty() {
        return Err("No tls-key-file configured!".into());
    }
    match (t("tls-alt-cert-file").is_empty(), t("tls-alt-key-file").is_empty()) {
        (false, true) => return Err("tls-alt-cert-file provided without a key".into()),
        (true, false) => return Err("tls-alt-key-file provided without a certificate".into()),
        _ => {}
    }
    let asks = t("tls-auth-clients");
    let trusts = !t("tls-ca-cert-file").is_empty() || !t("tls-ca-cert-dir").is_empty();
    if (asks != "no" || c.on("tls-cluster") || c.on("tls-replication")) && !trusts {
        return Err(
            "Either tls-ca-cert-file or tls-ca-cert-dir must be specified when tls-cluster, tls-replication or \
                    tls-auth-clients are enabled!"
                .into(),
        );
    }
    let provider = Arc::new(provider(&t("tls-ciphers"), &t("tls-ciphersuites"), &t("tls-groups"))?);
    let versions = versions(&t("tls-protocols"))?;
    let main = pair(&provider, &t("tls-cert-file"), &t("tls-key-file"), &t("tls-key-file-pass"))?;
    let alt = match t("tls-alt-cert-file") {
        f if f.is_empty() => None,
        f => Some(pair(&provider, &f, &t("tls-alt-key-file"), &t("tls-alt-key-file-pass"))?),
    };
    if alt.as_ref().is_some_and(|a| a.key.algorithm() == main.key.algorithm()) {
        return Err("Primary and alternate certificates must use different key algorithms".into());
    }
    let own = match (t("tls-client-cert-file"), t("tls-client-key-file")) {
        (f, k) if !f.is_empty() && !k.is_empty() => Some(pair(&provider, &f, &k, &t("tls-client-key-file-pass"))?),
        _ => None,
    };
    let (roots, ca) = roots(&t("tls-ca-cert-file"), &t("tls-ca-cert-dir"))?;
    let wrong = |e: &dyn std::fmt::Display| format!("Failed to configure TLS: {e}");

    let mut serves = (*provider).clone();
    let fast = put_last(&mut serves.kx_groups);
    let b = ServerConfig::builder_with_provider(Arc::new(serves)).with_protocol_versions(&versions);
    let b = b.map_err(|e| wrong(&e))?;
    let b = if asks == "no" {
        b.with_no_client_auth()
    } else {
        let v = WebPkiClientVerifier::builder_with_provider(roots.clone(), provider.clone());
        let v = if asks == "optional" { v.allow_unauthenticated() } else { v };
        b.with_client_cert_verifier(v.build().map_err(|e| wrong(&e))?)
    };
    let of = |k: &CertifiedKey| k.cert.first().and_then(|c| certs::about(c));
    let (about, about_alt, about_own) = (of(&main), alt.as_deref().and_then(of), own.as_deref().and_then(of));
    let mine = own.clone().unwrap_or(main.clone());
    let all = [Some(main), alt].into_iter().flatten().collect();
    let mut server = b.with_cert_resolver(Arc::new(Choice { all, fast }));
    server.ignore_client_order = c.on("tls-prefer-server-ciphers");
    if c.on("tls-session-caching") {
        server.session_storage = ServerSessionMemoryCache::new((c.num("tls-session-cache-size") as usize).min(1 << 20));
        server.ticketer = aws_lc_rs::Ticketer::new().map_err(|e| wrong(&e))?;
        // A client gets a new one each time it comes back with it. Two are for browsers, which open several at once.
        server.send_tls13_tickets = 1;
    } else {
        server.session_storage = Arc::new(NoServerSessionStorage {});
        server.send_tls13_tickets = 0;
    }
    let b = ClientConfig::builder_with_provider(provider.clone()).with_protocol_versions(&versions);
    let client = b
        .map_err(|e| wrong(&e))?
        .dangerous()
        .with_custom_certificate_verifier(Arc::new(Signed { roots, provider }))
        .with_client_cert_resolver(Arc::new(rustls::sign::SingleCertAndKey::from(mine)));
    Ok(Keys {
        server: Arc::new(server),
        client: Arc::new(client),
        cert: about,
        alt: about_alt,
        own: about_own,
        ca,
        seen: look(c),
    })
}
/// Where systems keep the certificates of those that everybody trusts.
const PUBLIC: [&str; 3] =
    ["/etc/ssl/certs/ca-certificates.crt", "/etc/pki/tls/certs/ca-bundle.crt", "/etc/ssl/cert.pem"];
/// A client without settings. With certificates of the system the name of the server has to fit too, because anybody
/// can get one of those for a name of their own. With others only the signature counts, as between servers.
fn guest(host: &str, [ca, cert, key]: &[String; 3]) -> Result<Session, String> {
    let provider = Arc::new(provider("", "", "")?);
    let b = ClientConfig::builder_with_provider(provider.clone()).with_protocol_versions(&versions("")?);
    let b = b.map_err(|e| e.to_string())?;
    let b = if ca.is_empty() {
        let f = PUBLIC.iter().find(|f| Path::new(f).exists()).ok_or("no certificates to trust, use --cacert FILE")?;
        b.with_root_certificates(roots(f, "")?.0)
    } else {
        let roots = roots(ca, "")?.0;
        b.dangerous().with_custom_certificate_verifier(Arc::new(Signed { roots, provider: provider.clone() }))
    };
    let config = match (cert.is_empty(), key.is_empty()) {
        (true, true) => b.with_no_client_auth(),
        (false, false) => {
            let own = pair(&provider, cert, key, "")?;
            b.with_client_cert_resolver(Arc::new(rustls::sign::SingleCertAndKey::from(own)))
        }
        _ => return Err("--cert and --key belong together".into()),
    };
    let name = ServerName::try_from(host.to_string()).map_err(|e| e.to_string())?;
    let c = UnbufferedClientConnection::new(Arc::new(config), name).map_err(|e| e.to_string())?;
    let mut s = Session::new(End::Client(c));
    s.open(&mut [], &mut vec![])?;
    Ok(s)
}
fn versions(names: &str) -> Result<Vec<&'static SupportedProtocolVersion>, String> {
    let mut all: Vec<&SupportedProtocolVersion> = vec![];
    for n in names.split_whitespace() {
        match n.to_ascii_lowercase().as_str() {
            "tlsv1.3" => all.push(&rustls::version::TLS13),
            "tlsv1.2" => all.push(&rustls::version::TLS12),
            "tlsv1" | "tlsv1.1" => log::warn(&format!("{n} is not safe and is not offered.")),
            _ => {
                return Err("Invalid tls-protocols specified. Use a combination of 'TLSv1', 'TLSv1.1', 'TLSv1.2' and \
                             'TLSv1.3'."
                    .into());
            }
        }
    }
    match (all.is_empty(), names.trim().is_empty()) {
        (true, true) => Ok(rustls::ALL_VERSIONS.to_vec()),
        (true, false) => Err("None of the versions in tls-protocols is offered. Use TLSv1.2 or TLSv1.3.".into()),
        _ => Ok(all),
    }
}
/// The name that OpenSSL has for a cipher suite, which is what people write into their settings.
fn name_of(s: &SupportedCipherSuite) -> &'static str {
    use rustls::CipherSuite::*;
    match s.suite() {
        TLS13_AES_256_GCM_SHA384 => "TLS_AES_256_GCM_SHA384",
        TLS13_AES_128_GCM_SHA256 => "TLS_AES_128_GCM_SHA256",
        TLS13_CHACHA20_POLY1305_SHA256 => "TLS_CHACHA20_POLY1305_SHA256",
        TLS_ECDHE_ECDSA_WITH_AES_256_GCM_SHA384 => "ECDHE-ECDSA-AES256-GCM-SHA384",
        TLS_ECDHE_ECDSA_WITH_AES_128_GCM_SHA256 => "ECDHE-ECDSA-AES128-GCM-SHA256",
        TLS_ECDHE_ECDSA_WITH_CHACHA20_POLY1305_SHA256 => "ECDHE-ECDSA-CHACHA20-POLY1305",
        TLS_ECDHE_RSA_WITH_AES_256_GCM_SHA384 => "ECDHE-RSA-AES256-GCM-SHA384",
        TLS_ECDHE_RSA_WITH_AES_128_GCM_SHA256 => "ECDHE-RSA-AES128-GCM-SHA256",
        TLS_ECDHE_RSA_WITH_CHACHA20_POLY1305_SHA256 => "ECDHE-RSA-CHACHA20-POLY1305",
        _ => "unknown",
    }
}
/// What is used to encrypt, in the order of the settings. All of it keeps old recordings safe when a key is stolen.
fn provider(old: &str, new: &str, groups: &str) -> Result<CryptoProvider, String> {
    let mut p = aws_lc_rs::default_provider();
    let (mut suites, all) = (vec![], std::mem::take(&mut p.cipher_suites));
    for (list, tls13, what) in [(new, true, "ciphersuites"), (old, false, "ciphers")] {
        let offered: Vec<_> = all.iter().filter(|s| s.tls13().is_some() == tls13).copied().collect();
        let mut some: Vec<SupportedCipherSuite> = vec![];
        for w in list.split([':', ',', ' ']).filter(|w| !w.is_empty()) {
            let group =
                matches!(w.to_ascii_uppercase().as_str(), "DEFAULT" | "ALL" | "HIGH" | "ECDHE" | "EECDH" | "SECURE");
            if let Some(w) = w.strip_prefix(['!', '-']) {
                some.retain(|s| !name_of(s).contains(w));
            } else if group {
                some.extend(offered.iter().filter(|s| !some.contains(s)).copied().collect::<Vec<_>>());
            } else if let Some(s) = offered.iter().find(|s| name_of(s) == w)
                && !some.contains(s)
            {
                some.push(*s);
            }
        }
        if !list.trim().is_empty() && some.is_empty() {
            let all: Vec<&str> = offered.iter().map(name_of).collect();
            return Err(format!("Failed to configure {what}: {list}. This server offers only: {}", all.join(" ")));
        }
        suites.extend(if some.is_empty() { offered } else { some });
    }
    p.cipher_suites = suites;
    use aws_lc_rs::kx_group::*;
    // Those that stand up to a quantum computer come first. Of the others X25519, see `Last`.
    p.kx_groups =
        vec![X25519MLKEM768, SECP256R1MLKEM768, SECP384R1MLKEM1024, X25519, SECP256R1, SECP384R1, MLKEM768, MLKEM1024];
    if !groups.trim().is_empty() {
        let mut some: Vec<&'static dyn SupportedKxGroup> = vec![];
        for w in groups.split([':', ',', ' ']).filter(|w| !w.is_empty()) {
            // A question mark says that it is fine when a group is not known.
            let (w, may) = w.strip_prefix('?').map_or((w, false), |w| (w, true));
            some.push(match w.to_ascii_lowercase().as_str() {
                "x25519mlkem768" => X25519MLKEM768,
                "secp256r1mlkem768" => SECP256R1MLKEM768,
                "secp384r1mlkem1024" => SECP384R1MLKEM1024,
                "mlkem768" => MLKEM768,
                "mlkem1024" => MLKEM1024,
                "x25519" => X25519,
                "p-256" | "prime256v1" | "secp256r1" => SECP256R1,
                "p-384" | "secp384r1" => SECP384R1,
                _ if may => continue,
                _ => return Err(format!("Failed to configure TLS groups: {groups}")),
            });
        }
        if some.is_empty() {
            return Err(format!("Failed to configure TLS groups: {groups}"));
        }
        p.kx_groups = some;
    }
    Ok(p)
}
thread_local! {
    /// The client whose first message is looked at right now knows a group that comes before P-384 in our list.
    static KNOWS_FAST: Cell<bool> = const { Cell::new(false) };
}
/// P-384 for those who know nothing before it. rustls takes it before X25519. But nearly every client has sent its part
/// of X25519 with the first message, so it would have to begin again, and with a group that is much slower.
#[derive(Debug)]
struct Last;
impl SupportedKxGroup for Last {
    fn start(&self) -> Result<Box<dyn ActiveKeyExchange>, Error> {
        aws_lc_rs::kx_group::SECP384R1.start()
    }
    fn start_and_complete(&self, other: &[u8]) -> Result<CompletedKeyExchange, Error> {
        aws_lc_rs::kx_group::SECP384R1.start_and_complete(other)
    }
    fn name(&self) -> NamedGroup {
        NamedGroup::secp384r1
    }
    fn usable_for_version(&self, _: ProtocolVersion) -> bool {
        !KNOWS_FAST.get()
    }
}
/// Puts `Last` in the place of P-384 when a faster one comes before it, and tells which ones do.
fn put_last(l: &mut [&'static dyn SupportedKxGroup]) -> Vec<NamedGroup> {
    let Some(at) = l.iter().position(|g| g.name() == NamedGroup::secp384r1) else { return vec![] };
    let fast = [NamedGroup::X25519, NamedGroup::secp256r1];
    let before: Vec<_> = l[..at].iter().map(|g| g.name()).filter(|g| fast.contains(g)).collect();
    if !before.is_empty() {
        l[at] = &Last;
    }
    before
}
/// A certificate, those between it and the root, and its key.
fn pair(p: &CryptoProvider, cert: &str, key: &str, pass: &str) -> Result<Arc<CertifiedKey>, String> {
    let read = |f: &str, what: &str| {
        std::fs::read(f).map(|b| certs::parts(&b)).map_err(|e| format!("Failed to load {what}: {f}: {}", text::os(&e)))
    };
    let chain: Vec<CertificateDer<'static>> = read(cert, "certificate")?
        .into_iter()
        .filter(|x| x.name.ends_with("CERTIFICATE"))
        .map(|x| x.b.into())
        .collect();
    if chain.is_empty() {
        return Err(format!("Failed to load certificate: {cert}: there is none in it"));
    }
    let wrong = |e: &str| format!("Failed to load private key: {key}: {e}");
    let found = read(key, "private key")?.into_iter().filter(|p| p.name.ends_with("PRIVATE KEY")).find_map(|p| {
        let b = match (p.name.as_str(), &p.closed) {
            ("ENCRYPTED PRIVATE KEY", _) => certs::open_key(&p.b, pass),
            (_, Some(how)) => certs::open_old_key(&p.b, how, pass),
            _ => Some(p.b),
        };
        let Some(b) = b else { return Some(Err(wrong("the password does not open it"))) };
        Some(Ok(match p.name.as_str() {
            "PRIVATE KEY" | "ENCRYPTED PRIVATE KEY" => PrivateKeyDer::from(PrivatePkcs8KeyDer::from(b)),
            "RSA PRIVATE KEY" => PrivatePkcs1KeyDer::from(b).into(),
            "EC PRIVATE KEY" => PrivateSec1KeyDer::from(b).into(),
            _ => return None,
        }))
    });
    let found = found.ok_or_else(|| wrong("there is none in it"))??;
    let signs = p.key_provider.load_private_key(found).map_err(|e| wrong(&e.to_string()))?;
    let k = CertifiedKey::new(chain, signs);
    k.keys_match().map_err(|e| match e {
        Error::InconsistentKeys(_) => wrong("it does not belong to the certificate"),
        e => format!("Failed to load certificate: {cert}: {e}"),
    })?;
    Ok(Arc::new(k))
}
/// Those whose signature counts, and the one of them that ends first.
fn roots(file: &str, dir: &str) -> Result<(Arc<RootCertStore>, Option<About>), String> {
    let mut all = files(dir);
    if !file.is_empty() {
        all.insert(0, file.into());
    }
    let (mut store, mut first) = (RootCertStore::empty(), None::<About>);
    for f in &all {
        let b = std::fs::read(f).map_err(|e| {
            format!("Failed to configure CA certificate(s) file/directory: {}: {}", f.display(), text::os(&e))
        })?;
        for p in certs::parts(&b).into_iter().filter(|x| x.name.ends_with("CERTIFICATE")) {
            let about = certs::about(&p.b);
            if store.add(p.b.into()).is_ok()
                && about.as_ref().is_some_and(|a| first.as_ref().is_none_or(|f| a.until < f.until))
            {
                first = about;
            }
        }
    }
    if !all.is_empty() && store.is_empty() {
        return Err("Failed to configure CA certificate(s) file/directory: there is none in it".into());
    }
    Ok((Arc::new(store), first))
}
/// Offers the first certificate that the client can check. rustls asks for it before it chooses a group, so this also
/// notes for `Last` what the client knows.
#[derive(Debug)]
struct Choice {
    all: Vec<Arc<CertifiedKey>>,
    fast: Vec<NamedGroup>,
}
impl ResolvesServerCert for Choice {
    fn resolve(&self, h: ClientHello<'_>) -> Option<Arc<CertifiedKey>> {
        KNOWS_FAST.set(h.named_groups().is_some_and(|l| l.iter().any(|g| self.fast.contains(g))));
        let fits = |k: &&Arc<CertifiedKey>| k.key.choose_scheme(h.signature_schemes()).is_some();
        self.all.iter().find(fits).or(self.all.first()).cloned()
    }
}
/// Trusts another server when one of ours signed its certificate, whatever its name is. Redis and Valkey do the same:
/// a server is known by its address here, and that is often not in the certificate.
#[derive(Debug)]
struct Signed {
    roots: Arc<RootCertStore>,
    provider: Arc<CryptoProvider>,
}
impl ServerCertVerifier for Signed {
    fn verify_server_cert(
        &self,
        cert: &CertificateDer<'_>,
        between: &[CertificateDer<'_>],
        _: &ServerName<'_>,
        _: &[u8],
        now: UnixTime,
    ) -> Result<ServerCertVerified, Error> {
        let (cert, all) = (ParsedCertificate::try_from(cert)?, self.provider.signature_verification_algorithms.all);
        verify_server_cert_signed_by_trust_anchor(&cert, &self.roots, between, now, all)?;
        Ok(ServerCertVerified::assertion())
    }
    fn verify_tls12_signature(
        &self,
        b: &[u8],
        cert: &CertificateDer<'_>,
        s: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, Error> {
        verify_tls12_signature(b, cert, s, &self.provider.signature_verification_algorithms)
    }
    fn verify_tls13_signature(
        &self,
        b: &[u8],
        cert: &CertificateDer<'_>,
        s: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, Error> {
        verify_tls13_signature(b, cert, s, &self.provider.signature_verification_algorithms)
    }
    fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
        self.provider.signature_verification_algorithms.supported_schemes()
    }
}

/// What INFO says: for the certificate of the server, the second one, that for links, and of those who sign, the number
/// and for how many seconds it still holds.
pub fn facts() -> [(&'static str, String, i64); 4] {
    let k = keys().filter(|_| wanted(&srv().config));
    let k = k.as_deref();
    let now = clock::now_ms() as i64 / 1000;
    let of =
        |a: Option<&About>| (a.map_or("none".into(), |a| a.serial.clone()), a.map_or(0, |a| (a.until - now).max(0)));
    [
        ("server_cert", k.and_then(|k| k.cert.as_ref())),
        ("server_alt_cert", k.and_then(|k| k.alt.as_ref())),
        ("client_cert", k.and_then(|k| k.own.as_ref())),
        ("ca_cert", k.and_then(|k| k.ca.as_ref())),
    ]
    .map(|(n, a)| {
        let (serial, secs) = of(a);
        (n, serial, secs)
    })
}
