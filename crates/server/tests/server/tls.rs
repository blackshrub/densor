//! Encrypted connections. Each test makes its own certificates.
use super::*;
use rcgen::{BasicConstraints, CertificateParams, CertifiedIssuer, DnType, IsCa, KeyPair, date_time_ymd};
use rcgen::{PKCS_ECDSA_P256_SHA256, PKCS_ML_DSA_44, PKCS_ML_DSA_65, PKCS_ML_DSA_87, SignatureAlgorithm};
use rustls::crypto::{SupportedKxGroup, aws_lc_rs::kx_group};
use rustls::pki_types::{CertificateDer, PrivatePkcs8KeyDer, ServerName};
use rustls::version::{TLS12, TLS13};
use rustls::{
    ClientConfig, ClientConnection, HandshakeKind, NamedGroup, ProtocolVersion, RootCertStore, StreamOwned,
    SupportedProtocolVersion,
};
use std::net::TcpStream;
use std::sync::Arc;

/// Somebody who signs certificates. All have the same name, but not the same key.
pub(super) struct Signer(CertifiedIssuer<'static, KeyPair>, &'static SignatureAlgorithm);
pub(super) struct Pair {
    cert: CertificateDer<'static>,
    key: Vec<u8>,
    /// Both as they stand in files.
    files: [String; 2],
}
impl Signer {
    pub(super) fn new() -> Signer {
        Signer::with(&PKCS_ECDSA_P256_SHA256)
    }
    /// Its own key is of this kind, and the keys it signs as well.
    fn with(kind: &'static SignatureAlgorithm) -> Signer {
        let mut p = CertificateParams::default();
        p.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
        p.distinguished_name.push(DnType::CommonName, "signer");
        Signer(CertifiedIssuer::self_signed(p, KeyPair::generate_for(kind).unwrap()).unwrap(), kind)
    }
    /// The settings of a server that has a certificate of this signer, with files in a folder of this name.
    pub(super) fn settings(&self, name: &str) -> Vec<String> {
        let dir = std::env::temp_dir().join(format!("densor-test-{}-{name}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let p = self.signs("server", 2099);
        let all = [("ca-cert", self.0.pem()), ("cert", p.files[0].clone()), ("key", p.files[1].clone())];
        let one = |(what, text): (&str, String)| {
            let file = dir.join(what);
            std::fs::write(&file, text).unwrap();
            [format!("--tls-{what}-file"), file.display().to_string()]
        };
        all.into_iter().flat_map(one).collect()
    }
    /// A certificate that ends with this year.
    pub(super) fn signs(&self, name: &str, year: i32) -> Pair {
        let mut p = CertificateParams::new(vec!["localhost".to_string()]).unwrap();
        p.distinguished_name.push(DnType::CommonName, name);
        p.not_after = date_time_ymd(year, 12, 31);
        let key = KeyPair::generate_for(self.1).unwrap();
        let cert = p.signed_by(&key, &self.0).unwrap();
        Pair { files: [cert.pem(), key.serialize_pem()], cert: cert.der().clone(), key: key.serialize_der() }
    }
}
impl Server {
    /// One whose port understands TLS only, with a certificate of this signer.
    pub(super) fn encrypted(ca: &Signer) -> Server {
        Server::encrypted_with(ca, &[])
    }
    fn encrypted_with(ca: &Signer, args: &[&str]) -> Server {
        let s = Server::start(args);
        s.takes(&ca.signs("server", 2099));
        std::fs::write(s.dir.join("ca.crt"), ca.0.pem()).unwrap();
        let files = ["tls-cert-file", "server.crt", "tls-key-file", "server.key", "tls-ca-cert-file", "ca.crt"];
        s.set(&files);
        s.set(&["port", "0", "tls-port", &s.port.to_string()]);
        s
    }
    fn takes(&self, p: &Pair) {
        std::fs::write(self.dir.join("server.crt"), &p.files[0]).unwrap();
        std::fs::write(self.dir.join("server.key"), &p.files[1]).unwrap();
    }
    fn set(&self, words: &[&str]) {
        assert_eq!(self.client().ask(&[&["config", "set"], words].concat()), "OK", "{words:?}");
    }
    /// A connection that is encrypted, of a client that trusts this signer and shows this certificate.
    pub(super) fn secret(&self, v: &'static SupportedProtocolVersion, ca: &Signer, mine: Option<&Pair>) -> Secret {
        let mut groups = rustls::crypto::aws_lc_rs::default_provider().kx_groups;
        groups.push(kx_group::MLKEM1024);
        self.secret_with(v, ca, mine, groups)
    }
    fn secret_with(
        &self,
        v: &'static SupportedProtocolVersion,
        ca: &Signer,
        mine: Option<&Pair>,
        groups: Vec<&'static dyn SupportedKxGroup>,
    ) -> Secret {
        let mut roots = RootCertStore::empty();
        roots.add(ca.0.der().clone()).unwrap();
        let mut all = rustls::crypto::aws_lc_rs::default_provider();
        all.kx_groups = groups;
        // An old client does not name what came after it.
        all.cipher_suites.retain(|x| x.tls13().is_some() == (v.version == ProtocolVersion::TLSv1_3));
        let c = ClientConfig::builder_with_provider(Arc::new(all)).with_protocol_versions(&[v]).unwrap();
        let c = c.with_root_certificates(roots);
        let c = match mine {
            None => c.with_no_client_auth(),
            Some(p) => {
                let key = PrivatePkcs8KeyDer::from(p.key.clone()).into();
                c.with_client_auth_cert(vec![p.cert.clone()], key).unwrap()
            }
        };
        let c = ClientConnection::new(Arc::new(c), ServerName::try_from("localhost").unwrap()).unwrap();
        let to = TcpStream::connect(("127.0.0.1", self.port)).unwrap();
        to.set_read_timeout(Some(Duration::from_secs(10))).unwrap();
        Client(BufReader::new(StreamOwned::new(c, to)))
    }
}
type Secret = Client<StreamOwned<ClientConnection, TcpStream>>;
impl Secret {
    fn shown(&self) -> CertificateDer<'static> {
        self.0.get_ref().conn.peer_certificates().unwrap()[0].clone()
    }
}

#[test]
fn an_encrypted_connection_carries_everything() {
    let ca = Signer::new();
    let (s, me) = (Server::encrypted(&ca), ca.signs("me", 2099));
    for v in [&TLS12, &TLS13] {
        let mut c = s.secret(v, &ca, Some(&me));
        for n in [0, 1, 100, 16_383, 16_384, 16_385, 1 << 20, 5 << 20] {
            let b: String = (0..n).map(|i| char::from(b'a' + (i / 7 % 26) as u8)).collect();
            assert_eq!(c.ask(&["set", "k", &b]), "OK");
            assert!(c.ask(&["get", "k"]) == b, "{n} bytes came back changed");
        }
        // With this group, who records the connection cannot read it later with a quantum computer either.
        let group = c.0.get_ref().conn.negotiated_key_exchange_group().unwrap().name();
        assert_eq!(group == NamedGroup::X25519MLKEM768, v.version == ProtocolVersion::TLSv1_3, "{group:?}");
        // Many requests whose replies nobody reads yet. Other clients are served meanwhile.
        c.ask(&["set", "k", &"v".repeat(1000)]);
        for _ in 0..3000 {
            assert!(c.send(&["get", "k"]));
        }
        let mut news = s.secret(v, &ca, Some(&me));
        assert_eq!(news.ask(&["subscribe", "ch"]), "subscribe ch 1");
        for i in 0..100 {
            s.client().ask(&["publish", "ch", &"n".repeat(300 * i)]);
        }
        for i in 0..100 {
            assert_eq!(news.answer().unwrap(), format!("message ch {}", "n".repeat(300 * i)));
        }
        for _ in 0..3000 {
            assert_eq!(c.answer().unwrap().len(), 1000);
        }
        // The end is announced: an end without this would be an error here.
        assert_eq!(c.ask(&["quit"]), "OK");
        assert_eq!(c.0.read(&mut [0; 9]).unwrap(), 0);
    }
    // Who does not speak TLS gets no answer.
    let mut c = TcpStream::connect(("127.0.0.1", s.port)).unwrap();
    c.write_all(b"PING\r\n").unwrap();
    assert!(!matches!(c.read(&mut [0; 9]), Ok(1..)));
    until("all are gone", || s.info("connected_clients") == "1");
}

/// A client that knows none of the newer groups sends its part of X25519 with the first message. That is enough: it
/// need not begin again, and gets one ticket for the next time. One that knows only slow groups is served as well.
#[test]
fn an_older_client_is_served_at_once() {
    use kx_group::*;
    let ca = Signer::new();
    let (s, me) = (Server::encrypted(&ca), ca.signs("me", 2099));
    let come = |v, l: Vec<&'static dyn SupportedKxGroup>| {
        let mut c = s.secret_with(v, &ca, Some(&me), l);
        assert_eq!(c.ask(&["ping"]), "PONG");
        let conn = &c.0.get_ref().conn;
        let group = conn.negotiated_key_exchange_group().unwrap().name();
        (group, conn.handshake_kind().unwrap() == HandshakeKind::Full, conn.tls13_tickets_received())
    };
    assert_eq!(come(&TLS13, vec![X25519, SECP256R1, SECP384R1]), (NamedGroup::X25519, true, 1));
    assert_eq!(come(&TLS13, vec![SECP256R1, SECP384R1]), (NamedGroup::secp256r1, true, 1));
    assert_eq!(come(&TLS13, vec![SECP384R1]), (NamedGroup::secp384r1, true, 1));
    assert_eq!(come(&TLS13, vec![X25519, X25519MLKEM768]).0, NamedGroup::X25519MLKEM768);
    assert_eq!(come(&TLS12, vec![X25519, SECP256R1, SECP384R1]).0, NamedGroup::X25519);
    assert_eq!(come(&TLS12, vec![SECP384R1]).0, NamedGroup::secp384r1);
    // Whoever wants the slow one first says so.
    s.client().ask(&["config", "set", "tls-groups", "secp384r1:x25519"]);
    assert_eq!(come(&TLS13, vec![X25519, SECP384R1]), (NamedGroup::secp384r1, false, 1));
    s.client().ask(&["config", "set", "tls-groups", "x25519:secp384r1"]);
    assert_eq!(come(&TLS13, vec![X25519, SECP384R1]), (NamedGroup::X25519, true, 1));
}

#[test]
fn a_certificate_decides_who_comes_in() {
    let (ca, other) = (Signer::new(), Signer::new());
    let s = Server::encrypted(&ca);
    let (me, stranger, ended) = (ca.signs("me", 2099), other.signs("me", 2099), ca.signs("me", 2020));
    for v in [&TLS12, &TLS13] {
        let comes = |p| s.secret(v, &ca, p).try_ask(&["acl", "whoami"]);
        let yes = || Some("default".to_string());
        s.set(&["tls-auth-clients", "yes"]);
        assert_eq!((comes(Some(&me)), comes(None)), (yes(), None));
        assert_eq!((comes(Some(&stranger)), comes(Some(&ended))), (None, None));
        s.set(&["tls-auth-clients", "optional"]);
        assert_eq!((comes(Some(&me)), comes(None)), (yes(), yes()));
        assert_eq!((comes(Some(&stranger)), comes(Some(&ended))), (None, None));
        s.set(&["tls-auth-clients", "no"]);
        assert_eq!((comes(Some(&me)), comes(None), comes(Some(&stranger))), (yes(), yes(), yes()));
        // The name in the certificate is that of the user.
        s.set(&["tls-auth-clients", "optional", "tls-auth-clients-user", "CN"]);
        assert_eq!((comes(Some(&me)), comes(None)), (yes(), yes()));
        assert_eq!(s.client().ask(&["acl", "setuser", "me", "on", "+acl"]), "OK");
        assert_eq!((comes(Some(&me)), comes(None)), (Some("me".into()), yes()));
        assert_eq!(comes(Some(&stranger)), None);
        assert_eq!(s.client().ask(&["acl", "setuser", "me", "off"]), "OK");
        assert_eq!(comes(Some(&me)), yes());
        assert_eq!(s.client().ask(&["acl", "deluser", "me"]), "1");
        s.set(&["tls-auth-clients-user", "off"]);
    }
}

/// Neither the keys of a connection nor the certificates on both sides can be broken with a quantum computer. Whoever
/// does not know such certificates yet gets the other one of the server.
#[test]
fn certificates_that_outlast_quantum_computers() {
    for kind in [&PKCS_ML_DSA_44, &PKCS_ML_DSA_65, &PKCS_ML_DSA_87] {
        let ca = Signer::with(kind);
        let (s, me) = (Server::encrypted(&ca), ca.signs("me", 2099));
        let mut c = s.secret(&TLS13, &ca, Some(&me));
        assert_eq!(c.ask(&["ping"]), "PONG");
        let group = c.0.get_ref().conn.negotiated_key_exchange_group().unwrap().name();
        assert_eq!(group, NamedGroup::X25519MLKEM768);
        assert!(s.secret(&TLS13, &ca, Some(&Signer::with(kind).signs("me", 2099))).try_ask(&["ping"]).is_none());
        s.set(&["tls-groups", "mlkem1024"]);
        let mut c = s.secret(&TLS13, &ca, Some(&me));
        assert_eq!(c.ask(&["ping"]), "PONG");
        assert_eq!(c.0.get_ref().conn.negotiated_key_exchange_group().unwrap().name(), NamedGroup::MLKEM1024);
        s.set(&["tls-groups", ""]);

        let old = Signer::new();
        let (cert, known) = (old.signs("server", 2099), old.signs("me", 2099));
        std::fs::write(s.dir.join("old.crt"), &cert.files[0]).unwrap();
        std::fs::write(s.dir.join("old.key"), &cert.files[1]).unwrap();
        std::fs::write(s.dir.join("both.crt"), ca.0.pem() + &old.0.pem()).unwrap();
        s.set(&["tls-ca-cert-file", "both.crt", "tls-alt-cert-file", "old.crt", "tls-alt-key-file", "old.key"]);
        assert_eq!(s.secret(&TLS12, &old, Some(&known)).ask(&["ping"]), "PONG");
        assert_eq!(s.secret(&TLS13, &ca, Some(&me)).ask(&["ping"]), "PONG");

        let r = Server::encrypted(&ca);
        [&s, &r].iter().for_each(|s| s.set(&["tls-replication", "yes"]));
        assert_eq!(s.client().ask(&["set", "k", "v"]), "OK");
        assert_eq!(r.client().ask(&["replicaof", "127.0.0.1", &s.port.to_string()]), "OK");
        until("the replica is there", || r.info("master_link_status") == "up");
        assert_eq!(r.client().ask(&["get", "k"]), "v");
    }
}

#[test]
fn new_certificates_need_no_restart() {
    let ca = Signer::new();
    let (s, me) = (Server::encrypted(&ca), ca.signs("me", 2099));
    s.set(&["tls-auto-reload-interval", "1"]);
    let comes = || {
        let mut c = s.secret(&TLS13, &ca, Some(&me));
        assert_eq!(c.ask(&["ping"]), "PONG");
        c
    };
    let mut old = comes();
    s.takes(&ca.signs("server", 2099));
    until("the new certificate is shown", || comes().shown() != old.shown());
    assert_eq!(old.ask(&["ping"]), "PONG");
    // What cannot be used changes nothing.
    let now = comes().shown();
    std::fs::write(s.dir.join("server.key"), "nonsense").unwrap();
    let log = || std::fs::read_to_string(s.dir.join("log")).unwrap();
    until("the server has looked", || log().contains("Background TLS reload failed"));
    let r = s.client().ask(&["config", "set", "tls-cert-file", "none.crt"]);
    assert!(r.contains("Unable to update TLS configuration"), "{r}");
    assert_eq!(s.client().ask(&["config", "get", "tls-cert-file"]), "tls-cert-file server.crt");
    assert!(comes().shown() == now);
}

/// The servers talk over their plain ports. Clients that come encrypted hear of the other ones all the same.
#[test]
fn a_cluster_tells_both_ports() {
    let (ca, on) = (Signer::new(), ["--cluster-enabled", "yes", "--repl-diskless-sync-delay", "0"]);
    let me = ca.signs("me", 2099);
    let [on_a, on_b] = crate::http::free_ports();
    let a = Server::encrypted_with(&ca, &on);
    a.set(&["port", &on_a]);
    let b = Server::encrypted_with(&ca, &[&on[..], &["--replicaof", "127.0.0.1", &on_a]].concat());
    until("the replica is there", || b.info("master_link_status") == "up");
    // It came to the primary without this port.
    b.set(&["port", &on_b]);
    let plain = |port: &str| Client(BufReader::new(TcpStream::connect(format!("127.0.0.1:{port}")).unwrap()));
    let (mut to_a, mut to_b) = (a.secret(&TLS13, &ca, Some(&me)), b.secret(&TLS13, &ca, Some(&me)));
    assert_eq!(to_b.ask(&["get", "foo"]), format!("MOVED 12182 127.0.0.1:{}", a.port));
    assert_eq!(plain(&on_b).ask(&["get", "foo"]), format!("MOVED 12182 127.0.0.1:{on_a}"));
    let (secret, open) = (format!(" 127.0.0.1 {} ", b.port), format!(" 127.0.0.1 {on_b} "));
    until("the primary knows both", || {
        to_a.ask(&["cluster", "slots"]).contains(&secret) && plain(&on_a).ask(&["cluster", "slots"]).contains(&open)
    });
}
#[test]
fn servers_talk_encrypted() {
    let (ca, other) = (Signer::new(), Signer::new());
    let (a, b) = (Server::encrypted(&ca), Server::encrypted(&ca));
    let (mut on_a, mut on_b, port) = (a.client(), b.client(), a.port.to_string());
    for s in [&a, &b] {
        s.set(&["tls-replication", "yes", "tls-cluster", "yes"]);
    }
    let many = "for i = 1, 20000 do redis.call('set', KEYS[1] .. i, string.rep(i, 50)) end";
    on_a.ask(&["eval", many, "1", "k"]);
    // It does not take data from a server that it cannot check.
    std::fs::write(b.dir.join("other.crt"), other.0.pem()).unwrap();
    b.set(&["tls-ca-cert-file", "other.crt"]);
    assert_eq!(on_b.ask(&["replicaof", "127.0.0.1", &port]), "OK");
    let log = || std::fs::read_to_string(b.dir.join("log")).unwrap();
    until("it was refused", || log().to_lowercase().contains("certificate"));
    assert_eq!((on_b.ask(&["dbsize"]), b.info("master_link_status")), ("0".into(), "down".into()));
    b.set(&["tls-ca-cert-file", "ca.crt"]);
    until("the replica is there", || b.info("master_link_status") == "up");
    under_load(&a, || {
        for _ in 0..3 {
            on_a.ask(&["eval", many, "1", "more"]);
            on_a.ask(&["client", "kill", "type", "replica"]);
            until("it is back", || a.info("connected_slaves") == "1" && b.info("master_link_status") == "up");
        }
    });
    same(&a, &b);
    assert_eq!(on_b.ask(&["replicaof", "no", "one"]), "OK");
    on_b.ask(&["flushall"]);
    let to = b.port.to_string();
    assert_eq!(on_a.ask(&["migrate", "127.0.0.1", &to, "", "0", "9000", "keys", "k1", "k2", "k20000"]), "OK");
    assert_eq!(on_b.ask(&["mget", "k1", "k2", "k20000"]), ["1", "2", "20000"].map(|x| x.repeat(50)).join(" "));
    assert_eq!(on_a.ask(&["exists", "k1", "k2", "k20000"]), "0");
}
#[test]
fn the_data_of_another_server_comes_encrypted() {
    let [old, new] = &crate::http::free_ports::<2>();
    let ca = Signer::new();
    let s = Server::encrypted(&ca);
    s.set(&["memcached-tls", "yes", "memcached-port", old]);
    let mut c = s.client();
    c.ask(&["eval", "for i = 1, 20000 do redis.call('set', 'k' .. i, string.rep(i, 50)) end", "0"]);
    let digest = c.ask(&["debug", "digest"]);
    s.set(&["requirepass", "secret"]);
    for from in [format!("127.0.0.1:{}", s.port), format!("memcached://127.0.0.1:{old}")] {
        let [cert, key, all] = ["server.crt", "server.key", "ca.crt"].map(|f| s.dir.join(f).display().to_string());
        let files = ["--tls-cert-file", &cert, "--tls-key-file", &key, "--tls-ca-cert-file", &all];
        let place = ["--tls-replication", "yes", "--memcached-port", new, "--takeover", &from];
        let login = ["--primaryuser", "default", "--primaryauth", "secret"];
        let n = Server::start(&[&files[..], &place, &login].concat());
        until("all data is there", || n.info("takeover_state") == "done");
        assert_eq!(n.client().ask(&["debug", "digest"]), digest, "{from}");
    }
}
