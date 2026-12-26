//! The server.
mod acl;
mod client;
mod clock;
mod cluster;
mod cmd;
mod command;
mod config;
mod exec;
mod feed;
mod gate;
mod interest;
mod json;
mod log;
mod memory;
mod net;
mod notify;
mod repl;
mod resp;
mod save;
mod script;
mod server;
mod text;
mod tls;
mod tracking;

#[global_allocator]
static MEMORY: tikv_jemallocator::Jemalloc = tikv_jemallocator::Jemalloc;
/// Large pages for the allocator halve the time of a read with many keys.
#[allow(non_upper_case_globals)]
#[unsafe(export_name = "_rjem_malloc_conf")]
pub static malloc_conf: &[u8] = b"thp:always,metadata_thp:always\0";

fn main() {
    let c = config::Config::default();
    let args: Vec<String> = std::env::args().skip(1).collect();
    if let Err(e) = read_args(&c, &args) {
        eprintln!("\n*** FATAL CONFIG FILE ERROR ***\n{e}");
        std::process::exit(1);
    }
    run(c)
}
fn read_args(c: &config::Config, args: &[String]) -> Result<(), String> {
    let mut rest = args;
    if let Some(f) = args.first().filter(|a| !a.starts_with("--")) {
        let t = std::fs::read_to_string(f).map_err(|e| format!("{f}: {e}"))?;
        *c.file.write().unwrap() = std::fs::canonicalize(f).ok().map(|p| p.to_string_lossy().into_owned());
        for (n, l) in t.lines().enumerate() {
            let l = l.trim();
            if l.is_empty() || l.starts_with('#') {
                continue;
            }
            let w = text::words(l.as_bytes()).ok_or(format!("line {}: unbalanced quotes", n + 1))?;
            let w: Vec<String> = w.iter().map(|x| text::lossy(x)).collect();
            c.line(&w).map_err(|e| format!("Reading the configuration file, at line {}\n>>> '{l}'\n{e}", n + 1))?;
        }
        rest = &args[1..];
    }
    let mut i = 0;
    while i < rest.len() {
        let mut w = vec![rest[i].trim_start_matches("--").to_string()];
        i += 1;
        while i < rest.len() && !rest[i].starts_with("--") {
            w.push(rest[i].clone());
            i += 1;
        }
        c.line(&w).map_err(|e| format!("--{}: {e}", w.join(" ")))?;
    }
    Ok(())
}
fn run(c: config::Config) {
    let sv = server::Server::start(c);
    if let Err(e) = log::to_file(&sv.config.text("logfile")) {
        eprintln!("Can't open the log file: {e}");
        std::process::exit(1);
    }
    net::read_output_limits();
    let port = sv.config.num("port") as u16;
    let mut listeners = vec![];
    for a in sv.config.text("bind").split_whitespace() {
        let (a, optional) = a.strip_prefix('-').map_or((a, false), |a| (a, true));
        let ip = match a {
            "*" => "0.0.0.0",
            "::*" => "::",
            a => a,
        };
        let r = ip.parse::<std::net::IpAddr>().map_err(|e| e.to_string());
        match r.and_then(|ip| net::listen((ip, port).into(), 511).map_err(|e| e.to_string())) {
            Ok(fd) => listeners.push(net::Listener { fd, tls: false, unix: false }),
            Err(e) if optional => log::note(&format!("Skipping optional address {a}: {e}")),
            Err(e) => {
                log::warn(&format!("Failed listening on port {port} (tcp), aborting. {e}"));
                std::process::exit(1);
            }
        }
    }
    let path = sv.config.text("unixsocket");
    if !path.is_empty() {
        match net::listen_unix(&path, 0, 511) {
            Ok(fd) => listeners.push(net::Listener { fd, tls: false, unix: true }),
            Err(e) => {
                log::warn(&format!("Failed opening Unix socket: {e}"));
                std::process::exit(1);
            }
        }
    }
    for id in 0..sv.workers {
        std::thread::Builder::new().name(format!("work-{id}")).spawn(move || net::Worker::new(id).run()).unwrap();
    }
    std::thread::Builder::new()
        .name("tidy".into())
        .spawn(move || {
            let mut l = sv.store.local(sv.workers);
            loop {
                if !sv.store.tidy(&mut l, clock::now_ms()) {
                    sv.store.tidy.rest(std::time::Duration::from_millis(50));
                }
            }
        })
        .unwrap();
    log::warn(&format!("Configuration loaded, PID: {}", std::process::id()));
    log::note("Server initialized");
    sv.gate(server::gate::LOADING, false);
    log::note("Ready to accept connections tcp");
    loop {
        let mut p: Vec<_> =
            listeners.iter().map(|l| libc::pollfd { fd: l.fd, events: libc::POLLIN, revents: 0 }).collect();
        // SAFETY: the list lives through the call.
        unsafe { libc::poll(p.as_mut_ptr(), p.len() as u64, 1000) };
        for (p, l) in p.iter().zip(&listeners) {
            if p.revents != 0 {
                net::take_new(l);
            }
        }
    }
}
