//! The server.
mod acl;
mod aof;
mod audit;
mod certs;
mod changes;
mod check;
mod client;
mod clock;
mod cluster;
mod cmd;
mod command;
mod config;
mod crash;
mod crew;
mod cron;
mod digits;
mod entries;
mod evict;
mod exec;
mod failover;
mod feed;
mod files;
mod flow;
mod frames;
mod garnet;
mod gate;
mod group;
mod history;
mod homes;
mod http;
mod idle;
mod interest;
mod json;
mod latency;
mod link;
mod log;
mod machine;
mod manifest;
mod memcached;
mod memcached_binary;
mod memcached_pool;
mod memory;
mod metrics;
mod migrate;
mod mirror;
mod net;
mod notify;
mod pieces;
mod repl;
mod replay;
mod resp;
mod rewrite;
mod ring;
mod save;
mod script;
mod server;
mod takeover;
mod text;
mod tls;
mod tracking;

#[global_allocator]
static MEMORY: tikv_jemallocator::Jemalloc = tikv_jemallocator::Jemalloc;
/// No large pages here: where memory is in many pieces, the system stops the thread that asks for one until it has moved
/// others out of the way. That took a second at each start.
#[allow(non_upper_case_globals)]
#[unsafe(export_name = "malloc_conf")]
pub static malloc_conf: &[u8] = b"thp:default,metadata_thp:disabled\0";

fn main() {
    crash::watch();
    memory::enter();
    let args: Vec<String> = std::env::args().skip(1).collect();
    match args.first().map(|a| &a[..]) {
        Some("-v" | "--version") => {
            let v = env!("CARGO_PKG_VERSION");
            println!("Densor server v={v} speaks={} bits=64", cmd::info::VERSION);
            return;
        }
        Some("-h" | "--help") => {
            println!(
                "Usage: densor-server [FILE] [--SETTING VALUE ...]\n       densor-server --check HOST:PORT\n       densor-server --check-audit [--key KEY] FILE ...\n\n\
                 FILE holds one setting on each line, in the form Redis and Valkey use. \"-\" reads it from standard \
                 input.\n\n--check looks at a running Redis, Valkey or Dragonfly, changes nothing there, and tells what of \
                 it works here and how much memory its data needs. More: densor-server --check --help\n\n--check-audit tells whether somebody changed the record that --audit-file wrote.\n\nExamples:\n  densor-server\n  densor-server /etc/densor.conf\n  \
                 densor-server --port 7000 --maxmemory 4gb --save 300 100"
            );
            return;
        }
        Some("--check") => std::process::exit(check::run(&args[1..])),
        Some("--check-audit") => std::process::exit(audit::run(&args[1..])),
        _ => {}
    }
    let c = config::Config::default();
    if let Err(e) = read_args(&c, &args) {
        stop(&format!("\n*** FATAL CONFIG FILE ERROR ***\n{e}"));
    }
    run(c)
}
/// The server cannot start.
fn stop(e: &str) -> ! {
    eprintln!("{e}");
    std::process::exit(1)
}
fn read_args(c: &config::Config, args: &[String]) -> Result<(), String> {
    let mut rest = args;
    if let Some(f) = args.first().filter(|a| !a.starts_with('-')) {
        let t = std::fs::read(f).map_err(|e| format!("Fatal error, can't open config file '{f}': {}", text::os(&e)))?;
        let full = std::fs::canonicalize(f).unwrap_or(f.into());
        *c.file.write().unwrap() = Some(full.to_string_lossy().into_owned());
        read_lines(c, &t, 0)?;
        rest = &args[1..];
    }
    let mut from_input = vec![];
    for i in [0, rest.len().saturating_sub(1)] {
        if rest.get(i).is_some_and(|a| a == "-") {
            use std::io::Read;
            std::io::stdin().read_to_end(&mut from_input).map_err(|e| text::os(&e))?;
            rest = if i == 0 { &rest[1..] } else { &rest[..i] };
            break;
        }
    }
    read_lines(c, &from_input, 0)?;
    let mut i = 0;
    while i < rest.len() {
        // The name of a setting. Its value may be in the same argument, as in "--port 6380".
        let name = rest[i].strip_prefix("--").unwrap_or(&rest[i]);
        let parts = text::words(name.as_bytes()).unwrap_or_default();
        let mut w: Vec<String> = parts.iter().map(|x| text::lossy(x)).collect();
        if w.is_empty() {
            w.push(name.into());
        }
        let several = c.find(&w[0]).is_some_and(|x| x.has('A') || x.name == "save");
        i += 1;
        // The first word after a setting is its value, whatever it looks like. More of them end at the next setting.
        // Only `--save` alone means an empty value.
        let mut open = w.len() == 1 && w[0] != "save";
        while i < rest.len() && (open || !rest[i].starts_with("--")) {
            w.push(rest[i].clone());
            open = false;
            i += 1;
        }
        // Several values may come as one word.
        if several && w.len() == 2 {
            let v = w.pop().unwrap();
            let parts = text::words(v.as_bytes()).ok_or("unbalanced quotes")?;
            w.extend(parts.iter().map(|x| text::lossy(x)));
            if w.len() == 1 {
                w.push(String::new());
            }
        }
        if w.len() == 1 && w[0] == "save" {
            w.push(String::new());
        }
        c.line(&w).map_err(|e| {
            let values: String = w[1..].iter().map(|v| " ".to_string() + &text::quoted(v.as_bytes())).collect();
            format!("Reading the command line\n>>> '{}{values}'\n{e}", w[0])
        })?;
    }
    Ok(())
}
fn read_lines(c: &config::Config, t: &[u8], depth: usize) -> Result<(), String> {
    for (n, l) in t.split(|b| *b == b'\n').enumerate() {
        let l = l.trim_ascii();
        if l.is_empty() || l[0] == b'#' {
            continue;
        }
        let why =
            |e: String| format!("Reading the configuration file, at line {}\n>>> '{}'\n{e}", n + 1, text::lossy(l));
        let w = text::words(l).ok_or_else(|| why("Unbalanced quotes in configuration line".into()))?;
        let w: Vec<String> = w.iter().map(|x| text::lossy(x)).collect();
        if !w[0].eq_ignore_ascii_case("include") {
            c.line(&w).map_err(why)?;
            continue;
        }
        if w.len() != 2 || depth > 16 {
            return Err(why("wrong number of arguments".into()));
        }
        for f in files(&w[1]) {
            let t = std::fs::read(&f)
                .map_err(|e| why(format!("Fatal error, can't open config file '{f}': {}", text::os(&e))))?;
            read_lines(c, &t, depth + 1)?;
        }
    }
    Ok(())
}
/// The files a pattern names. Only the last part of a path may be a pattern.
fn files(p: &str) -> Vec<String> {
    if !p.contains(['*', '?', '[']) {
        return vec![p.into()];
    }
    let (dir, name) = p.rsplit_once('/').unwrap_or((".", p));
    let mut l: Vec<String> = std::fs::read_dir(if dir.is_empty() { "/" } else { dir })
        .into_iter()
        .flatten()
        .flatten()
        .filter(|e| text::glob(name.as_bytes(), e.file_name().as_encoded_bytes(), false))
        .map(|e| e.path().to_string_lossy().into_owned())
        .collect();
    l.sort();
    l
}
/// Goes on in the background. Must happen before the first thread starts.
fn leave_terminal() {
    // SAFETY: there is one thread, and only plain calls are made.
    unsafe {
        match libc::fork() {
            0 => {}
            -1 => stop("The system gives no new process."),
            _ => libc::_exit(0),
        }
        libc::setsid();
        let fd = libc::open(c"/dev/null".as_ptr(), libc::O_RDWR);
        if fd >= 0 {
            for i in 0..3 {
                libc::dup2(fd, i);
            }
            if fd > 2 {
                libc::close(fd);
            }
        }
    }
}
/// Tells systemd, when it is there, that the server is ready.
fn tell_supervisor(c: &config::Config) {
    if !matches!(c.text("supervised").as_str(), "systemd" | "auto") {
        return;
    }
    let Ok(path) = std::env::var("NOTIFY_SOCKET") else { return };
    use std::os::linux::net::SocketAddrExt;
    use std::os::unix::net::{SocketAddr, UnixDatagram};
    let addr = match path.strip_prefix('@') {
        Some(name) => SocketAddr::from_abstract_name(name),
        None => SocketAddr::from_pathname(&path),
    };
    let sent =
        addr.and_then(|a| UnixDatagram::unbound()?.send_to_addr(b"STATUS=Ready to accept connections\nREADY=1\n", &a));
    if let Err(e) = sent {
        log::warn(&format!("systemd supervision error: {}", text::os(&e)));
    }
}
fn run(c: config::Config) {
    let supervised = c.text("supervised") != "no" && std::env::var_os("NOTIFY_SOCKET").is_some();
    let background = c.on("daemonize") && !supervised;
    if background {
        leave_terminal();
    }
    let sv = server::Server::start(c).unwrap_or_else(|e| stop(&e));
    let c = &sv.config;
    // Relative names in the settings start in this folder, wherever they stand.
    if let Err(e) = cmd::admin::enter_dir() {
        stop(&format!("Can't chdir to '{}': {e}", c.text("dir")));
    }
    if let Err(e) = log::to_file(&c.text("logfile")) {
        stop(&format!("Can't open the log file: {}", text::os(&e)));
    }
    let end = |e: String| -> ! {
        log::warn(&e);
        std::process::exit(1)
    };
    log::warn(&format!("Densor {} is starting, PID: {}", env!("CARGO_PKG_VERSION"), std::process::id()));
    sv.acl.set_password(&c.text("requirepass"));
    if let Err(e) = sv.acl.start(&c.extra.read().unwrap(), &c.text("aclfile"), &sv.table) {
        if background {
            end(e);
        }
        stop(&format!("\n*** FATAL CONFIG FILE ERROR ***\n{e}"));
    }
    if c.extra.read().unwrap().iter().any(|l| l[0].eq_ignore_ascii_case("loadmodule")) {
        end("Modules cannot be loaded. Remove the loadmodule lines from the settings.".into());
    }
    let idle =
        c.extra.read().unwrap().iter().filter(|l| config::is_idle(&l[0])).map(|l| l[0].clone()).collect::<Vec<_>>();
    if !idle.is_empty() {
        log::note(&format!("These settings have no effect here: {}", idle.join(", ")));
    }
    if let Err(e) = audit::start(&c.text("audit-file")) {
        end(format!("audit-file: {e}"));
    }
    if let Err(e) = link::at_start() {
        end(format!("replicaof: {e}"));
    }
    if let Err(e) = takeover::at_start() {
        end(format!("takeover: {e}"));
    }
    mirror::at_start();
    if let Err(e) = group::at_start() {
        end(e);
    }
    cron::catch_signals();
    let most = cron::allow_files();
    if most < config::MAX_CLIENTS.get() {
        if most < 1 {
            end("The limit for open files leaves no room for clients.".into());
        }
        log::warn(&format!("The limit for open files is too low for {} clients. maxclients is {most} now.", {
            config::MAX_CLIENTS.get()
        }));
        c.find("maxclients").unwrap().put(&most.to_string());
        sv.adjust();
    }
    net::read_output_limits();
    if !tls::configure() {
        end("Failed to configure TLS. Check logs for more info.".into());
    }
    if let Err(e) = net::relisten() {
        end(format!("Failed listening on port {} (tcp), aborting. {e}", c.num("port")));
    }
    let path = c.text("unixsocket");
    if !path.is_empty() {
        let mode = u32::from_str_radix(&c.text("unixsocketperm"), 8).unwrap_or(0);
        match net::listen_unix(&path, mode, c.num("tcp-backlog") as i32) {
            Ok(fd) => {
                net::LISTENERS.lock().unwrap().push(net::Listener { name: path, fd, tls: false, mc: false, unix: true })
            }
            Err(e) => end(format!("Failed opening Unix socket: bind: {}", text::os(&e))),
        }
    }
    if net::LISTENERS.lock().unwrap().is_empty() {
        end("Configured to not listen anywhere, exiting.".into());
    }
    let pid = c.text("pidfile");
    if background || !pid.is_empty() {
        let pid = if pid.is_empty() { "/var/run/densor.pid".into() } else { pid };
        if let Err(e) = std::fs::write(&pid, format!("{}\n", std::process::id())) {
            log::note(&format!("Failed to write PID file: {}", text::os(&e)));
        }
    }
    let _ = cron::oom_score();
    memory::started();
    memory::background(c.on("jemalloc-bg-thread"));
    evict::adjust();
    sv.store.tidy.plain.store(!config::PACK_VALUES.on(), std::sync::atomic::Ordering::Relaxed);
    for id in 0..sv.workers {
        memory::thread(&format!("work-{id}"), move || {
            crash::enter();
            net::Worker::new(id).run()
        });
    }
    let _ = sv.store.tidy.hook.set(Box::new(exec::gone));
    memory::thread("blocks", move || {
        crash::enter();
        loop {
            sv.store.arena.prepare();
        }
    });
    memory::thread("tidy", move || {
        let mut t = exec::Thread::new(sv.workers + server::helper::TIDY);
        let mut quiet = 0;
        let mut load = Load::default();
        let mut gather = memory::Gather::default();
        crash::enter();
        loop {
            // When the workers need all cores, this thread gives each of them back after a moment.
            let busy = load.is_high(sv) && !sv.store.tidy.hurries(clock::now_ms());
            let pause = if busy { 50 } else { 0 };
            densor_store::pack::HURRY.store(busy, std::sync::atomic::Ordering::Relaxed);
            sv.store.tidy.pause.store(pause, std::sync::atomic::Ordering::Relaxed);
            let mut more = evict::behind(&mut t) | sv.store.tidy(&mut t.l, clock::now_ms());
            more |= !more && gather.work(&sv.store, &mut t.l, clock::mono_ms().max(1));
            changes::count(&mut t, clock::now_ms());
            sv.link.expire_own(&mut t);
            sv.failover.look(&mut t);
            exec::after_gone();
            evict::serve_waiters();
            script::free_old();
            quiet = if more { 0 } else { quiet + 1 };
            if quiet == 20 {
                densor_store::pack::rest();
                sv.store.epochs.enter(t.l.id);
                sv.store.rest(&t.l);
                sv.store.epochs.leave(t.l.id);
            }
            if !more {
                sv.store.tidy.rest(std::time::Duration::from_millis(50));
            }
        }
    });
    // Before the data is loaded, so that who asks hears that it is not.
    if let Err(e) = http::relisten() {
        end(e);
    }
    log::warn("Configuration loaded");
    log::note("Server initialized");
    memory::thread("load", move || {
        load(sv);
        if let Err(e) = takeover::start() {
            stop(&format!("takeover: {e}"));
        }
        group::start();
        if let Err(e) = mirror::start() {
            stop(&format!("mirror: {e}"));
        }
        changes::start();
        sv.store.epochs.watch();
        sv.gate(server::gate::LOADING, false);
        if sv.has(server::gate::REPLICA) {
            link::start();
        }
        let mut told = vec![];
        for l in net::LISTENERS.lock().unwrap().iter() {
            let line = match (l.unix, l.tls) {
                (true, _) => format!("The server is now ready to accept connections at {}", l.name),
                (_, tls) => format!("Ready to accept connections {}", if tls { "tls" } else { "tcp" }),
            };
            if !told.contains(&line) {
                log::note(&line);
                told.push(line);
            }
        }
        tell_supervisor(&sv.config);
    });
    // Little data is there at once: nobody has to see a server that is not ready.
    for _ in 0..1000 {
        if !sv.has(server::gate::LOADING) {
            break;
        }
        std::thread::sleep(std::time::Duration::from_millis(1));
    }
    cron::run()
}
/// How busy the workers are.
#[derive(Default)]
struct Load {
    at: u64,
    busy: u64,
    high: bool,
}
impl Load {
    /// Whether they were at work for more than a quarter of the time, judged about 20 times a second.
    fn is_high(&mut self, sv: &server::Server) -> bool {
        let (now, n) = (clock::ticks(), sv.workers);
        let took = now.wrapping_sub(self.at);
        if clock::to_us(took) >= 50_000 {
            let busy = sv.stats[..n].iter().map(|s| s.busy.get()).sum::<u64>();
            self.high = busy.saturating_sub(self.busy) > took / 4 * n as u64;
            (self.at, self.busy) = (now, busy);
        }
        self.high
    }
}
/// Reads what the disk holds.
fn load(sv: &'static server::Server) {
    if let Err(e) = sv.log.start() {
        log::warn(&e);
        std::process::exit(1);
    }
}
