//! Scripts and functions.
//!
//! Every thread has Lua states of its own, one for EVAL and one for functions, so scripts on different threads share
//! nothing but the data. What clients load is kept once for the whole server, and a thread compiles it when it needs
//! it first. Which locks a script holds is decided in `exec`.
use crate::client::{Client, Gate, state};
use crate::command::{Command, flag};
use crate::exec::{self, Args, Ctx, Fail, NOT_INT, Res, Thread};
use crate::resp::Out;
use crate::server::{gate, srv};
use crate::{acl, clock, cmd, config, log, net, repl, save, text};
use densor_lua as lua;
use densor_store::epoch::{self, Pause};
use lua::{Func, Host, Limits, LuaError, TabRef, Value, Vm};
use std::borrow::Cow;
use std::collections::{BTreeMap, HashMap};
use std::hash::{BuildHasherDefault, Hasher};
use std::sync::atomic::{AtomicBool, AtomicU8, AtomicU64, Ordering::*};
use std::sync::{Arc, Mutex, RwLock};

/// What a script says about itself in its first line, and a function when it is registered.
pub mod says {
    pub const NO_WRITES: u32 = 1;
    pub const ALLOW_OOM: u32 = 2;
    pub const ALLOW_STALE: u32 = 4;
    pub const NO_CLUSTER: u32 = 8;
    pub const CROSS_SLOT: u32 = 16;
    /// Nothing at all: every command is checked when it comes.
    pub const NOTHING: u32 = 32;
    pub const NAMES: [(&str, u32); 5] = [
        ("no-writes", NO_WRITES),
        ("allow-oom", ALLOW_OOM),
        ("allow-stale", ALLOW_STALE),
        ("no-cluster", NO_CLUSTER),
        ("allow-cross-slot-keys", CROSS_SLOT),
    ];
}
const NO_SCRIPT: Fail = Fail(Cow::Borrowed("NOSCRIPT No matching script. Please use EVAL."));
const BAD_NAME: &str = "ERR Library names can only contain letters, numbers, or underscores(_) and must be at least \
                        one character long";
/// Scripts known only from EVAL that are kept. Programs that build a new text for every call must not fill the memory.
const TEMPORARY: usize = 500;
/// A library that takes longer than this to load is refused.
const LOAD_MS: u64 = 500;

// ---- what the whole server knows

pub struct Script {
    pub sha: [u8; 40],
    pub body: Vec<u8>,
    says: u32,
    /// Length of a first line that is not Lua.
    head: usize,
    /// Loaded on purpose, so it stays.
    kept: AtomicBool,
    used: AtomicU64,
    dead: AtomicBool,
}
pub struct Function {
    pub name: String,
    pub about: Option<Vec<u8>>,
    pub says: u32,
}
pub struct Library {
    pub name: String,
    pub code: Vec<u8>,
    pub functions: Vec<Function>,
    dead: AtomicBool,
}
#[derive(Default, Clone)]
pub struct Libraries {
    pub all: BTreeMap<String, Arc<Library>>,
    /// Functions by their name in small letters, with their place in the library.
    names: HashMap<String, (Arc<Library>, usize)>,
}
impl Libraries {
    fn remove(&mut self, name: &str) -> Option<Arc<Library>> {
        let l = self.all.remove(name)?;
        l.functions.iter().for_each(|f| drop(self.names.remove(&f.name.to_lowercase())));
        Some(l)
    }
    /// Adds a library. Returns the one of the same name that it replaces.
    fn put(&mut self, l: Arc<Library>, replace: bool) -> Result<Option<Arc<Library>>, String> {
        let old = self.all.get(&l.name);
        if !replace && old.is_some() {
            return Err(format!("ERR Library '{}' already exists", l.name));
        }
        let taken = |f: &&Function| {
            let by = self.names.get(&f.name.to_lowercase());
            by.is_some_and(|x| !old.is_some_and(|o| Arc::ptr_eq(o, &x.0)))
        };
        if let Some(f) = l.functions.iter().find(taken) {
            return Err(format!("ERR Function {} already exists", f.name));
        }
        let old = self.remove(&l.name);
        for (i, f) in l.functions.iter().enumerate() {
            self.names.insert(f.name.to_lowercase(), (l.clone(), i));
        }
        self.all.insert(l.name.clone(), l);
        Ok(old)
    }
}
/// A script that runs for so long that others should know.
pub struct Running {
    /// The client that waits for it.
    pub client: u64,
    pub name: Vec<u8>,
    pub args: Vec<Vec<u8>>,
    pub eval: bool,
    since: u64,
    obeyed: bool,
    /// See `RUNS`, `WROTE` and `KILLED`.
    state: AtomicU8,
}
const RUNS: u8 = 0;
const WROTE: u8 = 1;
const KILLED: u8 = 2;
impl Running {
    pub fn ms(&self) -> u64 {
        clock::mono_ms().saturating_sub(self.since)
    }
}

#[derive(Default)]
pub struct Scripts {
    all: RwLock<HashMap<[u8; 40], Arc<Script>>>,
    flushed: AtomicU64,
    pub evicted: AtomicU64,
    pub libs: RwLock<Libraries>,
    libs_flushed: AtomicU64,
    pub running: Mutex<Vec<Arc<Running>>>,
    /// States with much garbage. The background thread frees them.
    old: Mutex<Vec<State>>,
}
/// Bytes of all Lua states: those of EVAL, and those of functions.
static MEMORY: [AtomicU64; 2] = [AtomicU64::new(0), AtomicU64::new(0)];

impl Scripts {
    /// The script that holds up the server is a function.
    pub fn busy_function(&self) -> bool {
        self.running.lock().unwrap().iter().min_by_key(|r| r.since).is_some_and(|r| !r.eval)
    }
    pub fn find(&self, sha: &[u8]) -> Option<Arc<Script>> {
        let sha: [u8; 40] = sha.to_ascii_lowercase().try_into().ok()?;
        self.all.read().unwrap().get(&sha).cloned()
    }
    fn add(&self, s: Script) -> Arc<Script> {
        let mut all = self.all.write().unwrap();
        if let Some(x) = all.get(&s.sha) {
            x.kept.fetch_or(s.kept.load(Relaxed), Relaxed);
            return x.clone();
        }
        if !s.kept.load(Relaxed) && all.len() >= TEMPORARY {
            let old = |s: &&Arc<Script>| !s.kept.load(Relaxed);
            if all.values().filter(old).count() >= TEMPORARY {
                let x = all.values().filter(old).min_by_key(|s| s.used.load(Relaxed)).unwrap().clone();
                x.dead.store(true, SeqCst);
                all.remove(&x.sha);
                self.evicted.fetch_add(1, Relaxed);
            }
        }
        let s = Arc::new(s);
        all.insert(s.sha, s.clone());
        s
    }
    pub fn flush(&self) {
        let old = std::mem::take(&mut *self.all.write().unwrap());
        old.values().for_each(|s| s.dead.store(true, SeqCst));
        self.flushed.fetch_add(1, SeqCst);
        renew();
    }
    /// SCRIPT KILL and FUNCTION KILL.
    pub fn kill(&self, eval: bool) -> Res {
        let l = self.running.lock().unwrap();
        let first = l.iter().filter(|r| r.eval == eval).min_by_key(|r| r.since);
        let Some(r) = first.or(l.first()) else {
            return Err("NOTBUSY No scripts in execution right now.".into());
        };
        if r.obeyed {
            return Err("UNKILLABLE The busy script was sent by a master instance in the context of replication and \
                        cannot be killed."
                .into());
        }
        if r.state.load(SeqCst) == WROTE
            || (r.eval == eval && r.state.compare_exchange(RUNS, KILLED, SeqCst, SeqCst) == Err(WROTE))
        {
            return Err("UNKILLABLE Sorry the script already executed write commands against the dataset. You can \
                        either wait the script termination or kill the server in a hard way using the SHUTDOWN NOSAVE \
                        command."
                .into());
        }
        match () {
            _ if r.eval == eval => Ok(()),
            _ if eval => Err(crate::gate::BUSY_FUNCTION.into()),
            _ => Err(crate::gate::BUSY.into()),
        }
    }
    /// Ends every slow script that has not changed anything: the server wants to stop.
    pub fn stop(&self) {
        for r in self.running.lock().unwrap().iter() {
            let _ = r.state.compare_exchange(RUNS, KILLED, SeqCst, SeqCst);
        }
    }
    /// Changes several libraries at once, or none when `f` fails.
    fn change(&self, f: impl FnOnce(&mut Libraries) -> Result<(), String>) -> Result<(), String> {
        let mut libs = self.libs.write().unwrap();
        let mut new = libs.clone();
        f(&mut new)?;
        for (name, l) in &libs.all {
            if !new.all.get(name).is_some_and(|x| Arc::ptr_eq(x, l)) {
                l.dead.store(true, SeqCst);
            }
        }
        *libs = new;
        Ok(())
    }
    pub fn delete_library(&self, name: &str) -> bool {
        let old = self.libs.write().unwrap().remove(name);
        old.inspect(|l| l.dead.store(true, SeqCst)).is_some()
    }
    pub fn flush_libraries(&self) {
        let old = std::mem::take(&mut *self.libs.write().unwrap());
        old.all.values().for_each(|l| l.dead.store(true, SeqCst));
        self.libs_flushed.fetch_add(1, SeqCst);
        renew();
    }
    /// Puts in what a file or a payload holds.
    fn take_in(&self, new: Vec<Arc<Library>>, how: Policy) -> Result<(), String> {
        self.change(|x| {
            match how {
                Policy::Flush => *x = Libraries::default(),
                Policy::Append => {
                    if let Some(l) = new.iter().find(|l| x.all.contains_key(&l.name)) {
                        return Err(format!("ERR Library {} already exists", l.name));
                    }
                }
                // The old ones go first, so that functions may move between libraries.
                Policy::Replace => new.iter().for_each(|l| drop(x.remove(&l.name))),
            }
            for l in new {
                x.put(l, false)?;
            }
            Ok(())
        })
    }
}
/// Lets every thread give back the memory of what was flushed.
fn renew() {
    net::everywhere(|w| {
        if let Some(l) = &mut w.t.lua {
            l.refresh();
            l.count();
        }
    });
}
/// A quiet moment, about once a second.
pub fn rest(t: &mut Thread) {
    if let Some(l) = &mut t.lua {
        l.rest();
    }
}
/// Frees the states that nobody needs any more.
pub fn free_old() {
    let old = std::mem::take(&mut *srv().scripts.old.lock().unwrap());
    drop(old);
}
/// Bytes that the states for EVAL and those for functions use.
pub fn memory() -> [u64; 2] {
    [MEMORY[0].load(Relaxed), MEMORY[1].load(Relaxed)]
}
/// The source of every library of functions.
pub fn libraries() -> Vec<Vec<u8>> {
    srv().scripts.libs.read().unwrap().all.values().map(|l| l.code.clone()).collect()
}
/// Takes in the libraries of a file.
pub fn load_libraries(codes: &[Vec<u8>], how: Policy) -> Result<(), String> {
    let new = Lua::default().libraries(codes)?;
    srv().scripts.take_in(new, how)
}
/// Number of scripts that are kept, and their bytes.
pub fn cached() -> (usize, u64) {
    let all = srv().scripts.all.read().unwrap();
    (all.len(), all.values().map(|s| s.body.len() as u64 + 200).sum())
}
/// Number of libraries, functions and their bytes.
pub fn functions() -> (usize, usize, u64) {
    let l = srv().scripts.libs.read().unwrap();
    (l.all.len(), l.names.len(), l.all.values().map(|l| (l.code.len() + 200 + l.functions.len() * 100) as u64).sum())
}

/// What a script says about itself, and the length of the line that says it.
fn first_line(body: &[u8]) -> Result<(u32, usize), String> {
    if !body.starts_with(b"#!") {
        return Ok((says::NOTHING, 0));
    }
    let end = body.iter().position(|b| *b == b'\n').ok_or("ERR Invalid script shebang")?;
    let parts = text::words(&body[..end]).filter(|p| !p.is_empty()).ok_or("ERR Invalid engine in script shebang")?;
    if parts[0] != b"#!lua" {
        return Err(format!("ERR Unexpected engine in script shebang: {}", text::lossy(&parts[0])));
    }
    let mut says = 0;
    for p in &parts[1..] {
        let Some(list) = p.strip_prefix(b"flags=") else {
            return Err(format!("ERR Unknown lua shebang option: {}", text::lossy(p)));
        };
        for f in list.split(|b| *b == b',').filter(|_| !list.is_empty()) {
            match says::NAMES.iter().find(|x| x.0.as_bytes() == f) {
                Some(x) => says |= x.1,
                None => return Err(format!("ERR Unexpected flag in script shebang: {}", text::lossy(f))),
            }
        }
    }
    Ok((says, end))
}
fn name_ok(name: &[u8]) -> bool {
    !name.is_empty() && name.iter().all(|b| b.is_ascii_alphanumeric() || *b == b'_')
}
/// The name of a library, and the length of the line that says it.
fn library_line(code: &[u8]) -> Result<(String, usize), String> {
    if !code.starts_with(b"#!") {
        return Err("ERR Missing library metadata".into());
    }
    let end = code.iter().position(|b| *b == b'\n').ok_or("ERR Invalid library metadata")?;
    let parts = text::words(&code[..end]).filter(|p| !p.is_empty()).ok_or("ERR Invalid library metadata")?;
    let mut name = None;
    for p in &parts[1..] {
        if p.len() < 5 || !p[..5].eq_ignore_ascii_case(b"name=") {
            return Err(format!("ERR Invalid metadata value given: {}", text::lossy(p)));
        }
        if name.replace(&p[5..]).is_some() {
            return Err("ERR Invalid metadata value, name argument was given multiple times".into());
        }
    }
    let name = name.ok_or("ERR Library name was not given")?;
    if !name_ok(name) {
        return Err(BAD_NAME.into());
    }
    if !parts[0][2..].eq_ignore_ascii_case(b"lua") {
        return Err(format!("ERR Engine '{}' not found", text::lossy(&parts[0][2..])));
    }
    Ok((text::lossy(name), end))
}
/// Whether a script may write, as far as is known before it runs.
pub fn writes(cmd: &Command, a: Args) -> bool {
    !cmd.has(flag::READONLY) && flags(cmd, a) & (flag::WRITE | flag::NOSCRIPT) != 0
}
/// The flags of a command that runs a script, after what the script says about itself.
pub fn flags(cmd: &Command, a: Args) -> u64 {
    let sv = srv();
    let says = match () {
        _ if a.len() < 2 => return cmd.flags,
        _ if cmd.name.starts_with('f') => {
            let name = text::lossy(a[1]).to_lowercase();
            sv.scripts.libs.read().unwrap().names.get(&name).map(|(l, i)| l.functions[*i].says)
        }
        _ if cmd.name.starts_with("evalsha") => sv.scripts.find(a[1]).map(|s| s.says),
        _ => first_line(a[1]).ok().map(|x| x.0),
    };
    let Some(says) = says.filter(|s| s & says::NOTHING == 0) else { return cmd.flags };
    let mut f = cmd.flags & !(flag::STALE | flag::DENYOOM | flag::WRITE | flag::MAY_REPLICATE);
    let (reads, oom) = (says & says::NO_WRITES != 0, says & says::ALLOW_OOM != 0);
    f |= if reads { 0 } else { flag::WRITE };
    f |= if reads || oom { 0 } else { flag::DENYOOM };
    f | if says & says::ALLOW_STALE != 0 { flag::STALE } else { 0 }
}

// ---- the states of a thread

/// Keys of tables that stand for replies.
#[derive(Clone, Copy)]
struct Names {
    ok: Value,
    err: Value,
    double: Value,
    map: Value,
    set: Value,
    big: Value,
    verbatim: Value,
    string: Value,
    format: Value,
    /// The error is in the statistics already.
    counted: Value,
}
struct State {
    vm: Vm,
    names: Names,
    /// Everything a function sees, and what a library sees while it loads.
    all: Vec<(Value, Value)>,
    lib: Value,
}
type Api = &'static [(&'static str, lua::NativeFn)];
const API: Api = &[
    ("call", |vm, h, a| {
        let (v, bad) = run_of(h).command(vm, a)?;
        if bad {
            return Err(LuaError { value: v, fatal: false });
        }
        vm.ret(v);
        Ok(())
    }),
    ("pcall", |vm, h, a| {
        let (v, _) = run_of(h).command(vm, a)?;
        vm.ret(v);
        Ok(())
    }),
    ("setresp", |vm, h, a| {
        if a.len() != 1 {
            return Err(raise(vm, h, "redis.setresp() requires one argument."));
        }
        match number(vm, vm.arg(a, 0)) as i64 {
            n @ (2 | 3) => run_of(h).client().out.v3 = n == 3,
            _ => return Err(raise(vm, h, "RESP version must be 2 or 3.")),
        }
        Ok(())
    }),
    ("sha1hex", |vm, h, a| {
        if a.len() != 1 {
            return Err(raise(vm, h, "wrong number of arguments"));
        }
        let s = sha1(&bytes_of(vm, vm.arg(a, 0)).unwrap_or_default());
        let v = vm.string(&s);
        vm.ret(v);
        Ok(())
    }),
    ("error_reply", |vm, h, a| {
        let n = run_of(h).names;
        let v = match vm.bytes(vm.arg(a, 0)).filter(|_| a.len() == 1).map(<[u8]>::to_vec) {
            None => fault(vm, &n, b"wrong number or type of arguments", false),
            Some(s) if s.starts_with(b"-") => fault(vm, &n, &s, false),
            Some(s) => fault(vm, &n, &[b"-", &s[..]].concat(), false),
        };
        vm.ret(v);
        Ok(())
    }),
    ("status_reply", |vm, h, a| {
        let n = run_of(h).names;
        let v = vm.arg(a, 0);
        let v = if a.len() == 1 && matches!(v, Value::Str(_)) {
            wrap(vm, n.ok, v)
        } else {
            fault(vm, &n, b"wrong number or type of arguments", false)
        };
        vm.ret(v);
        Ok(())
    }),
    ("set_repl", |vm, h, a| {
        if a.len() != 1 {
            return Err(raise(vm, h, "redis.set_repl() requires one argument."));
        }
        match number(vm, vm.arg(a, 0)) as i64 {
            n @ 0..=3 => run_of(h).quiet = n == 0,
            _ => {
                let e = "Invalid replication flags. Use REPL_AOF, REPL_REPLICA, REPL_ALL or REPL_NONE.";
                return Err(raise(vm, h, e));
            }
        }
        Ok(())
    }),
    ("acl_check_cmd", |vm, h, a| {
        let r = run_of(h);
        if let Err(e) = r.collect(vm, a) {
            return Err(raise(vm, h, e));
        }
        let args = std::mem::take(&mut r.args);
        let may = r.find(&args).map(|cmd| acl::check(r.client(), cmd, &args).is_ok());
        r.args = args;
        r.args.clear();
        match may {
            None => Err(raise(vm, h, "Invalid command passed to redis.acl_check_cmd()")),
            Some(b) => {
                vm.ret(Value::Bool(b));
                Ok(())
            }
        }
    }),
];
const LOG: Api = &[("log", |vm, h, a| {
    if a.len() < 2 {
        return Err(raise(vm, h, "redis.log() requires two arguments or more."));
    }
    let level = vm.arg(a, 0);
    if !matches!(level, Value::Num(_)) && bytes_of(vm, level).and_then(|b| text::float(&b)).is_none() {
        return Err(raise(vm, h, "First argument must be a number (log level)."));
    }
    let level = number(vm, level) as i64;
    if !(0..=3).contains(&level) {
        return Err(raise(vm, h, "Invalid debug level."));
    }
    let parts: Vec<String> = (1..a.len()).filter_map(|i| bytes_of(vm, vm.arg(a, i))).map(|b| text::lossy(&b)).collect();
    [log::debug, log::verbose, log::note, log::warn][level as usize](&parts.join(" "));
    Ok(())
})];
/// Only for EVAL. What they once turned on is always on, or is not there.
const OLD: Api = &[
    ("replicate_commands", |vm, _, _| {
        vm.ret(Value::Bool(true));
        Ok(())
    }),
    ("breakpoint", |vm, _, _| {
        vm.ret(Value::Bool(false));
        Ok(())
    }),
    ("debug", |_, _, _| Ok(())),
];
const LEVELS: [(&str, f64); 4] = [("LOG_DEBUG", 0.0), ("LOG_VERBOSE", 1.0), ("LOG_NOTICE", 2.0), ("LOG_WARNING", 3.0)];
const REPL: [(&str, f64); 5] =
    [("REPL_NONE", 0.0), ("REPL_AOF", 1.0), ("REPL_SLAVE", 2.0), ("REPL_REPLICA", 2.0), ("REPL_ALL", 3.0)];

impl State {
    fn new(functions: bool) -> State {
        let mut vm = Vm::new(Limits { hook_interval: 10_000, ..Limits::default() });
        vm.seed_random(clock::now_us() as i32 ^ clock::ticks() as i32);
        let mut name = |s: &str| {
            let v = vm.string(s.as_bytes());
            vm.pin(v);
            v
        };
        let names = Names {
            ok: name("ok"),
            err: name("err"),
            double: name("double"),
            map: name("map"),
            set: name("set"),
            big: name("big_number"),
            verbatim: name("verbatim_string"),
            string: name("string"),
            format: name("format"),
            counted: name("ignore_error_stats_update"),
        };
        let g = vm.globals();
        if !srv().config.on("lua-enable-insecure-api") {
            for n in ["getfenv", "setfenv", "newproxy"] {
                vm.set_global(n, Value::Nil);
            }
        }
        // Like the one of Lua, but an error of a command arrives as its text.
        let plain = vm.get_name(g, "pcall");
        let own = vm.native(
            |vm, h, a| {
                let args: Vec<Value> = (0..a.len()).map(|i| vm.arg(a, i)).collect();
                vm.call_value(h, vm.upvalue(a, 0), &args)?;
                let mut r = vm.take_results();
                if let [Value::Bool(false), Value::Table(t)] = r[..] {
                    let e = vm.get(t, vm.upvalue(a, 1));
                    if matches!(e, Value::Str(_) | Value::Num(_)) {
                        r[1] = e;
                    }
                }
                r.into_iter().for_each(|v| vm.ret(v));
                Ok(())
            },
            &[plain, names.err],
        );
        vm.set_global("pcall", own);
        let api = vm.table();
        for list in [API, LOG, if functions { &[] } else { OLD }] {
            vm.register(api, list);
        }
        constants(&mut vm, api, &REPL);
        about(&mut vm, api);
        for n in ["redis", "server"] {
            vm.set_global(n, Value::Table(api));
        }
        let strict = vm.table();
        let missing = vm.native(
            |vm, _, a| {
                let name = bytes_of(vm, vm.arg(a, 1)).unwrap_or_default();
                let e = "Script attempted to access nonexistent global variable '";
                Err(vm.error([e.as_bytes(), &name, b"'"].concat()))
            },
            &[],
        );
        vm.set_name(strict, "__index", missing);
        let lib = vm.table();
        vm.register(lib, &[("register_function", register)]);
        vm.register(lib, LOG);
        about(&mut vm, lib);
        vm.set_metatable(lib, Some(strict));
        protect(&mut vm, lib);
        vm.set_metatable(g, Some(strict));
        protect(&mut vm, g);
        // The methods of strings are shared by all scripts too.
        if let Ok(f) = vm.compile("@init", b"return getmetatable('')") {
            if let Ok(v) = vm.call(&f, &[], &mut lua::NoHost)
                && let Some(Value::Table(t)) = v.first()
            {
                protect(&mut vm, *t);
            }
            vm.release(f);
        }
        let mut all = vec![];
        let mut k = Value::Nil;
        while functions && let Some((key, v)) = vm.table_next(g, k) {
            vm.pin(key);
            vm.pin(v);
            all.push((key, v));
            k = key;
        }
        vm.pin(Value::Table(lib));
        State { vm, names, all, lib: Value::Table(lib) }
    }
    /// A library that loads sees only what it needs to register functions.
    fn loading(&mut self, on: bool) {
        let g = self.vm.globals();
        for (k, v) in &self.all {
            self.vm.set(g, *k, if on { Value::Nil } else { *v });
        }
        if on {
            for n in ["redis", "server"] {
                self.vm.set_global(n, self.lib);
            }
        }
    }
    fn strings(&mut self, v: &[&[u8]]) -> Value {
        let t = self.vm.list(v.len());
        for (i, s) in v.iter().enumerate() {
            let s = self.vm.string(s);
            self.vm.set(t, Value::Num((i + 1) as f64), s);
        }
        Value::Table(t)
    }
    /// The text of an error that ended a script, and whether it was counted already.
    fn failure(&mut self, e: LuaError, name: Option<&[u8]>) -> (Vec<u8>, bool) {
        let n = self.names;
        let (mut msg, counted) = match e.value {
            Value::Table(t) => {
                let e = self.vm.get(t, n.err);
                let known = matches!(self.vm.get(t, n.counted), Value::Bool(true));
                (bytes_of(&self.vm, e).unwrap_or(b"ERR unknown error".to_vec()), known)
            }
            Value::Nil => (b"ERR nil".to_vec(), false),
            Value::Bool(b) => (format!("ERR {b}").into_bytes(), false),
            _ => ([b"ERR ", &self.vm.error_text(&e)[..]].concat(), false),
        };
        if let Some(name) = name
            && let Some((chunk, line)) = self.vm.error_line()
        {
            msg.extend([b" script: ", name, b", on @", chunk.strip_prefix(b"@").unwrap_or(chunk)].concat());
            msg.extend(format!(":{line}.").bytes());
        }
        (msg, counted)
    }
}
fn constants(vm: &mut Vm, t: TabRef, l: &[(&str, f64)]) {
    l.iter().for_each(|(n, v)| vm.set_name(t, n, Value::Num(*v)));
}
fn about(vm: &mut Vm, t: TabRef) {
    constants(vm, t, &LEVELS);
    let version = cmd::info::VERSION;
    let n = version.split('.').fold(0, |n, p| n << 8 | p.parse::<u32>().unwrap_or(0));
    constants(vm, t, &[("REDIS_VERSION_NUM", n as f64), ("VALKEY_VERSION_NUM", n as f64)]);
    for (name, v) in [
        ("REDIS_VERSION", version),
        ("VALKEY_VERSION", version),
        ("DENSOR_VERSION", env!("CARGO_PKG_VERSION")),
        ("SERVER_NAME", "densor"),
    ] {
        let v = vm.string(v.as_bytes());
        vm.set_name(t, name, v);
    }
}
/// Nothing that can be reached from here may be changed by scripts.
fn protect(vm: &mut Vm, t: TabRef) {
    if vm.is_readonly(t) {
        return;
    }
    vm.set_readonly(t, true);
    let mut k = Value::Nil;
    while let Some((key, v)) = vm.table_next(t, k) {
        if let Value::Table(x) = v {
            protect(vm, x);
        }
        k = key;
    }
    if let Some(m) = vm.metatable(t) {
        protect(vm, m);
    }
}
fn number(vm: &Vm, v: Value) -> f64 {
    match v {
        Value::Num(n) => n,
        v => vm.bytes(v).and_then(text::float).unwrap_or(0.0),
    }
}
/// Strings, and numbers as text.
fn bytes_of(vm: &Vm, v: Value) -> Option<Vec<u8>> {
    match v {
        Value::Num(_) => Some(vm.error_text(&LuaError { value: v, fatal: false })),
        v => vm.bytes(v).map(<[u8]>::to_vec),
    }
}
/// A table with one entry.
fn wrap(vm: &mut Vm, name: Value, v: Value) -> Value {
    let t = vm.table();
    vm.set(t, name, v);
    Value::Table(t)
}
/// An error as a table. A text that starts with `-` brings its own code.
fn fault(vm: &mut Vm, n: &Names, msg: &[u8], counted: bool) -> Value {
    let (code, msg) = match msg.strip_prefix(b"-") {
        Some(m) if m.contains(&b' ') => (&b""[..], m),
        Some(m) => (&b"ERR "[..], m),
        None => (&b"ERR "[..], msg),
    };
    let end = msg.iter().rposition(|b| !matches!(b, b'\r' | b'\n')).map_or(0, |i| i + 1);
    let s = vm.string_owned([code, &msg[..end]].concat());
    let t = vm.table();
    vm.set(t, n.err, s);
    if counted {
        vm.set(t, n.counted, Value::Bool(true));
    }
    Value::Table(t)
}
fn raise(vm: &mut Vm, h: &mut dyn Host, msg: &str) -> LuaError {
    let n = run_of(h).names;
    LuaError { value: fault(vm, &n, msg.as_bytes(), false), fatal: false }
}
pub fn sha1(b: &[u8]) -> [u8; 40] {
    let d = aws_lc_rs::digest::digest(&aws_lc_rs::digest::SHA1_FOR_LEGACY_USE_ONLY, b);
    let mut s = [0; 40];
    for (i, x) in d.as_ref().iter().enumerate() {
        s[2 * i] = b"0123456789abcdef"[(x >> 4) as usize];
        s[2 * i + 1] = b"0123456789abcdef"[(x & 15) as usize];
    }
    s
}

// ---- a script that runs

struct Loading {
    limit: u64,
    functions: Vec<(Function, Func)>,
}
struct Run {
    t: *mut Thread,
    c: *mut Client,
    /// Who sent the script.
    client: u64,
    names: Names,
    name: Vec<u8>,
    /// The request, as long as the script runs.
    call: Vec<&'static [u8]>,
    eval: bool,
    read_only: bool,
    allow_oom: bool,
    obeyed: bool,
    wrote: bool,
    /// Changes do not go to the log and to replicas.
    quiet: bool,
    since: u64,
    known: Option<Arc<Running>>,
    /// Others get an error instead of an answer until this script is over.
    busy: bool,
    args: Vec<&'static [u8]>,
    nums: Vec<u8>,
    lib: Option<Loading>,
}
impl Run {
    fn new(names: Names) -> Run {
        Run {
            t: std::ptr::null_mut(),
            c: std::ptr::null_mut(),
            client: 0,
            names,
            name: vec![],
            call: vec![],
            eval: false,
            read_only: false,
            allow_oom: false,
            obeyed: false,
            wrote: false,
            quiet: false,
            since: clock::ticks(),
            known: None,
            busy: false,
            args: vec![],
            nums: vec![],
            lib: None,
        }
    }
    #[allow(clippy::mut_from_ref)]
    fn client(&self) -> &mut Client {
        // SAFETY: the client belongs to the Lua states of this thread and outlives the run. Nobody else has it.
        unsafe { &mut *self.c }
    }
    /// Takes the arguments of a call. They stay valid until the machine runs on.
    fn collect(&mut self, vm: &Vm, a: lua::Args) -> Result<(), &'static str> {
        self.args.clear();
        self.nums.clear();
        if a.len() == 0 {
            return Err("Please specify at least one argument for this redis lib call");
        }
        let mut ends = vec![];
        for i in 0..a.len() {
            match vm.arg(a, i) {
                Value::Num(n) => {
                    match n as i64 {
                        x if x as f64 == n && x != i64::MAX => {
                            self.nums.extend_from_slice(&densor_store::bytes::IntText::new(x))
                        }
                        _ => text::show(&mut self.nums, n),
                    }
                    ends.push(self.nums.len());
                }
                Value::Str(_) => {}
                _ => return Err("Lua redis lib command arguments must be strings or integers"),
            }
        }
        let (mut from, mut ends) = (0, ends.into_iter());
        for i in 0..a.len() {
            let b = vm.bytes(vm.arg(a, i)).unwrap_or_else(|| {
                let to = ends.next().unwrap();
                &self.nums[std::mem::replace(&mut from, to)..to]
            });
            // SAFETY: strings of the machine do not move and are not freed while it stands still, and `nums` is not
            // touched before the arguments are given up.
            self.args.push(unsafe { std::mem::transmute::<&[u8], &'static [u8]>(b) });
        }
        Ok(())
    }
    fn find(&self, a: Args) -> Option<&'static Command> {
        let t = &srv().table;
        let c = t.find(a[0])?;
        if c.subs.is_empty() || a.len() < 2 { Some(c) } else { t.sub(c, a[1]) }
    }
    /// Runs one command. True with the value when it is an error.
    fn command(&mut self, vm: &mut Vm, a: lua::Args) -> lua::Res<(Value, bool)> {
        let names = self.names;
        if let Err(e) = self.collect(vm, a) {
            return Ok((fault(vm, &names, e.as_bytes(), false), true));
        }
        let args = std::mem::take(&mut self.args);
        // SAFETY: the thread runs this script and does nothing else meanwhile.
        let (t, c) = (unsafe { &mut *self.t }, unsafe { &mut *self.c });
        let cmd = self.find(&args);
        let r = self.check(t, c, cmd, &args);
        let (v, bad) = match r {
            Err(e) => {
                srv().failed(if e.starts_with('-') { &e[1..] } else { "ERR" });
                if let Some(cmd) = cmd {
                    t.st.per(cmd.id).rejected.add(1);
                }
                (fault(vm, &names, e.as_bytes(), true), true)
            }
            Ok(cmd) => {
                c.out.b.clear();
                let fx = (t.fx.buf.len(), t.fx.parts.len());
                exec::call(t, c, cmd, &args);
                epoch::worked(8);
                if self.quiet {
                    t.fx.buf.truncate(fx.0);
                    t.fx.parts.truncate(fx.1);
                }
                let v = read(vm, &names, &c.out.b, &mut 0);
                (v, c.out.b.first() == Some(&b'-'))
            }
        };
        self.args = args;
        self.args.clear();
        if self.known.as_ref().is_some_and(|k| k.state.load(Relaxed) == KILLED) || (!self.busy && self.late()) {
            // Commands that take long must not keep the clock from being looked at.
            self.on_hook().map_err(|m| LuaError { fatal: true, ..vm.raise(m) })?;
        }
        Ok((v, bad))
    }
    fn check(
        &mut self,
        t: &mut Thread,
        c: &mut Client,
        cmd: Option<&'static Command>,
        a: Args,
    ) -> Result<&'static Command, Cow<'static, str>> {
        let sv = srv();
        let cmd = cmd.ok_or("Unknown Redis command called from script")?;
        if !cmd.arity_ok(a.len()) {
            return Err("Wrong number of args calling Redis command from script".into());
        }
        if cmd.has(flag::NOSCRIPT) && !cmd::debug::ANY_COMMAND_IN_SCRIPTS.load(Relaxed) {
            return Err("This Redis command is not allowed from script".into());
        }
        let replica = sv.has(gate::REPLICA);
        if replica && !cmd.has(flag::STALE) && !config::REPLICA_STALE.on() && !crate::link::linked() {
            return Err("Can not execute the command on a stale replica".into());
        }
        if c.gate.0 & Gate::RULES != 0
            && let Err(e) = acl::check(c, cmd, a)
        {
            let e = acl::denied(t.now, c, cmd, a, e, "lua");
            return Err(format!("ACL failure in script: {}", e.strip_prefix("NOPERM ").unwrap_or(&e)).into());
        }
        if sv.has(gate::TAKEOVER) {
            crate::takeover::inside(c.db, cmd, a)?;
        }
        if self.read_only && cmd.has(flag::WRITE | flag::MAY_REPLICATE) {
            return Err("Write commands are not allowed from read-only scripts.".into());
        }
        if cmd.has(flag::WRITE) && !self.wrote {
            if replica && sv.read_only() && !self.obeyed {
                return Err(format!("-{}", crate::gate::READ_ONLY).into());
            }
            if sv.has(gate::DISK)
                && !self.obeyed
                && let Some(e) = save::disk_error()
            {
                return Err(format!("-{e}").into());
            }
            if sv.has(gate::MIN_REPLICAS) && !repl::enough_replicas() {
                return Err(format!("-{}", crate::gate::FEW).into());
            }
        }
        if t.full() && cmd.has(flag::DENYOOM) && !self.allow_oom && !self.obeyed && !self.wrote {
            return Err(format!("-{}", crate::gate::oom()).into());
        }
        if (cmd.has(flag::ADMIN) && crate::audit::on() || sv.has(gate::AUDIT))
            && !self.obeyed
            && !crate::gate::record(c, cmd, a)
        {
            return Err(format!("-{}", crate::audit::NO_LINE).into());
        }
        if cmd.has(flag::WRITE) && !self.wrote {
            if let Some(k) = &self.known
                && k.state.compare_exchange(RUNS, WROTE, SeqCst, SeqCst) == Err(KILLED)
            {
                return Err("Script killed by user".into());
            }
            self.wrote = true;
        }
        Ok(cmd)
    }
    fn ms(&self) -> u64 {
        clock::to_us(clock::ticks().wrapping_sub(self.since)) / 1000
    }
    fn late(&self) -> bool {
        let limit = config::BUSY_TIME.get();
        limit > 0 && self.ms() >= limit as u64
    }
    /// The script is over, one way or the other.
    fn end(&mut self) {
        let sv = srv();
        if let Some(k) = self.known.take() {
            let mut l = sv.scripts.running.lock().unwrap();
            l.retain(|x| !Arc::ptr_eq(x, &k));
            crate::evict::look_at_clients();
            if self.busy && l.iter().all(|r| r.ms() < config::BUSY_TIME.get().max(0) as u64) {
                sv.gate(gate::BUSY, false);
            }
        }
    }
}
impl Host for Run {
    /// Comes about every ten thousand instructions.
    fn on_hook(&mut self) -> Result<(), String> {
        if !self.busy {
            // Others may use a part of the time, which does not count for this script.
            let was = exec::lent();
            epoch::breathe();
            self.since += exec::lent() - was;
        }
        let (sv, ms) = (srv(), self.ms());
        if let Some(l) = &self.lib {
            return if l.limit != 0 && ms > l.limit { Err("FUNCTION LOAD timeout".into()) } else { Ok(()) };
        }
        let late = self.late();
        if self.known.is_none() {
            if !late && ms < 100 {
                return Ok(());
            }
            let r = Arc::new(Running {
                client: self.client,
                name: self.name.clone(),
                args: self.call.iter().map(|a| a.to_vec()).collect(),
                eval: self.eval,
                since: clock::mono_ms().saturating_sub(ms),
                obeyed: self.obeyed,
                state: AtomicU8::new(if self.wrote { WROTE } else { RUNS }),
            });
            sv.scripts.running.lock().unwrap().push(r.clone());
            self.known = Some(r);
        }
        if late && !self.busy {
            self.busy = true;
            sv.gate(gate::BUSY, true);
            let how = if self.eval { "SCRIPT KILL" } else { "FUNCTION KILL" };
            log::warn(&format!(
                "Slow script detected: still in execution after {ms} milliseconds. You can try killing the script \
                 using the {how} command. Script name is: {}.",
                text::lossy(&self.name)
            ));
        }
        if self.busy {
            net::serve_others(Pause::Waits);
            // The clock that TIME shows goes on from here. Keys still expire as of the start of the script.
            // SAFETY: the thread that runs the script is the one that is here.
            let t = unsafe { &mut *self.t };
            t.at = clock::ticks();
        }
        if self.known.as_ref().is_some_and(|k| k.state.load(SeqCst) == KILLED) {
            let e = format!("Script killed by user with {} KILL.", if self.eval { "SCRIPT" } else { "FUNCTION" });
            log::note(&e);
            return Err(e);
        }
        Ok(())
    }
    fn as_any(&mut self) -> &mut dyn std::any::Any {
        self
    }
}
fn run_of(h: &mut dyn Host) -> &mut Run {
    h.as_any().downcast_mut().expect("scripts run inside the server")
}

/// Reads a reply as `redis.call` returns it.
fn read(vm: &mut Vm, n: &Names, b: &[u8], at: &mut usize) -> Value {
    let from = *at + 1;
    let end = from + b[from..].iter().position(|c| *c == b'\r').unwrap_or(0);
    let line = &b[from..end];
    let kind = b[*at];
    *at = end + 2;
    let len = || text::int(line).unwrap_or(-1);
    let list = |vm: &mut Vm, at: &mut usize| {
        let len = len();
        if len < 0 {
            return Value::Bool(false);
        }
        let t = vm.list(len as usize);
        for i in 1..=len {
            let v = read(vm, n, b, at);
            vm.set(t, Value::Num(i as f64), v);
        }
        Value::Table(t)
    };
    match kind {
        b':' => Value::Num(text::int(line).unwrap_or(0) as f64),
        b'$' | b'=' => {
            let len = len();
            if len < 0 {
                return Value::Bool(false);
            }
            let s = &b[*at..*at + len as usize];
            *at += len as usize + 2;
            if kind == b'$' {
                return vm.string(s);
            }
            let (f, s) = (vm.string(&s[..3]), vm.string(&s[4..]));
            let t = vm.table();
            vm.set(t, n.string, s);
            vm.set(t, n.format, f);
            wrap(vm, n.verbatim, Value::Table(t))
        }
        b'+' => {
            let s = vm.string(line);
            wrap(vm, n.ok, s)
        }
        b'-' => fault(vm, n, &b[from - 1..end], true),
        b'*' | b'>' => list(vm, at),
        b'_' => Value::Nil,
        b'#' => Value::Bool(line == b"t"),
        b',' => wrap(vm, n.double, Value::Num(text::float(line).unwrap_or(f64::NAN))),
        b'(' => {
            let s = vm.string(line);
            wrap(vm, n.big, s)
        }
        b'%' => {
            let t = vm.table();
            for _ in 0..len() {
                let k = read(vm, n, b, at);
                let v = read(vm, n, b, at);
                vm.set(t, k, v);
            }
            wrap(vm, n.map, Value::Table(t))
        }
        b'~' => {
            let t = vm.table();
            for _ in 0..len() {
                let k = read(vm, n, b, at);
                vm.set(t, k, Value::Bool(true));
            }
            wrap(vm, n.set, Value::Table(t))
        }
        b'|' => {
            for _ in 0..len() * 2 {
                read(vm, n, b, at);
            }
            read(vm, n, b, at)
        }
        _ => Value::Nil,
    }
}
/// Writes what a script returned as a reply.
struct Answer<'a> {
    vm: &'a mut Vm,
    n: Names,
    /// The script chose protocol 3.
    v3: bool,
    o: &'a mut Out,
    most: usize,
}
impl Answer<'_> {
    fn write(&mut self, v: Value, depth: u32) {
        if self.o.at() > self.most {
            return;
        }
        match v {
            Value::Str(_) => self.o.bulk(self.vm.bytes(v).unwrap()),
            Value::Num(x) if x.abs() < 9.3e18 => self.o.int(x as i64),
            Value::Num(_) => self.o.int(i64::MIN),
            Value::Bool(b) if self.v3 => self.o.bool(b),
            Value::Bool(true) => self.o.int(1),
            Value::Table(_) if depth > 1000 => self.o.error("ERR reached lua stack limit"),
            Value::Table(t) => self.table(t, depth + 1),
            _ => self.o.nil(),
        }
    }
    fn pairs(&mut self, t: TabRef, depth: u32, both: bool) -> usize {
        let (mut k, mut n) = (Value::Nil, 0);
        while let Some((key, v)) = self.vm.table_next(t, k) {
            self.write(key, depth);
            if both {
                self.write(v, depth);
            }
            (k, n) = (key, n + 1);
        }
        n
    }
    fn table(&mut self, t: TabRef, depth: u32) {
        let (n, at) = (self.n, self.o.at());
        if let Some((e, counted)) = error_in(self.vm, &n, t) {
            if !counted {
                srv().failed(&text::lossy(&e));
            }
            return error(self.o, &e);
        }
        let ok = self.vm.get(t, n.ok);
        if let Some(s) = self.vm.bytes(ok) {
            self.o.raw(b"+");
            line(self.o, s);
            return self.o.raw(b"\r\n");
        }
        if let Value::Num(d) = self.vm.get(t, n.double) {
            return self.o.double(d);
        }
        if let Value::Table(m) = self.vm.get(t, n.map) {
            let n = self.pairs(m, depth, true);
            return self.o.close(at, |h| h.map(n));
        }
        if let Value::Table(m) = self.vm.get(t, n.set) {
            let n = self.pairs(m, depth, false);
            return self.o.close(at, |h| h.set(n));
        }
        let big = self.vm.get(t, n.big);
        if let Some(s) = self.vm.bytes(big) {
            let mut clean = Out::default();
            line(&mut clean, s);
            return self.o.big_number(&clean.b);
        }
        if let Value::Table(m) = self.vm.get(t, n.verbatim) {
            let (f, s) = (self.vm.get(m, n.format), self.vm.get(m, n.string));
            if let (Some(f), Some(s)) = (self.vm.bytes(f), self.vm.bytes(s)) {
                let f = String::from_utf8_lossy(f);
                return self.o.verbatim(f.get(..3).unwrap_or("txt"), s);
            }
        }
        let mut len = 0;
        loop {
            let v = self.vm.get(t, Value::Num((len + 1) as f64));
            if v.is_nil() || self.o.at() > self.most {
                break;
            }
            self.write(v, depth);
            len += 1;
        }
        self.o.close(at, |h| h.array(len));
    }
}
/// A line of the protocol cannot hold line breaks.
fn line(o: &mut Out, s: &[u8]) {
    o.b.extend(s.iter().map(|c| if matches!(c, b'\r' | b'\n') { b' ' } else { *c }));
}
fn error(o: &mut Out, e: &[u8]) {
    o.raw(b"-");
    line(o, e);
    o.raw(b"\r\n");
}
fn error_in(vm: &mut Vm, n: &Names, t: TabRef) -> Option<(Vec<u8>, bool)> {
    let e = vm.get(t, n.err);
    let e = vm.bytes(e)?.to_vec();
    Some((e, matches!(vm.get(t, n.counted), Value::Bool(true))))
}

// ---- commands

/// Keys of maps that are spread well already.
#[derive(Default)]
struct Same(u64);
impl Hasher for Same {
    fn finish(&self) -> u64 {
        self.0
    }
    fn write(&mut self, _: &[u8]) {}
    fn write_u64(&mut self, n: u64) {
        self.0 = n;
    }
}
struct Loaded {
    script: Arc<Script>,
    func: Func,
}
struct Known {
    lib: Arc<Library>,
    at: usize,
    func: Func,
}
/// The Lua states of one thread, with what they have compiled.
#[derive(Default)]
pub struct Lua {
    eval: Option<State>,
    fun: Option<State>,
    client: Option<Box<Client>>,
    scripts: HashMap<u64, Loaded, BuildHasherDefault<Same>>,
    functions: HashMap<String, Known>,
    flushed: (u64, u64),
    bytes: [u64; 2],
    /// A script ran since the last `rest`.
    ran: bool,
}
impl Drop for Lua {
    fn drop(&mut self) {
        for (m, n) in MEMORY.iter().zip(self.bytes) {
            m.fetch_sub(n, Relaxed);
        }
    }
}
impl Lua {
    /// Compiles a script and makes it known to all threads.
    fn compile(&mut self, body: &[u8], keep: bool) -> Res<Loaded> {
        let all = &srv().scripts;
        let sha = sha1(body);
        let st = self.eval.get_or_insert_with(|| State::new(false));
        let known = all.find(&sha);
        let (says, head) = match &known {
            Some(s) => (s.says, s.head),
            None => first_line(body)?,
        };
        let func = st.vm.compile("@user_script", &body[head..]).map_err(|e| {
            let e = st.vm.error_text(&e);
            Fail::from(format!("ERR Error compiling script (new function): {}", text::lossy(&e)))
        })?;
        let script = all.add(Script {
            sha,
            body: body.to_vec(),
            says,
            head,
            kept: AtomicBool::new(keep),
            used: AtomicU64::new(clock::now_ms()),
            dead: AtomicBool::new(false),
        });
        Ok(Loaded { script, func })
    }
    /// Frees what the last scripts left, when none ran for a while.
    fn rest(&mut self) {
        /// More than this is not collected here, where clients wait.
        const LARGE: usize = 2 << 20;
        if std::mem::take(&mut self.ran) {
            return;
        }
        let garbage = |s: &Option<State>| s.as_ref().map_or(0, |s| s.vm.garbage());
        let mut old = vec![];
        if garbage(&self.eval) > LARGE {
            self.scripts.clear();
            old.extend(self.eval.take());
        }
        if garbage(&self.fun) > LARGE {
            self.functions.clear();
            old.extend(self.fun.take());
        }
        for s in [&mut self.eval, &mut self.fun].into_iter().flatten() {
            if s.vm.garbage() > 64 << 10 {
                s.vm.rest();
            }
        }
        if !old.is_empty() {
            srv().scripts.old.lock().unwrap().append(&mut old);
            srv().store.tidy.wake();
        }
        self.count();
    }
    /// Forgets what was compiled when it was flushed.
    fn refresh(&mut self) {
        let all = &srv().scripts;
        let n = (all.flushed.load(Relaxed), all.libs_flushed.load(Relaxed));
        if self.flushed.0 != n.0 {
            self.scripts.clear();
            self.eval = None;
        }
        if self.flushed.1 != n.1 {
            self.functions.clear();
            self.fun = None;
        }
        self.flushed = n;
    }
    fn eval(&mut self, c: &mut Ctx, a: Args, by_sha: bool, read_only: bool) -> Res {
        let n = count_keys(a, NOT_INT)?;
        self.refresh();
        let lower;
        let what = if by_sha {
            lower = a[1].to_ascii_lowercase();
            &lower[..]
        } else {
            a[1]
        };
        let h = c.s.key(what).h;
        let same = |l: &Loaded| if by_sha { l.script.sha == what } else { l.script.body == what };
        if !self.scripts.get(&h).is_some_and(|l| same(l) && !l.script.dead.load(Relaxed)) {
            let l = match by_sha {
                true => self.compile(&c.sv.scripts.find(what).ok_or(NO_SCRIPT)?.body, false)?,
                false => self.compile(what, false)?,
            };
            if self.scripts.len() >= 2 * TEMPORARY {
                let vm = &mut self.eval.as_mut().unwrap().vm;
                self.scripts.drain().for_each(|x| vm.release(x.1.func));
            }
            if let Some(x) = self.scripts.insert(h, l) {
                self.eval.as_mut().unwrap().vm.release(x.func);
            }
        }
        let l = &self.scripts[&h];
        if l.script.used.load(Relaxed) + 1000 < c.now {
            l.script.used.store(c.now, Relaxed);
        }
        let st = self.eval.as_mut().unwrap();
        let mut r = prepare(c, l.script.says, read_only, st.names)?;
        (r.eval, r.name) = (true, l.script.sha.to_vec());
        let (keys, args) = (st.strings(&a[3..3 + n]), st.strings(&a[3 + n..]));
        st.vm.set_global("KEYS", keys);
        st.vm.set_global("ARGV", args);
        let sc = self.client.get_or_insert_with(|| Box::new(Client::inner(state::SCRIPT)));
        let r = run(c, a, st, sc, &l.func, &[], r);
        self.count();
        r
    }
    fn fcall(&mut self, c: &mut Ctx, a: Args, read_only: bool) -> Res {
        self.refresh();
        let name = text::lossy(a[1]).to_lowercase();
        if !self.functions.get(&name).is_some_and(|f| !f.lib.dead.load(Relaxed)) {
            let lib = c.sv.scripts.libs.read().unwrap().names.get(&name).map(|x| x.0.clone());
            self.adopt(lib.ok_or("ERR Function not found")?)?;
        }
        let n = count_keys(a, "ERR Bad number of keys provided".into())?;
        let f = &self.functions[&name];
        let about = &f.lib.functions[f.at];
        let st = self.fun.as_mut().unwrap();
        let mut r = prepare(c, about.says, read_only, st.names)?;
        r.name = about.name.clone().into_bytes();
        let args = [st.strings(&a[3..3 + n]), st.strings(&a[3 + n..])];
        let sc = self.client.get_or_insert_with(|| Box::new(Client::inner(state::SCRIPT)));
        let r = run(c, a, st, sc, &f.func, &args, r);
        self.count();
        r
    }
    /// Loads a library that another thread has checked already.
    fn adopt(&mut self, lib: Arc<Library>) -> Res {
        let (_, funcs) = self.library(&lib.code, 0)?;
        self.keep(lib, funcs);
        Ok(())
    }
    fn keep(&mut self, lib: Arc<Library>, funcs: Vec<(Function, Func)>) {
        let vm = &mut self.fun.as_mut().unwrap().vm;
        let old = self.functions.extract_if(|_, f| f.lib.dead.load(Relaxed));
        old.for_each(|x| vm.release(x.1.func));
        for (f, func) in funcs {
            if let Some(at) = lib.functions.iter().position(|x| x.name == f.name) {
                let k = Known { lib: lib.clone(), at, func };
                if let Some(x) = self.functions.insert(f.name.to_lowercase(), k) {
                    vm.release(x.func);
                }
            }
        }
        self.count();
    }
    fn drop_funcs(&mut self, funcs: Vec<(Function, Func)>) {
        let vm = &mut self.fun.as_mut().unwrap().vm;
        funcs.into_iter().for_each(|f| vm.release(f.1));
    }
    /// Runs the code of a library, which registers its functions.
    fn library(&mut self, code: &[u8], limit: u64) -> Result<(Library, Vec<(Function, Func)>), String> {
        let (name, head) = library_line(code)?;
        let st = self.fun.get_or_insert_with(|| State::new(true));
        let f = st
            .vm
            .compile("@user_function", &code[head..])
            .map_err(|e| format!("ERR Error compiling function: {}", text::lossy(&st.vm.error_text(&e))))?;
        let mut r = Run::new(st.names);
        r.lib = Some(Loading { limit, functions: vec![] });
        st.loading(true);
        let got = st.vm.call(&f, &[], &mut r);
        st.loading(false);
        st.vm.release(f);
        let funcs = r.lib.unwrap().functions;
        let e = match got {
            Err(e) => {
                let (e, _) = st.failure(e, None);
                format!("ERR Error registering functions: {}", text::lossy(&e))
            }
            Ok(_) if funcs.is_empty() => "ERR No functions registered".into(),
            Ok(_) => {
                let functions =
                    funcs.iter().map(|(f, _)| Function { name: f.name.clone(), about: f.about.clone(), says: f.says });
                let functions = functions.collect();
                return Ok((Library { name, code: code.to_vec(), functions, dead: AtomicBool::new(false) }, funcs));
            }
        };
        self.drop_funcs(funcs);
        Err(e)
    }
    /// Checks libraries by loading each of them.
    fn libraries(&mut self, codes: &[Vec<u8>]) -> Result<Vec<Arc<Library>>, String> {
        let mut new = vec![];
        for code in codes {
            let (lib, funcs) = self.library(code, 0)?;
            self.drop_funcs(funcs);
            new.push(Arc::new(lib));
        }
        Ok(new)
    }
    /// Keeps the statistics about memory up to date.
    fn count(&mut self) {
        for (i, s) in [&self.eval, &self.fun].into_iter().enumerate() {
            let (now, old) = (s.as_ref().map_or(0, |s| s.vm.memory_used() as u64), self.bytes[i]);
            if now.abs_diff(old) > 1024 {
                MEMORY[i].fetch_add(now.wrapping_sub(old), Relaxed);
                self.bytes[i] = now;
            }
        }
    }
}
fn count_keys(a: Args, bad: Fail) -> Res<usize> {
    match text::int(a[2]) {
        None => Err(bad),
        Some(n) if n > a.len() as i64 - 3 => Err("ERR Number of keys can't be greater than number of args".into()),
        Some(n) if n < 0 => Err("ERR Number of keys can't be negative".into()),
        Some(n) => Ok(n as usize),
    }
}
/// Checks whether a script may run now at all.
fn prepare(c: &mut Ctx, s: u32, read_only: bool, names: Names) -> Res<Run> {
    let sv = c.sv;
    let obeyed = c.me.flags & state::PRIMARY != 0;
    let replica = sv.has(gate::REPLICA);
    let stale = replica && !config::REPLICA_STALE.on() && !crate::link::linked();
    let told = s & says::NOTHING == 0;
    let has = |f: u32| told && s & f != 0;
    if stale && !has(says::ALLOW_STALE) {
        return Err(if told {
            "MASTERDOWN Link with MASTER is down, replica-serve-stale-data is set to 'no' and 'allow-stale' flag is \
             not set on the script."
                .into()
        } else {
            crate::gate::STALE.into()
        });
    }
    if told {
        if has(says::NO_CLUSTER) && crate::config::CLUSTER.on() {
            return Err("ERR Can not run script on cluster, 'no-cluster' flag is set.".into());
        }
        if !has(says::NO_WRITES) {
            if replica && sv.read_only() && !obeyed {
                return Err("READONLY Can not run script with write flag on readonly replica".into());
            }
            if sv.has(gate::DISK) && !obeyed && save::disk_error().is_some() {
                return Err(
                    "MISCONF Valkey is configured to save RDB snapshots, but it's currently unable to persist \
                            to disk. Writable scripts are blocked. Use 'no-writes' flag for read only scripts."
                        .into(),
                );
            }
            if read_only {
                return Err("ERR Can not execute a script with write flag using *_ro command.".into());
            }
            if sv.has(gate::MIN_REPLICAS) && !repl::enough_replicas() {
                return Err(crate::gate::FEW.into());
            }
        }
        if c.t.full() && !obeyed && !has(says::ALLOW_OOM | says::NO_WRITES) {
            return Err(
                "OOM allow-oom flag is not set on the script, can not run it when used memory > 'maxmemory'".into()
            );
        }
    }
    let mut r = Run::new(names);
    r.obeyed = obeyed;
    r.read_only = read_only || has(says::NO_WRITES);
    r.allow_oom = has(says::ALLOW_OOM);
    Ok(r)
}
fn run(c: &mut Ctx, a: Args, st: &mut State, sc: &mut Client, f: &Func, args: &[Value], mut r: Run) -> Res {
    (sc.id, sc.db) = (c.me.id, c.me.db);
    r.client = c.me.id;
    if !Arc::ptr_eq(&sc.user, &c.me.user) {
        sc.user = c.me.user.clone();
    }
    const SAME: u32 = state::PRIMARY
        | state::NO_LOOP
        | state::TRACKING
        | state::BCAST
        | state::OPT_IN
        | state::OPT_OUT
        | state::CACHING
        | state::READONLY
        | state::NO_TOUCH
        | state::ASKING;
    sc.flags = state::SCRIPT | state::NO_BLOCK | c.me.flags & SAME;
    sc.gate.0 = c.me.gate.0 & Gate::RULES;
    if c.me.cache.is_some() || sc.cache.is_some() {
        sc.cache = c.me.cache.clone();
    }
    if sc.gate.0 != 0 {
        // The log of refused commands shows the client that called the script.
        c.me.show();
    }
    sc.out.v3 = false;
    // Only what the commands changed goes to the log and to replicas.
    c.send_nothing();
    // SAFETY: the request lives until this function returns, and `r` ends before.
    r.call = a.iter().map(|x| unsafe { std::mem::transmute::<&[u8], &'static [u8]>(x) }).collect();
    (r.t, r.c) = (c.t as *mut Thread, sc as *mut Client);
    c.t.depth += 1;
    let got = st.vm.call(f, args, &mut r);
    c.t.depth -= 1;
    r.end();
    let v3 = sc.out.v3;
    sc.out.b.clear();
    if sc.out.b.capacity() > 1 << 20 {
        sc.out.b = vec![];
    }
    let (e, counted) = match got {
        Ok(v) => {
            let v = v.first().copied().unwrap_or(Value::Nil);
            let n = st.names;
            let error = if let Value::Table(t) = v { error_in(&mut st.vm, &n, t) } else { None };
            match error {
                Some(e) => e,
                None => {
                    let from = c.out.at();
                    let most = from + config::MAX_BULK.size().max(64 << 20);
                    Answer { vm: &mut st.vm, n, v3, o: &mut c.out, most }.write(v, 0);
                    if c.out.at() > most {
                        c.out.b.truncate(from);
                        return Err("ERR the reply of the script is too large".into());
                    }
                    return Ok(());
                }
            }
        }
        Err(e) => st.failure(e, Some(&r.name)),
    };
    match String::from_utf8(e) {
        Ok(e) if !counted => Err(e.into()),
        e => {
            // The command that failed is in the statistics already.
            let e = e.map_or_else(|e| e.into_bytes(), String::into_bytes);
            error(&mut c.out, &e);
            Ok(())
        }
    }
}
fn with_lua<R>(c: &mut Ctx, f: impl FnOnce(&mut Ctx, &mut Lua) -> Res<R>) -> Res<R> {
    if c.me.flags & state::SCRIPT != 0 {
        return Err("ERR A script cannot run another script".into());
    }
    let mut l = c.t.lua.take().unwrap_or_default();
    l.ran = true;
    let r = f(c, &mut l);
    c.t.lua = Some(l);
    r
}
/// EVAL, EVALSHA and their forms that only read.
pub fn eval(c: &mut Ctx, a: Args, by_sha: bool, read_only: bool) -> Res {
    if by_sha && a[1].len() != 40 {
        return Err(NO_SCRIPT);
    }
    with_lua(c, |c, l| l.eval(c, a, by_sha, read_only))
}
pub fn fcall(c: &mut Ctx, a: Args, read_only: bool) -> Res {
    with_lua(c, |c, l| l.fcall(c, a, read_only))
}
/// SCRIPT LOAD.
pub fn load(c: &mut Ctx, body: &[u8]) -> Res<[u8; 40]> {
    with_lua(c, |_, l| {
        l.refresh();
        let x = l.compile(body, true)?;
        l.eval.as_mut().unwrap().vm.release(x.func);
        Ok(x.script.sha)
    })
}
/// FUNCTION LOAD. Returns the name of the library.
pub fn load_library(c: &mut Ctx, code: &[u8], replace: bool) -> Res<String> {
    let limit = if c.me.flags & state::PRIMARY != 0 { 0 } else { LOAD_MS };
    let (name, _) = library_line(code)?;
    if !replace && c.sv.scripts.libs.read().unwrap().all.contains_key(&name) {
        return Err(format!("ERR Library '{name}' already exists").into());
    }
    with_lua(c, |c, l| {
        l.refresh();
        let (lib, funcs) = l.library(code, limit)?;
        let lib = Arc::new(lib);
        let done = c.sv.scripts.libs.write().unwrap().put(lib.clone(), replace);
        match done {
            Ok(old) => {
                old.iter().for_each(|o| o.dead.store(true, SeqCst));
                l.keep(lib, funcs)
            }
            Err(e) => {
                l.drop_funcs(funcs);
                return Err(e.into());
            }
        }
        Ok(name)
    })
}
#[derive(Clone, Copy, PartialEq)]
pub enum Policy {
    Append,
    Replace,
    Flush,
}
/// FUNCTION RESTORE: all of these libraries, or none.
pub fn restore(c: &mut Ctx, codes: &[Vec<u8>], how: Policy) -> Res {
    with_lua(c, |c, l| {
        l.refresh();
        let new = l.libraries(codes)?;
        Ok(c.sv.scripts.take_in(new, how)?)
    })
}

/// `redis.register_function`, while a library loads.
fn register(vm: &mut Vm, h: &mut dyn Host, a: lua::Args) -> lua::Res {
    let r = run_of(h);
    let n = r.names;
    let Some(l) = &mut r.lib else {
        return Err(raise(vm, h, "redis.register_function can only be called on FUNCTION LOAD command"));
    };
    let got = match a.len() {
        1 => by_name(vm, vm.arg(a, 0)),
        2 => match (bytes_of(vm, vm.arg(a, 0)), vm.arg(a, 1)) {
            (None, _) => Err("first argument to redis.register_function must be a string"),
            (Some(name), f @ (Value::Func(_) | Value::Native(_))) => Ok((name, None, 0, f)),
            _ => Err("second argument to redis.register_function must be a function"),
        },
        _ => Err("wrong number of arguments to redis.register_function"),
    };
    let got = got.and_then(|x| {
        if !name_ok(&x.0) {
            return Err(&BAD_NAME[4..]);
        }
        let name = text::lossy(&x.0);
        if l.functions.iter().any(|f| f.0.name == name) {
            return Err("Function already exists in the library");
        }
        Ok((Function { name, about: x.1, says: x.2 }, x.3))
    });
    match got {
        Err(e) => Err(LuaError { value: fault(vm, &n, e.as_bytes(), false), fatal: false }),
        Ok((f, v)) => {
            let v = vm.pin(v);
            l.functions.push((f, v));
            Ok(())
        }
    }
}
type Named = (Vec<u8>, Option<Vec<u8>>, u32, Value);
fn by_name(vm: &mut Vm, t: Value) -> Result<Named, &'static str> {
    let Value::Table(t) = t else {
        return Err("calling redis.register_function with a single argument is only applicable to Lua table \
                    (representing named arguments).");
    };
    let (mut name, mut about, mut flags, mut f) = (None, None, 0, None);
    let mut at = Value::Nil;
    while let Some((k, v)) = vm.table_next(t, at) {
        at = k;
        let Some(k) = bytes_of(vm, k) else {
            return Err("named argument key given to redis.register_function is not a string");
        };
        match k.to_ascii_lowercase().as_slice() {
            b"function_name" => {
                let e = "function_name argument given to redis.register_function must be a string";
                name = Some(bytes_of(vm, v).ok_or(e)?);
            }
            b"description" => {
                let e = "description argument given to redis.register_function must be a string";
                about = Some(bytes_of(vm, v).ok_or(e)?);
            }
            b"callback" if matches!(v, Value::Func(_) | Value::Native(_)) => f = Some(v),
            b"callback" => return Err("callback argument given to redis.register_function must be a function"),
            b"flags" => {
                let Value::Table(l) = v else {
                    return Err(
                        "flags argument to redis.register_function must be a table representing function flags",
                    );
                };
                for i in 1.. {
                    let v = vm.get(l, Value::Num(i as f64));
                    if v.is_nil() {
                        break;
                    }
                    let s = vm.bytes(v).map(|b| b.to_ascii_lowercase()).ok_or("unknown flag given")?;
                    flags |= says::NAMES.iter().find(|x| x.0.as_bytes() == s).ok_or("unknown flag given")?.1;
                }
            }
            _ => return Err("unknown argument given to redis.register_function"),
        }
    }
    let name = name.ok_or("redis.register_function must get a function name argument")?;
    Ok((name, about, flags, f.ok_or("redis.register_function must get a callback argument")?))
}
