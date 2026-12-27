//! Commands for scripts and functions.
use super::admin::{help_lines, no_sub};
use super::{List, is};
use crate::exec::{Args, Ctx, Fail, Res};
use crate::script::{self, Policy, says};
use crate::{save, text};
use densor_rdb as rdb;

fn shown(c: &mut Ctx, a: Args) {
    // MONITOR shows a script before the commands it runs.
    super::admin::show(c.t, c.me, c.cmd, a)
}
pub const LIST: List = &[
    ("eval", |c, a| {
        shown(c, a);
        script::eval(c, a, false, false)
    }),
    ("eval_ro", |c, a| {
        shown(c, a);
        script::eval(c, a, false, true)
    }),
    ("evalsha", |c, a| {
        shown(c, a);
        script::eval(c, a, true, false)
    }),
    ("evalsha_ro", |c, a| {
        shown(c, a);
        script::eval(c, a, true, true)
    }),
    ("fcall", |c, a| {
        shown(c, a);
        script::fcall(c, a, false)
    }),
    ("fcall_ro", |c, a| {
        shown(c, a);
        script::fcall(c, a, true)
    }),
    ("script", |c, _| Err(no_sub(c.cmd))),
    ("script|load", |c, a| {
        let sha = script::load(c, a[2])?;
        c.out.bulk(&sha);
        Ok(())
    }),
    ("script|exists", |c, a| {
        c.out.array(a.len() - 2);
        a[2..].iter().for_each(|s| c.out.int(c.sv.scripts.find(s).is_some() as i64));
        Ok(())
    }),
    ("script|show", |c, a| {
        let s = c.sv.scripts.find(a[2]).ok_or("NOSCRIPT No matching script. Please use EVAL.")?;
        c.out.bulk(&s.body);
        Ok(())
    }),
    ("script|flush", |c, a| {
        if a.len() > 3 || (a.len() == 3 && !is(a[2], "sync") && !is(a[2], "async")) {
            return Err("ERR SCRIPT FLUSH only support SYNC|ASYNC option".into());
        }
        c.sv.scripts.flush();
        c.out.ok();
        Ok(())
    }),
    ("script|kill", |c, _| {
        c.sv.scripts.kill(true)?;
        c.out.ok();
        Ok(())
    }),
    ("script|debug", |c, a| {
        if is(a[2], "no") {
            c.out.ok();
            return Ok(());
        }
        if is(a[2], "yes") || is(a[2], "sync") {
            return Err("ERR The debugger for scripts is not available".into());
        }
        Err("ERR Use SCRIPT DEBUG YES/SYNC/NO".into())
    }),
    ("script|help", |c, _| {
        help_lines(
            c,
            &[
                "DEBUG (YES|SYNC|NO)",
                "    Set the debug mode for subsequent scripts executed.",
                "EXISTS <sha1> [<sha1> ...]",
                "    Return information about the existence of the scripts in the script cache.",
                "FLUSH [ASYNC|SYNC]",
                "    Flush the Lua scripts cache. Very dangerous on replicas.",
                "    When called without the optional mode argument, the behavior is determined by the",
                "    lazyfree-lazy-user-flush configuration directive. Valid modes are:",
                "    * ASYNC: Asynchronously flush the scripts cache.",
                "    * SYNC: Synchronously flush the scripts cache.",
                "KILL",
                "    Kill the currently executing Lua script.",
                "LOAD <script>",
                "    Load a script into the scripts cache without executing it.",
                "SHOW <sha1>",
                "    Show a script in the scripts cache.",
            ],
        )
    }),
    ("function", |c, _| Err(no_sub(c.cmd))),
    ("function|load", |c, a| {
        for w in &a[2..a.len() - 1] {
            if !is(w, "replace") {
                return Err(format!("ERR Unknown option given: {}", text::lossy(w)).into());
            }
        }
        let name = script::load_library(c, a[a.len() - 1], a.len() > 3)?;
        c.dirty += 1;
        c.out.text(&name);
        Ok(())
    }),
    ("function|delete", |c, a| {
        if !c.sv.scripts.delete_library(&text::lossy(a[2])) {
            return Err("ERR Library not found".into());
        }
        c.dirty += 1;
        c.out.ok();
        Ok(())
    }),
    ("function|flush", |c, a| {
        if a.len() > 3 {
            return Err(sub_syntax("flush"));
        }
        if a.len() == 3 && !is(a[2], "sync") && !is(a[2], "async") {
            return Err("ERR FUNCTION FLUSH only supports SYNC|ASYNC option".into());
        }
        c.sv.scripts.flush_libraries();
        c.dirty += 1;
        c.out.ok();
        Ok(())
    }),
    ("function|kill", |c, _| {
        c.sv.scripts.kill(false)?;
        c.out.ok();
        Ok(())
    }),
    ("function|list", list),
    ("function|stats", stats),
    ("function|dump", |c, _| {
        let mut w = rdb::Writer::fragment(save::options());
        script::libraries().iter().for_each(|l| w.function(l));
        let mut b = w.bytes().to_vec();
        b.extend((rdb::Target::Common.version() as u16).to_le_bytes());
        b.extend(rdb::crc64(0, &b).to_le_bytes());
        c.out.bulk(&b);
        Ok(())
    }),
    ("function|restore", restore),
    ("function|help", |c, _| {
        help_lines(
            c,
            &[
                "LOAD [REPLACE] <FUNCTION CODE>",
                "    Create a new library with the given library name and code.",
                "DELETE <LIBRARY NAME>",
                "    Delete the given library.",
                "LIST [LIBRARYNAME PATTERN] [WITHCODE]",
                "    Return general information on all the libraries:",
                "    * Library name",
                "    * The engine used to run the Library",
                "    * Library description",
                "    * Functions list",
                "    * Library code (if WITHCODE is given)",
                "    It also possible to get only function that matches a pattern using LIBRARYNAME argument.",
                "STATS",
                "    Return information about the current function running:",
                "    * Function name",
                "    * Command used to run the function",
                "    * Duration in MS that the function is running",
                "    If no function is running, return nil",
                "    In addition, returns a list of available engines.",
                "KILL",
                "    Kill the current running function.",
                "FLUSH [ASYNC|SYNC]",
                "    Delete all the libraries.",
                "    When called without the optional mode argument, the behavior is determined by the",
                "    lazyfree-lazy-user-flush configuration directive. Valid modes are:",
                "    * ASYNC: Asynchronously flush the libraries.",
                "    * SYNC: Synchronously flush the libraries.",
                "DUMP",
                "    Return a serialized payload representing the current libraries, can be restored using FUNCTION RESTORE command",
                "RESTORE <PAYLOAD> [FLUSH|APPEND|REPLACE]",
                "    Restore the libraries represented by the given payload, it is possible to give a restore policy to",
                "    control how to handle existing libraries (default APPEND):",
                "    * FLUSH: delete all existing libraries.",
                "    * APPEND: appends the restored libraries to the existing libraries. On collision, abort.",
                "    * REPLACE: appends the restored libraries to the existing libraries, On collision, replace the old",
                "      libraries with the new libraries (notice that even on this option there is a chance of failure",
                "      in case of functions name conflict with another library).",
            ],
        )
    }),
];
fn sub_syntax(name: &str) -> Fail {
    format!("ERR unknown subcommand or wrong number of arguments for '{name}'. Try FUNCTION HELP.").into()
}
fn list(c: &mut Ctx, a: Args) -> Res {
    let (mut code, mut name, mut i) = (false, None, 2);
    while i < a.len() {
        match () {
            _ if !code && is(a[i], "withcode") => code = true,
            _ if name.is_none() && is(a[i], "libraryname") => {
                i += 1;
                name = Some(*a.get(i).ok_or("ERR library name argument was not given")?);
            }
            _ => return Err(format!("ERR Unknown argument {}", text::lossy(a[i])).into()),
        }
        i += 1;
    }
    let libs = c.sv.scripts.libs.read().unwrap();
    let fits = |n: &str| name.is_none_or(|p| text::glob(p, n.as_bytes(), true));
    let libs: Vec<_> = libs.all.values().filter(|l| fits(&l.name)).collect();
    c.out.array(libs.len());
    for l in libs {
        c.out.map(if code { 4 } else { 3 });
        c.out.text("library_name");
        c.out.text(&l.name);
        c.out.text("engine");
        c.out.text("LUA");
        c.out.text("functions");
        c.out.array(l.functions.len());
        for f in &l.functions {
            c.out.map(3);
            c.out.text("name");
            c.out.text(&f.name);
            c.out.text("description");
            match &f.about {
                Some(s) => c.out.bulk(s),
                None => c.out.nil(),
            }
            c.out.text("flags");
            let flags: Vec<_> = says::NAMES.iter().filter(|x| f.says & x.1 != 0).collect();
            c.out.set(flags.len());
            flags.iter().for_each(|x| c.out.status(x.0));
        }
        if code {
            c.out.text("library_code");
            c.out.bulk(&l.code);
        }
    }
    Ok(())
}
fn stats(c: &mut Ctx, _: Args) -> Res {
    let running = c.sv.scripts.running.lock().unwrap();
    let r = running.iter().find(|r| !r.eval);
    if r.is_none() && !running.is_empty() {
        return Err(crate::gate::BUSY.into());
    }
    c.out.map(2);
    c.out.text("running_script");
    match r {
        None => c.out.nil(),
        Some(r) => {
            c.out.map(3);
            c.out.text("name");
            c.out.bulk(&r.name);
            c.out.text("command");
            c.out.texts(&r.args);
            c.out.text("duration_ms");
            c.out.int(r.ms() as i64);
        }
    }
    let (libs, functions, _) = script::functions();
    c.out.text("engines");
    c.out.map(1);
    c.out.text("LUA");
    c.out.map(2);
    c.out.text("libraries_count");
    c.out.count(libs);
    c.out.text("functions_count");
    c.out.count(functions);
    Ok(())
}
/// Collects the source of the libraries in a payload.
#[derive(Default)]
struct Codes(Vec<Vec<u8>>);
impl rdb::Sink for Codes {
    fn key(&mut self, _: Vec<u8>, _: rdb::Value, _: Option<u64>, _: rdb::Access) -> Result<(), rdb::Error> {
        Err(rdb::Error::Sink("given type is not a function".into()))
    }
    fn select(&mut self, _: u32) -> Result<(), rdb::Error> {
        Err(rdb::Error::Sink("given type is not a function".into()))
    }
    fn function(&mut self, code: &[u8]) -> Result<(), rdb::Error> {
        self.0.push(code.to_vec());
        Ok(())
    }
}
fn restore(c: &mut Ctx, a: Args) -> Res {
    let how = match a.get(3) {
        _ if a.len() > 4 => return Err(sub_syntax("restore")),
        None => Policy::Append,
        Some(w) if is(w, "append") => Policy::Append,
        Some(w) if is(w, "replace") => Policy::Replace,
        Some(w) if is(w, "flush") => Policy::Flush,
        _ => {
            let e = "ERR Wrong restore policy given, value should be either FLUSH, APPEND or REPLACE.";
            return Err(e.into());
        }
    };
    let bad = "ERR DUMP payload version or checksum are wrong";
    let (body, foot) = a[2].split_last_chunk::<10>().ok_or(bad)?;
    let version = u16::from_le_bytes([foot[0], foot[1]]);
    let sum = rdb::crc64(0, &a[2][..a[2].len() - 8]).to_le_bytes();
    if version == 0 || sum != foot[2..] {
        return Err(bad.into());
    }
    // As a whole file, so that the reader of files can take it. A sum of zeros is not checked.
    let head = if version >= 80 { format!("VALKEY{version:03}") } else { format!("REDIS{version:04}") };
    let file = [head.as_bytes(), body, &[255], &[0; 8]].concat();
    let mut codes = Codes::default();
    if let Err(e) = rdb::read(&mut &file[..], &mut codes, false) {
        return Err(match e {
            rdb::Error::Sink(e) => format!("ERR {e}"),
            _ => "ERR failed loading the given functions payload".into(),
        }
        .into());
    }
    script::restore(c, &codes.0, how)?;
    c.dirty += 1;
    c.out.ok();
    Ok(())
}
