//! Runs the same scripts through this crate and through a real server, and prints the differences.
//! `diff <valkey-server>` compares, `diff <valkey-server> bench` measures. Start it in its own
//! network namespace: `unshare -n sh -c 'ip link set lo up; diff /path/valkey-server'`.

use densor_lua::redis::{Reply, from_lua};
use densor_lua::{Limits, NoHost, Value, Vm};
use std::io::{BufRead, BufReader, Read, Write};
use std::net::TcpStream;
use std::time::Instant;

const PORT: &str = "7997";
/// Joins the results, or the error, of one expression to text.
const SHOW: &str = "local function s(...) local r={} for i=1,select('#',...) do r[i]=tostring((select(i,...))) end return table.concat(r,'|') end ";

/// One expression per line.
const EXPRS: &str = include_str!("exprs.txt");
/// Code whose load or run result is compared, one per line. `\n` stands for a line break.
const CODE: &str = include_str!("code.txt");
/// Whole scripts, separated by lines of dashes.
const SCRIPTS: &str = include_str!("scripts.txt");

struct Oracle(BufReader<TcpStream>);

impl Oracle {
    fn eval(&mut self, src: &str) -> Reply {
        let mut req = format!("*3\r\n$4\r\nEVAL\r\n${}\r\n", src.len()).into_bytes();
        req.extend_from_slice(src.as_bytes());
        req.extend_from_slice(b"\r\n$1\r\n0\r\n");
        self.0.get_mut().write_all(&req).expect("oracle takes the script");
        self.reply()
    }
    fn reply(&mut self) -> Reply {
        let mut line = Vec::new();
        self.0.read_until(b'\n', &mut line).expect("oracle answers");
        let body = line[1..line.len() - 2].to_vec();
        let n = String::from_utf8_lossy(&body).parse::<i64>().unwrap_or(0);
        match line[0] {
            b'+' => Reply::Status(body),
            b'-' => Reply::Error(body),
            b':' => Reply::Int(n),
            b'$' if n < 0 => Reply::Nil,
            b'$' => {
                let mut b = vec![0; n as usize + 2];
                self.0.read_exact(&mut b).expect("oracle sends the whole string");
                b.truncate(n as usize);
                Reply::Bulk(b)
            }
            _ if n < 0 => Reply::Nil,
            _ => Reply::Array((0..n).map(|_| self.reply()).collect()),
        }
    }
}

/// The same sandbox as the server: unknown globals raise, globals are read-only.
fn sandbox() -> Vm {
    let mut vm = Vm::new(Limits::default());
    let (g, m) = (vm.globals(), vm.table());
    let missing = vm.native(
        |vm, _, a| {
            let k = vm.arg_str(a, 1)?;
            let k = String::from_utf8_lossy(vm.bytes(Value::Str(k)).unwrap_or_default()).into_owned();
            Err(vm.error(format!("Script attempted to access nonexistent global variable '{k}'")))
        },
        &[],
    );
    for name in ["setfenv", "getfenv"] {
        vm.set_global(name, Value::Nil);
    }
    let mut k = Value::Nil;
    while let Some((key, v)) = vm.table_next(g, k) {
        if let Value::Table(t) = v {
            vm.set_readonly(t, true);
        }
        k = key;
    }
    vm.set_name(m, "__index", missing);
    vm.set_metatable(g, Some(m));
    vm.set_readonly(g, true);
    vm
}

fn ours(vm: &mut Vm, src: &str) -> Reply {
    let r = vm.compile("@user_script", src.as_bytes()).and_then(|f| {
        let r = vm.call(&f, &[], &mut NoHost);
        vm.release(f);
        r
    });
    match r {
        Ok(v) => from_lua(vm, v.first().copied().unwrap_or_default(), 2),
        Err(e) => Reply::Error(vm.error_text(&e)),
    }
}

/// Removes what the server adds around an error text.
fn plain(r: Reply) -> Reply {
    let Reply::Error(e) = r else { return r };
    let s = String::from_utf8_lossy(&e).into_owned();
    let s = s.strip_prefix("ERR ").unwrap_or(&s);
    let s = s.strip_prefix("Error compiling script (new function): ").unwrap_or(s);
    Reply::Error(s.split(" script: ").next().unwrap_or(s).as_bytes().to_vec())
}

fn show(r: &Reply) -> String {
    let s = match r {
        Reply::Bulk(b) => String::from_utf8_lossy(b).into_owned(),
        Reply::Error(b) => format!("ERROR {}", String::from_utf8_lossy(b)),
        r => format!("{r:?}"),
    };
    s.replace('\n', "\\n")
}

fn compare(oracle: &mut Oracle) {
    let mut vm = sandbox();
    let mut list: Vec<(String, String)> = Vec::new();
    for e in EXPRS.lines().filter(|l| !l.is_empty()) {
        list.push((e.into(), format!("{SHOW}return s(pcall(function() return {e} end))")));
    }
    for c in CODE.lines().filter(|l| !l.is_empty()) {
        let c = c.replace("\\n", "\n");
        let load = "local f,e=loadstring(c,'@x') if not f then return e end return s(pcall(f))";
        list.push((c.clone(), format!("{SHOW}local c=[==[{c}]==] {load}")));
        list.push((c.clone(), c));
    }
    list.extend(SCRIPTS.split("\n----\n").map(|s| (s.into(), s.replacen("--SHOW", SHOW, 1))));
    let mut bad = 0;
    for (name, src) in &list {
        let (a, b) = (ours(&mut vm, src), plain(oracle.eval(src)));
        if a != b {
            bad += 1;
            let (a, b) = (show(&a), show(&b));
            let at = a.bytes().zip(b.bytes()).take_while(|(x, y)| x == y).count().saturating_sub(12);
            let cut = |s: &str| s.chars().skip(at).take(90).collect::<String>();
            println!("{}\n  ours   {}\n  oracle {}", name.chars().take(70).collect::<String>(), cut(&a), cut(&b));
        }
    }
    println!("{} scripts, {bad} differ", list.len());
}

fn bench(oracle: &mut Oracle) {
    let mut vm = Vm::new(Limits::default());
    let list = [
        ("fib(27)", "local function f(n) if n<2 then return n end return f(n-1)+f(n-2) end return f(27)"),
        ("table writes", "local t={} for i=1,1000000 do t[i]=i end for i=1,1000000 do t[i]=t[i]*2 end return #t"),
        ("table.concat", "local t={} for i=1,200000 do t[#t+1]='item'..i end return #table.concat(t,',')"),
        ("fields", "local o={x=1,y=2} for i=1,2000000 do o.x=o.x+o.y end return o.x"),
        (
            "pairs",
            "local t={} for i=1,1000 do t['k'..i]=i end local n=0 for r=1,500 do for k,v in pairs(t) do n=n+v end end return n",
        ),
        ("gsub", "local s=('hello world '):rep(20000) return #(s:gsub('%w+',string.upper))"),
        (
            "json",
            "local s=cjson.encode({a={1,2,3},b='text',c={d=1.5}}) for i=1,50000 do s=cjson.encode(cjson.decode(s)) end return s",
        ),
        ("sort", "local t={} for i=1,100000 do t[i]=math.random(1000000) end table.sort(t) return t[1]"),
    ];
    for (name, src) in list {
        let f = vm.compile("@user_script", src.as_bytes()).unwrap_or_else(|_| panic!("{name} compiles"));
        let best = |run: &mut dyn FnMut()| {
            let one = |run: &mut dyn FnMut()| {
                let t = Instant::now();
                run();
                t.elapsed().as_secs_f64() * 1e3
            };
            (0..7).map(|_| one(run)).fold(f64::MAX, f64::min)
        };
        let a = best(&mut || drop(vm.call(&f, &[], &mut NoHost).map_err(|_| panic!("{name} runs"))));
        let b = best(&mut || drop(oracle.eval(src)));
        println!("{name:14} ours {a:8.2} ms   oracle {b:8.2} ms");
    }
    let f = vm.compile("@user_script", b"return 1").unwrap_or_else(|_| panic!("compiles"));
    let t = Instant::now();
    let n = (0..1_000_000).filter(|_| vm.call(&f, &[], &mut NoHost).is_ok_and(|r| r.len() == 1)).count();
    println!("return 1       {:.0} ns per call ({n} calls)", t.elapsed().as_secs_f64() * 1e9 / n as f64);
}

fn main() {
    let args: Vec<String> = std::env::args().collect();
    let dir = std::env::temp_dir();
    let mut server = std::process::Command::new(&args[1])
        .args(["--port", PORT, "--bind", "127.0.0.1", "--save", "", "--appendonly", "no", "--dir"])
        .arg(&dir)
        // Redis refuses to start with a locale that the machine does not have.
        .env("LC_ALL", "C")
        .stdout(std::process::Stdio::null())
        .spawn()
        .expect("oracle starts");
    let mut link = None;
    for _ in 0..100 {
        std::thread::sleep(std::time::Duration::from_millis(50));
        link = TcpStream::connect(format!("127.0.0.1:{PORT}")).ok();
        if link.is_some() {
            break;
        }
    }
    let link = link.expect("oracle listens");
    link.set_nodelay(true).expect("socket option");
    let mut oracle = Oracle(BufReader::new(link));
    if args.get(2).is_some_and(|a| a == "bench") {
        bench(&mut oracle)
    } else {
        compare(&mut oracle)
    }
    let _ = server.kill();
    let _ = server.wait();
}
