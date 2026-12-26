use densor_lua::redis::{Reply, from_lua, to_lua};
use densor_lua::*;
use std::any::Any;

fn vm() -> Vm {
    Vm::new(Limits { memory: 32 << 20, ..Limits::default() })
}
/// Runs with less stack than a server thread has. Debug code needs far more.
fn deep<T: Send>(f: impl FnOnce() -> T + Send) -> T {
    let size = if cfg!(debug_assertions) { 64 << 20 } else { 1 << 20 };
    std::thread::scope(|s| std::thread::Builder::new().stack_size(size).spawn_scoped(s, f).unwrap().join().unwrap())
}
fn run_in(vm: &mut Vm, src: &str) -> Result<String, String> {
    deep(|| run_here(vm, src))
}
fn run_here(vm: &mut Vm, src: &str) -> Result<String, String> {
    let f = vm.compile("@user_script", src.as_bytes()).map_err(|e| text(vm, &e))?;
    let r = vm.call(&f, &[], &mut NoHost);
    vm.release(f);
    let r = r.map_err(|e| text(vm, &e))?;
    let mut out = Vec::new();
    for v in r {
        out.push(match v {
            Value::Num(n) => n.to_string(),
            v => vm.bytes(v).map_or(format!("{v:?}"), |b| String::from_utf8_lossy(b).into_owned()),
        });
    }
    Ok(out.join(" "))
}
fn text(vm: &Vm, e: &LuaError) -> String {
    String::from_utf8_lossy(&vm.error_text(e)).into_owned()
}
fn run(src: &str) -> Result<String, String> {
    run_in(&mut vm(), src)
}
#[track_caller]
fn ok(src: &str, want: &str) {
    assert_eq!(run(src).as_deref(), Ok(want), "{src}");
}
#[track_caller]
fn fails(src: &str, part: &str) {
    let e = run(src).expect_err(src);
    assert!(e.contains(part), "{src}: {e}");
}

#[test]
fn closures_varargs_and_loops() {
    ok("local f={} for i=1,3 do f[i]=function() i=i+1 return i end end return f[1](),f[1](),f[2]()", "2 3 3");
    ok("local function f(...) return select('#',...), ... end return f(nil,2,nil)", "3 Nil 2 Nil");
    ok("local a={} repeat local x=#a a[#a+1]=function() return x end until x>=2 return a[1](),a[3]()", "0 2");
    ok(
        "local t={} for k,v in pairs({10,20,x=1}) do t[#t+1]=tostring(k)..v end return table.concat(t,',')",
        "110,220,x1",
    );
    ok("local function f(n) if n==0 then return 'done' end return f(n-1) end return f(1000000)", "done");
    ok("local a,b,c=(function() return 1,2,3 end)() return c,b,a", "3 2 1");
}

#[test]
fn coroutines() {
    ok("local c=coroutine.wrap(function(a) local b=coroutine.yield(a+1) return b*2 end) return c(1),c(10)", "2 20");
    ok(
        "local c=coroutine.create(function() error('x') end) local ok,e=coroutine.resume(c) return tostring(ok),e,coroutine.status(c),select(2,coroutine.resume(c))",
        "false user_script:1: x dead cannot resume dead coroutine",
    );
    ok("local x=1 local c=coroutine.wrap(function() x=x+1 coroutine.yield() x=x+1 end) c() c() return x", "3");
    ok(
        "local n=0 for v in coroutine.wrap(function() for i=1,1000 do coroutine.yield(i) end end) do n=n+v end return n",
        "500500",
    );
    fails("coroutine.yield(1)", "attempt to yield across metamethod/C-call boundary");
    ok(
        "local c=coroutine.wrap(function() return pcall(function() coroutine.yield(1) end) end) return select(2,c())",
        "attempt to yield across metamethod/C-call boundary",
    );
    ok(
        "local up local c=coroutine.wrap(function() local v=5 up=function() v=v+1 return v end coroutine.yield() return v end) c() up() return c(), up()",
        "6 7",
    );
    ok(
        "return tostring(coroutine.running()), coroutine.wrap(function() return type(coroutine.running()) end)()",
        "nil thread",
    );
}

#[test]
fn garbage_is_collected() {
    let mut vm = vm();
    run_in(&mut vm, "return 1").unwrap();
    vm.collect_garbage();
    let before = vm.memory_used();
    let src = "for i=1,300000 do local a,b={},{} a.b=b b.a=a a.f=function() return b end a.s='x'..i end
        for i=1,2000 do coroutine.wrap(function() coroutine.yield() end)() end return 1";
    run_in(&mut vm, src).unwrap();
    vm.collect_garbage();
    assert!(vm.memory_used() < before + 20_000, "{} -> {}", before, vm.memory_used());
    // The same in a quiet moment, which also gives back the room that the garbage took.
    for _ in 0..3 {
        run_in(&mut vm, src).unwrap();
        assert!(vm.garbage() > 0);
        vm.rest();
        assert!(vm.memory_used() < before + 20_000 && vm.garbage() == 0, "{} -> {}", before, vm.memory_used());
        let later =
            "local t={} for i=1,3000 do t['k'..i]={i} end local n=0 for _,v in pairs(t) do n=n+v[1] end return n";
        assert_eq!(run_in(&mut vm, later).unwrap(), "4501500");
    }
    ok(
        "local w=setmetatable({},{__mode='v'}) w[1]={} w[2]='s' w.x={} collectgarbage() return tostring(w[1]),w[2],tostring(w.x)",
        "nil s nil",
    );
    ok(
        "local w=setmetatable({},{__mode='k'}) w[{}]=1 local k={} w[k]=2 collectgarbage() local n=0 for _ in pairs(w) do n=n+1 end return n,w[k]",
        "1 2",
    );
    ok(
        "local t={} for i=1,200 do t[i]=tostring(i)..('y'):rep(50) end for i=1,50 do collectgarbage() end return #t[200], t[7]:sub(1,2)",
        "53 7y",
    );
}

#[test]
fn environments_and_upvalues() {
    ok(
        "local f=function() return z end setfenv(f,{z=5}) return f(),tostring(getfenv(f)==_G),tostring(getfenv(1)==_G)",
        "5 false true",
    );
    fails("setfenv(type,{})", "'setfenv' cannot change environment of given object");
    fails("getfenv(50)", "bad argument #1 to 'getfenv' (invalid level)");
    let src = "local r=0 for x=1,50 do for y=1,3 do (function() r=r+x end)() collectgarbage()
        local t={} for i=1,20 do t[i]=function() return i end end end end return r";
    ok(src, "3825");
}

#[test]
fn keys() {
    fails("local t={1,x=1} t.x=nil t[nil]=1", "index is nil");
    fails("return {1,[...]=2}", "index is nil");
    let src = "local k=('k'):rep(100) local t={[k]=1} for x in pairs(t) do return tostring(x==k),t[('k'):rep(100)] end";
    ok(src, "true 1");
}

#[test]
fn replies_have_an_end() {
    let mut vm = vm();
    let f = vm.compile("@user_script", b"local t={} for i=1,60 do t={t,t} end return t").unwrap();
    let v = vm.call(&f, &[], &mut NoHost).unwrap();
    assert!(matches!(from_lua(&mut vm, v[0], 3), Reply::Error(_)));
}

#[test]
fn hostile_input_gives_errors() {
    let deep = |a: &str, n: usize, b: &str| format!("return {}1{}", a.repeat(n), b.repeat(n));
    for src in [deep("(", 100_000, ")"), deep("{", 100_000, "}"), deep("- ", 100_000, ""), deep("not ", 100_000, "")] {
        assert!(run(&src).unwrap_err().contains("chunk has too many syntax levels"));
    }
    assert!(run(&"do ".repeat(100_000)).unwrap_err().contains("too many syntax levels"));
    fails(&format!("return {}1", "'a'..".repeat(300)), "too many syntax levels");
    fails("return ('x'):rep(1e10)", "not enough memory");
    fails("local t={} for i=1,1e9 do t[i]=i end", "not enough memory");
    fails("local s='x' while true do s=s..s end", "not enough memory");
    fails("local t={} for i=1,1e4 do t[i]=('x'):rep(1e4) end return table.concat(t)", "not enough memory");
    fails("return (('x'):rep(1e5):gsub('x',('y'):rep(1e5)))", "not enough memory");
    fails("local function f() return 1+f() end return f()", "stack overflow");
    ok("local function f() return pcall(f) end return type(f())", "boolean");
    ok(
        "local t=setmetatable({},{}) getmetatable(t).__index=function(t,k) return t[k+1] end return tostring((pcall(function() return t[1] end)))",
        "false",
    );
    fails("return ('a'):rep(5000):find(('a?'):rep(5000)..'b')", "pattern too complex");
    fails("return ('x'):find(('('):rep(40))", "too many captures");
    fails("local t={} t=cjson.decode(('['):rep(1e6))", "too many nested data structures");
    ok("cjson.decode_max_depth(1e9) return tostring((pcall(cjson.decode,('['):rep(1e6))))", "false");
    ok(
        "cjson.encode_max_depth(1e9) local t={} for i=1,1e5 do t={t} end return tostring((pcall(cjson.encode,t)))",
        "false",
    );
    ok("return tostring((pcall(cmsgpack.unpack,('\\145'):rep(1e6))))", "false");
    ok("local t={} t[('k'):rep(1e6)]=1 return t[('k'):rep(1e6)]", "1");
    fails("return unpack({},1,1e8)", "too many results to unpack");
    ok("return tostring((pcall(string.format,('%99.99f'):rep(9),1)))", "false");
    ok("local t={3,1,2,5,4,9,8,7} return tostring((pcall(table.sort,t,function() return true end)))", "false");
    ok(
        "local a={} for i=1,250 do a[i]='local v'..i..'=1' end return (select(2,loadstring(table.concat(a,' '))))",
        "[string \"local v1=1 local v2=1 local v3=1 local v4=1...\"]:1: main function has more than 200 local variables",
    );
    ok(
        "local a={} for i=1,300 do a[i]='f('..i end return tostring((loadstring('return '..table.concat(a,',')..(')'):rep(300))))",
        "nil",
    );
    ok("local s='x=' for i=1,240 do s=s..'{1,' end return tostring((loadstring(s)))", "nil");
    ok("local a={} for i=1,260 do a[i]='g' end return type(loadstring('return f('..table.concat(a,',')..')'))", "nil");
}

struct Server<'a> {
    log: &'a mut Vec<String>,
    hooks: u32,
}
impl Host for Server<'_> {
    fn on_hook(&mut self) -> Result<(), String> {
        self.hooks += 1;
        if self.hooks > 20 { Err("Script killed by user".into()) } else { Ok(()) }
    }
    fn as_any(&mut self) -> &mut dyn Any {
        self.log
    }
}

#[test]
fn host_functions_hook_and_kill() {
    deep(host_functions_hook_and_kill_body);
}
fn host_functions_hook_and_kill_body() {
    let mut vm = vm();
    let call = vm.native(
        |vm, host, args| {
            let s = vm.arg_str(args, 0)?;
            let s = String::from_utf8_lossy(vm.bytes(Value::Str(s)).unwrap()).into_owned();
            if s == "fail" {
                let e = to_lua(vm, &Reply::Error(b"ERR no".to_vec()), 2);
                return Err(LuaError { value: e, fatal: false });
            }
            host.as_any().downcast_mut::<Vec<String>>().unwrap().push(s);
            vm.ret(Value::Num(args.len() as f64));
            Ok(())
        },
        &[],
    );
    let t = vm.table();
    vm.set_name(t, "call", call);
    vm.set_global("redis", Value::Table(t));
    let mut log = Vec::new();
    let mut host = Server { log: &mut log, hooks: 0 };
    let f = vm
        .compile("@user_script", b"local n=redis.call('GET','k') local ok,e=pcall(redis.call,'fail') return n,e.err")
        .unwrap();
    let r = vm.call(&f, &[], &mut host).unwrap();
    assert!(matches!(r[0], Value::Num(2.0)));
    assert_eq!(vm.bytes(r[1]), Some(&b"ERR no"[..]));
    for src in [
        "while true do pcall(function() while true do end end) end",
        "return (('a'):rep(40)):find(('a?'):rep(40)..('a'):rep(41))",
        "local function f() pcall(f) return f() end f()",
        "table.insert({1},-2^31,0)",
        "return ('('):rep(1e6):find('%b()')",
        "return load(function() return 'a ' end)",
        "local t={} for i=1,60 do t={t,t} end return cjson.encode(t)",
        "local t={1} for i=1,15 do t={t,t,t,t,t,t,t,t,t,t} end return cmsgpack.pack(t)",
        "local t={} for i=1,1e5 do t[i]=i end for i=1,1e5 do t[i]=nil end while true do next(t) end",
    ] {
        host.hooks = 0;
        let f = vm.compile("@user_script", src.as_bytes()).unwrap();
        let e = vm.call(&f, &[], &mut host).unwrap_err();
        assert!(e.fatal && text(&vm, &e).contains("Script killed"), "{src}");
    }
    assert_eq!(log, ["GET"]);
}

#[test]
fn readonly_tables_globals_and_pins() {
    let mut vm = vm();
    let (g, m) = (vm.globals(), vm.table());
    let missing = vm.native(
        |vm, _, a| {
            let k = vm.arg_str(a, 1)?;
            let k = String::from_utf8_lossy(vm.bytes(Value::Str(k)).unwrap()).into_owned();
            Err(vm.error(format!("Script attempted to access nonexistent global variable '{k}'")))
        },
        &[],
    );
    vm.set_name(m, "__index", missing);
    vm.set_metatable(g, Some(m));
    vm.set_readonly(g, true);
    let e = |vm: &mut Vm, s: &str| run_in(vm, s).unwrap_err();
    assert_eq!(e(&mut vm, "return x"), "user_script:1: Script attempted to access nonexistent global variable 'x'");
    for s in ["x=1", "rawset(_G,'x',1)", "setmetatable(_G,{})", "_G.x=1", "string=nil"] {
        assert!(e(&mut vm, s).ends_with("Attempt to modify a readonly table"), "{s}");
    }
    let make = vm.compile("@lib", b"local n=0 return function() n=n+1 return n end").unwrap();
    let v = vm.call(&make, &[], &mut NoHost).unwrap()[0];
    let f = vm.pin(v);
    vm.release(make);
    for i in 1..5 {
        vm.collect_garbage();
        assert!(matches!(vm.call(&f, &[], &mut NoHost).unwrap()[0], Value::Num(n) if n == f64::from(i)));
    }
}

#[test]
fn replies() {
    deep(replies_body);
}
fn replies_body() {
    let mut vm = vm();
    let b = |s: &str| s.as_bytes().to_vec();
    let mut conv = |src: &str, resp| {
        let f = vm.compile("@s", src.as_bytes()).unwrap();
        let v = vm.call(&f, &[], &mut NoHost).unwrap_or_else(|e| panic!("{src}: {}", text(&vm, &e)));
        from_lua(&mut vm, v.first().copied().unwrap_or_default(), resp)
    };
    assert_eq!(
        conv("return {1,'a',true,false,3.99,nil,7}", 2),
        Reply::Array(vec![Reply::Int(1), Reply::Bulk(b("a")), Reply::Int(1), Reply::Nil, Reply::Int(3)])
    );
    assert_eq!(conv("return true", 3), Reply::Bool(true));
    assert_eq!(conv("return {ok='a\\nb'}", 2), Reply::Status(b("a b")));
    assert_eq!(conv("return {err='ERR x'}", 2), Reply::Error(b("ERR x")));
    assert_eq!(conv("return {double=1.5}", 3), Reply::Double(1.5));
    assert_eq!(conv("return {map={a=1}}", 3), Reply::Map(vec![(Reply::Bulk(b("a")), Reply::Int(1))]));
    assert_eq!(
        conv("local t={} for i=1,1e5 do t={t} end return t", 2),
        conv("local t={} for i=1,2e5 do t={t} end return t", 2)
    );
    let all = Reply::Array(vec![
        Reply::Set(vec![Reply::Bulk(b("x"))]),
        Reply::BigNumber(b("123")),
        Reply::Verbatim(b("txt"), b("hi")),
        Reply::Double(2.5),
    ]);
    let mut vm = Vm::new(Limits::default());
    let v = to_lua(&mut vm, &all, 3);
    assert_eq!(from_lua(&mut vm, v, 3), all);
    assert!(matches!(to_lua(&mut vm, &Reply::Nil, 2), Value::Bool(false)) && to_lua(&mut vm, &Reply::Nil, 3).is_nil());
}
