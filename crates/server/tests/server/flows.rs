//! Long replies are made while they are sent.
use super::*;
use crate::http::free_ports;
use std::net::{Shutdown, TcpStream};

/// Fills a server with values of every kind and of many sizes.
const FILL: &str = "
    local function pad(i, n) return string.rep(tostring(i) .. ':', n) end
    for _, n in ipairs({3, 600, 5000, 120000}) do
        for i = 1, n do
            redis.call('SADD', 'set:' .. n, 'member:' .. i)
            redis.call('HSET', 'hash:' .. n, 'field:' .. i, 'value ' .. pad(i, i % 9))
            redis.call('ZADD', 'zset:' .. n, i % 1000 + i / 7, 'member:' .. i)
            redis.call('RPUSH', 'list:' .. n, pad(i, i % 7))
        end
    end
    for i = 1, 100000 do redis.call('SADD', 'ints', i * 7) end
    for i = 1, 3000 do redis.call('XADD', 'stream', i .. '-1', 'field', pad(i, 20)) end
    for i, n in ipairs({10, 40000, 70000, 100000, 250000, 300000, 2000000, 5}) do
        local v = pad(i, n)
        redis.call('SET', 'text:' .. i, v)
        redis.call('RPUSH', 'texts', v, 'short', v)
        redis.call('HSET', 'fields', 'f' .. i, v)
    end
    redis.call('HSET', 'ends', 'a', '1', 'b', '2')
    redis.call('HEXPIRE', 'ends', 1000, 'FIELDS', 1, 'a')";
const ASK: &[&str] = &[
    "smembers set:3",
    "smembers set:600",
    "smembers set:5000",
    "smembers set:120000",
    "smembers ints",
    "smembers nothing",
    "hgetall hash:3",
    "hgetall hash:600",
    "hgetall hash:5000",
    "hgetall hash:120000",
    "hgetall fields",
    "hgetall ends",
    "hkeys hash:120000",
    "hvals hash:120000",
    "hmget fields f1 f2 none f3 f4 f5 f6 f7 f8",
    "lrange list:120000 0 -1",
    "lrange list:120000 777 90000",
    "lrange list:120000 -30000 -3",
    "lrange list:5000 1 0",
    "lrange texts 0 -1",
    "zrange zset:120000 0 -1",
    "zrange zset:120000 0 -1 withscores",
    "zrange zset:120000 0 -1 rev withscores",
    "zrange zset:120000 0 0 rev",
    "zrangebyscore zset:120000 20 60000 withscores limit 500 60000",
    "zrevrangebyscore zset:120000 60000 20 limit 11 40000",
    "zrange zset:3 5 9",
    "xrange stream - +",
    "sunion set:5000 set:120000",
    "sort ints limit 100 50000",
    "keys *",
    "get text:2",
    "get text:4",
    "get text:6",
    "get text:7",
    "strlen text:7",
    "mget text:1 text:2 text:3 text:4 none text:5 text:6 text:7 text:8 text:7",
    "ping",
];
/// The bytes of one reply.
fn raw<S: Read + Write>(c: &mut Client<S>, to: &mut Vec<u8>) {
    let start = to.len();
    assert!(c.0.read_until(b'\n', to).unwrap() > 0, "the connection ended");
    let line = std::str::from_utf8(&to[start..]).unwrap().trim_end().to_string();
    let n: i64 = line[1..].parse().unwrap_or(-1);
    match line.as_bytes()[0] {
        b'$' if n >= 0 => {
            let at = to.len();
            to.resize(at + n as usize + 2, 0);
            c.0.read_exact(&mut to[at..]).unwrap();
        }
        k @ (b'*' | b'~' | b'%' | b'>') => (0..n * if k == b'%' { 2 } else { 1 }).for_each(|_| raw(c, to)),
        _ => {}
    }
}
fn asks<S: Read + Write>(c: &mut Client<S>, words: &str) -> Vec<u8> {
    let mut b = vec![];
    assert!(c.send(&words.split(' ').collect::<Vec<_>>()));
    raw(c, &mut b);
    b
}
/// Every reply is the same as in a transaction, which makes it in one go, alone and in a long line of requests.
fn compare<S: Read + Write>(c: &mut Client<S>) {
    for v in ["2", "3"] {
        c.ask(&["hello", v]);
        let mut all = vec![];
        for q in ASK {
            asks(c, "multi");
            asks(c, q);
            let whole = asks(c, "exec");
            let whole = whole.strip_prefix(b"*1\r\n").unwrap();
            assert!(whole[0] != b'-', "{q}: {}", String::from_utf8_lossy(whole));
            assert!(asks(c, q) == whole, "{q} with version {v}");
            all.extend_from_slice(whole);
        }
        ASK.iter().for_each(|q| assert!(c.send(&q.split(' ').collect::<Vec<_>>())));
        let mut b = vec![];
        ASK.iter().for_each(|_| raw(c, &mut b));
        assert!(b == all, "all at once with version {v}");
    }
}
#[test]
fn a_long_reply_is_the_same_in_pages() {
    let loops = [&["--event-loop", "auto"][..], &["--event-loop", "epoll"]];
    let more = [&[][..], &["--appendonly", "yes", "--appendfsync", "always"]];
    scope(|s| {
        for (l, m) in loops.iter().flat_map(|l| more.iter().map(move |m| (l, m))) {
            s.spawn(|| {
                let s = Server::start(&[*l, *m].concat());
                s.client().ask(&["eval", FILL, "0"]);
                compare(&mut s.client());
            });
        }
        s.spawn(|| {
            let ca = tls::Signer::new();
            let s = Server::encrypted(&ca);
            s.client().ask(&["eval", FILL, "0"]);
            compare(&mut s.secret(&rustls::version::TLS13, &ca, Some(&ca.signs("reader", 2099))));
        });
    });
}
/// Whoever asked before a change gets what was there, however long it takes to read it.
#[test]
fn a_long_reply_shows_one_moment() {
    let s = Server::start(&[]);
    let mut o = s.client();
    let changes: &[(&str, &[&str])] = &[
        (
            "smembers set:120000",
            &["srem set:120000 member:1 member:2 member:77777", "sadd set:120000 a b c", "del set:120000"],
        ),
        (
            "hgetall hash:120000",
            &["hset hash:120000 field:5 new field:x new", "hdel hash:120000 field:9", "unlink hash:120000"],
        ),
        ("lrange list:120000 0 -1", &["lpush list:120000 a b", "ltrim list:120000 500 600", "flushall"]),
        (
            "zrange zset:120000 0 -1 withscores",
            &["zadd zset:120000 5 member:9", "zrem zset:120000 member:5", "set zset:120000 x"],
        ),
        ("get text:7", &["append text:7 more", "setrange text:7 5 new", "flushdb async"]),
    ];
    for round in 0..3 {
        for (q, l) in changes {
            o.ask(&["flushall"]);
            o.ask(&["eval", FILL, "0"]);
            let mut c = s.client();
            let before = asks(&mut c, q);
            assert!(before.len() > 2_000_000, "{q}: {}", before.len());
            assert!(c.send(&q.split(' ').collect::<Vec<_>>()));
            // The first page is there, and there is no room for all.
            c.0.fill_buf().unwrap();
            l[round..].iter().for_each(|x| assert!(asks(&mut o, x)[0] != b'-', "{x}"));
            let mut b = vec![];
            raw(&mut c, &mut b);
            assert!(b == before, "{q} and {:?}", &l[round..]);
        }
    }
}
/// News wait for the end of a long reply, and nothing waits for the memory of it.
#[test]
fn news_follow_a_long_reply() {
    let s = Server::start(&["--client-output-buffer-limit", "pubsub 3mb 3mb 0"]);
    let mut o = s.client();
    o.ask(&["eval", FILL, "0"]);
    for (size, stays) in [(1000, true), (100_000, false)] {
        let mut c = s.client();
        c.ask(&["hello", "3"]);
        c.ask(&["client", "tracking", "on"]);
        c.ask(&["subscribe", "news"]);
        c.ask(&["get", "text:1"]);
        let whole = asks(&mut c, "smembers set:120000");
        assert!(c.send(&["smembers", "set:120000"]) && c.send(&["echo", "end"]));
        c.0.fill_buf().unwrap();
        o.ask(&["set", "text:1", "new"]);
        let m = "x".repeat(size);
        (0..50).for_each(|_| drop(o.ask(&["publish", "news", &m])));
        let mut list = || o.ask(&["client", "list", "type", "pubsub"]);
        if !stays {
            until("it gets more news than may wait", || list().is_empty());
            continue;
        }
        until("the news wait", || {
            let list = list();
            // The first 16 KB of what waits stand in a field of their own.
            let of = |k| list.split(k).nth(1).unwrap().split(' ').next().unwrap().parse::<usize>().unwrap();
            let waits = of(" obl=") + of(" omem=");
            assert!(waits < 50 * size + 1_000_000, "{list}");
            waits >= 50 * size
        });
        let mut b = vec![];
        raw(&mut c, &mut b);
        assert!(b == whole);
        assert_eq!(c.answer().unwrap(), "invalidate text:1");
        (0..50).for_each(|_| assert_eq!(c.answer().unwrap(), format!("message news {m}")));
        assert_eq!(c.answer().unwrap(), "end");
    }
}
/// A client that says that it has no more requests still gets every reply. One that is ended leaves nothing behind.
#[test]
fn who_leaves_during_a_long_reply() {
    let leave = |l: &str| {
        let s = Server::start(&["--event-loop", l]);
        let used = |s: &Server| s.info("used_memory").parse::<u64>().unwrap();
        let (mut o, start) = (s.client(), used(&s));
        o.ask(&["eval", FILL, "0"]);
        let list = ["smembers set:120000", "ping", "hgetall hash:120000", "get text:7", "ping"];
        let mut c = s.client();
        let whole: Vec<u8> = list.iter().flat_map(|q| asks(&mut c, q)).collect();
        list.iter().for_each(|q| assert!(c.send(&q.split(' ').collect::<Vec<_>>())));
        c.0.get_ref().shutdown(Shutdown::Write).unwrap();
        let mut b = vec![];
        c.0.read_to_end(&mut b).unwrap();
        assert!(b == whole, "{l}: {} of {} bytes", b.len(), whole.len());
        o.ask(&["flushall"]);
        // What it learned about packing stays.
        let empty = start + 10_000_000;
        until("all is freed", || used(&s) < empty);
        for i in 0..6 {
            o.ask(&["eval", "for i = 1, 500000 do redis.call('SADD', 'names', redis.sha1hex(i)) end", "0"]);
            let mut full = 0;
            until("the memory is known", || {
                full = used(&s);
                full > empty + 1_000_000
            });
            let mut c = s.client();
            let id = c.ask(&["client", "id"]);
            assert!(c.send(&["smembers", "names"]));
            c.0.fill_buf().unwrap();
            match i % 3 {
                0 => assert_eq!(o.ask(&["client", "kill", "id", &id]), "1"),
                1 => drop(c),
                _ => {
                    o.ask(&["del", "names"]);
                    drop(c)
                }
            }
            o.ask(&["del", "names"]);
            until("the memory comes back", || used(&s) < empty);
        }
    };
    scope(|s| {
        for way in ["io_uring", "epoll"] {
            s.spawn(move || leave(way));
        }
    });
}

/// Sends a small request half a million times at once. Gives how many of them ran between two replies to another client,
/// which asks for the number all the time: ten times it was less than that, and at most. On a busy machine it is often
/// more, because the other client waits for a processor.
fn between<S: Sync>(s: &Server, to: S, one: &str, silent: bool) -> [i64; 2]
where
    for<'a> &'a S: Read + Write,
{
    const MANY: usize = 500_000;
    let mut c = s.client();
    c.ask(&["set", "n", "0"]);
    let mut all = one.repeat(MANY);
    if silent {
        all = format!("CLIENT REPLY OFF\r\n{all}CLIENT REPLY ON\r\n");
    }
    let (mut left, mut seen) = (if silent { 1 } else { MANY }, vec![]);
    scope(|x| {
        x.spawn(|| (&to).write_all(all.as_bytes()).unwrap());
        x.spawn(|| {
            let mut b = vec![0; 256 << 10];
            while left > 0 {
                let n = (&to).read(&mut b).unwrap();
                assert!(n > 0, "the server closed the connection");
                left -= b[..n].iter().filter(|b| **b == b'\n').count();
            }
        });
        until("all of them ran", || {
            // Many in one step, and only the last tells how many of them came to be.
            (0..100).for_each(|_| seen.push(c.ask(&["get", "n"]).parse::<i64>().unwrap()));
            *seen.last().unwrap() == MANY as i64
        });
    });
    let mut d: Vec<i64> = seen.windows(2).map(|w| w[1] - w[0]).filter(|d| *d > 0).collect();
    assert!(d.len() > 20, "only {} requests of another client got a reply meanwhile", d.len());
    d.sort();
    [d[10], d[d.len() - 1]]
}
#[test]
fn a_long_pipeline_delays_only_its_sender() {
    scope(|x| {
        for how in ["io_uring", "epoll"] {
            x.spawn(move || {
                let mc = free_ports::<1>()[0].to_string();
                let s = Server::start(&["--threads", "1", "--event-loop", how, "--memcached-port", &mc]);
                let one = || UnixStream::connect(s.socket()).unwrap();
                let n = [
                    between(&s, one(), "*2\r\n$4\r\nINCR\r\n$1\r\nn\r\n", false),
                    between(&s, one(), "INCR n\r\n", true),
                    between(&s, TcpStream::connect(format!("127.0.0.1:{mc}")).unwrap(), "incr n 1\r\n", false),
                ];
                assert!(n.iter().all(|n| n[0] < 2500), "{how}: so many requests of one client ran at once: {n:?}");
                // Nobody waits for all that a client has sent, also not once.
                let few = |n: i64| n < 60_000;
                let again = || few(between(&s, one(), "INCR n\r\n", true)[1]);
                assert!(n.iter().all(|n| few(n[1])) || (0..5).any(|_| again()), "{how}: {n:?}");
            });
        }
    });
}
/// Who sends faster than the server works has to wait: what it sent does not pile up there.
#[test]
fn a_fast_sender_waits() {
    for how in ["io_uring", "epoll"] {
        let s = Server::start(&["--threads", "1", "--event-loop", how]);
        let (mut c, to) = (s.client(), UnixStream::connect(s.socket()).unwrap());
        let (one, many) = ("*2\r\n$4\r\nINCR\r\n$1\r\nn\r\n".repeat(1000), 1000);
        let mut most = 0;
        scope(|x| {
            x.spawn(|| {
                let send = |b: &str| (&to).write_all(b.as_bytes()).unwrap();
                send("CLIENT SETNAME fast\r\nCLIENT REPLY OFF\r\n");
                (0..many).for_each(|_| send(&one));
            });
            until("all of them ran", || {
                let list = c.ask(&["client", "list"]);
                let line = list.lines().find(|l| l.contains("name=fast")).unwrap_or("").to_string();
                let unread = line.split(' ').find_map(|w| w.strip_prefix("qbuf="));
                most = most.max(unread.map_or(0, |n| n.parse::<usize>().unwrap()));
                c.ask(&["get", "n"]) == (1000 * many).to_string()
            });
        });
        assert!((1000..3 << 20).contains(&most), "{how}: {most} of {} bytes waited in the server", one.len() * many);
    }
}
/// A limit for the output of clients counts a reply as a whole. Whoever asks for a longer one loses the connection.
#[test]
fn a_limit_counts_the_whole_reply() {
    let s = Server::start(&[]);
    s.client().ask(&["eval", "for i = 1, 20000 do redis.call('rpush', KEYS[1], 'item ' .. i) end return 1", "1", "l"]);
    let all = || s.client().try_ask(&["lrange", "l", "0", "-1"]).map_or(0, |r| r.len());
    let whole = all();
    assert!(whole > 200_000);
    for (limit, gets) in [("100000 0 0", 0), ("0 100000 1", whole), ("10mb 0 0", whole), ("0 0 0", whole)] {
        s.client().ask(&["config", "set", "client-output-buffer-limit", &format!("normal {limit}")]);
        assert_eq!(all(), gets, "{limit}");
    }
}
/// Short replies wait as output of a client that does not read, so its memory counts as with other servers.
#[test]
fn short_replies_wait_in_the_output() {
    for l in ["epoll", "io_uring"] {
        let s = Server::start(&["--event-loop", l]);
        let mut o = s.client();
        o.ask(&["setrange", "k", &(1 << 20).to_string(), "v"]);
        o.ask(&["hset", "h", "7", &"x".repeat(300)]);
        let mut c = s.client();
        c.ask(&["client", "setname", "slow"]);
        let has = |o: &mut Client<_>| {
            let list = o.ask(&["client", "list"]);
            let line = list.lines().find(|l| l.contains("name=slow")).unwrap_or("").to_string();
            line.split(' ').find_map(|w| w.strip_prefix("tot-mem=")).map_or(0, |n| n.parse::<usize>().unwrap())
        };
        let n = 30;
        for _ in 0..n {
            assert!(c.send(&["get", "k"]) && c.send(&["hget", "h", "7"]));
            sleep(Duration::from_millis(2));
        }
        until("the replies wait", || has(&mut o) > 20 << 20);
        // It still gets all of them, in order.
        for i in 0..n {
            assert_eq!(c.answer().unwrap().len(), (1 << 20) + 1, "{l}: {i}");
            assert_eq!(c.answer().unwrap(), "x".repeat(300), "{l}: {i}");
        }
        assert_eq!(c.ask(&["ping"]), "PONG");
        (0..n).for_each(|_| assert!(c.send(&["get", "k"])));
        until("the output waits", || has(&mut o) > 10 << 20);
        o.ask(&["client", "no-evict", "on"]);
        o.ask(&["config", "set", "maxmemory-clients", "1"]);
        until("it is closed", || has(&mut o) == 0);
    }
}
