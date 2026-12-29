//! Only a small record stays of a client that is silent, and it comes back as it was.
use super::*;
use std::net::TcpStream;

const LOOPS: [&str; 2] = ["epoll", "io_uring"];

fn by_net(s: &Server) -> Client<TcpStream> {
    let c = TcpStream::connect(("127.0.0.1", s.port)).unwrap();
    c.set_read_timeout(Some(Duration::from_secs(60))).unwrap();
    Client(BufReader::new(c))
}
/// What CLIENT LIST says about a client, without what changes by itself and what its buffers take.
fn about(o: &mut Client, id: &str) -> String {
    let all = o.ask(&["client", "list", "id", id]);
    let own = ["age=", "idle=", "qbuf", "argv-mem=", "rbs=", "rbp=", "obl=", "oll=", "omem=", "tot-mem="];
    all.trim().split(' ').filter(|w| !own.iter().any(|x| w.starts_with(x))).collect::<Vec<_>>().join(" ")
}
fn number(o: &mut Client, field: &str) -> usize {
    let all = o.ask(&["info", "everything"]);
    let line = all.lines().find_map(|l| l.strip_prefix(field)?.strip_prefix(':'));
    line.unwrap_or_else(|| panic!("no {field}")).trim().parse().unwrap()
}
#[track_caller]
fn wait_for(o: &mut Client, idle: usize) {
    let start = Instant::now();
    while number(o, "idle_clients") != idle {
        let there = || o.ask(&["client", "list"]);
        assert!(start.elapsed() < Duration::from_secs(20), "not {idle} are silent:\n{}", { there }());
        sleep(Duration::from_millis(5));
    }
}
fn anna(o: &mut Client) {
    assert_eq!(o.ask(&["acl", "setuser", "anna", "on", ">pw", "~*", "&*", "+@all"]), "OK");
}

#[test]
fn a_silent_client_comes_back_as_it_was() {
    for l in LOOPS {
        let s = Server::start(&["--event-loop", l]);
        let mut o = s.client();
        anna(&mut o);
        let (mut a, mut b, mut new) = (by_net(&s), s.client(), by_net(&s));
        for r in [
            &["hello", "3", "auth", "anna", "pw", "setname", "worker-1"][..],
            &["client", "setinfo", "lib-name", "mylib"],
            &["client", "setinfo", "lib-ver", "1.2"],
            &["client", "no-evict", "on"],
            &["client", "no-touch", "on"],
            &["select", "5"],
            &["hset", "h", "f", "v"],
        ] {
            a.ask(r);
        }
        b.ask(&["select", "3"]);
        b.ask(&["set", "k", "of 3"]);
        let ids = [a.ask(&["client", "id"]), b.ask(&["client", "id"])];
        // The list hears of a request a moment after the client has its answer.
        until("the list is up to date", || ids.iter().all(|id| about(&mut o, id).contains(" cmd=client|id ")));
        // And of the bytes of the answer a moment after that.
        let mut before = Default::default();
        until("the list stays as it is", || {
            std::thread::sleep(Duration::from_millis(20));
            let now = ids.each_ref().map(|id| about(&mut o, id));
            std::mem::replace(&mut before, now.clone()) == now
        });
        assert!(before[0].contains("name=worker-1 ") && before[0].contains(" user=anna "), "{}", before[0]);
        wait_for(&mut o, 3);
        assert_eq!(ids.each_ref().map(|id| about(&mut o, id)), before, "{l}");
        assert_eq!(number(&mut o, "connected_clients"), 4);
        assert_eq!(o.ask(&["client", "list"]).lines().count(), 4);
        // Version 3 has a kind of answer for a map.
        let mut first = String::new();
        assert!(a.send(&["hgetall", "h"]));
        a.0.read_line(&mut first).unwrap();
        assert_eq!((&first[..], a.answer().as_deref(), a.answer().as_deref()), ("%1\r\n", Some("f"), Some("v")), "{l}");
        assert_eq!(a.ask(&["acl", "whoami"]), "anna");
        assert_eq!((b.ask(&["get", "k"]), b.ask(&["client", "getname"])), ("of 3".into(), "(nil)".into()));
        // And again, also with half of a request.
        wait_for(&mut o, 3);
        let r = wire(&["get", "k"]);
        b.0.get_mut().write_all(&r.as_bytes()[..9]).unwrap();
        until("it is awake", || number(&mut o, "idle_clients") == 2);
        sleep(Duration::from_millis(2500));
        assert_eq!(number(&mut o, "idle_clients"), 2, "{l}: with bytes that wait");
        b.0.get_mut().write_all(&r.as_bytes()[9..]).unwrap();
        assert_eq!(b.answer().unwrap(), "of 3");
        // Others stay as they are: who waits, listens or watches.
        let mut busy: Vec<_> = (0..3).map(|_| by_net(&s)).collect();
        busy[0].send(&["blpop", "none", "0"]);
        busy[1].ask(&["subscribe", "x"]);
        busy[2].ask(&["watch", "k"]);
        wait_for(&mut o, 3);
        sleep(Duration::from_millis(1500));
        assert_eq!((number(&mut o, "idle_clients"), number(&mut o, "connected_clients")), (3, 7));
        o.ask(&["rpush", "none", "1"]);
        o.ask(&["publish", "x", "news"]);
        assert_eq!(busy[0].answer().unwrap(), "none 1");
        assert_eq!((busy[1].answer(), new.ask(&["ping"])), (Some("message x news".into()), "PONG".into()));
    }
}

#[test]
fn silent_clients_can_be_ended() {
    for l in LOOPS {
        let s = Server::start(&["--event-loop", l]);
        let mut o = s.client();
        anna(&mut o);
        let mut c: Vec<_> = (0..7).map(|_| by_net(&s)).collect();
        let ids: Vec<_> = c.iter_mut().map(|c| c.ask(&["client", "id"])).collect();
        (1..3).for_each(|i| assert_eq!(c[i].ask(&["auth", "anna", "pw"]), "OK"));
        wait_for(&mut o, 7);
        assert_eq!(o.ask(&["client", "kill", "id", &ids[0]]), "1");
        assert_eq!((about(&mut o, &ids[0]), c[0].answer()), (String::new(), None), "{l}");
        assert_eq!(o.ask(&["acl", "deluser", "anna"]), "1");
        assert_eq!((c[1].answer(), c[2].answer()), (None, None), "{l}");
        let from = c[3].0.get_ref().local_addr().unwrap().to_string();
        assert_eq!(o.ask(&["client", "kill", &from]), "OK");
        assert_eq!(c[3].answer(), None);
        assert_eq!(o.ask(&["client", "kill", &from]), "ERR No such client");
        // Its own end, and that of a server that keeps nobody who is silent.
        drop(c.remove(4));
        until("three are left", || number(&mut o, "connected_clients") == 3);
        assert_eq!(number(&mut o, "idle_clients"), 2);
        assert_eq!(c[4].ask(&["ping"]), "PONG");
        assert_eq!(c[5].ask(&["subscribe", "x"]), "subscribe x 1");
        wait_for(&mut o, 1);
        assert_eq!(o.ask(&["config", "set", "timeout", "2"]), "OK");
        until("it is gone", || number(&mut o, "connected_clients") == 2);
        assert_eq!((number(&mut o, "idle_clients"), c[4].answer()), (0, None), "{l}");
    }
}

/// News about keys go to a client that did nothing for a while, and it can be named for that while it is silent.
#[test]
fn news_wake_a_silent_client() {
    for l in LOOPS {
        let s = Server::start(&["--event-loop", l]);
        let (mut o, mut to, mut reader) = (s.client(), by_net(&s), by_net(&s));
        to.ask(&["hello", "3"]);
        reader.ask(&["hello", "3"]);
        let id = to.ask(&["client", "id"]);
        wait_for(&mut o, 2);
        assert_eq!(reader.ask(&["client", "tracking", "on", "redirect", &id]), "OK");
        assert_eq!(number(&mut o, "connected_clients"), 3);
        assert_eq!(o.ask(&["client", "list"]).lines().count(), 3);
        for round in 0..2 {
            reader.ask(&["get", "k"]);
            o.ask(&["set", "k", "v"]);
            assert_eq!(to.answer().as_deref(), Some("invalidate k"), "{l} {round}");
            sleep(Duration::from_millis(1300));
        }
        assert_eq!(o.ask(&["client", "kill", "id", &id]), "1");
        assert_eq!(to.answer(), None);
        reader.ask(&["get", "k"]);
        o.ask(&["set", "k", "w"]);
        assert_eq!(reader.answer(), Some(format!("tracking-redir-broken {id}")), "{l}");
    }
}

#[test]
fn many_silent_clients() {
    const N: usize = 1200;
    for l in LOOPS {
        let s = Server::start(&["--event-loop", l]);
        let mut o = s.client();
        o.ask(&["client", "no-evict", "on"]);
        sleep(Duration::from_millis(1100));
        let before = number(&mut o, "used_memory");
        let mut c: Vec<_> = (0..N).map(|_| by_net(&s)).collect();
        c.iter_mut().for_each(|c| assert_eq!(c.ask(&["ping"]), "PONG"));
        wait_for(&mut o, N);
        // The number of bytes is a second old at most.
        sleep(Duration::from_millis(1100));
        let each = number(&mut o, "used_memory").saturating_sub(before) / N;
        assert!(each < 300, "{l}: {each} bytes for each");
        let mut ids: Vec<_> = o.ask(&["client", "list"]).lines().map(|l| l.split(' ').next().unwrap().into()).collect();
        let all: Vec<String> = ids.clone();
        ids.dedup();
        assert_eq!((ids.len(), all.len()), (N + 1, N + 1), "{l}");
        for i in (0..N).step_by(3) {
            assert_eq!(c[i].ask(&["incr", "n"]), (i / 3 + 1).to_string());
        }
        wait_for(&mut o, N);
        // A limit for all clients together counts them as well.
        assert_eq!(o.ask(&["config", "set", "maxmemory-clients", "1"]), "OK");
        let gone = c.iter_mut().map(|c| c.try_ask(&["ping"])).filter(|a| a.is_none()).count();
        assert!(gone > 0 && gone < N && number(&mut o, "evicted_clients") > 0, "{l}: {gone}");
        drop(c);
        until("only one is left", || number(&mut o, "connected_clients") == 1);
    }
}

/// While clients fall silent and wake up, others look at all of them, and some are ended.
#[test]
fn falling_silent_while_others_look() {
    for l in LOOPS {
        let s = Server::start(&["--event-loop", l]);
        let (stop, ended) = (AtomicBool::new(false), AtomicUsize::new(0));
        scope(|t| {
            for i in 0..6 {
                let (s, stop, ended) = (&s, &stop, &ended);
                t.spawn(move || {
                    let mut c: Vec<_> = (0..40).map(|_| (by_net(s), 0u32)).collect();
                    for turn in 0.. {
                        if stop.load(Relaxed) {
                            break;
                        }
                        // Each is asked about every 1.2 seconds, just when it falls silent.
                        let (c, n) = &mut c[turn % 40];
                        let name = format!("n:{i}:{}", turn % 40);
                        let start = Instant::now();
                        let answer = c.try_ask(&["incr", &name]);
                        assert!(start.elapsed() < Duration::from_secs(20), "{l}: no answer");
                        match answer {
                            Some(x) => {
                                *n += 1;
                                assert_eq!(x, n.to_string());
                            }
                            None => {
                                ended.fetch_add(1, Relaxed);
                                let mut new = by_net(s);
                                *n = new.ask(&["get", &name]).parse().unwrap_or(0);
                                *c = new;
                            }
                        }
                        sleep(Duration::from_millis(29));
                    }
                });
            }
            let look = AssertUnwindSafe(|| {
                let mut o = s.client();
                until("all are there", || number(&mut o, "connected_clients") > 240);
                let start = Instant::now();
                for turn in 0.. {
                    if start.elapsed() > Duration::from_secs(8) {
                        break;
                    }
                    let list = o.ask(&["client", "list"]);
                    let mut ids: Vec<&str> = list.lines().map(|l| &l[3..l.find(' ').unwrap()]).collect();
                    assert!(ids.len() > 200, "{l}: {}", ids.len());
                    if turn % 20 == 0 {
                        let one = ids[turn * 7919 % ids.len()];
                        o.ask(&["client", "kill", "id", one, "skipme", "yes"]);
                    }
                    let all = ids.len();
                    ids.dedup();
                    assert_eq!(ids.len(), all, "{l}: somebody twice");
                    number(&mut o, "idle_clients");
                }
            });
            let r = catch_unwind(look);
            stop.store(true, Relaxed);
            r.unwrap_or_else(|e| resume_unwind(e));
        });
        let ended = ended.into_inner();
        assert!(ended > 0, "{l}");
        let mut o = s.client();
        until("all are gone", || number(&mut o, "connected_clients") == 1);
    }
}
