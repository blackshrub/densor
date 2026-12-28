#!/usr/bin/env python3
"""Moves a running server to Densor and back while eight clients write, and looks for what got lost on the way.

    bench/switch.py "valkey-server" "target/release/densor-server"
    bench/switch.py "dragonfly --proactor_threads=4 --maxmemory=4gb" "target/release/densor-server"
    bench/switch.py "redis-server" "target/release/densor-server" "valkey-server"
    bench/switch.py --cluster "valkey-server" "target/release/densor-server"
    bench/switch.py --mirror "keydb-server" "target/release/densor-server"
    bench/switch.py --mirror 127.0.0.1:6666 "target/release/densor-server"
    bench/switch.py --takeover 127.0.0.1:6666 "target/release/densor-server"

The arguments are commands. A third one is a server that takes over from Densor, instead of the way back. Each server gets a
port and an empty folder of its own, and all end with this script.

The old server is filled with all types of data. Densor follows it. Then FAILOVER TO moves the writes, on servers before
Redis 6.2 four other commands do, and for Dragonfly it is a file. Each client appends its own numbers to a list of its own,
so a number that is missing, twice or out of order shows. At the end every key of both servers is compared.

With --cluster there are three primaries with a replica each. Densor starts with two of their addresses, takes all their data
and keeps their writes waiting. The clients get its address one after the other, and one primary is killed while the data still
comes. From then on the old cluster gets every change. Keys are deleted, another primary is killed, and FAILOVER TO gives the
data back. Nobody tells the clients: they go where MOVED sends them.

With --mirror the data is in Densor first. The old server follows nobody and gets every change: 18,000 commands of 30 kinds.
Then it gets the data back. An address instead of a command is that of an empty server that runs already.

With --takeover the old server lets nobody follow it, as Garnet and Kvrocks do. What it says about each key is kept. Densor
starts with its address, the clients go there, and every key is asked for while the data still comes. From then on the old
server gets every change, and at the end the data. Garnet cannot keep writes waiting, so there the clients stop first.

It ends with 1 when a write was lost or a key differs."""
import binascii, random, re, shlex, shutil, socket, subprocess, sys, tempfile, threading, time
from pathlib import Path

OLD, NEW, LAST, KEYS = 6500, 6600, 6700, 200_000


class Refused(Exception):
    """The server answered with an error."""


class Client:
    def __init__(self, port):
        self.sock = socket.create_connection(("127.0.0.1", port), 30)
        self.file = self.sock.makefile("rb")

    def __call__(self, *words):
        words = [w if isinstance(w, bytes) else str(w).encode() for w in words]
        self.sock.sendall(b"*%d\r\n" % len(words) + b"".join(b"$%d\r\n%s\r\n" % (len(w), w) for w in words))
        return self.reply()

    def reply(self):
        line = self.file.readline()
        if not line.endswith(b"\r\n"):
            raise ConnectionError("closed")
        kind, rest = line[:1], line[1:-2]
        if kind == b"-":
            raise Refused(rest.decode())
        if kind == b":":
            return int(rest)
        if kind == b"$":
            return None if rest == b"-1" else self.file.read(int(rest) + 2)[:-2]
        if kind == b"*":
            return None if rest == b"-1" else [self.reply() for _ in range(int(rest))]
        return rest

    def close(self):
        self.sock.shutdown(socket.SHUT_RDWR)

    def info(self, part):
        return dict(re.findall(r"^(\w+):([^\r\n]*)", self("INFO", part).decode(), re.M))


class Kept(Client):
    """Remembers what a server answered, so that it can be compared with another one later."""

    def __init__(self, port):
        super().__init__(port)
        self.known = {}

    def __call__(self, *words):
        if words not in self.known:
            self.known[words] = super().__call__(*words), time.time()
        answer, when = self.known[words]
        return answer - int((time.time() - when) * 1000) if words[0] == "PTTL" and answer > 0 else answer


class Cluster:
    """A client of a cluster. It goes where MOVED sends it."""

    def __init__(self, ports):
        self.ports, self.slots, self.open = ports, {}, {}

    def at(self, port):
        if port not in self.open:
            self.open[port] = Client(port)
        return self.open[port]

    def slot(self, *words):
        key = words[{"XGROUP": 2, "XREADGROUP": -2}.get(words[0], 1)]
        return binascii.crc_hqx(key if isinstance(key, bytes) else key.encode(), 0) % 16384

    def __call__(self, *words):
        slot = self.slot(*words)
        while True:
            try:
                return self.at(self.slots.get(slot) or self.ports[0])(*words)
            except Refused as e:
                if not str(e).startswith("MOVED"):
                    raise
                self.slots[slot] = int(str(e).rsplit(":")[-1])

    def primaries(self):
        """Those that have slots, as the first server that answers tells it."""
        for port in self.ports:
            try:
                return sorted({part[2][1] for part in Client(port)("CLUSTER", "SLOTS")})
            except (OSError, Refused):
                pass

    def close(self):
        for c in self.open.values():
            c.close()


def wait(what, ready, seconds=60):
    end = time.time() + seconds
    while time.time() < end:
        try:
            if ready():
                return
        except (OSError, Refused, KeyError):
            pass
        time.sleep(0.02)
    raise SystemExit(f"gave up waiting: {what}")


def start(command, port, folder, *more):
    folder.mkdir(exist_ok=True)
    words = [*shlex.split(command), "--port", str(port), "--dir", str(folder), *more]
    process = subprocess.Popen(words, stdout=open(folder / "log", "wb"), stderr=subprocess.STDOUT)
    wait(f"{command} answers", lambda: Client(port)("PING") == b"PONG")
    return process


def able(c):
    """Goes on when the server does not know a command."""
    def ask(*words):
        try:
            return c(*words)
        except Refused:
            pass
    return ask


def fill(c):
    for i in range(300):
        c("SET", f"string:{i}", "v" * i)
        c("HSET", f"hash:{i}", "a", i, "b", "x" * 40)
        c("RPUSH", f"list:{i}", *range(i % 50 + 1))
        c("SADD", f"numbers:{i}", *range(i % 50 + 1))
        c("SADD", f"names:{i}", *(f"member {n}" for n in range(i % 50 + 1)))
        c("ZADD", f"scores:{i}", 1.5, "a", i, "b", "-inf", "c")
        c("XADD", f"stream:{i % 10}", f"{i + 1}-1", "field", i)
    c("SET", "large", "q" * 300_000)
    c("HSET", "wide", *(w for i in range(2000) for w in (f"field {i}", i)))
    c("ZADD", "long", *(w for i in range(2000) for w in (i / 7, f"member {i}")))
    c("SET", "ends", "v", "EX", 5000)
    c("SETBIT", "bits", 100_000, 1)
    c("PFADD", "guess", *range(1000))
    c("XGROUP", "CREATE", "stream:1", "group", "0")
    c("XREADGROUP", "GROUP", "group", "reader", "COUNT", 3, "STREAMS", "stream:1", ">")


def changes(c, rounds):
    """Commands that change one key, or make one out of others."""
    random.seed(5)
    for _ in range(rounds):
        a, b = random.randrange(300), random.randrange(300)
        for words in random.sample([
            ("INCRBY", f"n:{a}", b), ("RENAME", f"n:{a}", f"n:{b}"), ("GETDEL", f"n:{b}"), ("SET", f"short:{a}", b, "PX", 40),
            ("SETRANGE", f"string:{a}", 3, "abc"), ("APPEND", f"string:{b}", "z"), ("DEL", f"string:{a}"),
            ("SETBIT", "bits", a * 7, b % 2), ("BITOP", "OR", "bits:2", "bits", f"string:{a}"), ("PFADD", "guess", b),
            ("HINCRBY", f"hash:{a}", "a", b), ("HDEL", f"hash:{b}", "b"), ("EXPIRE", f"hash:{a}", 5000 + b), ("PERSIST", f"hash:{b}"),
            ("LPOP", f"list:{a}"), ("RPUSH", f"list:{b}", a, b), ("LMOVE", f"list:{a}", f"list:{b}", "LEFT", "RIGHT"),
            ("COPY", f"list:{a}", f"copy:{b}", "REPLACE"), ("SORT", f"numbers:{a}", "STORE", f"sorted:{a}"),
            ("SPOP", f"names:{a}", 2), ("SMOVE", f"numbers:{a}", f"numbers:{b}", "1"),
            ("SINTERSTORE", f"both:{a}", f"numbers:{a}", f"numbers:{b}"), ("ZADD", f"scores:{b}", "GT", 3, "d"),
            ("ZINCRBY", f"scores:{a}", 0.25, "a"), ("ZREMRANGEBYRANK", f"scores:{a}", 0, 0),
            ("ZUNIONSTORE", f"sum:{a}", 2, f"scores:{a}", f"scores:{b}"), ("GEOADD", "places", 13.3 + a / 100, 38.1, f"p{b}"),
            ("XADD", f"stream:{a % 10}", "*", "f", b), ("XTRIM", f"stream:{b % 10}", "MAXLEN", 30), ("XDEL", f"stream:{a % 10}", "9-1"),
        ], 6):
            able(c)(*words)  # there may be another type by now


READ = {
    b"string": lambda c, k: c("GET", k),
    b"hash": lambda c, k: sorted(zip(*[iter(c("HGETALL", k))] * 2)),
    b"list": lambda c, k: c("LRANGE", k, 0, -1),
    b"set": lambda c, k: sorted(c("SMEMBERS", k)),
    # Servers before 7.2 write a score with more digits, and mean the same number.
    b"zset": lambda c, k: [(m, float(s)) for m, s in zip(*[iter(c("ZRANGE", k, 0, -1, "WITHSCORES"))] * 2)],
    b"stream": lambda c, k: (c("XRANGE", k, "-", "+"), c("XINFO", "GROUPS", k) and c("XPENDING", k, "group")),
}


def kind(c, key):
    """Kvrocks has a name of its own for a string whose bits were set, and one for a HyperLogLog."""
    name = c("TYPE", key)
    return b"string" if name in (b"bitmap", b"hyperloglog") else name


def places(c, key):
    """Positions as they were given. Garnet makes other scores of them than the others do."""
    names = sorted(c("ZRANGE", key, 0, -1))
    return names, [(round(float(x), 3), round(float(y), 3)) for x, y in c("GEOPOS", key, *names)]


def compare(a, b, without=()):
    """How many keys there are, and those that differ."""
    keys, garnet = set(), any(isinstance(c, Client) and "garnet_version" in c.info("server") for c in (a, b))
    for c in [*map(Client, a.primaries()), b] if isinstance(a, Cluster) else (a, b):
        cursor = b"0"
        while True:
            cursor, some = c("SCAN", cursor, "COUNT", 1000)
            keys.update(some)
            if cursor == b"0":
                break
    keys, wrong = {k for k in keys if not k.startswith(without)}, []
    for key in keys:
        read = READ[kind(a, key)]
        if b"hyperloglog" in (a("TYPE", key), b("TYPE", key)) or garnet and key == b"guess":
            read = lambda c, key: c("PFCOUNT", key)  # GET is refused for it, or shows a form of its own
        if garnet and key == b"places":
            read = places
        if kind(a, key) != kind(b, key) or read(a, key) != read(b, key) or abs(a("PTTL", key) - b("PTTL", key)) > 2000:
            wrong.append(key)
    for key in wrong[:5]:
        shown = [f"{k.decode()} {READ[k](c, key) if k in READ else ''}"[:150] for c in (a, b) for k in [kind(c, key)]]
        print(f"differs: {key.decode()}: {' | '.join(shown)}")
    return len(keys), wrong


class Writer(threading.Thread):
    """Appends 0, 1, 2 and so on to its list. After an error it tries the same number at the other address."""

    def __init__(self, name, ports, client=Client, count=0):
        super().__init__(daemon=True)
        self.key, self.ports, self.count, self.longest, self.errors, self.done = name, list(ports), count, 0.0, set(), False
        self.client, self.open = client, None

    def move(self, port):
        """The program starts again with another address. An answer it still waits for never comes."""
        self.ports, c = [port if self.client is Client else [port]], self.open
        c.close()

    def run(self):
        c, since = None, time.time()
        while not self.done:
            try:
                c = self.open = c or self.client(self.ports[0])
                c("RPUSH", self.key, self.count)
            except (OSError, Refused) as e:
                self.errors.add(str(e).split()[0])
                c = None
                self.ports.reverse()
                time.sleep(0.001)
                continue
            self.count += 1
            self.longest, since = max(self.longest, time.time() - since), time.time()


def role(c):
    return c.info("replication")


def product(about):
    names = {"kvrocks": "Kvrocks", "garnet": "Garnet", "dragonfly": "Dragonfly", "valkey": "Valkey", "redis": "Redis or KeyDB"}
    return next(f"{name} {about[key + '_version']}" for key, name in names.items() if key + "_version" in about)


def follows(c, primary):
    r = role(c)
    return r["role"] == "slave" and r["master_link_status"] == "up" and role(primary)["role"] == "master"


def move(a, b, port):
    """The writes go from the server a to the server b, which follows it and listens at this port."""
    if all(c("COMMAND", "INFO", "failover")[0] for c in (a, b)):
        a("FAILOVER", "TO", "127.0.0.1", port, "TIMEOUT", 5000)
    else:
        a("CONFIG", "SET", "min-replicas-to-write", 99)  # a write gets an error from now on
        wait("both have the same changes", lambda: role(a)["master_repl_offset"] == role(b)["slave_repl_offset"])
        b("REPLICAOF", "NO", "ONE")
        a("REPLICAOF", "127.0.0.1", port)
        a("CONFIG", "SET", "min-replicas-to-write", 0)
    wait("the roles have changed", lambda: follows(a, b))


def give_back(a, b, port):
    """The server a is Densor, and b got all changes from it."""
    a("FAILOVER", "TO", "127.0.0.1", port, "TIMEOUT", 5000)
    wait("the data is back", lambda: role(a)["mirror_state"] == "handed-back")


def trial(title, a, b, ports, way=move):
    """Moves the writes from a to b while clients write. True when nothing is missing."""
    writers = [Writer(f"{title}:{k}", ports) for k in range(8)]
    for w in writers:
        w.start()
    time.sleep(1)
    way(a, b, ports[1])
    time.sleep(1)
    for w in writers:
        w.done = True
    for w in writers:
        w.join()
    time.sleep(0.5)
    without = ()
    if way is give_back:
        # It answers again, and does not know what was written to the other one since.
        a("REPLICAOF", "NO", "ONE")
        without = title.encode()
    (missing, more), (keys, wrong) = lost(writers, b), compare(a, b, without)
    print(f"{title:5} {sum(w.count for w in writers):7,} acknowledged writes, lost {missing}, twice or out of order {more}. "
          f"{keys:,} keys compared, different {len(wrong)}. "
          f"Longest wait {max(w.longest for w in writers) * 1000:.0f} ms, errors: {', '.join(sorted(set().union(*(w.errors for w in writers)))) or 'none'}")
    return not (missing or more or wrong)


def lost(writers, b):
    """How many of the numbers that were acknowledged are missing at b, and how many are there twice or out of order."""
    missing = more = 0
    for w in writers:
        got = [int(n) for n in b("LRANGE", w.key, 0, -1)]
        missing += len(set(range(w.count)) - set(got))
        more += len(got) - len(set(got)) + (got != sorted(got))
    return missing, more


def form(old, folder, processes):
    """Three primaries and a replica of each."""
    ports = [OLD + n for n in range(6)]
    on = ["--cluster-enabled", "yes", "--cluster-node-timeout", "2000", "--save", ""]
    # Redis 8.12 starts no cluster without TLS until this setting is off. Older servers do not know it.
    alone = start(old, ports[0], folder / "alone")
    if Client(ports[0])("CONFIG", "GET", "cluster-bus-port-protected-mode"):
        on += ["--cluster-bus-port-protected-mode", "no"]
    alone.terminate()
    alone.wait()
    for p in ports:
        processes.append(start(old, p, folder / f"old-{p}", *on))
    c = [Client(p) for p in ports]
    for n in range(3):
        c[n]("CLUSTER", "SET-CONFIG-EPOCH", n + 1)
        c[n]("CLUSTER", "ADDSLOTS", *range(16384 * n // 3, 16384 * (n + 1) // 3))
    for p in ports[1:]:
        c[0]("CLUSTER", "MEET", "127.0.0.1", p)
    facts = lambda x: x("CLUSTER", "INFO").decode()
    wait("the servers know each other", lambda: all("cluster_known_nodes:6" in facts(x) for x in c))
    for n in range(3):
        wait("a replica has its primary", lambda: c[n + 3]("CLUSTER", "REPLICATE", c[n]("CLUSTER", "MYID").decode()))
    wait("the cluster is ready", lambda: all("cluster_state:ok" in facts(x) for x in c)
         and all(x.info("replication")["master_link_status"] == "up" for x in c[3:]))
    return ports


def pipe(c, commands):
    """The answers to many commands that are sent together."""
    text = lambda words: b"*%d\r\n" % len(words) + b"".join(b"$%d\r\n%s\r\n" % (len(w), w) for w in (str(w).encode() for w in words))
    for at in range(0, len(commands), 5000):
        some = commands[at : at + 5000]
        c.sock.sendall(b"".join(map(text, some)))
        yield from (c.reply() for _ in some)


def many(place):
    """Small values, so that there is something to do for a while: which client has to be asked for which of them."""
    if not isinstance(place, Cluster):
        return [(place, range(KEYS))]
    parts = place.at(place.ports[0])("CLUSTER", "SLOTS")
    slots = {n: part[2][1] for part in parts for n in range(part[0], part[1] + 1)}
    some = {port: [] for port in slots.values()}
    for i in range(KEYS):
        some[slots[place.slot("GET", f"many:{i}")]].append(i)
    return [(Client(port), l) for port, l in some.items()]


def values(place):
    """The small values as they are now."""
    l = {i: v for c, l in many(place) for i, v in zip(l, pipe(c, [("GET", f"many:{i}") for i in l]))}
    return [l[i] for i in range(KEYS)]


def changed(place):
    """How many of them are not what they were."""
    return sum(v != b"value %d" % i for i, v in enumerate(values(place)))


def by_takeover(old, new, folder, processes):
    """A cluster has no single server that another one could follow. Densor asks each primary for its keys."""
    ports = form(old, folder, processes)
    a = Cluster(ports)
    fill(a)
    for c, l in many(a):
        list(pipe(c, [("SET", f"many:{i}", f"value {i}") for i in l]))
    writers = [Writer(f"over:{k}", [ports], Cluster) for k in range(8)]
    [w.start() for w in writers]
    time.sleep(1)
    begin, seeds = time.time(), f"127.0.0.1:{ports[1]},127.0.0.1:{ports[0]}"
    more = ["--save", "", "--cluster-enabled", "yes", "--takeover", seeds, "--takeover-pause-writes", "yes", "--mirror", seeds]
    processes.append(start(new, NEW, folder / "new", *more))
    b = Client(NEW)
    state, count = lambda: b.info("replication"), lambda: sum(w.count for w in writers)
    before = count()
    for w in writers:
        time.sleep(0.03)
        w.move(NEW)
    processes[2].kill()
    early = state()["takeover_state"]
    wait("all data is there", lambda: state()["takeover_state"] == "done", 300)
    took, over = time.time() - begin, max(w.longest for w in writers)
    small = changed(b)
    print(f"over  {before:,} writes acknowledged by the cluster and {count() - before:,} by Densor so far, small values that "
          f"changed {small}. Longest wait {over * 1000:.0f} ms, all data there after {took:.1f} s, a primary killed "
          f"{'while it came' if early != 'done' else 'too late'}")
    # From now on the old cluster gets every change. Some keys are deleted here, and another primary fails there.
    ready = lambda: state()["mirror_state"] == "following"
    wait("the old cluster gets the changes", ready, 300)
    list(pipe(b, [("DEL", f"many:{i}") for i in range(0, KEYS, 10)]))
    time.sleep(1)
    processes[1].kill()
    time.sleep(1)
    wait("the old cluster has everything again", ready, 300)
    begin, here = time.time(), count()
    b("FAILOVER", "TO", "127.0.0.1", ports[0], "TIMEOUT", 10000)
    wait("the data is back", lambda: state()["mirror_state"] == "handed-back")
    took = time.time() - begin
    time.sleep(1)
    for w in writers:
        w.done = True
    [w.join() for w in writers]
    del ports[1:3]
    a, (missing, twice) = Cluster(ports), lost(writers, Cluster(ports))
    b("REPLICAOF", "NO", "ONE")  # to read what is here
    keys, wrong = compare(a, b, (b"over:", b"many:"))
    late = sum(x != y for x, y in zip(values(a), values(b)))
    print(f"back  {here - before:,} writes acknowledged by Densor in all, another primary killed there, one command that took "
          f"{took * 1000:.0f} ms, and {count() - here:,} writes acknowledged by the cluster since. Of all {count():,} lost {missing}, "
          f"twice or out of order {twice}. {keys + KEYS:,} keys compared, different {len(wrong) + late}. "
          f"Longest wait {max(w.longest for w in writers) * 1000:.0f} ms")
    return not (missing or twice or wrong or small or late)


def by_file(a, new, folder):
    """Dragonfly lets no other server follow it. It writes a file, and afterwards it follows by itself."""
    a("CLIENT", "PAUSE", 3_600_000, "WRITE")
    a("SAVE", "RDB", "densor")
    (folder / "new").mkdir()
    shutil.copy(folder / "old" / "densor.rdb", folder / "new" / "dump.rdb")
    process = start(new, NEW, folder / "new", "--save", "")
    b = Client(NEW)
    keys, wrong = compare(a, b)
    print(f"over  {keys:,} keys compared, different {len(wrong)}")
    a("REPLICAOF", "127.0.0.1", NEW)
    time.sleep(7)  # until the copy has begun
    b("SET", "later", 1)
    b("HSET", "hash:1", "later", 2)
    wait("the change arrives", lambda: a("GET", "later") == b"1", 90)
    keys, again = compare(a, b)
    print(f"back  {keys:,} keys compared, different {len(again)}")
    return process, not (wrong or again)


def own(old, folder, processes):
    """The port of the old server. It runs already, or it starts now."""
    if re.fullmatch(r"[\w.]+:\d+", old):
        return int(old.rsplit(":")[-1])
    processes.append(start(old, OLD, folder / "old", *(["--dbfilename="] if "dragonfly" in old else ["--save", ""])))
    return OLD


def by_asking(old, new, folder, processes):
    """The old server lets nobody follow it. Densor asks for its keys, and gives it every change from then on."""
    port = own(old, folder, processes)
    a = Client(port)
    about = a.info("server")
    garnet = "garnet_version" in about
    print(f"{product(about)} lets nobody follow it, to Densor and back")
    fill(able(a))
    changes(a, 3000)
    list(pipe(a, [("SET", f"many:{i}", f"08{i}") for i in range(KEYS // 10)]))
    if "kvrocks_version" in about:
        a("DEL", "guess")  # it gives nobody the contents of a HyperLogLog
    time.sleep(0.2)  # some keys end soon
    kept = Kept(port)
    compare(kept, kept)
    writers = [Writer(f"over:{k}", [port]) for k in range(8)]
    [w.start() for w in writers]
    time.sleep(1)
    if garnet:
        for w in writers:
            w.done = True
        [w.join() for w in writers]
        writers = [Writer(w.key, [NEW], count=w.count) for w in writers]
        [w.start() for w in writers]
    begin, there, at = time.time(), sum(w.count for w in writers), f"127.0.0.1:{port}"
    more = ["--garnet-geo-keys", "places"] if garnet else ["--takeover-pause-writes", "yes"]
    processes.append(start(new, NEW, folder / "new", "--save", "", "--takeover", at, "--mirror", at, *more))
    b = Client(NEW)
    if not garnet:
        for w in writers:
            w.move(NEW)
    first = b("DBSIZE")
    keys, wrong = compare(kept, b, (b"over:",))
    wait("all data is there", lambda: role(b)["takeover_state"] == "done", 300)
    wait("the old server gets the changes", lambda: role(b)["mirror_state"] == "following", 300)
    for w in writers:
        w.done = True
    [w.join() for w in writers]
    missing, twice = lost(writers, b)
    print(f"over  {there:,} writes acknowledged by the old server and {sum(w.count for w in writers) - there:,} by Densor, lost "
          f"{missing}, twice or out of order {twice}. {keys:,} keys compared from the moment when Densor had {first:,} of them, "
          f"different {len(wrong)}. Longest wait {max(w.longest for w in writers) * 1000:.0f} ms")
    return trial("back", b, a, (NEW, port), give_back) and not (wrong or missing or twice)


def by_mirror(old, new, folder, processes):
    """The old server follows nobody. It is a target like any other."""
    port = own(old, folder, processes)
    a = Client(port)
    processes.append(start(new, NEW, folder / "new", "--save", "", "--mirror", f"127.0.0.1:{port}"))
    b = Client(NEW)
    fill(b)
    changes(b, 3000)
    time.sleep(0.2)  # some keys end soon
    wait("it has everything", lambda: (role(b)["mirror_state"], role(b)["mirror_keys_waiting"]) == ("following", "0"))
    keys, wrong = compare(b, a)
    print(f"over  {keys:,} keys compared, different {len(wrong)}, refused there {role(b)['mirror_keys_refused']}")
    return trial("back", b, a, (NEW, port), give_back) and not wrong


def main(old, new, last=None, mode=None):
    folder, processes, good = Path(tempfile.mkdtemp(prefix="switch-")), [], False
    try:
        if mode == "--cluster":
            print(f"A cluster to Densor and back ({old.split()[0]})")
            good = by_takeover(old, new, folder, processes)
            return 0 if good else 1
        if mode == "--mirror":
            print(f"Densor with a mirror ({old.split()[0]})")
            good = by_mirror(old, new, folder, processes)
            return 0 if good else 1
        if mode == "--takeover":
            good = by_asking(old, new, folder, processes)
            return 0 if good else 1
        dragonfly = "dragonfly" in old
        a = Client(own(old, folder, processes))
        fill(a)
        print(f"{product(a.info('server'))} to Densor and {'on' if last else 'back'} ({(last or old).split()[0]})")
        if dragonfly:
            process, good = by_file(a, new, folder)
            processes.append(process)
        else:
            processes.append(start(new, NEW, folder / "new", "--save", "", "--replicaof", "127.0.0.1", str(OLD)))
            b = Client(NEW)
            wait("Densor follows", lambda: follows(b, a))
            good = trial("over", a, b, (OLD, NEW))
            if last:
                processes.append(start(last, LAST, folder / "last", "--save", "", "--replicaof", "127.0.0.1", str(NEW)))
                c = Client(LAST)
                wait("the last one follows", lambda: follows(c, b))
                good &= trial("on", b, c, (NEW, LAST))
            else:
                good &= trial("back", b, a, (NEW, OLD))
    finally:
        for p in processes:
            p.kill()
            p.wait()
        shutil.rmtree(folder) if good else print(f"what the servers said: {folder}/*/log")
    return 0 if good else 1


if __name__ == "__main__":
    is_mode = lambda w: w in ("--cluster", "--mirror", "--takeover")
    modes, words = [w for w in sys.argv[1:] if is_mode(w)], [w for w in sys.argv[1:] if not is_mode(w)]
    if len(modes) > 1 or len(words) not in ((2,) if modes else (2, 3)):
        sys.exit(__doc__)
    sys.exit(main(*words, mode=modes[0] if modes else None))
