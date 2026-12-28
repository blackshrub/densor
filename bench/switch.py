#!/usr/bin/env python3
"""Moves a running server to Densor and back while eight clients write, and looks for what got lost on the way.

    bench/switch.py "valkey-server" "target/release/densor-server"
    bench/switch.py "dragonfly --proactor_threads=4 --maxmemory=4gb" "target/release/densor-server"
    bench/switch.py "redis-server" "target/release/densor-server" "valkey-server"
    bench/switch.py --cluster "valkey-server" "target/release/densor-server"

The arguments are commands. A third one is a server that takes over from Densor, instead of the way back. Each server gets a
port and an empty folder of its own, and all end with this script.

The old server is filled with all types of data. Densor follows it. Then FAILOVER TO moves the writes, on servers before
Redis 6.2 four other commands do, and for Dragonfly it is a file. Each client appends its own numbers to a list of its own,
so a number that is missing, twice or out of order shows. At the end every key of both servers is compared.

With --cluster there are three primaries with a replica each. Densor starts with two of their addresses, takes all their data
and keeps their writes waiting. The clients get its address one after the other, and one primary is killed while the data still
comes. The way back is the import of the tool that belongs to the old server, such as valkey-cli.

It ends with 1 when a write was lost or a key differs."""
import binascii, re, shlex, shutil, socket, subprocess, sys, tempfile, threading, time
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


READ = {
    b"string": lambda c, k: c("GET", k),
    b"hash": lambda c, k: sorted(zip(*[iter(c("HGETALL", k))] * 2)),
    b"list": lambda c, k: c("LRANGE", k, 0, -1),
    b"set": lambda c, k: sorted(c("SMEMBERS", k)),
    # Servers before 7.2 write a score with more digits, and mean the same number.
    b"zset": lambda c, k: [(m, float(s)) for m, s in zip(*[iter(c("ZRANGE", k, 0, -1, "WITHSCORES"))] * 2)],
    b"stream": lambda c, k: (c("XRANGE", k, "-", "+"), c("XPENDING", k, "group") if k == b"stream:1" else 0),
}


def compare(a, b, without=()):
    """How many keys there are, and those that differ."""
    keys = set()
    for c in [*map(Client, a.primaries()), b] if isinstance(a, Cluster) else (a, b):
        cursor = b"0"
        while True:
            cursor, some = c("SCAN", cursor, "COUNT", 1000)
            keys.update(some)
            if cursor == b"0":
                break
    keys, wrong = {k for k in keys if not k.startswith(without)}, []
    for key in keys:
        kind = a("TYPE", key)
        if b("TYPE", key) != kind or READ[kind](a, key) != READ[kind](b, key) or abs(a("PTTL", key) - b("PTTL", key)) > 2000:
            wrong.append(key)
    for key in wrong[:5]:
        print(f"differs: {key.decode()} {str(READ[a('TYPE', key)](a, key))[:150]} | {str(READ[a('TYPE', key)](b, key))[:150]}")
    return len(keys), wrong


class Writer(threading.Thread):
    """Appends 0, 1, 2 and so on to its list. After an error it tries the same number at the other address."""

    def __init__(self, name, ports, client=Client):
        super().__init__(daemon=True)
        self.key, self.ports, self.count, self.longest, self.errors, self.done = name, list(ports), 0, 0.0, set(), False
        self.client, self.open = client, None

    def move(self, port):
        """The program starts again with another address. An answer it still waits for never comes."""
        self.ports, self.client, c = [port], Client, self.open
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


def trial(title, a, b, ports):
    """Moves the writes from a to b while clients write. True when nothing is missing."""
    writers = [Writer(f"{title}:{k}", ports) for k in range(8)]
    for w in writers:
        w.start()
    time.sleep(1)
    move(a, b, ports[1])
    time.sleep(1)
    for w in writers:
        w.done = True
    for w in writers:
        w.join()
    time.sleep(0.5)
    (missing, more), (keys, wrong) = lost(writers, b), compare(a, b)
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


def changed(place):
    """How many of the small values are not what they were."""
    return sum(v != b"value %d" % i for c, l in many(place) for i, v in zip(l, pipe(c, [("GET", f"many:{i}") for i in l])))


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
    more = ["--save", "", "--appendonly", "yes"]
    processes.append(start(new, NEW, folder / "new", *more, "--takeover", seeds, "--takeover-pause-writes", "yes"))
    b, state = Client(NEW), lambda: b.info("replication")["takeover_state"]
    before = sum(w.count for w in writers)
    for w in writers:
        time.sleep(0.03)
        w.move(NEW)
    processes[2].kill()
    early = state()
    wait("all data is there", lambda: state() == "done", 300)
    took = time.time() - begin
    for w in writers:
        w.done = True
    [w.join() for w in writers]
    ports.remove(OLD + 2)
    a, (missing, twice) = Cluster(ports), lost(writers, b)
    keys, wrong = compare(a, b, (b"over:", b"many:"))
    small = changed(b)
    # Some are deleted here before the way back. The old cluster still has them.
    gone = [f"many:{i}" for i in range(0, KEYS, 10)]
    list(pipe(b, [("DEL", k) for k in gone]))
    print(f"over  {before:,} writes acknowledged by the cluster and {sum(w.count for w in writers) - before:,} by Densor, lost "
          f"{missing}, twice or out of order {twice}. {keys + KEYS:,} keys compared, different {len(wrong) + small}. "
          f"Longest wait {max(w.longest for w in writers) * 1000:.0f} ms, all data there after {took:.1f} s, a primary killed "
          f"{'while it came' if early != 'done' else 'too late'}")
    # An import takes a source that is no cluster. The writes have ended. The old cluster is emptied before it, so nothing
    # comes back that was deleted meanwhile.
    processes[-1].terminate()
    processes[-1].wait()
    processes.append(start(new, NEW, folder / "new", *more))
    wait("the old cluster takes writes again", lambda: a("SET", "ends", "x") == b"OK")
    tool = shlex.split(old)[0].replace("-server", "-cli")
    who = "primaries" if "valkey" in tool else "masters"
    subprocess.run([tool, "--cluster", "call", f"127.0.0.1:{ports[0]}", "flushall", f"--cluster-only-{who}"], check=True, stdout=subprocess.DEVNULL)
    words = [tool, "--cluster", "import", f"127.0.0.1:{ports[0]}", "--cluster-from", f"127.0.0.1:{NEW}", "--cluster-copy", "--cluster-replace"]
    begin, r = time.time(), subprocess.run(words, stdout=open(folder / "import", "wb"), stderr=subprocess.STDOUT)
    b = Client(NEW)
    took = time.time() - begin
    (again, bad), late = compare(a, b, (b"many:",)), changed(a) - len(gone)
    print(f"back  {again + KEYS:,} keys compared, different {len(bad) + late}, {len(gone):,} of them deleted meanwhile. "
          f"The import took {took:.1f} s and ended with {r.returncode}")
    return not (missing or twice or wrong or small or bad or late or r.returncode)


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


def main(old, new, last=None, cluster=False):
    folder, processes, good = Path(tempfile.mkdtemp(prefix="switch-")), [], False
    try:
        if cluster:
            print(f"A cluster to Densor and back ({old.split()[0]})")
            good = by_takeover(old, new, folder, processes)
            return 0 if good else 1
        dragonfly = "dragonfly" in old
        processes.append(start(old, OLD, folder / "old", *(["--dbfilename="] if dragonfly else ["--save", ""])))
        a = Client(OLD)
        fill(a)
        about = a.info("server")
        name = next((f"{n} {about[k]}" for k, n in (("dragonfly_version", "Dragonfly"), ("valkey_version", "Valkey"), ("redis_version", "Redis or KeyDB")) if k in about))
        print(f"{name} to Densor and {'on' if last else 'back'} ({(last or old).split()[0]})")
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
    words = [w for w in sys.argv[1:] if w != "--cluster"]
    cluster = len(words) + 1 < len(sys.argv)
    if len(words) not in ((2,) if cluster else (2, 3)):
        sys.exit(__doc__)
    sys.exit(main(*words, cluster=cluster))
