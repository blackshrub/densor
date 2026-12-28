#!/usr/bin/env python3
"""Moves a running server to Densor and back while eight clients write, and looks for what got lost on the way.

    bench/switch.py "valkey-server" "target/release/densor-server"
    bench/switch.py "dragonfly --proactor_threads=4 --maxmemory=4gb" "target/release/densor-server"
    bench/switch.py "redis-server" "target/release/densor-server" "valkey-server"

The arguments are commands. A third one is a server that takes over from Densor, instead of the way back. Each server gets a port and an empty folder of its own, and all end with this script.

The old server is filled with all types of data. Densor follows it. Then FAILOVER TO moves the writes, on servers before
Redis 6.2 four other commands do, and for Dragonfly it is a file. Each client appends its own numbers to a list of its own,
so a number that is missing, twice or out of order shows. At the end every key of both servers is compared.
It ends with 1 when a write was lost or a key differs."""
import re, shlex, shutil, socket, subprocess, sys, tempfile, threading, time
from pathlib import Path

OLD, NEW, LAST = 6500, 6600, 6700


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

    def info(self, part):
        return dict(re.findall(r"^(\w+):([^\r\n]*)", self("INFO", part).decode(), re.M))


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


def compare(a, b):
    """How many keys there are, and those that differ."""
    keys = set()
    for c in (a, b):
        cursor = b"0"
        while True:
            cursor, some = c("SCAN", cursor, "COUNT", 1000)
            keys.update(some)
            if cursor == b"0":
                break
    wrong = []
    for key in keys:
        kind = a("TYPE", key)
        if b("TYPE", key) != kind or READ[kind](a, key) != READ[kind](b, key) or abs(a("PTTL", key) - b("PTTL", key)) > 2000:
            wrong.append(key)
    for key in wrong[:5]:
        print(f"differs: {key.decode()} {str(READ[a('TYPE', key)](a, key))[:150]} | {str(READ[a('TYPE', key)](b, key))[:150]}")
    return len(keys), wrong


class Writer(threading.Thread):
    """Appends 0, 1, 2 and so on to its list. After an error it tries the same number at the other address."""

    def __init__(self, name, ports):
        super().__init__(daemon=True)
        self.key, self.ports, self.count, self.longest, self.errors, self.done = name, list(ports), 0, 0.0, set(), False

    def run(self):
        c, since = None, time.time()
        while not self.done:
            try:
                c = c or Client(self.ports[0])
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
    lost = more = 0
    for w in writers:
        got = [int(n) for n in b("LRANGE", w.key, 0, -1)]
        lost += len(set(range(w.count)) - set(got))
        more += len(got) - len(set(got)) + (got != sorted(got))
    keys, wrong = compare(a, b)
    print(f"{title:5} {sum(w.count for w in writers):7,} acknowledged writes, lost {lost}, twice or out of order {more}. "
          f"{keys:,} keys compared, different {len(wrong)}. "
          f"Longest wait {max(w.longest for w in writers) * 1000:.0f} ms, errors: {', '.join(sorted(set().union(*(w.errors for w in writers)))) or 'none'}")
    return not (lost or more or wrong)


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


def main(old, new, last=None):
    folder, processes, good = Path(tempfile.mkdtemp(prefix="switch-")), [], False
    try:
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
    if len(sys.argv) not in (3, 4):
        sys.exit(__doc__)
    sys.exit(main(*sys.argv[1:]))
