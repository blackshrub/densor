"""fill.py SERVER PORT CASE [FOLDER BENCH PID]: puts the data of one case of memory.sh into a server and prints how many
records and bytes that were. "0 0" when the server has no such type. CASE used: what the server counts as its memory. CASE kept: how many records memcached holds."""
import json
import os
import resource
import socket
import subprocess
import sys

server, port, case = sys.argv[1], int(sys.argv[2]), sys.argv[3]
memcached = server == "memcached"


def ask(line):
    """One request, the reply as text."""
    with socket.create_connection(("127.0.0.1", port), 30) as s:
        s.sendall(line + b"\r\n")
        got = b""
        while not got.endswith(b"END\r\n" if memcached else b"\r\n") or (got[:1] == b"$" and len(got) < int(got[1:got.index(b"\r")]) + 7):
            part = s.recv(1 << 16)
            if not part:
                break
            got += part
        return got.decode(errors="replace")


if case == "kept":
    print(next(l.split()[2] for l in ask(b"stats").splitlines() if l.startswith("STAT curr_items ")))
    sys.exit()
if case == "used":
    try:
        text = ask(b"stats" if memcached else b"INFO memory")
    except OSError:
        text = ""
    want = "STAT bytes " if memcached else "used_memory:"
    print(next((l[len(want):].strip() for l in text.splitlines() if l.startswith(want)), 0))
    sys.exit()

folder, bench, pid = sys.argv[4], sys.argv[5], sys.argv[6]


def by_bench(keys, *more):
    words = ["--memcached"] if memcached else []
    subprocess.run([bench, "fill", "--port", str(port), "--keys", str(keys), "--threads", "8", *words, *more], check=True, stdout=2)


def records(name, most):
    out = []
    with open(f"{folder}/{name}", "rb") as f:
        for line in f:
            out.append(line.rstrip(b"\n"))
            if len(out) == most:
                break
    return out


def send(commands):
    """Commands of a Redis server, 500 at once. True when all of them were taken."""
    with socket.create_connection(("127.0.0.1", port), 60) as s:
        f = s.makefile("rb")
        some, n = [], 0
        for c in commands:
            some.append(b"*%d\r\n" % len(c) + b"".join(b"$%d\r\n%s\r\n" % (len(x), x) for x in c))
            n += 1
            if n % 500 == 0:
                s.sendall(b"".join(some))
                some.clear()
                for _ in range(500):
                    if f.readline()[:1] == b"-":
                        return False
        s.sendall(b"".join(some))
        return all(f.readline()[:1] != b"-" for _ in range(len(some)))


def many(name, key, items, each=1000):
    for i in range(0, len(items), each):
        yield (name, key, *[x for item in items[i:i + each] for x in item])


def weight(items):
    return sum(len(x) for item in items for x in item)


done, size = 0, 0
if case == "small":
    done, size = 2_000_000, 2_000_000 * 80
    by_bench(done, "--size", "64")
elif case in ("events", "commits"):
    lines = records(case + ".jsonl", 1_000_000 if case == "events" else 400_000)
    by_bench(len(lines), "--lines", f"{folder}/{case}.jsonl")
    done, size = len(lines), sum(map(len, lines)) + 16 * len(lines)
elif case == "idle":
    resource.setrlimit(resource.RLIMIT_NOFILE, (65536, 65536))
    # The connections have to stay until the memory was read: a process of its own holds them until the server ends.
    if os.fork() == 0:
        devnull = os.open(os.devnull, os.O_RDWR)
        os.dup2(devnull, 1)
        open_ones = []
        for _ in range(5_000):
            s = socket.create_connection(("127.0.0.1", port), 30)
            s.sendall(b"version\r\n" if memcached else b"PING\r\n")
            if not s.recv(100):
                sys.exit(f"{server} refused a connection")
            open_ones.append(s)
        s.settimeout(None)
        while os.path.exists(f"/proc/{pid}") and s.recv(1):
            pass
        os._exit(0)
    import time
    for _ in range(600):
        time.sleep(0.1)
        with open("/proc/net/tcp") as f:
            if sum(1 for l in f if l.split()[1].endswith(":%04X" % port) and l.split()[3] == "01") >= 5_000:
                break
    else:
        sys.exit(f"{server} does not keep 5,000 connections")
    done, size = 5_000, 0
elif not memcached:
    if case == "hash":
        items = []
        for i, l in enumerate(records("events.jsonl", 1_000_000)):
            e = json.loads(l)
            fields = {"id": e["id"], "type": e["type"], "actor": e["actor"]["login"], "actor_id": e["actor"]["id"], "repo": e["repo"]["name"],
                      "repo_id": e["repo"]["id"], "created_at": e["created_at"], "public": int(e["public"])}
            items.append((b"HSET", b"event:%010d" % i, *[str(x).encode() for kv in fields.items() for x in kv]))
        done, size = len(items), weight(items) - 4 * len(items)
        ok = send(items)
    elif case == "zset":
        names = [json.loads(l)["actor"]["login"].encode() for l in records("events.jsonl", 1_000_000)]
        pairs = [(b"%d" % (i * 7919 % 1_000_003), b"%s:%d" % (n, i)) for i, n in enumerate(names)]
        done, size = 2 * len(pairs), 2 * weight(pairs)
        ok = send(many(b"ZADD", b"board", pairs)) and send((b"ZADD", b"board:%d" % (i // 10), *[x for p in pairs[i:i + 10] for x in p])
                                                           for i in range(0, len(pairs), 10))
    elif case == "set":
        names = [(b"%s:%d" % (json.loads(l)["repo"]["name"].encode(), i),) for i, l in enumerate(records("events.jsonl", 1_000_000))]
        done, size = len(names), weight(names)
        ok = send(many(b"SADD", b"names", names))
    elif case == "list":
        lines = [(l,) for l in records("events.jsonl", 300_000)]
        done, size = len(lines), weight(lines)
        ok = send(many(b"RPUSH", b"queue", lines, 100))
    if not ok:
        done = size = 0
print(done, size)
