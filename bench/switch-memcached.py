#!/usr/bin/env python3
"""Densor takes the place of a pool of Memcached servers, whose keys follow while clients work with all of them.

    bench/switch-memcached.py "MEMCACHED COMMAND" "DENSOR COMMAND"
        [--servers 2] [--keys 500000] [--clients 4] [--seed 1] [--cut]

Every client compares each answer with what one Memcached would have said that had all the data from the start. Then all
keys are compared, and the old servers looked at: nothing may have changed there. With --cut one of them is killed in the
middle. Its keys that were not here yet may be missing then, as with any other client.
Ports: 7311 and following, 7391 and 7392. Ends with 1 when anything differs."""
import argparse
import base64
import multiprocessing
import os
import random
import shlex
import shutil
import socket
import subprocess
import sys
import tempfile
import time
import zlib

FIRST, DENSOR, REDIS = 7311, 7391, 7392
PART = 200


class Server:
    def __init__(self, port):
        self.s = socket.create_connection(("127.0.0.1", port), 20)
        self.b = b""

    def line(self):
        while (end := self.b.find(b"\n")) < 0:
            self.more()
        line, self.b = self.b[:end].rstrip(b"\r"), self.b[end + 1:]
        return line

    def more(self):
        got = self.s.recv(1 << 20)
        if not got:
            raise EOFError("the connection ended")
        self.b += got

    def bytes(self, n):
        while len(self.b) < n + 2:
            self.more()
        data, self.b = self.b[:n], self.b[n + 2:]
        return data

    def answer(self):
        """The first line, and the value if there is one."""
        line = self.line()
        if line.startswith(b"VA "):
            return line, self.bytes(int(line.split()[1]))
        if line.startswith(b"VALUE "):
            value = self.bytes(int(line.split()[3]))
            assert self.line() == b"END"
            return line, value
        return line, None

    def ask(self, requests):
        self.s.sendall(b"".join(requests))
        return [self.answer() for _ in requests]


def name(key):
    """A key as a request has it: with blanks it goes as Base64."""
    plain = all(c > 32 and c != 127 for c in key)
    return (key, b"") if plain else (base64.b64encode(key), b" b")


def wait(port, process):
    for _ in range(500):
        try:
            return socket.create_connection(("127.0.0.1", port), 1).close()
        except OSError:
            if process.poll() is not None:
                sys.exit(f"the server on port {port} ended")
            time.sleep(0.02)
    sys.exit(f"nobody answers on port {port}")


def record(r, i):
    """Key, flags, value and seconds to live of one item."""
    key = b"%s:%d" % (r.choice([b"user", b"page", b"session", "caf\u00e9".encode()]), i)
    if r.random() < 0.02 and META:
        key = b"with a blank %d" % i
    if r.random() < 0.01:
        key += b"x" * (250 - len(key) if key[:4] != b"with" else 100)
    size = r.choices([0, r.randrange(1, 60), r.randrange(60, 600), r.randrange(600, 20000), 400000], [2, 40, 55, 3, 0.02])[0]
    text = b'{"id":%d,"name":"%s","text":"' % (i, r.choice([b"Anna", b"Ben", b"Citra", b"Dewi"]))
    value = (text + b"some words that come again and again " * (size // 37 + 1))[:size]
    if r.random() < 0.1:
        value = b"%d" % r.randrange(1000000)
    flags = r.choice([0, 0, 0, 1, 5, 32, 0xFFFFFFFF])
    live = r.choice([0, 0, 0, 100, 3600, 86400, 86400, r.randrange(4, 15)])
    return key, flags, value, live


class Item:
    def __init__(self, flags, value, end, stale=False):
        self.flags, self.value, self.end, self.stale = flags, value, end, stale

    def alive(self, now):
        """None: it ends about now, so nobody can tell."""
        return True if self.end == 0 or self.end > now + 2.5 else False if self.end < now - 2.5 else None


class Client:
    def __init__(self, seed, keys, items, old, may_miss):
        self.r, self.keys, self.items, self.old, self.may_miss = random.Random(seed), keys, items, old, may_miss
        self.wrong, self.answers, self.early, self.missed, self.new = [], 0, 0, 0, 0

    def item(self, key, now):
        """(sure, item) as the keys are now."""
        item = self.items.get(key)
        alive = item.alive(now) if item else False
        return alive is not None, item if alive else None

    def request(self, now):
        """One request, and what checks the answer."""
        r = self.r
        key = r.choice(self.keys)
        sure, item = self.item(key, now)
        # Marks of Memcached make the other commands another story.
        if not sure or item and item.stale:
            return self.read(key, sure, item)
        k, b = name(key)
        what = r.choices(["read", "get", "gat", "set", "ms", "add", "replace", "append", "incr", "delete", "touch"],
                         [30, 20, 5, 12, 8, 5, 4, 5, 6, 3, 4])[0]
        if b and what not in ("read", "ms"):
            what = "read"
        if len(key) > 245 and what in ("append",):
            what = "get"
        self.new += 1
        value, flags, live = b"new %d" % self.new, r.choice([0, 3, 77]), r.choice([0, 0, 500, 5000])
        end = now + live if live else 0
        head = b"%s %d %d %d\r\n" % (k, flags, live, len(value))
        if what == "read":
            return self.read(key, sure, item)
        if what == "get":
            def check(line, got):
                if item is None:
                    return line == b"END"
                return line == b"VALUE %s %d %d" % (k, item.flags, len(item.value)) and got == item.value
            return b"get %s\r\n" % k, check, key, None
        if what in ("gat", "touch"):
            def check(line, got):
                if item is None:
                    return line == (b"END" if what == "gat" else b"NOT_FOUND")
                item.end = end
                return line == b"TOUCHED" if what == "touch" else got == item.value
            return b"%s\r\n" % (b"gat %d %s" % (live, k) if what == "gat" else b"touch %s %d" % (k, live)), check, key, None
        if what in ("set", "ms"):
            def check(line, _):
                self.items[key] = Item(flags, value, end)
                return line == (b"STORED" if what == "set" else b"HD")
            if what == "ms":
                return b"ms %s %d%s F%d T%d\r\n%s\r\n" % (k, len(value), b, flags, live, value), check, key, None
            return b"set " + head + value + b"\r\n", check, key, None
        if what in ("add", "replace"):
            def check(line, _):
                if (item is None) != (what == "add"):
                    return line == b"NOT_STORED"
                self.items[key] = Item(flags, value, end)
                return line == b"STORED"
            return what.encode() + b" " + head + value + b"\r\n", check, key, None
        if what == "append":
            def check(line, _):
                if item is None:
                    return line == b"NOT_STORED"
                item.value += value
                return line == b"STORED"
            return b"append " + head + value + b"\r\n", check, key, None
        if what == "incr":
            def check(line, _):
                if item is None:
                    return line == b"NOT_FOUND"
                if not item.value.isdigit() or len(item.value) > 20:
                    return line.startswith(b"CLIENT_ERROR cannot increment")
                item.value = b"%d" % (int(item.value) + 7)
                return line == item.value
            return b"incr %s 7\r\n" % k, check, key, None

        def check(line, _):
            self.items.pop(key, None)
            return line == (b"NOT_FOUND" if item is None else b"DELETED")
        return b"delete %s\r\n" % k, check, key, None

    def read(self, key, sure, item):
        k, b = name(key)
        real = self.items.get(key)

        def check(line, got):
            if line == b"EN":
                return item is None or not sure
            if real is None:
                return False
            words = line.split()
            left = int(next(w for w in words if w[:1] == b"t")[1:])
            want = real.end - time.time() if real.end else -1
            # Older servers tell the end only later.
            right = self.old or (left == -1 if want == -1 else abs(left - want) < 2.6)
            return got == real.value and b"f%d" % real.flags in words and right and (b"X" in words) == real.stale
        return b"mg %s v f t%s\r\n" % (k, b), check, key, None

    def step(self, server, n):
        now, l, used = time.time(), [], set()
        while len(l) < n:
            q = self.request(now)
            # The answers of a batch do not depend on each other.
            if q[2] not in used:
                used.add(q[2])
                l.append(q)
        for (request, check, key, _), (line, got) in zip(l, server.ask([q[0] for q in l])):
            self.answers += 1
            if check(line, got):
                continue
            if self.may_miss(key) and self.missing(key, request, line):
                self.missed += 1
            else:
                item = self.items.get(key)
                self.wrong.append((request[:100], line[:100], (got or b"")[:60], item and (item.flags, item.value[:60], item.end, item.stale)))

    def missing(self, key, request, line):
        """Whether the answer is that of a server without the key. Whatever a write left is not followed any more."""
        self.items.pop(key, None)
        self.keys.remove(key)
        return line in (b"END", b"EN", b"NOT_FOUND", b"NOT_STORED", b"STORED")


def state():
    s = Server(REDIS)
    s.s.sendall(b"*2\r\n$4\r\nINFO\r\n$11\r\nreplication\r\n")
    size = int(s.line()[1:])
    text = s.bytes(size).decode()
    return dict(l.split(":", 1) for l in text.splitlines() if ":" in l)


def work(client, ready, done, out):
    server = Server(DENSOR)
    ready.wait()
    while client.answers < 3000 or not done.is_set():
        early = not done.is_set()
        n = client.answers
        client.step(server, client.r.choice([1, 5, 40]))
        client.early += (client.answers - n) if early else 0
        if len(client.wrong) > 10:
            break
    out.put((client.items, client.wrong, client.answers, client.early, client.missed, client.keys))


def main():
    global META
    p = argparse.ArgumentParser()
    p.add_argument("memcached")
    p.add_argument("densor")
    p.add_argument("--servers", type=int, default=2)
    p.add_argument("--keys", type=int, default=500000)
    p.add_argument("--clients", type=int, default=4)
    p.add_argument("--seed", type=int, default=1)
    p.add_argument("--cut", action="store_true")
    a = p.parse_args()
    r = random.Random(a.seed)
    folder = tempfile.mkdtemp(prefix="switch-memcached-")
    processes, quiet = [], {"stdout": subprocess.DEVNULL, "stderr": subprocess.DEVNULL}
    try:
        ports = [FIRST + i for i in range(a.servers)]
        for port in ports:
            processes.append(subprocess.Popen(shlex.split(a.memcached) + ["-p", str(port), "-m", "4096"], **quiet))
            wait(port, processes[-1])
        old = [Server(port) for port in ports]
        old[0].s.sendall(b"mn\r\nversion\r\n")
        ages = old[0].line() == b"MN"
        version = old[0].line().decode().removeprefix("VERSION ")
        # Keys with blanks and marks came later.
        META = Server(ports[0]).ask([b"ms probe 2 T1\r\nok\r\n"])[0][0] == b"HD"
        print(f"{a.servers} Memcached {version}, {a.keys} keys")
        place = lambda key: zlib.crc32(key) % a.servers

        records = [record(r, i) for i in range(a.keys)]
        # Before their servers changed, some keys were elsewhere, and are still there. Their newer copies live long enough to be
        # seen: when the newer one has ended before, the older one counts, and nobody can tell.
        moved = {i for i in range(a.keys) if a.servers > 1 and r.random() < 0.01 and records[i][3] > 15}
        store = [[] for _ in ports]
        for i in moved:
            key, flags, value, live = records[i]
            k, b = name(key)
            store[(place(key) + 1) % a.servers].append(b"ms %s 3%s T5000\r\nold\r\n" % (k, b) if b else b"set %s 0 5000 3\r\nold\r\n" % k)
        fill(old, store)
        time.sleep(2.1 if moved else 0)
        items = {}
        for part in range(0, a.keys, 20000):
            now, store = time.time(), [[] for _ in ports]
            for i, (key, flags, value, live) in enumerate(records[part:part + 20000], part):
                k, b = name(key)
                stale = META and r.random() < 0.005 and i not in moved
                q = b"ms %s %d%s F%d T%d\r\n%s\r\n" % (k, len(value), b, flags, live, value) if b else \
                    b"set %s %d %d %d\r\n%s\r\n" % (k, flags, live, len(value), value)
                store[place(key)].append(q)
                if stale:
                    store[place(key)].append(b"md %s I T900%s\r\n" % (k, b))
                # Before 1.6 they cannot tell which of two values is the right one, so there is none.
                if ages or i not in moved:
                    items[key] = Item(flags, value, now + 900 if stale else now + live if live else 0, stale)
            fill(old, store)
        before = [totals(s) for s in old]

        dead = a.servers - 1 if a.cut else None
        may_miss = lambda key: dead is not None and place(key) == dead
        command = shlex.split(a.densor) + ["--port", str(REDIS), "--memcached-port", str(DENSOR), "--dir", folder, "--save", "",
                                           "--logfile", folder + "/log", "--takeover",
                                           "memcached://" + ",".join(f"127.0.0.1:{port}" for port in ports)]
        parts = [[] for _ in range(a.clients)]
        for i, x in enumerate(records):
            parts[i % a.clients].append(x[0])
        ready, done, out = multiprocessing.Event(), multiprocessing.Event(), multiprocessing.Queue()
        processes.append(subprocess.Popen(command, **quiet))
        start = time.time()
        wait(DENSOR, processes[-1])
        workers = []
        for i, keys in enumerate(parts):
            client = Client(a.seed * 100 + i, keys, {k: items[k] for k in keys if k in items}, not ages, may_miss)
            workers.append(multiprocessing.Process(target=work, args=(client, ready, done, out)))
            workers[-1].start()
        ready.set()
        cut = None
        while True:
            now = state()
            if a.cut and cut is None and int(now["takeover_keys"]) > a.keys // 4:
                processes[dead].kill()
                cut = time.time()
            if now["takeover_state"] in ("done", "full") or cut and time.time() > cut + 8:
                break
            if time.time() > start + 300:
                print("the data did not all come:", now)
                break
            time.sleep(0.05)
        took = time.time() - start
        print(f"all there after {took:.2f} s: {now['takeover_keys']} keys came, the state is {now['takeover_state']}")
        done.set()
        results = [out.get() for _ in workers]
        [w.join() for w in workers]
        wrong = [x for l in results for x in l[1]]
        answers, early, missed = (sum(l[i] for l in results) for i in (2, 3, 4))
        print(f"{answers} answers, {early} of them while the data still came: {len(wrong)} wrong"
              + (f", {missed} misses for keys of the server that is gone" if a.cut else ""))
        new, bad, gone = Server(DENSOR), [], 0
        for got in results:
            final, keys = got[0], got[5]
            for i in range(0, len(keys), PART):
                l = keys[i:i + PART]
                now = time.time()
                for key, (line, value) in zip(l, new.ask([b"mg %s v f t%s\r\n" % name(key) for key in l])):
                    item = final.get(key)
                    alive = item.alive(now) if item else False
                    if line == b"EN" and (not alive or may_miss(key)):
                        gone += bool(alive)
                        continue
                    if alive is None:
                        continue
                    ok = bool(alive) and value == item.value and b"f%d" % item.flags in line.split()
                    left = int(next((w for w in line.split() if w[:1] == b"t"), b"t0")[1:])
                    ok = ok and (left == -1 if item.end == 0 else abs(left - (item.end - now)) < 2.6)
                    if not ok:
                        bad.append((key, line, value and value[:60], item and (item.flags, item.value[:60], item.end - now)))
        print(f"{a.keys} keys compared at the end: {len(bad)} differ" + (f", {gone} went with their server" if a.cut else ""))
        after = [totals(s) for i, s in enumerate(old) if i != dead]
        same = after == [x for i, x in enumerate(before) if i != dead]
        print("the old servers have what they had" if same else f"the old servers changed: {before} {after}")
        for x in (wrong + bad)[:12]:
            print("  ", x)
        if wrong or bad or not same:
            print(open(folder + "/log").read()[-1500:])
        return 1 if wrong or bad or not same else 0
    finally:
        for x in processes:
            x.kill()
            x.wait()
        shutil.rmtree(folder)


def fill(old, store):
    for s, l in zip(old, store):
        for i in range(0, len(l), PART):
            for line, _ in s.ask(l[i:i + PART]):
                assert line in (b"STORED", b"HD"), line


def totals(s):
    """How often anything was written there."""
    s.s.sendall(b"stats\r\n")
    all = {}
    while (line := s.line()) != b"END":
        _, key, value = line.split(b" ", 2)
        all[key] = value
    return [int(all[k]) for k in (b"cmd_set", b"cmd_touch", b"cmd_flush", b"delete_hits", b"incr_hits", b"cas_hits", b"evictions")]


if __name__ == "__main__":
    sys.exit(main())
