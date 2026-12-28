#!/usr/bin/env python3
"""A group of three Densor servers keeps another server up to date while its leaders end, and then gives the data back.

    bench/switch_group.py "redis-server" "target/release/densor-server"
    bench/switch_group.py 127.0.0.1:6666 "target/release/densor-server"

The first argument is a command, or the address of an empty server that runs already.

The leader is killed three times, stopped once and changed by command once. Meanwhile four clients add numbers to lists of
their own, and two others change data of all types. Then every key of both sides is compared. The clients write again, one
more leader is killed, and FAILOVER TO gives the data back. A confirmed number that is missing there is a lost write.

It ends with 1 when a key differs or a write was lost."""
import random, shlex, shutil, signal, subprocess, sys, tempfile, threading, time
from pathlib import Path
from switch import Client, Refused, compare, fill, start, wait

OLD, FIRST, AWAY = 6500, 6601, "gave its data back"
NOBODY = ("READONLY", "MASTERDOWN", "CLUSTERDOWN", "LOADING")


class Group:
    def __init__(self, command, folder, mirror):
        self.ports, self.folder = [FIRST + i for i in range(3)], folder
        servers = ",".join(f"127.0.0.1:{p}" for p in self.ports)
        self.command = [*shlex.split(command), "--save", "", "--group", servers, "--group-patience", "300", "--mirror", f"127.0.0.1:{mirror}"]
        self.servers = [self.begin(i) for i in range(3)]

    def begin(self, i):
        folder = self.folder / f"densor-{i}"
        folder.mkdir(exist_ok=True)
        return subprocess.Popen([*self.command, "--port", str(self.ports[i]), "--dir", str(folder)], stdout=open(folder / "log", "ab"), stderr=subprocess.STDOUT)

    def client(self, i):
        c = Client(self.ports[i])
        c.sock.settimeout(2)
        return c

    def leader(self, but=None):
        found = []

        def one():
            for i in range(3):
                try:
                    if i != but and self.client(i).info("replication")["role"] == "master":
                        return found.append(i) or True
                except (OSError, Refused, KeyError):
                    pass

        wait("somebody leads", one, 30)
        return found[0]

    def has(self, i, part, **fields):
        info = self.client(i).info(part)
        return all(info.get(k) == v for k, v in fields.items())

    def whole(self):
        """Each of them could be the next leader."""
        wait("all have everything", lambda: all(b"group_whole:1" in self.client(i)("GROUP", "INFO") for i in range(3)), 30)

    def arrived(self):
        wait("the mirror has everything", lambda: self.has(self.leader(), "replication", mirror_state="following", mirror_keys_waiting="0"), 30)

    def change(self, how):
        """The leader ends. Then this returns when another one leads and all have everything."""
        i = self.leader()
        if how == "kill":
            self.servers[i].kill()
            self.servers[i].wait()
            self.leader(but=i)
            self.servers[i] = self.begin(i)
        elif how == "stop":
            self.servers[i].send_signal(signal.SIGSTOP)
            self.leader(but=i)
            time.sleep(0.3)
            self.servers[i].send_signal(signal.SIGCONT)
            wait("it follows", lambda: self.has(i, "replication", role="slave", master_link_status="up"), 30)
        else:
            self.client(i)("FAILOVER")
            self.leader(but=i)
        self.whole()

    def copies(self):
        return sum((self.folder / f"densor-{i}" / "log").read_text().count("All data goes to") for i in range(3))


class Leading:
    """A client of whoever leads."""

    def __init__(self, group):
        self.group, self.c = group, None

    def __call__(self, *words):
        while True:
            try:
                self.c = self.c or self.group.client(self.group.leader())
                return self.c(*words)
            except Refused as e:
                if AWAY in str(e) or str(e).split()[0] not in NOBODY:
                    raise
                self.c = None
            except OSError:
                self.c = None
                raise


class Writer(threading.Thread):
    """Adds its numbers to a list of its own, first in the group and then at the server that has the data again."""

    def __init__(self, group, i, old):
        super().__init__(daemon=True)
        self.c, self.key, self.old, self.confirmed, self.end = Leading(group), f"count:{i}", old, set(), False

    def run(self):
        n = 0
        while not self.end:
            try:
                self.c("RPUSH", self.key, n)
                self.confirmed.add(n)
            except Refused as e:
                if AWAY in str(e):
                    self.c = Client(self.old)
            except OSError:
                pass
            n += 1

    def lost(self):
        return len(self.confirmed - {int(n) for n in Client(self.old)("LRANGE", self.key, 0, -1)})


class Changer(threading.Thread):
    """Changes data of all types."""

    def __init__(self, group, garnet):
        super().__init__(daemon=True)
        self.c, self.garnet, self.end = Leading(group), garnet, False

    def run(self):
        r = random.Random()
        while not self.end:
            a, b = r.randrange(300), r.randrange(300)
            l = [("INCRBY", f"n:{a}", b), ("HINCRBY", f"hash:{a}", "a", b), ("HDEL", f"hash:{b}", "b"), ("SPOP", f"names:{a}", 2), ("SETRANGE", f"string:{a}", 3, "abc"),
                 ("LPOP", f"list:{a}"), ("RPUSH", f"list:{b}", a, b), ("DEL", f"string:{a}"), ("EXPIRE", f"hash:{a}", 5000 + b), ("PERSIST", f"hash:{b}"),
                 ("SINTERSTORE", f"both:{a}", f"numbers:{a}", f"numbers:{b}"), ("RENAME", f"n:{a}", f"n:{b}"), ("ZINCRBY", f"scores:{a}", 0.25, "a"), ("GETDEL", f"n:{b}"),
                 ("ZREMRANGEBYRANK", f"scores:{a}", 0, 0), ("SMOVE", f"numbers:{a}", f"numbers:{b}", "1"), ("LMOVE", f"list:{a}", f"list:{b}", "LEFT", "RIGHT"),
                 ("COPY", f"list:{a}", f"copy:{b}", "REPLACE"), ("APPEND", f"string:{b}", "z"), ("SETBIT", "bits", a * 7, b % 2), ("SET", f"short:{a}", b, "PX", 40),
                 ("BITOP", "OR", "bits2", "bits", f"string:{a}"), ("SORT", f"numbers:{a}", "STORE", f"sorted:{a}"), ("ZUNIONSTORE", f"sum:{a}", 2, f"scores:{a}", f"scores:{b}"),
                 ("FLUSHDB",) if a == 7 and b < 30 else ("PING",)]
            if not self.garnet:
                l += [("XADD", f"stream:{a % 10}", "*", "f", b), ("XTRIM", f"stream:{b % 10}", "MAXLEN", 30), ("GEOADD", "places", 13.3 + a / 100, 38.1, f"p{b}")]
            for words in r.sample(l, 6):
                try:
                    self.c(*words)
                except (OSError, Refused):
                    pass


def stop(threads):
    for t in threads:
        t.end = True
    for t in threads:
        t.join()


def sure(c, *words):
    while True:
        try:
            return c(*words)
        except OSError:
            time.sleep(0.01)


def trial(group, old):
    garnet = "garnet_version" in Client(old).info("server")
    c, bad = Leading(group), 0
    fill(c)
    if garnet:
        # It has no streams, and one key that nobody takes would keep the data from going back.
        sure(c, "DEL", "guess", *(f"stream:{i}" for i in range(10)))
    group.arrived()

    def compared(what):
        n, wrong = compare(group.client(group.leader()), Client(old), (b"guess",) if garnet else ())
        print(f"  {what}: {n} keys, {len(wrong)} different{f', such as {wrong[:3]}' if wrong else ''}", flush=True)
        return len(wrong)

    bad += compared("filled")
    clients = [Writer(group, i, old) for i in range(4)] + [Changer(group, garnet) for _ in range(2)]
    for t in clients:
        t.start()
    hows = ("kill", "kill", "stop", "command", "kill")
    for how in hows:
        time.sleep(0.5)
        group.change(how)
    time.sleep(0.5)
    stop(clients)
    time.sleep(0.2)  # some keys end soon
    group.arrived()
    bad += compared(f"{len(hows)} leaders later")

    writers = [Writer(group, i, old) for i in range(4)]
    sure(c, "DEL", *(w.key for w in writers))
    for w in writers:
        w.start()
    time.sleep(0.5)
    group.change("kill")
    wait("the mirror follows", lambda: group.has(group.leader(), "replication", mirror_state="following"), 30)
    sure(c, "FAILOVER", "TO", "127.0.0.1", old, "TIMEOUT", 10_000)
    time.sleep(1.5)
    stop(writers)
    lost = sum(w.lost() for w in writers)
    print(f"  back again: {sum(len(w.confirmed) for w in writers)} confirmed writes, {lost} lost. Copies of all data: {group.copies()}")
    return bad == 0 and lost == 0 and all(isinstance(w.c, Client) for w in writers)


def main(old, new):
    folder, processes, group, good = Path(tempfile.mkdtemp(prefix="switch-")), [], None, False
    print(f"A group with a mirror ({old.split()[0]})")
    try:
        if ":" in old:
            port = int(old.split(":")[1])
        else:
            port = OLD
            processes.append(start(old, port, folder / "old", *(["--dbfilename="] if "dragonfly" in old else ["--save", ""])))
        group = Group(new, folder, port)
        good = trial(group, port)
    finally:
        for p in processes + (group.servers if group else []):
            p.kill()
            p.wait()
        shutil.rmtree(folder) if good else print(f"what the servers said: {folder}/*/log")
    return 0 if good else 1


if __name__ == "__main__":
    if len(sys.argv) != 3:
        sys.exit(__doc__)
    sys.exit(main(*sys.argv[1:]))
