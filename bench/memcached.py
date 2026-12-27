#!/usr/bin/env python3
"""Sends the same random requests to Memcached and to Densor and compares every answer.

memcached.py "MEMCACHED COMMAND" "DENSOR COMMAND" [--seconds 20] [--seed 1] [--show 12]
The commands start the servers; {port} in them is replaced. Exit code 1: answers differ.

The number of a value follows from its content here. So a value that comes back (0 stays 0 for `decr`) has its old
number again, and the requests leave out the numbers for which that makes a difference.

Left out of the comparison: the numbers of `gets` themselves (but the same number at Memcached has to be the same at
Densor), `h` and `l` (Densor counts a new value for a key as a use too), two seconds more or less in `t`, and blanks that
Memcached leaves behind a number that got shorter.
"""
import argparse, base64, random, re, shlex, socket, subprocess, sys, time

p = argparse.ArgumentParser()
p.add_argument("memcached"), p.add_argument("densor")
p.add_argument("--seconds", type=float, default=20)
p.add_argument("--seed", type=int, default=1)
p.add_argument("--show", type=int, default=12)
o = p.parse_args()
rnd = random.Random(o.seed)


class Client:
    def __init__(self, command, port):
        words = shlex.split(command.replace("{port}", str(port)))
        self.process = subprocess.Popen(words, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        for _ in range(100):
            try:
                self.s = socket.create_connection(("127.0.0.1", port), 5)
                break
            except OSError:
                time.sleep(0.05)
        self.b = b""

    def ask(self, request):
        """All that comes back for a request. A second one, whose answer is known, marks the end."""
        self.s.sendall(request + b"mn\r\n")
        while not (self.b == b"MN\r\n" or self.b.endswith(b"\r\nMN\r\n")):
            more = self.s.recv(1 << 20)
            if not more:
                raise SystemExit(f"closed the connection after {request!r}, {self.b!r}")
            self.b += more
        answer, self.b = self.b[:-4], b""
        return answer


def parts(answer):
    """Lines of words, and values. The numbers of `gets` and `c` apart."""
    out, numbers, at = [], [], 0
    while at < len(answer):
        end = answer.index(b"\r\n", at)
        words = answer[at:end].split(b" ")
        at = end + 2
        size = None
        if words[0] == b"VALUE":
            size = int(words[3])
            if len(words) > 4:
                numbers.append((words[1], int(words.pop())))
        elif words[0] == b"VA":
            size = int(words[1])
        if words[0] == b"ME":
            keep = [w for w in words if w[:4] not in (b"cas=", b"size", b"cls=", b"la=0", b"la=1", b"la=2", b"fetc")]
            numbers.append((words[1], int(next(w for w in words if w[:4] == b"cas=")[4:])))
            words = [b"t" + w[4:] if w[:4] == b"exp=" else w for w in keep]
        elif words[0] in (b"VA", b"HD", b"EX", b"NS", b"NF"):
            for w in words[1 + (size is not None):]:
                if re.fullmatch(rb"c\d+", w) and w != b"c0":
                    numbers.append((None, int(w[1:])))
            words = [b"c" if re.fullmatch(rb"c[1-9]\d*", w) else w for w in words]
            # An expiry in the past shows as four billion seconds there.
            words = [b"t0" if re.fullmatch(rb"t42949\d{5}", w) else w for w in words]
            words = [w for w in words if not re.fullmatch(rb"l\d+|h[01]", w)]
        if size is not None:
            v = answer[at:at + size]
            at += size + 2
            if re.fullmatch(rb"\d+ +", v):
                v = v.rstrip()
                words[3 if words[0] == b"VALUE" else 1] = b"%d" % len(v)
            out.append((words, v))
        else:
            out.append((words, None))
    return out, numbers


def alike(a, b):
    if len(a) != len(b):
        return False
    for (x, v), (y, w) in zip(a, b):
        if v != w or len(x) != len(y):
            return False
        for m, n in zip(x, y):
            time_like = re.fullmatch(rb"t\d+", m) and re.fullmatch(rb"t\d+", n)
            if m != n and not (time_like and abs(int(m[1:]) - int(n[1:])) <= 2):
                return False
    return True


TEXT = [b"a%d" % i for i in range(5)]
COUNTERS = [b"n%d" % i for i in range(3)]
CODED = [base64.b64encode(b"\x00 key\n%d" % i) for i in range(2)]
# Whether clients choose numbers themselves. Then an older one is not always the smaller one, which `I` asks for.
CHOOSE = o.seed % 2 == 0
seen = {}  # key: pairs of numbers that the two servers gave, newest last
serial = 0


def value(key):
    global serial
    serial += 1
    if key in COUNTERS and rnd.random() < 0.95:
        return b"%d" % rnd.choice([serial, 10**6 + serial, 2**64 - 1 - serial])
    return b"%d:" % serial + bytes(rnd.choice(b"abcxyz \r\n\0\xff") for _ in range(rnd.choice([0, 3, 9, 200])))


def number(key, old=False):
    """A number for each server: the newest of the key, an old one, or one that nobody gave."""
    now = tuple(int((re.search(rb"cas=(\d+)", s.ask(b"me %s\r\n" % (key + b" b k" * (key in CODED)))) or [0, 0])[1])
                for s in servers)
    pairs = [p for p in seen.get(key, []) if p == now or p[0] != now[0] and p[1] != now[1]]
    if not pairs or rnd.random() < 0.1:
        return (1 if old else rnd.choice([0, 1, 7, 2**63 + 5]),) * 2
    return pairs[-1] if rnd.random() < 0.7 else rnd.choice(pairs)


def expiry():
    return rnd.choice([0, 0, 0, 100, 1000, -1, 2592000, int(time.time()) + 5000])


def meta(kind, key, coded):
    """The flags of a meta command, for each server. When a number gets longer, Memcached forgets that it was out of date
    and who was asked for a new one, and does not take the new expiry of `ma`: the requests avoid all three."""
    f, count = [], key in COUNTERS
    some = lambda letters, share: [l for l in letters if rnd.random() < share]
    if kind == "mg":
        f = some(["v", "f", "k", "c", "h", "u", "O12ab", "q", "l"], 0.4)
        f += ["s"] * (not count and rnd.random() < 0.4)
        changes = [f"T{expiry()}", f"N{rnd.choice([0, 100, 500])}", f"R{rnd.choice([0, 30, 200, 2000])}"]
        changes = some(changes[:3 - count], 0.15)
        rnd.shuffle(f)
        f = changes + f + some(["t"], 0.4)
    elif kind == "ms":
        f = some(["k", "c", "s", "Oxyz", "q", "k" if count else "I", f"F{rnd.choice([0, 1, 4294967295])}", f"T{expiry()}"], 0.3)
        f = list(dict.fromkeys(f))
        modes = "SSSER" if count else "SSERAP"
        f += some(["M" + rnd.choice(modes)], 0.5) + some([f"N{rnd.choice([0, 300])}"], 0.2)
        rnd.shuffle(f)
    elif kind == "md":
        f = some(["k", "O7", "q", "x" if count else "I", "x", f"T{rnd.choice([0, 100, 1000])}"], 0.3)
        f = list(dict.fromkeys(f))
        rnd.shuffle(f)
    elif kind == "ma":
        f = some(["v", "k", "O9", "q", f"J{rnd.choice([0, 13])}"] + [f"N{rnd.choice([0, 100])}"] * count, 0.35)
        f += some([f"D{rnd.choice([0, 1, 10, 2**64 - 1])}", "M" + rnd.choice("ID+-")], 0.35)
        if "MD" in f or "M-" in f:
            f += some([f"T{rnd.choice([0, 100])}"], 0.35)
        rnd.shuffle(f)
        f += some(["t", "c"], 0.3)
    if rnd.random() < 0.02:
        f.append(rnd.choice(["v", "k", "Z", "Tx", "C", "Mz", "N", "J", "Fx", "O" + "z" * 31]))
        if kind == "md":
            f = ["O" + "z" * 32]
    f = [w.encode() for w in f] + [b"b"] * coded
    a, b = list(f), list(f)
    if kind != "mg" and rnd.random() < 0.3 or rnd.random() < 0.05:
        if CHOOSE and b"I" in f:
            a.remove(b"I"), b.remove(b"I")
        x, y = number(key, b"I" in f)
        a.append(b"C%d" % x), b.append(b"C%d" % y)
    if CHOOSE and rnd.random() < 0.05:
        n = b"E%d" % rnd.randrange(10**15, 2 * 10**15)
        a.append(n), b.append(n)
    return a, b


def request():
    """What to send to each server, and the key."""
    coded = rnd.random() < 0.1
    key = rnd.choice(CODED if coded else TEXT + COUNTERS)
    count = key in COUNTERS
    kind = rnd.choice(["mg"] * 5 + ["ms"] * 4 + ["md", "ma", "ma"] + ["old"] * (0 if coded else 12))
    if kind == "me":
        return b"me %s\r\n" % key, b"me %s\r\n" % key, key
    if kind != "old":
        a, b = meta(kind, key, coded)
        v = value(key)
        head = b"%s %s" % (kind.encode(), key) + (b" %d" % len(v) if kind == "ms" else b"")
        tail = v + b"\r\n" if kind == "ms" else b""
        return b" ".join([head] + a) + b"\r\n" + tail, b" ".join([head] + b) + b"\r\n" + tail, key
    quiet = rnd.choice([b""] * 5 + [b" noreply"])
    old = rnd.choice(["set", "set", "set", "add", "replace", "append", "prepend", "cas", "cas", "get", "gets", "gets",
                      "gat", "gats", "touch", "delete", "incr", "incr", "decr", "decr", "me", "odd", "flush"])
    if old in ("append", "prepend") and count:
        old = "set"
    if old in ("set", "add", "replace", "append", "prepend", "cas"):
        v = value(key)
        head = b"%s %s %d %d %d" % (old.encode(), key, rnd.choice([0, 0, 0, 5, 2**32 - 1]), expiry(), len(v))
        x, y = number(key)
        a, b = (head + b" %d" % x, head + b" %d" % y) if old == "cas" else (head, head)
        return a + quiet + b"\r\n" + v + b"\r\n", b + quiet + b"\r\n" + v + b"\r\n", key
    if old in ("incr", "decr"):
        r = b"%s %s %d%s\r\n" % (old.encode(), key, rnd.choice([0, 1, 7, 10**6, 2**64 - 1]), quiet)
    elif old in ("get", "gets"):
        r = b"%s %s\r\n" % (old.encode(), b" ".join(rnd.choices(TEXT + COUNTERS, k=rnd.choice([1, 1, 3]))))
    elif old in ("gat", "gats"):
        r = b"%s %d %s\r\n" % (old.encode(), expiry(), b" ".join(rnd.choices(TEXT + COUNTERS, k=rnd.choice([1, 2]))))
    elif old == "touch":
        r = b"touch %s %d%s\r\n" % (key, expiry(), quiet)
    elif old == "delete":
        r = b"delete %s%s\r\n" % (key, quiet)
    elif old == "me":
        r = b"me %s\r\n" % key
    elif old == "flush":
        r = b"get %s\r\n" % key
        if rnd.random() < 0.02:
            # Memcached keeps what was stored in the same second.
            time.sleep(2.1)
            r = b"flush_all%s\r\n" % quiet
    else:
        r = rnd.choice([
            b"incr %s x\r\n" % key, b"incr %s\r\n" % key, b"touch %s x\r\n" % key, b"get\r\n", b"gets\r\n", b"mg\r\n",
            b"nonsense\r\n", b"get " + b"k" * 251 + b"\r\n", b"verbosity 1\r\n",
            b"md\r\n", b"ma\r\n", b"me\r\n", b"gat 1\r\n", b"gat x %s\r\n" % key, b"set %s 0 0 2\r\nabcd\r\n" % key,
            b"cas %s 0 0 1 x\r\na\r\n" % key, b"set %s x 0 1\r\na\r\n" % key, b"delete %s 0\r\n" % key,
            b"delete %s 5\r\n" % key, b"mg %s\r\n" % (b"k" * 251), b"incr %s -1\r\n" % key,
        ])
    return r, r, key


servers = [Client(o.memcached, 7311), Client(o.densor, 7312)]
history, done, wrong = [], 0, 0
# So that no number is one of the small ones that nobody gave.
for s in servers:
    s.ask(b"set first 0 0 1\r\nx\r\n" * 20)
try:
    end = time.time() + o.seconds
    while time.time() < end and not wrong:
        first, second, key = request()
        answers = [servers[0].ask(first), servers[1].ask(second)]
        done += 1
        history.append((first, second, answers))
        del history[:-5000]
        (a, m), (b, n) = parts(answers[0]), parts(answers[1])
        if not alike(a, b):
            wrong = "the answers differ"
        elif [k for k, _ in m] != [k for k, _ in n]:
            wrong = "other numbers"
        else:
            for (k, x), (_, y) in zip(m, n):
                pairs = seen.setdefault(k or key, [])
                if any(x == p and y != q for p, q in pairs):
                    wrong = f"the number {x} was another one here"
                pairs.append((x, y))
                del pairs[:-6]
        if wrong:
            print(f"after {done} requests with seed {o.seed}: {wrong}")
            named = {key, b"flush_all"} | set(first.split(b"\r\n")[0].split()) & set(TEXT + COUNTERS + CODED)
            shown = [h for h in history if named & set(h[0].split(b"\r\n")[0].split())][-o.show:]
            for x, y, z in shown:
                same = z[0] == z[1]
                print(f"  {x[:150]!r}" + ("" if x == y else f"\n  {y[:150]!r}"))
                print(f"      {z[0][:200]!r}" + ("" if same else f"\n   -> {z[1][:200]!r}"))
finally:
    for s in servers:
        s.process.kill()
if not wrong:
    print(f"{done} requests, every answer the same")
sys.exit(bool(wrong))
