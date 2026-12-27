"""heavy.py PORT NAME [prepare]: one of the commands that make other clients wait. `prepare` writes what it needs. Prints
how many milliseconds it took, or the reason why the server refused it."""
import socket
import sys
import time

port, name = int(sys.argv[1]), sys.argv[2]
conn = socket.create_connection(("127.0.0.1", port), 600)
replies = conn.makefile("rb", 1 << 20)


def read():
    line = replies.readline()
    kind, rest = line[:1], line[1:-2]
    if kind == b"-":
        return RuntimeError(rest.decode(errors="replace"))
    if kind == b"$":
        return None if rest == b"-1" else replies.read(int(rest) + 2)[:-2]
    if kind in b"*~>" and kind:
        return [read() for _ in range(max(int(rest), 0))]
    if not line:
        sys.exit("the server closed the connection")
    return rest


def pack(words):
    words = [w if isinstance(w, bytes) else str(w).encode() for w in words]
    return b"*%d\r\n" % len(words) + b"".join(b"$%d\r\n%s\r\n" % (len(w), w) for w in words)


def ask(*words):
    conn.sendall(pack(words))
    return read()


def many(commands, at_once=16):
    """Sends all of them, some at once."""
    some = []
    for c in commands:
        some.append(pack(c))
        if len(some) == at_once:
            conn.sendall(b"".join(some))
            for _ in some:
                if isinstance(r := read(), RuntimeError):
                    return r
            some.clear()
    conn.sendall(b"".join(some))
    return next((r for r in [read() for _ in some] if isinstance(r, RuntimeError)), None)


def scores(key, count):
    return (("ZADD", key, *(x for i in range(at, min(at + 500, count)) for x in (i * 7919 % count, "member:%08d" % i))) for at in range(0, count, 500))


def field(section, name):
    text = ask("INFO", section)
    return next((l.split(":")[1].strip() for l in text.decode().splitlines() if l.startswith(name + ":")), "") if isinstance(text, bytes) else ""


def in_background(command, running, last):
    """A command that goes on after its reply: waits until it is done."""
    before = field("persistence", last)
    if isinstance(r := ask(command), RuntimeError):
        return r
    time.sleep(0.02)
    end = time.time() + 120
    while field("persistence", running) not in ("0", "") and time.time() < end:
        time.sleep(0.01)
    return None if field("persistence", running) != "" or field("persistence", last) != before else RuntimeError("no way to see the end")


# name: (what to write before, what to run)
ALL = {
    "nothing": (None, lambda: time.sleep(1)),
    "keys": (None, lambda: ask("KEYS", "nobody:*")),
    "del": (lambda: many(scores("big", 2_000_000)), lambda: ask("DEL", "big")),
    "zunionstore": (lambda: many(scores("one", 500_000)) or many(scores("two", 500_000)), lambda: ask("ZUNIONSTORE", "both", 2, "one", "two")),
    "smembers": (lambda: many(("SADD", "names", *("name:%08d" % i for i in range(at, at + 500))) for at in range(0, 1_000_000, 500)),
                 lambda: ask("SMEMBERS", "names")),
    "script": (None, lambda: ask("EVAL", "local x = 0 for i = 1, 100000000 do x = x + i % 3 end return x", 0)),
    # A million keys that all end at the same moment, two seconds after they were written.
    "expire": (lambda: many(("SET", "soon:%07d" % i, "x" * 100, "PXAT", END) for i in range(1_000_000)), lambda: time.sleep(max(END / 1000 - time.time(), 0) + 1.5)),
    "bgsave": (None, lambda: in_background("BGSAVE", "rdb_bgsave_in_progress", "rdb_last_save_time")),
    "bgrewriteaof": (None, lambda: in_background("BGREWRITEAOF", "aof_rewrite_in_progress", "aof_last_rewrite_time_sec")),
    "flushall": (None, lambda: ask("FLUSHALL")),
}
END = 0
prepare, run = ALL[name]
if name == "expire" and "prepare" in sys.argv:
    # Long enough for the writing, which the script waits for.
    END = int(time.time() * 1000) + 15_000
    r = prepare()
    print(r if isinstance(r, RuntimeError) else END)
elif "prepare" in sys.argv:
    r = prepare() if prepare else None
    print(r if isinstance(r, RuntimeError) else "")
else:
    END = int(sys.argv[3]) if len(sys.argv) > 3 else 0
    since = time.time()
    r = run()
    print(f"refused: {r}" if isinstance(r, RuntimeError) else f"{(time.time() - since) * 1000:.1f}")
