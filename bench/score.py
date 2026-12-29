#!/usr/bin/env python3
"""score.py FOLDER [DOCUMENT.md | --json]: who is ahead, and by how much, from the raw data that all.sh left in FOLDER.

Prints one table for each group of tests. With a document it replaces what stands there between the two comment lines
`<!-- measured -->` and `<!-- /measured -->`. The state is computed here and nowhere else: Densor is ahead or behind when its
median differs by more than 5% from the best of the others, anything closer is a tie. Times are written down in thousandths of a
millisecond, and two of them are no difference either."""
import csv
import glob
import json
import os
import statistics
import sys

NAMES = {"densor": "Densor", "redis": "Redis", "valkey": "Valkey", "dragonfly": "Dragonfly", "keydb": "KeyDB", "garnet": "Garnet",
         "redict": "Redict", "kvrocks": "Kvrocks", "memcached": "Memcached", "pogocache": "Pogocache"}
RACE = {"p1": "one at a time", "p16": "16 at once", "p16w": "16 at once, only writes", "zipf": "16 at once, some keys much more often",
        "hot": "16 at once, all read one key", "hotw": "16 at once, one key, half of them writes", "p1w": "one at a time, only writes",
        "j1": "one at a time", "j16": "16 at once", "m1": "one at a time", "m16": "16 at once", "shake": "a new connection for each request"}
CASES = {"small": "random value of 64 bytes", "events": "JSON event of about 480 bytes", "commits": "JSON record of about 150 bytes",
         "hash": "hash with 8 fields", "zset": "member of a sorted set", "set": "name in one large set", "list": "JSON event in one long list",
         "idle": "connection that does nothing"}
PAUSE = {"nothing": "nothing else happens", "keys": "`KEYS` over 5 million keys", "del": "`DEL` of a sorted set with 2 million members",
         "zunionstore": "`ZUNIONSTORE` of two sets with 500,000 members", "smembers": "`SMEMBERS` with 1 million names",
         "script": "a Lua script that counts to 100 million", "expire": "1 million keys end at the same moment", "bgsave": "`BGSAVE`",
         "bgrewriteaof": "`BGREWRITEAOF`", "flushall": "`FLUSHALL`"}
folder = sys.argv[1]
groups = []


def rows(pattern):
    return [r for f in sorted(glob.glob(f"{folder}/{pattern}")) for r in csv.DictReader(open(f), delimiter="\t")]


def number(x):
    try:
        return float(x)
    except (TypeError, ValueError):
        return None


def group(title, better, unit, lines):
    """lines: (what, {server: median})."""
    lines = [(what, got) for what, got in lines if "densor" in got and len(got) > 1]
    if lines:
        groups.append({"title": title, "better": better, "unit": unit, "lines": [judge(what, got, better, unit) for what, got in lines]})


def judge(what, got, better, unit):
    own, others = got["densor"], {s: v for s, v in got.items() if s != "densor"}
    best = (max if better == "more" else min)(others, key=others.get)
    a, b = (own, others[best]) if better == "more" else (others[best], own)
    # Nothing to divide by: as good as it gets, for one of them or for both.
    ratio = 1 if a == b else a / b if b else 1e9
    state = "ahead" if ratio > 1.05 else "behind" if ratio < 1 / 1.05 else "tie"
    if unit == "ms" and abs(a - b) < 0.0021:
        state = "tie"
    return {"what": what, "state": state, "ratio": float(f"{ratio:.4g}"), "best": best, "values": got}


def medians(data, value, keep=lambda r: True):
    out = {}
    for s in NAMES:
        mine = [v for r in data if r["server"] == s and keep(r) and (v := value(r)) is not None]
        if mine:
            out[s] = statistics.median(mine)
    return out


def tests(file, value, names=RACE, threads=None):
    data = [r for r in rows(file) if threads is None or r["threads"] == threads]
    return [(names[t], medians([r for r in data if r["test"] == t], value)) for t in dict.fromkeys(r["test"] for r in data) if t in names]


# Without any answer there is nothing to compare.
ops = lambda r: number(r["ops"]) or None
group("Requests per second, values of 100 bytes", "more", "count", tests("race.tsv", ops))
group("Requests per second, values are JSON records", "more", "count", tests("json.tsv", ops))
group("Requests per second, measured with memtier_benchmark", "more", "count", tests("memtier.tsv", ops))
group("Requests per second, all connections encrypted", "more", "count", tests("tls.tsv", ops))
OPEN = {"shake": "a new connection for each request, no client shows a certificate"}
group("Requests per second, all connections encrypted, same conditions", "more", "count", tests("tls-open.tsv", ops, OPEN))
grown = rows("grow.tsv")
group("Requests per second with more threads, 16 at once", "more", "count",
      [(f"{n} thread{'s' * (n != 1)}", medians([r for r in grown if r["threads"] == str(n) and r["test"] == "p16"], ops)) for n in sorted({int(r["threads"]) for r in grown})])
group("Writes per second, each on disk before its reply", "more", "count", tests("disk-always.tsv", ops))
group("Writes per second, on disk within a second", "more", "count", tests("disk-everysec.tsv", ops))
# Whoever does not keep up with the rate has no time worth comparing.
rates = {"r100k": 100_000, "r300k": 300_000, "r1m": 1_000_000}
steady = rows("steady.tsv")
group("Milliseconds for a request at an even rate", "less", "ms",
      [(f"{n:,} requests a second, {words}", medians([r for r in steady if r["test"] == t and (ops(r) or 0) > 0.98 * n], lambda r: number(r[column])))
       for t, n in rates.items() for column, words in (("p50", "median"), ("p99", "p99"), ("p999", "p99.9"))])
each = lambda r: number(r["cpu_ms"]) * 1e6 / (ops(r) * number(r["wall_ms"])) if ops(r) else None
group("Processor time for a request, microseconds", "less", "us", tests("race.tsv", each) + tests("tls-open.tsv", each, OPEN))
killed = rows("kill.tsv")
group("Acknowledged writes that are gone after `kill -9`, for each million, with a log written once a second", "less", "gone",
      [(f"{n} at once", {s: sum(number(r["gone"]) for r in mine) * 1e6 / sum(number(r["answered"]) for r in mine)
        for s in NAMES if (mine := [r for r in killed if r["server"] == s and r["at_once"] == n and r["log"] == "everysec" and r["gone"]])}) for n in ("1", "16")])
memory = rows("memory-*.tsv")
group("Bytes of memory for each record", "less", "bytes",
      [(words, medians([r for r in memory if r["case"] == c], lambda r: (number(r["rss1"]) - number(r["rss0"])) / number(r["records"]))) for c, words in CASES.items()])
kept = rows("keep.tsv")
group("20 million JSON records, a limit of 2 GB", "more", "count",
      [("records that are still there", medians(kept, lambda r: number(r["kept"]))), ("% of requests that find one", medians(kept, lambda r: number(r["hits"]) * 100))])
paused = [r for r in rows("pause.tsv") if not r["took_ms"].startswith("refused")]
group("Longest wait of other clients, milliseconds", "less", "ms",
      [(words, medians([r for r in paused if r["command"] == c], lambda r: number(r["max"]))) for c, words in PAUSE.items()])
back = [r for r in rows("restart.tsv") if number(r["there"]) == number(r["keys"])]
group("10 million keys on disk and back, seconds", "less", "s",
      [("from the start of the program to the first answer", medians(back, lambda r: number(r["back"]) / 1000)),
       ("`SAVE`", medians([r for r in back if r["server"] != "kvrocks"], lambda r: number(r["save"]) / 1000))])

# Three servers. An answer to a write says that a second one has it: with Densor always, with the others after WAIT 1.
sure = rows("group.tsv")
group("Requests per second, each write confirmed by a second server", "more", "count",
      tests("group.tsv", ops, {"p1w": "one at a time, only writes", "p16w": "16 at once, only writes", "p1": "one at a time, 1 of 10 writes"}))
group("Milliseconds for a confirmed write, 100,000 of them a second", "less", "ms",
      [(words, medians([r for r in sure if r["test"] == "r100kw" and (ops(r) or 0) > 98_000], lambda r: number(r[column])))
       for column, words in (("p50", "median"), ("p99", "p99"), ("p999", "p99.9"))])
days = rows("days.tsv")
SETUPS = {"": "settings as they come", "-min": "`min-replicas-to-write 1`", "-wait": "the same, and `WAIT 1` after each change"}


def bad(value):
    """For each way to set up the others: what `value` makes of all days of a server."""
    of = lambda s, end: [r for r in days if r["setup"] == s + (end if s != "densor" else "")]
    return [(words, {s: value(mine) for s in NAMES if (mine := of(s, end))}) for end, words in SETUPS.items()]


def vanished(mine):
    """Every acknowledged write added a number of its own. The timelines say how many of these were there at the end."""
    seen = [r for d in mine for r in rows(f"days/{d['setup']}-{d['seed']}.tsv") if r["what"] == "answers"]
    return sum(number(r["gone"]) for r in seen) * 1e6 / sum(number(r["answered"]) for r in seen)


group("Servers are killed, stand still, are cut off: acknowledged writes that are gone, for each million", "less", "gone", bad(vanished))
group("The same days: answers that are older than one before, for each million", "less", "gone",
      bad(lambda mine: sum(number(r["old_answers"]) for r in mine) * 1e6 / sum(number(r["reads"]) for r in mine)))
group("The same days: longest time without an answer, milliseconds", "less", "ms",
      bad(lambda mine: statistics.median(number(r["longest_gap_ms"]) for r in mine)))


def show(v, unit):
    if v is None:
        return ""
    if unit == "count":
        return f"{v / 1e6:.2f}M" if v >= 1e6 else f"{v / 1e3:.0f}k" if v >= 1e4 else f"{v:,.0f}" if v >= 100 else f"{v:.1f}"
    if unit == "gone":
        return f"{v:,.0f}" if v >= 1 or not v else "under 1"
    if unit == "bytes":
        return f"{v:,.0f}"
    return f"{v:.3f}" if v < 1 else f"{v:.2f}" if v < 10 else f"{v:,.0f}"


def words(l):
    # How many times better or worse than the best of the others.
    r = l["ratio"]
    times = lambda x: f"{x:.2f}x" if x < 10 else f"{x:.0f}x"
    return {"ahead": "**ahead**" if r > 1e6 else f"**ahead** {times(r)}", "tie": "tie", "behind": f"behind {times(1 / r)}" if r else "behind"}[l["state"]]


if "--json" in sys.argv:
    print(json.dumps({"names": NAMES, "groups": groups}, indent=1))
    sys.exit()
out = []
counts = {s: sum(l["state"] == s for g in groups for l in g["lines"]) for s in ("ahead", "tie", "behind")}
out.append(f"Of {sum(counts.values())} lines Densor is ahead in {counts['ahead']}, level in {counts['tie']} and behind in {counts['behind']}.\n")
for g in groups:
    there = [s for s in NAMES if any(s in l["values"] for l in g["lines"])]
    out.append(f"### {g['title']}\n\n{'More' if g['better'] == 'more' else 'Less'} is better.\n")
    out.append("| | Against the best | " + " | ".join(NAMES[s] for s in there) + " |")
    out.append("|---|---|" + "--:|" * len(there))
    for l in g["lines"]:
        cells = [f"**{t}**" if s == l["best"] and l["state"] == "behind" or s == "densor" and l["state"] == "ahead" else t
                 for s in there for t in [show(l["values"].get(s), g["unit"])]]
        out.append(f"| {l['what']} | {words(l)} | " + " | ".join(cells) + " |")
    out.append("")
text = "\n".join(out)
if len(sys.argv) > 2:
    doc = open(sys.argv[2]).read()
    head, rest = doc.split("<!-- measured -->", 1)
    tail = rest.split("<!-- /measured -->", 1)[1]
    open(sys.argv[2], "w").write(f"{head}<!-- measured -->\n{text}\n<!-- /measured -->{tail}")
else:
    print(text)
