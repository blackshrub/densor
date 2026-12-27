#!/usr/bin/env python3
"""table.py FILE.tsv ...: medians of what race.sh wrote, for each test the fastest server first.

  best      the best round
  cores     what the server used of the processor
  us each   processor time of the server for one request
  load      cores that the load generator used
  n         rounds
When the files hold several numbers of threads, a second table shows how each server grows with them."""
import csv
import statistics
import sys

rows = [r for f in sys.argv[1:] for r in csv.DictReader(open(f), delimiter="\t") if r["ops"]]
threads = sorted({int(r.get("threads") or 0) for r in rows})


def median(some, name):
    return statistics.median(float(r[name] or 0) for r in some)


def of(test, server, n):
    return [r for r in rows if r["test"] == test and r["server"] == server and int(r.get("threads") or 0) == n]


tests, servers = dict.fromkeys(r["test"] for r in rows), dict.fromkeys(r["server"] for r in rows)
if len(threads) == 1:
    for test in tests:
        print(f"\n{test}")
        print(f"  {'server':<11}{'requests/s':>12}{'best':>12}{'p50 ms':>9}{'p99 ms':>9}{'p99.9 ms':>10}{'max ms':>9}{'cores':>7}{'us each':>9}{'load':>6}{'n':>4}")
        lines = []
        for server in servers:
            if not (mine := of(test, server, threads[0])):
                continue
            cores, load = (statistics.median(float(r.get(n) or 0) / float(r["wall_ms"]) for r in mine) for n in ("cpu_ms", "load_ms"))
            ops, errors = median(mine, "ops"), sum(float(r["errors"] or 0) for r in mine)
            if not ops:
                lines.append((0, f"  {server:<11}{'no answers':>12}"))
                continue
            lines.append((ops, f"  {server:<11}{ops:>12,.0f}{max(float(r['ops']) for r in mine):>12,.0f}{median(mine, 'p50'):>9.3f}"
                               f"{median(mine, 'p99'):>9.3f}{median(mine, 'p999'):>10.3f}{median(mine, 'max'):>9.1f}{cores:>7.1f}"
                               f"{cores * 1e6 / ops:>9.2f}{load:>6.1f}{len(mine):>4}" + (f"  {errors:.0f} errors" if errors else "")))
        print("\n".join(l for _, l in sorted(lines, reverse=True)))
else:
    for test in tests:
        print(f"\n{test}, requests per second by threads of the server\n  {'server':<11}" + "".join(f"{n:>13}" for n in threads) + f"{'gain':>8}")
        lines = []
        for server in servers:
            got = [median(m, "ops") if (m := of(test, server, n)) else 0 for n in threads]
            gain = got[-1] / got[0] if got[0] else 0
            lines.append((got[-1], f"  {server:<11}" + "".join(f"{x:>13,.0f}" if x else f"{'-':>13}" for x in got) + f"{gain:>7.1f}x"))
        print("\n".join(l for _, l in sorted(lines, reverse=True)))
