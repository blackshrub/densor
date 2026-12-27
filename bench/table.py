#!/usr/bin/env python3
"""table.py FILE.tsv ...: medians (and the best value) of what race.sh wrote, for each test the fastest server first."""
import csv
import statistics
import sys

rows = [r for f in sys.argv[1:] for r in csv.DictReader(open(f), delimiter="\t")]
for test in dict.fromkeys(r["test"] for r in rows):
    print(f"\n{test}")
    print(f"  {'server':<11}{'requests/s':>12}{'best':>12}{'p50 ms':>9}{'p99 ms':>9}{'p99.9 ms':>10}{'cores':>7}{'us each':>9}{'n':>4}")
    lines = []
    for server in dict.fromkeys(r["server"] for r in rows):
        mine = [r for r in rows if r["test"] == test and r["server"] == server and r["ops"]]
        if not mine:
            continue

        def mid(name):
            return statistics.median(float(r[name] or 0) for r in mine)

        cores = statistics.median(float(r["cpu_ms"]) / float(r["wall_ms"]) for r in mine)
        errors = sum(float(r["errors"] or 0) for r in mine)
        ops = mid("ops")
        lines.append((ops, f"  {server:<11}{ops:>12,.0f}{max(float(r['ops']) for r in mine):>12,.0f}{mid('p50'):>9.3f}{mid('p99'):>9.3f}"
                           f"{mid('p999'):>10.3f}{cores:>7.1f}{cores * 1e6 / ops:>9.2f}{len(mine):>4}" + (f"  {errors:.0f} errors" if errors else "")))
    print("\n".join(l for _, l in sorted(lines, reverse=True)))
