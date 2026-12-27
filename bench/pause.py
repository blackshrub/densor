#!/usr/bin/env python3
"""pause.py FILE.tsv ...: medians of what pause.sh wrote: the longest time that another client waited, and what the command took."""
import csv
import statistics
import sys

rows = [r for f in sys.argv[1:] for r in csv.DictReader(open(f), delimiter="\t")]
commands, servers = dict.fromkeys(r["command"] for r in rows), dict.fromkeys(r["server"] for r in rows)
for name, title in (("max", "longest wait of another client, ms"), ("p99", "99% of the requests of others took less than, ms"), ("took_ms", "the command itself, ms")):
    print(f"\n{title}\n  {'server':<11}" + "".join(f"{c:>13}" for c in commands))
    for s in servers:
        out = ""
        for c in commands:
            mine = [r for r in rows if r["server"] == s and r["command"] == c]
            good = [float(r[name]) for r in mine if not r["took_ms"].startswith("refused") and r[name].replace(".", "", 1).isdigit()]
            out += f"{statistics.median(good):>13,.1f}" if good else f"{'refused' if mine else '-':>13}"
        print(f"  {s:<11}{out}")
