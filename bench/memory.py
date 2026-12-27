#!/usr/bin/env python3
"""memory.py FILE.tsv ...: bytes of memory for each record, for each case the smallest first."""
import csv
import sys

rows = [r for f in sys.argv[1:] for r in csv.DictReader(open(f), delimiter="\t")]
for case in dict.fromkeys(r["case"] for r in rows):
    lines = []
    for r in rows:
        if r["case"] != case:
            continue
        n = int(r["records"])
        whole = (int(r["rss1"]) - int(r["rss0"])) / n
        own = (int(r["used1"]) - int(r["used0"])) / n if int(r["used1"]) else 0
        lines.append((whole, f"  {r['server']:<11}{whole:>12,.1f}{own:>14,.1f}{int(r['bytes']) / n:>12,.1f}{int(r['rss0']) / 1e6:>14,.1f}"))
    print(f"\n{case}\n  {'server':<11}{'RSS each':>12}{'counts each':>14}{'data each':>12}{'empty, MB':>14}")
    print("\n".join(l for _, l in sorted(lines)))
