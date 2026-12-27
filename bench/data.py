"""data.py HOUR.json.gz ...: writes events.jsonl and commits.jsonl, see data.sh."""
import gzip
import json
import sys

plain = {"separators": (",", ":"), "ensure_ascii": False}
seen = set()
with open("events.jsonl", "w") as events, open("commits.jsonl", "w") as commits:
    for name in sys.argv[1:]:
        for line in gzip.open(name, "rb"):
            try:
                e = json.loads(line)
            except ValueError:
                continue
            for c in (e.pop("payload", None) or {}).get("commits") or []:
                if c["sha"] not in seen:
                    seen.add(c["sha"])
                    record = {"sha": c["sha"], "author": (c.get("author") or {}).get("name"), "message": c["message"][:2000]}
                    commits.write(json.dumps(record, **plain) + "\n")
            events.write(json.dumps(e, **plain) + "\n")
