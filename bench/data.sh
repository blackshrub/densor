#!/bin/bash
# data.sh FOLDER: real records for the measurements of memory, from GH Archive (https://www.gharchive.org): what happened
# on GitHub in four hours of 12 March 2025. About 570 MB to download.
#   events.jsonl   one event per line without its payload, about 480 bytes: much repeats from line to line
#   commits.jsonl  hash, author and message of a commit, about 150 bytes: hardly anything repeats
set -e
HERE=$(cd "$(dirname "$0")" && pwd)
mkdir -p "$1"; cd "$1"
for h in 12 13 14 15; do
  [ -s $h.json.gz ] || { curl -fsSL -o $h.part https://data.gharchive.org/2025-03-12-$h.json.gz; mv $h.part $h.json.gz; }
done
python3 -I "$HERE/data.py" 12.json.gz 13.json.gz 14.json.gz 15.json.gz
wc -lc events.jsonl commits.jsonl
