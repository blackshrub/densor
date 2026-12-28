#!/bin/bash
# big.sh KEYS "server ..." OUT.tsv: a server with very many JSON records. With Densor 500 million of them need about 70 GB of
# memory and 170 GB on the disk: a copy has the form that Redis reads. The values are the lines of data.sh's events.jsonl, in
# turns.
# Columns: seconds to fill it, memory of the process in bytes, milliseconds for the copy on disk (SAVE), bytes of it,
# milliseconds from the start of the program until a client gets the value of a key, keys that are there then, and how many of
# 10,000 values, anywhere among them, are not what was written.
. "$(dirname "$0")/servers.sh"
in_own_network "$@"
KEYS=$1 OUT=$3 RECORDS=${RECORDS:-$HERE/records}
[ -s "$OUT" ] || printf 'server\tkeys\tfill\trss\tsave\tbytes\tback\tthere\twrong\n' > "$OUT"
cli() { "$SERVERS/redis-cli" -p $port "$@" 2>/dev/null; }
now() { date +%s%3N; }
look() {
  python3 -I - "$port" "$KEYS" "$RECORDS/events.jsonl" <<'X'
import random, socket, sys
port, keys = int(sys.argv[1]), int(sys.argv[2])
lines = [l for l in open(sys.argv[3], "rb").read().split(b"\n") if l]
s = socket.create_connection(("127.0.0.1", port)); f = s.makefile("rb"); wrong = 0
for n in random.sample(range(keys), 10000):
    s.sendall(b"GET user:%011d\r\n" % n)
    size = int(f.readline()[1:]); got = f.read(size + 2)[:-2] if size >= 0 else None
    wrong += got != lines[n % len(lines)]
print(wrong)
X
}
for s in $2; do
  port=$(free_port)
  start $s $port $([ $s = dragonfly ] && echo --dbfilename=dump) || continue
  t=$(now); MOST=3600 load $BENCH fill --port $port --keys $KEYS --lines "$RECORDS/events.jsonl" --threads 16 > /dev/null; t=$(($(now) - t))
  # A machine that is too small: the system killed the server, or it refused to take more.
  kill -0 $PID 2>/dev/null || { echo "$s: gone after $((t / 1000)) s"; printf '%s\t%s\t-\t-\t-\t-\t-\tkilled\t-\n' $s $KEYS >> "$OUT"; continue; }
  # What came in last is packed when it has been quiet for a moment.
  a=0 b=$(rss); while [ $a != $b ]; do sleep 5; a=$b b=$(rss); [ $(((a - b) * 1000 / a)) = 0 ] && break; done; memory=$(rss)
  w=$(now); cli save > /dev/null; w=$(($(now) - w)); sync; bytes=$(du -sb "$DIR" | cut -f1)
  want=$(cli get user:00000000077 | md5sum); stop
  b=$(now); start $s $port $([ $s = dragonfly ] && echo --dbfilename=dump) || continue
  while [ "$(cli get user:00000000077 | md5sum)" != "$want" ] && [ $(($(now) - b)) -lt 1800000 ]; do sleep 0.01; done
  b=$(($(now) - b))
  printf '%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\n' $s $KEYS $((t / 1000)) $memory $w $bytes $b "$(cli dbsize | grep -oE '[0-9]+')" "$(look)" >> "$OUT"
  stop
done
