#!/bin/bash
# memory.sh "server ..." FOLDER OUT.tsv: what the same data costs in memory. FOLDER holds the records of data.sh.
#
# Each server starts empty for each case, is filled, and gets time until its memory no longer changes. Cases, all by
# default (CASES="small events ..."):
#   small    2 million keys of 16 bytes with 64 random bytes each: nothing in them can be packed
#   events   1 million JSON records of about 480 bytes
#   commits  400,000 JSON records of about 150 bytes, mostly text and hashes
#   hash     1 million hashes with 8 fields, the same events
#   zset     100,000 sorted sets with 10 members, and one with 1 million
#   set      one set of 1 million names
#   list     one list of 300,000 events, as a queue has them
#   idle     5,000 connections that do nothing
# Columns: records, bytes in them (keys and values), memory of the process (RSS) and what the server counts itself
# (used_memory), each before and after. memory.py prints the table.
. "$(dirname "$0")/servers.sh"
in_own_network "$@"
FILES=$(cd "$2" && pwd) OUT=$3 CASES=${CASES:-small events commits hash zset set list idle}
[ -s "$OUT" ] || printf 'server\tcase\trecords\tbytes\trss0\tused0\trss1\tused1\tseconds\n' > "$OUT"
ulimit -n 65536 2>/dev/null
used() { python3 -I "$HERE/fill.py" $1 $port used; }
# Waits until the memory of the process has not changed by more than a thousandth for so many seconds, one minute at most.
# After the data came these are eight: some servers give memory back only when nothing happened for a while.
settle() {
  local a=$(rss) b still=0 n=0
  while [ $still -lt $1 ] && [ $n -lt 60 ]; do
    sleep 1; b=$(rss); n=$((n + 1))
    if [ $(((a > b ? a - b : b - a) * 1000)) -le $a ]; then still=$((still + 1)); else still=0; fi
    a=$b
  done
}
for s in $1; do
  for c in $CASES; do
    port=$(free_port)
    start $s $port || break
    settle 3; r0=$(rss) u0=$(used $s) t=$SECONDS
    n=$(load python3 -I "$HERE/fill.py" $s $port $c "$FILES" "$BENCH" $PID) || n="0 0"
    settle 8
    [ "$n" = "0 0" ] || printf '%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\n' $s $c "${n/ /$'\t'}" $r0 $u0 $(rss) $(used $s) $((SECONDS - t)) >> "$OUT"
    stop
  done
done
