#!/bin/bash
# pause.sh ROUNDS "server ..." OUT.tsv: how long everybody else waits while one client sends a heavy command.
#
# 5 million keys, 64 connections with an even 50,000 requests per second, 1 of 10 writes. One second later another client
# sends the command, and the load goes on until it is done. The time of a request counts from when it was due. Commands
# (HEAVY="keys del ..."), all by default:
#   nothing        no command: what the machine does by itself
#   keys           KEYS over all of them
#   del            DEL of a sorted set with 2 million members
#   zunionstore    of two sorted sets with half a million members each
#   smembers       a reply with 1 million names
#   script         a Lua script that counts to 100 million
#   expire         1 million keys that all end at the same moment
#   bgsave bgrewriteaof    a copy of everything on disk, by the settings each server comes with
#   flushall       everything goes
. "$(dirname "$0")/servers.sh"
in_own_network "$@"
OUT=$3 HEAVY=${HEAVY:-nothing keys del zunionstore smembers script expire bgsave bgrewriteaof flushall} KEYS=${KEYS:-5000000}
[ -s "$OUT" ] || printf 'round\tserver\tcommand\ttook_ms\tops\tp50\tp99\tp999\tmax\n' > "$OUT"
number() { sed -E "s/.*(^| )$1=([0-9.]+).*/\2/"; }
names=($2)
for round in $(seq $1); do
  k=$(((round - 1) % ${#names[@]}))
  for s in "${names[@]:k}" "${names[@]:0:k}"; do
    port=$(free_port)
    start $s $port $([ $s = dragonfly ] && echo --dbfilename=dump) || continue
    load $BENCH fill --port $port --keys $KEYS --size 100 --threads 8 > /dev/null
    for c in $HEAVY; do
      ready=$(load python3 -I "$HERE/heavy.py" $port $c prepare)
      # Words instead of a number or nothing: the server does not take what the command needs.
      case $ready in *[!0-9]*) printf '%s\t%s\t%s\trefused: %s\t\t\t\t\t\n' $round $s $c "$ready" >> "$OUT"; continue ;; esac
      (exec nice -n $NICE taskset -c $LOAD_CORES $BENCH load --port $port --threads 8 --conns 8 --keys $KEYS --rate 50000 --warm 0.5 --secs 100) \
        > "$DIR/load" 2>&1 & l=$!
      sleep 1.5
      took=$(load timeout 90 python3 -I "$HERE/heavy.py" $port $c $ready) || took="refused: no reply in 90 s"
      sleep 0.3; kill -INT $l; wait $l
      r=$(tail -n 1 "$DIR/load")
      printf '%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\n' $round $s $c "$took" "$(number ops <<< "$r")" "$(number p50 <<< "$r")" \
        "$(number p99 <<< "$r")" "$(number 'p99\.9' <<< "$r")" "$(number max <<< "$r")" >> "$OUT"
      kill -0 $PID 2>/dev/null || { echo "$s ended during $c:"; tail -n 3 "$DIR/log"; break; }
    done
    stop
  done
done
