#!/bin/bash
# group.sh ROUNDS "densor valkey redis" OUT.tsv: what it costs that an answer means "a second server has it too".
#
# densor is a group of three: each answer to a write already means that. The others are a primary with two replicas, and the
# client sends WAIT 1 after its writes, as their documents advise. Each server has THREADS (8) threads on cores of its own,
# the one that takes the writes on SERVER_CORES and the other two on OTHER_CORES="24-31 32-39".
# 1 million keys, values of 100 random bytes. Tests, all by default (TESTS="p1w ..."):
#   p1w p16w    only writes, 1 or 16 on their way on each connection, each confirmed by a second server
#   p1          the same with 1 write in 10 requests
#   r100kw      an even 100,000 confirmed writes a second: how long one takes
#   p1w0 p16w0  as p1w and p16w, but without WAIT: the answer comes before a second server has the write. Not for densor
#
# Columns as in race.sh. The processor time is that of the server that takes the writes.
. "$(dirname "$0")/servers.sh"
in_own_network "$@"
ROUNDS=$1 OUT=$3 LT=${LOAD_THREADS:-16} CONNS=${CONNS:-256} SECS=${SECS:-2} TESTS=${TESTS:-p1w p16w p1 r100kw p1w0 p16w0}
OTHER_CORES=(${OTHER_CORES:-24-31 32-39}) FIRST=$SERVER_CORES PIDS=()
[ -s "$OUT" ] || printf 'round\tserver\ttest\tops\tp50\tp99\tp999\tmax\terrors\tcpu_ms\twall_ms\tload\tthreads\tload_ms\n' > "$OUT"
stop_all() { for PID in "${PIDS[@]}"; do stop; done; PIDS=(); }
trap stop_all EXIT
trap 'exit 1' INT TERM HUP
cli() { local p=$1; shift; timeout 10 "$SERVERS/redis-cli" -h 127.0.0.1 -p $p "$@" 2>/dev/null | tr -d '\r'; }
# together NAME: three servers on the ports from $port on. The first one takes the writes when this comes back.
together() {
  local i cores more=()
  [ $1 = densor ] && more=(--group "127.0.0.1:$port 127.0.0.1:$((port + 1)) 127.0.0.1:$((port + 2))")
  for i in 0 1 2; do
    cores=("$FIRST" "${OTHER_CORES[@]}")
    [ $i = 0 ] || case $1 in
      densor) ;;
      dragonfly) more=(--replicaof "127.0.0.1:$port") ;;
      *) more=(--replicaof "127.0.0.1 $port") ;;
    esac
    # KeyDB reads the settings of its command line word by word.
    [ $1 = keydb ] && [ $i != 0 ] && more=(--replicaof 127.0.0.1 $port)
    SERVER_CORES=${cores[i]} start $1 $((port + i)) "${more[@]}" || return 1
    PIDS+=($PID)
  done
  PID=${PIDS[0]} DIR=$DATA/$1-$port
  for _ in $(seq 600); do
    [ "$(cli $port info replication | grep -cE '^(role:master|slave[01]:.*state=online.*)$')" = 3 ] && return 0
    # Another member leads: it hands over.
    for i in 1 2; do [ $1 = densor ] && cli $((port + i)) failover to 127.0.0.1 $port timeout 2000 > /dev/null; done
    sleep 0.2
  done
  echo "$1: the three servers did not come together"; cli $port info replication; return 1
}
number() { sed -E "s/.*(^| )$1=([0-9.]+).*/\2/"; }
one() {
  local t=$1 c=$(cpu) w=$(date +%s%N) r; shift
  r=$(load $BENCH load --port $port --threads $LT --conns $((CONNS / LT)) --secs $SECS --warm 0.3 "$@" | tail -n 1)
  c=$(($(cpu) - c)) w=$((($(date +%s%N) - w) / 1000000))
  printf '%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t0\n' $round $s $t "$(number ops <<< "$r")" "$(number p50 <<< "$r")" \
    "$(number p99 <<< "$r")" "$(number 'p99\.9' <<< "$r")" "$(number max <<< "$r")" "$(number errors <<< "$r")" $c $w \
    "$(cut -d' ' -f1 /proc/loadavg)" $THREADS >> "$OUT"
}
names=($2)
for round in $(seq $ROUNDS); do
  k=$(((round - 1) % ${#names[@]}))
  for s in "${names[@]:k}" "${names[@]:0:k}"; do
    port=$(free_port)
    if together $s; then
      load $BENCH fill --port $port --keys 1000000 --size 100 --threads 8 > /dev/null
      confirm=(--wait 1); [ $s = densor ] && confirm=()
      for t in $TESTS; do
        case $t in
          p1w)    one $t --pipe 1 --write 100 "${confirm[@]}" ;;
          p16w)   one $t --pipe 16 --write 100 "${confirm[@]}" ;;
          p1)     one $t --pipe 1 "${confirm[@]}" ;;
          r[0-9]*kw) n=${t#r} n=${n%kw}000; one $t --pipe 1 --write 100 --rate $n "${confirm[@]}" ;;
          p1w0)   [ $s = densor ] || one $t --pipe 1 --write 100 ;;
          p16w0)  [ $s = densor ] || one $t --pipe 16 --write 100 ;;
        esac
      done
    fi
    stop_all
  done
  echo "round $round of $ROUNDS is done, load of the machine: $(cut -d' ' -f1-3 /proc/loadavg)"
done
