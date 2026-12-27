#!/bin/bash
# cluster.sh ROUNDS "densor valkey redis" OUT.tsv: what it means to cut the data into a cluster on one machine.
#
# densor is one process with a thread for each of the N cores, and all data is in one piece. valkey and redis are a cluster of
# N processes with one thread each, one on each of the same cores, that share the 16,384 slots evenly, without replicas. N is
# THREADS (8), the cores are the first N of SERVER_CORES. The load is memtier_benchmark for all of them, with the same number
# of connections: in a cluster each of its clients opens one to every process.
#
# 1 million keys, values of 100 random bytes, 1 of 10 requests writes. Tests, all by default (TESTS="p1 ..."):
#   p1 p16      1 or 16 requests on their way on each connection, all keys equally often
#   zipf1 zipf  the same, some keys much more often than others (0.99)
#   hot         16 on their way, all for one key, only reads
# Each test is a fixed list of requests, about as long as SECS at the speed that one second before it showed, and it ends when
# all of them are answered, those that wait for a busy process too.
#
# Columns as in race.sh, and the connections at the end. "errors" counts the requests that a cluster sent elsewhere. The rows
# memory-* hold bytes in the column "ops", summed up over the processes: rss counts a page that several processes share once for
# each of them, pss once in all; their other columns say nothing. OUT with .txt at its end shows what a transfer between two
# accounts answers.
. "$(dirname "$0")/servers.sh"
in_own_network "$@"
ROUNDS=$1 OUT=$3 LT=${LOAD_THREADS:-16} CONNS=${CONNS:-256} SECS=${SECS:-2} TESTS=${TESTS:-p1 p16 zipf1 zipf hot} KEYS=1000000
CORES=($(for p in ${SERVER_CORES//,/ }; do seq ${p%-*} ${p#*-}; done)) CORES=("${CORES[@]:0:THREADS}") N=${#CORES[@]}
SERVER_CORES=$(IFS=,; echo "${CORES[*]}") THREADS=$N
TEXT=${OUT%.tsv}.txt PIDS=() PID=
: > "$TEXT"
[ -s "$OUT" ] || printf 'round\tserver\ttest\tops\tp50\tp99\tp999\tmax\terrors\tcpu_ms\twall_ms\tload\tthreads\tload_ms\tconns\n' > "$OUT"

stop_all() {
  local all=($(printf '%s\n' "${PIDS[@]}" $PID | sort -u))
  kill "${all[@]}" 2>/dev/null
  for PID in "${all[@]}"; do stop; done
  PIDS=() PID=
}
trap stop_all EXIT
trap 'exit 1' INT TERM HUP
cli() { local p=$1; shift; timeout 10 "$SERVERS/redis-cli" -h 127.0.0.1 -p $p "$@"; }
# As cpu and rss in servers.sh, but summed up over all processes.
cpu_all() { awk '{ t += $14 + $15 } END { printf "%.0f", t * 10 }' $(printf '/proc/%s/stat ' "${PIDS[@]}"); }
bytes() { awk -v n="$1:" '$1 == n { b += $2 } END { printf "%.0f", b * 1024 }' $(printf '/proc/%s/smaps_rollup ' "${PIDS[@]}"); }
# together NAME: a cluster on the ports from $port on, the slots in equal parts. Its processes talk to each other on the N ports behind.
together() {
  local i more=()
  # Redis 8.12 wants a word that no stranger can reach the ports between the processes: this network has only this script in it.
  [ $1 = redis ] && more=(--cluster-bus-port-protected-mode no)
  for i in "${!CORES[@]}"; do
    SERVER_CORES=${CORES[i]} THREADS=1 start $1 $((port + i)) --cluster-enabled yes --cluster-config-file nodes.conf \
      --cluster-port $((port + i + N)) --cluster-announce-ip 127.0.0.1 "${more[@]}" || return 1
    PIDS+=($PID)
  done
  for i in "${!CORES[@]}"; do
    cli $((port + i)) cluster set-config-epoch $((i + 1))
    cli $((port + i)) cluster addslotsrange $((16384 * i / N)) $((16384 * (i + 1) / N - 1))
  done > "$DIR/meet"
  for ((i = 1; i < N; i++)); do cli $port cluster meet 127.0.0.1 $((port + i)) $((port + i + N)); done >> "$DIR/meet"
  # It is ready when every process knows all the others and all slots.
  for _ in $(seq 300); do
    for i in "${!CORES[@]}"; do
      [ "$(cli $((port + i)) cluster info | tr -d '\r' |
        grep -cxE "cluster_state:ok|cluster_slots_ok:16384|cluster_known_nodes:$N|cluster_size:$N")" = 4 ] || { sleep 0.2; continue 2; }
    done
    return 0
  done
  echo "$1: the cluster did not come together:"; cat "$DIR/meet"; cli $port cluster info; return 1
}
memtier() {
  load $MEMTIER -s 127.0.0.1 -p $port $MODE -t $LT -c $CLIENTS --data-size 100 --random-data --distinct-client-seed --key-prefix k: \
    --key-minimum 1 --key-maximum $KEYS --hide-histogram --print-percentiles 50,99,99.9,100 "$@" 2> "$DIR/memtier"
}
# In a cluster memtier_benchmark shows two more columns before the times: requests a second that were sent elsewhere (MOVED, ASK).
totals() { awk '/^Type/ { m = /MOVED/ ? 2 : 0 } /^Totals/ { print $2, $(6 + m), $(7 + m), $(8 + m), $(9 + m), m ? $5 + $6 : 0, $4 }'; }
waited() { awk -F'[ms ]' 'NR == 2 { print int(($1 * 60 + $2 + $4 * 60 + $5) * 1000) }' "$1"; }
# row TEST OPS P50 P99 P99.9 MAX ERRORS CPU WALL LOAD CONNECTIONS
row() {
  printf '%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\n' $round $s "${@:1:9}" "$(cut -d' ' -f1 /proc/loadavg)" $N "${@:10}" >> "$OUT"
}
memory() { row memory-$1-rss $(bytes Rss) 0 0 0 0 0 0 1 0 0; row memory-$1-pss $(bytes Pss) 0 0 0 0 0 0 1 0 0; }
one() {
  local t=$1 n c w r ops p50 p99 p999 max moved misses; shift
  read -r ops _ <<< "$(memtier "$@" --test-time 1 | totals)"
  n=$(awk -v o="${ops:-0}" -v s=$SECS -v c=$((LT * CLIENTS)) 'BEGIN { n = int(o * s / c); print (n > 100 ? n : 100) }')
  c=$(cpu_all) w=$(date +%s%N)
  times > "$DIR/before"
  r=$(memtier "$@" -n $n | totals)
  times > "$DIR/after"
  c=$(($(cpu_all) - c)) w=$((($(date +%s%N) - w) / 1000000))
  read -r ops p50 p99 p999 max moved misses <<< "$r"
  [ -n "$ops" ] || { echo "$s $t: no result: $(tail -n 2 "$DIR/memtier")"; return; }
  [ "${misses%.*}" = 0 ] || echo "$s $t: $misses requests a second found no value"
  row $t $ops $p50 $p99 $p999 $max $moved $c $w $(($(waited "$DIR/after") - $(waited "$DIR/before"))) $((LT * CLIENTS * SHARDS))
}
# The slot of a key, and which of the N processes of a cluster has it.
slot() {
  local i b c=0
  for ((i = 0; i < ${#1}; i++)); do
    printf -v b %d "'${1:i:1}"; c=$((c ^ b << 8))
    for _ in 1 2 3 4 5 6 7 8; do c=$(((c & 32768 ? c << 1 ^ 4129 : c << 1) & 65535)); done
  done
  echo $((c % 16384))
}
owner() { echo $((($(slot $1) * N + N - 1) / 16384)); }
# transfer KEY WHERE: 10 from account:1 to another account, all or nothing, sent to the process that has account:1.
transfer() {
  local p=$port
  [ $SHARDS = 1 ] || p=$((port + $(owner account:1)))
  echo "account:1 is in slot $(slot account:1), $1 in slot $(slot $1)$([ $SHARDS = 1 ] || echo ", $2")"
  echo "> MSET account:1 100 $1 100"; cli $p --no-raw mset account:1 100 $1 100
  echo "> MULTI, DECRBY account:1 10, INCRBY $1 10, EXEC"; printf '%s\n' MULTI 'DECRBY account:1 10' "INCRBY $1 10" EXEC | cli $p --no-raw
}
near= far=
for i in $(seq 2 999); do
  if [ $(owner account:$i) != $(owner account:1) ]; then far=${far:-account:$i}; elif [ $(slot account:$i) != $(slot account:1) ]; then near=${near:-account:$i}; fi
  [ -n "$near" ] && [ -n "$far$([ $N = 1 ] && echo none)" ] && break
done

names=($2)
for round in $(seq $ROUNDS); do
  # Each round begins with another server: none of them has the best place each time.
  k=$(((round - 1) % ${#names[@]}))
  for s in "${names[@]:k}" "${names[@]:0:k}"; do
    port=$(free_port)
    case $s in
      redis|valkey) MODE=--cluster-mode SHARDS=$N; together $s ;;
      *)            MODE= SHARDS=1; start $s $port && PIDS=($PID) ;;
    esac || { stop_all; continue; }
    CLIENTS=$((CONNS / LT / SHARDS)); [ $CLIENTS -gt 0 ] || CLIENTS=1
    memory empty
    memtier -n allkeys --key-pattern P:P --ratio 1:0 --pipeline 16 > /dev/null
    keys=$(for ((i = 0; i < SHARDS; i++)); do cli $((port + i)) dbsize; done | awk '{ k += $NF } END { print k }')
    [ "$keys" = $KEYS ] || echo "$s: has $keys keys instead of $KEYS"
    sleep 2
    memory full
    for t in $TESTS; do
      case $t in
        p1)    one $t --pipeline 1 --ratio 1:9 ;;
        p16)   one $t --pipeline 16 --ratio 1:9 ;;
        zipf1) one $t --pipeline 1 --ratio 1:9 --key-pattern Z:Z --key-zipf-exp 0.99 ;;
        zipf)  one $t --pipeline 16 --ratio 1:9 --key-pattern Z:Z --key-zipf-exp 0.99 ;;
        hot)   one $t --pipeline 16 --ratio 0:1 --key-maximum 1 ;;
      esac
    done
    if [ $round = 1 ]; then
      { echo "== $s, $([ $SHARDS = 1 ] && echo "one process with $N threads" || echo "a cluster of $N processes")"
        transfer $near "both on the same process"; [ -z "$far" ] || transfer $far "on another process"; echo; } >> "$TEXT" 2>&1
    fi
    stop_all
  done
  echo "round $round of $ROUNDS is done, load of the machine: $(cut -d' ' -f1-3 /proc/loadavg)"
done
