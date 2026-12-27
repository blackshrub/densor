#!/bin/bash
# race.sh ROUNDS "server ..." OUT.tsv: throughput and latency of several servers, one after the other, in rounds.
#
# 1 million keys of 16 bytes, values of 100 random bytes, 256 connections. 1 of 10 requests writes unless the test says
# otherwise. Tests, all by default (TESTS="p1 p16 ..."):
#   p1 p16     1 or 16 requests on their way on each connection
#   p16w       only writes
#   zipf       16 on their way, some keys much more often than others (0.99)
#   hot hotw   16 on their way, all for one key: only reads, or half of them writes
#   rate       100,000 requests per second, evenly: what a client sees when the server is not at its limit
#   m1 m16     p1 and p16 with memtier_benchmark, a load generator by somebody else
#   shake      with memtier_benchmark as well, a new connection for each request
# With TLS=FOLDER (see certs.sh) all connections are encrypted, and only the tests with memtier_benchmark are possible.
# table.py prints the medians.
. "$(dirname "$0")/servers.sh"
in_own_network "$@"
ROUNDS=$1 OUT=$3 LT=${LOAD_THREADS:-16} SECS=${SECS:-2} TESTS=${TESTS:-p1 p16 p16w zipf hot hotw rate}
# memtier_benchmark counts in whole seconds.
WHOLE=${SECS%.*}; [ "$WHOLE" -gt 0 ] || WHOLE=1
[ -s "$OUT" ] || printf 'round\tserver\ttest\tops\tp50\tp99\tp999\tmax\terrors\tcpu_ms\twall_ms\tload\n' > "$OUT"
bench() { load $BENCH load --port $port $(proto $s) --threads $LT --conns $((256 / LT)) --secs $SECS --warm 0.3 "$@"; }
memtier() {
  local p=redis; [ $s = memcached ] && p=memcache_text
  load $MEMTIER -s 127.0.0.1 -p $port -P $p -t $LT -c $((256 / LT)) --data-size 100 --random-data --key-prefix k: --key-minimum 1 \
    --key-maximum 1000000 --hide-histogram --print-percentiles 50,99,99.9,100 \
    ${TLS:+--tls --cert $TLS/client.crt --key $TLS/client.key --cacert $TLS/ca.crt} "$@" 2>/dev/null
}
number() { sed -E "s/.*(^| )$1=([0-9.]+).*/\2/"; }
one() {
  local t=$1; shift
  local c=$(cpu) w=$(date +%s%N) r
  if [ "$1" = memtier ]; then
    r=$("$@" | awk '/^Totals/{print "ops=" $2, "p50=" $6, "p99=" $7, "p99.9=" $8, "max=" $9, "errors=0"}')
  else
    r=$("$@" | tail -n 1)
  fi
  c=$(($(cpu) - c)) w=$((($(date +%s%N) - w) / 1000000))
  printf '%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\n' $round $s $t "$(number ops <<< "$r")" "$(number p50 <<< "$r")" \
    "$(number p99 <<< "$r")" "$(number 'p99\.9' <<< "$r")" "$(number max <<< "$r")" "$(number errors <<< "$r")" $c $w \
    "$(cut -d' ' -f1 /proc/loadavg)" >> "$OUT"
}
names=($2)
for round in $(seq $ROUNDS); do
  # Each round begins with another server: none of them has the best place each time.
  k=$(((round - 1) % ${#names[@]}))
  for s in "${names[@]:k}" "${names[@]:0:k}"; do
    port=$(free_port)
    start $s $port || continue
    case " $TESTS " in *' m'*) memtier -n allkeys --key-pattern P:P --ratio 1:0 > /dev/null ;; esac
    [ -n "$TLS" ] || load $BENCH fill --port $port $(proto $s) --keys 1000000 --size 100 --threads 8 > /dev/null
    for t in $TESTS; do
      case $t in
        p1)   one $t bench --pipe 1 ;;
        p16)  one $t bench --pipe 16 ;;
        p16w) one $t bench --pipe 16 --write 100 ;;
        zipf) one $t bench --pipe 16 --zipf 0.99 ;;
        hot)  one $t bench --pipe 16 --one-key --write 0 ;;
        hotw) one $t bench --pipe 16 --one-key --write 50 ;;
        rate) one $t bench --pipe 1 --rate 100000 ;;
        m1)   one $t memtier --pipeline 1 --ratio 1:9 --test-time $WHOLE ;;
        m16)  one $t memtier --pipeline 16 --ratio 1:9 --test-time $WHOLE ;;
        shake) one $t memtier --pipeline 1 --ratio 1:9 --test-time $WHOLE --reconnect-interval 1 ;;
      esac
    done
    stop
  done
  echo "round $round of $ROUNDS is done, load of the machine: $(cut -d' ' -f1-3 /proc/loadavg)"
done
