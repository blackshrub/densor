#!/bin/bash
# keep.sh "server ..." RECORDS OUT.tsv: how much of the same data stays in a cache with the same limit.
#
# Each server may use 2 GB (LIMIT=2) and throws away what was not used for longest. It gets 20 million JSON records of
# about 480 bytes (RECORDS/events.jsonl, see data.sh), several times what fits, and then everybody asks for any of them.
# Columns: records written, seconds for that, records that are still there, share of requests that found one, memory of the
# process at its highest and at the end.
. "$(dirname "$0")/servers.sh"
in_own_network "$@"
RECORDS=$(cd "$2" && pwd) OUT=$3 LIMIT=${LIMIT:-2} KEYS=${KEYS:-20000000}
[ -s "$OUT" ] || printf 'server\tlimit\twritten\tseconds\tkept\thits\trss_most\trss\n' > "$OUT"
number() { sed -E "s/.*(^| )$1=([0-9.]+).*/\2/"; }
for s in $1; do
  port=$(free_port) b=$((LIMIT << 30))
  case $s in
    dragonfly) set -- --maxmemory=$b --cache_mode=true ;;
    memcached) set -- -m $((LIMIT * 1024)) ;;
    pogocache) set -- --maxmemory $b ;;
    garnet)    set -- ; export GARNET_MEMORY=${LIMIT}g GARNET_INDEX=512m ;;
    kvrocks)   continue ;;   # keeps its data on disk
    *)         set -- --maxmemory $b --maxmemory-policy allkeys-lru ;;
  esac
  start $s $port "$@" || continue
  t=$(load $BENCH fill --port $port $(proto $s) --keys $KEYS --lines $RECORDS/events.jsonl --threads 16) || { stop; continue; }
  sleep 5
  if [ $s = memcached ]; then kept=$(python3 -I "$HERE/fill.py" $s $port kept); else kept=$("$SERVERS/redis-cli" -p $port dbsize | grep -oE '[0-9]+'); fi
  r=$(load $BENCH load --port $port $(proto $s) --keys $KEYS --threads 16 --conns 16 --pipe 16 --write 0 --secs 3 | tail -n 1)
  hits=$(awk -v o=$(number ops <<< "$r") -v m=$(number misses <<< "$r") 'BEGIN { printf "%.4f", 1 - m / (o * 3) }')
  printf '%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\n' $s $b $KEYS $(number secs <<< "$t") $kept $hits \
    $(awk '/VmHWM/{print $2*1024}' /proc/$PID/status) $(rss) >> "$OUT"
  stop
done
