#!/bin/bash
# restart.sh "server ..." OUT.tsv: a server with 10 million keys writes its data to disk, ends, and starts again.
# Columns: milliseconds for the copy on disk (SAVE), bytes of it, milliseconds from the start of the program until a client gets
# the value of a key, keys that are there then.
. "$(dirname "$0")/servers.sh"
in_own_network "$@"
OUT=$2 KEYS=${KEYS:-10000000}
[ -s "$OUT" ] || printf 'server\tkeys\tsave\tbytes\tback\tthere\n' > "$OUT"
cli() { "$SERVERS/redis-cli" -p $port "$@" 2>/dev/null; }
now() { date +%s%3N; }
for s in $1; do
  port=$(free_port)
  case $s in
    dragonfly) more="--dbfilename=dump" ;;
    garnet)    more="--checkpointdir=$DATA/garnet-$port --recover" ;;
    memcached|pogocache) continue ;;   # have no copy on disk
    *)         more="" ;;
  esac
  start $s $port $more || continue
  load $BENCH fill --port $port --keys $KEYS --size 100 --threads 8 > /dev/null
  key=$(printf 'user:%011d' 77)
  want=$(cli get $key | md5sum)
  # Kvrocks has everything on disk anyway.
  if [ $s = kvrocks ]; then t=; else t=$(now); cli save > /dev/null; t=$(($(now) - t)); fi
  # What a copy needs to be complete may still be on its way to the disk.
  sync; bytes=$(du -sb "$DIR" | cut -f1)
  stop
  b=$(now); start $s $port $more || continue
  while [ "$(cli get $key | md5sum)" != "$want" ] && [ $(($(now) - b)) -lt 180000 ]; do sleep 0.005; done
  b=$(($(now) - b))
  # Kvrocks counts its keys only when it is told to, and answers with the last count.
  if [ $s = kvrocks ]; then
    cli dbsize scan > /dev/null
    for _ in $(seq 600); do [ "$(cli dbsize | grep -oE '[0-9]+')" = 0 ] || break; sleep 0.1; done
  fi
  printf '%s\t%s\t%s\t%s\t%s\t%s\n' $s $KEYS "$t" $bytes $b "$(cli dbsize | grep -oE '[0-9]+')" >> "$OUT"
  stop
done
