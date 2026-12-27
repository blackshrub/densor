#!/bin/bash
# kill.sh ROUNDS "server ..." OUT.tsv: are answered writes still there after `kill -9`?
#
# Changes go to a log on disk once a second (PERSIST=always: before each reply). 24 connections count up keys of their own,
# with 1 or 16 requests at once (PIPES="1 16"). After three seconds the program is killed and started again with the same
# folder. Then every key has to hold at least the last number that its connection was told.
. "$(dirname "$0")/servers.sh"
in_own_network "$@"
OUT=$3 PIPES=${PIPES:-1 16}; [ -n "$PERSIST" ] || PERSIST=everysec
[ -s "$OUT" ] || printf 'round\tserver\tlog\tat_once\tanswered\tgone\tconnections\n' > "$OUT"
for round in $(seq $1); do
  for s in $2; do
    more=$([ $s = garnet ] && echo --recover)
    for pipe in $PIPES; do
      port=$(free_port)
      start $s $port $more || continue 2
      load python3 -I "$HERE/kill.py" count $port $pipe $PID > "$DATA/told"
      { wait $PID; } 2> /dev/null
      if start $s $port $more; then r=$(load python3 -I "$HERE/kill.py" look $port "$DATA/told"); stop; else r=$'\t\t'; fi
      printf '%s\t%s\t%s\t%s\t%s\n' $round $s $PERSIST $pipe "$r" >> "$OUT"
    done
  done
done
