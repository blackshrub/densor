#!/bin/sh
# Checks this crate against real servers, each alone in its own network namespace. Usage: cross.sh <bin dir> <cross program> <work dir>
set -e
BIN=$1 CROSS=$2 WORK=$3
for s in redis valkey redict; do
    rm -rf "$WORK/$s" && mkdir -p "$WORK/$s"
    unshare -n sh -c 'ip link set lo up
        "$1/$2-server" --port 7000 --bind 127.0.0.1 --save "" --dir "$3" --enable-debug-command yes >"$3/log" 2>&1 &
        "$4" "$2" 7000 "$3"; r=$?; kill $!; wait; exit $r' sh "$BIN" "$s" "$WORK/$s" "$CROSS"
done
