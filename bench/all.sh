#!/bin/bash
# all.sh FOLDER [part ...]: measures everything on this machine, one part after the other, and writes raw data and tables
# to FOLDER. Run setup.sh first. All parts take about three hours. Meant for a machine that does nothing else,
# best with two processors: the server gets cores of the first one.
#
#   facts     what the machine is, and the exact servers
#   race      ten servers with 8 threads each, one after the other                              race.sh
#   memtier   the same with memtier_benchmark as the load
#   steady    an even 100,000, 300,000 and 1 million requests per second: how long a request takes
#   json      values are JSON records, which Densor keeps packed
#   grow      1 to 32 threads for the server, the load comes from the other processor
#   tls       all connections encrypted
#   disk      changes go to a log on disk, before each reply or once a second
#   kill      answered writes that are gone after `kill -9`                                     kill.sh
#   memory    bytes for each record, for eight kinds of data                                    memory.sh
#   keep      how much of the same data stays with the same limit                               keep.sh
#   pause     how long others wait during heavy commands                                        pause.sh
#   restart   a copy on disk and the way back                                                   restart.sh
#   group     three servers: writes that a second server confirmed                              group.sh
#   days      three servers on five bad days: killed, standing still, cut off                   days.sh
#
# At the end score.md says who is ahead in what (score.py). ALL="densor valkey" leaves the other servers out.
HERE=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
[ $# -gt 0 ] || { sed -n '2,25s/^# \{0,1\}//p' "$0"; exit 1; }
mkdir -p "$1"; OUT=$(cd "$1" && pwd); shift
export SERVERS=${SERVERS:-$HERE/servers} RECORDS=${RECORDS:-$HERE/records} LC_ALL=C.UTF-8 SECS=${SECS:-5}
ROUNDS=${ROUNDS:-5} FEWER=$(((${ROUNDS:-5} + 1) / 2))
ALL=${ALL:-densor redis valkey redict keydb dragonfly garnet memcached pogocache kvrocks}
# Servers write to the disk here, not to a file system in memory.
export DATA=${DATA:-/var/tmp/densor-bench}; mkdir -p "$DATA"
ulimit -n 1000000 2>/dev/null || ulimit -n 65536

# cores first N: N cores of the first processor, one thread of each. cores rest N: all threads of its other cores. cores
# other: all threads of the other processors, or half of the cores when there is only one.
cores() {
  lscpu -p=CPU,CORE,SOCKET | python3 -I -c '
import sys
what, n = sys.argv[1], int(sys.argv[2])
rows = [tuple(map(int, l.split(","))) for l in sys.stdin if l[0] != "#"]
home = rows[0][2]
mine = list(dict.fromkeys(core for _, core, socket in rows if socket == home))
away = [cpu for cpu, _, socket in rows if socket != home]
if what == "other" and not away:
    what, n = "rest", len(mine) // 2
threads = {core: [cpu for cpu, c, _ in rows if c == core] for core in mine}
some = {"first": [threads[c][0] for c in mine[:n]], "rest": [cpu for c in mine[n:] for cpu in threads[c]], "other": away}[what]
print(",".join(map(str, sorted(some))))' "$1" "${2:-0}"
}
half() { lscpu -p=CORE,SOCKET | awk -F, '!/^#/ && !s[$0]++ { n[$2]++ } END { print n[0] }'; }
# Those of these servers that ALL asks for.
of() { local s; for s in "$@"; do case " $ALL " in *" $s "*) printf '%s ' $s ;; esac; done; }
# The server and its load on the same processor: they share its cache, nothing else.
near() { SERVER_CORES=$(cores first 8) LOAD_CORES=$(cores rest 8) LOAD_THREADS=${LOAD_THREADS:-32} "$@"; }

facts() {
  { date -u '+%F %R UTC'; uname -srm; sed -n 's/^PRETTY_NAME=//p' /etc/os-release; lscpu; free -g; lsblk -d -o NAME,MODEL,SIZE,ROTA; df -T "$DATA"
    echo "kernel options: $(sed 's/root=[^ ]*//' /proc/cmdline)"; grep . /sys/devices/system/cpu/vulnerabilities/*
    echo "speed: $(cat /sys/devices/system/cpu/cpu0/cpufreq/scaling_governor 2>/dev/null)"
    echo "large pages: $(cat /sys/kernel/mm/transparent_hugepage/enabled)"
    echo "server on $(cores first 8), its load on $(cores rest 8)"
    # It uses epoll where the system has no io_uring or refuses it, and is slower then.
    timeout 2 "$SERVERS/densor-server" --port 0 --unixsocket "$DATA/look" --save '' --dir "$DATA" | grep -o '[^*]*served with.*'; } > "$OUT/facts.txt" 2>&1
  (cd "$SERVERS" && for f in densor-server redis-server valkey-server redict-server dragonfly memcached pogocache keydb-server garnet-server kvrocks; do
    [ -e "$f" ] && echo "$(sha256sum "$f" | cut -c1-64)  $f: $(timeout 20 "./$f" --version 2>&1 | head -n 1)"; done
   echo "images and archives: get-servers.sh"
   echo "commit: $(git -C "$HERE" rev-parse HEAD 2>/dev/null)") >> "$OUT/facts.txt"
}
race() { TESTS="p1 p16 p16w zipf hot hotw" near "$HERE/race.sh" $ROUNDS "$ALL" "$OUT/race.tsv"; table race; }
memtier() { TESTS="m1 m16" near "$HERE/race.sh" $FEWER "$ALL" "$OUT/memtier.tsv"; table memtier; }
steady() { TESTS="r100k r300k r1m" SECS=$((SECS * 2)) near "$HERE/race.sh" $FEWER "$ALL" "$OUT/steady.tsv"; table steady; }
json() { TESTS="j1 j16" near "$HERE/race.sh" $FEWER "$ALL" "$OUT/json.tsv"; table json; }
grow() {
  local n
  for n in 1 2 4 8 16 24 32; do
    [ $n -le $(half) ] || break
    THREADS=$n CONNS=512 LOAD_THREADS=64 TESTS="p1 p16" SERVER_CORES=$(cores first $n) LOAD_CORES=$(cores other) \
      "$HERE/race.sh" $FEWER "$(of densor redis valkey keydb dragonfly garnet memcached pogocache)" "$OUT/grow.tsv"
  done
  table grow
}
tls() {
  [ -d "$DATA/certs" ] || "$HERE/certs.sh" "$DATA/certs" 2> /dev/null
  TLS=$DATA/certs TESTS="m1 m16 shake" near "$HERE/race.sh" $FEWER "$(of densor redis valkey redict dragonfly garnet memcached pogocache)" "$OUT/tls.tsv"
  TLS=$DATA/certs ASKS=no TESTS=shake near "$HERE/race.sh" $FEWER "$(of densor redis valkey redict garnet memcached pogocache)" "$OUT/tls-open.tsv"
  table tls
  table tls-open
}
disk() {
  PERSIST=always TESTS="p1w p16w" near "$HERE/race.sh" $FEWER "$(of densor redis valkey redict keydb garnet kvrocks)" "$OUT/disk-always.tsv"
  PERSIST=everysec TESTS="p1w p16w" near "$HERE/race.sh" $FEWER "$(of densor redis valkey redict keydb garnet)" "$OUT/disk-everysec.tsv"
  table disk-always; table disk-everysec
}
kill() { near "$HERE/kill.sh" $ROUNDS "$(of densor redis valkey redict keydb garnet)" "$OUT/kill.tsv"; column -t "$OUT/kill.tsv" > "$OUT/kill.txt"; }
# These count bytes, not speed: some servers at the same time, each on cores of its own.
memory() {
  local s mine i=0 all=($(cores first 999 | tr , ' '))
  local groups=$((${#all[@]} < 20 ? 1 : ${#all[@]} / 10))
  for s in $ALL; do
    mine=$(IFS=,; echo "${all[*]:$(((i % groups) * 10)):10}") i=$((i + 1))
    (SERVER_CORES=$mine LOAD_CORES=$mine "$HERE/memory.sh" $s "$RECORDS" "$OUT/memory-$s.tsv") &
    [ $((i % groups)) = 0 ] && wait
  done
  wait
  python3 -I "$HERE/memory.py" $(for s in $ALL; do echo "$OUT/memory-$s.tsv"; done) > "$OUT/memory.txt"
}
keep() { MOST=900 near "$HERE/keep.sh" "$ALL" "$RECORDS" "$OUT/keep.tsv"; column -t "$OUT/keep.tsv" > "$OUT/keep.txt"; }
pause() {
  near "$HERE/pause.sh" $FEWER "$(of densor redis valkey redict keydb dragonfly garnet kvrocks)" "$OUT/pause.tsv"
  python3 -I "$HERE/pause.py" "$OUT/pause.tsv" > "$OUT/pause.txt"
}
restart() { near "$HERE/restart.sh" "$(of densor redis valkey redict keydb dragonfly garnet kvrocks)" "$OUT/restart.tsv"; column -t "$OUT/restart.tsv" > "$OUT/restart.txt"; }
group() {
  # The first server is where all of them are in the race, the other two on another processor.
  local other=($(cores other | tr , ' '))
  OTHER_CORES="$(IFS=,; echo "${other[*]:0:8}") $(IFS=,; echo "${other[*]:8:8}")" \
    near "$HERE/group.sh" $FEWER "$(of densor redis valkey redict keydb dragonfly)" "$OUT/group.tsv"
  table group
}
days() { JOBS=${JOBS:-$((($(half) + 3) / 4))} "$HERE/days.sh" "1 2 3 4 5" "" "$OUT/days.tsv"; column -t "$OUT/days.tsv" > "$OUT/days.txt"; }
table() { python3 -I "$HERE/table.py" "$OUT/$1.tsv" > "$OUT/$1.txt"; }

[ $# = 0 ] && set -- facts race memtier steady json grow tls disk kill memory keep pause restart group days
for part in "$@"; do
  echo "$(date -u +%R) $part"
  $part
done
python3 -I "$HERE/score.py" "$OUT" > "$OUT/score.md"
echo "$(date -u +%R) all done"
