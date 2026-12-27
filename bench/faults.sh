#!/bin/bash
# Three servers, each in a network of its own, and a bad day for them: bench/faults.sh SERVER [options of `densor-bench faults`]
# SERVER: densor, densor-log (with a log on the disk), densor-disk (every change on the disk before it counts), or
# valkey, redis, redict, keydb, dragonfly (three servers and three Sentinels, as their documents advise. KeyDB and Dragonfly
# get those of Valkey). OUT: folder for logs, a new one if empty.
# MORE: more settings for the servers. SERVERS: the folder with the programs, by default bench/servers. Everything happens in
# namespaces of this script, so it needs no rights.
set -u
here=$(cd "$(dirname "$0")" && pwd)
if [ "${IN_NET:-}" = "" ]; then
  export IN_NET=yes OUT=${OUT:-$(mktemp -d)}
  own=(-n); [ "$(id -u)" = 0 ] || own=(-rn)
  exec unshare "${own[@]}" --fork --pid --kill-child --mount-proc bash "$0" "$@"
fi
kind=$1; shift
BIN=${SERVERS:-$here/servers}
DENSOR=${DENSOR:-$here/../target/release/densor-server}
LOAD=${LOAD:-$here/../target/release/densor-bench}
export LC_ALL=C
# One of them is enough to ask any Sentinel.
cli=$BIN/valkey-cli; [ -x "$cli" ] || cli=$BIN/redis-cli

# What `densor-bench faults` calls: verb and number of the server.
if [ "${IN_DO:-}" = yes ]; then
  if [ "$1" = all ]; then
    for i in 1 2 3; do "$0" "$kind" $i || exit 1; done
    exit
  fi
  i=$1; d=$OUT/$i
  inside() { nsenter -t "$(cat "$d/net")" -n "$@"; }
  case $kind in
    start)
      # Dragonfly has no log. A leader that comes back empty before the others chose a new one would empty them all, so its
      # makers advise to wait. Here it starts once the Sentinels name another leader.
      if [ "$WHO" = dragonfly ]; then
        for n in $(seq 100); do
          for j in 1 2 3; do
            [ $j = "$i" ] || "$cli" -h "10.9.2.$j" -p 26379 -t 1 sentinel get-master-addr-by-name mymaster 2>/dev/null | head -1
          done | grep -q "^10\.9\.1\.$i\$" || break
          sleep 0.1
        done
      fi
      "$OUT/run" "$i" ;;
    kill) kill -9 $(cat "$d"/*.pid) ;;
    stop) kill -STOP $(cat "$d"/*.pid) ;;
    cont) kill -CONT $(cat "$d"/*.pid) ;;
    # Clients still reach it. The other servers do not.
    cut) ip link set "s$i" down ;;
    heal) ip link set "s$i" up; ! command -v iptables >/dev/null || inside iptables -F ;;
    # The others do not hear it any more, or it does not hear them.
    mute) inside iptables -A OUTPUT -o one -j DROP ;;
    deaf) inside iptables -A INPUT -i one -j DROP ;;
    *) echo "unknown: $kind" >&2; exit 1 ;;
  esac
  exit
fi

ip link set lo up
for net in 1 2; do
  ip link add "br$net" type bridge
  ip addr add "10.9.$net.100/24" dev "br$net"
  ip link set "br$net" up
done
for i in 1 2 3; do
  mkdir -p "$OUT/$i"
  unshare -n sleep infinity & echo $! >"$OUT/$i/net"
  until [ "$(readlink /proc/$!/ns/net)" != "$(readlink /proc/$$/ns/net)" ]; do sleep 0.01; done
  # Network 1 joins the servers, network 2 is for clients.
  ip link add "s$i" type veth peer name one netns $!
  ip link add "c$i" type veth peer name two netns $!
  ip link set "s$i" master br1 up
  ip link set "c$i" master br2 up
  nsenter -t $! -n bash -c "ip link set lo up; ip addr add 10.9.1.$i/24 dev one; ip addr add 10.9.2.$i/24 dev two
    ip link set one up; ip link set two up"
done
# The script itself also reaches the servers only over network 2.
ip addr del 10.9.1.100/24 dev br1

case $kind in
  densor*)
    what="$DENSOR --port 6379 --protected-mode no --save '' --threads 2 --group '10.9.1.1:6379 10.9.1.2:6379 10.9.1.3:6379'"
    case $kind in
      densor-log) what+=" --appendonly yes" ;;
      densor-disk) what+=" --appendonly yes --appendfsync always" ;;
    esac ;;
  valkey|redis|redict) what="$BIN/$kind-server --port 6379 --protected-mode no --save '' --appendonly yes" ;;
  # It sees only the files of its image, where its folder has another name.
  keydb) what="env DIR=$OUT/\$i $BIN/keydb-server /data/server.conf --port 6379 --protected-mode no --save '' --appendonly yes --dir /data" ;;
  dragonfly) what="$BIN/dragonfly --port 6379 --dbfilename= --proactor_threads 2 --maxmemory 2gb" ;;
  *) echo "unknown server: $kind" >&2; exit 1 ;;
esac
watch=$kind; case $kind in keydb|dragonfly) watch=valkey ;; esac
cat >"$OUT/run" <<END
#!/bin/bash
# Starts server \$1 in its network and its folder.
i=\$1; cd "$OUT/\$i" || exit 1
there() { exec nsenter -t \$(cat net) -n "\$@"; }
more=
case $kind in valkey|redis|redict|keydb|dragonfly)
  # The first start only: later on Sentinel tells the servers whom to follow, and they keep that in their settings.
  if [ ! -f server.conf ]; then
    echo "replica-announce-ip 10.9.1.\$i" >server.conf
    [ \$i = 1 ] || echo "replicaof 10.9.1.1 6379" >>server.conf
    printf '%s\n' "port 26379" "protected-mode no" "sentinel announce-ip 10.9.1.\$i" "sentinel monitor mymaster 10.9.1.1 6379 2" \\
      "sentinel down-after-milliseconds mymaster 1000" "sentinel failover-timeout mymaster 5000" >sentinel.conf
  fi
  there $BIN/$watch-server sentinel.conf --sentinel >>sentinel.log 2>&1 </dev/null & echo \$! >sentinel.pid
  more=server.conf; [ $kind = keydb ] && more=
  if [ $kind = dragonfly ]; then
    # It keeps nothing: only the first start says whom to follow.
    more="--replica_announce_ip 10.9.1.\$i"
    [ \$i = 1 ] || [ -f server.pid ] || more="\$more --replicaof 10.9.1.1:6379"
  fi ;;
esac
what="$what ${MORE:-}"
eval "set -- \$what"
prog=\$1; shift
there "\$prog" \$more "\$@" >>log 2>&1 </dev/null & echo \$! >server.pid
END
chmod +x "$OUT/run"
for i in 1 2 3; do "$OUT/run" $i; done
export IN_DO=yes OUT BIN WHO=$kind
# The clients of the others ask the Sentinels. Those of a group may do the same: --sentinels 6379.
case $kind in
  densor*) ;;
  *)
    set -- --sentinels 26379 "$@"
    # The day begins when every Sentinel knows both replicas and both other Sentinels. They look around only every ten
    # seconds, and a replica that they do not know would stay behind at the first change.
    knows() { "$cli" -h "10.9.2.$1" -p 26379 sentinel master mymaster 2>/dev/null | paste - - | grep -cE '^num-(slaves|other-sentinels)[[:space:]]2$'; }
    for i in 1 2 3; do
      for n in $(seq 300); do [ "$(knows $i)" = 2 ] && break; sleep 0.2; done
      [ "$n" -lt 300 ] || { echo "Sentinel $i does not know everybody" >&2; exit 1; }
    done ;;
esac
"$LOAD" faults --servers 10.9.2.1:6379,10.9.2.2:6379,10.9.2.3:6379 --inside 10.9.1.1:6379,10.9.1.2:6379,10.9.1.3:6379 \
  --do "$here/faults.sh" --name "$kind" "$@"
e=$?
echo "logs: $OUT" >&2
exit $e
