# Shared by the scripts in this folder: starts a server by its name, always with the same number of threads, on the same
# cores, and without persistence unless a script asks for it.
#
# The programs are looked for in $SERVERS (by default bench/servers), under the names used below. A link is enough, or a
# small script that ends with `exec`. Everything runs in a network of its own, so nothing here can be reached from
# outside and the packet filter of the machine does not count.
HERE=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
SERVERS=${SERVERS:-$HERE/servers}
BENCH=${BENCH:-$HERE/../target/release/densor-bench}
MEMTIER=${MEMTIER:-$([ -x "$SERVERS/memtier" ] && echo "$SERVERS/memtier" || echo memtier_benchmark)}
SERVER_CORES=${SERVER_CORES:-0-7}
LOAD_CORES=${LOAD_CORES:-8-23}
THREADS=${THREADS:-8}
NICE=${NICE:-0}
DATA=${DATA:-$(mktemp -d)}
# A folder made by certs.sh: then the port of each server understands TLS only. ASKS=no: servers that want a certificate from
# their clients too, as Densor and Redis do, go without, like Garnet and Memcached. A client that signs has about twice the work.
TLS=${TLS:-} ASKS=${ASKS:-yes}
# Changes go to a log on disk: "everysec" about once a second, "always" before the client gets its reply. Empty: no log.
PERSIST=${PERSIST:-}
export LC_ALL=C.UTF-8

# in_own_network "$@": starts the script again in a network of its own.
in_own_network() {
  [ -n "$IN_NS" ] && { ip link set lo up; return; }
  if [ "$(id -u)" = 0 ]; then exec env IN_NS=1 DATA="$DATA" unshare -n -- "$0" "$@"; fi
  exec env IN_NS=1 DATA="$DATA" unshare -rn -- "$0" "$@"
}
# The server on this port takes requests: it is there, and it does not load its data any more.
answers() {
  (exec 3<>/dev/tcp/127.0.0.1/$1 || exit 1
   [ -n "$TLS" ] && exit 0
   printf 'PING\r\n' >&3; IFS= read -r -t 2 reply <&3 && [[ $reply != *LOADING* ]]) 2>/dev/null
}
# start NAME PORT [more settings]: sets PID and DIR. False when the server cannot do what TLS or PERSIST ask for. Comes back when
# the server answers, for which it has three minutes.
start() {
  local n=$1 p=$2; shift 2; DIR=$DATA/$n-$p; mkdir -p "$DIR"
  local x="exec env DIR=$DIR nice -n $NICE taskset -c $SERVER_CORES $SERVERS"
  local r="--port $p --dir $DIR --protected-mode no --appendonly no"
  if [ -n "$PERSIST" ]; then
    case $n in
      densor|redis|valkey|redict|keydb) r="--port $p --dir $DIR --protected-mode no --appendonly yes --appendfsync $PERSIST" ;;
      garnet)  set -- --aof --checkpointdir $DIR $([ $PERSIST = always ] && echo --aof-commit-freq 0 --aof-commit-wait || echo --aof-commit-freq 1000) "$@" ;;
      kvrocks) [ $PERSIST = always ] || { echo "$n: has no log that is written once a second"; return 1; }
               set -- --rocksdb.write_options.sync yes "$@" ;;
      *)       echo "$n: has no log of its changes"; return 1 ;;
    esac
  fi
  if [ -n "$TLS" ]; then
    local cert=$TLS/server.crt key=$TLS/server.key ca=$TLS/ca.crt
    case $n in
      densor|redis|valkey|redict)
                 set -- --port 0 --tls-port $p --tls-cert-file $cert --tls-key-file $key --tls-ca-cert-file $ca --tls-auth-clients $ASKS "$@" ;;
      dragonfly) set -- --tls --tls_cert_file=$cert --tls_key_file=$key --tls_ca_cert_file=$ca "$@" ;;
      garnet)    set -- --tls --cert-file-name $cert --cert-password $key --client-certificate-required false "$@" ;;
      memcached) set -- -Z -o ssl_chain_cert=$cert,ssl_key=$key "$@" ;;
      pogocache) set -- -p $((p + 9000)) --tlsport $p --tlscert $cert --tlskey $key --tlscacert $ca "$@" ;;
      *)         echo "$n: how to use TLS is not known here"; return 1 ;;
    esac
  fi
  case $n in
    densor)     $x/densor-server $r --save '' --threads $THREADS "$@" ;;
    redis)      $x/redis-server $r --save '' --io-threads $THREADS "$@" ;;
    valkey)     $x/valkey-server $r --save '' --io-threads $THREADS "$@" ;;
    redict)     $x/redict-server $r --save '' --io-threads $THREADS --io-threads-do-reads yes "$@" ;;
    keydb)      $x/keydb-server ${r/$DIR//data} --save '' --server-threads $THREADS "$@" ;;
    dragonfly)  $x/dragonfly --port $p --proactor_threads=$THREADS --dbfilename= --dir $DIR --version_check=false \
                  --logtostderr=false --log_dir=$DIR "$@" ;;
    garnet)     $x/garnet-server --port $p --memory ${GARNET_MEMORY:-16g} --index ${GARNET_INDEX:-1g} --minthreads $THREADS \
                  --maxthreads $THREADS --miniothreads $THREADS --maxiothreads $THREADS "$@" ;;
    memcached)  $x/memcached -p $p -U 0 -t $THREADS -m 16384 -c 8192 -u "$(id -un)" "$@" ;;
    pogocache)  $x/pogocache -h 127.0.0.1 -p $p --threads $THREADS --maxconns 8192 "$@" ;;
    kvrocks)    $x/kvrocks --port $p --bind 127.0.0.1 --workers $THREADS "$@" ;;
    *)          echo "no such server: $n"; exit 1 ;;
  esac > "$DIR/log" 2>&1 &
  PID=$!
  for _ in $(seq 3600); do
    answers $p && return 0
    kill -0 $PID 2>/dev/null || break
    sleep 0.05
  done
  echo "$n did not start:"; tail -n 5 "$DIR/log"; return 1
}
stop() {
  kill $PID 2>/dev/null
  for _ in $(seq 60); do kill -0 $PID 2>/dev/null || { wait $PID 2>/dev/null; return 0; }; sleep 0.05; done
  kill -9 $PID 2>/dev/null; wait $PID 2>/dev/null
}
# Milliseconds of processor time that the server has used, and its memory in bytes.
cpu() { awk '{print ($14+$15)*10}' /proc/$PID/stat; }
rss() { awk '/VmRSS/{print $2*1024}' /proc/$PID/status; }
free_port() { echo $((20000 + RANDOM % 9000)); }
# A server that hangs costs this many seconds, not the whole run.
load() { timeout -k 5 ${MOST:-300} nice -n $NICE taskset -c $LOAD_CORES "$@"; }
proto() { [ "$1" = memcached ] && echo --memcached; }
