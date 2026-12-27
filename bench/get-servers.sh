#!/bin/bash
# get-servers.sh FOLDER [name ...]: fetches the servers of the race as their makers publish them, checks what came, builds
# those that come as source with the settings of their makers, and puts all of them into FOLDER under the names that
# servers.sh looks for. Needs what setup.sh installs. DOWNLOADS holds the files that were fetched, to use them again.
set -e
HERE=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
mkdir -p "$1"
TO=$(cd "$1" && pwd) JOBS=${JOBS:-$(nproc)}; shift
DOWNLOADS=${DOWNLOADS:-$TO/downloads}
mkdir -p "$DOWNLOADS" "$TO/src" "$TO/logs"

# fetch FILE SHA256 URL: into DOWNLOADS, unless the same file is there already.
fetch() {
  local f=$DOWNLOADS/$1
  echo "$2  $f" | sha256sum -c --status 2>/dev/null && return
  curl -fsSL --retry 3 --max-time 600 -o "$f.part" "$3"
  echo "$2  $f.part" | sha256sum -c --status || { echo "$1 is not what it should be: $(sha256sum < "$f.part")"; return 1; }
  mv "$f.part" "$f"
}
# unpack FILE NAME: an archive into a new folder of its own.
unpack() { rm -rf "$TO/src/$2"; mkdir -p "$TO/src/$2"; tar -xf "$DOWNLOADS/$1" --strip-components=1 -C "$TO/src/$2"; cd "$TO/src/$2"; }
# inside NAME PROGRAM [words]: a program that comes as an image of a container sees only its own files, and /proc and /sys.
inside() {
  cat > "$TO/$1.part" <<X
#!/bin/bash
[ -z "\$IN_MNT" ] && exec env IN_MNT=1 unshare -m --propagation private -- "\$0" "\$@"
R=$TO/src/$1; mkdir -p \$R/proc \$R/sys \$R/data
[ -n "\$DIR" ] && mount --bind "\$DIR" \$R/data
mount --bind /proc \$R/proc && mount --rbind /sys \$R/sys
exec chroot \$R ${*:2} "\$@"
X
  chmod +x "$TO/$1.part"; mv "$TO/$1.part" "$TO/$1"
}

redis() {
  fetch redis-8.12.2.tar.gz b38d5d37bd6de9310070efa6575af9198b3cbbe89c1f4ebd38661767f0654d55 https://github.com/redis/redis/archive/refs/tags/8.12.2.tar.gz
  unpack redis-8.12.2.tar.gz redis
  make -C src -j$JOBS BUILD_TLS=yes redis-server redis-cli
  cp src/redis-server src/redis-cli "$TO"
}
valkey() {
  fetch valkey-9.2.2.tar.gz b9269f448de34920e3c3feba967d85cafc242af2d40ebb6f91c5cb697969f48a https://download.valkey.io/releases/valkey-9.2.2-noble-x86_64.tar.gz
  unpack valkey-9.2.2.tar.gz valkey
  cp bin/valkey-server bin/valkey-cli "$TO"
}
redict() {
  fetch redict-7.3.6.tar.gz 868220e6b51062709420f6b2343f03c98eac113c77eefac4626ba909085504f7 https://codeberg.org/redict/redict/archive/7.3.6.tar.gz
  unpack redict-7.3.6.tar.gz redict
  make -C src -j$JOBS BUILD_TLS=yes redict-server
  cp src/redict-server "$TO"
}
dragonfly() {
  fetch dragonfly-2.2.1.tar.gz 1a2aa305387a8797218a8824be7d3af9f77961479f41c1453bc16fbc5aa3c88b https://github.com/dragonflydb/dragonfly/releases/download/v2.2.1/dragonfly-x86_64.tar.gz
  mkdir -p "$TO/src/dragonfly"; tar -xf "$DOWNLOADS/dragonfly-2.2.1.tar.gz" -C "$TO/src/dragonfly"
  cp "$TO/src/dragonfly/dragonfly-x86_64" "$TO/dragonfly"
}
garnet() {
  fetch garnet-2.2.15.tar.xz ba1628b89efc755395e2a98293ef37cc398d4b9074de25dbaf8a33eb6fa095e9 https://github.com/microsoft/garnet/releases/download/v2.2.15/linux-x64-based.tar.xz
  fetch dotnet-10.0.16.tar.gz bb225aa1cf980003c5f6127cfd3311095464a02d387d3f6fea40660cc83577fb \
    https://builds.dotnet.microsoft.com/dotnet/aspnetcore/Runtime/10.0.16/aspnetcore-runtime-10.0.16-linux-x64.tar.gz
  mkdir -p "$TO/src/garnet"; tar -xf "$DOWNLOADS/garnet-2.2.15.tar.xz" -C "$TO/src/garnet"
  mkdir -p "$TO/src/dotnet"; tar -xf "$DOWNLOADS/dotnet-10.0.16.tar.gz" -C "$TO/src/dotnet"
  # Its library for the disk is looked for in another folder than it comes in, and it wants the old name of libaio.
  local g=$TO/src/garnet/net10.0
  mkdir -p "$g/runtimes/linux-x64/native" "$g/old"
  ln -sf ../../../libnative_device.so "$g/runtimes/linux-x64/native/"
  [ -e /usr/lib/x86_64-linux-gnu/libaio.so.1 ] || ln -sf /usr/lib/x86_64-linux-gnu/libaio.so.1t64 "$g/old/libaio.so.1"
  printf '#!/bin/bash\nexport DOTNET_ROOT=%s DOTNET_CLI_TELEMETRY_OPTOUT=1 LD_LIBRARY_PATH=%s\nexec %s "$@"\n' "$TO/src/dotnet" "$g/old" "$g/GarnetServer" > "$TO/garnet-server"
  chmod +x "$TO/garnet-server"
}
memcached() {
  fetch memcached-1.6.47.tar.gz 1a8ecf423b528147f8fb7a1ef36228e09e705ca58f8f8aa2efc09e7d43b5b13e https://www.memcached.org/files/memcached-1.6.47.tar.gz
  unpack memcached-1.6.47.tar.gz memcached
  ./configure --enable-tls --disable-docs
  make -j$JOBS memcached
  cp memcached "$TO/memcached.part"; mv "$TO/memcached.part" "$TO/memcached"
}
pogocache() {
  fetch pogocache-1.3.2.tar.gz 5c175f3d256eec65bac8da9efbed321958e7e981163290ca45c094f61252bfbb https://github.com/tidwall/pogocache/archive/refs/tags/1.3.2.tar.gz
  unpack pogocache-1.3.2.tar.gz pogocache
  make -j$JOBS
  cp pogocache "$TO/pogocache.part"; mv "$TO/pogocache.part" "$TO/pogocache"
}
keydb() {
  python3 -I "$HERE/image.py" eqalpha/keydb sha256:eceb1806730c7850395b8262300182c2e15a6e5dacbf0b72cbab110518caf43f "$TO/src/keydb-server" "$DOWNLOADS"
  inside keydb-server /usr/local/bin/keydb-server
}
kvrocks() {
  python3 -I "$HERE/image.py" apache/kvrocks sha256:d389bf9a7911d243e69b240ee9697cdb83f31ef696a6d1e13fb4aeb6152818df "$TO/src/kvrocks" "$DOWNLOADS"
  inside kvrocks /usr/bin/kvrocks -c /var/lib/kvrocks/kvrocks.conf --dir /data
}
memtier() {
  fetch memtier-2.6.2.deb dbdbd6f1ccb1616cd0c96831a6fdfee8ef9cfc5256cedb02242cbb171a572db1 https://github.com/redis/memtier_benchmark/releases/download/2.6.2/memtier-benchmark_2.6.2.noble_amd64.deb
  dpkg -x "$DOWNLOADS/memtier-2.6.2.deb" "$TO/src/memtier"
  cp "$TO/src/memtier/usr/bin/memtier_benchmark" "$TO/memtier"
}

[ $# = 0 ] && set -- redis valkey redict dragonfly garnet memcached pogocache keydb kvrocks memtier
declare -A job
for n in "$@"; do ("$n") > "$TO/logs/$n" 2>&1 & job[$n]=$!; done
bad=0
for n in "$@"; do wait ${job[$n]} || { echo "$n failed:"; tail -n 5 "$TO/logs/$n"; bad=1; }; done
exit $bad
