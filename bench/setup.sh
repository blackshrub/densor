#!/bin/bash
# setup.sh: makes a fresh machine with Ubuntu 24.04 ready to measure, as root. It installs what the servers need to be
# built, a Rust compiler, builds Densor and the load generator from this folder, fetches the other servers
# (get-servers.sh) and the records (data.sh), and sets the processors to full speed. all.sh then runs everything.
#
# On a machine with other work it changes more than you may want: read it first.
set -e
HERE=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
export DEBIAN_FRONTEND=noninteractive LC_ALL=C.UTF-8
apt-get -q update > /dev/null
apt-get -qy install build-essential autoconf automake libtool pkg-config cmake clang git curl xz-utils zstd python3 openssl libssl-dev \
  libevent-dev libicu74 libaio1t64 liburing2 iproute2 iptables bsdextrautils numactl default-jre-headless > /dev/null
export PATH=$HOME/.cargo/bin:$PATH
command -v cargo > /dev/null || curl -fsSL https://sh.rustup.rs | sh -s -- -yq --profile minimal > /dev/null 2>&1
"$HERE/get-servers.sh" "$HERE/servers" &
servers=$!
"$HERE/data.sh" "${RECORDS:-$HERE/records}" > /dev/null &
records=$!
(cd "$HERE/.." && cargo build --release -q -p densor-server -p densor-bench)
ln -sf "$HERE/../target/release/densor-server" "$HERE/../target/release/densor-bench" "$HERE/servers/"
wait $servers
wait $records
# Full speed from the first request on, and room for many connections.
for g in /sys/devices/system/cpu/cpu*/cpufreq/scaling_governor; do [ -w "$g" ] && echo performance > "$g"; done
sysctl -q -w vm.overcommit_memory=1 fs.nr_open=2000000 kernel.numa_balancing=0 || true
echo "ready: bench/all.sh FOLDER"
