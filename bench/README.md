# densor-bench

A load generator and a trace player for servers that speak the protocol of Redis or the text protocol of Memcached.
It has no dependency besides `libc`, and it works the same way for every server, so that the numbers can be compared.

    cargo build --release -p densor-bench
    target/release/densor-bench fill --port 6379 --keys 1000000 --size 100
    target/release/densor-bench load --port 6379 --threads 16 --conns 16 --pipe 16 --write 10 --secs 5

`densor-bench` without arguments prints all options.

## What it does and does not do

- Values from `--size` are fresh random bytes for each write. No server can make them smaller, so a server that packs
  values has no advantage from them. `--lines FILE` takes values from a file, for data as it is in practice.
- With `--rate N` the time of a request counts from the moment it was due, not from when it was sent. A server that
  stops for a second then shows a second, also for the requests that had to wait behind the first one.
- The longest time (`max`) also counts requests that never got a reply before the end.
- `misses` and `errors` belong to the result. A run with errors measured something else than it was meant to.
- `replay` plays the requests of a real cache (the form `oracleGeneral` of
  [cache_dataset](https://github.com/cacheMon/cache_dataset)): a key is read, and written when it is not there. The
  share of misses says how good a server is at keeping what is needed, with the memory it was given.

## Everything on a fresh machine

Two commands repeat all measurements, as root on a machine with Ubuntu 24.04 that does nothing else:

    git clone https://github.com/blackshrub/densor && cd densor
    bench/setup.sh
    bench/all.sh /root/results

- `setup.sh` takes about ten minutes. It builds Densor from this folder and fetches the official releases of the other
  servers, at the versions written in `get-servers.sh`, each with its checksum. What has no package for Ubuntu is taken
  from the official image and runs without a container. It also sets the processors to full speed.
- `all.sh` takes about three hours. Its first lines list the parts, and `bench/all.sh FOLDER race memory` runs only
  those two. For each part it leaves the raw data (`.tsv`) and a table (`.txt`).
- The server gets one thread of each of the first cores, its load the other cores of the same processor. For the part
  `grow` the load comes from the other processor.
- Both run on one machine, so no network card is part of any result.

## How to compare servers

- Give the server and the load cores of their own (`taskset`), on the same processor, and leave no other work there.
- Run the servers in turns, several times, and compare medians. A server that is measured only once was measured by
  luck.
- Look at the processor time as well. A server may be faster only because it uses more cores.
- The load must not be the limit: compare with one more thread for the load. The number should not change.

## The race

`race.sh` starts servers in turns, on the same cores and with the same number of threads, and gives each the same load.
`table.py` prints the medians of what it wrote.

    mkdir bench/servers && ln -s /usr/bin/valkey-server /path/to/densor-server bench/servers/
    SERVER_CORES=0-7 LOAD_CORES=8-23 bench/race.sh 5 "densor valkey" race.tsv
    bench/table.py race.tsv

- `servers.sh` knows how to start Densor, Redis, Valkey, Redict, KeyDB, Dragonfly, Garnet, Memcached, Pogocache and Kvrocks,
  and holds the settings that each of them gets. Please open an issue when one of them could be set up better.
- Everything runs in a network of its own (`unshare -n`), over the loopback device of the machine.
- Three of the tests use [memtier_benchmark](https://github.com/RedisLabs/memtier_benchmark), so that not all of the
  numbers come from a load generator of ours: `TESTS="m1 m16 shake"`.
- Encrypted: `bench/certs.sh FOLDER` makes certificates, `TLS=FOLDER bench/race.sh ...` uses them.
- With a log of all changes on disk: `PERSIST=always` writes it before each reply, `PERSIST=everysec` once a second.
- In the table `cores` is what the server used of the processor, `us each` the processor time for one request, `load` how many
  cores the load used. When `load` comes close to the cores that it had, the load was the limit and not the server.

## Memory

`memory.sh` fills the servers one after the other with the same records and waits until their memory no longer changes.
The records are real: `data.sh` fetches four hours of [GH Archive](https://www.gharchive.org), what happened on GitHub.

    bench/data.sh /path/to/data
    bench/memory.sh "densor valkey" /path/to/data memory.tsv
    bench/memory.py memory.tsv

The table shows the memory of the process (RSS) for each record, what the server counts itself, and the bytes that were
stored. Data that nobody can make smaller belongs to the test as well: the case `small` has random values.

## Does a server come over without a loss?

`switch.py` starts the server you name, fills it with all types of data, lets Densor follow it, and moves the writes to
Densor and back while eight clients write. Every client appends its own numbers to a list of its own, so a write that is lost,
done twice or out of order shows. Then it compares every key of both.

    bench/switch.py "valkey-server" "target/release/densor-server"
    bench/switch.py "redis-server" "target/release/densor-server" "valkey-server"    # and on to a third one
    bench/switch.py --cluster "valkey-server" "target/release/densor-server"         # a cluster of three, there and back
    bench/switch.py --mirror "keydb-server" "target/release/densor-server"           # one that gets every change of Densor
    bench/switch.py --takeover 127.0.0.1:6666 "target/release/densor-server"         # one that nobody can follow: Kvrocks, Garnet

`switch_group.py` lets a group of three Densor servers keep another server up to date. Its leader is killed four times, stopped
once and changed by command once while clients write. Then every key is compared, and the data goes back.

    bench/switch_group.py "redis-server" "target/release/densor-server"

`switch-memcached.py` does it with a pool of Memcached servers: Densor takes their place, fetches a key when somebody asks
for it and brings all others in the background. Every answer is compared with what the old servers had, and so is every key at
the end, with its flags and its end.

    bench/switch-memcached.py "memcached -u nobody" "target/release/densor-server" --servers 2 --keys 500000

`memcached.py` sends the same random requests to Memcached and to Densor and stops at the first answer that is not the same. It
speaks the text, the meta and the binary protocol, also with damaged requests.

    bench/memcached.py "memcached -u nobody" "target/release/densor-server" --seconds 60 --seed 1

## Other questions

| Script | Question |
|---|---|
| `kill.sh` | How many changes that a client has an answer for are gone after `kill -9`? |
| `group.sh` | Three servers: how many writes a second does a second server confirm before the answer, and how long does one take? |
| `faults.sh`, `days.sh` | Three servers on a bad day: one is killed, stands still or loses its network while clients write. How many answered changes are gone, how many answers are older than one before, and how long does nobody answer? `--timeline FILE` writes it down for each tenth of a second. |
| `keep.sh` | With the same limit for memory, how many of 20 million records are still there, and how many requests find one? |
| `pause.sh` | How long do others wait while one client sends `KEYS`, deletes two million members or runs a long script? |
| `restart.sh` | How long does a copy of everything on disk take, and how long until the server answers again after a restart? |
| `big.sh` | 500 million JSON records in one server: what do they need, and how long until it answers after a restart? |

Results are in [results](results), with the raw data of each run.
