# densor-bench

A load generator and a trace player for servers that speak the protocol of Redis or the text protocol of memcached.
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
- `misses` and `errors` belong to the result. A run with errors measured something else than it was meant to.
- `replay` plays the requests of a real cache (the form `oracleGeneral` of
  [cache_dataset](https://github.com/cacheMon/cache_dataset)): a key is read, and written when it is not there. The
  share of misses says how good a server is at keeping what is needed, with the memory it was given.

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

- `servers.sh` knows how to start Densor, Redis, Valkey, Redict, KeyDB, Dragonfly, Garnet, memcached, Pogocache and Kvrocks,
  and holds the settings that each of them gets. Please open an issue when one of them could be set up better.
- Everything runs in a network of its own (`unshare -n`), over the loopback device of the machine.
- Three of the tests use [memtier_benchmark](https://github.com/RedisLabs/memtier_benchmark), so that not all of the
  numbers come from a load generator of ours: `TESTS="m1 m16 shake"`.
- Encrypted: `bench/certs.sh FOLDER` makes certificates, `TLS=FOLDER bench/race.sh ...` uses them.

## Memory

`memory.sh` fills the servers one after the other with the same records and waits until their memory no longer changes.
The records are real: `data.sh` fetches four hours of [GH Archive](https://www.gharchive.org), what happened on GitHub.

    bench/data.sh /path/to/data
    bench/memory.sh "densor valkey" /path/to/data memory.tsv
    bench/memory.py memory.tsv

The table shows the memory of the process (RSS) for each record, what the server counts itself, and the bytes that were
stored. Data that nobody can make smaller belongs to the test as well: the case `small` has random values.

Results are in [results](results), with the raw data of each run.
