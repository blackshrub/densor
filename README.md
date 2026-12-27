# Densor

An in-memory data store that speaks the Redis protocol. It packs your values by itself, runs commands on every core,
and is Apache-2.0.

**Status: early.** The commands below answer today. Densor writes an append-only file and snapshots, and it replicates
with other Densor servers, Valkey and Redis, in both directions. Sentinel can watch it and choose a new primary. The
cluster is missing, and nobody has run it in production. Do not keep anything in it that you cannot load again from
somewhere else.

## Why

**Memory.** Most of what fills a store such as Redis or Valkey is thousands of records that look alike: sessions,
profiles, carts, events, usually as JSON. Densor learns which parts repeat and packs the values with a dictionary that it
builds from your data. There is nothing to train, no setting to find and no change in the application.

**Cores.** All threads work on one shared index. No thread owns a key, so a busy key does not wait for one core, and one
process uses the whole machine.

**Licence.** Apache-2.0, without a contributor agreement. Contributed code stays under that licence, because nobody
holds the right to change it.

## Try it

You need Linux and a current Rust toolchain.

```sh
cargo build --release
./target/release/densor-server --port 6379
```

Then use the client you already have:

```sh
redis-cli set greeting hello
redis-cli hset user:1 name Rina town Bandung
redis-cli zadd scores 42 Rina
```

As long as no password is set, only clients on the same machine are served.

## What answers today

| Works | Missing |
|---|---|
| Strings, bitmaps, hashes (with expiry for single fields), lists, sets, sorted sets, streams with consumer groups, HyperLogLog, geo, `SORT` | The path hash type of Valkey 9.2 |
| `MULTI` with the conditions of Valkey 9.2, blocking commands, publish and subscribe | |
| A limit for memory with the policies of Redis, limits for clients, client side caching | |
| Lua scripts and functions, with slow scripts that can always be stopped | Scripts on many cores at once |
| Users, roles, rights on keys, channels and databases | |
| TLS 1.2 and 1.3 for clients, replicas and `MIGRATE`, login with a certificate, new certificates without a restart | |
| Append-only file and snapshots in the formats of Redis 7 and Valkey, `DUMP`, `RESTORE` and `MIGRATE` | |
| Replicas, also of and for a Valkey or Redis server, `WAIT`, `WAITAOF`, planned `FAILOVER`, failover without an operator by Sentinel | Cluster |
| `INFO`, `CONFIG`, `CLIENT`, `MONITOR`, slow log, latency monitor, `MEMORY` | `HOTKEYS` |

That is 368 of the 425 commands and subcommands of Valkey 9.2.2. Most of the missing ones belong to the cluster, which
comes next.

## Encrypted connections

The settings have the names that Redis and Valkey use:

```sh
./target/release/densor-server --port 0 --tls-port 6379 \
  --tls-cert-file server.crt --tls-key-file server.key --tls-ca-cert-file ca.crt
```

Clients have to show a certificate that `ca.crt` signed, unless `tls-auth-clients` is `no`. With
`tls-auth-clients-user CN` the name in the certificate is the user, and no password is needed. `tls-replication yes`
encrypts the connection to a primary, `tls-cluster yes` the one of `MIGRATE`. With `tls-auto-reload-interval 60` the
server looks every minute whether the files have changed.

Clients that can do it agree on their keys with X25519MLKEM768, so that nobody who records a connection today can read it
with a quantum computer later. TLS 1.0 and 1.1 and ciphers without forward secrecy are not offered.

## Moving from Redis or Valkey

Start Densor as a replica of the server you have, wait for `master_link_status:up` in `INFO replication`, and point the
clients to it. The other way works too, so you can go back:

```sh
redis-cli -p 6380 replicaof 127.0.0.1 6379
redis-cli -p 6380 info replication
redis-cli -p 6380 replicaof no one
```

Replication was tested in both directions with Valkey 9.2.2 and Redis 8.12.2: `DEBUG DIGEST` gives the same number on
both sides, also after the connection was cut again and again. Valkey and Densor also read the `dump.rdb` and the
`appendonlydir` of each other.

## Measured so far

The store without a server around it, on 8 threads of a Xeon Gold 6138 (2.0 GHz) in a virtual machine:

| | |
|---|---|
| 10 million keys of 16 bytes with values of 64 bytes | 96 to 98 bytes of memory for each key |
| Reads, writes | 24 to 27 million, 23 to 25 million a second |
| 120,000 generated JSON profiles, 24.7 MB of text | 26.8 MB when written, 6.5 MB after 2.5 seconds of packing in the background |

Run it yourself:

```sh
cargo run --release -p densor-store --features jemalloc --example speed 10000000 8
RUST_TEST_NOCAPTURE=1 cargo test --release -p densor-store packs_by_itself
```

What happens to answered writes is a test too. `cargo test --release -p densor-server --test server` kills a server that
eight clients write to, moves counters to another server while they are being changed, cuts the connection of a replica
ten times, switches primary and replica, and starts the log, all under load. After each of these every number a client was
told has to be there, and both sides, or the memory and the file, have to hold the same data.

Comparisons with other servers will be published here together with the scripts that produce them, once Densor passes
the test suite of Valkey. That includes the ones where another server is faster.

## How it is built

| Crate | Job |
|---|---|
| `densor-store` | Index, records, packing, large collections, snapshots without a fork |
| `densor-server` | Network, commands, transactions, settings |
| `densor-rdb` | Reads and writes RDB files and `DUMP` payloads of Redis and Valkey |
| `densor-lua` | Lua 5.1 with the libraries scripts expect, in safe Rust |

[docs/DESIGN.md](docs/DESIGN.md) explains the choices, [PRODUCT.md](PRODUCT.md) says what the project is for and what it
leaves out.

## Taking part

Bug reports are most useful as the commands that lead to a wrong answer and the answer Redis or Valkey gives. Report
security problems in private, with "Report a vulnerability" under the Security tab.

## Licence

Apache-2.0, see [LICENSE](LICENSE). [NOTICE](NOTICE) names the works that parts of Densor follow. Redis is a registered
trademark of Redis Ltd. Valkey is a trademark of LF Projects, LLC. Densor belongs to neither of them.
