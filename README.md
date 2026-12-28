<a href="https://densor.io">
<picture>
  <source media="(max-width: 600px)" srcset="docs/pictures/pieces-phone.svg">
  <img width="100%" src="docs/pictures/pieces.svg" alt="Put your cluster back into one server. Memory for 500 million JSON events: Redis 272 GiB in 12 processes, Valkey 271 GiB in 12 processes, Dragonfly 244 GiB in 8 pieces, Densor 63 GiB in one process. That gives 210 GiB back.">
</picture>
</a>

# Densor

**An in-memory data store for the applications you already run on Redis or Valkey.**

Your clients, commands and files stay as they are. Your data stays in one piece: every core works on all of it, and
records that look alike share what they have in common. One process then holds what takes a cluster elsewhere.

[densor.io](https://densor.io) · [Switching](#switching-costs-one-address) · [Start it](#start-it) · [Scoreboard](docs/SCOREBOARD.md) ·
[How it works](docs/DESIGN.md) · [Roadmap](docs/ROADMAP.md) · [What is missing](#what-is-missing)

> **On the way to 1.0.** Densor passes 3,310 of 3,378 tests from the suite of Valkey 7.2. In a [group of three](docs/GROUP.md)
> an `OK` means that a second server has your write. The number 1.0 comes when the rest of the [roadmap](docs/ROADMAP.md)
> works. Until then, start it as a replica beside the server you have and compare. Nothing changes for your application
> until you point it there.

## Switching costs one address

Your client library, your commands, your settings file and your data stay. Start Densor beside the server you have. It copies
everything while that server runs, and follows every change:

```sh
densor-server valkey.conf --port 6380 --replicaof 10.0.0.5 6379
```

Look at it as long as you like, nothing depends on it yet. Then one command to your old server moves the writes:

```sh
valkey-cli -h 10.0.0.5 failover to 10.0.0.6 6380 timeout 5000
```

The old server holds them for a moment, hands over what is missing and becomes the replica. If Densor does not catch up within
five seconds, everything stays as it was. Now change the address in your application. A write that still goes to the old one
gets an error, so none is lost unseen. The same command brings you back whenever you want, because the old server follows
Densor and stays complete:

```sh
valkey-cli -h 10.0.0.6 -p 6380 failover to 10.0.0.5 6379 timeout 5000
```

We did this with the real servers while eight clients wrote without a pause:

| You run | Answered writes, there and back | Lost | Keys that differ |
|---|---|---|---|
| Redis 6.2, 7.0, 7.4 and 8.12 | 229,672 | 0 | 0 |
| Valkey 8.1 and 9.2 | 92,991 | 0 | 0 |
| Redict 7.3 | 54,736 | 0 | 0 |
| KeyDB 6.3 | 42,922 | 0 | 0 |

[`bench/switch.py`](bench/switch.py) repeats it with the server you have.

Not sure whether your applications fit? This reads from your server for some seconds and changes nothing there. It tells you
which of the commands you really use are missing here, which data cannot move, and how much memory yours would need:

```sh
densor-server --check 10.0.0.5:6379
```

| You run | To Densor | Back again |
|---|---|---|
| Redis 6.2 to 8.12, Valkey 8.1 and 9.2, Redict 7.3, KeyDB 6.3 | **while it runs, one command** | **the same command** |
| Redis 5.0 and 6.0 | while it runs, four commands | the same four |
| Dragonfly 2.2 | **while it runs: the address first, the data follows** | while it runs |
| Memcached 1.5 and 1.6, one server or a pool | **while it runs: the address first, the data follows** | with its own tool |
| ElastiCache, Redis Cloud | with an exported `.rdb` file | with a file |
| A cluster, Garnet, Kvrocks | next: the address first, the data follows | next |
| Hazelcast, Ignite, Aerospike, ScyllaDB | planned, and the application changes | |

[SWITCHING.md](docs/SWITCHING.md) has the steps for each of them, and what does not come over. Densor is new, so keep the way
back open until you trust it: your old server can follow Densor.

**From Memcached** you move without a cold cache. Densor speaks its protocols, takes the place of a whole pool, and fetches a
key from the old servers when somebody asks for it before it is here:

```sh
densor-server --memcached-port 11211 --protected-mode no --maxmemory 16gb --maxmemory-policy allkeys-lru \
  --takeover memcached://10.0.0.5:11211,10.0.0.8:11211
```

Seven client libraries, from pymemcache to Dalli, got the same answers from Memcached 1.6.47 and from Densor.

The Sentinels you have can watch Densor too. A [group of three](#an-ok-that-outlives-the-server) needs none.

<picture>
  <source media="(max-width: 600px) and (prefers-color-scheme: dark)" srcset="docs/pictures/tests-phone-dark.svg">
  <source media="(max-width: 600px)" srcset="docs/pictures/tests-phone-light.svg">
  <source media="(prefers-color-scheme: dark)" srcset="docs/pictures/tests-dark.svg">
  <img width="100%" src="docs/pictures/tests-light.svg" alt="One square for each test from the suite of Valkey 7.2: 3,310 pass, 68 fail.">
</picture>

[COMPATIBILITY.md](docs/COMPATIBILITY.md) names the tests that fail, the commands that are missing and everything that
Densor does differently.

## Why you have a cluster

In Redis, Valkey and Dragonfly a key belongs to one thread, and a thread is one core. More load means more pieces. From
then on your team looks after slots, resharding, `CROSSSLOT` errors, and the one key that everybody wants, which no
additional server makes faster.

<picture>
  <source media="(max-width: 600px) and (prefers-color-scheme: dark)" srcset="docs/pictures/one-key-phone-dark.svg">
  <source media="(max-width: 600px)" srcset="docs/pictures/one-key-phone-light.svg">
  <source media="(prefers-color-scheme: dark)" srcset="docs/pictures/one-key-dark.svg">
  <img width="100%" src="docs/pictures/one-key-light.svg" alt="Elsewhere a key belongs to one thread, and all clients that want it queue there. In Densor every thread works on every key. When all clients read the same key, Densor answers 18.7 million requests a second on 8 cores, Redis 2.9 million, Valkey 2.2 million, Dragonfly 1.6 million.">
</picture>

They say themselves that this stays:

- Redis: "But for the foreseeable future, we will not abandon the basic principle of a shared-nothing, multi-process
  architecture that Redis provides." ([2022](https://redis.io/blog/redis-architecture-13-years-later/))
- Valkey, about running commands on several threads: "we think it will involve a lot of complexity and some coupling
  which is not ideal for maintainability. [...] We're not sure if we will commit to this or not."
  ([a contributor, May 2026](https://github.com/valkey-io/valkey/issues/2022#issuecomment-4546668314))
- Dragonfly: "Each database shard is owned and accessed by a single thread."
  ([documentation](https://github.com/dragonflydb/dragonfly/blob/main/docs/df-share-nothing.md))

Densor has one index for all threads. A read takes no lock, a write locks a small part of the index, and `MGET`, `MULTI`
and scripts may use any keys together, because there are no slots between them.

Garnet, Memcached and Pogocache also let every thread work on every key. They come closest to Densor in the
[speed test](#speed).

### One long request keeps nobody waiting

When a thread owns the keys, everybody who needs that thread waits until a long command is done. In Densor the client that
sent it waits, and the others go on. This is the longest wait among 50,000 requests a second from other clients, in
milliseconds:

| While one client sends | Densor | Redis | Valkey | Dragonfly |
|---|--:|--:|--:|--:|
| `KEYS *` over 5 million keys | 0.3 | 363 | 311 | 0.2 |
| a Lua script that counts to 100 million | 0.3 | 1,024 | 1,020 | 739 |
| `ZUNIONSTORE` of two sets with 500,000 members each | 4 | 263 | 326 | 364 |
| `SMEMBERS` with 1 million names | 7 | 86 | 127 | 60 |
| `DEL` of a sorted set with 2 million members | 0.1 | 4 | 0.3 | 55 |
| nothing, for comparison | 0.2 | 1.2 | 0.2 | 0.2 |

## Most of your memory says the same thing

Sessions, profiles, carts, events: thousands of records with the same field names and often the same values. Most stores
keep each of them in full. Densor looks at your data while it runs, learns what repeats, and keeps that part once. You
have nothing to train, to set or to change in the application.

<picture>
  <source media="(max-width: 600px) and (prefers-color-scheme: dark)" srcset="docs/pictures/memory-phone-dark.svg">
  <source media="(max-width: 600px)" srcset="docs/pictures/memory-phone-light.svg">
  <source media="(prefers-color-scheme: dark)" srcset="docs/pictures/memory-dark.svg">
  <img width="100%" src="docs/pictures/memory-light.svg" alt="Memory for one record, compared with Redis 8.12: JSON events in a list 108 instead of 499 bytes, 78% less. JSON events 134 instead of 585, 77% less. Hashes with 8 fields 98 instead of 246, 60% less. Short JSON records 147 instead of 237, 38% less. Names in a set 43 instead of 60, 29% less. Random bytes 104 instead of 137, 24% less. Members of a sorted set 33 instead of 41, 19% less.">
</picture>

The JSON events are real: what happened on GitHub in four hours, from [GH Archive](https://www.gharchive.org). At the
[price of ElastiCache](https://aws.amazon.com/elasticache/pricing/) for Valkey, $9.79 for one GiB and month
(cache.r7g.large, on demand, us-east-1), 500 million of them cost about $2,040 a month less. Each replica saves the same
amount again.

Only Kvrocks needs less in one of these cases, for random bytes: it keeps its data on disk.

**A cache keeps more of your data.** Every server got a limit of 2 GB and 20 million JSON events. Densor still had 19.6
million of them at the end, Pogocache 9.8, Garnet 4.2, Valkey 3.8 and Redis 3.7. So 98 of 100 requests found their record
in Densor, and 19 of 100 in Redis and Valkey.

## An `OK` that outlives the server

Most stores answer first and copy afterwards. When the server dies in between, a write you were told about is gone.
[Valkey's own guide](https://valkey.io/topics/cluster-tutorial) says it: "it is possible that Valkey Cluster will lose writes
that were acknowledged by the system to the client."

Give three Densor servers one setting, and `OK` waits until two of them have the change:

```sh
densor-server --group "10.0.0.1:6379 10.0.0.2:6379 10.0.0.3:6379"
```

- They watch each other. When the leader dies, stands still or loses its network for a second, another one leads, with
  everything that was answered. No Sentinel and no etcd runs beside them.
- Your client finds the leader with the support for Sentinel or for clusters that it already has.
- `MULTI` and scripts count as a whole, whatever keys they use. The group has one stream of changes, where a cluster has
  one for each shard.
- A leader that was replaced and does not know it gives no old answers.

`bench/faults.sh` is the test: it kills the servers, stops them and cuts their network while clients write, then looks for
every answered change. It does the same to Valkey and Redis with their Sentinels. [GROUP.md](docs/GROUP.md) says what a group
promises, what it costs, and how a running Valkey becomes one.

## What others charge for is free here

There is one edition. It has no licence key and no limit on cores, memory, servers or data centres. Whatever other makers
keep for their paid editions belongs in it, and [the roadmap](docs/ROADMAP.md) says for each part how it will be better
than the original.

| | Others keep it for a paid edition or service | Densor |
|---|---|---|
| All cores, all memory | [Dragonfly][d] above 100 vCPU, [Redis Software][rk] by shard, [Aerospike][al] above 8 servers | **works** |
| Encryption, login with a certificate | [Aerospike][a], [Hazelcast][h] | **works** |
| Users, roles and rights | [Aerospike][a], [Hazelcast][h] | **works** |
| A copy in another data centre | [Aerospike][a], [Hazelcast][h], [GridGain][g], [AWS][wg] | **works** |
| A confirmed write survives the loss of a server | [Aerospike][a], [Hazelcast][h], [AWS][wm] | **works** |
| Several data centres that all accept writes | [Redis][ro], [Aerospike][ax], [Hazelcast][h], [AWS][wr] | planned |
| Backups to object storage, return to any moment | [Redis][rb], [Hazelcast][h], [GridGain][g] | planned |
| Encrypted files | [Aerospike][a] | planned |
| [Audit record](docs/AUDIT.md) that nobody can change unseen | [Redis][ra], [Aerospike][aa], [Hazelcast][h] | **works** |
| Users from the company directory, single sign-on | [Redis][rc], [Aerospike][a], [Hazelcast][h] | planned |
| More data than memory | [Redis][rc], [AWS][wt] | planned |
| Kubernetes operator, metrics, console | [Redis][rm], [Aerospike][a], [Hazelcast][h], [GridGain][g] | [metrics](docs/MONITORING.md) **work**, the rest is planned |

Read on their pages on 27 December 2026. Some of it is free elsewhere too, and the roadmap says where.

## Built to last

A data store stays for ten or twenty years.

- **Quantum computers.** Connections agree on their keys with X25519 and ML-KEM together, so what somebody records today
  is meant to stay closed later. Certificates can be signed with ML-DSA (FIPS 204), for servers, clients and replicas,
  and clients that do not know it yet get a second certificate. Checked with OpenSSL 3.5.9.
- **New algorithms.** Certificates, ciphers and key exchange change while the server runs.
- **More cores.** Up to 1,024 threads work on the same data, and a new machine needs no new division of the keys.
- **Your way out.** The files keep the formats of Redis, and a Redis or Valkey server can take everything over while
  Densor runs.
- **The licence.** Apache-2.0 without a contributor agreement. Nobody holds the right to close the code later, and that
  includes us.

[What comes next](docs/ROADMAP.md#built-to-last) for encrypted files, ARM64 and signed releases is in the roadmap.

## Speed

<picture>
  <source media="(max-width: 600px) and (prefers-color-scheme: dark)" srcset="docs/pictures/speed-phone-dark.svg">
  <source media="(max-width: 600px)" srcset="docs/pictures/speed-phone-light.svg">
  <source media="(prefers-color-scheme: dark)" srcset="docs/pictures/speed-dark.svg">
  <img width="100%" src="docs/pictures/speed-light.svg" alt="Requests per second on 8 cores, Densor and nine other servers, with 16 requests at once on each connection: reads and writes 14.9 million, next Pogocache with 10.3. Only writes 13.8 million, next Pogocache with 9.2. Some keys more often 15.9 million, next Pogocache with 11.6. All read one key 18.7 million, next Garnet with 8.4. All change one key 4.0 million, next Garnet with 3.5. JSON values 9.8 million, next Pogocache with 8.5. One request at a time 1.63 million, Pogocache 1.66. JSON values one at a time 1.37 million, Pogocache 1.59.">
</picture>

We measured 62 things against Redis, Valkey, Dragonfly, KeyDB, Garnet, Redict, Kvrocks, Memcached and Pogocache. Densor is
ahead in 35, level in 14 and behind in 13, and [the scoreboard](docs/SCOREBOARD.md) shows every one of them with all
numbers. Some of what stands there:

- **It grows with the machine.** With 16 requests at once, one thread answers 1.39 million requests a second and 24 threads
  26.8 million. Redis reaches its most with 8 threads: 2.5 million.
- **It stays even.** At a million requests a second, 99 of 100 take less than 0.030 ms and 999 of 1,000 less than 0.039 ms.
  Pogocache is level with that. Redis needs 0.22 and 0.65 ms.
- **A disk costs little.** When every write must be on the disk before its answer, Densor takes 4.2 million writes a second,
  Redis 0.8 million.
- **It is back soon.** 10 million keys are on the disk in 1.1 seconds (Redis 12.5) and answer 1.2 seconds after a start
  (Redis 4.7).

Densor is behind Pogocache in a few tests with one request at a time, in one of them with 16, and in the memory of a
connection that does nothing. Others keep their clients waiting for a shorter time than Densor during `SMEMBERS`, `KEYS` and
`BGSAVE`. Garnet and Memcached accept more new encrypted connections a second.

The machine was rented for the purpose and did nothing else: Xeon Gold 6336Y, 8 cores for the server, the load on other
cores of the same machine. [The raw data](bench/results/2026-12-27-2) is here, and `bench/setup.sh` followed by
`bench/all.sh` repeats all of it on a machine of yours.

## What is missing

**Nobody from outside has looked at it yet.** The code has had no audit, and nobody we know of runs Densor in production.

- A cluster over several machines that divide the data. Every server has all of it. Clients in cluster mode find all slots in
  one server (`cluster-enabled yes`).
- 21 of the 425 commands of Valkey 9.2.2, twelve of them for its path hash type.
- Modules, search, vectors, time series, commands for JSON documents.
- Scripts on several cores at once.
- Packages, container images, and a test on ARM64.

## Start it

You need Linux on x86-64, a current [Rust toolchain](https://rustup.rs), a C compiler and CMake.

```sh
cargo install --locked --git https://github.com/blackshrub/densor densor-server
densor-server --port 6379
```

Then use the client you have:

```sh
redis-cli set greeting hello
redis-cli hset user:1 name Rina town Bandung
redis-cli zadd scores 42 Rina
```

As long as no password is set, only clients on the same machine are served.

<details>
<summary><b>Encrypted connections</b></summary>

The settings have the names that Redis and Valkey use:

```sh
densor-server --port 0 --tls-port 6379 \
  --tls-cert-file server.crt --tls-key-file server.key --tls-ca-cert-file ca.crt
```

- Clients have to show a certificate that `ca.crt` signed, unless `tls-auth-clients` is `no`. With
  `tls-auth-clients-user CN` the name in the certificate is the user, and no password is needed.
- `tls-replication yes` encrypts the connection to a primary, `tls-cluster yes` the one of `MIGRATE`.
- With `tls-auto-reload-interval 60` the server looks every minute whether the files have changed.
- `tls-cert-file` takes ML-DSA certificates. `tls-alt-cert-file` and `tls-alt-key-file` hold the one for older clients.
- `tls-protocols TLSv1.3` and `tls-groups X25519MLKEM768:SecP384r1MLKEM1024:MLKEM1024` let only connections in that
  use post-quantum keys.
- TLS 1.0 and 1.1 and ciphers without forward secrecy are not offered.

</details>

## How it is built

| Crate | Job |
|---|---|
| `densor-store` | Index, records, packing, large collections, snapshots without a second process |
| `densor-server` | Network, commands, transactions, replication, settings |
| `densor-rdb` | Reads and writes the files and `DUMP` payloads of Redis and Valkey |
| `densor-crc64` | The checksum of those files |
| `densor-lua` | Lua 5.1 with the libraries that scripts expect |

All of it is Rust. The parsers for foreign files and the script engine forbid `unsafe` code. The index, the
network and the checksum use it in about 240 places, each marked, and nobody from outside has audited them yet. For
comparison: 12 of the [17 advisories](https://github.com/valkey-io/valkey/security/advisories) that Valkey published in 2026 are about memory,
such as a pointer that is used after it was freed.

What happens to answered writes is a test too. `cargo test --release -p densor-server --test server` kills a server that
eight clients write to, cuts the connection of a replica ten times, switches primary and replica, and starts the log, all
under load. After each of these, every number a client was told has to be there.

[docs/DESIGN.md](docs/DESIGN.md) explains the choices, [PRODUCT.md](PRODUCT.md) what the project is for.

## Taking part

Bug reports are most useful as the commands that lead to a wrong answer and the answer that Redis or Valkey gives. If a
rival could be set up better in our comparison, tell us how. Report security problems in private, with "Report a
vulnerability" under the Security tab.

## Licence

Apache-2.0, see [LICENSE](LICENSE). [NOTICE](NOTICE) names the works that parts of Densor follow. Redis is a registered
trademark of Redis Ltd. Valkey is a trademark of LF Projects, LLC. The other names belong to their owners. They stand here
only to say what was compared, and Densor belongs to none of them.

[a]: https://aerospike.com/products/features-and-editions/
[aa]: https://aerospike.com/docs/database/manage/security/audit-trail/
[al]: https://aerospike.com/docs/database/reference/limitations/
[ax]: https://aerospike.com/docs/database/learn/architecture/xdr/
[d]: https://www.dragonflydb.io/blog/introducing-dragonfly-enterprise
[g]: https://www.gridgain.com/products/gridgain-platform
[h]: https://docs.hazelcast.com/hazelcast/latest/getting-started/editions
[ra]: https://redis.io/docs/latest/operate/rs/security/audit-events/
[rb]: https://redis.io/docs/latest/operate/rs/databases/import-export/schedule-backups/
[rc]: https://redis.io/compare/open-source/
[rk]: https://redis.io/docs/latest/operate/rs/clusters/configure/license-keys/
[rm]: https://redis.io/docs/latest/operate/rs/monitoring/metrics_stream_engine/
[ro]: https://redis.io/docs/latest/operate/
[wg]: https://docs.aws.amazon.com/AmazonElastiCache/latest/dg/Redis-Global-Datastore.html
[wm]: https://docs.aws.amazon.com/memorydb/latest/devguide/what-is-memorydb.html
[wr]: https://docs.aws.amazon.com/memorydb/latest/devguide/multi-region.html
[wt]: https://docs.aws.amazon.com/AmazonElastiCache/latest/dg/data-tiering.html
