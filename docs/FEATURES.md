# Features

Every name with one picture and one number. The numbers come from a machine that was rented for this
([27 December](../bench/results/2026-12-27-2), [28 December](../bench/results/2026-12-28)), with 8 cores for the server.
[The scoreboard](SCOREBOARD.md) has all of them, also those that others win.

## Shardless

All cores work on all keys. No slots, no hash tags, no `CROSSSLOT`: transactions and scripts may use any keys together.
One server takes up to 1,024 threads.

| 16 requests at once, 8 cores | Requests a second |
|---|--:|
| **Densor**, one process | **14.0M** |
| Redis 8.12, a cluster of 8 | 5.8M |
| Valkey 9.2, a cluster of 8 | 5.7M |

<details>
<summary>What the others say about it</summary>

- Redis: "But for the foreseeable future, we will not abandon the basic principle of a shared-nothing, multi-process
  architecture that Redis provides." ([2022](https://redis.io/blog/redis-architecture-13-years-later/))
- Valkey, about running commands on several threads: "we think it will involve a lot of complexity and some coupling
  which is not ideal for maintainability. [...] We're not sure if we will commit to this or not."
  ([a contributor, May 2026](https://github.com/valkey-io/valkey/issues/2022#issuecomment-4546668314))
- Dragonfly: "Each database shard is owned and accessed by a single thread."
  ([documentation](https://github.com/dragonflydb/dragonfly/blob/main/docs/df-share-nothing.md))

Garnet, Memcached and Pogocache let every thread work on every key, too. They come closest to Densor in speed.

</details>

## Learned Compression

Densor learns from your own records what they have in common and keeps that once. Commands and answers stay the same, and
there is nothing to set.

<picture>
  <source media="(max-width: 600px) and (prefers-color-scheme: dark)" srcset="pictures/memory-phone-dark.svg">
  <source media="(max-width: 600px)" srcset="pictures/memory-phone-light.svg">
  <source media="(prefers-color-scheme: dark)" srcset="pictures/memory-dark.svg">
  <img width="100%" src="pictures/memory-light.svg" alt="Memory for one record, compared with Redis 8.12: JSON events in a list 108 instead of 499 bytes, 78% less. JSON events 134 instead of 585, 77% less. Hashes with 8 fields 98 instead of 246, 60% less. Short JSON records 147 instead of 237, 38% less. Names in a set 43 instead of 60, 29% less. Random bytes 104 instead of 137, 24% less. Members of a sorted set 33 instead of 41, 19% less.">
</picture>

| 100 million JSON events | Memory |
|---|--:|
| **Densor** | **11.3 GB** |
| Dragonfly 2.2 | 50.2 GB |
| Valkey 9.2 | 57.6 GB |

A cache keeps more: with a limit of 2 GB, Densor still had 19.6 of 20 million events, and Redis 3.7 million. The events are
real, from [GH Archive](https://www.gharchive.org). Only Kvrocks needs less in one case, for random bytes. It keeps its data
on disk.

## Hot-Key Proof

One key that everybody wants is answered by all cores. Nobody has to find it, split it or copy it.

<picture>
  <source media="(max-width: 600px) and (prefers-color-scheme: dark)" srcset="pictures/one-key-phone-dark.svg">
  <source media="(max-width: 600px)" srcset="pictures/one-key-phone-light.svg">
  <source media="(prefers-color-scheme: dark)" srcset="pictures/one-key-dark.svg">
  <img width="100%" src="pictures/one-key-light.svg" alt="Elsewhere a key belongs to one thread, and all clients that want it queue there. In Densor every thread works on every key. When all clients read the same key, Densor answers 18.7 million requests a second on 8 cores, Redis 2.9 million, Valkey 2.2 million, Dragonfly 1.6 million.">
</picture>

## Stall-Free

A slow command keeps one core busy. The others go on answering. Scripts and transactions stay atomic. This is the longest wait among 50,000 requests a second
from other clients, in milliseconds:

| While one client sends | Densor | Redis | Valkey | Dragonfly |
|---|--:|--:|--:|--:|
| `KEYS *` over 5 million keys | 0.3 | 363 | 311 | 0.2 |
| a Lua script that counts to 100 million | 0.3 | 1,024 | 1,020 | 739 |
| `ZUNIONSTORE` of two sets with 500,000 members each | 4 | 263 | 326 | 364 |
| `SMEMBERS` with 1 million names | 7 | 86 | 127 | 60 |

## Zero-Loss Failover

Three servers form a group. `OK` goes out when two of them have the write, so it is still there when one dies. No Sentinel
and no etcd runs beside them.

```sh
densor-server --group "10.0.0.1:6379 10.0.0.2:6379 10.0.0.3:6379"
```

Five bad minutes, in which one of three servers was killed, stopped or cut off about eleven times a minute:

| | Acknowledged writes lost | Longest outage |
|---|--:|--:|
| **Densor**, a group of three | **0** | **1.5 s** |
| Redis 8.12, default settings, with Sentinels | 19% | 3.2 s |
| Valkey 9.2, default settings, with Sentinels | 8.6% | 3.8 s |
| Redis with `min-replicas-to-write 1` | 2.2% | 21 s |
| Redis with that and `WAIT 1` after each write | 0 | 16 s |

[GROUP.md](GROUP.md) is the guide.

## Reversible Migration

One command moves you over while everything runs. The same one moves you back, because the old server follows Densor.

| Tried with | Acknowledged writes, there and back | Lost |
|---|--:|--:|
| Redis 6.2, 7.0, 7.4 and 8.12 | 229,672 | 0 |
| Valkey 8.1 and 9.2 | 92,991 | 0 |
| Redict 7.3 | 54,736 | 0 |
| KeyDB 6.3 | 42,922 | 0 |

[SWITCHING.md](SWITCHING.md) has the steps for each product, and what stays behind.

## Change Stream

Every change is an entry that clients read with `XREAD` or a consumer group. Who was away goes on where it stopped, also after
a restart or at the server that took over.

| A client was away for a minute | What it gets |
|---|---|
| **Densor** | **every change since then, in order, with the values** |
| Keyspace notifications of Redis and Valkey | "all the events delivered during the time the client was disconnected are lost" ([Redis](https://redis.io/docs/latest/develop/pubsub/keyspace-notifications/), [Valkey](https://valkey.io/topics/notifications/)) |

Aerospike, Hazelcast and ScyllaDB can tell of changes as well. [CHANGES.md](CHANGES.md) is the guide.

## Quantum-Safe TLS

Keys are agreed with X25519 and ML-KEM together, so what somebody records today is meant to stay closed later. Certificates
can be signed with ML-DSA, and a client that does not know it yet gets a second one. Both change while the server runs.
[ENCRYPTION.md](ENCRYPTION.md) has the settings.

## Forkless Snapshots

`SAVE` puts 10 million keys on disk in 1.1 s, Redis needs 12.5 s. It needs no second process
for that. After a start the keys answer in 1.2 s, in Redis after 4.7 s.

## Also inside

| | |
|---|---|
| **Instant Start** | After a restart clients are served while the saved file still loads. [A key that is not there yet comes first](DESIGN.md#a-start-with-a-saved-file-frames) |
| **Warm Takeover** | Densor takes the place of a whole cluster, of Dragonfly, Kvrocks, Garnet or a Memcached pool and [fetches a key when somebody asks for it](SWITCHING.md). No cold cache on moving day |
| **Mirror Back** | After a move the old servers get every change, so [the way back is one command](SWITCHING.md#mirror-back), for a whole cluster too |
| **Preflight Check** | `densor-server --check HOST:PORT` reads from your server and says [which commands and data would not work here](SWITCHING.md) |
| **Memory Guard** | A full machine or container kills no server. Values get packed first, then writes are refused or old keys go ([how](DESIGN.md#when-the-machine-runs-out-of-memory-machine)) |
| **Argon2id** | Two background threads check [ACL passwords](COMPATIBILITY.md#acl-passwords) while the server keeps serving data |
| **Signed Audit Log** | Who did what, each line chained to the one before and signed with ML-DSA. [A changed line shows](AUDIT.md) |
| **Dual Protocol** | Clients of Redis and of Memcached work on the same keys |
| **Built-in Metrics** | [`/metrics`, `/health` and `/ready`](MONITORING.md) come from the server itself, with the names of redis_exporter |

## How compatible it is

<picture>
  <source media="(max-width: 600px) and (prefers-color-scheme: dark)" srcset="pictures/tests-phone-dark.svg">
  <source media="(max-width: 600px)" srcset="pictures/tests-phone-light.svg">
  <source media="(prefers-color-scheme: dark)" srcset="pictures/tests-dark.svg">
  <img width="100%" src="pictures/tests-light.svg" alt="One square for each test from the suite of Valkey 7.2: 3,310 pass, 68 fail.">
</picture>

[COMPATIBILITY.md](COMPATIBILITY.md) names the tests that fail, the commands that are missing and everything that Densor does
differently.
