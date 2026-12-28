# Roadmap

What is not built stands here as not built. There is one edition of Densor. Everything on this page goes into it, under
Apache-2.0, without a licence key and without a limit on cores, memory, servers or data centres.

**Next, in this order**

1. A replica that follows all primaries of a running cluster at once. Clients in cluster mode work already.
2. Scripts on all cores.
3. The rest of the list below, starting with what most makers sell.

## Coming from another server

[SWITCHING.md](SWITCHING.md) says for each product how to move over and back, and what was tried. Being built:

- `--takeover` for clusters and for Garnet, which does not know `DUMP`, and a trial with the managed services. It works with
  single servers of Valkey, Redis and Dragonfly, and with a whole pool of Memcached.
- an old server that stays complete while Densor stands in front of it
- a replica that follows all primaries of a cluster at once, and a [group](GROUP.md) that follows a running server

## What others keep for a paid edition

Read on 27 December 2026 on the pages of the makers. The names lead to the page that says so.

| | Kept for a paid edition or service by | Densor |
|---|---|---|
| Encrypted connections, login with a certificate | [Aerospike][a], [Hazelcast][h] | **works** |
| Users, roles, rights on keys and databases | [Aerospike][a], [Hazelcast][h] | **works** |
| Transactions over several records | [Aerospike][a] | **works**, over any keys |
| All cores, all memory | [Dragonfly][d] above 100 vCPU, [Redis Software][rk] by shard, [Aerospike][al] above 8 servers | **works**, no limit |
| Upgrade without an error | [Redis][ro], [Aerospike][a], [Hazelcast][h], [GridGain][g] | **works** with a replica; with one server: [10](#10-back-at-once-after-a-restart) |
| A copy in another data centre | [Aerospike][a], [Hazelcast][h], [GridGain][g], [AWS][wg] | **works** over TLS; packed on the way: [3](#3-a-copy-in-another-data-centre) |
| A confirmed write survives the loss of a server | [Aerospike][a], [Hazelcast][h], [AWS MemoryDB][wm] | **works**, [1](#1-a-confirmed-write-survives-the-loss-of-a-server) |
| Several data centres that all accept writes | [Redis][ro], [Aerospike][ax], [Hazelcast][h], [AWS MemoryDB][wr] | planned, [2](#2-several-data-centres-that-all-accept-writes) |
| Backups to object storage on a schedule | [Redis][rb], [Hazelcast][h], [GridGain][g] | planned, [4](#4-any-moment-of-the-past) |
| Return to any moment | [GridGain][g] | planned, [4](#4-any-moment-of-the-past) |
| Encrypted files | [Aerospike][a] | planned, [5](#5-files-that-only-you-can-open) |
| A record of who did what | [Redis][ra], [Aerospike][aa], [Hazelcast][h] | **works**, [6](#6-a-record-nobody-can-change) |
| Users from the company directory, single sign-on | [Redis][rc], [Aerospike][a], [Hazelcast][h] | planned, [7](#7-one-login-for-the-company) |
| More data than memory | [Redis][rc], [AWS][wt] | planned, [8](#8-more-data-than-memory) |
| Changes to and from other systems | [Redis][rc], [Aerospike][a], [Hazelcast][h], [GridGain][g] | planned, [9](#9-every-change-as-a-stream) |
| Back at once after a restart | [Aerospike][a], [Hazelcast][h] | planned, [10](#10-back-at-once-after-a-restart) |
| Metrics and a screen for everything | [Redis][rm], [Hazelcast][h] above 3 servers, [GridGain][g] | metrics **work**, the screen is planned: [11](#11-a-screen-inside-the-server) |
| Operator for Kubernetes | [Redis][rq], [Aerospike][a], [Hazelcast][h], [GridGain][g] | planned, [12](#12-kubernetes) |
| Many customers in one server, limits for each | [Redis][rc], [Aerospike][a], [GridGain][g] | rights **work**, limits planned: [13](#13-many-customers-in-one-server) |
| Fixes between releases | [Aerospike][a], [Hazelcast][h] | one edition, so everybody gets a fix on the same day |

Some of this is free elsewhere too: KeyDB lets several servers accept writes and keeps data on SSD, Dragonfly keeps data on
SSD up to 100 vCPU, Redis encrypts the traffic between servers, and Valkey has a module for LDAP.

A copy of an idea is no progress. Each part below says what makes it better here. Most of it comes from three things that
Densor has and stores built from shards do not: one ordered stream of all changes, data in one piece, and snapshots
without a second process.

### 1. A confirmed write survives the loss of a server

**This works.** Three servers form a group. `OK` leaves the server when two of them hold the change, and nobody reads a
change before that. All keys share one stream of changes, so a group needs a single agreement, where a cluster needs one for
each shard. `MULTI` and scripts are covered, whatever keys they use. Clients find the new leader through the support for
Sentinel or clusters that they already have. [GROUP.md](GROUP.md) is the guide.

Two tests look for a lost answer. A simulation loses messages, servers and disks in every order and checks each answer. A
second test takes real servers away under load and counts answered writes that are gone, for Densor and for others.

Next: the numbers of that test for every server on the [scoreboard](SCOREBOARD.md), a follower that passes requests on to
the leader, so that any address works for any client, and members that come and go without a restart.

### 2. Several data centres that all accept writes

Every site sends its stream of changes to the others. Counters add up, sets keep what either side added, plain values
follow the later write. One number for each site says which changes the others have confirmed, so only keys that changed
since then need bookkeeping. All others cost nothing extra. Keys that two sites changed at the same time go to a list with
both values, and you can see what was decided.

### 3. A copy in another data centre

A replica can follow from anywhere, encrypted, and goes on where it stopped when the line was down. Planned: the stream
travels packed with what the server has learned about the data, so a line between data centres carries less.

### 4. Any moment of the past

A snapshot takes no second process, and the stream of changes is written in order anyway. Both go to object storage all
the time. To restore, name a second. To look into an incident, open a second server at that second, beside the one that
runs.

### 5. Files that only you can open

AES-256-GCM for each block, by the threads that write it. The key comes from a file, a command or a key service, and a new
key does not mean writing the data again. Backups can be sealed for a public key (ML-KEM together with X25519). The server
writes them and cannot read them, so whoever breaks into it does not get last year's data as well.

### 6. A record nobody can change

This works. Logins, refused requests, administrative commands and access to the keys you choose get a line before the client
gets its answer. Each line carries the checksum of the one before, and the server signs the chain with ML-DSA. A line that
somebody removes or edits leaves a break that a check finds, without the server and without a secret. The paid original
sends its events to another program and [says][ra] that it prefers to lose some of them over stopping the database. Here
`audit-strict yes` turns that around for those who have to. [AUDIT.md](AUDIT.md) is the guide.

### 7. One login for the company

LDAP and OpenID Connect. The client sends its token where it sends a password today, so clients stay as they are. Groups in
the directory become roles, and a connection ends when its token does.

### 8. More data than memory

Packing comes first and often makes room for two to four times as much. After that, whole blocks that nobody reads move to
NVMe as they are, and the index stays in memory. Only the client that asks for such a value waits for the disk, because the
thread that serves it goes on with the others in the meantime.

### 9. Every change as a stream

All changes are one ordered stream inside the server. It will be readable with `XREAD` and consumer groups, from any point
that is still on disk, by any client that knows streams. Nobody has to buy or write a connector.

### 10. Back at once after a restart

The new process takes over the memory and the open connections of the old one. An upgrade is then a short pause: clients
stay connected and nothing is read from disk.

### 11. A screen inside the server

Works: the server answers `/metrics` itself, for Prometheus and OpenTelemetry, and `/health` and `/ready` for Kubernetes and
load balancers ([MONITORING.md](MONITORING.md)). The names are those of redis_exporter, so dashboards stay.

Planned: a console for the browser out of the same program. What fills the memory by kind of key, which clients cost the most,
what waited and why. No agent, no second server.

### 12. Kubernetes

The servers of a group agree among themselves, so the operator has little left to do: size, upgrades, certificates. A
Helm chart comes with it.

### 13. Many customers in one server

Databases and rights for each user work today. Planned: limits on memory, requests and processor time for each database and
user. All threads serve all databases, so nobody is placed on a slow piece.

## Built to last

A data store stays for ten or twenty years. This is what keeps it from being the part that has to go.

| | Works | Planned |
|---|---|---|
| **Quantum computers** | Keys for a connection from X25519 with ML-KEM-768, or from ML-KEM-1024. Certificates signed with ML-DSA (FIPS 204) for servers, clients and replicas, with a second certificate for older clients. An [audit record](AUDIT.md) signed with ML-DSA. AES-256. Checked with OpenSSL 3.5.9 | Sealed backups, signed releases |
| **New algorithms** | Certificates, key exchange and ciphers change while the server runs | The same for keys of files. Argon2id for stored passwords |
| **New machines** | Up to 1,024 threads. Up to 2 TiB of records for one server, larger collections come on top. io_uring where the kernel has it, epoll elsewhere | ARM64 and several sockets, measured. Blocks on NVMe and on memory behind CXL |
| **A full machine** | When memory runs out, also that of a container, values are packed before more is written. Then writes are refused or old keys go. The system does not kill the server | |
| **Dates** | Keys can end in any year up to 19,000. 2038 and 2106, where 32 bits run out, are years like any other | |
| **Your way out** | Files in the documented formats of Redis. A Redis or Valkey server can follow Densor live and take everything over | |
| **The licence** | Apache-2.0 without a contributor agreement. Nobody holds the right to close the code later, and that includes us | |
| **The code** | Rust. The parsers for files and scripts contain no `unsafe` | An audit by somebody else. A list of all parts and builds that anybody can repeat bit by bit |

To let only connections in that a quantum computer cannot open later:

```
tls-protocols TLSv1.3
tls-groups X25519MLKEM768:SecP384r1MLKEM1024:MLKEM1024
```

## Later

Many servers that look like one, vectors, full text search, and Redis Streams across data centres. An idea that is missing
here is welcome as an [issue](https://github.com/blackshrub/densor/issues).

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
[rq]: https://redis.io/docs/latest/operate/kubernetes/
[wg]: https://docs.aws.amazon.com/AmazonElastiCache/latest/dg/Redis-Global-Datastore.html
[wm]: https://docs.aws.amazon.com/memorydb/latest/devguide/what-is-memorydb.html
[wr]: https://docs.aws.amazon.com/memorydb/latest/devguide/multi-region.html
[wt]: https://docs.aws.amazon.com/AmazonElastiCache/latest/dg/data-tiering.html
