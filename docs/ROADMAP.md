# Roadmap

Every line says whether it works. There is one edition of Densor, and all of this goes into it: Apache-2.0, no licence key, no
limit on cores, memory, servers or data centres.

| Name | What it is | State |
|---|---|---|
| **[Active-Active](#active-active)** | several data centres that all accept writes | planned |
| **[Time Travel](#time-travel)** | backups to object storage, return to any second | planned |
| **[Sealed Files](#sealed-files)** | encrypted files, and backups that the server itself cannot read | planned |
| **[Company Login](#company-login)** | LDAP and OpenID Connect | planned |
| **[NVMe Tier](#nvme-tier)** | more data than memory | planned |
| **[Change Stream](#change-stream)** | every change, readable as a stream | planned |
| **[Zero-Drop Upgrade](#zero-drop-upgrade)** | a new version without closing a connection | works with a replica, planned for one server |
| **[Live Console](#live-console)** | a screen inside the server | metrics work, the screen is planned |
| **[Kubernetes Operator](#kubernetes-operator)** | size, upgrades, certificates | planned |
| **[Tenant Limits](#tenant-limits)** | memory, requests and time for each customer | rights work, limits are planned |
| **[Mirror Back](SWITCHING.md#mirror-back)** | after a move the old servers get every change until you are sure | works for one server and a cluster, **next** in a group of three |
| **Garnet and Kvrocks** | the way over from both while they run | **next** |
| **Scripts on all cores** | one script no longer waits for another | **next** |

What works has its page: [FEATURES.md](FEATURES.md). How to come over: [SWITCHING.md](SWITCHING.md).

## What others keep for a paid edition

Read on 27 December 2026 on the pages of the makers. The names lead to the page that says so.

| | Kept for a paid edition or service by | Densor |
|---|---|---|
| Encrypted connections, login with a certificate | [Aerospike][a], [Hazelcast][h] | **works** |
| Users, roles, rights on keys and databases | [Aerospike][a], [Hazelcast][h] | **works** |
| Transactions over several records | [Aerospike][a] | **works**, over any keys |
| All cores, all memory | [Dragonfly][d] above 100 vCPU, [Redis Software][rk] by shard, [Aerospike][al] above 8 servers | **works**, no limit |
| A copy in another data centre | [Aerospike][a], [Hazelcast][h], [GridGain][g], [AWS][wg] | **works** over TLS, [packed](#second-site) is planned |
| A confirmed write survives the loss of a server | [Aerospike][a], [Hazelcast][h], [AWS MemoryDB][wm] | **works**, [Zero-Loss Failover](GROUP.md) |
| A record of who did what | [Redis][ra], [Aerospike][aa], [Hazelcast][h] | **works**, [Signed Audit Log](AUDIT.md) |
| Upgrade without an error | [Redis][ro], [Aerospike][a], [Hazelcast][h], [GridGain][g] | **works** with a replica, [Zero-Drop Upgrade](#zero-drop-upgrade) |
| Back at once after a restart | [Aerospike][a], [Hazelcast][h] | planned, [Zero-Drop Upgrade](#zero-drop-upgrade) |
| Metrics and a screen for everything | [Redis][rm], [Hazelcast][h] above 3 servers, [GridGain][g] | [metrics](MONITORING.md) **work**, [Live Console](#live-console) is planned |
| Many customers in one server, limits for each | [Redis][rc], [Aerospike][a], [GridGain][g] | rights **work**, [Tenant Limits](#tenant-limits) are planned |
| Several data centres that all accept writes | [Redis][ro], [Aerospike][ax], [Hazelcast][h], [AWS MemoryDB][wr] | planned, [Active-Active](#active-active) |
| Backups to object storage on a schedule | [Redis][rb], [Hazelcast][h], [GridGain][g] | planned, [Time Travel](#time-travel) |
| Return to any moment | [GridGain][g] | planned, [Time Travel](#time-travel) |
| Encrypted files | [Aerospike][a] | planned, [Sealed Files](#sealed-files) |
| Users from the company directory, single sign-on | [Redis][rc], [Aerospike][a], [Hazelcast][h] | planned, [Company Login](#company-login) |
| More data than memory | [Redis][rc], [AWS][wt] | planned, [NVMe Tier](#nvme-tier) |
| Changes to and from other systems | [Redis][rc], [Aerospike][a], [Hazelcast][h], [GridGain][g] | planned, [Change Stream](#change-stream) |
| Operator for Kubernetes | [Redis][rq], [Aerospike][a], [Hazelcast][h], [GridGain][g] | planned, [Kubernetes Operator](#kubernetes-operator) |
| Fixes between releases | [Aerospike][a], [Hazelcast][h] | one edition, so everybody gets a fix on the same day |

Some of this is free elsewhere too: KeyDB lets several servers accept writes and keeps data on SSD, Dragonfly keeps data on
SSD up to 100 vCPU, Redis encrypts the traffic between servers, and Valkey has a module for LDAP.

## What will make them better here

Most of it comes from three things that Densor has and stores built from shards do not: one ordered stream of all changes, data
in one piece, and snapshots without a second process.

### Active-Active

Every site sends its stream of changes to the others. Counters add up, sets keep what either side added, plain values
follow the later write. Only keys that changed since the others confirmed need bookkeeping. Keys that two sites changed at the
same time go to a list with both values, and you can see what was decided.

### Second Site

A replica can follow from anywhere, encrypted, and goes on where it stopped when the line was down. Planned: the stream
travels packed with what the server has learned about the data.

### Time Travel

Snapshots and the stream of changes go to object storage all the time. To restore, name a second. To look into an
incident, open a second server at that second, beside the one that runs.

### Sealed Files

AES-256-GCM for each block. The key comes from a file, a command or a key service, and a new key does not mean writing the
data again. Backups can be sealed for a public key (ML-KEM together with X25519): the server writes them and cannot read them,
so whoever breaks into it does not get last year's data as well.

### Company Login

The client sends its token where it sends a password today, so clients stay as they are. Groups in the directory become
roles, and a connection ends when its token does.

### NVMe Tier

Learned Compression comes first and often makes room for two to four times as much. After that, whole blocks that nobody
reads move to NVMe as they are, and the index stays in memory. Only the client that asks for such a value waits for the disk.

### Change Stream

All changes are one ordered stream inside the server. It will be readable with `XREAD` and consumer groups, from any point
that is still on disk, by any client that knows streams.

### Zero-Drop Upgrade

The new process takes over the memory and the open connections of the old one. Clients stay connected and nothing is read
from disk.

### Live Console

A page for the browser out of the same program. What fills the memory by kind of key, which clients cost the most, what
waited and why. No agent, no second server.

### Kubernetes Operator

The servers of a group agree among themselves, so the operator has little left to do. A Helm chart comes with it.

### Tenant Limits

Limits on memory, requests and processor time for each database and user. All threads serve all databases, so nobody is
placed on a slow piece.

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
| **The code** | The parsers for files and scripts contain no `unsafe` code | An audit by somebody else. A list of all parts and builds that anybody can repeat bit by bit |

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
