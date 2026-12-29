# Compatibility

Densor speaks the protocol of Redis (RESP2 and RESP3), and its commands follow Redis 7.2 and Valkey 9.2. Where the two
differ, Redis 7.2 decides. This page lists what is missing, what is different, and which tests fail.

## What was checked, and how

| | Result |
|---|---|
| Test suite of Valkey 7.2.17 with Densor in place of the server, 80 files, 27 December 2026 | 3,310 pass, 68 fail |
| Its file for encrypted connections, run with TLS | 6 pass, 3 fail |
| Its tests for Sentinel, with five Densor servers and five Sentinels of Valkey | 221 of 221 pass |
| Clients in cluster mode: redis-py 8.2.1, ioredis 6.2.0, `valkey-cli -c` and memtier_benchmark, with one server and a replica. The first two counted while `CLUSTER FAILOVER` changed the roles four times | every answer was the one before plus one |
| Replication with Redis 5.0.14, 6.2.24, 7.0.15, 7.4.12 and 8.12.2, Valkey 8.1.13 and 9.2.2, Redict 7.3.6 and KeyDB 6.3.4: 1,504 keys of every type copied from them, changed, and copied back ([how](SWITCHING.md)) | no difference, key by key |
| Dragonfly 2.2.1: its file read by Densor, then Dragonfly as a replica of Densor | no difference, key by key |
| Clusters of Valkey 9.2.2 and Redis 8.12.2, three primaries with a replica each, moved into one Densor while clients write and a primary is killed, and back ([how](SWITCHING.md#a-cluster)) | 316,152 acknowledged writes, none lost, no difference, key by key |
| The same clusters while 2,500 slots move from two of their servers to the third | 1,001,816 keys, no difference |
| `dump.rdb` and `appendonlydir` of Redis 8.12.2 and Valkey 9.2.2, read by Densor, and the other way | the same `DEBUG DIGEST` |
| The settings files that Valkey 7.2 and 9.2, Redis 8.12, Redict 7.3 and KeyDB 6.3 ship | Densor starts with each of them |
| Random requests to Memcached 1.6.47 and to Densor: text, meta and binary, eight runs with 20,612 to 42,982 requests each ([below](#memcached)) | no difference, byte by byte |

Two parts of the suite are not in the number. The tests for the cluster (`unit/cluster`) need several servers that divide
the slots, which Densor does not have, and `unit/violations` needs far more memory than the other tests. Some tests do random
things, so the number of checks differs a little from run to run.

`INFO` says `redis_version:7.2.4` for clients that look at the version, `server_name:densor`, and the real version in
`densor_version`.

## Missing

21 of the 425 commands and subcommands of Valkey 9.2.2:

- **The path hash type of Valkey 9.2:** `PHSET`, `PHGET`, `PHMSET`, `PHMGET`, `PHGETALL`, `PHDEL`, `PHSCAN`, `PHPREFIXES`,
  `PHPATHCOUNT`, `PHPATHDEL`, `PHPATHEXISTS`, `PHPATHSCAN`
- **Others:** `HOTKEYS` with 3 subcommands, `CLUSTERSCAN`, `CLUSTER SLOT-STATS`, `CLUSTER FLUSHSLOT`, `CLIENT IMPORT-SOURCE`,
  `CONFIG INFO`

Also missing are modules, the debugger for scripts (`SCRIPT DEBUG`), the setting `lua-enable-insecure-api`, and `DEBUG MALLCTL`.

## Different

**Cluster mode.** With `cluster-enabled yes` one server has all 16,384 slots, and its replicas send writers there with
`MOVED`. Commands, transactions and scripts may use keys of several slots, so there is no `CROSSSLOT` error. `CLUSTER FAILOVER`,
`CLUSTER REPLICATE`, `FAILOVER` and `REPLICAOF` change the roles. Subcommands that divide slots between servers, such as
`ADDSLOTS`, `SETSLOT` and `MEET`, answer with an error. There is no `nodes.conf`: `CONFIG REWRITE` on both servers keeps the
roles for the next start. When a primary dies, the servers of a [group](GROUP.md) choose another one. Without a group nobody
votes: `CLUSTER FAILOVER FORCE` at a replica makes it the primary.

**Sentinel words in a group.** Every server of a group answers what clients ask a Sentinel: `GET-MASTER-ADDR-BY-NAME`,
`MASTER`, `MASTERS`, `REPLICAS`, `SENTINELS`, `CKQUORUM`, `FAILOVER` and `MYID`, also under their newer names. It sends
`+switch-master`, `+sdown` and `-sdown`. The words that change what Sentinels watch, such as `MONITOR` and `SET`, answer with
an error, because the setting `group` says that.

**Order between connections.** Several threads run commands at the same time. A connection gets its replies in order, as
always. Between two connections there is an order only when one of them has its reply before the other one sends.

**Hash fields.** `HEXPIRETIME` rounds to the nearest second as in Valkey 9.2. Redis 8.12 rounds up.
Use `HPEXPIRETIME` for the exact time in milliseconds.

**Stream consumers.** The log and replicas keep delivery counts even when a consumer reads its pending entries again.
Consumer idle and inactive times can differ after replay. Delivery counts stop at the largest signed 64-bit integer.
If the number of entries read grows past that limit, `XINFO GROUPS` reports it as unknown.

**Long replies.** A reply of more than 64 KB is made while it is sent, so it needs little memory. If
`client-output-buffer-limit` has a limit for normal clients, replies are made whole and that limit counts all of it.

**Memory.** Densor packs values before it evicts anything. The limit holds for the whole server, and under load it can be
exceeded by about 1% for a moment. `OBJECT ENCODING` names the encoding that Redis would use for a value of that size, the
data itself is stored in another way.

**A full machine.** Without `maxmemory` Redis grows until the system kills it. Densor keeps to the memory of the machine or
of its container: when little is left it packs before it takes more, and when all is packed, commands that need memory get
an `OOM` error, or keys go if `maxmemory-policy` allows that. `memory-guard no` switches this off.

**Eviction.** All policies of Redis exist, and which keys go first is an estimate. `OBJECT IDLETIME` is coarse.
`OBJECT FREQ` answers 5, 6, 8 or 12. `RESTORE` accepts `IDLETIME` and `FREQ` and does not keep them.

**Files.** The log of changes keeps the layout of Redis 7, with a base and parts. When it is switched on and only a `dump.rdb`
exists, the server loads that file, where Redis starts empty. When enabling the log at runtime with `CONFIG SET appendonly yes`,
writes continue while the first base is built. They can be lost until the log reports "Changes are safe in the append-only
log from now on". On the same connection as the write, `WAITAOF 1 0 5000` waits up to five seconds for disk confirmation.
Check that the first number is 1. Once the log is ready, with `appendfsync everysec` it is written before the
replies go out, so a killed process loses no acknowledged write. A power cut can still cost the last second.
If a write fails, Densor holds its reply until the retry succeeds. Other writes get `MISCONF` in the meantime.
Densor checks the CRC64 records in its log increments on restart. Redis and Valkey read them as comments.
A bit change after the last checksum, usually in the last second before a crash, can go undetected.
If you deliberately edit a copy of an increment, remove its `#SUM:` records at command boundaries only.
The same bytes inside a value are part of your data.

After a start with its own `dump.rdb` Densor serves clients at once and loads beside that, where others answer `LOADING`.
What needs all keys waits until they are there, scripts included. `instant-start no` loads everything first
([how it works](DESIGN.md#a-start-with-a-saved-file-frames)).

`rdb-save-version` is a setting that others do not have. `auto` writes files as Redis 7.2 and later do, `10` as Redis 7.0 and
`9` as Redis 5.0 to 6.2. With `auto` a replica that leaves with a complete copy, because it cannot read it, gets the next one
in an older form. Functions and hash fields that expire do not exist in the older forms. When they would be lost, the copy
stays in the form of today.

**Monitoring.** `http-port` opens a port that answers `/metrics`, `/health` and `/ready` over HTTP, and `http-tls` encrypts it.
Others do not have these settings. [MONITORING.md](MONITORING.md) says more.

**Change Stream.** With `change-stream NAME` the key `NAME` and all keys that begin with `NAME:` are the changes of the server.
[CHANGES.md](CHANGES.md) says more. The setting is empty by default.

**Audit.** `audit-file` and the other settings that begin with `audit-` are Densor's own. [AUDIT.md](AUDIT.md) says more.

**Replication.** `redis.set_repl` cannot send a change only to the log or only to the replicas, because both read the same
stream. What a client writes on a replica with `replica-read-only no` does not go into that replica's log.

**Access rules.** Rules follow Valkey 7.2, with the roles and database rights of 9.2. A file of users without the user
`default` leaves `requirepass` as it is. `ACL LOAD` keeps the connections of users that remain.

**Encrypted connections.** TLS 1.0 and 1.1, ciphers without forward secrecy and certificates of version 1 are refused, because
none of them protects a connection today. `tls-dh-params-file`, `tls-session-cache-timeout` and
`max-new-tls-connections-per-cycle` are accepted and change nothing.

**Settings.** Densor knows every name of Redis 8.12, Valkey 9.2, Redict 7.3 and KeyDB 6.3. In a file or on the command line,
names that mean nothing here are accepted, and the log tells which ones they were. `server-cpulist`, `bio-cpulist`,
`aof-rewrite-cpulist`, `bgsave-cpulist` and `availability-zone` have no effect so far. The start ends with an error when a line
switches something on that you may count on and that Densor does not have: `active-replica`, `multi-master`,
`storage-provider`, `db-s3-object`, `preload-file`, `rdma-port`, `rdma-bind`, `tls-allowlist`, `tls-rotation`,
`tls-expected-peer-name` and `loadmodule`.

**Processes.** Snapshots and rewrites run in threads. There is no child process that a tool could look for, no second set of
memory pages, and `oom-score-adj` sets the value of the one process.

### ACL passwords

`CONFIG SET acl-password-hash argon2id` selects Argon2id for new `>password` rules. Clients still use
`AUTH` or `HELLO`. Existing SHA-256 records keep working. To rotate a password, use
`ACL SETUSER reader resetpass >new-password` and persist the rules with `ACL SAVE` or `CONFIG REWRITE`.
The separate `requirepass` setting keeps its plaintext configuration. Use an ACL for the default user to avoid it.

An ACL file can mix `#` followed by 64 lowercase hex digits with `#$argon2id$v=19$m=19456,t=2,p=1$…`
(16-byte salt, 32-byte result). Redis and Valkey cannot read the latter. Before moving back, switch to the
default `sha256`, reissue those passwords with `resetpass` and save the file again.

Two background threads each use 19 MiB per Argon2id check. A successful login stores a keyed tag in memory
until that user's passwords change or the server restarts. Many wrong passwords can delay first logins.
The queue accepts up to 2,048 jobs and 32 MiB of copied arguments. If access rules change while a login
waits, Densor looks up the current user again, with at most three background checks. A full queue, repeated
changes or a conflicting ACL edit can return `TRYAGAIN` (HTTP 503). Send operations that require
background checks outside `MULTI` and scripts.

## Memcached

`memcached-port` opens a port for clients of Memcached. It speaks the text commands, the meta commands and the binary
protocol of version 1.6, also mixed on one connection. `memcached-tls yes` encrypts it. The keys are those of the normal port:
an item without flags is a plain string there, one with flags has a head of 8 bytes in front of its value.

| Client library | Version | Protocol |
|---|---|---|
| pymemcache | 4.0.0, single, pooled and with several servers | text |
| pylibmc with libmemcached | 1.8.0, 1.1.4 | text, binary |
| python-memcached | 1.62 | text |
| aiomcache | 0.8.2 | text |
| memcached (Node.js) | 2.2.2 | text |
| memjs | 1.3.2 | binary |
| Dalli | 4.3.13 and 3.2.8 | meta, binary |

Each of them did the same work with Memcached 1.6.47 and with Densor, and saw the same answers. Dalli, pylibmc and memjs also
logged in with a password.

[`bench/memcached.py`](../bench/memcached.py) sends random requests to both servers and compares the replies byte by byte. It
leaves out what follows here:

- The number for `cas` is made from the content, so it needs no memory, and it is the same after a restart and on a replica.
  An item that gets its old content back has its old number again.
- `proto-max-bulk-len` limits the size of a value, 512 MB as it comes. Memcached has a limit of 1 MB. Above it Densor closes
  the connection, and Memcached reads on.
- `flush_all` with a delay is refused. Without one it also removes what was stored in the same second, which Memcached keeps.
- Whether an item was asked for and when (`h`, `l`, `la`) is an estimate.
- A number that gets shorter through `decr` leaves no blanks behind. When `incr` or `ma` make a number longer, its marks and
  its new end stay. Memcached forgets both then.
- `t` of an item that is over is 0. Memcached says 4,294,967,295 or a number near it.
- `mg` names the marks in the order `Z`, `X`, `W`, and Memcached as `W`, `X`, `Z`.
- `stats` has the general numbers, and `stats items`, `slabs`, `sizes` and `conns` are empty. `lru_crawler metadump all` and
  `hash` list the keys. Other words of `lru_crawler`, `slabs`, `watch`, `shutdown` and `cache_memlimit` answer `ERROR`.
- A wrong password in the text protocol gets an error, and the connection stays open.

## The tests that fail

Names as in the suite, with what the test expected to see.

| File | Test | What it wanted |
|---|---|---|
| `unit/scripting` | Test selective replication of certain Redis commands from Lua (4 times) | changes that go only to the replicas |
| | Dynamic reset of lua engine with insecure API config change (3 forms) | `getfenv` in scripts |
| | The debugger for scripts is not available, and the end of the file after it (2 lines) | `SCRIPT DEBUG` |
| `unit/type/set` | SRANDMEMBER with a dict containing long chain | a hash table in the middle of being rebuilt |
| | SMOVE: 6 tests after it | another value of a setting that the test before leaves behind when it stops |
| `integration/replication` | diskless fast replicas drop during rdb pipe, diskless timeout replicas drop during rdb pipe, diskless replication child being killed is collected, diskless replication read pipe cleanup | log lines and a child process of the original |
| | replica can handle EINTR if use diskless load | the software watchdog |
| | diskless slow replicas drop during rdb pipe | the same log lines. Passes on some runs |
| | diskless loading short read | the test waits for a new full copy. When the missing changes are still available, the replica resumes from its last position instead |
| | BLMOVE replication, when blocking against empty list, and the same with a list that exists (all four directions) | a counter that the replica raises a moment after the change. Passes on most runs |
| | Diskless load swapdb (async_loading), and the end of the file after it | a replica that `EXEC` disconnects comes back only when `EXEC` is over. Here it can be back sooner, and then gets only what it missed. Passes on most runs |
| `integration/corrupt-dump` | valid zipped hash header, dup records; hash empty zipmap; string length overflows the allocation size; LZF string length overflows the allocation size | other words in the log. The damaged data is refused |
| | Can't start src/valkey-server | a start with a damaged file, which Densor refuses |
| `integration/shutdown` | Shutting down master waits for replica then aborted, and then fails | an order between three connections. Passes on most runs |
| `integration/rdb` | Test child sending info | a child process that reports |
| `integration/logging` | Server is able to generate a stack trace on selected systems | the name of a C function |
| `integration/valkey-cli` | Test command-line hinting, latest server | the options of 7.2 for `ZRANGE`. `XX` came with Valkey 9.2 |
| `unit/acl` | ACL load and save; ACL load and save with restricted channels | connections that `ACL LOAD` closes. Densor keeps them, see "Access rules" |
| `unit/bitops` | BITCOUNT syntax error #1 | an error for `BITCOUNT key start`, which Valkey 9.2 allows |
| `unit/client-eviction` | client evicted due to tracking redirection | a client that is gone before the next command runs. Passes on most runs |
| | avoid client eviction when client is freed by output buffer limit | a client that is gone before the next command runs |
| | BLMPOP + maxmemory-clients: eviction during ready-key reexec does not free the executing client | a client that is closed for its memory. None was |
| `unit/expire` | All time-to-live(TTL) in commands are propagated as absolute timestamp in milliseconds in AOF | a log without lines that begin with `#`. About once a second there is a checksum in one. Passes on most runs |
| `unit/dump` | RESTORE can set LRU; RESTORE can set LFU | see "Eviction" |
| | MIGRATE timeout actually works | the other server asleep before `MIGRATE` comes, which the test does not wait for. Passes on most runs |
| `unit/geo` | GEOSEARCH BYRADIUS and BYBOX one must exist | the text of 7.2, ours names `BYPOLYGON` too, as 9.2 does |
| `unit/hyperloglog` | PFADD propagates elements applied before a corrupted sparse HLL error | half a command in the stream of changes. Here a command that fails changes nothing |
| `unit/introspection` | CLIENT LIST; CLIENT INFO | the fields of 7.2. The field `watch` came later |
| | CONFIG sanity | changes to a setting that is fixed at the start here |
| `unit/introspection-2` | Operations in no-touch mode do not alter the last access time of a key | an exact access time |
| `unit/latency-monitor` | LATENCY of expire events are correctly collected | the event `expire-cycle`, which did not come up |
| `unit/lazyfree` | UNLINK can reclaim memory in background; FLUSHDB ASYNC can reclaim memory in background | more memory for the test data than Densor needs |
| `unit/maxmemory` | slave buffer are counted correctly; replica buffer don't induce eviction | memory that stays the same. Here it went down in the meantime |
| `unit/memefficiency` | DEBUG MALLCTL, and the end of the file after it (2 lines) | a command of the memory allocator |
| `unit/multi` | MULTI propagation of XREADGROUP | one XCLAIM per entry. Densor groups claims and sends XGROUP SETID ENTRIESREAD so the replica keeps the read count. Both stay inside MULTI and EXEC |
| `unit/obuf-limits` | No response for single command if client output buffer hard limit is enforced; No response for multi commands in pipeline if client output buffer limit is enforced | sizes of the original's buffers |
| `unit/oom-score-adj` | CONFIG SET oom-score-adj works as expected; CONFIG SET oom score restored on disable | a child process with a value of its own, and the setting that the first test leaves behind |
| `unit/other` | Don't rehash if redis has child process | the hash tables of the original |
| | Process title set as expected | a title for the process, not built yet |
| `unit/pause` | CLIENT UNBLOCK is not allow to unblock client blocked by CLIENT PAUSE | a client that is blocked before `CLIENT UNBLOCK` comes. Passes on most runs |
| `unit/pubsub` | PUBLISH/SUBSCRIBE after UNSUBSCRIBE without arguments; PUBLISH/PSUBSCRIBE after PUNSUBSCRIBE without arguments | the same as in `unit/pubsubshard`. Passes on most runs |
| `unit/pubsubshard` | SPUBLISH/SSUBSCRIBE after UNSUBSCRIBE without arguments | an order between two connections: the test does not wait for the answer of the first. Passes on most runs |
| `unit/querybuf` | query buffer resized correctly; the same when not idle; the same with fat argv | the input buffer of the original |
| `unit/replybufsize` | verify reply buffer limits | the reply buffer of the original |
| `unit/shutdown` | Temp rdb will be deleted if we use bg_unlink when shutdown; Temp rdb will be deleted in signal handle | a file with the name of a child process |
| `unit/type/hash` | Hash ziplist of various encodings; the same with sanitize dump | the order of the fields inside a value |
| `unit/type/list` | BRPOPLPUSH does not affect WATCH while still blocked | an order between two connections: the test does not wait for the answer of EXEC before it wakes the blocked client. Passes on most runs |
| `unit/wait` | WAITAOF local wait and then stop aof, and then WAITAOF local on server with aof disabled | an order between two connections. The second test needs the setting that the first one makes at its end |
| `unit/tls` | Verify tls-ciphers behaves as expected; Verify tls-prefer-server-ciphers behaves as expected | ciphers without forward secrecy |
| | connTLSWritev stack overflow crash reproduction | replies that pile up in the original's buffers |

Found another difference? Please open an [issue](https://github.com/blackshrub/densor/issues) with the commands that lead to
it and the reply of Redis or Valkey.
