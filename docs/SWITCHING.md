# Switching to Densor

Your client library, your commands and your data stay. The address in your configuration changes.

Everything called "works" on this page was tried on 27 December 2026 with the real program of the other side: all types of
data, copied while it ran, and every key compared, on the way over and on the way back. You can repeat it with the server
you have:

```sh
bench/switch.py "valkey-server" "densor-server"
```

The list of commands and the differences are in [COMPATIBILITY.md](COMPATIBILITY.md).

> Densor is new, and nobody from outside has audited it. Keep the way back open until you trust it: your old server can
> follow Densor. In a [group of three](GROUP.md) an `OK` means that a second server has the write.

| You run | The way over | Who stands still | The way back |
|---|---|---|---|
| [Redis 5.0, 6.2, 7.0, 7.4 and 8.12](#redis-valkey-redict-keydb) | works, while it runs | writes, for a moment | works, while it runs |
| [Valkey 8.1 and 9.2](#redis-valkey-redict-keydb) | works, while it runs | writes, for a moment | works, while it runs |
| [Redict 7.3](#redis-valkey-redict-keydb) | works, while it runs | writes, for a moment | works, while it runs |
| [KeyDB 6.3](#redis-valkey-redict-keydb) | works, while it runs | writes, for a moment | works, while it runs |
| [Dragonfly 2.2](#dragonfly) | works, while it runs | nobody | works, while it runs |
| [Amazon ElastiCache, Redis Cloud](#managed-services) | with an exported `.rdb` file | writes, while it is exported and read | with a file |
| [A cluster of Redis or Valkey](#a-cluster) | next | | |
| [Garnet, Kvrocks](#garnet-and-kvrocks) | next | | |
| [Memcached](#memcached) | planned | | |
| [Hazelcast, Ignite, Aerospike, ScyllaDB](#products-with-a-protocol-of-their-own) | planned, and the application changes | | |

## Look before you decide

```sh
densor-server --check 10.0.0.5:6379                # --user NAME, --pass and --tls as your server needs them
```

This connects to the server you have, reads for some seconds and changes nothing there. From a trial with Valkey 9.2.2:

```
Valkey 9.2.2 at 10.0.0.5:6379, 315,501 keys

Commands   18 different ones used since its start, 1 missing
           here: hotkeys|get (1 call)
Data       string 79%, hash 15%, list 1%, set 1%, zset 1%,
           stream under 1%, all of the 20,001 tried can move
Memory     …
Functions  1 library, it loads
Settings   3 without effect here: rdma-completion-vector,
           rdma-port, rdma-rx-size

Next: densor-server --port 6380 --replicaof 10.0.0.5 6379
```

- **Commands** are those that your applications really used since the server was started, from its own statistics.
- **Data** and **Memory** come from up to 20,000 of your own keys, which Densor loads into a server of its own on the machine
  where you run this. Keys above 1 MB are counted and not copied. That server ends with the command, and nothing is sent
  anywhere else.
- The command ends with 0 when nothing is missing, with 1 when something is, and with 2 when the server did not let it see
  everything.

It was tried with Redis 8.12, Valkey 9.2 and Dragonfly 2.2.

## Try it without a decision

Start Densor as a replica of the server you have. It copies the data, follows every change, and nothing of yours depends on
it yet:

```sh
densor-server --port 6380 --replicaof 10.0.0.5 6379
```

Now you can look at what you would get:

```sh
valkey-cli -p 6380 info replication | grep link      # master_link_status:up
valkey-cli -p 6380 info memory | grep human          # compare with the server you have
valkey-cli -p 6380 commandlog get 10 slow            # requests that take long, once you read from it
```

Point the reads of one application at port 6380. If you do not like what you see, stop the process. Your server has not
changed.

## Redis, Valkey, Redict, KeyDB

Densor runs on 10.0.0.6 here, and the server you have on 10.0.0.5.

```sh
# 1. Densor copies and follows. Add --masterauth, --masteruser or --tls-replication if your server asks for them.
densor-server --port 6380 --replicaof 10.0.0.5 6379
valkey-cli -h 10.0.0.6 -p 6380 info replication | grep link      # wait for master_link_status:up

# 2. The old server hands over the writes and follows Densor from now on.
valkey-cli -h 10.0.0.5 -p 6379 failover to 10.0.0.6 6380 timeout 5000

# 3. Change the address in your application.
```

`FAILOVER` belongs to every one of these servers since Redis 6.2. The old server holds all writes, waits until Densor has
everything, and gives it the role. Then it answers writes with `READONLY`, so an application that still has the old address
sees an error, and no write is lost unseen. If Densor does not catch up within these 5,000 milliseconds, the old server takes
writes again and nothing has changed. `failover abort` does the same at once.

Eight clients wrote while that happened, each its own numbers one after the other:

| Server | Answered writes over | and back | Lost, twice or out of order |
|---|---|---|---|
| Redis 6.2.24 | 29,746 | 34,358 | 0 |
| Redis 7.0.15 | 26,837 | 26,868 | 0 |
| Redis 7.4.12 | 27,746 | 27,052 | 0 |
| Redis 8.12.2 | 31,577 | 25,488 | 0 |
| Valkey 8.1.13 | 23,628 | 27,689 | 0 |
| Valkey 9.2.2 | 17,785 | 23,889 | 0 |
| Redict 7.3.6 | 26,927 | 27,809 | 0 |
| KeyDB 6.3.4 | 21,962 | 20,960 | 0 |
| Redis 5.0.14, with the four commands below | 34,027 | 31,616 | 0 |

**The way back** is the same command, given to Densor. The old server follows it all the time and stays complete:

```sh
valkey-cli -h 10.0.0.6 -p 6380 failover to 10.0.0.5 6379 timeout 5000
```

**Redis 5.0 and 6.0** do not know `FAILOVER`. There, writes get an error for the moment of the change:

```sh
redis-cli -h 10.0.0.5 config set min-replicas-to-write 99        # writes get the error NOREPLICAS from now on
redis-cli -h 10.0.0.5 info replication | grep offset             # wait until both numbers are the same
redis-cli -h 10.0.0.6 -p 6380 replicaof no one
redis-cli -h 10.0.0.5 replicaof 10.0.0.6 6380
redis-cli -h 10.0.0.5 config set min-replicas-to-write 0         # or what it was before
```

**Older servers get files they can read.** Redis 5.0 to 7.0 and KeyDB do not understand the files of today. They say
nothing about it, they leave and ask again. Densor notices and writes the next copy in the older form. With much data set
`rdb-save-version 9` (Redis 5.0 to 6.2) or `10` (Redis 7.0) before, and the first copy fits.

**Redis and Valkey have grown apart.** Redis 8.12 does not start with a file of Valkey 9.2. Valkey 9.2 does not start with a
file of Redis 8.12, and cannot follow it either. Densor reads the files of both, and both can follow it.

**Sentinel** goes on as it is. Densor answers as Redis does, and Sentinels of Valkey 7.2 put a replica in the place of a
dead primary in all 221 checks of their own test suite. A [group of three](GROUP.md) needs no Sentinels: its servers answer
the same questions, so clients that know Sentinel stay as they are. [How a running server becomes a
group](GROUP.md#bring-a-running-server-along).

**Files work too.** Densor starts with the `dump.rdb` or the `appendonlydir` of your server in its folder, and writes both
in the same form.

## Dragonfly

Dragonfly does not serve replicas of other makers, and follows them itself. So there are two ways to Densor, and the way back
is the same for both.

**While it runs:** Densor takes its place and fetches the data, as [described below](#change-the-address-first-the-data-follows).
Nobody waits longer than it takes to fetch a key.

**With a file,** when you want to compare everything before the first client comes:

```sh
# 1. Writes wait, for one hour at most, and reads go on. Then Dragonfly writes densor.rdb into its folder.
redis-cli -h 10.0.0.5 client pause 3600000 write
redis-cli -h 10.0.0.5 save rdb densor

# 2. On the machine of Densor: take the file and start with it.
scp 10.0.0.5:/data/densor.rdb /data/dump.rdb
densor-server --port 6380 --dir /data

# 3. Both must name the same number of keys. Then change the address in your application.
redis-cli -h 10.0.0.6 -p 6380 dbsize
redis-cli -h 10.0.0.5 dbsize

# 4. Dragonfly follows Densor, so that you can return at any time.
redis-cli -h 10.0.0.5 replicaof 10.0.0.6 6380
```

If something is wrong before step 4, `redis-cli -h 10.0.0.5 client unpause` lets the writes go on, and nothing has changed.
To return later, give Dragonfly `replicaof no one` and change the address back.

Tried with exactly these commands and Dragonfly 2.2.1: 2,001,503 keys, compared one by one, no difference. With much data the
writes wait as long as it takes to write, copy and load the file. Do it once without the pause, and you know how long that is.

## Managed services

They keep the commands a replica needs to themselves: ElastiCache
[lists](https://docs.aws.amazon.com/AmazonElastiCache/latest/dg/SupportedCommands.html) `psync`, `sync`, `replicaof` and
`migrate` as unavailable. What they offer is a file:

- **ElastiCache** [exports a backup](https://docs.aws.amazon.com/AmazonElastiCache/latest/dg/backups-exporting.html) as
  `.rdb` files to S3.
- **Redis Cloud** [exports a database](https://redis.io/docs/latest/operate/rc/databases/back-up-data/) in RDB format,
  one file for each shard. Free plans cannot.

Densor loads such a file at its start:

```sh
densor-server --port 6380 --dir /data --dbfilename backup.rdb
valkey-cli -h 10.0.0.6 -p 6380 dbsize                            # must fit the backup
```

We have not tried it with a file from these two services yet. What changed between the export and the switch is missing,
which is fine for a cache. For everything else see [the next part](#change-the-address-first-the-data-follows).

## Change the address first, the data follows

For a server that lets nobody follow it. This needs only its normal commands, such as `SCAN`, `DUMP` and `PTTL`:

```sh
densor-server --port 6379 --dir /data --takeover 10.0.0.5:6379     # --primaryuser and --primaryauth if it wants a login
redis-cli -h 10.0.0.6 info replication | grep takeover             # connecting, copying, done
```

1. Start Densor like this with an empty folder, and give all programs that write its address at the same moment. What somebody
   still writes to the old server after a key was fetched does not come over.
2. Your application works from the first second. A command that needs a key which is not here yet waits until Densor has
   fetched it. All others come in the background.
3. `takeover_state:done` says that everything is here. The old server is not needed any more. Start Densor without `--takeover`
   from then on.

Tried on 27 December 2026 with Dragonfly 2.2.1, Valkey 9.2.2 and Redis 8.12.2, four clients and 14 kinds of keys. Each time
all 12,000 answers were those of a server that had the data from the start, 1,682 to 6,233 of them given while the data still
came, and at the end 211,946 keys were compared without a difference.

While the data comes:

- `KEYS`, `SCAN` and `DBSIZE` show what has arrived. `SWAPDB`, `REPLICAOF`, `SORT` with patterns and scripts that use keys
  they did not name are refused.
- If the old server does not answer, commands for keys that are here go on. The others get an error after `repl-timeout`, and
  Densor tries again. `takeover_last_error` in `INFO replication` has the reason.
- The old server keeps what it had when you moved. To return, let it follow Densor after `done`
  (`replicaof 10.0.0.6 6379` at Valkey, Redis or Dragonfly), and change the address back.

It was not tried with ElastiCache, MemoryDB or Redis Cloud yet, and not over TLS.

## What comes next

### A cluster

One Densor process can hold what several primaries hold, and it knows no `CROSSSLOT` error. Your application keeps its
client: with `cluster-enabled yes` Densor and its replicas answer clients in cluster mode, and the primary has all slots.
`CLUSTER FAILOVER` moves the role to a replica. Tried with redis-py 8.2.1 and ioredis 6.2.0, which counted while the roles
changed four times. No answer was lost and none came out of order.

What is missing is the way over: Densor cannot follow or take over all primaries of a cluster at once yet. That is next.

### Garnet and Kvrocks

Both refuse `PSYNC` and write files of their own. Kvrocks gives its values with `DUMP`, but the whole way was not tried yet.
Garnet does not, so Densor has to read them type by type. That is next.

### Memcached

The text protocol of Memcached on a port of its own, so that the application changes nothing, and `lru_crawler metadump` to
bring over what is in the cache.

### Products with a protocol of their own

Here the application changes, and we want that to be a line of configuration wherever a standard exists:

- **Hazelcast, Apache Ignite:** applications that use them through Spring Cache, JCache or Hibernate change the provider to
  one that speaks to Redis, such as [Redisson](https://github.com/redisson/redisson). Maps with entry processors, SQL and
  compute jobs have no counterpart here.
- **Aerospike:** a record with its bins becomes a hash. The code that reads and writes it changes. A reader for the files of
  `asbackup` brings the data.
- **ScyllaDB:** only where it is used as a key-value store. There is no CQL here and none is planned.

## What does not come over

Values of modules: JSON documents, vectors, time series and Bloom filters of Redis 8 or Redis Stack. Densor refuses a file
or a copy that holds one and names it, instead of leaving it out.

What a module keeps beside the keys, such as the definition of a search index, is left out, and the log says so. The official
image of Redis 8 loads five modules. It was tried with 8.12: all keys come over and go back, also when there is an index.
Valkey 9.2.2 does not start with a file from such a server.
