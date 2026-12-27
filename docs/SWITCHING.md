# Switching to Densor

Your client library, your commands and your data stay. The address in your configuration changes.

Everything called "works" on this page was tried on 27 December 2026 with the real program of the other side: 1,504 keys of
every type, copied while it ran, compared one by one, then changed and compared again. The list of commands and the
differences are in [COMPATIBILITY.md](COMPATIBILITY.md).

| You run | The way over | Who stands still | The way back |
|---|---|---|---|
| [Redis 5.0, 6.2, 7.0, 7.4 and 8.12](#redis-valkey-redict-keydb) | works, while it runs | nobody | works, while it runs |
| [Valkey 8.1 and 9.2](#redis-valkey-redict-keydb) | works, while it runs | nobody | works, while it runs |
| [Redict 7.3](#redis-valkey-redict-keydb) | works, while it runs | nobody | works, while it runs |
| [KeyDB 6.3](#redis-valkey-redict-keydb) | works, while it runs | nobody | works, while it runs |
| [Dragonfly 2.2](#dragonfly) | works, with a file | writes, while the file is written and read | works, while it runs |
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
Valkey 9.2.2 at 10.0.0.5:6379, 252,401 keys

Commands   20 different ones used since its start, 2 missing
           here: readonly (1 call), hotkeys|get (1 call)
Data       string 78%, hash 15%, list 1%, zset 1%, set 1%,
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

```sh
# 1. Densor copies and follows. Add --masterauth, --masteruser or --tls-replication if your server asks for them.
densor-server --port 6380 --replicaof 10.0.0.5 6379

# 2. When master_link_status is up, Densor takes over. Send your application to the new address.
valkey-cli -p 6380 replicaof no one

# 3. The old server follows Densor, so that you can return at any time.
valkey-cli -h 10.0.0.5 -p 6379 replicaof 10.0.0.6 6380
```

Between steps 2 and 3 both servers take writes. Writes that still reach the old one are lost at step 3, so send the
application over first, or stop writes on the old server with `CLIENT PAUSE 5000 WRITE` just before step 2.

To return, do the same in the other direction: `replicaof no one` on the old server, and the application back to its
address.

**Older servers get files they can read.** Redis 5.0 to 7.0 and KeyDB do not understand the files of today. They say
nothing about it, they leave and ask again. Densor notices and writes the next copy in the older form. With much data set
`rdb-save-version 9` (Redis 5.0 to 6.2) or `10` (Redis 7.0) before, and the first copy fits.

**Redis and Valkey have grown apart.** Redis 8.12 does not start with a file of Valkey 9.2. Valkey 9.2 does not start with a
file of Redis 8.12, and cannot follow it either. Densor reads the files of both, and both can follow it.

**Sentinel** goes on as it is. Densor answers as Redis does, and Sentinels of Valkey 7.2 put a replica in the place of a
dead primary in all 221 checks of their own test suite.

**Files work too.** Densor starts with the `dump.rdb` or the `appendonlydir` of your server in its folder, and writes both
in the same form.

## Dragonfly

Dragonfly does not serve replicas of other makers, and follows them itself. So the way to Densor goes through a file, and
the way back does not.

```sh
redis-cli -h old client pause 60000 write          # writes wait
redis-cli -h old save rdb                          # Dragonfly writes dump-DATE.rdb into its folder
densor-server --port 6380 --dbfilename dump-DATE.rdb
```

The way back while Densor runs:

```sh
redis-cli -h old replicaof 10.0.0.6 6380           # Dragonfly follows Densor
```

## Managed services

They keep the commands a replica needs to themselves: ElastiCache
[lists](https://docs.aws.amazon.com/AmazonElastiCache/latest/dg/SupportedCommands.html) `psync`, `sync`, `replicaof` and
`migrate` as unavailable. What they offer is a file:

- **ElastiCache** [exports a backup](https://docs.aws.amazon.com/AmazonElastiCache/latest/dg/backups-exporting.html) as
  `.rdb` files to S3.
- **Redis Cloud** [exports a database](https://redis.io/docs/latest/operate/rc/databases/back-up-data/) in RDB format,
  one file for each shard. Free plans cannot.

Densor loads such a file at its start. We have not tried it with a file from these two services yet. What changed between
the export and the switch is missing, which is fine for a cache. For everything else see the next part.

## What comes next: change the address first, the data follows

Replicas and files depend on what the old server allows. The next step needs nothing but its normal commands:

```sh
densor-server --port 6379 --takeover old-server:6379      # not built yet
```

Your application uses Densor from the first second. A key that is not here yet is fetched from the old server at the moment
somebody asks for it, and the rest comes in the background. Every change also goes to the old server, so it stays complete
and you can return by changing the address back. That works with everything that speaks the Redis protocol: Dragonfly,
Garnet, Kvrocks, ElastiCache, MemoryDB, Redis Cloud, and clusters.

### A cluster

One Densor process can hold what several primaries hold, and it knows no `CROSSSLOT` error. It cannot follow all primaries
of a cluster at once yet. That comes together with the answers that clients in cluster mode expect, so that the
application keeps its client.

### Garnet and Kvrocks

Both refuse `PSYNC` and write files of their own. Their keys come over with `--takeover`.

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
