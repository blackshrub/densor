# Switching to Densor

This is Reversible Migration, step by step. Your client library, your commands, your settings file and your data stay. The address in your configuration changes.

Everything called "works" on this page was tried on 27 and 28 December 2026 with the real program of the other side: all types
of data, copied while it ran, and every key compared, on the way over and on the way back. You can repeat it with the server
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
| [Kvrocks 2.17](#garnet-and-kvrocks) | works, while it runs | writes, until your application has the new address | works, while it runs |
| [Garnet 2.2](#garnet-and-kvrocks) | works, while it runs | writes, while you change the address | works, while it runs |
| [A cluster of Redis or Valkey](#a-cluster) | works, while it runs | writes, until your application has the new address | works, while it runs |
| [Memcached 1.5.6 to 1.6, one server or a pool](#memcached) | works, while it runs | nobody | works, with a file |
| [Amazon ElastiCache, Redis Cloud](#managed-services) | with an exported `.rdb` file | writes, while it is exported and read | with a file |
| [Hazelcast, Ignite, Aerospike, ScyllaDB](#products-with-a-protocol-of-their-own) | planned, and the application changes | | |

## Preflight Check

```sh
densor-server --check 10.0.0.5:6379                # --user NAME, --pass and --tls as your server needs them
```

This connects to the server you have, reads for some seconds and changes nothing there. For a Valkey with a million JSON events
it took [1.2 seconds](../bench/results/2026-12-28/check.txt):

```
Valkey 9.2.2 at 10.0.0.5:6379, 1,000,000 keys

Commands   4 different ones used since its start, all of
           them work here
Data       string 100%, all of the 20,001 tried can move
Memory     556 bytes a key there, 158 here
           531 MB there becomes 151 MB
           (estimated from 20,001 of your 1,000,000 keys,
           repeated with other names. In use there with
           everything: 548 MB)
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

It was tried with Redis 8.12, Valkey 9.2, Dragonfly 2.2, Garnet 2.2 and Kvrocks 2.17.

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

As long as no password is set, Densor answers only programs on its own machine. For others give it the password of your server
with `--requirepass`, or its [settings file](#redis-valkey-redict-keydb).

## Redis, Valkey, Redict, KeyDB

Densor runs on 10.0.0.6 here, and the server you have on 10.0.0.5.

```sh
# 1. Densor starts with a copy of your settings file, copies the data and follows.
densor-server valkey.conf --port 6380 --replicaof 10.0.0.5 6379
valkey-cli -h 10.0.0.6 -p 6380 info replication | grep link      # wait for master_link_status:up

# 2. The old server hands over the writes and follows Densor from now on.
valkey-cli -h 10.0.0.5 -p 6379 failover to 10.0.0.6 6380 timeout 5000

# 3. Change the address in your application.
```

**The settings file stays.** Densor starts with the files that come with Valkey 7.2 and 9.2, Redis 8.12, Redict 7.3 and
KeyDB 6.3, and its log names the lines that have no effect here. Take out `loadmodule` lines, because Densor loads no modules.
A line for something you may count on and Densor does not have, such as `active-replica yes` of KeyDB, ends the start and says
so. If Densor runs on the same machine as your server, start it without the file, or change `dir`, `logfile`, `pidfile` and
`unixsocket` first: two servers must not share them.

**With a password** each side has to know the one of the other. Your settings file brings `requirepass` along. Two lines more
before step 2, and both directions work:

```sh
valkey-cli -h 10.0.0.6 -p 6380 config set masterauth PASSWORD    # or --masterauth at the start, and --masteruser
valkey-cli -h 10.0.0.5 -p 6379 config set masterauth PASSWORD
```

`--tls-replication yes` encrypts the connection between the two.

`FAILOVER` belongs to every one of these servers since Redis 6.2. The old server holds all writes, waits until Densor has
everything, and gives it the role. Then it answers writes with `READONLY`, so an application that still has the old address
sees an error, and no write is lost unseen. If Densor does not catch up within these 5,000 milliseconds, the old server takes
writes again and nothing has changed. `failover abort` does the same at once.

Eight clients wrote while that happened, each its own numbers one after the other:

| Server | Acknowledged writes over | and back | Lost, twice or out of order |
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

**Redis and Valkey have grown apart.** Redis 8.12 does not start with a file of Valkey 9.2. Valkey 9.2 reads what Redis 8.12
writes only with `rdb-version-check relaxed`, and then neither streams nor hash fields that expire. Densor reads the files of
both, and both can follow it: [three ways from Redis 8 to Valkey](https://densor.io/guides/redis-to-valkey/).

**Sentinel** goes on as it is. Densor answers as Redis does, and Sentinels of Valkey 7.2 put a replica in the place of a
dead primary in all 221 checks of their own test suite. A [group of three](GROUP.md) needs no Sentinels: its servers answer
the same questions, so clients that know Sentinel stay as they are. [How a running server becomes a
group](GROUP.md#bring-a-running-server-along).

**Files work too.** Densor starts with the `dump.rdb` or the `appendonlydir` of your server in its folder, and writes both
in the same form.

## Dragonfly

Dragonfly does not serve replicas of other makers, and follows them itself. So there are two ways to Densor, and the way back
is the same for both.

**While it runs:** Densor takes its place and fetches the data, as [described below](#warm-takeover).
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

## Garnet and Kvrocks

Neither lets anybody follow it. Densor [takes its place](#warm-takeover), reads each key by the commands of its type, and sends
every change back from then on:

```sh
# Kvrocks. Its writes wait from here on, until your programs have the new address.
densor-server --port 6379 --dir /data --takeover 10.0.0.5:6666 --mirror 10.0.0.5:6666 --takeover-pause-writes yes

# Garnet cannot keep writes waiting. Stop what writes there, start Densor, and give your programs the new address.
densor-server --port 6379 --dir /data --takeover 10.0.0.5:6379 --mirror 10.0.0.5:6379
```

The way back is `redis-cli -h 10.0.0.6 failover to 10.0.0.5 6666 timeout 5000`, as [for a cluster](#mirror-back).

**Kvrocks**

- It has one database for all numbers of `SELECT`, and its data goes to database 0. With `--single-database yes` all numbers lead
  there too, so a program that uses `SELECT 3` goes on.
- HyperLogLogs, JSON documents, Bloom filters and time series stay behind. Kvrocks gives nobody the contents of a HyperLogLog,
  and Densor has no such modules. The move is `done` when these keys are deleted there.

**Garnet**

- Positions (`GEOADD`) are sorted sets, but Garnet computes their scores in another way. Name the keys and Densor converts them:
  `--garnet-geo-keys 'stores:* riders'`. Until you do, sorted sets that look like positions do not come, and the log says so. If
  none of them is one, give a name that does not exist.
- HyperLogLogs come and count on in Garnet's way. In a Redis they would count their old elements again.
- Sorted sets with members that end by themselves (`ZPEXPIRE`) stay behind.

[Preflight Check](#preflight-check) names all of this for your data before you start.

Tried on 28 December 2026 with both, alone and as clusters of two. [In the last run](../bench/results/2026-12-28/takeover.txt)
eight clients wrote all the time, every key was asked for while the data came, and then the data went back: no acknowledged
write lost, no key different. Repeat it with an empty server of yours:

```sh
bench/switch.py --takeover 127.0.0.1:6666 "densor-server"
```

## A cluster

One Densor takes the place of all primaries. The cluster is 10.0.0.5, 10.0.0.7 and 10.0.0.8 here, and Densor runs on 10.0.0.6.

```sh
# 1. Densor names one or two servers of the cluster and finds the others. From now on writes wait there, and reads go on.
densor-server --port 6379 --dir /data --cluster-enabled yes --takeover-pause-writes yes \
  --takeover 10.0.0.5:6379,10.0.0.7:6379 --mirror 10.0.0.5:6379,10.0.0.7:6379

# 2. Give your application 10.0.0.6:6379 in place of its list of servers. It works at once.

# 3. Everything is here when this says done. From then on the old cluster gets every change.
redis-cli -h 10.0.0.6 info replication | grep -e takeover_state -e mirror_state

# The way back, whenever you want: your application goes on, and moves to the old servers by itself.
redis-cli -h 10.0.0.6 failover to 10.0.0.5 6379 timeout 5000
```

Your client stays in cluster mode, and Densor tells it that one server has all slots. Commands and scripts may use keys of
several slots from then on. How the data comes is described [below](#warm-takeover). Slots may move meanwhile and a primary may
fail: Densor asks the server that has the key now. A replica that becomes the primary takes writes for up to two seconds before
it is told to wait as well, one more reason to be quick with step 2.

Do step 2 soon after step 1. Clients of the old cluster see their writes wait, and most give up after some seconds. If you stop
Densor before step 2, the old cluster takes writes again within 30 seconds, and nothing has changed there.

The old cluster is up to date all the time, and the last command holds the writes until it has the last of them. What Densor
does meanwhile, and when it refuses, stands under [Mirror Back](#mirror-back).

Tried on 28 December 2026 with Valkey 9.2.2 and Redis 8.12.2, three primaries with a replica each, and eight clients that write
all the time, before, meanwhile and after. One primary was killed during the move, and another one before the way back:

| | Acknowledged writes | Lost | Keys compared | Different | All data here after | Longest wait of a write | The way back took |
|---|---|---|---|---|---|---|---|
| Valkey 9.2.2 | 147,414 | 0 | 201,816 | 0 | 3.9 s | 3.0 s | 43 ms |
| Redis 8.12.2 | 168,738 | 0 | 201,816 | 0 | 5.9 s | 4.5 s | 22 ms |

The same with a million keys while 2,500 slots moved to another server: no difference. You can repeat all of it, there and back,
with `bench/switch.py --cluster "valkey-server" "densor-server"`.

## Memcached

Densor has a port that speaks the protocols of Memcached: text, the meta commands and binary. Your client library stays. One
Densor takes the place of a whole pool, and the cache does not start cold: what is not here yet comes from the old servers.

The pool you have is 10.0.0.5 and 10.0.0.8 here, and Densor runs on 10.0.0.6.

```sh
# 1. Densor names every server of the pool. A cache needs a limit, and drops what nobody uses.
densor-server --memcached-port 11211 --protected-mode no \
  --maxmemory 16gb --maxmemory-policy allkeys-lru \
  --takeover memcached://10.0.0.5:11211,10.0.0.8:11211

# 2. Give your application 10.0.0.6:11211 in place of its list of servers.

# 3. Everything is here when this says done. Switch the old servers off and end the mode.
redis-cli -h 10.0.0.6 info replication | grep takeover_state
redis-cli -h 10.0.0.6 config set takeover ""
```

A key that a client wants and that is not here yet is fetched at once, and all others come in the background. Densor asks every
server of the pool for every key, so it does not matter how your client library divides them. Flags and the end of each key
come along.

Memcached asks nobody for a password, so `--protected-mode no` is what you have today: use it only in a closed network. With
`--requirepass` clients log in by SASL (binary protocol) or by the `set` that Memcached knows from its option `-Y`. If your old
servers were started with `-Y`, add `--primaryuser` and `--primaryauth`. `--memcached-tls yes` encrypts the port.

Tried on 28 December 2026 with two servers of Memcached 1.6.47, 500,000 keys and four clients at work. Twice, and none of the
50,568 answers was wrong. At the end every key was compared: value, flags and end were the same. With 200,000 keys the same
came out for 1.6.9, 1.5.22, 1.5.16, 1.5.12 and 1.5.10.
[`bench/switch-memcached.py`](../bench/switch-memcached.py) repeats it with your version. Seven client libraries got the same
answers from both servers: [the list](COMPATIBILITY.md#memcached).

Know before you start:

- Change the address in all applications at the same moment. What somebody still writes to an old server after a key was fetched
  does not come over.
- Did the list of your servers change lately? Then older copies of some keys may still lie at another server. Of two copies the
  one that was used last counts. When the newer one has ended before Densor reads it, the older one comes over. Memcached has
  the same risk each time its list of servers changes.
- A server of the pool that does not answer within a second counts as empty, and Densor asks it again later. The state stays
  `copying` until that server is back or you end the mode.
- What does not fit into `maxmemory` stays where it is, and the state is `full`. Densor packs before it stops, so this comes
  later than you may expect.
- Memcached 1.5.6 leaves some keys out of its list: 31 to 33 of 200,000 in our trial. A cache fills them again. Older versions
  do not have the list in this form, and Densor refuses them.
- With 1.5 a key that two servers hold with different values is left behind, because nothing tells which one is newer. With
  1.6.9 and older, keys with blanks stay behind. Only the binary protocol can write such keys.
- Servers that want a login by SASL cannot be read.

**The way back** uses the tool that comes with Memcached, because Densor lists its keys for it. Empty the old servers first:
they still hold what they had when you left.

```sh
(echo flush_all; echo quit) | nc 10.0.0.5 11211                  # the same for 10.0.0.8
memcached-tool 10.0.0.6:11211 dump > cache.txt
(cat cache.txt; echo quit) | nc 10.0.0.5 11211 > /dev/null       # the same for 10.0.0.8
```

Each server gets everything, and your client library looks for each key at one of them. Tried with 20,001 keys and one server,
and with a pool of two and pymemcache: the same answers and the same ends.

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
which is fine for a cache. For everything else see [the next part](#warm-takeover).

## Warm Takeover

For a server that lets nobody follow it. This needs only its normal commands, such as `SCAN`, `DUMP` and `PTTL`:

```sh
densor-server --port 6379 --dir /data --takeover 10.0.0.5:6379     # --primaryuser and --primaryauth if it wants a login
redis-cli -h 10.0.0.6 info replication | grep takeover             # connecting, copying, done
```

Give it the password that your programs use as well, with `--requirepass` or a copy of your settings file. As long as there is
none, only programs on its own machine are answered.

1. Start Densor like this with an empty folder, and give all programs that write its address at the same moment. What somebody
   still writes to the old server after a key was fetched does not come over. With `--takeover-pause-writes yes` such writes
   wait at the old server for as long as Densor runs with this mode, so a program that you forgot shows itself. If the old
   server is the [mirror](#mirror-back) too, they wait until the move is done. Then who still waits is disconnected.
2. Your application works from the first second. A command that needs a key which is not here yet waits until Densor has
   fetched it. All others come in the background.
3. `takeover_state:done` says that everything is here. The old server is not needed any more. Start Densor without `--takeover`
   from then on.

Tried on 27 December 2026 with Dragonfly 2.2.1, Valkey 9.2.2 and Redis 8.12.2, four clients and 14 kinds of keys. Each time
all 12,000 answers were those of a server that had the data from the start, 1,682 to 6,233 of them given while the data still
came, and at the end 211,946 keys were compared without a difference.

[Memcached](#memcached) works the same way, with one address or a whole pool.

While the data comes:

- `KEYS`, `SCAN` and `DBSIZE` show what has arrived. `SWAPDB`, `REPLICAOF`, `SORT` with patterns and scripts that use keys
  they did not name are refused.
- A key that cannot come is counted in `takeover_keys_refused`, and `takeover_last_error` names one with the reason. Who asks
  for it hears the same. The state stays `copying` until such keys are deleted at the old server.
- If the old server does not answer, commands for keys that are here go on. The others get an error after `repl-timeout`, and
  Densor tries again. `takeover_last_error` in `INFO replication` has the reason.
- If `maxmemory` is reached and the policy may evict every key, the rest stays at the old server and the state is `full`. With
  `noeviction` the copy waits, says so in `takeover_last_error`, and goes on when you raise the limit.
- The old server keeps what it had when you moved. To return, let it follow Densor after `done`
  (`replicaof 10.0.0.6 6379` at Valkey, Redis or Dragonfly), and change the address back.

`--tls-replication yes` encrypts the way to the old server. Tried with Densor on both sides and a login, for the protocol of
Redis and for the one of Memcached. ElastiCache, MemoryDB and Redis Cloud were not tried yet.

## Mirror Back

After the move Densor sends every change to the servers you came from. So they are ready when you want them again, and nothing
that was written meanwhile is missing there. It is for servers that cannot follow another one: a cluster, Garnet, Kvrocks. A
single Redis, Valkey, Redict, KeyDB or Dragonfly [follows Densor](#redis-valkey-redict-keydb) without it.

```sh
redis-cli -h 10.0.0.6 config set mirror 10.0.0.5:6379,10.0.0.7:6379     # or --mirror at the start
redis-cli -h 10.0.0.6 info replication | grep mirror
```

| `mirror_state` | |
|---|---|
| `waiting` | the move is still going on |
| `connecting` | not all old servers answer. They get the changes when they do |
| `copying` | they get everything again. Your application goes on |
| `following` | they get each change as it happens. `mirror_keys_waiting` counts those on their way |
| `refused` | they have keys that did not come from here, so Densor touches nothing. `mirror-overwrite yes` lets it |
| `handed-back` | they have the data again, and this server gives no answers from it |

**Going back** is `failover to HOST PORT timeout 5000`, with one address of the mirror. Writes go on until little is missing
there. Then they wait until everything is there and each old server has taken a write that changes nothing. One that is gone, became a replica or has a full disk gets nothing back.
Then Densor sends the clients of a cluster to the old servers with `MOVED`, tells all others `READONLY` until they have the old
address, and stays that way when it is restarted. If all this takes longer than these 5,000 milliseconds, Densor goes on and
nothing has changed. `failover abort` does the same at once.

`replicaof no one` ends `handed-back`. The old servers have the newer data then, so Densor asks again with `refused` before it
writes there, also when `mirror-overwrite` was on.

- An `OK` does not wait for the mirror. If the machine of Densor breaks down, the old servers miss its last moments. The
  command above loses nothing.
- What an old server does not know, such as hash fields with an end of their own before Redis 7.4 and Valkey 9, does not go
  there. `mirror_keys_refused` counts these keys, `mirror_last_error` names one, and going back needs `force` then.
- After a restart in order Densor goes on where it was. After a crash, or when somebody else wrote to the old servers, it asks
  with `refused`, and `mirror-overwrite yes` sends everything once more.
- Give the old servers the same login as for the take-over: `primaryuser`, `primaryauth` and `tls-replication`.
- Replicas of Densor hear that the data went back, and give no answers from it either.

**In a [group of three](GROUP.md)** give every server the same `mirror`. The old servers get only what the group has confirmed.
When the leader ends, the next one goes on where it was, without a new copy, unless an old server refused some keys. `failover
to` and `replicaof no one` go to the leader, and the others follow. After a stop of the whole group Densor asks with `refused`.

**Tried** on 28 December 2026 with the two clusters [above](#a-cluster) and with single servers: Redis 5.0, 6.2, 7.0 and 8.12,
Valkey 9.2, Redict 7.3, KeyDB 6.3, Dragonfly 2.2 and Kvrocks. Each got 18,000 commands of 30 kinds. Then it took the data back
while eight clients wrote. Of 278,096 acknowledged writes in nine trials none was lost, and no key was different.

A group did the same with these nine and Garnet 2.2. In each trial its leader was killed four times, stopped once and changed by
command once. Of [132,160 confirmed writes](../bench/results/2026-12-28/mirror-group.txt) none was lost, and no key was
different. You can repeat both:

```sh
bench/switch.py --mirror "redis-server" "densor-server"        # or HOST:PORT of an empty server
bench/switch_group.py "redis-server" "densor-server"
```

Garnet knows no streams, and of HyperLogLogs it gets back only those that count in its way. For positions it needs
[`garnet-geo-keys`](#garnet-and-kvrocks).

## What comes next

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
