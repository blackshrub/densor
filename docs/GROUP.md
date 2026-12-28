# Zero-Loss Failover

Three servers form a group and watch each other. One of them leads and takes the changes. An `OK` means that a second server has the change
too. When the leader goes, another server leads with everything that was answered. Nothing has to run beside them: no
Sentinel, no ZooKeeper, no etcd.

## Start it

The same setting on all three:

```sh
densor-server --group "10.0.0.1:6379 10.0.0.2:6379 10.0.0.3:6379"
```

Each server finds itself in the list. A new group gets its first leader when all three are there. To bring data along, put
your `dump.rdb` into the folder of one of them and leave the others empty.

The servers talk over their normal port. Protected mode refuses other machines as long as there is no password, so give the
servers a user of their own. In the settings of all three:

```
user friend on >a-long-password +psync +replconf +ping +group
primaryuser friend
primaryauth a-long-password
```

`tls-replication yes` encrypts what they say to each other. The list then has the ports of `tls-port`.

Three servers can lose one, five can lose two.

## Bring a running server along

A group cannot follow another server yet. So one Densor follows the old server first, and becomes a group after that:

```sh
# On 10.0.0.1. It copies the old server, 10.0.0.5, and keeps up with it.
densor-server --replicaof "10.0.0.5 6379" --save "3600 1"

# The old server hands the writes over once Densor has all of them, and follows Densor from then on.
valkey-cli -h 10.0.0.5 failover to 10.0.0.1 6379 timeout 5000

# On 10.0.0.2 and 10.0.0.3. They wait for the first one.
densor-server --group "10.0.0.1:6379 10.0.0.2:6379 10.0.0.3:6379"

# On 10.0.0.1: end it with SIGTERM, which writes all data into a file, and start it again with the same list.
densor-server --group "10.0.0.1:6379 10.0.0.2:6379 10.0.0.3:6379" --save "3600 1"
```

Writers wait for this one restart. Tried with Valkey 9.2.2 and four clients that wrote all the time, also while the first
leader was killed afterwards: 145,000 acknowledged writes, none lost, none twice. [SWITCHING.md](SWITCHING.md) has the first two
steps for other servers.

## What it promises

- A change counts once more than half of the servers have it. The answer waits for that, and nobody sees the change before.
- Each new leader has every change that counted.
- `MULTI`, scripts and commands with several keys count as a whole, whatever keys they use. The whole group has one stream of
  changes, where a cluster has one for each shard.
- The leader never gives an answer that is older than one that came before, even when it stood still for a while or lost its
  network and does not know that another one leads. A follower answers with what counted, sometimes a moment behind.

"Has it" means in the memory of more than half of the servers. With `appendfsync always` it means on their disks, and then all
of them may lose their power at the same moment.

A connection that ends before its answer came leaves the question open whether the change counts. That is so with every
database, and your application handles it already if it handles lost connections.

## How clients find the leader

| Your client | What it needs |
|---|---|
| knows Sentinel | the three servers as its Sentinels, with their normal port, and the name `mymaster`. `group-name` changes the name and takes several |
| knows clusters | `cluster-enabled yes` on the servers, and any of them as the first address |
| stands behind a load balancer | a check of `/leader` on the port of [`http-port`](MONITORING.md), which says 200 at the leader and 503 elsewhere |
| knows none of that | one address after the other: a follower answers changes with `READONLY` |

Every server answers `SENTINEL GET-MASTER-ADDR-BY-NAME`, `MASTERS`, `REPLICAS`, `SENTINELS` and `CKQUORUM`, and sends
`+switch-master` to those who listen. A user with few rights needs `+sentinel` and the channel `&+switch-master` for that. If
the servers have a password, set it for the Sentinels in your client as well. Tried with redis-py 8.2.1 and ioredis 6.2.0:
each counted while the leader changed four times, and every answer was the one before plus one.

## What happens when

| | |
|---|---|
| a follower goes | Nothing. When it is back, it gets what it missed |
| the leader goes, stands still or loses its network | Changes wait. After `group-patience`, one second unless you change it, the others choose the next leader, and the changes that waited go there or get `READONLY` |
| two of three are gone | Changes wait for twice that time, then get the error `MASTERDOWN`. What counted can still be read, unless you set `replica-serve-stale-data no` |
| all are gone and come back | Two of them are enough when they ended in order or run with `appendfsync always`. Otherwise the group waits for the third, because it might be the only one that has a change that counted |
| two servers come with different data at the first start | Nobody leads, and both write into their log what to do |
| a server comes with data of its own to a group that has data | It takes the data of the group. Its own files stay, with `.before-group-` in their names |

## Planned changes of the leader

`SHUTDOWN` and `SIGTERM` hand the role over before the server ends, so an upgrade is: replace the program and restart one server
after the other. `FAILOVER` at the leader and `SENTINEL FAILOVER mymaster` or `CLUSTER FAILOVER` at any server do the same without
an end. Changes wait for some milliseconds, and nothing that was answered is lost.

## Other servers

**The same address, a new machine:** start Densor there with an empty folder. It takes no part in decisions until it has
everything.

**Another list:** give each server the new list and restart one after the other. One address may be added, removed or replaced
at a time, and a server refuses to start when more than that has changed.

**A backup:** the file `densor-group` belongs to one server and says what it promised to the others. Leave it out when you bring a
folder back to begin a new group with it.

## Look at it

`GROUP INFO` shows who leads and how far each server is, and `INFO group` has the same. [`/metrics`](MONITORING.md) has
`densor_group_leads`, `densor_group_has_leader`, `densor_group_member_up` and the ends of the stream. The most useful alert:

```yaml
- { alert: NobodyLeads, for: 10s, expr: sum(densor_group_leads) != 1 }
```

## What it costs, and where it ends

- An answer that depends on a change takes one way to another server and back longer. Requests of other clients go on
  meanwhile, so the servers do not wait.
- Every server has all data. A group makes your data safe, it does not make room for more of it.
- A leader that is cut off keeps the changes that nobody confirmed until it hears from the others. Then it takes a whole copy.
- Replicas that are not in the list may follow the leader. They see changes before these count.
- The [mirror](SWITCHING.md#mirror-back) that keeps old servers up to date runs on a single server only. For a group it is next.
- Each server measures short times with its own clock. The clocks need not show the same time, but they have to go on: a
  virtual machine that is paused without its clock showing that can give an old answer for the rest of `group-patience`.
- Two to nine servers are possible. An even number survives no more than the odd number below it.

## How it is tested

The rules are a crate of their own, [`densor-group`](../crates/group), without a clock, a network or a disk. A simulation
drives it through days on which messages get lost and come twice, servers die, stand still and lose their disk, and compares
each answer with what must be there:

```sh
DAYS=20000 cargo test --release -p densor-group
```

The second test takes three real servers, each in a network of its own, kills them, stops them and cuts their network in one or
both directions while clients write. Then it looks for each answered change:

```sh
bench/faults.sh densor --seconds 300 --faults kill,stop,cut,mute,deaf
bench/faults.sh valkey --seconds 300 --faults kill,stop,cut,mute,deaf
```

Five minutes of that on a [rented machine](../bench/results/2026-12-28), each with about eleven faults. All servers had the same
faults at the same times:

| | Acknowledged writes | Of them lost | Longest outage |
|---|--:|--:|--:|
| **Densor**, a group of three | 3,638,271 | **0** | **1.5 s** |
| Redis 8.12, default settings, with Sentinels | 3,831,356 | 19% | 3.2 s |
| Valkey 9.2, default settings, with Sentinels | 3,665,874 | 8.6% | 3.8 s |
| KeyDB 6.3, default settings, with Sentinels | 3,564,831 | 5.2% | 3.7 s |
| Redict 7.3, default settings, with Sentinels | 3,846,795 | 4.7% | 3.2 s |
| Redis with `min-replicas-to-write 1` | 1,836,239 | 2.2% | 21 s |
| Valkey with `min-replicas-to-write 1` | 2,549,239 | 6.7% | 15 s |
| Redis with that and `WAIT 1` after each write | 1,513,445 | 0 | 16 s |
| Valkey with that and `WAIT 1` after each write | 1,375,285 | 0 | 21 s |

Most of what Redis lost, 622,159 of 726,233 writes, went in one of the five minutes. The outage is the median of the longest
one in each minute.
