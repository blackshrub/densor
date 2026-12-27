# Scoreboard

Where Densor stands against Redis, Valkey, Dragonfly, KeyDB, Garnet, Redict, Kvrocks, memcached and Pogocache, aspect by
aspect. Aerospike, Hazelcast, Apache Ignite and ScyllaDB follow.

- A line needs a test that anybody can run again, and numbers for both sides. Without that it is listed under "Open" and
  nobody claims it.
- `bench/score.py` computes the state of a line from the raw data. Ahead or behind means a difference of more than 5% from the
  best of the others, anything closer is a tie. The best is another server on almost every line, so being ahead on a line
  means being ahead of all of them.
- A change that turns "ahead" into "behind" is not merged.

## Measured

`bench/setup.sh` and `bench/all.sh` repeat all of it on a fresh machine, see [bench/README.md](../bench/README.md).

<!-- measured -->
The first complete run on a rented machine without other work has not been published yet. A shorter race of 27 December 2026
ran on a machine that did other work at the same time: [numbers and raw data](../bench/results/2026-12-27).
<!-- /measured -->

## Shown by a test in this repository

`cargo test --release -p densor-server --test server NAME` runs one of them.

| What | Test |
|---|---|
| Every write that was answered is there after `kill -9`, with the log written once a second | `answered_writes_survive_a_kill` |
| Primary and replica swap their roles under load, and nothing that was answered is lost | `a_planned_failover_loses_nothing` |
| A replica whose connection was cut ten times goes on without a new full copy, and holds the same data | `a_replica_goes_on_after_cuts` |
| Counters move to another server with `MIGRATE` while clients count them up, without a wrong number | `keys_that_change_move_whole` |
| The log can be switched on under load, and the file then holds what the memory holds | `log_begins_under_load` |
| Clients that write as fast as they can stay below the limit for memory | `memory_stays_below_the_limit` |
| Data that fits only when it is packed gets packed first, and no key is thrown away | `what_fits_packed_stays` |
| After packing the process gets smaller too, not only the number in `INFO` | `the_process_gets_smaller_too` |
| A script that never ends does not stop `PING`, and can be ended | `a_script_and_a_new_log_keep_nobody_waiting` |
| New certificates are used without a restart, and the connections of before stay | `new_certificates_need_no_restart` |

## Compatible with Redis and Valkey

| What | State |
|---|---|
| The tests of Valkey 7.2.17, without those for the cluster and for C modules: 3,312 pass, 72 fail. Most of the failures look at the inside of the original: its child process for saving, its buffers, its encodings | the list of skipped and failed tests with reasons is still to be written |
| The tests of Sentinel that come with Valkey 7.2.17, with real Sentinels and Densor servers | all 221 pass |
| 368 of the 425 commands and subcommands of Valkey 9.2.2 | most of the missing ones belong to the cluster |
| Replication with Valkey 9.2.2 and Redis 8.12.2 in both directions | same `DEBUG DIGEST` on both sides, script still to be published |

## Open

In this order. These have no test for both sides yet, or no result that may be called one:

- Cluster: joining a cluster of Redis or Valkey, and leaving it again.
- Speed, memory and behaviour against Aerospike, Hazelcast, Apache Ignite and ScyllaDB.
- Hit rate with the requests of real caches and the same limit for memory.
- Time until a replica takes over when its primary dies, and writes that are lost then.
- Scripts that run on many cores at once.
- The load on another machine, over a real network.
- 72 hours of load with failures on purpose.
- An audit by people from outside.
