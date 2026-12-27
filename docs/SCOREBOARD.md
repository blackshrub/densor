# Scoreboard

Where Densor stands against Redis, Valkey, Dragonfly, KeyDB, Garnet, Redict, Kvrocks, Memcached and Pogocache, aspect by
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
Of 41 lines Densor is ahead in 23, level in 6 and behind in 12.

### Requests per second, values of 100 bytes

More is better.

| | Against the best | Densor | Redis | Valkey | Dragonfly | KeyDB | Garnet | Redict | Kvrocks | Memcached | Pogocache |
|---|---|--:|--:|--:|--:|--:|--:|--:|--:|--:|--:|
| one at a time | tie | 1.63M | 1.14M | 991k | 987k | 663k | 1.01M | 511k | 604k | 1.33M | 1.65M |
| 16 at once | **ahead** 1.46x | **15.03M** | 2.13M | 1.57M | 3.42M | 1.08M | 7.92M | 1.08M | 1.14M | 5.87M | 10.31M |
| 16 at once, only writes | **ahead** 1.51x | **13.95M** | 1.81M | 905k | 3.12M | 825k | 7.97M | 914k | 473k | 1.15M | 9.22M |
| 16 at once, some keys much more often | **ahead** 1.39x | **16.10M** | 2.22M | 1.72M | 3.60M | 1.24M | 9.32M | 1.41M | 1.46M | 7.08M | 11.56M |
| 16 at once, all read one key | **ahead** 2.22x | **18.91M** | 2.88M | 2.23M | 1.64M | 1.74M | 8.54M | 2.03M | 2.59M | 1.86M | 1.10M |
| 16 at once, one key, half of them writes | **ahead** 1.09x | **3.98M** | 2.01M | 1.35M | 1.27M | 1.40M | 3.64M | 1.69M | 318k | 1.08M | 731k |

### Requests per second, values are JSON records

More is better.

| | Against the best | Densor | Redis | Valkey | Dragonfly | KeyDB | Garnet | Redict | Kvrocks | Memcached | Pogocache |
|---|---|--:|--:|--:|--:|--:|--:|--:|--:|--:|--:|
| one at a time | behind 1.15x | 1.38M | 1.12M | 996k | 945k | 625k | 1.00M | 473k | 518k | 1.36M | **1.59M** |
| 16 at once | **ahead** 1.16x | **9.84M** | 2.10M | 1.60M | 2.92M | 945k | 6.83M | 928k | 787k | 5.30M | 8.47M |

### Milliseconds for a request at an even rate

Less is better.

| | Against the best | Densor | Redis | Valkey | Dragonfly | KeyDB | Garnet | Redict | Kvrocks | Memcached | Pogocache |
|---|---|--:|--:|--:|--:|--:|--:|--:|--:|--:|--:|
| 100,000 requests a second, median | tie | 0.013 | 0.024 | 0.017 | 0.022 | 0.018 | 0.015 | 0.016 | 0.024 | 0.014 | 0.014 |
| 100,000 requests a second, 99% took less | **ahead** 1.06x | **0.018** | 0.034 | 0.027 | 0.030 | 0.024 | 0.022 | 0.030 | 0.044 | 0.018 | 0.018 |
| 100,000 requests a second, 99.9% took less | **ahead** 1.05x | **0.019** | 0.040 | 0.195 | 0.037 | 0.101 | 0.026 | 0.170 | 0.057 | 0.021 | 0.020 |
| 300,000 requests a second, median | **ahead** 1.08x | **0.013** | 0.026 | 0.019 | 0.024 | 0.035 | 0.015 | 0.087 | 0.033 | 0.014 | 0.014 |
| 300,000 requests a second, 99% took less | tie | 0.019 | 0.045 | 0.042 | 0.040 | 831 | 0.021 | 0.154 | 0.077 | 0.021 | 0.019 |
| 300,000 requests a second, 99.9% took less | tie | 0.022 | 0.059 | 0.209 | 0.052 | 847 | 0.028 | 0.299 | 0.120 | 0.024 | 0.022 |
| 1,000,000 requests a second, median | **ahead** 1.09x | **0.017** | 0.097 |  |  |  | 56 |  |  | 0.018 | 0.019 |
| 1,000,000 requests a second, 99% took less | behind 797x | 31 | 0.225 |  |  |  | 98 |  |  | 0.274 | **0.038** |
| 1,000,000 requests a second, 99.9% took less | behind 1705x | 81 | 0.441 |  |  |  | 113 |  |  | 0.426 | **0.048** |

### Processor time for a request, microseconds

Less is better.

| | Against the best | Densor | Redis | Valkey | Dragonfly | KeyDB | Garnet | Redict | Kvrocks | Memcached | Pogocache |
|---|---|--:|--:|--:|--:|--:|--:|--:|--:|--:|--:|
| one at a time | tie | 4.85 | 6.79 | 7.35 | 8.08 | 12 | 7.54 | 16 | 13 | 5.93 | 4.81 |
| 16 at once | **ahead** 1.46x | **0.529** | 1.40 | 5.11 | 2.30 | 7.35 | 0.936 | 7.38 | 6.91 | 1.29 | 0.774 |
| 16 at once, only writes | **ahead** 1.51x | **0.572** | 1.38 | 8.84 | 2.54 | 9.66 | 0.932 | 8.75 | 17 | 6.08 | 0.867 |
| 16 at once, some keys much more often | **ahead** 1.40x | **0.493** | 1.33 | 4.64 | 2.18 | 6.41 | 0.801 | 5.65 | 5.39 | 1.08 | 0.688 |
| 16 at once, all read one key | **ahead** 2.22x | **0.420** | 1.13 | 3.59 | 1.56 | 4.58 | 0.934 | 3.93 | 3.09 | 3.76 | 7.25 |
| 16 at once, one key, half of them writes | behind 1.38x | 1.88 | **1.36** | 5.93 | 1.81 | 5.70 | 2.19 | 4.71 | 6.18 | 5.61 | 11 |

### Bytes of memory for each record

Less is better.

| | Against the best | Densor | Redis | Valkey | Dragonfly | KeyDB | Garnet | Redict | Kvrocks | Memcached | Pogocache |
|---|---|--:|--:|--:|--:|--:|--:|--:|--:|--:|--:|
| random value of 64 bytes | behind 1.31x | 112 | 140 | 118 | 131 | 182 | 641 | 158 | **86** | 161 | 133 |
| JSON event of about 480 bytes | **ahead** 1.27x | **151** | 587 | 583 | 525 | 620 | 1,575 | 601 | 192 | 639 | 574 |
| JSON record of about 150 bytes | behind 1.12x | 203 | 237 | 220 | **182** | 279 | 2,529 | 249 | 216 | 280 | 225 |
| hash with 8 fields | **ahead** 1.20x | **103** | 253 | 253 | 258 | 303 | 2,753 | 271 | 123 |  |  |
| member of a sorted set | **ahead** 1.34x | **31** | 42 | 51 | 58 | 75 | 400 | 72 | 103 |  |  |
| name in one large set | **ahead** 1.42x | **41** | 58 | 63 | 67 | 78 | 114 | 60 | 61 |  |  |
| JSON event in one long list | **ahead** 1.83x | **136** | 499 | 497 | 576 | 500 | 608 | 498 | 250 |  |  |
| connection that does nothing | behind 16x | 1,201 | 3,684 | 1,364 | 16,078 | 13,695 | 33,823 | 2,043 | 3,562 | 682 | **74** |

### Longest wait of other clients, milliseconds

Less is better.

| | Against the best | Densor | Redis | Valkey | Dragonfly | KeyDB | Garnet | Redict | Kvrocks |
|---|---|--:|--:|--:|--:|--:|--:|--:|--:|
| nothing else happens | tie | 0.156 | 1.22 | 0.199 | 0.206 | 2.53 | 0.160 | 1.46 | 0.287 |
| `KEYS` over 5 million keys | behind 2591x | 359 | 363 | 311 | 0.186 | 5.67 | **0.139** | 316 | 0.316 |
| `DEL` of a sorted set with 2 million members | behind 1.12x | 0.091 | 4.46 | 0.280 | 54 | 387 | **0.081** | 346 | 0.723 |
| `ZUNIONSTORE` of two sets with 500,000 members | behind 10x | 839 | 261 | 330 | 363 | 582 | **83** | 569 | 1,438 |
| `SMEMBERS` with 1 million names | behind 80x | 50 | 85 | 130 | 59 | 171 | **0.628** | 96 | 231 |
| a Lua script that counts to 100 million | behind 4.85x | 2,679 | 1,025 | 1,023 | 754 | 1,043 |  | 1,023 | **552** |
| 1 million keys end at the same moment | **ahead** 2.11x | **0.151** | 27 | 28 | 3.56 | 42 | 0.318 | 29 | 1.27 |
| `BGSAVE` | **ahead** 12x | **0.126** | 15 | 16 | 1.49 | 24 |  | 136 |  |
| `BGREWRITEAOF` | **ahead** 116x | **0.128** | 15 | 15 |  | 20 |  | 299 |  |
| `FLUSHALL` | **ahead** 1.18x | **0.165** | 0.218 | 0.261 | 127 | 2,346 | 0.239 | 1,869 | 0.195 |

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
