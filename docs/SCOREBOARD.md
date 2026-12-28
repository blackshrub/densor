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

Two things are wrong with the run of 27 December, and a new one follows:

- Densor served all clients with epoll, the slower of its two ways. The kernel of that machine, Ubuntu's 6.8.0-139,
  refuses the call that io_uring needs. Since de06785 Densor gets along with it, and the log says which way it takes.
- The 75 bytes of Pogocache for a connection that does nothing are our mistake. We started it with its limit of 1,024
  connections, and most of the 5,000 were turned away. It needs more than that.

<!-- measured -->
Of 62 lines Densor is ahead in 35, level in 14 and behind in 13.

### Requests per second, values of 100 bytes

More is better.

| | Against the best | Densor | Redis | Valkey | Dragonfly | KeyDB | Garnet | Redict | Kvrocks | Memcached | Pogocache |
|---|---|--:|--:|--:|--:|--:|--:|--:|--:|--:|--:|
| one at a time | tie | 1.63M | 1.14M | 1.00M | 988k | 666k | 1.02M | 514k | 599k | 1.34M | 1.66M |
| 16 at once | **ahead** 1.45x | **14.90M** | 2.13M | 1.56M | 3.43M | 1.09M | 7.92M | 1.08M | 1.13M | 5.87M | 10.30M |
| 16 at once, only writes | **ahead** 1.50x | **13.83M** | 1.81M | 905k | 3.13M | 845k | 7.95M | 914k | 471k | 1.13M | 9.19M |
| 16 at once, some keys much more often | **ahead** 1.37x | **15.89M** | 2.21M | 1.72M | 3.60M | 1.25M | 9.30M | 1.41M | 1.45M | 7.06M | 11.58M |
| 16 at once, all read one key | **ahead** 2.22x | **18.73M** | 2.90M | 2.24M | 1.64M | 1.75M | 8.44M | 2.04M | 2.50M | 1.72M | 1.56M |
| 16 at once, one key, half of them writes | **ahead** 1.13x | **3.96M** | 2.03M | 1.34M | 1.26M | 1.41M | 3.49M | 1.70M | 318k | 1.04M | 961k |

### Requests per second, values are JSON records

More is better.

| | Against the best | Densor | Redis | Valkey | Dragonfly | KeyDB | Garnet | Redict | Kvrocks | Memcached | Pogocache |
|---|---|--:|--:|--:|--:|--:|--:|--:|--:|--:|--:|
| one at a time | behind 1.16x | 1.37M | 1.12M | 1.00M | 945k | 626k | 995k | 471k | 516k | 1.35M | **1.59M** |
| 16 at once | **ahead** 1.16x | **9.80M** | 2.09M | 1.59M | 2.92M | 945k | 6.81M | 927k | 796k | 5.32M | 8.47M |

### Requests per second, measured with memtier_benchmark

More is better.

| | Against the best | Densor | Redis | Valkey | Dragonfly | KeyDB | Garnet | Redict | Kvrocks | Memcached | Pogocache |
|---|---|--:|--:|--:|--:|--:|--:|--:|--:|--:|--:|
| one at a time | behind 1.07x | 1.51M | 1.15M | 993k | 1.02M | 751k | 1.02M | 630k | 638k | 1.41M | **1.61M** |
| 16 at once | behind 1.13x | 11.04M | 2.49M | 1.82M | 3.82M | 1.44M | 10.10M | 1.53M | 1.25M | 8.03M | **12.50M** |

### Requests per second, all connections encrypted

More is better.

| | Against the best | Densor | Redis | Valkey | Dragonfly | Garnet | Redict | Memcached | Pogocache |
|---|---|--:|--:|--:|--:|--:|--:|--:|--:|
| one at a time | **ahead** 1.15x | **1.28M** | 745k | 688k | 709k | 606k | 442k | 926k | 1.12M |
| 16 at once | tie | 9.70M | 2.39M | 1.79M | 3.08M | 6.79M | 1.33M | 7.00M | 9.84M |
| a new connection for each request | behind 1.28x | 4,226 | 736 | 1,352 | 3,041 | **5,429** | 763 | 5,298 | 3,046 |

### Requests per second with more threads, 16 at once

More is better.

| | Against the best | Densor | Redis | Valkey | Dragonfly | KeyDB | Garnet | Memcached | Pogocache |
|---|---|--:|--:|--:|--:|--:|--:|--:|--:|
| 1 thread | **ahead** 1.32x | **1.39M** | 893k | 846k | 531k | 516k | 685k | 741k | 1.05M |
| 2 threads | **ahead** 1.33x | **2.78M** | 1.30M | 1.22M | 962k | 817k | 1.62M | 1.36M | 2.09M |
| 4 threads | **ahead** 1.31x | **5.58M** | 2.27M | 1.70M | 1.75M | 999k | 3.48M | 2.69M | 4.24M |
| 8 threads | **ahead** 1.31x | **11.11M** | 2.49M | 1.76M | 3.35M | 1.19M | 6.61M | 5.38M | 8.49M |
| 16 threads | **ahead** 1.30x | **20.47M** | 2.35M | 1.70M | 6.02M | 1.20M | 13.14M | 9.13M | 15.77M |
| 24 threads | **ahead** 1.24x | **26.84M** | 2.11M | 1.70M | 7.90M |  | 18.59M | 10.56M | 21.64M |

### Writes per second, each on disk before its reply

More is better.

| | Against the best | Densor | Redis | Valkey | KeyDB | Redict | Kvrocks |
|---|---|--:|--:|--:|--:|--:|--:|
| one at a time, only writes | **ahead** 1.73x | **716k** | 413k | 261k | 185k | 215k | 53k |
| 16 at once, only writes | **ahead** 5.37x | **4.18M** | 779k | 483k | 304k | 375k | 68k |

### Writes per second, on disk within a second

More is better.

| | Against the best | Densor | Redis | Valkey | KeyDB | Garnet | Redict |
|---|---|--:|--:|--:|--:|--:|--:|
| one at a time, only writes | behind 1.06x | 834k | 677k | 541k | 362k | **887k** | 230k |
| 16 at once, only writes | **ahead** 1.48x | **4.55M** | 848k | 679k | 457k | 3.08M | 476k |

### Milliseconds for a request at an even rate

Less is better.

| | Against the best | Densor | Redis | Valkey | Dragonfly | KeyDB | Garnet | Redict | Kvrocks | Memcached | Pogocache |
|---|---|--:|--:|--:|--:|--:|--:|--:|--:|--:|--:|
| 100,000 requests a second, median | tie | 0.014 | 0.024 | 0.016 | 0.022 | 0.018 | 0.014 | 0.020 | 0.024 | 0.014 | 0.014 |
| 100,000 requests a second, p99 | tie | 0.018 | 0.033 | 0.030 | 0.029 | 0.030 | 0.018 | 1,325 | 0.041 | 0.018 | 0.018 |
| 100,000 requests a second, p99.9 | tie | 0.020 | 0.041 | 0.182 | 0.035 | 0.137 | 0.021 | 1,343 | 0.050 | 0.020 | 0.019 |
| 300,000 requests a second, median | tie | 0.013 | 0.026 | 0.019 | 0.024 | 0.031 | 0.015 | 0.089 | 0.030 | 0.014 | 0.014 |
| 300,000 requests a second, p99 | tie | 0.018 | 0.044 | 0.042 | 0.046 | 28 | 0.019 | 0.158 | 0.077 | 0.021 | 0.019 |
| 300,000 requests a second, p99.9 | tie | 0.021 | 0.060 | 0.203 | 0.056 | 85 | 0.023 | 0.324 | 0.137 | 0.026 | 0.022 |
| 1,000,000 requests a second, median | tie | 0.017 | 0.093 | 210 |  |  | 191 |  |  | 0.020 | 0.018 |
| 1,000,000 requests a second, p99 | tie | 0.030 | 0.223 | 276 |  |  | 254 |  |  | 0.283 | 0.030 |
| 1,000,000 requests a second, p99.9 | tie | 0.039 | 0.647 | 282 |  |  | 262 |  |  | 0.430 | 0.039 |

### Processor time for a request, microseconds

Less is better.

| | Against the best | Densor | Redis | Valkey | Dragonfly | KeyDB | Garnet | Redict | Kvrocks | Memcached | Pogocache |
|---|---|--:|--:|--:|--:|--:|--:|--:|--:|--:|--:|
| one at a time | tie | 4.90 | 6.77 | 7.35 | 8.07 | 12 | 7.47 | 16 | 13 | 5.91 | 4.81 |
| 16 at once | **ahead** 1.45x | **0.536** | 1.41 | 5.11 | 2.30 | 7.28 | 0.935 | 7.39 | 6.98 | 1.29 | 0.775 |
| 16 at once, only writes | **ahead** 1.51x | **0.577** | 1.37 | 8.84 | 2.53 | 9.44 | 0.933 | 8.75 | 17 | 6.16 | 0.869 |
| 16 at once, some keys much more often | **ahead** 1.37x | **0.500** | 1.34 | 4.61 | 2.18 | 6.33 | 0.801 | 5.66 | 5.45 | 1.08 | 0.687 |
| 16 at once, all read one key | **ahead** 2.21x | **0.426** | 1.11 | 3.57 | 1.56 | 4.56 | 0.943 | 3.93 | 3.19 | 4.10 | 5.11 |
| 16 at once, one key, half of them writes | behind 1.47x | 1.94 | **1.32** | 5.95 | 1.81 | 5.65 | 2.29 | 4.70 | 6.14 | 5.91 | 8.31 |

### Acknowledged writes that are gone after `kill -9`, for each million, with a log written once a second

Less is better.

| | Against the best | Densor | Redis | Valkey | KeyDB | Garnet | Redict |
|---|---|--:|--:|--:|--:|--:|--:|
| 1 at once | tie | 0 | under 1 | 0 | 0 | 327,685 | 9 |
| 16 at once | tie | 0 | 1 | 2 | 0 | 308,920 | 0 |

### Bytes of memory for each record

Less is better.

| | Against the best | Densor | Redis | Valkey | Dragonfly | KeyDB | Garnet | Redict | Kvrocks | Memcached | Pogocache |
|---|---|--:|--:|--:|--:|--:|--:|--:|--:|--:|--:|
| random value of 64 bytes | behind 1.30x | 104 | 137 | 118 | 131 | 170 | 641 | 157 | **80** | 161 | 134 |
| JSON event of about 480 bytes | **ahead** 1.26x | **134** | 585 | 583 | 525 | 613 | 1,576 | 601 | 169 | 639 | 574 |
| JSON record of about 150 bytes | **ahead** 1.24x | **147** | 237 | 220 | 182 | 292 | 2,529 | 249 | 208 | 280 | 225 |
| hash with 8 fields | **ahead** 1.28x | **98** | 246 | 253 | 258 | 288 | 2,754 | 266 | 126 |  |  |
| member of a sorted set | **ahead** 1.24x | **33** | 41 | 51 | 49 | 74 | 382 | 71 | 104 |  |  |
| name in one large set | **ahead** 1.13x | **43** | 60 | 63 | 48 | 72 | 114 | 54 | 60 |  |  |
| JSON event in one long list | **ahead** 2.32x | **108** | 499 | 497 | 577 | 500 | 609 | 498 | 251 |  |  |
| connection that does nothing | behind 17x | 1,270 | 3,658 | 1,352 | 16,079 | 10,102 | 33,752 | 2,072 | 3,562 | 682 | **75** |

### 20 million JSON records, a limit of 2 GB

More is better.

| | Against the best | Densor | Redis | Valkey | KeyDB | Garnet | Redict | Memcached | Pogocache |
|---|---|--:|--:|--:|--:|--:|--:|--:|--:|
| records that are still there | **ahead** 2.01x | **19.59M** | 3.74M | 3.77M | 3.54M | 4.23M | 3.65M | 3.43M | 9.76M |
| % of requests that find one | **ahead** 2.01x | **97.9** | 18.6 | 18.8 | 17.6 | 21.1 | 18.1 | 17.1 | 48.8 |

### Longest wait of other clients, milliseconds

Less is better.

| | Against the best | Densor | Redis | Valkey | Dragonfly | KeyDB | Garnet | Redict | Kvrocks |
|---|---|--:|--:|--:|--:|--:|--:|--:|--:|
| nothing else happens | behind 1.20x | 0.165 | 1.17 | 0.195 | 0.204 | 2.20 | **0.137** | 1.46 | 0.394 |
| `KEYS` over 5 million keys | behind 2.49x | 0.281 | 363 | 311 | 0.174 | 8.48 | 0.165 | 320 | **0.113** |
| `DEL` of a sorted set with 2 million members | **ahead** 1.32x | **0.127** | 4.41 | 0.268 | 55 | 391 | 0.168 | 348 | 0.327 |
| `ZUNIONSTORE` of two sets with 500,000 members | **ahead** 1.78x | **4.07** | 263 | 326 | 364 | 586 | 7.23 | 570 | 1,461 |
| `SMEMBERS` with 1 million names | behind 28x | 7.44 | 86 | 127 | 60 | 174 | **0.265** | 96 | 256 |
| a Lua script that counts to 100 million | **ahead** 1665x | **0.332** | 1,024 | 1,020 | 739 | 1,033 |  | 1,026 | 553 |
| 1 million keys end at the same moment | **ahead** 1.67x | **0.147** | 27 | 28 | 0.485 | 28 | 0.245 | 42 | 0.620 |
| `BGSAVE` | behind 1.62x | 2.44 | 16 | 16 | **1.50** | 20 |  | 187 |  |
| `BGREWRITEAOF` | **ahead** 91x | **0.169** | 15 | 16 |  | 20 |  | 5,108 |  |
| `FLUSHALL` | **ahead** 1.62x | **0.114** | 0.247 | 0.298 | 126 | 2,350 | 0.244 | 1,892 | 0.185 |

### 10 million keys on disk and back, seconds

Less is better.

| | Against the best | Densor | Redis | Valkey | Dragonfly | KeyDB | Garnet | Redict | Kvrocks |
|---|---|--:|--:|--:|--:|--:|--:|--:|--:|
| from the start of the program to the first answer | behind 4.32x | 1.16 | 4.66 | 6.65 | 1.39 | 7.22 | 2.38 | 8.09 | **0.269** |
| `SAVE` | **ahead** 1.95x | **1.09** | 12 | 13 | 2.13 | 14 | 3.02 | 15 |  |

<!-- /measured -->

## Measured on 28 December

`bench/days.sh` repeats it. Three servers each, and [five minutes](../bench/results/2026-12-28) in which one of them is killed,
stops or loses its network about eleven times a minute. Of these 9 lines Densor is ahead in 8 and level in 1.

### Servers are killed, stand still, are cut off: acknowledged writes that are gone, for each million

Less is better.

| | Against the best | Densor | Redis | Valkey | KeyDB | Redict |
|---|---|--:|--:|--:|--:|--:|
| settings as they come | **ahead** | **0** | 189,550 | 86,116 | 52,234 | 46,891 |
| `min-replicas-to-write 1` | **ahead** | **0** | 21,660 | 66,930 |  |  |
| the same, and `WAIT 1` after each change | tie | 0 | 0 | 0 |  |  |

### The same days: answers that are older than one before, for each million

Less is better.

| | Against the best | Densor | Redis | Valkey | KeyDB | Redict |
|---|---|--:|--:|--:|--:|--:|
| settings as they come | **ahead** | **0** | 207,349 | 257,959 | 156,136 | 139,989 |
| `min-replicas-to-write 1` | **ahead** | **0** | 64,354 | 200,110 |  |  |
| the same, and `WAIT 1` after each change | **ahead** | **0** | 116 | 163 |  |  |

### The same days: longest time without an answer, milliseconds

Less is better.

| | Against the best | Densor | Redis | Valkey | KeyDB | Redict |
|---|---|--:|--:|--:|--:|--:|
| settings as they come | **ahead** 2.09x | **1,510** | 3,153 | 3,752 | 3,749 | 3,214 |
| `min-replicas-to-write 1` | **ahead** 10x | **1,510** | 21,492 | 15,460 |  |  |
| the same, and `WAIT 1` after each change | **ahead** 10x | **1,510** | 15,791 | 21,499 |  |  |

## Shown by a test in this repository

`cargo test --release -p densor-server --test server NAME` runs one of them.

| What | Test |
|---|---|
| Every write that was answered is there after `kill -9`, with the log written once a second | `answered_writes_survive_a_kill` |
| Primary and replica swap their roles under load, and nothing that was answered is lost | `a_planned_failover_loses_nothing` |
| A group of three loses nothing that it answered while its leader is killed again and again | `a_group_keeps_what_it_answered` |
| A leader that stood still while another one took its place gives no old answer | `a_leader_that_stood_still_says_nothing_old` |
| Clients find the leader with the words of Sentinel and of clusters, through planned changes and the end of a leader | `every_server_tells_where_the_leader_is`, `clients_of_a_cluster_find_the_leader` |
| Two of three servers with a log on the disk are enough after all three were killed | `two_servers_know_what_all_three_had` |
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
| The tests of Valkey 7.2.17, without those for the cluster and for C modules: 3,310 pass, 68 fail. Most of the failures look at the inside of the original: its child process for saving, its buffers, its encodings | each one with its reason in [COMPATIBILITY.md](COMPATIBILITY.md) |
| The tests of Sentinel that come with Valkey 7.2.17, with real Sentinels and Densor servers | all 221 pass |
| 404 of the 425 commands and subcommands of Valkey 9.2.2 | twelve of the missing ones belong to its path hash type |
| Moving to Densor and back while eight clients write, with Redis 5.0 to 8.12, Valkey 8.1 and 9.2, Redict, KeyDB, and clusters of Redis 8.12 and Valkey 9.2 | no acknowledged write lost or done twice, every key the same: `bench/switch.py` |
| Kvrocks 2.17, Garnet 2.2, Dragonfly 2.2 and KeyDB 6.3 give their place to Densor while eight clients write, and get the data back | no acknowledged write lost or done twice, every key the same: `bench/switch.py --takeover` |
| A group of three keeps the server it came from up to date and gives it the data back, while six leaders end: Redis 5.0 to 8.12, Valkey, Redict, KeyDB, Dragonfly, Kvrocks, Garnet | 0 of 132,160 confirmed writes lost, every key the same: `bench/switch_group.py` |
| Random requests to Memcached 1.6.47 and to Densor, over its text, meta and binary protocol | the same answers: `bench/memcached.py` |
| Two servers of Memcached give their place to one Densor while four clients work, 500,000 keys | no wrong answer, no differing key: `bench/switch-memcached.py` |

## Open

In this order. These have no test for both sides yet, or no result that may be called one:

- Cluster: joining a cluster of Redis or Valkey, and leaving it again.
- Speed, memory and behaviour against Aerospike, Hazelcast, Apache Ignite and ScyllaDB.
- Hit rate with the requests of real caches and the same limit for memory.
- Speed of writes that a second server confirms, with every number of threads for Redis and `WAIT`.
- 500 million records in one server on a machine with 128 GB, with the memory guard.
- Scripts that run on many cores at once.
- The load on another machine, over a real network.
- 72 hours of load with failures on purpose.
- An audit by people from outside.
