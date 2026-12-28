# 27 December 2026, second run

Densor `330a0bb` against nine other servers, on a machine that was rented for this and did nothing else. The table with all 62 lines
is in [docs/SCOREBOARD.md](../../../docs/SCOREBOARD.md). [The first run](../2026-12-27) of the same day had 41 of them.

| | |
|---|---|
| Machine | bare metal, 2 x Intel Xeon Gold 6336Y (24 cores each, 2.4 GHz), 128 GB of memory, 2 x 1 TB NVMe |
| System | Ubuntu 24.04.5, Linux 6.8.0-139, details in [facts.txt](facts.txt) |
| Server | 8 threads on cores 0 to 7, in `grow` 1 to 24 threads on as many cores |
| Load | 32 threads with 256 connections in all, on other cores of the same processor. No network card is part of any result |
| Data | 1 million keys, values of 100 random bytes, 1 of 10 requests writes unless a test says otherwise. `json`: real events of GitHub |
| Time | 5 seconds for each test and 10 for `steady`, 5 rounds. The tables show medians |
| Persistence | off, except in `disk`, `kill` and `restart`. Kvrocks always writes to disk |

| Server | Version |
|---|---|
| Redis | 8.12.2 |
| Valkey | 9.2.2 |
| Redict | 7.3.6 |
| KeyDB | 6.3.4 |
| Dragonfly | 2.2.1 |
| Garnet | 2.2.15 |
| Memcached | 1.6.47 |
| Pogocache | 1.3.2 |
| Kvrocks | 2.17.0 |

`bench/setup.sh` and then `bench/all.sh FOLDER` repeat it in about three hours. `bench/score.py` makes the table.

## Read this with it

- **Load and server shared one machine**, on separate cores. That is fast for everybody and says nothing about a network.
- **`keep`, 20 million JSON events and a limit of 2 GB:** Dragonfly is missing, because it answered some of the first writes with
  an error and the load ends then. Not every server stays within the limit it is given: at the end the process of Densor had
  2.2 GB, Valkey 2.6, Redis 3.0 and Pogocache 5.8.
- **`grow`:** KeyDB does not start with 24 threads.
- **`disk` with every write on disk:** Garnet 2.2.15 answers one connection with `--aof --aof-commit-freq 0 --aof-commit-wait`, and none
  any more once eight of them write at once. So it has no number there.
- **`kill`, `kill -9` with a log once a second:** Densor and KeyDB lost nothing in ten tries each, Redis, Valkey and Redict up to 16
  acknowledged writes in one or two of ten. Garnet lost about a third, because it writes its log in the background.
- **`cluster`** is not part of the scoreboard: eight processes of Redis and Valkey as a cluster on the same eight cores, against one
  Densor. See [cluster.txt](cluster.txt).
- Empty cells: Memcached has no hashes, lists or sets, Garnet comes with Lua scripts switched off, and at a million requests a second only
  servers that keep up are listed.
