# 27 December 2026

Densor `383d00d` against nine other servers, on a machine that was rented for this and did nothing else. This was the first run,
with 41 lines. [The second one](../2026-12-27-2) of the same day has 62 and is the one in [docs/SCOREBOARD.md](../../../docs/SCOREBOARD.md).

| | |
|---|---|
| Machine | bare metal, 2 x Intel Xeon Gold 6336Y (24 cores each, 2.4 GHz), 128 GB of memory, 2 x 1 TB NVMe |
| System | Ubuntu 24.04.5, Linux 6.8.0-139, details in [facts.txt](facts.txt) |
| Server | 8 threads on cores 0 to 7 |
| Load | 32 threads with 256 connections in all, on other cores of the same processor. No network card is part of any result |
| Data | 1 million keys, values of 100 random bytes, 1 of 10 requests writes unless a test says otherwise. `json`: real events of GitHub |
| Time | 5 seconds for each test and 10 for `steady`, 3 rounds for `race`, 2 for `json`, `steady` and `pause`. The tables show medians |
| Persistence | off for all of them. Kvrocks always writes to disk |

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

`bench/setup.sh` and then `bench/all.sh FOLDER race steady json memory pause` repeat it. `bench/score.py` makes the table.

## Read this with it

- **Load and server shared one machine**, on separate cores. That is fast for everybody and says nothing about a network.
- **A million requests a second:** two of eight threads of Densor sat on one core at times, and the slowest requests took 31 ms and
  more. The cause is found and repaired in `16b57ed`, which is not measured on this machine yet.
- **`pause`:** a slow command delayed all other clients of Densor. Since `5a31726` it delays the client that sent it. That is not
  measured on this machine yet either, so the scoreboard shows the old numbers.
- **Not run in this round:** restart, `kill -9`, a full cache, encrypted connections, a log on disk, one to 24 threads, and
  `memtier_benchmark` as a second load generator. They follow with the next round.
- Empty cells: Memcached has no hashes, lists or sets, and at a million requests a second only servers that keep up are listed.
