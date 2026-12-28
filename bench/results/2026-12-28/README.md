# 28 December 2026

Densor `16f91b6` on the machine of [the day before](../2026-12-27-2): servers that fail, 100 million records, and moving from
Redis and Valkey and back. [facts.txt](facts.txt) describes the machine.

| File | What | Made with |
|---|---|---|
| `days.tsv`, `days/` | five minutes with about eleven faults each, for ten setups | `bench/days.sh` |
| `big.tsv` | 100 million JSON events: fill, memory, save, start, and every value read again | `bench/big.sh` |
| `switch-redis.txt`, `switch-valkey.txt` | to Densor and back while eight clients write | `bench/switch.py` |
| `mirror-group.txt` | a group of three keeps ten servers up to date while its leaders end, on another machine | `bench/switch_group.py` |
| `takeover.txt` | Kvrocks, Garnet, Dragonfly and KeyDB give their place to Densor and get the data back, on another machine | `bench/switch.py --takeover` |
| `check.txt` | `densor-server --check` on a Valkey with a million events | |

`bench/score.py bench/results/2026-12-28` prints the table for the days.

## 100 million JSON events

| | Memory | Filled in | Saved in | First answer after a start | Wrong values |
|---|--:|--:|--:|--:|--:|
| Densor | 11.3 GB | 14 s | 31 s | 12.7 s | 0 |
| Dragonfly 2.2.1 | 50.2 GB | 21 s | 15 s | 11.8 s | 0 |
| Valkey 9.2.2 | 57.6 GB | 89 s | 244 s | 165 s | 0 |

## Read this with it

- **500 million events did not go well.** The machine has 128 GB. Densor took records in faster than it packed them, and the
  system killed it after 56 seconds. The commit `02b6df3` of the same day repairs that: a server now packs before it takes more
  when the memory of its machine runs out. The run with 500 million will be repeated with it.
- **Where the servers fail**, all setups get the same faults at the same times, drawn from the numbers 1 to 5. A minute can go
  very differently: Redis lost nothing in the fifth one and most of its writes in the third one.
- **Writes that a second server confirms** were measured for speed as well. That table waits for one more run, because Redis with
  `WAIT` depends on the number of its threads more than we had tried.
