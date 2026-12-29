# Product

**For** teams that run Redis, Valkey or a compatible service, split their data over a cluster because one thread is no longer
enough, and pay for memory that mostly holds records which look alike.

**Job.** Take the place of that service without a change in the application, and take away what their cluster was built around.

## What it answers

Each of these lies in the design of the servers people use today, and changing it would mean starting over for them.

| | Elsewhere | Densor | State |
|---|---|---|---|
| 1 | A key belongs to one thread, so data is cut into pieces | One index for all threads. No thread owns a key | works, scripts with writes still take turns |
| 2 | A value is a lump of bytes that is kept in full | The server learns what records have in common and keeps it once | works |
| 3 | `OK` goes out before a second server has the write | Two of three servers hold it before the answer | next |
| 4 | Hundreds of thousands of lines of C between a client and the memory of the server | Parsers and scripts without `unsafe` code, the rest in few and marked places | works, audit from outside missing |
| 5 | The parts that a company needs are sold as another edition | What one team needs in production is open: failover, encryption, rights, audit, all cores and all memory | works |

Speed, memory and reliability are the proof of these answers. They stand on the [scoreboard](docs/SCOREBOARD.md), with the lines
where somebody else is better.

## Rules

A change that breaks one of them is not merged.

1. *Memory.* Values, keys and collections are packed by the server itself. Nobody trains a dictionary, sets a flag or changes a client.
2. *Cores.* Every thread runs commands on the same data.
3. *Open.* The server in this repository is LGPL-3.0, without a licence key or a limit on cores, memory or servers.
4. *Way out.* Files and replication stay readable for Redis and Valkey, so leaving is as easy as coming.
5. *Honest.* A claim needs a test that anybody can run again. What is not built is called not built.

**Out of scope for now.** Vector search, full text search, time series, a module API in C.

## Words

| Word | Meaning |
|---|---|
| store | One numbered database: an index and the log its records live in |
| segment | A part of the index with its own lock |
| record | A key with its value, or with a pointer to a large collection |
| block | 2 MB of records, written from start to end, cleaned as a whole |
| chunk | A piece of a large collection, up to a few kilobytes, that can be packed on its own |
| packed | Compressed with a dictionary the server learned from the data |
| feed | The ordered stream of changes, for the log on disk and for replicas |
| group | Servers that watch each other and all have the same data. One leads, the others follow |
| leader | The server of a group that takes the changes. The others are followers |
| to count | A change counts once more than half of the servers of a group have it |

## Decisions

- 2026-12-26: The name is Densor, from the Latin *densare*, to make dense.
- 2026-12-26: Shared index instead of data divided between threads. Compatible with the protocol, commands and files of Redis 7.2.
- 2026-12-26: Apache-2.0. Since 2026-12-29: LGPL-3.0 for the server, and a paid edition with a licence of its own is planned beside it, the way Sidekiq does it.
- 2026-12-26: Lua is our own interpreter, without `unsafe` code. The C interpreter was the way into Redis, Valkey and Dragonfly more than once.
- 2026-12-27: The project starts from what is wrong in the design of the others. A feature comes first when it removes such a weakness.
- 2026-12-27: Cryptography that withstands quantum computers is on by default, and every algorithm can be changed while the server runs.
