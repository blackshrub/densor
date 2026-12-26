# Product

**For** teams that run Redis, Valkey, Memcached or a compatible service and pay for memory they mostly fill with similar records.

**Job.** Take the place of that service without a change in the application, need half the memory or less for real data such as JSON
records, use every core, and never lose a write that was answered as durable.

**Three promises**, in this order. A change that breaks one of them is not merged.

1. *Memory.* Values, keys and collections are compressed by the server itself. Nobody trains a dictionary, sets a flag or changes a client.
2. *Cores.* Every thread runs commands on the same data. No thread owns a key, so one busy key does not wait for one core.
3. *Open.* Apache-2.0, no contributor agreement that would let anyone change the licence of the code later.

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

## Decisions

- 2026-12-26: The name is Densor, from the Latin *densare*, to make dense.
- 2026-12-26: Rust. Shared index instead of data divided between threads. Compatible with the protocol, commands and files of Redis 7.2.
- 2026-12-26: Apache-2.0.
- 2026-12-26: Lua is our own interpreter in safe Rust. The C interpreter was the way into Redis, Valkey and Dragonfly more than once.
