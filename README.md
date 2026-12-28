<a href="https://densor.io">
<picture>
  <source media="(max-width: 600px)" srcset="docs/pictures/pieces-phone.svg">
  <img width="100%" src="docs/pictures/pieces.svg" alt="Put your cluster back into one server. Memory for 500 million JSON events: Redis 272 GiB in 12 processes, Valkey 271 GiB in 12 processes, Dragonfly 244 GiB in 8 shards, Densor 63 GiB in one process.">
</picture>
</a>

# Densor

**An open source in-memory store for what runs on Redis, Valkey or Memcached today. Your client library stays.**

[densor.io](https://densor.io) · [Features](docs/FEATURES.md) · [Switching](docs/SWITCHING.md) · [Compare](https://densor.io/compare/) · [Scoreboard](docs/SCOREBOARD.md) · [Roadmap](docs/ROADMAP.md) · [Design](docs/DESIGN.md)

<a href="docs/FEATURES.md">
<picture>
  <source media="(max-width: 600px) and (prefers-color-scheme: dark)" srcset="docs/pictures/features-phone-dark.svg">
  <source media="(max-width: 600px)" srcset="docs/pictures/features-phone-light.svg">
  <source media="(prefers-color-scheme: dark)" srcset="docs/pictures/features-dark.svg">
  <img width="100%" src="docs/pictures/features-light.svg" alt="What Densor does better. Shardless: Redis, 8 shards 5.8M, Densor 14.0M, requests a second on 8 cores. Learned Compression: Redis 585 bytes, Densor 134 bytes, for the same JSON event. Hot-Key Proof: Redis 2.9M, Densor 18.7M, reads a second of one key. Stall-Free: Redis 1,024 ms, Densor 0.3 ms, longest wait beside a slow script. Zero-Loss Failover: Redis + Sentinel 19%, Densor 0, acknowledged writes lost in 54 failures. Reversible Migration: There 1 command, Back 1 command, 420,321 writes meanwhile, 0 lost. Quantum-Safe TLS: Classic keys opened, Densor closed, when quantum computers arrive. No Paywall: Elsewhere paid, Densor $0, 6 things others charge for.">
</picture>
</a>

<sub>8 cores for each server. Speed with 16 requests at once on each connection. [Raw results](bench/results)</sub>

**[What each name means](docs/FEATURES.md)**, and ten more: Forkless Snapshots, Instant Start, Warm Takeover, Mirror Back, Preflight Check, Memory Guard, Signed Audit Log, Dual Protocol, Built-in Metrics, Open for Good.

## Switch

```sh
# 1. On the new machine: Densor copies your server and follows it
densor-server redis.conf --port 6380 --replicaof 10.0.0.5 6379

# 2. One command moves the writes. Your application gets the new address
redis-cli -h 10.0.0.5 failover to 10.0.0.6 6380 timeout 5000

# 3. The same one brings them back
redis-cli -h 10.0.0.6 -p 6380 failover to 10.0.0.5 6379 timeout 5000
```

| You run | The way over |
|---|---|
| Redis, Valkey, KeyDB, Redict | **one command, while it runs** |
| A cluster, Dragonfly, Kvrocks, Garnet, Memcached | **change the address, the data follows** |
| ElastiCache, Redis Cloud | with an exported file |

`densor-server --check 10.0.0.5:6379` says first what fits, and changes nothing. [All steps](docs/SWITCHING.md)

## Start

```sh
cargo install --locked --git https://github.com/blackshrub/densor densor-server
densor-server --port 6380
```

Linux on x86-64, with [cargo](https://rustup.rs), a C compiler and CMake. Without a password it serves only this machine.

## Before 1.0

Still missing: an audit by somebody else, data divided between machines, 21 of the 425 commands of Valkey 9.2, ready packages.
[Roadmap](docs/ROADMAP.md)

Measured against nine servers in 62 tests: 35 ahead, 14 level, 13 behind. [Scoreboard](docs/SCOREBOARD.md)

---

[Issues](https://github.com/blackshrub/densor/issues) · [Report a security problem in private](https://github.com/blackshrub/densor/security/advisories/new) · [Apache-2.0](LICENSE) · [NOTICE](NOTICE)

<sub>Redis is a registered trademark of Redis Ltd. Valkey is a trademark of LF Projects, LLC. The other names belong to their owners. Densor belongs to none of them.</sub>
