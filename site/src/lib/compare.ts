// Other servers next to each other: what each one is, under which licence, and what our numbers say about a pair. Numbers in
// these texts are checked against the measured ones by said(), so a text cannot stay behind after a new run.
import { line, names, type Server } from './numbers'
import type { Unit } from './show'

const hub = 'https://github.com'
export interface About {
  licence: string
  /** Where the licence can be read. */
  at: string
  note: string
}
export const about: Record<Server, About> = {
  densor: { licence: 'Apache-2.0', at: `${hub}/blackshrub/densor/blob/main/LICENSE`, note: 'Ours. All cores work on all keys, and records are packed.' },
  redis: { licence: 'AGPLv3, RSALv2 or SSPLv1', at: `${hub}/redis/redis/blob/unstable/LICENSE.txt`, note: 'JSON, search, vectors and time series are in the program.' },
  valkey: { licence: 'BSD-3-Clause', at: `${hub}/valkey-io/valkey/blob/unstable/COPYING`, note: 'The fork of Redis 7.2 that kept the old licence. Modules come as a bundle.' },
  dragonfly: { licence: 'Dragonfly Source-Available License', at: `${hub}/dragonflydb/dragonfly/blob/main/LICENSE.md`, note: 'A shard for each thread. More than 100 vCPUs in production need a commercial licence.' },
  keydb: { licence: 'BSD-3-Clause', at: `${hub}/Snapchat/KeyDB/blob/main/COPYING`, note: 'An older fork of Redis with threads. Its last release is from October 2023.' },
  garnet: { licence: 'MIT', at: `${hub}/microsoft/garnet/blob/main/LICENSE`, note: 'From Microsoft Research. Strong when many requests come at once.' },
  redict: { licence: 'LGPL-3.0', at: 'https://codeberg.org/redict/redict', note: 'A fork of Redis 7.2 as well. Its last release is from October 2025.' },
  kvrocks: { licence: 'Apache-2.0', at: `${hub}/apache/kvrocks/blob/unstable/LICENSE`, note: 'Keeps the data on disk with RocksDB, so it may be larger than the memory.' },
  memcached: { licence: 'BSD-3-Clause', at: `${hub}/memcached/memcached/blob/master/LICENSE`, note: 'A cache for plain values, on as many threads as you give it.' },
  pogocache: { licence: 'MIT', at: `${hub}/tidwall/pogocache/blob/main/LICENSE`, note: 'A small cache for plain values. The first here with JSON, one request at a time.' },
}

const [SPEED, MEMORY, WAIT, DISK] = ['Requests per second, values of 100 bytes', 'Bytes of memory for each record', 'Longest wait of other clients, milliseconds', '10 million keys on disk and back, seconds']
const THREADS = 'Requests per second with more threads, 16 at once'
/** What a comparison shows beside the drawing of the threads, the most telling first. A page takes the first three that both have. */
export const shown = [
  [SPEED, '16 at once, all read one key', 'Requests a second, all read one key'],
  [MEMORY, 'JSON event of about 480 bytes', 'Bytes for a JSON event of 488 bytes'],
  [WAIT, 'a Lua script that counts to 100 million', 'Longest wait during a long script'],
  [SPEED, 'one at a time', 'Requests a second, one at a time'],
] as const
export const unitOf = (title: string): Unit => (title === WAIT ? 'ms' : title === DISK ? 's' : title === MEMORY ? 'bytes' : 'count')

export interface Pair {
  id: string
  servers: [Server, Server]
  /** What sets the two apart, for lists of pages. */
  what: string
  title: string
  description: string
  /** The answer in two or three sentences. */
  lead: string
  take: [string[], string[]]
  /** How to get from one to the other. HTML. */
  move: string
  /** What stays the same whichever of both one takes. */
  both: string
}
const said = (n: number, title: string, what: string, s: Server, per = 1) => {
  const real = line(title, what).values[s]! / per
  const digits = `${n}`.split('.')[1]?.length ?? 0
  if (+real.toFixed(digits) !== n) throw new Error(`the text says ${n} for ${names[s]}, "${what}", measured is ${real}`)
  return n
}
const M = (n: number, what: string, s: Server, title = SPEED) => `${said(n, title, what, s, 1e6).toFixed(2)}M`
const k = (n: number, what: string, s: Server, title = SPEED) => `${said(n, title, what, s, 1e3)}k`
const b = (n: number, what: string, s: Server) => said(n, MEMORY, what, s).toLocaleString('en')
const sec = (n: number, what: string, s: Server) => `${said(n, DISK, what, s)}`
const [HOT, LOTS, IDLE, EVENT] = ['16 at once, all read one key', '16 at once', 'connection that does nothing', 'JSON event of about 480 bytes']

export const pairs: Pair[] = [
  {
    id: 'redis-vs-valkey',
    servers: ['redis', 'valkey'],
    what: 'Close in speed, apart in their licence',
    title: 'Redis vs Valkey: speed, memory and licence, measured',
    description: 'Redis 8.12 and Valkey 9.2 on the same machine: requests a second, bytes for a record, waits, start time and licence. When to take which, and how to move.',
    lead: 'They are close in most tests, because both run all commands on one thread. Redis 8.12 is ahead in speed, Valkey 9.2 in what an idle connection costs. The licence differs: Valkey kept BSD when Redis changed it.',
    take: [
      ['You use JSON documents, search, vector sets or time series. They are in the program.', `Many requests arrive at once: ${M(2.13, LOTS, 'redis')} a second against ${M(1.56, LOTS, 'valkey')} here.`, 'The AGPLv3 or one of its two other licences is fine for you.'],
      ['You want the BSD licence.', `Thousands of clients stay connected: ${b(1352, IDLE, 'valkey')} bytes for an idle connection against ${b(3658, IDLE, 'redis')}.`, 'You run Redis 7.2 or older and want what you have, with new versions.'],
    ],
    move: 'From Redis 7.2 or older, Valkey starts with your <code>dump.rdb</code> or follows as a replica. Files of Redis 7.4 and later are <a href="https://valkey.io/topics/migration/">not compatible</a>. We tried three ways that work: <a href="/guides/redis-to-valkey/">from Redis 8 to Valkey</a>.',
    both: 'One thread runs the commands. While a script counted to 100 million, everybody else waited for a second, in both.',
  },
  {
    id: 'redis-vs-dragonfly',
    servers: ['redis', 'dragonfly'],
    what: 'One thread for all commands, or some of the keys for each',
    title: 'Redis vs Dragonfly: speed, memory and licence, measured',
    description: 'Redis 8.12 and Dragonfly 2.2 on the same machine: with one thread and with 24, one hot key, memory for JSON, save and start time. When to take which.',
    lead: 'With many cores Dragonfly answers more requests than Redis. With few cores, or when one key gets most of them, Redis answers more.',
    take: [
      [`You have few cores: with one thread Redis answers ${k(893, '1 thread', 'redis', THREADS)} requests a second, Dragonfly ${k(531, '1 thread', 'dragonfly', THREADS)}.`, `One key gets most of the requests: ${M(2.9, HOT, 'redis')} against ${M(1.64, HOT, 'dragonfly')}. In Dragonfly one thread has to answer them all.`, 'The AGPLv3 suits you better than a licence with a limit for production.'],
      [`You have many cores: ${M(7.9, '24 threads', 'dragonfly', THREADS)} against ${M(2.11, '24 threads', 'redis', THREADS)} with 24 threads.`, `Saving has to be quick: ${sec(2.1, '`SAVE`', 'dragonfly')} s for 10 million keys against ${sec(12.5, '`SAVE`', 'redis')} s.`, 'Somebody runs KEYS or reads large sets, and the others should not notice.'],
    ],
    move: 'Dragonfly can follow a Redis server up to version 6.2, <a href="https://www.dragonflydb.io/docs/managing-dragonfly/replication">says its manual</a>. The way back is a file: <code>SAVE RDB</code> writes one, and Redis 8.12 loaded it in our trial.',
    both: 'In both, a record takes at least as much memory as it has text, and one long script makes others wait.',
  },
  {
    id: 'valkey-vs-dragonfly',
    servers: ['valkey', 'dragonfly'],
    what: 'Grow by more servers, or inside one process',
    title: 'Valkey vs Dragonfly: speed, memory and licence, measured',
    description: 'Valkey 9.2 and Dragonfly 2.2 on the same machine: requests a second from 1 to 24 threads, one hot key, bytes for a record, save and start time, licence.',
    lead: 'With many cores Dragonfly answers more requests than Valkey, from one process. When one key gets most of them, Valkey answers more. Valkey is open source, and the licence of Dragonfly ends at 100 vCPUs in production.',
    take: [
      ['It has to be open source.', `One key gets most of the requests: ${M(2.24, HOT, 'valkey')} a second against ${M(1.64, HOT, 'dragonfly')}.`, `Thousands of clients stay connected: ${b(1352, IDLE, 'valkey')} bytes for an idle connection against ${b(16079, IDLE, 'dragonfly')}.`],
      [`You have many cores and want one server: ${M(7.9, '24 threads', 'dragonfly', THREADS)} against ${M(1.7, '24 threads', 'valkey', THREADS)} with 24 threads.`, `Your records are small: ${b(182, 'JSON record of about 150 bytes', 'dragonfly')} bytes for a short JSON record against ${b(220, 'JSON record of about 150 bytes', 'valkey')}.`, `A restart has to be quick: ${sec(1.4, 'from the start of the program to the first answer', 'dragonfly')} s with 10 million keys against ${sec(6.7, 'from the start of the program to the first answer', 'valkey')} s.`],
    ],
    move: 'Dragonfly can follow servers that speak the protocol of Redis 6.2, <a href="https://www.dragonflydb.io/docs/managing-dragonfly/replication">says its manual</a>, so try it with your version of Valkey first. The way back is a file: <code>SAVE RDB</code> writes one, and Valkey 9.2 loaded it in our trial.',
    both: 'In both, a record takes at least as much memory as it has text, and one thread has to answer everybody who reads the same key.',
  },
  {
    id: 'redis-vs-memcached',
    servers: ['redis', 'memcached'],
    what: 'Lists, hashes and scripts, or plain values on every thread',
    title: 'Redis vs Memcached: speed and memory, measured',
    description: 'Redis 8.12 and Memcached 1.6.47 on the same machine: requests a second, one hot key, memory for JSON and hashes, new TLS connections. When to take which.',
    lead: 'For plain values that many clients read, Memcached answers more requests, because it uses every thread you give it. Redis does more: lists, sets, hashes, scripts, copies and files, on one thread.',
    take: [
      ['You need more than plain values, or a second server with the same data.', `Most requests are writes: ${M(1.81, '16 at once, only writes', 'redis')} a second against ${M(1.13, '16 at once, only writes', 'memcached')}.`, `The cache should hold a little more: ${b(585, EVENT, 'redis')} bytes for a JSON event against ${b(639, EVENT, 'memcached')}.`],
      [`Plain values, read by many: ${M(5.87, LOTS, 'memcached')} requests a second against ${M(2.13, LOTS, 'redis')}.`, `Clients come and go over TLS: ${said(5298, 'Requests per second, all connections encrypted', 'a new connection for each request', 'memcached').toLocaleString('en')} new connections a second against ${said(736, 'Requests per second, all connections encrypted', 'a new connection for each request', 'redis')}.`, 'Nothing in it has to survive a restart.'],
    ],
    move: 'Neither reads the data of the other. Most teams write to both for as long as a value lives, and then read from the new one.',
    both: 'JSON repeats the same names in every record, and both keep them each time.',
  },
]
export const pair = (a: Server, b: Server) => pairs.find((p) => p.servers.includes(a) && p.servers.includes(b))
