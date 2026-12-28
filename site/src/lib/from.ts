// What people run today, how they come over, and whether that works. All of it was tried with the real programs, see docs/SWITCHING.md.
export type State = 'live' | 'file' | 'next' | 'planned'
export interface Step {
  title: string
  run?: string
  /** Which server the application talks to, and what flows between the two servers. */
  app: 'old' | 'new'
  flow?: 'in' | 'out' | 'both'
}
export interface From {
  id: string
  name: string
  /** The name in the drawing, when the one of the choice is too long for it. */
  short?: string
  state: State
  steps: Step[]
  tried: string
  /** What stays behind, or what to look after. */
  apart?: string
}

const live = (id: string, name: string, versions: string, answered: string, apart: string): From => ({
  id,
  name,
  state: 'live',
  steps: [
    { title: 'Densor copies and follows', run: `densor-server ${id}.conf --port 6380 --replicaof 10.0.0.5 6379`, app: 'old', flow: 'in' },
    { title: 'One command moves the writes', run: 'valkey-cli -h 10.0.0.5 failover to 10.0.0.6 6380 timeout 5000', app: 'new', flow: 'out' },
    { title: 'The same one brings them back', run: 'valkey-cli -h 10.0.0.6 -p 6380 failover to 10.0.0.5 6379 timeout 5000', app: 'old', flow: 'in' },
  ],
  tried: `${answered} writes on the way over and back, 0 lost, with ${name} ${versions}.`,
  apart,
})
/** For servers that let nobody follow them. */
const front = (name: string): Step[] => [
  { title: 'You change one address', run: 'densor-server --port 6379 --takeover 10.0.0.5:6379', app: 'new', flow: 'in' },
  { title: 'The data follows', app: 'new', flow: 'in' },
  { title: `${name} complete`, app: 'new', flow: 'out' },
]
const ready = 'redis-cli -h 10.0.0.6 info replication | grep takeover_state'

export const from: From[] = [
  live('redis', 'Redis', '6.2 to 8.12', '229,672', 'Data of modules, such as JSON documents and vectors.'),
  live('valkey', 'Valkey', '8.1 and 9.2', '92,991', 'Data of modules, and the path hashes of 9.2.'),
  live('keydb', 'KeyDB', '6.3', '42,922', 'Several primaries that all take writes, and EXPIREMEMBER.'),
  live('redict', 'Redict', '7.3', '54,736', 'Data of modules.'),
  {
    id: 'dragonfly',
    name: 'Dragonfly',
    state: 'live',
    steps: [
      { title: 'You change one address', run: 'densor-server --port 6379 --dir /data --takeover 10.0.0.5:6379', app: 'new', flow: 'in' },
      { title: 'The data follows', run: ready, app: 'new', flow: 'in' },
      { title: 'Dragonfly follows Densor', run: 'redis-cli -h 10.0.0.5 replicaof 10.0.0.6 6379', app: 'new', flow: 'out' },
    ],
    tried: '12,000 answers during the move, 0 wrong. 211,946 keys compared, 0 different.',
    apart: 'Data of its JSON, search and Bloom filter commands.',
  },
  {
    id: 'memcached',
    name: 'Memcached',
    short: 'Your pool',
    state: 'live',
    steps: [
      { title: 'You change one address', run: 'densor-server --memcached-port 11211 --protected-mode no --maxmemory 16gb --maxmemory-policy allkeys-lru --takeover memcached://10.0.0.5:11211,10.0.0.8:11211', app: 'new', flow: 'in' },
      { title: 'The data follows', run: ready, app: 'new', flow: 'in' },
      { title: 'The way back', run: 'memcached-tool 10.0.0.6:11211 dump > cache.txt', app: 'old', flow: 'out' },
    ],
    tried: '50,568 answers during the move, 0 wrong. Seven client libraries.',
    apart: 'Like Memcached, this asks nobody for a password: only in a closed network. Servers with a login by SASL cannot be read.',
  },
  {
    id: 'cloud',
    name: 'ElastiCache, Redis Cloud',
    short: 'Your service',
    state: 'file',
    steps: [
      { title: 'The service exports a file', app: 'old' },
      { title: 'Densor loads it', run: 'densor-server --port 6380 --dir /data --dbfilename backup.rdb', app: 'old', flow: 'in' },
      { title: 'You change the address', app: 'new' },
    ],
    tried: 'Files of Redis, Valkey, KeyDB and Dragonfly load without a difference. One of these services was not tried yet.',
    apart: 'What was written after the export, and data of modules.',
  },
  { id: 'cluster', name: 'A cluster', short: 'Your cluster', state: 'next', steps: front('Your cluster stays'), tried: 'Cluster clients work with one Densor already. Moving the data is what we build now.' },
  { id: 'garnet', name: 'Garnet, Kvrocks', short: 'Garnet or Kvrocks', state: 'next', steps: front('The old server stays'), tried: 'Being built. It works with Valkey, Redis and Dragonfly.' },
  {
    id: 'grids',
    name: 'Hazelcast, Ignite, Aerospike',
    short: 'Your data grid',
    state: 'planned',
    steps: [
      { title: 'The data comes as a file', app: 'old', flow: 'in' },
      { title: 'Some code changes', app: 'new' },
    ],
    tried: 'Planned. These products have protocols of their own.',
  },
]
export const states: Record<State, string> = { live: 'while it runs', file: 'with a file', next: 'being built', planned: 'planned' }
