// What people run today, how they come over, and whether that works. All of it was tried with the real programs, see docs/SWITCHING.md.
export type State = 'live' | 'file' | 'next' | 'planned'
export interface Step {
  title: string
  note?: string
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
  /** What clients notice. */
  notice?: string
  /** What stays behind, or what to look after. */
  apart?: string
}

const live = (id: string, name: string, versions: string, answered: string, apart: string, wait = 'for a moment'): From => ({
  id,
  name,
  state: 'live',
  steps: [
    { title: 'Densor copies and follows', note: 'On the new machine.', run: `densor-server ${id}.conf --port 6380 --replicaof 10.0.0.5 6379`, app: 'old', flow: 'in' },
    { title: 'One command moves the writes', note: 'Then your application gets the new address.', run: `${id}-cli -h 10.0.0.5 failover to 10.0.0.6 6380 timeout 5000`, app: 'new', flow: 'out' },
    { title: 'The same one brings them back', note: `Until you are sure, ${name} follows Densor.`, run: `${id}-cli -h 10.0.0.6 -p 6380 failover to 10.0.0.5 6379 timeout 5000`, app: 'old', flow: 'in' },
  ],
  tried: `${answered} writes on the way over and back, 0 lost, with ${name} ${versions}.`,
  notice: `Writes wait ${wait}. After that the old address answers only reads.`,
  apart,
})
/** For servers that let nobody follow them. */
const front = (name: string): Step[] => [
  { title: 'You change one address', note: 'In your application.', run: 'densor-server --port 6379 --takeover 10.0.0.5:6379', app: 'new', flow: 'in' },
  { title: 'The data follows', note: 'A key comes when somebody asks for it, the rest in the background.', app: 'new', flow: 'in' },
  { title: `${name} complete`, note: 'Until you are sure, it gets every change.', app: 'new', flow: 'out' },
]
const ready = 'redis-cli -h 10.0.0.6 info replication | grep takeover_state'

export const from: From[] = [
  live('redis', 'Redis', '6.2 to 8.12', '229,672', 'Data of modules, such as JSON documents and vectors.', 'up to 38 ms'),
  live('valkey', 'Valkey', '8.1 and 9.2', '92,991', 'Data of modules, and the path hashes of 9.2.', 'up to 49 ms'),
  live('keydb', 'KeyDB', '6.3', '42,922', 'Several primaries that all take writes, and EXPIREMEMBER.'),
  live('redict', 'Redict', '7.3', '54,736', 'Data of modules.'),
  {
    id: 'dragonfly',
    name: 'Dragonfly',
    state: 'live',
    steps: [
      { title: 'You change one address', note: 'In your application. Densor starts empty and asks Dragonfly.', run: 'densor-server --port 6379 --dir /data --takeover 10.0.0.5:6379', app: 'new', flow: 'in' },
      { title: 'The data follows', note: 'A key comes when somebody asks for it, the rest in the background.', run: ready, app: 'new', flow: 'in' },
      { title: 'Dragonfly follows Densor', note: 'Until you are sure.', run: 'redis-cli -h 10.0.0.5 replicaof 10.0.0.6 6379', app: 'new', flow: 'out' },
    ],
    tried: '12,000 answers during the move, 0 wrong. 211,946 keys compared, 0 different.',
    apart: 'Data of its JSON, search and Bloom filter commands.',
  },
  {
    id: 'kvrocks',
    name: 'Kvrocks',
    state: 'live',
    steps: [
      { title: 'Densor takes its place', note: 'From now on writes wait at Kvrocks.', run: 'densor-server --port 6379 --dir /data --takeover-pause-writes yes --takeover 10.0.0.5:6666 --mirror 10.0.0.5:6666', app: 'old', flow: 'in' },
      { title: 'You change one address', note: 'In your application. The data follows, and a key comes when somebody asks for it.', run: ready, app: 'new', flow: 'in' },
      { title: 'The way back', note: 'Kvrocks gets every change. This gives it the data again.', run: 'redis-cli -h 10.0.0.6 failover to 10.0.0.5 6666 timeout 5000', app: 'old', flow: 'out' },
    ],
    tried: '791,522 writes on the way over and back, 0 lost, with Kvrocks 2.17. 22,858 keys compared, 0 different.',
    notice: 'Writes wait from step 1 until your application has the new address.',
    apart: 'HyperLogLogs, whose contents Kvrocks shows nobody, and data of its JSON and Bloom filter commands.',
  },
  {
    id: 'garnet',
    name: 'Garnet',
    state: 'live',
    steps: [
      { title: 'You change one address', note: 'Stop what writes to Garnet, and start Densor.', run: 'densor-server --port 6379 --dir /data --takeover 10.0.0.5:6379 --mirror 10.0.0.5:6379', app: 'new', flow: 'in' },
      { title: 'The data follows', note: 'A key comes when somebody asks for it, the rest in the background.', run: ready, app: 'new', flow: 'in' },
      { title: 'The way back', note: 'Garnet gets every change. This gives it the data again.', run: 'redis-cli -h 10.0.0.6 failover to 10.0.0.5 6379 timeout 5000', app: 'old', flow: 'out' },
    ],
    tried: '770,394 writes on the way over and back, 0 lost, with Garnet 2.2. 22,333 keys compared, 0 different.',
    notice: 'Writes stop while you change the address.',
    apart: 'Positions need the names of their keys, see the guide. Sorted sets whose members end by themselves stay there.',
  },
  {
    id: 'cluster',
    name: 'A cluster',
    short: 'Your cluster',
    state: 'live',
    steps: [
      { title: 'One Densor for all primaries', note: 'From now on writes wait at the cluster.', run: 'densor-server --port 6379 --dir /data --cluster-enabled yes --takeover-pause-writes yes --takeover 10.0.0.5:6379 --mirror 10.0.0.5:6379', app: 'old', flow: 'in' },
      { title: 'You change one address', note: 'In your application. The data follows, and a key comes when somebody asks for it.', run: ready, app: 'new', flow: 'in' },
      { title: 'The way back', note: 'The old cluster gets every change, and your application moves back by itself.', run: 'redis-cli -h 10.0.0.6 failover to 10.0.0.5 6379 timeout 5000', app: 'old', flow: 'out' },
    ],
    tried: '316,152 writes on the way over and back, 0 lost, with clusters of Valkey 9.2 and Redis 8.12, two primaries killed in each. 403,632 keys compared, 0 different.',
    notice: 'Writes wait from step 1 until your application has the new address.',
    apart: 'Data of modules, such as JSON documents and vectors.',
  },
  {
    id: 'memcached',
    name: 'Memcached',
    short: 'Your pool',
    state: 'live',
    steps: [
      { title: 'You change one address', note: 'In your application. Densor starts empty and asks your pool.', run: 'densor-server --memcached-port 11211 --protected-mode no --maxmemory 16gb --maxmemory-policy allkeys-lru --takeover memcached://10.0.0.5:11211,10.0.0.8:11211', app: 'new', flow: 'in' },
      { title: 'The data follows', note: 'A key comes when somebody asks for it, the rest in the background.', run: ready, app: 'new', flow: 'in' },
      { title: 'The way back', note: 'All values as a file that Memcached reads.', run: 'memcached-tool 10.0.0.6:11211 dump > cache.txt', app: 'old', flow: 'out' },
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
      { title: 'The service exports a file', note: 'A backup as .rdb, from its console.', app: 'old' },
      { title: 'Densor loads it', note: 'On the new machine.', run: 'densor-server --port 6380 --dir /data --dbfilename backup.rdb', app: 'old', flow: 'in' },
      { title: 'You change the address', note: 'In your application.', app: 'new' },
    ],
    tried: 'Files of Redis, Valkey, KeyDB and Dragonfly load without a difference. None of these services was tried yet.',
    apart: 'What was written after the export, and data of modules.',
  },
  {
    id: 'others',
    name: 'Another one',
    short: 'Your server',
    state: 'planned',
    steps: front('The old server stays'),
    tried: 'Hazelcast, Ignite and Aerospike have protocols of their own, so their data will come as a file and some code changes.',
  },
]
export const states: Record<State, string> = { live: '', file: 'with a file', next: 'next', planned: 'planned' }
