// What people run today, how they come over, and whether that works. All of it was tried with the real programs, see docs/SWITCHING.md.
export type State = 'live' | 'file' | 'next' | 'planned'
export interface Step {
  title: string
  text: string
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
  proof: string
  /** What stays behind. */
  apart?: string
}
export const day = '27 and 28 December 2026'

const live = (id: string, name: string, versions: string, answered: string, apart: string, more = ''): From => ({
  id,
  name,
  state: 'live',
  steps: [
    {
      title: 'Densor copies and follows',
      text: `It starts with your settings file, copies everything while ${name} runs, then follows every change. Nothing depends on Densor yet, so look at it as long as you like.`,
      run: `densor-server ${id}.conf --port 6380 --replicaof 10.0.0.5 6379`,
      app: 'old',
      flow: 'in',
    },
    {
      title: 'One command moves the writes',
      text: `${name} holds them for a moment, hands over what is missing and becomes the replica. If Densor does not catch up within five seconds, everything stays as it was. Then change the address in your application. A write that still goes to the old one gets an error.`,
      run: 'valkey-cli -h 10.0.0.5 failover to 10.0.0.6 6380 timeout 5000',
      app: 'new',
      flow: 'out',
    },
    {
      title: 'The way back is the same',
      text: `${name} follows Densor all the time and stays complete, for as long as you want a way back.`,
      run: 'valkey-cli -h 10.0.0.6 -p 6380 failover to 10.0.0.5 6379 timeout 5000',
      app: 'old',
      flow: 'in',
    },
  ],
  proof: `Tried with ${name} ${versions}. Eight clients wrote all the time, on the way over and on the way back: ${answered} answered writes, none lost and none twice. Then every key of both servers was compared, with all types of data.${more}`,
  apart,
})
/** For servers that let nobody follow them. */
const front = (name: string): Step[] => [
  {
    title: 'You change one address',
    text: `Densor stands in front of ${name}. A key that is not here yet is fetched at the moment somebody asks for it.`,
    run: 'densor-server --port 6379 --takeover 10.0.0.5:6379',
    app: 'new',
    flow: 'in',
  },
  {
    title: 'The data follows',
    text: 'Everything else comes in the background. Your application works all the time and notices nothing.',
    app: 'new',
    flow: 'in',
  },
  {
    title: 'The old server stays complete',
    text: 'Every change goes there too, as long as you want it. To return, change the address back.',
    app: 'new',
    flow: 'out',
  },
]

export const from: From[] = [
  live(
    'redis',
    'Redis',
    '6.2.24, 7.0.15, 7.4.12 and 8.12.2',
    '229,672',
    'Data of modules: JSON documents, vectors, time series and Bloom filters. Densor names such a value and stops, so nothing goes missing unseen.',
    ' Redis 5.0 does not know this command, and four plain ones do the same.',
  ),
  live('valkey', 'Valkey', '8.1.13 and 9.2.2', '92,991', 'Data of modules such as valkey-json and valkey-bloom. The commands for path hashes and HOTKEYS, new in 9.2, are not here yet.'),
  live('keydb', 'KeyDB', '6.3.4', '42,922', 'What only KeyDB has: several primaries that all take writes, and EXPIREMEMBER.'),
  live('redict', 'Redict', '7.3.6', '54,736', 'Data of modules.'),
  {
    id: 'dragonfly',
    name: 'Dragonfly',
    state: 'live',
    steps: [
      {
        title: 'You change one address',
        text: 'Densor stands in the place of Dragonfly. A key that is not here yet is fetched at the moment a command needs it. All programs that write change their address together. If your server has a password, name it with --primaryauth and --requirepass.',
        run: 'densor-server --port 6379 --dir /data --takeover 10.0.0.5:6379',
        app: 'new',
        flow: 'in',
      },
      {
        title: 'The data follows',
        text: 'Everything else comes in the background while your application works. When this says "done", Dragonfly is not needed any more.',
        run: 'redis-cli -h 10.0.0.6 info replication | grep takeover_state',
        app: 'new',
        flow: 'in',
      },
      {
        title: 'Dragonfly follows Densor',
        text: 'The way back needs no stop either. To return, let it follow no one and change the address back.',
        run: 'redis-cli -h 10.0.0.5 replicaof 10.0.0.6 6379',
        app: 'new',
        flow: 'out',
      },
    ],
    proof: 'Tried with Dragonfly 2.2.1 and four clients at work. All 12,000 answers were those of a server that had the data from the start, 6,233 of them given while the data still came. At the end 211,946 keys were compared without a difference. The guide also has a way with a file, tried with 2,001,503 keys.',
    apart: 'What the JSON, search and Bloom filter commands of Dragonfly have stored. Densor does not have these commands.',
  },
  {
    id: 'memcached',
    name: 'Memcached',
    short: 'Your pool',
    state: 'live',
    steps: [
      {
        title: 'One address, and no cold cache',
        text: 'Densor speaks the protocols of Memcached, so your client library stays. A key that is not here yet is fetched from the old servers at the moment somebody asks for it. Like Memcached, this command asks nobody for a password: use it in a closed network.',
        run: 'densor-server --memcached-port 11211 --protected-mode no --maxmemory 16gb --maxmemory-policy allkeys-lru --takeover memcached://10.0.0.5:11211,10.0.0.8:11211',
        app: 'new',
        flow: 'in',
      },
      {
        title: 'The data follows',
        text: 'All other keys come in the background, each with its flags and its end. When this says "done", the old servers are not needed any more.',
        run: 'redis-cli -h 10.0.0.6 info replication | grep takeover_state',
        app: 'new',
        flow: 'in',
      },
      {
        title: 'The way back',
        text: 'The tool that comes with Memcached copies everything out of Densor again. Send that file to the old servers and give your application its old list.',
        run: 'memcached-tool 10.0.0.6:11211 dump > cache.txt',
        app: 'new',
        flow: 'out',
      },
    ],
    proof: 'Tried twice with two servers of Memcached 1.6.47, 500,000 keys and four clients at work. None of the 50,568 answers was wrong, and at the end value, flags and end of every key were the same. It works from version 1.5.10 on. Seven client libraries, from pymemcache to Dalli, got the same answers from Memcached and from Densor.',
    apart: 'What somebody still writes to an old server after its key was fetched, so change the address everywhere at the same moment. Servers that want a login by SASL cannot be read.',
  },
  {
    id: 'cloud',
    name: 'ElastiCache, Redis Cloud',
    short: 'Your service',
    state: 'file',
    steps: [
      {
        title: 'The service exports a file',
        text: 'Hosted services keep the commands of a replica to themselves. They export a backup as an .rdb file.',
        app: 'old',
      },
      {
        title: 'Densor loads it, and you compare',
        text: 'The number of keys must fit the backup. Then change the address in your application. What was written after the export is missing, which a cache can bear.',
        run: 'densor-server --port 6380 --dir /data --dbfilename backup.rdb\nvalkey-cli -h 10.0.0.6 -p 6380 dbsize',
        app: 'new',
        flow: 'in',
      },
      {
        title: 'Without a file',
        text: 'Densor can also stand in the place of the old server and fetch the data itself. That works with Valkey, Redis and Dragonfly. With a hosted service it was not tried yet.',
        app: 'new',
        flow: 'both',
      },
    ],
    proof: 'We have loaded files of Redis, Valkey, KeyDB and Dragonfly without a difference, and not yet one from these services.',
    apart: 'What was written after the export, and data of modules.',
  },
  {
    id: 'cluster',
    name: 'A cluster',
    short: 'Your cluster',
    state: 'next',
    steps: front('all primaries of the cluster'),
    proof: 'One Densor holds what several primaries hold. Clients in cluster mode work with it already: redis-py and ioredis counted while two servers changed their roles four times, and no answer was lost. The way over for the data is what we build now.',
  },
  {
    id: 'garnet',
    name: 'Garnet, Kvrocks',
    short: 'Garnet or Kvrocks',
    state: 'next',
    steps: front('the old server'),
    proof: 'This works with Valkey, Redis and Dragonfly already. Garnet does not hand out its values in one piece, so Densor has to read them type by type: that is what we build now. Kvrocks was not tried yet.',
  },
  {
    id: 'grids',
    name: 'Hazelcast, Ignite, Aerospike',
    short: 'Your data grid',
    state: 'planned',
    steps: [
      { title: 'The data comes as a file', text: 'A map becomes a hash, and so does a record of Aerospike with its bins. The readers for these files are planned.', app: 'old', flow: 'in' },
      { title: 'You change the provider', text: 'With Spring Cache, JCache or Hibernate that is a line of configuration. Code that calls the product by name changes.', app: 'new' },
      { title: 'What does not come', text: 'SQL, compute jobs and entry processors have no counterpart here. Lua scripts and transactions do part of that work.', app: 'new' },
    ],
    proof: 'Planned. These products have protocols of their own, so the application changes, and we say so.',
  },
]
export const states: Record<State, string> = { live: 'while it runs', file: 'with a file', next: 'being built', planned: 'planned' }
