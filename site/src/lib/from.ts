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
}
export const day = '27 December 2026'
const keys = '1,504 keys of every type, compared one by one after the copy, after new writes and after the way back'

const live = (id: string, name: string, versions: string, more = ''): From => ({
  id,
  name,
  state: 'live',
  steps: [
    {
      title: 'Densor copies and follows',
      text: `It takes everything while ${name} runs, then every change. Nothing depends on Densor yet, so look at it as long as you like.`,
      run: 'densor-server --port 6380 --replicaof 10.0.0.5 6379',
      app: 'old',
      flow: 'in',
    },
    {
      title: 'You change one address',
      text: 'Densor takes the writes from now on. The client library, the commands and the data are the ones you have.',
      run: 'valkey-cli -p 6380 replicaof no one',
      app: 'new',
    },
    {
      title: `${name} follows Densor`,
      text: 'So it stays complete while you work with Densor. To return, change the address back.',
      run: 'valkey-cli -h 10.0.0.5 replicaof 10.0.0.6 6380',
      app: 'new',
      flow: 'out',
    },
  ],
  proof: `Tried with ${name} ${versions}: ${keys}. No difference.${more}`,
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
  live('redis', 'Redis', '5.0.14, 6.2.24, 7.0.15, 7.4.12 and 8.12.2', ' Data of modules such as search and JSON documents cannot come over.'),
  live('valkey', 'Valkey', '8.1.13 and 9.2.2'),
  live('keydb', 'KeyDB', '6.3.4', ' KeyDB reads files only up to those of Redis 6.2. Densor notices and writes them in that form.'),
  live('redict', 'Redict', '7.3.6'),
  {
    id: 'dragonfly',
    name: 'Dragonfly',
    state: 'file',
    steps: [
      {
        title: 'Dragonfly writes a file',
        text: 'It lets no server of another maker follow it. So writes wait while the file is written and read. Reads go on.',
        run: 'redis-cli -h 10.0.0.5 client pause 60000 write\nredis-cli -h 10.0.0.5 save rdb',
        app: 'old',
      },
      {
        title: 'You change one address',
        text: 'Densor starts with the file. The client library, the commands and the data are the ones you have.',
        run: 'densor-server --port 6380 --dbfilename dump-DATE.rdb',
        app: 'new',
      },
      {
        title: 'Dragonfly follows Densor',
        text: 'The way back runs without a file and without a stop. To return, change the address back.',
        run: 'redis-cli -h 10.0.0.5 replicaof 10.0.0.6 6380',
        app: 'new',
        flow: 'out',
      },
    ],
    proof: `Tried with Dragonfly 2.2.1: ${keys}. No difference.`,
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
        title: 'You change one address',
        text: 'Densor starts with the file. What was written after the export is missing, which a cache can bear.',
        run: 'densor-server --port 6380 --dbfilename backup.rdb',
        app: 'new',
      },
      {
        title: 'Next: without a file',
        text: 'Densor will stand in front of the service, fetch what is asked for and bring the rest by itself.',
        app: 'new',
        flow: 'both',
      },
    ],
    proof: 'We have loaded files of Redis, Valkey, KeyDB and Dragonfly without a difference, and not yet one from these services.',
  },
  {
    id: 'cluster',
    name: 'A cluster',
    short: 'Your cluster',
    state: 'next',
    steps: front('all primaries of the cluster'),
    proof: 'This is what we build next. One Densor holds what several primaries hold, and answers clients in cluster mode, so that they stay as they are.',
  },
  {
    id: 'garnet',
    name: 'Garnet, Kvrocks',
    short: 'Garnet or Kvrocks',
    state: 'next',
    steps: front('the old server'),
    proof: 'This is what we build next. Both refuse replicas of other makers, so Densor uses nothing but their normal commands.',
  },
  {
    id: 'memcached',
    name: 'Memcached',
    state: 'planned',
    steps: [
      { title: 'You change one address', text: 'Densor speaks the text protocol of Memcached on a port of its own. The client library stays.', app: 'new', flow: 'in' },
      { title: 'The cache fills', text: 'Densor asks the old server for the list of its keys and brings over what is in there.', app: 'new', flow: 'in' },
      { title: 'Memcached goes', text: 'Its memory is free. Records that look alike take less room than before.', app: 'new' },
    ],
    proof: 'Planned. Nothing of it is built yet.',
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
