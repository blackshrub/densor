// Every page below the front page that answers one question. The hub, the foot and the links at the end of a page use this list.
import { pairs } from './compare'
import { names } from './numbers'

export interface Place {
  href: string
  name: string
  what: string
}
export const guides: Place[] = [
  { href: '/guides/redis-failover-data-loss/', name: 'Lost writes in a failover', what: 'What Redis and Valkey forget when a server dies, and three settings against it' },
  { href: '/guides/commands-that-block-redis/', name: 'Commands that block', what: 'How long others wait for KEYS, a script or a save, and what to use instead' },
  { href: '/guides/redis-hot-key/', name: 'One hot key', what: 'How to find it, and why more servers make it worse' },
  { href: '/guides/crossslot/', name: 'CROSSSLOT', what: 'Why a cluster refuses a command with several keys, with a slot calculator' },
  { href: '/guides/redis-to-valkey/', name: 'From Redis 8 to Valkey', what: 'What "Can\'t handle RDB format version" means, and three ways that work' },
]
export const compare: Place[] = [
  { href: '/compare/', name: 'Redis alternatives', what: 'Ten servers in one list: licence, speed, memory, waits' },
  ...pairs.map((p) => ({ href: `/compare/${p.id}/`, name: `${names[p.servers[0]]} vs ${names[p.servers[1]]}`, what: p.what })),
]
export const tools: Place[] = [
  { href: '/redis-memory-calculator/', name: 'Redis memory calculator', what: 'What your records take in Redis, Valkey, Dragonfly and Densor, and what that costs' },
  { href: '/scoreboard/', name: 'Scoreboard', what: 'Every measured line, also those that others win' },
]
/** The documents of the repository, under names that say what somebody looks for. */
export const documents = [
  { id: 'switching', name: 'Switching to Densor', what: 'From Redis, Valkey, KeyDB, Dragonfly and Memcached, step by step and back', title: 'Migrate from Redis, Valkey, Dragonfly or Memcached to Densor', says: 'How to move from Redis, Valkey, KeyDB, Dragonfly or Memcached to Densor while clients write, what has to wait, and the command that brings you back.' },
  { id: 'compatibility', name: 'Compatibility', what: 'What is the same, what differs, what is missing', title: 'Densor compatibility with Redis and Valkey commands', says: '404 of the 425 commands of Valkey 9.2 work in Densor. The commands that are missing, what differs, which tests fail and which clients were tried.' },
  { id: 'features', name: 'Features', what: 'Every name with its numbers', title: 'Densor features in detail', says: 'Shardless, Learned Compression, Zero-Loss Failover and every other name of Densor, each with its measured numbers and a link to how it works.' },
  { id: 'group', name: 'Zero-Loss Failover', what: 'Three servers that agree on every write', title: 'High availability without Sentinel: a group of three', says: 'Three servers that agree on every write. How to start a group, what happens when a server dies, how clients find the leader, and what it costs.' },
  { id: 'changes', name: 'Change Stream', what: 'Every change, readable with XREAD', title: 'Change data capture for Redis and Valkey clients', says: 'Read every change of your data as a stream, with XREAD or a consumer group. What an entry says, how long changes stay, rights, and how to follow a running Valkey.' },
  { id: 'monitoring', name: 'Built-in Metrics', what: 'Prometheus, health checks and alerts', title: 'Densor metrics for Prometheus and Kubernetes', says: 'Densor answers Prometheus by itself, without an exporter. The settings, the health checks for Kubernetes and the alerts that are worth having.' },
  { id: 'encryption', name: 'Encrypted connections', what: 'TLS with keys that withstand quantum computers', title: 'Post-quantum TLS for an in-memory store', says: 'TLS with keys and certificates that withstand quantum computers. The settings are those of Redis and Valkey, for clients, replicas and a group.' },
  { id: 'audit', name: 'Signed Audit Log', what: 'Who changed what, in a record that shows every cut', title: 'Audit log for an in-memory store', says: 'Who logged in, who was refused and who changed what. Each line is written before the answer goes out, and a check finds every line that was changed.' },
  { id: 'scoreboard', name: 'Measurements', what: 'All tables, and how each number was made', title: 'Densor measurements and how to repeat them', says: 'Every test of Densor against nine other servers: the tables, the versions, the machine, and the scripts to run all of it again.' },
  { id: 'design', name: 'Design', what: 'How it works inside', title: 'How Densor works inside', says: 'One index for all threads, records packed with a dictionary that Densor learns from your data, snapshots without a fork, and a group that votes.' },
  { id: 'roadmap', name: 'Roadmap', what: 'What comes next, and what others sell', title: 'Densor roadmap', says: 'What works, what is next and what is planned: several data centres, backups to object storage, encrypted files, company login and more.' },
] as const
export const place = (d: (typeof documents)[number]): Place => ({ href: `/docs/${d.id}/`, name: d.name, what: d.what })
