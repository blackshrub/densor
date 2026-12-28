// What other makers keep for a paid edition or their own service, and where that stands in Densor. Read on their pages on
// the day below. docs/ROADMAP.md has the longer list.
import type { State } from './from'

export const read = '27 December 2026'
const redis = 'https://redis.io/docs/latest/operate/'
const aerospike = 'https://aerospike.com/products/features-and-editions/'
const hazelcast = 'https://docs.hazelcast.com/hazelcast/latest/getting-started/editions'
const gridgain = 'https://www.gridgain.com/products/gridgain-platform'
const aws = 'https://docs.aws.amazon.com/'

export const paid: { name: string; what: string; who: [name: string, link: string, more?: string][]; state: State }[] = [
  {
    name: 'No Core Limit',
    what: 'All cores, all memory',
    who: [
      ['Dragonfly', 'https://www.dragonflydb.io/blog/introducing-dragonfly-enterprise', 'above 100 vCPU'],
      ['Redis Software', `${redis}rs/clusters/configure/license-keys/`, 'by shard'],
      ['Aerospike', 'https://aerospike.com/docs/database/reference/limitations/', 'above 8 servers'],
    ],
    state: 'live',
  },
  { name: 'Quantum-Safe TLS', what: 'Encryption, login with a certificate', who: [['Aerospike', aerospike], ['Hazelcast', hazelcast]], state: 'live' },
  { name: 'Access Rules', what: 'Users, roles and rights', who: [['Aerospike', aerospike], ['Hazelcast', hazelcast]], state: 'live' },
  {
    name: 'Second Site',
    what: 'A copy in another data centre',
    who: [
      ['Aerospike', aerospike],
      ['Hazelcast', hazelcast],
      ['GridGain', gridgain],
      ['AWS', `${aws}AmazonElastiCache/latest/dg/Redis-Global-Datastore.html`],
    ],
    state: 'live',
  },
  {
    name: 'Zero-Loss Failover',
    what: 'A confirmed write survives the loss of a server',
    who: [['Aerospike', aerospike], ['Hazelcast', hazelcast], ['AWS', `${aws}memorydb/latest/devguide/what-is-memorydb.html`]],
    state: 'live',
  },
  {
    name: 'Active-Active',
    what: 'Several data centres that all accept writes',
    who: [
      ['Redis', redis],
      ['Aerospike', 'https://aerospike.com/docs/database/learn/architecture/xdr/'],
      ['Hazelcast', hazelcast],
      ['AWS', `${aws}memorydb/latest/devguide/multi-region.html`],
    ],
    state: 'planned',
  },
  {
    name: 'Time Travel',
    what: 'Backups to object storage, return to any moment',
    who: [['Redis', `${redis}rs/databases/import-export/schedule-backups/`], ['Hazelcast', hazelcast], ['GridGain', gridgain]],
    state: 'planned',
  },
  { name: 'Sealed Files', what: 'Encrypted files', who: [['Aerospike', aerospike]], state: 'planned' },
  {
    name: 'Signed Audit Log',
    what: 'Audit record that nobody can change unseen',
    who: [
      ['Redis', `${redis}rs/security/audit-events/`],
      ['Aerospike', 'https://aerospike.com/docs/database/manage/security/audit-trail/'],
      ['Hazelcast', hazelcast],
    ],
    state: 'live',
  },
  {
    name: 'Company Login',
    what: 'Users from the company directory, single sign-on',
    who: [['Redis', 'https://redis.io/compare/open-source/'], ['Aerospike', aerospike], ['Hazelcast', hazelcast]],
    state: 'planned',
  },
  {
    name: 'NVMe Tier',
    what: 'More data than memory',
    who: [['Redis', 'https://redis.io/compare/open-source/'], ['AWS', `${aws}AmazonElastiCache/latest/dg/data-tiering.html`]],
    state: 'planned',
  },
  {
    name: 'Live Console',
    what: 'Operator for Kubernetes, console',
    who: [['Redis', `${redis}rs/monitoring/metrics_stream_engine/`], ['Aerospike', aerospike], ['Hazelcast', hazelcast], ['GridGain', gridgain]],
    state: 'planned',
  },
]
