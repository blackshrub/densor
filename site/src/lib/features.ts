// The names of what Densor does, each with a picture and a number. docs/pictures/draw.py writes the data from the raw
// results, for this page and for the README. docs/FEATURES.md explains every name.
import data from '../data/features.json'

export interface Shape {
  /** A rectangle, a path or a text. */
  k: 'r' | 'p' | 't'
  /** What it is: the page gives each role its colour. */
  c: string
  x?: number
  y?: number
  w?: number
  h?: number
  d?: string
  s?: number
  t?: string
  /** Where a piece of a record comes from when the record is packed. */
  m?: number
}
export interface Feature {
  id: string
  name: string
  above: Shape[]
  below: Shape[]
  them: [string, string]
  ours: string
  what: string
}
export interface Days {
  server: 'densor' | 'redis' | 'valkey'
  setup: string
  shapes: Shape[]
  gone: number
  silence: number
}
export const features = data.tiles as unknown as Feature[]
export const days = data.days as unknown as Days[]
export const feature = (id: string): Feature => {
  const f = features.find((f) => f.id === id)
  if (!f) throw new Error(`no feature "${id}"`)
  return f
}
const role = (s: Shape) => (s.m === undefined ? `class="${s.c}"` : `class="${s.c} moved" style="--m:${s.m}px"`)
export const draw = (shapes: Shape[]) =>
  shapes
    .map((s) =>
      s.k === 'r'
        ? `<rect ${role(s)} x="${s.x}" y="${s.y}" width="${s.w}" height="${s.h}"/>`
        : s.k === 'p'
          ? `<path ${role(s)} d="${s.d}"/>`
          : `<text ${role(s)} x="${s.x}" y="${s.y}" font-size="${s.s}">${s.t}</text>`,
    )
    .join('')

const docs = '/docs'
/** Smaller things with a name: what it is in a few words, and one sentence for those who ask. */
export const more = [
  { id: 'change-stream', name: 'Change Stream', what: 'every change, also those you missed', text: 'Clients read each change with XREAD or a consumer group. Who was away goes on where it stopped, also after a restart or a failover.', link: `${docs}/changes/` },
  { id: 'instant-start', name: 'Instant Start', what: 'serves while it still loads', text: 'A saved file has a map of itself. After a restart clients are served at once, and a key that is not there yet comes first.', link: `${docs}/design/` },
  { id: 'warm-takeover', name: 'Warm Takeover', what: 'no cold cache on moving day', text: 'Densor takes the address of Dragonfly, Kvrocks, Garnet or a whole Memcached pool, and fetches a key when somebody asks for it.', link: `${docs}/switching/` },
  { id: 'mirror-back', name: 'Mirror Back', what: 'the way back stays open', text: 'After a move your old servers get every change. One command gives them the data again, for a whole cluster too.', link: `${docs}/switching/` },
  { id: 'preflight-check', name: 'Preflight Check', what: 'says what will not fit', text: 'It reads from your server for some seconds, changes nothing, and names commands, data and settings that would not work here.', link: `${docs}/switching/` },
  { id: 'memory-guard', name: 'Memory Guard', what: 'a full machine kills no server', text: 'When memory runs out, values are packed before more is written. Then writes are refused or old keys go.', link: `${docs}/design/` },
  { id: 'signed-audit-log', name: 'Signed Audit Log', what: 'a changed line shows', text: 'Who did what, each entry chained to the one before and signed with ML-DSA. One command checks the file.', link: `${docs}/audit/` },
  { id: 'dual-protocol', name: 'Dual Protocol', what: 'Redis and Memcached, same keys', text: 'Two ports, one set of data. Your Memcached clients can stay while new code speaks Redis.', link: `${docs}/compatibility/` },
  { id: 'built-in-metrics', name: 'Built-in Metrics', what: 'Prometheus without an exporter', text: '/metrics, /health and /ready come from the server itself, with the names that your dashboards know.', link: `${docs}/monitoring/` },
]
