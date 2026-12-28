// Into how many pieces records are cut, and how a size is written. Used on the page as well, so it holds no measured numbers.
export const SHOWN = ['redis', 'valkey', 'dragonfly', 'densor'] as const
export type Shown = (typeof SHOWN)[number]
export type Weights = Record<Shown, number>

export const COUNT = 500
/** Dollars for a GiB and month: Amazon ElastiCache for Valkey, cache.r7g.large in us-east-1, price list of 24 December 2026. */
export const PRICE = 9.79
/** The most that Redis Ltd., by its own word, lets one process grow to on its own platform. */
const PROCESS = 25e9
/** All were measured with 8 threads. In Dragonfly each of them has its own part of the keys. */
export const THREADS = 8
/** More blocks than this are not drawn. */
export const MOST = 80
/** How many pieces hold this many bytes. Each piece belongs to one thread, which is the only one that works on its keys. */
export const pieces = (s: Shown, bytes: number) => (s === 'densor' ? 1 : s === 'dragonfly' ? THREADS : Math.max(1, Math.ceil(bytes / PROCESS)))
export const room = (bytes: number) => {
  const gib = bytes / 2 ** 30
  return gib >= 1024 ? `${(gib / 1024).toFixed(1)} TiB` : gib >= 9.95 ? `${Math.round(gib)} GiB` : gib >= 0.95 ? `${gib.toFixed(1)} GiB` : `${Math.round(gib * 1024)} MiB`
}
export const form = (s: Shown, n: number) => (n === 1 ? 'one process' : s === 'dragonfly' ? `${n} shards` : `${n.toLocaleString('en')} processes`)
