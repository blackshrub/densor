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
/** `fine`: with one more digit, where close sizes stand side by side. */
export const room = (bytes: number, fine = false) => {
  const gib = bytes / 2 ** 30
  return gib >= 1024 ? `${(gib / 1024).toFixed(1)} TiB` : gib >= (fine ? 99.5 : 9.95) ? `${Math.round(gib)} GiB` : gib >= 0.95 ? `${gib.toFixed(1)} GiB` : `${Math.round(gib * 1024)} MiB`
}
const UNITS: Record<string, number> = { MiB: 2 ** 20, GiB: 2 ** 30, TiB: 2 ** 40 }
/** How much less the second is, counted with the sizes as they are shown, so that whoever checks the sum finds it right. */
export const less = (a: number, b: number) => {
  const [[x, unit], [y, other]] = [a, b].map((n) => room(n).split(' ')) as [[string, string], [string, string]]
  return unit === other ? (Number(x) - Number(y)) * UNITS[unit]! : a - b
}
/** A number as people type it: 1,000 is a thousand, and 2,5 is two and a half. */
export const amount = (t: string) => Math.max(0, parseFloat(/^\s*\d{1,3}(,\d{3})+(\.\d+)?\s*$/.test(t) ? t.replaceAll(',', '') : t.replace(',', '.')) || 0)
export const form = (s: Shown, n: number) => (n === 1 ? 'one process' : s === 'dragonfly' ? `${n} shards` : `${n.toLocaleString('en')} processes`)
