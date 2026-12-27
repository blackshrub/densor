// The measured numbers, as bench/score.py wrote them. Nothing on the page is typed by hand: what is not there stops the build.
import data from '../data/measured.json'

export type Server = keyof typeof data.names
export interface Line {
  what: string
  state: 'ahead' | 'tie' | 'behind'
  /** How many times better than the best of the others. */
  ratio: number
  best: Server
  values: Partial<Record<Server, number>>
}
export interface Group {
  title: string
  better: 'more' | 'less'
  unit: 'count' | 'ms' | 's' | 'us' | 'bytes' | 'gone'
  lines: Line[]
}
export const groups = data.groups as unknown as Group[]
export const names: Record<Server, string> = data.names
export const servers = Object.keys(names) as Server[]
export const { versions, machine } = data

export function group(title: string): Group {
  const g = groups.find((g) => g.title === title)
  if (!g) throw new Error(`no numbers for "${title}"`)
  return g
}
export function line(title: string, what: string): Line {
  const l = group(title).lines.find((l) => l.what === what)
  if (!l) throw new Error(`no numbers for "${title}": "${what}"`)
  return l
}
export function show(v: number | undefined, unit: Group['unit']): string {
  if (v === undefined) return ''
  if (unit === 'count') {
    if (v >= 1e6) return `${(v / 1e6).toFixed(2)}M`
    return v >= 1e4 ? `${Math.round(v / 1e3)}k` : v >= 100 ? Math.round(v).toLocaleString('en') : v.toFixed(1)
  }
  if (unit === 'gone') return v >= 1 || !v ? Math.round(v).toLocaleString('en') : 'under 1'
  if (unit === 'bytes') return Math.round(v).toLocaleString('en')
  return v < 1 ? v.toFixed(3) : v < 10 ? v.toFixed(2) : Math.round(v).toLocaleString('en')
}
export const day = new Date(`${machine.day}T12:00:00Z`).toLocaleDateString('en-GB', {
  day: 'numeric',
  month: 'long',
  year: 'numeric',
  timeZone: 'UTC',
})
