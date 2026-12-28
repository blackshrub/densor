// The measured numbers, as bench/score.py wrote them. Nothing on the page is typed by hand: what is not there stops the build.
import data from '../data/measured.json'
import type { Unit } from './show'

export { show } from './show'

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
  unit: Unit
  lines: Line[]
}
export const groups = data.groups as unknown as Group[]
export const names: Record<Server, string> = data.names
/** On pages about other servers a chart says which one is ours. */
export const fair = (s: Server) => (s === 'densor' ? `${names[s]} (ours)` : names[s])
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
export const day = new Date(`${machine.day}T12:00:00Z`).toLocaleDateString('en-GB', {
  day: 'numeric',
  month: 'long',
  year: 'numeric',
  timeZone: 'UTC',
})
