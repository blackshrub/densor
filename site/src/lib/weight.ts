// What records take in memory, as measured.
import { line } from './numbers'
import { SHOWN, type Shown, type Weights } from './weight-forms'

export * from './weight-forms'
const MEMORY = 'Bytes of memory for each record'

export const cases = [
  { id: 'events', name: 'JSON events', size: '488 bytes', text: 488, what: 'JSON event of about 480 bytes', about: 'events of GitHub as JSON, 488 bytes of text on average' },
  { id: 'commits', name: 'Short JSON', size: '163 bytes', text: 163, what: 'JSON record of about 150 bytes', about: 'commits as JSON, 163 bytes of text on average' },
  { id: 'hash', name: 'Hashes', size: '8 fields', what: 'hash with 8 fields', about: 'hashes with 8 fields each' },
  { id: 'zset', name: 'Sorted sets', size: 'for a member', what: 'member of a sorted set', about: 'members of sorted sets, with their scores' },
  { id: 'small', name: 'Random values', size: '64 bytes', what: 'random value of 64 bytes', about: 'random values of 64 bytes, in which nothing repeats and nothing can be packed' },
].map(({ what, ...c }) => {
  const { values } = line(MEMORY, what)
  const weights = Object.fromEntries(SHOWN.map((s) => [s, Math.round(values[s]! * 10) / 10])) as Weights
  return { ...c, weights }
})
/**
 * For records that only the visitor has: what one takes in each server besides its text, and for each byte of text. A straight
 * line through the two sets of JSON records that were measured, so it is an estimate.
 */
export const lines = Object.fromEntries(
  SHOWN.map((s) => {
    const [a, b] = [cases[1]!, cases[0]!]
    const slope = (b.weights[s] - a.weights[s]) / (b.text! - a.text!)
    return [s, { fixed: a.weights[s] - slope * a.text!, slope }]
  }),
) as Record<Shown, { fixed: number; slope: number }>
