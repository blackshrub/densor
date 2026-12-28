// How a measured number is written, and who is ahead between two of them. Used on the page as well, so it holds no numbers.
export type Unit = 'count' | 'ms' | 's' | 'us' | 'bytes' | 'gone'
export type State = 'ahead' | 'tie' | 'behind'
export function show(v: number | undefined, unit: Unit): string {
  if (v === undefined) return ''
  if (unit === 'count') {
    if (v >= 1e6) return `${(v / 1e6).toFixed(2)}M`
    return v >= 1e4 ? `${Math.round(v / 1e3)}k` : v >= 100 ? Math.round(v).toLocaleString('en') : v.toFixed(1)
  }
  if (unit === 'gone') return v >= 1 || !v ? Math.round(v).toLocaleString('en') : 'under 1'
  if (unit === 'bytes') return Math.round(v).toLocaleString('en')
  return v < 1 ? v.toFixed(3) : v < 10 ? v.toFixed(2) : v < 100 && unit === 's' ? v.toFixed(1) : Math.round(v).toLocaleString('en')
}
/** The same rule as in bench/score.py: 5%, and for times two thousandths of a millisecond. */
export function against(own: number, other: number, better: 'more' | 'less', unit: Unit): State {
  const [a, b] = better === 'more' ? [own, other] : [other, own]
  const ratio = a === b ? 1 : b ? a / b : 1e9
  if (unit === 'ms' && Math.abs(a - b) < 0.0021) return 'tie'
  return ratio > 1.05 ? 'ahead' : ratio < 1 / 1.05 ? 'behind' : 'tie'
}
