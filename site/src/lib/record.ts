// A record cut into short pieces that stay together when the text wraps.
export interface Piece {
  text: string
  own: boolean
}
const LONG = 5
/** `cut`: parts that only this record has, and parts that others have too, by turns. */
export function pieces(cut: string[]): Piece[] {
  return cut.flatMap((part, i) => {
    const letters = [...part]
    const out: Piece[] = []
    for (let at = 0; at < letters.length; at += LONG) out.push({ text: letters.slice(at, at + LONG).join(''), own: i % 2 === 0 })
    return out
  })
}
/** What is left when the shared parts fold: own pieces, and a mark for each place that points to a shared part. */
export function rest(cut: string[]): (Piece | null)[] {
  return cut.flatMap((part, i) => (i % 2 === 0 ? pieces([part]) : part ? [null] : []))
}
