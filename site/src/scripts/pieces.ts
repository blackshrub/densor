import { form, MOST, pieces, room, type Shown, type Weights } from '../lib/weight-forms'

export interface Case {
  id: string
  name: string
  about: string
  weights: Weights
  /** The other servers were not measured with these records but estimated. */
  guess?: boolean
}
const root = document.getElementById('pieces')!
const all = <T extends Element>(q: string) => [...root.querySelectorAll<T>(q)]
const one = <T extends Element>(q: string) => root.querySelector<T>(q)!
const cases = JSON.parse(root.dataset.cases!) as Case[]
export const lines = JSON.parse(root.dataset.lines!) as Record<Shown, { fixed: number; slope: number }>
export const measured = cases[0]!
const calm = matchMedia('(prefers-reduced-motion: reduce)')

const rows = all<HTMLElement>('.rows li').map((li) => ({
  li,
  server: li.dataset.server as Shown,
  form: li.querySelector('.form')!,
  mass: li.querySelector<HTMLElement>('.mass')!,
  blocks: li.querySelector<HTMLElement>('.blocks')!,
  back: li.querySelector<HTMLElement>('.back b'),
}))
const [count, price] = [one<HTMLInputElement>('#count'), one<HTMLInputElement>('#price')]
const number = (i: HTMLInputElement) => Math.max(0, parseFloat(i.value.replace(',', '.')) || 0)

let chosen = measured
let now = { ...chosen.weights }
let frame = 0
function draw(w: Weights) {
  const most = Math.max(...Object.values(w))
  const records = number(count) * 1e6
  const wide = rows[0]!.mass.clientWidth
  for (const { li, server, form: words, blocks, back } of rows) {
    const part = w[server] / most
    const bytes = w[server] * records
    const n = pieces(server, bytes)
    li.style.setProperty('--part', `${(part * 100).toFixed(2)}%`)
    words.textContent = `${form(server, n)}, ${room(bytes)}`
    const drawn = Math.min(n, MOST)
    while (blocks.childElementCount > drawn) blocks.lastElementChild!.remove()
    while (blocks.childElementCount < drawn) blocks.append(document.createElement('i'))
    // Many small blocks stand closer together, and their squares are smaller.
    const each = (wide * part) / drawn
    if (each < 34) {
      blocks.style.setProperty('--gap', each < 10 ? '1px' : '2px')
      blocks.style.setProperty('--square', each < 9 ? '0px' : each < 20 ? '4px' : '6px')
    } else blocks.removeAttribute('style')
    if (back) {
      back.textContent = `${room(most * records - bytes)} back`
      back.style.visibility = (1 - part) * wide < back.offsetWidth + 24 ? 'hidden' : ''
    }
  }
  const saved = ((w.valkey - w.densor) * records * number(price)) / 2 ** 30
  one('[data-out=money]').textContent = `$${Math.round(Math.max(0, saved)).toLocaleString('en')}`
  for (const i of [count, price]) i.style.setProperty('--n', String(Math.max(1, i.value.length)))
}
function tell() {
  const n = count.value.trim() || '0'
  const each = rows.map((r) => Math.round(chosen.weights[r.server]).toLocaleString('en'))
  one('[data-out=about]').textContent =
    `Memory for ${n} million ${chosen.about}, ${chosen.guess ? 'estimated from our measurements' : 'counted up from what one million take'}: ` +
    `${each.slice(0, -1).join(', ')} and ${each.at(-1)} bytes for each.`
}
/** Shows another kind of records: the blocks grow or shrink to it. */
export function show(to: Case) {
  chosen = to
  if (!cases.some((c) => c.id === to.id)) cases.push(to)
  else cases[cases.findIndex((c) => c.id === to.id)] = to
  for (const b of all<HTMLElement>('[data-case]')) b.setAttribute('aria-pressed', String(b.dataset.case === to.id))
  tell()
  const from = { ...now }
  const start = performance.now()
  cancelAnimationFrame(frame)
  const step = (t: number) => {
    const x = calm.matches ? 1 : Math.min(1, Math.max(0, t - start) / 480)
    const y = 1 - (1 - x) ** 4
    now = Object.fromEntries(rows.map(({ server: s }) => [s, from[s] + (to.weights[s] - from[s]) * y])) as Weights
    draw(now)
    if (x < 1) frame = requestAnimationFrame(step)
  }
  frame = requestAnimationFrame(step)
}
for (const b of all<HTMLElement>('[data-case]')) {
  b.addEventListener('click', () => {
    const c = cases.find((c) => c.id === b.dataset.case)
    if (c) return show(c)
    // Nothing of the visitor's own is there yet.
    document.getElementById('own')!.scrollIntoView({ behavior: calm.matches ? 'auto' : 'smooth', block: 'center' })
    document.getElementById('text')!.focus({ preventScroll: true })
  })
}
one('form').addEventListener('submit', (e) => e.preventDefault())
for (const i of [count, price]) i.addEventListener('input', () => (draw(now), tell()))
addEventListener('resize', () => draw(now))
