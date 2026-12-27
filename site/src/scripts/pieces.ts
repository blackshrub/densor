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
const todays = all<HTMLInputElement>('[name=today]')
const names = Object.fromEntries(rows.map((r) => [r.server, r.li.querySelector('.who b')!.textContent!])) as Record<Shown, string>
const number = (i: HTMLInputElement) => Math.max(0, parseFloat(i.value.replace(',', '.')) || 0)

/** What is drawn at this moment: bytes for a record in each server, their number, and the memory of the one that is compared. */
type Look = Weights & { records: number; today: number }
let chosen = measured
let today = (todays.find((r) => r.checked) ?? todays[0]!).value as Shown
const aim = (): Look => ({ ...chosen.weights, records: number(count) * 1e6, today: chosen.weights[today] })
let now = aim()
let frame = 0
function draw(w: Look) {
  const most = Math.max(...rows.map((r) => w[r.server]))
  const wide = rows[0]!.mass.clientWidth
  for (const { li, server, form: words, blocks, back } of rows) {
    const part = w[server] / most
    const bytes = w[server] * w.records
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
      const freed = Math.max(0, w.today - w.densor)
      const orange = back.parentElement!
      orange.style.setProperty('--freed', `${((freed / most) * 100).toFixed(2)}%`)
      back.textContent = `${room(freed * w.records)} back`
      back.style.visibility = (freed / most) * wide < back.offsetWidth + 8 ? 'hidden' : ''
    }
  }
}
/** What the choice means in money, also when Densor is the one that costs more. */
function judge() {
  const w = aim()
  const dollars = Math.round(((w.today - w.densor) * w.records * number(price)) / 2 ** 30)
  const sum = document.createElement('b')
  sum.className = dollars > 0 ? 'kept num' : 'num'
  sum.textContent = `$${Math.abs(dollars).toLocaleString('en')}`
  const out = one('[data-out=verdict]')
  if (dollars > 0) out.replaceChildren(sum, ` stays with you every month when you leave ${names[today]}, and as much again for each replica.`)
  else if (dollars < 0) out.replaceChildren(`Densor costs `, sum, ` more than ${names[today]}. For records like these ${names[today]} needs less memory.`)
  else out.replaceChildren(`Densor costs as much as ${names[today]}.`)
  // A point is narrow, so it does not count.
  for (const i of [count, price]) i.style.setProperty('--n', String(Math.max(1, i.value.replace(/[.,]/, '').length)))
}
function tell() {
  const n = count.value.trim() || '0'
  const each = rows.map((r) => `${names[r.server]} ${Math.round(chosen.weights[r.server]).toLocaleString('en')}`).join(', ')
  one('[data-out=about]').textContent =
    `Memory for ${n} million ${chosen.about}. ${chosen.guess ? 'Estimated from what we measured with other JSON.' : 'Measured with one million and multiplied.'} Bytes for each record: ${each}.`
}
/** Moves the drawing from what it shows to what is chosen now. */
function go() {
  judge()
  tell()
  const [from, to] = [{ ...now }, aim()]
  const start = performance.now()
  cancelAnimationFrame(frame)
  const step = (t: number) => {
    const x = calm.matches ? 1 : Math.min(1, Math.max(0, t - start) / 420)
    const y = 1 - (1 - x) ** 4
    now = Object.fromEntries(Object.keys(to).map((k) => [k, from[k as keyof Look] + (to[k as keyof Look] - from[k as keyof Look]) * y])) as Look
    draw(now)
    if (x < 1) frame = requestAnimationFrame(step)
  }
  frame = requestAnimationFrame(step)
}
/** Shows another kind of records. */
export function show(to: Case) {
  chosen = to
  if (!cases.some((c) => c.id === to.id)) cases.push(to)
  else cases[cases.findIndex((c) => c.id === to.id)] = to
  for (const b of all<HTMLElement>('[data-case]')) {
    if (b.dataset.case === to.id) b.hidden = false
    b.setAttribute('aria-pressed', String(b.dataset.case === to.id))
  }
  go()
}
for (const b of all<HTMLElement>('[data-case]')) b.addEventListener('click', () => show(cases.find((c) => c.id === b.dataset.case)!))
one<HTMLAnchorElement>('.own').addEventListener('click', (e) => {
  e.preventDefault()
  document.getElementById('own')!.scrollIntoView({ behavior: calm.matches ? 'auto' : 'smooth', block: 'center' })
  document.getElementById('text')!.focus({ preventScroll: true })
})
one('form').addEventListener('submit', (e) => e.preventDefault())
for (const i of [count, price]) i.addEventListener('input', go)
// What somebody runs today is asked twice on the page, here and where it says how to move. Both show the same answer.
for (const r of todays)
  r.addEventListener('change', () => {
    today = r.value as Shown
    go()
    const other = document.getElementById(`from-${today}`) as HTMLInputElement
    if (!other.checked) {
      other.checked = true
      other.dispatchEvent(new Event('change', { bubbles: true }))
    }
  })
document.getElementById('picker')!.addEventListener('change', (e) => {
  const same = todays.find((r) => `from-${r.value}` === (e.target as HTMLElement).id)
  if (!same || same.checked) return
  same.checked = true
  today = same.value as Shown
  go()
})
addEventListener('resize', () => draw(now))
