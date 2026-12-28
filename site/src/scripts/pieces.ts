import { amount, form, less, MOST, pieces, PRICE, room, type Shown, type Weights } from '../lib/weight-forms'

interface Case {
  id: string
  name: string
  about: string
  /** Bytes of text on average, where that says how large a record is. */
  text?: number
  /** What Densor needs is not a number when nobody knows it: it depends on what repeats. */
  weights: Weights
  /** The other servers were not measured with these records but estimated. */
  guess?: boolean
}
const root = document.getElementById('pieces')!
const all = <T extends Element>(q: string) => [...root.querySelectorAll<T>(q)]
const one = <T extends Element>(q: string) => root.querySelector<T>(q)!
const cases = JSON.parse(root.dataset.cases!) as Case[]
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
const number = (i: HTMLInputElement) => amount(i.value)
const [needs, shop] = [root.querySelector('[data-out=needs]'), root.querySelector<HTMLElement>('[data-out=shop]')]
const [size, sized] = [root.querySelector<HTMLInputElement>('#text-size'), root.querySelector<HTMLElement>('[data-out=text]')]
const fields = [count, price, ...(size ? [size] : [])]
const strong = (text: string, more = '') => Object.assign(document.createElement('b'), { className: `num${more}`, textContent: text })

/** What is drawn at this moment: bytes for a record in each server, their number, and the memory of the one that is compared. */
type Look = Weights & { records: number; today: number }
let chosen = cases[0]!
let today = (todays.find((r) => r.checked) ?? todays[0]!).value as Shown
const aim = (): Look => ({ ...chosen.weights, records: number(count) * 1e6, today: chosen.weights[today] })
let now = aim()
let frame = 0
function draw(w: Look) {
  const most = Math.max(...rows.map((r) => w[r.server]).filter(Number.isFinite))
  const wide = rows[0]!.mass.clientWidth
  for (const { li, server, form: words, mass, blocks, back } of rows) {
    const known = Number.isFinite(w[server])
    mass.hidden = !known
    if (!known) {
      words.textContent = 'depends on what repeats in them'
      continue
    }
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
      back.textContent = `${room(Math.max(0, less(w.today * w.records, w.densor * w.records)))} less`
      back.style.visibility = (freed / most) * wide < back.offsetWidth + 8 ? 'hidden' : ''
    }
  }
}
/** What the choice means in money, also when Densor is the one that costs more. */
function judge() {
  const w = aim()
  const [there, here] = [w.today * w.records, w.densor * w.records]
  const dollars = Math.round((less(there, here) * number(price)) / 2 ** 30)
  const sum = strong(`$${Math.abs(dollars).toLocaleString('en')}`, dollars > 0 ? ' kept' : '')
  const known = Number.isFinite(here)
  needs?.replaceChildren(`${names[today]} needs `, strong(room(there)), ...(known ? [', Densor ', strong(room(here)), '.'] : ['.']))
  if (shop) shop.hidden = number(price) !== PRICE
  const out = one('[data-out=verdict]')
  if (!known) out.replaceChildren(strong(`$${Math.round((there * number(price)) / 2 ** 30).toLocaleString('en')}`), ` a month for ${names[today]}, and as much again for each replica. Paste some records to see what Densor needs.`)
  else if (dollars > 0) out.replaceChildren(sum, ` stays with you every month when you leave ${names[today]}, and as much again for each replica.`)
  else if (dollars < 0) out.replaceChildren(`Densor costs `, sum, ` more than ${names[today]}. For records like these ${names[today]} needs less memory.`)
  else out.replaceChildren(`Densor costs as much as ${names[today]}.`)
  // A point is narrow, so it does not count.
  for (const i of fields) i.style.setProperty('--n', String(Math.max(1, i.value.replace(/[.,]/, '').length)))
  if (sized) sized.hidden = chosen.text === undefined
}
function tell() {
  const n = count.value.trim() || '0'
  const known = rows.filter((r) => Number.isFinite(chosen.weights[r.server]))
  const each = known.map((r) => `${names[r.server]} ${Math.round(chosen.weights[r.server]).toLocaleString('en')}`).join(', ')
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
    // From a number that nobody knew there is no way in between.
    const at = (k: keyof Look) => (Number.isFinite(from[k]) ? from[k] + (to[k] - from[k]) * y : to[k])
    now = Object.fromEntries(Object.keys(to).map((k) => [k, at(k as keyof Look)])) as Look
    draw(now)
    if (x < 1) frame = requestAnimationFrame(step)
  }
  frame = requestAnimationFrame(step)
}
/** Shows another kind of records. */
function show(to: Case) {
  chosen = to
  if (size && to.text !== undefined && amount(size.value) !== to.text) size.value = String(to.text)
  if (to.id === 'size') cases.splice(0, cases.length, ...cases.filter((c) => c.id !== 'size'))
  if (!cases.some((c) => c.id === to.id)) cases.push(to)
  else cases[cases.findIndex((c) => c.id === to.id)] = to
  for (const b of all<HTMLElement>('[data-case]')) {
    if (b.dataset.case === to.id) b.hidden = false
    b.setAttribute('aria-pressed', String(b.dataset.case === to.id))
  }
  go()
}
for (const b of all<HTMLElement>('[data-case]')) b.addEventListener('click', () => show(cases.find((c) => c.id === b.dataset.case)!))
// What somebody weighed on the page of the features, in this tab: only the sizes, never the records.
try {
  const own = JSON.parse(sessionStorage.getItem('densor-own') ?? 'null') as Case | null
  if (own) {
    cases.push(own)
    one<HTMLElement>('[data-case=own]').hidden = false
    if (location.hash === '#pieces') show(own)
  }
} catch {
  // A browser that keeps nothing.
}
// Or on this page, just now.
document.addEventListener('weighed', (e) => show((e as CustomEvent<Case>).detail))
one('form').addEventListener('submit', (e) => e.preventDefault())
for (const i of [count, price]) i.addEventListener('input', go)
// Any other size, on a straight line through the two kinds of JSON that were measured. What Densor needs is not on it.
size?.addEventListener('input', () => {
  const text = amount(size.value)
  const same = cases.find((c) => c.text === text && c.id !== 'size')
  if (same) return show(same)
  const lines = JSON.parse(root.dataset.lines!) as Record<Shown, { fixed: number; slope: number }>
  const weights = Object.fromEntries(rows.map(({ server }) => [server, server === 'densor' ? NaN : lines[server].fixed + lines[server].slope * text])) as Weights
  show({ id: 'size', name: '', about: `values with ${text.toLocaleString('en')} bytes of text each`, text, guess: true, weights })
})
// What somebody runs today is asked twice on the page, here and where it says how to move. Both show the same answer.
for (const r of todays)
  r.addEventListener('change', () => {
    today = r.value as Shown
    go()
    const other = document.getElementById(`from-${today}`) as HTMLInputElement | null
    if (other && !other.checked) {
      other.checked = true
      other.dispatchEvent(new Event('change', { bubbles: true }))
    }
  })
document.getElementById('picker')?.addEventListener('change', (e) => {
  const same = todays.find((r) => `from-${r.value}` === (e.target as HTMLElement).id)
  if (!same || same.checked) return
  same.checked = true
  today = same.value as Shown
  go()
})
addEventListener('resize', () => draw(now))
