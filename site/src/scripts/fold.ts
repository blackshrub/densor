import { pieces, rest, type Piece } from '../lib/record'
import type { Shown, Weights } from '../lib/weight-forms'
import type { Weighed } from './packer.worker'

const root = document.getElementById('fold')!
const one = <T extends Element>(q: string) => root.querySelector<T>(q)!
const calm = matchMedia('(prefers-reduced-motion: reduce)')

// ---- one record, folded

const [fold, sheet, turn] = [one<HTMLElement>('.fold'), one<HTMLElement>('.sheet'), one<HTMLElement>('.turn')]
const [whole, left] = [one<HTMLElement>('.whole'), one<HTMLElement>('.rest')]
const span = (p: Piece | null) => {
  const e = document.createElement(p ? 'span' : 'i')
  if (p) {
    e.className = p.own ? 'own' : 'shared'
    e.textContent = p.text
  }
  return e
}
/** The orange begins below the last line that is still needed. */
const measure = () => {
  const last = left.lastElementChild?.getBoundingClientRect()
  if (last) sheet.style.setProperty('--top', `${last.bottom - sheet.getBoundingClientRect().top + 6}px`)
}
/** Moves the own parts from their places in the text to where they stand without the rest, or back. */
function set(folded: boolean, atOnce = false) {
  measure()
  fold.dataset.state = folded ? 'folded' : 'whole'
  turn.setAttribute('aria-pressed', String(folded))
  turn.textContent = folded ? 'Show the whole record' : 'Fold the shared parts away'
  const time = atOnce || calm.matches ? 0 : 620
  const before = [...whole.querySelectorAll<HTMLElement>('.own')]
  const after = [...left.querySelectorAll<HTMLElement>('.own')]
  for (const a of sheet.getAnimations({ subtree: true })) if (!(a instanceof CSSTransition)) a.cancel()
  left.style.visibility = 'visible'
  const way = { duration: time, easing: 'cubic-bezier(0.3, 0, 0.1, 1)', fill: 'both', direction: folded ? 'normal' : 'reverse' } as const
  const places = after.map((e, i) => [before[i]!.getBoundingClientRect(), e.getBoundingClientRect()] as const)
  after.forEach((e, i) => {
    const [a, b] = places[i]!
    e.animate([{ transform: `translate(${a.left - b.left}px, ${a.top - b.top}px)` }, { transform: 'none' }], way)
  })
  for (const e of whole.children) e.animate([{ opacity: e.className === 'own' ? 0 : 1 }, { opacity: 0, offset: 0.5 }, { opacity: 0 }], way)
  for (const e of left.querySelectorAll('i')) e.animate([{ opacity: 0 }, { opacity: 0, offset: 0.6 }, { opacity: 1 }], way)
}
function put(r: { cut: string[]; packed: number }, whose: string) {
  const folded = fold.dataset.state === 'folded'
  if (folded) set(false, true)
  whole.replaceChildren(...pieces(r.cut).map(span))
  left.replaceChildren(...rest(r.cut).map(span))
  const bytes = new TextEncoder().encode(r.cut.join('')).length
  one('[data-out=freed]').textContent = r.packed < bytes ? `${(bytes - r.packed).toLocaleString('en')} bytes less` : ''
  one('[data-out=fold]').textContent =
    r.packed < bytes
      ? `Bold is what only this record has. The rest is in a dictionary that was learned from ${whose}: ${bytes.toLocaleString('en')} bytes of text become ${r.packed.toLocaleString('en')}.`
      : `This record has too little in common with the others, so it stays as it is: ${bytes.toLocaleString('en')} bytes of text.`
  set(true)
}
turn.addEventListener('click', () => set(fold.dataset.state !== 'folded'))
addEventListener('resize', () => fold.dataset.state === 'folded' && measure())
new IntersectionObserver(
  (seen, me) => {
    if (!seen.some((x) => x.isIntersecting)) return
    me.disconnect()
    setTimeout(() => fold.dataset.state === 'whole' && set(true), calm.matches ? 0 : 900)
  },
  { threshold: 0.85 },
).observe(sheet)

// ---- the visitor's own records

const [own, text, file] = [one<HTMLFormElement>('#own'), one<HTMLTextAreaElement>('#text'), one<HTMLInputElement>('#own input')]
const status = one<HTMLElement>('#own [role=status]')
const MOST = 5 << 20
/** What a measured event takes when the packer of this page packs it: the rest of the measured memory is for the key. */
const PACKED = Number(root.dataset.mean)
const MEASURED = Number(root.dataset.densor)
const lines = JSON.parse(root.dataset.lines!) as Record<Shown, { fixed: number; slope: number }>
let worker: Worker | undefined
const packer = () => (worker ??= new Worker(new URL('./packer.worker.ts', import.meta.url), { type: 'module' }))
text.addEventListener('focus', () => packer().postMessage({ id: 0 }), { once: true })
file.addEventListener('change', async () => {
  const f = file.files?.[0]
  if (!f) return
  const t = await f.slice(0, MOST).text()
  // A large file ends at its last whole line.
  text.value = f.size > MOST ? t.slice(0, t.lastIndexOf('\n')) : t
  file.value = ''
  own.requestSubmit()
})
/** The records in a text: the members of a JSON array, or the lines. */
function read(t: string): string[] {
  t = t.trim()
  if (t.startsWith('[')) {
    try {
      const a = JSON.parse(t) as unknown
      if (Array.isArray(a)) return a.map((x) => (typeof x === 'string' ? x : JSON.stringify(x)))
    } catch {
      // Lines, then.
    }
  }
  return t.split(/\r?\n/).filter((l) => l.trim())
}
let asked = 0
own.addEventListener('submit', async (e) => {
  e.preventDefault()
  const list = read(text.value.slice(0, MOST))
  if (list.length < 16) {
    status.textContent = list.length
      ? `${list.length === 1 ? 'This is one record' : `These are only ${list.length} records`}. Densor learns from what repeats, so paste some hundred.`
      : 'There is nothing to measure yet. Paste some records first.'
    return text.focus()
  }
  const button = own.querySelector('button')!
  button.disabled = true
  status.textContent = `Packing ${list.length.toLocaleString('en')} records …`
  const id = ++asked
  const w = packer()
  const answer = await new Promise<{ done?: Weighed; failed?: string }>((ok) => {
    const hear = ({ data }: MessageEvent<{ id: number; done?: Weighed; failed?: string }>) => {
      if (data.id !== id) return
      w.removeEventListener('message', hear)
      ok(data)
    }
    w.addEventListener('message', hear)
    w.addEventListener('error', () => ok({ failed: 'the packer did not start' }), { once: true })
    w.postMessage({ id, lines: list })
  })
  button.disabled = false
  if (!answer.done) {
    worker = undefined
    status.textContent = `That did not work: ${answer.failed}. Your text is still here, please try again.`
    return
  }
  const { records: n, raw, packed, one: sample } = answer.done
  const mean = raw / n
  const weights = Object.fromEntries(
    Object.entries(lines).map(([s, l]) => [s, l.fixed + l.slope * mean]),
  ) as Weights
  weights.densor = packed / n + (MEASURED - PACKED)
  let kept = true
  try {
    const about = `of your own records, ${Math.round(mean).toLocaleString('en')} bytes of text on average`
    const found = { id: 'own', name: 'Your own records', guess: true, weights, about }
    document.dispatchEvent(new CustomEvent('weighed', { detail: found }))
    sessionStorage.setItem('densor-own', JSON.stringify(found))
  } catch {
    kept = false
  }
  put(sample, `your ${n.toLocaleString('en')} records`)
  const say = (x: number) => Math.round(x).toLocaleString('en')
  status.replaceChildren(
    `${n.toLocaleString('en')} records, ${say(mean)} bytes of text on average. With the key, one takes about ${say(weights.valkey)} bytes in Valkey, ${say(weights.redis)} in Redis and ${say(weights.densor)} in Densor. `,
    ...(kept ? [Object.assign(document.createElement('a'), { href: document.getElementById('pieces') ? '#pieces' : '/#pieces', textContent: 'See what that is for millions of them' })] : []),
  )
})
