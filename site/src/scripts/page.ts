// The copy buttons, and drawings that run in when they are first seen.
const said = document.createElement('p')
said.className = 'hide'
said.role = 'status'
document.body.append(said)
for (const b of document.querySelectorAll<HTMLButtonElement>('[data-copy]')) {
  let back = 0
  b.addEventListener('click', async () => {
    const ok = await navigator.clipboard.writeText(b.dataset.copy!).then(
      () => true,
      () => false,
    )
    b.textContent = said.textContent = ok ? 'Copied' : 'Select the text to copy it'
    clearTimeout(back)
    back = window.setTimeout(() => {
      b.textContent = 'Copy'
      said.textContent = ''
    }, 1800)
  })
}
// What somebody runs today stands in the address, so that a link to it shows the same way over.
const picked = () => document.querySelector<HTMLInputElement>(`#picker input[id="${location.hash.slice(1).replace(/[^\w-]/g, '')}"]`)
const pick = () => {
  const p = picked()
  if (!p) return
  p.checked = true
  p.dispatchEvent(new Event('change', { bubbles: true }))
  document.getElementById('switch')!.scrollIntoView()
}
addEventListener('hashchange', pick)
pick()
document.getElementById('picker')?.addEventListener('change', (e) => {
  const id = (e.target as HTMLElement).id
  if (id.startsWith('from-') && location.hash.slice(1) !== id) history.replaceState(history.state, '', `#${id}`)
})
if (!matchMedia('(prefers-reduced-motion: reduce)').matches) {
  const seen = new IntersectionObserver(
    (list, me) => {
      for (const { target, isIntersecting } of list) {
        if (!isIntersecting) continue
        me.unobserve(target)
        ;(target as HTMLElement).dataset.enter = ''
      }
    },
    { rootMargin: '0px 0px -6% 0px' },
  )
  for (const e of document.querySelectorAll<HTMLElement>('[data-enter]')) {
    // What is in view already stays as it is.
    if (e.getBoundingClientRect().top < innerHeight) continue
    e.dataset.enter = 'wait'
    seen.observe(e)
  }
}
export {}
