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
if (!matchMedia('(prefers-reduced-motion: reduce)').matches) {
  const seen = new IntersectionObserver(
    (list, me) => {
      for (const { target, isIntersecting } of list) {
        if (!isIntersecting) continue
        me.unobserve(target)
        ;(target as HTMLElement).dataset.enter = ''
      }
    },
    { threshold: 0.3 },
  )
  for (const e of document.querySelectorAll<HTMLElement>('[data-enter]')) {
    // What is in view already stays as it is.
    if (e.getBoundingClientRect().top < innerHeight) continue
    e.dataset.enter = 'wait'
    seen.observe(e)
  }
}
export {}
