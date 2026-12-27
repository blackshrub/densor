// Block letters of any width. The height, the cuts and the corners stay as they are, only the mass between them grows or
// shrinks: so a word can be set exactly as wide as a number.
type Point = [number, number]
const path = (...p: Point[]) => 'M' + p.map(([x, y]) => `${+x.toFixed(1)} ${+y.toFixed(1)}`).join('L') + 'Z'
const box = (x: number, y: number, w: number, h: number) => path([x, y], [x + w, y], [x + w, y + h], [x, y + h])
// A block without its corners: top left, top right, bottom right, bottom left.
const block = (w: number, h: number, a = 0, b = 0, c = 0, d = 0) =>
  path([a, 0], [w - b, 0], [w, b], [w, h - c], [w - c, h], [d, h], [0, h - d], [0, a])
const upright = (x: number, from: number, to: number, g: number) => box(x - g / 2, from, g, to - from)
const level = (y: number, from: number, to: number, g: number) => box(from, y - g / 2, to - from, g)

// Width, height, width of a cut, size of a corner.
type Letter = (w: number, h: number, g: number, r: number) => string
const LETTERS: Record<string, Letter> = {
  A: (w, h, g, r) => block(w, h, r, r) + upright(w / 2, h * 0.24, h * 0.52, g) + upright(w / 2, h * 0.74, h, g),
  B: (w, h, g, r) =>
    block(w, h, 0, r, r) + upright(w / 2, h * 0.21, h * 0.4, g) + upright(w / 2, h * 0.6, h * 0.79, g) +
    path([w, h * 0.5 - r * 0.6], [w, h * 0.5 + r * 0.6], [w - r * 0.6, h * 0.5]),
  C: (w, h, g, r) => block(w, h, r, r, r, r) + upright(w / 2, h * 0.24, h * 0.76, g) + level(h / 2, w / 2 + g / 2, w, g),
  D: (w, h, g, r) => block(w, h, 0, r, r) + upright(w / 2, h * 0.24, h * 0.76, g),
  E: (w, h, g) => block(w, h) + level(h * 0.335, w * 0.45, w, g) + level(h * 0.665, w * 0.45, w, g),
  F: (w, h, g) => block(w, h) + level(h * 0.335, w * 0.45, w, g) + box(w * 0.6, h * 0.665, w * 0.4, h * 0.335),
  G: (w, h, g, r) => block(w, h, r, r, 0, r) + upright(w / 2, h * 0.24, h * 0.76, g) + level(h * 0.4, w / 2 + g / 2, w, g),
  H: (w, h, g) => block(w, h) + upright(w / 2, 0, h * 0.38, g) + upright(w / 2, h * 0.62, h, g),
  I: (w, h) => block(w, h),
  K: (w, h, g, r) =>
    block(w, h) + upright(w / 2, 0, h * 0.36, g) + upright(w / 2, h * 0.64, h, g) +
    path([w, h * 0.5 - r], [w, h * 0.5 + r], [w - r, h * 0.5]),
  L: (w, h) => block(w, h) + box(w * 0.55, 0, w * 0.45, h * 0.7),
  M: (w, h, g) =>
    block(w, h) + upright(w * 0.345, h * 0.3, h, g) + upright(w * 0.655, h * 0.3, h, g) +
    path([w / 2 - g, 0], [w / 2 + g, 0], [w / 2, h * 0.2]),
  N: (w, h, g) => block(w, h) + upright(w * 0.345, h * 0.3, h, g) + upright(w * 0.655, 0, h * 0.7, g),
  O: (w, h, g, r) => block(w, h, r, r, r, r) + upright(w / 2, h * 0.24, h * 0.76, g),
  P: (w, h, g, r) => block(w, h, 0, r) + upright(w / 2, h * 0.2, h * 0.44, g) + box(w * 0.55, h * 0.66, w * 0.45, h * 0.34),
  R: (w, h, g, r) =>
    block(w, h, 0, r) + upright(w / 2, h * 0.21, h * 0.42, g) + upright(w / 2, h * 0.66, h, g) +
    path([w, h * 0.54 - r * 0.6], [w, h * 0.54 + r * 0.6], [w - r * 0.6, h * 0.54]),
  S: (w, h, g, r) => block(w, h, r, 0, r, 0) + level(h * 0.335, w * 0.45, w, g) + level(h * 0.665, 0, w * 0.55, g),
  T: (w, h) => block(w, h) + box(0, h * 0.34, w * 0.27, h * 0.66) + box(w * 0.73, h * 0.34, w * 0.27, h * 0.66),
  V: (w, h, g) =>
    path([0, 0], [w, 0], [w, h * 0.62], [w * 0.72, h], [w * 0.28, h], [0, h * 0.62]) + upright(w / 2, 0, h * 0.66, g),
  Y: (w, h, g) =>
    path([0, 0], [w, 0], [w, h * 0.5], [w * 0.75, h * 0.66], [w * 0.75, h], [w * 0.25, h], [w * 0.25, h * 0.66], [0, h * 0.5]) +
    upright(w / 2, 0, h * 0.4, g),
}
const WIDE: Record<string, number> = { M: 1.35, N: 1.12, I: 0.46, L: 0.88, F: 0.92, E: 0.94 }

/** The letters of a word that is exactly `width` wide: one path and its place for each. */
export function word(text: string, width: number, height: number): { d: string; x: number }[] {
  const letters = [...text.toUpperCase()]
  const gap = Math.min(height * 0.07, width / letters.length / 5)
  const unit = (width - gap * (letters.length - 1)) / letters.reduce((n, c) => n + (WIDE[c] ?? 1), 0)
  let x = 0
  return letters.map((c) => {
    const w = unit * (WIDE[c] ?? 1)
    const l = { d: LETTERS[c]!(w, height, Math.min(height * 0.085, w * 0.2), Math.min(height * 0.18, w * 0.3)), x: +x.toFixed(1) }
    x += w + gap
    return l
  })
}
