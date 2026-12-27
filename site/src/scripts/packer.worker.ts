// Packs the visitor's records with the packing code of the server, in the browser.
interface Packer {
  memory: WebAssembly.Memory
  room(n: number): number
  weigh(): number
  sizes(): number
  parts(record: number): number
}
export interface Weighed {
  records: number
  raw: number
  packed: number
  /** One of the records, cut into own and shared parts by turns, and what it takes packed. */
  one: { cut: string[]; packed: number }
}
let ready: Promise<Packer> | undefined
const load = () =>
  (ready ??= WebAssembly.instantiateStreaming(fetch('/packer.wasm'), { env: new Proxy({}, { get: () => () => 0 }) }).then(
    (w) => w.instance.exports as unknown as Packer,
  ))

addEventListener('message', async ({ data }: MessageEvent<{ id: number; lines?: string[] }>) => {
  try {
    const x = await load()
    if (!data.lines) return
    const text = new TextEncoder().encode(data.lines.join('\n'))
    // The memory may move when it grows, so every look at it comes after the call that could make it grow.
    const at = x.room(text.length)
    new Uint8Array(x.memory.buffer, at, text.length).set(text)
    const sums = x.weigh()
    const [records = 0, raw = 0, packed = 0] = new Uint32Array(x.memory.buffer, sums, 3)
    // The first of usual length that is short enough to show.
    const mean = raw / records
    const i = Math.max(0, data.lines.findIndex((l) => l.length > mean * 0.8 && l.length < mean * 1.2 && l.length < 900))
    const own = new Uint32Array(x.memory.buffer, x.sizes(), records)[i]!
    const p = x.parts(i)
    const n = new Uint32Array(x.memory.buffer, p, 1)[0]!
    const lengths = [...new Uint32Array(x.memory.buffer, p + 4, n)]
    const bytes = new TextEncoder().encode(data.lines[i])
    // A cut may go through a letter of several bytes: the decoder gives that letter to the part that completes it.
    const decoder = new TextDecoder()
    let from = 0
    const cut = lengths.map((l) => decoder.decode(bytes.subarray(from, (from += l)), { stream: true }))
    postMessage({ id: data.id, done: { records, raw, packed, one: { cut, packed: own } } satisfies Weighed })
  } catch (e) {
    postMessage({ id: data.id, failed: String(e) })
  }
})
