// Chooses what the page shows of the measured JSON records: node records.mjs PACKER.wasm FOLDER-OF-RECORDS
// The packer is the packing code of the server. It packs 2,000 records and tells for one of them which parts are its own.
import { closeSync, openSync, readFileSync, readSync, writeFileSync } from 'node:fs'

const [wasm, folder] = process.argv.slice(2)
const imports = { env: new Proxy({}, { get: () => () => 0 }) }
const { instance } = await WebAssembly.instantiate(readFileSync(wasm), imports)
const { room, weigh, sizes, parts, memory } = instance.exports
const start = (name) => {
  const b = Buffer.alloc(24 << 20), f = openSync(`${folder}/${name}.jsonl`)
  readSync(f, b); closeSync(f)
  return b.toString('utf8').split('\n').slice(0, -1)
}
// Records of projects and their robots: the page shows no private person.
const shown = {
  events: (l) => l.includes('"login":"doris-robot"') && l.includes('"apache/doris"') && l.length > 430 && l.length < 560,
  commits: (l) => l.includes('"R. Ryantm"') && l.length > 130 && l.length < 190,
}
const out = {}
for (const [name, fits] of Object.entries(shown)) {
  const all = start(name), one = all.find(fits)
  const lines = [...all.filter((l) => l !== one).slice(0, 1999), one]
  const text = new TextEncoder().encode(lines.join('\n'))
  const at = room(text.length)
  new Uint8Array(memory.buffer, at, text.length).set(text)
  const w = weigh()
  const [records, raw, packed] = new Uint32Array(memory.buffer, w, 4)
  const own = new Uint32Array(memory.buffer, sizes(), records)[records - 1]
  const p = parts(records - 1), n = new Uint32Array(memory.buffer, p, 1)[0]
  const lengths = [...new Uint32Array(memory.buffer, p + 4, n)]
  // The lengths count bytes, the text of these two is ASCII.
  if (new TextEncoder().encode(one).length !== one.length) throw new Error('not ASCII')
  let from = 0
  // Own and shared parts by turns, beginning with an own one.
  const cut = lengths.map((l) => one.slice(from, (from += l)))
  if (cut.join('') !== one) throw new Error('the parts do not make the record')
  out[name] = { cut, packed: own, mean: +(packed / records).toFixed(1) }
  console.log(name, records, 'records', (raw / records).toFixed(0), '->', (packed / records).toFixed(1), 'bytes, this one', own, ';', cut.filter((_, i) => i % 2 === 0).join('|'))
}
writeFileSync(new URL('src/data/records.json', import.meta.url), JSON.stringify(out, null, 1) + '\n')
