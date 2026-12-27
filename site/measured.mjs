// Brings the numbers of a run of bench/all.sh to the page: node measured.mjs FOLDER
import { execFileSync } from 'node:child_process'
import { readFileSync, writeFileSync } from 'node:fs'

const folder = process.argv[2]
const bench = new URL('../bench/', import.meta.url).pathname
const scores = JSON.parse(execFileSync('python3', ['-I', `${bench}score.py`, folder, '--json'], { maxBuffer: 1 << 26 }))
const facts = readFileSync(`${folder}/facts.txt`, 'utf8')
const get = readFileSync(`${bench}get-servers.sh`, 'utf8')
const find = (text, r) => {
  const m = text.match(r)
  if (!m) throw new Error(`nothing fits ${r}`)
  return m[1].trim()
}
const versions = {
  densor: find(facts, /Densor server v=(\S+)/),
  redis: find(facts, /Redis server v=(\S+)/),
  valkey: find(facts, /Valkey server v=(\S+)/),
  redict: find(facts, /Redict server v=(\S+)/),
  dragonfly: find(facts, /dragonfly\s+(?:\x1b\S*?m)?v([\d.]+)/),
  memcached: find(facts, /memcached (\d\S+)/),
  // It does not say its own.
  pogocache: find(get, /pogocache-([\d.]+)\.tar/),
  keydb: find(facts, /KeyDB server v=(\S+)/),
  garnet: find(facts, /GarnetServer ([\d.]+)/),
  kvrocks: find(facts, /kvrocks version (\S+)/),
}
const machine = {
  day: find(facts, /^(\d{4}-\d\d-\d\d)/),
  processor: find(facts, /Model name:\s+(.*)/).replaceAll('(R)', '').replace(/\s*CPU\s*@.*/, ''),
  system: find(facts, /^"(.*)"$/m),
  kernel: find(facts, /^Linux (\d+\.\d+)/m),
  commit: find(facts, /^commit: (\w{7})/m),
}
writeFileSync(new URL('src/data/measured.json', import.meta.url), JSON.stringify({ machine, versions, ...scores }, null, 1) + '\n')
console.log(machine, versions, scores.groups.map((g) => `${g.title}: ${g.lines.length}`))
