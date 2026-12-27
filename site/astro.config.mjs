import { execFileSync } from 'node:child_process'
import { defineConfig } from 'astro/config'

// The page says from which code it was built.
const code = execFileSync('git', ['log', '-1', '--format=%h|%cd', '--date=format:%-d %B %Y'], { encoding: 'utf8' }).trim().split('|')

export default defineConfig({
  site: 'https://densor.io',
  build: { inlineStylesheets: 'always' },
  // Scripts stay in files, so that the page can forbid all others.
  vite: { build: { assetsInlineLimit: 0 }, define: { __CODE__: JSON.stringify(code) } },
  devToolbar: { enabled: false },
})
