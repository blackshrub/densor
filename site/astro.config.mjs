import { execFileSync } from 'node:child_process'
import { defineConfig } from 'astro/config'

const git = (...words) => execFileSync('git', ['log', '-1', ...words], { encoding: 'utf8' }).trim()
// The page says from which code it was built, and the sitemap when the pages changed.
const code = git('--format=%h|%cd', '--date=format:%-d %B %Y').split('|')
const changed = git('--format=%cs', '--', 'src')

export default defineConfig({
  site: 'https://densor.io',
  build: { inlineStylesheets: 'always' },
  // Scripts stay in files, so that the page can forbid all others.
  vite: { build: { assetsInlineLimit: 0 }, define: { __CODE__: JSON.stringify(code), __CHANGED__: JSON.stringify(changed) } },
  devToolbar: { enabled: false },
})
