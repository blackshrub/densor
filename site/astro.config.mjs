import { execFileSync } from 'node:child_process'
import { cpSync, existsSync, readFileSync, writeFileSync } from 'node:fs'
import { defineConfig } from 'astro/config'

const git = (...words) => execFileSync('git', ['log', ...words], { encoding: 'utf8', cwd: '..' }).trim()
// The page says from which code it was built.
const code = git('-1', '--format=%h|%cd', '--date=format:%-d %B %Y').split('|')
// And the day on which each file of the pages and documents changed for the last time.
const days = {}
let day
for (const l of git('--format=%cs', '--name-only', '--', 'site/src', 'docs').split('\n')) {
  if (/^\d{4}-\d\d-\d\d$/.test(l)) day = l
  else if (l) days[l] ??= day
}

/** The sitemap has every page that search engines may show, with the day that the page itself names. */
const sitemap = {
  name: 'sitemap',
  hooks: {
    'astro:build:done': ({ dir, pages }) => {
      cpSync(new URL('../docs/pictures', import.meta.url), new URL('docs/pictures', dir), { recursive: true, filter: (f) => !/\.(py|json)$/.test(f) })
      const urls = pages.flatMap(({ pathname }) => {
        const file = new URL(`${pathname}index.html`, dir)
        const html = existsSync(file) ? readFileSync(file, 'utf8') : ''
        const at = html.match(/<link rel="canonical" href="([^"]+)"/)?.[1]
        const day = html.match(/"dateModified":"([^"]+)"/)?.[1]
        return at ? [`  <url><loc>${at}</loc>${day ? `<lastmod>${day}</lastmod>` : ''}</url>\n`] : []
      })
      writeFileSync(new URL('sitemap.xml', dir), `<?xml version="1.0" encoding="UTF-8"?>\n<urlset xmlns="http://www.sitemaps.org/schemas/sitemap/0.9">\n${urls.sort().join('')}</urlset>\n`)
    },
  },
}

export default defineConfig({
  site: 'https://densor.io',
  trailingSlash: 'always',
  build: { inlineStylesheets: 'always' },
  integrations: [sitemap],
  markdown: { syntaxHighlight: false, smartypants: false },
  // Scripts stay in files, so that the page can forbid all others.
  vite: { build: { assetsInlineLimit: 0 }, define: { __CODE__: JSON.stringify(code), __DAYS__: JSON.stringify(days) } },
  devToolbar: { enabled: false },
})
