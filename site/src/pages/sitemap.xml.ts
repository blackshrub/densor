import type { APIRoute } from 'astro'

/** From astro.config.mjs: the day of the last change of the pages. */
declare const __CHANGED__: string
const pages = import.meta.glob<string>('./**/*.astro', { query: '?raw', import: 'default', eager: true })

/** Every page that search engines may show. One that is not for them says `index={false}`. */
export const GET: APIRoute = ({ site }) => {
  const names = Object.keys(pages).filter((file) => !pages[file].includes('index={false}'))
  const urls = names.map((file) => new URL(file.replace(/index\.astro$/, '').replace(/\.astro$/, '/'), site).href)
  const list = urls.sort().map((url) => `  <url><loc>${url}</loc><lastmod>${__CHANGED__}</lastmod></url>\n`)
  return new Response(`<?xml version="1.0" encoding="UTF-8"?>\n<urlset xmlns="http://www.sitemaps.org/schemas/sitemap/0.9">\n${list.join('')}</urlset>\n`)
}
