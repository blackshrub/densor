/** From astro.config.mjs: the day of the last commit that changed each file, by its path in the repository. */
declare const __DAYS__: Record<string, string>
/** The newest of these days. A file without a commit yet has none. */
export const changed = (...files: string[]) => files.flatMap((f) => __DAYS__[f] ?? []).sort().at(-1)
