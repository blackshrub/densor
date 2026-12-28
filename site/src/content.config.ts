// The documents of the repository. They are written once, in docs/, and shown on GitHub and here.
import { defineCollection } from 'astro:content'
import { glob } from 'astro/loaders'

export const collections = { docs: defineCollection({ loader: glob({ base: '../docs', pattern: '*.md', generateId: ({ entry }) => entry.replace('.md', '').toLowerCase() }) }) }
