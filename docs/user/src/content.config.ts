     1|import { defineCollection } from 'astro:content';
     2|import { docsLoader } from '@astrojs/starlight/loaders';
     3|import { docsSchema } from '@astrojs/starlight/schema';
     4|
     5|export const collections = {
     6|	docs: defineCollection({ loader: docsLoader(), schema: docsSchema() }),
     7|};
     8|