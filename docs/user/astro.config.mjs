import { defineConfig } from 'astro/config';
import starlight from '@astrojs/starlight';

export default defineConfig({
  integrations: [
    starlight({
      title: 'Bento Hancho',
      description: 'Scale your Bento proving infrastructure horizontally.',
      logo: {
        src: './src/assets/logo.svg',
        replacesTitle: true,
      },
      favicon: '/favicon.svg',
      customCss: ['./src/styles/custom.css'],
      social: [
        { icon: 'github', label: 'GitHub', href: 'https://github.com/zerokrab/bento-hancho' },
      ],
      sidebar: [
        {
          label: 'Overview',
          items: [
            { label: 'Introduction', slug: 'introduction' },
          ],
        },
        {
          label: 'Getting Started',
          items: [
            { label: 'Quickstart', slug: 'quickstart' },
          ],
        },
        {
          label: 'Reference',
          items: [
            { label: 'Configuration', slug: 'configuration' },
            { label: 'REST API', slug: 'api-reference' },
            { label: 'Operations', slug: 'operations' },
          ],
        },
      ],
      defaultLocale: 'root',
      locales: { root: { label: 'English', lang: 'en' } },
    }),
  ],
});
