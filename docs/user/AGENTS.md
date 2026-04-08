# docs/user — Bento Hancho Docs (Astro Starlight)

This directory is an Astro + Starlight documentation site deployed to Cloudflare Pages.

## Stack

- **Astro 5.x** + **@astrojs/starlight 0.37.x** — must be kept in sync (see Pitfalls)
- **zod ^3.25** — pinned to v3; do NOT upgrade to zod v4 (see Pitfalls)
- **Cloudflare Pages** — deployed via `.github/workflows/docs.yml` on push/PR to docs/user/**

## Commands

```bash
# From docs/user/
npm install
npm run dev      # local dev server at http://localhost:4321
npm run build    # production build to dist/
npm run preview  # preview the built site
```

## Structure

```
docs/user/
  astro.config.mjs              # Starlight config: sidebar, logo, fonts, social links
  package.json                  # astro + @astrojs/starlight + zod (pinned v3)
  tsconfig.json
  wrangler.toml                 # CF Pages project config + R2 binding declaration
  functions/
    bundles/
      [[catchall]].ts           # Pages Function: proxies /bundles/** from R2 (bundles/ prefix)
  src/
    content.config.ts           # Content collection config (Astro 5 requires this in src/)
    content/docs/               # All content pages (.md files)
      introduction.md
      quickstart.md
      configuration.md
      operations.md
      api-reference.md
    styles/custom.css           # zerokrab brand overrides (CSS custom properties)
    assets/logo.svg             # Crab + BENTO/HANCHO wordmark SVG
  public/
    favicon.svg                 # zerokrab crab icon
```

## Adding a new page

1. Create `src/content/docs/<slug>.md` with this frontmatter:
   ```markdown
   ---
   title: Your Page Title
   description: One-line description for SEO.
   draft: false
   ---
   ```
   **`draft: false` is required.** Starlight 0.37 + Astro 5 filters out pages where
   `data.draft !== false` in production builds. Pages without this field are excluded
   from the collection and cause sidebar slug errors.

2. Add the slug to the sidebar in `astro.config.mjs`:
   ```js
   { label: 'Your Page', slug: 'your-slug' }
   ```

## Pitfalls — read before touching dependencies

### astro + @astrojs/starlight must be kept in sync
| starlight version | required astro |
|---|---|
| 0.28.x | ^4.x |
| 0.29–0.37.x | ^5.x |
| 0.38.x+ | ^6.x |

Always check peer deps before bumping: `npm info @astrojs/starlight@<version> peerDependencies`

### zod must stay on v3
Starlight 0.37 uses Zod v3 schema syntax internally. If zod v4 is hoisted to the
top-level node_modules (e.g. by another dependency), Starlight's schema code breaks
with `Cannot read properties of undefined (reading '_zod')`. The `package.json` pins
`"zod": "^3.25.0"` to prevent this. Do not remove or bump this constraint.

### content.config.ts location
Astro 5 reads `src/content.config.ts`. Always edit that file, not any config at
the project root.

### social config format
Starlight 0.29+ uses array format:
```js
social: [{ icon: 'github', label: 'GitHub', href: '...' }]
```
Older versions (0.28.x) used object format: `{ github: 'url' }`. Don't mix them.

### draft: false is required in frontmatter
All content pages must include `draft: false` in frontmatter. Starlight 0.37 filters
out pages where `data.draft !== false` in production builds — pages without this field
are excluded and cause `slug does not exist` errors in the sidebar config.

## Brand tokens (custom.css)

zerokrab palette applied via Starlight CSS custom properties:
- `--sl-color-accent`: `#00ff88` (electric green)
- `--sl-color-black`: `#050a07` (near-black background)
- `--sl-color-text`: `#b8ffda` (soft green text)
- Headings: Orbitron 700 (Google Fonts)
- Body: Inter (Google Fonts)

## R2 Bundles Function

The Pages Function at `functions/bundles/[[catchall]].ts` serves objects from the
existing R2 bucket at the URL path `/bundles/**`.

### How it works
- CF Pages deploys any `functions/` directory alongside the static build output.
  The `[[catchall]]` double-bracket greedy segment matches any path under `/bundles/`,
  including filenames with dots (`.tar.zst`) or nested paths.
- URL path `/bundles/foo.tar.zst` → R2 key `bundles/foo.tar.zst`. The function
  prepends the `bundles/` prefix to match the key layout used by the
  `worker-bundle-upload.yml` workflow (objects are uploaded to `bundles/<version>.tar.zst`
  and `bundles/latest` in the bucket).
- The function reads from the `BUNDLES_BUCKET` R2 binding, forwards HTTP metadata
  (Content-Type, ETag, etc.), and sets a 1-hour cache header.
- 404 is returned if the key does not exist in the bucket.

### Wiring up the R2 binding
The bucket already exists — it is the same one configured in `worker-bundle-upload.yml`
via `secrets.R2_BUCKET`. You only need to add the binding in the CF dashboard once:

CF dashboard → Pages → `bento-hancho-docs` → Settings → Functions → R2 bucket bindings
- Variable name: `BUNDLES_BUCKET`
- R2 bucket: (the bucket named in `secrets.R2_BUCKET`)

The `wrangler.toml` `bucket_name` field is only used for local dev (`wrangler pages dev`);
the dashboard binding takes precedence in production.

### Files uploaded by the workflow
The `worker-bundle-upload.yml` workflow uploads two objects per run:
- `bundles/<short-sha>-<timestamp>.tar.zst` — the versioned tarball
- `bundles/latest` — plain text file containing the version tag of the latest upload

Both are accessible at `https://hancho.zerokrab.com/bundles/<key>`.

## Deployment

Deployed automatically by `.github/workflows/docs.yml`:
- Push to `main` → production deploy
- Any PR touching `docs/user/**` → preview deploy with URL comment on the PR

**CF Pages project name:** `bento-hancho-docs`
**Required secrets:** `CLOUDFLARE_API_TOKEN`, `CLOUDFLARE_ACCOUNT_ID`
