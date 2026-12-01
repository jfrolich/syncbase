# syncbase website

Landing page and API reference, served by one Cloudflare Worker at https://syncbase.org (also `syncbase.submodule.nl` and `syncbase-site.jaap-1cb.workers.dev`).

- `content/docs.md` is the single source of the API reference. It renders to `/docs` and ships verbatim as `/docs.md`; `/llms.txt` is generated from its headings.
- `content/index.html` (+ `content/snippets/*`) is the landing page; `content/index.md` is its Markdown twin at `/index.md`.
- `src/` holds the stylesheet, client script and favicon. Fonts (Geist, Geist Mono) are copied from the `geist` package.
- The Worker (`worker/handler.js`) embeds every asset and serves the Markdown twin of a page when the request sends `Accept: text/markdown`.

```bash
bun install
bun run dev          # build + serve the exact Worker on http://localhost:4321
bun run bundle       # dist/ + dist-worker/worker.js
wrangler deploy      # or upload dist-worker/worker.js through the Cloudflare API
```

When the API changes, update `content/docs.md` first: agents read it as-is.
