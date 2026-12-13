// Builds the syncbase website into ./dist.
// Every HTML page gets a Markdown twin (`/docs` ⇄ `/docs.md`, `/` ⇄ `/index.md`).
import { mkdirSync, readFileSync, writeFileSync, copyFileSync, rmSync, readdirSync } from "node:fs";
import { join } from "node:path";
import { Marked, type Tokens } from "marked";
import { createHighlighter, type ThemeRegistration } from "shiki";

const ROOT = import.meta.dir;
const OUT = join(ROOT, "dist");
const ORIGIN = process.env.SITE_ORIGIN ?? "https://syncbase.org";
const VERSION = "0.0.2";

const read = (p: string) => readFileSync(join(ROOT, p), "utf8");

// ───────────────────────── syntax theme (quiet greys, one warm accent)

const theme: ThemeRegistration = {
  name: "syncbase-dark",
  type: "dark",
  colors: { "editor.background": "#00000000", "editor.foreground": "#d4d4da" },
  settings: [
    { settings: { foreground: "#d4d4da" } },
    { scope: ["comment", "punctuation.definition.comment"], settings: { foreground: "#5c5c66", fontStyle: "italic" } },
    { scope: ["keyword", "storage", "storage.type", "storage.modifier", "keyword.control", "keyword.operator.new", "keyword.operator.expression"], settings: { foreground: "#ff8a52" } },
    { scope: ["meta.decorator", "punctuation.decorator", "entity.name.function.decorator", "meta.decorator entity.name.function"], settings: { foreground: "#ff8a52" } },
    { scope: ["string", "string.quoted", "string.template", "punctuation.definition.string"], settings: { foreground: "#a8d8b9" } },
    { scope: ["constant.numeric", "constant.language", "constant.language.boolean"], settings: { foreground: "#f0c98b" } },
    { scope: ["entity.name.type", "support.type", "entity.name.class", "support.class", "entity.other.inherited-class", "meta.type.parameters"], settings: { foreground: "#9db8ff" } },
    { scope: ["entity.name.function", "support.function", "meta.function-call entity.name.function"], settings: { foreground: "#ededf0" } },
    { scope: ["variable.other.property", "meta.object-literal.key", "support.variable.property", "variable.other.object.property"], settings: { foreground: "#b8b8c2" } },
    { scope: ["punctuation", "meta.brace", "keyword.operator"], settings: { foreground: "#73737e" } },
    { scope: ["entity.name.tag", "support.class.component"], settings: { foreground: "#9db8ff" } },
    { scope: ["entity.other.attribute-name"], settings: { foreground: "#b8b8c2" } },
    { scope: ["variable.parameter"], settings: { foreground: "#d4d4da" } },
    { scope: ["string.unquoted", "entity.name.tag.toml", "support.type.property-name"], settings: { foreground: "#b8b8c2" } },
  ],
};

const highlighter = await createHighlighter({
  themes: [theme],
  langs: ["ts", "tsx", "bash", "toml", "json"],
});
const LANG_ALIAS: Record<string, string> = { typescript: "ts", sh: "bash", shell: "bash" };
function highlight(code: string, lang?: string): string {
  const l = LANG_ALIAS[lang ?? ""] ?? lang;
  if (!l || !highlighter.getLoadedLanguages().includes(l)) {
    return `<pre class="shiki"><code>${escapeHtml(code)}</code></pre>`;
  }
  return highlighter.codeToHtml(code, { lang: l, theme: "syncbase-dark" });
}

function escapeHtml(s: string) {
  return s.replace(/&/g, "&amp;").replace(/</g, "&lt;").replace(/>/g, "&gt;").replace(/"/g, "&quot;");
}
const slugify = (s: string) =>
  s.toLowerCase().replace(/<[^>]+>/g, "").replace(/`/g, "").replace(/&[a-z]+;/g, "").replace(/[^a-z0-9]+/g, "-").replace(/^-|-$/g, "");

// ───────────────────────── shared chrome

const ICONS: Record<string, string> = {
  copy: `<svg viewBox="0 0 16 16" fill="none" stroke="currentColor" stroke-width="1.3"><rect x="5.5" y="5.5" width="8" height="8" rx="1.5"/><path d="M10.5 5.5V3.5a1 1 0 0 0-1-1h-6a1 1 0 0 0-1 1v6a1 1 0 0 0 1 1h2"/></svg>`,
};
// The nav mark is the favicon, inlined. src/logo.svg is the full-size icon it was redrawn from,
// and src/logo-light.svg is that icon on a light base, for use outside this dark site.
const LOGO = readFileSync(join(ROOT, "src/favicon.svg"), "utf8").trim().replace("<svg ", `<svg aria-hidden="true" `);

function head(opts: { title: string; description: string; path: string; md: string }) {
  return `<!doctype html>
<html lang="en">
<head>
<meta charset="utf-8">
<script>document.documentElement.classList.add("js")</script>
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>${escapeHtml(opts.title)}</title>
<meta name="description" content="${escapeHtml(opts.description)}">
<meta name="theme-color" content="#08080a">
<link rel="canonical" href="${ORIGIN}${opts.path}">
<link rel="alternate" type="text/markdown" href="${opts.md}" title="Markdown">
<link rel="preload" href="/fonts/Geist-Variable.woff2" as="font" type="font/woff2" crossorigin>
<link rel="preload" href="/fonts/GeistMono-Variable.woff2" as="font" type="font/woff2" crossorigin>
<link rel="icon" href="/favicon.svg" type="image/svg+xml">
<link rel="stylesheet" href="/styles.css?v=${BUILD_ID}">
<meta property="og:title" content="${escapeHtml(opts.title)}">
<meta property="og:description" content="${escapeHtml(opts.description)}">
<meta property="og:type" content="website">
<meta property="og:url" content="${ORIGIN}${opts.path}">
</head>
<body>`;
}

function nav(active: "home" | "docs" | "architecture") {
  const cur = (k: string) => (k === active ? ` aria-current="page"` : "");
  const mdHref = active === "docs" ? "/docs.md" : active === "architecture" ? "/architecture.md" : "/index.md";
  return `<header class="nav"><div class="frame">
  <a class="brand" href="/">${LOGO}syncbase</a>
  <nav class="nav-links">
    <a href="/docs"${cur("docs")}>Docs</a>
    <a href="/architecture"${cur("architecture")}>Architecture</a>
    <a href="https://examples.syncbase.org">Examples</a>
    <a href="/#agents">Agents</a>
    <a href="/#different">Why syncbase</a>
  </nav>
  <div class="nav-right">
    <span class="pill">v${VERSION}</span>
    <a class="md-link" href="${mdHref}">.md</a>
    <a class="gh" href="https://github.com/jfrolich/syncbase">GitHub</a>
  </div>
</div></header>`;
}

const footer = `<footer class="section footer"><div class="frame">
  <div class="grid">
    <div><span class="label">syncbase</span><p>A local-first sync engine for apps where people and agents work on the same data.</p></div>
    <div><span class="label">Docs</span><a href="/docs#quickstart">Quickstart</a><a href="/architecture">Architecture</a><a href="/docs#models">Models</a><a href="/docs#server-cloudflare">Server</a></div>
    <div><span class="label">For agents</span><a href="/docs.md">docs.md</a><a href="/architecture.md">architecture.md</a><a href="/llms.txt">llms.txt</a><a href="/index.md">index.md</a></div>
    <div><span class="label">Project</span><a href="https://github.com/jfrolich/syncbase">GitHub</a><a href="/#spec">Specification</a><a href="/#limits">Limits</a></div>
  </div>
  <div class="colophon"><span>Apache License 2.0 · © 2026 Jaap Frolich</span><span>Built on Cloudflare Workers · set in Geist</span></div>
</div></footer>`;

const BUILD_ID = Date.now().toString(36);
const tail = `<script src="/app.js?v=${BUILD_ID}" defer></script></body></html>`;

function fill(html: string) {
  return html
    .replace(/\{\{icon:(\w+)\}\}/g, (_, n) => ICONS[n] ?? "")
    .replace(/\{\{origin\}\}/g, ORIGIN)
    .replace(/\{\{code:([\w.-]+)\}\}/g, (_, f: string) => {
      const ext = f.split(".").pop()!;
      return highlight(read(`content/snippets/${f}`).trimEnd(), ext);
    });
}

// ───────────────────────── docs

function stripFrontmatter(md: string): { meta: Record<string, string>; body: string } {
  const m = md.match(/^---\n([\s\S]*?)\n---\n/);
  if (!m) return { meta: {}, body: md };
  const meta: Record<string, string> = {};
  for (const line of m[1]!.split("\n")) {
    const i = line.indexOf(":");
    if (i > 0) meta[line.slice(0, i).trim()] = line.slice(i + 1).trim();
  }
  return { meta, body: md.slice(m[0].length) };
}

interface TocEntry { depth: number; text: string; id: string; children: TocEntry[] }

function renderDocs(md: string) {
  const toc: TocEntry[] = [];
  let h2n = 0;
  const marked = new Marked({ gfm: true });
  marked.use({
    renderer: {
      heading(this: any, { tokens, depth, text }: Tokens.Heading) {
        const inner = this.parser.parseInline(tokens);
        const id = slugify(text);
        if (depth === 1) return `<h1 id="${id}">${inner}</h1>`;
        if (depth === 2) {
          h2n++;
          toc.push({ depth, text: inner, id, children: [] });
          return `<h2 id="${id}"><span class="n">${String(h2n).padStart(2, "0")}</span><a class="anchor" href="#${id}">${inner}</a></h2>`;
        }
        if (depth === 3) toc.at(-1)?.children.push({ depth, text: inner, id, children: [] });
        return `<h${depth} id="${id}"><a class="anchor" href="#${id}">${inner}</a></h${depth}>`;
      },
      code({ text, lang }: Tokens.Code) {
        const label = lang ? `<span class="lang">${escapeHtml(lang)}</span>` : "";
        return `<div class="codeblock">${label}<button class="copy" data-copy-code aria-label="Copy code">${ICONS.copy}</button>${highlight(text, lang)}</div>`;
      },
      table(this: any, token: Tokens.Table) {
        const cell = (c: Tokens.TableCell) => this.parser.parseInline(c.tokens);
        const headRow = token.header.map((c) => `<th>${cell(c)}</th>`).join("");
        const rows = token.rows.map((r) => `<tr>${r.map((c) => `<td>${cell(c)}</td>`).join("")}</tr>`).join("");
        return `<div class="table"><table><thead><tr>${headRow}</tr></thead><tbody>${rows}</tbody></table></div>`;
      },
    },
  });
  const html = marked.parse(md) as string;
  return { html, toc };
}

function docsPage(md: string, meta: Record<string, string>) {
  const { html, toc } = renderDocs(md);
  const tocHtml = `<ol>${toc
    .map(
      (e) =>
        `<li><a href="#${e.id}" data-toc="${e.id}">${e.text}</a>${
          e.children.length ? `<ol>${e.children.map((c) => `<li><a href="#${c.id}" data-toc="${c.id}">${c.text}</a></li>`).join("")}</ol>` : ""
        }</li>`,
    )
    .join("")}</ol>`;
  const lines = md.split("\n").length;
  const words = md.split(/\s+/).length;
  return (
    head({ title: "API reference — syncbase", description: meta.description ?? "", path: "/docs", md: "/docs.md" }) +
    nav("docs") +
    `<div class="docs">
  <aside class="docs-nav"><span class="label">Reference · v${VERSION}</span>${tocHtml}</aside>
  <main class="docs-main"><article class="prose">
    ${html.replace("</h1>", `</h1><div class="doc-meta"><button class="btn" data-copy-page>${ICONS.copy} Copy as Markdown</button><a class="btn" href="/docs.md">Open docs.md</a></div>`)}
  </article></main>
  <aside class="docs-rail">
    <div class="agent-card">
      <span class="label"><span class="dot accent"></span>For agents</span>
      This reference is one Markdown file. Fetch it whole:
      <code>GET /docs.md</code>
      <code>Accept: text/markdown</code>
      <code>GET /llms.txt</code>
      <button class="btn" data-copy-page>${ICONS.copy} Copy as Markdown</button>
    </div>
    <div class="rail-meta">${lines} lines · ${words.toLocaleString("en")} words<br>source: website/content/docs.md</div>
  </aside>
</div>` +
    tail
  );
}

// ───────────────────────── llms.txt

function llmsTxt(toc: TocEntry[]) {
  return `# syncbase

> Local-first sync engine: a Rust database that runs in the client (WASM + OPFS) and on the server (Cloudflare Durable Objects + R2, or a self-hosted multi-node Bun/Node cluster over S3-compatible storage). Optimistic writes, one sequencer per workspace, sync-group authorization, semantic commands, CRDT fields, named overlays for agent drafts, presence. TypeScript SDK with React bindings; Swift and Kotlin via UniFFI. Version ${VERSION}, pre-release.

## Docs

- [Full API reference](${ORIGIN}/docs.md): the complete reference as one Markdown file
- [Architecture guide](${ORIGIN}/architecture.md): how syncbase works in plain words, with one worked example, a glossary and measurements
- [Landing page](${ORIGIN}/index.md): what syncbase is and why it exists

## Reference sections

${toc.map((e) => `- [${e.text.replace(/<[^>]+>/g, "").replace(/&lt;/g, "<").replace(/&gt;/g, ">").replace(/&quot;/g, '"').replace(/&#39;/g, "'").replace(/&amp;/g, "&")}](${ORIGIN}/docs#${e.id})`).join("\n")}

## Notes for agents

- Every HTML page has a Markdown twin: append \`.md\` or send \`Accept: text/markdown\`.
- Prefer field edits + \`save()\`, semantic commands for read-modify-write, CRDT fields for streamed text, overlays for proposals a human approves.
- Order user-sorted lists with fractional indexes: an indexed string field set from \`fractionalKeyBetween(prevKey, nextKey)\`, never an integer position.
`;
}

// ───────────────────────── emit

rmSync(OUT, { recursive: true, force: true });
mkdirSync(join(OUT, "fonts"), { recursive: true });
mkdirSync(join(OUT, "docs"), { recursive: true });
mkdirSync(join(OUT, "architecture"), { recursive: true });

const fontDir = join(ROOT, "node_modules/geist/dist/fonts");
copyFileSync(join(fontDir, "geist-sans/Geist-Variable.woff2"), join(OUT, "fonts/Geist-Variable.woff2"));
copyFileSync(join(fontDir, "geist-mono/GeistMono-Variable.woff2"), join(OUT, "fonts/GeistMono-Variable.woff2"));

for (const f of readdirSync(join(ROOT, "src"))) copyFileSync(join(ROOT, "src", f), join(OUT, f));

const docsRaw = read("content/docs.md");
const { meta, body } = stripFrontmatter(docsRaw);
writeFileSync(join(OUT, "docs.md"), body.trimStart());
writeFileSync(join(OUT, "docs/index.html"), docsPage(body, meta));
writeFileSync(join(OUT, "llms.txt"), llmsTxt(renderDocs(body).toc));
writeFileSync(join(OUT, "index.md"), read("content/index.md").replace(/\{\{origin\}\}/g, ORIGIN));
writeFileSync(join(OUT, "architecture.md"), read("content/architecture.md").replace(/\{\{origin\}\}/g, ORIGIN));

const architecture =
  head({
    title: "Architecture — how syncbase works",
    description:
      "How syncbase works, in plain words and pictures: a local copy on every device, one sequencer per workspace that orders changes, three rules for conflicts, offline edits, who sees what, agent drafts, and files in a storage bucket.",
    path: "/architecture",
    md: "/architecture.md",
  }) +
  nav("architecture") +
  fill(read("content/architecture.html")) +
  footer +
  tail;
writeFileSync(join(OUT, "architecture/index.html"), architecture);

const landing =
  head({
    title: "syncbase — the sync engine for people and agents",
    description:
      "syncbase is a local-first sync engine: a Rust database that runs in your app and at the edge. Instant reads, optimistic writes, live collaboration between people and AI agents.",
    path: "/",
    md: "/index.md",
  }) +
  nav("home") +
  fill(read("content/index.html")) +
  footer +
  tail;
writeFileSync(join(OUT, "index.html"), landing);

writeFileSync(
  join(OUT, "404.html"),
  head({ title: "Not found — syncbase", description: "", path: "/404", md: "/index.md" }) +
    nav("home") +
    `<main><section class="section hero"><div class="frame"><div class="grid"><div class="hero-copy" style="grid-column:1/-1;border:0;min-height:60vh"><span class="label"><span class="num">404</span> — No row with this id</span><h1 class="h-display">Not in this replica.</h1><p class="lede">The page you asked for was never synced. Try the <a href="/docs" style="text-decoration:underline">docs</a> or <a href="/docs.md" style="text-decoration:underline">docs.md</a>.</p></div></div></div></section></main>` +
    footer +
    tail,
);

console.log("built", readdirSync(OUT).join(" "));
