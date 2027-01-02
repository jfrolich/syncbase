/**
 * Unified single-port launcher & HTTP/WebSocket gateway for the Syncbase
 * example apps (`orchestrator`, `linear`, `canvas`, `docs`, `spreadsheet`).
 *
 * Ideal for running the apps behind a single Open Session Portal or local
 * port:
 *   /                -> Landing page with links to the apps
 *   /orchestrator/   -> Local Agent Orchestrator (ACP + Claude/Codex + Yjs chat)
 *   /linear/         -> Linear Clone (List/Kanban, Cmd+K, Yjs specs, comments)
 *   /canvas/         -> Multiplayer Canvas (60 fps drag, cursors, AI layout overlays)
 *   /docs/           -> Collaborative Docs (Tiptap/Yjs, local search, sync groups, overlays)
 *   /spreadsheet/    -> Budget Planner (cell LWW, commands, what-if overlays)
 */

import path from "node:path";

const PORT = Number(process.env.PORT ?? 8890);
const REPO_ROOT = path.resolve(import.meta.dir, "..");

interface AppTarget {
  prefix: string;
  name: string;
  tagline: string;
  script: string;
  port: number;
}

const APPS: AppTarget[] = [
  {
    prefix: "/orchestrator",
    name: "Agent Orchestrator",
    tagline: "Drive Claude Code and Codex sessions with live chat and approvals.",
    script: "examples/agent-orchestrator/server/dev-server.ts",
    port: Number(process.env.ORCHESTRATOR_INTERNAL_PORT ?? 18889),
  },
  {
    prefix: "/linear",
    name: "Linear",
    tagline: "Issue tracking with list and board views, a command menu, and live docs.",
    script: "examples/linear/server/dev-server.ts",
    port: Number(process.env.LINEAR_INTERNAL_PORT ?? 18888),
  },
  {
    prefix: "/canvas",
    name: "Multiplayer Canvas",
    tagline: "Infinite whiteboard with live cursors, CRDT reactions, and AI layout overlays.",
    script: "examples/canvas/server/dev-server.ts",
    port: Number(process.env.CANVAS_INTERNAL_PORT ?? 18892),
  },
  {
    prefix: "/docs",
    name: "Collaborative Docs",
    tagline: "Team wiki with Yjs rich text, instant local search, sync-group spaces, and overlays.",
    script: "examples/docs/server/dev-server.ts",
    port: Number(process.env.DOCS_INTERNAL_PORT ?? 18893),
  },
  {
    prefix: "/spreadsheet",
    name: "Budget Planner",
    tagline: "Multiplayer operating plan with cell-level merges, math commands, and what-if overlays.",
    script: "examples/spreadsheet/server/dev-server.ts",
    port: Number(process.env.SPREADSHEET_INTERNAL_PORT ?? 18894),
  },
];

const children = APPS.map((app) =>
  Bun.spawn(["bun", "run", app.script], {
    cwd: REPO_ROOT,
    env: { ...process.env, PORT: String(app.port) },
    stdout: "inherit",
    stderr: "inherit",
  }),
);

function cleanup() {
  for (const child of children) {
    try {
      child.kill();
    } catch {}
  }
}

process.on("SIGINT", () => {
  cleanup();
  process.exit(0);
});
process.on("SIGTERM", () => {
  cleanup();
  process.exit(0);
});

async function waitForUpstream(port: number, timeoutMs = 15_000) {
  const start = Date.now();
  while (Date.now() - start < timeoutMs) {
    try {
      const res = await fetch(`http://127.0.0.1:${port}/api/stats`);
      if (res.ok) return;
    } catch {}
    await Bun.sleep(150);
  }
  throw new Error(`Timed out waiting for upstream on port ${port}`);
}

await Promise.all(APPS.map((a) => waitForUpstream(a.port)));

function matchApp(pathname: string): { app: AppTarget; rest: string } | null {
  for (const app of APPS) {
    if (pathname === app.prefix) {
      return { app, rest: "" };
    }
    if (pathname.startsWith(`${app.prefix}/`)) {
      return { app, rest: pathname.slice(app.prefix.length) };
    }
  }
  return null;
}

const LANDING_HTML = `<!doctype html>
<html lang="en">
<head>
  <meta charset="utf-8" />
  <meta name="viewport" content="width=device-width, initial-scale=1" />
  <title>Syncbase examples</title>
  <style>
    :root {
      color-scheme: light dark;
      --canvas: #f4f4f5; --panel: #ffffff; --border: rgba(15,16,20,0.08); --hover: rgba(15,16,20,0.035);
      --text: #1b1c1f; --muted: #6b6f76; --faint: #9a9ea6; --accent: #5e6ad2;
    }
    @media (prefers-color-scheme: dark) {
      :root {
        --canvas: #08090a; --panel: #0f1011; --border: rgba(255,255,255,0.07); --hover: rgba(255,255,255,0.03);
        --text: #eeeff1; --muted: #8a8f98; --faint: #5d6168;
      }
    }
    * { box-sizing: border-box; }
    body {
      margin: 0; min-height: 100vh; background: var(--canvas); color: var(--text);
      font: 13px/1.5 "Inter Variable", Inter, -apple-system, BlinkMacSystemFont, "Segoe UI", system-ui, sans-serif;
      -webkit-font-smoothing: antialiased; display: grid; place-items: center; padding: 24px;
    }
    main { width: 100%; max-width: 560px; }
    .mark { width: 28px; height: 28px; border-radius: 8px; background: var(--accent); display: grid; place-items: center; margin-bottom: 20px; }
    h1 { margin: 0 0 6px; font-size: 20px; font-weight: 600; letter-spacing: -0.015em; }
    p { margin: 0 0 28px; color: var(--muted); font-size: 14px; }
    code { font: 12px ui-monospace, SFMono-Regular, Menlo, monospace; color: var(--text); }
    .list { background: var(--panel); border-radius: 10px; box-shadow: 0 0 0 1px var(--border); overflow: hidden; }
    a.row {
      display: flex; align-items: center; gap: 14px; padding: 16px 18px; color: inherit; text-decoration: none;
      border-top: 1px solid var(--border); transition: background-color 120ms;
    }
    a.row:first-child { border-top: 0; }
    a.row:hover { background: var(--hover); }
    .text { flex: 1; min-width: 0; }
    .name { font-size: 14px; font-weight: 500; }
    .desc { color: var(--muted); }
    .path { color: var(--faint); font: 12px ui-monospace, SFMono-Regular, Menlo, monospace; }
    .arrow { color: var(--faint); transition: transform 120ms, color 120ms; }
    a.row:hover .arrow { color: var(--text); transform: translateX(2px); }
  </style>
</head>
<body>
  <main>
    <div class="mark">
      <svg width="16" height="16" viewBox="0 0 18 18" aria-hidden="true">
        <path d="M5.2 10.4a3.9 3.9 0 0 1 6.9-3.6M12.8 7.6a3.9 3.9 0 0 1-6.9 3.6" fill="none" stroke="#fff" stroke-width="1.6" stroke-linecap="round" />
      </svg>
    </div>
    <h1>Syncbase examples</h1>
    <p>Local-first apps on a WebAssembly sync engine. Open one in two tabs with <code>?user=</code> set differently to watch edits sync.</p>
    <div class="list">
      ${APPS.map(
        (a) => `<a class="row" href="${a.prefix}/">
          <div class="text">
            <div class="name">${a.name}</div>
            <div class="desc">${a.tagline}</div>
          </div>
          <span class="path">${a.prefix}</span>
          <svg class="arrow" width="14" height="14" viewBox="0 0 16 16" aria-hidden="true"><path d="M6 3.5 10.5 8 6 12.5" fill="none" stroke="currentColor" stroke-width="1.6" stroke-linecap="round" stroke-linejoin="round"/></svg>
        </a>`,
      ).join("")}
    </div>
  </main>
</body>
</html>`;

interface ProxyWsData {
  upstreamUrl: string;
  upstream?: WebSocket;
  queue: Array<string | Uint8Array>;
}

const server = Bun.serve<ProxyWsData>({
  hostname: "127.0.0.1",
  port: PORT,
  async fetch(req, srv) {
    const url = new URL(req.url);
    if (url.pathname === "/favicon.ico") {
      return new Response(null, { status: 204 });
    }
    if (url.pathname === "/" || url.pathname === "/index.html") {
      return new Response(LANDING_HTML, {
        headers: { "content-type": "text/html; charset=utf-8" },
      });
    }

    const matched = matchApp(url.pathname);
    if (!matched) {
      return new Response("Not found", { status: 404 });
    }
    const { app, rest } = matched;

    // Redirect bare `/linear` -> `/linear/` so relative `./assets/*` resolve cleanly
    if (rest === "") {
      return Response.redirect(`${url.origin}${app.prefix}/${url.search}`, 302);
    }

    // Proxy WebSocket upgrade
    if (req.headers.get("upgrade")?.toLowerCase() === "websocket") {
      const upstreamUrl = `ws://127.0.0.1:${app.port}${rest}${url.search}`;
      if (srv.upgrade(req, { data: { upstreamUrl, queue: [] } })) return undefined;
      return new Response("WebSocket upgrade failed", { status: 400 });
    }

    // Proxy HTTP request
    const upstreamUrl = `http://127.0.0.1:${app.port}${rest}${url.search}`;
    const headers = new Headers(req.headers);
    headers.delete("host");
    const init: RequestInit = { method: req.method, headers };
    if (req.method !== "GET" && req.method !== "HEAD") {
      init.body = await req.arrayBuffer();
    }
    const upstreamRes = await fetch(upstreamUrl, init);
    const outHeaders = new Headers(upstreamRes.headers);
    outHeaders.delete("content-encoding");
    outHeaders.delete("content-length");
    return new Response(upstreamRes.body, {
      status: upstreamRes.status,
      headers: outHeaders,
    });
  },
  websocket: {
    open(ws) {
      const upstream = new WebSocket(ws.data.upstreamUrl);
      ws.data.upstream = upstream;
      upstream.addEventListener("open", () => {
        for (const msg of ws.data.queue) {
          upstream.send(msg);
        }
        ws.data.queue.length = 0;
      });
      upstream.addEventListener("message", (ev) => {
        try {
          ws.send(ev.data as string | Uint8Array);
        } catch {}
      });
      upstream.addEventListener("close", (ev) => {
        try {
          ws.close(ev.code || 1000, ev.reason);
        } catch {}
      });
      upstream.addEventListener("error", () => {
        try {
          ws.close(1011, "upstream error");
        } catch {}
      });
    },
    message(ws, message) {
      const upstream = ws.data.upstream;
      const payload = typeof message === "string" ? message : new Uint8Array(message);
      if (upstream && upstream.readyState === WebSocket.OPEN) {
        upstream.send(payload);
      } else {
        ws.data.queue.push(payload);
      }
    },
    close(ws) {
      try {
        ws.data.upstream?.close();
      } catch {}
    },
  },
});

console.log(
  `[syncbase-launcher] listening on http://127.0.0.1:${server.port} (${APPS.map((a) => a.prefix).join(", ")})`,
);
