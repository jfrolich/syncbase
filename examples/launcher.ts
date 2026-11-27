/**
 * Unified single-port launcher & HTTP/WebSocket gateway for all 3 Syncbase
 * example apps (`orchestrator`, `linear`, `issues`).
 *
 * Ideal for running all 3 apps behind a single Open Session Portal or local
 * port:
 *   /                -> Landing page with links to all 3 apps
 *   /orchestrator/   -> Local Agent Orchestrator (ACP + Claude/Codex + Yjs chat)
 *   /linear/         -> Linear Clone (List/Kanban, Cmd+K, Yjs specs, comments)
 *   /issues/         -> Issues Demo (Yjs CRDT + semantic commands + R2 stats)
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
  badge: string;
}

const APPS: AppTarget[] = [
  {
    prefix: "/orchestrator",
    name: "Agent Orchestrator",
    tagline:
      "Multi-agent session tree with streaming Yjs chat, inline tool cards, human ApprovalGates, and ACP / Claude Code / Codex drivers.",
    script: "examples/agent-orchestrator/server/dev-server.ts",
    port: Number(process.env.ORCHESTRATOR_INTERNAL_PORT ?? 18889),
    badge: "ACP + Claude / Codex",
  },
  {
    prefix: "/linear",
    name: "Linear Clone",
    tagline:
      "List & Kanban Board views, Cmd+K command palette, optimistic semantic mutations, Yjs collaborative specs, and Suspense comments.",
    script: "examples/linear/server/dev-server.ts",
    port: Number(process.env.LINEAR_INTERNAL_PORT ?? 18888),
    badge: "List + Kanban + Cmd+K",
  },
  {
    prefix: "/issues",
    name: "Issues Demo",
    tagline:
      "Minimal Syncbase reference app showing Stage 3 model decorators, Yjs CRDT descriptions, upvote commands, and live R2/WASM metrics.",
    script: "examples/issues/server/dev-server.ts",
    port: Number(process.env.ISSUES_INTERNAL_PORT ?? 18787),
    badge: "Rust WASM + R2",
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
  <title>Syncbase — Example Apps</title>
  <style>
    :root { color-scheme: dark; }
    * { box-sizing: border-box; }
    body {
      margin: 0; min-height: 100vh; background: #090b10; color: #edf2f7;
      font-family: -apple-system, BlinkMacSystemFont, "Inter", "Segoe UI", sans-serif;
      display: flex; align-items: center; justify-content: center; padding: 24px;
    }
    .wrap { max-width: 920px; width: 100%; }
    h1 { margin: 0 0 8px; font-size: 26px; letter-spacing: -0.02em; }
    .sub { margin: 0 0 28px; color: #8b98b1; font-size: 14px; line-height: 1.5; }
    .grid { display: grid; grid-template-columns: repeat(auto-fit, minmax(260px, 1fr)); gap: 16px; }
    a.card {
      display: flex; flex-direction: column; gap: 10px; text-decoration: none; color: inherit;
      background: #10141d; border: 1px solid #232b3b; border-radius: 12px; padding: 18px;
      transition: border-color 0.15s, transform 0.15s;
    }
    a.card:hover { border-color: #38bdf8; transform: translateY(-2px); }
    .head { display: flex; align-items: center; justify-content: space-between; gap: 8px; }
    .title { font-size: 16px; font-weight: 600; }
    .badge {
      font-size: 11px; color: #7dd3fc; background: rgba(56,189,248,0.12);
      border: 1px solid rgba(56,189,248,0.35); border-radius: 999px; padding: 2px 8px;
      font-family: ui-monospace, SFMono-Regular, Menlo, monospace;
    }
    .desc { font-size: 13px; color: #94a3b8; line-height: 1.5; flex: 1; }
    .foot { font-size: 12px; color: #38bdf8; font-weight: 500; }
  </style>
</head>
<body>
  <div class="wrap">
    <h1>Syncbase Example Apps</h1>
    <p class="sub">
      Local-first real-time sync backed by Rust WASM immutable segments, R2 range reads, Yjs CRDT fields, and React 19 Suspense.
      Open any app in two tabs (e.g. <code>?user=alice</code> and <code>?user=bob</code>) to test real-time multiplayer sync.
    </p>
    <div class="grid">
      ${APPS.map(
        (a) => `<a class="card" href="${a.prefix}/">
          <div class="head"><span class="title">${a.name}</span><span class="badge">${a.badge}</span></div>
          <div class="desc">${a.tagline}</div>
          <div class="foot">Open ${a.prefix}/ →</div>
        </a>`,
      ).join("")}
    </div>
  </div>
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
  `[syncbase-launcher] listening on http://127.0.0.1:${server.port} (/orchestrator, /linear, /issues)`,
);
