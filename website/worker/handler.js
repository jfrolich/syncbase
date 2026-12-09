// Prepended at bundle time: const ASSETS = { "/path": { type, etag, text | b64 } }.
const decoded = new Map();
function body(asset) {
  if (asset.text !== undefined) return asset.text;
  let bytes = decoded.get(asset);
  if (!bytes) {
    const bin = atob(asset.b64);
    bytes = new Uint8Array(bin.length);
    for (let i = 0; i < bin.length; i++) bytes[i] = bin.charCodeAt(i);
    decoded.set(asset, bytes);
  }
  return bytes;
}

// Each HTML page and its Markdown twin.
const PAGES = {
  "/": ["/index.html", "/index.md"],
  "/index.html": ["/index.html", "/index.md"],
  "/docs": ["/docs/index.html", "/docs.md"],
  "/docs/": ["/docs/index.html", "/docs.md"],
  "/docs/index.html": ["/docs/index.html", "/docs.md"],
  "/architecture": ["/architecture/index.html", "/architecture.md"],
  "/architecture/": ["/architecture/index.html", "/architecture.md"],
  "/architecture/index.html": ["/architecture/index.html", "/architecture.md"],
};

function wantsMarkdown(request) {
  const accept = request.headers.get("accept") || "";
  return /text\/markdown|text\/x-markdown/.test(accept) && !/text\/html/.test(accept.split(",")[0]);
}

function respond(request, path, status = 200, extra = {}) {
  const asset = ASSETS[path];
  const headers = new Headers({
    "content-type": asset.type,
    etag: asset.etag,
    "x-content-type-options": "nosniff",
    "referrer-policy": "strict-origin-when-cross-origin",
    ...extra,
  });
  const url = new URL(request.url);
  if (path.startsWith("/fonts/") || url.searchParams.has("v")) {
    headers.set("cache-control", "public, max-age=31536000, immutable");
  } else {
    headers.set("cache-control", "public, max-age=300, must-revalidate");
  }
  if (path.endsWith(".md") || path === "/llms.txt") headers.set("access-control-allow-origin", "*");
  if (status === 200 && request.headers.get("if-none-match") === asset.etag) {
    return new Response(null, { status: 304, headers });
  }
  return new Response(request.method === "HEAD" ? null : body(asset), { status, headers });
}

export default {
  async fetch(request) {
    if (request.method !== "GET" && request.method !== "HEAD") {
      return new Response("Method Not Allowed", { status: 405, headers: { allow: "GET, HEAD" } });
    }
    const url = new URL(request.url);
    let path = decodeURIComponent(url.pathname);

    if (path.length > 1 && path.endsWith("/") && path !== "/docs/") path = path.slice(0, -1);

    const page = PAGES[path];
    if (page) {
      const [html, md] = page;
      if (wantsMarkdown(request)) return respond(request, md, 200, { vary: "accept" });
      return respond(request, html, 200, { vary: "accept", link: `<${md}>; rel="alternate"; type="text/markdown"` });
    }
    if (ASSETS[path]) return respond(request, path);
    if (ASSETS[path + ".html"]) return respond(request, path + ".html");
    return respond(request, "/404.html", 404);
  },
};
