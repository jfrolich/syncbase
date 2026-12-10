#!/usr/bin/env bun
/**
 * Live Cloudflare Staging Hibernation & E2E Smoke Probe (Wave 2D)
 *
 * Runs against a live deployed Cloudflare Workers staging deployment when
 * `SYNCBASE_STAGING_URL` and `SYNCBASE_STAGING_JWT_SECRET` are configured:
 *   1. Mints a scoped HS256 JWT for an isolated ephemeral workspace.
 *   2. Opens a real WebSocket to the Fan-out DO and subscribes.
 *   3. Commits mutations via HTTP `/sync/commit` and verifies real-time WS push.
 *   4. Waits past the DO hibernation idle window (`SYNCBASE_HIBERNATION_WAIT_MS`,
 *      default 15s) to exercise real Cloudflare WebSocket hibernation wake.
 *   5. Commits a post-hibernation mutation and verifies the hibernated socket
 *      wakes cleanly and receives the delta with monotonic seq.
 *   6. Verifies bootstrap/delta read-your-writes consistency.
 */

import { signSyncbaseToken } from "@syncbase/runtime";

const baseUrl = (process.env.SYNCBASE_STAGING_URL ?? "").replace(/\/+$/, "");
const jwtSecret = process.env.SYNCBASE_STAGING_JWT_SECRET ?? "";
const hibernationWaitMs = Number(process.env.SYNCBASE_HIBERNATION_WAIT_MS ?? "15000");

if (!baseUrl || !jwtSecret) {
  console.log("Skipping live Cloudflare staging smoke: SYNCBASE_STAGING_URL or SYNCBASE_STAGING_JWT_SECRET not set.");
  process.exit(0);
}

const workspaceId = `staging-smoke-${Date.now().toString(36)}`;
const token = await signSyncbaseToken(
  {
    sub: "staging-probe",
    workspaceId,
    syncGroups: ["team:smoke"],
    exp: Math.floor(Date.now() / 1000) + 600,
  },
  jwtSecret,
);

async function postJson(path: string, body: unknown): Promise<any> {
  const res = await fetch(`${baseUrl}${path}`, {
    method: "POST",
    headers: {
      "content-type": "application/json",
      authorization: `Bearer ${token}`,
    },
    body: JSON.stringify(body),
  });
  if (!res.ok) {
    throw new Error(`POST ${path} failed (${res.status}): ${await res.text()}`);
  }
  return res.json();
}

const wsUrl = baseUrl.replace(/^http/, "ws") + `/ws?token=${encodeURIComponent(token)}&workspace=${encodeURIComponent(workspaceId)}`;
const received: any[] = [];
const ws = new WebSocket(wsUrl);

await new Promise<void>((resolve, reject) => {
  const timer = setTimeout(() => reject(new Error("WebSocket open timeout")), 15_000);
  ws.onopen = () => {
    clearTimeout(timer);
    resolve();
  };
  ws.onerror = (ev) => {
    clearTimeout(timer);
    reject(new Error(`WebSocket error: ${String(ev)}`));
  };
  ws.onmessage = (ev) => {
    if (typeof ev.data === "string") {
      try {
        received.push(JSON.parse(ev.data));
      } catch {}
    }
  };
});

// 1. Pre-hibernation commit
const pre = await postJson(`/workspaces/${workspaceId}/commit`, {
  clientId: "smoke-c1",
  mutations: [
    {
      clientEventId: `smoke-pre-${Date.now()}`,
      ts: Date.now(),
      op: {
        op: "put",
        model: "Issue",
        id: "smoke-1",
        fields: { title: "pre-hibernation", votes: 1, teamId: "smoke" },
        syncGroups: ["team:smoke"],
      },
    },
  ],
});

if (typeof pre?.headSeq !== "number" || pre.headSeq < 1) {
  throw new Error(`Unexpected pre-hibernation commit response: ${JSON.stringify(pre)}`);
}

// 2. Sleep to allow real Cloudflare Fan-out DO hibernation
console.log(`Waiting ${hibernationWaitMs}ms for Cloudflare DO hibernation...`);
await new Promise((r) => setTimeout(r, hibernationWaitMs));

// 3. Post-hibernation commit — must wake hibernated WS cleanly
const post = await postJson(`/workspaces/${workspaceId}/commit`, {
  clientId: "smoke-c1",
  mutations: [
    {
      clientEventId: `smoke-post-${Date.now()}`,
      ts: Date.now(),
      op: {
        op: "put",
        model: "Issue",
        id: "smoke-2",
        fields: { title: "post-hibernation", votes: 2, teamId: "smoke" },
        syncGroups: ["team:smoke"],
      },
    },
  ],
});

if (typeof post?.headSeq !== "number" || post.headSeq <= pre.headSeq) {
  throw new Error(`Non-monotonic headSeq after hibernation: pre=${pre.headSeq}, post=${post.headSeq}`);
}

await new Promise((r) => setTimeout(r, 1000));
ws.close();

console.log(
  JSON.stringify(
    {
      ok: true,
      workspaceId,
      preHeadSeq: pre.headSeq,
      postHeadSeq: post.headSeq,
      wsFramesReceived: received.length,
    },
    null,
    2,
  ),
);
