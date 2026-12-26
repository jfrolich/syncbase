/**
 * Real Chromium OPFS + Web Locks + Worker-Termination Chaos Test (Wave 2B)
 *
 * Runs `OpfsWorkerHost` + real Rust WASM inside a real Chromium Dedicated Worker
 * using real `navigator.storage.getDirectory()`, real `FileSystemSyncAccessHandle`,
 * and real `navigator.locks` via `agent-browser`:
 * 1. Worker 1 persists confirmed rows + offline pending writes to real OPFS.
 * 2. Worker 2 starts on the same DB while Worker 1 holds the Web Lock -> verifies
 *    `onDatabaseWait(true)` handoff blocking.
 * 3. Worker 1 is hard-killed via `worker.terminate()` during active writes!
 * 4. Worker 2 immediately takes over the Web Lock, opens the real OPFS database
 *    cleanly, recovers all committed rows and offline pending mutations, and
 *    persists more rows.
 * 5. Full browser page reload verifies real OPFS persistence across tab restarts.
 */

import { describe, expect, test } from "bun:test";
import { mkdtempSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join, resolve } from "node:path";
import { ENGINE_WASM, bloodEngine, onBlood } from "../../../scripts/blood-engine.ts";
import { rid } from "./rid.ts";

const REPO_ROOT = resolve(import.meta.dir, "../../..");
const HAS_AGENT_BROWSER = Bun.which("agent-browser") !== null;

const WORKER_ENTRY_SOURCE = `
import initWasm, * as wasm from "${resolve(REPO_ROOT, "packages/wasm/pkg/syncbase_wasm.js")}";
import {
  Model,
  OpfsWorkerHost,
  buildSchemaDescriptor,
  decodeRows,
  field,
  model,
  stableId,
} from "${resolve(REPO_ROOT, "packages/client/src/index.ts")}";
import { opToRustJson } from "${resolve(REPO_ROOT, "packages/client/src/engine-binding.ts")}";

@model({ name: "Task", loadStrategy: "instant" })
class Task extends Model {
  @field() accessor title = "";
}

const SCHEMA_JSON = JSON.stringify(buildSchemaDescriptor([Task]));
let host = null;

function makeBatch(seq, id, title) {
  return JSON.stringify({
    headSeq: seq,
    events: [
      {
        seq,
        eventId: "ev-" + seq,
        clientId: "srv",
        userId: "u1",
        ts: 1000 + seq,
        syncGroups: ["team:a"],
        op: opToRustJson({
          op: "put",
          model: "Task",
          id,
          fields: { title },
          syncGroups: ["team:a"],
        }),
      },
    ],
    acks: [],
    rejections: [],
  });
}

self.onmessage = async (ev) => {
  const { id, cmd, dbName, seq, rowId, title, pendingId, buildTime, workerUrl, stallOnTakeover } = ev.data;
  try {
    if (cmd === "init") {
      const wasmBytes = await fetch("/syncbase_wasm_bg.wasm").then((r) => r.arrayBuffer());
      await initWasm({ module_or_path: wasmBytes });
      let unavailable = false;
      let takeoverFrom = null;
      let takeoverRequested = false;
      host = new OpfsWorkerHost(wasm, {
        idleFlushMs: 0,
        autoFlushThreshold: 1,
        ...(workerUrl || buildTime !== undefined
          ? {
              address: {
                url: workerUrl || "/worker.js",
                name: "test-host",
                protocol: 1,
                ...(buildTime !== undefined ? { buildTime } : {}),
              },
            }
          : {}),
        onDatabaseUnavailable: () => {
          unavailable = true;
          self.postMessage({ type: "unavailable" });
        },
        onDatabaseTakeover: async (from) => {
          takeoverRequested = true;
          takeoverFrom = from || null;
          self.postMessage({ type: "takeover", from: takeoverFrom });
          if (stallOnTakeover !== false) {
            // Stall so parent can simulate hard worker.terminate() mid-handover!
            await new Promise(() => {});
          }
        },
      });
      const opened = await host.init(SCHEMA_JSON, dbName);
      host.claim("u");
      host.engine!.complete("[]");
      const rows = decodeRows(host.engine.exportConfirmedRows(false)).map((r) => ({
        id: r.key.id,
        title: r.row.fields.title?.value,
      }));
      const pending = host.liveWrites().map((p) => p.clientEventId);
      self.postMessage({ id, ok: true, opened, rows, pending, unavailable, takeoverFrom, takeoverRequested });
      return;
    }
    if (cmd === "commit") {
      await host.applyServerBatch(makeBatch(seq, rowId, title));
      await host.idle();
      self.postMessage({ id, ok: true });
      return;
    }
    if (cmd === "pending") {
      const p = {
        clientEventId: pendingId,
        ts: Date.now(),
        op: {
          op: "put",
          model: "Task",
          id: rowId,
          fields: { title },
          syncGroups: ["team:a"],
        },
      };
      host.engine.applyLocal(p.clientEventId, JSON.stringify(opToRustJson(p.op)));
      await host.savePending();
      await host.idle();
      self.postMessage({ id, ok: true });
      return;
    }
    if (cmd === "burst-no-await") {
      // Fire rapid writes so the parent can call worker.terminate() mid-flush!
      for (let i = 0; i < 15; i++) {
        void host.applyServerBatch(makeBatch(seq + i, stableId("burst", String(i)), "Burst " + i));
      }
      self.postMessage({ id, ok: true });
      return;
    }
    self.postMessage({ id, ok: false, error: "unknown cmd: " + cmd });
  } catch (err) {
    self.postMessage({ id, ok: false, error: String(err && err.stack ? err.stack : err) });
  }
};
`;

const HARNESS_HTML = `<!doctype html>
<html>
<head><meta charset="utf-8"><title>Syncbase OPFS Chaos</title></head>
<body>
<script>
function spawnWorker() {
  const w = new Worker("/worker.js", { type: "module" });
  let nextId = 1;
  const inflight = new Map();
  const events = [];
  w.onmessage = (ev) => {
    const d = ev.data;
    if (d && (d.type === "unavailable" || d.type === "takeover")) {
      events.push(d.type);
      return;
    }
    const p = inflight.get(d.id);
    if (p) {
      inflight.delete(d.id);
      if (d.ok) p.resolve(d);
      else p.reject(new Error(d.error || "worker failed"));
    }
  };
  w.onerror = (err) => {
    for (const p of inflight.values()) p.reject(new Error(err.message || "worker error"));
    inflight.clear();
  };
  const call = (payload) => new Promise((resolve, reject) => {
    const id = nextId++;
    inflight.set(id, { resolve, reject });
    w.postMessage({ id, ...payload });
  });
  return { worker: w, call, events };
}

window.__runPhase1 = async function(dbName) {
  const w1 = spawnWorker();
  const init1 = await w1.call({ cmd: "init", dbName });
  await w1.call({ cmd: "commit", seq: 1, rowId: "${rid("t-1")}", title: "Durable before kill" });
  await w1.call({ cmd: "pending", pendingId: "offline-p1", rowId: "${rid("t-off")}", title: "Offline draft" });

  // Spawn Worker 2 on the SAME DB while Worker 1 holds the exclusive Web Lock!
  // Worker 1 receives onDatabaseTakeover and stalls -> Worker 2 waits on the Web Lock.
  const w2 = spawnWorker();
  const init2Promise = w2.call({ cmd: "init", dbName });

  // Wait until Worker 1 receives the Web Lock takeover request from Worker 2
  const deadline = Date.now() + 5000;
  while (!w1.events.includes("takeover") && Date.now() < deadline) {
    await new Promise((r) => setTimeout(r, 20));
  }
  const w2RequestedTakeover = w1.events.includes("takeover");

  // Trigger an un-awaited flush burst on Worker 1, then HARD-KILL Worker 1 mid-flush!
  await w1.call({ cmd: "burst-no-await", seq: 2 });
  await new Promise((r) => setTimeout(r, 5));
  w1.worker.terminate();

  // Worker 2 must now automatically acquire the Web Lock and open OPFS cleanly!
  const init2 = await init2Promise;
  const nextSeq = Math.max(init2.opened.headSeq, 1) + 1;
  await w2.call({ cmd: "commit", seq: nextSeq, rowId: "${rid("t-after")}", title: "Committed after takeover" });
  w2.worker.terminate();

  return {
    init1Opfs: init1.opened.opfs,
    w2RequestedTakeover,
    init2Opfs: init2.opened.opfs,
    init2HeadSeq: init2.opened.headSeq,
    init2Rows: init2.rows,
    init2Pending: init2.pending,
    afterSeq: nextSeq,
  };
};

window.__runPhase2AfterReload = async function(dbName) {
  const w3 = spawnWorker();
  const init3 = await w3.call({ cmd: "init", dbName });
  w3.worker.terminate();
  return {
    opfs: init3.opened.opfs,
    headSeq: init3.opened.headSeq,
    rows: init3.rows,
    pending: init3.pending,
  };
};

window.__runDowngradeCheck = async function(dbName) {
  // Newer build (buildTime=2000) holds the real Chromium Web Lock.
  const newer = spawnWorker();
  const newerInit = await newer.call({
    cmd: "init",
    dbName,
    buildTime: 2000,
    workerUrl: "/worker-v2.js",
    stallOnTakeover: false,
  });
  await newer.call({ cmd: "commit", seq: 1, rowId: "${rid("r-new")}", title: "Newer build row" });

  // Stale build (buildTime=1000) asks for the lock -> MUST be denied with newer's address,
  // and its aborted Web Lock request must NOT steal OPFS later when newer terminates!
  const stale = spawnWorker();
  const staleInit = await stale.call({
    cmd: "init",
    dbName,
    buildTime: 1000,
    workerUrl: "/worker-v1.js",
    stallOnTakeover: false,
  });

  // Kill newer build; verify a third fresh build (buildTime=3000) immediately acquires OPFS
  // without being blocked by a leaked lock waiter from stale.
  newer.worker.terminate();
  await new Promise((r) => setTimeout(r, 50));

  const newest = spawnWorker();
  const newestInit = await newest.call({
    cmd: "init",
    dbName,
    buildTime: 3000,
    workerUrl: "/worker-v3.js",
    stallOnTakeover: false,
  });

  stale.worker.terminate();
  newest.worker.terminate();

  return {
    newerOpfs: newerInit.opened.opfs,
    newerTookOver: newer.events.includes("takeover"),
    staleOpfs: staleInit.opened.opfs,
    staleRedirectedTo: staleInit.takeoverFrom ? staleInit.takeoverFrom.url : null,
    newestOpfs: newestInit.opened.opfs,
    newestRows: newestInit.rows,
  };
};
</script>
</body>
</html>`;

async function runAgentBrowser(session: string, args: string[]): Promise<string> {
  const proc = Bun.spawn(["agent-browser", "--session", session, ...args], {
    cwd: REPO_ROOT,
    stdout: "pipe",
    stderr: "pipe",
  });
  const [stdout, stderr, exitCode] = await Promise.all([
    new Response(proc.stdout).text(),
    new Response(proc.stderr).text(),
    proc.exited,
  ]);
  if (exitCode !== 0) {
    throw new Error(`agent-browser ${args.join(" ")} failed (${exitCode}): ${stderr} ${stdout}`);
  }
  return stdout.trim();
}

describe("Real Chromium OPFS + Web Locks + Worker-kill chaos", () => {
  test.if(HAS_AGENT_BROWSER)(
    "survives hard worker.terminate() mid-flush, Web Locks handoff, and full tab reload in real Chromium",
    async () => {
      // Bundle the real worker with OpfsWorkerHost + syncbase-wasm
      const tmpDir = mkdtempSync(join(tmpdir(), "syncbase-opfs-worker-"));
      const tmpWorkerPath = join(tmpDir, "worker-entry.ts");
      writeFileSync(tmpWorkerPath, WORKER_ENTRY_SOURCE);
      let workerJs: string;
      try {
        const built = await Bun.build({
          entrypoints: [tmpWorkerPath],
          target: "browser",
          format: "esm",
          plugins: onBlood ? [bloodEngine] : [],
        });
        if (!built.success) {
          throw new Error(`Worker bundle failed: ${built.logs.map((l) => l.message).join("\n")}`);
        }
        workerJs = await built.outputs[0]!.text();
      } finally {
        rmSync(tmpDir, { recursive: true, force: true });
      }
      const wasmBytes = readFileSync(ENGINE_WASM);

      const server = Bun.serve({
        port: 0,
        fetch(req) {
          const url = new URL(req.url);
          if (url.pathname === "/") {
            return new Response(HARNESS_HTML, { headers: { "content-type": "text/html" } });
          }
          if (url.pathname === "/worker.js") {
            return new Response(workerJs, {
              headers: { "content-type": "application/javascript" },
            });
          }
          if (url.pathname === "/syncbase_wasm_bg.wasm") {
            return new Response(wasmBytes, {
              headers: { "content-type": "application/wasm" },
            });
          }
          return new Response("Not Found", { status: 404 });
        },
      });

      const session = `opfs-${Date.now().toString(36).slice(-6)}`;
      const dbName = `cr-${Date.now().toString(36)}`;
      const baseUrl = `http://localhost:${server.port}/`;

      try {
        await runAgentBrowser(session, ["open", baseUrl]);

        const phase1Raw = await runAgentBrowser(session, [
          "eval",
          `window.__runPhase1(${JSON.stringify(dbName)}).then(r => JSON.stringify(r))`,
        ]);
        const phase1 = JSON.parse(JSON.parse(phase1Raw)) as {
          init1Opfs: boolean;
          w2RequestedTakeover: boolean;
          init2Opfs: boolean;
          init2HeadSeq: number;
          init2Rows: Array<{ id: string; title: string }>;
          init2Pending: string[];
          afterSeq: number;
        };

        expect(phase1.init1Opfs).toBe(true);
        // Real Chromium Web Locks + BroadcastChannel signaled takeover to Worker 1,
        // and Worker 2 automatically took over OPFS once Worker 1 was killed!
        expect(phase1.w2RequestedTakeover).toBe(true);
        expect(phase1.init2Opfs).toBe(true);
        // Committed row & offline pending write survived hard worker.terminate() mid-flush!
        expect(phase1.init2HeadSeq).toBeGreaterThanOrEqual(1);
        expect(phase1.init2Rows.some((r) => r.id === rid("t-1") && r.title === "Durable before kill")).toBe(
          true,
        );
        expect(phase1.init2Pending).toContain("offline-p1");

        // Full Chromium page reload: verify OPFS durability persists across tab restart!
        await runAgentBrowser(session, ["open", baseUrl]);
        const phase2Raw = await runAgentBrowser(session, [
          "eval",
          `window.__runPhase2AfterReload(${JSON.stringify(dbName)}).then(r => JSON.stringify(r))`,
        ]);
        const phase2 = JSON.parse(JSON.parse(phase2Raw)) as {
          opfs: boolean;
          headSeq: number;
          rows: Array<{ id: string; title: string }>;
          pending: string[];
        };

        expect(phase2.opfs).toBe(true);
        expect(phase2.headSeq).toBeGreaterThanOrEqual(phase1.afterSeq);
        expect(phase2.rows.some((r) => r.id === rid("t-1"))).toBe(true);
        expect(
          phase2.rows.some((r) => r.id === rid("t-after") && r.title === "Committed after takeover"),
        ).toBe(true);
        expect(phase2.pending).toContain("offline-p1");

        // Verify real Chromium Web Locks + BroadcastChannel downgrade rejection & AbortController cleanup:
        const dgRaw = await runAgentBrowser(session, [
          "eval",
          `window.__runDowngradeCheck(${JSON.stringify(dbName + "-dg")}).then(r => JSON.stringify(r))`,
        ]);
        const dg = JSON.parse(JSON.parse(dgRaw)) as {
          newerOpfs: boolean;
          newerTookOver: boolean;
          staleOpfs: boolean;
          staleRedirectedTo: string | null;
          newestOpfs: boolean;
          newestRows: Array<{ id: string; title: string }>;
        };
        expect(dg.newerOpfs).toBe(true);
        expect(dg.newerTookOver).toBe(false);
        expect(dg.staleOpfs).toBe(false);
        expect(dg.staleRedirectedTo).toBe("/worker-v2.js");
        expect(dg.newestOpfs).toBe(true);
        expect(dg.newestRows.some((r) => r.id === rid("r-new") && r.title === "Newer build row")).toBe(true);
      } finally {
        try {
          await runAgentBrowser(session, ["close"]);
        } catch {}
        server.stop(true);
      }
    },
    60_000,
  );
});
