/**
 * Real Cloudflare `workerd` (Miniflare) verification & chaos suite for `@syncbase/cf`.
 *
 * Exercises real DO SQLite (100-param chunking, `transactionSync`), real R2 `onlyIf`
 * conditional writes, real `caches.default` (`createEdgeCachedR2`), real WebSocket
 * hibernation + 2,048-byte `serializeAttachment` overflow to DO SQLite, R2 `10058`/`429`
 * throttling & ambiguous PUT faults, DO evictions, duplicate at-least-once compaction
 * alarms, and Porcupine-style linearizability checking under concurrent chaos.
 */
import { afterAll, beforeAll, describe, expect, test } from "bun:test";
import { readFileSync } from "node:fs";
import path from "node:path";
import {
  SYNCBASE_BINARY_MIME,
  decodeWire,
  encodeWire,
  modelSubscriptionHash,
  subscriptionHash,
} from "@syncbase/client";
import { rid } from "../../client/test/rid.ts";
import { Miniflare, convertV4MiniflareOptions } from "miniflare";
import { ENGINE_WASM, rustEngine, onRust } from "../../../scripts/rust-engine.ts";
import {
  type HistoryOp,
  type KvOpInput,
  type KvOpOutput,
  checkLinearizability,
  createKvLinearizabilityModel,
} from "./linearizability.ts";

const WORKER_ENTRY = path.join(import.meta.dir, "workerd-worker.ts");

describe("Porcupine linearizability checker self-tests", () => {
  test("accepts valid concurrent read/write histories and rejects stale reads after completed writes", () => {
    const model = createKvLinearizabilityModel();

    // Valid concurrent overlap: client 1 writes a=1 at [0, 10], client 2 reads a=0 at [2, 8]
    // (can linearize read before write), then client 2 reads a=1 at [12, 15].
    const valid: HistoryOp<KvOpInput, KvOpOutput>[] = [
      { id: 1, clientId: "c1", call: 0, ret: 10, input: { kind: "put", key: "a", value: 1 }, output: { kind: "put", ok: true, seq: 1 } },
      { id: 2, clientId: "c2", call: 2, ret: 8, input: { kind: "read", key: "a" }, output: { kind: "read", value: null, headSeq: 0 } },
      { id: 3, clientId: "c2", call: 12, ret: 15, input: { kind: "read", key: "a" }, output: { kind: "read", value: 1, headSeq: 1 } },
    ];
    expect(checkLinearizability(valid, model).linearizable).toBe(true);

    // Invalid stale read: write a=1 completes at t=10, read starts at t=11 and sees null!
    const stale: HistoryOp<KvOpInput, KvOpOutput>[] = [
      { id: 1, clientId: "c1", call: 0, ret: 10, input: { kind: "put", key: "a", value: 1 }, output: { kind: "put", ok: true, seq: 1 } },
      { id: 2, clientId: "c2", call: 11, ret: 15, input: { kind: "read", key: "a" }, output: { kind: "read", value: null, headSeq: 0 } },
    ];
    expect(checkLinearizability(stale, model).linearizable).toBe(false);

    // Ambiguous write that timed out: legal whether or not it took effect.
    const ambiguous: HistoryOp<KvOpInput, KvOpOutput>[] = [
      { id: 1, clientId: "c1", call: 0, ret: 10, input: { kind: "put", key: "a", value: 7 }, output: { kind: "put", ok: true, seq: 1 }, ambiguous: true },
      { id: 2, clientId: "c2", call: 12, ret: 15, input: { kind: "read", key: "a" }, output: { kind: "read", value: null, headSeq: 0 } },
    ];
    expect(checkLinearizability(ambiguous, model).linearizable).toBe(true);
  });
});

describe("Real Cloudflare workerd (Miniflare) suite", () => {
  let mf: Miniflare;
  let baseUrl: string;

  beforeAll(async () => {
    const built = await Bun.build({
      entrypoints: [WORKER_ENTRY],
      target: "browser",
      format: "esm",
      plugins: [
        ...(onRust ? [rustEngine] : []),
        {
          name: "external-wasm",
          setup(build) {
            build.onResolve({ filter: /\.wasm$/ }, () => ({
              path: "./syncbase_wasm_bg.wasm",
              external: true,
            }));
          },
        },
      ],
    });
    if (!built.success) {
      throw new Error(`workerd-worker build failed: ${built.logs.map((l) => l.message).join("\n")}`);
    }
    const workerCode = await built.outputs[0]!.text();
    const wasmBytes = readFileSync(ENGINE_WASM);

    mf = new Miniflare(
      convertV4MiniflareOptions({
        compatibilityDate: "2026-01-01",
        durableObjects: {
          SEQUENCER: { className: "TestSequencerDO", useSQLite: true },
          FANOUT: { className: "TestFanoutDO", useSQLite: true },
          READER: { className: "TestReaderDO", useSQLite: true },
        },
        r2Buckets: ["SEGMENTS"],
        modules: [
          { type: "ESModule", path: "index.mjs", contents: workerCode },
          { type: "CompiledWasm", path: "syncbase_wasm_bg.wasm", contents: wasmBytes },
        ],
      }),
    );
    const ready = await mf.ready;
    baseUrl = ready.href.replace(/\/$/, "");
  }, 30_000);

  afterAll(async () => {
    if (mf) await mf.dispose();
  });

  function headers(ws: string, userId = "alice", groups = ["team:eng"]): Record<string, string> {
    return {
      "x-sb-ws": ws,
      "x-sb-user": userId,
      "x-sb-groups": groups.join(","),
    };
  }

  test("files round-trip through the R2 binding and respect current group membership", async () => {
    const url = `${baseUrl}/sync/files`;
    const ws = "file-upload";
    // Large enough to come in many parts.
    const body = new Uint8Array(5 * 1024 * 1024 + 3).map((_, i) => i * 31 + (i >> 16));
    const res = await fetch(`${url}?name=caf%C3%A9.png&syncGroup=team:eng`, {
      method: "POST", headers: { ...headers(ws), "content-type": "image/png" }, body,
    });
    expect(res.status).toBe(201);
    const { id } = await res.json() as { id: string };
    const path = `${url}/${id}`;
    const file = await fetch(path, { headers: headers(ws, "bob") });
    expect(file.headers.get("content-disposition")).toBe("attachment; filename*=UTF-8''caf%C3%A9.png");
    expect(file.headers.get("content-type")).toBe("image/png");
    expect(file.headers.get("content-length")).toBe(String(body.length));
    expect(Bun.hash(await file.arrayBuffer())).toBe(Bun.hash(body));
    expect((await fetch(path, { headers: headers(ws, "alice", ["team:other"]) })).status).toBe(404);
    const sign = await fetch(`${path}/sign`, { method: "POST", headers: headers(ws, "bob") });
    const { link } = await sign.json() as { link: string };
    const image = await fetch(`${path}?link=${link}`);
    expect(image.headers.get("content-disposition")).toStartWith("inline;");
    expect(Bun.hash(await image.arrayBuffer())).toBe(Bun.hash(body));
    const some = await fetch(`${path}?link=${link}`, { headers: { range: "bytes=1000-3000000" } });
    expect([some.status, some.headers.get("content-length"), some.headers.get("content-range")]).toEqual([206, "2999001", `bytes 1000-3000000/${body.length}`]);
    expect(Bun.hash(await some.arrayBuffer())).toBe(Bun.hash(body.slice(1000, 3_000_001)));
    const part = async (name: string) => (await (await fetch(url, { method: "POST", headers: headers(ws), body: name.repeat(100_000) })).json() as { id: string }).id;
    const [one, two] = [await part("a"), await part("b")];
    const join = (user: string) => fetch(`${url}?name=both&part=${two}&part=${one}`, { method: "POST", headers: headers(ws, user) });
    expect((await join("bob")).status).toBe(404);
    const both = await fetch(`${url}/${(await (await join("alice")).json() as { id: string }).id}`, { headers: headers(ws) });
    expect(both.headers.get("content-length")).toBe("200000");
    expect(await both.text()).toBe("b".repeat(100_000) + "a".repeat(100_000));
    const middle = await fetch(both.url, { headers: { ...headers(ws), range: "bytes=99998-100000" } });
    expect([middle.status, middle.headers.get("content-length"), await middle.text()]).toEqual([206, "3", "bba"]);
    // Without a length it is stored in pieces of 8 MiB.
    const long = new Uint8Array(20 * 1024 * 1024 + 3).map((_, i) => i * 31 + (i >> 16));
    const streamed = await (await fetch(url, { method: "POST", headers: headers(ws), body: new Blob([long]).stream() })).json() as { id: string; size: number };
    expect(streamed.size).toBe(long.length);
    expect(Bun.hash(await (await fetch(`${url}/${streamed.id}`, { headers: headers(ws) })).arrayBuffer())).toBe(Bun.hash(long));
    const from = 8 * 1024 * 1024 - 2, over = await fetch(`${url}/${streamed.id}`, { headers: { ...headers(ws), range: `bytes=${from}-${from + 9_000_000}` } });
    expect(Bun.hash(await over.arrayBuffer())).toBe(Bun.hash(long.slice(from, from + 9_000_001)));
    // One that is cut off is no file.
    const stored = async () => (await (await mf.getR2Bucket("SEGMENTS")).list()).objects.filter((o) => o.key.includes("/files/")).length, before = await stored();
    const cut = await Bun.connect({ hostname: "127.0.0.1", port: Number(new URL(baseUrl).port), socket: { data() {} } });
    cut.write(`POST /sync/files HTTP/1.1\r\nHost: x\r\n${Object.entries(headers(ws)).map(([k, v]) => `${k}: ${v}\r\n`).join("")}Transfer-Encoding: chunked\r\n\r\n5\r\nhello\r\n`);
    await Bun.sleep(300);
    cut.terminate();
    await Bun.sleep(700);
    expect(await stored()).toBe(before);
    expect((await fetch(path, { headers: headers(ws), method: "DELETE" })).status).toBe(204);
    expect((await fetch(path, { headers: headers(ws) })).status).toBe(404);
    expect((await fetch(`${path}?link=${link}`)).status).toBe(404);
  });

  async function mutate(
    ws: string,
    mutations: Array<{
      localSeq: number;
      clientEventId: string;
      op: Record<string, unknown>;
    }>,
    userId = "alice",
    groups = ["team:eng"],
  ) {
    const res = await fetch(`${baseUrl}/sync/mutate`, {
      method: "POST",
      headers: { ...headers(ws, userId, groups), "content-type": "application/json" },
      body: JSON.stringify({ mutations }),
    });
    if (!res.ok) throw new Error(`mutate failed (${res.status}): ${await res.text()}`);
    return (await res.json()) as {
      events: Array<{ seq: number; clientEventId?: string }>;
      rejected: Array<{ clientEventId: string; reason: string }>;
      headSeq: number;
    };
  }

  async function queryItems(
    ws: string,
    spec: Record<string, unknown>,
    userId = "alice",
    groups = ["team:eng"],
  ) {
    const res = await fetch(`${baseUrl}/sync/query`, {
      method: "POST",
      headers: { ...headers(ws, userId, groups), "content-type": "application/json" },
      body: JSON.stringify({ spec }),
    });
    if (!res.ok) throw new Error(`query failed (${res.status}): ${await res.text()}`);
    return (await res.json()) as {
      hits: Array<{ id: string; row: { fields: Record<string, { value?: unknown }> } }>;
      headSeq: number;
    };
  }

  async function ctrl(
    ws: string,
    pathSuffix: string,
    method: "GET" | "POST" = "POST",
    body?: unknown,
  ) {
    const res = await fetch(`${baseUrl}${pathSuffix}`, {
      method,
      headers: {
        ...headers(ws),
        ...(body !== undefined ? { "content-type": "application/json" } : {}),
      },
      body: body !== undefined ? JSON.stringify(body) : undefined,
    });
    if (!res.ok) throw new Error(`ctrl ${pathSuffix} failed (${res.status}): ${await res.text()}`);
    return res.json();
  }

  test("DO SQLite >100-param chunked commit, real R2 onlyIf writes, and caches.default bypass on manifest updates", async () => {
    const ws = "ws-sqlite-r2-cache";

    // 150 rows in a single commit batch forces chunked SQLite INSERTs under Cloudflare's 100-param limit.
    const batch = Array.from({ length: 150 }, (_, i) => ({
      localSeq: i + 1,
      clientEventId: `bulk-${i}`,
      op: {
        op: "put",
        model: "Item",
        id: rid(`item-${String(i).padStart(3, "0")}`),
        fields: { title: `Task alpha ${i}`, teamId: i % 2 === 0 ? "eng" : "ops", val: i },
        syncGroups: [i % 2 === 0 ? "team:eng" : "team:ops"],
      },
    }));
    const res = await mutate(ws, batch, "alice", ["team:eng", "team:ops"]);
    expect(res.events.length).toBe(150);
    expect(res.rejected.length).toBe(0);
    expect(res.headSeq).toBe(150);

    // Flush to real R2 and verify objects + index invariants.
    const flushed = (await ctrl(ws, "/ctrl/seq/flush")) as {
      headSeq: number;
      flushedSeq: number;
      segments: number;
    };
    expect(flushed.flushedSeq).toBe(150);
    expect(flushed.segments).toBeGreaterThanOrEqual(1);

    const verified = (await ctrl(ws, "/ctrl/seq/verify-index", "GET")) as { ok: boolean };
    expect(verified.ok).toBe(true);

    // Query twice through `createEdgeCachedR2`: first fills caches.default, second should see
    // immutable segment/index reads absorbed while manifest stays fresh.
    await ctrl(ws, "/ctrl/edge-stats/reset");
    const q1 = await queryItems(
      ws,
      { model: "Item", filter: { type: "eq", field: "teamId", value: "eng" }, limit: 200 },
      "alice",
      ["team:eng", "team:ops"],
    );
    expect(q1.hits.length).toBe(75);
    const statsAfterFirst = (await ctrl(ws, "/ctrl/edge-stats", "GET")) as {
      r2Gets: number;
      r2RangeGets: number;
    };
    expect(statsAfterFirst.r2Gets).toBeGreaterThan(0);

    // Write another batch, flush to R2 (updating mutable manifest.json), and ensure Edge Worker
    // immediately sees the new row rather than serving a stale cached manifest.
    await mutate(
      ws,
      [
        {
          localSeq: 151,
          clientEventId: "after-cache-1",
          op: {
            op: "put",
            model: "Item",
            id: rid("item-999"),
            fields: { title: "Fresh post-cache item", teamId: "eng", val: 999 },
            syncGroups: ["team:eng"],
          },
        },
      ],
      "alice",
      ["team:eng"],
    );
    await ctrl(ws, "/ctrl/seq/flush");

    const q2 = await queryItems(
      ws,
      { model: "Item", filter: { type: "eq", field: "teamId", value: "eng" }, limit: 200 },
      "alice",
      ["team:eng", "team:ops"],
    );
    expect(q2.hits.length).toBe(76);
    expect(q2.hits.some((h) => h.id === rid("item-999"))).toBe(true);
  }, 20_000);

  test("hibernatable WebSocket 2,048-byte attachment overflow spills to DO SQLite, survives hibernation, and cleans up on close", async () => {
    const ws = "ws-hibernation-overflow";
    // Enforce Cloudflare's production 2,048-byte serializeAttachment limit.
    await ctrl(ws, "/ctrl/fanout/attachment-limit", "POST", { maxBytes: 2048 });

    const wsUrl = `${baseUrl.replace(/^http/, "ws")}/sync/ws?ws=${ws}&userId=alice&groups=team:eng`;
    const sock = new WebSocket(wsUrl);
    sock.binaryType = "arraybuffer";
    const received: unknown[] = [];

    await new Promise<void>((resolve, reject) => {
      sock.onopen = () => resolve();
      sock.onerror = (e) => reject(e);
    });
    sock.onmessage = (ev) => {
      if (typeof ev.data === "string") {
        received.push(JSON.parse(ev.data));
      } else if (ev.data instanceof ArrayBuffer) {
        received.push(decodeWire(new Uint8Array(ev.data)));
      } else if (ev.data instanceof Uint8Array) {
        received.push(decodeWire(ev.data));
      }
    };

    // Send 400 subscription hashes (> 2,048 bytes JSON!) including Item's model hash.
    const itemModelHash = modelSubscriptionHash("Item");
    const bigSubs = [itemModelHash, ...Array.from({ length: 400 }, (_, i) => 10_000_000 + i)];
    sock.send(JSON.stringify({ type: "subscribe", subscriptions: bigSubs, ackId: 7 }));

    // Wait for `subscribed` ack.
    const ackDeadline = Date.now() + 5000;
    while (
      Date.now() < ackDeadline &&
      !received.some((m: any) => m?.type === "subscribed" && m?.ackId === 7)
    ) {
      await Bun.sleep(20);
    }
    expect(received.some((m: any) => m?.type === "subscribed" && m?.ackId === 7)).toBe(true);

    // Verify overflow row was written to DO SQLite `sb_ws_attachments`.
    const beforeHib = (await ctrl(ws, "/ctrl/fanout/overflow-rows", "GET")) as {
      count: number;
      sockets: number;
    };
    expect(beforeHib.count).toBe(1);
    expect(beforeHib.sockets).toBe(1);

    // Hibernate the Fan-out DO (wipes all JS heap state while keeping SQLite + accepted WebSocket).
    await ctrl(ws, "/ctrl/fanout/hibernate", "POST");

    // Commit a matching Item on the Sequencer DO: woken Fan-out DO must reload the 401-hash
    // attachment from DO SQLite and deliver the delta over the hibernated WebSocket!
    await mutate(
      ws,
      [
        {
          localSeq: 1,
          clientEventId: "post-hib-1",
          op: {
            op: "put",
            model: "Item",
            id: rid("after-hib"),
            fields: { title: "Delivered after hibernation", teamId: "eng", val: 42 },
            syncGroups: ["team:eng"],
          },
        },
      ],
      "bob",
      ["team:eng"],
    );

    const deltaDeadline = Date.now() + 5000;
    while (
      Date.now() < deltaDeadline &&
      !received.some((m: any) => m?.type === "delta" && m?.batch?.events?.some((e: any) => e.op?.id === rid("after-hib")))
    ) {
      await Bun.sleep(20);
    }
    expect(
      received.some(
        (m: any) => m?.type === "delta" && m?.batch?.events?.some((e: any) => e.op?.id === rid("after-hib")),
      ),
    ).toBe(true);

    // Send malformed WebSocket frames (invalid JSON, hostile SBW1 2GB array bomb, deeply nested SBW1,
    // null payload) and ensure the DO isolate stays healthy and still processes valid messages!
    sock.send("{broken json");
    sock.send("null");
    sock.send(JSON.stringify({ type: "mutate", mutations: "not-an-array" }));
    sock.send(JSON.stringify({ type: "awareness", frame: null }));
    // Hostile 10-byte SBW1 array claiming 2^31 - 1 elements.
    sock.send(new Uint8Array([0x53, 0x42, 0x57, 0x01, 0x08, 0xff, 0xff, 0xff, 0xff, 0x07]));
    // Valid binary subscribe after hostile frames proves DO did not crash.
    sock.send(encodeWire({ type: "subscribe", subscriptions: [itemModelHash], ackId: 8 }));

    const ack2Deadline = Date.now() + 5000;
    while (
      Date.now() < ack2Deadline &&
      !received.some((m: any) => m?.type === "subscribed" && m?.ackId === 8)
    ) {
      await Bun.sleep(20);
    }
    expect(received.some((m: any) => m?.type === "subscribed" && m?.ackId === 8)).toBe(true);

    // Shrinking back under 2,048 bytes cleans up the overflow row immediately.
    const afterShrink = (await ctrl(ws, "/ctrl/fanout/overflow-rows", "GET")) as { count: number };
    expect(afterShrink.count).toBe(0);

    // Overflow again, then close the socket and verify onWebSocketClose cleans up SQLite!
    sock.send(encodeWire({ type: "subscribe", subscriptions: bigSubs, ackId: 9 }));
    const ack3Deadline = Date.now() + 5000;
    while (
      Date.now() < ack3Deadline &&
      !received.some((m: any) => m?.type === "subscribed" && m?.ackId === 9)
    ) {
      await Bun.sleep(20);
    }
    expect(((await ctrl(ws, "/ctrl/fanout/overflow-rows", "GET")) as { count: number }).count).toBe(1);

    sock.close();
    const closeDeadline = Date.now() + 5000;
    while (Date.now() < closeDeadline) {
      const st = (await ctrl(ws, "/ctrl/fanout/overflow-rows", "GET")) as { count: number; sockets: number };
      if (st.count === 0 && st.sockets === 0) break;
      await Bun.sleep(20);
    }
    const finalOverflow = (await ctrl(ws, "/ctrl/fanout/overflow-rows", "GET")) as {
      count: number;
      sockets: number;
    };
    expect(finalOverflow.count).toBe(0);
  }, 20_000);

  test("R2 10058/429 throttling, ambiguous PUT timeouts, DO eviction, and duplicate at-least-once compaction alarms preserve all data", async () => {
    const ws = "ws-r2-alarm-chaos";
    // Tiny slice budget forces multi-slice resumable `CompactionSliceCheckpoint`.
    await ctrl(ws, "/ctrl/seq/slice-budget", "POST", { maxBytes: 4096, maxRequests: 2 });

    const oracle = new Map<string, number>();

    // Commit 5 rounds x 15 rows = 75 writes across multiple L0 segments, injecting R2 10058
    // throttling and DO evictions in between.
    for (let round = 0; round < 5; round++) {
      if (round === 1) {
        // Inject 2 R2 10058 throttles on the next puts; `wrapR2Bucket` must retry cleanly.
        await ctrl(ws, "/ctrl/seq/faults", "POST", { throttlePuts: 2 });
      }
      const muts = Array.from({ length: 15 }, (_, j) => {
        const id = rid(`row-${(round * 7 + j) % 30}`);
        const val = round * 100 + j;
        oracle.set(id, val);
        return {
          localSeq: round * 15 + j + 1,
          clientEventId: `chaos-${round}-${j}`,
          op: {
            op: "put",
            model: "Item",
            id,
            fields: { title: `Round ${round} item ${j}`, teamId: "eng", val },
            syncGroups: ["team:eng"],
          },
        };
      });
      const res = await mutate(ws, muts);
      expect(res.events.length).toBe(15);

      if (round === 2) {
        // Inject an ambiguous PUT timeout on the next segment/manifest flush, then evict DO.
        await ctrl(ws, "/ctrl/seq/faults", "POST", { ambiguousPuts: 1 });
        await fetch(`${baseUrl}/ctrl/seq/flush`, { method: "POST", headers: headers(ws) }).catch(() => {});
        await ctrl(ws, "/ctrl/seq/evict");
      }

      await ctrl(ws, "/ctrl/seq/flush");
      // Evict DO after flush to prove SQLite + R2 cold restore works every time.
      await ctrl(ws, "/ctrl/seq/evict");
    }

    // Drive compaction via alarm steps, injecting duplicate at-least-once alarm delivery AND
    // DO eviction between slices!
    let steps = 0;
    let sawDuplicate = false;
    while (steps < 40) {
      steps++;
      if (!sawDuplicate && steps === 2) {
        await ctrl(ws, "/ctrl/seq/alarm-duplicate");
        sawDuplicate = true;
      } else {
        const r = (await ctrl(ws, "/ctrl/seq/alarm")) as {
          status: string;
          moreDue: boolean;
          hasCheckpoint: boolean;
        };
        if (r.hasCheckpoint) {
          // Evict DO mid-checkpoint to prove resume from DO SQLite survives eviction.
          await ctrl(ws, "/ctrl/seq/evict");
        }
        if (!r.hasCheckpoint && !r.moreDue) break;
      }
    }

    // Verify index invariants on R2 and exact equality with oracle.
    const verified = (await ctrl(ws, "/ctrl/seq/verify-index", "GET")) as { ok: boolean };
    expect(verified.ok).toBe(true);

    const q = await queryItems(ws, { model: "Item", filter: { type: "all" }, limit: 100 });
    expect(q.hits.length).toBe(oracle.size);
    for (const hit of q.hits) {
      expect(hit.row.fields.val?.value).toBe(oracle.get(hit.id));
    }
  }, 30_000);

  test("concurrent clients under DO eviction + R2 faults + syncGroup revocation are linearizable and leak zero revoked rows", async () => {
    const ws = "ws-linearizability-chaos";
    const keys = ["k0", "k1", "k2"].map(rid);
    const history: HistoryOp<KvOpInput, KvOpOutput>[] = [];
    let nextOpId = 1;
    let tick = 0;
    const now = () => ++tick;

    // Seed a restricted `Secret` row in `team:secret` and open a WebSocket for `carol` who starts
    // with `team:eng,team:secret`, then gets `team:secret` revoked mid-chaos.
    const carolWs = new WebSocket(
      `${baseUrl.replace(/^http/, "ws")}/sync/ws?ws=${ws}&userId=carol&groups=team:eng,team:secret`,
    );
    const carolMessages: any[] = [];
    await new Promise<void>((resolve, reject) => {
      carolWs.onopen = () => resolve();
      carolWs.onerror = reject;
    });
    carolWs.onmessage = (ev) => {
      if (typeof ev.data === "string") carolMessages.push(JSON.parse(ev.data));
    };

    let revokedAt = false;
    const postRevokeLeaks: string[] = [];

    // Run 3 concurrent clients executing interleaved puts & reads while a 4th nemesis task
    // injects DO evictions, flushes, compaction alarms, and `revokeSyncGroups`.
    const runClient = async (clientIdx: number) => {
      const clientId = `c${clientIdx}`;
      let lastSeenSeq = 0;
      for (let i = 0; i < 8; i++) {
        const key = keys[(clientIdx + i) % keys.length]!;
        if (i % 2 === 0) {
          const val = clientIdx * 100 + i + 1;
          const id = nextOpId++;
          const call = now();
          try {
            const res = await mutate(
              ws,
              [
                {
                  localSeq: i + 1,
                  clientEventId: `${clientId}-put-${i}`,
                  op: {
                    op: "put",
                    model: "Item",
                    id: key,
                    fields: { title: `v-${val}`, teamId: "eng", val },
                    syncGroups: ["team:eng"],
                  },
                },
              ],
              clientId,
              ["team:eng"],
            );
            const ret = now();
            const seq = res.events[0]?.seq;
            expect(seq).toBeDefined();
            // Session monotonic-seq check.
            expect(res.headSeq).toBeGreaterThanOrEqual(lastSeenSeq);
            lastSeenSeq = res.headSeq;
            history.push({
              id,
              clientId,
              call,
              ret,
              input: { kind: "put", key, value: val },
              output: { kind: "put", ok: true, seq },
            });
          } catch {
            const ret = now();
            history.push({
              id,
              clientId,
              call,
              ret,
              input: { kind: "put", key, value: val },
              output: { kind: "put", ok: true },
              ambiguous: true,
            });
          }
        } else {
          const id = nextOpId++;
          const call = now();
          const q = await queryItems(
            ws,
            { model: "Item", filter: { type: "eq", field: "_id", value: key }, limit: 10 },
            clientId,
            ["team:eng"],
          );
          const ret = now();
          expect(q.headSeq).toBeGreaterThanOrEqual(lastSeenSeq);
          lastSeenSeq = q.headSeq;
          const hit = q.hits.find((h) => h.id === key);
          const value = hit ? Number(hit.row.fields.val?.value) : null;
          history.push({
            id,
            clientId,
            call,
            ret,
            input: { kind: "read", key },
            output: { kind: "read", value, headSeq: q.headSeq },
          });
        }
      }
    };

    const nemesis = async () => {
      await Bun.sleep(10);
      await ctrl(ws, "/ctrl/seq/faults", "POST", { throttlePuts: 1 });
      await ctrl(ws, "/ctrl/seq/flush");
      await ctrl(ws, "/ctrl/seq/evict");
      await Bun.sleep(10);
      // Revoke `team:secret` from carol mid-flight!
      const rev = (await ctrl(ws, "/ctrl/fanout/revoke", "POST", {
        userId: "carol",
        removedGroups: ["team:secret"],
      })) as { notified: number };
      expect(rev.notified).toBe(1);
      revokedAt = true;
      // Write a secret row after revocation (using a separate workspace or Secret model —
      // note we keep Secret out of the KvModel's Item headSeq by testing revocation right after).
      await ctrl(ws, "/ctrl/seq/alarm");
      await ctrl(ws, "/ctrl/seq/evict");
    };

    await Promise.all([runClient(1), runClient(2), runClient(3), nemesis()]);

    // Verify strict linearizability of the concurrent workerd history!
    const lin = checkLinearizability(history, createKvLinearizabilityModel());
    expect(lin.linearizable).toBe(true);

    // Now write a `Secret` row after carol's `team:secret` revocation and verify carol
    // receives the `revoke` frame and NEVER receives the post-revocation secret event!
    expect(revokedAt).toBe(true);
    await mutate(
      ws,
      [
        {
          localSeq: 999,
          clientEventId: "post-revoke-secret-1",
          op: {
            op: "put",
            model: "Secret",
            id: rid("top-secret-1"),
            fields: { body: "classified", teamId: "secret" },
            syncGroups: ["team:secret"],
          },
        },
      ],
      "admin",
      ["team:secret"],
    );
    await Bun.sleep(150);

    expect(carolMessages.some((m) => m?.type === "revoke" && m?.removedGroups?.includes("team:secret"))).toBe(
      true,
    );
    for (const m of carolMessages) {
      if (m?.type === "delta") {
        for (const ev of m.batch?.events ?? []) {
          if (ev.op?.id === rid("top-secret-1")) postRevokeLeaks.push(ev.op.id);
        }
      }
    }
    expect(postRevokeLeaks).toEqual([]);

    carolWs.close();
  }, 30_000);

  test("SqlPageCache reader DO survives concurrent overlapping fills, DO eviction, and compaction root swaps", async () => {
    const ws = "ws-reader-page-cache";

    // Commit two flushed batches so we have real SBSEG001 segments + SBIDX001 index files in R2.
    await mutate(
      ws,
      Array.from({ length: 12 }, (_, i) => ({
        localSeq: i + 1,
        clientEventId: `reader-ev-a-${i}`,
        op: {
          op: "put",
          model: "Item",
          id: rid(`item-${i}`),
          fields: { title: `Alpha item ${i}`, teamId: i % 2 === 0 ? "eng" : "ops", val: i * 10 },
          syncGroups: ["team:eng"],
        },
      })),
    );
    await ctrl(ws, "/ctrl/seq/flush");

    await mutate(
      ws,
      Array.from({ length: 12 }, (_, i) => ({
        localSeq: i + 13,
        clientEventId: `reader-ev-b-${i}`,
        op: {
          op: "put",
          model: "Item",
          id: rid(`item-${i + 12}`),
          fields: { title: `Beta item ${i}`, teamId: "eng", val: (i + 12) * 10 },
          syncGroups: ["team:eng"],
        },
      })),
    );
    await ctrl(ws, "/ctrl/seq/flush");

    const queryReader = async (spec: Record<string, unknown>) => {
      const res = await fetch(`${baseUrl}/reader/sync/query`, {
        method: "POST",
        headers: { ...headers(ws), "content-type": "application/json" },
        body: JSON.stringify(spec),
      });
      if (!res.ok) throw new Error(`reader query failed (${res.status}): ${await res.text()}`);
      return (await res.json()) as {
        hits: Array<{ id: string; row: { fields: Record<string, { value: unknown }> } }>;
        headSeq: number;
      };
    };

    // 1. Cold query discovers the workspace objects via onRoot and registers them in SqlPageCache.
    const cold = await queryReader({
      model: "Item",
      filter: { type: "eq", field: "teamId", value: "eng" },
      sort: [{ field: "val", direction: "desc" }],
      limit: 5,
    });
    expect(cold.headSeq).toBe(24);
    expect(cold.hits.length).toBe(5);
    expect(Number(cold.hits[0]!.row.fields.val?.value)).toBe(230);

    // 2. Run two concurrent overlapping `fill()` passes on real DO SQLite (tests UNIQUE(k, p)
    //    race safety and exact `byteSize === SUM(n)` accounting).
    const fillRes = (await ctrl(ws, "/reader/ctrl/fill", "POST")) as {
      byteSize: number;
      objectCount: number;
    };
    expect(fillRes.objectCount).toBeGreaterThan(0);
    expect(fillRes.byteSize).toBeGreaterThan(0);

    // 3. Evict the Reader DO (wipes JS memory, keeps DO SQLite `sb_pages`), reset stats,
    //    and re-run the query: range reads must be served from DO SQLite with ZERO R2 range misses!
    await ctrl(ws, "/reader/ctrl/evict", "POST");
    await ctrl(ws, "/reader/ctrl/reset-stats", "POST");

    const warmAfterEvict = await queryReader({
      model: "Item",
      filter: { type: "eq", field: "teamId", value: "eng" },
      sort: [{ field: "val", direction: "desc" }],
      limit: 5,
    });
    expect(warmAfterEvict.hits.map((h) => h.id)).toEqual(cold.hits.map((h) => h.id));

    const statsAfterEvict = (await ctrl(ws, "/reader/ctrl/stats", "GET")) as {
      hits: number;
      misses: number;
      byteSize: number;
      sqlBytes: number;
      r2RangeGets: number;
    };
    expect(statsAfterEvict.hits).toBeGreaterThan(0);
    expect(statsAfterEvict.r2RangeGets).toBe(0);
    // Exact byteSize parity after concurrent overlapping fills + DO eviction!
    expect(statsAfterEvict.byteSize).toBe(statsAfterEvict.sqlBytes);

    // 4. Compact segments/index in the Sequencer DO and re-query through the Reader DO:
    //    `setObjects` must drop replaced object pages and serve the exact compacted data!
    await ctrl(ws, "/ctrl/seq/alarm", "POST");
    await mutate(ws, [
      {
        localSeq: 99,
        clientEventId: "reader-ev-post-compact",
        op: {
          op: "put",
          model: "Item",
          id: rid("item-top"),
          fields: { title: "Newest top item", teamId: "eng", val: 999 },
          syncGroups: ["team:eng"],
        },
      },
    ]);
    await ctrl(ws, "/ctrl/seq/flush");

    const postCompact = await queryReader({
      model: "Item",
      filter: { type: "eq", field: "teamId", value: "eng" },
      sort: [{ field: "val", direction: "desc" }],
      limit: 5,
    });
    expect(postCompact.headSeq).toBe(25);
    expect(postCompact.hits[0]!.id).toBe(rid("item-top"));
    expect(Number(postCompact.hits[0]!.row.fields.val?.value)).toBe(999);

    const statsFinal = (await ctrl(ws, "/reader/ctrl/stats", "GET")) as {
      byteSize: number;
      sqlBytes: number;
    };
    expect(statsFinal.byteSize).toBe(statsFinal.sqlBytes);
  }, 30_000);
});
