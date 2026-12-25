/**
 * Property-based edge fuzzing for the Cloudflare Worker / Fan-out DO boundary:
 * - `SBW1` wire decoder (`decodeWire`) against hostile lengths, deep nesting, and `__proto__`
 * - JWT verification (`verifySyncbaseToken`) against malformed headers, `alg: "none"`, bad claim types
 * - `WorkspaceFanout.onWebSocketMessage` against arbitrary JSON/binary frames and 2,048-byte attachment cap
 * - `createSyncbaseWorker` HTTP endpoints against tampered `QueryCursor` tokens and malformed bodies
 */
import { Database } from "bun:sqlite";
import { describe, expect, test } from "bun:test";
import fc from "fast-check";
import {
  type SchemaDescriptor,
  decodeWire,
  encodeWire,
} from "@syncbase/client";
import { loadSyncbaseWasm } from "@syncbase/wasm";
import {
  type HibernatableWebSocket,
  MemoryR2Bucket,
  type SqlStorageLike,
  WorkspaceFanout,
  WorkspaceSequencer,
  createSyncbaseWorker,
  createWasmSegmentCodec,
  signSyncbaseToken,
  verifySyncbaseToken,
} from "../src/index.ts";
import { rid } from "../../client/test/rid.ts";

const SCHEMA: SchemaDescriptor = {
  models: {
    Note: {
      name: "Note",
      loadStrategy: "instant",
      fields: [
        { name: "title", fieldType: "string", indexed: false, lazy: false, fullText: true },
        { name: "teamId", fieldType: "string", indexed: true, lazy: false, fullText: false },
      ],
      indexes: [],
      allowedSyncGroupPrefixes: [],
    },
  },
};

function makeSqlite(): SqlStorageLike {
  const db = new Database(":memory:");
  return {
    exec<T = Record<string, unknown>>(query: string, ...bindings: unknown[]) {
      const stmt = db.query(query);
      if (/^\s*SELECT/i.test(query)) {
        return { toArray: () => stmt.all(...(bindings as any[])) as T[] };
      }
      stmt.run(...(bindings as any[]));
      return { toArray: () => [] };
    },
    transactionSync<T>(fn: () => T): T {
      return db.transaction(fn)();
    },
  };
}

describe("SBW1 binary wire decoder fuzzing & isolate safety", () => {
  test("never OOMs on hostile array/object length prefixes, rejects >512 depth, and resists __proto__ pollution", () => {
    // 10-byte OOM bomb: TAG_ARRAY claiming 2^31 - 1 items.
    const arrBomb = new Uint8Array([0x53, 0x42, 0x57, 0x01, 0x08, 0xff, 0xff, 0xff, 0xff, 0x07]);
    expect(() => decodeWire(arrBomb)).toThrow(/Unexpected EOF/);

    // 10-byte OOM bomb: TAG_OBJECT claiming 2^31 - 1 entries.
    const objBomb = new Uint8Array([0x53, 0x42, 0x57, 0x01, 0x09, 0xff, 0xff, 0xff, 0xff, 0x07]);
    expect(() => decodeWire(objBomb)).toThrow(/Unexpected EOF/);

    // Deep nesting > 512 must fail cleanly instead of overflowing the JS stack.
    const deep = new Uint8Array(4 + 600 * 2 + 1);
    deep.set([0x53, 0x42, 0x57, 0x01], 0);
    for (let i = 0; i < 600; i++) {
      deep[4 + i * 2] = 0x08;
      deep[4 + i * 2 + 1] = 0x01;
    }
    deep[deep.length - 1] = 0x00;
    expect(() => decodeWire(deep)).toThrow(/nesting too deep/);

    // Prototype pollution via __proto__ key must not mutate Object.prototype.
    const protoFrame = encodeWire({ __proto__: { polluted: true }, safe: 1 });
    // Hand-craft a raw SBW1 object whose key is literally "__proto__" (Object.entries skips __proto__ literal).
    const rawProto = new Uint8Array([
      0x53, 0x42, 0x57, 0x01, // magic
      0x09, 0x01, // TAG_OBJECT, 1 entry
      0x09, ...new TextEncoder().encode("__proto__"), // key "__proto__"
      0x09, 0x01, // value: TAG_OBJECT, 1 entry
      0x08, ...new TextEncoder().encode("polluted"), // key "polluted"
      0x03, // TAG_TRUE
    ]);
    const decoded = decodeWire<Record<string, unknown>>(rawProto);
    expect(({} as any).polluted).toBeUndefined();
    expect(Object.prototype.hasOwnProperty.call(decoded, "__proto__")).toBe(true);
    expect(decodeWire(protoFrame)).toEqual({ safe: 1 });
  });

  test("arbitrary byte buffers prefixed with SBW1 magic never crash or hang", () => {
    fc.assert(
      fc.property(fc.uint8Array({ minLength: 0, maxLength: 128 }), (payload) => {
        const frame = new Uint8Array(4 + payload.length);
        frame.set([0x53, 0x42, 0x57, 0x01], 0);
        frame.set(payload, 4);
        try {
          decodeWire(frame);
        } catch {
          // Expected on malformed wire frames.
        }
      }),
      { numRuns: 300 },
    );
  });
});

describe("JWT authentication fuzzing (verifySyncbaseToken)", () => {
  const SECRET = "test-jwt-secret-key-at-least-32-bytes";

  test("rejects arbitrary strings, alg=none, null claims, non-string syncGroups, and non-numeric exp", async () => {
    const b64 = (obj: unknown) =>
      btoa(JSON.stringify(obj)).replace(/\+/g, "-").replace(/\//g, "_").replace(/=+$/g, "");

    // alg: none attack
    const noneToken = `${b64({ alg: "none", typ: "JWT" })}.${b64({ sub: "u1", workspaceId: "w1", syncGroups: ["a"] })}.`;
    expect(await verifySyncbaseToken(noneToken, SECRET)).toBeNull();

    // Valid signature over malformed claim shapes (signed directly via WebCrypto HMAC).
    const key = await crypto.subtle.importKey(
      "raw",
      new TextEncoder().encode(SECRET),
      { name: "HMAC", hash: "SHA-256" },
      false,
      ["sign"],
    );
    async function signRaw(header: unknown, payload: unknown): Promise<string> {
      const input = `${b64(header)}.${b64(payload)}`;
      const sig = new Uint8Array(await crypto.subtle.sign("HMAC", key, new TextEncoder().encode(input)));
      let bin = "";
      for (const b of sig) bin += String.fromCharCode(b);
      const sigB64 = btoa(bin).replace(/\+/g, "-").replace(/\//g, "_").replace(/=+$/g, "");
      return `${input}.${sigB64}`;
    }

    const badPayloads = [
      null,
      "string",
      { sub: "", workspaceId: "w", syncGroups: [] },
      { sub: 123, workspaceId: "w", syncGroups: [] },
      { sub: "u", workspaceId: "w", syncGroups: ["ok", 42] },
      { sub: "u", workspaceId: "w", syncGroups: [], exp: "9999999999" },
      { sub: "u", workspaceId: "w", syncGroups: [], exp: null },
      { sub: "u", workspaceId: "w", syncGroups: [], roles: [123] },
    ];
    for (const p of badPayloads) {
      const tok = await signRaw({ alg: "HS256", typ: "JWT" }, p);
      expect(await verifySyncbaseToken(tok, SECRET)).toBeNull();
    }

    // Valid token still succeeds and expires cleanly.
    const good = await signSyncbaseToken(
      { sub: "u1", workspaceId: "w1", syncGroups: ["team:eng"] },
      SECRET,
      { expiresInSeconds: 60 },
    );
    const now = Math.floor(Date.now() / 1000);
    expect(await verifySyncbaseToken(good, SECRET, now)).not.toBeNull();
    expect(await verifySyncbaseToken(good, SECRET, now + 120)).toBeNull();

    // Arbitrary random strings must always return null, never throw.
    await fc.assert(
      fc.asyncProperty(fc.string({ maxLength: 120 }), async (s) => {
        expect(await verifySyncbaseToken(s, SECRET)).toBeNull();
      }),
      { numRuns: 150 },
    );
  });
});

describe("Fan-out DO WebSocket & Edge Worker HTTP fuzzing", () => {
  test("WorkspaceFanout.onWebSocketMessage never throws on arbitrary malformed JSON or binary frames", async () => {
    const sql = makeSqlite();
    let att: unknown = null;
    const ws: HibernatableWebSocket = {
      send() {},
      close() {},
      serializeAttachment(v) {
        const len = new TextEncoder().encode(JSON.stringify(v)).byteLength;
        if (len > 2048) throw new RangeError("exceeds 2048 bytes");
        att = JSON.parse(JSON.stringify(v));
      },
      deserializeAttachment: () => att,
    };
    const fanout = new WorkspaceFanout(
      { storage: { sql } },
      {
        commitBatch: async () => ({ events: [], rejected: [], headSeq: 0 }),
      },
    );
    fanout.acceptClient(ws, {
      clientId: "fuzz-c1",
      userId: "u1",
      syncGroups: ["team:eng"],
      subscriptions: [],
    });

    await fc.assert(
      fc.asyncProperty(
        fc.oneof(
          fc.string({ maxLength: 200 }),
          fc.uint8Array({ maxLength: 128 }),
          fc.jsonValue().map((v) => JSON.stringify(v)),
          fc.jsonValue().map((v) => encodeWire(v)),
        ),
        async (frame) => {
          await fanout.onWebSocketMessage(ws, frame);
        },
      ),
      { numRuns: 150 },
    );
  });

  test("Edge Worker rejects tampered QueryCursor payloads and malformed JSON bodies without 500 crashes", async () => {
    const wasm = await loadSyncbaseWasm();
    const codec = createWasmSegmentCodec(wasm as any, { blockSize: 512 });
    const sql = makeSqlite();
    const r2 = new MemoryR2Bucket();
    const seq = new WorkspaceSequencer({
      workspaceId: "ws-fuzz",
      schema: SCHEMA,
      sql,
      r2,
      wasm: wasm as any,
      segmentCodec: codec,
    });
    await seq.ensureInitialized();
    await seq.commitBatch({
      userId: "alice",
      syncGroups: ["team:eng"],
      mutations: [
        {
          localSeq: 1,
          clientEventId: "e1",
          op: {
            op: "put",
            model: "Note",
            id: rid("n1"),
            fields: { title: "hello world", teamId: "eng" },
            syncGroups: ["team:eng"],
          },
        },
      ],
    });
    await seq.flushL0ToR2();

    const worker = createSyncbaseWorker<undefined>({
      schema: SCHEMA,
      segmentCodec: codec,
      authenticate: async () => ({ userId: "alice", workspaceId: "ws-fuzz", syncGroups: ["team:eng"] }),
      getR2: () => r2,
      getSequencer: () => seq,
      upgradeToFanout: async () => new Response("no ws", { status: 400 }),
    });

    const hostileBodies = [
      "{invalid json",
      "null",
      "{}",
      JSON.stringify({ spec: null }),
      JSON.stringify({ spec: { model: "NoSuchModel", filter: { type: "all" } } }),
      JSON.stringify({
        spec: {
          model: "Note",
          filter: { type: "all" },
          after: { id: "n1", values: ["bad"], sort: "not-valid" },
        },
      }),
      JSON.stringify({
        spec: {
          model: "Note",
          filter: { type: "range", field: "title" }, // missing bounds
        },
      }),
    ];

    for (const body of hostileBodies) {
      const res = await worker.fetch(
        new Request("https://edge/sync/query", {
          method: "POST",
          headers: { "content-type": "application/json" },
          body,
        }),
        undefined,
      );
      expect(res.status).toBeGreaterThanOrEqual(400);
      expect(res.status).toBeLessThan(500);
    }
  });
});
