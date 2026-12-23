/**
 * OPFS Crash-Consistency & Fault-Injection Chaos Tests (Wave 2B)
 *
 * Exercises `OpfsWorkerHost` under Dedicated-Worker `FileSystemSyncAccessHandle`
 * faults:
 * - `QuotaExceededError` / tab kill immediately after `truncate(0)` on `manifest.json`
 * - `QuotaExceededError` / tab kill immediately after `truncate(0)` on `pending.sbw1`
 * - `QuotaExceededError` during `.bak` pre-write (primary stays intact)
 * - Crash between writing a new `.sbseg` object and updating `manifest.json` (orphan sweep)
 * - Bit-rot inside a persisted `.sbseg` segment (clean wipe of confirmed state while preserving offline pending writes)
 */

import { describe, expect, spyOn, test } from "bun:test";
import { loadSyncbaseWasm } from "@syncbase/wasm";
import { opToRustJson } from "../src/engine-binding.ts";
import {
  Model,
  OpfsWorkerHost,
  buildSchemaDescriptor,
  decodeRows,
  encodeRows,
  field,
  model,
  type OpfsDirectoryHandleLike,
  type OpfsFileHandleLike,
  type PendingMutation,
  type RustWasmModule,
} from "../src/index.ts";
import { rid } from "./rid.ts";

@model({ name: "Note", loadStrategy: "instant" })
class Note extends Model {
  @field() accessor title = "";
  @field() accessor body = "";
}

const SCHEMA_JSON = JSON.stringify(buildSchemaDescriptor([Note]));

type FaultHook = (fileKey: string, op: "truncate" | "write" | "flush") => void;

/**
 * Simulates Chrome/Safari Dedicated Worker OPFS (`createSyncAccessHandle`) with
 * injectable faults after `truncate(0)` or during `write()`.
 */
function createSyncAccessOpfs(): {
  root: OpfsDirectoryHandleLike;
  files: Map<string, Uint8Array>;
  setFault: (hook: FaultHook | null) => void;
} {
  const files = new Map<string, Uint8Array>();
  let faultHook: FaultHook | null = null;

  function makeDir(prefix: string): OpfsDirectoryHandleLike {
    return {
      async getDirectoryHandle(name) {
        return makeDir(`${prefix}${name}/`);
      },
      async getFileHandle(name, opts) {
        const key = `${prefix}${name}`;
        if (!opts?.create && !files.has(key)) {
          throw new DOMException(`Not found: ${key}`, "NotFoundError");
        }
        if (opts?.create && !files.has(key)) {
          files.set(key, new Uint8Array(0));
        }
        const handle: OpfsFileHandleLike = {
          async createSyncAccessHandle() {
            return {
              getSize() {
                return (files.get(key) ?? new Uint8Array(0)).byteLength;
              },
              truncate(newSize: number) {
                const cur = files.get(key) ?? new Uint8Array(0);
                const next = new Uint8Array(newSize);
                next.set(cur.subarray(0, Math.min(cur.byteLength, newSize)));
                files.set(key, next);
                faultHook?.(key, "truncate");
              },
              read(buf: ArrayBufferView, opts?: { at?: number }) {
                const at = opts?.at ?? 0;
                const src = files.get(key) ?? new Uint8Array(0);
                const dst = new Uint8Array(buf.buffer, buf.byteOffset, buf.byteLength);
                const slice = src.subarray(at, at + dst.byteLength);
                dst.set(slice);
                return slice.byteLength;
              },
              write(buf: ArrayBufferView, opts?: { at?: number }) {
                faultHook?.(key, "write");
                const at = opts?.at ?? 0;
                const src = new Uint8Array(buf.buffer, buf.byteOffset, buf.byteLength);
                const cur = files.get(key) ?? new Uint8Array(0);
                const end = at + src.byteLength;
                const next = new Uint8Array(Math.max(cur.byteLength, end));
                next.set(cur);
                next.set(src, at);
                files.set(key, next);
                return src.byteLength;
              },
              flush() {
                faultHook?.(key, "flush");
              },
              close() {},
            };
          },
        };
        return handle;
      },
      async removeEntry(name, opts) {
        const target = `${prefix}${name}`;
        files.delete(target);
        if (opts?.recursive) {
          const dirPrefix = `${target}/`;
          for (const k of Array.from(files.keys())) {
            if (k.startsWith(dirPrefix)) files.delete(k);
          }
        }
      },
      async *keys() {
        const seen = new Set<string>();
        for (const k of files.keys()) {
          if (!k.startsWith(prefix)) continue;
          const rest = k.slice(prefix.length);
          const seg = rest.split("/")[0]!;
          if (!seen.has(seg)) {
            seen.add(seg);
            yield seg;
          }
        }
      },
    };
  }

  return {
    root: makeDir(""),
    files,
    setFault(hook) {
      faultHook = hook;
    },
  };
}

function makeBatch(seq: number, id: string, title: string) {
  return JSON.stringify({
    headSeq: seq,
    events: [
      {
        seq,
        eventId: `ev-${seq}`,
        clientId: "server",
        userId: "u1",
        ts: 1000 + seq,
        syncGroups: ["team:a"],
        op: opToRustJson({
          op: "put",
          model: "Note",
          id,
          fields: { title, body: `body-${seq}` },
          syncGroups: ["team:a"],
        }),
      },
    ],
    acks: [],
    rejections: [],
  });
}

function makePending(id: string, title: string): PendingMutation {
  return {
    clientEventId: `ce-${id}`,
    localSeq: 1,
    op: {
      op: "put",
      model: "Note",
      id,
      fields: { title, body: "offline" },
      syncGroups: ["team:a"],
    },
  };
}

describe("OPFS Dedicated-Worker crash-consistency chaos", () => {
  test("survives QuotaExceededError / kill right after truncate(0) on manifest.json and pending.sbw1", async () => {
    const wasm = (await loadSyncbaseWasm()) as unknown as RustWasmModule;
    const opfs = createSyncAccessOpfs();

    // Session 1: commit confirmed row + offline pending mutation and flush cleanly
    const host1 = new OpfsWorkerHost(wasm, {
      getOpfsRoot: async () => opfs.root,
      idleFlushMs: 0,
      autoFlushThreshold: 1,
    });
    await host1.init(SCHEMA_JSON, "chaos-db");
    await host1.applyServerBatch(makeBatch(1, "n-1", "Confirmed v1"));
    await host1.idle();

    const p1 = makePending(rid("offline-1"), "Unsent offline draft 1");
    host1.engine!.applyLocal(p1.clientEventId, JSON.stringify(opToRustJson(p1.op)));
    await host1.trackLiveWrite(p1);
    await host1.idle();

    // Inject QuotaExceededError on PRIMARY `manifest.json` write RIGHT AFTER truncate(0)!
    // Because `.bak` was flushed first, primary becomes 0 bytes while `.bak` holds the new manifest!
    opfs.setFault((key, op) => {
      if (key.endsWith("/manifest.json") && op === "write") {
        throw new DOMException("Quota exceeded", "QuotaExceededError");
      }
    });
    await host1.applyServerBatch(makeBatch(2, "n-2", "Confirmed v2"));
    await host1.idle();

    // Verify primary manifest.json really was truncated to 0 bytes by the simulated mid-write crash!
    const primaryManifest = opfs.files.get("syncbase-chaos-db/manifest.json");
    expect(primaryManifest?.byteLength).toBe(0);

    // Also inject QuotaExceededError on PRIMARY `pending.sbw1` write RIGHT AFTER truncate(0)!
    opfs.setFault((key, op) => {
      if (key.endsWith("/pending.sbw1") && op === "write") {
        throw new DOMException("Quota exceeded", "QuotaExceededError");
      }
    });
    const p2 = makePending(rid("offline-2"), "Unsent offline draft 2");
    host1.engine!.applyLocal(p2.clientEventId, JSON.stringify(opToRustJson(p2.op)));
    await host1.trackLiveWrite(p2);
    await host1.idle();
    expect(opfs.files.get("syncbase-chaos-db/pending.sbw1")?.byteLength).toBe(0);

    // Session 2 (cold reopen after crash, quota cleared): MUST recover BOTH confirmed rows AND BOTH pending mutations!
    opfs.setFault(null);
    const host2 = new OpfsWorkerHost(wasm, {
      getOpfsRoot: async () => opfs.root,
      idleFlushMs: 0,
    });
    const opened = await host2.init(SCHEMA_JSON, "chaos-db");
    expect(opened.headSeq).toBe(2);
    expect(opened.hasSnapshot).toBe(true);

    const rows = decodeRows(host2.engine!.exportConfirmedRows!(false));
    const titles = new Map(rows.map((r) => [r.key.id, (r.row.fields.title as { value?: string })?.value]));
    expect(titles.get("n-1")).toBe("Confirmed v1");
    expect(titles.get("n-2")).toBe("Confirmed v2");

    const restoredPending = host2.liveWrites();
    expect(restoredPending.map((p) => p.clientEventId).sort()).toEqual([
      `ce-${rid("offline-1")}`,
      `ce-${rid("offline-2")}`,
    ]);
  });

  test("survives QuotaExceededError during .bak pre-write and torn segment object writes", async () => {
    const wasm = (await loadSyncbaseWasm()) as unknown as RustWasmModule;
    const opfs = createSyncAccessOpfs();

    const host1 = new OpfsWorkerHost(wasm, {
      getOpfsRoot: async () => opfs.root,
      idleFlushMs: 0,
      autoFlushThreshold: 1,
    });
    await host1.init(SCHEMA_JSON, "chaos-bak-db");
    await host1.applyServerBatch(makeBatch(1, "n-1", "Stable v1"));
    await host1.idle();

    // Fail DURING `.bak` write so `.bak` is truncated to 0 bytes while primary stays at v1!
    opfs.setFault((key, op) => {
      if (key.endsWith("/manifest.json.bak") && op === "write") {
        throw new DOMException("Disk full", "QuotaExceededError");
      }
    });
    await host1.applyServerBatch(makeBatch(2, "n-2", "Uncommitted v2"));
    await host1.idle();
    expect(opfs.files.get("syncbase-chaos-bak-db/manifest.json.bak")?.byteLength).toBe(0);

    // Reopen must seamlessly recover Stable v1 AND orphan-sweep any unreferenced v2 segment!
    opfs.setFault(null);
    const host2 = new OpfsWorkerHost(wasm, {
      getOpfsRoot: async () => opfs.root,
      idleFlushMs: 0,
    });
    const opened = await host2.init(SCHEMA_JSON, "chaos-bak-db");
    expect(opened.headSeq).toBe(1);
    expect(await host2.orphansSwept()).toBeGreaterThanOrEqual(1);
    const rows = decodeRows(host2.engine!.exportConfirmedRows!(false));
    expect(rows.map((r) => r.key.id)).toEqual(["n-1"]);
  });

  test("a host killed after a compaction or eviction keeps the rows that changed since the last flush", async () => {
    const wasm = (await loadSyncbaseWasm()) as unknown as RustWasmModule;
    const cases = {
      compact: (host: OpfsWorkerHost) => host.compactAll(0),
      evict: (host: OpfsWorkerHost) => host.evictRows([{ model: "Note", id: rid("other") }]),
    };
    for (const [name, job] of Object.entries(cases)) {
      const opfs = createSyncAccessOpfs();
      const open = async () => {
        const host = new OpfsWorkerHost(wasm, { getOpfsRoot: async () => opfs.root, idleFlushMs: 0 });
        return { host, headSeq: (await host.init(SCHEMA_JSON, name)).headSeq };
      };
      const { host } = await open();
      for (const [i, id] of ["edited", "leaves", "other", "stays"].entries()) {
        await host.applyServerBatch(makeBatch(i + 1, rid(id), id));
        await host.flushL0();
      }
      // A page that evicts one row and patches another.
      const page = JSON.parse(makeBatch(5, rid("edited"), "edited again"));
      page.events[0].op = opToRustJson({ op: "patch", model: "Note", id: rid("edited"), fields: { title: "edited again" } });
      await host.applySyncPage((engine) => {
        engine.applyServerBatch(JSON.stringify({ ...page, evictedKeys: [{ model: "Note", id: rid("leaves"), seq: 5 }] }));
      });
      await job(host);

      const reopened = await open();
      const row = decodeRows(reopened.host.engine!.exportConfirmedRows!(false)).find((r) => r.key.id === rid("edited"))?.row;
      // Whole, and as new as the saved cursor.
      expect({ name, body: row?.fields.body?.value }).toEqual({ name, body: "body-1" });
      expect([row!.updatedSeq, reopened.headSeq]).toEqual([5, 5]);
    }
  });

  test("a host killed after a flush keeps a row that a clashing one replaced while the flush ran", async () => {
    const wasm = (await loadSyncbaseWasm()) as unknown as RustWasmModule;
    const warn = spyOn(console, "warn").mockImplementation(() => {});
    try {
      const open = async (root: OpfsDirectoryHandleLike, onStep = () => {}) => {
        const host = new OpfsWorkerHost(wasm, { getOpfsRoot: async () => root, idleFlushMs: 0, scheduleStep: async (step) => { onStep(); step(); } });
        await host.init(SCHEMA_JSON, "clash");
        return host;
      };
      const from = (partitionId: string, seq: number, id: string) => {
        const batch = JSON.parse(makeBatch(seq, id, partitionId));
        return JSON.stringify({ ...batch, partitionId, events: [{ ...batch.events[0], partitionId }] });
      };
      const rows = (host: OpfsWorkerHost) => decodeRows(host.engine!.exportConfirmedRows!(false));
      const other = await open(createSyncAccessOpfs().root);
      await other.applyServerBatch(from("a", 1, rid("x")));
      const replacing = encodeRows(rows(other));

      const { root } = createSyncAccessOpfs();
      let during: (() => void) | null = null;
      const host = await open(root, () => { const run = during; during = null; run?.(); });
      await host.applyServerBatch(from("b", 1, rid("x")));
      await host.flushL0();
      await host.applyServerBatch(from("b", 2, rid("y")));
      during = () => void host.hydrateRows(replacing);
      await host.flushL0();

      const saved = rows(await open(root)).map(({ key, row }) => [key.id, row.partition]).sort();
      expect(saved).toEqual([[rid("x"), "a"], [rid("y"), "b"]]);
    } finally {
      warn.mockRestore();
    }
  });

  test("a host opens on full storage, and a saved write it drops is reported once the file is saved without it", async () => {
    const wasm = (await loadSyncbaseWasm()) as unknown as RustWasmModule;
    const opfs = createSyncAccessOpfs();
    const open = async (schemaVersion: number) => {
      const host = new OpfsWorkerHost(wasm, {
        getOpfsRoot: async () => opfs.root,
        idleFlushMs: 0,
        schemaVersion,
        // Version 2 refuses the row ID the write to `bad` gets here.
        migrations: [{ fromVersion: 1, toVersion: 2, up: (row) => row, upOp: (op) => op.op !== "put" ? op :
          op.id === rid("bad") ? { ...op, id: "bad" } : { ...op, fields: { ...op.fields, title: `${op.fields.title} (v2)` } } }],
      });
      await host.init(SCHEMA_JSON, "full-db");
      const write = async (id: string) => {
        const p = { ...makePending(rid(id), id), localSeq: 9 };
        host.engine!.applyLocal(p.clientEventId, JSON.stringify(opToRustJson(p.op)));
        await host.trackLiveWrite(p);
      };
      const titles = () => host.liveWrites().map((p) => (p.op as { fields?: { title?: unknown } }).fields?.title);
      return { host, write, titles };
    };
    const full = (key: string, op: string) => {
      if (key.includes("pending.sbw1") && op === "write") throw new DOMException("Disk full", "QuotaExceededError");
    };
    const v1 = await open(1);
    await v1.write("good");
    await v1.write("bad");

    for (let i = 0; i < 2; i++) {
      opfs.setFault(full);
      const v2 = await open(2);
      expect(v2.titles()).toEqual(["good (v2)"]);
      expect(v2.host.droppedWrites).toEqual([]);
    }
    opfs.setFault(null);
    const v2 = await open(2);
    expect(v2.host.droppedWrites).toMatchObject([{ clientEventId: `ce-${rid("bad")}` }]);
    // The primary file is torn, and then nothing can be saved at all: the backup stays.
    opfs.setFault((key, op) => { if (!key.endsWith(".bak")) full(key, op); });
    await v2.write("later");
    opfs.setFault(full);
    await v2.write("last");
    opfs.setFault(null);
    const reopened = await open(2);
    expect(reopened.titles().sort()).toEqual(["good (v2)", "later"]);
    expect(reopened.host.droppedWrites).toEqual([]);
  });

  test("corrupted OPFS segment wipes confirmed cache safely without losing offline pending queue", async () => {
    const wasm = (await loadSyncbaseWasm()) as unknown as RustWasmModule;
    const opfs = createSyncAccessOpfs();

    const host1 = new OpfsWorkerHost(wasm, {
      getOpfsRoot: async () => opfs.root,
      idleFlushMs: 0,
      autoFlushThreshold: 1,
    });
    await host1.init(SCHEMA_JSON, "chaos-corrupt-db");
    await host1.applyServerBatch(makeBatch(1, "n-1", "Confirmed"));
    await host1.idle();
    const pending = makePending(rid("offline-keep"), "Must survive corrupt cache");
    host1.engine!.applyLocal(pending.clientEventId, JSON.stringify(opToRustJson(pending.op)));
    await host1.trackLiveWrite(pending);
    await host1.idle();

    // Corrupt every .sbseg file in OPFS objects/
    for (const [k, v] of opfs.files) {
      if (k.endsWith(".sbseg")) {
        const bad = new Uint8Array(v);
        bad[Math.floor(bad.length / 2)]! ^= 0xff;
        opfs.files.set(k, bad);
      }
    }

    // Reopen MUST NOT throw; it resets confirmed state to headSeq=0 for re-bootstrap while keeping offline pending writes!
    const host2 = new OpfsWorkerHost(wasm, {
      getOpfsRoot: async () => opfs.root,
      idleFlushMs: 0,
    });
    const opened = await host2.init(SCHEMA_JSON, "chaos-corrupt-db");
    expect(opened.headSeq).toBe(0);
    expect(host2.liveWrites().map((p) => p.clientEventId)).toEqual([`ce-${rid("offline-keep")}`]);
  });
});
