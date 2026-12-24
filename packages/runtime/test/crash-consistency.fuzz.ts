import { Database } from "bun:sqlite";
import { describe, expect, test } from "bun:test";
import { type SchemaDescriptor, isRowDeleted } from "@syncbase/client";
import {
  EdgeSegmentReader,
  MemoryR2Bucket,
  type R2BucketLike,
  type SqlStorageLike,
  WorkspaceSequencer,
  compactWorkspaceR2,
  readResolvedManifest,
  resolveDefaultSegmentCodec,
  wrapR2Bucket,
} from "../src/index.ts";
import { rid } from "../../client/test/rid.ts";

class SimulatedCrashError extends Error {
  constructor(readonly writeIndex: number, readonly op: string) {
    super(`Simulated crash at write #${writeIndex} (${op})`);
    this.name = "SimulatedCrashError";
  }
}

interface CrashController {
  failAt: number;
  writeCount: number;
  armed: boolean;
  hitCrash: boolean;
  onWrite(op: string): void;
}

function createCrashController(failAt: number): CrashController {
  return {
    failAt,
    writeCount: 0,
    armed: true,
    hitCrash: false,
    onWrite(op: string) {
      if (!this.armed) return;
      const idx = this.writeCount++;
      if (idx === this.failAt) {
        this.hitCrash = true;
        throw new SimulatedCrashError(idx, op);
      }
    },
  };
}

function createFaultySqlite(ctrl: CrashController): { sql: SqlStorageLike; rawDb: Database } {
  const db = new Database(":memory:");
  let inTx = false;
  const sql: SqlStorageLike = {
    exec<T = Record<string, unknown>>(query: string, ...bindings: unknown[]) {
      const isSelect = /^\s*SELECT/i.test(query);
      const isDdl = /^\s*CREATE\s+TABLE/i.test(query);
      if (!isSelect && !isDdl) {
        ctrl.onWrite(`sql:${query.trim().slice(0, 32)}`);
      }
      const stmt = db.query(query);
      if (isSelect) {
        return { toArray: () => stmt.all(...(bindings as any[])) as T[] };
      }
      stmt.run(...(bindings as any[]));
      return { toArray: () => [] };
    },
    transactionSync<T>(fn: () => T): T {
      if (inTx) return fn();
      inTx = true;
      db.exec("BEGIN");
      try {
        const res = fn();
        db.exec("COMMIT");
        return res;
      } catch (err) {
        db.exec("ROLLBACK");
        throw err;
      } finally {
        inTx = false;
      }
    },
  };
  return { sql, rawDb: db };
}

function createFaultyR2(ctrl: CrashController): { r2: R2BucketLike; inner: MemoryR2Bucket } {
  const inner = new MemoryR2Bucket();
  const r2 = {
    get: (key: string, opts?: Parameters<MemoryR2Bucket["get"]>[1]) => inner.get(key, opts),
    head: (key: string) => inner.head(key),
    list: (opts?: Parameters<MemoryR2Bucket["list"]>[0]) => inner.list(opts),
    async put(key: string, value: Parameters<MemoryR2Bucket["put"]>[1], opts?: Parameters<MemoryR2Bucket["put"]>[2]) {
      ctrl.onWrite(`r2.put:${key}`);
      return inner.put(key, value, opts);
    },
    async delete(key: string | string[]) {
      ctrl.onWrite(`r2.delete:${Array.isArray(key) ? key.join(",") : key}`);
      return inner.delete(key);
    },
  };
  return { r2: r2 as unknown as R2BucketLike, inner };
}

const schema: SchemaDescriptor = {
  models: {
    Issue: {
      name: "Issue",
      loadStrategy: "instant",
      fields: [
        { name: "title", fieldType: "string", indexed: false, lazy: false },
        { name: "teamId", fieldType: "string", indexed: true, lazy: false },
      ],
      indexes: [],
      allowedSyncGroupPrefixes: ["team:"],
    },
  },
};

describe("Layer 5 (TS/CF): Exhaustive single-point crash consistency across DO SQLite + R2", () => {
  test("survives a crash at EVERY single SQLite and R2 write across commits, L0 flushes, and compaction", async () => {
    const codec = await resolveDefaultSegmentCodec();

    const runScenario = async (failAt: number) => {
      const ctrl = createCrashController(failAt);
      const { sql } = createFaultySqlite(ctrl);
      const { r2, inner } = createFaultyR2(ctrl);

      const seq = new WorkspaceSequencer({
        workspaceId: "ws-crash",
        schema,
        sql,
        r2,
        flushThresholdEvents: 1000,
      });

      // Track expected live state of every ACKNOWLEDGED commitBatch.
      const acked = new Map<string, { title: string; deleted: boolean }>();

      try {
        // Step 1: commit i1, i2 and flush L0 #1
        await seq.commitBatch({
          userId: "alice",
          syncGroups: ["team:eng"],
          mutations: [
            {
              localSeq: 1,
              clientEventId: "c1",
              op: {
                op: "put",
                model: "Issue",
                id: rid("i1"),
                fields: { title: "First", teamId: "eng" },
                syncGroups: ["team:eng"],
              },
            },
            {
              localSeq: 2,
              clientEventId: "c2",
              op: {
                op: "put",
                model: "Issue",
                id: rid("i2"),
                fields: { title: "Second", teamId: "eng" },
                syncGroups: ["team:eng"],
              },
            },
          ],
        });
        acked.set(rid("i1"), { title: "First", deleted: false });
        acked.set(rid("i2"), { title: "Second", deleted: false });

        await seq.flushL0ToR2();

        // Step 2: delete i1 (tombstone!), patch i2, put i3, flush L0 #2
        await seq.commitBatch({
          userId: "alice",
          syncGroups: ["team:eng"],
          mutations: [
            { localSeq: 3, clientEventId: "c3", op: { op: "delete", model: "Issue", id: rid("i1") } },
            {
              localSeq: 4,
              clientEventId: "c4",
              op: { op: "patch", model: "Issue", id: rid("i2"), fields: { title: "Second v2" } },
            },
            {
              localSeq: 5,
              clientEventId: "c5",
              op: {
                op: "put",
                model: "Issue",
                id: rid("i3"),
                fields: { title: "Third", teamId: "eng" },
                syncGroups: ["team:eng"],
              },
            },
          ],
        });
        acked.set(rid("i1"), { title: "First", deleted: true });
        acked.set(rid("i2"), { title: "Second v2", deleted: false });
        acked.set(rid("i3"), { title: "Third", deleted: false });

        await seq.flushL0ToR2();

        // Step 3: compact L0 #1 + L0 #2 into L1 in R2 and swap manifest
        await compactWorkspaceR2({
          workspaceId: "ws-crash",
          schema,
          r2,
          sequencer: seq,
          tombstoneWatermark: 0,
        });

        // Step 4: commit unflushed hot WAL row i4
        await seq.commitBatch({
          userId: "alice",
          syncGroups: ["team:eng"],
          mutations: [
            {
              localSeq: 6,
              clientEventId: "c6",
              op: {
                op: "put",
                model: "Issue",
                id: rid("i4"),
                fields: { title: "Hot", teamId: "eng" },
                syncGroups: ["team:eng"],
              },
            },
          ],
        });
        acked.set(rid("i4"), { title: "Hot", deleted: false });
      } catch (err) {
        if (
          !(err instanceof SimulatedCrashError) &&
          !(err instanceof Error && err.cause instanceof SimulatedCrashError)
        ) {
          throw err;
        }
      }

      // Disarm faults and restart a brand-new Sequencer from the surviving SQLite + R2!
      ctrl.armed = false;
      const recovered = new WorkspaceSequencer({
        workspaceId: "ws-crash",
        schema,
        sql,
        r2,
        flushThresholdEvents: 1000,
      });
      await recovered.ensureInitialized();

      // Invariant 1: every segment in SQLite manifest exists in R2 and decodes cleanly.
      for (const seg of recovered.manifest.segments) {
        const obj = await inner.get(recovered.segmentR2Key(seg.id));
        expect(obj).not.toBeNull();
        const decoded = codec.readRows(new Uint8Array(await obj!.arrayBuffer()));
        expect(Array.isArray(decoded)).toBe(true);
      }

      // Invariant 2: if R2 manifest.json exists, every segment it names exists in R2 and decodes cleanly!
      const resolved = await readResolvedManifest(wrapR2Bucket(inner), recovered.r2Prefix());
      if (resolved) {
        for (const seg of resolved.segments.all) {
          const obj = await inner.get(recovered.segmentR2Key(seg.id));
          expect(obj).not.toBeNull();
          const decoded = codec.readRows(new Uint8Array(await obj!.arrayBuffer()));
          expect(Array.isArray(decoded)).toBe(true);
        }
      }

      // Invariant 3: EVERY acknowledged commit survived recovery accurately (including tombstones!).
      for (const [id, expected] of acked) {
        const row = await recovered.getAuthoritativeRow("Issue", id);
        if (expected.deleted) {
          expect(row).toBeNull();
        } else {
          expect(row).not.toBeNull();
          expect(isRowDeleted(row!)).toBe(false);
          expect(row!.fields.title).toMatchObject({ kind: "scalar", value: expected.title });
        }
      }

      // Invariant 4: recovered Sequencer continues committing, flushing, and serving Edge bootstrap cleanly!
      await recovered.commitBatch({
        userId: "alice",
        syncGroups: ["team:eng"],
        mutations: [
          {
            localSeq: 99,
            clientEventId: "post-recovery",
            op: {
              op: "put",
              model: "Issue",
              id: rid("i-post"),
              fields: { title: "Recovered OK", teamId: "eng" },
              syncGroups: ["team:eng"],
            },
          },
        ],
      });
      await recovered.flushL0ToR2();
      const edge = new EdgeSegmentReader(inner);
      const boot = await edge.readBootstrap("ws-crash", ["team:eng"]);
      const postRow = boot.rows.find((r) => r.key.id === rid("i-post"));
      expect(postRow?.row.fields.title).toMatchObject({ kind: "scalar", value: "Recovered OK" });
      if (acked.get(rid("i1"))?.deleted) {
        expect(boot.rows.find((r) => r.key.id === rid("i1"))).toBeUndefined();
      }

      return { writeCount: ctrl.writeCount, hitCrash: ctrl.hitCrash };
    };

    // Dry run to discover exact write count N
    const baseline = await runScenario(Number.MAX_SAFE_INTEGER);
    expect(baseline.writeCount).toBeGreaterThanOrEqual(10);

    // Exhaustively crash at EVERY SINGLE storage write point k = 0 .. N-1!
    for (let k = 0; k < baseline.writeCount; k++) {
      const res = await runScenario(k);
      expect(res.hitCrash).toBe(true);
    }
  });
});
