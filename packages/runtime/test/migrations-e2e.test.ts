import { describe, expect, test } from "bun:test";
import { mkdtempSync, rmSync, writeFileSync } from "node:fs";
import os from "node:os";
import path from "node:path";
import {
  type DeclarativeMigration,
  MigrationRegistry,
  Model,
  type MutationOp,
  type RowKey,
  type RowState,
  SyncedStore,
  createInProcessHost,
  encodeRows,
  buildSchemaDescriptor,
  compileDeclarativeMigrations,
  field,
  model,
  opToRustJson,
  rowStateToRustJson,
  rustJsonToRowState,
} from "@syncbase/client";
import { FileSystemObjectStore, openDiskSqlite } from "@syncbase/node";
import {
  compileSchemaToIR,
  defineSchema,
  emitTypeScript,
  f,
  m,
  mig,
  schemaIRToDescriptor,
} from "@syncbase/schema";
import { loadSyncbaseWasm } from "@syncbase/wasm";
import { hostWasm, memoryOpfs } from "./host-helpers.ts";
import { runCli } from "../../cli/src/index.ts";
import { loadSchemaIRFromInput } from "../../cli/src/shared.ts";
import {
  type DurableObjectStateLike,
  EdgeSegmentReader,
  IndexBuildingError,
  type HibernatableWebSocket,
  MemoryR2Bucket,
  WorkspaceFanout,
  WorkspaceSequencer,
  compactWorkspaceR2,
  createSyncbaseWorker,
  createWasmSegmentCodec,
} from "../src/index.ts";

// v2 client Model for offline persistence upgrade test
@model({
  name: "Todo",
  loadStrategy: "instant",
  syncGroups: (t: TodoV2) => (t.teamId ? [`team:${t.teamId}`] : []),
})
class TodoV2 extends Model {
  @field() accessor title = "";
  @field({ type: "number", indexed: true, default: () => 0 }) accessor priority = 0;
  @field({ indexed: true }) accessor teamId = "";
  @field({ type: "boolean", default: () => false }) accessor archived = false;
}

const schemaV1Def = defineSchema({
  version: 1,
  models: {
    Todo: m.model({
      loadStrategy: "partial",
      syncGroups: [],
      fields: {
        label: f.string(),
        priority: f.string(),
        teamId: f.string().indexed(),
        legacy: f.string().optional(),
      },
    }),
  },
});

const schemaV2Def = defineSchema({
  version: 2,
  minClientVersion: 1,
  models: {
    Todo: m.model({
      loadStrategy: "partial",
      syncGroups: ["team:{teamId}"],
      fields: {
        title: f.string(),
        priority: f.int().indexed(),
        teamId: f.string().indexed(),
        archived: f.bool().default(false),
      },
    }),
  },
  migrations: [
    mig.step(1, 2, [
      mig.renameField("Todo", "label", "title"),
      mig.castField("Todo", "priority", "int"),
      mig.addField("Todo", "archived", false),
      mig.dropField("Todo", "legacy"),
      mig.recomputeSyncGroups("Todo", ["team:{teamId}"]),
      mig.reindex("Todo"),
    ]),
  ],
});

function createMockSocket() {
  let attachment: unknown = null;
  const sent: Array<string | ArrayBuffer | Uint8Array> = [];
  let closed: { code?: number; reason?: string } | null = null;
  const ws: HibernatableWebSocket & {
    sent: typeof sent;
    getClosed: () => typeof closed;
  } = {
    sent,
    getClosed: () => closed,
    send(msg) {
      sent.push(msg);
    },
    close(code, reason) {
      closed = { code, reason };
    },
    serializeAttachment(att) {
      attachment = att;
    },
    deserializeAttachment() {
      return attachment;
    },
  };
  return ws;
}

describe("Production end-to-end schema migrations (SchemaIR + Rust WASM + R2 + Edge + Client + CLI)", () => {
  test("SchemaIR declarative migrations compile, emit TS codegen, and match Rust WASM parity", async () => {
    const ir = compileSchemaToIR(schemaV2Def);
    expect(ir.schemaVersion).toBe(2);
    expect(ir.minClientVersion).toBe(1);
    expect(ir.migrations.length).toBe(1);

    const tsOut = emitTypeScript(ir);
    expect(tsOut).toContain("export const SCHEMA_VERSION = 2 as const;");
    expect(tsOut).toContain("export const MIN_CLIENT_SCHEMA_VERSION = 1 as const;");
    expect(tsOut).toContain("export const SCHEMA_MIGRATIONS = compileDeclarativeMigrations(");

    // Parity check: TS MigrationRegistry vs Rust WASM migrateRowsJson + migratePendingOpJson
    const wasm = await loadSyncbaseWasm();
    const rowV1 = {
      key: { model: "Todo", id: "t1" },
      row: {
        fields: {
          label: { seq: 5, kind: "scalar" as const, value: "Ship migrations" },
          priority: { seq: 5, kind: "scalar" as const, value: "3" },
          teamId: { seq: 5, kind: "scalar" as const, value: "eng" },
          legacy: { seq: 5, kind: "scalar" as const, value: "drop-me" },
        },
        deletedAt: null,
        syncGroups: [],
        updatedSeq: 5,
      },
    };

    const tsReg = new MigrationRegistry(ir.migrations as DeclarativeMigration[]);
    const tsMigrated = tsReg.migrateRows([rowV1], 1, 2);

    const rustJson = wasm.migrateRowsJson(
      JSON.stringify([[rowV1.key, rowStateToRustJson(rowV1.row)]]),
      1,
      2,
      JSON.stringify(ir.migrations),
    );
    const rustParsed = JSON.parse(rustJson) as Array<[{ model: string; id: string }, any]>;
    const rustMigrated = rustParsed.map(([k, r]) => ({ key: k, row: rustJsonToRowState(r) }));

    expect(rustMigrated).toEqual(tsMigrated);
    expect(tsMigrated[0]!.row.fields.title?.value).toBe("Ship migrations");
    expect(tsMigrated[0]!.row.fields.priority?.value).toBe(3);
    expect(tsMigrated[0]!.row.fields.archived?.value).toBe(false);
    expect(tsMigrated[0]!.row.fields.legacy).toBeUndefined();
    expect(tsMigrated[0]!.row.syncGroups).toEqual(["team:eng"]);

    // Pending op parity
    const v1Patch = {
      op: "patch" as const,
      model: "Todo",
      id: "t1",
      fields: { label: "Offline edit", priority: "2", legacy: "gone" },
    };
    const tsOp = tsReg.migrateMutationOp(v1Patch, 1, 2);
    const rustOp = JSON.parse(
      wasm.migratePendingOpJson(
        JSON.stringify(opToRustJson(v1Patch)),
        1,
        2,
        JSON.stringify(ir.migrations),
      ),
    );
    expect(tsOp).toEqual({
      op: "patch",
      model: "Todo",
      id: "t1",
      fields: { title: "Offline edit", priority: 2 },
    });
    expect(rustOp.fields.title).toEqual({ t: "String", v: "Offline edit" });
    expect(rustOp.fields.priority).toEqual({ t: "I64", v: 2 });
    expect(rustOp.fields.legacy).toBeUndefined();
  });

  test("Zero-downtime server upgrade: on-read migration -> expand/contract writes -> WASM compaction index backfill", async () => {
    const wasm = await loadSyncbaseWasm();
    const ir1 = compileSchemaToIR(schemaV1Def);
    const ir2 = compileSchemaToIR(schemaV2Def);
    const desc1 = schemaIRToDescriptor(ir1);
    const desc2 = schemaIRToDescriptor(ir2);
    const codec = createWasmSegmentCodec(wasm, { blockSize: 512 });
    const r2 = new MemoryR2Bucket();

    // 1. Server runs v1: commit & flush a v1 segment to R2.
    const seqV1 = new WorkspaceSequencer({
      workspaceId: "ws-mig",
      schema: desc1,
      r2,
      segmentCodec: codec,
      schemaVersion: 1,
      flushThresholdEvents: 100,
    });
    await seqV1.commitBatch({
      userId: "alice",
      syncGroups: ["team:eng"],
      mutations: [
        {
          localSeq: 1,
          clientEventId: "v1-c1",
          op: {
            op: "put",
            model: "Todo",
            id: "t1",
            fields: { label: "Initial v1 row", priority: "1", teamId: "eng", legacy: "old" },
            syncGroups: [],
          },
        },
      ],
    });
    const v1Seg = await seqV1.flushL0ToR2();
    expect(v1Seg?.schemaVersion).toBe(1);

    // Verify v3 segment footer recorded schema_version = 1 inside the binary blob!
    const rawSeg = await r2.get(seqV1.segmentR2Key(v1Seg!.id));
    const footer1 = JSON.parse(wasm.decodeSegmentFooter(new Uint8Array(await rawSeg!.arrayBuffer())));
    expect(footer1.schema_version).toBe(1);

    // 2. Deploy v2 EdgeSegmentReader BEFORE compaction runs:
    //    - bootstrap migrates v1 rows on the fly
    //    - partial loads go through the index, which is built for v1 until the
    //      owner migrated and reindexed: retryable `index-building` meanwhile.
    const migrations = compileDeclarativeMigrations(ir2.migrations);
    const edgeV2 = new EdgeSegmentReader(r2, codec, {
      schemaVersion: 2,
      migrations,
    });
    const bootBeforeCompact = await edgeV2.readBootstrap("ws-mig", ["team:eng"]);
    expect(bootBeforeCompact.schemaVersion).toBe(2);
    expect(bootBeforeCompact.rows.length).toBe(1);
    expect(bootBeforeCompact.rows[0]!.row.fields.title?.value).toBe("Initial v1 row");
    expect(bootBeforeCompact.rows[0]!.row.fields.priority?.value).toBe(1);
    expect(bootBeforeCompact.rows[0]!.row.syncGroups).toEqual(["team:eng"]);

    await expect(
      edgeV2.readPartial({
        workspaceId: "ws-mig",
        model: "Todo",
        indexName: "priority",
        keyValue: "1",
        syncGroups: ["team:eng"],
        schema: desc2,
      }),
    ).rejects.toBeInstanceOf(IndexBuildingError);

    // 3. Deploy v2 Sequencer (waking from existing R2 manifest + SQLite counters) & accept a v1 client patch!
    const persistedManifestJson = JSON.stringify(seqV1.manifest);
    const mockSql = {
      manifestJson: persistedManifestJson,
      exec<T = Record<string, unknown>>(query: string, ...bindings: unknown[]) {
        if (query.startsWith("SELECT json FROM sb_manifest")) {
          return { toArray: () => [{ json: this.manifestJson }] as T[] };
        }
        if (query.startsWith("INSERT OR REPLACE INTO sb_manifest")) {
          this.manifestJson = String(bindings[0]);
        }
        return { toArray: () => [] as T[] };
      },
    };
    const seqV2 = new WorkspaceSequencer({
      workspaceId: "ws-mig",
      schema: desc2,
      sql: mockSql,
      r2,
      segmentCodec: codec,
      schemaVersion: 2,
      minClientSchemaVersion: 1,
      migrations,
      flushThresholdEvents: 100,
    });

    const statusBefore = await seqV2.getMigrationStatus();
    expect(statusBefore.outdatedSegments).toBe(1);
    expect(statusBefore.needsBackfill).toBe(true);

    // Older v1 client sends a v1 patch (`label` + string `priority`) -> Sequencer upgrades it on the fly!
    const commitRes = await seqV2.commitBatch({
      userId: "alice",
      syncGroups: ["team:eng"],
      clientSchemaVersion: 1,
      mutations: [
        {
          localSeq: 1,
          clientEventId: "v1-patch-1",
          op: {
            op: "patch",
            model: "Todo",
            id: "t1",
            fields: { label: "Patched by v1 client", priority: "2" },
          },
        },
      ],
    });
    expect(commitRes.rejected).toEqual([]);
    expect(commitRes.events.length).toBe(1);
    expect(commitRes.events[0]!.op).toEqual({
      op: "patch",
      model: "Todo",
      id: "t1",
      fields: { title: "Patched by v1 client", priority: 2 },
    });
    await seqV2.flushL0ToR2();

    // 4. Compact via Rust WASM `compactSegmentBlobsWithMigrations` -> rewrites & re-indexes to v2!
    const compacted = await compactWorkspaceR2({
      workspaceId: "ws-mig",
      schema: desc2,
      r2,
      sequencer: seqV2,
      codec,
      schemaVersion: 2,
      migrations,
    });
    expect(compacted?.schemaVersion).toBe(2);

    const statusAfter = await seqV2.getMigrationStatus();
    expect(statusAfter.outdatedSegments).toBe(0);
    expect(statusAfter.needsBackfill).toBe(false);
    // The owner reindexes for v2 (its next compaction step does it on its own).
    await seqV2.compactIndex();

    // Now partial read on newly backfilled `priority = "2"` uses pure HTTP Range reads!
    r2.resetStats();
    const partialAfterCompact = await edgeV2.readPartial({
      workspaceId: "ws-mig",
      model: "Todo",
      indexName: "priority",
      keyValue: "2",
      syncGroups: ["team:eng"],
      schema: desc2,
    });
    expect(partialAfterCompact.rows.length).toBe(1);
    expect(partialAfterCompact.rows[0]!.row.fields.title?.value).toBe("Patched by v1 client");
    // manifest.json, the levels manifest and the index levels object; segments and index files are range reads only.
    expect(r2.fullReadCount).toBe(3);
    expect(r2.rangeReadCount).toBeGreaterThanOrEqual(3);
  });

  test("HTTP 426 and WebSocket upgrade_required enforce minClientSchemaVersion + migration-status endpoint", async () => {
    const ir2 = compileSchemaToIR(schemaV2Def);
    const desc2 = schemaIRToDescriptor(ir2);
    const r2 = new MemoryR2Bucket();
    const seq = new WorkspaceSequencer({
      workspaceId: "ws-neg",
      schema: desc2,
      r2,
      schemaVersion: 2,
      minClientSchemaVersion: 2,
    });

    const worker = createSyncbaseWorker({
      schema: desc2,
      schemaVersion: 2,
      minClientSchemaVersion: 2,
      authenticate: async () => ({
        workspaceId: "ws-neg",
        userId: "alice",
        syncGroups: ["team:eng"],
      }),
      getR2: () => r2,
      getSequencer: () => seq,
      upgradeToFanout: async () => new Response("ok"),
    });

    // Stale v1 client receives HTTP 426 Upgrade Required!
    const staleRes = await worker.fetch(
      new Request("https://sync.example/sync/bootstrap", {
        headers: { "x-syncbase-schema-version": "1" },
      }),
      {},
    );
    expect(staleRes.status).toBe(426);
    const staleBody = (await staleRes.json()) as {
      error: string;
      serverSchemaVersion: number;
      minClientSchemaVersion: number;
    };
    expect(staleBody.error).toBe("upgrade_required");
    expect(staleBody.serverSchemaVersion).toBe(2);
    expect(staleBody.minClientSchemaVersion).toBe(2);

    // Current v2 client succeeds on /sync/migration-status.
    const statusRes = await worker.fetch(
      new Request("https://sync.example/sync/migration-status", {
        headers: { "x-syncbase-schema-version": "2" },
      }),
      {},
    );
    expect(statusRes.status).toBe(200);
    const statusBody = (await statusRes.json()) as { schemaVersion: number; minClientSchemaVersion: number };
    expect(statusBody.schemaVersion).toBe(2);
    expect(statusBody.minClientSchemaVersion).toBe(2);

    // WebSocket Fan-out DO rejects stale v1 hello with upgrade_required frame + close code 4426.
    const ctx: DurableObjectStateLike = { storage: { sql: { exec: () => ({ toArray: () => [] }) } } };
    const fanout = new WorkspaceFanout(ctx, seq, {
      schemaVersion: 2,
      minClientSchemaVersion: 2,
    });
    const ws = createMockSocket();
    fanout.acceptClient(ws, {
      clientId: "old-tab",
      userId: "alice",
      syncGroups: ["team:eng"],
      subscriptions: [],
    });
    await fanout.onWebSocketMessage(
      ws,
      JSON.stringify({ type: "hello", schemaVersion: 1, subscriptions: [] }),
    );
    expect(ws.sent.length).toBe(1);
    expect(JSON.parse(String(ws.sent[0]))).toMatchObject({
      type: "upgrade_required",
      serverSchemaVersion: 2,
      minClientSchemaVersion: 2,
    });
    expect(ws.getClosed()?.code).toBe(4426);
  });

  // On the host (RFC 0004 Phase 2b): the host migrates the replica it saved, rows and its pending writes.
  test("a host reopening its v1 replica at v2 upgrades BOTH confirmed rows AND queued offline pending writes", async () => {
    const ir1 = compileSchemaToIR(schemaV1Def);
    const ir2 = compileSchemaToIR(schemaV2Def);
    const opfs = memoryOpfs();
    const open = (schemaVersion: number, opts: Partial<Parameters<typeof createInProcessHost>[0]>) =>
      createInProcessHost({ wasm: hostWasm, dbName: "todo", schemaVersion, opfsOptions: { getOpfsRoot: async () => opfs, idleFlushMs: 0 }, ...opts });

    // v1: a confirmed row (as a bootstrap brings it) and an offline edit of a v1 tab.
    const v1 = open(1, { schema: schemaIRToDescriptor(ir1) });
    const tabV1 = v1.connectClient();
    await tabV1.sync();
    const confirmed = {
      key: { model: "Todo", id: "t1" },
      row: {
        fields: {
          label: { seq: 10, kind: "scalar", value: "Confirmed v1 title" },
          priority: { seq: 10, kind: "scalar", value: "1" },
          teamId: { seq: 10, kind: "scalar", value: "eng" },
          legacy: { seq: 10, kind: "scalar", value: "old" },
        },
        deletedAt: null,
        syncGroups: [],
        updatedSeq: 10,
      },
    } as unknown as { key: RowKey; row: RowState };
    const hydrated = await v1.host.opfsHost!.handle({ id: 0, type: "hydrateRows", rows: encodeRows([confirmed]), headSeq: 10 });
    expect(hydrated.ok).toBe(true);
    tabV1.mutate(
      { op: "patch", model: "Todo", id: "t1", fields: { label: "Offline v1 edit", priority: "4", legacy: "drop" } } as MutationOp,
      { clientEventId: "offline-v1-1" },
    );
    await tabV1.sync();
    await v1.host.opfsHost!.handle({ id: 0, type: "flushL0" });
    v1.host.dispose();

    // v2: the host migrates the replica as it opens it.
    const v2 = open(2, { models: [TodoV2], migrations: ir2.migrations });
    const store = new SyncedStore({ models: [TodoV2], host: v2, schemaVersion: 2 });
    const todo = (await store.load(TodoV2, "t1"))!;
    expect(v2.host.opfsHost!.openedReplica).toEqual({ savedVersion: 1, outcome: "migrated" });
    expect(todo.title).toBe("Offline v1 edit");
    expect(todo.priority).toBe(4);
    expect(todo.archived).toBe(false);

    // The queued offline write was upgraded to v2 so it ships cleanly on reconnect!
    const pending = v2.host.opfsHost!.liveWrites();
    expect(pending.length).toBe(1);
    expect(pending[0]!.clientEventId).toBe("offline-v1-1");
    expect(pending[0]!.op).toEqual({
      op: "patch",
      model: "Todo",
      id: "t1",
      fields: { title: "Offline v1 edit", priority: 4 },
    });
    store.dispose();
    v2.host.dispose();
  });

  test("CLI `syncbase migrate` plans dry-run and applies R2 segment upgrade on disk", async () => {
    const tmpDir = mkdtempSync(path.join(os.tmpdir(), "syncbase-cli-mig-"));
    try {
      const wasm = await loadSyncbaseWasm();
      const codec = createWasmSegmentCodec(wasm);
      const ir1 = compileSchemaToIR(schemaV1Def);
      const desc1 = schemaIRToDescriptor(ir1);

      // Seed a disk-backed v1 workspace with 1 flushed segment.
      const db = openDiskSqlite(path.join(tmpDir, "sequencer.sqlite"));
      const r2 = new FileSystemObjectStore(path.join(tmpDir, "r2"));
      const seq1 = new WorkspaceSequencer({
        workspaceId: "ws-cli",
        schema: desc1,
        sql: db.sql,
        r2,
        segmentCodec: codec,
        schemaVersion: 1,
        flushThresholdEvents: 100,
      });
      await seq1.commitBatch({
        userId: "alice",
        syncGroups: ["team:eng"],
        mutations: [
          {
            localSeq: 1,
            clientEventId: "cli-c1",
            op: {
              op: "put",
              model: "Todo",
              id: "t1",
              fields: { label: "Disk v1 row", priority: "5", teamId: "eng", legacy: "x" },
              syncGroups: [],
            },
          },
        ],
      });
      await seq1.flushL0ToR2();
      db.close();

      // Write a v2 schema.ts file for the CLI to import.
      const schemaFile = path.join(tmpDir, "schema.v2.ts");
      writeFileSync(
        schemaFile,
        `import { defineSchema, f, m, mig } from ${JSON.stringify(path.resolve("packages/schema/src/index.ts"))};
export default defineSchema({
  version: 2,
  minClientVersion: 2,
  models: {
    Todo: m.model({
      loadStrategy: "partial",
      syncGroups: ["team:{teamId}"],
      fields: {
        title: f.string(),
        priority: f.int().indexed(),
        teamId: f.string().indexed(),
        archived: f.bool().default(false),
      },
    }),
  },
  migrations: [
    mig.step(1, 2, [
      mig.renameField("Todo", "label", "title"),
      mig.castField("Todo", "priority", "int"),
      mig.addField("Todo", "archived", false),
      mig.dropField("Todo", "legacy"),
      mig.recomputeSyncGroups("Todo", ["team:{teamId}"]),
      mig.reindex("Todo"),
    ]),
  ],
});
`,
      );

      // 1. Dry run reports outdated segment without modifying disk.
      const dryCode = await runCli([
        "migrate",
        tmpDir,
        "--schema",
        schemaFile,
        "--workspace",
        "ws-cli",
      ]);
      expect(dryCode).toBe(0);

      // 2. --apply compacts & upgrades the v1 segment to v2 on disk!
      const applyCode = await runCli([
        "migrate",
        tmpDir,
        "--schema",
        schemaFile,
        "--workspace",
        "ws-cli",
        "--apply",
      ]);
      expect(applyCode).toBe(0);

      // Verify upgraded R2 manifest & backfilled posting index on disk!
      const r2Check = new FileSystemObjectStore(path.join(tmpDir, "r2"));
      const edgeCheck = new EdgeSegmentReader(r2Check, codec, { schemaVersion: 2 });
      const manifest = await edgeCheck.readManifest("ws-cli");
      expect(manifest?.schemaVersion).toBe(2);
      expect(manifest?.segments.length).toBe(1);
      expect(manifest?.segments[0]!.schemaVersion).toBe(2);

      const partial = await edgeCheck.readPartial({
        workspaceId: "ws-cli",
        model: "Todo",
        indexName: "priority",
        keyValue: "5",
        syncGroups: ["team:eng"],
        schema: schemaIRToDescriptor(await loadSchemaIRFromInput(schemaFile)),
      });
      expect(partial.rows.length).toBe(1);
      expect(partial.rows[0]!.row.fields.title?.value).toBe("Disk v1 row");
    } finally {
      rmSync(tmpDir, { recursive: true, force: true });
    }
  });
});
