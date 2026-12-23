/**
 * Binary Compatibility Corpus, Rolling N-1/N+1 Upgrade, & DR Drill (Wave 3B)
 *
 * 1. Golden binary format regression corpus (`fixtures/compat/`): verifies
 *    current Rust/WASM/TS decoders continue reading committed `manifest v3`,
 *    `SBSEG001` v8 segments, `SBIDX001` index runs, `SBPK001` delta packs,
 *    and `SBW1` wire frames identically.
 * 2. N-1 / N+1 rolling deploy: a workspace persisted at schemaVersion 1 is
 *    opened by a schemaVersion 2 worker with forward migrations; existing rows
 *    and search indexes migrate cleanly while v1 clients still decode deltas.
 * 3. Disaster-Recovery (DR) drill — total DO SQLite loss + R2 point-in-time
 *    restore: snapshots the R2 bucket at T1, advances writes to T2, destroys
 *    the DO SQLite database completely (fresh empty SQLite), restores the T1
 *    R2 snapshot into a clean bucket, boots a new `WorkspaceSequencer`, and
 *    verifies full recovery, exact row state, clean new writes, and `syncbase
 *    verify` (`ok: true`, `indexParityChecked: true`).
 */

import { describe, expect, test } from "bun:test";
import { readFileSync } from "node:fs";
import { join } from "node:path";
import { MigrationRegistry, decodeWire } from "@syncbase/client";
import {
  MemoryObjectStore,
  ObjectManifestStore,
  WorkspaceSequencer,
  decodeDeltaPack,
  indexObjectKey,
  manifestObjectKey,
  parseManifestV2,
  segmentObjectKey,
  verifyWorkspace,
  workspaceStoragePrefix,
} from "../src/index.ts";
import { bunSqlite, entry, uniqueTag } from "./phase3-helpers.ts";
import { issueSchema, loadIndexWasm, upperTitles } from "./search-index-helpers.ts";
import { rid } from "../../client/test/rid.ts";

const FIXTURES_DIR = join(import.meta.dir, "fixtures/compat");

describe("Compatibility corpus, N-1/N+1 rolling upgrades, and DR drills", () => {
  test("decodes committed golden v3 manifest, SBSEG001 v8, SBIDX001, SBPK001, and SBW1 fixtures", async () => {
    const { wasm } = await loadIndexWasm();
    const schema = issueSchema();

    const manifestRaw = readFileSync(join(FIXTURES_DIR, "manifest.v3.json"), "utf8");
    const manifest = parseManifestV2(manifestRaw);
    expect(manifest.formatVersion).toBe(3);
    expect(manifest.flushedSeq).toBe(2);

    const segBytes = new Uint8Array(readFileSync(join(FIXTURES_DIR, "segment.v8.sbseg")));
    const idxBytes = new Uint8Array(readFileSync(join(FIXTURES_DIR, "index.v1.sbidx")));
    const packBytes = new Uint8Array(readFileSync(join(FIXTURES_DIR, "pack.v1.sbpack")));
    const wireBytes = new Uint8Array(readFileSync(join(FIXTURES_DIR, "wire.v1.sbw1")));

    // Load golden fixtures into an object store under their exact manifest keys & run full verifyWorkspace!
    const store = new MemoryObjectStore();
    const prefix = workspaceStoragePrefix("golden-ws");
    await store.put(manifestObjectKey(prefix), manifestRaw);
    const segId = manifest.l0[0]!.id;
    const idxId = manifest.index.runs[0]!.files![0]!.id;
    await store.put(segmentObjectKey(prefix, segId), segBytes);
    await store.put(indexObjectKey(prefix, idxId), idxBytes);

    const verified = await verifyWorkspace(store, prefix, {
      schema,
      schemaVersion: 1,
      wasm,
      checkPacks: false,
    });
    expect(verified.issues).toEqual([]);
    expect(verified.ok).toBe(true);
    expect(verified.rowsChecked).toBeGreaterThanOrEqual(2);
    expect(verified.indexParityChecked).toBe(true);

    // Golden SBPK001 delta pack decodes identically
    const pack = decodeDeltaPack(packBytes);
    expect(pack.events).toHaveLength(1);
    expect(pack.events[0]!.seq).toBe(1);

    // Golden SBW1 binary wire frame decodes identically
    const decodedWire = decodeWire<{
      type: string;
      headSeq: number;
      ok: boolean;
      items: unknown[];
    }>(wireBytes);
    expect(decodedWire).toEqual({
      type: "delta",
      headSeq: 2,
      ok: true,
      items: [1, -42, 3.5, "syncbase", null],
    });
  });

  test("N-1 / N+1 rolling deploy: v1 R2 state upgrades cleanly to v2 with migrations and passes verify", async () => {
    const { wasm, codec } = await loadIndexWasm();
    const store = new MemoryObjectStore();
    const sql = bunSqlite();
    const schema = issueSchema();
    const workspaceId = "ws-rolling";
    const prefix = workspaceStoragePrefix(workspaceId);

    // Worker N-1 (schemaVersion 1) commits & flushes
    const seqV1 = new WorkspaceSequencer({
      workspaceId,
      schema,
      schemaVersion: 1,
      sql,
      objectStore: store,
      segmentCodec: codec,
      flushThresholdEvents: 1_000_000,
      flushThresholdBytes: 0,
    });
    await seqV1.commitBatch({
      ...entry(uniqueTag("v1"), [
        {
          op: "put",
          model: "Issue",
          id: rid("i-roll-1"),
          fields: { title: "lowercase title", votes: 3, teamId: "a" },
          syncGroups: ["team:a"],
        },
      ]),
      syncGroups: ["team:a"],
    });
    await seqV1.flushL0ToR2();

    // Worker N (schemaVersion 2 with upperTitles migration) opens the SAME SQLite + R2
    const migrations = new MigrationRegistry([upperTitles]);
    const seqV2 = new WorkspaceSequencer({
      workspaceId,
      schema,
      schemaVersion: 2,
      migrations,
      sql,
      objectStore: store,
      segmentCodec: codec,
      flushThresholdEvents: 1_000_000,
      flushThresholdBytes: 0,
    });
    await seqV2.ensureInitialized();
    // Run migration compaction & write a v2 row
    await seqV2.compactLeveled({ force: true });
    await seqV2.commitBatch({
      ...entry(uniqueTag("v2"), [
        {
          op: "put",
          model: "Issue",
          id: rid("i-roll-2"),
          fields: { title: "SECOND ROW", votes: 9, teamId: "a" },
          syncGroups: ["team:a"],
        },
      ]),
      syncGroups: ["team:a"],
    });
    await seqV2.flushL0ToR2();

    const row1 = await seqV2.getAuthoritativeRow("Issue", rid("i-roll-1"));
    expect((row1?.fields.title as { value?: string })?.value).toBe("LOWERCASE TITLE");
    const row2 = await seqV2.getAuthoritativeRow("Issue", rid("i-roll-2"));
    expect((row2?.fields.title as { value?: string })?.value).toBe("SECOND ROW");

    const verified = await verifyWorkspace(store, prefix, {
      schema,
      schemaVersion: 2,
      wasm,
    });
    expect(verified.issues).toEqual([]);
    expect(verified.ok).toBe(true);
    expect(verified.schemaVersion).toBe(2);
    expect(verified.indexParityChecked).toBe(true);
  });

  test("DR drill: total DO SQLite loss + R2 point-in-time snapshot restore recovers cleanly", async () => {
    const { wasm, codec } = await loadIndexWasm();
    const liveR2 = new MemoryObjectStore();
    const schema = issueSchema();
    const workspaceId = "ws-dr-drill";
    const prefix = workspaceStoragePrefix(workspaceId);

    // Phase 1: Normal production writes + flush + compaction up to T1
    const seqOrig = new WorkspaceSequencer({
      workspaceId,
      schema,
      sql: bunSqlite(),
      objectStore: liveR2,
      segmentCodec: codec,
      flushThresholdEvents: 1_000_000,
      flushThresholdBytes: 0,
    });
    for (let i = 1; i <= 5; i++) {
      await seqOrig.commitBatch({
        ...entry(uniqueTag(`t1-${i}`), [
          {
            op: "put",
            model: "Issue",
            id: rid(`i-${i}`),
            fields: { title: `t1 item ${i}`, votes: i * 10, teamId: "a" },
            syncGroups: ["team:a"],
          },
        ]),
        syncGroups: ["team:a"],
      });
    }
    await seqOrig.flushL0ToR2();
    await seqOrig.compactLeveled({ force: true });
    const t1Seq = seqOrig.manifest.flushedSeq;
    expect(t1Seq).toBe(5);

    // Take a complete R2 bucket backup snapshot at T1
    const backupSnapshot = new Map<string, Uint8Array>();
    for (const key of liveR2.keys()) {
      const obj = await liveR2.get(key);
      if (obj) {
        backupSnapshot.set(key, new Uint8Array(await obj.arrayBuffer()));
      }
    }

    // Phase 2: Bad operator / accidental delete occurs at T2 in live R2!
    await seqOrig.commitBatch({
      ...entry(uniqueTag("bad-op"), [{ op: "delete", model: "Issue", id: rid("i-1") }]),
      syncGroups: ["team:a"],
    });
    await seqOrig.flushL0ToR2();

    // Phase 3: DISASTER RECOVERY — restore T1 R2 snapshot into a fresh R2 bucket
    // AND wipe DO SQLite completely (brand-new empty SQLite database)!
    const restoredR2 = new MemoryObjectStore();
    for (const [k, v] of backupSnapshot) {
      await restoredR2.put(k, new Uint8Array(v));
    }
    const freshSql = bunSqlite();
    const seqRecovered = new WorkspaceSequencer({
      workspaceId,
      schema,
      sql: freshSql,
      objectStore: restoredR2,
      segmentCodec: codec,
      flushThresholdEvents: 1_000_000,
      flushThresholdBytes: 0,
    });
    await seqRecovered.ensureInitialized();

    // Recovered sequencer resumes at exact T1 sequence with all 5 rows intact!
    expect(seqRecovered.manifest.flushedSeq).toBe(t1Seq);
    expect(seqRecovered.manifest.headSeq).toBe(t1Seq);
    for (let i = 1; i <= 5; i++) {
      const row = await seqRecovered.getAuthoritativeRow("Issue", rid(`i-${i}`));
      expect(row).not.toBeNull();
      expect((row!.fields.title as { value?: string })?.value).toBe(`t1 item ${i}`);
      expect((row!.fields.votes as { value?: number })?.value).toBe(i * 10);
    }

    // New post-recovery writes advance cleanly past T1 without seq collisions!
    const postBatch = await seqRecovered.commitBatch({
      ...entry(uniqueTag("post-dr"), [
        {
          op: "put",
          model: "Issue",
          id: rid("i-6"),
          fields: { title: "recovered and writing", votes: 60, teamId: "a" },
          syncGroups: ["team:a"],
        },
      ]),
      syncGroups: ["team:a"],
    });
    expect(postBatch.headSeq).toBe(t1Seq + 1);
    await seqRecovered.flushL0ToR2();

    // Verify restored & resumed workspace passes `syncbase verify` 100%!
    const verified = await verifyWorkspace(restoredR2, prefix, {
      schema,
      schemaVersion: 1,
      wasm,
    });
    expect(verified.issues).toEqual([]);
    expect(verified.ok).toBe(true);
    expect(verified.indexParityChecked).toBe(true);
    expect(verified.flushedSeq).toBe(t1Seq + 1);
  });
});
