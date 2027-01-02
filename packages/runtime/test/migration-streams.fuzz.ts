import { expect, test } from "bun:test";
import { type DeclarativeMigration, type DeclarativeMigrationStep, MigrationRegistry, type RowKey, type RowState } from "@syncbase/client";
import { loadSyncbaseWasm } from "@syncbase/wasm";
import {
  EdgeSegmentReader, MemoryObjectStore, ObjectManifestStore, RowSource, type SegmentMeta, cmpRowKeysBytewise, compactLeveledOnce, createWasmSegmentCodec,
  emptyManifestIndex, mergeRowStates, objectStoreAsR2Bucket, rowKeyBounds, segmentObjectKey, writeLevelsManifest,
} from "../src/index.ts";
import { segmentFooterLoc } from "../src/row-source.ts";
import { rid } from "../../client/test/rid.ts";
import { schema } from "./phase3-helpers.ts";

type Item = { key: RowKey; row: RowState };
const codec = createWasmSegmentCodec(await loadSyncbaseWasm(), { blockSize: 512 });
const PREFIX = "ws", MODELS = ["A", "B", "C", "D", "E"], FIELDS = ["f", "g", "h"], TARGET = 3;
const IDS = Array.from({ length: 30 }, (_, i) => rid(`row-${i}`));

/** Rows in segments of three versions and levels, and the migrations between those. */
function randomCase(seed: number) {
  let state = seed * 7919, seq = 0;
  const rand = () => (state = (Math.imul(state, 1664525) + 1013904223) >>> 0) / 2 ** 32;
  const pick = <T>(all: readonly T[]) => all[Math.floor(rand() * all.length)]!;
  const step = (): DeclarativeMigrationStep => {
    const model = pick(MODELS);
    switch (Math.floor(rand() * 5)) {
      case 0: return { kind: "renameModel", from: model, to: pick(MODELS) };
      case 1: return { kind: "dropModel", model };
      case 2: return { kind: "addField", model, field: pick(FIELDS), defaultValue: 1 };
      case 3: return { kind: "renameField", model, from: pick(FIELDS), to: pick(FIELDS) };
      default: return { kind: "dropField", model, field: pick(FIELDS) };
    }
  };
  const migrations: DeclarativeMigration[] = [1, 2].map((v) => ({ fromVersion: v, toVersion: v + 1, steps: Array.from({ length: Math.floor(rand() * 4) }, step) }));
  const layer = (density: number): Item[] => MODELS.flatMap((model) => IDS.filter(() => rand() < density).map((id): Item => {
    const at = ++seq, gone = rand() < 0.1;
    const fields: RowState["fields"] = {};
    if (!gone) for (const f of FIELDS) if (rand() < 0.6) fields[f] = { seq: at, kind: "scalar", value: `${f}${at} ${"x".repeat(rand() * 100)}` };
    return { key: { model, id }, row: { fields, deletedAt: gone ? at : null, recreatedSeq: 0, syncGroupsSeq: 0, syncGroups: [], updatedSeq: at } };
  })).sort((a, b) => cmpRowKeysBytewise(a.key, b.key));
  const parts: Array<{ level: number; version: number; rows: Item[] }> = [];
  for (const [level, density] of [[2, 0.5], [1, 0.3]] as const) {
    const rows = layer(density);
    for (const [from, to] of [[0, 20], [20, 40], [40, rows.length]] as const) parts.push({ level, version: 1 + Math.floor(rand() * TARGET), rows: rows.slice(from, to) });
  }
  for (let i = 0; i < 2; i++) parts.push({ level: 0, version: 1 + Math.floor(rand() * TARGET), rows: layer(0.2) });
  return { migrations, parts: parts.filter((p) => p.rows.length > 0), seq };
}

async function store({ parts, seq }: ReturnType<typeof randomCase>) {
  const objects = new MemoryObjectStore(), segments: SegmentMeta[] = [];
  for (const [i, { level, version, rows }] of parts.entries()) {
    const id = `s${i}`, bytes = codec.buildSegment(schema, rows, id, level, version);
    await objects.put(segmentObjectKey(PREFIX, id), bytes);
    segments.push({ id, level, minSeq: 1, maxSeq: seq, byteSize: bytes.byteLength, rowCount: rows.length, syncGroups: [], schemaVersion: version, footer: segmentFooterLoc(bytes), ...rowKeyBounds(rows)! });
  }
  const levels = await writeLevelsManifest(objects, PREFIX, segments.filter((s) => s.level > 0));
  await new ObjectManifestStore(objects, PREFIX).swap(null, { formatVersion: 3, index: emptyManifestIndex(), epoch: 0, compactorEpoch: 0, flushedSeq: seq, l0: segments.filter((s) => s.level === 0), levels, tombstoneWatermark: 0, schemaVersion: 1 });
  return { objects, segments };
}

test("a scope, single rows and merges that migrate as they read give what migrating whole files gives", async () => {
  for (let seed = 1; seed <= 150; seed++) {
    const random = randomCase(seed), { migrations } = random, registry = new MigrationRegistry(migrations);
    const { objects, segments } = await store(random);
    // Every version of every row, each file migrated whole.
    const whole = new Map<string, Item>();
    for (const { rows, version } of random.parts) {
      for (const { key, row } of registry.migrateRows(rows, version, TARGET)) {
        const name = `${key.model}\x1f${key.id}`, other = whole.get(name);
        whole.set(name, { key, row: other ? mergeRowStates(other.row, row) : row });
      }
    }
    const open = async (from: MemoryObjectStore) => {
      const edge = new EdgeSegmentReader(objectStoreAsR2Bucket(from), codec, { schemaVersion: TARGET, migrations, storagePrefix: PREFIX }), rows: Item[] = [];
      for await (const batch of (await edge.streamScopeBootstrap("w", [], []))!.rows) rows.push(...batch);
      const atOnce = await edge.readScopeBootstrap("w", [], []);
      expect(rows).toEqual(atOnce.rows.sort((a, b) => cmpRowKeysBytewise(a.key, b.key)));
      return rows;
    };
    const opened = await open(objects);

    const source = new RowSource({
      store: objects, codec, segments: () => segments, segmentKey: (id) => segmentObjectKey(PREFIX, id), schemaVersion: TARGET,
      migrateRows: (rows, from) => registry.migrateRows(rows, from, TARGET), movedModels: (from) => registry.keyChanges(from, TARGET).moved,
    });
    const found = await source.getRawRows(MODELS.flatMap((model) => IDS.map((id) => ({ model, id }))));
    expect(Object.fromEntries(found)).toEqual(Object.fromEntries([...whole].map(([name, { row }]) => [name, row])));
    expect(source.stats.fullSegmentReads).toBe(0);

    // In the engine, and in JavaScript.
    for (const merging of [codec, { ...codec, searchIndex: undefined }]) {
      const copy = await store(random);
      await compactLeveledOnce({ store: copy.objects, prefix: PREFIX, schema, codec: merging, schemaVersion: TARGET, migrations, options: { maxSegmentBytes: 3000 } });
      expect(await open(copy.objects)).toEqual(opened);
    }
  }
}, 60_000);
