import { Database } from "bun:sqlite";
import { describe, expect, test } from "bun:test";
import {
  type MutationOp,
  type PendingMutation,
  type RowKey,
  type RowState,
  type SchemaDescriptor,
  type ServerBatch,
  defineCommand,
  isRowDeleted,
} from "@syncbase/client";
import { loadSyncbaseWasm } from "@syncbase/wasm";
import {
  type BeforeWriteHook,
  type CommitBatchEntry,
  EdgeSegmentReader,
  MemoryObjectStore,
  type RangeReadableSegmentCodec,
  type RowEviction,
  type SqlStorageLike,
  WorkspaceSequencer,
  compactWorkspaceR2,
  createWasmSegmentCodec,
  isSystemModel,
} from "../src/index.ts";
import { rid } from "../../client/test/rid.ts";

function bunSqlite(): SqlStorageLike {
  const db = new Database(":memory:");
  return {
    exec<T = Record<string, unknown>>(query: string, ...bindings: unknown[]) {
      const stmt = db.query(query);
      if (/^\s*SELECT/i.test(query)) {
        const rows = stmt.all(...(bindings as any[])) as T[];
        return { toArray: () => rows };
      }
      stmt.run(...(bindings as any[]));
      return { toArray: () => [] };
    },
    transactionSync<T>(fn: () => T): T {
      db.exec("BEGIN");
      try {
        const res = fn();
        db.exec("COMMIT");
        return res;
      } catch (err) {
        db.exec("ROLLBACK");
        throw err;
      }
    },
  };
}

const schema: SchemaDescriptor = {
  models: {
    Issue: {
      name: "Issue",
      loadStrategy: "instant",
      fields: [
        { name: "title", fieldType: "string", indexed: false, lazy: false },
        { name: "votes", fieldType: "number", indexed: false, lazy: false },
        { name: "teamId", fieldType: "string", indexed: true, lazy: false },
        { name: "notes", fieldType: "crdt", indexed: false, lazy: false },
      ],
      indexes: [],
      allowedSyncGroupPrefixes: ["team:"],
    },
  },
};

const upvote = defineCommand<{ by: number }>({
  name: "upvote",
  model: "Issue",
  apply: ({ id, current, payload }) => {
    const prev =
      current?.fields.votes?.kind === "scalar" && typeof current.fields.votes.value === "number"
        ? current.fields.votes.value
        : 0;
    return [{ op: "patch", model: "Issue", id, fields: { votes: prev + payload.by } }];
  },
});

const link = defineCommand<{ other: string }>({
  name: "link",
  model: "Issue",
  apply: ({ id, payload }) => [
    { op: "patch", model: "Issue", id, fields: { title: `links ${payload.other}` } },
    { op: "patch", model: "Issue", id: payload.other, fields: { title: `linked from ${id}` } },
  ],
});

const beforeWrite: BeforeWriteHook = ({ op, currentRow }) => {
  const votes = currentRow?.fields.votes;
  if (
    op.op === "patch" &&
    "title" in op.fields &&
    votes?.kind === "scalar" &&
    typeof votes.value === "number" &&
    votes.value > 40
  ) {
    return { ok: false, reason: "locked: popular issues keep their title" };
  }
  return { ok: true };
};

async function wasmCodec(blockSize = 512): Promise<RangeReadableSegmentCodec> {
  return createWasmSegmentCodec(await loadSyncbaseWasm(), { blockSize });
}

function sortRows<T extends { key: RowKey }>(rows: T[]): T[] {
  return [...rows].sort((a, b) =>
    a.key.model < b.key.model ? -1 : a.key.model > b.key.model ? 1 : a.key.id < b.key.id ? -1 : a.key.id > b.key.id ? 1 : 0,
  );
}

function put(id: string, fields: Record<string, string | number>, groups: string[]): MutationOp {
  return { op: "put", model: "Issue", id, fields, syncGroups: groups };
}

function mulberry32(seed: number): () => number {
  let a = seed >>> 0;
  return () => {
    a = (a + 0x6d2b79f5) >>> 0;
    let t = a;
    t = Math.imul(t ^ (t >>> 15), t | 1);
    t ^= t + Math.imul(t ^ (t >>> 7), t | 61);
    return ((t ^ (t >>> 14)) >>> 0) / 4294967296;
  };
}

type Step =
  | { kind: "commit"; entries: CommitBatchEntry[] }
  | { kind: "flush" }
  | { kind: "restart" }
  | { kind: "compact" }
  | { kind: "read"; groups: string[]; afterSeqBack: number };

const TEAMS = ["team:a", "team:b", "team:c"];
const USERS: Array<{ userId: string; syncGroups: string[] }> = [
  { userId: "ann", syncGroups: ["team:a", "team:b", "team:c"] },
  { userId: "bob", syncGroups: ["team:a"] },
  { userId: "cy", syncGroups: ["team:b", "team:c"] },
  { userId: "dee", syncGroups: [] },
];
const IDS = Array.from({ length: 28 }, (_, i) => rid(`iss-${String(i).padStart(2, "0")}`));

function generateScript(seed: number, steps: number): Step[] {
  const rnd = mulberry32(seed);
  const pick = <T,>(xs: readonly T[]): T => xs[Math.floor(rnd() * xs.length)]!;
  const sent: Array<{ user: (typeof USERS)[number]; mutation: PendingMutation }> = [];
  let nextEvent = 1;
  let localSeq = 1;

  const randomOp = (): MutationOp => {
    const id = pick(IDS);
    const r = rnd();
    if (r < 0.26) {
      const team = pick(TEAMS);
      return put(id, { title: `put ${nextEvent}`, votes: Math.floor(rnd() * 60), teamId: team.slice(5) }, [team]);
    }
    if (r < 0.46) {
      const fields: Record<string, string | number> = rnd() < 0.5 ? { title: `patch ${nextEvent}` } : { votes: Math.floor(rnd() * 60) };
      const move = rnd() < 0.3;
      return { op: "patch", model: "Issue", id, fields, ...(move ? { syncGroups: [pick(TEAMS)] } : {}) };
    }
    if (r < 0.58) return { op: "delete", model: "Issue", id };
    if (r < 0.72) {
      const update = new Uint8Array(1 + Math.floor(rnd() * 12)).map(() => Math.floor(rnd() * 256));
      return { op: "crdtUpdate", model: "Issue", id, field: "notes", update };
    }
    if (r < 0.86) return { op: "command", name: "upvote", model: "Issue", id, payload: { by: 1 + Math.floor(rnd() * 5) } };
    if (r < 0.93) return { op: "command", name: "link", model: "Issue", id, payload: { other: pick(IDS) } };
    return {
      op: "batch",
      model: "Issue",
      id,
      ops: [
        { op: "patch", model: "Issue", id, fields: { title: `batch ${nextEvent}` } },
        { op: "crdtUpdate", model: "Issue", id, field: "notes", update: new Uint8Array([nextEvent & 255, 7]) },
      ],
    };
  };

  const script: Step[] = [];
  for (let s = 0; s < steps; s++) {
    const r = rnd();
    if (r < 0.74 || s < 6) {
      const entries: CommitBatchEntry[] = [];
      const users = 1 + Math.floor(rnd() * 2);
      for (let u = 0; u < users; u++) {
        const user = pick(USERS);
        const mutations: PendingMutation[] = [];
        const count = 1 + Math.floor(rnd() * 4);
        for (let m = 0; m < count; m++) {
          if (sent.length > 0 && rnd() < 0.16) {
            const old = pick(sent);
            if (old.user === user) {
              mutations.push(old.mutation);
              continue;
            }
          }
          const clientEventId = `s${seed}-e${nextEvent++}`;
          const mutation: PendingMutation = {
            localSeq: localSeq++,
            clientEventId,
            op: randomOp(),
            ...(rnd() < 0.08 ? { coalescedClientEventIds: [`${clientEventId}-co1`, `${clientEventId}-co2`] } : {}),
          };
          mutations.push(mutation);
          sent.push({ user, mutation });
          if (mutation.coalescedClientEventIds && rnd() < 0.5) {
            sent.push({ user, mutation: { ...mutation, clientEventId: `${clientEventId}-co1`, coalescedClientEventIds: undefined } });
          }
        }
        entries.push({ userId: user.userId, syncGroups: user.syncGroups, mutations });
      }
      script.push({ kind: "commit", entries });
    } else if (r < 0.85) {
      script.push({ kind: "flush" });
    } else if (r < 0.91) {
      script.push({ kind: "restart" });
    } else if (r < 0.94) {
      script.push({ kind: "compact" });
    } else {
      script.push({ kind: "read", groups: pick(USERS).syncGroups, afterSeqBack: Math.floor(rnd() * 12) });
    }
  }
  return script;
}

interface Harness {
  store: MemoryObjectStore;
  sql: SqlStorageLike;
  codec: RangeReadableSegmentCodec;
  seq: WorkspaceSequencer;
  broadcasts: Array<{ batch: ServerBatch; hashes: Record<number, number[]>; evictions?: Record<number, RowEviction[]> }>;
  open(): Promise<void>;
}

async function makeHarness(
  workspaceId: string,
  caps: { maxLoadedRows: number; rowCacheSize: number },
): Promise<Harness> {
  const h: Harness = {
    store: new MemoryObjectStore(),
    sql: bunSqlite(),
    codec: await wasmCodec(256),
    seq: undefined as unknown as WorkspaceSequencer,
    broadcasts: [],
    async open() {
      h.codec = await wasmCodec(256);
      h.seq = new WorkspaceSequencer({
        workspaceId,
        schema,
        sql: h.sql,
        r2: h.store,
        segmentCodec: h.codec,
        commands: [upvote, link],
        beforeWrite,
        flushThresholdEvents: 1_000_000,
        maxLoadedRows: caps.maxLoadedRows,
        rowCacheSize: caps.rowCacheSize,
        fanoutTargets: [
          {
            broadcastDelta: async (batch, hashes, evictions) => {
              h.broadcasts.push({ batch, hashes, evictions });
            },
          },
        ],
      });
      await h.seq.ensureInitialized();
    },
  };
  await h.open();
  return h;
}

async function bootstrapOf(h: Harness, workspaceId: string, groups: string[]) {
  const reader = new EdgeSegmentReader(h.store, h.codec);
  const boot = await reader.readBootstrap(workspaceId, groups, h.seq.readHotRows(groups));
  return { rows: sortRows(boot.rows), headSeq: boot.headSeq };
}

describe("RFC 0002 Phase 2: cold restarts and aggressive eviction match an in-memory reference (randomized)", () => {
  for (const seed of [1, 7, 42, 2026, 90210]) {
    test(`random puts, patches, deletes, resurrections, CRDT updates, commands, evictions and retries (seed ${seed})`, async () => {
      const ws = `ws-diff-${seed}`;
      const warm = await makeHarness(ws, { maxLoadedRows: 1_000_000, rowCacheSize: 1_000_000 });
      const cold = await makeHarness(ws, { maxLoadedRows: 6, rowCacheSize: 3 });
      const script = generateScript(seed, 260);

      const seen = { committed: 0, rejected: 0, acked: 0, evictions: 0, restarts: 0, compactions: 0, resurrections: 0 };
      for (const [i, step] of script.entries()) {
        const at = `seed ${seed} step ${i} (${step.kind})`;
        if (step.kind === "commit") {
          const a = await warm.seq.commitMultiUserBatch(step.entries);
          const b = await cold.seq.commitMultiUserBatch(step.entries);
          expect(b, at).toEqual(a);
          seen.committed += a.events.length;
          seen.rejected += a.rejected.length;
          seen.acked += a.ackedClientEventIds?.length ?? 0;
        } else if (step.kind === "flush") {
          const a = await warm.seq.flushL0ToR2();
          const b = await cold.seq.flushL0ToR2();
          expect(b === null, at).toBe(a === null);
          if (a && b) {
            expect({ ...b, id: "", byteSize: 0, footer: undefined }, at).toEqual({
              ...a,
              id: "",
              byteSize: 0,
              footer: undefined,
            });
            expect(b.footer?.len, at).toBe(a.footer?.len);
          }
        } else if (step.kind === "restart") {
          await warm.open();
          for (const id of IDS) await warm.seq.getAuthoritativeRow("Issue", id);
          await cold.open();
          seen.restarts++;
        } else if (step.kind === "compact") {
          for (const h of [warm, cold]) {
            await h.seq.flushL0ToR2();
            await compactWorkspaceR2({ workspaceId: ws, schema, r2: h.store, sequencer: h.seq, codec: h.codec });
          }
          seen.compactions++;
        } else {
          const afterSeq = Math.max(0, warm.seq.manifest.headSeq - step.afterSeqBack);
          expect(await cold.seq.readDelta(afterSeq, step.groups), at).toEqual(
            await warm.seq.readDelta(afterSeq, step.groups),
          );
          expect(await bootstrapOf(cold, ws, step.groups), at).toEqual(await bootstrapOf(warm, ws, step.groups));
        }
        expect(cold.seq.manifest.headSeq, at).toBe(warm.seq.manifest.headSeq);
        expect(cold.seq.walSize, at).toBe(warm.seq.walSize);
      }

      expect(cold.broadcasts).toEqual(warm.broadcasts);
      for (const b of warm.broadcasts) {
        seen.evictions += Object.keys(b.evictions ?? {}).length;
        for (const ev of b.batch.events) if (ev.op.op === "put") seen.resurrections++;
      }

      for (const h of [warm, cold]) {
        await h.seq.flushL0ToR2();
        await compactWorkspaceR2({ workspaceId: ws, schema, r2: h.store, sequencer: h.seq, codec: h.codec });
      }
      const finalRows = async (h: Harness) => {
        const all: Array<{ key: RowKey; row: RowState }> = [];
        for (const seg of h.seq.manifest.segments) {
          const obj = await h.store.get(h.seq.segmentR2Key(seg.id));
          all.push(...h.codec.readRows(new Uint8Array(await obj!.arrayBuffer())));
        }
        return all;
      };
      const warmRows = await finalRows(warm);
      const coldRows = await finalRows(cold);
      expect(sortRows(coldRows.filter((r) => !isSystemModel(r.key.model)))).toEqual(
        sortRows(warmRows.filter((r) => !isSystemModel(r.key.model))),
      );
      expect(warmRows.some((r) => isRowDeleted(r.row))).toBe(true);

      for (const id of IDS) {
        expect(await cold.seq.getAuthoritativeRow("Issue", id), id).toEqual(
          await warm.seq.getAuthoritativeRow("Issue", id),
        );
      }
      for (const user of USERS) {
        expect(await bootstrapOf(cold, ws, user.syncGroups)).toEqual(await bootstrapOf(warm, ws, user.syncGroups));
      }

      expect(seen.committed).toBeGreaterThan(150);
      expect(seen.rejected).toBeGreaterThan(10);
      expect(seen.acked).toBeGreaterThan(5);
      expect(seen.evictions).toBeGreaterThan(3);
      expect(seen.restarts).toBeGreaterThan(3);
      expect(seen.compactions).toBeGreaterThan(1);
      expect(seen.resurrections).toBeGreaterThan(10);
      expect(cold.store.rangeReadCount).toBeGreaterThan(0);
    });
  }
});
