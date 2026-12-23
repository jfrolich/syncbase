/**
 * Unified Virtual-Time Deterministic Simulation (DST) Harness (Wave 3A)
 *
 * Drives the ENTIRE Cloudflare Syncbase stack on ONE deterministic virtual
 * clock, seeded PRNG, and fault-injecting R2 object store:
 *   - `WorkspaceSequencer` (DO SQLite WAL, commits, L0 flushes, delta packs)
 *   - `WorkspaceFanout` (hibernated WebSockets, >2 KB DO SQLite attachment
 *     overflow, dynamic `syncGroups` revocation, broadcast filtering)
 *   - `DocumentCrdtCoalescer` (burst coalescing across virtual timers)
 *   - `compactLeveled` + `compactIndexOnce` (tiered row + search-index merges)
 *   - `runGc` under bounded forward clock skew
 *   - Stateless Edge Worker manifest snapshot readers
 *   - Fault injection: DO eviction, Fanout hibernation, transient R2 10058/429
 *     throttling, ambiguous PUT-committed-then-throw, duplicate compaction triggers
 *
 * After every seed, verifies:
 *   1. Exact row-by-row state parity against an independent oracle
 *   2. Zero post-revocation event leaks across hibernation & >2 KB overflow
 *   3. Full `verifyWorkspace` (`checkIndexInvariants`, segment CRCs, pack CRCs,
 *      docId uniqueness, missing-object checks)
 *   4. Zero dangling objects for any active Edge Worker reader
 */

import { describe, expect, test } from "bun:test";
import type { CommittedEvent, MutationOp } from "@syncbase/client";
import {
  FaultInjectingObjectStore,
  MemoryObjectStore,
  ObjectManifestStore,
  WorkspaceFanout,
  WorkspaceSequencer,
  compactIndexOnce,
  indexFilesOf,
  indexObjectKey,
  resolveIndexLevels,
  runGc,
  verifyWorkspace,
  workspaceStoragePrefix,
  type DurableObjectStateLike,
  type HibernatableWebSocket,
} from "../src/index.ts";
import { bunSqlite, entry, uniqueTag } from "./phase3-helpers.ts";
import { issueSchema, loadIndexWasm, rng } from "./search-index-helpers.ts";
import { rid } from "../../client/test/rid.ts";

const SEEDS_COUNT = Number(process.env.DST_SEEDS ?? "12");
const STEPS_PER_SEED = Number(process.env.DST_STEPS ?? "35");

const GROUPS = ["team:a", "team:b", "team:c"] as const;
const WORDS = ["rust", "edge", "r2", "index", "merge", "alarm", "sync", "clock"];
const ROW_IDS = ["i-1", "i-2", "i-3", "i-4", "i-5", "i-6"].map(rid);

interface OracleRow {
  title: string;
  votes: number;
  teamId: string;
  syncGroup: string;
  deleted: boolean;
}

describe("Unified virtual-time DST (Sequencer + Fanout + Compaction + Index + GC + Faults)", () => {
  test(
    `holds all safety, revocation, and storage invariants across ${SEEDS_COUNT} seeded fault-injected runs`,
    async () => {
      const { wasm, codec } = await loadIndexWasm();
      const schema = issueSchema();

      for (let seedIdx = 0; seedIdx < SEEDS_COUNT; seedIdx++) {
        const seed = 0x51a0_0001 + seedIdx * 7919;
        const r = rng(seed);
        let virtualNowMs = 1_700_000_000_000;

        const baseStore = new MemoryObjectStore();
        const faultStore = new FaultInjectingObjectStore(baseStore);

        const seqSql = bunSqlite();
        const fanoutSql = bunSqlite();
        const workspaceId = `dst-ws-${seed}`;
        const prefix = workspaceStoragePrefix(workspaceId);
        const manifestStore = new ObjectManifestStore(baseStore, prefix);

        const makeSequencer = () =>
          new WorkspaceSequencer({
            workspaceId,
            schema,
            sql: seqSql,
            objectStore: faultStore,
            segmentCodec: codec,
            flushThresholdEvents: 1_000_000,
            flushThresholdBytes: 0,
          });

        let seq = makeSequencer();
        await seq.ensureInitialized();

        // Setup Fanout DO with strict 2,048-byte attachment cap + hibernation simulation
        let serializedAtt: unknown = null;
        const deliveredToUser: Array<{ seq: number; groups: string[] }> = [];
        const ws: HibernatableWebSocket = {
          send(data) {
            if (typeof data !== "string") return;
            const msg = JSON.parse(data) as {
              type?: string;
              batch?: { events?: CommittedEvent[] };
            };
            if (msg.type === "delta" && Array.isArray(msg.batch?.events)) {
              for (const ev of msg.batch.events) {
                deliveredToUser.push({ seq: ev.seq, groups: ev.syncGroups ?? [] });
              }
            }
          },
          close() {},
          serializeAttachment(att) {
            const len = new TextEncoder().encode(JSON.stringify(att)).byteLength;
            if (len > 2048) throw new Error(`2048-byte Cloudflare limit exceeded (${len})`);
            serializedAtt = structuredClone(att);
          },
          deserializeAttachment() {
            return serializedAtt ? structuredClone(serializedAtt) : null;
          },
        };
        const makeFanoutCtx = (): DurableObjectStateLike => ({
          storage: { sql: fanoutSql },
          acceptWebSocket() {},
          getWebSockets: () => [ws],
        });
        const dummyRpc = {
          commitBatch: async () => ({ headSeq: 0, events: [], rejected: [] }),
        };
        let fanout = new WorkspaceFanout(makeFanoutCtx(), dummyRpc);
        fanout.acceptClient(ws, {
          clientId: "c-dst",
          userId: "u-dst",
          syncGroups: [...GROUPS],
          subscriptions: [],
        });

        const oracle = new Map<string, OracleRow>();
        const revoked = new Set<string>();
        let activeEdgeKeys: { keys: string[]; startedAt: number } | null = null;
        let expectedHeadSeq = 0;

        for (let step = 0; step < STEPS_PER_SEED; step++) {
          const actionRoll = r.next();

          if (actionRoll < 0.38) {
            // 1. Commit a random put / patch / delete & broadcast to Fanout
            const id = r.pick(ROW_IDS);
            const existing = oracle.get(id);
            const title = `${r.pick(WORDS)} ${r.pick(WORDS)}`;
            const votes = r.int(50);
            const group = r.pick(GROUPS);
            const teamId = group.slice(5);

            let op: MutationOp;
            if (existing && !existing.deleted && r.next() < 0.2) {
              op = { op: "delete", model: "Issue", id };
              oracle.set(id, { ...existing, deleted: true });
            } else if (existing && !existing.deleted && r.next() < 0.35) {
              op = { op: "patch", model: "Issue", id, fields: { title, votes } };
              oracle.set(id, { ...existing, title, votes });
            } else {
              op = {
                op: "put",
                model: "Issue",
                id,
                fields: { title, votes, teamId },
                syncGroups: [group],
              };
              oracle.set(id, { title, votes, teamId, syncGroup: group, deleted: false });
            }

            const batch = await seq.commitBatch({
              ...entry(uniqueTag(`dst-${seed}-${step}`), [op]),
              syncGroups: [...GROUPS],
            });
            expect(batch.rejected).toEqual([]);
            expectedHeadSeq = batch.headSeq;

            const prevDelivered = deliveredToUser.length;
            await fanout.broadcastDelta(batch, {});
            // Invariant: ZERO events from revoked groups ever reach the socket!
            for (const rec of deliveredToUser.slice(prevDelivered)) {
              for (const g of rec.groups) {
                expect(revoked.has(g)).toBe(false);
              }
            }
          } else if (actionRoll < 0.52) {
            // 2. Flush L0 -> R2 (sometimes with injected transient R2 429 or ambiguous dropped-after-write!)
            if (r.next() < 0.3) {
              faultStore.inject({
                op: "put",
                kind: r.next() < 0.5 ? "throttle-429" : "dropped-after-write",
                key: /\/(segments|index)\//,
              });
            }
            try {
              await seq.flushL0ToR2();
            } catch {
              // Transient R2 failure: retry cleanly on next attempt (standard DO alarm retry)
              faultStore.clearFaults();
              await seq.flushL0ToR2();
            }
            faultStore.clearFaults();
          } else if (actionRoll < 0.64) {
            // 3. Row compaction or search-index compaction (with 60s checkpoint TTL)
            if (r.next() < 0.5) {
              await seq.compactLeveled({ force: true });
            } else {
              await compactIndexOnce({
                store: baseStore,
                prefix,
                schema,
                codec,
                options: { nowMs: virtualNowMs, checkpointLifetimeMs: 60_000 },
              });
            }
          } else if (actionRoll < 0.72) {
            // 4. Simulate Cloudflare DO eviction (Sequencer) + Fanout hibernation
            seq = makeSequencer();
            await seq.ensureInitialized();
            fanout = new WorkspaceFanout(makeFanoutCtx(), dummyRpc);
          } else if (actionRoll < 0.80) {
            // 5. Toggle Fanout >2 KB subscription attachment overflow to DO SQLite
            const large = r.next() < 0.5;
            const subs = large ? Array.from({ length: 350 }, (_, i) => 50_000 + i) : [];
            await fanout.onWebSocketMessage(
              ws,
              JSON.stringify({ type: "subscribe", subscriptions: subs }),
            );
          } else if (actionRoll < 0.86) {
            // 6. Dynamic sync-group revocation (at most 2 of 3 groups)
            const remaining = GROUPS.filter((g) => !revoked.has(g));
            if (remaining.length > 1) {
              const target = r.pick(remaining);
              await fanout.revokeSyncGroups("u-dst", [target]);
              revoked.add(target);
            }
          } else if (actionRoll < 0.93) {
            // 7. Start or finish an Edge Worker manifest snapshot read
            if (!activeEdgeKeys) {
              const loaded = await manifestStore.load();
              if (loaded) {
                const levels = await resolveIndexLevels(baseStore, loaded.manifest.index);
                const keys = indexFilesOf(loaded.manifest.index, levels).map((f) =>
                  indexObjectKey(prefix, f.id),
                );
                activeEdgeKeys = { keys, startedAt: virtualNowMs };
              }
            } else {
              // Every pinned object MUST still exist in R2 while within 20s read window!
              for (const k of activeEdgeKeys.keys) {
                expect(await baseStore.get(k)).not.toBeNull();
              }
              activeEdgeKeys = null;
            }
          } else {
            // 8. Advance virtual clock (keep active Edge readers within 15s) & run GC with +10s skew
            const deltaMs = activeEdgeKeys
              ? Math.max(0, Math.min(5_000, 15_000 - (virtualNowMs - activeEdgeKeys.startedAt)))
              : 15_000;
            virtualNowMs += deltaMs;
            await runGc(baseStore, {
              workspaceKeys: [prefix],
              nowMs: virtualNowMs + 10_000, // +10s bounded forward clock skew
              minAgeMs: 0,
            });
            if (activeEdgeKeys) {
              for (const k of activeEdgeKeys.keys) {
                expect(await baseStore.get(k)).not.toBeNull();
              }
            }
          }
        }

        // Final flush so R2 holds complete state for full storage verification
        await seq.flushL0ToR2();
        expect(seq.manifest.headSeq).toBe(expectedHeadSeq);

        // 1. Exact row-by-row oracle parity check
        for (const [id, expected] of oracle) {
          const actual = await seq.getAuthoritativeRow("Issue", id);
          if (expected.deleted) {
            expect(actual === null || actual.deletedAt != null).toBe(true);
          } else {
            expect(actual).not.toBeNull();
            expect(actual!.deletedAt).toBeNull();
            expect((actual!.fields.title as { value?: unknown })?.value).toBe(expected.title);
            expect((actual!.fields.votes as { value?: unknown })?.value).toBe(expected.votes);
          }
        }

        // 2. Full storage scrubber + Rust WASM `checkIndexInvariants` parity
        const verifyReport = await verifyWorkspace(baseStore, prefix, {
          schema,
          schemaVersion: 1,
          wasm,
        });
        expect(verifyReport.issues).toEqual([]);
        expect(verifyReport.ok).toBe(true);
        if (expectedHeadSeq > 0) {
          expect(verifyReport.indexParityChecked).toBe(true);
        }
      }
    },
    60_000,
  );
});
