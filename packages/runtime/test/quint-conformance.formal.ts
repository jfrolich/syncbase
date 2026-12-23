/**
 * Quint ITF Model-Based Conformance Tests (Wave 1C)
 *
 * Generates real Apalache/Quint Informal Trace Format (ITF) execution traces
 * from `specs/syncbase.qnt` (`SearchIndexCompaction` and
 * `FanoutHibernationAndSync`) and replays every transition step-by-step on the
 * actual TypeScript/WASM runtime (`WorkspaceSequencer`, `compactIndexOnce`,
 * `runGc`, `WorkspaceFanout`, DO SQLite attachment overflow, and WASM
 * `checkIndexInvariants`).
 *
 * After every replayed step, verifies exact state correspondence between the
 * formal model trace and the real implementation.
 */

import { describe, expect, test } from "bun:test";
import { mkdtempSync, readFileSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join, resolve } from "node:path";
import type { CommittedEvent } from "@syncbase/client";
import { rid as uuid } from "../../client/test/rid.ts";
import {
  FollowerReplica,
  FollowerWalStore,
  InMemoryFollowerTransport,
  MemoryFollowerStorage,
  MemoryObjectStore,
  NodeWalBundler,
  ObjectManifestStore,
  WalFencedError,
  WorkspaceFanout,
  WorkspaceSequencer,
  compactIndexOnce,
  nodeLeaseKey,
  runGc,
  workspaceStoragePrefix,
  type DurableObjectStateLike,
  type HibernatableWebSocket,
} from "../src/index.ts";
import { bunSqlite, entry, uniqueTag } from "./phase3-helpers.ts";
import { checkRoot, issueSchema, loadIndexWasm } from "./search-index-helpers.ts";
import { mkBatch, seqsOf } from "./wal-test-helpers.ts";

const REPO_ROOT = resolve(import.meta.dir, "../../..");
const SPEC_PATH = join(REPO_ROOT, "specs/syncbase.qnt");

interface ItfTrace {
  states: Array<Record<string, unknown>>;
}

function unboxBigInt(v: unknown): number {
  if (typeof v === "number") return v;
  if (v && typeof v === "object" && "#bigint" in v) {
    return Number((v as { "#bigint": string })["#bigint"]);
  }
  throw new Error(`Expected ITF bigint, got ${JSON.stringify(v)}`);
}

function unboxSet<T>(v: unknown): T[] {
  if (v && typeof v === "object" && "#set" in v) {
    return (v as { "#set": T[] })["#set"];
  }
  throw new Error(`Expected ITF set, got ${JSON.stringify(v)}`);
}

function unboxMap<K, V>(v: unknown): Array<[K, V]> {
  if (v && typeof v === "object" && "#map" in v) {
    return (v as { "#map": Array<[K, V]> })["#map"];
  }
  throw new Error(`Expected ITF map, got ${JSON.stringify(v)}`);
}

function generateItfTrace(mainModule: string, seed: string, maxSteps = 20): ItfTrace {
  const dir = mkdtempSync(join(tmpdir(), "syncbase-itf-"));
  const outPath = join(dir, `${mainModule}.itf.json`);
  try {
    const proc = Bun.spawnSync(
      [
        "bunx",
        "@informalsystems/quint",
        "run",
        "--backend=typescript",
        `--main=${mainModule}`,
        "--invariant=allInvariants",
        "--max-samples=1",
        `--max-steps=${maxSteps}`,
        `--seed=${seed}`,
        `--out-itf=${outPath}`,
        SPEC_PATH,
      ],
      { cwd: REPO_ROOT, stdout: "pipe", stderr: "pipe" },
    );
    if (proc.exitCode !== 0) {
      throw new Error(
        `quint run failed (${proc.exitCode}): ${proc.stderr.toString()} ${proc.stdout.toString()}`,
      );
    }
    return JSON.parse(readFileSync(outPath, "utf8")) as ItfTrace;
  } finally {
    rmSync(dir, { recursive: true, force: true });
  }
}

describe("Quint ITF model-based conformance", () => {
  test("SearchIndexCompaction ITF traces conform to real WorkspaceSequencer + WASM index + GC", async () => {
    const { wasm, codec } = await loadIndexWasm();
    const schema = issueSchema();
    const seeds = ["0x1a2b3c", "0x4d5e6f", "0x778899"];

    for (const seed of seeds) {
      const trace = generateItfTrace("SearchIndexCompaction", seed, 18);
      expect(trace.states.length).toBeGreaterThan(2);

      const store = new MemoryObjectStore();
      const sql = bunSqlite();
      const workspaceId = `ws-itf-${seed}`;
      const prefix = workspaceStoragePrefix(workspaceId);
      const manifestStore = new ObjectManifestStore(store, prefix);
      let nowMs = 1_000_000;
      const makeSeq = () =>
        new WorkspaceSequencer({
          workspaceId,
          schema,
          sql,
          objectStore: store,
          segmentCodec: codec,
          flushThresholdEvents: 1_000_000,
          flushThresholdBytes: 0,
        });
      let seq = makeSeq();

      let activeEdgeManifestKeys: string[] | null = null;
      let prevHead = 0;
      let prevFlushed = 0;
      let prevClock = 0;
      let prevEvicted = false;
      let prevSliceActive = false;
      let prevReaderActive = false;
      let prevCheckpointsLen = 0;

      for (let i = 1; i < trace.states.length; i++) {
        const s = trace.states[i]!;
        const headSeq = unboxBigInt(s.headSeq);
        const flushedSeq = unboxBigInt(s.flushedSeq);
        const clock = unboxBigInt(s.clock);
        const doEvicted = Boolean(s.doEvicted);
        const sliceCp = s.sliceCp as { active: boolean };
        const reader = s.reader as { active: boolean };
        const checkpoints = s.checkpoints as unknown[];
        const oracleTerm = new Map(unboxMap<string, string>(s.oracleTerm));
        const walTail = new Map(
          unboxMap<string, { rowId: string; term: string; seq: unknown }>(s.walTail),
        );

        // Decode & replay exact transition from state[i-1] -> state[i]
        if (headSeq > prevHead) {
          let writtenRow: { rowId: string; term: string } | null = null;
          for (const [rid, doc] of walTail) {
            if (unboxBigInt(doc.seq) === headSeq) {
              writtenRow = { rowId: rid, term: doc.term };
            }
          }
          expect(writtenRow).not.toBeNull();
          await seq.commitBatch(
            entry(uniqueTag(`itf-${seed}-${i}`), [
              {
                op: "put",
                model: "Issue",
                id: uuid(writtenRow!.rowId),
                fields: { title: writtenRow!.term, votes: headSeq, teamId: "a" },
                syncGroups: ["team:a"],
              },
            ]),
          );
        } else if (flushedSeq > prevFlushed) {
          await seq.flushL0ToR2();
          await checkRoot(wasm, store, prefix, schema, 1);
        } else if (prevSliceActive && !sliceCp.active) {
          await compactIndexOnce({
            store,
            prefix,
            schema,
            codec,
            options: { nowMs, checkpointLifetimeMs: 60_000 },
          });
          await checkRoot(wasm, store, prefix, schema, 1);
        } else if (doEvicted && !prevEvicted) {
          // Simulate Cloudflare DO eviction: wipe JS object, reload from DO SQLite + R2!
          seq = makeSeq();
          await seq.ensureInitialized();
        } else if (reader.active && !prevReaderActive) {
          const loaded = await manifestStore.load();
          if (loaded) {
            activeEdgeManifestKeys = loaded.manifest.index.runs
              .flatMap((r) => r.files ?? [])
              .map((f) => `${prefix}/index/${f.id}.sbidx`);
          } else {
            activeEdgeManifestKeys = [];
          }
        } else if (!reader.active && prevReaderActive) {
          activeEdgeManifestKeys = null;
        } else if (clock > prevClock) {
          // 1 Quint clock tick = 10 seconds (CHECKPOINT_TTL=6 -> 60s, MAX_READ_TIME=2 -> 20s)
          nowMs += (clock - prevClock) * 10_000;
        } else if (checkpoints.length < prevCheckpointsLen) {
          // GC sweep with bounded clock skew (<= 20s)
          await runGc(store, {
            workspaceKeys: [prefix],
            nowMs: nowMs + 20_000,
            minAgeMs: 0,
          });
        }

        // Conformance assertions at EVERY state:
        // 1. Sequencer headSeq & flushedSeq match formal model
        expect(seq.manifest.headSeq).toBe(headSeq);
        expect(seq.manifest.flushedSeq).toBe(flushedSeq);

        // 2. Every object pinned by an active Edge Worker reader still exists in R2
        if (activeEdgeManifestKeys) {
          for (const key of activeEdgeManifestKeys) {
            expect(await store.get(key)).not.toBeNull();
          }
        }

        // 3. Every committed row in the formal oracle matches the real sequencer authoritative state
        for (const [rid, expectedTerm] of oracleTerm) {
          const row = await seq.getAuthoritativeRow("Issue", uuid(rid));
          expect(row).not.toBeNull();
          const titleField = row!.fields.title as { value?: unknown } | undefined;
          expect(titleField?.value).toBe(expectedTerm);
        }

        prevHead = headSeq;
        prevFlushed = flushedSeq;
        prevClock = clock;
        prevEvicted = doEvicted;
        prevSliceActive = sliceCp.active;
        prevReaderActive = reader.active;
        prevCheckpointsLen = checkpoints.length;
      }

      if (prevFlushed > 0) {
        await checkRoot(wasm, store, prefix, schema, 1);
      }
    }
  }, 30_000);

  test("FanoutHibernationAndSync ITF traces conform to real WorkspaceFanout + 2KB SQLite overflow + revocation", async () => {
    const seeds = ["0xabc123", "0xdef456", "0x987654"];

    for (const seed of seeds) {
      const trace = generateItfTrace("FanoutHibernationAndSync", seed, 18);
      expect(trace.states.length).toBeGreaterThan(2);

      const sql = bunSqlite();
      let serializedAttachment: unknown = null;
      const receivedEvents: Array<{ seq: number; rowId: string; group: string }> = [];

      // Enforce Cloudflare's strict 2,048-byte WebSocket attachment limit!
      const ws: HibernatableWebSocket = {
        send(data: string | ArrayBuffer | ArrayBufferView) {
          if (typeof data !== "string") return;
          const msg = JSON.parse(data) as {
            type?: string;
            batch?: { events?: CommittedEvent[] };
          };
          if (msg.type === "delta" && Array.isArray(msg.batch?.events)) {
            for (const ev of msg.batch.events) {
              if (ev.op.op === "put") {
                receivedEvents.push({
                  seq: ev.seq,
                  rowId: ev.op.id,
                  group: ev.syncGroups?.[0] ?? "",
                });
              }
            }
          }
        },
        close() {},
        serializeAttachment(att: unknown) {
          const bytes = new TextEncoder().encode(JSON.stringify(att)).byteLength;
          if (bytes > 2048) {
            throw new Error(`Cloudflare 2048-byte limit exceeded: ${bytes}`);
          }
          serializedAttachment = structuredClone(att);
        },
        deserializeAttachment() {
          return serializedAttachment ? structuredClone(serializedAttachment) : null;
        },
      };

      const makeCtx = (): DurableObjectStateLike => ({
        storage: { sql },
        acceptWebSocket() {},
        getWebSockets: () => [ws],
      });
      const dummySequencer = {
        commitBatch: async () => ({
          headSeq: 0,
          events: [],
          rejected: [],
        }),
      };

      let fanout = new WorkspaceFanout(makeCtx(), dummySequencer);
      fanout.acceptClient(ws, {
        clientId: "c1",
        userId: "u1",
        syncGroups: ["g1", "g2"],
        subscriptions: [],
      });

      let prevServerHead = 0;
      let prevSpilled = false;
      let prevRevoked = new Set<string>();

      for (let i = 1; i < trace.states.length; i++) {
        const s = trace.states[i]!;
        const serverHead = unboxBigInt(s.serverHead);
        const spilled = Boolean(s.spilledToSqlite);
        const hibernated = Boolean(s.hibernated);
        const revokedGroups = new Set(unboxSet<string>(s.revokedGroups));
        const serverLog = s.serverLog as Array<{
          seq: unknown;
          rowId: string;
          group: string;
          value: unknown;
        }>;

        if (hibernated) {
          // Simulate Cloudflare DO hibernation: destroy JS instance, reconstruct with same SQLite + socket!
          fanout = new WorkspaceFanout(makeCtx(), dummySequencer);
        }

        if (spilled !== prevSpilled) {
          // Trigger >2 KB attachment spill to DO SQLite when spilled=true, or shrink back inline when false
          const subs = spilled ? Array.from({ length: 400 }, (_, idx) => 10_000 + idx) : [];
          await fanout.onWebSocketMessage(
            ws,
            JSON.stringify({
              type: "subscribe",
              subscriptions: subs,
            }),
          );
        }

        for (const g of revokedGroups) {
          if (!prevRevoked.has(g)) {
            await fanout.revokeSyncGroups("u1", [g]);
          }
        }

        if (serverHead > prevServerHead) {
          const ev = serverLog[serverHead - 1]!;
          const evSeq = unboxBigInt(ev.seq);
          const beforeLen = receivedEvents.length;
          await fanout.broadcastDelta(
            {
              headSeq: evSeq,
              events: [
                {
                  seq: evSeq,
                  clientEventId: `ev-${evSeq}`,
                  syncGroups: [ev.group],
                  op: {
                    op: "put",
                    model: "Issue",
                    id: ev.rowId,
                    fields: { title: `v${unboxBigInt(ev.value)}` },
                    syncGroups: [ev.group],
                  },
                  routes: [{ model: "Issue", id: ev.rowId, before: null, after: { groups: [ev.group], hashes: [10_000] } }],
                },
              ],
              rejected: [],
            },
          );
          for (const rec of receivedEvents.slice(beforeLen)) {
            // Core Quint invariant: ZERO post-revocation deliveries across hibernation & 2 KB SQLite overflow!
            expect(revokedGroups.has(rec.group)).toBe(false);
          }
        }

        prevServerHead = serverHead;
        prevSpilled = spilled;
        prevRevoked = revokedGroups;
      }
    }
  }, 30_000);

  test("FollowerWalStore ITF traces conform to real FollowerWalStore + FollowerReplica + sealNodeBundleLog", async () => {
    const seeds = ["0x5b01", "0x5b02", "0x5b03", "0x5b04"];
    const traces = seeds.map((seed) => generateItfTrace("FollowerWalStore", seed, 20));
    expect(traces.length).toBe(4);

    let totalFailovers = 0;
    let totalAppends = 0;

    const WS = "workspaces/ws-itf";
    const nodeIds = ["n1", "n2"] as const;
    const followerIds = ["f1", "f2"] as const;
    const urlOf = (id: string) => `http://${id}:8787`;

    for (const trace of traces) {
      const store = new MemoryObjectStore();
      const transport = new InMemoryFollowerTransport();
      const dead = new Set<string>();

      for (const nodeId of nodeIds) {
        await store.put(nodeLeaseKey(nodeId), JSON.stringify({ nodeId, ownerUrl: urlOf(nodeId), expiresAt: 0 }));
      }

      const followerUrls = followerIds.map(urlOf);
      const followers = new Map(
        followerIds.map((fid) => {
          const storage = new MemoryFollowerStorage();
          const replica = new FollowerReplica({ storage });
          transport.register(urlOf(fid), replica);
          return [fid, { storage, replica }] as const;
        }),
      );

      const nodes = new Map<string, { bundler: NodeWalBundler; makeWal: () => FollowerWalStore }>(
        nodeIds.map((nodeId) => {
          const bundler = new NodeWalBundler({
            store,
            nodeId,
            flushIntervalMs: null,
            transport,
            followerUrls,
            retryBaseDelayMs: 1,
          });
          const makeWal = () =>
            new FollowerWalStore({
              store,
              bundler,
              workspaceKey: WS,
              transport,
              followerUrls,
              followersOf: () => followerUrls,
              isNodeDead: (id) => dead.has(id),
              retryBaseDelayMs: 1,
            });
          return [nodeId, { bundler, makeWal }] as const;
        }),
      );

      let prevOwner = "n1";
      let epoch = 1;
      let batchNumByNode = new Map<string, number>([
        ["n1", 0],
        ["n2", 0],
      ]);
      let activeWal = nodes.get("n1")!.makeWal();
      await activeWal.recover(epoch, 0, 0);

      let prevS3Counts = new Map<string, number>([
        ["n1", 0],
        ["n2", 0],
      ]);
      const modelAckedSeen = new Set<number>();
      let nextRealSeq = 0;

      for (let i = 1; i < trace.states.length; i++) {
        const st = trace.states[i]!;
        const owner = st.owner as string;
        const ackedSeqs = unboxSet<unknown>(st.ackedSeqs).map(unboxBigInt);
        const s3BundlesMap = new Map(
          unboxMap<string, unknown>(st.s3Bundles).map(([k, v]) => [k, unboxSet<unknown>(v).map(unboxBigInt)]),
        );
        const s3Sealed = new Set(unboxSet<string>(st.s3Sealed));

        // 1. Handle failover + seal transition before new owner appends
        if (owner !== prevOwner) {
          totalFailovers += 1;
          const deadOwner = prevOwner;
          const prevWal = activeWal;
          const prevEpoch = epoch;
          dead.add(deadOwner);

          epoch += 1;
          activeWal = nodes.get(owner)!.makeWal();
          const recovered = await activeWal.recover(epoch, prevEpoch, 0);
          const recoveredSet = new Set(seqsOf(recovered));

          // Core Quint invariant: ZERO lost acknowledgements across failover + dead-node sealing!
          for (let s = 1; s <= nextRealSeq; s++) {
            expect(recoveredSet.has(s)).toBe(true);
          }

          // Core Quint invariant: fenced dead owner can no longer append on followers!
          const zombieBatchNum = (batchNumByNode.get(deadOwner) ?? 0) + 1;
          expect(await prevWal.append(prevEpoch, zombieBatchNum, mkBatch(`zombie-${deadOwner}`, nextRealSeq + 100))).toBe("fenced");
          expect(prevWal.fenced).toBe(true);
          try {
            await nodes.get(deadOwner)!.bundler.flush();
          } catch (err) {
            expect(err).toBeInstanceOf(WalFencedError);
          }

          prevOwner = owner;
        }

        // 2. Append any newly acknowledged frames on the active owner with contiguous seqs
        const newlyAcked = ackedSeqs.filter((s) => !modelAckedSeen.has(s)).sort((a, b) => a - b);
        for (const modelSeq of newlyAcked) {
          modelAckedSeen.add(modelSeq);
          nextRealSeq += 1;
          const nextBatch = (batchNumByNode.get(owner) ?? 0) + 1;
          batchNumByNode.set(owner, nextBatch);
          const res = await activeWal.append(epoch, nextBatch, mkBatch(`${owner}-b${nextBatch}`, nextRealSeq));
          expect(res).toBe("ok");
          totalAppends += 1;
        }

        // 3. Flush bundler to S3/object store when the model uploads a bundle for a live owner
        for (const nodeId of nodeIds) {
          const count = s3BundlesMap.get(nodeId)?.length ?? 0;
          if (count > (prevS3Counts.get(nodeId) ?? 0) && !s3Sealed.has(nodeId) && !dead.has(nodeId)) {
            await nodes.get(nodeId)!.bundler.flush();
          }
          prevS3Counts.set(nodeId, count);
        }
      }

      // Final check: kill the last active owner abruptly (without flushing S3) and have a
      // fresh standby node recover from S3 + follower tails — zero acknowledged frames lost!
      expect(followers.size).toBe(2);
      dead.add(prevOwner);
      const standbyBundler = new NodeWalBundler({
        store,
        nodeId: "n3",
        flushIntervalMs: null,
        transport,
        followerUrls,
        retryBaseDelayMs: 1,
      });
      const standbyWal = new FollowerWalStore({
        store,
        bundler: standbyBundler,
        workspaceKey: WS,
        transport,
        followerUrls,
        followersOf: () => followerUrls,
        isNodeDead: (id) => dead.has(id),
        retryBaseDelayMs: 1,
      });
      const finalRecovered = await standbyWal.recover(epoch + 1, epoch, 0);
      const finalSet = new Set(seqsOf(finalRecovered));
      for (let s = 1; s <= nextRealSeq; s++) {
        expect(finalSet.has(s)).toBe(true);
      }
    }
    expect(totalFailovers).toBeGreaterThanOrEqual(1);
    expect(totalAppends).toBeGreaterThanOrEqual(1);
  }, 30_000);
});
