import { describe, expect, test } from "bun:test";
import { ObjectEpochWalStore, PipelinedEpochWalWriter } from "../src/epoch-wal.ts";
import type { WalBatch } from "../src/host-adapters.ts";
import { FaultInjectingObjectStore, MemoryObjectStore } from "../src/object-store.ts";
import { mkBatch, prng, tick } from "./wal-test-helpers.ts";

const WS = "workspaces/ws1";

/**
 * Several owners fight over one workspace with no coordination beyond what
 * the RFC prescribes: an epoch from a CAS, the epoch WAL, and a manifest
 * swapped with a version check. Takeovers start while the previous owner is
 * still writing (a false-positive failure detector), owners pipeline their
 * uploads, consolidate and trim at random, and the store injects delays,
 * timeouts, dropped responses and throttling.
 *
 * Invariants: no sequence number is acknowledged twice (no split brain), the
 * consolidated log is contiguous, and every acknowledged event is in the
 * final log (no lost ack).
 */
async function simulate(seed: number) {
  const rnd = prng(seed);
  const int = (n: number) => Math.floor(rnd() * n);
  const shared = new MemoryObjectStore();

  // Stand-ins for own.json (epoch CAS) and manifest.json (If-Match swap) plus packs.
  let ownEpoch = 0;
  const manifest = { version: 0, epoch: 0, flushedSeq: 0 };
  const consolidated: Array<{ seq: number; payload: string }> = [];
  const acked = new Map<number, string>();
  const problems: string[] = [];

  const payloadOf = (b: WalBatch) => b.events.map((e) => ({ seq: e.seq, payload: e.clientEventId! }));

  async function owner(id: number, batches: number, crashAfter: number) {
    const fi = new FaultInjectingObjectStore(shared, {
      delayMs: () => (rnd() < 0.5 ? 0 : int(3)),
      sleep: (ms) => (ms <= 0 ? Promise.resolve() : new Promise<void>((r) => setTimeout(r, ms))),
    });
    const kinds = ["timeout", "dropped-after-write", "throttle-429", "conflict-409"] as const;
    for (let i = 0; i < 6; i++) fi.inject({ op: "put", kind: kinds[int(kinds.length)]!, skip: int(40) });
    for (let i = 0; i < 3; i++) fi.inject({ op: "get", kind: "timeout", skip: int(30) });
    fi.inject({ op: "list", kind: "throttle-429", skip: int(6) });

    const epoch = ++ownEpoch; // the own.json CAS: exactly one owner per epoch
    const wal = new ObjectEpochWalStore(fi, WS, { retryBaseDelayMs: 1, retryAttempts: 12 });
    const seen = { ...manifest };
    const recovered = await wal.recover(epoch, seen.epoch, seen.flushedSeq);

    // Step 3: fence the manifest, consolidating what was recovered in the same swap.
    if (manifest.epoch > epoch) return;
    const fresh = recovered.flatMap(payloadOf).filter((e) => e.seq > manifest.flushedSeq);
    if (fresh.length > 0 && fresh[0]!.seq !== manifest.flushedSeq + 1) {
      problems.push(`owner ${id}: recovered ${fresh[0]!.seq} but the manifest is at ${manifest.flushedSeq}`);
    }
    consolidated.push(...fresh);
    manifest.flushedSeq = Math.max(manifest.flushedSeq, fresh.at(-1)?.seq ?? 0);
    manifest.epoch = epoch;
    manifest.version++;
    let head = manifest.flushedSeq;
    let durable = head;
    const hot: Array<{ seq: number; payload: string }> = [];

    const writer = new PipelinedEpochWalWriter(wal, epoch, { maxInFlight: 1 + int(4) });
    const outputs: Promise<unknown>[] = [];
    for (let n = 0; n < batches && !writer.stopped; n++) {
      if (n === crashAfter) break; // crash: in-flight uploads still land, nothing more is acknowledged
      const first = head + 1;
      const last = head + 1 + int(3);
      head = last;
      const batch = mkBatch(`o${id}-${first}`, first, last, `o${id}`);
      outputs.push(
        writer
          .submit(batch, (b) => {
            for (const e of payloadOf(b)) {
              if (acked.has(e.seq)) problems.push(`seq ${e.seq} acknowledged twice: ${acked.get(e.seq)} and ${e.payload}`);
              acked.set(e.seq, e.payload);
              hot.push(e);
            }
            durable = b.lastSeq;
          })
          .catch(() => {}),
      );
      if (rnd() < 0.6) await tick(int(3));
      // Consolidate what is durable so far, then trim.
      if (rnd() < 0.2 && durable > manifest.flushedSeq) {
        if (manifest.epoch !== epoch) break; // the manifest swap fails If-Match: step down
        const upTo = durable;
        consolidated.push(...hot.filter((e) => e.seq > manifest.flushedSeq && e.seq <= upTo));
        manifest.flushedSeq = upTo;
        manifest.version++;
        await wal.trim(upTo).catch(() => {}); // a failed trim only leaves files behind
      }
    }
    await Promise.all(outputs);
  }

  // Each owner starts while earlier ones may still be running.
  const running: Promise<void>[] = [];
  const owners = 4 + int(4);
  for (let id = 1; id <= owners; id++) {
    running.push(owner(id, 6 + int(20), rnd() < 0.4 ? int(12) : -1));
    await tick(int(12));
  }
  await Promise.all(running);

  // A last, undisturbed owner recovers what is left.
  const finalEpoch = ++ownEpoch;
  const tail = await new ObjectEpochWalStore(shared, WS).recover(finalEpoch, manifest.epoch, manifest.flushedSeq);
  const log = consolidated.concat(tail.flatMap(payloadOf).filter((e) => e.seq > manifest.flushedSeq));

  for (let i = 0; i < log.length; i++) {
    if (log[i]!.seq !== i + 1) {
      problems.push(`log position ${i} holds seq ${log[i]!.seq}`);
      break;
    }
  }
  for (const [seq, payload] of acked) {
    if (log[seq - 1]?.payload !== payload) problems.push(`lost ack: seq ${seq} ${payload}, log has ${log[seq - 1]?.payload}`);
  }
  return { problems, acked: acked.size, logLength: log.length, owners };
}

describe("randomized multi-node fault simulation (ObjectEpochWalStore)", () => {
  test(
    "zero lost acknowledgements and zero split-brain across racing owners",
    async () => {
      let totalAcked = 0;
      const seeds = Number(process.env.SB_SIM_SEEDS ?? 40);
      for (let seed = 1; seed <= seeds; seed++) {
        const res = await simulate(seed);
        expect({ seed, problems: res.problems }).toEqual({ seed, problems: [] });
        totalAcked += res.acked;
      }
      // The runs must actually commit work, or the invariants prove nothing.
      expect(totalAcked).toBeGreaterThan(400);
    },
    120_000,
  );
});
