/**
 * `syncbase gc`: a sweep of an object directory from outside any server,
 * through `runGcCommand` and through the CLI process.
 */

import { afterEach, describe, expect, test } from "bun:test";
import { mkdtempSync, rmSync, utimesSync } from "node:fs";
import os from "node:os";
import path from "node:path";
import {
  ObjectEpochWalStore,
  ObjectManifestStore,
  emptyManifestIndex,
  epochWalKey,
  nodeLeaseKey,
  workspaceStoragePrefix,
} from "@syncbase/runtime";
import { FileSystemObjectStore } from "@syncbase/node";
import { mkBatch } from "../../runtime/test/wal-test-helpers.ts";
import { runCli } from "../src/index.ts";
import { type GcCommandReport, runGcCommand } from "../src/gc.ts";

const HOUR = 3_600_000;
const DAY = 24 * HOUR;

const cleanups: Array<() => void> = [];
afterEach(() => {
  for (const fn of cleanups.splice(0).reverse()) fn();
});

async function run(argv: string[], env: Record<string, string> = {}) {
  const out: string[] = [];
  const errors: string[] = [];
  const code = await runGcCommand(argv, { env, log: (l) => out.push(l), logError: (l) => errors.push(l) });
  return {
    code,
    report: out.length > 0 ? (JSON.parse(out.join("\n")) as GcCommandReport) : null,
    errors: errors.join("\n"),
  };
}

/**
 * An object directory as a cluster with `--wal-mode epoch` leaves it: two
 * workspaces with debris, `acme` at manifest epoch 2 with epoch 1 sealed and
 * consolidated, and the lease of a node that is gone.
 */
async function bucket() {
  const dir = mkdtempSync(path.join(os.tmpdir(), "syncbase-gc-"));
  cleanups.push(() => rmSync(dir, { recursive: true, force: true }));
  const store = new FileSystemObjectStore(dir);
  const acme = workspaceStoragePrefix("acme");
  const other = workspaceStoragePrefix("other");
  for (const [prefix, epoch] of [[acme, 2], [other, 1]] as const) {
    await new ObjectManifestStore(store, prefix).swap(null, {
      formatVersion: 3,
      index: emptyManifestIndex(),
      epoch,
      compactorEpoch: 0,
      flushedSeq: 0,
      l0: [],
      levels: null,
      tombstoneWatermark: 0,
      schemaVersion: 1,
    });
  }
  const keys = {
    segment: `${acme}/segments/seg-crashed.sbseg`,
    indexFile: `${acme}/index/idx-crashed.sbidx`,
    indexLevels: `${acme}/manifests/idx-crashed.json`,
    otherSegment: `${other}/segments/seg-crashed.sbseg`,
    walData: epochWalKey(acme, 1, 1),
    walSeal: epochWalKey(acme, 1, 2),
    lease: nodeLeaseKey("gone"),
  };
  for (const key of [keys.segment, keys.indexFile, keys.indexLevels, keys.otherSegment]) await store.put(key, "debris");
  await new ObjectEpochWalStore(store, acme, { now: () => Date.now() - 2 * DAY }).append(1, 1, mkBatch("a-1", 1));
  await new ObjectEpochWalStore(store, acme).recover(2, 1, 0); // seals epoch 1
  await store.put(keys.lease, JSON.stringify({ nodeId: "gone", ownerUrl: "http://gone", expiresAt: Date.now() - 2 * DAY }));
  /** Make an object look as if it was written `ms` ago. */
  const age = (key: string, ms: number) => {
    const at = new Date(Date.now() - ms);
    utimesSync(path.join(dir, key), at, at);
  };
  const exists = async (key: string) => (await store.get(key)) !== null;
  return { dir, store, keys, age, exists, flags: ["--object-dir", dir, "--wal-mode", "epoch"] };
}

describe("syncbase gc", () => {
  test("without --apply it reports what is older than a day and deletes nothing", async () => {
    const b = await bucket();
    const { keys } = b;
    for (const key of [keys.segment, keys.indexFile, keys.indexLevels, keys.walSeal]) b.age(key, 2 * DAY);
    // `otherSegment` was written just now: a server may be about to name it in its manifest.
    const before = (await b.store.list({ prefix: "" })).objects.map((o) => o.key);

    const { code, report, errors } = await run(b.flags);
    expect(code).toBe(0);
    expect(errors).toBe("");
    expect(report).toMatchObject({
      mode: "dry-run",
      store: b.dir,
      walMode: "epoch",
      minAgeMs: DAY,
      walSeals: { minAgeMs: 7 * DAY, dryRun: true },
      prunedDeadNodes: [],
      errors: [],
    });
    expect(report!.resources).toEqual({
      segments: { deleted: [], wouldDelete: [keys.segment] },
      manifests: { deleted: [], wouldDelete: [] },
      index: { deleted: [], wouldDelete: [keys.indexFile, keys.indexLevels] },
      wal: { deleted: [], wouldDelete: [keys.walData] },
      // Two days old: not yet a candidate.
      walSeals: { deleted: [], wouldDelete: [] },
      deadNodeBundles: { deleted: [], wouldDelete: [] },
      expiredLeases: { deleted: [], wouldDelete: [keys.lease] },
    });
    expect((await b.store.list({ prefix: "" })).objects.map((o) => o.key)).toEqual(before);
  });

  test("--apply deletes; old WAL seals are still only reported until --delete-wal-seals", async () => {
    const b = await bucket();
    const { keys } = b;
    for (const key of [keys.segment, keys.indexFile, keys.indexLevels, keys.otherSegment]) b.age(key, 2 * DAY);
    b.age(keys.walSeal, 8 * DAY);

    // One workspace, two resources.
    const narrow = await run([...b.flags, "--apply", "--only", "segments,wal", "--workspace", "other"]);
    expect(narrow.report!.mode).toBe("applied");
    expect(narrow.report!.resources.segments).toEqual({ deleted: [keys.otherSegment], wouldDelete: [] });
    expect(await b.exists(keys.segment)).toBe(true);
    expect(await b.exists(keys.walData)).toBe(true);

    const applied = await run([...b.flags, "--apply"]);
    expect(applied.code).toBe(0);
    expect(applied.report!.resources).toEqual({
      segments: { deleted: [keys.segment], wouldDelete: [] },
      manifests: { deleted: [], wouldDelete: [] },
      index: { deleted: [keys.indexFile, keys.indexLevels], wouldDelete: [] },
      wal: { deleted: [keys.walData], wouldDelete: [] },
      walSeals: { deleted: [], wouldDelete: [keys.walSeal] },
      deadNodeBundles: { deleted: [], wouldDelete: [] },
      expiredLeases: { deleted: [keys.lease], wouldDelete: [] },
    });
    expect(await b.exists(keys.walSeal)).toBe(true);
    expect(await b.exists(keys.segment)).toBe(false);

    // A longer margin keeps the seal, the flag deletes it.
    const cautious = await run([...b.flags, "--apply", "--delete-wal-seals", "--wal-seal-min-age-ms", String(30 * DAY)]);
    expect(cautious.report!.walSeals).toEqual({ minAgeMs: 30 * DAY, dryRun: false });
    expect(cautious.report!.resources.walSeals).toEqual({ deleted: [], wouldDelete: [] });
    const sealed = await run([...b.flags, "--apply", "--delete-wal-seals"]);
    expect(sealed.report!.resources.walSeals).toEqual({ deleted: [keys.walSeal], wouldDelete: [] });
    expect(await b.exists(keys.walSeal)).toBe(false);
    // What is left: the two manifests.
    expect((await b.store.list({ prefix: "" })).objects.map((o) => o.key)).toEqual([
      "workspaces/acme/manifest.json",
      "workspaces/other/manifest.json",
    ]);
  });

  test("the WAL mode comes from the flag or SYNCBASE_WAL_MODE, and decides what under wal/ and nodes/ is judged", async () => {
    const b = await bucket();
    b.age(b.keys.segment, 2 * DAY);
    // The default, follower: no epoch WAL is read, and the lease belongs to a bundle log sweep.
    const follower = await run(["--object-dir", b.dir]);
    expect(follower.report!.walMode).toBe("follower");
    expect(follower.report!.resources.wal.wouldDelete).toEqual([]);
    expect(follower.report!.resources.expiredLeases.wouldDelete).toEqual([]);
    expect(follower.report!.resources.deadNodeBundles.wouldDelete).toEqual([b.keys.lease]);
    const fromEnv = await run(["--object-dir", b.dir], { SYNCBASE_WAL_MODE: "epoch" });
    expect(fromEnv.report!.walMode).toBe("epoch");
    expect(fromEnv.report!.resources.wal.wouldDelete).toEqual([b.keys.walData]);
  });

  test("bad flags print the usage and exit 1 before anything is listed", async () => {
    const b = await bucket();
    const usage = async (argv: string[]) => {
      const res = await run(argv);
      expect(res.code).toBe(1);
      expect(res.report).toBeNull();
      expect(res.errors).toContain("Usage: syncbase gc");
      return res.errors;
    };
    expect(await usage([])).toContain("no object store");
    expect(await usage([...b.flags, "--delete-wal-seals"])).toContain("--delete-wal-seals needs --apply");
    expect(await usage([...b.flags, "--only", "segments,seals"])).toContain('unknown resource "seals"');
    expect(await usage([...b.flags, "--min-age-ms", "soon"])).toContain("--min-age-ms must be a whole number");
    expect(await usage(["--object-dir", b.dir, "--wal-mode", "sqlite"])).toContain("--wal-mode must be follower or epoch");
    expect(await usage([...b.flags, "--apply", "yes"])).toContain("--apply takes no value");
    expect(await usage([...b.flags, "--force"])).toContain("unknown flag --force");
  });

  test("the CLI entry prints the report on stdout and exits 0", async () => {
    const b = await bucket();
    b.age(b.keys.segment, 2 * DAY);
    const capture = async (argv: string[]) => {
      const out: string[] = [];
      const origLog = console.log;
      const prevWal = process.env.SYNCBASE_WAL_MODE;
      const prevBucket = process.env.S3_BUCKET;
      process.env.SYNCBASE_WAL_MODE = "";
      process.env.S3_BUCKET = "";
      console.log = (...a: unknown[]) => out.push(a.map(String).join(" "));
      try {
        const code = await runCli(argv);
        return { code, stdout: out.join("\n") };
      } finally {
        console.log = origLog;
        if (prevWal === undefined) delete process.env.SYNCBASE_WAL_MODE;
        else process.env.SYNCBASE_WAL_MODE = prevWal;
        if (prevBucket === undefined) delete process.env.S3_BUCKET;
        else process.env.S3_BUCKET = prevBucket;
      }
    };

    const res = await capture(["gc", ...b.flags, "--only", "segments"]);
    expect(res.code).toBe(0);
    const report = JSON.parse(res.stdout) as GcCommandReport;
    expect(report.mode).toBe("dry-run");
    expect(report.resources.segments.wouldDelete).toEqual([b.keys.segment]);
    expect(await b.exists(b.keys.segment)).toBe(true);

    const help = await capture(["gc", "--help"]);
    expect(help.code).toBe(0);
    expect(help.stdout).toContain("--delete-wal-seals");
  }, 20_000);
});
