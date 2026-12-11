/**
 * Leveled row compaction and search index compaction of the workspaces a
 * cluster replica owns, in a worker thread, so the WASM merges never block
 * the event loop that serves requests and commits.
 *
 * The worker runs one `WorkspaceCompactor` per workspace against its own
 * `FileSystemObjectStore` on the same directory. Compaction steps are fenced
 * by `manifest.compactorEpoch` and swap `manifest.json` with a conditional
 * write, which the filesystem store makes atomic across threads and
 * processes; the owner's consolidations rebase onto them, and the owner
 * reads the new manifest after each job (`refreshManifest`).
 *
 * This file is both the client (`CompactionWorker`, main thread) and the
 * worker's entry point.
 */

import { Worker, isMainThread, parentPort, workerData } from "node:worker_threads";
import type { DeclarativeMigration, SchemaDescriptor } from "@syncbase/client";
import type { IndexCompactionStepOptions, LeveledCompactionOptions } from "@syncbase/runtime";

/** What the worker needs to build the compactors; structured-cloneable. */
export interface CompactionWorkerConfig {
  /** `FileSystemObjectStore.rootDir` of the store the workspaces live in. */
  rootDir: string;
  schema: SchemaDescriptor;
  schemaVersion: number;
  migrations?: DeclarativeMigration[];
  compaction: LeveledCompactionOptions;
  indexCompaction?: IndexCompactionStepOptions;
  checkpointLifetimeMs?: number;
}

/** What one job compacted. */
export interface CompactionJobResult {
  /** Row compaction steps that swapped a new manifest in. */
  rowSteps: number;
  /** Index compaction steps that swapped a new manifest in. */
  indexSteps: number;
  /** Segments and index files written by those steps. */
  outputs: number;
  bytes: number;
  /** The workspace's compactor was fenced by another one; the next job claims it back. */
  fenced: boolean;
}

type Request =
  | { type: "compact"; id: number; prefix: string }
  | { type: "forget"; prefix: string };

type Reply =
  | { type: "done"; id: number; result: CompactionJobResult }
  | { type: "error"; id: number; message: string };

const WORKER_MARK = "syncbaseCompactionWorker";

/**
 * Main-thread side: starts the worker on the first job, runs jobs one at a
 * time per workspace (the caller's job), and restarts the worker if it dies.
 */
export class CompactionWorker {
  private readonly _config: CompactionWorkerConfig;
  private _worker: Worker | null = null;
  private _nextId = 1;
  private readonly _pending = new Map<number, { resolve: (r: CompactionJobResult) => void; reject: (e: Error) => void }>();
  private _terminated = false;
  stats = { jobs: 0, started: 0 };

  constructor(config: CompactionWorkerConfig) {
    this._config = config;
  }

  /** Whether a worker thread is running right now. */
  get running(): boolean {
    return this._worker !== null;
  }

  /** Run every compaction step due in the workspace stored under `prefix`. */
  compact(prefix: string): Promise<CompactionJobResult> {
    if (this._terminated) return Promise.reject(new Error("compaction worker terminated"));
    const worker = this.worker();
    const id = this._nextId++;
    this.stats.jobs++;
    return new Promise<CompactionJobResult>((resolve, reject) => {
      this._pending.set(id, { resolve, reject });
      worker.ref();
      worker.postMessage({ type: "compact", id, prefix } satisfies Request);
    });
  }

  /** Drop the worker's compactor of a workspace this replica no longer owns. */
  forget(prefix: string): void {
    this._worker?.postMessage({ type: "forget", prefix } satisfies Request);
  }

  /** Stop the worker. A job in flight rejects; what it uploaded without a swap is left for `sweepOrphans`. */
  async terminate(): Promise<void> {
    this._terminated = true;
    const worker = this._worker;
    this._worker = null;
    this.failAll(new Error("compaction worker terminated"));
    if (worker) await worker.terminate();
  }

  private worker(): Worker {
    if (this._worker) return this._worker;
    const worker = new Worker(new URL(import.meta.url), { workerData: { [WORKER_MARK]: this._config } });
    this.stats.started++;
    worker.on("message", (reply: Reply) => {
      const job = this._pending.get(reply.id);
      if (!job) return;
      this._pending.delete(reply.id);
      if (reply.type === "done") job.resolve(reply.result);
      else job.reject(new Error(reply.message));
      // An idle worker does not keep the process alive.
      if (this._pending.size === 0) worker.unref();
    });
    const died = (err: unknown) => {
      if (this._worker !== worker) return;
      this._worker = null;
      this.failAll(err instanceof Error ? err : new Error(`compaction worker exited: ${String(err)}`));
    };
    worker.on("error", died);
    worker.on("exit", (code) => died(new Error(`compaction worker exited with code ${code}`)));
    worker.unref();
    this._worker = worker;
    return worker;
  }

  private failAll(err: Error): void {
    const jobs = Array.from(this._pending.values());
    this._pending.clear();
    for (const job of jobs) job.reject(err);
  }
}

// -----------------------------------------------------------------------------
// Worker side
// -----------------------------------------------------------------------------

async function runWorker(config: CompactionWorkerConfig): Promise<void> {
  const port = parentPort!;
  const [runtime, { loadSyncbaseWasm }, { FileSystemObjectStore }] = await Promise.all([
    import("@syncbase/runtime"),
    import("@syncbase/wasm"),
    import("./index.ts"),
  ]);
  const store = new FileSystemObjectStore(config.rootDir);
  const codec = runtime.createWasmSegmentCodec(await loadSyncbaseWasm(), { blockSize: 4096 });
  const levelsCache = new runtime.MemoryLevelsManifestCache();
  const indexLevelsCache = new runtime.IndexLevelsCache();
  const compactors = new Map<string, InstanceType<typeof runtime.WorkspaceCompactor>>();

  const compactorFor = (prefix: string) => {
    let compactor = compactors.get(prefix);
    if (!compactor || compactor.fenced) {
      compactor = new runtime.WorkspaceCompactor({
        store,
        prefix,
        schema: config.schema,
        codec,
        schemaVersion: config.schemaVersion,
        ...(config.migrations ? { migrations: config.migrations } : {}),
        compaction: config.compaction,
        ...(config.indexCompaction ? { indexCompaction: config.indexCompaction } : {}),
        ...(config.checkpointLifetimeMs !== undefined ? { checkpointLifetimeMs: config.checkpointLifetimeMs } : {}),
        levelsCache,
        indexLevelsCache,
      });
      compactors.set(prefix, compactor);
    }
    return compactor;
  };

  // Jobs run one at a time: each step's memory bound is the worker's bound.
  let queue: Promise<void> = Promise.resolve();
  port.on("message", (req: Request) => {
    if (req.type === "forget") {
      compactors.delete(req.prefix);
      return;
    }
    queue = queue.then(async () => {
      const result: CompactionJobResult = { rowSteps: 0, indexSteps: 0, outputs: 0, bytes: 0, fenced: false };
      try {
        const done = await compactorFor(req.prefix).compact();
        for (const r of done.rows) {
          if (r.status !== "compacted") continue;
          result.rowSteps++;
          result.outputs += r.outputs.length;
          result.bytes += r.outputs.reduce((n, s) => n + s.byteSize, 0);
        }
        for (const r of done.index) {
          if (r.status !== "compacted") continue;
          result.indexSteps++;
          result.outputs += r.outputs.length;
          result.bytes += r.bytesWritten;
        }
        port.postMessage({ type: "done", id: req.id, result } satisfies Reply);
      } catch (err) {
        if (err instanceof runtime.CompactorFencedError) {
          compactors.delete(req.prefix);
          port.postMessage({ type: "done", id: req.id, result: { ...result, fenced: true } } satisfies Reply);
        } else {
          port.postMessage({
            type: "error",
            id: req.id,
            message: err instanceof Error ? err.message : String(err),
          } satisfies Reply);
        }
      }
    });
  });
}

if (!isMainThread && (workerData as Record<string, unknown> | null)?.[WORKER_MARK]) {
  void runWorker((workerData as Record<string, CompactionWorkerConfig>)[WORKER_MARK]!);
}
