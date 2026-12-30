/**
 * `WorkspaceCompactor`: row compaction (`compactLeveled`) and search index
 * compaction and reindex (`compactIndex`) of one workspace partition, fenced
 * by `manifest.compactorEpoch` instead of the writer's `manifest.epoch`
 * (after SlateDB RFC 0013). It needs the object store and the schema only,
 * so it runs wherever the host wants: inside the `WorkspaceSequencer`
 * (`autoCompaction`), or in another process, worker or Durable Object while
 * the sequencer runs without `autoCompaction`.
 *
 * - Claim: the first run CAS-swaps `manifest.json` to
 *   `compactorEpoch + 1`. From then on every compactor that claimed earlier
 *   is fenced: its steps throw `CompactorFencedError` before they start, or
 *   at their swap, after deleting what they uploaded.
 * - The writer is not involved: consolidations and owner takeovers carry
 *   `compactorEpoch` over, and a step's swap is rebased onto whatever they
 *   added (`flushedSeq`, `l0`, index runs, statistics, document ids), also
 *   when `manifest.epoch` changed under it.
 * - Crashes: a compactor that dies before its swap leaves objects no
 *   manifest names. The next compactor claims a higher epoch and starts from
 *   the manifest; `sweepOrphans` removes the debris.
 * - What a step replaced is not deleted by it: its swap adds a checkpoint
 *   that keeps those objects for `checkpointLifetimeMs` (`checkpoints.ts`),
 *   so readers of the manifest before it finish. Every step first removes
 *   the checkpoints that expired, and so does `sweepOrphans`.
 *
 * Steps run one at a time, so the memory bound of a single step
 * (`leveled-compaction.ts`, `index-compaction.ts`) is the bound of the compactor.
 *
 * Give it the schema, schema version and migrations the owners run: it
 * migrates rows and rebuilds the index for its own, and refuses to run when
 * the workspace is at a later schema version.
 */

import type { DeclarativeMigration, MigrationRegistry, SchemaDescriptor, SchemaMigration } from "@syncbase/client";
import type { SegmentCodec } from "./bindings.ts";
import type { CrdtMergeFn } from "./crdt-row-compaction.ts";
import {
  type IndexCompactionCheckpoint,
  type IndexCompactionResult,
  type IndexCompactionStepOptions,
  compactIndexOnce,
  compactIndexUntilDone,
  indexCompactionOptionsJson,
  indexNeedsReindex,
} from "./index-compaction.ts";
import {
  type LeveledCompactionOptions,
  type LeveledCompactionResult,
  type OrphanSweepOptions,
  type OrphanSweepResult,
  type RowCompactionCheckpoint,
  compactLeveled,
  compactLeveledOnce,
  isRowCompactionDue,
  sweepOrphans,
} from "./leveled-compaction.ts";
import {
  CompactorFencedError,
  type LevelsManifestCache,
  type ManifestV2,
  ObjectManifestStore,
  resolveAllSegments,
  toManifestV2,
} from "./manifest-v2.ts";
import type { ObjectStoreLike } from "./object-store.ts";
import type { CompactionSliceBudget, IndexLevelsCache } from "./search-index.ts";
import { isRangeReadableCodec } from "./wasm-codec.ts";

export interface WorkspaceCompactorOptions {
  store: ObjectStoreLike;
  /** Storage prefix of the workspace partition (`workspaceStoragePrefix`). */
  prefix: string;
  schema: SchemaDescriptor;
  /** Segment codec (default: the WASM codec). Index compaction needs the WASM one. */
  codec?: SegmentCodec;
  /** Schema version output segments are written at and the index is built for (default: the manifest's). */
  schemaVersion?: number;
  /** Forward migrations for segments older than `schemaVersion`. */
  migrations?: MigrationRegistry | readonly (SchemaMigration | DeclarativeMigration)[];
  /** Collapse CRDT update lists into checkpoints while merging rows. */
  crdtCompactors?: Record<string, CrdtMergeFn>;
  /** Row compaction options (levels, segment size, tombstone retention). */
  compaction?: LeveledCompactionOptions;
  /** Search index compaction options (`fanIn`, file size). */
  indexCompaction?: IndexCompactionStepOptions;
  /**
   * How long the segments, index files and levels objects a step replaced
   * stay in the store for readers of the manifest before it, pinned by a
   * checkpoint in `manifest.json` (default 15 minutes, see `checkpoints.ts`).
   * `0` deletes them right after the swap. `compaction.checkpointLifetimeMs`
   * and `indexCompaction.checkpointLifetimeMs` override it for their steps.
   */
  checkpointLifetimeMs?: number;
  levelsCache?: LevelsManifestCache;
  indexLevelsCache?: IndexLevelsCache;
  /**
   * Resume under an epoch this compactor claimed before instead of claiming a
   * new one, for a host that keeps the epoch across restarts and never runs
   * two instances at once (a Durable Object): two compactors under one epoch
   * do not fence each other. The compactor is fenced like any other once the
   * manifest names another epoch.
   */
  compactorEpoch?: number;
  /** Another compactor claimed the workspace: this one runs nothing more. Called once. */
  onFenced?: (error: CompactorFencedError) => void;
}

/** What one `WorkspaceCompactor.compact()` ran. */
export interface WorkspaceCompactionResult {
  rows: LeveledCompactionResult[];
  index: IndexCompactionResult[];
}

/** Serializable checkpoint for a paused row or index compaction slice. */
export type CompactionSliceCheckpoint = RowCompactionCheckpoint | IndexCompactionCheckpoint;

export interface CompactStepOptions {
  /** Compact `l0` even when it holds fewer than `l0FanIn` segments. */
  force?: boolean;
  /** Force a whole-index merge (use only for small workspaces or explicit requests). */
  forceIndex?: boolean;
  /** Bound one slice's I/O (e.g. inside a Durable Object alarm). */
  slice?: CompactionSliceBudget;
  /** Resume a paused slice returned by a prior `compactStep` call. */
  resume?: CompactionSliceCheckpoint;
  rowOptions?: LeveledCompactionOptions;
  indexOptions?: IndexCompactionStepOptions;
}

export interface CompactStepResult {
  status: "idle" | "in_progress" | "compacted" | "aborted";
  kind: "none" | "rows" | "index";
  /** Present when `status === "in_progress"`: persist and pass as `resume` next alarm. */
  checkpoint: CompactionSliceCheckpoint | null;
  /** True when another compaction step (rows or index) is due right now. */
  moreDue: boolean;
  rows?: LeveledCompactionResult;
  index?: IndexCompactionResult;
}

export class WorkspaceCompactor {
  private readonly _options: WorkspaceCompactorOptions;
  private readonly _manifestStore: ObjectManifestStore;
  private _epoch: number | null;
  private _fenced: CompactorFencedError | null = null;
  private _queue: Promise<unknown> = Promise.resolve();

  constructor(options: WorkspaceCompactorOptions) {
    this._options = options;
    this._manifestStore = new ObjectManifestStore(options.store, options.prefix);
    this._epoch = options.compactorEpoch ?? null;
  }

  /** The epoch this compactor claimed (`null` before its first claim). */
  get compactorEpoch(): number | null {
    return this._epoch;
  }

  /** Another compactor claimed the workspace; every method throws `CompactorFencedError`. */
  get fenced(): boolean {
    return this._fenced !== null;
  }

  /**
   * Claim the workspace: raise `manifest.compactorEpoch` by one, which fences
   * every compactor that claimed before. The other methods claim on their
   * first call; a later call returns the epoch already held. `null`: there
   * is no manifest yet, so nothing to claim or compact.
   */
  claim(): Promise<number | null> {
    return this.serialized(() => this.ensureClaimed());
  }

  /**
   * Run row compaction steps (and pending row migrations) until none is due.
   * `force` compacts `l0` even below `l0FanIn`.
   */
  compactLeveled(
    options?: LeveledCompactionOptions & { force?: boolean; maxRounds?: number },
  ): Promise<LeveledCompactionResult[]> {
    return this.serialized(async () => {
      const compactorEpoch = await this.ensureClaimed();
      return compactorEpoch === null ? [] : this.runRows(compactorEpoch, options);
    });
  }

  /**
   * Run search index steps until none is due, and a reindex when the schema's
   * index definitions or version changed (`compactIndexUntilDone`). `force`
   * merges every run into one.
   */
  compactIndex(options?: IndexCompactionStepOptions & { maxRounds?: number }): Promise<IndexCompactionResult[]> {
    return this.serialized(async () => {
      const compactorEpoch = await this.ensureClaimed();
      return compactorEpoch === null ? [] : this.runIndex(compactorEpoch, options);
    });
  }

  /**
   * Run at most one bounded compaction slice (resuming `options.resume` if
   * given, otherwise one due row step, otherwise one due index step). Designed
   * for memory- and subrequest-bounded hosts such as Cloudflare Durable Object
   * alarms: persist `checkpoint` whenever `status === "in_progress"` and
   * re-arm while `status === "in_progress" || moreDue`.
   */
  compactStep(options?: CompactStepOptions): Promise<CompactStepResult> {
    return this.serialized(async () => {
      if (options?.resume && this._epoch === null) {
        // Adopt the checkpoint's claimed epoch across host restarts/evictions
        // without bumping `compactorEpoch` and fencing our own in-flight work.
        this._epoch = options.resume.compactorEpoch;
      }
      const compactorEpoch = await this.ensureClaimed();
      if (compactorEpoch === null) {
        return { status: "idle", kind: "none", checkpoint: null, moreDue: false };
      }
      const o = this._options;
      const rowOpts: LeveledCompactionOptions = { ...this.checkpointLifetime(), ...o.compaction, ...options?.rowOptions };
      const idxOpts: IndexCompactionStepOptions = {
        ...this.checkpointLifetime(),
        ...o.indexCompaction,
        ...options?.indexOptions,
        ...(options?.forceIndex !== undefined ? { force: options.forceIndex } : {}),
      };

      const checkMoreDue = async (manifest: ManifestV2): Promise<boolean> => {
        const resolved = await resolveAllSegments(
          o.store,
          o.prefix,
          manifest,
          o.levelsCache ? { cache: o.levelsCache } : {},
        );
        if (isRowCompactionDue(resolved.l0, resolved.byLevel, rowOpts)) return true;
        const wasm = o.codec && isRangeReadableCodec(o.codec) ? o.codec.searchIndex : undefined;
        if (wasm) {
          if (wasm.indexJobDue(JSON.stringify(manifest.index), indexCompactionOptionsJson({ ...idxOpts, force: false }))) {
            return true;
          }
          const targetVersion = Math.max(1, o.schemaVersion ?? manifest.schemaVersion ?? 1);
          const fingerprints = JSON.parse(wasm.indexSchemaFingerprints(JSON.stringify(o.schema), targetVersion)) as Record<string, string>;
          if (indexNeedsReindex(manifest.index, fingerprints, resolved.all)) return true;
        }
        return false;
      };

      if (!options?.resume || options.resume.kind === "rows") {
        const rowRes = await compactLeveledOnce({
          store: o.store,
          prefix: o.prefix,
          schema: o.schema,
          codec: o.codec,
          options: rowOpts,
          force: options?.force === true,
          schemaVersion: o.schemaVersion,
          migrations: o.migrations,
          crdtCompactors: o.crdtCompactors,
          levelsCache: o.levelsCache,
          compactorEpoch,
          slice: options?.slice,
          resume: options?.resume?.kind === "rows" ? options.resume : undefined,
        });
        if (rowRes) {
          if (rowRes.status === "in_progress") {
            return {
              status: "in_progress",
              kind: "rows",
              checkpoint: rowRes.checkpoint ?? null,
              moreDue: true,
              rows: rowRes,
            };
          }
          return {
            status: rowRes.status,
            kind: "rows",
            checkpoint: null,
            moreDue: rowRes.status === "compacted" ? await checkMoreDue(rowRes.manifest) : false,
            rows: rowRes,
          };
        }
        if (options?.resume) {
          return { status: "idle", kind: "none", checkpoint: null, moreDue: false };
        }
      }

      const idxRes = await compactIndexOnce({
        store: o.store,
        prefix: o.prefix,
        schema: o.schema,
        codec: o.codec,
        options: idxOpts,
        schemaVersion: o.schemaVersion,
        migrations: o.migrations,
        levelsCache: o.levelsCache,
        indexLevelsCache: o.indexLevelsCache,
        compactorEpoch,
        slice: options?.slice,
        resume: options?.resume?.kind === "index" ? options.resume : undefined,
      });
      if (!idxRes) {
        return { status: "idle", kind: "none", checkpoint: null, moreDue: false };
      }
      if (idxRes.status === "in_progress") {
        return {
          status: "in_progress",
          kind: "index",
          checkpoint: idxRes.checkpoint ?? null,
          moreDue: true,
          index: idxRes,
        };
      }
      return {
        status: idxRes.status,
        kind: "index",
        checkpoint: null,
        moreDue: idxRes.status === "compacted" ? await checkMoreDue(idxRes.manifest) : false,
        index: idxRes,
      };
    });
  }

  /**
   * Row compaction, then index compaction: everything that is due. `force`
   * applies to both. This is the call to repeat (on a timer, a Durable Object
   * alarm, or after the writer consolidated); with nothing due it reads
   * `manifest.json` and writes nothing.
   */
  compact(options?: { force?: boolean }): Promise<WorkspaceCompactionResult> {
    return this.serialized(async () => {
      const compactorEpoch = await this.ensureClaimed();
      if (compactorEpoch === null) return { rows: [], index: [] };
      const force = options?.force === true;
      const rows = await this.runRows(compactorEpoch, { force });
      const index = await this.runIndex(compactorEpoch, { force });
      return { rows, index };
    });
  }

  /**
   * `sweepOrphans` as this compactor: removes the expired checkpoints with
   * what they kept, and also what its own crashed or failed steps left
   * behind, since none of its steps is in flight while the sweep runs.
   * Without a claim it sweeps like anyone else; once another compactor
   * claimed the workspace it removes no checkpoint. `ownerEpoch`, `kinds`
   * and `dryRun`: see `sweepOrphans` (`ownerEpoch` is for a compactor that
   * runs inside an owner).
   */
  sweepOrphans(options?: Omit<OrphanSweepOptions, "compactorEpoch" | "levelsCache">): Promise<OrphanSweepResult> {
    return this.serialized(() =>
      sweepOrphans(this._options.store, this._options.prefix, {
        ...options,
        ...(this._options.levelsCache ? { levelsCache: this._options.levelsCache } : {}),
        ...(this._epoch !== null ? { compactorEpoch: this._epoch } : {}),
      }),
    );
  }

  private runRows(
    compactorEpoch: number,
    options?: LeveledCompactionOptions & { force?: boolean; maxRounds?: number },
  ): Promise<LeveledCompactionResult[]> {
    const { force, maxRounds, ...rest } = options ?? {};
    const o = this._options;
    return compactLeveled({
      store: o.store,
      prefix: o.prefix,
      schema: o.schema,
      codec: o.codec,
      options: { ...this.checkpointLifetime(), ...o.compaction, ...rest },
      force,
      schemaVersion: o.schemaVersion,
      migrations: o.migrations,
      crdtCompactors: o.crdtCompactors,
      levelsCache: o.levelsCache,
      compactorEpoch,
      ...(maxRounds !== undefined ? { maxRounds } : {}),
    });
  }

  private runIndex(
    compactorEpoch: number,
    options?: IndexCompactionStepOptions & { maxRounds?: number },
  ): Promise<IndexCompactionResult[]> {
    const { maxRounds, ...rest } = options ?? {};
    const o = this._options;
    return compactIndexUntilDone({
      store: o.store,
      prefix: o.prefix,
      schema: o.schema,
      codec: o.codec,
      options: { ...this.checkpointLifetime(), ...o.indexCompaction, ...rest },
      schemaVersion: o.schemaVersion,
      migrations: o.migrations,
      levelsCache: o.levelsCache,
      indexLevelsCache: o.indexLevelsCache,
      compactorEpoch,
      ...(maxRounds !== undefined ? { maxRounds } : {}),
    });
  }

  private checkpointLifetime(): { checkpointLifetimeMs?: number } {
    const lifetime = this._options.checkpointLifetimeMs;
    return lifetime !== undefined ? { checkpointLifetimeMs: lifetime } : {};
  }

  /** The claimed epoch, claiming first when there is none yet. `null`: no manifest. */
  private async ensureClaimed(): Promise<number | null> {
    if (this._epoch !== null) return this._epoch;
    for (let attempt = 0; attempt < 16; attempt++) {
      const loaded = await this._manifestStore.load();
      if (!loaded) return null;
      const compactorEpoch = loaded.manifest.compactorEpoch + 1;
      const res = await this._manifestStore.swap(loaded.etag, { ...toManifestV2(loaded.manifest), compactorEpoch });
      if (res !== "conflict") {
        this._epoch = compactorEpoch;
        return compactorEpoch;
      }
    }
    throw new Error("Compactor claim kept conflicting");
  }

  /** One call at a time; a fenced compactor runs nothing. */
  private serialized<T>(fn: () => Promise<T>): Promise<T> {
    const run = this._queue.then(async () => {
      if (this._fenced) throw this._fenced;
      try {
        return await fn();
      } catch (err) {
        if (err instanceof CompactorFencedError && !this._fenced) {
          this._fenced = err;
          this._options.onFenced?.(err);
        }
        throw err;
      }
    });
    this._queue = run.catch(() => {});
    return run;
  }
}
