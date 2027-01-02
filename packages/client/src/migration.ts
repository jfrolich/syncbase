import { opToRustJson, rustJsonToOp } from "./engine-binding.ts";
import { decodeRows, encodeRows } from "./row-codec.ts";
import { rowIdError, type MutationOp, type PendingMutation, type RowKey, type RowState } from "./types.ts";

export type DeclarativeCastKind = "string" | "int" | "float" | "bool";

export type DeclarativeMigrationStep =
  | { kind: "addField"; model: string; field: string; defaultValue: string | number | boolean | null }
  | { kind: "renameField"; model: string; from: string; to: string }
  | { kind: "dropField"; model: string; field: string }
  | { kind: "castField"; model: string; field: string; toKind: DeclarativeCastKind }
  | { kind: "renameModel"; from: string; to: string }
  | { kind: "dropModel"; model: string }
  | { kind: "recomputeSyncGroups"; model: string; templates: string[] }
  | { kind: "reindex"; model: string };

/**
 * Language-neutral declarative migration matching `@syncbase/schema`'s
 * `MigrationIR` and Rust `syncbase-core::MigrationIR`.
 */
export interface DeclarativeMigration {
  readonly fromVersion: number;
  readonly toVersion: number;
  readonly steps: readonly DeclarativeMigrationStep[];
}

export type MigratedRowResult = RowState | { key: RowKey; row: RowState } | null;

/**
 * Forward schema migration transforming rows (and optionally queued offline
 * `MutationOp`s) from `fromVersion` -> `toVersion` when hydrating older R2
 * segments, compacting, accepting older client writes, or restoring OPFS caches.
 */
export interface SchemaMigration {
  readonly fromVersion: number;
  readonly toVersion: number;
  /** Optional model filter; if omitted, runs for all models. */
  readonly model?: string;
  /**
   * `up` never returns another key. Openings of a scope and single rows are then read from files of the
   * old version a block at a time. Without it those files are read whole, until compaction has rewritten them.
   */
  readonly keepsKeys?: boolean;
  /** Declarative IR: the engine runs it (`setMigrationWasm`); `up` and `upOp` are not used. */
  readonly declarative?: DeclarativeMigration;
  /** Pure transform returning the migrated `RowState`, `{ key, row }`, or `null` to drop (a migration without `declarative`). */
  up?(row: RowState, key: RowKey): MigratedRowResult;
  /** Optional transform for queued offline / older-client `MutationOp`s. */
  upOp?(op: MutationOp): MutationOp | null;
}

/** A migration that does not raise the version would be followed forever. */
function checkProgress(migration: SchemaMigration): void {
  if (migration.toVersion <= migration.fromVersion) {
    throw new Error(
      `SchemaMigration toVersion (${migration.toVersion}) must be > fromVersion (${migration.fromVersion})`,
    );
  }
}

export function defineMigration(migration: SchemaMigration): SchemaMigration {
  checkProgress(migration);
  if (!migration.declarative && !migration.up) {
    throw new Error(`SchemaMigration ${migration.fromVersion} -> ${migration.toVersion} needs \`up\` or \`declarative\``);
  }
  return migration;
}

/**
 * The engine's migration exports (`@syncbase/wasm`): the only interpreter of declarative
 * migrations (RFC 0004 section 10.10). Hosts and the server register the module they load
 * (`setMigrationWasm`) before any declarative step runs.
 */
export interface MigrationWasm {
  migrateRowsFrame(rows: Uint8Array, fromVersion: number, toVersion: number, migrationsJson: string): Uint8Array;
  migratePendingOpJson(opJson: string, fromVersion: number, toVersion: number, migrationsJson: string): string;
}

let migrationWasm: MigrationWasm | null = null;

/** Register the WASM module that runs declarative migrations (once per runtime). */
export function setMigrationWasm(wasm: MigrationWasm): void {
  migrationWasm = wasm;
}

function requireMigrationWasm(): MigrationWasm {
  if (!migrationWasm) throw new Error("syncbase: declarative migrations run in the WASM engine; call setMigrationWasm first");
  return migrationWasm;
}

/** One declarative migration over a batch of rows, in one WASM call with a rows frame. */
function runDeclarativeRows(m: DeclarativeMigration, rows: Array<{ key: RowKey; row: RowState }>): Array<{ key: RowKey; row: RowState }> {
  if (rows.length === 0) return rows;
  const out = requireMigrationWasm().migrateRowsFrame(encodeRows(rows), m.fromVersion, m.toVersion, JSON.stringify([m]));
  return decodeRows(out);
}

function runDeclarativeOp(m: DeclarativeMigration, op: MutationOp): MutationOp | null {
  const out = requireMigrationWasm().migratePendingOpJson(JSON.stringify(opToRustJson(op)), m.fromVersion, m.toVersion, JSON.stringify([m]));
  const raw = JSON.parse(out) as Record<string, unknown> | null;
  return raw ? rustJsonToOp(raw) : null;
}



/**
 * Compile language-neutral `DeclarativeMigration[]` (from `@syncbase/schema` IR)
 * into executable `SchemaMigration[]` usable by `MigrationRegistry`, `SyncedStore`,
 * `WorkspaceSequencer`, `EdgeSegmentReader`, and `compactWorkspaceR2`.
 */
export function compileDeclarativeMigrations(
  migrations: readonly DeclarativeMigration[],
): SchemaMigration[] {
  return migrations.map((m) => defineMigration({ fromVersion: m.fromVersion, toVersion: m.toVersion, declarative: m }));
}

/**
 * Runs deterministic step-by-step schema upgrades across confirmed rows,
 * immutable R2 segments, and queued offline mutations.
 */
export class MigrationRegistry {
  private readonly _migrations: SchemaMigration[] = [];

  constructor(migrations: readonly (SchemaMigration | DeclarativeMigration)[] = []) {
    for (const m of migrations) {
      if ("steps" in m) {
        for (const compiled of compileDeclarativeMigrations([m])) {
          this.register(compiled);
        }
      } else {
        this.register(m);
      }
    }
  }

  register(migration: SchemaMigration): void {
    checkProgress(migration);
    this._migrations.push(migration);
    this._migrations.sort((a, b) => a.fromVersion - b.fromVersion || a.toVersion - b.toVersion);
  }

  registerDeclarative(migrations: readonly DeclarativeMigration[]): void {
    for (const m of compileDeclarativeMigrations(migrations)) {
      this.register(m);
    }
  }

  /**
   * Return the declarative IR list if EVERY registered migration is backed by
   * declarative `MigrationIR` steps (allowing direct WASM execution).
   */
  declarativeIR(): DeclarativeMigration[] | null {
    if (this._migrations.length === 0) return [];
    const out: DeclarativeMigration[] = [];
    for (const m of this._migrations) {
      if (!m.declarative) return null;
      out.push(m.declarative);
    }
    return out;
  }

  /**
   * Returns true if a chain of migrations exists from `fromVersion` to `targetVersion`.
   */
  canMigrate(fromVersion: number, targetVersion: number): boolean {
    if (fromVersion === targetVersion) return true;
    if (fromVersion > targetVersion) return false;
    let cur = fromVersion;
    while (cur < targetVersion) {
      const nextSteps = this._migrations.filter(
        (m) => m.fromVersion === cur && m.toVersion <= targetVersion,
      );
      if (nextSteps.length === 0) return false;
      cur = Math.max(...nextSteps.map((m) => m.toVersion));
    }
    return cur === targetVersion;
  }

  /**
   * What the migrations from `fromVersion` to `targetVersion` do to row keys, by the models of `fromVersion`.
   * `models` are those with rows they may change, or `null` for any. `moved` has the new name of each model they
   * rename and `null` for one they drop: rows of other models keep their key, and no row gets another id. It is
   * `null` itself when that isn't known, which is with an `up` that doesn't say `keepsKeys`.
   */
  keyChanges(fromVersion: number, targetVersion: number): { models: string[] | null; moved: Map<string, string | null> | null } {
    const named = new Set<string>(), steps: DeclarativeMigrationStep[] = [];
    let any = false, known = true;
    for (let ver = fromVersion; ver < targetVersion;) {
      const matching = this._migrations.filter((m) => m.fromVersion === ver && m.toVersion <= targetVersion);
      if (matching.length === 0) break;
      const nextVer = Math.max(...matching.map((m) => m.toVersion));
      for (const mig of matching.filter((m) => m.toVersion === nextVer)) {
        if (mig.declarative) {
          steps.push(...mig.declarative.steps);
          continue;
        }
        known &&= mig.keepsKeys === true;
        if (mig.model) named.add(mig.model);
        else any = true;
      }
      ver = nextVer;
    }
    for (const s of steps) named.add(s.kind === "renameModel" ? s.from : s.model);
    const moved = new Map<string, string | null>();
    for (const model of named) {
      let now: string | null = model;
      for (const s of steps) {
        if (s.kind === "renameModel" && s.from === now) now = s.to;
        else if (s.kind === "dropModel" && s.model === now) now = null;
      }
      if (now !== model) moved.set(model, now);
    }
    return { models: any ? null : [...named], moved: known ? moved : null };
  }

  /**
   * Returns true if upgrading from `fromVersion` to `targetVersion` may change
   * indexed fields, model names, or sync groups (requiring posting-list re-indexing).
   */
  needsReindex(fromVersion: number, targetVersion: number): boolean {
    if (fromVersion >= targetVersion) return false;
    let cur = fromVersion;
    while (cur < targetVersion) {
      const matching = this._migrations.filter(
        (m) => m.fromVersion === cur && m.toVersion <= targetVersion,
      );
      if (matching.length === 0) return true;
      const nextVer = Math.max(...matching.map((m) => m.toVersion));
      for (const mig of matching.filter((m) => m.toVersion === nextVer)) {
        if (!mig.declarative) return true;
        for (const s of mig.declarative.steps) {
          if (
            s.kind === "reindex" ||
            s.kind === "recomputeSyncGroups" ||
            s.kind === "renameField" ||
            s.kind === "dropField" ||
            s.kind === "castField" ||
            s.kind === "renameModel" ||
            s.kind === "dropModel"
          ) {
            return true;
          }
        }
      }
      cur = nextVer;
    }
    return false;
  }

  /**
   * Migrate a batch of rows from `fromVersion` -> `targetVersion`.
   */
  migrateRows(
    rows: Array<{ key: RowKey; row: RowState }>,
    fromVersion: number,
    targetVersion: number,
  ): Array<{ key: RowKey; row: RowState }> {
    if (fromVersion === targetVersion) return rows;
    if (!this.canMigrate(fromVersion, targetVersion)) {
      throw new Error(`No migration path from schema v${fromVersion} to v${targetVersion}`);
    }

    let current = rows;
    let ver = fromVersion;
    while (ver < targetVersion) {
      const matching = this._migrations.filter(
        (m) => m.fromVersion === ver && m.toVersion <= targetVersion,
      );
      if (matching.length === 0) break;
      const nextVer = Math.max(...matching.map((m) => m.toVersion));
      const stepMigrations = matching.filter((m) => m.toVersion === nextVer);

      // Each migration of the step over the whole batch, in order: a declarative one in one
      // WASM call, a hand-written one row by row. Internal models (`__sb_*`) never migrate.
      let nextRows = current;
      for (const mig of stepMigrations) {
        if (mig.declarative) {
          nextRows = runDeclarativeRows(mig.declarative, nextRows);
          continue;
        }
        const up = mig.up!;
        const out: Array<{ key: RowKey; row: RowState }> = [];
        for (const item of nextRows) {
          if (item.key.model.startsWith("__sb_") || (mig.model && mig.model !== item.key.model)) {
            out.push(item);
            continue;
          }
          // A copy: only a key it returns, which is checked below, gives the row another one.
          const res = up(item.row, { ...item.key });
          if (res === null) continue;
          const rekeyed = "key" in res && "row" in res;
          const next = rekeyed ? { key: res.key, row: res.row } : { key: item.key, row: res };
          const invalid = rekeyed && rowIdError(next.key.id);
          if (rekeyed && mig.keepsKeys && (next.key.model !== item.key.model || next.key.id !== item.key.id)) {
            throw new Error(`migration v${mig.fromVersion} -> v${mig.toVersion} of ${item.key.model} '${item.key.id}' returned another key, but says keepsKeys`);
          }
          if (invalid) throw new Error(`migration v${mig.fromVersion} -> v${mig.toVersion} of ${item.key.model} '${item.key.id}': ${invalid}`);
          // The row stays in its partition, which a migration need not know about.
          if (item.row.partition !== undefined && next.row.partition === undefined) next.row = { ...next.row, partition: item.row.partition };
          out.push(next);
        }
        nextRows = out;
      }
      current = nextRows;
      ver = nextVer;
    }
    return current;
  }

  /**
   * Upgrade a single `MutationOp` from `fromVersion` -> `targetVersion` (used for
   * offline pending queues and expand/contract server compatibility).
   */
  migrateMutationOp(
    op: MutationOp,
    fromVersion: number,
    targetVersion: number,
  ): MutationOp | null {
    if (fromVersion === targetVersion) return op;
    if (!this.canMigrate(fromVersion, targetVersion)) {
      throw new Error(`No migration path from schema v${fromVersion} to v${targetVersion}`);
    }

    let current: MutationOp | null = op;
    let ver = fromVersion;
    while (ver < targetVersion && current !== null) {
      const matching = this._migrations.filter(
        (m) => m.fromVersion === ver && m.toVersion <= targetVersion,
      );
      if (matching.length === 0) break;
      const nextVer = Math.max(...matching.map((m) => m.toVersion));
      const stepMigrations = matching.filter((m) => m.toVersion === nextVer);

      for (const mig of stepMigrations) {
        if (!current) break;
        if (mig.declarative) {
          current = runDeclarativeOp(mig.declarative, current);
          continue;
        }
        if (mig.model && mig.model !== current.model) continue;
        if (mig.upOp) {
          current = mig.upOp(current);
        }
      }
      ver = nextVer;
    }
    if (current && op.partition !== undefined) current = { ...current, partition: op.partition };
    return current;
  }

  /**
   * Upgrade queued offline `PendingMutation[]` from `fromVersion` -> `targetVersion`.
   * Mutations whose target model or fields were dropped are cleanly pruned.
   */
  migratePendingMutations(
    pending: PendingMutation[],
    fromVersion: number,
    targetVersion: number,
  ): PendingMutation[] {
    if (fromVersion === targetVersion || pending.length === 0) return pending;
    const out: PendingMutation[] = [];
    for (const p of pending) {
      const nextOp = this.migrateMutationOp(p.op, fromVersion, targetVersion);
      if (nextOp) {
        out.push({ ...p, op: nextOp });
      }
    }
    return out;
  }
}

export function toMigrationRegistry(
  input?: MigrationRegistry | readonly (SchemaMigration | DeclarativeMigration)[],
): MigrationRegistry {
  if (!input) return new MigrationRegistry();
  return input instanceof MigrationRegistry ? input : new MigrationRegistry(input);
}
