import {
  type MutationOp,
  type PendingMutation,
  type RowKey,
  type RowState,
  type ScalarValue,
  isRowDeleted,
} from "./types.ts";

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
  /** Optional declarative IR backing this migration (enables Rust/WASM execution). */
  readonly declarative?: DeclarativeMigration;
  /** Pure transform returning the migrated `RowState`, `{ key, row }`, or `null` to drop. */
  up(row: RowState, key: RowKey): MigratedRowResult;
  /** Optional transform for queued offline / older-client `MutationOp`s. */
  upOp?(op: MutationOp): MutationOp | null;
}

export function defineMigration(migration: SchemaMigration): SchemaMigration {
  if (migration.toVersion <= migration.fromVersion) {
    throw new Error(
      `SchemaMigration toVersion (${migration.toVersion}) must be > fromVersion (${migration.fromVersion})`,
    );
  }
  return migration;
}



function castScalarValue(v: ScalarValue, toKind: DeclarativeCastKind): ScalarValue {
  if (v === null || v === undefined) return null;
  switch (toKind) {
    case "string":
      if (typeof v === "string") return v;
      if (v instanceof Uint8Array) {
        let hex = "";
        for (let i = 0; i < v.length; i++) hex += v[i]!.toString(16).padStart(2, "0");
        return hex;
      }
      return String(v);
    case "int": {
      if (typeof v === "number") return Math.trunc(v);
      if (typeof v === "boolean") return v ? 1 : 0;
      if (typeof v === "string") {
        const parsed = Number(v.trim());
        return Number.isFinite(parsed) ? Math.trunc(parsed) : 0;
      }
      return 0;
    }
    case "float": {
      if (typeof v === "number") return v;
      if (typeof v === "boolean") return v ? 1 : 0;
      if (typeof v === "string") {
        const parsed = Number(v.trim());
        return Number.isFinite(parsed) ? parsed : 0;
      }
      return 0;
    }
    case "bool": {
      if (typeof v === "boolean") return v;
      if (typeof v === "number") return v !== 0 && !Number.isNaN(v);
      if (typeof v === "string") {
        const t = v.trim().toLowerCase();
        return !(t === "" || t === "false" || t === "0");
      }
      return true;
    }
  }
}

function evalSyncGroupTemplates(
  templates: readonly string[],
  key: RowKey,
  row: RowState,
): string[] {
  const scalars: Record<string, unknown> = { id: key.id };
  for (const [k, entry] of Object.entries(row.fields)) {
    if (entry.kind === "scalar") scalars[k] = entry.value;
  }
  const out = new Set<string>();
  for (const tpl of templates) {
    const rendered = tpl.replace(/\{([A-Za-z0-9_]+)\}/g, (_m, fieldName: string) =>
      String(scalars[fieldName]),
    );
    if (rendered && !rendered.includes("undefined")) {
      out.add(rendered);
    }
  }
  return Array.from(out).sort();
}

function applyDeclarativeStepsToRow(
  steps: readonly DeclarativeMigrationStep[],
  initialRow: RowState,
  initialKey: RowKey,
): { key: RowKey; row: RowState } | null {
  let key: RowKey = { ...initialKey };
  const row: RowState = {
    fields: { ...initialRow.fields },
    deletedAt: initialRow.deletedAt,
    recreatedSeq: initialRow.recreatedSeq ?? 0,
    syncGroupsSeq: initialRow.syncGroupsSeq ?? 0,
    syncGroups: [...initialRow.syncGroups],
    updatedSeq: initialRow.updatedSeq,
  };

  for (const step of steps) {
    switch (step.kind) {
      case "addField": {
        if (key.model === step.model && !(step.field in row.fields)) {
          row.fields[step.field] = {
            seq: row.updatedSeq,
            kind: "scalar",
            value: step.defaultValue,
          };
        }
        break;
      }
      case "renameField": {
        if (key.model === step.model && step.from !== step.to && step.from in row.fields) {
          const oldEntry = row.fields[step.from]!;
          delete row.fields[step.from];
          const existing = row.fields[step.to];
          if (!existing || oldEntry.seq > existing.seq) {
            row.fields[step.to] = oldEntry;
          }
        }
        break;
      }
      case "dropField": {
        if (key.model === step.model) {
          delete row.fields[step.field];
        }
        break;
      }
      case "castField": {
        if (key.model === step.model) {
          const entry = row.fields[step.field];
          if (entry && entry.kind === "scalar") {
            row.fields[step.field] = {
              ...entry,
              value: castScalarValue(entry.value, step.toKind),
            };
          }
        }
        break;
      }
      case "renameModel": {
        if (key.model === step.from) {
          key = { ...key, model: step.to };
        }
        break;
      }
      case "dropModel": {
        if (key.model === step.model) {
          return null;
        }
        break;
      }
      case "recomputeSyncGroups": {
        if (key.model === step.model && !isRowDeleted(row)) {
          row.syncGroups = evalSyncGroupTemplates(step.templates, key, row);
        }
        break;
      }
      case "reindex": {
        // Re-indexing happens when segment/memtable postings are rebuilt.
        break;
      }
    }
  }
  return { key, row };
}

function applyDeclarativeStepsToOp(
  steps: readonly DeclarativeMigrationStep[],
  initialOp: MutationOp,
): MutationOp | null {
  if (initialOp.op === "batch") {
    let model = initialOp.model;
    for (const step of steps) {
      if (step.kind === "renameModel" && model === step.from) model = step.to;
      else if (step.kind === "dropModel" && model === step.model) return null;
    }
    const migratedOps: MutationOp[] = [];
    for (const inner of initialOp.ops) {
      const m = applyDeclarativeStepsToOp(steps, inner);
      if (m) migratedOps.push(m);
    }
    if (migratedOps.length === 0) return null;
    return { ...initialOp, model, ops: migratedOps };
  }
  let op: MutationOp =
    initialOp.op === "put" || initialOp.op === "patch"
      ? { ...initialOp, fields: { ...initialOp.fields } }
      : { ...initialOp };

  for (const step of steps) {
    switch (step.kind) {
      case "renameModel": {
        if (op.model === step.from) {
          op = { ...op, model: step.to };
        }
        break;
      }
      case "dropModel": {
        if (op.model === step.model) return null;
        break;
      }
      case "addField": {
        if (op.op === "put" && op.model === step.model && !(step.field in op.fields)) {
          op.fields[step.field] = step.defaultValue;
        }
        break;
      }
      case "renameField": {
        if (op.model !== step.model || step.from === step.to) break;
        if (op.op === "put" || op.op === "patch") {
          if (step.from in op.fields) {
            const val = op.fields[step.from]!;
            delete op.fields[step.from];
            if (!(step.to in op.fields)) {
              op.fields[step.to] = val;
            }
          }
        } else if (
          (op.op === "crdtUpdate" || op.op === "crdtCheckpoint") &&
          op.field === step.from
        ) {
          op = { ...op, field: step.to };
        }
        break;
      }
      case "dropField": {
        if (op.model !== step.model) break;
        if (op.op === "put") {
          delete op.fields[step.field];
        } else if (op.op === "patch") {
          delete op.fields[step.field];
          if (Object.keys(op.fields).length === 0) return null;
        } else if (
          (op.op === "crdtUpdate" || op.op === "crdtCheckpoint") &&
          op.field === step.field
        ) {
          return null;
        }
        break;
      }
      case "castField": {
        if ((op.op === "put" || op.op === "patch") && op.model === step.model) {
          if (step.field in op.fields) {
            op.fields[step.field] = castScalarValue(op.fields[step.field]!, step.toKind);
          }
        }
        break;
      }
      case "recomputeSyncGroups":
      case "reindex":
        break;
    }
  }
  return op;
}

/**
 * Compile language-neutral `DeclarativeMigration[]` (from `@syncbase/schema` IR)
 * into executable `SchemaMigration[]` usable by `MigrationRegistry`, `SyncedStore`,
 * `WorkspaceSequencer`, `EdgeSegmentReader`, and `compactWorkspaceR2`.
 */
export function compileDeclarativeMigrations(
  migrations: readonly DeclarativeMigration[],
): SchemaMigration[] {
  return migrations.map((m) =>
    defineMigration({
      fromVersion: m.fromVersion,
      toVersion: m.toVersion,
      declarative: m,
      up(row, key) {
        return applyDeclarativeStepsToRow(m.steps, row, key);
      },
      upOp(op) {
        return applyDeclarativeStepsToOp(m.steps, op);
      },
    }),
  );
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
   * declarative `MigrationIR` steps (allowing direct Rust WASM execution).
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

      const nextRows: Array<{ key: RowKey; row: RowState }> = [];
      for (const item of current) {
        if (item.key.model.startsWith("__sb_")) {
          nextRows.push(item);
          continue;
        }
        let key: RowKey = item.key;
        let row: RowState | null = item.row;
        for (const mig of stepMigrations) {
          if (mig.model && mig.model !== key.model) continue;
          if (!row) break;
          const res = mig.up(row, key);
          if (res === null) {
            row = null;
          } else if ("key" in res && "row" in res) {
            key = res.key;
            row = res.row;
          } else {
            row = res;
          }
        }
        if (row) nextRows.push({ key, row });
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
        if (mig.model && mig.model !== current.model) continue;
        if (mig.upOp) {
          current = mig.upOp(current);
        }
      }
      ver = nextVer;
    }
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
