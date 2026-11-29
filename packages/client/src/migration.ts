import type { RowKey, RowState } from "./types.ts";

/**
 * Declarative forward schema migration transforming a single row from
 * `fromVersion` -> `toVersion` when hydrating older R2 segments or OPFS snapshots.
 */
export interface SchemaMigration {
  readonly fromVersion: number;
  readonly toVersion: number;
  /** Optional model filter; if omitted, runs for all models. */
  readonly model?: string;
  /** Pure transform returning the migrated `RowState` (or `null` to drop the row). */
  up(row: RowState, key: RowKey): RowState | null;
}

export function defineMigration(migration: SchemaMigration): SchemaMigration {
  if (migration.toVersion <= migration.fromVersion) {
    throw new Error(
      `SchemaMigration toVersion (${migration.toVersion}) must be > fromVersion (${migration.fromVersion})`,
    );
  }
  return migration;
}

/**
 * Runs deterministic step-by-step schema upgrades across confirmed rows loaded
 * from older immutable segments or persisted browser snapshots.
 */
export class MigrationRegistry {
  private readonly _migrations: SchemaMigration[] = [];

  constructor(migrations: SchemaMigration[] = []) {
    for (const m of migrations) this.register(m);
  }

  register(migration: SchemaMigration): void {
    this._migrations.push(migration);
    this._migrations.sort((a, b) => a.fromVersion - b.fromVersion || a.toVersion - b.toVersion);
  }

  /**
   * Returns true if a chain of migrations exists from `fromVersion` to `targetVersion`.
   */
  canMigrate(fromVersion: number, targetVersion: number): boolean {
    if (fromVersion === targetVersion) return true;
    if (fromVersion > targetVersion) return false;
    let cur = fromVersion;
    while (cur < targetVersion) {
      const nextSteps = this._migrations.filter((m) => m.fromVersion === cur && m.toVersion <= targetVersion);
      if (nextSteps.length === 0) return false;
      cur = Math.max(...nextSteps.map((m) => m.toVersion));
    }
    return cur === targetVersion;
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
      throw new Error(
        `No migration path from schema v${fromVersion} to v${targetVersion}`,
      );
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
        let row: RowState | null = item.row;
        for (const mig of stepMigrations) {
          if (mig.model && mig.model !== item.key.model) continue;
          if (!row) break;
          row = mig.up(row, item.key);
        }
        if (row) nextRows.push({ key: item.key, row });
      }
      current = nextRows;
      ver = nextVer;
    }
    return current;
  }
}
