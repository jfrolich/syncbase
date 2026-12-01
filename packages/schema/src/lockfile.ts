/**
 * Canonical Syncbase schema lockfile (`syncbase.lock.json`) helpers.
 *
 * The lockfile is derived directly from your TypeScript `@model` source file(s)
 * via `parseSchemaFromTypeScript(...)` and committed to git so CI (`syncbase lock --check`)
 * can catch accidental breaking schema changes (removed models/fields/enum values,
 * dropped indexes, changed syncGroup templates) without maintaining a second schema DSL.
 */

import { existsSync, mkdirSync, readFileSync, writeFileSync } from "node:fs";
import path from "node:path";
import { type SchemaDiffResult, type SchemaIR, diffSchemaIR } from "./schema.ts";

export interface SchemaLockfile {
  lockfileVersion: 1;
  /** Relative path to the TypeScript schema source file(s) used to generate this lockfile. */
  source: string;
  schemaVersion: number;
  minClientVersion: number;
  schemaHash: string;
  ir: SchemaIR;
}

export function createLockfile(
  ir: SchemaIR,
  options: { source: string },
): SchemaLockfile {
  return {
    lockfileVersion: 1,
    source: options.source,
    schemaVersion: ir.schemaVersion,
    minClientVersion: ir.minClientVersion,
    schemaHash: ir.schemaHash,
    ir,
  };
}

export function serializeLockfile(lockfile: SchemaLockfile): string {
  return `${JSON.stringify(lockfile, null, 2)}\n`;
}

/**
 * Read either a `SchemaLockfile` (`syncbase.lock.json`) or a legacy raw
 * `SchemaIR` (`schema.ir.json`) into a normalized `SchemaLockfile`.
 */
export function readLockfile(filePath: string): SchemaLockfile {
  const abs = path.resolve(filePath);
  const raw = JSON.parse(readFileSync(abs, "utf8")) as Partial<SchemaLockfile> & Partial<SchemaIR>;
  if (raw.lockfileVersion === 1 && raw.ir) {
    return raw as SchemaLockfile;
  }
  if (raw.irVersion === 1 && Array.isArray(raw.models)) {
    const ir = raw as SchemaIR;
    return createLockfile(ir, { source: path.basename(abs) });
  }
  throw new Error(`Invalid Syncbase lockfile / SchemaIR JSON at ${filePath}`);
}

export function writeLockfile(filePath: string, lockfile: SchemaLockfile): void {
  const abs = path.resolve(filePath);
  mkdirSync(path.dirname(abs), { recursive: true });
  writeFileSync(abs, serializeLockfile(lockfile), "utf8");
}

export type LockfileCheckStatus = "up-to-date" | "needs-update" | "breaking";

export interface LockfileCheckResult {
  status: LockfileCheckStatus;
  diff: SchemaDiffResult;
  prevHash: string;
  nextHash: string;
  prevVersion: number;
  nextVersion: number;
}

/**
 * Compare a committed lockfile against a freshly parsed `SchemaIR`.
 * - `"up-to-date"`: identical canonical `schemaHash` and version.
 * - `"needs-update"`: compatible change (purely additive, or breaking with bumped `schemaVersion`),
 *   lockfile should be regenerated via `syncbase lock`.
 * - `"breaking"`: breaking change detected without bumping `schemaVersion`.
 */
export function checkLockfile(prev: SchemaLockfile, nextIr: SchemaIR): LockfileCheckResult {
  const diff = diffSchemaIR(prev.ir, nextIr);
  let status: LockfileCheckStatus;
  if (!diff.compatible) {
    status = "breaking";
  } else if (prev.schemaHash === nextIr.schemaHash && prev.schemaVersion === nextIr.schemaVersion) {
    status = "up-to-date";
  } else {
    status = "needs-update";
  }
  return {
    status,
    diff,
    prevHash: prev.schemaHash,
    nextHash: nextIr.schemaHash,
    prevVersion: prev.schemaVersion,
    nextVersion: nextIr.schemaVersion,
  };
}

export function lockfileExists(filePath: string): boolean {
  return existsSync(path.resolve(filePath));
}
