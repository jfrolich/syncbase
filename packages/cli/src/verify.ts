/**
 * `syncbase verify`: verify object-store integrity across all workspaces.
 *
 * Scrubs manifests, row segments (footer + data block CRC32s and LZ4 streams),
 * docId uniqueness, delta packs, and — when `--schema` is given — the engine's
 * full `checkIndexInvariants` row-vs-index parity. Prints JSON and exits 0 if
 * clean or 1 on any integrity violation.
 */

import {
  type KeyPrefixMode,
  type StorageVerifyReport,
  verifyStorage,
  workspaceStoragePrefix,
} from "@syncbase/runtime";
import { schemaIRToDescriptor } from "@syncbase/schema";
import { OBJECT_STORE_FLAGS, ServeUsageError, objectStoreFromFlags } from "./serve.ts";
import { loadSchemaIRFromInput, parseFlags } from "./shared.ts";

export const VERIFY_USAGE = [
  "Usage: syncbase verify (--s3-bucket <name> --s3-endpoint <url> ... | --object-dir <dir>) [flags]",
  "",
  "Scrubs persisted Syncbase object storage for missing objects, segment/pack CRC",
  "corruption, duplicate docIds, and (with --schema) exact search-index parity.",
  "Takes the --s3-* flags and environment variables of `syncbase serve`.",
  "",
  "  --workspace <ids>           comma-separated workspace ids (default: every workspace)",
  "  --schema <path>             models.ts, schema.ts, or syncbase.lock.json for exact",
  "                              search-index row-vs-posting parity checking",
  "  --key-prefix-mode plain|hashed   the mode `syncbase serve` runs with, for --workspace",
  "  --skip-packs                skip delta-pack checksum verification",
  "",
  "Exits 0 when all checks pass, or 1 when any integrity issue is found.",
].join("\n");

const VALUE_FLAGS = new Set([...OBJECT_STORE_FLAGS, "workspace", "schema", "key-prefix-mode"]);
const BOOLEAN_FLAGS = new Set(["skip-packs"]);

type Env = Record<string, string | undefined>;

export interface VerifyCommandReport extends StorageVerifyReport {
  store: string;
}

export async function runVerifyCommand(
  argv: readonly string[],
  opts: { env?: Env; log?: (line: string) => void; logError?: (line: string) => void } = {},
): Promise<number> {
  const env = opts.env ?? process.env;
  const log = opts.log ?? ((line: string) => console.log(line));
  const logError = opts.logError ?? ((line: string) => console.error(line));
  try {
    const flags = parseFlags([...argv]);
    for (const [name, value] of Object.entries(flags)) {
      if (BOOLEAN_FLAGS.has(name)) {
        if (value !== "true") throw new ServeUsageError(`--${name} takes no value`);
        continue;
      }
      if (!VALUE_FLAGS.has(name)) throw new ServeUsageError(`unknown flag --${name}`);
      if (value === "true") throw new ServeUsageError(`--${name} needs a value`);
    }

    const prefixModeRaw = flags["key-prefix-mode"];
    if (prefixModeRaw !== undefined && prefixModeRaw !== "plain" && prefixModeRaw !== "hashed") {
      throw new ServeUsageError(`--key-prefix-mode must be plain or hashed (got "${prefixModeRaw}")`);
    }
    const prefixMode: KeyPrefixMode = (prefixModeRaw as KeyPrefixMode | undefined) ?? "plain";

    const { store, label } = objectStoreFromFlags(flags, env);
    const workspaceIds = (flags.workspace ?? "")
      .split(",")
      .map((s) => s.trim())
      .filter(Boolean);
    const workspaceKeys =
      workspaceIds.length > 0
        ? workspaceIds.map((id) => workspaceStoragePrefix(id, prefixMode))
        : undefined;

    let schema = undefined;
    let schemaVersion = undefined;
    if (flags.schema) {
      const ir = await loadSchemaIRFromInput(flags.schema);
      schema = schemaIRToDescriptor(ir);
      schemaVersion = ir.schemaVersion;
    }

    const report = await verifyStorage(store, {
      workspaceKeys,
      schema,
      schemaVersion,
      checkPacks: flags["skip-packs"] !== "true",
    });

    const full: VerifyCommandReport = { store: label, ...report };
    log(JSON.stringify(full, null, 2));
    return full.ok ? 0 : 1;
  } catch (err) {
    if (err instanceof ServeUsageError) {
      logError(`syncbase verify: ${err.message}\n\n${VERIFY_USAGE}`);
      return 2;
    }
    logError(`syncbase verify: ${err instanceof Error ? err.message : String(err)}`);
    return 1;
  }
}
