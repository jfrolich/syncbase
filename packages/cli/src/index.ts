#!/usr/bin/env bun
/**
 * Syncbase CLI:
 * - `syncbase codegen <schema.ts> --out <dir> [--targets ir,ts,swift,kotlin,rust] [--allow-breaking]`
 * - `syncbase inspect <dataDir>` — inspect persisted SQLite WAL & R2 SBSEG001 segments
 * - `syncbase token --secret <s> --user <u> --workspace <w> --groups <g1,g2> [--ttl 3600]` — mint HS256 JWT
 */

import { existsSync, mkdirSync, readFileSync, writeFileSync } from "node:fs";
import path from "node:path";
import {
  WorkspaceSequencer,
  type WorkspaceManifest,
  compactWorkspaceR2,
  createWasmSegmentCodec,
  signSyncbaseToken,
} from "@syncbase/cf";
import { MigrationRegistry } from "@syncbase/client";
import { FileSystemObjectStore, openDiskSqlite } from "@syncbase/node";
import {
  type CodegenTarget,
  type SchemaDefinition,
  type SchemaIR,
  compileSchemaToIR,
  diffSchemaIR,
  extractSchemaIRFromModels,
  generateTargets,
  schemaIRToDescriptor,
} from "@syncbase/schema";
import { loadSyncbaseWasm } from "@syncbase/wasm";

function parseFlags(args: string[]): Record<string, string> {
  const out: Record<string, string> = {};
  for (let i = 0; i < args.length; i++) {
    const a = args[i]!;
    if (a.startsWith("--")) {
      const k = a.slice(2);
      const v = args[i + 1];
      if (v && !v.startsWith("--")) {
        out[k] = v;
        i++;
      } else {
        out[k] = "true";
      }
    }
  }
  return out;
}

export async function runCli(argv: string[]): Promise<number> {
  const [cmd, ...rest] = argv;
  if (!cmd || cmd === "--help" || cmd === "-h") {
    console.log(
      [
        "Syncbase CLI",
        "",
        "Commands:",
        "  codegen <schema.ts> --out <dir> [--targets ir,ts,swift,kotlin,rust] [--allow-breaking]",
        "  diff <prev.ir.json> <next.ts|next.ir.json> [--version <n>]  Check schema breaking changes in CI",
        "  migrate <dataDir> --schema <schema.ts> [--workspace <id>] [--apply]",
        "  inspect <dataDir>                                     Inspect SQLite WAL & R2 segments",
        "  token --secret <s> --user <u> --workspace <w> --groups <g1,g2> [--ttl 3600]",
      ].join("\n"),
    );
    return 0;
  }

  if (cmd === "codegen") {
    const schemaPath = rest[0];
    const flags = parseFlags(rest.slice(1));
    const outDir = flags.out ?? "syncbase/generated";
    const targets = (flags.targets ?? "ir,ts,swift,kotlin,rust")
      .split(",")
      .map((s) => s.trim())
      .filter(Boolean) as CodegenTarget[];

    if (!schemaPath) {
      console.error("Usage: syncbase codegen <schema.ts> --out <dir> [--targets ir,ts,swift,kotlin,rust]");
      return 1;
    }

    const absSchema = path.resolve(schemaPath);
    const mod = (await import(absSchema)) as { default?: SchemaDefinition; schema?: SchemaDefinition };
    const def = mod.default ?? mod.schema;
    if (!def) {
      console.error(`Schema module '${schemaPath}' must export default or named 'schema'`);
      return 1;
    }

    const ir = compileSchemaToIR(def);
    const absOut = path.resolve(outDir);
    const prevIrPath = path.join(absOut, "schema.ir.json");
    if (existsSync(prevIrPath) && flags["allow-breaking"] !== "true") {
      const prevIr = JSON.parse(readFileSync(prevIrPath, "utf8")) as SchemaIR;
      const diff = diffSchemaIR(prevIr, ir);
      if (!diff.compatible) {
        console.error(
          `Breaking schema change detected without bumping schema.version (${prevIr.schemaVersion} -> ${ir.schemaVersion}):\n` +
            diff.breaking.map((b) => `  - ${b}`).join("\n"),
        );
        return 1;
      }
    }

    const files = generateTargets(ir, targets);
    for (const [rel, content] of Object.entries(files)) {
      if (!content) continue;
      const dest = path.join(absOut, rel);
      mkdirSync(path.dirname(dest), { recursive: true });
      writeFileSync(dest, content, "utf8");
    }

    console.log(
      JSON.stringify(
        {
          schemaVersion: ir.schemaVersion,
          schemaHash: ir.schemaHash,
          outDir: absOut,
          files: Object.keys(files),
        },
        null,
        2,
      ),
    );
    return 0;
  }

  if (cmd === "diff") {
    const prevPath = rest[0];
    const nextPath = rest[1];
    const flags = parseFlags(rest.slice(2));
    if (!prevPath || !nextPath) {
      console.error("Usage: syncbase diff <prev.ir.json> <next.ts|next.ir.json> [--version <n>]");
      return 1;
    }
    const prevIr = JSON.parse(readFileSync(path.resolve(prevPath), "utf8")) as SchemaIR;
    let nextIr: SchemaIR;
    const absNext = path.resolve(nextPath);
    if (absNext.endsWith(".json")) {
      nextIr = JSON.parse(readFileSync(absNext, "utf8")) as SchemaIR;
    } else {
      const mod = (await import(absNext)) as {
        default?: SchemaDefinition | any[];
        schema?: SchemaDefinition;
        models?: any[];
      };
      if (mod.schema) {
        nextIr = compileSchemaToIR(mod.schema);
      } else if (mod.default && !Array.isArray(mod.default) && "models" in mod.default) {
        nextIr = compileSchemaToIR(mod.default);
      } else {
        const modelList = Array.isArray(mod.models)
          ? mod.models
          : Array.isArray(mod.default)
            ? mod.default
            : null;
        if (!modelList) {
          console.error(`Module '${nextPath}' must export 'schema', 'models', or default SchemaDefinition/ModelClass[]`);
          return 1;
        }
        nextIr = extractSchemaIRFromModels(modelList, {
          version: flags.version ? Number(flags.version) : prevIr.schemaVersion,
        });
      }
    }

    const diff = diffSchemaIR(prevIr, nextIr);
    console.log(
      JSON.stringify(
        {
          compatible: diff.compatible,
          prevVersion: prevIr.schemaVersion,
          nextVersion: nextIr.schemaVersion,
          breaking: diff.breaking,
          additive: diff.additive,
        },
        null,
        2,
      ),
    );
    return diff.compatible ? 0 : 1;
  }

  if (cmd === "migrate") {
    const dir = rest[0];
    const flags = parseFlags(rest.slice(1));
    const schemaPath = flags.schema;
    const workspaceId = flags.workspace ?? "default";
    const apply = flags.apply === "true";

    if (!dir || !schemaPath) {
      console.error(
        "Usage: syncbase migrate <dataDir> --schema <schema.ts> [--workspace <id>] [--apply]",
      );
      return 1;
    }

    const dbPath = path.resolve(dir, "sequencer.sqlite");
    if (!existsSync(dbPath)) {
      console.error(`No sequencer.sqlite found in ${dir}`);
      return 1;
    }

    const absSchema = path.resolve(schemaPath);
    const mod = (await import(absSchema)) as { default?: SchemaDefinition; schema?: SchemaDefinition };
    const def = mod.default ?? mod.schema;
    if (!def) {
      console.error(`Schema module '${schemaPath}' must export default or named 'schema'`);
      return 1;
    }

    const ir = compileSchemaToIR(def);
    const descriptor = schemaIRToDescriptor(ir);
    const registry = new MigrationRegistry(ir.migrations);
    const wasm = await loadSyncbaseWasm();
    const codec = createWasmSegmentCodec(wasm);
    const db = openDiskSqlite(dbPath);
    const r2 = new FileSystemObjectStore(path.resolve(dir, "r2"));

    try {
      const seq = new WorkspaceSequencer({
        workspaceId,
        schema: descriptor,
        sql: db.sql,
        r2,
        segmentCodec: codec,
        schemaVersion: ir.schemaVersion,
        minClientSchemaVersion: ir.minClientVersion,
        migrations: registry,
      });
      const before = await seq.getMigrationStatus();
      const missingPaths: string[] = [];
      for (const seg of seq.manifest.segments) {
        const segVer = seg.schemaVersion ?? 1;
        if (segVer < ir.schemaVersion && !registry.canMigrate(segVer, ir.schemaVersion)) {
          missingPaths.push(`${seg.id} (v${segVer} -> v${ir.schemaVersion})`);
        }
      }
      if (missingPaths.length > 0) {
        console.error(
          `Cannot migrate outdated segments (missing migration path):\n` +
            missingPaths.map((x) => `  - ${x}`).join("\n"),
        );
        return 1;
      }

      if (!apply) {
        console.log(
          JSON.stringify(
            {
              mode: "dry-run",
              targetSchemaVersion: ir.schemaVersion,
              minClientSchemaVersion: ir.minClientVersion,
              status: before,
            },
            null,
            2,
          ),
        );
        return 0;
      }

      // Flush any hot WAL rows first, then compact + forward-migrate + re-index all segments.
      await seq.flushL0ToR2();
      const compacted = await compactWorkspaceR2({
        workspaceId,
        schema: descriptor,
        r2,
        sequencer: seq,
        codec,
        schemaVersion: ir.schemaVersion,
        migrations: registry,
      });
      const after = await seq.getMigrationStatus();
      console.log(
        JSON.stringify(
          {
            mode: "applied",
            compactedSegment: compacted,
            before,
            after,
          },
          null,
          2,
        ),
      );
      return 0;
    } finally {
      db.close();
    }
  }

  if (cmd === "inspect") {
    const dir = rest[0];
    if (!dir) {
      console.error("Usage: syncbase inspect <dataDir>");
      return 1;
    }
    const dbPath = path.resolve(dir, "sequencer.sqlite");
    if (!existsSync(dbPath)) {
      console.error(`No sequencer.sqlite found in ${dir}`);
      return 1;
    }
    const db = openDiskSqlite(dbPath);
    try {
      const mRow = db.sql.exec<{ json: string }>("SELECT json FROM sb_manifest WHERE id = 1").toArray()[0];
      const walCount = db.sql.exec<{ c: number }>("SELECT COUNT(*) as c FROM sb_wal").toArray()[0]?.c ?? 0;
      const dedupCount = db.sql.exec<{ c: number }>("SELECT COUNT(*) as c FROM sb_dedup").toArray()[0]?.c ?? 0;
      const manifest = mRow ? (JSON.parse(mRow.json) as WorkspaceManifest) : null;
      console.log(
        JSON.stringify(
          {
            dataDir: path.resolve(dir),
            walRows: walCount,
            dedupEntries: dedupCount,
            manifest,
          },
          null,
          2,
        ),
      );
      return 0;
    } finally {
      db.close();
    }
  }

  if (cmd === "token") {
    const flags = parseFlags(rest);
    const secret = flags.secret ?? process.env.SYNCBASE_JWT_SECRET;
    const sub = flags.user;
    const workspaceId = flags.workspace ?? "default";
    const syncGroups = (flags.groups ?? "").split(",").filter(Boolean);
    const ttl = flags.ttl ? Number(flags.ttl) : 3600;
    if (!secret || !sub) {
      console.error("Usage: syncbase token --secret <s> --user <u> --workspace <w> --groups <g1,g2>");
      return 1;
    }
    const jwt = await signSyncbaseToken({ sub, workspaceId, syncGroups }, secret, {
      expiresInSeconds: ttl,
    });
    console.log(jwt);
    return 0;
  }

  console.error(`Unknown command: ${cmd}`);
  return 1;
}

if (import.meta.main) {
  const code = await runCli(process.argv.slice(2));
  process.exit(code);
}
