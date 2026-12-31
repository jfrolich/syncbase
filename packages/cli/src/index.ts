#!/usr/bin/env bun
/**
 * Syncbase CLI:
 * - `syncbase lock <models.ts> [--out syncbase.lock.json] [--version <n>] [--check] [--allow-breaking]`
 * - `syncbase codegen <models.ts|schema.ts> --out <dir> [--targets ir,ts,swift,kotlin,rust] [--allow-breaking]`
 * - `syncbase diff <prev.lock.json> <next.ts|next.lock.json> [--version <n>]`
 * - `syncbase migrate <dataDir> --schema <models.ts|schema.ts> [--workspace <id>] [--apply]`
 * - `syncbase inspect <dataDir>` — inspect persisted SQLite WAL & R2 SBSEG001 segments
 * - `syncbase token --secret <s> --user <u> --workspace <w> --groups <g1,g2> [--ttl 3600]` — mint HS256 JWT
 * - `syncbase serve --schema <models.ts|schema.ts|lock.json> (--jwt-secret <s> | --dev-auth) [--mode cluster|standalone] ...`
 *   — run a cluster replica (or a standalone server); `syncbase serve --help` lists every flag
 * - `syncbase diagnose --s3-bucket <name> --s3-endpoint <url> ...` — check that an object store honors conditional writes and range reads
 * - `syncbase gc --s3-bucket <name> --s3-endpoint <url> ... [--apply]` — report (or delete) what garbage collection finds in an object store
 * - `syncbase deploy`, `secrets` and `domains`: host an app on Syncbase Cloud
 */

import { existsSync, mkdirSync, writeFileSync } from "node:fs";
import path from "node:path";
import {
  WorkspaceSequencer,
  type WorkspaceManifest,
  compactWorkspaceR2,
  createWasmSegmentCodec,
  signSyncbaseToken,
} from "@syncbase/runtime";
import { MigrationRegistry } from "@syncbase/client";
import { FileSystemObjectStore, openDiskSqlite } from "@syncbase/node";
import {
  type CodegenTarget,
  checkLockfile,
  createLockfile,
  diffSchemaIR,
  generateTargets,
  readLockfile,
  schemaIRToDescriptor,
  writeLockfile,
} from "@syncbase/schema";
import { loadSyncbaseWasm } from "@syncbase/wasm";
import { DIAGNOSE_USAGE, SERVE_USAGE, ServeStartupError, ServeUsageError, runDiagnose, startSyncbaseServe } from "./serve.ts";
import { GC_USAGE, runGcCommand } from "./gc.ts";
import { VERIFY_USAGE, runVerifyCommand } from "./verify.ts";
import { runCloudCommand } from "./cloud.ts";
import { loadSchemaIRFromInput, parseFlags } from "./shared.ts";

export * from "./serve.ts";
export * from "./gc.ts";
export * from "./verify.ts";

export async function runCli(argv: string[]): Promise<number> {
  const [cmd, ...rest] = argv;
  if (!cmd || cmd === "--help" || cmd === "-h") {
    console.log(
      [
        "Syncbase CLI",
        "",
        "Commands:",
        "  lock <models.ts> [--out syncbase.lock.json] [--version <n>] [--check] [--allow-breaking]",
        "  codegen <models.ts|schema.ts> --out <dir> [--targets ir,ts,swift,kotlin,rust] [--allow-breaking]",
        "  diff <prev.lock.json> <next.ts|next.lock.json> [--version <n>]  Check schema breaking changes in CI",
        "  migrate <dataDir> --schema <models.ts|schema.ts> [--workspace <id>] [--apply]",
        "  inspect <dataDir>                                     Inspect SQLite WAL & R2 segments",
        "  token --secret <s> --user <u> --workspace <w> --groups <g1,g2> [--ttl 3600]",
        "  serve --schema <path> (--jwt-secret <s> | --dev-auth) [--mode cluster|standalone]",
        "                                                        Run a server; `serve --help` lists every flag",
        "  diagnose (--s3-bucket <name> --s3-endpoint <url> ... | --object-dir <dir>)",
        "                                                        Check the object store's conditional writes and range reads",
        "  gc (--s3-bucket <name> --s3-endpoint <url> ... | --object-dir <dir>) [--apply]",
        "                                                        Report what garbage collection finds; `gc --help` lists every flag",
        "  verify (--s3-bucket <name> --s3-endpoint <url> ... | --object-dir <dir>) [--schema <path>]",
        "                                                        Scrub object-store integrity, CRCs, packs, and search index parity",
        "  deploy [--config syncbase.json]                       Host a site, server code or both on Syncbase Cloud",
        "  secrets [set <NAME> | import <file.env> | remove <NAME>]",
        "  domains [add <host> | verify <host> | remove <host>]  `deploy --help` says more about all three",
      ].join("\n"),
    );
    return 0;
  }

  if (cmd === "lock") {
    const schemaPath = rest[0];
    const flags = parseFlags(rest.slice(1));
    if (!schemaPath) {
      console.error(
        "Usage: syncbase lock <models.ts> [--out syncbase.lock.json] [--version <n>] [--check] [--allow-breaking]",
      );
      return 1;
    }

    const outPath = path.resolve(flags.out ?? "syncbase.lock.json");
    const checkOnly = flags.check === "true";
    const allowBreaking = flags["allow-breaking"] === "true";
    const ir = await loadSchemaIRFromInput(schemaPath, {
      version: flags.version ? Number(flags.version) : undefined,
      minClientVersion: flags["min-client-version"]
        ? Number(flags["min-client-version"])
        : undefined,
    });

    if (existsSync(outPath)) {
      const prevLock = readLockfile(outPath);
      const check = checkLockfile(prevLock, ir);
      if (check.status === "breaking" && !allowBreaking) {
        console.error(
          `Breaking schema change detected without bumping schemaVersion (${check.prevVersion} -> ${check.nextVersion}):\n` +
            check.diff.breaking.map((b) => `  - ${b}`).join("\n"),
        );
        return 1;
      }
      if (checkOnly) {
        console.log(JSON.stringify(check, null, 2));
        if (check.status === "up-to-date") return 0;
        console.error(
          `Lockfile '${path.relative(process.cwd(), outPath)}' is out of date (${check.prevHash} -> ${check.nextHash}). Run 'syncbase lock ${schemaPath}' to update it.`,
        );
        return 1;
      }
    } else if (checkOnly) {
      console.error(`Lockfile not found at '${outPath}'. Run 'syncbase lock ${schemaPath}' first.`);
      return 1;
    }

    const relSource = path.relative(path.dirname(outPath), path.resolve(schemaPath));
    const lockfile = createLockfile(ir, { source: relSource });
    writeLockfile(outPath, lockfile);
    console.log(
      JSON.stringify(
        {
          lockfile: outPath,
          source: relSource,
          schemaVersion: ir.schemaVersion,
          schemaHash: ir.schemaHash,
          models: ir.models.map((m) => m.name),
          commands: ir.commands.map((c) => c.name),
        },
        null,
        2,
      ),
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
      console.error("Usage: syncbase codegen <models.ts|schema.ts> --out <dir> [--targets ir,ts,swift,kotlin,rust]");
      return 1;
    }

    const ir = await loadSchemaIRFromInput(schemaPath, {
      version: flags.version ? Number(flags.version) : undefined,
      minClientVersion: flags["min-client-version"]
        ? Number(flags["min-client-version"])
        : undefined,
    });
    const absOut = path.resolve(outDir);
    const prevIrPath = flags.lock
      ? path.resolve(flags.lock)
      : path.join(absOut, "schema.ir.json");
    if (existsSync(prevIrPath) && flags["allow-breaking"] !== "true") {
      const prevIr = readLockfile(prevIrPath).ir;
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
      console.error("Usage: syncbase diff <prev.lock.json> <next.ts|next.lock.json> [--version <n>]");
      return 1;
    }
    const prevIr = readLockfile(prevPath).ir;
    const nextIr = await loadSchemaIRFromInput(nextPath, {
      version: flags.version ? Number(flags.version) : prevIr.schemaVersion,
    });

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

    const ir = await loadSchemaIRFromInput(schemaPath);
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
      // Rebuild the search index for the new schema (queries answer `index-building` until then).
      await seq.compactIndex();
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

  if (cmd === "serve") {
    if (rest.includes("--help") || rest.includes("-h")) {
      console.log(SERVE_USAGE);
      return 0;
    }
    let exit!: (code: number) => void;
    const exited = new Promise<number>((resolve) => {
      exit = resolve;
    });
    let handle: Awaited<ReturnType<typeof startSyncbaseServe>>;
    try {
      // Fail-stop: a supervisor (systemd, Docker, Kubernetes) restarts the process under a new node id.
      handle = await startSyncbaseServe(rest, { onLeaseLost: () => exit(3) });
    } catch (err) {
      if (err instanceof ServeStartupError) {
        console.error(`syncbase serve: ${err.message}`);
        return 1;
      }
      if (!(err instanceof ServeUsageError)) throw err;
      console.error(`syncbase serve: ${err.message}\n\n${SERVE_USAGE}`);
      return 1;
    }
    let draining = false;
    const drain = (signal: string) => {
      if (draining) return;
      draining = true;
      console.error(`syncbase serve: ${signal} received, draining`);
      handle.stop().then(
        () => exit(0),
        (err) => {
          console.error(`syncbase serve: drain failed: ${err instanceof Error ? err.message : String(err)}`);
          exit(1);
        },
      );
    };
    const onTerm = () => drain("SIGTERM");
    const onInt = () => drain("SIGINT");
    process.once("SIGTERM", onTerm);
    process.once("SIGINT", onInt);
    try {
      return await exited;
    } finally {
      process.off("SIGTERM", onTerm);
      process.off("SIGINT", onInt);
    }
  }

  if (cmd === "diagnose") {
    if (rest.includes("--help") || rest.includes("-h")) {
      console.log(DIAGNOSE_USAGE);
      return 0;
    }
    return runDiagnose(rest);
  }

  if (cmd === "gc") {
    if (rest.includes("--help") || rest.includes("-h")) {
      console.log(GC_USAGE);
      return 0;
    }
    return runGcCommand(rest);
  }

  if (cmd === "deploy" || cmd === "secrets" || cmd === "domains") return runCloudCommand(cmd, rest);

  if (cmd === "verify") {
    if (rest.includes("--help") || rest.includes("-h")) {
      console.log(VERIFY_USAGE);
      return 0;
    }
    return runVerifyCommand(rest);
  }

  console.error(`Unknown command: ${cmd}`);
  return 1;
}

if (import.meta.main) {
  const code = await runCli(process.argv.slice(2));
  process.exit(code);
}
