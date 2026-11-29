#!/usr/bin/env bun
/**
 * Syncbase CLI:
 * - `syncbase inspect <dataDir>` — inspect persisted SQLite WAL & R2 SBSEG001 segments
 * - `syncbase token --secret <s> --user <u> --workspace <w> --groups <g1,g2> [--ttl 3600]` — mint HS256 JWT
 */

import { existsSync } from "node:fs";
import path from "node:path";
import { signSyncbaseToken, type WorkspaceManifest } from "@syncbase/cf";
import { openDiskSqlite } from "@syncbase/node";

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
        "  inspect <dataDir>                                     Inspect SQLite WAL & R2 segments",
        "  token --secret <s> --user <u> --workspace <w> --groups <g1,g2> [--ttl 3600]",
      ].join("\n"),
    );
    return 0;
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
