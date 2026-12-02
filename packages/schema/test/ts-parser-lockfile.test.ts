import { describe, expect, test } from "bun:test";
import { mkdtempSync, rmSync, writeFileSync } from "node:fs";
import os from "node:os";
import path from "node:path";
import { runCli } from "../../cli/src/index.ts";
import {
  checkLockfile,
  createLockfile,
  generateTargets,
  parseSchemaFromSource,
  parseSchemaFromTypeScript,
  readLockfile,
  writeLockfile,
} from "../src/index.ts";

const REPO_ROOT = path.resolve(import.meta.dir, "../../..");

describe("Static TypeScript schema parser & syncbase.lock.json lockfile", () => {
  test("parses all 3 real example app models.ts files directly without a separate defineSchema DSL", () => {
    // 1. examples/issues/src/shared/models.ts
    const issuesIr = parseSchemaFromTypeScript(
      path.join(REPO_ROOT, "examples/issues/src/shared/models.ts"),
    );
    expect(issuesIr.models.map((m) => m.name)).toEqual(["Team", "Issue"]);
    const issueModel = issuesIr.models.find((m) => m.name === "Issue")!;
    expect(issueModel.loadStrategy).toBe("partial");
    expect(issueModel.syncGroups).toEqual(["team:{teamId}"]);
    expect(issueModel.fields.find((f) => f.name === "status")).toMatchObject({
      kind: "enum",
      enumValues: ["backlog", "in_progress", "done"],
      defaultValue: "backlog",
    });
    expect(issueModel.fields.find((f) => f.name === "teamId")).toMatchObject({
      kind: "ref",
      refModel: "Team",
      indexed: true,
    });
    expect(issueModel.crdtFields).toEqual([{ name: "description", codec: "yjs" }]);
    expect(issuesIr.commands.find((c) => c.name === "upvoteIssue")).toMatchObject({
      name: "upvoteIssue",
      model: "Issue",
      payload: [{ name: "delta", kind: "float", optional: false }],
    });

    // 2. examples/linear/src/shared/models.ts
    const linearIr = parseSchemaFromTypeScript(
      path.join(REPO_ROOT, "examples/linear/src/shared/models.ts"),
    );
    expect(linearIr.models.map((m) => m.name)).toEqual([
      "User",
      "Team",
      "Cycle",
      "Project",
      "Issue",
      "Comment",
    ]);
    const linearIssue = linearIr.models.find((m) => m.name === "Issue")!;
    expect(linearIssue.fields.find((f) => f.name === "status")?.enumValues).toEqual([
      "triage",
      "backlog",
      "todo",
      "in_progress",
      "in_review",
      "done",
      "canceled",
    ]);
    expect(linearIssue.fields.find((f) => f.name === "priority")?.kind).toBe("int");
    expect(linearIssue.fields.find((f) => f.name === "labels")?.kind).toBe("json");
    expect(linearIssue.hasMany).toEqual([
      { name: "comments", target: "Comment", foreignKey: "issueId", load: "partial" },
    ]);
    const moveCmd = linearIr.commands.find((c) => c.name === "moveIssueStatus")!;
    expect(moveCmd.payload.find((p) => p.name === "status")?.enumValues).toEqual([
      "triage",
      "backlog",
      "todo",
      "in_progress",
      "in_review",
      "done",
      "canceled",
    ]);
    expect(moveCmd.payload.find((p) => p.name === "sortOrder")?.optional).toBe(true);

    // 3. examples/agent-orchestrator/src/shared/models.ts
    const orchIr = parseSchemaFromTypeScript(
      path.join(REPO_ROOT, "examples/agent-orchestrator/src/shared/models.ts"),
    );
    const runModel = orchIr.models.find((m) => m.name === "AgentRun")!;
    expect(runModel.syncGroups).toEqual(["proj:{projectId}"]);
    expect(runModel.fields.find((f) => f.name === "status")?.enumValues).toEqual([
      "queued",
      "running",
      "waiting_approval",
      "done",
      "failed",
      "cancelled",
    ]);

    // And the TS-parsed IR feeds Swift, Kotlin, and Rust codegen directly!
    const generated = generateTargets(linearIr, ["swift", "kotlin", "rust"]);
    expect(generated["swift/Models.swift"]).toContain("class Issue");
    expect(generated["kotlin/Models.kt"]).toContain("class Issue");
    expect(generated["rust/schema.rs"]).toContain("Issue");
  }, 20_000);

  test("extracts optionality, fullText, composite indexes, built-in CRDTs, and detects breaking lockfile drift", () => {
    const v1Source = `
      type Status = "todo" | "in_progress" | "done";

      @model({
        name: "Task",
        loadStrategy: "partial",
        indexes: [{ name: "team_status", fields: ["teamId", "status"] }],
        syncGroups: (t: Task) => [\`team:\${t.teamId}\`],
      })
      export class Task {
        @field({ indexed: true }) accessor teamId = "";
        @field({ fullText: true }) accessor title = "";
        @field() accessor status: Status = "todo";
        @field() accessor assigneeId: string | null = null;
        @crdtField(PnCounterCrdtCodec) accessor votes!: unknown;
        @crdtField(LwwSetCrdtCodec) accessor tags!: unknown;
      }
    `;

    const irV1 = parseSchemaFromSource(v1Source);
    const lockV1 = createLockfile(irV1, { source: "src/models.ts" });

    const taskV1 = irV1.models[0]!;
    expect(taskV1.syncGroups).toEqual(["team:{teamId}"]);
    expect(taskV1.indexes).toEqual([{ name: "team_status", fields: ["teamId", "status"] }]);
    expect(taskV1.fields.find((f) => f.name === "title")?.fullText).toBe(true);
    expect(taskV1.fields.find((f) => f.name === "assigneeId")?.optional).toBe(true);
    expect(taskV1.fields.find((f) => f.name === "status")?.enumValues).toEqual([
      "todo",
      "in_progress",
      "done",
    ]);
    expect(taskV1.crdtFields).toEqual([
      { name: "votes", codec: "pn_counter" },
      { name: "tags", codec: "lww_set" },
    ]);

    // Same schema -> up-to-date
    expect(checkLockfile(lockV1, parseSchemaFromSource(v1Source)).status).toBe("up-to-date");

    // Additive enum value + new field -> needs-update (compatible!)
    const v1Additive = v1Source.replace(
      `"todo" | "in_progress" | "done"`,
      `"todo" | "in_progress" | "done" | "archived"`,
    );
    const addCheck = checkLockfile(lockV1, parseSchemaFromSource(v1Additive));
    expect(addCheck.status).toBe("needs-update");
    expect(addCheck.diff.compatible).toBe(true);
    expect(addCheck.diff.additive.some((a) => a.includes("archived"))).toBe(true);

    // Removing enum value + dropping fullText + changing syncGroups without bumping schemaVersion -> breaking!
    const v1Breaking = `
      type Status = "todo" | "done";

      @model({
        name: "Task",
        loadStrategy: "partial",
        indexes: [],
        syncGroups: (t: Task) => [\`org:\${t.teamId}\`],
      })
      export class Task {
        @field({ indexed: true }) accessor teamId = "";
        @field() accessor title = "";
        @field() accessor status: Status = "todo";
        @field() accessor assigneeId: string = "";
        @crdtField(PnCounterCrdtCodec) accessor votes!: unknown;
        @crdtField(LwwSetCrdtCodec) accessor tags!: unknown;
      }
    `;
    const breakCheck = checkLockfile(lockV1, parseSchemaFromSource(v1Breaking));
    expect(breakCheck.status).toBe("breaking");
    expect(breakCheck.diff.breaking.some((b) => b.includes("in_progress"))).toBe(true);
    expect(breakCheck.diff.breaking.some((b) => b.includes("Dropped full-text index"))).toBe(true);
    expect(breakCheck.diff.breaking.some((b) => b.includes("Dropped composite index"))).toBe(true);
    expect(breakCheck.diff.breaking.some((b) => b.includes("Changed syncGroups"))).toBe(true);
    expect(breakCheck.diff.breaking.some((b) => b.includes("Made optional field"))).toBe(true);

    // Bumping `export const schemaVersion = 2` makes the intentional breaking change compatible!
    const v2Intentional = `export const schemaVersion = 2;\n${v1Breaking}`;
    const v2Check = checkLockfile(lockV1, parseSchemaFromSource(v2Intentional));
    expect(v2Check.status).toBe("needs-update");
    expect(v2Check.diff.compatible).toBe(true);
  }, 20_000);

  test("CLI `syncbase lock` + `--check` + `syncbase diff` work end-to-end on plain TypeScript models", async () => {
    const tmpDir = mkdtempSync(path.join(os.tmpdir(), "syncbase-lock-cli-"));
    try {
      const modelsFile = path.join(tmpDir, "models.ts");
      const lockFile = path.join(tmpDir, "syncbase.lock.json");

      writeFileSync(
        modelsFile,
        `
        export type State = "open" | "closed";
        @model({ name: "Bug", loadStrategy: "partial", syncGroups: (b: Bug) => [\`team:\${b.teamId}\`] })
        export class Bug {
          @field({ indexed: true }) accessor teamId = "";
          @field() accessor state: State = "open";
        }
        `,
        "utf8",
      );

      // 1. Generate lockfile directly from models.ts
      expect(await runCli(["lock", modelsFile, "--out", lockFile])).toBe(0);
      const saved = readLockfile(lockFile);
      expect(saved.lockfileVersion).toBe(1);
      expect(saved.source).toBe("models.ts");
      expect(saved.ir.models[0]?.fields.find((f) => f.name === "state")?.enumValues).toEqual([
        "open",
        "closed",
      ]);

      // 2. `--check` passes while lockfile matches models.ts
      expect(await runCli(["lock", modelsFile, "--out", lockFile, "--check"])).toBe(0);

      // 3. Remove an enum value without bumping schemaVersion -> both `lock --check` and `diff` fail!
      writeFileSync(
        modelsFile,
        `
        export type State = "open";
        @model({ name: "Bug", loadStrategy: "partial", syncGroups: (b: Bug) => [\`team:\${b.teamId}\`] })
        export class Bug {
          @field({ indexed: true }) accessor teamId = "";
          @field() accessor state: State = "open";
        }
        `,
        "utf8",
      );
      expect(await runCli(["lock", modelsFile, "--out", lockFile, "--check"])).toBe(1);
      expect(await runCli(["diff", lockFile, modelsFile])).toBe(1);

      // 4. Write updated lockfile after bumping version -> passes!
      writeFileSync(
        modelsFile,
        `
        export const schemaVersion = 2;
        export type State = "open";
        @model({ name: "Bug", loadStrategy: "partial", syncGroups: (b: Bug) => [\`team:\${b.teamId}\`] })
        export class Bug {
          @field({ indexed: true }) accessor teamId = "";
          @field() accessor state: State = "open";
        }
        `,
        "utf8",
      );
      expect(await runCli(["lock", modelsFile, "--out", lockFile])).toBe(0);
      expect(readLockfile(lockFile).schemaVersion).toBe(2);
      expect(await runCli(["lock", modelsFile, "--out", lockFile, "--check"])).toBe(0);
    } finally {
      rmSync(tmpDir, { recursive: true, force: true });
    }
  }, 30_000);
});
