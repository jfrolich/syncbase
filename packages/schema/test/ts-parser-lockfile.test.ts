import { describe, expect, test } from "bun:test";
import { mkdtempSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import os from "node:os";
import path from "node:path";
import {
  Model,
  type ModelSchema,
  type RustWasmModule,
  SyncedStore,
  buildSchemaDescriptor,
  createInProcessHost,
  field,
  model,
} from "@syncbase/client";
import { partialQuerySpec } from "../../runtime/src/index.ts";
import { loadSyncbaseWasm } from "../../wasm/src/index.ts";
import { runCli } from "../../cli/src/index.ts";
import {
  checkLockfile,
  compileSchemaToIR,
  createLockfile,
  defineSchema,
  extractSchemaIRFromModels,
  f,
  generateTargets,
  m,
  parseSchemaFromSource,
  parseSchemaFromTypeScript,
  readLockfile,
  schemaIRToDescriptor,
  writeLockfile,
} from "../src/index.ts";
import { MODELS as PARITY_MODELS } from "./fixtures/descriptor-parity-models.ts";
import { MODELS as UNTYPED_MODELS, Project, Run } from "./fixtures/untyped-models.ts";
import { rid } from "../../client/test/rid.ts";

const REPO_ROOT = path.resolve(import.meta.dir, "../../..");

describe("Static TypeScript schema parser & syncbase.lock.json lockfile", () => {
  test("parses all real example app models.ts files directly without a separate defineSchema DSL", async () => {
    const [linearIr, orchIr, canvasIr, docsIr, sheetIr] = await Promise.all([
      parseSchemaFromTypeScript(path.join(REPO_ROOT, "examples/linear/src/shared/models.ts")),
      parseSchemaFromTypeScript(path.join(REPO_ROOT, "examples/agent-orchestrator/src/shared/models.ts")),
      parseSchemaFromTypeScript(path.join(REPO_ROOT, "examples/canvas/src/shared/models.ts")),
      parseSchemaFromTypeScript(path.join(REPO_ROOT, "examples/docs/src/shared/models.ts")),
      parseSchemaFromTypeScript(path.join(REPO_ROOT, "examples/spreadsheet/src/shared/models.ts")),
    ]);

    // 1. examples/linear/src/shared/models.ts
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
    expect(moveCmd.payload.find((p) => p.name === "sortKey")?.optional).toBe(true);

    // 2. examples/agent-orchestrator/src/shared/models.ts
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

    // 3. examples/canvas/src/shared/models.ts
    expect(canvasIr.models.map((m) => m.name)).toEqual(["Board", "CanvasNode", "Connector"]);

    // 4. examples/docs/src/shared/models.ts
    expect(docsIr.models.map((m) => m.name)).toEqual(["Space", "DocPage", "DocComment"]);

    // 5. examples/spreadsheet/src/shared/models.ts
    expect(sheetIr.models.map((m) => m.name)).toEqual(["Workbook", "BudgetRow", "RowComment"]);

    // And the TS-parsed IR feeds Swift, Kotlin, and Rust codegen directly!
    const generated = generateTargets(linearIr, ["swift", "kotlin", "rust"]);
    expect(generated["swift/Models.swift"]).toContain("class Issue");
    expect(generated["kotlin/Models.kt"]).toContain("class Issue");
    expect(generated["rust/schema.rs"]).toContain("Issue");
  }, 20_000);

  test("extracts optionality, fullText, composite indexes, built-in CRDTs, and detects breaking lockfile drift", async () => {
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

    const irV1 = await parseSchemaFromSource(v1Source);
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
    expect(checkLockfile(lockV1, await parseSchemaFromSource(v1Source)).status).toBe("up-to-date");

    // Additive enum value + new field -> needs-update (compatible!)
    const v1Additive = v1Source.replace(
      `"todo" | "in_progress" | "done"`,
      `"todo" | "in_progress" | "done" | "archived"`,
    );
    const addCheck = checkLockfile(lockV1, await parseSchemaFromSource(v1Additive));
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
    const breakCheck = checkLockfile(lockV1, await parseSchemaFromSource(v1Breaking));
    expect(breakCheck.status).toBe("breaking");
    expect(breakCheck.diff.breaking.some((b) => b.includes("in_progress"))).toBe(true);
    expect(breakCheck.diff.breaking.some((b) => b.includes("Dropped full-text index"))).toBe(true);
    expect(breakCheck.diff.breaking.some((b) => b.includes("Dropped composite index"))).toBe(true);
    expect(breakCheck.diff.breaking.some((b) => b.includes("Changed syncGroups"))).toBe(true);
    expect(breakCheck.diff.breaking.some((b) => b.includes("Made optional field"))).toBe(true);

    // Bumping `export const schemaVersion = 2` makes the intentional breaking change compatible!
    const v2Intentional = `export const schemaVersion = 2;\n${v1Breaking}`;
    const v2Check = checkLockfile(lockV1, await parseSchemaFromSource(v2Intentional));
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

  test("a lockfile gives the schema descriptor the decorators declare", async () => {
    const fixture = path.join(import.meta.dir, "fixtures/descriptor-parity-models.ts");
    const tmpDir = mkdtempSync(path.join(os.tmpdir(), "syncbase-lock-parity-"));
    try {
      const lockFile = path.join(tmpDir, "syncbase.lock.json");
      writeLockfile(lockFile, createLockfile(await parseSchemaFromTypeScript(fixture), { source: fixture }));
      const fromLockfile = schemaIRToDescriptor(readLockfile(lockFile).ir);

      const doc: ModelSchema = {
        name: "Doc",
        loadStrategy: "partial",
        fields: [
          { name: "teamId", fieldType: "string", indexed: true, lazy: false },
          { name: "kind", fieldType: "string", indexed: true, lazy: false },
          { name: "title", fieldType: "string", indexed: false, lazy: false, fullText: true },
          { name: "body", fieldType: "string", indexed: false, lazy: true },
          { name: "rank", fieldType: "number", indexed: true, lazy: false },
          { name: "archived", fieldType: "boolean", indexed: false, lazy: false },
          { name: "labels", fieldType: "json", indexed: false, lazy: true },
          { name: "thumbnail", fieldType: "bytes", indexed: false, lazy: false },
          { name: "ownerTeamId", fieldType: "string", indexed: false, lazy: false },
          { name: "content", fieldType: "crdt", indexed: false, lazy: true, crdtCodec: "yrs" },
          { name: "summary", fieldType: "crdt", indexed: false, lazy: false, crdtCodec: "yrs" },
          { name: "votes", fieldType: "crdt", indexed: false, lazy: true, crdtCodec: "pn_counter" },
          { name: "custom", fieldType: "crdt", indexed: false, lazy: true, crdtCodec: "automerge" },
        ],
        indexes: [{ name: "team_kind", fields: ["teamId", "kind"] }],
        allowedSyncGroupPrefixes: ["team:"],
      };
      expect(fromLockfile.models.Doc).toEqual(doc);
      expect(fromLockfile.models.Team!.allowedSyncGroupPrefixes).toEqual(["team:", "org:"]);
      expect(Object.fromEntries(Object.values(fromLockfile.models).map((x) => [x.name, x.loadStrategy]))).toEqual({
        Team: "instant",
        Doc: "partial",
        Draft: "local",
        Archive: "explicit",
        Stub: "placeholder",
        Unnamed: "instant",
      });

      // The same descriptor whichever way the classes are read: by the type checker, or at runtime.
      const fromDecorators = buildSchemaDescriptor(PARITY_MODELS);
      expect(fromLockfile).toEqual(fromDecorators);
      expect(schemaIRToDescriptor(extractSchemaIRFromModels(PARITY_MODELS))).toEqual(fromDecorators);
    } finally {
      rmSync(tmpDir, { recursive: true, force: true });
    }
  }, 20_000);

  test("generated TypeScript models declare what the schema says, and no codec that is not built in", async () => {
    const ir = compileSchemaToIR(
      defineSchema({
        version: 1,
        models: {
          Clip: m.model({
            loadStrategy: "local",
            allowedSyncGroupPrefixes: ["user:"],
            fields: {
              title: f.string().indexed(),
              transcript: f.string().lazy(),
              waveform: f.bytes(),
              plays: f.int(),
            },
            crdt: { notes: f.crdt("yjs", { lazy: false }), order: f.crdt("fractional_order") },
          }),
        },
      }),
    );
    // In the workspace, so the generated file's imports resolve.
    const tmpDir = mkdtempSync(path.join(import.meta.dir, ".tmp-codegen-parity-"));
    try {
      const generated = path.join(tmpDir, "models.ts");
      writeFileSync(generated, generateTargets(ir, ["ts"])["ts/models.ts"]!, "utf8");
      const clip = schemaIRToDescriptor(await parseSchemaFromTypeScript(generated)).models.Clip!;
      expect(clip).toEqual(schemaIRToDescriptor(ir).models.Clip!);
      expect(clip.fields.map((x) => [x.name, x.fieldType, x.lazy])).toEqual([
        ["title", "string", false],
        ["transcript", "string", true],
        ["waveform", "bytes", false],
        ["plays", "number", false],
        ["notes", "crdt", false],
        ["order", "crdt", true],
      ]);
    } finally {
      rmSync(tmpDir, { recursive: true, force: true });
    }

    const custom = await parseSchemaFromTypeScript(path.join(import.meta.dir, "fixtures/descriptor-parity-models.ts"));
    for (const target of ["ts", "swift", "kotlin"] as const) {
      expect(() => generateTargets(custom, [target])).toThrow("'Doc.custom': its CRDT codec 'automerge' is not built in");
    }
  }, 20_000);

  test("a hasMany needs its foreign key on the target model, indexed", async () => {
    const source = (issueBody: string, target = "Issue") => `
      @model({ name: "Team" })
      export class Team {
        @hasMany(() => ${target}, { foreignKey: "teamId" }) accessor issues!: unknown;
      }
      @model({ name: "Issue" })
      export class Issue { ${issueBody} }
    `;
    await expect(parseSchemaFromSource(source(`@field() accessor title = "";`))).rejects.toThrow(
      "Relation 'Team.issues' references missing foreignKey 'Issue.teamId'",
    );
    await expect(parseSchemaFromSource(source(`@field() accessor teamId = "";`))).rejects.toThrow(
      "Relation 'Team.issues' requires 'Issue.teamId' to be indexed",
    );
    await expect(parseSchemaFromSource(source(`@field({ indexed: true }) accessor teamId = "";`, "Ticket"))).rejects.toThrow(
      "Relation 'Team.issues' targets unknown model 'Ticket'",
    );
    // Indexed by the field, or by the relation that owns the key.
    const key = async (body: string) =>
      (await parseSchemaFromSource(source(body))).models.find((x) => x.name === "Issue")!.fields.find((x) => x.name === "teamId");
    expect(await key(`@field({ indexed: true }) accessor teamId = "";`)).toMatchObject({ kind: "string", indexed: true });
    expect(await key(`@belongsTo(() => Team) accessor team: unknown;`)).toMatchObject({ kind: "ref", indexed: true });
  }, 20_000);

  test("a model's scope may be a variable, and one the source does not say is an error", async () => {
    const scope = { kind: "session", parent: "Session", foreignKey: "sessionId" };
    const literal = JSON.stringify(scope);
    const parse = async (before: string, options: string) =>
      (await parseSchemaFromSource(`
        ${before}
        @model({ name: "Session" }) class Session { @field() accessor title = ""; }
        @model(${options}) class Message { @field({ indexed: true }) accessor sessionId = ""; }
      `)).models.find((x) => x.name === "Message")!.scope;
    expect(await parse(`const room = ${literal} as const;`, `{ scope: room }`)).toEqual(scope);
    expect(await parse(`const scope = ${literal};`, `{ scope }`)).toEqual(scope);
    expect(await parse(`const shared = { scope: ${literal} };`, `{ ...shared }`)).toEqual(scope);
    expect(await parse(`const options = { scope: ${literal} };`, `options`)).toEqual(scope);
    expect(await parse(`const shared = { scope: { kind: "x", parent: "X", foreignKey: "x" } };`, `{ ...shared, scope: ${literal} }`)).toEqual(scope);
    expect(await parse(`const shared = { loadStrategy: "partial" };`, `{ ...shared }`)).toBeUndefined();
    const parts = { ...scope, load: "partial" };
    expect(await parse("", `{ scope: ${JSON.stringify(parts)} }`)).toEqual(parts as never);
    for (const options of ["{ scope: room() }", "{ ...shared() }"]) {
      await expect(parse(`const room = () => (${literal}); const shared = () => ({ scope: room() });`, options)).rejects.toThrow("The scope of 'Message' must be");
    }
  }, 20_000);

  test("a store and its host take the schema and its version from the lockfile, with no `type` on a field", async () => {
    const fixture = path.join(import.meta.dir, "fixtures/untyped-models.ts");
    const tmpDir = mkdtempSync(path.join(os.tmpdir(), "syncbase-lock-client-"));
    try {
      const lockFile = path.join(tmpDir, "syncbase.lock.json");
      expect(await runCli(["lock", fixture, "--out", lockFile])).toBe(0);
      // As `import lockfile from "./syncbase.lock.json"` gives it.
      const lockfile = JSON.parse(readFileSync(lockFile, "utf8"));

      const wasm = (await loadSyncbaseWasm()) as unknown as RustWasmModule;
      const host = createInProcessHost({ models: UNTYPED_MODELS, lockfile, wasm, opfsOptions: { getOpfsRoot: async () => null } });
      const store = new SyncedStore({ userId: "u", models: UNTYPED_MODELS, lockfile, host, syncGroups: ["proj:p1"] });

      // The types the checker read; the decorators infer the same ones from the initializers.
      const types = (schema: typeof store.schema) => Object.fromEntries(schema.models.Run!.fields.map((x) => [x.name, x.fieldType]));
      expect(types(store.schema)).toEqual({
        projectId: "string",
        status: "string",
        tokensUsed: "number",
        cancelled: "boolean",
        tags: "json",
      });
      expect(types(buildSchemaDescriptor(UNTYPED_MODELS))).toEqual(types(store.schema));
      expect(store.schemaVersion).toBe(3);
      expect(host.host.opfsHost).toBeNull();
      // A server's slice of an indexed number field is keyed by the number, not by its text.
      expect(partialQuerySpec(store.schema, "Run", "tokensUsed", "1200").filter).toEqual({ type: "eq", field: "tokensUsed", value: 1200 });

      // The host opened its engine at the lockfile's version: a store of that version connects and reads.
      await store.create(Project, { name: "Apollo" }, { id: rid("p1") }).save();
      await store.create(Run, { projectId: "p1", tokensUsed: 1200, tags: ["nightly"] }, { id: rid("r1") }).save();
      await store.create(Run, { projectId: "p1", tokensUsed: 7 }, { id: rid("r2") }).save();
      const read = async <T,>(f: () => T): Promise<T> => {
        f();
        for (let i = 0; i < 3; i++) {
          await host.settled();
          await store.settled();
        }
        return f();
      };
      expect((await read(() => store.query(Run).whereRange("tokensUsed", { gte: 100 }).all())).map((r) => [r.id, r.tags])).toEqual([
        [rid("r1"), ["nightly"]],
      ]);
      expect(host.host.opfsHost!.schemaVersion).toBe(3);
      store.dispose();
      host.host.dispose();

      // A version beside the lockfile's is a contradiction, and a class changed since `syncbase lock` is stale.
      const blank = () => createInProcessHost({ models: UNTYPED_MODELS, lockfile, wasm, opfsOptions: { getOpfsRoot: async () => null } });
      expect(() => new SyncedStore({ userId: "u", models: UNTYPED_MODELS, lockfile, schemaVersion: 4, host: blank() })).toThrow(
        "schemaVersion 4 is not the lockfile's (3)",
      );
      @model({ name: "Run", loadStrategy: "instant" })
      class RunWithCost extends Model {
        @field({ indexed: true }) accessor projectId = "";
        @field() accessor status = "queued";
        @field({ indexed: true }) accessor tokensUsed = 0;
        @field() accessor cancelled = false;
        @field() accessor tags: string[] = [];
        @field() accessor costCents = 0;
      }
      expect(() => new SyncedStore({ userId: "u", models: [Project, RunWithCost], lockfile, host: blank() })).toThrow(
        "Model 'Run' changed since syncbase.lock.json was written (the lockfile lacks the field 'costCents'). Run 'syncbase lock'.",
      );
      @model({ name: "Run", loadStrategy: "instant" })
      class RunIndexedStatus extends Model {
        @field({ indexed: true }) accessor projectId = "";
        @field({ indexed: true }) accessor status = "queued";
        @field({ indexed: true }) accessor tokensUsed = 0;
        @field() accessor cancelled = false;
        @field() accessor tags: string[] = [];
      }
      expect(() => createInProcessHost({ models: [Project, RunIndexedStatus], lockfile, wasm })).toThrow(
        "'status' is indexed, in the lockfile it is not",
      );
    } finally {
      rmSync(tmpDir, { recursive: true, force: true });
    }
  }, 30_000);
});
