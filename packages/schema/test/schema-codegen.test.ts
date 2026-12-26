import { describe, expect, test } from "bun:test";
import { mkdtempSync, rmSync, writeFileSync } from "node:fs";
import path from "node:path";
import { type RustWasmModule, SyncedStore, createInProcessHost } from "@syncbase/client";
import { loadSyncbaseWasm } from "../../wasm/src/index.ts";
import {
  cmd,
  compileSchemaToIR,
  defineSchema,
  diffSchemaIR,
  f,
  generateTargets,
  m,
} from "../src/index.ts";
import { rid } from "../../client/test/rid.ts";

const sampleSchema = defineSchema({
  version: 1,
  models: {
    Team: m.model({
      loadStrategy: "instant",
      fields: {
        name: f.string(),
        slug: f.string().indexed(),
      },
      hasMany: {
        issues: { target: "Issue", foreignKey: "teamId" },
      },
      crdt: {
        boardOrder: f.crdt("fractional_order"),
      },
    }),
    Issue: m.model({
      loadStrategy: "partial",
      syncGroups: ["team:{teamId}"],
      fields: {
        title: f.string(),
        status: f.enum(["todo", "in_progress", "done"]).default("todo"),
        votes: f.int().default(0),
        teamId: f.ref("Team"),
      },
      crdt: {
        reactions: f.crdt("pn_counter"),
        labels: f.crdt("lww_set"),
      },
    }),
  },
  commands: {
    upvoteIssue: cmd.for("Issue", {
      payload: { delta: f.int() },
      op: cmd.increment("votes", "delta"),
    }),
    setStatus: cmd.for("Issue", {
      payload: { status: f.string() },
      op: cmd.set("status", "status"),
    }),
  },
});

describe("@syncbase/schema declarative IR & multi-target codegen", () => {
  test("compiles to canonical SchemaIR, validates references, and detects breaking changes", () => {
    const ir = compileSchemaToIR(sampleSchema);
    expect(ir.schemaVersion).toBe(1);
    expect(ir.schemaHash).toMatch(/^[0-9a-f]{8}$/);
    expect(ir.models.map((x) => x.name)).toEqual(["Team", "Issue"]);
    expect(ir.commands.map((x) => x.name)).toEqual(["upvoteIssue", "setStatus"]);

    // Breaking change without bumping version must be flagged incompatible
    const broken = compileSchemaToIR(
      defineSchema({
        version: 1,
        models: {
          Team: m.model({ fields: { name: f.string() } }),
        },
      }),
    );
    const diff = diffSchemaIR(ir, broken);
    expect(diff.compatible).toBe(false);
    expect(diff.breaking.some((b) => b.includes("Issue"))).toBe(true);

    // Same change WITH version bump is allowed (migration path)
    const bumped = compileSchemaToIR(
      defineSchema({
        version: 2,
        models: {
          Team: m.model({ fields: { name: f.string() } }),
        },
      }),
    );
    expect(diffSchemaIR(ir, bumped).compatible).toBe(true);

    // Validation catches unknown syncGroup template field
    expect(() =>
      compileSchemaToIR(
        defineSchema({
          version: 1,
          models: {
            Bad: m.model({
              syncGroups: ["team:{nonexistent}"],
              fields: { title: f.string() },
            }),
          },
        }),
      ),
    ).toThrow(/unknown field 'nonexistent'/);
  });

  test("emits valid Swift, Kotlin, Rust, and executable TypeScript models/CRDTs/commands", async () => {
    const ir = compileSchemaToIR(sampleSchema);
    const files = generateTargets(ir, ["ir", "ts", "swift", "kotlin", "rust"]);

    expect(files["swift/Models.swift"]).toContain("@Observable");
    expect(files["swift/Models.swift"]).toContain("public final class Issue: SyncbaseModel");
    expect(files["swift/Models.swift"]).toContain("public func upvoteIssue(delta: Int64) async throws");
    expect(files["swift/Models.swift"]).toContain("FractionalOrderHandle");

    expect(files["kotlin/Models.kt"]).toContain("class Issue(store: SyncbaseStore, id: String)");
    expect(files["kotlin/Models.kt"]).toContain("suspend fun upvoteIssue(delta: Long)");
    expect(files["kotlin/Models.kt"]).toContain("LwwSetHandle");

    expect(files["rust/schema.rs"]).toContain("pub enum ModelKind");
    expect(files["rust/schema.rs"]).toContain("SCHEMA_IR_JSON");

    // Actually write the generated TypeScript file inside workspace so `@syncbase/client` resolves and run it inside SyncedStore!
    const tmpDir = mkdtempSync(path.join(import.meta.dir, ".tmp-codegen-"));
    try {
      const tsPath = path.join(tmpDir, "models.ts");
      writeFileSync(tsPath, files["ts/models.ts"]!, "utf8");
      const gen = await import(tsPath);

      const host = createInProcessHost({
        models: gen.GENERATED_MODELS,
        commands: gen.GENERATED_COMMANDS,
        wasm: (await loadSyncbaseWasm()) as unknown as RustWasmModule,
        opfsOptions: { getOpfsRoot: async () => null },
      });
      const store = new SyncedStore({ userId: "u", models: gen.GENERATED_MODELS, host, syncGroups: [`team:${rid("eng")}`] });

      const team: any = store.create(gen.Team, { name: "Engineering", slug: "eng" }, { id: rid("eng") });
      await team.save();
      team.boardOrder.doc.moveBetween(rid("i1"), null, null);
      team.boardOrder.doc.moveBetween(rid("i2"), rid("i1"), null);
      team.boardOrder.doc.moveBetween(rid("i3"), rid("i1"), rid("i2"));
      expect(team.boardOrder.doc.orderedIds()).toEqual([rid("i1"), rid("i3"), rid("i2")]);

      const issue: any = store.create(gen.Issue, { title: "Ship cross-platform", teamId: rid("eng") }, { id: rid("i1") });
      await issue.save();
      expect(issue.syncGroups).toEqual([`team:${rid("eng")}`]);
      await team.issues.load();
      expect(team.issues.items.map((x: any) => x.id)).toEqual([rid("i1")]);

      await store.runCommand(gen.upvoteIssue, issue, { delta: 5 });
      await store.runCommand(gen.setStatus, issue, { status: "in_progress" });
      expect(issue.votes).toBe(5);
      expect(issue.status).toBe("in_progress");

      issue.reactions.doc.increment("alice", 2);
      issue.reactions.doc.increment("bob", 3);
      issue.reactions.doc.decrement("alice", 1);
      expect(issue.reactions.doc.value).toBe(4);

      issue.labels.doc.add("p0");
      issue.labels.doc.add("native");
      issue.labels.doc.remove("p0");
      expect(issue.labels.doc.values()).toEqual(["native"]);
      store.dispose();
      host.host.dispose();
    } finally {
      rmSync(tmpDir, { recursive: true, force: true });
    }
  });
});
