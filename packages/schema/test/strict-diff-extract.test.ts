import { describe, expect, test } from "bun:test";
import {
  Model,
  PnCounterCrdtCodec,
  belongsTo,
  crdtField,
  field,
  hasMany,
  model,
} from "@syncbase/client";
import {
  compileSchemaToIR,
  defineSchema,
  diffSchemaIR,
  extractSchemaIRFromModels,
  f,
  m,
} from "../src/index.ts";

describe("Stricter diffSchemaIR checks & TS @model SchemaIR extraction", () => {
  test("diffSchemaIR catches removed enum values, dropped indexes, dropped composite/fullText indexes, and changed syncGroups", () => {
    const prev = compileSchemaToIR(
      defineSchema({
        version: 1,
        models: {
          Issue: m.model({
            loadStrategy: "partial",
            syncGroups: ["team:{teamId}"],
            fields: {
              teamId: f.string().indexed(),
              title: f.string().fullText(),
              status: f.enum(["todo", "in_progress", "done"]).indexed(),
              assignee: f.string().optional(),
            },
            indexes: [{ name: "team_status", fields: ["teamId", "status"] }],
          }),
        },
      }),
    );

    const nextBreaking = compileSchemaToIR(
      defineSchema({
        version: 1,
        models: {
          Issue: m.model({
            loadStrategy: "partial",
            syncGroups: ["org:{teamId}"],
            fields: {
              teamId: f.string(), // dropped index!
              title: f.string(), // dropped fullText!
              status: f.enum(["todo", "done"]).indexed(), // removed enum value 'in_progress'!
              assignee: f.string(), // optional -> required!
            },
            indexes: [], // dropped composite index!
          }),
        },
      }),
    );

    const diff = diffSchemaIR(prev, nextBreaking);
    expect(diff.compatible).toBe(false);
    expect(diff.breaking.some((b) => b.includes("syncGroups"))).toBe(true);
    expect(diff.breaking.some((b) => b.includes("Dropped index on 'Issue.teamId'"))).toBe(true);
    expect(diff.breaking.some((b) => b.includes("Dropped full-text index on 'Issue.title'"))).toBe(true);
    expect(diff.breaking.some((b) => b.includes("Removed enum value(s) [in_progress]"))).toBe(true);
    expect(diff.breaking.some((b) => b.includes("Dropped composite index 'Issue.team_status'"))).toBe(true);
    expect(diff.breaking.some((b) => b.includes("Made optional field 'Issue.assignee' required"))).toBe(true);

    // Purely additive changes (new enum value + new index) stay compatible on same version!
    const nextAdditive = compileSchemaToIR(
      defineSchema({
        version: 1,
        models: {
          Issue: m.model({
            loadStrategy: "partial",
            syncGroups: ["team:{teamId}"],
            fields: {
              teamId: f.string().indexed(),
              title: f.string().fullText(),
              status: f.enum(["todo", "in_progress", "done", "cancelled"]).indexed(),
              assignee: f.string().optional().indexed(),
            },
            indexes: [
              { name: "team_status", fields: ["teamId", "status"] },
              { name: "team_assignee", fields: ["teamId", "assignee"] },
            ],
          }),
        },
      }),
    );

    const addDiff = diffSchemaIR(prev, nextAdditive);
    expect(addDiff.compatible).toBe(true);
    expect(addDiff.breaking).toHaveLength(0);
    expect(addDiff.additive.some((a) => a.includes("cancelled"))).toBe(true);
    expect(addDiff.additive.some((a) => a.includes("team_assignee"))).toBe(true);
  });

  test("extractSchemaIRFromModels extracts canonical SchemaIR directly from TS @model decorator classes", () => {
    @model({ name: "Workspace", loadStrategy: "instant", syncGroupTemplates: ["ws:{id}"] })
    class Workspace extends Model {
      @field() accessor name = "";
      @hasMany(() => Task, { foreignKey: "workspaceId", load: "partial" }) accessor tasks!: any;
    }

    @model({
      name: "Task",
      loadStrategy: "partial",
      syncGroupTemplates: ["ws:{workspaceId}"],
      indexes: [{ name: "ws_priority", fields: ["workspaceId", "priority"] }],
    })
    class Task extends Model {
      @field({ indexed: true }) accessor workspaceId = "";
      @field({ fullText: true }) accessor title = "";
      @field({ indexed: true, enumValues: ["low", "medium", "high"] }) accessor priority = "medium";
      @belongsTo(() => Workspace, { foreignKey: "workspaceId" }) accessor workspace: Workspace | undefined = undefined;
      @crdtField(PnCounterCrdtCodec) accessor votes!: any;
    }

    const ir = extractSchemaIRFromModels([Workspace, Task], { version: 1 });
    expect(ir.models.map((x) => x.name)).toEqual(["Workspace", "Task"]);
    const taskIr = ir.models.find((x) => x.name === "Task")!;
    expect(taskIr.syncGroups).toEqual(["ws:{workspaceId}"]);
    expect(taskIr.indexes).toEqual([{ name: "ws_priority", fields: ["workspaceId", "priority"] }]);
    expect(taskIr.fields.find((x) => x.name === "title")?.fullText).toBe(true);
    expect(taskIr.fields.find((x) => x.name === "priority")?.enumValues).toEqual([
      "low",
      "medium",
      "high",
    ]);
    expect(taskIr.crdtFields).toEqual([{ name: "votes", codec: "pn_counter" }]);

    // Diffing against itself is 100% compatible with zero changes
    const selfDiff = diffSchemaIR(ir, ir);
    expect(selfDiff.compatible).toBe(true);
    expect(selfDiff.breaking).toHaveLength(0);
  });
});
