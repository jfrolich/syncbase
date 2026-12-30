import { expect, test } from "bun:test";
import { compileSchemaToIR, defineSchema, diffSchemaIR, f, m, schemaIRToDescriptor, createLockfile } from "../src/index.ts";

test("source defaults survive schema compilation and changing a source breaks compatibility", () => {
  const scope = { kind: "session", parent: "Team", foreignKey: "teamId" };
  const Team = m.model({ fields: { name: f.string() } });
  const Message = m.model({ scope, fields: { teamId: f.string().indexed() } });
  const Doc = m.model({ syncMode: "query-only", fields: { title: f.string() } });
  expect(Message.loadStrategy).toBe("partial");
  expect(Doc.loadStrategy).toBe("explicit");
  const Secret = m.model({ scope, syncMode: "server-only", fields: { teamId: f.string().indexed() } });
  expect(Secret).toMatchObject({ scope, loadStrategy: "explicit" });
  expect(() => m.model({ syncMode: "server-only", loadStrategy: "instant", fields: {} })).toThrow("clients never load it");
  const compile = (parent: string) => compileSchemaToIR(defineSchema({ version: 1, models: {
    Team, Message, Doc, Secret, Other: Team, Reply: m.model({ scope: { ...scope, parent }, fields: Message.fields }),
  } }));
  expect(() => compile("Other")).toThrow("one workspace parent");
  const ir = compile("Team");
  const descriptor = schemaIRToDescriptor(ir);
  expect(descriptor.models.Message?.scope).toEqual(scope);
  expect(descriptor.models.Doc?.syncMode).toBe("query-only");
  expect(descriptor.models.Secret).toMatchObject({ scope, syncMode: "server-only" });
  const other = compileSchemaToIR(defineSchema({ version: 2, models: { Team, Message, Secret, Other: Team, Reply: Message,
    Doc: m.model({ fields: Doc.fields, loadStrategy: "explicit" }) } }));
  expect(diffSchemaIR(ir, other).breaking).toContain("Changed scope or syncMode on 'Doc'");
  // Loading a scope in parts moves no rows.
  const parts = structuredClone(ir);
  parts.models.find((x) => x.name === "Message")!.scope!.load = "partial";
  expect(diffSchemaIR(ir, parts).breaking).toEqual([]);
  expect(() => m.model({ scope: { ...scope, load: "partial" }, syncMode: "server-only", fields: {} })).toThrow("load \"partial\"");
  const opts = { source: "schema.ts" };
  expect(createLockfile(ir, opts).schemaHash).not.toBe(createLockfile(other, opts).schemaHash);
});
