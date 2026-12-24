import { expect, test } from "bun:test";
import { PnCounterDoc, type CrdtFieldState, type RustWasmModule } from "@syncbase/client";
import { loadSyncbaseWasm } from "@syncbase/wasm";
import * as Y from "yjs";
import { ScriptedServer } from "../../client/test/scripted-server.ts";
import { inspectCrdt } from "../src/app/lib/crdt.ts";
import { openWorkspace } from "../src/app/lib/workspace-sync.ts";
import { formatRows, parseRows } from "../src/shared/rows.ts";
import { parseSchema } from "../src/shared/schema.ts";
import { rid } from "../../client/test/rid.ts";

function field<T extends ReturnType<typeof inspectCrdt>["kind"]>(kind: T, state?: CrdtFieldState) {
  const doc = inspectCrdt(kind, state);
  expect(doc.kind).toBe(kind);
  return doc as Extract<typeof doc, { kind: T }>;
}
const tail = (...updates: Uint8Array[]) => ({ checkpoint: new Uint8Array(), updates: updates.map((bytes, i) => ({ seq: i + 1, bytes })) });

test("field editors merge checkpoints and tails, including negative increments, removals and fractional moves", () => {
  const checkpoint = new PnCounterDoc().increment("phone", 7);
  const update = field("pn_counter").increment("desktop", -2);
  expect(field("pn_counter", { ...tail(update, update), checkpoint }).value).toBe(5);

  const add = field("lww_set").add("alpha");
  const remove = field("lww_set", tail(add)).remove("alpha");
  const beta = field("lww_set").add("beta");
  expect(field("lww_set", tail(remove, beta, add)).items).toEqual(["beta"]);

  const first = field("fractional_order").append("z");
  const second = field("fractional_order", tail(first)).append("a");
  expect(field("fractional_order", tail(first, second)).items).toEqual(["z", "a"]);
  const moved = field("fractional_order", tail(first, second)).append("z");
  expect(field("fractional_order", tail(moved, second)).items).toEqual(["a", "z"]);
});

test("Y.Text edits are incremental and survive both dashboard export formats", () => {
  const doc = new Y.Doc();
  doc.getText("body").insert(0, "Draft");
  const checkpoint = Y.encodeStateAsUpdate(doc);
  const bytes = field("yrs", { checkpoint, updates: [] }).edit("Published");
  Y.applyUpdate(doc, bytes);
  expect(doc.getText("body").toString()).toBe("Published");
  doc.getText("body").delete(0, 9);
  expect(field("yrs", tail(Y.encodeStateAsUpdate(doc))).value).toBe("");
  const map = new Y.Doc();
  map.getMap("settings").set("mode", "compact");
  expect(inspectCrdt("yrs", tail(Y.encodeStateAsUpdate(map)))).toEqual({ kind: "metadata", roots: ["settings"] });
  const row = { updatedSeq: 2, deletedAt: null, syncGroups: [], fields: {
    body: { kind: "crdt" as const, seq: 2, value: { ...tail(bytes), checkpoint } },
  } };
  for (const csv of [true, false]) {
    const text = formatRows([{ model: "Doc", id: "a,b", fields: {}, row, syncGroups: [] }], csv);
    const ops = parseRows(text, csv);
    expect(ops.map(o => o.op)).toEqual(["put", "crdtCheckpoint", "crdtUpdate"]);
    expect(ops[1]).toMatchObject({ id: "a,b", checkpoint });
    expect(ops[2]).toMatchObject({ update: bytes });
  }
});

test("runtime descriptors drive live WASM rows and counts; only server verdicts settle optimistic writes", async () => {
  const schema = parseSchema({ models: {
    Ticket: { fields: [{ name: "rank", fieldType: "number", indexed: true }] },
    History: { loadStrategy: "partial", fields: [] },
  } });
  const server = new ScriptedServer(await loadSyncbaseWasm() as unknown as RustWasmModule, schema);
  const transport = server.transport();
  const connected = Promise.withResolvers<void>();
  const session = openWorkspace({ projectId: "p", workspaceId: "w", schemaVersion: 3, schema, impersonateUserId: "" }, transport, s => {
    if (s.syncError) connected.reject(Error(s.syncError));
    if (s.connection === "connected") connected.resolve();
  });
  const client = session.client;
  const spec = { model: "Ticket" };
  const key = { ...spec, id: rid("42") };
  try {
    await connected.promise;
    const rows = client.subscribe({ mode: "rows", spec });
    const count = client.subscribe({ mode: "count", spec });
    const sent = transport.sendMutations.bind(transport);
    let submitted = Promise.withResolvers<void>();
    transport.sendMutations = async m => { await sent(m); submitted.resolve(); };
    const put = session.mutate([{ ...key, op: "put", fields: { rank: 7 }, syncGroups: [] }]);
    await submitted.promise;
    await client.sync();
    expect(client.result(rows)?.ids).toEqual([rid("42")]);
    expect(client.result(count)?.count).toBe(1);
    server.process();
    await put;
    submitted = Promise.withResolvers<void>();
    const edit = session.mutate([{ ...key, op: "patch", fields: { rank: 9 } }]);
    await submitted.promise;
    await client.sync();
    expect(client.row("Ticket", rid("42"))?.fields.rank?.value).toBe(9);
    server.process(() => "reject");
    await expect(edit).rejects.toThrow("denied");
    expect(client.row("Ticket", rid("42"))?.fields.rank?.value).toBe(7);
    expect(transport.calls.query).toBe(0);
  } finally { session.close(); }
  expect(transport.connected).toBe(false);
});
