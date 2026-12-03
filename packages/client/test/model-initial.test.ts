/**
 * A field a row lacks shows the class's initializer (RFC 0004: a store on the host's cache
 * hydrates instances from exact rows). Two decorated classes share one module here on purpose:
 * Bun runs `accessor` `init` hooks with the module's last decorated class's field names, which
 * once made such a field show what the instance was created with.
 */
import { expect, test } from "bun:test";
import { autorun } from "@syncbase/reactive";
import { Model, field, model } from "../src/index.ts";
import type { RowState } from "../src/types.ts";

@model({ name: "Ticket" })
class Ticket extends Model {
  @field() accessor title = "untitled";
  @field() accessor status = "todo";
  @field({ type: "number" }) accessor prio = 7;
}

@model({ name: "Reply" })
class Reply extends Model {
  @field() accessor ticketId = "";
  @field() accessor text = "none";
}

const row = (fields: Record<string, unknown>): RowState =>
  ({
    fields: Object.fromEntries(
      Object.entries(fields).map(([k, v]) => [
        k,
        { seq: 1, kind: "scalar", value: v },
      ]),
    ),
    syncGroups: [],
  }) as unknown as RowState;

for (const observed of [false, true]) {
  test(`a field the exact row lacks shows the initializer, not the created value (${observed ? "observed" : "unobserved"})`, () => {
    const t = new Ticket(null, { title: "made", status: "done", prio: 1 });
    const stop = observed
      ? autorun(() => void [t.title, t.status, t.prio])
      : () => {};
    t._hydrateFromRow(row({ prio: 2 }), false, true);
    expect([t.title, t.status, t.prio]).toEqual(["untitled", "todo", 2]);
    stop();
    const r = new Reply(null, { text: "hi" });
    r._hydrateFromRow(row({ ticketId: "t1" }), false, true);
    expect([r.ticketId, r.text]).toEqual(["t1", "none"]);
  });
}
