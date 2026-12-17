import type { MutationOp, ScalarValue } from "@syncbase/client";
import { z } from "zod";
import { identifier, label } from "./schema.ts";
import type { ImportRow } from "./types.ts";

const columns = ["model", "id", "fields", "syncGroups", "row"];
function csvLine(values: string[]) { return values.map(value => `"${value.replaceAll('"', '""')}"`).join(","); }
function parseCsv(input: string) {
  const rows: string[][] = [];
  let quoted = false, value = "", line: string[] = [];
  for (let i = 0; i <= input.length; i++) {
    const ch = input[i] ?? "\n";
    if (ch === '"') {
      if (quoted && input[i + 1] === '"') { value += '"'; i++; }
      else quoted = !quoted;
    } else if (!quoted && (ch === "," || ch === "\n" || ch === "\r")) {
      line.push(value);
      value = "";
      if (ch !== ",") {
        if (line.length > 1 || line[0]) rows.push(line);
        line = [];
      }
    } else value += ch;
  }
  const header = rows.shift();
  if (quoted || !header || !columns.slice(0, 3).every(k => header.includes(k))) throw new SyntaxError("Invalid CSV header or quoting");
  return rows.map(line => {
    if (line.length !== header.length) throw new SyntaxError("Incorrect CSV column count");
    return Object.fromEntries(header.map((key, i) => [key, ["fields", "syncGroups", "row"].includes(key) ? JSON.parse(line[i]!) : line[i]]));
  });
}

export function formatRows(rows: ImportRow[], csv: boolean) {
  const json = (value: unknown) => JSON.stringify(value, (_, v) => v instanceof Uint8Array ? { __u8: Array.from(v) } : v);
  if (!csv) return json({ rows });
  const lines = rows.map(r => csvLine([r.model, r.id, json(r.fields), json(r.syncGroups), json(r.row ?? null)]));
  return [csvLine(columns), ...lines].join("\r\n");
}
const bytes = z.object({ __u8: z.array(z.int().min(0).max(255)) }).transform(v => new Uint8Array(v.__u8));
const rowInput = z.object({
  model: identifier, id: z.string().min(1), fields: z.record(identifier, z.unknown()), syncGroups: z.array(label).default([]),
  row: z.object({ fields: z.record(identifier, z.discriminatedUnion("kind", [
    z.object({ kind: z.literal("scalar") }),
    z.object({ kind: z.literal("crdt"), value: z.object({ checkpoint: bytes, updates: z.array(z.object({ bytes })) }) }),
  ])) }).nullish(),
});
export function parseRows(text: string, csv: boolean) {
  const input = csv ? parseCsv(text) : JSON.parse(text);
  const rows = z.array(rowInput).parse(Array.isArray(input) ? input : input?.rows);
  const ops: MutationOp[] = [];
  for (const { model, id: key, syncGroups, fields, row } of rows) {
    ops.push({ op: "put", model, id: key, fields: fields as Record<string, ScalarValue>, syncGroups });
    for (const [field, state] of Object.entries(row?.fields ?? {})) {
      if (state.kind !== "crdt") continue;
      const { checkpoint, updates } = state.value;
      if (checkpoint.length) ops.push({ op: "crdtCheckpoint", model, id: key, field, checkpoint, coveredSeq: 0 });
      for (const { bytes } of updates) ops.push({ op: "crdtUpdate", model, id: key, field, update: bytes });
    }
  }
  return ops;
}
