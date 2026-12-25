import { encodeWire, rowIdError, SYNCBASE_BINARY_MIME } from "@syncbase/client";
import { formatRows, parseRows } from "../shared/rows.ts";
import type { ImportRow, QueryCursor, QueryResult, ServerBatch } from "../shared/types.ts";
import { check, id } from "./http.ts";

/** Refuse a whole file or snapshot for one bad ID, before any of its rows is written. */
export function checkRowId(id: string) {
  const invalid = rowIdError(id);
  check(!invalid, 400, invalid);
}

type Sync = (req: Request) => Promise<Response>;
export async function exportRows(request: Request, models: string[], sync: Sync) {
  const params = new URL(request.url).searchParams;
  const modelName = params.get("model");
  check(!modelName || models.includes(modelName));
  const rows: ImportRow[] = [];
  for (const model of modelName ? [modelName] : models) {
    let after: QueryCursor | undefined;
    do {
      const res = await sync(new Request(new URL("/sync/query", request.url), { method: "POST", body: JSON.stringify({ model, limit: 500, after }) }));
      if (!res.ok) return res;
      const page = await res.json() as QueryResult;
      for (const { id, fields, row } of page.hits) rows.push({ model, id, fields, syncGroups: row?.syncGroups ?? [], row });
      after = page.hasNext ? page.nextCursor : undefined;
    } while (after);
  }
  const csv = params.get("format") === "csv";
  return new Response(formatRows(rows, csv), { headers: { "content-type": csv ? "text/csv; charset=utf-8" : "application/json" } });
}
export async function importRows(request: Request, sync: Sync) {
  const ops = parseRows(await request.text(), !!request.headers.get("content-type")?.includes("csv"));
  for (const op of ops) checkRowId(op.id);
  const mutations = ops.map((op, i) => ({ localSeq: i + 1, clientEventId: id(), op }));
  const rejected: ServerBatch["rejected"] = [];
  let imported = 0;
  for (let i = 0; i < mutations.length; i += 100) {
    const res = await sync(new Request(new URL("/sync/mutate", request.url), { method: "POST", headers: { "content-type": SYNCBASE_BINARY_MIME }, body: encodeWire({ mutations: mutations.slice(i, i + 100) }) }));
    if (!res.ok) return res;
    const batch = await res.json() as ServerBatch;
    imported += batch.events.filter(e => e.op.op === "put").length;
    rejected.push(...batch.rejected);
  }
  return Response.json({ imported, rejected });
}
