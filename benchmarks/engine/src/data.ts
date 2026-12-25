/**
 * Synthetic issues for the engine benchmark: about 1 KB per row (title of 8
 * words with full text, body of 60 words, indexed teamId / status / priority /
 * assigneeId, compound team_status index, one sync group per team), and a manual order
 * (`sortKey`, a fractional index) with the compound index examples/linear's list reads (team,
 * status, sortKey).
 *
 * Deterministic: the same `rows` always produce the same data.
 */

import { type RowKey, type RowState, type SchemaDescriptor, type ServerBatch, fractionalKeysBetween } from "../../../packages/client/src/index.ts";

export const MODEL = "Issue";
export const TEAMS = 20;
export const STATUSES = ["todo", "doing", "done", "canceled", "backlog"] as const;

export const schema = {
  models: {
    Issue: {
      name: "Issue",
      loadStrategy: "instant",
      fields: [
        { name: "title", fieldType: "string", indexed: false, lazy: false, fullText: true },
        { name: "body", fieldType: "string", indexed: false, lazy: false },
        { name: "teamId", fieldType: "string", indexed: true, lazy: false },
        { name: "status", fieldType: "string", indexed: true, lazy: false },
        { name: "priority", fieldType: "number", indexed: true, lazy: false },
        { name: "assigneeId", fieldType: "string", indexed: true, lazy: false },
        { name: "sortKey", fieldType: "string", indexed: true, lazy: false },
      ],
      indexes: [
        { name: "team_status", fields: ["teamId", "status"] },
        { name: "team_status_order", fields: ["teamId", "status", "sortKey"] },
      ],
      allowedSyncGroupPrefixes: ["team:"],
    },
  },
} as unknown as SchemaDescriptor;

export const WORDS = Array.from({ length: 4000 }, (_, i) => "w" + i.toString(36) + "x".repeat(i % 7));

export function idOf(i: number): string {
  return `00000000-0000-0000-0000-${String(i).padStart(12, "0")}`;
}

export interface IssueValues {
  title: string;
  body: string;
  teamId: string;
  status: string;
  priority: number;
  assigneeId: string;
  sortKey: string;
}

/** Field values of rows `0..rows`, generated in order from one seeded LCG. */
export function generateValues(rows: number): IssueValues[] {
  let s = 42;
  const rnd = () => (s = (s * 1664525 + 1013904223) >>> 0) / 4294967296;
  // `join` makes flat strings, as `JSON.parse` of a server response does (a
  // `+=` rope would charge flattening to whichever engine reads it first).
  const pick = (n: number) => {
    const o: string[] = [];
    for (let i = 0; i < n; i++) o.push(WORDS[Math.floor(rnd() * rnd() * WORDS.length)]!);
    return o.join(" ");
  };
  // The keys a list of `rows` items gets when built in order (`fractionalKeysBetween`).
  const sortKeys = fractionalKeysBetween(null, null, rows, { jitter: false });
  const out: IssueValues[] = [];
  for (let i = 0; i < rows; i++) {
    out.push({
      title: pick(8),
      body: pick(60),
      teamId: "t" + (i % TEAMS),
      // Every team has each status (about 500 of a team's 2,500 at 50k): the status does not
      // follow the team (i % 20), as it did before RFC 0004 Phase 3b.
      status: STATUSES[(i + Math.floor(i / TEAMS)) % STATUSES.length]!,
      priority: i % 5,
      assigneeId: "u" + (i % 200),
      // A manual order unrelated to the id order.
      sortKey: sortKeys[(i * 7919) % rows]!,
    });
  }
  return out;
}

/** Snapshot rows as `/sync/bootstrap` delivers them (every field at seq 1). */
export function snapshotRows(values: IssueValues[], from: number, to: number): Array<{ key: RowKey; row: RowState }> {
  const out: Array<{ key: RowKey; row: RowState }> = [];
  for (let i = from; i < to; i++) {
    const v = values[i]! as unknown as Record<string, unknown>;
    const fields: Record<string, unknown> = {};
    for (const k in v) fields[k] = { kind: "scalar", seq: 1, value: v[k] };
    out.push({
      key: { model: MODEL, id: idOf(i) },
      row: {
        fields,
        deletedAt: null,
        recreatedSeq: 1,
        syncGroupsSeq: 1,
        syncGroups: ["team:" + values[i]!.teamId],
        updatedSeq: 1,
      } as unknown as RowState,
    });
  }
  return out;
}

/** One server batch of `put` events for rows `from..to`, seqs `from+1..to`. */
export function putBatch(values: IssueValues[], from: number, to: number): ServerBatch {
  const events = [];
  for (let i = from; i < to; i++) {
    const v = values[i]!;
    events.push({
      seq: i + 1,
      clientEventId: null,
      op: { op: "put", model: MODEL, id: idOf(i), fields: { ...v }, syncGroups: ["team:" + v.teamId] },
    });
  }
  return { events, rejected: [], headSeq: to } as unknown as ServerBatch;
}
