import type { RowState } from "@syncbase/client";

export type CrdtMergeFn = (updates: Uint8Array[]) => Uint8Array;

/**
 * Collapse accumulated CRDT `updates[]` on a row into a single merged `checkpoint`
 * using the configured per-field (or `*` wildcard) merge function.
 */
export function compactRowCrdtFields(
  model: string,
  row: RowState,
  compactors: Record<string, CrdtMergeFn>,
): RowState {
  let mutated = false;
  const nextFields: RowState["fields"] = { ...row.fields };
  for (const [fieldName, entry] of Object.entries(row.fields)) {
    if (entry.kind !== "crdt" || entry.value.updates.length === 0) continue;
    const merge = compactors[`${model}.${fieldName}`] ?? compactors["*"];
    if (!merge) continue;
    const parts: Uint8Array[] = [];
    if (entry.value.checkpoint.length > 0) parts.push(entry.value.checkpoint);
    let maxFoldedSeq = entry.value.checkpointCoveredSeq ?? 0;
    for (const u of entry.value.updates) {
      parts.push(u.bytes);
      if (u.seq > maxFoldedSeq) maxFoldedSeq = u.seq;
    }
    const merged = merge(parts);
    nextFields[fieldName] = {
      seq: entry.seq,
      kind: "crdt",
      value: { checkpoint: merged, checkpointCoveredSeq: maxFoldedSeq, updates: [] },
    };
    mutated = true;
  }
  return mutated ? { ...row, fields: nextFields } : row;
}
