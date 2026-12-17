import type { SchemaDescriptor } from "@syncbase/client";
import { z } from "zod";

export const identifier = z.string().regex(/^[A-Za-z][A-Za-z0-9_]{0,95}$/).refine(s => !(s in Object.prototype));
export const label = z.string().min(1).max(128).regex(/^[^,\x00-\x1f]+$/);
export const workspaceId = z.string().regex(/^[a-zA-Z0-9][a-zA-Z0-9_-]{0,63}$/);
const unique = (values: string[]) => new Set(values).size === values.length;
const field = z.strictObject({
  name: identifier,
  fieldType: z.enum(["string", "number", "boolean", "bytes", "json", "crdt"]),
  indexed: z.boolean().default(false), lazy: z.boolean().default(false), fullText: z.boolean().optional(),
  crdtCodec: z.enum(["pn_counter", "lww_set", "fractional_order", "yrs"]).optional(),
}).refine(f => !f.fullText || f.fieldType === "string", "Full-text search requires a string")
  .refine(f => (f.fieldType === "crdt") === !!f.crdtCodec, "Only CRDT fields require a codec");
const model = z.strictObject({
  name: identifier.optional(), loadStrategy: z.enum(["instant", "placeholder", "partial", "explicit"]).default("instant"),
  fields: z.array(field),
  indexes: z.array(z.strictObject({ name: identifier, fields: z.array(identifier).min(1).refine(unique) })).default([]),
  allowedSyncGroupPrefixes: z.array(label).refine(unique).default([]),
}).refine(m => unique(m.fields.map(f => f.name)) && unique(m.indexes.map(i => i.name)), "Duplicate field or index")
  .refine(m => m.indexes.every(i => i.fields.every(key => m.fields.some(f => f.name === key))), "Unknown index field");
const descriptor = z.strictObject({ models: z.record(identifier, model) })
  .refine(d => Object.entries(d.models).every(([key, m]) => !m.name || key === m.name), "Model name mismatch");

export function parseSchema(value: unknown): SchemaDescriptor {
  const { models } = descriptor.parse(value);
  return { models: Object.fromEntries(Object.entries(models).map(([name, m]) => [name, { ...m, name }])) };
}

export interface SchemaChange {
  path: string;
  kind: "add" | "remove" | "change";
  before?: unknown;
  after?: unknown;
  breaking: boolean;
}
export interface SchemaVersion {
  version: number;
  createdAt: number;
  schema: SchemaDescriptor;
  diff: SchemaChange[];
}

export function diffSchema(previous: SchemaDescriptor, next: SchemaDescriptor): SchemaChange[] {
  const changes: SchemaChange[] = [];
  function compare(path: string, before: unknown, after: unknown, breaking = before !== undefined) {
    if (JSON.stringify(before) === JSON.stringify(after)) return;
    changes.push({ path, before, after, breaking, kind: before === undefined ? "add" : after === undefined ? "remove" : "change" });
  }
  for (const name of new Set([...Object.keys(previous.models), ...Object.keys(next.models)])) {
    const a = previous.models[name], b = next.models[name];
    if (!a || !b) { compare(name, a, b); continue; }
    compare(`${name}.loadStrategy`, a.loadStrategy, b.loadStrategy, false);
    compare(`${name}.allowedSyncGroupPrefixes`, a.allowedSyncGroupPrefixes, b.allowedSyncGroupPrefixes,
      a.allowedSyncGroupPrefixes.some(p => !b.allowedSyncGroupPrefixes.includes(p)));
    for (const key of new Set([...a.fields, ...b.fields].map(f => f.name))) {
      const x = a.fields.find(f => f.name === key), y = b.fields.find(f => f.name === key);
      const path = `${name}.fields.${key}`;
      if (!x || !y) compare(path, x, y);
      else {
        compare(`${path}.fieldType`, x.fieldType, y.fieldType);
        compare(`${path}.crdtCodec`, x.crdtCodec, y.crdtCodec);
        for (const flag of ["indexed", "fullText", "lazy"] as const) compare(`${path}.${flag}`, !!x[flag], !!y[flag], flag !== "lazy" && !!x[flag]);
      }
    }
    for (const key of new Set([...a.indexes, ...b.indexes].map(i => i.name))) {
      compare(`${name}.indexes.${key}`, a.indexes.find(i => i.name === key), b.indexes.find(i => i.name === key));
    }
  }
  return changes;
}
