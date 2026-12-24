import type { ModelSchema } from "../../../shared/types.ts";

/** Row IDs are UUIDs. */
export const EXAMPLE_ID = "00000000-0000-4000-8000-000000000001";

// CRDTs use separate update operations, never scalar put fields.
export function exampleFields(model: ModelSchema) {
  return Object.fromEntries(
    model.fields
      .filter((f) => f.fieldType !== "crdt")
      .map((f) => {
        switch (f.fieldType) {
          case "boolean":
            return [f.name, true];
          case "number":
            return [f.name, 1];
          case "bytes":
            return [f.name, [1, 2, 3]];
          case "json":
            return [f.name, { example: true }];
          default:
            return [f.name, f.name.endsWith("Id") ? EXAMPLE_ID : "Example text"];
        }
      }),
  );
}

export function exampleGroup(model: ModelSchema) {
  return `${model.allowedSyncGroupPrefixes[0] ?? "team:"}one`;
}
