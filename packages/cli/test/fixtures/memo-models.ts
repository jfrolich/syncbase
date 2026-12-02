/** Schema module for the `syncbase serve` tests: one model, one command. */

import { Model, defineCommand, field, model } from "@syncbase/client";

@model({ name: "Memo", loadStrategy: "instant" })
export class Memo extends Model {
  @field() accessor text = "";
}

export const shout = defineCommand<{ suffix: string }>({
  name: "shout",
  model: "Memo",
  apply: ({ model: modelName, id, current, payload }) => {
    const entry = current?.fields.text;
    const text = entry && entry.kind === "scalar" ? String(entry.value ?? "") : "";
    return [{ op: "patch", model: modelName, id, fields: { text: `${text.toUpperCase()}${payload.suffix}` } }];
  },
});

export const MEMO_MODELS = [Memo];
export const MEMO_COMMANDS = [shout];
