import { defineServerCommand, defineSyncbaseApp } from "@syncbase/runtime";
import { Memo, shout } from "./memo-models.ts";

export default defineSyncbaseApp({
  models: [Memo],
  commands: [shout],
  serverCommands: [defineServerCommand({ name: "shout", model: "Memo", execute({ model, id, userId }) {
    return { mutations: [{ op: "put", model, id, fields: { text: userId }, syncGroups: [] }] };
  } })],
  http: (_, auth) => new Response(auth.userId),
});
