import { defineCommand } from "@syncbase/client";

// A command sends the action ("add 1"), never the result ("votes = 8").
export const addVotes = defineCommand<{ by: number }>({
  name: "addVotes",
  model: "Issue",
  apply: ({ model, id, current, payload }) => {
    const votes = current?.fields.votes?.kind === "scalar"
      ? Number(current.fields.votes.value ?? 0) : 0;
    return [{ op: "patch", model, id, fields: { votes: votes + payload.by } }];
  },
});

// Alice and Bob both run this at the same moment. The count ends at 9.
await store.runCommand(addVotes, issue, { by: 1 });
