// A named draft. It sits on top of the confirmed data without copying it.
store.createOverlay("agent:triage");

for (const issue of untriaged) {
  await store.applyLocalToOverlay("agent:triage", {
    op: "patch",
    model: "Issue",
    id: issue.id,
    fields: { priority: rate(issue) }, // "low", "high" or "urgent"
  });
}

// A person looks at the difference, then picks one:
await store.promoteOverlay("agent:triage"); // send the edits like any others
store.discardOverlay("agent:triage");       // or drop them; nothing was sent
