// An agent is just another client. Bun, Node or a Worker.
const store = new SyncedStore({
  models: [Run, Step],
  commands: [recordUsage],
  userId: "agent:reviewer",
  syncGroups: ["proj:42"],                       // sees only what its token grants
  transport: new WebSocketSyncTransport({ baseUrl, token }),
});
await store.connect();

store.createOverlay("review");                   // propose, don't overwrite
await store.applyLocalToOverlay("review", {
  op: "patch", model: "Run", id: run.id, fields: { status: "done" },
});
await store.runCommand(recordUsage, run, { tokens: 1840 }); // intent, not a value

const plan = run.plan.doc.getText("plan");
for await (const t of llm.stream(prompt)) plan.insert(plan.length, t);
