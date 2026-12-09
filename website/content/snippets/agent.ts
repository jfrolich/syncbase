// An agent is just another client, with the engine in its own process.
const host = createInProcessHost({
  models: [Run, Step],
  commands: [recordUsage],
  loadWasm: loadSyncbaseWasm,
  transport: new WebSocketSyncTransport({ baseUrl, token }),
});
const store = new SyncedStore({
  models: [Run, Step],
  userId: "agent:reviewer",
  syncGroups: ["proj:42"],                       // sees only what its token grants
  host,
});
await store.connect();

store.createOverlay("review");                   // propose, don't overwrite
await store.applyLocalToOverlay("review", {
  op: "patch", model: "Run", id: run.id, fields: { status: "done" },
});
await store.runCommand(recordUsage, run, { tokens: 1840 }); // intent, not a value

const plan = run.plan.doc.getText("plan");
for await (const t of llm.stream(prompt)) plan.insert(plan.length, t);
