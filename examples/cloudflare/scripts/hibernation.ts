// Checks that an idle room's fan-out Durable Object hibernates and still delivers afterwards.
//
//   bun run scripts/hibernation.ts https://examples.syncbase.org [idleSeconds=45]
//
// The fan-out object's counters live in memory. If they are back at zero after the idle
// period while its sockets are still attached, the object was evicted and woken by the write.
import { WebSocketSyncTransport } from "@syncbase/client";
import { hostStore } from "./host-store.ts";
import { LINEAR_COMMANDS, LINEAR_MODELS, Issue, TEAM_GROUPS, TEAM_IDS } from "../../linear/src/shared/models.ts";

const BASE = (process.argv[2] ?? "http://127.0.0.1:8799").replace(/\/+$/, "");
const IDLE_S = Number(process.argv[3] ?? "45");
const GROUPS = TEAM_GROUPS;
const sleep = (ms: number) => new Promise<void>((r) => setTimeout(r, ms));

const redirect = await fetch(`${BASE}/linear/?new`, { redirect: "manual" });
const room = new URL(redirect.headers.get("location")!, BASE).pathname.replace(/\/$/, "");
const connect = async (userId: string) => {
  const transport = new WebSocketSyncTransport({ baseUrl: `${BASE}${room}`, userId });
  // Keep unwatched partial rows in the main-thread cache past the hibernation idle window.
  const store = hostStore({
    models: LINEAR_MODELS,
    commands: LINEAR_COMMANDS,
    userId,
    syncGroups: GROUPS,
    transport,
    dehydrateAfterMs: Math.max(120_000, (IDLE_S + 30) * 1000),
  });
  let drops = 0;
  transport.onConnectionState((s) => {
    if (s === "disconnected") drops++;
  });
  await store.connect();
  const eng = store.where(Issue, "teamId", TEAM_IDS.eng);
  await eng.load();
  return { store, eng, drops: () => drops };
};
const debug = async () => (await (await fetch(`${BASE}${room}/api/debug`)).json()) as any;

const a = await connect("alice");
const b = await connect("bob");
a.eng.current[0]!.title = "before idle";
await a.eng.current[0]!.save();
await sleep(800);
const before = await debug();
console.log(`room ${room}`);
console.log("before idle:", JSON.stringify(before.fanout));
console.log(`idling ${IDLE_S}s with two sockets open and no traffic...`);
await sleep(IDLE_S * 1000);

const t0 = Date.now();
b.eng.current[0]!.title = "after idle";
await b.eng.current[0]!.save();
let delivered = false;
while (Date.now() - t0 < 8000 && !delivered) {
  delivered = a.eng.current[0]!.title === "after idle";
  if (!delivered) await sleep(20);
}
const latency = Date.now() - t0;
const after = await debug();
console.log("after idle: ", JSON.stringify(after.fanout));
console.log(`write after idle delivered to the other socket: ${delivered} (${latency} ms)`);
console.log(`sockets dropped while idle: alice ${a.drops()}, bob ${b.drops()}`);
const hibernated = after.fanout.counters.messages < before.fanout.counters.messages;
console.log(`fan-out object was evicted while idle (hibernation): ${hibernated}`);
console.log(`sequencer alarm is still only the expiry: ${after.sequencer.alarmAt === after.sequencer.expiresAt}`);
a.store.dispose();
b.store.dispose();
process.exit(delivered && a.drops() === 0 && b.drops() === 0 ? 0 : 1);
