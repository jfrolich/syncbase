// End-to-end check of the hosted examples against a running Worker (local `wrangler dev` or production).
//
//   bun run scripts/e2e.ts                         # http://127.0.0.1:8799
//   bun run scripts/e2e.ts https://examples.syncbase.org
//
// It drives real `SyncedStore` clients as the browsers run them (each on an engine host, the host
// holding the WebSocket; `host-store.ts`), so it exercises the same path as the browsers:
// Worker -> Fan-out DO -> Sequencer DO -> R2, and back.
import { type Model, type ModelClass, type SyncedStore, WebSocketSyncTransport, stableId } from "@syncbase/client";
import { allOf, hostStore } from "./host-store.ts";
import {
  AgentRun,
  ApprovalGate,
  ChatMessage,
  ORCHESTRATOR_COMMANDS,
  ORCHESTRATOR_MODELS,
  PROJECT_GROUP,
  PROJECT_ID,
} from "../../agent-orchestrator/src/shared/models.ts";
import {
  LINEAR_COMMANDS,
  LINEAR_MODELS,
  Issue,
  TEAM_GROUPS,
  TEAM_IDS,
  Team,
  User as LinearUser,
  bumpEstimate,
  moveIssueStatus,
} from "../../linear/src/shared/models.ts";

const BASE = (process.argv[2] ?? "http://127.0.0.1:8799").replace(/\/+$/, "");
const SLOW = process.argv.includes("--slow"); // also run the multi-second compaction and idle checks

let passed = 0;
const failures: string[] = [];
function check(name: string, ok: boolean, detail?: unknown) {
  if (ok) {
    passed++;
    console.log(`  ok   ${name}`);
  } else {
    failures.push(name);
    console.log(`  FAIL ${name}${detail !== undefined ? `  ${JSON.stringify(detail)}` : ""}`);
  }
}
const sleep = (ms: number) => new Promise<void>((r) => setTimeout(r, ms));
async function until(what: string, fn: () => boolean | Promise<boolean>, timeoutMs = 8000): Promise<boolean> {
  const start = Date.now();
  while (Date.now() - start < timeoutMs) {
    if (await fn()) return true;
    await sleep(40);
  }
  console.log(`       (timed out waiting for: ${what})`);
  return false;
}

/** A private room for this run (`?new`), also for apps whose plain address opens the shared workspace. */
async function newRoom(app: string): Promise<string> {
  const res = await fetch(`${BASE}/${app}/?new`, { redirect: "manual" });
  const loc = res.headers.get("location") ?? "";
  if (res.status !== 302 || !loc) throw new Error(`no room redirect for ${app}: ${res.status}`);
  return new URL(loc, BASE).pathname.replace(/\/$/, ""); // "/linear/r/<room>"
}

const stores: SyncedStore[] = [];
async function connect(
  room: string,
  userId: string,
  syncGroups: string[],
  models: ModelClass[],
  commands: any[],
): Promise<SyncedStore> {
  const store = hostStore({
    models,
    commands,
    userId,
    syncGroups,
    transport: new WebSocketSyncTransport({ baseUrl: `${BASE}${room}`, userId }),
  });
  await store.connect();
  stores.push(store);
  return store;
}

const text = (m: { description: { doc: any } }) => m.description.doc.getText("content").toString() as string;
const debug = async (room: string) =>
  (await (await fetch(`${BASE}${room}/api/debug`)).json()) as {
    sequencer: { manifest: { headSeq: number; segments: Array<{ level: number; dedupMinKey?: unknown }>; generation: number }; walSize: number; alarmAt: number; expiresAt: number; counters: Record<string, number> };
    fanout: { sockets: number; sequencerRpcCount: number; counters: Record<string, number> };
  };

const ALL = TEAM_GROUPS;
const LINEAR_SEED_EVENTS = 23;

async function linearCoreSuite() {
  console.log("\nlinear: rooms, merges, commands, shared text, sync groups");
  const room = await newRoom("linear");
  const html = await fetch(`${BASE}${room}/`);
  check("room serves the app shell", html.status === 200 && (await html.text()).includes("/linear/assets/"));

  const alice = await connect(room, "alice", ALL, LINEAR_MODELS, LINEAR_COMMANDS);
  const bob = await connect(room, "bob", ALL, LINEAR_MODELS, LINEAR_COMMANDS);
  const teams = await allOf(alice, Team);
  const users = await allOf(alice, LinearUser);
  check("bootstrap carries instant models (3 teams, 3 users)", teams.length === 3 && users.length === 3, [teams.length, users.length]);
  // The bootstrap itself: a query of the whole model asks the server and would show its rows.
  const boot = await new WebSocketSyncTransport({ baseUrl: `${BASE}${room}`, userId: "alice" }).fetchBootstrap(ALL);
  const booted = boot.rows.filter((r) => r.key.model === "Issue").length;
  check("bootstrap does not carry the partial model", boot.rows.length > 0 && booted === 0, booted);

  const aEng = alice.where(Issue, "teamId", TEAM_IDS.eng);
  const bEng = bob.where(Issue, "teamId", TEAM_IDS.eng);
  await Promise.all([aEng.load(), bEng.load()]);
  check("partial load returns the seeded eng issues", aEng.current.length === 6, aEng.current.length);

  // A new row reaches the other client through its slice subscription.
  const created = alice.create(Issue, { identifier: "SYN-900", title: "Created by alice", teamId: TEAM_IDS.eng, estimate: 0 }, { id: stableId("e2e-1") });
  await created.save();
  check("bob receives alice's new issue", await until("new issue", () => bob.get(Issue, stableId("e2e-1")) !== undefined));
  const aIss = alice.get(Issue, stableId("e2e-1"))!;
  const bIss = bob.get(Issue, stableId("e2e-1"))!;

  // Concurrent edits to different fields of one row both survive (per-field last-writer-wins).
  aIss.title = "Title from alice";
  bIss.status = "in_progress";
  await Promise.all([aIss.save(), bIss.save()]);
  const merged = await until(
    "field merge",
    () => aIss.title === "Title from alice" && bIss.title === "Title from alice" && aIss.status === "in_progress" && bIss.status === "in_progress",
  );
  check("concurrent edits to different fields both survive", merged, { a: [aIss.title, aIss.status], b: [bIss.title, bIss.status] });

  await alice.runCommand(moveIssueStatus, aIss, { status: "done" });
  check("a status command reaches the other client", await until("status", () => bIss.status === "done"));

  // Twenty concurrent increments from two clients add up (semantic command, not a value write).
  await Promise.all(
    Array.from({ length: 20 }, (_, i) => (i % 2 === 0 ? alice.runCommand(bumpEstimate, aIss, { delta: 1 }) : bob.runCommand(bumpEstimate, bIss, { delta: 1 }))),
  );
  check("20 concurrent estimate commands add up to 20", await until("estimate", () => aIss.estimate === 20 && bIss.estimate === 20), [aIss.estimate, bIss.estimate]);

  // Both type into the same text at once (CRDT field).
  aIss.description.doc.getText("content").insert(0, "[alice]");
  bIss.description.doc.getText("content").insert(0, "[bob]");
  const converged = await until("text merge", () => text(aIss) === text(bIss) && text(aIss).includes("[alice]") && text(aIss).includes("[bob]"));
  check("concurrent text edits merge identically on both clients", converged, [text(aIss), text(bIss)]);

  // Sync groups: carol is only in team:des.
  const carol = await connect(room, "carol", [`team:${TEAM_IDS.des}`], LINEAR_MODELS, LINEAR_COMMANDS);
  const cEng = carol.where(Issue, "teamId", TEAM_IDS.eng);
  const cDes = carol.where(Issue, "teamId", TEAM_IDS.des);
  await Promise.all([cEng.load(), cDes.load()]);
  check("carol cannot load eng issues", cEng.current.length === 0, cEng.current.length);
  check("carol can load des issues", cDes.current.length === 2, cDes.current.length);
  aIss.title = "Secret eng title";
  await aIss.save();
  await until("bob sees it", () => bIss.title === "Secret eng title");
  await sleep(400);
  check("carol is never sent eng changes", carol.get(Issue, stableId("e2e-1")) === undefined);
  // A forged write from carol into an eng row is rejected by the sequencer.
  const forged = carol.create(Issue, { identifier: "SYN-666", title: "forged", teamId: TEAM_IDS.eng }, { id: stableId("e2e-forged"), syncGroups: [`team:${TEAM_IDS.eng}`] });
  await forged.save().catch(() => null);
  await sleep(600);
  check("carol's write into team:eng is rejected", alice.get(Issue, stableId("e2e-forged")) === undefined && bob.get(Issue, stableId("e2e-forged")) === undefined);

  // Offline edits replay on reconnect (`bumpEstimate` clamps to [0, 21], so step down from 20 to 13
  // to prove both bob's offline -5 and alice's online -2 applied and commuted).
  bob.disconnect();
  bIss.title = "Edited offline by bob";
  await bIss.save();
  await bob.runCommand(bumpEstimate, bIss, { delta: -5 });
  await alice.runCommand(bumpEstimate, aIss, { delta: -2 });
  await sleep(300);
  await bob.connect();
  check(
    "offline edits and commands replay after reconnect",
    await until("replay", () => aIss.estimate === 13 && bIss.estimate === 13 && aIss.title === "Edited offline by bob"),
    [aIss.estimate, bIss.estimate, aIss.title],
  );

  // Rooms are isolated from each other.
  const other = await newRoom("linear");
  const eve = await connect(other, "eve", ALL, LINEAR_MODELS, LINEAR_COMMANDS);
  const eEng = eve.where(Issue, "teamId", TEAM_IDS.eng);
  await eEng.load();
  check("another room does not see this room's data", eEng.current.length === 6 && eve.get(Issue, stableId("e2e-1")) === undefined, eEng.current.length);

  // A cold client reads the same converged state from R2 segments + hot rows.
  const dave = await connect(room, "dave", ALL, LINEAR_MODELS, LINEAR_COMMANDS);
  const dEng = dave.where(Issue, "teamId", TEAM_IDS.eng);
  await dEng.load();
  const dIss = dave.get(Issue, stableId("e2e-1"));
  check("a cold client loads the converged row", dIss?.estimate === 13 && dIss?.title === "Edited offline by bob" && text(dIss!) === text(aIss), dIss && [dIss.estimate, dIss.title]);

  // Presence: ephemeral state on a channel, relayed by the fan-out object and never stored.
  const seqBeforePresence = (await debug(room)).sequencer.manifest.headSeq + (await debug(room)).sequencer.walSize;
  const bytes = (value: unknown) => new TextEncoder().encode(JSON.stringify(value));
  const on = (store: SyncedStore) => [...store.awareness("doc:e2e-1").values()].map((f) => `${f.userId}/${f.clientId === store.clientId ? "me" : "peer"}`).sort();
  bob.awareness("doc:e2e-1");
  alice.setAwareness("doc:e2e-1", bytes({ cursor: 3 }));
  check("presence reaches a peer watching the channel", await until("presence", () => on(bob).includes("alice/peer")), on(bob));
  // dave has been connected all along but only looks now: he asks, alice answers.
  check("a peer that starts watching later sees who is there", await until("late presence", () => on(dave).includes("alice/peer")), on(dave));
  // The server says who a frame is from, whatever the sender wrote in it.
  const impostor = new WebSocketSyncTransport({ baseUrl: `${BASE}${room}`, userId: "mallory" });
  await impostor.connect({ clientId: "forged-client", userId: "mallory", syncGroups: ALL, lastSeq: 0, subscriptions: [] });
  impostor.sendAwareness({ channel: "doc:e2e-1", clientId: "forged-client", userId: "alice", payload: bytes({ cursor: 9 }), timestampMs: Date.now() });
  check("a forged user id is replaced by the connection's", await until("forged", () => on(bob).includes("mallory/peer")) && !on(bob).includes("alice/me"), on(bob));
  // A dropped connection (no goodbye from the client) is reported by the server.
  impostor.disconnect();
  check("a closed connection disappears for its peers", await until("gone", () => !on(bob).includes("mallory/peer")), on(bob));
  alice.setAwareness("doc:e2e-1", null);
  check("leaving a channel removes the state for everyone", await until("leave", () => on(bob).length === 0 && on(dave).length === 0), [on(bob), on(dave)]);
  const seqAfterPresence = (await debug(room)).sequencer.manifest.headSeq + (await debug(room)).sequencer.walSize;
  check("presence never reaches the sequencer", seqAfterPresence === seqBeforePresence, [seqBeforePresence, seqAfterPresence]);

  console.log(`       room: ${room}`);
  return { room, alice, bob, aIss, bIss };
}

/** `--verify-room=/linear/r/<room>`: after a deploy or restart, a room written by an earlier run is intact. */
async function verifyRoom(room: string) {
  console.log(`\npersistence: ${room} survived a Durable Object restart`);
  const s = await connect(room, "zoe", ALL, LINEAR_MODELS, LINEAR_COMMANDS);
  const eng = s.where(Issue, "teamId", TEAM_IDS.eng);
  await eng.load();
  const iss = s.get(Issue, stableId("e2e-1"));
  check("row written before the restart is still there", iss !== undefined && iss.estimate === 13, iss && [iss.title, iss.estimate]);
  check("its shared text survived", !!iss && text(iss).includes("[alice]") && text(iss).includes("[bob]"));
  iss!.title = "written after restart";
  await iss!.save();
  const d = await debug(room);
  check("the room accepts writes again", await until("write", async () => (await debug(room)).sequencer.manifest.headSeq > d.sequencer.manifest.headSeq - 1));
}

async function loopAudit(ctx: Awaited<ReturnType<typeof linearCoreSuite>>) {
  console.log("\ndurable objects: call counts, no feedback loops, idle silence");
  const { room, alice, bob, aIss, bIss } = ctx;
  await sleep(500);
  const before = await debug(room);
  const N = 30;
  for (let i = 0; i < N; i++) {
    aIss.title = `audit ${i}`;
    await aIss.save();
  }
  await until("bob caught up", () => bIss.title === `audit ${N - 1}`);
  await sleep(500);
  const after = await debug(room);
  const commits = after.sequencer.counters.commits! - before.sequencer.counters.commits!;
  const seqBroadcasts = after.sequencer.counters.broadcasts! - before.sequencer.counters.broadcasts!;
  const fanBroadcasts = after.fanout.counters.broadcasts! - before.fanout.counters.broadcasts!;
  const events = after.sequencer.manifest.headSeq - before.sequencer.manifest.headSeq;
  check(`${N} writes are ${N} events`, events === N, events);
  check("commits never exceed writes (fan-out coalesces, never multiplies)", commits >= 1 && commits <= N, commits);
  check("one broadcast per commit, sequencer -> fan-out", seqBroadcasts === commits && fanBroadcasts === commits, { commits, seqBroadcasts, fanBroadcasts });
  check("a broadcast never triggers another commit", after.fanout.sequencerRpcCount - before.fanout.sequencerRpcCount === commits);

  if (SLOW) {
    await sleep(6000);
    const idle = await debug(room);
    check(
      "six idle seconds with two sockets open: zero Durable Object calls",
      idle.sequencer.counters.commits === after.sequencer.counters.commits &&
        idle.sequencer.counters.broadcasts === after.sequencer.counters.broadcasts &&
        idle.sequencer.counters.alarms === after.sequencer.counters.alarms &&
        idle.fanout.counters.broadcasts === after.fanout.counters.broadcasts &&
        idle.fanout.counters.messages === after.fanout.counters.messages,
      { after, idle },
    );
  }
  check("the only alarm armed is the room's expiry", after.sequencer.alarmAt === after.sequencer.expiresAt, after.sequencer);
  check("expiry is 7 to 8 days out", after.sequencer.expiresAt - Date.now() > 7 * 86_400_000 - 1000 && after.sequencer.expiresAt - Date.now() <= 8 * 86_400_000);

  if (!SLOW) return;
  console.log("\ndurable objects: flush, one-shot maintenance alarm, compaction");
  // Enough events for two L0 flushes (threshold 50) arms a single maintenance alarm.
  // Paced below the sequencer's per-user rate limit (120 writes/s), which would reject a tighter loop.
  let armedAt: Awaited<ReturnType<typeof debug>> | null = null;
  for (let i = 0; i < 120; i++) {
    aIss.title = `flush ${i}`;
    await aIss.save();
    await sleep(12);
    if (!armedAt && i % 20 === 19) {
      const d = await debug(room);
      if (d.sequencer.manifest.segments.length >= 2 && d.sequencer.alarmAt < d.sequencer.expiresAt) armedAt = d;
    }
  }
  check("no write was lost to the rate limiter", await until("bob caught up", () => bIss.title === "flush 119", 10_000), bIss.title);
  check("segments piled up and one maintenance alarm was armed", armedAt !== null, armedAt?.sequencer.manifest.segments.length);
  // A compaction writes the rows and the dedup records as segments of their own.
  const isCompacted = (segments: Array<{ level: number; dedupMinKey?: unknown }>) =>
    segments.every((seg) => seg.level > 0) && segments.filter((seg) => seg.dedupMinKey === undefined).length === 1;
  const compacted = await until("compaction", async () => isCompacted((await debug(room)).sequencer.manifest.segments), 25_000);
  const end = await debug(room);
  check("the alarm compacted the room to one segment of rows", compacted, end.sequencer.manifest.segments);
  // Counters live in memory, so they restart from zero if the object was evicted before its alarm.
  const alarmsBefore = end.sequencer.counters.commits! >= (armedAt?.sequencer.counters.commits ?? 0) ? (armedAt?.sequencer.counters.alarms ?? 0) : 0;
  check("the alarm ran exactly once", end.sequencer.counters.alarms! - alarmsBefore === 1, end.sequencer.counters);
  // The handler puts the expiry alarm back as its last step, a moment after the manifest swap.
  const rearmed = await until("expiry re-armed", async () => {
    const d = await debug(room);
    return d.sequencer.alarmAt === d.sequencer.expiresAt;
  }, 5000);
  check("afterwards only the expiry alarm remains", rearmed);
  await sleep(3000);
  const later = await debug(room);
  check("no further alarms fire", later.sequencer.counters.alarms === end.sequencer.counters.alarms);

  const frank = await connect(room, "frank", ALL, LINEAR_MODELS, LINEAR_COMMANDS);
  const fEng = frank.where(Issue, "teamId", TEAM_IDS.eng);
  await fEng.load();
  const fIss = frank.get(Issue, stableId("e2e-1"));
  check("a cold client reads correct data after compaction", fIss?.title === "flush 119" && fIss?.estimate === 13 && fEng.current.length === 7, fIss && [fIss.title, fIss.estimate, fEng.current.length]);
  aIss.title = "after compaction";
  await aIss.save();
  check("live sync continues after compaction", await until("post-compaction delta", () => fIss?.title === "after compaction" && bIss.title === "after compaction"));
  void alice;
  void bob;
}

async function orchestratorSuite() {
  console.log("\norchestrator: scripted agent writes through the engine");
  const room = await newRoom("orchestrator");
  const api = `${BASE}${room}/api`;
  const store = await connect(room, "jaap", [PROJECT_GROUP], ORCHESTRATOR_MODELS, ORCHESTRATOR_COMMANDS);
  const runs = store.where(AgentRun, "projectId", PROJECT_ID);
  await runs.load();
  check("seeded runs load", runs.current.length === 3, runs.current.length);
  check("seeded approval gate is pending", (await allOf(store, ApprovalGate)).some((g) => g.status === "pending"));
  const drivers = (await (await fetch(`${api}/drivers`)).json()) as { drivers: unknown[] };
  check("hosted driver list has the scripted agent", drivers.drivers.length === 1);

  // Spawn a run: the agent streams a reply into a CRDT field and records usage with a command.
  const spawn = (await (await fetch(`${api}/runs/spawn?user=jaap`, { method: "POST", body: JSON.stringify({ title: "e2e", prompt: "check git status" }) })).json()) as { runId: string };
  const runMessages = store.where(ChatMessage, "runId", spawn.runId);
  await runMessages.load();
  const done = await until("run done", () => store.get(AgentRun, spawn.runId)?.status === "done", 20_000);
  const run = store.get(AgentRun, spawn.runId);
  check("spawned run streams to done", done, run?.status);
  check("usage recorded through the recordUsage command", (run?.tokensUsed ?? 0) === 680, run?.tokensUsed);
  const reply = runMessages.current.find((m) => m.sender === "assistant");
  const body = (reply as any)?.body.doc.getText("content").toString() as string | undefined;
  check("assistant reply was streamed into the message body", !!body && body.includes("scripted agent"), body?.slice(0, 60));
  check("tool call recorded on the message", (reply?.toolCalls ?? []).some((t) => t.tool === "git" && t.status === "done"));

  // Approval gate: two people approve at the same instant; exactly one continuation runs.
  const gate = (await allOf(store, ApprovalGate)).find((g) => g.status === "pending")!;
  const builderMessages = store.where(ChatMessage, "runId", gate.runId);
  await builderMessages.load();
  const resolve = () => fetch(`${api}/approvals/${gate.id}/resolve?user=jaap`, { method: "POST", body: JSON.stringify({ approved: true }) }).then((r) => r.json());
  await Promise.all([resolve(), resolve(), resolve()]);
  const builderDone = await until("builder done", () => store.get(AgentRun, gate.runId)?.status === "done", 20_000);
  check("approved run continues to done", builderDone, store.get(AgentRun, gate.runId)?.status);
  check("parent run is completed too", await until("parent", () => store.get(AgentRun, stableId("run-mission-1"))?.status === "done"));
  await sleep(1500);
  const ran = builderMessages.current.filter((m) => m.authorName === "Builder agent").length;
  check("three simultaneous approvals start exactly one continuation", ran === 1, ran);
  check("gate shows who approved it", store.get(ApprovalGate, gate.id)?.status === "approved" && store.get(ApprovalGate, gate.id)?.resolvedBy === "jaap");
  check("builder usage adds up (640 seeded + 890)", store.get(AgentRun, gate.runId)?.tokensUsed === 1530, store.get(AgentRun, gate.runId)?.tokensUsed);
}

async function routingSuite() {
  console.log("\nrouting");
  const landing = await fetch(`${BASE}/`);
  check("landing page", landing.status === 200 && (await landing.text()).includes("Five apps"));
  check("malformed room is a 404", (await fetch(`${BASE}/orchestrator/r/nope/`)).status === 404);
  const old = await fetch(`${BASE}/orchestrator/r/20260101-abcdefgh/`, { redirect: "manual" });
  check("expired room redirects a visitor to a fresh one", old.status === 302 && old.headers.get("location") === "/orchestrator/");
  check("expired room refuses API calls without waking a Durable Object", (await fetch(`${BASE}/orchestrator/r/20260101-abcdefgh/sync/bootstrap`)).status === 410);
  check("future-dated room is rejected", (await fetch(`${BASE}/orchestrator/r/20991231-abcdefgh/`)).status === 404);
  check("unknown app is a 404", (await fetch(`${BASE}/nope/`)).status === 404);
  // A returning browser goes back to its room; `?new` starts a fresh one.
  const room = await newRoom("orchestrator");
  const page = await fetch(`${BASE}${room}/`);
  const cookie = (page.headers.get("set-cookie") ?? "").split(";")[0]!;
  await page.arrayBuffer();
  check("opening a room remembers it in a cookie", cookie === `sb_room_orchestrator=${room.split("/").pop()}`, cookie);
  const back = await fetch(`${BASE}/orchestrator/`, { redirect: "manual", headers: { cookie } });
  check("the next visit returns to the same room", back.headers.get("location") === `${room}/`, back.headers.get("location"));
  const fresh = await fetch(`${BASE}/orchestrator/?new&user=elena`, { redirect: "manual", headers: { cookie } });
  const freshLoc = fresh.headers.get("location") ?? "";
  check("?new starts a fresh room and keeps other parameters", freshLoc !== `${room}/?user=elena` && /^\/orchestrator\/r\/[a-z0-9-]+\/\?user=elena$/.test(freshLoc), freshLoc);
  const stale = await fetch(`${BASE}/orchestrator/`, { redirect: "manual", headers: { cookie: "sb_room_orchestrator=20260101-abcdefgh" } });
  check("an expired remembered room is replaced", !(stale.headers.get("location") ?? "").includes("20260101-abcdefgh"));

  // Linear has one workspace for everyone: two browsers that never met land in the same room.
  const first = (await fetch(`${BASE}/linear/`, { redirect: "manual" })).headers.get("location") ?? "";
  const second = (await fetch(`${BASE}/linear/?user=elena`, { redirect: "manual", headers: { cookie: `sb_room_linear=${room.split("/").pop()}` } })).headers.get("location") ?? "";
  // The week's shared room, or the pinned Jira workspace where the bucket holds it.
  check("every visitor opens the same shared workspace", /^\/linear\/r\/(\d{8}-\d+-shared|jira-\d+)\/$/.test(first) && second === `${first}?user=elena`, [first, second]);
  const shared = await fetch(`${BASE}${first}`);
  await shared.arrayBuffer();
  check("the shared workspace serves the app and sets no room cookie", shared.status === 200 && shared.headers.get("set-cookie") === null, shared.status);
  const boot = await fetch(`${BASE}${first}sync/bootstrap`);
  check("the shared workspace answers a bootstrap", boot.status === 200 && ((await boot.json()) as { rows: unknown[] }).rows.length > 0, boot.status);
  const mine = (await fetch(`${BASE}/linear/?new`, { redirect: "manual" })).headers.get("location") ?? "";
  check("?new still opens a private room there", /^\/linear\/r\/\d{8}-\d+-[a-z0-9]{10}\/$/.test(mine), mine);
}

/** Wait until a room holds a segment of its own writes beside the seed's: a flush runs after the writes were answered. */
function flushed(room: string): Promise<boolean> {
  return until("a flush", async () => {
    const { manifest } = (await debug(room)).sequencer;
    return manifest.headSeq > LINEAR_SEED_EVENTS && manifest.segments.length >= 2;
  }, 15_000);
}

/** Needs `wrangler dev --var TEST_HOOKS:1`: expires a room on demand and checks that nothing is left. */
async function expirySuite() {
  console.log("\nroom expiry: data, alarm and sockets are all cleaned up");
  const room = await newRoom("linear");
  const a = await connect(room, "alice", ALL, LINEAR_MODELS, LINEAR_COMMANDS);
  const eng = a.where(Issue, "teamId", TEAM_IDS.eng);
  await eng.load();
  for (let i = 0; i < 60; i++) {
    eng.current[0]!.title = `expiring ${i}`;
    await eng.current[0]!.save();
    await sleep(10);
  }
  check("room has flushed segments before expiry", await flushed(room));
  let closed = false;
  const off = (a as any)._transport?.onConnectionState?.((st: string) => {
    if (st === "disconnected") closed = true;
  });
  const res = await fetch(`${BASE}${room}/api/test-expire`, { method: "POST" });
  check("expiry hook ran", res.status === 200 && (await res.text()) === "wiped", res.status);
  check("open sockets are closed by expiry", await until("socket closed", () => closed || a.connectionState !== "connected", 5000));
  a.disconnect();
  off?.();
  // The id is still inside its date window, so a new visit recreates the room from the seed.
  const after = await debug(room);
  check("expired room kept no data: it is back at the seed", after.sequencer.manifest.headSeq === LINEAR_SEED_EVENTS && after.sequencer.manifest.segments.length === 1, after.sequencer.manifest);
  check("recreated room has only its expiry alarm", after.sequencer.alarmAt === after.sequencer.expiresAt);
}

/** Needs `wrangler dev --var TEST_HOOKS:1`: a room an older build wrote starts over instead of failing every request. */
async function olderFormatSuite() {
  console.log("\nroom written by an older build: it starts over from the seed");
  const room = await newRoom("linear");
  const a = await connect(room, "alice", ALL, LINEAR_MODELS, LINEAR_COMMANDS);
  const eng = a.where(Issue, "teamId", TEAM_IDS.eng);
  await eng.load();
  const edited = eng.current[0]!;
  for (let i = 0; i < 60; i++) {
    edited.title = `older ${i}`;
    await edited.save();
    await sleep(10);
  }
  check("room has its own writes and segments", await flushed(room));
  const res = await fetch(`${BASE}${room}/api/test-older-format`, { method: "POST" });
  check("older-format hook ran", res.status === 200 && (await res.text()) === "older", res.status);
  const after = await debug(room);
  check("the room answers, back at the seed", after.sequencer.manifest.headSeq === LINEAR_SEED_EVENTS && after.sequencer.manifest.segments.length === 1, after.sequencer.manifest);
  check("it has only its expiry alarm", after.sequencer.alarmAt === after.sequencer.expiresAt);
  // The client that was ahead of the new room bootstraps again: its edit is gone.
  check("a connected client follows the new room", await until("seed title", () => a.connectionState === "connected" && !edited.title.startsWith("older "), 10_000), edited.title);
  a.disconnect();
}

const started = Date.now();
console.log(`e2e against ${BASE}${SLOW ? " (slow checks on)" : ""}`);
const verify = process.argv.find((a) => a.startsWith("--verify-room="))?.split("=")[1];
try {
  if (verify) {
    await verifyRoom(verify);
    throw null;
  }
  await routingSuite();
  const ctx = await linearCoreSuite();
  await loopAudit(ctx);
  await orchestratorSuite();
  if (process.argv.includes("--test-hooks")) {
    await expirySuite();
    await olderFormatSuite();
  }
} catch (err) {
  if (err !== null) failures.push(`crashed: ${err instanceof Error ? err.stack : String(err)}`);
  if (err !== null) console.log(failures.at(-1));
}
for (const s of stores) s.dispose();
console.log(`\n${passed} passed, ${failures.length} failed in ${((Date.now() - started) / 1000).toFixed(1)}s`);
if (failures.length > 0) {
  for (const f of failures) console.log(`  - ${f}`);
  process.exit(1);
}
process.exit(0);
