import { describe, expect, test } from "bun:test";
import {
  type InMemoryServerBackend,
  InMemorySyncHub,
  MemoryLocalEngine,
  SyncedStore,
  buildSchemaDescriptor,
} from "@syncbase/client";
import { ISSUES_COMMANDS, ISSUES_MODELS, Issue, Team, upvoteIssue } from "../src/shared/models.ts";

describe("examples/issues with real Yjs CRDT + semantic commands", () => {
  test("two clients merge concurrent offline Yjs rich-text edits and upvoteIssue commands", async () => {
    const schema = buildSchemaDescriptor(ISSUES_MODELS);
    const serverEngine = new MemoryLocalEngine(schema);
    serverEngine.registerCommand(upvoteIssue);
    let seq = 0;
    const log: Array<{ seq: number; clientEventId: string | null; op: any }> = [];

    const backend: InMemoryServerBackend = {
      async submitMutations(_u, _g, mutations) {
        const events = [];
        for (const m of mutations) {
          seq++;
          const ev = { seq, clientEventId: m.clientEventId, op: m.op };
          await serverEngine.applyServerBatch({ events: [ev], rejected: [], headSeq: seq });
          log.push(ev);
          events.push(ev);
        }
        return { events, rejected: [], headSeq: seq };
      },
      async fetchBootstrap() {
        return { rows: serverEngine.scanModel("Team"), headSeq: seq };
      },
      async fetchPartial({ model, indexName, keyValue }) {
        return { rows: serverEngine.scanIndex(model, indexName, keyValue), firstSeq: seq };
      },
      async fetchDelta(afterSeq) {
        return { events: log.filter((e) => e.seq > afterSeq), rejected: [], headSeq: seq };
      },
    };

    const hub = new InMemorySyncHub(backend);
    const storeA = new SyncedStore({
      models: ISSUES_MODELS,
      commands: ISSUES_COMMANDS,
      transport: hub.createTransport(),
      userId: "alice",
      syncGroups: ["team:eng"],
    });
    const storeB = new SyncedStore({
      models: ISSUES_MODELS,
      commands: ISSUES_COMMANDS,
      transport: hub.createTransport(),
      userId: "bob",
      syncGroups: ["team:eng"],
    });

    await storeA.connect();
    await storeB.connect();

    await storeA.create(Team, { name: "Engineering", key: "ENG" }, { id: "eng" }).save();
    const issA = storeA.create(
      Issue,
      { identifier: "ENG-1", title: "Yjs CRDT test", teamId: "eng", votes: 1 },
      { id: "iss-1" },
    );
    await issA.save();

    // Seed initial Y.Text content from Alice.
    issA.description.doc.getText("content").insert(0, "Base.");
    // Wait a tick for async commitCrdtUpdate microtask.
    await new Promise((r) => setTimeout(r, 10));

    const issB = storeB.get(Issue, "iss-1")!;
    expect(issB.description.doc.getText("content").toString()).toBe("Base.");

    // Go offline on Bob, edit both Yjs doc AND run upvoteIssue(+2) on Bob,
    // while Alice edits Yjs doc AND runs upvoteIssue(+3) on server!
    storeB.disconnect();
    issB.description.doc.getText("content").insert(5, " [Bob]");
    await storeB.runCommand(upvoteIssue, issB, { delta: 2 });

    issA.description.doc.getText("content").insert(0, "[Alice] ");
    await storeA.runCommand(upvoteIssue, issA, { delta: 3 });

    // Reconnect Bob -> both converge with zero lost Yjs edits and 1 + 3 + 2 = 6 votes!
    await storeB.connect();
    await new Promise((r) => setTimeout(r, 10));

    expect(issA.votes).toBe(6);
    expect(issB.votes).toBe(6);
    expect(issA.description.doc.getText("content").toString()).toBe("[Alice] Base. [Bob]");
    expect(issB.description.doc.getText("content").toString()).toBe("[Alice] Base. [Bob]");
  });
});
