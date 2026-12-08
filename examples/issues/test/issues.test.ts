import { describe, expect, test } from "bun:test";
import {
  type CommittedEvent,
  type InMemoryServerBackend,
  InMemorySyncHub,
  type RustWasmModule,
  SyncedStore,
  commandApply,
  createInProcessHost,
  decodeRows,
  opToRustJson,
  resolveSchema,
} from "@syncbase/client";
import { loadSyncbaseWasm } from "@syncbase/wasm";
import lockfile from "../syncbase.lock.json";
import { ISSUES_COMMANDS, ISSUES_MODELS, Issue, Team, upvoteIssue } from "../src/shared/models.ts";

const wasm = (await loadSyncbaseWasm()) as unknown as RustWasmModule;

describe("examples/issues with real Yjs CRDT + semantic commands", () => {
  test("two clients merge concurrent offline Yjs rich-text edits and upvoteIssue commands", async () => {
    // The server's state: the Rust engine, as the runtime's sequencer keeps it.
    const { schema } = resolveSchema({ models: ISSUES_MODELS, lockfile });
    const serverEngine = new wasm.WasmEngine(JSON.stringify(schema));
    serverEngine.registerCommand!(upvoteIssue.name, commandApply(upvoteIssue));
    let seq = 0;
    const log: CommittedEvent[] = [];

    const backend: InMemoryServerBackend = {
      async submitMutations(_u, _g, mutations) {
        const events: CommittedEvent[] = [];
        for (const m of mutations) {
          seq++;
          const ev = { seq, clientEventId: m.clientEventId, op: m.op };
          serverEngine.applyServerBatch(JSON.stringify({ events: [{ ...ev, op: opToRustJson(m.op) }], rejected: [], headSeq: seq }));
          log.push(ev);
          events.push(ev);
        }
        return { events, rejected: [], headSeq: seq };
      },
      async fetchBootstrap() {
        return { rows: decodeRows(serverEngine.scanModel("Team")), headSeq: seq };
      },
      async fetchPartial({ model, indexName, keyValue }) {
        return { rows: decodeRows(serverEngine.scanIndex!(model, indexName, keyValue)), firstSeq: seq };
      },
      async fetchDelta(afterSeq) {
        return { events: log.filter((e) => e.seq > afterSeq), rejected: [], headSeq: seq };
      },
    };

    const hub = new InMemorySyncHub(backend);
    // Each client: a tab on its own engine host (the commands run there), connected to the hub.
    const client = (userId: string) => {
      const host = createInProcessHost({
        models: ISSUES_MODELS,
        lockfile,
        commands: ISSUES_COMMANDS,
        wasm,
        transport: hub.createTransport(),
        dbName: `issues-${userId}`,
        opfsOptions: { getOpfsRoot: async () => null },
      });
      const store = new SyncedStore({ models: ISSUES_MODELS, lockfile, host, userId, syncGroups: ["team:eng"] });
      return { host, store };
    };
    const a = client("alice");
    const b = client("bob");
    const storeA = a.store;
    const storeB = b.store;
    /** Until `cond` holds: tab, host, hub, host and tab each take a turn. */
    const until = async (cond: () => boolean, what: string) => {
      for (let i = 0; i < 300 && !cond(); i++) {
        await a.host.settled();
        await b.host.settled();
        await new Promise((r) => setTimeout(r, 1));
      }
      if (!cond()) throw new Error(`${what} never happened`);
    };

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
    // Bob's tab reads the team's issues through his host, which loads the slice from the server.
    await storeB.preload(storeB.query(Issue).where("teamId", "eng"));
    await until(() => storeB.get(Issue, "iss-1")?.description.doc.getText("content").toString() === "Base.", "Bob sees Alice's issue and text");
    const issB = storeB.get(Issue, "iss-1")!;
    expect(issB.description.doc.getText("content").toString()).toBe("Base.");
    expect(issB.votes).toBe(1);

    // Go offline on Bob, edit both Yjs doc AND run upvoteIssue(+2) on Bob,
    // while Alice edits Yjs doc AND runs upvoteIssue(+3) on server!
    storeB.disconnect();
    issB.description.doc.getText("content").insert(5, " [Bob]");
    await storeB.runCommand(upvoteIssue, issB, { delta: 2 });

    issA.description.doc.getText("content").insert(0, "[Alice] ");
    await storeA.runCommand(upvoteIssue, issA, { delta: 3 });

    // Reconnect Bob -> both converge with zero lost Yjs edits and 1 + 3 + 2 = 6 votes!
    await storeB.connect();
    await until(() => issA.votes === 6 && issB.votes === 6 && issA.description.doc.getText("content").toString() === issB.description.doc.getText("content").toString() && issA.description.doc.getText("content").toString().includes("[Bob]"), "both converge");

    expect(issA.votes).toBe(6);
    expect(issB.votes).toBe(6);
    expect(issA.description.doc.getText("content").toString()).toBe("[Alice] Base. [Bob]");
    expect(issB.description.doc.getText("content").toString()).toBe("[Alice] Base. [Bob]");
    // The server holds the same: every vote and both edits went through it.
    const serverRow = decodeRows(serverEngine.scanIndex!("Issue", "teamId", "eng"))[0]!;
    expect(serverRow.row.fields.votes).toMatchObject({ value: 6 });
  });
});
