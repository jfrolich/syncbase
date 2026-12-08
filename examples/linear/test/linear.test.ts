import { describe, expect, test } from "bun:test";
import { SyncedStore, createInProcessHost, type RustWasmModule } from "@syncbase/client";
import { loadSyncbaseWasm } from "@syncbase/wasm";
import {
  Comment,
  Issue,
  LINEAR_COMMANDS,
  LINEAR_MODELS,
  Team,
  User,
  bumpEstimate,
  moveIssueStatus,
} from "../src/shared/models.ts";
import { PAGE, groupCountQuery, groupQuery, preloadView } from "../src/client/queries.ts";
import lockfile from "../syncbase.lock.json";

const wasm = (await loadSyncbaseWasm()) as unknown as RustWasmModule;

/** The app's setup without a server: the engine host (with the commands) and a tab on it. */
function setup() {
  const host = createInProcessHost({ models: LINEAR_MODELS, lockfile, commands: LINEAR_COMMANDS, wasm, opfsOptions: { getOpfsRoot: async () => null } });
  const store = new SyncedStore({ models: LINEAR_MODELS, lockfile, host });
  const settle = async () => {
    for (let i = 0; i < 3; i++) {
      await host.settled();
      await store.settled();
    }
  };
  return { host, store, settle };
}

describe("examples/linear clone models & commands", () => {
  test("relations, semantic moveIssueStatus/bumpEstimate, comments, and Yjs spec work end-to-end", async () => {
    const { store, settle } = setup();

    const user = store.create(User, { name: "Jaap", handle: "jaap" }, { id: "u1" });
    await user.save();
    const team = store.create(Team, { name: "Sync Engine", key: "SYN" }, { id: "eng" });
    await team.save();

    const issue = store.create(
      Issue,
      {
        identifier: "SYN-1",
        title: "Build Linear clone",
        status: "todo",
        priority: 2,
        estimate: 3,
        teamId: team.id,
        assigneeId: user.id,
      },
      { id: "i1" },
    );
    await issue.save();
    // Relations read through the host's queries: the first read loads them.
    await store.preload(store.query(Issue).where("teamId", team.id));
    await settle();

    expect(issue.team).toBe(team);
    expect(issue.assignee).toBe(user);
    expect(team.issues.items).toEqual([issue]);

    await store.runCommand(moveIssueStatus, issue, { status: "in_progress", sortOrder: 50 });
    await store.runCommand(bumpEstimate, issue, { delta: 2 });
    await settle();
    expect(issue.status).toBe("in_progress");
    expect(issue.sortOrder).toBe(50);
    expect(issue.estimate).toBe(5);
    // The commands ran on the host: its engine holds the result, and the view's indexed queries see it.
    const inProgress = store.query(Issue).where("teamId", team.id).where("status", "in_progress");
    await store.preload(inProgress);
    expect(inProgress.all()).toEqual([issue]);
    const todo = store.query(Issue).where("teamId", team.id).where("status", "todo");
    await store.preload(todo);
    expect(todo.all()).toEqual([]);

    const comment = store.create(Comment, {
      issueId: issue.id,
      teamId: team.id,
      authorId: user.id,
      body: "Shipped!",
    });
    await comment.save();
    await store.preload(store.query(Comment).where("issueId", issue.id));
    await settle();
    expect(issue.comments.items.map((c) => c.body)).toEqual(["Shipped!"]);
  });

  test("the app's view queries: per-status counts, a page in sort order, and title search", async () => {
    const { store, settle } = setup();
    await store.create(Team, { name: "Sync Engine", key: "SYN" }, { id: "eng" }).save();
    const statuses = ["todo", "todo", "in_progress", "backlog", "todo"] as const;
    for (const [i, status] of statuses.entries()) {
      await store
        .create(Issue, { identifier: `SYN-${i + 1}`, title: i === 2 ? "Segment compaction stalls" : `Issue ${i + 1}`, status, sortOrder: 10 - i, teamId: "eng" }, { id: `i${i + 1}` })
        .save();
    }
    await settle();

    const scope = { kind: "team", teamId: "eng", filter: "all" } as const;
    // What hover and the route loader do before the view renders.
    await preloadView(store, scope);
    expect(groupCountQuery(store, scope, "todo", "").count()).toBe(3);
    expect(groupCountQuery(store, scope, "in_progress", "").count()).toBe(1);
    // The preloaded page reads synchronously, in manual order.
    expect(groupQuery(store, scope, "todo", "", PAGE).all().map((i) => i.id)).toEqual(["i5", "i2", "i1"]);
    // Search: a title word, or the start of the identifier.
    await preloadView(store, scope, "compaction");
    expect(groupQuery(store, scope, "in_progress", "compaction", PAGE).all().map((i) => i.id)).toEqual(["i3"]);
    expect(groupCountQuery(store, scope, "todo", "compaction").count()).toBe(0);
    await preloadView(store, scope, "syn-4");
    expect(groupQuery(store, scope, "backlog", "syn-4", PAGE).all().map((i) => i.id)).toEqual(["i4"]);
  });
});
