import { Database } from "bun:sqlite";
import { describe, expect, test } from "bun:test";
import { getSchema } from "@tiptap/react";
import { StarterKit } from "@tiptap/starter-kit";
import { yXmlFragmentToProseMirrorRootNode } from "@tiptap/y-tiptap";
import * as Y from "yjs";
import { LwwSetCrdtCodec, type PendingMutation, type RustWasmModule, SyncedStore, createInProcessHost, resolveSchema, stableId } from "@syncbase/client";
import { MemoryR2Bucket, type SqlStorageLike, WorkspaceSequencer, createWasmSegmentCodec } from "@syncbase/cf";
import { loadSyncbaseWasm } from "@syncbase/wasm";
import { proposeEdits, tightenSummary } from "../src/shared/assistant.ts";
import { DOCS_COMMANDS, DOCS_MODELS, DocComment, DocPage, publishPage, toggleCommentResolved } from "../src/shared/models.ts";
import { BODY_FRAGMENT, bodyPlainText } from "../src/shared/rich-text.ts";
import { searchQuery } from "../src/client/search.ts";
import { DOCS_SEED_GROUPS, docsGroupsFor, docsSeedMutations, docsWriteCheck } from "../server/seed.ts";
import lockfile from "../syncbase.lock.json";

const wasm = (await loadSyncbaseWasm()) as unknown as RustWasmModule;

/** The app's setup without a server: the engine host (with the commands) and a tab on it. */
function setup() {
  const host = createInProcessHost({ models: DOCS_MODELS, lockfile, commands: DOCS_COMMANDS, wasm, opfsOptions: { getOpfsRoot: async () => null } });
  const store = new SyncedStore({ models: DOCS_MODELS, lockfile, host, userId: "alice" });
  const settle = async () => {
    for (let i = 0; i < 3; i++) {
      await host.settled();
      await store.settled();
    }
  };
  return { store, settle };
}

async function seedPage(store: SyncedStore, id: string, fields: Partial<Record<"title" | "summary" | "bodyText", string>>) {
  const page = store.create(DocPage, { spaceId: stableId("eng"), syncGroup: "space:eng", ...fields }, { id, syncGroups: ["space:eng"] });
  await page.save();
  return page;
}

function sqlite(): SqlStorageLike {
  const db = new Database(":memory:");
  return {
    transactionSync: fn => db.transaction(fn).immediate(),
    exec<T = Record<string, unknown>>(query: string, ...bindings: unknown[]) {
      const stmt = db.query(query);
      if (/^\s*SELECT/i.test(query)) return { toArray: () => stmt.all(...(bindings as any[])) as T[] };
      stmt.run(...(bindings as any[]));
      return { toArray: () => [] };
    },
  };
}

/** The dev server's sequencer: the seed, with the guest write rule. */
async function seededSequencer() {
  const sequencer = new WorkspaceSequencer({
    workspaceId: "docs-test",
    schema: resolveSchema({ models: DOCS_MODELS, lockfile }).schema,
    sql: sqlite(),
    r2: new MemoryR2Bucket(),
    segmentCodec: createWasmSegmentCodec(await loadSyncbaseWasm(), { blockSize: 1024 }),
    commands: DOCS_COMMANDS,
    beforeWrite: ({ userId, op }) => {
      const verdict = docsWriteCheck(userId, op);
      return verdict === true ? { ok: true } : { ok: false, reason: verdict };
    },
  });
  const seed = await sequencer.commitBatch({ userId: "system", syncGroups: DOCS_SEED_GROUPS, mutations: docsSeedMutations() });
  expect(seed.rejected).toEqual([]);
  return sequencer;
}

let seq = 0;
const write = (op: PendingMutation["op"]): PendingMutation => ({ localSeq: ++seq, clientEventId: `t-${seq}`, op });

describe("examples/docs", () => {
  test("publishPage counts revisions and toggleCommentResolved flips back and forth", async () => {
    const { store, settle } = setup();
    const page = await seedPage(store, stableId("p1"), { title: "RFC" });
    const comment = store.create(DocComment, { pageId: stableId("p1"), syncGroup: "space:eng", authorId: "bob", body: "Typo" }, { id: stableId("c1"), syncGroups: ["space:eng"] });
    await comment.save();

    await store.runCommand(publishPage, page, { by: "alice", at: 100 });
    await store.runCommand(publishPage, page, { by: "bob", at: 200 });
    await store.runCommand(toggleCommentResolved, comment, { by: "bob" });
    await settle();
    expect([page.status, page.revision, page.publishedBy, page.publishedAt]).toEqual(["published", 2, "bob", 200]);
    expect([comment.resolved, comment.resolvedBy]).toEqual([true, "bob"]);

    await store.runCommand(toggleCommentResolved, comment, { by: "alice" });
    await settle();
    expect([comment.resolved, comment.resolvedBy]).toEqual([false, ""]);
  });

  test("search matches title, summary and body words, the last word as a prefix", async () => {
    const { store, settle } = setup();
    await seedPage(store, stableId("rfc"), { title: "Local-first sync engine", summary: "Reads on the device", bodyText: "Evict rows when access is revoked" });
    await seedPage(store, stableId("oncall"), { title: "On-call runbook", summary: "First fifteen minutes", bodyText: "Roll back the edge workers" });
    await settle();
    const ids = async (input: string) => {
      const q = searchQuery(store, input);
      await store.preload(q);
      return q.all().map((p) => p.id).sort();
    };
    expect(await ids("sync")).toEqual([stableId("rfc")]);
    expect(await ids("fifteen")).toEqual([stableId("oncall")]);
    expect(await ids("revok")).toEqual([stableId("rfc")]);
    // Every word must match somewhere: "roll" is in one page, "device" in the other.
    expect(await ids("roll device")).toEqual([]);
    expect(await ids("device eng")).toEqual([stableId("rfc")]);
  });

  test("an assistant proposal stays in its overlay until promoted, and a discarded one never lands", async () => {
    const { store, settle } = setup();
    const summary = "This page is basically a really detailed overview of the rollout plan.";
    const page = await seedPage(store, stableId("p1"), { title: "Rollout", summary, bodyText: "## Plan\nShip it." });
    await store.create(DocComment, { pageId: stableId("p1"), syncGroup: "space:eng", authorId: "bob", body: "Dates?" }, { id: stableId("c1"), syncGroups: ["space:eng"] }).save();
    await settle();
    const input = { id: stableId("p1"), title: "Rollout", summary, bodyText: "Plan\nShip it.", headings: ["Plan"], status: "draft", revision: 0, tags: [], spaceId: stableId("eng"), syncGroup: "space:eng" };

    const publish = proposeEdits("publish", input, { openComments: [stableId("c1")], by: "alice", at: 500, newPageId: stableId("unused"), newPageSortKey: "a1" });
    store.createOverlay("review", { fromOptimistic: true });
    for (const op of publish.ops) await store.applyLocalToOverlay("review", op);
    await settle();
    const inOverlay = store.query(DocPage).inOverlay("review").whereExpr({ type: "eq", field: "_id", value: stableId("p1") });
    await store.preload(inOverlay);
    expect([inOverlay.all()[0]?.status, inOverlay.all()[0]?.revision]).toEqual(["published", 1]);
    // Nothing reached the live view.
    expect([page.status, page.revision, store.get(DocComment, stableId("c1"))?.resolved]).toEqual(["draft", 0, false]);

    await store.promoteOverlay("review");
    await settle();
    expect([page.status, page.revision, page.tags.doc.values()]).toEqual(["published", 1, ["reviewed"]]);
    expect(store.get(DocComment, stableId("c1"))?.resolved).toBe(true);

    const followup = proposeEdits("followup", input, { openComments: [], by: "alice", at: 600, newPageId: stableId("p1", "followup"), newPageSortKey: "a1" });
    store.createOverlay("draft", { fromOptimistic: true });
    for (const op of followup.ops) await store.applyLocalToOverlay("draft", op);
    await settle();
    const children = (overlay: string | null) => store.query(DocPage).inOverlay(overlay).where("parentId", stableId("p1"));
    await store.preload(children("draft"));
    expect(children("draft").all().map((p) => p.title)).toEqual(["Rollout: follow-ups"]);
    store.discardOverlay("draft");
    await store.preload(children(null));
    expect(children(null).all()).toEqual([]);
  });

  test("the writing assistant cuts filler from a summary", () => {
    expect(
      tightenSummary(
        "This page is basically a really detailed overview of pretty much everything that you will actually need to do in order to get set up during your very first week at the company.",
      ),
    ).toBe("Everything you need to do to get set up in your first week.");
    expect(tightenSummary("Already tight")).toBe("Already tight.");
  });

  test("tags are an LWW set: concurrent add and remove of different tags both survive", () => {
    const base = LwwSetCrdtCodec.createDoc();
    base.add("draft", 1);
    const alice = LwwSetCrdtCodec.createDoc();
    const bob = LwwSetCrdtCodec.createDoc();
    for (const d of [alice, bob]) LwwSetCrdtCodec.applyUpdate(d, LwwSetCrdtCodec.encodeState(base));
    alice.add("urgent", 5);
    bob.remove("draft", 5);
    const merged = LwwSetCrdtCodec.mergeUpdates([LwwSetCrdtCodec.encodeState(alice), LwwSetCrdtCodec.encodeState(bob)]);
    const doc = LwwSetCrdtCodec.createDoc();
    LwwSetCrdtCodec.applyUpdate(doc, merged);
    expect(doc.values()).toEqual(["urgent"]);
  });

  test("each person syncs only their spaces, and guests may comment but not edit", async () => {
    expect(docsGroupsFor("alice")).toEqual(["space:handbook", "space:eng", "space:exec"]);
    expect(docsGroupsFor("bob")).toEqual(["space:handbook", "space:eng"]);
    expect(docsGroupsFor("carol")).toEqual(["space:handbook"]);
    expect(docsGroupsFor("mallory")).toEqual(["space:handbook"]);

    const sequencer = await seededSequencer();
    const pagesFor = async (user: string) => {
      const delta = await sequencer.readDelta(0, docsGroupsFor(user), { limit: 10_000 });
      return [...new Set(delta.events.flatMap((e) => (e.op.model === "DocPage" ? [e.op.id] : [])))].sort();
    };
    expect(await pagesFor("carol")).toEqual([stableId("first-week"), stableId("remote-work"), stableId("welcome"), stableId("writing-guide")].sort());
    expect((await pagesFor("bob")).includes(stableId("strategy-2027"))).toBe(false);
    expect((await pagesFor("alice")).includes(stableId("strategy-2027"))).toBe(true);

    const carol = { userId: "carol", syncGroups: docsGroupsFor("carol") };
    const edit = await sequencer.commitBatch({ ...carol, mutations: [write({ op: "patch", model: "DocPage", id: stableId("welcome"), fields: { title: "Hacked" } })] });
    expect(edit.rejected.length).toBe(1);
    const comment = await sequencer.commitBatch({
      ...carol,
      mutations: [write({ op: "put", model: "DocComment", id: stableId("carol-c"), fields: { pageId: stableId("welcome"), syncGroup: "space:handbook", authorId: "carol", body: "Thanks" }, syncGroups: ["space:handbook"] })],
    });
    expect(comment.rejected).toEqual([]);
    // Bob edits the handbook, but not the exec space he is not in.
    const bob = { userId: "bob", syncGroups: docsGroupsFor("bob") };
    const ok = await sequencer.commitBatch({ ...bob, mutations: [write({ op: "patch", model: "DocPage", id: stableId("welcome"), fields: { title: "Welcome!" } })] });
    expect(ok.rejected).toEqual([]);
    const exec = await sequencer.commitBatch({ ...bob, mutations: [write({ op: "patch", model: "DocPage", id: stableId("strategy-2027"), fields: { title: "Leaked" } })] });
    expect(exec.rejected.length).toBe(1);
  });

  test("seeded bodies load into the editor's schema", () => {
    const schema = getSchema([StarterKit.configure({ undoRedo: false, link: false, trailingNode: false })]);
    const bodies = docsSeedMutations().flatMap((m) => (m.op.op === "crdtUpdate" && m.op.field === "body" ? [m.op.update] : []));
    expect(bodies.length).toBe(9);
    for (const update of bodies) {
      const doc = new Y.Doc();
      Y.applyUpdate(doc, update);
      const root = yXmlFragmentToProseMirrorRootNode(doc.getXmlFragment(BODY_FRAGMENT), schema);
      root.check();
      expect(root.childCount).toBeGreaterThan(2);
      expect(bodyPlainText(doc).length).toBeGreaterThan(100);
    }
  });
});
