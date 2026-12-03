import { describe, expect, test } from "bun:test";
import { getSchema } from "@tiptap/react";
import { StarterKit } from "@tiptap/starter-kit";
import { yXmlFragmentToProseMirrorRootNode } from "@tiptap/y-tiptap";
import * as Y from "yjs";
import { CrdtFieldController, InMemorySyncHub, SyncedStore, createInProcessHost, createYjsAwareness, createYjsCodec, type RustWasmModule } from "@syncbase/client";
import { loadSyncbaseWasm } from "@syncbase/wasm";
import { DESCRIPTION_FRAGMENT, convertLegacyDescription, writeRichText } from "../src/shared/rich-text.ts";

const wasm = (await loadSyncbaseWasm()) as unknown as RustWasmModule;
const schema = getSchema([StarterKit.configure({ undoRedo: false, link: false, trailingNode: false })]);

/** The description as the editor would load it: node types, in order, with their text. */
function editorView(doc: Y.Doc): string[] {
  const root = yXmlFragmentToProseMirrorRootNode(doc.getXmlFragment(DESCRIPTION_FRAGMENT), schema);
  root.check();
  const out: string[] = [];
  root.forEach((node) => out.push(`${node.type.name}:${node.textContent}`));
  return out;
}

describe("Linear rich-text descriptions", () => {
  test("content written without the editor loads into the editor's schema", () => {
    const doc = new Y.Doc();
    writeRichText(doc.getXmlFragment(DESCRIPTION_FRAGMENT), "## Goal\nKeep `Worker` memory low.\n\n1. One\n2. Two\n- Three");
    expect(editorView(doc)).toEqual(["heading:Goal", "paragraph:Keep Worker memory low.", "orderedList:OneTwo", "bulletList:Three"]);

    const root = yXmlFragmentToProseMirrorRootNode(doc.getXmlFragment(DESCRIPTION_FRAGMENT), schema);
    expect(root.child(0).attrs.level).toBe(2);
    const marked = root.child(1).child(1);
    expect(marked.text).toBe("Worker");
    expect(marked.marks.map((m) => m.type.name)).toEqual(["code"]);
  });

  test("two clients converting the same plain-text description do not duplicate it", () => {
    const server = new Y.Doc();
    server.getText("content").insert(0, "## Plan\nShip it.");
    const state = Y.encodeStateAsUpdate(server);

    const alice = new Y.Doc();
    const bob = new Y.Doc();
    Y.applyUpdate(alice, state);
    Y.applyUpdate(bob, state);

    // Both open the issue before either has seen the other's conversion.
    convertLegacyDescription(alice);
    convertLegacyDescription(bob);
    Y.applyUpdate(alice, Y.encodeStateAsUpdate(bob));
    Y.applyUpdate(bob, Y.encodeStateAsUpdate(alice));

    expect(editorView(alice)).toEqual(["heading:Plan", "paragraph:Ship it."]);
    expect(editorView(bob)).toEqual(editorView(alice));
    expect(alice.getText("content").toString()).toBe("");

    // Opening it again changes nothing.
    convertLegacyDescription(alice);
    expect(editorView(alice)).toEqual(["heading:Plan", "paragraph:Ship it."]);
  });

  test("a compacted checkpoint lands in the Y.Doc the editor is bound to", () => {
    // The description's controller in a tab, with edits from two other clients.
    const emitted: Uint8Array[] = [];
    const field = new CrdtFieldController(createYjsCodec(Y), (u) => emitted.push(u));
    const alice = new Y.Doc();
    const bob = new Y.Doc();
    writeRichText(alice.getXmlFragment(DESCRIPTION_FRAGMENT), "Plan");
    const u1 = Y.encodeStateAsUpdate(alice);
    Y.applyUpdate(bob, u1);
    writeRichText(bob.getXmlFragment(DESCRIPTION_FRAGMENT), "Ship");
    const u2 = Y.encodeStateAsUpdate(bob, Y.encodeStateVector(alice));
    field.syncFromState({ checkpoint: new Uint8Array(0), updates: [{ seq: 1, bytes: u1 }] });
    // The editor binds to this doc and watches its fragment.
    const bound = field.doc as Y.Doc;
    let seen = 0;
    bound.getXmlFragment(DESCRIPTION_FRAGMENT).observeDeep(() => seen++);

    // The server compacts: the row now carries a checkpoint of both edits and no updates.
    field.syncFromState({ checkpoint: Y.mergeUpdates([u1, u2]), checkpointCoveredSeq: 2, updates: [] });
    expect(field.doc).toBe(bound);
    expect(editorView(bound)).toEqual(["paragraph:Plan", "paragraph:Ship"]);
    expect(seen).toBeGreaterThan(0);

    // A later remote edit still reaches the editor's doc, and an edit in the editor is still sent.
    const carol = new Y.Doc();
    Y.applyUpdate(carol, Y.mergeUpdates([u1, u2]));
    writeRichText(carol.getXmlFragment(DESCRIPTION_FRAGMENT), "Done");
    field.syncFromState({ checkpoint: Y.mergeUpdates([u1, u2]), checkpointCoveredSeq: 2, updates: [{ seq: 3, bytes: Y.encodeStateAsUpdate(carol, Y.encodeStateVector(bound)) }] });
    expect(editorView(bound)).toEqual(["paragraph:Plan", "paragraph:Ship", "paragraph:Done"]);
    const before = emitted.length;
    writeRichText(bound.getXmlFragment(DESCRIPTION_FRAGMENT), "Local");
    expect(emitted.length).toBeGreaterThan(before);
  });

  test("a cursor shared over a syncbase awareness channel points at the same text for the other user", async () => {
    const hub = new InMemorySyncHub({
      submitMutations: async () => ({ events: [], rejected: [], headSeq: 0 }),
      fetchBootstrap: async () => ({ rows: [], headSeq: 0 }),
      fetchPartial: async () => ({ rows: [], firstSeq: 0 }),
      fetchDelta: async () => ({ events: [], rejected: [], headSeq: 0 }),
    });
    // Each user's tab on its own engine host, whose one connection carries the awareness frames.
    const open = async (userId: string) => {
      const host = createInProcessHost({ models: [], wasm, transport: hub.createTransport(), dbName: `rt-${userId}`, opfsOptions: { getOpfsRoot: async () => null } });
      const store = new SyncedStore({ models: [], host, userId });
      await store.connect();
      return store;
    };
    const [alice, bob] = [await open("alice"), await open("bob")];
    const docA = new Y.Doc();
    const docB = new Y.Doc();
    writeRichText(docA.getXmlFragment(DESCRIPTION_FRAGMENT), "Hello world");
    Y.applyUpdate(docB, Y.encodeStateAsUpdate(docA));
    const awA = createYjsAwareness(alice, "doc:1", docA, { throttleMs: 0 });
    const awB = createYjsAwareness(bob, "doc:1", docB, { throttleMs: 0 });

    // Alice's caret sits after "Hello" (a Yjs relative position, as the editor publishes it).
    const textA = (docA.getXmlFragment(DESCRIPTION_FRAGMENT).get(0) as Y.XmlElement).get(0) as Y.XmlText;
    const at = Y.createRelativePositionFromTypeIndex(textA, 5);
    awA.setLocalState({ user: { name: "Alice", color: "#5e6ad2" }, cursor: { anchor: at, head: at } });

    // Bob types at the start before looking: the position still points after "Hello".
    const textB = (docB.getXmlFragment(DESCRIPTION_FRAGMENT).get(0) as Y.XmlElement).get(0) as Y.XmlText;
    textB.insert(0, ">> ");
    // Frames cross tab, host, server, host and tab.
    for (let i = 0; i < 50 && !awB.getStates().has(docA.clientID); i++) await new Promise((r) => setTimeout(r, 2));
    const remote = awB.getStates().get(docA.clientID) as { user: { name: string }; cursor: { head: unknown } };
    expect(remote.user.name).toBe("Alice");
    const head = Y.createAbsolutePositionFromRelativePosition(Y.createRelativePositionFromJSON(remote.cursor.head), docB);
    expect(head?.index).toBe(8);
    expect(textB.toString().slice(0, head!.index)).toBe(">> Hello");
    expect(awB.userIdOf(docA.clientID)).toBe("alice");
  });
});
