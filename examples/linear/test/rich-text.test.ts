import { describe, expect, test } from "bun:test";
import { getSchema } from "@tiptap/react";
import { StarterKit } from "@tiptap/starter-kit";
import { yXmlFragmentToProseMirrorRootNode } from "@tiptap/y-tiptap";
import * as Y from "yjs";
import { DESCRIPTION_FRAGMENT, convertLegacyDescription, writeRichText } from "../src/shared/rich-text.ts";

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
});
