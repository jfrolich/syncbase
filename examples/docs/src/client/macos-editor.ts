import { type AwarenessFrame, createYjsAwareness } from "@syncbase/client";
import { signal } from "@syncbase/reactive";
import { Editor } from "@tiptap/core";
import { isChangeOrigin } from "@tiptap/extension-collaboration";
import * as Y from "yjs";
import { richTextOptions } from "./rich-text-options.ts";

type Page = {
  session: number;
  channel: string;
  clientId: string;
  user: { name: string; color: string };
  editable: boolean;
  updates: string[];
};
type Peer = Omit<AwarenessFrame, "payload" | "channel"> & { payload: string };

function apply(doc: Y.Doc, updates: string[]) {
  for (const encoded of updates) {
    if (encoded) Y.applyUpdate(doc, Uint8Array.from(atob(encoded), c => c.charCodeAt(0)), "remote");
  }
}

function openPage(page: Page) {
  const post = (message: object) => window.webkit.messageHandlers.docs.postMessage({ session: page.session, ...message });
  const doc = new Y.Doc();
  apply(doc, page.updates);

  // Reuse the web adapter's frame codec, peer removal and throttling. Swift owns the socket.
  const frames = signal(new Map<string, AwarenessFrame>());
  const awareness = createYjsAwareness({
    clientId: page.clientId,
    awareness: () => frames.get(),
    setAwareness: (_, payload) => post({ awareness: payload && new TextDecoder().decode(payload) }),
  }, page.channel, doc);

  const root = document.querySelector("main")!;
  const editor = new Editor({
    ...richTextOptions(doc, awareness, page.user),
    element: root,
    editable: page.editable,
  });
  doc.on("update", (update: Uint8Array, origin: unknown) => {
    if (origin !== "remote" && editor.isEditable) post({ update: Array.from(update) });
  });

  let previous = "";
  function selection() {
    const active = ["bold", "italic", "code", "bulletList", "orderedList", "blockquote", "codeBlock"]
      .filter(name => editor.isActive(name));
    for (const level of [2, 3]) {
      if (editor.isActive("heading", { level })) active.push(`h${level}`);
    }
    if (editor.can().undo()) active.push("undo");
    if (editor.can().redo()) active.push("redo");
    const key = `${editor.isFocused}:${active.join()}`;
    if (key === previous) return;
    previous = key;
    post({ active, focused: editor.isFocused });
  }
  editor.on("transaction", selection);
  editor.on("focus", selection);
  editor.on("blur", selection);
  selection();

  // The web viewport spans the whole body. Only AppKit knows which part is visible.
  editor.on("selectionUpdate", ({ transaction }) => {
    if (!editor.isFocused || isChangeOrigin(transaction)) return;
    const caret = editor.view.coordsAtPos(editor.state.selection.head);
    post({ caret: (caret.top + caret.bottom) / 2 + window.scrollY });
  });
  const resize = new ResizeObserver(() => post({ height: Math.ceil(root.getBoundingClientRect().height) }));
  resize.observe(root);
  return {
    apply: (updates: string[]) => apply(doc, updates),
    peers(peers: Peer[]) {
      frames.set(new Map(peers.map(peer => [peer.clientId, {
        ...peer, channel: page.channel, payload: new TextEncoder().encode(peer.payload),
      }])));
    },
    command(name: string) {
      if (!editor.isEditable) return;
      const chain = editor.chain().focus(undefined, { scrollIntoView: false });
      switch (name) {
        case "bold": return chain.toggleBold().run();
        case "italic": return chain.toggleItalic().run();
        case "code": return chain.toggleCode().run();
        case "h2": return chain.toggleHeading({ level: 2 }).run();
        case "h3": return chain.toggleHeading({ level: 3 }).run();
        case "bulletList": return chain.toggleBulletList().run();
        case "orderedList": return chain.toggleOrderedList().run();
        case "blockquote": return chain.toggleBlockquote().run();
        case "codeBlock": return chain.toggleCodeBlock().run();
        case "undo": return editor.commands.undo();
        case "redo": return editor.commands.redo();
      }
    },
    destroy() {
      resize.disconnect();
      editor.destroy();
      awareness.destroy();
      doc.destroy();
    },
  };
}

declare global {
  interface Window {
    webkit: { messageHandlers: { docs: { postMessage(message: object): void } } };
    openPage(page: Page): void;
    bodyEditor?: ReturnType<typeof openPage>;
  }
}

window.openPage = page => {
  window.bodyEditor?.destroy();
  window.bodyEditor = openPage(page);
};
