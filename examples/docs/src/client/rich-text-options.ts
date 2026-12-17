import type { SyncbaseYjsAwareness } from "@syncbase/client";
import { Collaboration } from "@tiptap/extension-collaboration";
import { CollaborationCaret } from "@tiptap/extension-collaboration-caret";
import { Placeholder } from "@tiptap/extensions";
import { StarterKit } from "@tiptap/starter-kit";
import type * as Y from "yjs";
import { BODY_FRAGMENT } from "../shared/rich-text.ts";

/** The browser and the Mac body editor must interpret the same Y.XmlFragment identically. */
export function richTextOptions(doc: Y.Doc, awareness: SyncbaseYjsAwareness, user: { name: string; color: string }) {
  return {
    extensions: [
      // Yjs owns per-user history. A trailing paragraph would make opening a page a write.
      StarterKit.configure({ undoRedo: false, link: false, trailingNode: false }),
      Collaboration.configure({ document: doc, field: BODY_FRAGMENT }),
      CollaborationCaret.configure({ provider: { awareness }, user }),
      Placeholder.configure({ placeholder: "Start writing, or ask the assistant for a draft…" }),
    ],
    editorProps: { attributes: { class: "docs-prose", "aria-label": "Page body", role: "textbox" } },
  };
}
