/**
 * Rich-text editor (Tiptap) bound to a syncbase CRDT field.
 *
 * A `@crdtField(yjsCodec)` field is a plain `Y.Doc`. Tiptap's Collaboration extension edits a
 * `Y.XmlFragment` inside that document, and the field turns every local Yjs update into a
 * `crdtUpdate` mutation: optimistic locally, merged on the server, pushed to the other clients.
 * Remote cursors travel on a syncbase awareness channel (`useYjsAwareness`).
 * No Yjs provider or second connection is involved.
 */
import * as stylex from "@stylexjs/stylex";
import { color, font, radius, text } from "@syncbase/ui/tokens.stylex";
import type { SyncbaseYjsAwareness } from "@syncbase/client";
import { Collaboration } from "@tiptap/extension-collaboration";
import { CollaborationCaret } from "@tiptap/extension-collaboration-caret";
import { Placeholder } from "@tiptap/extensions";
import { type Editor, EditorContent, useEditor, useEditorState } from "@tiptap/react";
import { StarterKit } from "@tiptap/starter-kit";
import { Bold, Code, Heading2, Italic, List, ListOrdered, type LucideIcon, TextQuote } from "lucide-react";
import { useEffect, useReducer } from "react";
import type * as Y from "yjs";
import { DESCRIPTION_FRAGMENT } from "../shared/rich-text.ts";
import "./rich-text.css";

export function RichTextEditor({
  doc,
  awareness,
  user,
  label,
  placeholder,
}: {
  /** The CRDT field's document (`useCrdt(model, "field").doc`). */
  doc: Y.Doc;
  /** Where cursors are shared (`useYjsAwareness(channel, doc)`). */
  awareness: SyncbaseYjsAwareness;
  /** How this user's cursor is labelled for the others. */
  user: { name: string; color: string };
  label: string;
  placeholder: string;
}) {
  const editor = useEditor(
    {
      extensions: [
        // Undo is per user and comes from the CRDT, so ProseMirror's own history is off.
        // No trailing node: it appends an empty paragraph on load, which would make opening
        // an issue a write, and two clients opening it at once would each add one.
        StarterKit.configure({ undoRedo: false, link: false, trailingNode: false }),
        Collaboration.configure({ document: doc, field: DESCRIPTION_FRAGMENT }),
        CollaborationCaret.configure({ provider: { awareness }, user }),
        Placeholder.configure({ placeholder }),
      ],
      editorProps: { attributes: { class: "sb-rich-text", "aria-label": label, role: "textbox" } },
    },
    [doc, awareness],
  );

  // A changed name or colour relabels the cursor without rebuilding the editor.
  useEffect(() => {
    editor?.commands.updateUser(user);
  }, [editor, user.name, user.color]);

  return (
    <div {...stylex.props(s.root)}>
      <Toolbar editor={editor} />
      <EditorContent editor={editor} />
    </div>
  );
}

/** The other users whose cursor is in the document right now, by server-verified user id. */
export function useEditingPeers(awareness: SyncbaseYjsAwareness | null): string[] {
  const [, changed] = useReducer((n: number) => n + 1, 0);
  useEffect(() => {
    if (!awareness) return;
    awareness.on("change", changed);
    return () => awareness.off("change", changed);
  }, [awareness]);
  if (!awareness) return [];
  const users = new Set<string>();
  for (const [clientID, state] of awareness.getStates()) {
    const userId = awareness.userIdOf(clientID);
    if (userId && state.cursor != null) users.add(userId);
  }
  return [...users];
}

type Action = { name: string; icon: LucideIcon; active: (e: Editor) => boolean; run: (e: Editor) => void };

const ACTIONS: Action[] = [
  { name: "Bold", icon: Bold, active: (e) => e.isActive("bold"), run: (e) => e.chain().focus().toggleBold().run() },
  { name: "Italic", icon: Italic, active: (e) => e.isActive("italic"), run: (e) => e.chain().focus().toggleItalic().run() },
  { name: "Code", icon: Code, active: (e) => e.isActive("code"), run: (e) => e.chain().focus().toggleCode().run() },
  {
    name: "Heading",
    icon: Heading2,
    active: (e) => e.isActive("heading", { level: 2 }),
    run: (e) => e.chain().focus().toggleHeading({ level: 2 }).run(),
  },
  {
    name: "Bullet list",
    icon: List,
    active: (e) => e.isActive("bulletList"),
    run: (e) => e.chain().focus().toggleBulletList().run(),
  },
  {
    name: "Numbered list",
    icon: ListOrdered,
    active: (e) => e.isActive("orderedList"),
    run: (e) => e.chain().focus().toggleOrderedList().run(),
  },
  {
    name: "Quote",
    icon: TextQuote,
    active: (e) => e.isActive("blockquote"),
    run: (e) => e.chain().focus().toggleBlockquote().run(),
  },
];

function Toolbar({ editor }: { editor: Editor | null }) {
  // The editor does not re-render React on every keystroke; this subscribes to just the active marks.
  const active = useEditorState({
    editor,
    selector: ({ editor: e }) => (e ? ACTIONS.map((a) => a.active(e)).join() : ""),
  });
  const flags = (active ?? "").split(",");
  return (
    <div role="toolbar" aria-label="Formatting" {...stylex.props(s.toolbar)}>
      {ACTIONS.map((action, i) => (
        <button
          key={action.name}
          type="button"
          title={action.name}
          aria-label={action.name}
          aria-pressed={flags[i] === "true"}
          disabled={!editor}
          // Keep the text selection: the button must not take focus.
          onMouseDown={(e) => e.preventDefault()}
          onClick={() => editor && action.run(editor)}
          {...stylex.props(s.tool, flags[i] === "true" && s.toolActive)}
        >
          <action.icon size={14} />
        </button>
      ))}
    </div>
  );
}

const s = stylex.create({
  // Plain custom properties, so `rich-text.css` can style ProseMirror's content with the design tokens.
  root: {
    display: "flex",
    flexDirection: "column",
    gap: 6,
    "--rt-text": color.textSecondary,
    "--rt-strong": color.text,
    "--rt-muted": color.textFaint,
    "--rt-border": color.border,
    "--rt-code": color.sunken,
    "--rt-mono": font.mono,
    "--rt-size": text.lg,
  },
  toolbar: { display: "flex", alignItems: "center", gap: 2, marginLeft: -6 },
  tool: {
    appearance: "none",
    display: "inline-flex",
    alignItems: "center",
    justifyContent: "center",
    width: 26,
    height: 26,
    flexShrink: 0,
    padding: 0,
    borderWidth: 0,
    borderRadius: radius.md,
    backgroundColor: { default: "transparent", ":hover": color.hover },
    color: color.textMuted,
    cursor: "default",
  },
  toolActive: { backgroundColor: { default: color.active, ":hover": color.active }, color: color.text },
});
