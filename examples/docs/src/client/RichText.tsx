/**
 * Page body editor (Tiptap) bound to a syncbase CRDT field.
 *
 * `DocPage.body` is a `@crdtField(yjsCodec)`: a plain `Y.Doc`. Tiptap's Collaboration extension
 * edits a `Y.XmlFragment` inside it, and the field turns every local Yjs update into a
 * `crdtUpdate` mutation: optimistic locally, merged on the server, pushed to the other readers.
 * Remote carets travel on a syncbase awareness channel (`useYjsAwareness`).
 */
import * as stylex from "@stylexjs/stylex";
import type { SyncbaseYjsAwareness } from "@syncbase/client";
import { color, font, radius } from "@syncbase/ui/tokens.stylex";
import { Collaboration } from "@tiptap/extension-collaboration";
import { CollaborationCaret } from "@tiptap/extension-collaboration-caret";
import { Placeholder } from "@tiptap/extensions";
import { type Editor, EditorContent, useEditor, useEditorState } from "@tiptap/react";
import { StarterKit } from "@tiptap/starter-kit";
import { ySyncPluginKey } from "@tiptap/y-tiptap";
import { Bold, Code, Heading2, Heading3, Italic, List, ListOrdered, type LucideIcon, TextQuote } from "lucide-react";
import { useEffect, useRef } from "react";
import type * as Y from "yjs";
import { BODY_FRAGMENT } from "../shared/rich-text.ts";
import "./rich-text.css";

export function RichTextEditor({
  doc,
  awareness,
  user,
  editable,
  onLocalChange,
}: {
  doc: Y.Doc;
  awareness: SyncbaseYjsAwareness;
  user: { name: string; color: string };
  editable: boolean;
  /** The local user changed the text (not a remote update): keep derived fields current. */
  onLocalChange: () => void;
}) {
  const changed = useRef(onLocalChange);
  changed.current = onLocalChange;
  const editor = useEditor(
    {
      editable,
      extensions: [
        // Undo is per user and comes from the CRDT, so ProseMirror's own history is off. No
        // trailing node: it appends a paragraph on load, which would make opening a page a write.
        StarterKit.configure({ undoRedo: false, link: false, trailingNode: false }),
        Collaboration.configure({ document: doc, field: BODY_FRAGMENT }),
        CollaborationCaret.configure({ provider: { awareness }, user }),
        Placeholder.configure({ placeholder: "Start writing, or ask the assistant for a draft…" }),
      ],
      editorProps: { attributes: { class: "docs-prose", "aria-label": "Page body", role: "textbox" } },
      onUpdate: ({ transaction }) => {
        // Remote Yjs updates reach ProseMirror as transactions too; only ours change derived fields.
        if ((transaction.getMeta(ySyncPluginKey) as { isChangeOrigin?: boolean } | undefined)?.isChangeOrigin) return;
        changed.current();
      },
    },
    [doc, awareness],
  );

  useEffect(() => {
    editor?.commands.updateUser(user);
  }, [editor, user.name, user.color]);
  useEffect(() => {
    editor?.setEditable(editable);
  }, [editor, editable]);

  return (
    <div {...stylex.props(s.root)}>
      {editable && <Toolbar editor={editor} />}
      <EditorContent editor={editor} />
    </div>
  );
}

type Action = { name: string; icon: LucideIcon; active: (e: Editor) => boolean; run: (e: Editor) => void };

const ACTIONS: Action[] = [
  { name: "Bold", icon: Bold, active: (e) => e.isActive("bold"), run: (e) => e.chain().focus().toggleBold().run() },
  { name: "Italic", icon: Italic, active: (e) => e.isActive("italic"), run: (e) => e.chain().focus().toggleItalic().run() },
  { name: "Code", icon: Code, active: (e) => e.isActive("code"), run: (e) => e.chain().focus().toggleCode().run() },
  { name: "Heading", icon: Heading2, active: (e) => e.isActive("heading", { level: 2 }), run: (e) => e.chain().focus().toggleHeading({ level: 2 }).run() },
  { name: "Subheading", icon: Heading3, active: (e) => e.isActive("heading", { level: 3 }), run: (e) => e.chain().focus().toggleHeading({ level: 3 }).run() },
  { name: "Bullet list", icon: List, active: (e) => e.isActive("bulletList"), run: (e) => e.chain().focus().toggleBulletList().run() },
  { name: "Numbered list", icon: ListOrdered, active: (e) => e.isActive("orderedList"), run: (e) => e.chain().focus().toggleOrderedList().run() },
  { name: "Quote", icon: TextQuote, active: (e) => e.isActive("blockquote"), run: (e) => e.chain().focus().toggleBlockquote().run() },
];

function Toolbar({ editor }: { editor: Editor | null }) {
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
  // Plain custom properties, so `rich-text.css` can style ProseMirror's content with the tokens.
  root: {
    display: "flex",
    flexDirection: "column",
    gap: 20,
    "--rt-text": color.textSecondary,
    "--rt-strong": color.text,
    "--rt-muted": color.textMuted,
    "--rt-faint": color.textFaint,
    "--rt-border": color.border,
    "--rt-code": color.sunken,
    "--rt-accent": color.accent,
    "--rt-mono": font.mono,
  },
  toolbar: {
    position: "sticky",
    top: 0,
    zIndex: 2,
    display: "flex",
    alignItems: "center",
    gap: 1,
    alignSelf: "flex-start",
    padding: 2,
    marginLeft: -2,
    borderRadius: radius.md,
    backgroundColor: color.panel,
  },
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
    color: color.textFaint,
    cursor: "pointer",
  },
  toolActive: { backgroundColor: { default: color.active, ":hover": color.active }, color: color.text },
});
