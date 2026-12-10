import * as Y from "yjs";

/** The `Y.XmlFragment` inside a page's body document that the editor binds to. */
export const BODY_FRAGMENT = "body";

type Inline = Y.XmlText;
type Block = Y.XmlElement;

function element(name: string, attrs: Record<string, unknown>, children: Array<Block | Inline>): Block {
  const el = new Y.XmlElement(name);
  for (const [key, value] of Object.entries(attrs)) el.setAttribute(key, value as string);
  if (children.length > 0) el.insert(0, children);
  return el;
}

const SPAN = /(\*\*[^*]+\*\*|`[^`]+`)/;

/** Text with `**bold**` and `code` spans. A mark is an attribute on the text run, named after the editor's mark. */
function inline(source: string): Inline[] {
  if (source === "") return [];
  const text = new Y.XmlText();
  let at = 0;
  for (const part of source.split(SPAN)) {
    if (part === "") continue;
    const bold = part.length > 4 && part.startsWith("**") && part.endsWith("**");
    const code = part.length > 2 && part.startsWith("`") && part.endsWith("`");
    const run = bold ? part.slice(2, -2) : code ? part.slice(1, -1) : part;
    text.insert(at, run, bold ? { bold: {} } : code ? { code: {} } : {});
    at += run.length;
  }
  return [text];
}

/**
 * Append editor content for a small Markdown subset: `#` headings, `1.` and `-` lists, `>`
 * quotes, `**bold**`, `code` spans and paragraphs. Element names are the editor's node names
 * (Tiptap StarterKit), which is all the editor needs to read content written without it: by the
 * seed, or by the writing assistant.
 */
export function writeRichText(fragment: Y.XmlFragment, markdown: string): void {
  const blocks: Block[] = [];
  let list = null as { kind: "orderedList" | "bulletList"; items: Block[] } | null;
  const closeList = () => {
    if (list) blocks.push(element(list.kind, {}, list.items));
    list = null;
  };
  for (const line of markdown.split("\n")) {
    const heading = /^(#{1,3}) (.*)$/.exec(line);
    const ordered = /^\d+\. (.*)$/.exec(line);
    const bullet = /^- (.*)$/.exec(line);
    const quote = /^> (.*)$/.exec(line);
    const item = ordered ?? bullet;
    if (item) {
      const kind = ordered ? "orderedList" : "bulletList";
      if (list?.kind !== kind) closeList();
      list ??= { kind, items: [] };
      list.items.push(element("listItem", {}, [element("paragraph", {}, inline(item[1]!))]));
      continue;
    }
    closeList();
    if (heading) blocks.push(element("heading", { level: heading[1]!.length }, inline(heading[2]!)));
    else if (quote) blocks.push(element("blockquote", {}, [element("paragraph", {}, inline(quote[1]!))]));
    else if (line.trim() !== "") blocks.push(element("paragraph", {}, inline(line)));
  }
  closeList();
  if (blocks.length > 0) fragment.insert(fragment.length, blocks);
}

/** A body document holding `markdown`, as one update (a `crdtUpdate` op carries it). */
export function richTextUpdate(markdown: string): Uint8Array {
  const doc = new Y.Doc();
  writeRichText(doc.getXmlFragment(BODY_FRAGMENT), markdown);
  return Y.encodeStateAsUpdate(doc);
}

/** The same Markdown subset as search text: the words, without the markup. */
export function markdownText(markdown: string): string {
  return markdown
    .split("\n")
    .map((line) => line.replace(/^(#{1,3} |\d+\. |- |> )/, "").replace(/\*\*([^*]+)\*\*/g, "$1").replace(/`([^`]+)`/g, "$1").trim())
    .filter(Boolean)
    .join("\n");
}

/** The headings of a body document, in order (the assistant outlines a page from them). */
export function bodyHeadings(doc: Y.Doc): string[] {
  const out: string[] = [];
  for (const node of doc.getXmlFragment(BODY_FRAGMENT).toArray()) {
    if (node instanceof Y.XmlElement && node.nodeName === "heading") out.push(blockText(node));
  }
  return out;
}

/** A body document as plain text, one block per line. */
export function bodyPlainText(doc: Y.Doc): string {
  const lines: string[] = [];
  const walk = (node: Y.XmlElement | Y.XmlText | Y.XmlHook) => {
    if (!(node instanceof Y.XmlElement)) return;
    const hasBlocks = node.toArray().some((c) => c instanceof Y.XmlElement);
    if (!hasBlocks) {
      const t = blockText(node).trim();
      if (t) lines.push(t);
      return;
    }
    for (const child of node.toArray()) walk(child);
  };
  for (const node of doc.getXmlFragment(BODY_FRAGMENT).toArray()) walk(node);
  return lines.join("\n");
}

function blockText(node: Y.XmlElement): string {
  let out = "";
  for (const child of node.toArray()) {
    if (child instanceof Y.XmlText) out += (child.toDelta() as Array<{ insert: unknown }>).map((d) => (typeof d.insert === "string" ? d.insert : "")).join("");
    else if (child instanceof Y.XmlElement) out += blockText(child);
  }
  return out;
}
