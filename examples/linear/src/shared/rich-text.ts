import * as Y from "yjs";

/** The `Y.XmlFragment` inside an issue's description document that the rich-text editor binds to. */
export const DESCRIPTION_FRAGMENT = "body";
/** Earlier builds kept the description as plain text under this name. */
const LEGACY_DESCRIPTION_TEXT = "content";

type Inline = Y.XmlText;
type Block = Y.XmlElement;

function element(name: string, attrs: Record<string, unknown>, children: Array<Block | Inline>): Block {
  const el = new Y.XmlElement(name);
  for (const [key, value] of Object.entries(attrs)) el.setAttribute(key, value as string);
  if (children.length > 0) el.insert(0, children);
  return el;
}

/** Text with `code` spans. A mark is an attribute on the text run, named after the editor's mark. */
function inline(source: string): Inline[] {
  if (source === "") return [];
  const text = new Y.XmlText();
  let at = 0;
  for (const part of source.split(/(`[^`]+`)/)) {
    if (part === "") continue;
    const isCode = part.length > 2 && part.startsWith("`") && part.endsWith("`");
    const run = isCode ? part.slice(1, -1) : part;
    text.insert(at, run, isCode ? { code: {} } : {});
    at += run.length;
  }
  return [text];
}

/**
 * Append editor content for a small Markdown subset: `#` headings, `1.` and `-` lists,
 * `code` spans and paragraphs. Element names are the editor's node names (Tiptap StarterKit),
 * which is all the editor needs to read content that was written without it, e.g. by a server.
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
    else if (line.trim() !== "") blocks.push(element("paragraph", {}, inline(line)));
  }
  closeList();
  if (blocks.length > 0) fragment.insert(fragment.length, blocks);
}

/**
 * A description written before the rich-text editor existed is converted the first time it is opened.
 *
 * Two clients may do this at the same moment, and the result must not appear twice. So the new
 * content is built in a scratch document whose client id is derived from the old text: both clients
 * then produce the same Yjs items, and merging identical items is a no-op.
 */
export function convertLegacyDescription(doc: Y.Doc): void {
  const legacy = doc.getText(LEGACY_DESCRIPTION_TEXT);
  if (legacy.length === 0 || doc.getXmlFragment(DESCRIPTION_FRAGMENT).length > 0) return;
  const source = legacy.toString();
  const scratch = new Y.Doc();
  scratch.clientID = hash32(source);
  writeRichText(scratch.getXmlFragment(DESCRIPTION_FRAGMENT), source);
  doc.transact(() => {
    Y.applyUpdate(doc, Y.encodeStateAsUpdate(scratch));
    legacy.delete(0, legacy.length);
  });
}

/** FNV-1a. */
function hash32(value: string): number {
  let h = 0x811c9dc5;
  for (let i = 0; i < value.length; i++) h = Math.imul(h ^ value.charCodeAt(i), 0x01000193);
  return h >>> 0;
}
