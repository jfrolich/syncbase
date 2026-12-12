/**
 * The writing assistant. It is scripted (no model call): each action reads a page and returns
 * the edits it proposes as ordinary mutation ops. The app writes them into a named overlay, so
 * nobody else sees them until the person reviewing promotes the overlay.
 */
import { LwwSetCrdtCodec, type MutationOp } from "@syncbase/client";
import { markdownText, richTextUpdate } from "./rich-text.ts";

export type AssistantAction = "tighten" | "publish" | "followup";

export const ASSISTANT_ACTIONS: ReadonlyArray<{ key: AssistantAction; label: string; description: string }> = [
  { key: "tighten", label: "Tighten summary & polish metadata", description: "Cut filler from the summary and suggest tags." },
  { key: "publish", label: "Prepare for publication", description: "Resolve open comments and publish a new revision." },
  { key: "followup", label: "Draft follow-up subpage", description: "Turn the page's sections into a checklist page." },
];

/** What the assistant reads of a page. */
export interface PageInput {
  id: string;
  title: string;
  summary: string;
  bodyText: string;
  headings: string[];
  status: string;
  revision: number;
  tags: string[];
  spaceId: string;
  syncGroup: string;
}

/** One line of the proposal's diff. */
export type Change =
  | { kind: "field"; label: string; before: string; after: string }
  | { kind: "tags"; label: string; added: string[] }
  | { kind: "comments"; label: string; count: number }
  | { kind: "page"; label: string; title: string; outline: string[] };

export interface Proposal {
  action: AssistantAction;
  title: string;
  changes: Change[];
  ops: MutationOp[];
  /** The page the proposal creates, if any (the tree shows it while previewing). */
  newPageId?: string;
}

const FILLER: Array<[RegExp, string]> = [
  [/\b(basically|really|pretty much|actually|very|just|simply|quite|literally)\s+/gi, ""],
  [/^this (page|doc|document) (is|gives you|provides) (an? )?/i, ""],
  [/\bin order to\b/gi, "to"],
  [/\b(that )?you will (actually )?need\b/gi, "you need"],
  [/\bdetailed overview of\s+/gi, ""],
  [/\b(during|in) your first week at the company\b/gi, "in your first week"],
  [/\s+at the company\b/gi, ""],
  [/\s{2,}/g, " "],
];

/** The summary without filler words, starting with a capital and ending in a period. */
export function tightenSummary(summary: string): string {
  let out = summary.trim();
  for (const [pattern, replacement] of FILLER) out = out.replace(pattern, replacement);
  out = out.trim();
  if (!out) return out;
  out = out[0]!.toUpperCase() + out.slice(1);
  return /[.!?]$/.test(out) ? out : `${out}.`;
}

const TOPICS: Array<[RegExp, string]> = [
  [/\b(first week|onboarding|buddy|day one)\b/i, "onboarding"],
  [/\b(day one|first week|new hires?)\b/i, "new-hires"],
  [/\b(incident|on-call|sev ?\d|rollback)\b/i, "incidents"],
  [/\b(rfc|proposal|design)\b/i, "rfc"],
  [/\b(crdt|yjs|sync|replica)\b/i, "sync"],
  [/\b(policy|expenses?|travel)\b/i, "policy"],
  [/\b(strategy|bets|board)\b/i, "strategy"],
  [/\b(writing|docs?)\b/i, "writing"],
  [/\b(checklist|steps)\b/i, "checklist"],
];

/** Up to two tags the page's text is about that it does not have yet. */
export function suggestTags(page: Pick<PageInput, "title" | "summary" | "bodyText" | "tags">): string[] {
  const text = `${page.title}\n${page.summary}\n${page.bodyText}`;
  const out: string[] = [];
  for (const [pattern, tag] of TOPICS) {
    if (out.length < 2 && pattern.test(text) && !page.tags.includes(tag) && !out.includes(tag)) out.push(tag);
  }
  return out;
}

function addTags(tags: string[], at: number): Uint8Array {
  const doc = LwwSetCrdtCodec.createDoc();
  tags.forEach((tag, i) => doc.add(tag, at + i));
  return LwwSetCrdtCodec.encodeState(doc);
}

/** First sentence of the body, as a summary for a page that has none. */
function firstSentence(text: string): string {
  const line = text.split("\n").find((l) => l.split(" ").length > 4) ?? "";
  const sentence = /^(.*?[.!?])(\s|$)/.exec(line)?.[1] ?? line;
  return sentence.length > 160 ? `${sentence.slice(0, 157).trimEnd()}…` : sentence;
}

/**
 * The edits an action proposes for `page`. `openComments` are the ids of its unresolved
 * comments; `by` and `at` say who reviews and when (the ops carry them, commands read no clock).
 */
export function proposeEdits(
  action: AssistantAction,
  page: PageInput,
  ctx: { openComments: string[]; by: string; at: number; newPageId: string; newPageSortKey: string },
): Proposal {
  const groups = [page.syncGroup];
  const target = { model: "DocPage", id: page.id, syncGroups: groups };
  const changes: Change[] = [];
  const ops: MutationOp[] = [];

  if (action === "tighten") {
    const summary = page.summary.trim() ? tightenSummary(page.summary) : firstSentence(page.bodyText);
    if (summary && summary !== page.summary) {
      changes.push({ kind: "field", label: "Summary", before: page.summary, after: summary });
      ops.push({ op: "patch", ...target, fields: { summary, updatedBy: ctx.by, updatedAt: ctx.at } });
    }
    const tags = suggestTags(page);
    if (tags.length > 0) {
      changes.push({ kind: "tags", label: "Tags", added: tags });
      ops.push({ op: "crdtUpdate", ...target, field: "tags", update: addTags(tags, ctx.at) });
    }
    return { action, title: "Tightened summary and metadata", changes, ops };
  }

  if (action === "publish") {
    if (!page.summary.trim()) {
      const summary = firstSentence(page.bodyText);
      changes.push({ kind: "field", label: "Summary", before: "", after: summary });
      ops.push({ op: "patch", ...target, fields: { summary } });
    }
    if (ctx.openComments.length > 0) {
      changes.push({ kind: "comments", label: "Comments", count: ctx.openComments.length });
      for (const id of ctx.openComments) {
        ops.push({ op: "command", name: "toggleCommentResolved", model: "DocComment", id, payload: { by: ctx.by }, syncGroups: groups });
      }
    }
    if (!page.tags.includes("reviewed")) {
      changes.push({ kind: "tags", label: "Tags", added: ["reviewed"] });
      ops.push({ op: "crdtUpdate", ...target, field: "tags", update: addTags(["reviewed"], ctx.at) });
    }
    changes.push({ kind: "field", label: "Status", before: page.status, after: `published · rev ${page.revision + 1}` });
    ops.push({ op: "command", name: "publishPage", ...target, payload: { by: ctx.by, at: ctx.at } });
    return { action, title: "Ready to publish", changes, ops };
  }

  const sections = page.headings.length > 0 ? page.headings : ["Next steps"];
  const questions = page.bodyText.split("\n").filter((l) => l.trim().endsWith("?"));
  const markdown = [
    "## Next steps",
    ...sections.map((h) => `- Follow up on **${h}**: owner and date to confirm`),
    ...(questions.length > 0 ? ["## Open questions", ...questions.map((q) => `- ${q}`)] : []),
    "## Decisions",
    `Record decisions here as they are made, and link back to **${page.title}**.`,
  ].join("\n");
  const title = `${page.title}: follow-ups`;
  const outline = [...sections.map((h) => `Follow up on ${h}`), ...questions].slice(0, 6);
  changes.push({ kind: "page", label: "New subpage", title, outline });
  const child = { model: "DocPage", id: ctx.newPageId, syncGroups: groups };
  ops.push({
    op: "put",
    ...child,
    fields: {
      spaceId: page.spaceId,
      parentId: page.id,
      syncGroup: page.syncGroup,
      title,
      summary: `Next steps and open questions from ${page.title}.`,
      bodyText: markdownText(markdown),
      icon: "🧭",
      status: "draft",
      revision: 0,
      publishedBy: "",
      publishedAt: 0,
      createdBy: "assistant",
      updatedBy: ctx.by,
      updatedAt: ctx.at,
      sortKey: ctx.newPageSortKey,
    },
  });
  ops.push({ op: "crdtUpdate", ...child, field: "body", update: richTextUpdate(markdown) });
  ops.push({ op: "crdtUpdate", ...child, field: "tags", update: addTags(["follow-up"], ctx.at) });
  return { action, title: "Drafted a follow-up page", changes, ops, newPageId: ctx.newPageId };
}
