import { LwwSetCrdtCodec, type MutationOp, fractionalKeysBetween, type PendingMutation, type ScalarValue, stableId } from "@syncbase/client";
import { ALL_SPACE_GROUPS, SPACE_GROUPS, type SpaceGroup } from "../src/shared/access.ts";
import { markdownText, richTextUpdate } from "../src/shared/rich-text.ts";

export { docsGroupsFor, docsWriteCheck } from "../src/shared/access.ts";

/** Sync groups the docs seed writes into. */
export const DOCS_SEED_GROUPS: string[] = [...ALL_SPACE_GROUPS];

/** Seed time: a fixed instant, so every server seeds the same rows. */
const T = Date.UTC(2026, 11, 7, 9, 0);
const HOUR = 3_600_000;

interface SeedSpace {
  id: string;
  name: string;
  icon: string;
  description: string;
  group: SpaceGroup;
  visibility: "public" | "team" | "private";
}

const SPACES: SeedSpace[] = [
  { id: "handbook", name: "Company Handbook", icon: "📘", description: "How we work, for everyone at Acme and our guests.", group: SPACE_GROUPS.handbook, visibility: "public" },
  { id: "eng", name: "Engineering RFCs", icon: "🛠️", description: "Design proposals, runbooks and decisions of the engineering team.", group: SPACE_GROUPS.eng, visibility: "team" },
  { id: "exec", name: "Exec Strategy", icon: "🧭", description: "Strategy, planning and board material. Leadership only.", group: SPACE_GROUPS.exec, visibility: "private" },
];

interface SeedComment {
  author: string;
  body: string;
  resolved?: boolean;
  hoursAgo: number;
}

interface SeedPage {
  id: string;
  space: string;
  parent?: string;
  title: string;
  icon: string;
  summary: string;
  status: "draft" | "published" | "archived";
  author: string;
  hoursAgo: number;
  /** Fractional index among the pages under the same parent. */
  sortKey: string;
  tags: string[];
  body: string;
  comments?: SeedComment[];
}

const PAGES: SeedPage[] = [
  {
    id: "welcome",
    space: "handbook",
    title: "Welcome to Acme",
    icon: "👋",
    summary: "Who we are, what we value, and where to find things in your first month.",
    status: "published",
    author: "priya",
    hoursAgo: 240,
    sortKey: "a1",
    tags: ["culture", "start-here"],
    body: `## Why we exist
Acme builds tools that make teams faster without making them louder. We ship small, we write things down, and we assume good intent.

## What we value
- **Clarity over cleverness.** A plain sentence beats a clever slide.
- **Ownership.** If you see it, you own it until you hand it off explicitly.
- **Calm urgency.** We move fast on the things that matter and slow down on the things that last.

## Where things live
1. Decisions and proposals live in **Engineering RFCs**.
2. Policies and how-tos live here, in the **Company Handbook**.
3. Anything you cannot find: ask in \`#help-handbook\` and we will write it down.

> The handbook is a living document. If something is wrong, fix it. That is what it is for.`,
    comments: [
      { author: "bob", body: "Could we link the buddy program from the third list item?", hoursAgo: 30 },
      { author: "carol", body: "Really helpful as a first read, thank you!", hoursAgo: 6 },
    ],
  },
  {
    id: "first-week",
    space: "handbook",
    parent: "welcome",
    title: "Your first week",
    icon: "🗓️",
    summary:
      "This page is basically a really detailed overview of pretty much everything that you will actually need to do in order to get set up during your very first week at the company.",
    status: "draft",
    author: "priya",
    hoursAgo: 20,
    sortKey: "a1",
    tags: ["onboarding"],
    body: `## Day one
- Pick up your laptop and set up single sign-on.
- Meet your **onboarding buddy**; they are your first stop for every question.
- Join \`#announcements\`, \`#help-handbook\` and your team channel.

## Days two to four
- Shadow two customer calls and write down one surprise from each.
- Read the three most recent RFCs in your area.
- Ship a small change to production with your buddy.

## Day five
Write a short note on what confused you this week. We use it to improve this page.`,
    comments: [
      { author: "alice", body: "The summary is long-winded; can we tighten it before publishing?", hoursAgo: 4 },
      { author: "bob", body: "Added the production change step, it was the best part of my first week.", hoursAgo: 3, resolved: true },
    ],
  },
  {
    id: "remote-work",
    space: "handbook",
    parent: "welcome",
    title: "Remote work & travel",
    icon: "🌍",
    summary: "Where you can work from, how we meet in person, and what we cover when you travel.",
    status: "published",
    author: "priya",
    hoursAgo: 96,
    sortKey: "a2",
    tags: ["policy", "travel"],
    body: `## Working from anywhere
You can work from any country where we have a legal entity, for up to **90 days a year** outside your home country.

## Meeting in person
Teams meet twice a year for an offsite. We cover travel, lodging and meals; book through the travel portal at least three weeks ahead.

## Expenses
- Economy class for flights under six hours.
- A coworking membership up to **€250 a month**.
- Submit receipts within 30 days.`,
  },
  {
    id: "writing-guide",
    space: "handbook",
    title: "How we write",
    icon: "✍️",
    summary: "A short guide to writing docs people actually read: lead with the point, cut the rest.",
    status: "published",
    author: "alice",
    hoursAgo: 150,
    sortKey: "a2",
    tags: ["writing", "culture"],
    body: `## Lead with the point
Put the decision, answer or ask in the first two sentences. Readers decide in ten seconds whether to keep going.

## Write for skimmers
- One idea per paragraph.
- Headings that state a finding, not a topic.
- Lists only when the content is list-shaped.

## Cut ruthlessly
Delete "basically", "really" and "in order to". If a sentence survives without a word, the word goes.`,
  },
  {
    id: "rfc-sync",
    space: "eng",
    title: "RFC-012: Local-first sync engine",
    icon: "⚡",
    summary: "Move reads to the device and writes to an optimistic queue, so every screen renders in one frame.",
    status: "draft",
    author: "bob",
    hoursAgo: 12,
    sortKey: "a1",
    tags: ["rfc", "sync", "performance"],
    body: `## Problem
Every screen in the app waits on at least one network round trip. On a mobile connection that is **400 ms** before anything useful renders.

## Proposal
Keep a replica of what each user may see on their device, answer every query locally, and send writes through an optimistic queue that the server sequences.

1. Instant models load with the bootstrap; large tables load as partial slices.
2. Writes apply locally first and replay after a reconnect.
3. Text fields that several people edit use a CRDT instead of last-writer-wins.

## Open questions
- How do we evict rows from a replica when a user loses access?
- What is the budget for the first bootstrap on a large workspace?`,
    comments: [
      { author: "dmitri", body: "For eviction: sync groups already give us this, revoked rows are purged locally.", hoursAgo: 9 },
      { author: "alice", body: "Let's add a rollout plan section before this goes to review.", hoursAgo: 2 },
    ],
  },
  {
    id: "rfc-sync-conflicts",
    space: "eng",
    parent: "rfc-sync",
    title: "Appendix: conflict scenarios",
    icon: "🔀",
    summary: "Concrete cases of concurrent edits and how each one resolves.",
    status: "draft",
    author: "dmitri",
    hoursAgo: 10,
    sortKey: "a1",
    tags: ["rfc", "crdt"],
    body: `## Two people rename the same page
Fields merge per field, last writer wins. Both see the later title within one round trip.

## Two people edit the same paragraph
The body is a Yjs document, so both insertions survive and interleave by position.

## Two people tag the same page
Tags are an LWW set: adding \`urgent\` and removing \`draft\` at the same time keeps both changes.`,
  },
  {
    id: "oncall",
    space: "eng",
    title: "On-call runbook",
    icon: "🚨",
    summary: "What to do in the first fifteen minutes of an incident, and who to call.",
    status: "published",
    author: "dmitri",
    hoursAgo: 72,
    sortKey: "a2",
    tags: ["runbook", "incidents"],
    body: `## First five minutes
1. Acknowledge the page and post in \`#incidents\`.
2. Check the status dashboard for error rate and latency.
3. Decide: roll back, or mitigate in place.

## Escalation
- Sev 1: page the incident commander and the engineering manager.
- Sev 2: post in the team channel and keep a timeline.

## After
Write the review within **two working days**. Blameless, specific, with owners for each follow-up.`,
    comments: [{ author: "bob", body: "Should we add the rollback command for the edge workers here?", hoursAgo: 40, resolved: true }],
  },
  {
    id: "strategy-2027",
    space: "exec",
    title: "2027 strategy: focus & bets",
    icon: "🎯",
    summary: "Three bets for 2027, what we will stop doing, and how we will know it worked.",
    status: "draft",
    author: "alice",
    hoursAgo: 8,
    sortKey: "a1",
    tags: ["strategy", "confidential"],
    body: `## The three bets
1. **Local-first everywhere.** Every product surface renders from the device.
2. **Agents as teammates.** Agents propose; people approve.
3. **Enterprise readiness.** SSO, audit logs and data residency by Q3.

## What we stop
- Custom one-off integrations for single customers.
- The legacy reporting product, sunset by end of Q2.

## How we will know
Net revenue retention above **125%** and p95 interaction latency under **50 ms**.`,
    comments: [{ author: "alice", body: "Need finance's numbers before the board pre-read.", hoursAgo: 5 }],
  },
  {
    id: "board-q4",
    space: "exec",
    parent: "strategy-2027",
    title: "Board update: Q4 2026",
    icon: "📈",
    summary: "Quarter results, hiring, and the asks for the board.",
    status: "draft",
    author: "alice",
    hoursAgo: 3,
    sortKey: "a1",
    tags: ["board", "confidential"],
    body: `## Results
ARR grew **18%** quarter over quarter. Gross margin held at 81%.

## Hiring
We closed four of six engineering roles; two remain open into Q1.

## Asks
- Approve the 2027 operating plan.
- Introductions to two enterprise design partners.`,
  },
];

function put(model: string, id: string, fields: Record<string, ScalarValue>, group: string): MutationOp {
  return { op: "put", model, id, fields, syncGroups: [group] };
}

/** Seed mutations for the docs workspace (shared by the Bun dev server and the Cloudflare demo rooms). */
export function docsSeedMutations(): PendingMutation[] {
  const ops: MutationOp[] = [];
  // Without jitter, so every server seeds the same keys.
  const spaceKeys = fractionalKeysBetween(null, null, SPACES.length, { jitter: false });
  SPACES.forEach((s, i) => {
    ops.push(put("Space", stableId(s.id), { name: s.name, slug: s.id, icon: s.icon, description: s.description, syncGroup: s.group, visibility: s.visibility, sortKey: spaceKeys[i]! }, s.group));
  });
  for (const p of PAGES) {
    const pageId = stableId(p.id);
    const group = SPACES.find((s) => s.id === p.space)!.group;
    const updatedAt = T - p.hoursAgo * HOUR;
    const published = p.status === "published";
    ops.push(
      put(
        "DocPage",
        pageId,
        {
          spaceId: stableId(p.space),
          parentId: p.parent ? stableId(p.parent) : "",
          syncGroup: group,
          title: p.title,
          summary: p.summary,
          bodyText: markdownText(p.body),
          icon: p.icon,
          status: p.status,
          revision: published ? 1 : 0,
          publishedBy: published ? p.author : "",
          publishedAt: published ? updatedAt : 0,
          createdBy: p.author,
          updatedBy: p.author,
          updatedAt,
          sortKey: p.sortKey,
        },
        group,
      ),
    );
    ops.push({ op: "crdtUpdate", model: "DocPage", id: pageId, field: "body", update: richTextUpdate(p.body), syncGroups: [group] });
    // Fixed timestamps: the set's state is the same on every server.
    const tags = LwwSetCrdtCodec.createDoc();
    p.tags.forEach((tag, i) => tags.add(tag, T + i));
    ops.push({ op: "crdtUpdate", model: "DocPage", id: pageId, field: "tags", update: LwwSetCrdtCodec.encodeState(tags), syncGroups: [group] });
    (p.comments ?? []).forEach((c, i) => {
      ops.push(
        put(
          "DocComment",
          stableId(p.id, `c${i + 1}`),
          { pageId, syncGroup: group, authorId: c.author, body: c.body, resolved: c.resolved ?? false, resolvedBy: c.resolved ? p.author : "", createdAt: T - c.hoursAgo * HOUR },
          group,
        ),
      );
    });
  }
  return ops.map((op, i) => ({ localSeq: i + 1, clientEventId: `docs-seed-${i + 1}`, op }));
}
