import * as Y from "yjs";
import { type PendingMutation, stableId } from "@syncbase/client";
import { TEAM_GROUPS, TEAM_IDS } from "../src/shared/models.ts";
import { DESCRIPTION_FRAGMENT, writeRichText } from "../src/shared/rich-text.ts";

/** Sync groups the Linear demo seed writes into. */
export const LINEAR_SEED_GROUPS = TEAM_GROUPS;

/** A description document as the rich-text editor stores it, built here without the editor. */
function richTextUpdate(markdown: string): Uint8Array {
  const doc = new Y.Doc();
  writeRichText(doc.getXmlFragment(DESCRIPTION_FRAGMENT), markdown);
  return Y.encodeStateAsUpdate(doc);
}

const KEY_DIGITS = "0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz";

/**
 * The fractional index of rank `n` (0 <= n < 62^6), for seeding many rows without sorting
 * them first: the integer part `f` + six base-62 digits, a valid key that sorts like its rank
 * and after the demo issues' `a1`..`a6`.
 */
export function rankKey(n: number): string {
  let key = "";
  for (let i = 0; i < 6; i++, n = Math.floor(n / 62)) key = KEY_DIGITS[n % 62] + key;
  return `f${key}`;
}

/** Seed mutations for a realistic Linear workspace (shared by the Bun dev server and the Cloudflare demo rooms). */
export function linearSeedMutations(): PendingMutation[] {
  // Seed a realistic Linear workspace: Users, Teams, Cycles, Projects, Issues, Comments, Yjs docs!
  const seedOps: Array<{ id: string; op: any }> = [
    // Users
    { id: "u-jaap", op: { op: "put", model: "User", id: stableId("u-jaap"), fields: { name: "Jaap Frolich", handle: "jaap", color: "#5e6ad2" }, syncGroups: [] } },
    { id: "u-elena", op: { op: "put", model: "User", id: stableId("u-elena"), fields: { name: "Elena Rostova", handle: "elena", color: "#e5484d" }, syncGroups: [] } },
    { id: "u-marcus", op: { op: "put", model: "User", id: stableId("u-marcus"), fields: { name: "Marcus Chen", handle: "marcus", color: "#30a46c" }, syncGroups: [] } },
    // Teams
    { id: "t-eng", op: { op: "put", model: "Team", id: TEAM_IDS.eng, fields: { name: "Sync Engine", key: "SYN", icon: "⚡", color: "#5e6ad2" }, syncGroups: [] } },
    { id: "t-des", op: { op: "put", model: "Team", id: TEAM_IDS.des, fields: { name: "Product Design", key: "DES", icon: "◈", color: "#e5484d" }, syncGroups: [] } },
    { id: "t-plt", op: { op: "put", model: "Team", id: TEAM_IDS.plt, fields: { name: "Cloud Platform", key: "PLT", icon: "▲", color: "#26b5ce" }, syncGroups: [] } },
    // Cycles
    { id: "cyc-14", op: { op: "put", model: "Cycle", id: stableId("cyc-14"), fields: { name: "Cycle 14", teamId: TEAM_IDS.eng, rangeLabel: "Nov 18 – Dec 1", active: true }, syncGroups: [] } },
    { id: "cyc-15", op: { op: "put", model: "Cycle", id: stableId("cyc-15"), fields: { name: "Cycle 15", teamId: TEAM_IDS.eng, rangeLabel: "Dec 2 – Dec 15", active: false }, syncGroups: [] } },
    // Projects
    { id: "proj-lsm", op: { op: "put", model: "Project", id: stableId("proj-lsm"), fields: { name: "R2 Segment Engine", status: "In Progress", color: "#5e6ad2", targetDate: "Dec 12" }, syncGroups: [] } },
    { id: "proj-crdt", op: { op: "put", model: "Project", id: stableId("proj-crdt"), fields: { name: "Collaborative Rich Text", status: "In Progress", color: "#26b5ce", targetDate: "Dec 20" }, syncGroups: [] } },
    // Sync Engine Issues
    {
      id: "syn-101",
      op: {
        op: "put", model: "Issue", id: stableId("syn-101"),
        fields: {
          identifier: "SYN-101", title: "Range-read posting blocks from R2 without loading full segments",
          status: "in_progress", priority: 1, estimate: 5, sortKey: "a1",
          labels: ["storage", "perf"], teamId: TEAM_IDS.eng, assigneeId: stableId("u-jaap"), cycleId: stableId("cyc-14"), projectId: stableId("proj-lsm"),
        },
        syncGroups: [`team:${TEAM_IDS.eng}`],
      },
    },
    {
      id: "syn-101-doc",
      op: {
        op: "crdtUpdate", model: "Issue", id: stableId("syn-101"), field: "description",
        update: richTextUpdate("## Goal\nKeep stateless edge Worker memory under 2 MB when serving `/sync/partial` from 100 MB R2 segments.\n\n## Plan\n1. Suffix-read 32-byte trailer (`SBSEG001`)\n2. Range-read CRC32-verified footer and cache per immutable segment\n3. Binary-search posting block + target data blocks"),
        syncGroups: [`team:${TEAM_IDS.eng}`],
      },
    },
    {
      id: "syn-102",
      op: {
        op: "put", model: "Issue", id: stableId("syn-102"),
        fields: {
          identifier: "SYN-102", title: "Streaming k-way compaction on Cloudflare alarm + atomic manifest swap",
          status: "in_review", priority: 2, estimate: 8, sortKey: "a2",
          labels: ["storage", "cf"], teamId: TEAM_IDS.eng, assigneeId: stableId("u-marcus"), cycleId: stableId("cyc-14"), projectId: stableId("proj-lsm"),
        },
        syncGroups: [`team:${TEAM_IDS.eng}`],
      },
    },
    {
      id: "syn-102-doc",
      op: {
        op: "crdtUpdate", model: "Issue", id: stableId("syn-102"), field: "description",
        update: richTextUpdate("Merge L0 segments out-of-band and commit compaction via a generation-checked manifest swap on `SequencerDO`.\n\n- Runs from a single alarm, never from the commit path\n- Old segments are deleted only after the swap is durable"),
        syncGroups: [`team:${TEAM_IDS.eng}`],
      },
    },
    {
      id: "syn-103",
      op: {
        op: "put", model: "Issue", id: stableId("syn-103"),
        fields: {
          identifier: "SYN-103", title: "Adaptive write coalescing in FanoutDO under reconnect storms",
          status: "todo", priority: 2, estimate: 3, sortKey: "a3",
          labels: ["realtime"], teamId: TEAM_IDS.eng, assigneeId: stableId("u-jaap"), cycleId: stableId("cyc-14"), projectId: stableId("proj-lsm"),
        },
        syncGroups: [`team:${TEAM_IDS.eng}`],
      },
    },
    {
      id: "syn-104",
      op: {
        op: "put", model: "Issue", id: stableId("syn-104"),
        fields: {
          identifier: "SYN-104", title: "Commutative Yjs CRDT field compaction & checkpointing",
          status: "todo", priority: 3, estimate: 5, sortKey: "a4",
          labels: ["crdt"], teamId: TEAM_IDS.eng, assigneeId: stableId("u-elena"), cycleId: stableId("cyc-14"), projectId: stableId("proj-crdt"),
        },
        syncGroups: [`team:${TEAM_IDS.eng}`],
      },
    },
    {
      id: "syn-105",
      op: {
        op: "put", model: "Issue", id: stableId("syn-105"),
        fields: {
          identifier: "SYN-105", title: "LRU dehydration of unwatched ReactiveCollections above 50k rows",
          status: "backlog", priority: 4, estimate: 3, sortKey: "a5",
          labels: ["memory", "client"], teamId: TEAM_IDS.eng, assigneeId: stableId("u-marcus"), cycleId: stableId("cyc-15"), projectId: stableId("proj-lsm"),
        },
        syncGroups: [`team:${TEAM_IDS.eng}`],
      },
    },
    {
      id: "syn-106",
      op: {
        op: "put", model: "Issue", id: stableId("syn-106"),
        fields: {
          identifier: "SYN-106", title: "Custom zero-dependency signal core with React 19 Suspense support",
          status: "done", priority: 2, estimate: 5, sortKey: "a6",
          labels: ["react", "client"], teamId: TEAM_IDS.eng, assigneeId: stableId("u-jaap"), cycleId: stableId("cyc-14"), projectId: stableId("proj-crdt"),
        },
        syncGroups: [`team:${TEAM_IDS.eng}`],
      },
    },
    // Design Issues
    {
      id: "des-201",
      op: {
        op: "put", model: "Issue", id: stableId("des-201"),
        fields: {
          identifier: "DES-201", title: "Command menu (Cmd+K) fuzzy scoring and keyboard shortcut badges",
          status: "in_progress", priority: 2, estimate: 3, sortKey: "a1",
          labels: ["ux"], teamId: TEAM_IDS.des, assigneeId: stableId("u-elena"), cycleId: "", projectId: stableId("proj-crdt"),
        },
        syncGroups: [`team:${TEAM_IDS.des}`],
      },
    },
    {
      id: "des-202",
      op: {
        op: "put", model: "Issue", id: stableId("des-202"),
        fields: {
          identifier: "DES-202", title: "Kanban board column density & priority iconography",
          status: "done", priority: 3, estimate: 2, sortKey: "a2",
          labels: ["ui"], teamId: TEAM_IDS.des, assigneeId: stableId("u-elena"), cycleId: "", projectId: "",
        },
        syncGroups: [`team:${TEAM_IDS.des}`],
      },
    },
    // Platform Issues
    {
      id: "plt-301",
      op: {
        op: "put", model: "Issue", id: stableId("plt-301"),
        fields: {
          identifier: "PLT-301", title: "Shrink syncbase_wasm_bg.wasm with wasm-opt -Oz and LTO strip",
          status: "todo", priority: 3, estimate: 2, sortKey: "a1",
          labels: ["wasm", "build"], teamId: TEAM_IDS.plt, assigneeId: stableId("u-marcus"), cycleId: "", projectId: stableId("proj-lsm"),
        },
        syncGroups: [`team:${TEAM_IDS.plt}`],
      },
    },
    // Comments (partial loaded per issue!)
    {
      id: "cmt-1",
      op: {
        op: "put", model: "Comment", id: stableId("cmt-1"),
        fields: {
          issueId: stableId("syn-101"), teamId: TEAM_IDS.eng, authorId: stableId("u-marcus"),
          body: "Verified range reads only fetch 3 blocks on a 40-issue multi-block segment.",
          createdAt: Date.now() - 3600_000,
        },
        syncGroups: [`team:${TEAM_IDS.eng}`],
      },
    },
    {
      id: "cmt-2",
      op: {
        op: "put", model: "Comment", id: stableId("cmt-2"),
        fields: {
          issueId: stableId("syn-101"), teamId: TEAM_IDS.eng, authorId: stableId("u-elena"),
          body: "Caching the decoded footer per immutable segment id drops repeat partial loads to 2 range reads.",
          createdAt: Date.now() - 1200_000,
        },
        syncGroups: [`team:${TEAM_IDS.eng}`],
      },
    },
  ];

  return seedOps.map((s, idx) => ({ localSeq: idx + 1, clientEventId: `seed-${s.id}`, op: s.op }));
}

/* ─────────────────────── Bulk issues (benchmarks) ─────────────────────── */

const BULK_TEAMS = [
  { id: TEAM_IDS.eng, key: "SYN" },
  { id: TEAM_IDS.des, key: "DES" },
  { id: TEAM_IDS.plt, key: "PLT" },
] as const;
const BULK_USERS = [stableId("u-jaap"), stableId("u-elena"), stableId("u-marcus"), ""];
const BULK_CYCLES = [stableId("cyc-14"), stableId("cyc-15"), "", "", ""];
const BULK_PROJECTS = [stableId("proj-lsm"), stableId("proj-crdt"), "", ""];
const BULK_LABELS = ["storage", "perf", "cf", "realtime", "crdt", "memory", "client", "react", "ux", "ui", "wasm", "build", "bug", "docs"];
/** Status mix of a long-lived workspace: most issues are done or in the backlog. */
const BULK_STATUSES: Array<[string, number]> = [
  ["backlog", 0.3],
  ["todo", 0.18],
  ["in_progress", 0.1],
  ["in_review", 0.05],
  ["done", 0.32],
  ["canceled", 0.05],
];
const VERBS = ["Fix", "Add", "Refactor", "Investigate", "Speed up", "Document", "Remove", "Support", "Migrate", "Test", "Design", "Ship"];
const NOUNS = [
  "segment compaction", "range reads", "fan-out batching", "OPFS replica", "live queries", "command palette", "sync groups",
  "partial slices", "manifest swap", "posting lists", "rich-text editor", "awareness cursors", "board columns", "keyboard shortcuts",
  "WASM bundle", "edge cache", "reconnect backoff", "schema migrations", "LRU cache", "search index", "row codec", "pending queue",
];
const TAILS = ["under load", "for large workspaces", "on mobile", "in the worker", "after reconnect", "with 50k rows", "on Safari", "behind a flag", "in dev", "for offline edits", "", "", ""];

/** A deterministic pseudo-random stream (LCG). */
function rng(seed: number): () => number {
  let s = seed >>> 0;
  return () => (s = (Math.imul(s, 1664525) + 1013904223) >>> 0) / 4294967296;
}

/** Description documents the bulk issues share (a few hundred bytes of rich text each). */
function bulkDescriptions(): Uint8Array[] {
  const out: Uint8Array[] = [];
  for (let i = 0; i < 24; i++) {
    const noun = NOUNS[i % NOUNS.length]!;
    out.push(
      richTextUpdate(
        `## Context\nThe ${noun} path regressed after the last release; users on large workspaces see it first.\n\n## Plan\n1. Reproduce with the benchmark seed (\`${noun.replace(/ /g, "-")}\`)\n2. Profile the slow step and fix the cause\n3. Add a regression test\n\n- Owner reviews before merge\n- Note the numbers in the PR`,
      ),
    );
  }
  return out;
}

/** The ID of bulk issue `i`; issue `i` belongs to team `i % 3`. */
export const bulkIssueId = (i: number) => stableId("bulk", String(i));

/**
 * `count` issues of realistic size (about 1 KB with the description) spread over the three
 * teams, with the status mix of a long-lived workspace, labels, assignees, cycles and projects.
 * Deterministic for a given `count`. Each issue is a `put` plus a `crdtUpdate` of its description.
 */
export function linearBulkIssueMutations(count: number, firstLocalSeq = 1): PendingMutation[] {
  const rnd = rng(20261203);
  const descriptions = bulkDescriptions();
  const out: PendingMutation[] = [];
  for (let i = 0; i < count; i++) {
    const team = BULK_TEAMS[i % BULK_TEAMS.length]!;
    let r = rnd();
    let status = "done";
    for (const [s, w] of BULK_STATUSES) {
      if (r < w) {
        status = s;
        break;
      }
      r -= w;
    }
    const pick = <T,>(xs: readonly T[]) => xs[Math.floor(rnd() * xs.length)]!;
    const labels = Array.from(new Set(Array.from({ length: Math.floor(rnd() * 3) }, () => pick(BULK_LABELS))));
    const id = bulkIssueId(i);
    const groups = [`team:${team.id}`];
    out.push({
      localSeq: firstLocalSeq + out.length,
      clientEventId: `bulk-${i}`,
      op: {
        op: "put",
        model: "Issue",
        id,
        fields: {
          identifier: `${team.key}-${1000 + Math.floor(i / BULK_TEAMS.length)}`,
          title: `${pick(VERBS)} ${pick(NOUNS)} ${pick(TAILS)}`.trim(),
          status,
          priority: Math.floor(rnd() * 5),
          estimate: pick([0, 1, 2, 3, 5, 8]),
          sortKey: rankKey(Math.floor(rnd() * 62 ** 6)),
          labels,
          teamId: team.id,
          assigneeId: pick(BULK_USERS),
          cycleId: team.id === TEAM_IDS.eng ? pick(BULK_CYCLES) : "",
          projectId: pick(BULK_PROJECTS),
        },
        syncGroups: groups,
      },
    });
    out.push({
      localSeq: firstLocalSeq + out.length,
      clientEventId: `bulk-${i}-doc`,
      op: { op: "crdtUpdate", model: "Issue", id, field: "description", update: descriptions[i % descriptions.length]!, syncGroups: groups },
    });
  }
  return out;
}
