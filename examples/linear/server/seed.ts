import * as Y from "yjs";
import type { PendingMutation } from "@syncbase/client";
import { DESCRIPTION_FRAGMENT, writeRichText } from "../src/shared/rich-text.ts";

/** Sync groups the Linear demo seed writes into. */
export const LINEAR_SEED_GROUPS = ["team:eng", "team:des", "team:plt"];

/** A description document as the rich-text editor stores it, built here without the editor. */
function richTextUpdate(markdown: string): Uint8Array {
  const doc = new Y.Doc();
  writeRichText(doc.getXmlFragment(DESCRIPTION_FRAGMENT), markdown);
  return Y.encodeStateAsUpdate(doc);
}

/** Seed mutations for a realistic Linear workspace (shared by the Bun dev server and the Cloudflare demo rooms). */
export function linearSeedMutations(): PendingMutation[] {
  // Seed a realistic Linear workspace: Users, Teams, Cycles, Projects, Issues, Comments, Yjs docs!
  const seedOps: Array<{ id: string; op: any }> = [
    // Users
    { id: "u-jaap", op: { op: "put", model: "User", id: "u-jaap", fields: { name: "Jaap Frolich", handle: "jaap", color: "#5e6ad2" }, syncGroups: [] } },
    { id: "u-elena", op: { op: "put", model: "User", id: "u-elena", fields: { name: "Elena Rostova", handle: "elena", color: "#e5484d" }, syncGroups: [] } },
    { id: "u-marcus", op: { op: "put", model: "User", id: "u-marcus", fields: { name: "Marcus Chen", handle: "marcus", color: "#30a46c" }, syncGroups: [] } },
    // Teams
    { id: "t-eng", op: { op: "put", model: "Team", id: "eng", fields: { name: "Sync Engine", key: "SYN", icon: "⚡", color: "#5e6ad2" }, syncGroups: [] } },
    { id: "t-des", op: { op: "put", model: "Team", id: "des", fields: { name: "Product Design", key: "DES", icon: "◈", color: "#e5484d" }, syncGroups: [] } },
    { id: "t-plt", op: { op: "put", model: "Team", id: "plt", fields: { name: "Cloud Platform", key: "PLT", icon: "▲", color: "#26b5ce" }, syncGroups: [] } },
    // Cycles
    { id: "cyc-14", op: { op: "put", model: "Cycle", id: "cyc-14", fields: { name: "Cycle 14", teamId: "eng", rangeLabel: "Nov 18 – Dec 1", active: true }, syncGroups: [] } },
    { id: "cyc-15", op: { op: "put", model: "Cycle", id: "cyc-15", fields: { name: "Cycle 15", teamId: "eng", rangeLabel: "Dec 2 – Dec 15", active: false }, syncGroups: [] } },
    // Projects
    { id: "proj-lsm", op: { op: "put", model: "Project", id: "proj-lsm", fields: { name: "R2 Segment Engine", status: "In Progress", color: "#5e6ad2", targetDate: "Dec 12" }, syncGroups: [] } },
    { id: "proj-crdt", op: { op: "put", model: "Project", id: "proj-crdt", fields: { name: "Collaborative Rich Text", status: "In Progress", color: "#26b5ce", targetDate: "Dec 20" }, syncGroups: [] } },
    // Sync Engine Issues
    {
      id: "syn-101",
      op: {
        op: "put", model: "Issue", id: "syn-101",
        fields: {
          identifier: "SYN-101", title: "Range-read posting blocks from R2 without loading full segments",
          status: "in_progress", priority: 1, estimate: 5, sortOrder: 100,
          labels: ["storage", "perf"], teamId: "eng", assigneeId: "u-jaap", cycleId: "cyc-14", projectId: "proj-lsm",
        },
        syncGroups: ["team:eng"],
      },
    },
    {
      id: "syn-101-doc",
      op: {
        op: "crdtUpdate", model: "Issue", id: "syn-101", field: "description",
        update: richTextUpdate("## Goal\nKeep stateless edge Worker memory under 2 MB when serving `/sync/partial` from 100 MB R2 segments.\n\n## Plan\n1. Suffix-read 32-byte trailer (`SBSEG001`)\n2. Range-read CRC32-verified footer and cache per immutable segment\n3. Binary-search posting block + target data blocks"),
        syncGroups: ["team:eng"],
      },
    },
    {
      id: "syn-102",
      op: {
        op: "put", model: "Issue", id: "syn-102",
        fields: {
          identifier: "SYN-102", title: "Streaming k-way compaction on Cloudflare alarm + atomic manifest swap",
          status: "in_review", priority: 2, estimate: 8, sortOrder: 200,
          labels: ["storage", "cf"], teamId: "eng", assigneeId: "u-marcus", cycleId: "cyc-14", projectId: "proj-lsm",
        },
        syncGroups: ["team:eng"],
      },
    },
    {
      id: "syn-102-doc",
      op: {
        op: "crdtUpdate", model: "Issue", id: "syn-102", field: "description",
        update: richTextUpdate("Merge L0 segments out-of-band and commit compaction via a generation-checked manifest swap on `SequencerDO`.\n\n- Runs from a single alarm, never from the commit path\n- Old segments are deleted only after the swap is durable"),
        syncGroups: ["team:eng"],
      },
    },
    {
      id: "syn-103",
      op: {
        op: "put", model: "Issue", id: "syn-103",
        fields: {
          identifier: "SYN-103", title: "Adaptive write coalescing in FanoutDO under reconnect storms",
          status: "todo", priority: 2, estimate: 3, sortOrder: 300,
          labels: ["realtime"], teamId: "eng", assigneeId: "u-jaap", cycleId: "cyc-14", projectId: "proj-lsm",
        },
        syncGroups: ["team:eng"],
      },
    },
    {
      id: "syn-104",
      op: {
        op: "put", model: "Issue", id: "syn-104",
        fields: {
          identifier: "SYN-104", title: "Commutative Yjs CRDT field compaction & checkpointing",
          status: "todo", priority: 3, estimate: 5, sortOrder: 400,
          labels: ["crdt"], teamId: "eng", assigneeId: "u-elena", cycleId: "cyc-14", projectId: "proj-crdt",
        },
        syncGroups: ["team:eng"],
      },
    },
    {
      id: "syn-105",
      op: {
        op: "put", model: "Issue", id: "syn-105",
        fields: {
          identifier: "SYN-105", title: "LRU dehydration of unwatched ReactiveCollections above 50k rows",
          status: "backlog", priority: 4, estimate: 3, sortOrder: 500,
          labels: ["memory", "client"], teamId: "eng", assigneeId: "u-marcus", cycleId: "cyc-15", projectId: "proj-lsm",
        },
        syncGroups: ["team:eng"],
      },
    },
    {
      id: "syn-106",
      op: {
        op: "put", model: "Issue", id: "syn-106",
        fields: {
          identifier: "SYN-106", title: "Custom zero-dependency signal core with React 19 Suspense support",
          status: "done", priority: 2, estimate: 5, sortOrder: 600,
          labels: ["react", "client"], teamId: "eng", assigneeId: "u-jaap", cycleId: "cyc-14", projectId: "proj-crdt",
        },
        syncGroups: ["team:eng"],
      },
    },
    // Design Issues
    {
      id: "des-201",
      op: {
        op: "put", model: "Issue", id: "des-201",
        fields: {
          identifier: "DES-201", title: "Command menu (Cmd+K) fuzzy scoring and keyboard shortcut badges",
          status: "in_progress", priority: 2, estimate: 3, sortOrder: 100,
          labels: ["ux"], teamId: "des", assigneeId: "u-elena", cycleId: "", projectId: "proj-crdt",
        },
        syncGroups: ["team:des"],
      },
    },
    {
      id: "des-202",
      op: {
        op: "put", model: "Issue", id: "des-202",
        fields: {
          identifier: "DES-202", title: "Kanban board column density & priority iconography",
          status: "done", priority: 3, estimate: 2, sortOrder: 200,
          labels: ["ui"], teamId: "des", assigneeId: "u-elena", cycleId: "", projectId: "",
        },
        syncGroups: ["team:des"],
      },
    },
    // Platform Issues
    {
      id: "plt-301",
      op: {
        op: "put", model: "Issue", id: "plt-301",
        fields: {
          identifier: "PLT-301", title: "Shrink syncbase_wasm_bg.wasm with wasm-opt -Oz and LTO strip",
          status: "todo", priority: 3, estimate: 2, sortOrder: 100,
          labels: ["wasm", "build"], teamId: "plt", assigneeId: "u-marcus", cycleId: "", projectId: "proj-lsm",
        },
        syncGroups: ["team:plt"],
      },
    },
    // Comments (partial loaded per issue!)
    {
      id: "cmt-1",
      op: {
        op: "put", model: "Comment", id: "cmt-1",
        fields: {
          issueId: "syn-101", teamId: "eng", authorId: "u-marcus",
          body: "Verified range reads only fetch 3 blocks on a 40-issue multi-block segment.",
          createdAt: Date.now() - 3600_000,
        },
        syncGroups: ["team:eng"],
      },
    },
    {
      id: "cmt-2",
      op: {
        op: "put", model: "Comment", id: "cmt-2",
        fields: {
          issueId: "syn-101", teamId: "eng", authorId: "u-elena",
          body: "Caching the decoded footer per immutable segment id drops repeat partial loads to 2 range reads.",
          createdAt: Date.now() - 1200_000,
        },
        syncGroups: ["team:eng"],
      },
    },
  ];

  return seedOps.map((s, idx) => ({ localSeq: idx + 1, clientEventId: `seed-${s.id}`, op: s.op }));
}
