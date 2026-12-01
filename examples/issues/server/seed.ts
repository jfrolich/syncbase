import * as Y from "yjs";
import type { PendingMutation } from "@syncbase/client";

/** Sync groups the Issues demo seed writes into. */
export const ISSUES_SEED_GROUPS = ["team:eng", "team:design", "team:infra"];

function encodeYjsInitialText(text: string): Uint8Array {
  const doc = new Y.Doc();
  doc.getText("content").insert(0, text);
  return Y.encodeStateAsUpdate(doc);
}

/** Seed teams and issues (shared by the Bun dev server and the Cloudflare demo rooms). */
export function issuesSeedMutations(): PendingMutation[] {
  return [
    {
      localSeq: 1,
      clientEventId: "seed-team-eng",
      op: { op: "put", model: "Team", id: "eng", fields: { name: "Engineering", key: "ENG", color: "#6366f1" }, syncGroups: [] },
    },
    {
      localSeq: 2,
      clientEventId: "seed-team-design",
      op: { op: "put", model: "Team", id: "design", fields: { name: "Design", key: "DES", color: "#ec4899" }, syncGroups: [] },
    },
    {
      localSeq: 3,
      clientEventId: "seed-team-infra",
      op: { op: "put", model: "Team", id: "infra", fields: { name: "Infrastructure", key: "INF", color: "#14b8a6" }, syncGroups: [] },
    },
    {
      localSeq: 4,
      clientEventId: "seed-iss-1",
      op: {
        op: "put",
        model: "Issue",
        id: "iss-1",
        fields: {
          identifier: "ENG-101",
          title: "Stream immutable SBSEG001 blocks via R2 range reads",
          status: "in_progress",
          votes: 7,
          teamId: "eng",
        },
        syncGroups: ["team:eng"],
      },
    },
    {
      localSeq: 5,
      clientEventId: "seed-iss-1-doc",
      op: {
        op: "crdtUpdate",
        model: "Issue",
        id: "iss-1",
        field: "description",
        update: encodeYjsInitialText(
          "Stateless Workers fetch only the 32-byte trailer, CRC32 footer, matching posting block, and target data block from R2.\n\nTry editing this rich-text Yjs document simultaneously in two tabs — concurrent edits merge commutatively!",
        ),
        syncGroups: ["team:eng"],
      },
    },
    {
      localSeq: 6,
      clientEventId: "seed-iss-2",
      op: {
        op: "put",
        model: "Issue",
        id: "iss-2",
        fields: {
          identifier: "ENG-102",
          title: "Wire OPFS SyncAccessHandle worker persistence",
          status: "backlog",
          votes: 4,
          teamId: "eng",
        },
        syncGroups: ["team:eng"],
      },
    },
    {
      localSeq: 7,
      clientEventId: "seed-iss-2-doc",
      op: {
        op: "crdtUpdate",
        model: "Issue",
        id: "iss-2",
        field: "description",
        update: encodeYjsInitialText("Persist flushed L0 segments and manifest.json inside a dedicated browser Worker on OPFS."),
        syncGroups: ["team:eng"],
      },
    },
    {
      localSeq: 8,
      clientEventId: "seed-iss-3",
      op: {
        op: "put",
        model: "Issue",
        id: "iss-3",
        fields: {
          identifier: "DES-42",
          title: "Refine dark-mode keyboard shortcut hints & presence badges",
          status: "in_progress",
          votes: 5,
          teamId: "design",
        },
        syncGroups: ["team:design"],
      },
    },
    {
      localSeq: 9,
      clientEventId: "seed-iss-3-doc",
      op: {
        op: "crdtUpdate",
        model: "Issue",
        id: "iss-3",
        field: "description",
        update: encodeYjsInitialText("Ephemeral awareness cursors flow through FanoutDO without hitting the Sequencer WAL."),
        syncGroups: ["team:design"],
      },
    },
    {
      localSeq: 10,
      clientEventId: "seed-iss-4",
      op: {
        op: "put",
        model: "Issue",
        id: "iss-4",
        fields: {
          identifier: "INF-19",
          title: "Benchmark adaptive write batching at 5k concurrent sockets",
          status: "done",
          votes: 9,
          teamId: "infra",
        },
        syncGroups: ["team:infra"],
      },
    },
  ];
}
