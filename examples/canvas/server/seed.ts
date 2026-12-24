import { FractionalOrderCrdtCodec, FractionalOrderDoc, fractionalKeysBetween, type MutationOp, type PendingMutation, PnCounterCrdtCodec, PnCounterDoc, stableId } from "@syncbase/client";
import { BOARD_ID, type ConnectorStyle, type NodeColor, type NodeKind } from "../src/shared/models.ts";

/** Sync groups the Canvas demo seed writes into. */
export const CANVAS_SEED_GROUPS = [`board:${BOARD_ID}`];

interface SeedNode {
  id: string;
  kind: NodeKind;
  x: number;
  y: number;
  width: number;
  height: number;
  text: string;
  color: NodeColor;
  authorId: string;
  /** +1 votes by user. */
  votes?: Record<string, number>;
}

const sticky = (id: string, x: number, y: number, color: NodeColor, authorId: string, text: string, votes?: Record<string, number>): SeedNode => ({
  id, kind: "sticky", x, y, width: 180, height: 180, text, color, authorId, ...(votes ? { votes } : {}),
});
const card = (id: string, x: number, y: number, color: NodeColor, authorId: string, text: string): SeedNode => ({
  id, kind: "card", x, y, width: 280, height: 132, text, color, authorId,
});

/** A product architecture brainstorm: two frames, stickies with votes, cards, and connectors. */
const NODES: SeedNode[] = [
  { id: "f-client", kind: "frame", x: 0, y: 0, width: 700, height: 540, text: "Local-first client", color: "blue", authorId: "ada" },
  { id: "f-edge", kind: "frame", x: 780, y: 0, width: 700, height: 540, text: "Edge sync service", color: "green", authorId: "ben" },

  sticky("s-worker", 40, 80, "yellow", "ada", "Rust engine runs in a SharedWorker, shared by every tab", { ada: 2, ben: 1 }),
  sticky("s-opfs", 260, 80, "yellow", "chloe", "OPFS replica: reloads render instantly, even offline", { chloe: 2 }),
  sticky("s-optimistic", 480, 80, "pink", "ada", "Optimistic writes paint in the same frame. Zero spinners.", { ada: 1, ben: 2, chloe: 2 }),
  sticky("s-overlay", 480, 310, "violet", "dev", "AI proposals land in a named overlay before anyone accepts them", { dev: 2, ada: 2 }),
  sticky("s-presence", 260, 310, "blue", "chloe", "Live cursors and selection halos over awareness", { chloe: 1, dev: 1 }),

  sticky("s-sequencer", 820, 80, "green", "ben", "One sequencer orders every write", { ben: 2, ada: 1 }),
  sticky("s-fanout", 1040, 80, "green", "ben", "Fan-out pushes each batch to the right sync groups", { dev: 1 }),
  sticky("s-r2", 1260, 80, "blue", "dev", "Immutable segments in R2, range reads at the edge", { dev: 1, ben: 1 }),
  sticky("s-compact", 820, 310, "orange", "ben", "Compactor folds CRDT updates into checkpoints", { ben: 1 }),

  card("c-goal", 0, 620, "violet", "ada", "North star\n60 fps multiplayer, no loading states, works on a plane"),
  card("c-question", 330, 620, "orange", "chloe", "Open question\nHow should offline conflicts surface in the UI?"),
  card("c-launch", 660, 620, "green", "dev", "Launch\nShip the canvas example with the docs refresh"),
  sticky("s-undo", 1040, 600, "pink", "chloe", "Undo that respects other people's edits?", { chloe: 1 }),
  sticky("s-dark", 1260, 630, "yellow", "dev", "Dark mode stickies that still pop"),
];

const CONNECTORS: Array<{ id: string; from: string; to: string; label: string; style: ConnectorStyle }> = [
  { id: "k-writes", from: "s-optimistic", to: "s-sequencer", label: "writes", style: "solid" },
  { id: "k-batches", from: "s-sequencer", to: "s-fanout", label: "", style: "solid" },
  { id: "k-segments", from: "s-fanout", to: "s-r2", label: "", style: "solid" },
  { id: "k-flushes", from: "s-sequencer", to: "s-compact", label: "flushes", style: "dashed" },
  { id: "k-promote", from: "s-overlay", to: "s-optimistic", label: "promote", style: "dashed" },
  { id: "k-goal", from: "c-goal", to: "s-worker", label: "drives", style: "dashed" },
];

/** Seed mutations for the demo board (shared by the Bun dev server and the Cloudflare demo rooms). */
export function canvasSeedMutations(): PendingMutation[] {
  const syncGroups = CANVAS_SEED_GROUPS;
  const ops: MutationOp[] = [
    { op: "put", model: "Board", id: BOARD_ID, fields: { title: "Syncbase architecture brainstorm", background: "dots" }, syncGroups },
  ];

  // Back to front: frames first, then everything else in seed order. Keys without jitter and
  // fixed timestamps, so the seed is the same on every server.
  const layered = [...NODES.filter((n) => n.kind === "frame"), ...NODES.filter((n) => n.kind !== "frame")];
  const keys = fractionalKeysBetween(null, null, layered.length, { jitter: false });
  const order = new FractionalOrderDoc();
  order.mergeState({ positions: Object.fromEntries(layered.map((n, i) => [stableId(n.id), { key: keys[i]!, ts: i + 1 }])) });
  ops.push({
    op: "crdtUpdate", model: "Board", id: BOARD_ID, field: "layerOrder",
    update: FractionalOrderCrdtCodec.encodeState(order), syncGroups,
  });

  for (const { votes, id: name, ...fields } of NODES) {
    const id = stableId(name);
    ops.push({ op: "put", model: "CanvasNode", id, fields: { boardId: BOARD_ID, locked: false, ...fields }, syncGroups });
    if (votes) {
      const counter = new PnCounterDoc();
      for (const [user, n] of Object.entries(votes)) counter.increment(user, n);
      const update = PnCounterCrdtCodec.encodeState(counter);
      ops.push({ op: "crdtUpdate", model: "CanvasNode", id, field: "votes", update, syncGroups });
    }
  }
  for (const c of CONNECTORS) {
    ops.push({
      op: "put", model: "Connector", id: stableId(c.id),
      fields: { boardId: BOARD_ID, fromNodeId: stableId(c.from), toNodeId: stableId(c.to), label: c.label, style: c.style },
      syncGroups,
    });
  }
  return ops.map((op, i) => ({ localSeq: i + 1, clientEventId: `seed-canvas-${i + 1}`, op }));
}
