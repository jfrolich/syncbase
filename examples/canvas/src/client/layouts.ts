import { NODE_COLORS, type NodeColor, type NodeKind } from "../shared/models.ts";

/** What the scripted layout assistant can propose. Deterministic: the same board gives the same proposal. */
export type LayoutKind = "cluster" | "grid" | "flow";

export const LAYOUTS: Record<LayoutKind, { label: string; verb: string }> = {
  cluster: { label: "Cluster by color", verb: "Clustered by color" },
  grid: { label: "Tidy into grid", verb: "Tidied into a grid" },
  flow: { label: "Arrange into flow", verb: "Arranged along connectors" },
};

export interface Box {
  id: string;
  kind: NodeKind;
  x: number;
  y: number;
  width: number;
  height: number;
  color: NodeColor;
}

export type Geometry = Partial<Pick<Box, "x" | "y" | "width" | "height">>;

const GAP = 32;
const FRAME_PAD = 40;
const FRAME_HEADER = 72;

/** The frame a node sits in: the smallest one containing its center. */
function containerOf(n: Box, frames: Box[]): Box | undefined {
  const cx = n.x + n.width / 2;
  const cy = n.y + n.height / 2;
  return frames
    .filter((f) => cx > f.x && cx < f.x + f.width && cy > f.y && cy < f.y + f.height)
    .sort((a, b) => a.width * a.height - b.width * b.height)[0];
}

const readingOrder = (a: Box, b: Box) => Math.round(a.y / 120) - Math.round(b.y / 120) || a.x - b.x || (a.id < b.id ? -1 : 1);

/** Longest path from a source along the connectors: a node's column in a flow. */
function flowLayers(nodes: Box[], edges: Array<{ fromNodeId: string; toNodeId: string }>): Map<string, number> {
  const layer = new Map(nodes.map((n) => [n.id, 0]));
  for (let i = 0; i < nodes.length; i++) {
    let changed = false;
    for (const e of edges) {
      const from = layer.get(e.fromNodeId);
      const to = layer.get(e.toNodeId);
      if (from === undefined || to === undefined || to > from) continue;
      layer.set(e.toNodeId, from + 1);
      changed = true;
    }
    if (!changed) break;
  }
  return layer;
}

/**
 * Proposed geometry for the board's stickies and cards (or only `scope`, when given): each frame's
 * nodes are laid out inside it (it grows to fit), loose nodes from where they are. Only changed
 * values are returned.
 */
export function proposeLayout(
  kind: LayoutKind,
  boxes: Box[],
  edges: Array<{ fromNodeId: string; toNodeId: string }>,
  scope?: ReadonlySet<string>,
): Map<string, Geometry> {
  const frames = boxes.filter((b) => b.kind === "frame");
  const movable = boxes.filter((b) => b.kind !== "frame" && (!scope || scope.size === 0 || scope.has(b.id)));
  const layers = kind === "flow" ? flowLayers(boxes, edges) : null;
  const groups = new Map<Box | null, Box[]>();
  for (const n of movable) {
    const f = containerOf(n, frames) ?? null;
    groups.set(f, [...(groups.get(f) ?? []), n]);
  }

  const out = new Map<string, Geometry>();
  const propose = (b: Box, g: Geometry) => {
    const changed: Geometry = {};
    for (const k of ["x", "y", "width", "height"] as const) if (g[k] !== undefined && Math.round(g[k]!) !== b[k]) changed[k] = Math.round(g[k]!);
    if (Object.keys(changed).length > 0) out.set(b.id, changed);
  };

  // Loose nodes may spread as wide as the board's content.
  const boardWidth = Math.max(640, Math.max(...boxes.map((b) => b.x + b.width)) - Math.min(...boxes.map((b) => b.x)));

  // Frames first: loose nodes then start below any frame that grew into them.
  const frameBottoms: Array<{ x: number; right: number; bottom: number }> = [];
  const ordered = [...groups].sort(([a], [b]) => Number(a === null) - Number(b === null));
  for (const [frame, nodes] of ordered) {
    const ox = frame ? frame.x + FRAME_PAD : Math.min(...nodes.map((n) => n.x));
    let oy = frame ? frame.y + FRAME_HEADER : Math.min(...nodes.map((n) => n.y));
    if (!frame) {
      const right = Math.max(...nodes.map((n) => n.x + n.width));
      for (const f of frameBottoms) if (f.x < right && f.right > ox && f.bottom + 48 > oy && f.bottom < oy + 400) oy = f.bottom + 80;
    }
    const columns = kind === "flow" ? flowColumns(nodes, layers!) : [];
    if (columns.length > 1) {
      // One column per layer, top to bottom inside it, columns centered on each other.
      let x = ox;
      let right = ox;
      let bottom = oy;
      for (const col of columns) {
        const w = Math.max(...col.map((n) => n.width));
        let y = oy;
        for (const n of col) {
          propose(n, { x: x + (w - n.width) / 2, y });
          y += n.height + GAP;
        }
        bottom = Math.max(bottom, y - GAP);
        right = x + w;
        x += w + GAP * 2;
      }
      if (frame) growFrame(frame, right, bottom, propose, frameBottoms);
      continue;
    }

    // Blocks packed into rows: one per color when clustering (two nodes wide), else one per node.
    const sorted = [...nodes].sort(readingOrder);
    const blocks: Box[][] =
      kind === "cluster"
        ? NODE_COLORS.map((c) => sorted.filter((n) => n.color === c)).filter((b) => b.length > 0)
        : sorted.map((n) => [n]);
    const blockGap = kind === "cluster" ? GAP + 16 : GAP;
    const maxWidth = frame ? frame.width - FRAME_PAD * 2 : boardWidth;
    const sized = blocks.map((b) => {
      const cols = Math.min(b.length, 2);
      const cell = Math.max(...b.map((n) => n.width));
      const rowsOf = Array.from({ length: Math.ceil(b.length / cols) }, (_, r) => b.slice(r * cols, r * cols + cols));
      return {
        nodes: b,
        cols,
        cell,
        rowsOf,
        width: cols * cell + (cols - 1) * GAP,
        height: rowsOf.reduce((h, r) => h + Math.max(...r.map((n) => n.height)), 0) + (rowsOf.length - 1) * GAP,
      };
    });
    let x = ox;
    let y = oy;
    let rowHeight = 0;
    let right = ox;
    for (const b of sized) {
      if (x > ox && x + b.width > ox + maxWidth) {
        x = ox;
        y += rowHeight + blockGap;
        rowHeight = 0;
      }
      let by = y;
      for (const r of b.rowsOf) {
        r.forEach((n, i) => propose(n, { x: x + i * (b.cell + GAP), y: by }));
        by += Math.max(...r.map((n) => n.height)) + GAP;
      }
      right = Math.max(right, x + b.width);
      rowHeight = Math.max(rowHeight, b.height);
      x += b.width + blockGap;
    }
    if (frame) growFrame(frame, right, y + rowHeight, propose, frameBottoms);
  }
  return out;
}

/** A flow's columns: the nodes of each layer, in reading order. */
function flowColumns(nodes: Box[], layers: Map<string, number>): Box[][] {
  const cols = new Map<number, Box[]>();
  for (const n of [...nodes].sort(readingOrder)) {
    const l = layers.get(n.id) ?? 0;
    cols.set(l, [...(cols.get(l) ?? []), n]);
  }
  return [...cols.entries()].sort((a, b) => a[0] - b[0]).map(([, c]) => c);
}

function growFrame(
  frame: Box,
  right: number,
  bottom: number,
  propose: (b: Box, g: Geometry) => void,
  bottoms: Array<{ x: number; right: number; bottom: number }>,
) {
  const width = Math.max(frame.width, right - frame.x + FRAME_PAD);
  const height = Math.max(frame.height, bottom - frame.y + FRAME_PAD);
  propose(frame, { width, height });
  bottoms.push({ x: frame.x, right: frame.x + width, bottom: frame.y + height });
}
