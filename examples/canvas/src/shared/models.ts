import {
  type CommandDefinition,
  type CrdtFieldController,
  FractionalOrderCrdtCodec,
  type FractionalOrderDoc,
  Model,
  PnCounterCrdtCodec,
  type PnCounterDoc,
  type ReactiveCollection,
  type RowState,
  crdtField,
  defineCommand,
  field,
  hasMany,
  model,
  stableId,
} from "@syncbase/client";

export type BoardBackground = "dots" | "grid" | "plain";
export type NodeKind = "sticky" | "card" | "frame";
export type NodeColor = "yellow" | "orange" | "pink" | "violet" | "blue" | "green" | "gray";
export type ConnectorStyle = "solid" | "dashed";

export const NODE_COLORS: readonly NodeColor[] = ["yellow", "orange", "pink", "violet", "blue", "green", "gray"];

/** The board the demo opens. */
export const BOARD_ID = stableId("main");

@model({ name: "Board", syncGroups: (b: Board) => [`board:${b.id}`] })
export class Board extends Model {
  @field() accessor title = "";
  @field<BoardBackground>({ default: () => "dots" }) accessor background: BoardBackground = "dots";
  /** Z-order of the board's node ids, back to front. Concurrent "bring to front"s merge instead of clobbering. */
  @crdtField(FractionalOrderCrdtCodec, { lazy: false }) accessor layerOrder!: CrdtFieldController<FractionalOrderDoc>;
  @hasMany(() => CanvasNode, { foreignKey: "boardId" }) accessor nodes!: ReactiveCollection<CanvasNode>;
}

@model({ name: "CanvasNode", syncGroups: (n: CanvasNode) => (n.boardId ? [`board:${n.boardId}`] : []) })
export class CanvasNode extends Model {
  @field({ indexed: true }) accessor boardId = "";
  @field<NodeKind>({ default: () => "sticky" }) accessor kind: NodeKind = "sticky";
  @field({ default: () => 0 }) accessor x = 0;
  @field({ default: () => 0 }) accessor y = 0;
  @field({ default: () => 200 }) accessor width = 200;
  @field({ default: () => 200 }) accessor height = 200;
  @field() accessor text = "";
  @field<NodeColor>({ default: () => "yellow" }) accessor color: NodeColor = "yellow";
  @field() accessor authorId = "";
  @field({ default: () => false }) accessor locked = false;
  /** +1 reactions: every voter increments their own slot, so concurrent votes always add up. */
  @crdtField(PnCounterCrdtCodec, { lazy: false }) accessor votes!: CrdtFieldController<PnCounterDoc>;
}

@model({ name: "Connector", syncGroups: (c: Connector) => (c.boardId ? [`board:${c.boardId}`] : []) })
export class Connector extends Model {
  @field({ indexed: true }) accessor boardId = "";
  @field() accessor fromNodeId = "";
  @field() accessor toNodeId = "";
  @field() accessor label = "";
  @field<ConnectorStyle>({ default: () => "solid" }) accessor style: ConnectorStyle = "solid";
}

function num(row: RowState | null, name: string, fallback = 0): number {
  const entry = row?.fields[name];
  return entry?.kind === "scalar" && typeof entry.value === "number" ? entry.value : fallback;
}

type Apply<P> = CommandDefinition<P>["apply"];

/**
 * Move a node by a delta. A command, not a field write: two people nudging the same node at once
 * (or one of them offline) both move it, because the server replays `+dx` on the latest position.
 */
const nudge: Apply<{ dx: number; dy: number }> = ({ model: m, id, current, payload }) => [
  { op: "patch", model: m, id, fields: { x: num(current, "x") + payload.dx, y: num(current, "y") + payload.dy } },
];

export const nudgeNodes = defineCommand<{ dx: number; dy: number }>({
  name: "nudgeNodes",
  model: "CanvasNode",
  apply: nudge,
  preview: nudge,
});

export type AlignEdge = "left" | "centerX" | "right" | "top" | "centerY" | "bottom";

/**
 * Align a node's edge or center to a line. The new position depends on the node's size when the
 * server runs it, so a concurrent resize still lands the node exactly on the line.
 */
const align: Apply<{ edge: AlignEdge; to: number }> = ({ model: m, id, current, payload }) => {
  const w = num(current, "width", 200);
  const h = num(current, "height", 200);
  const { edge, to } = payload;
  const fields: Record<string, number> =
    edge === "left" ? { x: to }
    : edge === "centerX" ? { x: Math.round(to - w / 2) }
    : edge === "right" ? { x: to - w }
    : edge === "top" ? { y: to }
    : edge === "centerY" ? { y: Math.round(to - h / 2) }
    : { y: to - h };
  return [{ op: "patch", model: m, id, fields }];
};

export const alignNodes = defineCommand<{ edge: AlignEdge; to: number }>({
  name: "alignNodes",
  model: "CanvasNode",
  apply: align,
  preview: align,
});

export const CANVAS_MODELS = [Board, CanvasNode, Connector];
export const CANVAS_COMMANDS = [nudgeNodes, alignNodes];
