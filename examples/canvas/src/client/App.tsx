import * as stylex from "@stylexjs/stylex";
import { type FractionalOrderDoc, type PnCounterDoc, type SyncedStore, createBrowserSyncbase, unwrapModel } from "@syncbase/client";
import { SyncbaseDevTools, SyncbaseProvider, useAwareness, useCrdt, useQuery, useSyncbase } from "@syncbase/react";
import {
  Avatar,
  BootScreen,
  Button,
  Kbd,
  Menu,
  MenuContent,
  MenuGroup,
  MenuItem,
  MenuLabel,
  MenuRadioGroup,
  MenuRadioItem,
  MenuSeparator,
  MenuTrigger,
  SegmentedControl,
  Spinner,
  SyncbaseMark,
  Tooltip,
  TooltipProvider,
} from "@syncbase/ui";
import { color, font, motion, radius, shadow, text } from "@syncbase/ui/tokens.stylex";
import {
  AlignCenterHorizontal,
  AlignCenterVertical,
  AlignEndHorizontal,
  AlignEndVertical,
  AlignStartHorizontal,
  AlignStartVertical,
  BringToFront,
  Check,
  ChevronDown,
  ExternalLink,
  Frame,
  Hand,
  LayoutGrid,
  Maximize,
  Minus,
  MousePointer2,
  Palette,
  Plus,
  RectangleHorizontal,
  SendToBack,
  Sparkles,
  Spline,
  StickyNote,
  Trash2,
  Wifi,
  WifiOff,
  Workflow,
  X,
} from "lucide-react";
import { type ReactNode, memo, useCallback, useEffect, useMemo, useRef, useState } from "react";
import lockfile from "../../syncbase.lock.json";
import {
  type AlignEdge,
  Board,
  type BoardBackground,
  CANVAS_MODELS,
  CanvasNode,
  Connector,
  NODE_COLORS,
  type NodeColor,
  type NodeKind,
  alignNodes,
  nudgeNodes,
} from "../shared/models.ts";
import { type Box, type Geometry, LAYOUTS, type LayoutKind, proposeLayout } from "./layouts.ts";
import { ACCENT, ConnectorLayer, type Geo, GhostLayer, NodeView, PeerCursors, PeerHalos, type PeerView } from "./nodes.tsx";
import { CURRENT_HANDLE, PEOPLE, ROOM_SUFFIX, SERVER_URL, personFor, urlAs } from "./routes.ts";

/** The board this example edits (seeded by `server/seed.ts`). */
const BOARD_ID = "main";
const SYNC_GROUPS = [`board:${BOARD_ID}`];
const CHANNEL = `board:${BOARD_ID}`;

/* ─────────────────────────────── App ─────────────────────────────── */

export function App() {
  const [ready, setReady] = useState(false);
  const [{ store, dispose }] = useState(() =>
    createBrowserSyncbase({
      models: CANVAS_MODELS,
      lockfile,
      // The engine host (with the commands) runs in this worker, shared by the app's tabs.
      worker: (kind, name) =>
        kind === "shared"
          ? new SharedWorker(new URL("./syncbase.worker.ts", import.meta.url), { type: "module", name })
          : new Worker(new URL("./syncbase.worker.ts", import.meta.url), { type: "module", name }),
      baseUrl: SERVER_URL,
      userId: CURRENT_HANDLE,
      syncGroups: SYNC_GROUPS,
      dbName: `canvas-${CURRENT_HANDLE}${ROOM_SUFFIX}`,
    }),
  );

  useEffect(() => {
    let cancelled = false;
    // The first screen: the board, its nodes and connectors, loaded before it renders.
    const firstScreen = () =>
      Promise.all([
        store.preload(store.query(Board)),
        store.preload(store.query(CanvasNode).where("boardId", BOARD_ID)),
        store.preload(store.query(Connector).where("boardId", BOARD_ID)),
      ]);
    const show = async () => {
      await firstScreen();
      if (!cancelled) setReady(true);
    };
    // A replica saved by an earlier visit renders at once; the server catch-up runs behind it.
    void store.restoreLocal().then((restored) => {
      if (restored) void show();
    });
    void store.connect().then(show);
    return () => {
      cancelled = true;
      dispose();
    };
  }, [store, dispose]);

  if (!ready) return <BootScreen label="Opening board" />;
  return (
    <SyncbaseProvider store={store}>
      <TooltipProvider delay={400} closeDelay={0}>
        <BoardGate />
      </TooltipProvider>
      <SyncbaseDevTools />
    </SyncbaseProvider>
  );
}

function BoardGate() {
  const board = useQuery((st) => st.all(Board).find((b) => b.id === BOARD_ID));
  if (!board) return <BootScreen label="Opening board" />;
  return <CanvasApp board={board} />;
}

/* ───────────────────────────── Canvas ───────────────────────────── */

type Tool = "select" | "hand" | "sticky" | "card" | "frame" | "connect";
type Corner = "nw" | "ne" | "sw" | "se";

interface Camera {
  x: number;
  y: number;
  zoom: number;
}

type Gesture =
  | { kind: "pan"; sx: number; sy: number; cam: Camera }
  | { kind: "drag"; wx: number; wy: number; items: Array<{ id: string; x: number; y: number }>; moved: boolean; clicked: string; shift: boolean }
  | { kind: "resize"; id: string; corner: Corner; wx: number; wy: number; rect: Geo }
  | { kind: "marquee"; wx: number; wy: number; base: string[] };

interface Proposal {
  /** The named overlay holding it: one per proposal. */
  name: string;
  kind: LayoutKind;
  status: "thinking" | "ready" | "accepting";
  count: number;
  /** While accepting: the proposed geometry, shown until the live rows have it. */
  frozen?: Map<string, Geo>;
}

const TOOLS: ReadonlyArray<{ id: Tool; label: string; key: string; icon: ReactNode }> = [
  { id: "select", label: "Select", key: "V", icon: <MousePointer2 size={17} strokeWidth={1.9} /> },
  { id: "hand", label: "Hand", key: "H", icon: <Hand size={17} strokeWidth={1.9} /> },
  { id: "sticky", label: "Sticky note", key: "S", icon: <StickyNote size={17} strokeWidth={1.9} /> },
  { id: "card", label: "Card", key: "C", icon: <RectangleHorizontal size={17} strokeWidth={1.9} /> },
  { id: "frame", label: "Frame", key: "F", icon: <Frame size={17} strokeWidth={1.9} /> },
  { id: "connect", label: "Connector", key: "L", icon: <Spline size={17} strokeWidth={1.9} /> },
];

const NEW_SIZE: Record<NodeKind, { width: number; height: number }> = {
  sticky: { width: 180, height: 180 },
  card: { width: 280, height: 132 },
  frame: { width: 560, height: 400 },
};

const LAYOUT_ICONS: Record<LayoutKind, ReactNode> = {
  cluster: <Palette size={15} />,
  grid: <LayoutGrid size={15} />,
  flow: <Workflow size={15} />,
};

const enc = new TextEncoder();
const dec = new TextDecoder();
const clamp = (v: number, lo: number, hi: number) => Math.min(hi, Math.max(lo, v));
const geoOfNode = (n: { x: number; y: number; width: number; height: number }): Geo => ({ x: n.x, y: n.y, width: n.width, height: n.height });
const sameGeo = (a: Geo, b: Geo) => a.x === b.x && a.y === b.y && a.width === b.width && a.height === b.height;
const contains = (outer: Geo, inner: Geo) => {
  const cx = inner.x + inner.width / 2;
  const cy = inner.y + inner.height / 2;
  return cx > outer.x && cx < outer.x + outer.width && cy > outer.y && cy < outer.y + outer.height;
};

function CanvasApp({ board }: { board: Board }) {
  const store = useSyncbase();
  const me = personFor(CURRENT_HANDLE);
  const nodes = useQuery((st) => st.query(CanvasNode).where("boardId", BOARD_ID).all());
  const connectors = useQuery((st) => st.query(Connector).where("boardId", BOARD_ID).all());
  const { doc: order } = useCrdt<FractionalOrderDoc>(board, "layerOrder");

  const [camera, setCamera] = useState<Camera>({ x: 0, y: 0, zoom: 1 });
  const [tool, setTool] = useState<Tool>("select");
  const [selection, setSelectionState] = useState<string[]>([]);
  const [selectedConnector, setSelectedConnector] = useState<string | null>(null);
  const [editingId, setEditingId] = useState<string | null>(null);
  const [dragging, setDragging] = useState(false);
  const [panning, setPanning] = useState(false);
  const [spaceDown, setSpaceDown] = useState(false);
  const [marquee, setMarquee] = useState<Geo | null>(null);
  const [connectFrom, setConnectFrom] = useState<string | null>(null);
  const [pointer, setPointer] = useState<{ x: number; y: number } | null>(null);
  const [stickyColor, setStickyColor] = useState<NodeColor>("yellow");
  const [proposal, setProposal] = useState<Proposal | null>(null);
  const [view, setView] = useState<"proposal" | "live">("proposal");
  const [animate, setAnimate] = useState(false);

  const viewportRef = useRef<HTMLDivElement>(null);
  const cameraRef = useRef(camera);
  cameraRef.current = camera;
  const selRef = useRef(selection);
  const gesture = useRef<Gesture | null>(null);

  /* Rows and geometry. */
  const nodeMap = useMemo(() => new Map(nodes.map((n) => [n.id, n])), [nodes]);
  const nodeMapRef = useRef(nodeMap);
  nodeMapRef.current = nodeMap;
  const live = useCallback((id: string) => {
    const n = nodeMapRef.current.get(id);
    return n ? unwrapModel(n) : undefined;
  }, []);
  const liveGeo = useMemo(() => new Map(nodes.map((n) => [n.id, geoOfNode(n)])), [nodes]);

  // The proposal, read back from its named overlay: the same query, in the overlay.
  const overlayGeo = useQuery((st) =>
    proposal?.status === "ready"
      ? st.query(CanvasNode).inOverlay(proposal.name).where("boardId", BOARD_ID).all().map((n) => ({ id: n.id, ...geoOfNode(n) }))
      : null,
  );
  const proposed = useMemo(() => {
    const out = new Map<string, Geo>();
    if (proposal?.frozen) return proposal.frozen;
    for (const o of overlayGeo ?? []) {
      const l = liveGeo.get(o.id);
      if (l && !sameGeo(l, o)) out.set(o.id, { x: o.x, y: o.y, width: o.width, height: o.height });
    }
    return out;
  }, [overlayGeo, liveGeo, proposal]);
  const showProposal = proposal !== null && (view === "proposal" || proposal.status === "accepting");
  const displayGeo = useCallback(
    (id: string) => (showProposal ? (proposed.get(id) ?? liveGeo.get(id)) : liveGeo.get(id)),
    [showProposal, proposed, liveGeo],
  );
  const ghosts = useMemo(
    () => (proposal && proposal.status !== "accepting" ? [...proposed].flatMap(([id, to]) => (liveGeo.has(id) ? [{ id, from: liveGeo.get(id)!, to }] : [])) : []),
    [proposal, proposed, liveGeo],
  );

  // An accepted proposal stays on screen until the live rows show it.
  useEffect(() => {
    if (proposal?.status !== "accepting" || !proposal.frozen) return;
    const settled = [...proposal.frozen].every(([id, g]) => !liveGeo.has(id) || sameGeo(liveGeo.get(id)!, g));
    if (settled) setProposal(null);
    const t = setTimeout(() => setProposal(null), 2000);
    return () => clearTimeout(t);
  }, [proposal, liveGeo]);

  /* Z-order: the board's fractional-order CRDT, frames always below. */
  const ordered = useMemo(() => {
    const rank = new Map(order.orderedIds().map((id, i) => [id, i]));
    const r = (id: string) => rank.get(id) ?? Number.MAX_SAFE_INTEGER;
    return [...nodes].sort((a, b) => Number(b.kind === "frame") - Number(a.kind === "frame") || r(a.id) - r(b.id) || (a.id < b.id ? -1 : 1));
  }, [nodes, order]);

  const liveBoard = unwrapModel(board);
  const restack = useCallback(
    (ids: string[], where: "front" | "back") => {
      const doc = liveBoard.layerOrder.doc;
      const current = doc.orderedIds();
      const sorted = [...ids].sort((a, b) => current.indexOf(a) - current.indexOf(b));
      for (const id of where === "front" ? sorted : sorted.reverse()) {
        const now = doc.orderedIds();
        if (where === "front") {
          const last = now.at(-1) ?? null;
          if (last !== id) doc.moveBetween(id, last, null);
        } else {
          const first = now[0] ?? null;
          if (first !== id) doc.moveBetween(id, null, first);
        }
      }
    },
    [liveBoard],
  );

  /* Presence: cursor, selection and name on the board's awareness channel. */
  const { peers, setAwareness } = useAwareness(CHANNEL);
  const presence = useRef<{ x: number | null; y: number | null; sel: string[] }>({ x: null, y: null, sel: [] });
  const sendTimer = useRef<ReturnType<typeof setTimeout> | null>(null);
  const publish = useCallback(() => {
    if (sendTimer.current) return;
    sendTimer.current = setTimeout(() => {
      sendTimer.current = null;
      setAwareness(enc.encode(JSON.stringify({ n: me.name, c: me.color, ...presence.current })));
    }, 33);
  }, [setAwareness, me.name, me.color]);
  useEffect(() => publish(), [publish]);
  const peerViews = useMemo<PeerView[]>(
    () =>
      peers
        .filter((p) => p.clientId !== store.clientId)
        .flatMap((p) => {
          try {
            const d = JSON.parse(dec.decode(p.payload)) as { n?: string; c?: string; x?: number | null; y?: number | null; sel?: string[] };
            const who = personFor(p.userId);
            return [{ clientId: p.clientId, handle: p.userId, name: d.n ?? who.name, color: d.c ?? who.color, x: d.x ?? null, y: d.y ?? null, sel: Array.isArray(d.sel) ? d.sel : [] }];
          } catch {
            return [];
          }
        }),
    [peers, store.clientId],
  );

  const setSelection = useCallback(
    (ids: string[]) => {
      selRef.current = ids;
      setSelectionState(ids);
      presence.current.sel = ids;
      publish();
    },
    [publish],
  );

  /* Writes. Field edits during a gesture are shown at once and saved at most every 32 ms. */
  const dirty = useRef(new Set<string>());
  const saveTimer = useRef<ReturnType<typeof setTimeout> | null>(null);
  const flushSaves = useCallback(() => {
    if (saveTimer.current) clearTimeout(saveTimer.current);
    saveTimer.current = null;
    for (const id of dirty.current) void live(id)?.save();
    dirty.current.clear();
  }, [live]);
  const scheduleSave = (id: string) => {
    dirty.current.add(id);
    saveTimer.current ??= setTimeout(flushSaves, 32);
  };

  const createNode = async (kind: NodeKind, wx: number, wy: number) => {
    const size = NEW_SIZE[kind];
    const n = store.create(CanvasNode, {
      boardId: BOARD_ID,
      kind,
      x: Math.round(wx - size.width / 2),
      y: Math.round(wy - size.height / 2),
      ...size,
      text: kind === "frame" ? "New frame" : kind === "card" ? "Idea\n" : "",
      color: kind === "sticky" ? stickyColor : kind === "card" ? "violet" : "gray",
      authorId: CURRENT_HANDLE,
    });
    await n.save();
    restack([n.id], kind === "frame" ? "back" : "front");
    setTool("select");
    setSelection([n.id]);
    setEditingId(n.id);
  };

  const onCommitText = useCallback(
    (id: string, value: string) => {
      const n = live(id);
      if (n && n.text !== value) {
        n.text = value;
        void n.save();
      }
      setEditingId((cur) => (cur === id ? null : cur));
    },
    [live],
  );

  const onVote = useCallback(
    (id: string) => {
      const doc = live(id)?.votes.doc as PnCounterDoc | undefined;
      if (!doc) return;
      const st = doc.toState();
      if ((st.p[CURRENT_HANDLE] ?? 0) - (st.n[CURRENT_HANDLE] ?? 0) > 0) doc.decrement(CURRENT_HANDLE);
      else doc.increment(CURRENT_HANDLE);
    },
    [live],
  );

  const deleteSelection = () => {
    if (selectedConnector) {
      void store.get(Connector, selectedConnector)?.delete();
      setSelectedConnector(null);
      return;
    }
    const ids = new Set(selRef.current);
    for (const c of connectors) if (ids.has(c.fromNodeId) || ids.has(c.toNodeId)) void unwrapModel(c).delete();
    for (const id of ids) void live(id)?.delete();
    setSelection([]);
  };

  const recolor = (c: NodeColor) => {
    for (const id of selRef.current) {
      const n = live(id);
      if (!n) continue;
      n.color = c;
      void n.save();
    }
    setStickyColor(c);
  };

  const nudge = (dx: number, dy: number) => {
    for (const id of selRef.current) {
      const n = live(id);
      if (n) void store.runCommand(nudgeNodes, n, { dx, dy });
    }
  };

  const align = (edge: AlignEdge) => {
    const geos = selRef.current.flatMap((id) => (liveGeo.has(id) ? [liveGeo.get(id)!] : []));
    if (geos.length < 2) return;
    const minX = Math.min(...geos.map((g) => g.x));
    const maxX = Math.max(...geos.map((g) => g.x + g.width));
    const minY = Math.min(...geos.map((g) => g.y));
    const maxY = Math.max(...geos.map((g) => g.y + g.height));
    const to = { left: minX, centerX: Math.round((minX + maxX) / 2), right: maxX, top: minY, centerY: Math.round((minY + maxY) / 2), bottom: maxY }[edge];
    for (const id of selRef.current) {
      const n = live(id);
      if (n) void store.runCommand(alignNodes, n, { edge, to });
    }
  };

  /* Camera. */
  const zoomAt = useCallback((factor: number, sx: number, sy: number) => {
    setCamera((c) => {
      const zoom = clamp(c.zoom * factor, 0.15, 3);
      const wx = (sx - c.x) / c.zoom;
      const wy = (sy - c.y) / c.zoom;
      return { zoom, x: sx - wx * zoom, y: sy - wy * zoom };
    });
  }, []);
  const zoomCenter = (factor: number) => {
    const el = viewportRef.current;
    if (el) zoomAt(factor, el.clientWidth / 2, el.clientHeight / 2);
  };
  const fit = useCallback(() => {
    const el = viewportRef.current;
    const all = [...nodeMapRef.current.values()];
    if (!el || all.length === 0) return;
    const minX = Math.min(...all.map((n) => n.x));
    const minY = Math.min(...all.map((n) => n.y)) - 32;
    const maxX = Math.max(...all.map((n) => n.x + n.width));
    const maxY = Math.max(...all.map((n) => n.y + n.height));
    const narrow = el.clientWidth < 640;
    const top = narrow ? 64 : 76;
    const bottom = narrow ? 92 : 104;
    const side = narrow ? 16 : 56;
    const zoom = clamp(Math.min((el.clientWidth - side * 2) / (maxX - minX), (el.clientHeight - top - bottom) / (maxY - minY)), 0.15, 1.2);
    setCamera({
      zoom,
      x: (el.clientWidth - (maxX - minX) * zoom) / 2 - minX * zoom,
      y: top + (el.clientHeight - top - bottom - (maxY - minY) * zoom) / 2 - minY * zoom,
    });
  }, []);
  useEffect(() => fit(), [fit]);

  useEffect(() => {
    const el = viewportRef.current!;
    const onWheel = (e: WheelEvent) => {
      e.preventDefault();
      const r = el.getBoundingClientRect();
      if (e.ctrlKey || e.metaKey) zoomAt(Math.exp(-e.deltaY * 0.0075), e.clientX - r.left, e.clientY - r.top);
      else setCamera((c) => ({ ...c, x: c.x - e.deltaX, y: c.y - e.deltaY }));
    };
    el.addEventListener("wheel", onWheel, { passive: false });
    return () => el.removeEventListener("wheel", onWheel);
  }, [zoomAt]);

  /* The AI layout assistant: a proposal in a named overlay, previewed, then accepted or discarded. */
  const proposalSeq = useRef(0);
  const pulse = useRef<ReturnType<typeof setTimeout> | null>(null);
  const animateFor = (ms = 520) => {
    setAnimate(true);
    if (pulse.current) clearTimeout(pulse.current);
    pulse.current = setTimeout(() => setAnimate(false), ms);
  };
  const discard = useCallback(() => {
    if (!proposal) return;
    if (proposal.status !== "thinking") store.discardOverlay(proposal.name);
    setProposal(null);
    animateFor();
  }, [proposal, store]);
  const runLayout = async (kind: LayoutKind) => {
    if (proposal && proposal.status !== "thinking") store.discardOverlay(proposal.name);
    const name = `ai-layout-${++proposalSeq.current}`;
    const scope = selRef.current.filter((id) => nodeMap.get(id)?.kind !== "frame");
    const boxes: Box[] = nodes.map((n) => ({ id: n.id, kind: n.kind, color: n.color, ...geoOfNode(n) }));
    const geometry = proposeLayout(kind, boxes, connectors, scope.length >= 2 ? new Set(scope) : undefined);
    setProposal({ name, kind, status: "thinking", count: geometry.size });
    setView("proposal");
    setSelection([]);
    setEditingId(null);
    await new Promise((r) => setTimeout(r, 700));
    store.createOverlay(name, { fromOptimistic: true });
    await Promise.all(
      [...geometry].map(([id, fields]: [string, Geometry]) =>
        store.applyLocalToOverlay(name, { op: "patch", model: "CanvasNode", id, fields, syncGroups: SYNC_GROUPS }),
      ),
    );
    setProposal((p) => (p?.name === name ? { ...p, status: "ready" } : p));
    animateFor(700);
  };
  const accept = async () => {
    if (proposal?.status !== "ready") return;
    setProposal({ ...proposal, status: "accepting", frozen: new Map(proposed) });
    animateFor();
    await store.promoteOverlay(proposal.name);
  };
  const toggleView = (v: "proposal" | "live") => {
    setView(v);
    animateFor();
  };

  /* Pointer gestures. */
  const locked = proposal !== null;
  const screenPoint = (e: { clientX: number; clientY: number }) => {
    const r = viewportRef.current!.getBoundingClientRect();
    return { sx: e.clientX - r.left, sy: e.clientY - r.top };
  };
  const toWorld = (sx: number, sy: number) => {
    const c = cameraRef.current;
    return { x: (sx - c.x) / c.zoom, y: (sy - c.y) / c.zoom };
  };

  const onPointerDown = (e: React.PointerEvent) => {
    if (e.button === 2) return;
    const target = e.target as HTMLElement;
    if (target.closest("textarea, input, button")) return;
    const { sx, sy } = screenPoint(e);
    const w = toWorld(sx, sy);
    const start = (g: Gesture) => {
      gesture.current = g;
      viewportRef.current!.setPointerCapture(e.pointerId);
    };
    if (e.button === 1 || tool === "hand" || spaceDown) {
      setPanning(true);
      start({ kind: "pan", sx, sy, cam: cameraRef.current });
      return;
    }
    if (editingId) setEditingId(null);
    if (tool === "sticky" || tool === "card" || tool === "frame") {
      void createNode(tool, w.x, w.y);
      return;
    }
    const handle = target.closest<HTMLElement>("[data-handle]");
    const sel = selRef.current;
    if (handle && !locked && sel.length === 1 && liveGeo.has(sel[0]!)) {
      start({ kind: "resize", id: sel[0]!, corner: handle.dataset.handle as Corner, wx: w.x, wy: w.y, rect: liveGeo.get(sel[0]!)! });
      return;
    }
    const nodeEl = target.closest<HTMLElement>("[data-node-id]");
    const nodeId = nodeEl?.dataset.nodeId;
    const node = nodeId ? nodeMap.get(nodeId) : undefined;
    // A frame is picked up by its label (or when selected); its body is canvas, for marquees.
    const onNode = node && (node.kind !== "frame" || target.closest("[data-frame-label]") || sel.includes(node.id));
    if (node && onNode && !locked) {
      if (tool === "connect") {
        if (!connectFrom) setConnectFrom(node.id);
        else if (connectFrom !== node.id) {
          const c = store.create(Connector, { boardId: BOARD_ID, fromNodeId: connectFrom, toNodeId: node.id, label: "", style: "solid" });
          void c.save();
          setConnectFrom(null);
          setTool("select");
          setSelection([]);
          setSelectedConnector(c.id);
        }
        return;
      }
      let next = sel;
      if (e.shiftKey) next = sel.includes(node.id) ? sel.filter((x) => x !== node.id) : [...sel, node.id];
      else if (!sel.includes(node.id)) next = [node.id];
      setSelection(next);
      setSelectedConnector(null);
      if (!next.includes(node.id)) return;
      // Dragging a frame carries what is inside it.
      const ids = new Set(next);
      for (const id of next) {
        const f = liveGeo.get(id);
        if (nodeMap.get(id)?.kind !== "frame" || !f) continue;
        for (const [other, g] of liveGeo) if (other !== id && nodeMap.get(other)?.kind !== "frame" && contains(f, g)) ids.add(other);
      }
      start({
        kind: "drag", wx: w.x, wy: w.y, moved: false, clicked: node.id, shift: e.shiftKey,
        items: [...ids].flatMap((id) => (liveGeo.has(id) ? [{ id, x: liveGeo.get(id)!.x, y: liveGeo.get(id)!.y }] : [])),
      });
      return;
    }
    const connEl = target.closest<HTMLElement>("[data-connector-id]");
    if (connEl && !locked) {
      setSelectedConnector(connEl.dataset.connectorId!);
      setSelection([]);
      return;
    }
    if (tool === "connect") {
      setConnectFrom(null);
      return;
    }
    setSelectedConnector(null);
    if (!e.shiftKey) setSelection([]);
    if (!locked) start({ kind: "marquee", wx: w.x, wy: w.y, base: e.shiftKey ? sel : [] });
  };

  const onPointerMove = (e: React.PointerEvent) => {
    const { sx, sy } = screenPoint(e);
    const w = toWorld(sx, sy);
    presence.current.x = Math.round(w.x);
    presence.current.y = Math.round(w.y);
    publish();
    if (connectFrom) setPointer(w);
    const g = gesture.current;
    if (!g) return;
    if (g.kind === "pan") {
      setCamera({ ...g.cam, x: g.cam.x + sx - g.sx, y: g.cam.y + sy - g.sy });
    } else if (g.kind === "drag") {
      const dx = w.x - g.wx;
      const dy = w.y - g.wy;
      if (!g.moved) {
        if (Math.hypot(dx, dy) * cameraRef.current.zoom < 3) return;
        g.moved = true;
        setDragging(true);
        // What is picked up goes on top (frames stay below everything else).
        restack(g.items.map((it) => it.id).filter((id) => nodeMap.get(id)?.kind !== "frame"), "front");
      }
      for (const it of g.items) {
        const n = live(it.id);
        if (!n) continue;
        n.x = Math.round(it.x + dx);
        n.y = Math.round(it.y + dy);
        scheduleSave(it.id);
      }
    } else if (g.kind === "resize") {
      const n = live(g.id);
      if (!n) return;
      const min = n.kind === "frame" ? 200 : n.kind === "card" ? 160 : 100;
      const dx = w.x - g.wx;
      const dy = w.y - g.wy;
      const r = g.rect;
      let { x, y, width, height } = r;
      if (g.corner.includes("e")) width = Math.max(min, r.width + dx);
      if (g.corner.includes("w")) { width = Math.max(min, r.width - dx); x = r.x + r.width - width; }
      if (g.corner.includes("s")) height = Math.max(min * 0.6, r.height + dy);
      if (g.corner.includes("n")) { height = Math.max(min * 0.6, r.height - dy); y = r.y + r.height - height; }
      n.x = Math.round(x);
      n.y = Math.round(y);
      n.width = Math.round(width);
      n.height = Math.round(height);
      scheduleSave(g.id);
    } else {
      const rect = { x: Math.min(g.wx, w.x), y: Math.min(g.wy, w.y), width: Math.abs(w.x - g.wx), height: Math.abs(w.y - g.wy) };
      setMarquee(rect);
      const hits = [...liveGeo].filter(([, b]) => b.x >= rect.x && b.y >= rect.y && b.x + b.width <= rect.x + rect.width && b.y + b.height <= rect.y + rect.height).map(([id]) => id);
      const next = [...new Set([...g.base, ...hits])];
      if (next.join() !== selRef.current.join()) setSelection(next);
    }
  };

  const onPointerUp = (e: React.PointerEvent) => {
    const g = gesture.current;
    gesture.current = null;
    if (viewportRef.current?.hasPointerCapture(e.pointerId)) viewportRef.current.releasePointerCapture(e.pointerId);
    if (!g) return;
    if (g.kind === "pan") setPanning(false);
    if (g.kind === "drag") {
      if (g.moved) flushSaves();
      else if (!g.shift && selRef.current.length > 1) setSelection([g.clicked]);
      setDragging(false);
    }
    if (g.kind === "resize") flushSaves();
    if (g.kind === "marquee") setMarquee(null);
  };

  const onDoubleClick = (e: React.MouseEvent) => {
    if (locked || tool !== "select") return;
    // The press captured the pointer to the viewport, so the event targets it: hit-test instead.
    const target = (document.elementFromPoint(e.clientX, e.clientY) ?? e.target) as HTMLElement;
    if (target.closest("textarea, input, button")) return;
    const nodeEl = target.closest<HTMLElement>("[data-node-id]");
    const node = nodeEl ? nodeMap.get(nodeEl.dataset.nodeId!) : undefined;
    if (node && (node.kind !== "frame" || target.closest("[data-frame-label]"))) {
      setSelection([node.id]);
      setEditingId(node.id);
      return;
    }
    const { sx, sy } = screenPoint(e);
    const w = toWorld(sx, sy);
    void createNode("sticky", w.x, w.y);
  };

  /* Keyboard. */
  const keys = useRef<(e: KeyboardEvent) => void>(() => {});
  keys.current = (e: KeyboardEvent) => {
    const t = e.target as HTMLElement;
    if (editingId || t.closest("input, textarea, [role=menu], [role=dialog]")) return;
    const mod = e.metaKey || e.ctrlKey;
    if (e.key === " ") {
      e.preventDefault();
      setSpaceDown(true);
      return;
    }
    if (proposal) {
      if (e.key === "Escape") discard();
      if (e.key === "Enter") void accept();
      if (e.key.toLowerCase() === "p" && proposal.status === "ready") toggleView(view === "proposal" ? "live" : "proposal");
      return;
    }
    if (e.key === "Escape") {
      setConnectFrom(null);
      setSelection([]);
      setSelectedConnector(null);
      setTool("select");
    } else if (e.key === "Backspace" || e.key === "Delete") {
      e.preventDefault();
      deleteSelection();
    } else if (e.key === "Enter" && selRef.current.length === 1) {
      e.preventDefault();
      setEditingId(selRef.current[0]!);
    } else if (e.key.startsWith("Arrow") && selRef.current.length > 0) {
      e.preventDefault();
      const step = e.shiftKey ? 10 : 1;
      nudge(e.key === "ArrowLeft" ? -step : e.key === "ArrowRight" ? step : 0, e.key === "ArrowUp" ? -step : e.key === "ArrowDown" ? step : 0);
    } else if (mod && e.key.toLowerCase() === "a") {
      e.preventDefault();
      setSelection(nodes.filter((n) => n.kind !== "frame").map((n) => n.id));
    } else if (e.key === "]") restack(selRef.current, "front");
    else if (e.key === "[") restack(selRef.current, "back");
    else if (e.key === "=" || e.key === "+") zoomCenter(1.2);
    else if (e.key === "-") zoomCenter(1 / 1.2);
    else if (e.key === "!" || (e.shiftKey && e.key === "1")) fit();
    else if (!mod && !e.altKey) {
      const found = TOOLS.find((x) => x.key.toLowerCase() === e.key.toLowerCase());
      if (found) {
        setTool(found.id);
        setConnectFrom(null);
      }
    }
  };
  useEffect(() => {
    const down = (e: KeyboardEvent) => keys.current(e);
    const up = (e: KeyboardEvent) => {
      if (e.key === " ") setSpaceDown(false);
    };
    window.addEventListener("keydown", down);
    window.addEventListener("keyup", up);
    return () => {
      window.removeEventListener("keydown", down);
      window.removeEventListener("keyup", up);
    };
  }, []);

  /* Render. */
  const toScreen = (x: number, y: number) => ({ x: x * camera.zoom + camera.x, y: y * camera.zoom + camera.y });
  const selectionBox = useMemo(() => {
    const geos = selection.flatMap((id) => {
      const g = displayGeo(id);
      return g ? [g] : [];
    });
    if (geos.length === 0) return null;
    const x = Math.min(...geos.map((g) => g.x));
    const y = Math.min(...geos.map((g) => g.y));
    return { x, y, width: Math.max(...geos.map((g) => g.x + g.width)) - x, height: Math.max(...geos.map((g) => g.y + g.height)) - y };
  }, [selection, displayGeo]);
  const single = selection.length === 1 ? nodeMap.get(selection[0]!) : undefined;
  const singleGeo = single ? displayGeo(single.id) : undefined;
  const background = board.background;
  const step = 24 * 2 ** Math.max(0, Math.ceil(Math.log2(14 / (24 * camera.zoom))));
  const cursor = panning ? "grabbing" : tool === "hand" || spaceDown ? "grab" : tool === "select" ? "default" : "crosshair";
  const connectStart = connectFrom ? displayGeo(connectFrom) : undefined;

  return (
    <div {...stylex.props(s.root)}>
      <div
        ref={viewportRef}
        onPointerDown={onPointerDown}
        onPointerMove={onPointerMove}
        onPointerUp={onPointerUp}
        onPointerCancel={onPointerUp}
        onPointerLeave={() => {
          presence.current.x = null;
          presence.current.y = null;
          publish();
        }}
        onDoubleClick={onDoubleClick}
        style={{
          cursor,
          backgroundSize: `${step * camera.zoom}px ${step * camera.zoom}px`,
          backgroundPosition: `${camera.x}px ${camera.y}px`,
        }}
        {...stylex.props(s.viewport, background === "dots" && s.dots, background === "grid" && s.grid)}
      >
        <div
          style={{ transform: `translate(${camera.x}px, ${camera.y}px) scale(${camera.zoom})`, ["--zoom" as string]: camera.zoom }}
          {...stylex.props(s.world)}
        >
          {ordered.filter((n) => n.kind === "frame").map((n) => (
            <NodeView key={n.id} node={n} geo={displayGeo(n.id)!} selected={selection.includes(n.id)} editing={editingId === n.id} lifted={false} animate={animate} me={CURRENT_HANDLE} onCommitText={onCommitText} onVote={onVote} />
          ))}
          {view === "proposal" && ghosts.length > 0 && <GhostLayer ghosts={ghosts} mode="proposal" />}
          <ConnectorLayer part="lines" connectors={connectors} geoOf={displayGeo} selectedId={selectedConnector} animate={animate} />
          {ordered.filter((n) => n.kind !== "frame").map((n) => (
            <NodeView
              key={n.id}
              node={n}
              geo={displayGeo(n.id)!}
              selected={selection.includes(n.id)}
              editing={editingId === n.id}
              lifted={dragging && selection.includes(n.id)}
              animate={animate}
              me={CURRENT_HANDLE}
              onCommitText={onCommitText}
              onVote={onVote}
            />
          ))}
          {view === "live" && ghosts.length > 0 && <GhostLayer ghosts={ghosts} mode="live" />}
          <ConnectorLayer part="labels" connectors={connectors} geoOf={displayGeo} selectedId={selectedConnector} animate={animate} />
          <PeerHalos peers={peerViews} geoOf={displayGeo} />
          {connectStart && pointer && (
            <svg {...stylex.props(s.svg)} aria-hidden>
              <line x1={connectStart.x + connectStart.width / 2} y1={connectStart.y + connectStart.height / 2} x2={pointer.x} y2={pointer.y} {...stylex.props(s.rubber)} />
            </svg>
          )}
          {single && singleGeo && !editingId && !locked && !dragging && (
            <>
              {(["nw", "ne", "sw", "se"] as const).map((c) => (
                <span
                  key={c}
                  data-handle={c}
                  style={{ transform: `translate(${singleGeo.x + (c.includes("e") ? singleGeo.width : 0)}px, ${singleGeo.y + (c.includes("s") ? singleGeo.height : 0)}px) translate(-50%, -50%)` }}
                  {...stylex.props(s.handle, c === "nw" || c === "se" ? s.handleNwse : s.handleNesw)}
                />
              ))}
            </>
          )}
          {marquee && <div style={{ transform: `translate(${marquee.x}px, ${marquee.y}px)`, width: marquee.width, height: marquee.height }} {...stylex.props(s.marquee)} />}
        </div>
        <PeerCursors peers={peerViews} toScreen={toScreen} />
      </div>

      <TopBar board={board} peers={peerViews} proposalBusy={proposal?.status === "thinking"} onLayout={(k) => void runLayout(k)} />

      {selectionBox && !dragging && !editingId && !locked && !marquee && (
        <SelectionToolbar
          at={toScreen(selectionBox.x + selectionBox.width / 2, selectionBox.y)}
          below={toScreen(0, selectionBox.y + selectionBox.height).y}
          kinds={selection.map((id) => nodeMap.get(id)?.kind)}
          colorNow={single?.color}
          count={selection.length}
          onColor={recolor}
          onAlign={align}
          onFront={() => restack(selRef.current, "front")}
          onBack={() => restack(selRef.current, "back")}
          onDelete={deleteSelection}
          onVote={single?.kind === "sticky" ? () => onVote(single.id) : undefined}
          onLayout={selection.length >= 2 ? (k) => void runLayout(k) : undefined}
        />
      )}

      {tool === "connect" && (
        <div {...stylex.props(s.hint)}>
          <Spline size={14} />
          {connectFrom ? "Now click the node to connect to" : "Click a node, then another to connect them"}
          <Kbd>Esc</Kbd>
        </div>
      )}

      {proposal ? (
        <ProposalBar proposal={proposal} changes={proposed.size} view={view} onView={toggleView} onAccept={() => void accept()} onDiscard={discard} />
      ) : null}

      <Dock tool={tool} onTool={(t) => { setTool(t); setConnectFrom(null); }} stickyColor={stickyColor} />

      <div {...stylex.props(s.zoom)}>
        <Tooltip content="Zoom out" shortcut="−" side="top">
          <Button variant="ghost" size="sm" iconOnly aria-label="Zoom out" onClick={() => zoomCenter(1 / 1.2)}><Minus size={14} /></Button>
        </Tooltip>
        <Tooltip content="Reset to 100%" side="top">
          <button type="button" {...stylex.props(s.zoomValue)} onClick={() => zoomCenter(1 / camera.zoom)}>{Math.round(camera.zoom * 100)}%</button>
        </Tooltip>
        <Tooltip content="Zoom in" shortcut="+" side="top">
          <Button variant="ghost" size="sm" iconOnly aria-label="Zoom in" onClick={() => zoomCenter(1.2)}><Plus size={14} /></Button>
        </Tooltip>
        <Tooltip content="Zoom to fit" shortcut="⇧1" side="top">
          <Button variant="ghost" size="sm" iconOnly aria-label="Zoom to fit" onClick={fit}><Maximize size={13} /></Button>
        </Tooltip>
      </div>
    </div>
  );
}

/* ───────────────────────────── Chrome ───────────────────────────── */

function TopBar({ board, peers, proposalBusy, onLayout }: { board: Board; peers: PeerView[]; proposalBusy: boolean; onLayout: (k: LayoutKind) => void }) {
  const [renaming, setRenaming] = useState(false);
  const live = unwrapModel(board);
  const people = [...new Map(peers.map((p) => [p.handle, p])).values()];
  const rename = (title: string) => {
    setRenaming(false);
    if (title.trim() && title !== live.title) {
      live.title = title.trim();
      void live.save();
    }
  };
  const setBackground = (bg: BoardBackground) => {
    live.background = bg;
    void live.save();
  };
  return (
    <>
      <div {...stylex.props(s.panel, s.topLeft)}>
        <SyncbaseMark size={22} />
        {renaming ? (
          <input
            autoFocus
            defaultValue={board.title}
            onBlur={(e) => rename(e.target.value)}
            onKeyDown={(e) => {
              if (e.key === "Enter") rename(e.currentTarget.value);
              if (e.key === "Escape") setRenaming(false);
            }}
            {...stylex.props(s.titleInput)}
          />
        ) : (
          <Menu>
            <MenuTrigger render={<button type="button" {...stylex.props(s.titleButton)} onDoubleClick={() => setRenaming(true)} />}>
              <span {...stylex.props(s.title)}>{board.title}</span>
              <ChevronDown size={14} {...stylex.props(s.faint)} />
            </MenuTrigger>
            <MenuContent width={220}>
              <MenuGroup>
                <MenuLabel>Background</MenuLabel>
                <MenuRadioGroup value={board.background} onValueChange={(v) => setBackground(v as BoardBackground)}>
                  <MenuRadioItem value="dots">Dots</MenuRadioItem>
                  <MenuRadioItem value="grid">Grid</MenuRadioItem>
                  <MenuRadioItem value="plain">Plain</MenuRadioItem>
                </MenuRadioGroup>
              </MenuGroup>
              <MenuSeparator />
              <MenuItem onClick={() => setRenaming(true)}>Rename board</MenuItem>
            </MenuContent>
          </Menu>
        )}
      </div>

      <div {...stylex.props(s.panel, s.topRight)}>
        {people.length > 0 && (
          <div {...stylex.props(s.peers)}>
            {people.slice(0, 4).map((p) => (
              <Tooltip key={p.handle} content={`${p.name} is here`}>
                <span {...stylex.props(s.peer)} style={{ boxShadow: `0 0 0 2px ${p.color}` }}>
                  <Avatar name={p.name} tint={p.color} size={24} />
                </span>
              </Tooltip>
            ))}
            {people.length > 4 && <span {...stylex.props(s.more)}>+{people.length - 4}</span>}
          </div>
        )}
        <OnlinePill />
        <Menu>
          <MenuTrigger
            disabled={proposalBusy}
            render={<button type="button" aria-label="AI layout" {...stylex.props(s.aiButton)} />}
          >
            <Sparkles size={15} strokeWidth={2} />
            <span {...stylex.props(s.hideNarrow)}>AI layout</span>
          </MenuTrigger>
          <MenuContent align="end" width={250}>
            <MenuGroup>
              <MenuLabel>Propose a layout</MenuLabel>
              {(Object.keys(LAYOUTS) as LayoutKind[]).map((k) => (
                <MenuItem key={k} icon={LAYOUT_ICONS[k]} onClick={() => onLayout(k)}>
                  {LAYOUTS[k].label}
                </MenuItem>
              ))}
            </MenuGroup>
          </MenuContent>
        </Menu>
        <UserMenu />
      </div>
    </>
  );
}

/** Connection status, and the switch to work offline: writes queue up and replay on reconnect. */
function OnlinePill() {
  const store = useSyncbase();
  const { pendingCount, connectionState } = useQuery((st) => ({ pendingCount: st.pendingCount, connectionState: st.connectionState }));
  const [online, setOnline] = useState(true);
  const [replaying, setReplaying] = useState(0);
  useEffect(() => {
    if (!replaying || pendingCount > 0) return;
    const t = setTimeout(() => setReplaying(0), 900);
    return () => clearTimeout(t);
  }, [replaying, pendingCount]);
  const toggle = async () => {
    if (online) {
      store.disconnect();
      setOnline(false);
    } else {
      setReplaying(pendingCount);
      setOnline(true);
      await store.connect();
    }
  };
  const label = !online
    ? pendingCount > 0 ? `Offline · ${pendingCount} queued` : "Offline"
    : replaying ? pendingCount > 0 ? `Replaying ${pendingCount}…` : `Synced ${replaying}` : connectionState === "connected" ? "Live" : "Connecting…";
  return (
    <Tooltip content={online ? "Go offline: keep editing, changes queue locally" : "Reconnect and replay queued changes"}>
      <button type="button" onClick={() => void toggle()} aria-pressed={!online} {...stylex.props(s.online, !online && s.offline)}>
        {online ? <Wifi size={14} /> : <WifiOff size={14} />}
        <span {...stylex.props(s.onlineDot, !online && s.onlineDotOff, online && connectionState !== "connected" && s.onlineDotWait)} />
        <span {...stylex.props(s.onlineLabel)}>{label}</span>
      </button>
    </Tooltip>
  );
}

function UserMenu() {
  const me = personFor(CURRENT_HANDLE);
  const other = PEOPLE.find((p) => p.handle !== me.handle)!;
  return (
    <Menu>
      <MenuTrigger render={<button type="button" aria-label="Switch user" {...stylex.props(s.userButton)} />}>
        <Avatar name={me.name} tint={me.color} size={26} />
      </MenuTrigger>
      <MenuContent align="end" width={230}>
        <MenuGroup>
          <MenuLabel>Signed in as {me.name}</MenuLabel>
          <MenuRadioGroup value={me.handle} onValueChange={(v) => window.location.assign(urlAs(String(v)))}>
            {PEOPLE.map((p) => (
              <MenuRadioItem key={p.handle} value={p.handle} icon={<Avatar name={p.name} tint={p.color} size={16} />}>
                {p.name}
              </MenuRadioItem>
            ))}
          </MenuRadioGroup>
        </MenuGroup>
        <MenuSeparator />
        <MenuItem icon={<ExternalLink size={14} />} onClick={() => window.open(urlAs(other.handle), "_blank")}>
          Open a 2nd tab as {other.name.split(" ")[0]}
        </MenuItem>
      </MenuContent>
    </Menu>
  );
}

const ALIGN_ITEMS: ReadonlyArray<{ edge: AlignEdge; label: string; icon: ReactNode }> = [
  { edge: "left", label: "Align left", icon: <AlignStartVertical size={14} /> },
  { edge: "centerX", label: "Align centers", icon: <AlignCenterVertical size={14} /> },
  { edge: "right", label: "Align right", icon: <AlignEndVertical size={14} /> },
  { edge: "top", label: "Align top", icon: <AlignStartHorizontal size={14} /> },
  { edge: "centerY", label: "Align middles", icon: <AlignCenterHorizontal size={14} /> },
  { edge: "bottom", label: "Align bottom", icon: <AlignEndHorizontal size={14} /> },
];

function SelectionToolbar(props: {
  at: { x: number; y: number };
  below: number;
  kinds: Array<NodeKind | undefined>;
  colorNow: NodeColor | undefined;
  count: number;
  onColor: (c: NodeColor) => void;
  onAlign: (e: AlignEdge) => void;
  onFront: () => void;
  onBack: () => void;
  onDelete: () => void;
  onVote?: () => void;
  onLayout?: (k: LayoutKind) => void;
}) {
  const flip = props.at.y < 132;
  return (
    <div
      onPointerDown={(e) => e.stopPropagation()}
      style={{ left: props.at.x, top: flip ? props.below + 14 : props.at.y - 16, transform: flip ? "translate(-50%, 0)" : "translate(-50%, -100%)" }}
      {...stylex.props(s.panel, s.toolbar)}
    >
      <div {...stylex.props(s.swatches)}>
        {NODE_COLORS.map((c) => (
          <button
            key={c}
            type="button"
            aria-label={`Color ${c}`}
            onClick={() => props.onColor(c)}
            style={{ backgroundColor: ACCENT[c] }}
            {...stylex.props(s.swatch, props.colorNow === c && s.swatchActive)}
          />
        ))}
      </div>
      <span {...stylex.props(s.vsep)} />
      {props.onVote && (
        <Tooltip content="+1 (a PN-counter CRDT)">
          <Button variant="ghost" size="sm" onClick={props.onVote}>+1</Button>
        </Tooltip>
      )}
      {props.count >= 2 && (
        <Menu>
          <Tooltip content="Align (semantic command)">
            <MenuTrigger render={<Button variant="ghost" size="sm" iconOnly aria-label="Align" />}>
              <AlignCenterVertical size={15} />
            </MenuTrigger>
          </Tooltip>
          <MenuContent width={220}>
            <MenuGroup>
              <MenuLabel>Align {props.count} nodes</MenuLabel>
              {ALIGN_ITEMS.map((a) => (
                <MenuItem key={a.edge} icon={a.icon} onClick={() => props.onAlign(a.edge)}>
                  {a.label}
                </MenuItem>
              ))}
            </MenuGroup>
            <MenuSeparator />
            <MenuGroup>
              <MenuLabel>Arrow keys nudge · ⇧ for 10px</MenuLabel>
            </MenuGroup>
          </MenuContent>
        </Menu>
      )}
      {props.onLayout && (
        <Menu>
          <Tooltip content="AI layout for the selection">
            <MenuTrigger render={<Button variant="ghost" size="sm" iconOnly aria-label="AI layout for selection" />}>
              <Sparkles size={15} />
            </MenuTrigger>
          </Tooltip>
          <MenuContent width={220}>
            {(Object.keys(LAYOUTS) as LayoutKind[]).map((k) => (
              <MenuItem key={k} icon={LAYOUT_ICONS[k]} onClick={() => props.onLayout?.(k)}>
                {LAYOUTS[k].label}
              </MenuItem>
            ))}
          </MenuContent>
        </Menu>
      )}
      <Tooltip content="Bring to front" shortcut="]">
        <Button variant="ghost" size="sm" iconOnly aria-label="Bring to front" onClick={props.onFront}><BringToFront size={15} /></Button>
      </Tooltip>
      <Tooltip content="Send to back" shortcut="[">
        <Button variant="ghost" size="sm" iconOnly aria-label="Send to back" onClick={props.onBack}><SendToBack size={15} /></Button>
      </Tooltip>
      <span {...stylex.props(s.vsep)} />
      <Tooltip content="Delete" shortcut="⌫">
        <Button variant="ghost" size="sm" iconOnly aria-label="Delete" onClick={props.onDelete}><Trash2 size={15} /></Button>
      </Tooltip>
    </div>
  );
}

function ProposalBar({
  proposal,
  changes,
  view,
  onView,
  onAccept,
  onDiscard,
}: {
  proposal: Proposal;
  changes: number;
  view: "proposal" | "live";
  onView: (v: "proposal" | "live") => void;
  onAccept: () => void;
  onDiscard: () => void;
}) {
  const thinking = proposal.status === "thinking";
  return (
    <div role="status" {...stylex.props(s.panel, s.proposal)}>
      <span {...stylex.props(s.spark, thinking && s.sparkThinking)}>
        {thinking ? <Spinner size={14} /> : <Sparkles size={15} strokeWidth={2.2} />}
      </span>
      <div {...stylex.props(s.proposalText)}>
        <div {...stylex.props(s.proposalTitle)}>{thinking ? `${LAYOUTS[proposal.kind].label}…` : LAYOUTS[proposal.kind].verb}</div>
        <div {...stylex.props(s.proposalSub)}>
          {thinking ? "Drafting into a private overlay" : `${changes} change${changes === 1 ? "" : "s"} · overlay “${proposal.name}”, not shared yet`}
        </div>
      </div>
      <div {...stylex.props(s.proposalActions)}>
        {!thinking && (
          <SegmentedControl
            label="Preview"
            value={view}
            onValueChange={onView}
            options={[
              { value: "live", label: "Live", title: "Show the board as it is (P)" },
              { value: "proposal", label: "Proposal", title: "Show the proposed layout (P)" },
            ]}
          />
        )}
        <Button variant="ghost" size="sm" icon={<X size={14} />} onClick={onDiscard}>
          Discard
        </Button>
        <Button variant="primary" size="sm" icon={<Check size={14} />} onClick={onAccept} disabled={proposal.status !== "ready"} shortcut="↵">
          Accept
        </Button>
      </div>
    </div>
  );
}

const Dock = memo(function Dock({ tool, onTool, stickyColor }: { tool: Tool; onTool: (t: Tool) => void; stickyColor: NodeColor }) {
  return (
    <div {...stylex.props(s.panel, s.dock)} role="toolbar" aria-label="Tools">
      {TOOLS.map((t) => (
        <Tooltip key={t.id} content={t.label} shortcut={t.key} side="top">
          <button type="button" aria-label={t.label} aria-pressed={tool === t.id} onClick={() => onTool(t.id)} {...stylex.props(s.tool, tool === t.id && s.toolActive)}>
            {t.icon}
            {t.id === "sticky" && <span {...stylex.props(s.toolDot)} style={{ backgroundColor: ACCENT[stickyColor] }} />}
          </button>
        </Tooltip>
      ))}
    </div>
  );
});

/* ───────────────────────────── Styles ───────────────────────────── */

const DARK = "@media (prefers-color-scheme: dark)";
const NARROW = "@media (max-width: 640px)";

const shimmer = stylex.keyframes({
  "0%": { transform: "rotate(0deg)" },
  "100%": { transform: "rotate(360deg)" },
});

const rise = stylex.keyframes({
  "0%": { opacity: 0, transform: "translate(-50%, 10px) scale(0.98)" },
  "100%": { opacity: 1, transform: "translate(-50%, 0) scale(1)" },
});

const s = stylex.create({
  root: {
    position: "fixed",
    inset: 0,
    overflow: "hidden",
    backgroundColor: { default: "#f5f5f6", [DARK]: "#0b0c0d" },
    color: color.text,
    fontFamily: font.sans,
    fontSize: text.md,
    userSelect: "none",
    touchAction: "none",
  },
  viewport: {
    position: "absolute",
    inset: 0,
    overflow: "hidden",
    outline: "none",
  },
  dots: {
    backgroundImage: {
      default: "radial-gradient(circle at 1px 1px, rgba(15, 16, 20, 0.2) 1.1px, transparent 1.4px)",
      [DARK]: "radial-gradient(circle at 1px 1px, rgba(255, 255, 255, 0.13) 1.1px, transparent 1.4px)",
    },
  },
  grid: {
    backgroundImage: {
      default: "linear-gradient(to right, rgba(15,16,20,0.06) 1px, transparent 1px), linear-gradient(to bottom, rgba(15,16,20,0.06) 1px, transparent 1px)",
      [DARK]: "linear-gradient(to right, rgba(255,255,255,0.05) 1px, transparent 1px), linear-gradient(to bottom, rgba(255,255,255,0.05) 1px, transparent 1px)",
    },
  },
  world: {
    position: "absolute",
    left: 0,
    top: 0,
    width: 0,
    height: 0,
    transformOrigin: "0 0",
  },
  svg: {
    position: "absolute",
    left: 0,
    top: 0,
    width: 1,
    height: 1,
    overflow: "visible",
    pointerEvents: "none",
  },
  rubber: {
    stroke: color.accent,
    strokeWidth: "calc(2px / var(--zoom))",
    strokeDasharray: "6 6",
  },
  handle: {
    position: "absolute",
    left: 0,
    top: 0,
    width: "calc(11px / var(--zoom))",
    height: "calc(11px / var(--zoom))",
    borderRadius: "calc(3px / var(--zoom))",
    backgroundColor: "#fff",
    boxShadow: `0 0 0 calc(1.5px / var(--zoom)) ${color.accent}, 0 1px 3px rgba(0,0,0,0.2)`,
  },
  handleNwse: { cursor: "nwse-resize" },
  handleNesw: { cursor: "nesw-resize" },
  marquee: {
    position: "absolute",
    left: 0,
    top: 0,
    borderWidth: "calc(1px / var(--zoom))",
    borderStyle: "solid",
    borderColor: color.accent,
    backgroundColor: color.accentSoft,
    borderRadius: 2,
    pointerEvents: "none",
  },
  panel: {
    position: "absolute",
    display: "flex",
    alignItems: "center",
    gap: 4,
    padding: 5,
    borderRadius: 12,
    backgroundColor: color.overlay,
    boxShadow: shadow.popover,
    zIndex: 10,
  },
  topLeft: {
    top: 12,
    left: 12,
    gap: 6,
    paddingLeft: 9,
    maxWidth: { default: "calc(100vw - 330px)", [NARROW]: "calc(100vw - 196px)" },
  },
  titleButton: {
    appearance: "none",
    display: "inline-flex",
    alignItems: "center",
    gap: 6,
    minWidth: 0,
    height: 30,
    paddingInline: 8,
    borderWidth: 0,
    borderRadius: radius.md,
    backgroundColor: { default: "transparent", ":hover": color.hover },
    color: color.text,
    cursor: "pointer",
  },
  title: {
    overflow: "hidden",
    textOverflow: "ellipsis",
    whiteSpace: "nowrap",
    fontSize: text.lg,
    fontWeight: 600,
    letterSpacing: "-0.01em",
  },
  titleInput: {
    width: 280,
    maxWidth: "60vw",
    height: 30,
    paddingInline: 8,
    borderWidth: 0,
    borderRadius: radius.md,
    backgroundColor: color.hover,
    color: color.text,
    fontSize: text.lg,
    fontWeight: 600,
    outline: "none",
    boxShadow: `0 0 0 1.5px ${color.borderFocus}`,
  },
  faint: {
    color: color.textFaint,
    flexShrink: 0,
  },
  topRight: {
    top: 12,
    right: 12,
    gap: 6,
  },
  peers: {
    display: { default: "flex", [NARROW]: "none" },
    alignItems: "center",
    paddingInline: 4,
  },
  peer: {
    display: "inline-flex",
    marginLeft: -5,
    borderRadius: radius.full,
    borderWidth: 2,
    borderStyle: "solid",
    borderColor: color.overlay,
  },
  more: {
    marginLeft: 4,
    color: color.textMuted,
    fontSize: text.xs,
    fontWeight: 600,
  },
  online: {
    appearance: "none",
    display: "inline-flex",
    alignItems: "center",
    gap: 7,
    height: 30,
    paddingInline: 10,
    borderWidth: 0,
    borderRadius: radius.lg,
    backgroundColor: { default: "transparent", ":hover": color.hover },
    color: color.textSecondary,
    fontSize: text.sm,
    fontWeight: 550,
    fontVariantNumeric: "tabular-nums",
    cursor: "pointer",
    transitionProperty: "background-color, color",
    transitionDuration: motion.fast,
  },
  offline: {
    backgroundColor: { default: color.warningSoft, ":hover": color.warningSoft },
    color: color.warning,
  },
  onlineDot: {
    width: 7,
    height: 7,
    marginLeft: -2,
    borderRadius: radius.full,
    backgroundColor: color.success,
    boxShadow: `0 0 0 3px ${color.successSoft}`,
  },
  onlineDotOff: {
    backgroundColor: color.warning,
    boxShadow: `0 0 0 3px ${color.warningSoft}`,
  },
  onlineDotWait: {
    backgroundColor: color.textFaint,
    boxShadow: "none",
  },
  onlineLabel: {
    display: { default: "inline", [NARROW]: "none" },
  },
  aiButton: {
    appearance: "none",
    display: "inline-flex",
    alignItems: "center",
    justifyContent: "center",
    gap: 7,
    height: 30,
    minWidth: 30,
    paddingInline: { default: 12, [NARROW]: 0 },
    borderWidth: 0,
    borderRadius: radius.lg,
    backgroundImage: "linear-gradient(135deg, #7c5cff 0%, #5e6ad2 45%, #e7508a 100%)",
    color: "#fff",
    fontSize: text.sm,
    fontWeight: 600,
    cursor: "pointer",
    boxShadow: { default: "inset 0 1px 0 rgba(255,255,255,0.25), 0 2px 8px -2px rgba(124,92,255,0.6)", ":focus-visible": shadow.focus },
    opacity: { default: 1, ":disabled": 0.6 },
    outline: "none",
    transitionProperty: "filter, transform",
    transitionDuration: motion.fast,
    filter: { default: "none", ":hover": "brightness(1.08)" },
  },
  hideNarrow: {
    display: { default: "inline", [NARROW]: "none" },
  },
  userButton: {
    appearance: "none",
    display: "inline-flex",
    padding: 2,
    borderWidth: 0,
    borderRadius: radius.full,
    backgroundColor: "transparent",
    cursor: "pointer",
    outline: "none",
    boxShadow: { default: null, ":focus-visible": shadow.focus },
  },
  toolbar: {
    gap: 2,
    padding: 4,
    zIndex: 12,
    whiteSpace: "nowrap",
  },
  swatches: {
    display: "flex",
    alignItems: "center",
    gap: 3,
    paddingInline: 4,
  },
  swatch: {
    appearance: "none",
    width: 18,
    height: 18,
    padding: 0,
    borderWidth: 0,
    borderRadius: radius.full,
    cursor: "pointer",
    boxShadow: { default: "inset 0 0 0 1px rgba(0,0,0,0.12)", ":hover": `0 0 0 2px ${color.overlay}, 0 0 0 3.5px ${color.borderStrong}` },
    transform: { default: "scale(1)", ":active": "scale(0.9)" },
    transitionProperty: "transform, box-shadow",
    transitionDuration: motion.fast,
  },
  swatchActive: {
    boxShadow: { default: `0 0 0 2px ${color.overlay}, 0 0 0 3.5px ${color.accent}`, ":hover": `0 0 0 2px ${color.overlay}, 0 0 0 3.5px ${color.accent}` },
  },
  vsep: {
    width: 1,
    height: 18,
    marginInline: 3,
    backgroundColor: color.border,
  },
  hint: {
    position: "absolute",
    top: 64,
    left: "50%",
    transform: "translateX(-50%)",
    display: "flex",
    alignItems: "center",
    gap: 8,
    paddingBlock: 7,
    paddingInline: 12,
    borderRadius: radius.full,
    backgroundColor: color.overlay,
    boxShadow: shadow.popover,
    color: color.textSecondary,
    fontSize: text.sm,
    fontWeight: 500,
    whiteSpace: "nowrap",
    zIndex: 10,
  },
  proposal: {
    left: "50%",
    bottom: 84,
    transform: "translateX(-50%)",
    gap: 12,
    paddingBlock: 8,
    paddingLeft: 10,
    paddingRight: 8,
    maxWidth: "calc(100vw - 24px)",
    flexWrap: { default: "nowrap", [NARROW]: "wrap" },
    width: { default: "auto", [NARROW]: "calc(100vw - 24px)" },
    boxShadow: `0 0 0 1px ${color.accentSoft}, ${shadow.dialog}`,
    animationName: rise,
    animationDuration: "220ms",
    animationTimingFunction: "cubic-bezier(0.22, 1, 0.36, 1)",
    zIndex: 14,
  },
  spark: {
    display: "grid",
    placeItems: "center",
    width: 32,
    height: 32,
    flexShrink: 0,
    borderRadius: 10,
    backgroundImage: "linear-gradient(135deg, #7c5cff 0%, #5e6ad2 45%, #e7508a 100%)",
    color: "#fff",
  },
  sparkThinking: {
    backgroundImage: "conic-gradient(from 0deg, #7c5cff, #e7508a, #f5c84c, #7c5cff)",
    animationName: shimmer,
    animationDuration: "1.6s",
    animationIterationCount: "infinite",
    animationTimingFunction: "linear",
  },
  proposalText: {
    minWidth: 0,
    flexGrow: 1,
    paddingRight: 4,
  },
  proposalTitle: {
    fontSize: text.md,
    fontWeight: 600,
    color: color.text,
    whiteSpace: "nowrap",
  },
  proposalSub: {
    marginTop: 1,
    fontSize: text.xs,
    color: color.textMuted,
    whiteSpace: "nowrap",
    overflow: "hidden",
    textOverflow: "ellipsis",
  },
  proposalActions: {
    display: "flex",
    alignItems: "center",
    gap: 6,
    flexShrink: 0,
    marginLeft: { default: 0, [NARROW]: "auto" },
  },
  dock: {
    left: "50%",
    bottom: 16,
    transform: "translateX(-50%)",
    gap: 2,
    padding: 6,
    borderRadius: 16,
  },
  tool: {
    appearance: "none",
    position: "relative",
    display: "grid",
    placeItems: "center",
    width: { default: 40, [NARROW]: 36 },
    height: { default: 40, [NARROW]: 36 },
    padding: 0,
    borderWidth: 0,
    borderRadius: 10,
    backgroundColor: { default: "transparent", ":hover": color.hover },
    color: { default: color.textMuted, ":hover": color.text },
    cursor: "pointer",
    outline: "none",
    boxShadow: { default: null, ":focus-visible": shadow.focus },
    transitionProperty: "background-color, color, transform",
    transitionDuration: motion.fast,
    transform: { default: "scale(1)", ":active": "scale(0.94)" },
  },
  toolActive: {
    backgroundColor: { default: color.accent, ":hover": color.accentHover },
    color: { default: "#fff", ":hover": "#fff" },
  },
  toolDot: {
    position: "absolute",
    right: 7,
    bottom: 7,
    width: 7,
    height: 7,
    borderRadius: radius.full,
    boxShadow: `0 0 0 1.5px ${color.overlay}`,
  },
  zoom: {
    position: "absolute",
    left: 12,
    bottom: 16,
    display: { default: "flex", [NARROW]: "none" },
    alignItems: "center",
    gap: 2,
    padding: 4,
    borderRadius: 12,
    backgroundColor: color.overlay,
    boxShadow: shadow.popover,
    zIndex: 10,
  },
  zoomValue: {
    appearance: "none",
    minWidth: 46,
    height: 24,
    borderWidth: 0,
    borderRadius: radius.md,
    backgroundColor: { default: "transparent", ":hover": color.hover },
    color: color.textSecondary,
    fontSize: text.sm,
    fontWeight: 550,
    fontVariantNumeric: "tabular-nums",
    cursor: "pointer",
  },
});
