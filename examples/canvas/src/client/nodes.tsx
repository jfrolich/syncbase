import * as stylex from "@stylexjs/stylex";
import type { PnCounterDoc } from "@syncbase/client";
import { useCrdt } from "@syncbase/react";
import { color, font, motion, radius, shadow, text } from "@syncbase/ui/tokens.stylex";
import { ThumbsUp } from "lucide-react";
import { type CSSProperties, memo, useEffect, useRef, useState } from "react";
import type { CanvasNode, Connector, NodeColor } from "../shared/models.ts";
import { personFor } from "./routes.ts";

const DARK = "@media (prefers-color-scheme: dark)";

/** Saturated tint of each node color: card stripes, frame labels, swatches. */
export const ACCENT: Record<NodeColor, string> = {
  yellow: "#e4b200",
  orange: "#f08c2e",
  pink: "#e7508a",
  violet: "#7c5cff",
  blue: "#2f80ed",
  green: "#2f9e66",
  gray: "#8a8f98",
};

export interface Geo {
  x: number;
  y: number;
  width: number;
  height: number;
}

export interface PeerView {
  clientId: string;
  handle: string;
  name: string;
  color: string;
  x: number | null;
  y: number | null;
  sel: string[];
}

/* ───────────────────────────── Nodes ───────────────────────────── */

export const NodeView = memo(function NodeView({
  node,
  geo,
  selected,
  editing,
  lifted,
  animate,
  me,
  onCommitText,
  onVote,
}: {
  node: CanvasNode;
  geo: Geo;
  selected: boolean;
  editing: boolean;
  /** Being dragged by this user. */
  lifted: boolean;
  animate: boolean;
  me: string;
  onCommitText: (id: string, text: string) => void;
  onVote: (id: string) => void;
}) {
  const style: CSSProperties = { transform: `translate(${geo.x}px, ${geo.y}px)`, width: geo.width, height: geo.height };
  if (node.kind === "frame") {
    return (
      <div data-node-id={node.id} style={style} {...stylex.props(s.node, s.frame, frameTint[node.color], animate && s.animate, selected && s.frameSelected)}>
        <div {...stylex.props(s.frameLabel)} data-frame-label="">
          <span {...stylex.props(s.frameDot)} style={{ backgroundColor: ACCENT[node.color] }} />
          {editing ? (
            <InlineEditor initial={node.text} single onDone={(t) => onCommitText(node.id, t)} xstyle={s.frameInput} />
          ) : (
            <span {...stylex.props(s.frameTitle)}>{node.text || "Frame"}</span>
          )}
        </div>
      </div>
    );
  }
  const author = personFor(node.authorId || "ada");
  if (node.kind === "card") {
    const [title = "", ...rest] = node.text.split("\n");
    return (
      <div data-node-id={node.id} style={style} {...stylex.props(s.node, s.card, animate && s.animate, lifted && s.lifted, selected && s.selected)}>
        <span {...stylex.props(s.cardStripe)} style={{ backgroundColor: ACCENT[node.color] }} />
        {editing ? (
          <InlineEditor initial={node.text} onDone={(t) => onCommitText(node.id, t)} xstyle={s.cardEditor} />
        ) : (
          <div {...stylex.props(s.cardBody)}>
            <div {...stylex.props(s.cardTitle)}>{title || "Untitled card"}</div>
            {rest.length > 0 && <div {...stylex.props(s.cardText)}>{rest.join("\n")}</div>}
          </div>
        )}
        <span {...stylex.props(s.cardAuthor)} style={{ backgroundColor: author.color }} title={author.name}>
          {author.name.charAt(0)}
        </span>
      </div>
    );
  }
  return (
    <div data-node-id={node.id} style={style} {...stylex.props(s.node, s.sticky, stickyFill[node.color], animate && s.animate, lifted && s.lifted, selected && s.selected)}>
      {editing ? (
        <InlineEditor initial={node.text} onDone={(t) => onCommitText(node.id, t)} xstyle={s.stickyEditor} />
      ) : (
        <div {...stylex.props(s.stickyText, node.text.length > 48 && s.stickyTextSmall, !node.text && s.placeholder)}>{node.text || "Type something…"}</div>
      )}
      <div {...stylex.props(s.stickyFooter)}>
        <VotePill node={node} me={me} onVote={onVote} />
        <span {...stylex.props(s.stickyAuthor)}>{author.name.split(" ")[0]}</span>
      </div>
    </div>
  );
});

/** +1 reactions: a PN-counter CRDT, so votes from several people (or offline) always add up. */
function VotePill({ node, me, onVote }: { node: CanvasNode; me: string; onVote: (id: string) => void }) {
  const { doc } = useCrdt<PnCounterDoc>(node, "votes");
  const state = doc.toState();
  const mine = (state.p[me] ?? 0) - (state.n[me] ?? 0) > 0;
  const total = doc.value;
  return (
    <button
      type="button"
      data-vote=""
      aria-pressed={mine}
      aria-label={mine ? "Remove your +1" : "+1 this idea"}
      onPointerDown={(e) => e.stopPropagation()}
      onDoubleClick={(e) => e.stopPropagation()}
      onClick={() => onVote(node.id)}
      {...stylex.props(s.vote, mine && s.voteMine, total === 0 && s.voteEmpty)}
    >
      <ThumbsUp size={12} strokeWidth={2.25} />
      {total > 0 ? total : "+1"}
    </button>
  );
}

function InlineEditor({ initial, single, onDone, xstyle }: { initial: string; single?: boolean; onDone: (text: string) => void; xstyle: stylex.StyleXStyles }) {
  const [value, setValue] = useState(initial);
  const ref = useRef<HTMLTextAreaElement & HTMLInputElement>(null);
  const done = useRef(false);
  const finish = () => {
    if (done.current) return;
    done.current = true;
    onDone(value);
  };
  useEffect(() => {
    ref.current?.focus();
    ref.current?.select();
  }, []);
  const common = {
    ref,
    value,
    onChange: (e: { target: { value: string } }) => setValue(e.target.value),
    onBlur: finish,
    onPointerDown: (e: { stopPropagation(): void }) => e.stopPropagation(),
    onKeyDown: (e: React.KeyboardEvent) => {
      e.stopPropagation();
      if (e.key === "Escape" || (e.key === "Enter" && (single || e.metaKey || e.ctrlKey))) {
        e.preventDefault();
        finish();
      }
    },
    spellCheck: false,
    ...stylex.props(s.editor, xstyle),
  };
  return single ? <input {...common} /> : <textarea {...common} />;
}

/* ─────────────────────────── Connectors ─────────────────────────── */

interface Path {
  d: string;
  head: string;
  mid: { x: number; y: number };
}

/** A curve from one node's edge to another's, leaving and entering along the dominant axis. */
export function connectorPath(a: Geo, b: Geo): Path {
  const ca = { x: a.x + a.width / 2, y: a.y + a.height / 2 };
  const cb = { x: b.x + b.width / 2, y: b.y + b.height / 2 };
  const horizontal = Math.abs(cb.x - ca.x) - (a.width + b.width) / 2 > Math.abs(cb.y - ca.y) - (a.height + b.height) / 2;
  const gap = 6;
  let p0, p3, c1, c2;
  if (horizontal) {
    const dir = cb.x > ca.x ? 1 : -1;
    p0 = { x: ca.x + (dir * a.width) / 2 + dir * gap, y: ca.y };
    p3 = { x: cb.x - (dir * b.width) / 2 - dir * (gap + 2), y: cb.y };
    const k = Math.max(36, Math.abs(p3.x - p0.x) / 2);
    c1 = { x: p0.x + dir * k, y: p0.y };
    c2 = { x: p3.x - dir * k, y: p3.y };
  } else {
    const dir = cb.y > ca.y ? 1 : -1;
    p0 = { x: ca.x, y: ca.y + (dir * a.height) / 2 + dir * gap };
    p3 = { x: cb.x, y: cb.y - (dir * b.height) / 2 - dir * (gap + 2) };
    const k = Math.max(36, Math.abs(p3.y - p0.y) / 2);
    c1 = { x: p0.x, y: p0.y + dir * k };
    c2 = { x: p3.x, y: p3.y - dir * k };
  }
  const ang = Math.atan2(p3.y - c2.y, p3.x - c2.x);
  const L = 10;
  const W = 5.5;
  const tip = { x: p3.x + Math.cos(ang) * 2, y: p3.y + Math.sin(ang) * 2 };
  const back = { x: tip.x - Math.cos(ang) * L, y: tip.y - Math.sin(ang) * L };
  const left = { x: back.x + Math.cos(ang + Math.PI / 2) * W, y: back.y + Math.sin(ang + Math.PI / 2) * W };
  const right = { x: back.x - Math.cos(ang + Math.PI / 2) * W, y: back.y - Math.sin(ang + Math.PI / 2) * W };
  const mid = {
    x: 0.125 * p0.x + 0.375 * c1.x + 0.375 * c2.x + 0.125 * p3.x,
    y: 0.125 * p0.y + 0.375 * c1.y + 0.375 * c2.y + 0.125 * p3.y,
  };
  return {
    d: `M${p0.x},${p0.y} C${c1.x},${c1.y} ${c2.x},${c2.y} ${p3.x},${p3.y}`,
    head: `M${tip.x},${tip.y} L${left.x},${left.y} L${right.x},${right.y} Z`,
    mid,
  };
}

export function ConnectorLayer({
  connectors,
  geoOf,
  selectedId,
  animate,
  part,
}: {
  connectors: Connector[];
  geoOf: (id: string) => Geo | undefined;
  selectedId: string | null;
  animate: boolean;
  /** Lines go below the nodes, labels above them. */
  part: "lines" | "labels";
}) {
  const paths = connectors.flatMap((c) => {
    const a = geoOf(c.fromNodeId);
    const b = geoOf(c.toNodeId);
    return a && b ? [{ c, p: connectorPath(a, b) }] : [];
  });
  if (part === "labels") {
    return paths.map(({ c, p }) =>
      c.label ? (
        <div
          key={c.id}
          data-connector-id={c.id}
          style={{ transform: `translate(${p.mid.x}px, ${p.mid.y}px) translate(-50%, -50%)` }}
          {...stylex.props(s.connectorLabel, animate && s.animate, c.id === selectedId && s.connectorLabelSelected)}
        >
          {c.label}
        </div>
      ) : null,
    );
  }
  return (
    <svg {...stylex.props(s.svg)} aria-hidden>
        {paths.map(({ c, p }) => {
          const sel = c.id === selectedId;
          return (
            <g key={c.id} data-connector-id={c.id} {...stylex.props(s.connector, sel && s.connectorSelected, animate && s.animatePath)}>
              <path d={p.d} {...stylex.props(s.hit)} />
              <path d={p.d} strokeDasharray={c.style === "dashed" ? "7 6" : undefined} {...stylex.props(s.line)} />
              <path d={p.head} {...stylex.props(s.head)} />
            </g>
          );
        })}
    </svg>
  );
}

/* ──────────────────────── Proposal ghosts ───────────────────────── */

/**
 * Where nodes were (previewing the proposal) or where they would go (previewing live): a dashed
 * outline per changed node, with an arrow from its live place to its proposed one.
 */
export function GhostLayer({ ghosts, mode }: { ghosts: Array<{ id: string; from: Geo; to: Geo }>; mode: "proposal" | "live" }) {
  return (
    <>
      {mode === "proposal" && (
      <svg {...stylex.props(s.svg)} aria-hidden>
        {ghosts.map(({ id, from, to }) => {
          const a = { x: from.x + from.width / 2, y: from.y + from.height / 2 };
          const b = { x: to.x + to.width / 2, y: to.y + to.height / 2 };
          if (Math.hypot(b.x - a.x, b.y - a.y) < 160) return null;
          return <line key={id} x1={a.x} y1={a.y} x2={b.x} y2={b.y} {...stylex.props(s.ghostTrail)} />;
        })}
      </svg>
      )}
      {ghosts.map(({ id, from, to }) => {
        const g = mode === "proposal" ? from : to;
        return (
          <div
            key={id}
            style={{ transform: `translate(${g.x}px, ${g.y}px)`, width: g.width, height: g.height }}
            {...stylex.props(s.ghost, mode === "live" && s.ghostProposed)}
          />
        );
      })}
    </>
  );
}

/* ───────────────────────────── Peers ───────────────────────────── */

/** Selection halos of other people, in world coordinates. */
export function PeerHalos({ peers, geoOf }: { peers: PeerView[]; geoOf: (id: string) => Geo | undefined }) {
  return (
    <>
      {peers.flatMap((p) =>
        p.sel.map((id, i) => {
          const g = geoOf(id);
          if (!g) return null;
          return (
            <div
              key={`${p.clientId}:${id}`}
              style={{ transform: `translate(${g.x}px, ${g.y}px)`, width: g.width, height: g.height, color: p.color }}
              {...stylex.props(s.halo)}
            >
              {i === 0 && <span {...stylex.props(s.haloTag)} style={{ backgroundColor: p.color }}>{p.name.split(" ")[0]}</span>}
            </div>
          );
        }),
      )}
    </>
  );
}

/** Other people's pointers, in screen coordinates. */
export function PeerCursors({ peers, toScreen }: { peers: PeerView[]; toScreen: (x: number, y: number) => { x: number; y: number } }) {
  return (
    <>
      {peers.map((p) => {
        if (p.x === null || p.y === null) return null;
        const at = toScreen(p.x, p.y);
        return (
          <div key={p.clientId} style={{ transform: `translate(${at.x}px, ${at.y}px)` }} {...stylex.props(s.cursor)}>
            <svg width="18" height="20" viewBox="0 0 18 20" aria-hidden {...stylex.props(s.cursorArrow)}>
              <path d="M1.5 1.5 L16 9.2 L9.4 10.9 L6.6 17.8 Z" fill={p.color} stroke="#fff" strokeWidth="1.6" strokeLinejoin="round" />
            </svg>
            <span {...stylex.props(s.cursorTag)} style={{ backgroundColor: p.color }}>
              {p.name.split(" ")[0]}
            </span>
          </div>
        );
      })}
    </>
  );
}

/* ───────────────────────────── Styles ───────────────────────────── */

const stickyFill = stylex.create({
  yellow: { backgroundColor: { default: "#ffe58f", [DARK]: "#f0d060" } },
  orange: { backgroundColor: { default: "#ffcb94", [DARK]: "#f2a764" } },
  pink: { backgroundColor: { default: "#ffc0d6", [DARK]: "#ef91b5" } },
  violet: { backgroundColor: { default: "#dcd0ff", [DARK]: "#b4a2fa" } },
  blue: { backgroundColor: { default: "#bfe0ff", [DARK]: "#8bbcf3" } },
  green: { backgroundColor: { default: "#c4efd2", [DARK]: "#8bd3a4" } },
  gray: { backgroundColor: { default: "#e6e6ea", [DARK]: "#c3c4cc" } },
});

const frameTint = stylex.create({
  yellow: { backgroundColor: { default: "rgba(228, 178, 0, 0.07)", [DARK]: "rgba(228, 178, 0, 0.06)" } },
  orange: { backgroundColor: { default: "rgba(240, 140, 46, 0.07)", [DARK]: "rgba(240, 140, 46, 0.06)" } },
  pink: { backgroundColor: { default: "rgba(231, 80, 138, 0.06)", [DARK]: "rgba(231, 80, 138, 0.06)" } },
  violet: { backgroundColor: { default: "rgba(124, 92, 255, 0.06)", [DARK]: "rgba(124, 92, 255, 0.07)" } },
  blue: { backgroundColor: { default: "rgba(47, 128, 237, 0.06)", [DARK]: "rgba(47, 128, 237, 0.07)" } },
  green: { backgroundColor: { default: "rgba(47, 158, 102, 0.06)", [DARK]: "rgba(47, 158, 102, 0.07)" } },
  gray: { backgroundColor: { default: "rgba(138, 143, 152, 0.07)", [DARK]: "rgba(138, 143, 152, 0.07)" } },
});

const pop = stylex.keyframes({
  "0%": { transform: "scale(0.6)", opacity: 0 },
  "100%": { transform: "scale(1)", opacity: 1 },
});

const s = stylex.create({
  node: {
    position: "absolute",
    left: 0,
    top: 0,
    boxSizing: "border-box",
    willChange: "transform",
    fontFamily: font.sans,
  },
  animate: {
    transitionProperty: "transform, width, height",
    transitionDuration: "460ms",
    transitionTimingFunction: "cubic-bezier(0.22, 1, 0.36, 1)",
  },
  sticky: {
    display: "flex",
    flexDirection: "column",
    padding: 16,
    borderRadius: 4,
    color: "#2a2614",
    boxShadow: "0 1px 1px rgba(0,0,0,0.06), 0 2px 4px -1px rgba(0,0,0,0.08), 0 10px 22px -10px rgba(0,0,0,0.28)",
    cursor: "grab",
    transitionProperty: "box-shadow, rotate, scale",
    transitionDuration: motion.base,
    transitionTimingFunction: motion.ease,
  },
  lifted: {
    boxShadow: "0 2px 4px rgba(0,0,0,0.08), 0 22px 40px -14px rgba(0,0,0,0.38)",
    rotate: "-1.4deg",
    scale: "1.03",
    cursor: "grabbing",
  },
  selected: {
    outlineColor: color.accent,
    outlineStyle: "solid",
    outlineWidth: "calc(2px / var(--zoom))",
    outlineOffset: "calc(3px / var(--zoom))",
  },
  stickyText: {
    flexGrow: 1,
    minHeight: 0,
    overflow: "hidden",
    fontSize: 17,
    fontWeight: 500,
    lineHeight: 1.32,
    letterSpacing: "-0.01em",
    whiteSpace: "pre-wrap",
    overflowWrap: "anywhere",
  },
  stickyTextSmall: {
    fontSize: 15,
  },
  placeholder: {
    opacity: 0.45,
  },
  stickyEditor: {
    flexGrow: 1,
    fontSize: 17,
    fontWeight: 500,
    lineHeight: 1.32,
    letterSpacing: "-0.01em",
    color: "#2a2614",
  },
  stickyFooter: {
    display: "flex",
    alignItems: "center",
    justifyContent: "space-between",
    gap: 8,
    marginTop: 8,
  },
  stickyAuthor: {
    fontSize: 11.5,
    fontWeight: 500,
    opacity: 0.55,
  },
  vote: {
    appearance: "none",
    display: "inline-flex",
    alignItems: "center",
    gap: 5,
    height: 24,
    paddingInline: 8,
    borderWidth: 0,
    borderRadius: radius.full,
    backgroundColor: { default: "rgba(42, 38, 20, 0.08)", ":hover": "rgba(42, 38, 20, 0.15)" },
    color: "#2a2614",
    fontFamily: font.sans,
    fontSize: 12,
    fontWeight: 650,
    fontVariantNumeric: "tabular-nums",
    cursor: "pointer",
    transitionProperty: "background-color, color, transform",
    transitionDuration: motion.fast,
    transform: { default: "scale(1)", ":active": "scale(0.92)" },
  },
  voteMine: {
    backgroundColor: { default: "#2a2614", ":hover": "#3b3520" },
    color: "#fff8d6",
  },
  voteEmpty: {
    opacity: { default: 0.6, ":hover": 1 },
  },
  card: {
    display: "flex",
    overflow: "hidden",
    borderRadius: radius.xl,
    backgroundColor: color.raised,
    boxShadow: `${shadow.popover}`,
    color: color.text,
    cursor: "grab",
    transitionProperty: "box-shadow, rotate, scale",
    transitionDuration: motion.base,
  },
  cardStripe: {
    width: 5,
    flexShrink: 0,
  },
  cardBody: {
    flexGrow: 1,
    minWidth: 0,
    paddingBlock: 16,
    paddingInline: 18,
  },
  cardTitle: {
    fontSize: 11.5,
    fontWeight: 600,
    textTransform: "uppercase",
    letterSpacing: "0.06em",
    color: color.textMuted,
    marginBottom: 6,
  },
  cardText: {
    fontSize: 15,
    fontWeight: 550,
    lineHeight: 1.38,
    letterSpacing: "-0.01em",
    color: color.text,
    whiteSpace: "pre-wrap",
  },
  cardEditor: {
    flexGrow: 1,
    padding: 16,
    fontSize: 15,
    lineHeight: 1.38,
    color: color.text,
  },
  cardAuthor: {
    position: "absolute",
    right: 12,
    bottom: 12,
    width: 20,
    height: 20,
    borderRadius: radius.full,
    display: "grid",
    placeItems: "center",
    color: "#fff",
    fontSize: 10.5,
    fontWeight: 650,
  },
  frame: {
    borderRadius: 14,
    boxShadow: `inset 0 0 0 1px ${color.borderStrong}`,
    cursor: "default",
  },
  frameSelected: {
    boxShadow: `inset 0 0 0 calc(2px / var(--zoom)) ${color.accent}`,
  },
  frameLabel: {
    position: "absolute",
    left: 2,
    bottom: "100%",
    display: "flex",
    alignItems: "center",
    gap: 7,
    paddingBottom: 9,
    maxWidth: "100%",
    color: color.textSecondary,
    fontSize: 14,
    fontWeight: 600,
    letterSpacing: "-0.005em",
    whiteSpace: "nowrap",
    cursor: "grab",
  },
  frameDot: {
    width: 9,
    height: 9,
    borderRadius: 3,
    flexShrink: 0,
  },
  frameTitle: {
    overflow: "hidden",
    textOverflow: "ellipsis",
  },
  frameInput: {
    width: 260,
    fontSize: 14,
    fontWeight: 600,
    color: color.text,
  },
  editor: {
    appearance: "none",
    display: "block",
    width: "100%",
    minWidth: 0,
    padding: 0,
    margin: 0,
    borderWidth: 0,
    backgroundColor: "transparent",
    fontFamily: font.sans,
    resize: "none",
    outline: "none",
    cursor: "text",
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
  connector: {
    color: { default: "#9a9ea6", [DARK]: "#6e737b" },
  },
  connectorSelected: {
    color: color.accent,
  },
  animatePath: {
    transitionProperty: "d",
    transitionDuration: "460ms",
    transitionTimingFunction: "cubic-bezier(0.22, 1, 0.36, 1)",
  },
  hit: {
    fill: "none",
    stroke: "transparent",
    strokeWidth: 14,
    pointerEvents: "stroke",
    cursor: "pointer",
  },
  line: {
    fill: "none",
    stroke: "currentColor",
    strokeWidth: 2,
    strokeLinecap: "round",
  },
  head: {
    fill: "currentColor",
    stroke: "currentColor",
    strokeWidth: 1.5,
    strokeLinejoin: "round",
  },
  connectorLabel: {
    position: "absolute",
    left: 0,
    top: 0,
    paddingBlock: 3,
    paddingInline: 9,
    borderRadius: radius.full,
    backgroundColor: color.raised,
    boxShadow: shadow.button,
    color: color.textMuted,
    fontFamily: font.sans,
    fontSize: text.xs,
    fontWeight: 550,
    whiteSpace: "nowrap",
    cursor: "pointer",
  },
  connectorLabelSelected: {
    color: color.accentFg,
    boxShadow: `0 0 0 1.5px ${color.accent}`,
  },
  ghost: {
    position: "absolute",
    left: 0,
    top: 0,
    borderRadius: 6,
    borderWidth: "calc(1.5px / var(--zoom))",
    borderStyle: "dashed",
    borderColor: color.textFaint,
    backgroundColor: color.hover,
    pointerEvents: "none",
  },
  ghostProposed: {
    borderColor: color.accent,
    borderWidth: "calc(2px / var(--zoom))",
    backgroundColor: "transparent",
  },
  ghostTrail: {
    stroke: color.accent,
    strokeWidth: "calc(1.5px / var(--zoom))",
    strokeDasharray: "4 5",
    opacity: 0.5,
  },
  halo: {
    position: "absolute",
    left: 0,
    top: 0,
    outlineStyle: "solid",
    outlineColor: "currentColor",
    outlineWidth: "calc(2px / var(--zoom))",
    outlineOffset: "calc(5px / var(--zoom))",
    borderRadius: 6,
    pointerEvents: "none",
    transitionProperty: "transform, width, height",
    transitionDuration: "90ms",
    transitionTimingFunction: "linear",
  },
  haloTag: {
    position: "absolute",
    left: "calc(-5px / var(--zoom))",
    bottom: "calc(100% + 7px / var(--zoom))",
    paddingBlock: 2,
    paddingInline: 7,
    borderRadius: 5,
    color: "#fff",
    fontSize: 11,
    fontWeight: 600,
    whiteSpace: "nowrap",
    transformOrigin: "left bottom",
    scale: "calc(1 / var(--zoom))",
  },
  cursor: {
    position: "absolute",
    left: 0,
    top: 0,
    pointerEvents: "none",
    transitionProperty: "transform",
    transitionDuration: "80ms",
    transitionTimingFunction: "linear",
    animationName: pop,
    animationDuration: "180ms",
  },
  cursorArrow: {
    display: "block",
    filter: "drop-shadow(0 1px 2px rgba(0,0,0,0.25))",
  },
  cursorTag: {
    position: "absolute",
    left: 14,
    top: 18,
    paddingBlock: 3,
    paddingInline: 8,
    borderRadius: 6,
    color: "#fff",
    fontFamily: font.sans,
    fontSize: 11.5,
    fontWeight: 600,
    whiteSpace: "nowrap",
    boxShadow: "0 2px 6px rgba(0,0,0,0.18)",
  },
});
