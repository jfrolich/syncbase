import * as stylex from "@stylexjs/stylex";
import type { ComponentProps, ReactNode } from "react";
import { type WithXStyle, cssLength } from "./sx.ts";
import { color, font, radius, shadow, text } from "./tokens.stylex.ts";

type PanelProps = Omit<ComponentProps<"div">, "className" | "style"> & WithXStyle;

export function Card({ xstyle, ...rest }: PanelProps) {
  return <div {...rest} {...stylex.props(styles.card, xstyle)} />;
}

export function CardHeader({ xstyle, ...rest }: PanelProps) {
  return <div {...rest} {...stylex.props(styles.header, xstyle)} />;
}

export function CardBody({ xstyle, ...rest }: PanelProps) {
  return <div {...rest} {...stylex.props(styles.body, xstyle)} />;
}

export interface StatCardProps extends Omit<PanelProps, "children"> {
  label: ReactNode;
  value: ReactNode;
  delta?: ReactNode;
  meta?: ReactNode;
  icon?: ReactNode;
}

export function StatCard({ label, value, delta, meta, icon, xstyle, ...rest }: StatCardProps) {
  return (
    <Card {...rest} xstyle={[styles.body, styles.stat, xstyle]}>
      <div {...stylex.props(styles.label)}>
        {label}
        {icon}
      </div>
      <div {...stylex.props(styles.metric)}>
        <span {...stylex.props(styles.value)}>{value}</span>
        {delta}
      </div>
      {meta != null && <div {...stylex.props(styles.meta)}>{meta}</div>}
    </Card>
  );
}

export interface SplitPaneProps extends PanelProps {
  sidebar: ReactNode;
  sidebarWidth?: number | string;
  detailWidth?: number | string;
}

/** The detail fills remaining space unless given a width, in which case the sidebar grows. */
export function SplitPane({ sidebar, sidebarWidth, detailWidth, children, xstyle, ...rest }: SplitPaneProps) {
  const fill = "minmax(0, 1fr)";
  const left = sidebarWidth ?? (detailWidth == null ? 260 : fill);
  return (
    <div
      {...rest}
      {...stylex.props(styles.split, dynamic.columns(`${cssLength(left)} ${cssLength(detailWidth ?? fill)}`), xstyle)}
    >
      <div {...stylex.props(styles.pane, styles.sidebar)}>{sidebar}</div>
      <div {...stylex.props(styles.pane)}>{children}</div>
    </div>
  );
}

const MOBILE = "@media (max-width: 760px)";

const dynamic = stylex.create({
  columns: (columns: string) => ({ gridTemplateColumns: { default: columns, [MOBILE]: "minmax(0, 1fr)" } }),
});

const styles = stylex.create({
  card: {
    minWidth: 0,
    backgroundColor: color.raised,
    color: color.text,
    fontFamily: font.sans,
    fontSize: text.md,
    fontVariantNumeric: "tabular-nums",
    borderWidth: 1,
    borderStyle: "solid",
    borderColor: color.border,
    borderRadius: radius.lg,
    boxShadow: shadow.card,
  },
  header: {
    display: "flex",
    alignItems: "center",
    justifyContent: "space-between",
    gap: 8,
    minHeight: 42,
    paddingInline: 14,
    paddingBlock: 8,
    fontWeight: 500,
    borderBottomWidth: 1,
    borderBottomStyle: "solid",
    borderBottomColor: color.border,
  },
  body: { padding: 14 },
  stat: { display: "flex", flexDirection: "column", gap: 7, overflowWrap: "anywhere" },
  label: {
    display: "flex",
    alignItems: "center",
    justifyContent: "space-between",
    gap: 6,
    color: color.textMuted,
    fontSize: text.sm,
    fontWeight: 500,
  },
  metric: { display: "flex", alignItems: "baseline", flexWrap: "wrap", gap: 8, fontSize: text.xs },
  value: { fontSize: text.xxl, fontWeight: 600, letterSpacing: "-0.025em" },
  meta: { color: color.textMuted, fontSize: text.xs },
  split: {
    display: "grid",
    gridAutoRows: { default: "auto", [MOBILE]: "max-content" },
    minWidth: 0,
    minHeight: 0,
    overflow: "auto",
  },
  pane: { minWidth: 0, minHeight: 0, overflow: { default: "auto", [MOBILE]: "visible" } },
  sidebar: {
    borderRightWidth: { default: 1, [MOBILE]: 0 },
    borderBottomWidth: { default: 0, [MOBILE]: 1 },
    borderRightStyle: "solid",
    borderBottomStyle: "solid",
    borderColor: color.border,
  },
});
