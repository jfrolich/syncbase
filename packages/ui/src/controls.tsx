import { Avatar as BaseAvatar } from "@base-ui/react/avatar";
import { Collapsible as BaseCollapsible } from "@base-ui/react/collapsible";
import { Input as BaseInput } from "@base-ui/react/input";
import { Tabs as BaseTabs } from "@base-ui/react/tabs";
import { Toggle } from "@base-ui/react/toggle";
import { ToggleGroup } from "@base-ui/react/toggle-group";
import * as stylex from "@stylexjs/stylex";
import type { ComponentProps, ReactNode } from "react";
import { type SxStyle, stateClass } from "./sx.ts";
import { color, font, motion, radius, shadow, surface, text } from "./tokens.stylex.ts";

/* ─────────────────────────────── Kbd ─────────────────────────────── */

export function Kbd({ children, xstyle }: { children: ReactNode; xstyle?: SxStyle }) {
  return <kbd {...stylex.props(styles.kbd, xstyle)}>{children}</kbd>;
}

/* ────────────────────────────── Inputs ───────────────────────────── */

export function TextInput({
  appearance = "field",
  icon,
  xstyle,
  ...rest
}: Omit<ComponentProps<typeof BaseInput>, "className" | "style"> & {
  /** `field` is bordered; `bare` is borderless (titles, inline edits). */
  appearance?: "field" | "bare" | "title";
  icon?: ReactNode;
  xstyle?: SxStyle;
}) {
  const input = (
    <BaseInput
      {...rest}
      {...stylex.props(
        styles.input,
        appearance === "field" && styles.inputField,
        appearance === "title" && styles.inputTitle,
        icon != null && styles.inputWithIcon,
        icon == null && xstyle,
      )}
    />
  );
  if (icon == null) return input;
  return (
    <span {...stylex.props(styles.inputWrap, xstyle)}>
      <span {...stylex.props(styles.inputIcon)}>{icon}</span>
      {input}
    </span>
  );
}

export function TextArea({
  appearance = "bare",
  xstyle,
  ...rest
}: Omit<ComponentProps<"textarea">, "className" | "style"> & {
  appearance?: "field" | "bare";
  xstyle?: SxStyle;
}) {
  return (
    <textarea
      {...rest}
      {...stylex.props(styles.input, styles.textarea, appearance === "field" && styles.textareaField, xstyle)}
    />
  );
}

/* ─────────────────────────────── Tabs ────────────────────────────── */

export function Tabs<V extends string>({
  value,
  onValueChange,
  tabs,
  xstyle,
}: {
  value: V;
  onValueChange: (value: V) => void;
  tabs: ReadonlyArray<{ value: V; label: ReactNode }>;
  xstyle?: SxStyle;
}) {
  return (
    <BaseTabs.Root value={value} onValueChange={(v) => onValueChange(v as V)}>
      <BaseTabs.List {...stylex.props(styles.tabList, xstyle)}>
        {tabs.map((t) => (
          <BaseTabs.Tab
            key={t.value}
            value={t.value}
            className={stateClass((s) => [styles.tab, s.active && styles.tabActive])}
          >
            {t.label}
          </BaseTabs.Tab>
        ))}
        <BaseTabs.Indicator {...stylex.props(styles.tabIndicator)} />
      </BaseTabs.List>
    </BaseTabs.Root>
  );
}

/* ──────────────────────── Segmented control ──────────────────────── */

export function SegmentedControl<V extends string>({
  value,
  onValueChange,
  options,
  label,
}: {
  value: V;
  onValueChange: (value: V) => void;
  options: ReadonlyArray<{ value: V; label?: ReactNode; icon?: ReactNode; title?: string }>;
  label?: string;
}) {
  return (
    <ToggleGroup
      aria-label={label}
      value={[value]}
      onValueChange={(next) => {
        const v = next[0];
        if (v) onValueChange(v as V);
      }}
      {...stylex.props(styles.segmented)}
    >
      {options.map((o) => (
        <Toggle
          key={o.value}
          value={o.value}
          aria-label={o.title}
          title={o.title}
          className={stateClass((s) => [styles.segment, s.pressed && styles.segmentPressed])}
        >
          {o.icon}
          {o.label}
        </Toggle>
      ))}
    </ToggleGroup>
  );
}

/* ────────────────────────────── Avatar ───────────────────────────── */

export function Avatar({
  name,
  tint,
  size = 20,
  xstyle,
}: {
  name: string;
  /** Background color for the initials. */
  tint?: string;
  size?: number;
  xstyle?: SxStyle;
}) {
  const initials = name
    .split(/[\s._-]+/)
    .filter(Boolean)
    .slice(0, 2)
    .map((p) => p[0]?.toUpperCase())
    .join("");
  return (
    <BaseAvatar.Root title={name} {...stylex.props(styles.avatar, avatarDyn(size, tint ?? "#5e6ad2"), xstyle)}>
      <BaseAvatar.Fallback>{initials || "?"}</BaseAvatar.Fallback>
    </BaseAvatar.Root>
  );
}

function avatarDyn(size: number, tint: string) {
  return dynamic.avatar(`${size}px`, `${Math.max(9, Math.round(size * 0.42))}px`, tint);
}

/* ─────────────────────────── Chips & dots ────────────────────────── */

export function Chip({
  children,
  dot,
  tone = "neutral",
  mono = false,
  xstyle,
}: {
  children: ReactNode;
  /** Optional color dot (any CSS color). */
  dot?: string;
  tone?: "neutral" | "accent" | "success" | "warning" | "danger";
  mono?: boolean;
  xstyle?: SxStyle;
}) {
  return (
    <span {...stylex.props(styles.chip, tones[tone], mono && styles.mono, xstyle)}>
      {dot && <span {...stylex.props(styles.dot, dynamic.bg(dot))} />}
      {children}
    </span>
  );
}

export function Dot({ tint, size = 8, xstyle }: { tint: string; size?: number; xstyle?: SxStyle }) {
  return <span {...stylex.props(styles.dot, dynamic.bg(tint), dynamic.square(`${size}px`), xstyle)} />;
}

/* ─────────────────────────── Misc. atoms ─────────────────────────── */

export function Spinner({ size = 14 }: { size?: number }) {
  return <span {...stylex.props(styles.spinner, dynamic.square(`${size}px`))} aria-hidden />;
}

export function Separator({ vertical = false }: { vertical?: boolean }) {
  return <span role="separator" {...stylex.props(vertical ? styles.vsep : styles.hsep)} />;
}

export const Collapsible = BaseCollapsible.Root;
export const CollapsibleTrigger = BaseCollapsible.Trigger;
export const CollapsiblePanel = BaseCollapsible.Panel;

/* ────────────────────────────── Styles ───────────────────────────── */

const spin = stylex.keyframes({
  to: { transform: "rotate(360deg)" },
});

const dynamic = stylex.create({
  avatar: (size: string, fontSize: string, tint: string) => ({
    width: size,
    height: size,
    fontSize,
    backgroundColor: tint,
  }),
  bg: (tint: string) => ({ backgroundColor: tint }),
  square: (size: string) => ({ width: size, height: size }),
});

const styles = stylex.create({
  kbd: {
    display: "inline-flex",
    alignItems: "center",
    justifyContent: "center",
    minWidth: 18,
    height: 18,
    paddingInline: 5,
    borderRadius: radius.xs,
    backgroundColor: color.raised,
    backgroundImage: surface.kbd,
    boxShadow: `inset 0 1px 0 rgba(255,255,255,0.85), 0 0 0 1px ${color.borderStrong}, 0 1.5px 0 ${color.borderStrong}`,
    color: color.textSecondary,
    fontFamily: font.sans,
    fontSize: text.xxs,
    fontWeight: 500,
    lineHeight: 1,
  },
  input: {
    appearance: "none",
    width: "100%",
    minWidth: 0,
    paddingBlock: 0,
    paddingInline: 0,
    borderWidth: 0,
    borderStyle: "none",
    backgroundColor: "transparent",
    color: color.text,
    fontFamily: font.sans,
    fontSize: text.md,
    outline: "none",
    "::placeholder": { color: color.textFaint },
  },
  inputField: {
    height: 30,
    paddingInline: 10,
    borderRadius: radius.md,
    backgroundColor: color.raised,
    boxShadow: {
      default: shadow.inset,
      ":focus": `0 0 0 1px ${color.borderFocus}, 0 0 0 3px ${color.accentSoft}, inset 0 1px 2px rgba(20, 18, 15, 0.05)`,
    },
    transitionProperty: "box-shadow, background-color",
    transitionDuration: motion.fast,
  },
  inputTitle: {
    fontSize: text.xxl,
    fontWeight: 600,
    letterSpacing: "-0.012em",
    lineHeight: 1.3,
  },
  inputWithIcon: {
    paddingLeft: 28,
  },
  inputWrap: {
    position: "relative",
    display: "flex",
    alignItems: "center",
    minWidth: 0,
  },
  inputIcon: {
    position: "absolute",
    left: 9,
    display: "inline-flex",
    color: color.textFaint,
    pointerEvents: "none",
  },
  textarea: {
    display: "block",
    resize: "none",
    lineHeight: 1.55,
    paddingBlock: 0,
  },
  textareaField: {
    height: "auto",
    minHeight: 96,
    paddingBlock: 8,
    paddingInline: 10,
    resize: "vertical",
    borderRadius: radius.md,
    backgroundColor: color.raised,
    boxShadow: {
      default: shadow.inset,
      ":focus": `0 0 0 1px ${color.borderFocus}, 0 0 0 3px ${color.accentSoft}, inset 0 1px 2px rgba(20, 18, 15, 0.05)`,
    },
    transitionProperty: "box-shadow, background-color",
    transitionDuration: motion.fast,
  },
  tabList: {
    position: "relative",
    display: "inline-flex",
    alignItems: "center",
    gap: 2,
    padding: 4,
    maxWidth: "100%",
    overflowX: "auto",
    borderRadius: radius.lg,
    backgroundColor: color.sunken,
    boxShadow: shadow.inset,
    zIndex: 0,
  },
  tab: {
    appearance: "none",
    position: "relative",
    zIndex: 1,
    display: "inline-flex",
    alignItems: "center",
    justifyContent: "center",
    height: 26,
    paddingInline: 11,
    borderWidth: 0,
    borderStyle: "none",
    borderRadius: radius.md,
    backgroundColor: "transparent",
    color: { default: color.textMuted, ":hover": color.text },
    fontFamily: font.sans,
    fontSize: text.sm,
    fontWeight: 500,
    lineHeight: 1.2,
    whiteSpace: "nowrap",
    cursor: "pointer",
    outline: "none",
    boxShadow: { default: null, ":focus-visible": shadow.focus },
    transitionProperty: "color",
    transitionDuration: motion.fast,
  },
  tabActive: {
    color: color.text,
  },
  tabIndicator: {
    position: "absolute",
    zIndex: 0,
    left: "var(--active-tab-left)",
    top: "var(--active-tab-top)",
    width: "var(--active-tab-width)",
    height: "var(--active-tab-height)",
    borderRadius: radius.md,
    backgroundColor: color.raised,
    backgroundImage: surface.btnSecondary,
    boxShadow:
      "inset 0 1px 0 rgba(255, 255, 255, 0.9), 0 1px 2px rgba(20, 18, 15, 0.12), 0 0 0 0.5px rgba(20, 18, 15, 0.1)",
    transitionProperty: "left, width",
    transitionDuration: motion.base,
    transitionTimingFunction: motion.ease,
  },
  segmented: {
    display: "inline-flex",
    alignItems: "center",
    gap: 2,
    padding: 2.5,
    borderRadius: radius.md,
    backgroundColor: color.sunken,
    boxShadow: shadow.inset,
  },
  segment: {
    appearance: "none",
    display: "inline-flex",
    alignItems: "center",
    gap: 6,
    height: 22,
    paddingInline: 8,
    borderWidth: 0,
    borderStyle: "none",
    borderRadius: radius.sm,
    backgroundColor: "transparent",
    color: { default: color.textMuted, ":hover": color.text },
    fontFamily: font.sans,
    fontSize: text.sm,
    fontWeight: 500,
    cursor: "pointer",
    outline: "none",
    boxShadow: { default: null, ":focus-visible": shadow.focus },
    transitionProperty: "background-color, color, box-shadow",
    transitionDuration: motion.fast,
  },
  segmentPressed: {
    backgroundColor: color.raised,
    backgroundImage: surface.btnSecondary,
    color: color.text,
    boxShadow: shadow.button,
  },
  avatar: {
    display: "inline-flex",
    alignItems: "center",
    justifyContent: "center",
    flexShrink: 0,
    borderRadius: radius.full,
    color: "#fff",
    fontFamily: font.sans,
    fontWeight: 600,
    letterSpacing: "0.01em",
    userSelect: "none",
    overflow: "hidden",
  },
  chip: {
    display: "inline-flex",
    alignItems: "center",
    gap: 6,
    height: 20,
    paddingInline: 7,
    borderRadius: radius.full,
    boxShadow: `inset 0 0 0 1px ${color.border}`,
    fontSize: text.xs,
    fontWeight: 500,
    whiteSpace: "nowrap",
    lineHeight: 1,
  },
  mono: {
    fontFamily: font.mono,
    fontSize: text.xxs,
    letterSpacing: 0,
  },
  dot: {
    display: "inline-block",
    width: 7,
    height: 7,
    borderRadius: radius.full,
    flexShrink: 0,
  },
  spinner: {
    display: "inline-block",
    borderRadius: radius.full,
    borderWidth: 1.5,
    borderStyle: "solid",
    borderColor: color.borderStrong,
    borderTopColor: color.textSecondary,
    animationName: spin,
    animationDuration: "0.7s",
    animationTimingFunction: "linear",
    animationIterationCount: "infinite",
  },
  hsep: {
    display: "block",
    height: 1,
    width: "100%",
    backgroundColor: color.border,
  },
  vsep: {
    display: "block",
    width: 1,
    height: 16,
    backgroundColor: color.border,
  },
});

const tones = stylex.create({
  neutral: { color: color.textMuted },
  accent: { color: color.accentFg, backgroundColor: color.accentSoft, boxShadow: "none" },
  success: { color: color.success, backgroundColor: color.successSoft, boxShadow: "none" },
  warning: { color: color.warning, backgroundColor: color.warningSoft, boxShadow: "none" },
  danger: { color: color.danger, backgroundColor: color.dangerSoft, boxShadow: "none" },
});
