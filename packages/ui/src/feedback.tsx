import { Toast } from "@base-ui/react/toast";
import * as stylex from "@stylexjs/stylex";
import { CircleAlert, CircleCheck, Info, TriangleAlert, X } from "lucide-react";
import { type ComponentProps, type ReactNode, useCallback } from "react";
import { Button } from "./button.tsx";
import { Dot } from "./controls.tsx";
import { type WithXStyle, isTransitioning, stateClass } from "./sx.ts";
import { color, font, motion, radius, shadow, text } from "./tokens.stylex.ts";

export interface BadgeProps extends Omit<ComponentProps<"span">, "className" | "style">, WithXStyle {
  tone?: "neutral" | "accent" | "success" | "warning" | "danger" | "info";
  mono?: boolean;
  size?: "sm" | "md";
  dot?: boolean | string;
  icon?: ReactNode;
}

export function Badge({ tone = "neutral", mono, size = "sm", dot, icon, children, xstyle, ...rest }: BadgeProps) {
  return (
    <span
      {...rest}
      {...stylex.props(styles.badge, tones[tone], mono && styles.mono, size === "md" && styles.md, xstyle)}
    >
      {dot && <Dot tint={typeof dot === "string" ? dot : "currentColor"} size={6} />}
      {icon}
      {children}
    </span>
  );
}

const icons = { neutral: Info, info: Info, success: CircleCheck, warning: TriangleAlert, danger: CircleAlert };

export interface AlertProps
  extends Omit<ComponentProps<"div">, "className" | "style" | "title" | "children">, WithXStyle {
  tone?: "info" | "success" | "warning" | "danger";
  title: ReactNode;
  description?: ReactNode;
  action?: ReactNode;
}

export function Alert({ tone = "info", title, description, action, xstyle, ...rest }: AlertProps) {
  const Icon = icons[tone];
  return (
    <div
      role={tone === "danger" ? "alert" : "status"}
      {...rest}
      {...stylex.props(styles.message, tones[tone], styles.alert, xstyle)}
    >
      <Icon size={16} aria-hidden {...stylex.props(styles.icon)} />
      <div {...stylex.props(styles.copy)}>
        <div {...stylex.props(styles.title)}>{title}</div>
        {description != null && <div {...stylex.props(styles.description)}>{description}</div>}
      </div>
      {action}
    </div>
  );
}

export interface ToastOptions {
  title: ReactNode;
  description?: ReactNode;
  tone?: "neutral" | "success" | "warning" | "danger";
  action?: { label: ReactNode; onClick: () => void };
  timeout?: number;
}

type ToastData = Pick<ToastOptions, "tone">;

/** Returns a stable function that posts a notification and returns its id. */
export function useToast() {
  const { add, close } = Toast.useToastManager<ToastData>();
  return useCallback(
    ({ tone = "neutral", action, ...options }: ToastOptions) => {
      const id = add({
        ...options,
        data: { tone },
        priority: tone === "danger" ? "high" : "low",
        actionProps: action && {
          children: action.label,
          onClick: () => {
            close(id);
            action.onClick();
          },
        },
      });
      return id;
    },
    [add, close],
  );
}

export function ToastProvider({ children, xstyle, ...rest }: ComponentProps<typeof Toast.Provider> & WithXStyle) {
  return (
    <Toast.Provider {...rest}>
      {children}
      <Toast.Portal>
        <Toast.Viewport {...stylex.props(styles.viewport, xstyle)}>
          <Notifications />
        </Toast.Viewport>
      </Toast.Portal>
    </Toast.Provider>
  );
}

function Notifications() {
  const { toasts } = Toast.useToastManager<ToastData>();
  return toasts.map((toast) => {
    const tone = toast.data?.tone ?? "neutral";
    const Icon = icons[tone];
    return (
      <Toast.Root
        key={toast.id}
        toast={toast}
        className={stateClass((s) => [
          styles.message,
          tones[tone],
          styles.toast,
          isTransitioning(s) && styles.hidden,
          s.limited && styles.limited,
          s.swiping && styles.swiping,
        ])}
      >
        <Icon size={16} aria-hidden {...stylex.props(styles.icon)} />
        <Toast.Content {...stylex.props(styles.copy)}>
          <Toast.Title {...stylex.props(styles.title)} />
          <Toast.Description {...stylex.props(styles.description)} />
        </Toast.Content>
        {toast.actionProps && <Toast.Action render={<Button size="sm" />} />}
        <Toast.Close aria-label="Dismiss" render={<Button size="sm" variant="ghost" iconOnly />}>
          <X size={14} />
        </Toast.Close>
      </Toast.Root>
    );
  });
}

const tones = stylex.create({
  neutral: { color: color.textSecondary, backgroundColor: color.hover },
  accent: { color: color.accentFg, backgroundColor: color.accentSoft },
  success: { color: `color-mix(in srgb, ${color.success} 64%, ${color.text})`, backgroundColor: color.successSoft },
  warning: { color: `color-mix(in srgb, ${color.warning} 60%, ${color.text})`, backgroundColor: color.warningSoft },
  danger: { color: `color-mix(in srgb, ${color.danger} 72%, ${color.text})`, backgroundColor: color.dangerSoft },
  info: {
    color: `color-mix(in srgb, ${color.info} 70%, ${color.text})`,
    backgroundColor: `color-mix(in srgb, ${color.info} 10%, transparent)`,
  },
});

const styles = stylex.create({
  badge: {
    display: "inline-flex",
    alignItems: "center",
    width: "fit-content",
    gap: 5,
    paddingInline: 6,
    height: 18,
    fontFamily: font.sans,
    fontSize: text.xxs,
    fontWeight: 500,
    fontVariantNumeric: "tabular-nums",
    lineHeight: 1,
    whiteSpace: "nowrap",
    borderRadius: radius.xs,
    boxShadow: `inset 0 1px 0 rgba(255, 255, 255, 0.45), inset 0 0 0 1px ${color.border}`,
  },
  md: { height: 22, paddingInline: 8, fontSize: text.xs },
  mono: { fontFamily: font.mono },
  message: {
    display: "flex",
    alignItems: "center",
    gap: 9,
    padding: 12,
    borderRadius: radius.lg,
    fontFamily: font.sans,
    fontSize: text.sm,
    lineHeight: 1.45,
  },
  alert: { flexWrap: "wrap", boxShadow: "inset 0 0 0 1px color-mix(in srgb, currentColor 18%, transparent)" },
  icon: { flexShrink: 0 },
  copy: { minWidth: 0, flexGrow: 1, flexBasis: 140, overflowWrap: "anywhere" },
  title: { color: color.text, margin: 0, fontSize: text.md, fontWeight: 550 },
  description: { color: color.textSecondary, margin: 0, marginTop: 3 },
  viewport: {
    position: "fixed",
    zIndex: 60,
    bottom: 16,
    right: 16,
    display: "flex",
    flexDirection: "column-reverse",
    gap: 8,
    width: "min(380px, calc(100vw - 32px))",
    outline: "none",
  },
  toast: {
    backgroundColor: color.overlay,
    boxShadow: shadow.popover,
    transform: "translate(var(--toast-swipe-movement-x, 0px), var(--toast-swipe-movement-y, 0px))",
    transitionProperty: "transform, opacity",
    transitionDuration: { default: motion.base, "@media (prefers-reduced-motion: reduce)": "0ms" },
    transitionTimingFunction: motion.ease,
    outlineColor: color.borderFocus,
  },
  hidden: { opacity: 0, transform: "translateY(8px)" },
  limited: { display: "none" },
  swiping: { transitionDuration: "0ms" },
});
