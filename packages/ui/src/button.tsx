import { Button as BaseButton } from "@base-ui/react/button";
import * as stylex from "@stylexjs/stylex";
import type { ComponentProps, ReactNode } from "react";
import { color, font, motion, radius, shadow, surface, text } from "./tokens.stylex.ts";
import type { WithXStyle } from "./sx.ts";

export type ButtonVariant = "primary" | "secondary" | "ghost" | "danger";
export type ButtonSize = "sm" | "md" | "lg";

export interface ButtonProps
  extends Omit<ComponentProps<typeof BaseButton>, "className" | "style">,
    WithXStyle {
  variant?: ButtonVariant;
  size?: ButtonSize;
  /** Leading icon. */
  icon?: ReactNode;
  /** Square, icon-only button; pass an `aria-label`. */
  iconOnly?: boolean;
  /** Trailing keyboard hint. */
  shortcut?: string;
}

export function Button({
  variant = "secondary",
  size = "md",
  icon,
  iconOnly = false,
  shortcut,
  xstyle,
  children,
  ...rest
}: ButtonProps) {
  return (
    <BaseButton
      {...rest}
      {...stylex.props(
        styles.base,
        sizes[size],
        iconOnly && iconSizes[size],
        variants[variant],
        xstyle,
      )}
    >
      {icon && <span {...stylex.props(styles.icon)}>{icon}</span>}
      {children}
      {shortcut && <span {...stylex.props(styles.shortcut, variant === "primary" && styles.shortcutPrimary)}>{shortcut}</span>}
    </BaseButton>
  );
}

const styles = stylex.create({
  base: {
    appearance: "none",
    display: "inline-flex",
    alignItems: "center",
    justifyContent: "center",
    gap: 6,
    flexShrink: 0,
    borderWidth: 0,
    borderStyle: "none",
    borderRadius: radius.md,
    fontFamily: font.sans,
    fontWeight: 500,
    lineHeight: 1.2,
    whiteSpace: "nowrap",
    cursor: { default: "pointer", ":disabled": "default" },
    userSelect: "none",
    outline: "none",
    opacity: { default: 1, ":disabled": 0.55 },
    transform: { default: "translateY(0)", ":active:not(:disabled)": "translateY(0.5px)" },
    transitionProperty: "background-color, background-image, color, box-shadow, transform, opacity",
    transitionDuration: motion.fast,
    transitionTimingFunction: motion.ease,
    boxShadow: { default: null, ":focus-visible": shadow.focus },
  },
  icon: {
    display: "inline-flex",
    alignItems: "center",
    justifyContent: "center",
    flexShrink: 0,
  },
  shortcut: {
    marginLeft: 4,
    fontSize: text.xxs,
    fontWeight: 500,
    color: color.textFaint,
    letterSpacing: "0.02em",
  },
  shortcutPrimary: {
    color: "rgba(255,255,255,0.65)",
  },
});

const sizes = stylex.create({
  sm: { height: 24, paddingInline: 8, fontSize: text.sm },
  md: { height: 28, paddingInline: 10, fontSize: text.md },
  lg: { height: 32, paddingInline: 14, fontSize: text.md },
});

const iconSizes = stylex.create({
  sm: { width: 24, paddingInline: 0 },
  md: { width: 28, paddingInline: 0 },
  lg: { width: 32, paddingInline: 0 },
});

const variants = stylex.create({
  primary: {
    backgroundColor: { default: color.accent, ":hover:not(:disabled)": color.accentHover },
    backgroundImage: {
      default: surface.btnPrimary,
      ":hover:not(:disabled)": surface.btnPrimaryHover,
      ":active:not(:disabled)": surface.btnPrimaryActive,
    },
    color: color.accentText,
    textShadow: "0 1px 1px rgba(0, 0, 0, 0.22)",
    boxShadow: {
      default: shadow.buttonPrimary,
      ":active:not(:disabled)": shadow.buttonPrimaryActive,
      ":focus-visible": shadow.focus,
    },
  },
  secondary: {
    backgroundColor: color.raised,
    backgroundImage: {
      default: surface.btnSecondary,
      ":hover:not(:disabled)": surface.btnSecondaryHover,
      ":active:not(:disabled)": surface.btnSecondaryActive,
    },
    color: { default: color.textSecondary, ":hover:not(:disabled)": color.text },
    boxShadow: {
      default: shadow.button,
      ":active:not(:disabled)": shadow.buttonActive,
      ":focus-visible": shadow.focus,
    },
  },
  ghost: {
    backgroundColor: {
      default: "transparent",
      ":hover:not(:disabled)": color.hover,
      ":active:not(:disabled)": color.active,
    },
    color: { default: color.textMuted, ":hover:not(:disabled)": color.text },
    boxShadow: {
      default: null,
      ":hover:not(:disabled)": `inset 0 0 0 1px ${color.border}`,
      ":active:not(:disabled)": shadow.buttonActive,
      ":focus-visible": shadow.focus,
    },
  },
  danger: {
    backgroundColor: color.raised,
    backgroundImage: {
      default: surface.btnDanger,
      ":hover:not(:disabled)": surface.btnDangerHover,
      ":active:not(:disabled)": surface.btnDangerHover,
    },
    color: color.danger,
    boxShadow: {
      default: shadow.button,
      ":active:not(:disabled)": shadow.buttonActive,
      ":focus-visible": shadow.focus,
    },
  },
});
