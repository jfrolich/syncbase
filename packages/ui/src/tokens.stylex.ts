import * as stylex from "@stylexjs/stylex";

/**
 * Syncbase example design tokens.
 *
 * A quiet, Linear-inspired palette: near-black canvas with an inset panel in
 * dark mode, paper-white in light mode. Colors follow `prefers-color-scheme`.
 */

const DARK = "@media (prefers-color-scheme: dark)";

export const color = stylex.defineVars({
  /** App frame behind the sidebar and the inset content panel. */
  canvas: { default: "#f4f4f5", [DARK]: "#08090a" },
  /** Inset content panel. */
  panel: { default: "#ffffff", [DARK]: "#0f1011" },
  /** Cards, inputs, and raised surfaces inside the panel. */
  raised: { default: "#ffffff", [DARK]: "#141516" },
  /** Popovers, menus, dialogs. */
  overlay: { default: "#ffffff", [DARK]: "#18191b" },
  /** Subtle fill for sunken areas (code, tool output, headers). */
  sunken: { default: "#f7f7f8", [DARK]: "#0b0c0d" },

  hover: { default: "rgba(15, 16, 20, 0.04)", [DARK]: "rgba(255, 255, 255, 0.04)" },
  active: { default: "rgba(15, 16, 20, 0.065)", [DARK]: "rgba(255, 255, 255, 0.07)" },
  selected: { default: "rgba(94, 106, 210, 0.08)", [DARK]: "rgba(130, 143, 255, 0.09)" },

  border: { default: "rgba(15, 16, 20, 0.08)", [DARK]: "rgba(255, 255, 255, 0.065)" },
  borderStrong: { default: "rgba(15, 16, 20, 0.13)", [DARK]: "rgba(255, 255, 255, 0.11)" },
  borderFocus: { default: "rgba(94, 106, 210, 0.55)", [DARK]: "rgba(130, 143, 255, 0.6)" },

  text: { default: "#1b1c1f", [DARK]: "#eeeff1" },
  textSecondary: { default: "#3c3f45", [DARK]: "#c9ccd1" },
  textMuted: { default: "#6b6f76", [DARK]: "#8a8f98" },
  textFaint: { default: "#9a9ea6", [DARK]: "#5d6168" },

  accent: { default: "#5e6ad2", [DARK]: "#5e6ad2" },
  accentHover: { default: "#4f5bc4", [DARK]: "#6d79e0" },
  accentText: { default: "#ffffff", [DARK]: "#ffffff" },
  accentFg: { default: "#4f5bc4", [DARK]: "#949dff" },
  accentSoft: { default: "rgba(94, 106, 210, 0.1)", [DARK]: "rgba(113, 124, 230, 0.16)" },

  success: { default: "#2f9e66", [DARK]: "#4cb782" },
  successSoft: { default: "rgba(47, 158, 102, 0.1)", [DARK]: "rgba(76, 183, 130, 0.14)" },
  warning: { default: "#d9822b", [DARK]: "#f2a65a" },
  warningSoft: { default: "rgba(217, 130, 43, 0.1)", [DARK]: "rgba(242, 166, 90, 0.13)" },
  danger: { default: "#d93f3f", [DARK]: "#eb5757" },
  dangerSoft: { default: "rgba(217, 63, 63, 0.08)", [DARK]: "rgba(235, 87, 87, 0.13)" },
  info: { default: "#2f80ed", [DARK]: "#4ea7fc" },

  /** Workflow states, shared across the issue trackers. */
  stateBacklog: { default: "#a0a4ab", [DARK]: "#6e737b" },
  stateTodo: { default: "#8a8f98", [DARK]: "#b4b8bf" },
  stateProgress: { default: "#e0a800", [DARK]: "#f2c94c" },
  stateReview: { default: "#2f9e66", [DARK]: "#4cb782" },
  stateDone: { default: "#5e6ad2", [DARK]: "#717ce6" },
  stateCanceled: { default: "#a0a4ab", [DARK]: "#6e737b" },

  scrim: { default: "rgba(15, 16, 20, 0.2)", [DARK]: "rgba(0, 0, 0, 0.55)" },
});

export const shadow = stylex.defineVars({
  panel: {
    default: "0 0 0 1px rgba(15, 16, 20, 0.06), 0 1px 2px rgba(15, 16, 20, 0.04)",
    [DARK]: "0 0 0 1px rgba(255, 255, 255, 0.055)",
  },
  popover: {
    default:
      "0 0 0 1px rgba(15, 16, 20, 0.08), 0 4px 12px rgba(15, 16, 20, 0.08), 0 16px 32px -8px rgba(15, 16, 20, 0.12)",
    [DARK]:
      "0 0 0 1px rgba(255, 255, 255, 0.08), 0 4px 12px rgba(0, 0, 0, 0.35), 0 24px 48px -12px rgba(0, 0, 0, 0.6)",
  },
  dialog: {
    default: "0 0 0 1px rgba(15, 16, 20, 0.08), 0 24px 64px -12px rgba(15, 16, 20, 0.25)",
    [DARK]: "0 0 0 1px rgba(255, 255, 255, 0.08), 0 24px 80px -12px rgba(0, 0, 0, 0.8)",
  },
  button: {
    default: "0 0 0 1px rgba(15, 16, 20, 0.1), 0 1px 1px rgba(15, 16, 20, 0.04)",
    [DARK]: "0 0 0 1px rgba(255, 255, 255, 0.09), 0 1px 1px rgba(0, 0, 0, 0.3)",
  },
  focus: {
    default: "0 0 0 2px rgba(94, 106, 210, 0.35)",
    [DARK]: "0 0 0 2px rgba(130, 143, 255, 0.4)",
  },
});

export const font = stylex.defineVars({
  sans: '"Inter Variable", Inter, -apple-system, BlinkMacSystemFont, "Segoe UI", system-ui, sans-serif',
  mono: 'ui-monospace, "SF Mono", SFMono-Regular, "JetBrains Mono", Menlo, Consolas, monospace',
});

export const text = stylex.defineVars({
  xxs: "10.5px",
  xs: "11.5px",
  sm: "12.5px",
  md: "13px",
  lg: "14px",
  xl: "16px",
  xxl: "20px",
});

export const radius = stylex.defineVars({
  xs: "4px",
  sm: "5px",
  md: "6px",
  lg: "8px",
  xl: "12px",
  full: "999px",
});

export const motion = stylex.defineVars({
  fast: "90ms",
  base: "140ms",
  ease: "cubic-bezier(0.2, 0, 0, 1)",
});
