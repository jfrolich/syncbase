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
    default: "inset 0 1px 0 rgba(255, 255, 255, 0.9), 0 0 0 1px rgba(20, 18, 15, 0.07), 0 2px 6px -1px rgba(20, 18, 15, 0.05)",
    [DARK]: "inset 0 1px 0 rgba(255, 255, 255, 0.06), 0 0 0 1px rgba(255, 255, 255, 0.065), 0 2px 8px rgba(0, 0, 0, 0.45)",
  },
  card: {
    default: "inset 0 1px 0 rgba(255, 255, 255, 0.92), 0 1px 2px rgba(20, 18, 15, 0.055), 0 4px 10px -4px rgba(20, 18, 15, 0.06)",
    [DARK]: "inset 0 1px 0 rgba(255, 255, 255, 0.065), 0 1px 2px rgba(0, 0, 0, 0.45), 0 4px 12px -4px rgba(0, 0, 0, 0.4)",
  },
  popover: {
    default:
      "inset 0 1px 0 rgba(255, 255, 255, 0.9), 0 0 0 1px rgba(20, 18, 15, 0.09), 0 4px 12px rgba(20, 18, 15, 0.09), 0 16px 32px -8px rgba(20, 18, 15, 0.14)",
    [DARK]:
      "inset 0 1px 0 rgba(255, 255, 255, 0.08), 0 0 0 1px rgba(255, 255, 255, 0.09), 0 4px 12px rgba(0, 0, 0, 0.4), 0 24px 48px -12px rgba(0, 0, 0, 0.65)",
  },
  dialog: {
    default: "inset 0 1px 0 rgba(255, 255, 255, 0.95), 0 0 0 1px rgba(20, 18, 15, 0.1), 0 24px 64px -12px rgba(20, 18, 15, 0.28)",
    [DARK]: "inset 0 1px 0 rgba(255, 255, 255, 0.09), 0 0 0 1px rgba(255, 255, 255, 0.1), 0 24px 80px -12px rgba(0, 0, 0, 0.85)",
  },
  button: {
    default:
      "inset 0 1px 0 rgba(255, 255, 255, 0.95), inset 0 -1px 0 rgba(20, 18, 15, 0.07), 0 0 0 1px rgba(20, 18, 15, 0.13), 0 1px 2px rgba(20, 18, 15, 0.08), 0 2px 3px -1px rgba(20, 18, 15, 0.04)",
    [DARK]:
      "inset 0 1px 0 rgba(255, 255, 255, 0.1), inset 0 -1px 0 rgba(0, 0, 0, 0.45), 0 0 0 1px rgba(255, 255, 255, 0.1), 0 1px 2px rgba(0, 0, 0, 0.5)",
  },
  buttonActive: {
    default: "inset 0 1.5px 2.5px rgba(20, 18, 15, 0.14), 0 0 0 1px rgba(20, 18, 15, 0.16)",
    [DARK]: "inset 0 1.5px 3px rgba(0, 0, 0, 0.55), 0 0 0 1px rgba(255, 255, 255, 0.11)",
  },
  buttonPrimary: {
    default:
      "inset 0 1px 0.5px rgba(255, 255, 255, 0.36), inset 0 -1.5px 0 rgba(0, 0, 0, 0.24), 0 0 0 1px rgba(0, 0, 0, 0.16), 0 1px 2px rgba(0, 0, 0, 0.18), 0 2px 5px -1px rgba(0, 0, 0, 0.15)",
    [DARK]:
      "inset 0 1px 0.5px rgba(255, 255, 255, 0.3), inset 0 -1.5px 0 rgba(0, 0, 0, 0.4), 0 0 0 1px rgba(0, 0, 0, 0.4), 0 1px 3px rgba(0, 0, 0, 0.55)",
  },
  buttonPrimaryActive: {
    default: "inset 0 1.5px 3px rgba(0, 0, 0, 0.32), 0 0 0 1px rgba(0, 0, 0, 0.22)",
    [DARK]: "inset 0 1.5px 3px rgba(0, 0, 0, 0.52), 0 0 0 1px rgba(0, 0, 0, 0.42)",
  },
  inset: {
    default: "inset 0 1.5px 2.5px rgba(20, 18, 15, 0.065), 0 0 0 1px rgba(20, 18, 15, 0.13), 0 1px 0 rgba(255, 255, 255, 0.85)",
    [DARK]: "inset 0 1.5px 3px rgba(0, 0, 0, 0.42), 0 0 0 1px rgba(255, 255, 255, 0.09), 0 1px 0 rgba(255, 255, 255, 0.03)",
  },
  focus: {
    default: "0 0 0 2px rgba(94, 106, 210, 0.35)",
    [DARK]: "0 0 0 2px rgba(130, 143, 255, 0.4)",
  },
});

export const surface = stylex.defineVars({
  btnPrimary: "linear-gradient(180deg, rgba(255, 255, 255, 0.18) 0%, rgba(0, 0, 0, 0.06) 100%)",
  btnPrimaryHover: "linear-gradient(180deg, rgba(255, 255, 255, 0.24) 0%, rgba(0, 0, 0, 0.03) 100%)",
  btnPrimaryActive: "linear-gradient(180deg, rgba(0, 0, 0, 0.12) 0%, rgba(255, 255, 255, 0.04) 100%)",
  btnSecondary: {
    default: "linear-gradient(180deg, #ffffff 0%, #f3f2ee 100%)",
    [DARK]: "linear-gradient(180deg, #272523 0%, #1c1b19 100%)",
  },
  btnSecondaryHover: {
    default: "linear-gradient(180deg, #ffffff 0%, #eae8e3 100%)",
    [DARK]: "linear-gradient(180deg, #2e2c29 0%, #22201e 100%)",
  },
  btnSecondaryActive: {
    default: "linear-gradient(180deg, #e9e7e2 0%, #f3f2ee 100%)",
    [DARK]: "linear-gradient(180deg, #181715 0%, #201f1d 100%)",
  },
  btnDanger: {
    default: "linear-gradient(180deg, #fffafa 0%, #fceaea 100%)",
    [DARK]: "linear-gradient(180deg, rgba(235, 87, 87, 0.16) 0%, rgba(235, 87, 87, 0.08) 100%)",
  },
  btnDangerHover: {
    default: "linear-gradient(180deg, #fff4f4 0%, #f9dada 100%)",
    [DARK]: "linear-gradient(180deg, rgba(235, 87, 87, 0.24) 0%, rgba(235, 87, 87, 0.14) 100%)",
  },
  thumb: "linear-gradient(180deg, #ffffff 0%, #efeee9 100%)",
  kbd: {
    default: "linear-gradient(180deg, #ffffff 0%, #eceae4 100%)",
    [DARK]: "linear-gradient(180deg, #2c2a28 0%, #1f1e1c 100%)",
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
