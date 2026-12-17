import * as stylex from "@stylexjs/stylex";
import { color, shadow } from "./tokens.stylex.ts";

const DARK = "@media (prefers-color-scheme: dark)";

/** Apply both themes to body so portalled menus, sheets and toasts inherit them too. */
export const cloudTheme = stylex.createTheme(color, {
  canvas: { default: "#f3f1ed", [DARK]: "#0c0b0a" },
  panel: { default: "#fcfbf9", [DARK]: "#131210" },
  raised: { default: "#ffffff", [DARK]: "#1b1917" },
  overlay: { default: "#ffffff", [DARK]: "#201e1c" },
  sunken: { default: "#f4f2ee", [DARK]: "#0f0e0c" },
  hover: { default: "rgba(28, 24, 18, 0.045)", [DARK]: "rgba(255, 248, 240, 0.05)" },
  active: { default: "rgba(28, 24, 18, 0.075)", [DARK]: "rgba(255, 248, 240, 0.085)" },
  border: { default: "rgba(28, 24, 18, 0.09)", [DARK]: "rgba(255, 248, 240, 0.08)" },
  borderStrong: { default: "rgba(28, 24, 18, 0.15)", [DARK]: "rgba(255, 248, 240, 0.14)" },
  accent: { default: "#f35b1d", [DARK]: "#ff6a2b" },
  accentHover: { default: "#e34f12", [DARK]: "#ff7c44" },
  accentText: "#ffffff",
  accentFg: { default: "#b63d0b", [DARK]: "#ff9060" },
  accentSoft: { default: "rgba(243, 91, 29, 0.11)", [DARK]: "rgba(255, 106, 43, 0.17)" },
  selected: { default: "rgba(243, 91, 29, 0.08)", [DARK]: "rgba(255, 106, 43, 0.12)" },
  borderFocus: { default: "rgba(227, 79, 18, 0.78)", [DARK]: "rgba(255, 124, 68, 0.78)" },
});

export const cloudShadowTheme = stylex.createTheme(shadow, {
  buttonPrimary: {
    default:
      "inset 0 1px 0.5px rgba(255, 255, 255, 0.38), inset 0 -1.5px 0 rgba(128, 34, 0, 0.32), 0 0 0 1px rgba(182, 54, 6, 0.72), 0 1px 2px rgba(182, 54, 6, 0.28), 0 3px 6px -2px rgba(182, 54, 6, 0.22)",
    [DARK]:
      "inset 0 1px 0.5px rgba(255, 255, 255, 0.32), inset 0 -1.5px 0 rgba(110, 28, 0, 0.45), 0 0 0 1px rgba(255, 120, 60, 0.35), 0 2px 6px rgba(0, 0, 0, 0.55)",
  },
  buttonPrimaryActive: {
    default: "inset 0 1.5px 3px rgba(105, 26, 0, 0.38), 0 0 0 1px rgba(168, 48, 5, 0.8)",
    [DARK]: "inset 0 1.5px 3px rgba(90, 22, 0, 0.55), 0 0 0 1px rgba(255, 120, 60, 0.35)",
  },
  focus: {
    default: "0 0 0 2px rgba(243, 91, 29, 0.45)",
    [DARK]: "0 0 0 2px rgba(255, 124, 68, 0.5)",
  },
});
