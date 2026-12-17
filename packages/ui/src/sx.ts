import * as stylex from "@stylexjs/stylex";

/** Anything `stylex.props()` accepts. */
export type SxStyle = stylex.StyleXStyles;

/** Optional StyleX overrides a caller can pass to a component. */
export interface WithXStyle {
  xstyle?: SxStyle;
}

export function cssLength(value: number | string): string {
  return typeof value === "number" ? `${value}px` : value;
}

/**
 * Turn a state-dependent StyleX selection into a Base UI `className`
 * callback, so StyleX can style `highlighted`, `selected`, `open`,
 * `transitionStatus`, … without attribute selectors.
 */
export function stateClass<S>(pick: (state: S) => SxStyle): (state: S) => string {
  return (state) => stylex.props(pick(state)).className ?? "";
}

/** Whether a Base UI popup is entering or leaving (for enter/exit transitions). */
export function isTransitioning(state: { transitionStatus?: string | undefined }): boolean {
  return state.transitionStatus === "starting" || state.transitionStatus === "ending";
}
