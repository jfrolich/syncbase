import * as stylex from "@stylexjs/stylex";
import { color, font, radius, shadow, text } from "@syncbase/ui/tokens.stylex";
import { useSyncExternalStore } from "react";

/* ───────────────────────────── Toasts ────────────────────────────── */

type Toast = { id: number; message: string };
let toasts: Toast[] = [];
const toastListeners = new Set<() => void>();

/** A short message at the bottom of the screen (refused writes, copied links). */
export function notify(message: string) {
  const toast = { id: Date.now() + Math.random(), message };
  toasts = [...toasts, toast];
  toastListeners.forEach((l) => l());
  setTimeout(() => {
    toasts = toasts.filter((t) => t !== toast);
    toastListeners.forEach((l) => l());
  }, 4200);
}

export function Toasts() {
  const list = useSyncExternalStore(
    (l) => {
      toastListeners.add(l);
      return () => toastListeners.delete(l);
    },
    () => toasts,
  );
  return (
    <div {...stylex.props(s.toasts)} role="status">
      {list.map((t) => (
        <div key={t.id} {...stylex.props(s.toast)}>
          {t.message}
        </div>
      ))}
    </div>
  );
}

const rise = stylex.keyframes({
  from: { opacity: 0, transform: "translateY(6px)" },
  to: { opacity: 1, transform: "translateY(0)" },
});

const s = stylex.create({
  toasts: {
    position: "fixed",
    left: "50%",
    bottom: 20,
    zIndex: 60,
    display: "flex",
    flexDirection: "column",
    alignItems: "center",
    gap: 8,
    transform: "translateX(-50%)",
    pointerEvents: "none",
  },
  toast: {
    maxWidth: "min(440px, calc(100vw - 32px))",
    paddingBlock: 9,
    paddingInline: 14,
    borderRadius: radius.lg,
    backgroundColor: color.overlay,
    boxShadow: shadow.popover,
    color: color.text,
    fontFamily: font.sans,
    fontSize: text.sm,
    animationName: rise,
    animationDuration: "180ms",
  },
});
