import { Dialog as BaseDialog } from "@base-ui/react/dialog";
import * as stylex from "@stylexjs/stylex";
import { X } from "lucide-react";
import type { ComponentProps } from "react";
import { Button } from "./button.tsx";
import { DialogTitle } from "./overlay.tsx";
import { type WithXStyle, cssLength, isTransitioning, stateClass } from "./sx.ts";
import { color, font, motion, radius, shadow, text } from "./tokens.stylex.ts";

export const Drawer = BaseDialog.Root;
export const DrawerTrigger = BaseDialog.Trigger;
export const DrawerClose = BaseDialog.Close;

export interface DrawerContentProps
  extends Omit<ComponentProps<typeof BaseDialog.Popup>, "className" | "style">, WithXStyle {
  side?: "right" | "bottom";
  width?: number | string;
}

export function DrawerContent({ side = "right", width, xstyle, ...rest }: DrawerContentProps) {
  const bottom = side === "bottom";
  return (
    <BaseDialog.Portal {...stylex.props(dynamic.width(cssLength(width ?? (bottom ? "100%" : 480))))}>
      <BaseDialog.Backdrop className={stateClass((s) => [styles.backdrop, isTransitioning(s) && styles.fade])} />
      <BaseDialog.Popup
        {...rest}
        className={stateClass((s) => [
          styles.sheet,
          bottom ? styles.bottom : styles.right,
          isTransitioning(s) && (bottom ? styles.slideDown : styles.slideRight),
          xstyle,
        ])}
      />
    </BaseDialog.Portal>
  );
}

type SectionProps = Omit<ComponentProps<"div">, "className" | "style"> & WithXStyle;

/** Children name the dialog; the close button stays visible while the body scrolls. */
export function DrawerHeader({ children, xstyle, ...rest }: SectionProps) {
  return (
    <div {...rest} {...stylex.props(styles.bar, styles.header, xstyle)}>
      <DialogTitle xstyle={styles.title}>{children}</DialogTitle>
      <DrawerClose aria-label="Close drawer" render={<Button variant="ghost" iconOnly />}>
        <X size={16} />
      </DrawerClose>
    </div>
  );
}

export function DrawerBody({ xstyle, ...rest }: SectionProps) {
  return <div {...rest} {...stylex.props(styles.body, xstyle)} />;
}

export function DrawerFooter({ xstyle, ...rest }: SectionProps) {
  return <div {...rest} {...stylex.props(styles.bar, styles.footer, xstyle)} />;
}

const REDUCED = "@media (prefers-reduced-motion: reduce)";
const dynamic = stylex.create({ width: (value: string) => ({ "--drawer-width": value }) });

const styles = stylex.create({
  backdrop: {
    position: "fixed",
    inset: 0,
    zIndex: 40,
    backgroundColor: color.scrim,
    transitionProperty: "opacity",
    transitionDuration: { default: motion.base, [REDUCED]: "0ms" },
  },
  fade: { opacity: 0 },
  sheet: {
    position: "fixed",
    bottom: 0,
    right: 0,
    zIndex: 41,
    width: "var(--drawer-width)",
    maxWidth: "100%",
    display: "flex",
    flexDirection: "column",
    backgroundColor: color.overlay,
    boxShadow: shadow.dialog,
    color: color.text,
    fontFamily: font.sans,
    fontSize: text.md,
    outline: "none",
    transitionProperty: "transform",
    transitionDuration: { default: "200ms", [REDUCED]: "0ms" },
    transitionTimingFunction: motion.ease,
  },
  right: { top: 0 },
  bottom: {
    left: 0,
    marginInline: "auto",
    maxHeight: "90dvh",
    borderTopLeftRadius: radius.xl,
    borderTopRightRadius: radius.xl,
  },
  slideRight: { transform: "translateX(100%)" },
  slideDown: { transform: "translateY(100%)" },
  bar: { display: "flex", alignItems: "center", flexShrink: 0, gap: 8, padding: "12px 16px" },
  header: { justifyContent: "space-between", boxShadow: `inset 0 -1px ${color.border}` },
  title: { fontSize: text.lg, fontWeight: 550, overflowWrap: "anywhere" },
  body: { padding: 16, flexGrow: 1, minHeight: 0, overflow: "auto", overscrollBehavior: "contain" },
  footer: { justifyContent: "flex-end", flexWrap: "wrap", boxShadow: `inset 0 1px ${color.border}` },
});
