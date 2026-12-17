import { Dialog as BaseDialog } from "@base-ui/react/dialog";
import { ScrollArea as BaseScrollArea } from "@base-ui/react/scroll-area";
import * as stylex from "@stylexjs/stylex";
import { PanelLeft } from "lucide-react";
import { type ReactNode, type Ref, type UIEvent, createContext, useContext, useMemo, useState } from "react";
import { Button } from "./button.tsx";
import { TooltipProvider } from "./overlay.tsx";
import { type SxStyle, isTransitioning, stateClass } from "./sx.ts";
import { color, font, motion, radius, shadow, surface, text } from "./tokens.stylex.ts";

const MOBILE = "@media (max-width: 760px)";

/* ───────────────────────────── App shell ─────────────────────────── */

interface ShellContextValue {
  openSidebar: () => void;
  closeSidebar: () => void;
}

const ShellContext = createContext<ShellContextValue>({
  openSidebar: () => {},
  closeSidebar: () => {},
});

/**
 * Linear-style frame: the sidebar sits on the canvas and the content lives
 * in an inset, rounded panel. Below 760px the sidebar becomes a sheet.
 */
export function AppShell({
  sidebar,
  children,
  sidebarWidth = 240,
}: {
  sidebar: ReactNode;
  children: ReactNode;
  sidebarWidth?: number;
}) {
  const [sheetOpen, setSheetOpen] = useState(false);
  const ctx = useMemo<ShellContextValue>(
    () => ({ openSidebar: () => setSheetOpen(true), closeSidebar: () => setSheetOpen(false) }),
    [],
  );
  return (
    <ShellContext.Provider value={ctx}>
      <TooltipProvider delay={500} closeDelay={0}>
        <div {...stylex.props(styles.shell, dyn.columns(`${sidebarWidth}px minmax(0, 1fr)`))}>
          <aside {...stylex.props(styles.sidebar)}>{sidebar}</aside>
          <main {...stylex.props(styles.panel)}>{children}</main>
        </div>
        <BaseDialog.Root open={sheetOpen} onOpenChange={setSheetOpen}>
          <BaseDialog.Portal>
            <BaseDialog.Backdrop
              className={stateClass((s) => [styles.sheetBackdrop, isTransitioning(s) && styles.hidden])}
            />
            <BaseDialog.Popup
              aria-label="Navigation"
              className={stateClass((s) => [styles.sheet, isTransitioning(s) && styles.sheetHidden])}
            >
              {sidebar}
            </BaseDialog.Popup>
          </BaseDialog.Portal>
        </BaseDialog.Root>
      </TooltipProvider>
    </ShellContext.Provider>
  );
}

export function useShell(): ShellContextValue {
  return useContext(ShellContext);
}

/** Opens the navigation sheet; only visible on narrow screens. */
export function SidebarToggle() {
  const { openSidebar } = useShell();
  return (
    <Button variant="ghost" size="md" iconOnly aria-label="Open navigation" onClick={openSidebar} xstyle={styles.mobileOnly}>
      <PanelLeft size={16} strokeWidth={1.75} />
    </Button>
  );
}

/* ────────────────────────────── Sidebar ──────────────────────────── */

export function SidebarHeader({ children }: { children: ReactNode }) {
  return <div {...stylex.props(styles.sidebarHeader)}>{children}</div>;
}

export function SidebarBody({ children }: { children: ReactNode }) {
  return (
    <ScrollArea xstyle={styles.sidebarScroll}>
      <div {...stylex.props(styles.sidebarBody)}>{children}</div>
    </ScrollArea>
  );
}

export function SidebarFooter({ children }: { children: ReactNode }) {
  return <div {...stylex.props(styles.sidebarFooter)}>{children}</div>;
}

export function SidebarSection({
  title,
  action,
  children,
}: {
  title?: ReactNode;
  action?: ReactNode;
  children: ReactNode;
}) {
  return (
    <section {...stylex.props(styles.section)}>
      {title && (
        <div {...stylex.props(styles.sectionTitle)}>
          <span>{title}</span>
          {action}
        </div>
      )}
      <div {...stylex.props(styles.sectionItems)}>{children}</div>
    </section>
  );
}

export function NavItem({
  icon,
  label,
  trailing,
  active = false,
  indent = 0,
  onClick,
  onPreload,
}: {
  icon?: ReactNode;
  label: ReactNode;
  trailing?: ReactNode;
  active?: boolean;
  indent?: number;
  onClick?: () => void;
  /** The pointer, a finger or the focus reached the item: load what it opens. */
  onPreload?: () => void;
}) {
  const { closeSidebar } = useShell();
  return (
    <button
      type="button"
      aria-current={active ? "page" : undefined}
      onPointerEnter={onPreload}
      onTouchStart={onPreload}
      onFocus={onPreload}
      onClick={() => {
        onClick?.();
        closeSidebar();
      }}
      {...stylex.props(styles.navItem, active && styles.navItemActive, indent > 0 && dyn.indent(`${8 + indent * 18}px`))}
    >
      {icon && <span {...stylex.props(styles.navIcon)}>{icon}</span>}
      <span {...stylex.props(styles.navLabel)}>{label}</span>
      {trailing != null && <span {...stylex.props(styles.navTrailing)}>{trailing}</span>}
    </button>
  );
}

/* ─────────────────────────────── Panel ───────────────────────────── */

export function PanelHeader({ children, xstyle }: { children: ReactNode; xstyle?: SxStyle }) {
  return <header {...stylex.props(styles.panelHeader, xstyle)}>{children}</header>;
}

export function ScrollArea({
  children,
  xstyle,
  viewportRef,
  onScroll,
}: {
  children: ReactNode;
  xstyle?: SxStyle;
  /** The scrolling element (virtualized lists read its `scrollTop` and height). */
  viewportRef?: Ref<HTMLDivElement>;
  onScroll?: (e: UIEvent<HTMLDivElement>) => void;
}) {
  return (
    <BaseScrollArea.Root {...stylex.props(styles.scrollRoot, xstyle)}>
      <BaseScrollArea.Viewport ref={viewportRef} onScroll={onScroll} {...stylex.props(styles.scrollViewport)}>
        {children}
      </BaseScrollArea.Viewport>
      <BaseScrollArea.Scrollbar
        orientation="vertical"
        className={stateClass((s: { hovering: boolean; scrolling: boolean }) => [
          styles.scrollbar,
          (s.hovering || s.scrolling) && styles.scrollbarVisible,
        ])}
      >
        <BaseScrollArea.Thumb {...stylex.props(styles.thumb)} />
      </BaseScrollArea.Scrollbar>
    </BaseScrollArea.Root>
  );
}

export function EmptyState({
  icon,
  title,
  description,
  action,
}: {
  icon?: ReactNode;
  title: ReactNode;
  description?: ReactNode;
  action?: ReactNode;
}) {
  return (
    <div {...stylex.props(styles.empty)}>
      {icon && <div {...stylex.props(styles.emptyIcon)}>{icon}</div>}
      <div {...stylex.props(styles.emptyTitle)}>{title}</div>
      {description && <div {...stylex.props(styles.emptyDesc)}>{description}</div>}
      {action && <div {...stylex.props(styles.emptyAction)}>{action}</div>}
    </div>
  );
}

/** Full-screen boot state shown while the store connects. */
export function BootScreen({ label }: { label: string }) {
  return (
    <div {...stylex.props(styles.boot)}>
      <span {...stylex.props(styles.bootBar)}>
        <span {...stylex.props(styles.bootBarFill)} />
      </span>
      <span>{label}</span>
    </div>
  );
}

/* ────────────────────────────── Styles ───────────────────────────── */

const slide = stylex.keyframes({
  "0%": { transform: "translateX(-100%)" },
  "100%": { transform: "translateX(250%)" },
});

const dyn = stylex.create({
  columns: (cols: string) => ({
    gridTemplateColumns: { default: cols, [MOBILE]: "minmax(0, 1fr)" },
  }),
  indent: (pad: string) => ({ paddingLeft: pad }),
});

const styles = stylex.create({
  shell: {
    display: "grid",
    height: "100dvh",
    width: "100%",
    backgroundColor: color.canvas,
    color: color.text,
    fontFamily: font.sans,
    fontSize: text.md,
    overflow: "hidden",
  },
  sidebar: {
    display: { default: "flex", [MOBILE]: "none" },
    flexDirection: "column",
    minWidth: 0,
    minHeight: 0,
  },
  panel: {
    display: "flex",
    flexDirection: "column",
    minWidth: 0,
    minHeight: 0,
    margin: { default: "8px 8px 8px 0", [MOBILE]: 0 },
    borderRadius: { default: radius.lg, [MOBILE]: 0 },
    backgroundColor: color.panel,
    boxShadow: { default: shadow.panel, [MOBILE]: "none" },
    overflow: "hidden",
  },
  mobileOnly: {
    display: { default: "none", [MOBILE]: "inline-flex" },
    marginLeft: -6,
  },
  sheetBackdrop: {
    position: "fixed",
    inset: 0,
    zIndex: 40,
    backgroundColor: color.scrim,
    transitionProperty: "opacity",
    transitionDuration: motion.base,
  },
  hidden: { opacity: 0 },
  sheet: {
    position: "fixed",
    top: 0,
    bottom: 0,
    left: 0,
    zIndex: 41,
    display: "flex",
    flexDirection: "column",
    width: "min(300px, 86vw)",
    backgroundColor: color.canvas,
    boxShadow: shadow.dialog,
    color: color.text,
    fontFamily: font.sans,
    fontSize: text.md,
    outline: "none",
    transitionProperty: "transform",
    transitionDuration: "200ms",
    transitionTimingFunction: motion.ease,
  },
  sheetHidden: { transform: "translateX(-100%)" },
  sidebarHeader: {
    display: "flex",
    alignItems: "center",
    gap: 8,
    height: 52,
    paddingInline: 14,
    flexShrink: 0,
  },
  sidebarScroll: {
    flexGrow: 1,
    minHeight: 0,
  },
  sidebarBody: {
    display: "flex",
    flexDirection: "column",
    gap: 18,
    paddingInline: 8,
    paddingTop: 2,
    paddingBottom: 16,
  },
  sidebarFooter: {
    display: "flex",
    alignItems: "center",
    gap: 8,
    paddingInline: 10,
    paddingBlock: 10,
    flexShrink: 0,
  },
  section: {
    display: "flex",
    flexDirection: "column",
    gap: 2,
  },
  sectionTitle: {
    display: "flex",
    alignItems: "center",
    justifyContent: "space-between",
    height: 24,
    paddingInline: 8,
    color: color.textFaint,
    fontSize: text.xs,
    fontWeight: 500,
  },
  sectionItems: {
    display: "flex",
    flexDirection: "column",
    gap: 1,
  },
  navItem: {
    appearance: "none",
    display: "flex",
    alignItems: "center",
    gap: 9,
    width: "100%",
    height: 28,
    paddingInline: 8,
    borderWidth: 0,
    borderStyle: "none",
    borderRadius: radius.md,
    backgroundColor: { default: "transparent", ":hover": color.hover },
    color: { default: color.textSecondary, ":hover": color.text },
    fontFamily: font.sans,
    fontSize: text.md,
    fontWeight: 500,
    textAlign: "left",
    cursor: "pointer",
    outline: "none",
    boxShadow: { default: null, ":focus-visible": shadow.focus },
    transitionProperty: "background-color, color",
    transitionDuration: motion.fast,
  },
  navItemActive: {
    backgroundColor: { default: color.raised, ":hover": color.raised },
    backgroundImage: surface.btnSecondary,
    boxShadow: shadow.button,
    color: color.text,
    fontWeight: 500,
  },
  navIcon: {
    display: "inline-flex",
    alignItems: "center",
    justifyContent: "center",
    width: 16,
    height: 16,
    flexShrink: 0,
    color: color.textMuted,
  },
  navLabel: {
    flexGrow: 1,
    minWidth: 0,
    overflow: "hidden",
    textOverflow: "ellipsis",
    whiteSpace: "nowrap",
  },
  navTrailing: {
    display: "inline-flex",
    alignItems: "center",
    gap: 4,
    color: color.textFaint,
    fontSize: text.xs,
    fontVariantNumeric: "tabular-nums",
  },
  panelHeader: {
    display: "flex",
    alignItems: "center",
    gap: 8,
    height: 48,
    paddingInline: { default: 16, [MOBILE]: 12 },
    borderBottomWidth: 1,
    borderBottomStyle: "solid",
    borderBottomColor: color.border,
    flexShrink: 0,
  },
  scrollRoot: {
    position: "relative",
    display: "flex",
    flexDirection: "column",
    minHeight: 0,
    overflow: "hidden",
  },
  scrollViewport: {
    flexGrow: 1,
    minHeight: 0,
    height: "100%",
    overscrollBehavior: "contain",
    outline: "none",
  },
  scrollbar: {
    display: "flex",
    width: 8,
    padding: 2,
    opacity: 0,
    transitionProperty: "opacity",
    transitionDuration: "200ms",
  },
  scrollbarVisible: {
    opacity: 1,
  },
  thumb: {
    width: "100%",
    borderRadius: radius.full,
    backgroundColor: color.borderStrong,
  },
  empty: {
    display: "flex",
    flexDirection: "column",
    alignItems: "center",
    justifyContent: "center",
    gap: 6,
    flexGrow: 1,
    padding: 32,
    textAlign: "center",
  },
  emptyIcon: {
    display: "flex",
    marginBottom: 6,
    color: color.textFaint,
  },
  emptyTitle: {
    color: color.textSecondary,
    fontSize: text.md,
    fontWeight: 500,
  },
  emptyDesc: {
    maxWidth: 320,
    color: color.textMuted,
    fontSize: text.sm,
    lineHeight: 1.5,
  },
  emptyAction: {
    marginTop: 10,
  },
  boot: {
    display: "flex",
    flexDirection: "column",
    alignItems: "center",
    justifyContent: "center",
    gap: 14,
    height: "100dvh",
    backgroundColor: color.canvas,
    color: color.textMuted,
    fontFamily: font.sans,
    fontSize: text.sm,
  },
  bootBar: {
    position: "relative",
    width: 120,
    height: 2,
    borderRadius: radius.full,
    backgroundColor: color.border,
    overflow: "hidden",
  },
  bootBarFill: {
    position: "absolute",
    top: 0,
    bottom: 0,
    left: 0,
    width: "40%",
    borderRadius: radius.full,
    backgroundColor: color.accent,
    animationName: slide,
    animationDuration: "1.1s",
    animationTimingFunction: "cubic-bezier(0.4, 0, 0.2, 1)",
    animationIterationCount: "infinite",
  },
});
