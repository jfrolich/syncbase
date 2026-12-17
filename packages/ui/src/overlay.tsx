import { Dialog as BaseDialog } from "@base-ui/react/dialog";
import { Menu as BaseMenu } from "@base-ui/react/menu";
import { Popover as BasePopover } from "@base-ui/react/popover";
import { Select as BaseSelect } from "@base-ui/react/select";
import { Tooltip as BaseTooltip } from "@base-ui/react/tooltip";
import * as stylex from "@stylexjs/stylex";
import { Check, ChevronDown } from "lucide-react";
import { type ComponentProps, type ReactElement, type ReactNode, useEffect, useRef, useState } from "react";
import { flushSync } from "react-dom";
import { Kbd } from "./controls.tsx";
import { type SxStyle, isTransitioning, stateClass } from "./sx.ts";
import { color, font, motion, radius, shadow, surface, text } from "./tokens.stylex.ts";

type Side = "top" | "bottom" | "left" | "right";
type Align = "start" | "center" | "end";

/* ───────────────────────────── Tooltip ───────────────────────────── */

export const TooltipProvider = BaseTooltip.Provider;

export function Tooltip({
  content,
  shortcut,
  side = "bottom",
  children,
}: {
  content: ReactNode;
  shortcut?: string;
  side?: Side;
  children: ReactElement;
}) {
  return (
    <BaseTooltip.Root>
      <BaseTooltip.Trigger render={children} />
      <BaseTooltip.Portal>
        <BaseTooltip.Positioner side={side} sideOffset={6} {...stylex.props(styles.positioner)}>
          <BaseTooltip.Popup
            className={stateClass((s) => [styles.tooltip, isTransitioning(s) && styles.tooltipHidden])}
          >
            {content}
            {shortcut && <Kbd xstyle={styles.tooltipKbd}>{shortcut}</Kbd>}
          </BaseTooltip.Popup>
        </BaseTooltip.Positioner>
      </BaseTooltip.Portal>
    </BaseTooltip.Root>
  );
}

/* ────────────────────────────── Menu ─────────────────────────────── */

export const Menu = BaseMenu.Root;
export const MenuTrigger = BaseMenu.Trigger;
export const MenuGroup = BaseMenu.Group;
export const MenuRadioGroup = BaseMenu.RadioGroup;

export function MenuContent({
  side = "bottom",
  align = "start",
  sideOffset = 4,
  width,
  children,
}: {
  side?: Side;
  align?: Align;
  sideOffset?: number;
  width?: number;
  children: ReactNode;
}) {
  return (
    <BaseMenu.Portal>
      <BaseMenu.Positioner side={side} align={align} sideOffset={sideOffset} {...stylex.props(styles.positioner)}>
        <BaseMenu.Popup
          className={stateClass((s) => [styles.popup, isTransitioning(s) && styles.popupHidden])}
          style={width ? { width } : undefined}
        >
          {children}
        </BaseMenu.Popup>
      </BaseMenu.Positioner>
    </BaseMenu.Portal>
  );
}

export function MenuItem({
  icon,
  shortcut,
  children,
  danger,
  ...rest
}: Omit<ComponentProps<typeof BaseMenu.Item>, "className"> & {
  icon?: ReactNode;
  shortcut?: string;
  danger?: boolean;
}) {
  return (
    <BaseMenu.Item
      {...rest}
      className={stateClass((s) => [styles.item, s.highlighted && styles.itemHighlighted, danger && styles.itemDanger])}
    >
      {icon && <span {...stylex.props(styles.itemIcon)}>{icon}</span>}
      <span {...stylex.props(styles.itemLabel)}>{children}</span>
      {shortcut && <span {...stylex.props(styles.itemShortcut)}>{shortcut}</span>}
    </BaseMenu.Item>
  );
}

export function MenuRadioItem({
  icon,
  children,
  ...rest
}: Omit<ComponentProps<typeof BaseMenu.RadioItem>, "className"> & { icon?: ReactNode }) {
  return (
    <BaseMenu.RadioItem
      {...rest}
      className={stateClass((s) => [styles.item, s.highlighted && styles.itemHighlighted])}
    >
      {icon && <span {...stylex.props(styles.itemIcon)}>{icon}</span>}
      <span {...stylex.props(styles.itemLabel)}>{children}</span>
      <BaseMenu.RadioItemIndicator {...stylex.props(styles.itemCheck)}>
        <Check size={14} strokeWidth={2} />
      </BaseMenu.RadioItemIndicator>
    </BaseMenu.RadioItem>
  );
}

export function MenuCheckboxItem({ children, ...rest }: Omit<ComponentProps<typeof BaseMenu.CheckboxItem>, "className" | "style">) {
  return (
    <BaseMenu.CheckboxItem
      {...rest}
      className={stateClass((s) => [styles.item, s.highlighted && styles.itemHighlighted, s.disabled && styles.itemDisabled])}
    >
      <span {...stylex.props(styles.itemLabel)}>{children}</span>
      <BaseMenu.CheckboxItemIndicator {...stylex.props(styles.itemCheck)}>
        <Check size={14} />
      </BaseMenu.CheckboxItemIndicator>
    </BaseMenu.CheckboxItem>
  );
}

export function MenuSeparator() {
  return <BaseMenu.Separator {...stylex.props(styles.separator)} />;
}

/** The label of a `MenuGroup`: it must be inside one (Base UI throws outside a group). */
export function MenuLabel({ children }: { children: ReactNode }) {
  return <BaseMenu.GroupLabel {...stylex.props(styles.groupLabel)}>{children}</BaseMenu.GroupLabel>;
}

/* ───────────────────────────── Popover ───────────────────────────── */

export const Popover = BasePopover.Root;
export const PopoverTrigger = BasePopover.Trigger;

export function PopoverContent({
  side = "bottom",
  align = "start",
  sideOffset = 6,
  xstyle,
  children,
}: {
  side?: Side;
  align?: Align;
  sideOffset?: number;
  xstyle?: SxStyle;
  children: ReactNode;
}) {
  return (
    <BasePopover.Portal>
      <BasePopover.Positioner side={side} align={align} sideOffset={sideOffset} {...stylex.props(styles.positioner)}>
        <BasePopover.Popup
          className={stateClass((s) => [styles.popup, styles.popoverPad, isTransitioning(s) && styles.popupHidden, xstyle])}
        >
          {children}
        </BasePopover.Popup>
      </BasePopover.Positioner>
    </BasePopover.Portal>
  );
}

/* ────────────────────────────── Dialog ───────────────────────────── */

export const Dialog = BaseDialog.Root;
export const DialogTrigger = BaseDialog.Trigger;
export const DialogClose = BaseDialog.Close;

export function DialogContent({
  placement = "center",
  width = 560,
  xstyle,
  children,
  ...rest
}: Omit<ComponentProps<typeof BaseDialog.Popup>, "className" | "style"> & {
  /** `top` pins the dialog near the top, like a command palette. */
  placement?: "center" | "top";
  width?: number;
  xstyle?: SxStyle;
}) {
  return (
    <BaseDialog.Portal>
      <BaseDialog.Backdrop
        className={stateClass((s) => [styles.backdrop, isTransitioning(s) && styles.backdropHidden])}
      />
      <BaseDialog.Popup
        {...rest}
        style={{ width: `min(${width}px, calc(100vw - 24px))` }}
        className={stateClass((s) => [
          styles.dialog,
          placement === "top" ? styles.dialogTop : styles.dialogCenter,
          isTransitioning(s) && (placement === "top" ? styles.dialogTopHidden : styles.dialogHidden),
          xstyle,
        ])}
      >
        {children}
      </BaseDialog.Popup>
    </BaseDialog.Portal>
  );
}

export function DialogTitle({ children, xstyle }: { children: ReactNode; xstyle?: SxStyle }) {
  return <BaseDialog.Title {...stylex.props(styles.dialogTitle, xstyle)}>{children}</BaseDialog.Title>;
}

/* ────────────────────────────── Select ───────────────────────────── */

export interface SelectOption<V extends string | number> {
  value: V;
  label: string;
  icon?: ReactNode;
  disabled?: boolean;
  hint?: string;
}

interface SelectProps<V extends string | number> {
  value: V;
  onValueChange: (value: V) => void;
  options: ReadonlyArray<SelectOption<V>>;
  appearance?: "chip" | "pill" | "field" | "icon";
  placeholder?: string;
  /** Accessible name for the trigger. */
  label?: string;
  /** Show only the icon of the current value. */
  hideLabel?: boolean;
  width?: number;
  xstyle?: SxStyle;
}

/**
 * Property picker. `appearance="chip"` is the quiet, borderless trigger
 * used in property rows, `"pill"` an outlined chip, `"icon"` shows only the
 * value's icon, and `"field"` is a bordered form control.
 *
 * Until the pointer reaches it (or it gets focus or a touch) it is a plain button that looks
 * the same: a list of 50 rows with two pickers each renders and commits 100 buttons, not 100
 * Base UI selects (about a third of a list's render; RFC 0004 Phase 3b). The picker mounts
 * synchronously on pointer enter or focus, so the press that follows (mouse or touch) or the
 * key reaches the real trigger; it keeps focus. A press or key that still reached the plain
 * button opens it.
 */
export function Select<V extends string | number>(props: SelectProps<V>) {
  const [armed, setArmed] = useState<null | "hover" | "focus" | "open">(null);
  if (armed) return <SelectPicker {...props} armed={armed} />;
  const { value, options, appearance = "chip", placeholder, label, hideLabel = false, xstyle } = props;
  const current = options.find((o) => o.value === value);
  return (
    <button
      type="button"
      aria-label={label}
      aria-haspopup="listbox"
      onPointerEnter={() => flushSync(() => setArmed("hover"))}
      onFocus={() => flushSync(() => setArmed("focus"))}
      onPointerDown={() => setArmed("open")}
      onKeyDown={(e) => {
        if (e.key === "Enter" || e.key === " " || e.key === "ArrowDown" || e.key === "ArrowUp") {
          e.preventDefault();
          setArmed("open");
        }
      }}
      onClick={(e) => e.stopPropagation()}
      {...stylex.props(
        styles.selectTrigger,
        appearance === "field" && styles.selectField,
        appearance === "pill" && styles.selectPill,
        appearance === "icon" && styles.selectIconOnly,
        xstyle,
      )}
    >
      {current?.icon && <span {...stylex.props(styles.itemIcon)}>{current.icon}</span>}
      {!hideLabel && (
        <span {...stylex.props(styles.selectValue, !current && styles.placeholder)}>{current?.label ?? placeholder}</span>
      )}
      {appearance === "field" && (
        <span {...stylex.props(styles.selectChevron)}>
          <ChevronDown size={14} />
        </span>
      )}
    </button>
  );
}

function SelectPicker<V extends string | number>({
  value,
  onValueChange,
  options,
  appearance = "chip",
  placeholder,
  label,
  hideLabel = false,
  width,
  xstyle,
  armed,
}: SelectProps<V> & { armed: "hover" | "focus" | "open" }) {
  const current = options.find((o) => o.value === value);
  const trigger = useRef<HTMLButtonElement>(null);
  // The plain button had focus (or the press): the picker's trigger takes it over.
  useEffect(() => {
    if (armed !== "hover") trigger.current?.focus();
  }, []);
  return (
    <BaseSelect.Root
      defaultOpen={armed === "open"}
      value={value}
      onValueChange={(v) => {
        if (v !== null) onValueChange(v as V);
      }}
      items={options.map((o) => ({ value: o.value, label: o.label }))}
    >
      <BaseSelect.Trigger
        ref={trigger}
        aria-label={label}
        onClick={(e) => e.stopPropagation()}
        className={stateClass((s: { open: boolean }) => [
          styles.selectTrigger,
          appearance === "field" && styles.selectField,
          appearance === "pill" && styles.selectPill,
          appearance === "icon" && styles.selectIconOnly,
          s.open && styles.selectTriggerOpen,
          xstyle,
        ])}
      >
        {current?.icon && <span {...stylex.props(styles.itemIcon)}>{current.icon}</span>}
        {!hideLabel && (
          <span {...stylex.props(styles.selectValue, !current && styles.placeholder)}>
            {current?.label ?? placeholder}
          </span>
        )}
        {appearance === "field" && (
          <BaseSelect.Icon {...stylex.props(styles.selectChevron)}>
            <ChevronDown size={14} />
          </BaseSelect.Icon>
        )}
      </BaseSelect.Trigger>
      <BaseSelect.Portal>
        <BaseSelect.Positioner
          alignItemWithTrigger={false}
          sideOffset={4}
          align="start"
          {...stylex.props(styles.positioner)}
        >
          <BaseSelect.Popup
            className={stateClass((s) => [styles.popup, isTransitioning(s) && styles.popupHidden])}
            style={width ? { minWidth: width } : undefined}
          >
            <BaseSelect.List>
              {options.map((o) => (
                <BaseSelect.Item
                  key={String(o.value)}
                  value={o.value}
                  disabled={o.disabled}
                  className={stateClass((s) => [
                    styles.item,
                    s.highlighted && styles.itemHighlighted,
                    s.disabled && styles.itemDisabled,
                  ])}
                >
                  {o.icon && <span {...stylex.props(styles.itemIcon)}>{o.icon}</span>}
                  <BaseSelect.ItemText {...stylex.props(styles.itemLabel)}>{o.label}</BaseSelect.ItemText>
                  {o.hint && <span {...stylex.props(styles.itemShortcut)}>{o.hint}</span>}
                  <BaseSelect.ItemIndicator {...stylex.props(styles.itemCheck)}>
                    <Check size={14} strokeWidth={2} />
                  </BaseSelect.ItemIndicator>
                </BaseSelect.Item>
              ))}
            </BaseSelect.List>
          </BaseSelect.Popup>
        </BaseSelect.Positioner>
      </BaseSelect.Portal>
    </BaseSelect.Root>
  );
}

/* ────────────────────────────── Styles ───────────────────────────── */

const styles = stylex.create({
  positioner: {
    zIndex: 50,
    outline: "none",
  },
  tooltip: {
    display: "flex",
    alignItems: "center",
    gap: 8,
    paddingBlock: 5,
    paddingInline: 8,
    borderRadius: radius.md,
    backgroundColor: color.overlay,
    boxShadow: shadow.popover,
    color: color.textSecondary,
    fontFamily: font.sans,
    fontSize: text.xs,
    fontWeight: 500,
    lineHeight: 1.3,
    transformOrigin: "var(--transform-origin)",
    transitionProperty: "opacity, transform",
    transitionDuration: motion.fast,
    transitionTimingFunction: motion.ease,
  },
  tooltipHidden: {
    opacity: 0,
    transform: "scale(0.97)",
  },
  tooltipKbd: {
    marginRight: -3,
  },
  popup: {
    minWidth: 180,
    maxHeight: "min(420px, var(--available-height))",
    overflowY: "auto",
    padding: 4,
    borderRadius: radius.lg,
    backgroundColor: color.overlay,
    boxShadow: shadow.popover,
    color: color.text,
    fontFamily: font.sans,
    fontSize: text.md,
    outline: "none",
    transformOrigin: "var(--transform-origin)",
    transitionProperty: "opacity, transform",
    transitionDuration: motion.base,
    transitionTimingFunction: motion.ease,
  },
  popupHidden: {
    opacity: 0,
    transform: "scale(0.97) translateY(-2px)",
  },
  popoverPad: {
    padding: 12,
  },
  item: {
    display: "flex",
    alignItems: "center",
    gap: 8,
    height: 30,
    paddingInline: 8,
    borderRadius: radius.sm,
    color: color.textSecondary,
    cursor: "default",
    userSelect: "none",
    outline: "none",
    whiteSpace: "nowrap",
  },
  itemHighlighted: {
    backgroundColor: color.active,
    color: color.text,
  },
  itemDanger: {
    color: color.danger,
  },
  itemDisabled: {
    opacity: 0.45,
  },
  itemIcon: {
    display: "inline-flex",
    alignItems: "center",
    justifyContent: "center",
    width: 16,
    flexShrink: 0,
    color: color.textMuted,
  },
  itemLabel: {
    flexGrow: 1,
    minWidth: 0,
    overflow: "hidden",
    textOverflow: "ellipsis",
  },
  itemShortcut: {
    marginLeft: 12,
    color: color.textFaint,
    fontSize: text.xs,
  },
  itemCheck: {
    display: "inline-flex",
    marginLeft: 8,
    color: color.text,
  },
  separator: {
    height: 1,
    marginBlock: 4,
    marginInline: -4,
    backgroundColor: color.border,
  },
  groupLabel: {
    paddingInline: 8,
    paddingTop: 6,
    paddingBottom: 4,
    color: color.textFaint,
    fontSize: text.xs,
    fontWeight: 500,
  },
  backdrop: {
    position: "fixed",
    inset: 0,
    zIndex: 40,
    backgroundColor: color.scrim,
    transitionProperty: "opacity",
    transitionDuration: motion.base,
  },
  backdropHidden: {
    opacity: 0,
  },
  dialog: {
    position: "fixed",
    left: "50%",
    zIndex: 41,
    display: "flex",
    flexDirection: "column",
    maxHeight: "calc(100dvh - 48px)",
    borderRadius: radius.xl,
    backgroundColor: color.overlay,
    boxShadow: shadow.dialog,
    color: color.text,
    fontFamily: font.sans,
    outline: "none",
    overflow: "hidden",
    transitionProperty: "opacity, transform",
    transitionDuration: motion.base,
    transitionTimingFunction: motion.ease,
  },
  dialogCenter: {
    top: "50%",
    transform: "translate(-50%, -50%)",
  },
  dialogTop: {
    top: "14vh",
    transform: "translate(-50%, 0)",
  },
  dialogHidden: {
    opacity: 0,
    transform: "translate(-50%, -48%) scale(0.98)",
  },
  dialogTopHidden: {
    opacity: 0,
    transform: "translate(-50%, -6px) scale(0.98)",
  },
  dialogTitle: {
    margin: 0,
    fontSize: text.md,
    fontWeight: 500,
    color: color.text,
  },
  selectTrigger: {
    appearance: "none",
    display: "inline-flex",
    alignItems: "center",
    gap: 8,
    minWidth: 0,
    height: 28,
    paddingInline: 8,
    borderWidth: 0,
    borderStyle: "none",
    borderRadius: radius.md,
    backgroundColor: { default: "transparent", ":hover": color.hover },
    color: color.textSecondary,
    fontFamily: font.sans,
    fontSize: text.md,
    fontWeight: 500,
    cursor: "pointer",
    outline: "none",
    boxShadow: { default: null, ":focus-visible": shadow.focus },
    transitionProperty: "background-color",
    transitionDuration: motion.fast,
  },
  selectField: {
    width: "100%",
    justifyContent: "flex-start",
    height: 30,
    paddingInline: 10,
    backgroundColor: color.raised,
    backgroundImage: { default: surface.btnSecondary, ":hover": surface.btnSecondaryHover },
    boxShadow: { default: shadow.button, ":active": shadow.buttonActive, ":focus-visible": shadow.focus },
  },
  selectPill: {
    height: 26,
    gap: 6,
    paddingInline: 9,
    fontSize: text.sm,
    backgroundColor: color.raised,
    backgroundImage: { default: surface.btnSecondary, ":hover": surface.btnSecondaryHover },
    boxShadow: { default: shadow.button, ":active": shadow.buttonActive, ":focus-visible": shadow.focus },
  },
  selectIconOnly: {
    width: 26,
    height: 26,
    // A fixed-size control: if a cramped flex row shrank it, its centred icon would drift out of its column.
    flexShrink: 0,
    paddingInline: 0,
    justifyContent: "center",
  },
  selectTriggerOpen: {
    backgroundColor: color.active,
  },
  selectValue: {
    overflow: "hidden",
    textOverflow: "ellipsis",
    whiteSpace: "nowrap",
    flexGrow: 1,
    textAlign: "left",
  },
  placeholder: {
    color: color.textFaint,
  },
  selectChevron: {
    display: "inline-flex",
    color: color.textFaint,
  },
});
