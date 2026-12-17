import { Checkbox as BaseCheckbox } from "@base-ui/react/checkbox";
import { Field as BaseField } from "@base-ui/react/field";
import { Switch as BaseSwitch } from "@base-ui/react/switch";
import * as stylex from "@stylexjs/stylex";
import { Check, Minus } from "lucide-react";
import { type ComponentProps, type ReactNode, useId } from "react";
import { type WithXStyle, stateClass } from "./sx.ts";
import { color, font, motion, radius, shadow, surface, text } from "./tokens.stylex.ts";

export interface SwitchProps
  extends Omit<ComponentProps<typeof BaseSwitch.Root>, "className" | "style" | "children">, WithXStyle {
  label?: ReactNode;
  description?: ReactNode;
  size?: "sm" | "md";
}

export function Switch({ label, description, size = "md", xstyle, ...rest }: SwitchProps) {
  const id = useId();
  const small = size === "sm";
  const control = (
    <BaseSwitch.Root
      aria-labelledby={label != null && !rest["aria-label"] ? id : undefined}
      aria-describedby={description != null ? `${id}-description` : undefined}
      {...rest}
      className={stateClass((s) => [
        styles.control,
        styles.track,
        small && styles.small,
        s.checked && styles.on,
        s.disabled && styles.disabled,
        xstyle,
      ])}
    >
      <BaseSwitch.Thumb
        className={stateClass((s) => [styles.thumb, s.checked && (small ? styles.smallOn : styles.thumbOn)])}
      />
    </BaseSwitch.Root>
  );
  if (label == null && description == null) return control;
  return (
    <label {...stylex.props(styles.choice)}>
      {control}
      <span {...stylex.props(styles.copy)}>
        {label != null && <span id={id}>{label}</span>}
        {description != null && (
          <span id={`${id}-description`} {...stylex.props(styles.hint)}>
            {description}
          </span>
        )}
      </span>
    </label>
  );
}

export interface CheckboxProps
  extends Omit<ComponentProps<typeof BaseCheckbox.Root>, "className" | "style" | "children">, WithXStyle {
  label?: ReactNode;
}

export function Checkbox({ label, xstyle, ...rest }: CheckboxProps) {
  const control = (
    <BaseCheckbox.Root
      {...rest}
      className={stateClass((s) => [
        styles.control,
        styles.box,
        s.checked || s.indeterminate ? styles.on : styles.unchecked,
        s.disabled && styles.disabled,
        xstyle,
      ])}
    >
      <BaseCheckbox.Indicator {...stylex.props(styles.indicator)}>
        {rest.indeterminate ? <Minus size={12} strokeWidth={3} /> : <Check size={12} strokeWidth={3} />}
      </BaseCheckbox.Indicator>
    </BaseCheckbox.Root>
  );
  if (label == null) return control;
  return (
    <label {...stylex.props(styles.choice)}>
      {control}
      {label}
    </label>
  );
}

export function Field({
  xstyle,
  ...rest
}: Omit<ComponentProps<typeof BaseField.Root>, "className" | "style"> & WithXStyle) {
  return <BaseField.Root {...rest} {...stylex.props(styles.field, xstyle)} />;
}

export function FieldLabel({
  xstyle,
  ...rest
}: Omit<ComponentProps<typeof BaseField.Label>, "className" | "style"> & WithXStyle) {
  return <BaseField.Label {...rest} {...stylex.props(styles.label, xstyle)} />;
}

export function FieldDescription({
  xstyle,
  ...rest
}: Omit<ComponentProps<typeof BaseField.Description>, "className" | "style"> & WithXStyle) {
  return <BaseField.Description {...rest} {...stylex.props(styles.hint, xstyle)} />;
}

export function FieldError({
  xstyle,
  ...rest
}: Omit<ComponentProps<typeof BaseField.Error>, "className" | "style"> & WithXStyle) {
  return <BaseField.Error {...rest} {...stylex.props(styles.hint, styles.error, xstyle)} />;
}

const styles = stylex.create({
  control: {
    display: "inline-flex",
    flexShrink: 0,
    alignItems: "center",
    verticalAlign: "middle",
    cursor: "pointer",
    outline: "none",
    color: color.accentText,
    boxShadow: { default: `inset 0 0 0 1px ${color.borderStrong}`, ":focus-visible": shadow.focus },
    transitionProperty: "background-color, box-shadow",
    transitionDuration: motion.base,
  },
  track: {
    width: 34,
    height: 19,
    padding: 2,
    borderRadius: radius.full,
    backgroundColor: color.textFaint,
    boxShadow: {
      default: "inset 0 1.5px 3px rgba(0, 0, 0, 0.24), 0 1px 0 rgba(255, 255, 255, 0.7)",
      ":focus-visible": shadow.focus,
    },
  },
  small: { width: 28, height: 16 },
  thumb: {
    height: "100%",
    aspectRatio: "1",
    borderRadius: radius.full,
    backgroundColor: "#fff",
    backgroundImage: surface.thumb,
    boxShadow: "inset 0 1px 0 #ffffff, 0 1px 2.5px rgba(0, 0, 0, 0.28), 0 0 0 0.5px rgba(0, 0, 0, 0.08)",
    transitionProperty: "transform",
    transitionTimingFunction: motion.ease,
    transitionDuration: motion.base,
  },
  thumbOn: { transform: "translateX(15px)" },
  smallOn: { transform: "translateX(12px)" },
  box: {
    width: 16,
    height: 16,
    justifyContent: "center",
    borderRadius: radius.xs,
  },
  unchecked: {
    boxShadow: { default: shadow.inset, ":focus-visible": shadow.focus },
    backgroundColor: { default: color.raised, ":hover": color.sunken },
  },
  indicator: { display: "flex" },
  on: {
    backgroundColor: { default: color.accent, ":hover": color.accentHover },
    backgroundImage: surface.btnPrimary,
    boxShadow: {
      default: "inset 0 1px 0.5px rgba(255, 255, 255, 0.32), inset 0 -1px 0 rgba(0, 0, 0, 0.22), 0 1px 2px rgba(0, 0, 0, 0.14)",
      ":focus-visible": shadow.focus,
    },
  },
  disabled: { opacity: 0.5, cursor: "default" },
  choice: {
    display: "inline-flex",
    alignItems: "center",
    gap: 9,
    color: color.textSecondary,
    fontFamily: font.sans,
    fontSize: text.sm,
    cursor: "pointer",
    userSelect: "none",
  },
  copy: { display: "grid", gap: 2 },
  field: { display: "flex", flexDirection: "column", minWidth: 0, gap: 6, fontFamily: font.sans },
  label: { color: color.textSecondary, fontSize: text.sm, fontWeight: 500 },
  hint: { margin: 0, fontSize: text.xs, lineHeight: 1.5, color: color.textMuted },
  error: { color: color.danger },
});
