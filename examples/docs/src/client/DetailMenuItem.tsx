import { Menu as BaseMenu } from "@base-ui/react/menu";
import * as stylex from "@stylexjs/stylex";
import { stateClass } from "@syncbase/ui";
import { color, radius, text } from "@syncbase/ui/tokens.stylex";
import type { ReactNode } from "react";

/** A menu item with a second line of detail (`MenuItem` from `@syncbase/ui` is one line high). */
export function DetailMenuItem({
  icon,
  label,
  detail,
  trailing,
  onClick,
}: {
  icon: ReactNode;
  label: ReactNode;
  detail: ReactNode;
  trailing?: ReactNode;
  onClick: () => void;
}) {
  return (
    <BaseMenu.Item onClick={onClick} className={stateClass((st: { highlighted: boolean }) => [s.item, st.highlighted && s.highlighted])}>
      <span {...stylex.props(s.icon)}>{icon}</span>
      <span {...stylex.props(s.text)}>
        <span {...stylex.props(s.label)}>{label}</span>
        <span {...stylex.props(s.detail)}>{detail}</span>
      </span>
      {trailing}
    </BaseMenu.Item>
  );
}

const s = stylex.create({
  item: {
    display: "flex",
    alignItems: "flex-start",
    gap: 10,
    paddingBlock: 8,
    paddingInline: 8,
    borderRadius: radius.sm,
    color: color.textSecondary,
    cursor: "default",
    userSelect: "none",
    outline: "none",
  },
  highlighted: { backgroundColor: color.active, color: color.text },
  icon: { display: "inline-flex", flexShrink: 0, marginTop: 1, color: color.textMuted },
  text: { display: "flex", flexDirection: "column", gap: 2, flexGrow: 1, minWidth: 0 },
  label: { color: color.text, fontSize: text.md, fontWeight: 500 },
  detail: { color: color.textMuted, fontSize: text.xs, lineHeight: 1.4 },
});
