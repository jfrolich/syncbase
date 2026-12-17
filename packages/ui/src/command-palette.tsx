import { Autocomplete } from "@base-ui/react/autocomplete";
import * as stylex from "@stylexjs/stylex";
import { Search } from "lucide-react";
import { type ReactNode, useEffect, useRef } from "react";
import { Kbd } from "./controls.tsx";
import { Dialog, DialogContent } from "./overlay.tsx";
import { type WithXStyle, stateClass } from "./sx.ts";
import { color, radius, text } from "./tokens.stylex.ts";

export interface CommandItem {
  id: string;
  label: string;
  keywords?: readonly string[];
  icon?: ReactNode;
  badge?: ReactNode;
  shortcut?: string;
  onSelect: () => void;
}

export interface CommandGroup {
  label: string;
  items: readonly CommandItem[];
}

export interface CommandPaletteProps extends WithXStyle {
  open: boolean;
  onOpenChange: (open: boolean) => void;
  groups: readonly CommandGroup[];
  placeholder?: string;
}

export function useCommandPaletteShortcut(onShortcut: () => void) {
  useEffect(() => {
    function handle(event: KeyboardEvent) {
      if (event.defaultPrevented || event.isComposing || event.altKey || event.shiftKey) return;
      if ((event.metaKey || event.ctrlKey) && event.key.toLowerCase() === "k") {
        event.preventDefault();
        if (!event.repeat) onShortcut();
      }
    }
    window.addEventListener("keydown", handle);
    return () => window.removeEventListener("keydown", handle);
  }, [onShortcut]);
}

export function CommandPalette({
  open,
  onOpenChange,
  groups,
  placeholder = "Search commands…",
  xstyle,
}: CommandPaletteProps) {
  const input = useRef<HTMLInputElement>(null);
  return (
    <Dialog open={open} onOpenChange={onOpenChange}>
      <DialogContent placement="top" aria-label="Command palette" initialFocus={input} xstyle={[styles.dialog, xstyle]}>
        <Autocomplete.Root
          inline
          open
          autoHighlight="always"
          keepHighlight
          items={groups}
          itemToStringValue={(item) => item.label}
          filter={(item, query) => {
            const search = query.trim().toLowerCase();
            return [item.label, ...(item.keywords ?? [])].some((word) => word.toLowerCase().includes(search));
          }}
        >
          <div {...stylex.props(styles.search)}>
            <Search size={16} />
            <Autocomplete.Input
              ref={input}
              aria-label="Search commands"
              placeholder={placeholder}
              {...stylex.props(styles.input)}
            />
            <Kbd>Esc</Kbd>
          </div>
          <Autocomplete.Empty>
            <div {...stylex.props(styles.empty)}>No matching commands</div>
          </Autocomplete.Empty>
          <Autocomplete.List aria-label="Commands" {...stylex.props(styles.list)}>
            {(group: CommandGroup) => (
              <Autocomplete.Group key={group.label} items={group.items}>
                <Autocomplete.GroupLabel {...stylex.props(styles.group)}>{group.label}</Autocomplete.GroupLabel>
                <Autocomplete.Collection>
                  {(item: CommandItem) => (
                    <Autocomplete.Item
                      key={item.id}
                      value={item}
                      onClick={() => {
                        onOpenChange(false);
                        item.onSelect();
                      }}
                      className={stateClass((s) => [styles.item, s.highlighted && styles.highlighted])}
                    >
                      {item.icon}
                      <span {...stylex.props(styles.label)}>{item.label}</span>
                      {item.badge}
                      {item.shortcut && <Kbd>{item.shortcut}</Kbd>}
                    </Autocomplete.Item>
                  )}
                </Autocomplete.Collection>
              </Autocomplete.Group>
            )}
          </Autocomplete.List>
        </Autocomplete.Root>
      </DialogContent>
    </Dialog>
  );
}

const styles = stylex.create({
  dialog: { maxHeight: "min(480px, 78dvh)" },
  search: {
    display: "flex",
    alignItems: "center",
    gap: 10,
    paddingInline: 14,
    flexShrink: 0,
    height: 48,
    color: color.textMuted,
    boxShadow: `inset 0 -1px ${color.border}`,
  },
  input: {
    flexGrow: 1,
    minWidth: 0,
    outline: "none",
    borderWidth: 0,
    backgroundColor: "transparent",
    color: color.text,
    fontSize: text.lg,
    "::placeholder": { color: color.textMuted },
  },
  list: { padding: 6, overflowY: "auto", overscrollBehavior: "contain", scrollPaddingBlock: 6 },
  empty: { textAlign: "center", padding: 24, color: color.textMuted },
  group: { padding: "10px 10px 5px", color: color.textMuted, fontWeight: 500, fontSize: text.xs },
  item: {
    display: "flex",
    alignItems: "center",
    height: 34,
    gap: 9,
    paddingInline: 10,
    fontSize: text.md,
    color: color.textSecondary,
    borderRadius: radius.md,
    cursor: "pointer",
    userSelect: "none",
  },
  label: { flexGrow: 1, overflow: "hidden", whiteSpace: "nowrap", textOverflow: "ellipsis" },
  highlighted: { backgroundColor: color.selected, color: color.text, boxShadow: `inset 2px 0 ${color.accent}` },
});
