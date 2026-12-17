import * as stylex from "@stylexjs/stylex";
import { ArrowDown, ArrowUp, ArrowUpDown, ChevronLeft, ChevronRight, Columns3 } from "lucide-react";
import { type ReactNode, useRef, useState } from "react";
import { Button } from "./button.tsx";
import { Checkbox } from "./fields.tsx";
import { EmptyState } from "./layout.tsx";
import { Menu, MenuCheckboxItem, MenuContent, MenuTrigger } from "./overlay.tsx";
import { type WithXStyle, cssLength } from "./sx.ts";
import { color, font, radius, text } from "./tokens.stylex.ts";

export interface DataTableColumn<T> {
  id: string;
  header: string;
  cell: (row: T) => ReactNode;
  width?: number | string;
  align?: "left" | "right";
  /** For server ordering, set sortable and handle onSortChange without a comparator. */
  sortable?: boolean;
  /** Providing a comparator enables local sorting of the supplied rows. */
  compare?: (a: T, b: T) => number;
}

export interface DataTableSort {
  column: string;
  direction: "asc" | "desc";
}

export interface DataTablePagination {
  hasPrev: boolean;
  hasNext: boolean;
  onPrev: () => void;
  onNext: () => void;
  summary: ReactNode;
}

export interface DataTableProps<T> extends WithXStyle {
  label?: string;
  columns: readonly DataTableColumn<T>[];
  rows: readonly T[];
  getRowId: (row: T) => string;
  sort?: DataTableSort | null;
  onSortChange?: (sort: DataTableSort | null) => void;
  selectedIds?: ReadonlySet<string>;
  /** Enables selection. Select-all changes only the current page. */
  onSelectionChange?: (ids: Set<string>) => void;
  activeRowId?: string | null;
  onRowClick?: (row: T) => void;
  pagination?: DataTablePagination;
  loading?: boolean;
  emptyState?: ReactNode;
}

export function DataTable<T>({
  label = "Data",
  columns,
  rows,
  getRowId,
  sort,
  onSortChange,
  selectedIds,
  onSelectionChange,
  activeRowId,
  onRowClick,
  pagination,
  loading,
  emptyState,
  xstyle,
}: DataTableProps<T>) {
  const viewport = useRef<HTMLDivElement>(null);
  const [hidden, setHidden] = useState(() => new Set<string>());
  const [localSort, setLocalSort] = useState<DataTableSort | null>(null);
  const [localSelection, setLocalSelection] = useState(() => new Set<string>());
  const order = sort === undefined ? localSort : sort;
  const selected = selectedIds ?? localSelection;
  const compare = columns.find((column) => column.id === order?.column)?.compare;
  const page =
    order && compare ? [...rows].sort((a, b) => (order.direction === "asc" ? compare(a, b) : compare(b, a))) : rows;
  const ids = page.map(getRowId);
  const count = ids.filter((id) => selected.has(id)).length;
  const visible = columns.filter((column) => !hidden.has(column.id));
  // A schema change can remove all previously visible columns.
  const shown = visible.length ? visible : columns;
  const span = shown.length + (onSelectionChange ? 1 : 0);

  function changeSort(column: string) {
    const next: DataTableSort | null =
      order?.column !== column
        ? { column, direction: "asc" }
        : order.direction === "asc"
          ? { column, direction: "desc" }
          : null;
    viewport.current?.scrollTo({ top: 0 });
    if (sort === undefined) setLocalSort(next);
    onSortChange?.(next);
  }

  function changePage(navigate: () => void) {
    viewport.current?.scrollTo({ top: 0 });
    navigate();
  }

  function select(keys: string[], checked: boolean) {
    const next = new Set(selected);
    for (const key of keys) {
      if (checked) next.add(key);
      else next.delete(key);
    }
    if (!selectedIds) setLocalSelection(next);
    onSelectionChange?.(next);
  }

  return (
    <div {...stylex.props(styles.root, xstyle)}>
      {columns.length > 1 && (
        <div {...stylex.props(styles.toolbar)}>
          {selected.size > 0 && <span>{selected.size} selected</span>}
          <Menu>
            <MenuTrigger render={<Button size="sm" variant="ghost" icon={<Columns3 size={14} />} />}>
              Columns
            </MenuTrigger>
            <MenuContent align="end">
              {columns.map((column) => (
                <MenuCheckboxItem
                  key={column.id}
                  checked={shown.includes(column)}
                  disabled={shown.length === 1 && shown[0] === column}
                  onCheckedChange={(checked) => {
                    const next = new Set(visible.length ? hidden : []);
                    if (checked) next.delete(column.id);
                    else next.add(column.id);
                    setHidden(next);
                  }}
                >
                  {column.header}
                </MenuCheckboxItem>
              ))}
            </MenuContent>
          </Menu>
        </div>
      )}
      <div ref={viewport} {...stylex.props(styles.scroll)}>
        <table aria-label={label} aria-busy={loading} {...stylex.props(styles.table)}>
          <thead>
            <tr>
              {onSelectionChange && (
                <th scope="col" {...stylex.props(styles.cell, styles.heading, styles.check)}>
                  <Checkbox
                    aria-label="Select all rows on this page"
                    disabled={loading || !ids.length}
                    checked={count > 0 && count === ids.length}
                    indeterminate={count > 0 && count < ids.length}
                    onCheckedChange={(checked) => select(ids, checked)}
                  />
                </th>
              )}
              {shown.map((column) => {
                const direction = order?.column === column.id ? order.direction : null;
                const Icon = direction === "asc" ? ArrowUp : direction === "desc" ? ArrowDown : ArrowUpDown;
                return (
                  <th
                    key={column.id}
                    scope="col"
                    aria-sort={direction === "asc" ? "ascending" : direction === "desc" ? "descending" : undefined}
                    {...stylex.props(
                      styles.cell,
                      styles.heading,
                      column.align === "right" && styles.right,
                      column.width != null && dynamic.width(cssLength(column.width)),
                    )}
                  >
                    {column.compare || (column.sortable && onSortChange) ? (
                      <Button
                        size="sm"
                        variant="ghost"
                        xstyle={[styles.sort, direction && styles.sorted]}
                        onClick={() => changeSort(column.id)}
                      >
                        {column.header}
                        <Icon size={12} />
                      </Button>
                    ) : (
                      column.header
                    )}
                  </th>
                );
              })}
            </tr>
          </thead>
          <tbody>
            {loading ? (
              Array.from({ length: 5 }, (_, i) => (
                <tr key={i} aria-hidden>
                  {Array.from({ length: span }, (_, j) => (
                    <td key={j} {...stylex.props(styles.cell)}>
                      <div {...stylex.props(styles.skeleton)} />
                    </td>
                  ))}
                </tr>
              ))
            ) : page.length === 0 ? (
              <tr>
                <td colSpan={span}>{emptyState ?? <EmptyState title="No rows" />}</td>
              </tr>
            ) : (
              page.map((row, index) => {
                const id = ids[index]!;
                const checked = selected.has(id);
                return (
                  <tr
                    key={id}
                    aria-selected={onSelectionChange ? checked : undefined}
                    aria-current={activeRowId === id || undefined}
                    tabIndex={onRowClick ? 0 : undefined}
                    onClick={
                      onRowClick &&
                      ((event) => {
                        const target = event.target as Element;
                        // Nested controls and their portalled popups own their clicks.
                        if (!event.currentTarget.contains(target) || event.defaultPrevented) return;
                        if (
                          target.closest(
                            "button,a,input,select,textarea,label,[role=button],[role=checkbox],[role=switch],[contenteditable]",
                          )
                        )
                          return;
                        onRowClick(row);
                      })
                    }
                    onKeyDown={
                      onRowClick &&
                      ((event) => {
                        if (event.target === event.currentTarget && (event.key === "Enter" || event.key === " ")) {
                          event.preventDefault();
                          onRowClick(row);
                        }
                      })
                    }
                    {...stylex.props(
                      styles.row,
                      onRowClick && styles.clickable,
                      checked && styles.selected,
                      activeRowId === id && styles.active,
                    )}
                  >
                    {onSelectionChange && (
                      <td {...stylex.props(styles.cell, styles.check)} onClick={(event) => event.stopPropagation()}>
                        <Checkbox
                          aria-label={`Select ${id}`}
                          checked={checked}
                          onCheckedChange={(value) => select([id], value)}
                        />
                      </td>
                    )}
                    {shown.map((column) => (
                      <td key={column.id} {...stylex.props(styles.cell, column.align === "right" && styles.right)}>
                        {column.cell(row)}
                      </td>
                    ))}
                  </tr>
                );
              })
            )}
          </tbody>
        </table>
      </div>
      {pagination && (
        <div {...stylex.props(styles.toolbar, styles.pagination)}>
          <span aria-live="polite" {...stylex.props(styles.summary)}>
            {pagination.summary}
          </span>
          <Button
            size="sm"
            iconOnly
            aria-label="Previous page"
            disabled={loading || !pagination.hasPrev}
            onClick={() => changePage(pagination.onPrev)}
          >
            <ChevronLeft size={14} />
          </Button>
          <Button
            size="sm"
            iconOnly
            aria-label="Next page"
            disabled={loading || !pagination.hasNext}
            onClick={() => changePage(pagination.onNext)}
          >
            <ChevronRight size={14} />
          </Button>
        </div>
      )}
    </div>
  );
}

const dynamic = stylex.create({ width: (width: string) => ({ width }) });

const styles = stylex.create({
  root: {
    display: "flex",
    flexDirection: "column",
    minWidth: 0,
    minHeight: 0,
    maxHeight: "100%",
    backgroundColor: color.panel,
    color: color.textSecondary,
    fontFamily: font.sans,
    fontSize: text.sm,
    fontVariantNumeric: "tabular-nums",
  },
  toolbar: {
    display: "flex",
    alignItems: "center",
    justifyContent: "flex-end",
    flexShrink: 0,
    gap: 8,
    padding: "6px 10px",
    color: color.textMuted,
    fontSize: text.xs,
    boxShadow: `inset 0 -1px ${color.border}`,
  },
  scroll: { overflow: "auto", flexGrow: 1, maxHeight: "65dvh" },
  table: { width: "100%", borderCollapse: "separate", borderSpacing: 0 },
  cell: {
    height: 36,
    padding: "6px 12px",
    textAlign: "left",
    verticalAlign: "middle",
    whiteSpace: "nowrap",
    boxShadow: `inset 0 -1px ${color.border}`,
  },
  heading: {
    position: "sticky",
    top: 0,
    zIndex: 1,
    height: 32,
    backgroundColor: color.sunken,
    color: color.textMuted,
    fontWeight: 500,
    fontSize: text.xs,
  },
  check: { width: 36, paddingRight: 6 },
  right: { textAlign: "right" },
  sort: { marginInline: -6, paddingInline: 6, fontSize: text.xs },
  sorted: { color: color.accentFg },
  row: { backgroundColor: { default: "transparent", ":hover": color.hover }, scrollMarginTop: 32 },
  clickable: { cursor: "pointer", outlineColor: color.borderFocus, outlineOffset: -2 },
  selected: { backgroundColor: { default: color.selected, ":hover": color.accentSoft } },
  active: { boxShadow: `inset 2px 0 ${color.accent}`, backgroundColor: color.active },
  skeleton: { width: "70%", height: 10, borderRadius: radius.xs, backgroundColor: color.active },
  pagination: { padding: "9px 12px", boxShadow: `inset 0 1px ${color.border}` },
  summary: { marginRight: "auto" },
});
