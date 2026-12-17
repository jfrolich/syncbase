import * as stylex from "@stylexjs/stylex";
import {
  Badge,
  Button,
  EmptyState,
  Select,
  TextInput,
  type DataTableColumn,
  type DataTablePagination,
} from "@syncbase/ui";
import { Plus, X } from "lucide-react";
import type { ScalarValue } from "@syncbase/client";
import type { FieldSchema, FilterExpr, ModelSchema, QueryCursor, QueryResult, SortField } from "../../shared/types.ts";
import { ui } from "./common.tsx";

const operators = ["eq", "ne", "gt", "gte", "lt", "lte", "in", "text"] as const;
export interface Clause {
  field: string;
  operator: (typeof operators)[number];
  input: string;
}
export const options = <T extends string>(values: readonly T[]) => values.map((value) => ({ value, label: value }));
export const scalarFields = (model: ModelSchema) =>
  model.fields.filter((f) => f.fieldType !== "crdt" && f.fieldType !== "bytes").map((f) => f.name);

export function parseValue(type: FieldSchema["fieldType"], input: string): ScalarValue {
  if (type === "string") return input;
  if (type === "number") {
    if (!input.trim() || !Number.isFinite(Number(input))) throw Error("Enter a finite number.");
    return Number(input);
  }
  if (type === "boolean") {
    if (!["true", "false"].includes(input)) throw Error("Enter true or false.");
    return input === "true";
  }
  if (type === "bytes") {
    const hex = input.replace(/\s/g, "");
    if (!/^(?:[\da-f]{2})*$/i.test(hex)) throw Error("Enter pairs of hexadecimal digits.");
    return { __u8: hex.match(/../g)?.map((s) => parseInt(s, 16)) ?? [] };
  }
  try {
    return JSON.parse(input);
  } catch {
    throw Error("Enter valid JSON.");
  }
}

export function filterFor(model: ModelSchema, filters: Clause[], search = ""): FilterExpr | undefined {
  const clauses = filters.map(({ field, operator, input }): FilterExpr => {
    if (operator === "text") return { type: "text", field, query: input };
    const type = model.fields.find((f) => f.name === field)?.fieldType ?? "string";
    if (operator === "in") {
      const values = input.trim().startsWith("[")
        ? parseValue("json", input)
        : input.split(",").map((s) => parseValue(type, s.trim()));
      if (!Array.isArray(values)) throw Error("Enter a list of values.");
      return { type: "in", field, values: values as ScalarValue[] };
    }
    const value = parseValue(type, input);
    return operator === "eq" || operator === "ne"
      ? { type: operator, field, value }
      : { type: "range", field, [operator]: value };
  });
  if (search.trim()) {
    const field = model.fields.find((f) => f.fullText);
    clauses.push(
      field
        ? { type: "text", field: field.name, query: search.trim(), prefix: true }
        : { type: "eq", field: "_id", value: search.trim() },
    );
  }
  return clauses.length > 1 ? { type: "and", clauses } : clauses[0];
}

export function clausesFor(model: ModelSchema, filter?: FilterExpr | null): Clause[] {
  if (!filter || filter.type === "all") return [];
  if (filter.type === "and") return filter.clauses.flatMap((item) => clausesFor(model, item));
  function format(field: string, value: unknown) {
    const type = model.fields.find((f) => f.name === field)?.fieldType ?? "string";
    if (type === "json") return JSON.stringify(value);
    if (typeof value !== type) throw Error("Edit this filter in JSON mode to preserve its value type.");
    return String(value);
  }
  if (filter.type === "in") return [{ field: filter.field, operator: "in", input: JSON.stringify(filter.values) }];
  if (filter.type === "text" && filter.field && !filter.prefix)
    return [{ field: filter.field, operator: "text", input: filter.query }];
  if (filter.type === "eq" || filter.type === "ne")
    return [{ field: filter.field, operator: filter.type, input: format(filter.field, filter.value) }];
  if (filter.type === "range")
    return (["gt", "gte", "lt", "lte"] as const).flatMap((operator) => {
      const value = filter[operator];
      return value === undefined ? [] : [{ field: filter.field, operator, input: format(filter.field, value) }];
    });
  throw Error("This filter uses advanced options. Edit it in JSON mode.");
}

export function QueryControls({
  model,
  filters,
  sort,
  onFilter,
  onSort,
}: {
  model: ModelSchema;
  filters: Clause[];
  sort: readonly SortField[];
  onFilter: (value: Clause[]) => void;
  onSort: (value: SortField[]) => void;
}) {
  const fields = ["_id", ...scalarFields(model)];
  const available = fields.filter((f) => !sort.some((s) => s.field === f));
  return (
    <div {...stylex.props(ui.stack, ui.tight)}>
      {filters.map((clause, i) => {
        const update = (patch: Partial<Clause>) => onFilter(filters.map((c, n) => (n === i ? { ...c, ...patch } : c)));
        return (
          <div key={i} {...stylex.props(ui.row, ui.wrap)}>
            <span {...stylex.props(styles.prefix, ui.muted)}>{i ? "And" : "Where"}</span>
            <Select
              label="Filter field"
              appearance="field"
              xstyle={styles.field}
              options={options(fields)}
              value={clause.field}
              onValueChange={(field) => update({ field })}
            />
            <Select
              label="Operator"
              appearance="field"
              xstyle={styles.op}
              options={options(operators)}
              value={clause.operator}
              onValueChange={(operator) => update({ operator })}
            />
            <TextInput
              aria-label="Filter value"
              xstyle={styles.value}
              value={clause.input}
              placeholder={
                clause.operator === "in"
                  ? "Comma-separated or JSON list"
                  : (model.fields.find((f) => f.name === clause.field)?.fieldType ?? "Row ID")
              }
              onChange={(e) => update({ input: e.target.value })}
            />
            <Button
              iconOnly
              variant="ghost"
              aria-label="Remove filter"
              onClick={() => onFilter(filters.filter((_, n) => i !== n))}
            >
              <X size={14} />
            </Button>
          </div>
        );
      })}
      {sort.map((item, i) => {
        const update = (patch: Partial<SortField>) => onSort(sort.map((c, n) => (n === i ? { ...c, ...patch } : c)));
        return (
          <div key={i} {...stylex.props(ui.row, ui.wrap)}>
            <span {...stylex.props(styles.prefix, ui.muted)}>{i ? "Then" : "Order by"}</span>
            <Select
              label="Order by"
              appearance="field"
              xstyle={styles.field}
              options={options([item.field, ...available])}
              value={item.field}
              onValueChange={(field) => update({ field })}
            />
            <Select
              label="Direction"
              appearance="field"
              xstyle={styles.op}
              options={options(["asc", "desc"] as const)}
              value={item.direction ?? "asc"}
              onValueChange={(direction) => update({ direction })}
            />
            <Button
              iconOnly
              variant="ghost"
              aria-label="Remove order"
              onClick={() => onSort(sort.filter((_, n) => i !== n))}
            >
              <X size={14} />
            </Button>
          </div>
        );
      })}
      <div {...stylex.props(ui.row, ui.wrap)}>
        <Button
          size="sm"
          icon={<Plus size={13} />}
          onClick={() => onFilter([...filters, { field: fields[1] ?? "_id", operator: "eq", input: "" }])}
        >
          Add filter
        </Button>
        <Button
          size="sm"
          icon={<Plus size={13} />}
          disabled={!available.length}
          onClick={() => onSort([...sort, { field: available[0]!, direction: "asc" }])}
        >
          Add sort
        </Button>
      </div>
    </div>
  );
}

export function byteArray(value: unknown) {
  return value instanceof Uint8Array ? value : (value as { __u8?: number[] })?.__u8;
}
export function bytePreview(value: unknown) {
  const raw = byteArray(value);
  if (!raw) return "—";
  return `${raw.length} B · ${Array.from(raw.slice(0, 12), (n) => n.toString(16).padStart(2, "0")).join(" ")}${raw.length > 12 ? "…" : ""}`;
}

export function cell(value: unknown, field?: FieldSchema) {
  if (field?.fieldType === "crdt")
    return (
      <Badge mono tone="accent">
        {field.crdtCodec}
      </Badge>
    );
  if (value == null) return <span {...stylex.props(ui.muted)}>{value === null ? "null" : "—"}</span>;
  if (typeof value === "boolean") return <Badge tone={value ? "success" : "neutral"}>{String(value)}</Badge>;
  const label =
    field?.fieldType === "bytes"
      ? bytePreview(value)
      : typeof value === "object"
        ? JSON.stringify(value)
        : String(value);
  return (
    <div title={label} {...stylex.props(styles.cell, ui.clip, typeof value !== "string" && ui.mono)}>
      {label}
    </div>
  );
}

export function columns(
  model: ModelSchema,
  select?: readonly string[] | null,
): DataTableColumn<QueryResult["hits"][number]>[] {
  const fields = model.fields.filter((f) => !select || select.includes(f.name));
  const result: DataTableColumn<QueryResult["hits"][number]>[] = [
    {
      id: "_id",
      header: "Row ID",
      sortable: true,
      cell: (h) => (
        <div {...stylex.props(ui.clip, ui.mono, styles.id)} title={h.id}>
          {h.id}
        </div>
      ),
    },
  ];
  for (const f of fields)
    result.push({
      id: f.name,
      header: f.name,
      sortable: f.fieldType !== "crdt",
      cell: (h) => cell(h.fields[f.name], f),
    });
  if (!select)
    result.push({
      id: "_groups",
      header: "Sync groups",
      cell: (h) => (
        <div {...stylex.props(ui.row)}>
          {h.row?.syncGroups.length ? (
            h.row.syncGroups.map((g) => (
              <Badge key={g} mono>
                {g}
              </Badge>
            ))
          ) : (
            <span {...stylex.props(ui.muted)}>Public</span>
          )}
        </div>
      ),
    });
  return result;
}
export function pagination(
  data: QueryResult | undefined,
  cursors: QueryCursor[],
  change: (stack: QueryCursor[]) => void,
): DataTablePagination {
  return {
    summary: `Page ${cursors.length + 1} · ${data?.hits.length ?? 0}${data?.total != null ? ` of ${data.total}` : ""} rows`,
    hasPrev: !!cursors.length,
    hasNext: !!(data?.hasNext && data.nextCursor),
    onPrev: () => change(cursors.slice(0, -1)),
    onNext: () => {
      if (data?.nextCursor) change([...cursors, data.nextCursor]);
    },
  };
}
export function NoModels({ connect }: { connect: () => void }) {
  return (
    <EmptyState
      title="No models yet"
      description="Connect your coding agent to provision a schema."
      action={
        <Button variant="primary" onClick={connect}>
          Connect Agent
        </Button>
      }
    />
  );
}
const styles = stylex.create({
  field: { width: 142, maxWidth: "100%" },
  op: { width: 84 },
  value: { flex: "1 1 125px" },
  prefix: { width: 56 },
  cell: { maxWidth: 280 },
  id: { maxWidth: 168 },
});
