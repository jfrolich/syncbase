import { afterAll, expect, mock, test } from "bun:test";
import { renderToStaticMarkup } from "react-dom/server";
import type { DataTableProps } from "../src/index.ts";

// Bun runs JSX without the Vite StyleX transform. Only stub the styling boundary;
// the markup, accessibility attributes and field state come from React and Base UI.
const stylex = { ...(await import("@stylexjs/stylex")) };
mock.module("@stylexjs/stylex", () => ({
  create: (styles: object) => styles,
  defineVars: () => ({}),
  createTheme: () => ({}),
  keyframes: () => "",
  props: () => ({}),
}));
afterAll(() => {
  mock.module("@stylexjs/stylex", () => stylex);
});

const { Alert, Badge, Checkbox, CodeBlock, DataTable, StatCard, Switch } = await import("../src/index.ts");

const table: DataTableProps<{ name: string; rows: number }> = {
  columns: [
    { id: "name", header: "Model", cell: (row) => row.name, sortable: true },
    { id: "rows", header: "Rows", cell: (row) => row.rows, compare: (a, b) => a.rows - b.rows },
  ],
  rows: [
    { name: "Invoices", rows: 12 },
    { name: "Orders", rows: 2 },
  ],
  getRowId: (row) => row.name,
};

test("numeric sort leaves the source intact and server sort preserves cursor order", () => {
  const local = renderToStaticMarkup(<DataTable {...table} sort={{ column: "rows", direction: "asc" }} />);
  expect(local).toContain('aria-sort="ascending"');
  expect(local).toMatch(/Orders.*Invoices/);
  const server = renderToStaticMarkup(
    <DataTable {...table} sort={{ column: "name", direction: "desc" }} onSortChange={() => {}} />,
  );
  expect(server).toContain('aria-sort="descending"');
  expect(server).toMatch(/Invoices.*Orders/);
});

test("select-all uses page membership, not the global selection count or active row", () => {
  const markup = renderToStaticMarkup(
    <DataTable
      {...table}
      activeRowId="Invoices"
      selectedIds={new Set(["Orders", "Elsewhere"])}
      onSelectionChange={() => {}}
    />,
  );
  expect(markup).toMatch(/<thead>.*aria-checked="mixed".*<\/thead>/);
  expect(markup).toMatch(/<tr[^>]*aria-selected="false"[^>]*aria-current="true"/);
  expect(markup).toContain('aria-selected="true"');
});

test("loading replaces stale rows, disables pagination and takes precedence over empty state", () => {
  const pagination = { hasPrev: true, hasNext: true, onPrev() {}, onNext() {}, summary: "1–2" };
  const markup = renderToStaticMarkup(<DataTable {...table} loading pagination={pagination} />);
  expect(markup).toContain('aria-busy="true"');
  expect(markup).not.toContain("Invoices");
  expect(markup.match(/<button[^>]+disabled/g)).toHaveLength(2);
  expect(renderToStaticMarkup(<DataTable {...table} rows={[]} loading />)).not.toContain("No rows");
  expect(renderToStaticMarkup(<DataTable {...table} rows={[]} />)).toContain("No rows");
});

test("switch and mixed checkbox expose their state and descriptions", () => {
  const markup = renderToStaticMarkup(
    <>
      <Switch defaultChecked label="Live" description="Stream changes" />
      <Checkbox indeterminate label="Select models" />
    </>,
  );
  expect(markup).toContain('role="switch"');
  expect(markup).toContain('aria-checked="true"');
  expect(markup).toContain("aria-describedby=");
  expect(markup).toContain("Stream changes");
  expect(markup).toContain('aria-checked="mixed"');
  expect(markup).toContain("Select models");
});

test("code keeps blank lines, escapes markup and separates the gutter from source", () => {
  const markup = renderToStaticMarkup(<CodeBlock code={"<tag>\n\n&"} language="xml" lineNumbers />);
  expect(markup).toContain("1\n2\n3</span><code>&lt;tag&gt;\n\n&amp;</code>");
  expect(markup).toContain('aria-label="Copy code"');
});

test("KPI slots retain zero and danger alerts announce the recovery action", () => {
  const markup = renderToStaticMarkup(
    <>
      <StatCard label="Records" value={0} delta={<Badge>Stable</Badge>} meta={0} />
      <Alert tone="danger" title="Unavailable" action={<button>Retry</button>} />
    </>,
  );
  expect(markup).toMatch(/Records.*>0<.*Stable.*>0</);
  expect(markup).toMatch(/role="alert".*Unavailable.*Retry/);
});
