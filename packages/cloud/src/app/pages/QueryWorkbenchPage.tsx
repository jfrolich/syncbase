import * as stylex from "@stylexjs/stylex";
import {
  Badge,
  Button,
  Card,
  CardBody,
  CardHeader,
  Checkbox,
  CodeBlock,
  CodeEditor,
  DataTable,
  EmptyState,
  Field,
  FieldLabel,
  Menu,
  MenuContent,
  MenuGroup,
  MenuItem,
  MenuLabel,
  MenuSeparator,
  MenuTrigger,
  SegmentedControl,
  Select,
  Spinner,
  StatCard,
  Switch,
  Tabs,
  TextInput,
  useToast,
} from "@syncbase/ui";
import { Bookmark, ChevronDown, GitBranch, Play, Plus, Sigma, SquareTerminal, X } from "lucide-react";
import { useState } from "react";
import type {
  AggregateResult,
  AggregateSpec,
  ExplainReport,
  ModelSchema,
  QueryCursor,
  QueryResult,
  QuerySpec,
} from "../../shared/types.ts";
import { api } from "../api.ts";
import type { ConsolePageProps } from "../context.ts";
import { bytes, message, Modal, Status, ui } from "../lib/common.tsx";
import {
  cell,
  type Clause,
  clausesFor,
  columns,
  filterFor,
  NoModels,
  options,
  pagination,
  QueryControls,
  scalarFields,
} from "../lib/query.tsx";

const count: AggregateSpec = { measures: [{ name: "rows", kind: "countAll" }] };
const json = (value: unknown) => JSON.stringify(value, null, 2);
type Snippet = { name: string; spec: QuerySpec };
type Output = { spec: QuerySpec; result: QueryResult | AggregateResult; cursors: QueryCursor[]; ms: number };

function saved(key: string): Snippet[] {
  try {
    const entries = JSON.parse(localStorage.getItem(key) ?? "[]");
    return Array.isArray(entries) ? entries : [];
  } catch {
    return [];
  }
}

export function QueryWorkbenchPage(page: ConsolePageProps) {
  const model = page.schema.models[page.selectedModel ?? ""] ?? Object.values(page.schema.models)[0];
  if (!model) return <NoModels connect={page.onOpenConnect} />;
  return <Workbench key={`${page.workspaceId}/${model.name}`} model={model} page={page} />;
}

function Workbench({ page, model }: { page: ConsolePageProps; model: ModelSchema }) {
  const { project, workspaceId } = page;
  const storage = `syncbase:snippets:${project.id}`;
  const [snippets, setSnippets] = useState(() => saved(storage));
  const [saving, setSaving] = useState<QuerySpec>();
  const [name, setName] = useState("");
  const toast = useToast();
  const [spec, setSpec] = useState<QuerySpec>({ model: model.name, limit: 50 });
  const [filters, setFilters] = useState<Clause[]>([]);
  const [source, setSource] = useState<string | null>(null);
  const [error, setError] = useState("");
  const [busy, setBusy] = useState(false);
  const [output, setOutput] = useState<Output>();
  const [plan, setPlan] = useState<{ report: ExplainReport; ms: number }>();
  const [tab, setTab] = useState<"results" | "raw" | "plan">("results");
  const text = model.fields.find((f) => f.fullText);
  const starters: Snippet[] = [
    { name: "First 50 rows", spec: { model: model.name, limit: 50 } },
    { name: "Count all rows", spec: { model: model.name, aggregate: count } },
  ];
  if (text)
    starters.push({
      name: `Search ${text.name}`,
      spec: { model: model.name, filter: { type: "text", field: text.name, query: "example" }, limit: 25 },
    });

  function current(): QuerySpec {
    if (source !== null) {
      const parsed: QuerySpec = JSON.parse(source);
      if (parsed?.model !== model.name) throw Error(`Select the model above or use "model": "${model.name}".`);
      return parsed;
    }
    if (spec.limit != null && (!Number.isInteger(spec.limit) || spec.limit < 1 || spec.limit > 100000))
      throw Error("Enter a limit between 1 and 100,000.");
    return { ...spec, filter: filterFor(model, filters) };
  }
  function withSpec(apply: (input: QuerySpec) => void) {
    setError("");
    try {
      apply(current());
    } catch (e) {
      setError(message(e));
    }
  }
  function visual(input: QuerySpec) {
    const clauses = clausesFor(model, input.filter);
    const aggregate = input.aggregate;
    if (
      input.sort?.some((s) => typeof s.field !== "string") ||
      (aggregate &&
        (!Array.isArray(aggregate.measures) ||
          aggregate.measures.some((m) => typeof m?.name !== "string" || typeof m.kind !== "string") ||
          aggregate.groups?.some((g) => g.form !== "value")))
    )
      throw Error("Edit this query in JSON mode.");
    setSpec(input);
    setFilters(clauses);
    setSource(null);
  }
  function save() {
    if (!saving) return;
    const next = [
      ...snippets.filter((s) => s.name !== name.trim() || s.spec.model !== model.name),
      { name: name.trim(), spec: saving },
    ];
    try {
      localStorage.setItem(storage, JSON.stringify(next));
      setSnippets(next);
      setSaving(undefined);
      setName("");
      toast({ title: "Snippet saved", tone: "success" });
    } catch {
      toast({ title: "Could not save to browser storage", tone: "danger" });
    }
  }
  async function execute(kind: "query" | "aggregate" | "explain", input: QuerySpec, cursors: QueryCursor[] = []) {
    setBusy(true);
    setError("");
    const start = performance.now();
    const elapsed = () => Math.round(performance.now() - start);
    try {
      const { aggregate, ...rows } = input;
      const grouped = { model: input.model, filter: input.filter, aggregate: aggregate ?? count };
      if (kind === "explain") {
        const report = await api.explain(project.id, workspaceId, { ...(aggregate ? grouped : rows), analyze: true });
        setPlan({ report, ms: elapsed() });
        setTab("plan");
      } else {
        const result =
          kind === "aggregate"
            ? await api.aggregate(project.id, workspaceId, grouped)
            : await api.query(
                project.id,
                workspaceId,
                cursors.length ? { ...rows, after: cursors.at(-1), offset: undefined } : rows,
              );
        setOutput({ spec: input, result, cursors, ms: elapsed() });
        setTab("results");
      }
    } catch (e) {
      setError(message(e));
    } finally {
      setBusy(false);
    }
  }
  const result = output?.result;
  const savedForModel = snippets.filter((s) => s.spec?.model === model.name);
  return (
    <div {...stylex.props(ui.page)}>
      <div {...stylex.props(ui.stack)}>
        <div {...stylex.props(ui.row, ui.wrap)}>
          <Select
            label="Model"
            appearance="field"
            xstyle={styles.picker}
            value={model.name}
            onValueChange={page.onSelectModel}
            options={options(Object.keys(page.schema.models))}
          />
          <SegmentedControl
            label="Query mode"
            value={source === null ? "visual" : "json"}
            onValueChange={(mode) => withSpec((input) => (mode === "json" ? setSource(json(input)) : visual(input)))}
            options={[
              { value: "visual", label: "Visual Builder" },
              { value: "json", label: "JSON QuerySpec" },
            ]}
          />
          <span {...stylex.props(ui.grow)} />
          <Menu>
            <MenuTrigger render={<Button icon={<Bookmark size={14} />} />}>
              Saved snippets <ChevronDown size={13} />
            </MenuTrigger>
            <MenuContent align="end">
              <MenuItem onClick={() => withSpec(setSaving)} icon={<Plus size={14} />}>
                Save current query
              </MenuItem>
              <MenuSeparator />
              {[
                { label: "Starters", items: starters },
                { label: `Saved · ${model.name}`, items: savedForModel },
              ].map(
                (group) =>
                  group.items.length > 0 && (
                    <MenuGroup key={group.label}>
                      <MenuLabel>{group.label}</MenuLabel>
                      {group.items.map((s) => (
                        <MenuItem
                          key={s.name}
                          onClick={() => {
                            setSource(json(s.spec));
                            setError("");
                          }}
                        >
                          {s.name}
                        </MenuItem>
                      ))}
                    </MenuGroup>
                  ),
              )}
            </MenuContent>
          </Menu>
        </div>
        <Card>
          <CardBody xstyle={ui.stack}>
            {source !== null ? (
              <CodeEditor
                aria-label="JSON QuerySpec"
                language="json"
                rows={11}
                value={source}
                onValueChange={setSource}
              />
            ) : (
              <>
                <div {...stylex.props(ui.row, ui.wrap)}>
                  <strong>From</strong>
                  <Badge mono tone="accent">
                    {model.name}
                  </Badge>
                  <span {...stylex.props(ui.muted)}>in {workspaceId}</span>
                  <span {...stylex.props(ui.grow)} />
                  <label {...stylex.props(ui.row)}>
                    Limit{" "}
                    <TextInput
                      xstyle={styles.limit}
                      type="number"
                      min={1}
                      max={100000}
                      value={spec.limit ?? ""}
                      placeholder="Default"
                      onChange={(e) => setSpec({ ...spec, limit: e.target.value ? Number(e.target.value) : undefined })}
                    />
                  </label>
                </div>
                <QueryControls
                  model={model}
                  filters={filters}
                  onFilter={(v) => {
                    setFilters(v);
                    setSpec({ ...spec, after: undefined });
                  }}
                  sort={spec.sort ?? []}
                  onSort={(sort) => setSpec({ ...spec, sort, after: undefined })}
                />
                <Switch
                  label="Aggregate"
                  size="sm"
                  checked={!!spec.aggregate}
                  onCheckedChange={(v) => setSpec({ ...spec, aggregate: v ? count : undefined })}
                />
                {spec.aggregate && (
                  <Measures
                    model={model}
                    value={spec.aggregate}
                    change={(aggregate) => setSpec({ ...spec, aggregate })}
                  />
                )}
              </>
            )}
            <div {...stylex.props(ui.row, ui.wrap)}>
              <Button
                variant="primary"
                disabled={busy}
                icon={<Play size={14} />}
                onClick={() => withSpec((input) => execute("query", input))}
              >
                Run query
              </Button>
              <Button
                disabled={busy}
                icon={<Sigma size={15} />}
                onClick={() => withSpec((input) => execute("aggregate", input))}
              >
                Run aggregate
              </Button>
              <Button
                disabled={busy}
                icon={<GitBranch size={14} />}
                onClick={() => withSpec((input) => execute("explain", input))}
              >
                Explain plan
              </Button>
              {busy && <Spinner />}
            </div>
            {error && <Status error={error} />}
          </CardBody>
        </Card>
        <Card>
          <CardHeader xstyle={ui.wrap}>
            <Tabs
              value={tab}
              onValueChange={setTab}
              tabs={[
                { value: "results", label: "Results" },
                { value: "raw", label: "Raw JSON" },
                { value: "plan", label: "Explain plan" },
              ]}
            />
            {tab === "plan"
              ? plan && <Badge>{plan.ms} ms</Badge>
              : output && (
                  <Badge tone="success">
                    {"hits" in output.result
                      ? `${output.result.hits.length} hits`
                      : `${output.result.groups.length} of ${output.result.totalGroups} groups`}{" "}
                    · {output.ms} ms
                  </Badge>
                )}
          </CardHeader>
          {tab === "plan" ? (
            plan ? (
              <Plan report={plan.report} />
            ) : (
              <EmptyState title="Run Explain plan to inspect the execution path" />
            )
          ) : !result || !output ? (
            <EmptyState
              icon={<SquareTerminal size={22} />}
              title="Run a query to see results"
              description="Run aggregate counts all matching rows unless you choose measures."
            />
          ) : tab === "raw" ? (
            <CardBody>
              <CodeBlock language="json" code={json(result)} />
            </CardBody>
          ) : "hits" in result ? (
            <DataTable
              label="Query hits"
              columns={columns(model, output.spec.select)}
              rows={result.hits}
              getRowId={(h) => h.id}
              loading={busy}
              pagination={pagination(result, output.cursors, (stack) => execute("query", output.spec, stack))}
            />
          ) : (
            <Groups result={result} />
          )}
        </Card>
        {saving && (
          <Modal title="Save snippet" close={() => setSaving(undefined)}>
            <Field>
              <FieldLabel>Snippet name</FieldLabel>
              <TextInput value={name} onChange={(e) => setName(e.target.value)} />
            </Field>
            <Button variant="primary" disabled={!name.trim()} onClick={save}>
              {savedForModel.some((s) => s.name === name.trim()) ? "Replace snippet" : "Save snippet"}
            </Button>
          </Modal>
        )}
      </div>
    </div>
  );
}

type Measure = AggregateSpec["measures"][number];
function Measures({
  model,
  value,
  change,
}: {
  model: ModelSchema;
  value: AggregateSpec;
  change: (value: AggregateSpec) => void;
}) {
  const fields = scalarFields(model);
  const groups = value.groups ?? [];
  const measures = value.measures;
  return (
    <div {...stylex.props(ui.stack, ui.soft, ui.pad, ui.border)}>
      <div {...stylex.props(ui.row, ui.wrap)}>
        <span {...stylex.props(ui.muted)}>Group by</span>
        {fields.map((field) => (
          <Checkbox
            key={field}
            label={field}
            checked={groups.some((g) => g.field === field)}
            onCheckedChange={(checked) =>
              change({
                ...value,
                groups: checked
                  ? [...groups, { name: field, field, form: "value" }]
                  : groups.filter((g) => g.field !== field),
              })
            }
          />
        ))}
      </div>
      {measures.map((m, i) => {
        const update = (patch: Partial<Measure>) =>
          change({ ...value, measures: measures.map((prev, n) => (n === i ? { ...prev, ...patch } : prev)) });
        return (
          <div key={i} {...stylex.props(ui.row, ui.wrap)}>
            <Select
              label="Measure"
              appearance="field"
              xstyle={styles.picker}
              options={[
                { value: "countAll", label: "count(*)" },
                ...options(["count", "sum", "avg", "min", "max"] as const),
              ]}
              value={m.kind}
              onValueChange={(kind) =>
                update({
                  kind,
                  field:
                    kind === "countAll"
                      ? undefined
                      : (model.fields.find((f) => f.fieldType === "number")?.name ?? fields[0] ?? "_id"),
                  name: `${kind}_${i + 1}`,
                })
              }
            />
            {m.kind !== "countAll" && (
              <Select
                label="Measure field"
                appearance="field"
                xstyle={styles.picker}
                options={options(["_id", ...fields])}
                value={m.field ?? "_id"}
                onValueChange={(field) => update({ field })}
              />
            )}
            as{" "}
            <TextInput
              aria-label="Measure name"
              xstyle={styles.picker}
              value={m.name}
              onChange={(e) => update({ name: e.target.value })}
            />
            <Button
              iconOnly
              variant="ghost"
              aria-label="Remove measure"
              disabled={measures.length === 1}
              onClick={() => change({ ...value, measures: measures.filter((_, n) => n !== i) })}
            >
              <X size={14} />
            </Button>
          </div>
        );
      })}
      <div>
        <Button
          size="sm"
          icon={<Plus size={13} />}
          onClick={() =>
            change({ ...value, measures: [...measures, { name: `rows_${measures.length + 1}`, kind: "countAll" }] })
          }
        >
          Add measure
        </Button>
      </div>
      <span {...stylex.props(ui.muted)}>Aggregates use all matching rows before row sorting and pagination.</span>
    </div>
  );
}

function Groups({ result }: { result: AggregateResult }) {
  const names = Object.keys(result.groups[0]?.columns ?? {});
  return (
    <DataTable<AggregateResult["groups"][number]>
      label="Aggregate groups"
      rows={result.groups}
      getRowId={(g) => JSON.stringify(g.columns)}
      columns={names.map((id) => ({ id, header: id, cell: (g) => cell(g.columns[id]) }))}
    />
  );
}

function Plan({ report }: { report: ExplainReport }) {
  const { io, counts } = report;
  return (
    <CardBody xstyle={ui.stack}>
      <div {...stylex.props(ui.row, ui.wrap)}>
        <Badge tone={report.done ? "success" : "warning"}>{report.done ? "Analyzed" : "Dry run"}</Badge>
        <strong>{report.model}</strong>
        <code {...stylex.props(ui.break)}>{report.selection}</code>
      </div>
      <div {...stylex.props(ui.stack, ui.tight, ui.break)}>
        <span>
          Index filter: <code>{report.filter}</code>
        </span>
        {report.scoreTerms.length > 0 && <span>Score terms: {report.scoreTerms.join(", ")}</span>}
        {!!report.residuals.length && <span>Row checks: {report.residuals.join("; ")}</span>}
      </div>
      <div {...stylex.props(styles.stats)}>
        <StatCard label="Segment footers read" value={io.segmentFooters} meta={`${io.dataBlocks} data blocks`} />
        <StatCard label="Index blocks" value={io.indexBlocks} meta={`${counts.sureDocs} confirmed matches`} />
        <StatCard label="Row reads" value={counts.rowsFetched} meta={`${counts.rowsMatched} matched`} />
        <StatCard label="Hot-tail overlay" value={counts.tailRows} meta={`${counts.rowsReturned} returned`} />
        <StatCard
          label="Cache hits"
          value={io.footerCacheHits + io.blockCacheHits}
          meta={`${io.requests} requests · ${bytes(io.bytes)}`}
        />
      </div>
      <span {...stylex.props(ui.muted)}>
        The Sync Engine reports footer reads and confirmed matches. It doesn’t report separate scanned or pruned segment
        counts or posting-list hits.
      </span>
      <CodeBlock language="ExplainReport" code={json(report)} />
    </CardBody>
  );
}
const styles = stylex.create({
  picker: { width: 156, maxWidth: "100%" },
  limit: { width: 96 },
  editor: { lineHeight: 1.6, padding: 12 },
  stats: { display: "grid", gridTemplateColumns: "repeat(auto-fit,minmax(145px,1fr))", gap: 10 },
});
