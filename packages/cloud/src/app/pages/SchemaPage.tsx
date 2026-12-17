import * as stylex from "@stylexjs/stylex";
import {
  Alert,
  Badge,
  Button,
  Card,
  CardBody,
  CardHeader,
  CodeBlock,
  CodeEditor,
  Collapsible,
  CollapsiblePanel,
  CollapsibleTrigger,
  EmptyState,
  Field,
  FieldDescription,
  FieldError,
  FieldLabel,
  Select,
  SplitPane,
  Switch,
  TextInput,
} from "@syncbase/ui";
import { color, radius } from "@syncbase/ui/tokens.stylex";
import { ArrowUpRight, Boxes, Code2, Lock, Plus, RotateCcw, Sparkles, Table2, Trash2 } from "lucide-react";
import { useLayoutEffect, useRef, useState } from "react";
import { diffSchema, identifier, parseSchema, type SchemaChange } from "../../shared/schema.ts";
import { formatSchemaTs, parseSchemaTs } from "../../shared/schema-ts.ts";
import type { FieldSchema, ModelSchema, PartitionConfig, SchemaDescriptor } from "../../shared/types.ts";
import { api, CloudApiError } from "../api.ts";
import type { ConsolePageProps } from "../context.ts";
import { CopyButton } from "../lib/common.tsx";
import { useControlResource, useControlSync } from "../lib/control-sync.tsx";
import {
  date,
  json,
  message,
  Modal,
  modelName,
  options,
  Page,
  PageTabs,
  s,
  Tags,
  useAction,
  useLoad,
  workspaceOptions,
} from "./part4/common.tsx";

const FIELD_TYPES = ["string", "number", "boolean", "json", "bytes", "crdt"] as const;
const LOAD_STRATEGIES = ["instant", "placeholder", "partial", "explicit"] as const;
const CRDT_CODECS = ["pn_counter", "lww_set", "fractional_order", "yrs"] as const;

type LoadStrategyOption = (typeof LOAD_STRATEGIES)[number];
type CrdtCodecOption = (typeof CRDT_CODECS)[number];

export function SchemaPage(props: ConsolePageProps) {
  const [tab, setTab] = useState("Visual Builder");
  const [tsDraft, setTsDraft] = useState<string>();
  const [builderDraft, setBuilderDraft] = useState<SchemaDescriptor>();
  const models = Object.values(props.schema.models);
  const model = props.schema.models[modelName(props)];

  function openInTs(draft: SchemaDescriptor) {
    setTsDraft(formatSchemaTs(draft, props.schemaVersion || 1));
    setTab("TypeScript Schema");
  }

  function openInBuilder(draft: SchemaDescriptor) {
    setBuilderDraft(draft);
    setTab("Visual Builder");
  }

  function applied() {
    setTsDraft(current => current === tsDraft ? undefined : current);
    setBuilderDraft(current => current === builderDraft ? undefined : current);
  }

  return (
    <Page
      title="Schema & Migrations"
      actions={
        <Badge mono>
          v{props.schemaVersion} · {models.length} models
        </Badge>
      }
    >
      <PageTabs
        labels={["Visual Builder", "TypeScript Schema", "Visualizer", "Models & Fields", "Versions & Migrations"]}
        value={tab}
        change={setTab}
      />
      {tab === "Visual Builder" ? (
        <VisualBuilder
          {...props}
          draft={builderDraft ?? props.schema}
          setDraft={setBuilderDraft}
          onOpenTs={openInTs}
          onApplied={applied}
        />
      ) : tab === "Versions & Migrations" ? (
        <History {...props} />
      ) : tab === "TypeScript Schema" ? (
        <Editor
          {...props}
          draft={tsDraft ?? formatSchemaTs(props.schema, props.schemaVersion || 1)}
          setDraft={setTsDraft}
          onOpenBuilder={openInBuilder}
          onApplied={applied}
        />
      ) : !model ? (
        <EmptyState
          icon={<Boxes />}
          title="No schema yet"
          description="Define models and fields in the Visual Builder or TypeScript Schema editor to visualize their relationships."
          action={
            <div {...stylex.props(s.row)}>
              <Button variant="primary" onClick={() => setTab("Visual Builder")}>
                Open Visual Builder
              </Button>
              <Button onClick={() => setTab("TypeScript Schema")}>TypeScript Schema</Button>
            </div>
          }
        />
      ) : tab === "Visualizer" ? (
        <Graph {...props} />
      ) : (
        <Card>
          <SplitPane
            sidebarWidth={210}
            sidebar={
              <CardBody xstyle={s.compact}>
                {models.map((m) => (
                  <Button
                    key={m.name}
                    icon={<Table2 size={14} />}
                    variant="ghost"
                    xstyle={[styles.item, model.name === m.name && s.active]}
                    onClick={() => props.onSelectModel(m.name)}
                  >
                    {m.name}
                  </Button>
                ))}
              </CardBody>
            }
          >
            <CardHeader xstyle={s.wrap}>
              <strong>{model.name}</strong>
              <Button size="sm" onClick={() => props.onNavigate("data", { model: model.name })}>
                Data Explorer <ArrowUpRight size={13} />
              </Button>
            </CardHeader>
            <CardBody xstyle={s.row}>
              <Badge>{model.loadStrategy}</Badge>Partition:{" "}
              <Badge mono>{partition(props.partitions, model.name)}</Badge>
            </CardBody>
            <Fields model={model} />
            <CardBody xstyle={s.row}>
              Allowed sync group prefixes{" "}
              {model.allowedSyncGroupPrefixes.length ? (
                <Tags values={model.allowedSyncGroupPrefixes} />
              ) : (
                <Badge>Unrestricted</Badge>
              )}
            </CardBody>
          </SplitPane>
        </Card>
      )}
    </Page>
  );
}

function validateIdentifier(value: string, existing: readonly string[], label: string): string | null {
  const trimmed = value.trim();
  if (!trimmed) return null;
  if (!identifier.safeParse(trimmed).success) {
    return `${label} must start with a letter and contain only letters, numbers, or underscores.`;
  }
  if (existing.includes(trimmed)) {
    return `${label} "${trimmed}" already exists.`;
  }
  return null;
}

function VisualBuilder(
  props: ConsolePageProps & {
    draft: SchemaDescriptor;
    setDraft: (value?: SchemaDescriptor) => void;
    onOpenTs: (draft: SchemaDescriptor) => void;
    onApplied: () => void;
  },
) {
  const { draft, setDraft } = props;
  const [activeName, setActiveName] = useState<string>(() => {
    const preferred = modelName(props);
    if (preferred && Object.hasOwn(draft.models, preferred)) return preferred;
    return Object.keys(draft.models)[0] ?? "";
  });
  const [creatingModel, setCreatingModel] = useState(false);
  const [newModelName, setNewModelName] = useState("");
  const [newModelStrategy, setNewModelStrategy] = useState<LoadStrategyOption>("instant");

  const [fieldName, setFieldName] = useState("");
  const [fieldType, setFieldType] = useState<FieldSchema["fieldType"]>("string");
  const [fieldNullable, setFieldNullable] = useState(false);
  const [fieldIndexed, setFieldIndexed] = useState(false);
  const [fieldFullText, setFieldFullText] = useState(false);
  const [fieldCrdtCodec, setFieldCrdtCodec] = useState<CrdtCodecOption>("pn_counter");

  const save = useAction();

  const draftModels = Object.values(draft.models);
  const activeModel = draft.models[activeName] ?? draftModels[0] ?? null;
  const publishedModel = activeModel ? props.schema.models[activeModel.name] : undefined;

  let preview: { parsed?: SchemaDescriptor; diff?: SchemaChange[]; error?: string };
  try {
    const parsed = parseSchema(draft);
    preview = { parsed, diff: diffSchema(props.schema, parsed) };
  } catch (e) {
    preview = { error: message(e) };
  }
  const diff = (save.error instanceof CloudApiError && save.error.diff) || preview.diff || [];
  const hasBreaking = diff.some((d) => d.breaking);

  const newModelError = validateIdentifier(newModelName, Object.keys(draft.models), "Model name");
  const newFieldError = activeModel
    ? validateIdentifier(
        fieldName,
        activeModel.fields.map((f) => f.name),
        "Field name",
      )
    : null;

  function updateDraft(updater: (next: SchemaDescriptor) => void) {
    save.clear();
    const next = structuredClone(draft);
    updater(next);
    setDraft(next);
  }

  function createModel() {
    const name = newModelName.trim();
    if (!name || newModelError) return;
    updateDraft((next) => {
      next.models[name] = {
        name,
        loadStrategy: newModelStrategy,
        fields: [],
        indexes: [],
        allowedSyncGroupPrefixes: [],
      };
    });
    setActiveName(name);
    setNewModelName("");
    setNewModelStrategy("instant");
    setCreatingModel(false);
  }

  function removeDraftModel(name: string) {
    if (Object.hasOwn(props.schema.models, name)) return;
    updateDraft((next) => {
      delete next.models[name];
    });
    const remaining = Object.keys(draft.models).filter((m) => m !== name);
    setActiveName(remaining[0] ?? "");
  }

  function addField() {
    if (!activeModel) return;
    const name = fieldName.trim();
    if (!name || newFieldError) return;
    const nextField: FieldSchema = {
      name,
      fieldType,
      indexed: fieldType === "crdt" ? false : fieldIndexed,
      lazy: fieldNullable,
      ...(fieldType === "string" && fieldFullText ? { fullText: true } : {}),
      ...(fieldType === "crdt" ? { crdtCodec: fieldCrdtCodec } : {}),
    };
    updateDraft((next) => {
      next.models[activeModel.name]?.fields.push(nextField);
    });
    setFieldName("");
    setFieldType("string");
    setFieldNullable(false);
    setFieldIndexed(false);
    setFieldFullText(false);
  }

  function updateFieldFlag(targetField: string, patch: Partial<Pick<FieldSchema, "indexed" | "fullText" | "lazy">>) {
    if (!activeModel) return;
    updateDraft((next) => {
      const target = next.models[activeModel.name]?.fields.find((f) => f.name === targetField);
      if (!target) return;
      if (patch.lazy !== undefined) target.lazy = patch.lazy;
      if (patch.indexed !== undefined) target.indexed = patch.indexed;
      if (patch.fullText !== undefined) {
        if (patch.fullText) target.fullText = true;
        else delete target.fullText;
      }
    });
  }

  function removeDraftField(targetField: string) {
    if (!activeModel) return;
    if (publishedModel?.fields.some((f) => f.name === targetField)) return;
    updateDraft((next) => {
      const m = next.models[activeModel.name];
      if (!m) return;
      m.fields = m.fields.filter((f) => f.name !== targetField);
    });
  }

  return (
    <div {...stylex.props(s.stack)}>
      <Card>
        <SplitPane
          sidebarWidth={236}
          sidebar={
            <CardBody xstyle={s.compact}>
              <div {...stylex.props(s.row, s.spread)}>
                <strong>Models</strong>
                <Button size="sm" variant="primary" icon={<Plus size={13} />} onClick={() => setCreatingModel(true)}>
                  New model
                </Button>
              </div>
              {draftModels.length === 0 ? (
                <p {...stylex.props(s.muted)}>No models yet. Click + New model to start designing your schema.</p>
              ) : (
                draftModels.map((m) => {
                  const isNew = !Object.hasOwn(props.schema.models, m.name);
                  return (
                    <Button
                      key={m.name}
                      icon={<Table2 size={14} />}
                      variant="ghost"
                      xstyle={[styles.item, activeModel?.name === m.name && s.active]}
                      onClick={() => {
                        setActiveName(m.name);
                        if (Object.hasOwn(props.schema.models, m.name)) props.onSelectModel(m.name);
                      }}
                    >
                      <span {...stylex.props(styles.field)}>{m.name}</span>
                      {isNew ? (
                        <Badge tone="success">New</Badge>
                      ) : (
                        <Badge mono>{m.fields.length}</Badge>
                      )}
                    </Button>
                  );
                })
              )}
            </CardBody>
          }
        >
          {!activeModel ? (
            <EmptyState
              icon={<Boxes />}
              title="Create your first model"
              description="Define models and fields visually. Additive changes publish online without downtime."
              action={
                <Button variant="primary" icon={<Plus size={14} />} onClick={() => setCreatingModel(true)}>
                  New model
                </Button>
              }
            />
          ) : (
            <div {...stylex.props(s.stack)}>
              <CardHeader xstyle={s.wrap}>
                <div {...stylex.props(s.row)}>
                  <Table2 size={15} />
                  <strong>{activeModel.name}</strong>
                  <Badge tone={publishedModel ? "neutral" : "success"}>{publishedModel ? "Published" : "Draft"}</Badge>
                </div>
                <div {...stylex.props(s.row)}>
                  <Select
                    label="Load strategy"
                    appearance="pill"
                    value={
                      LOAD_STRATEGIES.includes(activeModel.loadStrategy as LoadStrategyOption)
                        ? (activeModel.loadStrategy as LoadStrategyOption)
                        : "instant"
                    }
                    options={options(LOAD_STRATEGIES)}
                    onValueChange={(strategy) =>
                      updateDraft((next) => {
                        const m = next.models[activeModel.name];
                        if (m) m.loadStrategy = strategy;
                      })
                    }
                  />
                  {!publishedModel && (
                    <Button
                      size="sm"
                      variant="danger"
                      icon={<Trash2 size={13} />}
                      onClick={() => removeDraftModel(activeModel.name)}
                    >
                      Remove draft
                    </Button>
                  )}
                </div>
              </CardHeader>

              <CardBody xstyle={s.stack}>
                <div {...stylex.props(s.compact)}>
                  <strong>Fields ({activeModel.fields.length})</strong>
                  <span {...stylex.props(s.muted)}>
                    Additive changes apply online. Existing field types and deletions are locked to protect live data.
                  </span>
                </div>

                {activeModel.fields.length === 0 ? (
                  <p {...stylex.props(s.muted)}>No fields yet. Add fields to {activeModel.name} below.</p>
                ) : (
                  <div {...stylex.props(styles.fieldList)}>
                    {activeModel.fields.map((f) => {
                      const pub = publishedModel?.fields.find((pf) => pf.name === f.name);
                      const isPublished = !!pub;
                      const indexLocked = !!pub?.indexed;
                      const fullTextLocked = !!pub?.fullText;
                      return (
                        <div key={f.name} {...stylex.props(s.row, s.line, styles.fieldRow)}>
                          <div {...stylex.props(s.row, styles.fieldMeta)}>
                            <span {...stylex.props(s.mono)}>{f.name}</span>
                            <Badge mono>{f.crdtCodec ? `crdt · ${f.crdtCodec}` : f.fieldType}</Badge>
                            {!isPublished && <Badge tone="success">New</Badge>}
                          </div>
                          <div {...stylex.props(styles.fieldToggles)}>
                            <span {...stylex.props(styles.toggleSlot)}>
                              <Switch
                                size="sm"
                                label="Nullable"
                                checked={!!f.lazy}
                                onCheckedChange={(checked) => updateFieldFlag(f.name, { lazy: checked })}
                              />
                            </span>
                            <span {...stylex.props(styles.toggleSlot)}>
                              {f.fieldType !== "crdt" && (
                                <Switch
                                  size="sm"
                                  label="Indexed"
                                  checked={!!f.indexed}
                                  disabled={indexLocked}
                                  title={indexLocked ? "Removing an existing index is a breaking change" : undefined}
                                  onCheckedChange={(checked) => updateFieldFlag(f.name, { indexed: checked })}
                                />
                              )}
                            </span>
                            <span {...stylex.props(styles.toggleSlot)}>
                              {f.fieldType === "string" && (
                                <Switch
                                  size="sm"
                                  label="Full-text"
                                  checked={!!f.fullText}
                                  disabled={fullTextLocked}
                                  title={fullTextLocked ? "Removing full-text search is a breaking change" : undefined}
                                  onCheckedChange={(checked) => updateFieldFlag(f.name, { fullText: checked })}
                                />
                              )}
                            </span>
                            <span {...stylex.props(styles.lockSlot)}>
                              {isPublished ? (
                                <span
                                  {...stylex.props(s.muted, s.row)}
                                  title="Published fields cannot be removed or retyped"
                                >
                                  <Lock size={13} />
                                </span>
                              ) : (
                                <Button
                                  size="sm"
                                  variant="ghost"
                                  iconOnly
                                  aria-label={`Remove draft field ${f.name}`}
                                  onClick={() => removeDraftField(f.name)}
                                >
                                  <Trash2 size={13} />
                                </Button>
                              )}
                            </span>
                          </div>
                        </div>
                      );
                    })}
                  </div>
                )}

                <div {...stylex.props(styles.addBox, s.stack)}>
                  <strong>Add new field</strong>
                  <div {...stylex.props(s.form)}>
                    <Field invalid={!!newFieldError}>
                      <FieldLabel>Field name</FieldLabel>
                      <TextInput
                        placeholder="e.g. status, dueAt, body"
                        value={fieldName}
                        onChange={(e) => setFieldName(e.currentTarget.value)}
                        onKeyDown={(e) => {
                          if (e.key === "Enter") {
                            e.preventDefault();
                            addField();
                          }
                        }}
                      />
                      <FieldError match={!!newFieldError}>{newFieldError}</FieldError>
                    </Field>
                    <Field>
                      <FieldLabel>Field type</FieldLabel>
                      <Select
                        label="Field type"
                        appearance="field"
                        value={fieldType}
                        options={options(FIELD_TYPES)}
                        onValueChange={(nextType) => {
                          setFieldType(nextType);
                          if (nextType !== "string") setFieldFullText(false);
                          if (nextType === "crdt") setFieldIndexed(false);
                        }}
                      />
                    </Field>
                    {fieldType === "crdt" && (
                      <Field>
                        <FieldLabel>CRDT codec</FieldLabel>
                        <Select
                          label="CRDT codec"
                          appearance="field"
                          value={fieldCrdtCodec}
                          options={options(CRDT_CODECS)}
                          onValueChange={setFieldCrdtCodec}
                        />
                      </Field>
                    )}
                  </div>
                  <div {...stylex.props(s.row, s.spread)}>
                    <div {...stylex.props(s.row, styles.togglesRow)}>
                      <Switch
                        size="sm"
                        label="Nullable"
                        checked={fieldNullable}
                        onCheckedChange={setFieldNullable}
                      />
                      {fieldType !== "crdt" && (
                        <Switch
                          size="sm"
                          label="Indexed"
                          checked={fieldIndexed}
                          onCheckedChange={setFieldIndexed}
                        />
                      )}
                      {fieldType === "string" && (
                        <Switch
                          size="sm"
                          label="Full-text search"
                          checked={fieldFullText}
                          onCheckedChange={setFieldFullText}
                        />
                      )}
                    </div>
                    <Button
                      variant="secondary"
                      icon={<Plus size={14} />}
                      disabled={!fieldName.trim() || !!newFieldError}
                      onClick={addField}
                    >
                      Add field
                    </Button>
                  </div>
                </div>
              </CardBody>
            </div>
          )}
        </SplitPane>
      </Card>

      <Card>
        <CardHeader xstyle={s.wrap}>
          <div {...stylex.props(s.row)}>
            <strong>Pending changes from v{props.schemaVersion}</strong>
            <Badge tone={diff.length ? (hasBreaking ? "warning" : "success") : "neutral"}>
              {diff.length} {diff.length === 1 ? "change" : "changes"}
            </Badge>
          </div>
          <div {...stylex.props(s.row)}>
            <Button
              size="sm"
              variant="ghost"
              icon={<RotateCcw size={13} />}
              disabled={!diff.length || save.busy}
              onClick={() => {
                save.clear();
                setDraft(undefined);
              }}
            >
              Reset
            </Button>
            <Button size="sm" icon={<Code2 size={13} />} onClick={() => props.onOpenTs(draft)}>
              Open in TypeScript
            </Button>
            <Button
              variant="primary"
              disabled={!diff.length || hasBreaking || !preview.parsed || save.busy}
              onClick={() =>
                preview.parsed &&
                save.run(async () => {
                  await api.updateSchema(props.project.id, preview.parsed!);
                  props.onApplied();
                  await props.onRefreshProject();
                }, "Schema applied")
              }
            >
              Apply schema
            </Button>
          </div>
        </CardHeader>
        <CardBody xstyle={s.stack}>
          {save.alert}
          {preview.error && <Alert tone="danger" title="Invalid schema draft" description={preview.error} />}
          {hasBreaking && (
            <Alert
              tone="warning"
              title="Breaking changes are blocked in online schema apply"
              description="Removing models, removing fields, or changing existing field types requires a migration. Revert breaking edits or inspect them in the TypeScript editor."
            />
          )}
          {diff.length ? (
            <Changes diff={diff} />
          ) : (
            <span {...stylex.props(s.muted)}>No pending changes. Add a model or field above to preview the diff.</span>
          )}
        </CardBody>
      </Card>

      {creatingModel && (
        <Modal
          title="Create new model"
          close={() => {
            setCreatingModel(false);
            setNewModelName("");
          }}
          footer={
            <Button
              variant="primary"
              disabled={!newModelName.trim() || !!newModelError}
              onClick={createModel}
            >
              Add model
            </Button>
          }
        >
          <Field invalid={!!newModelError}>
            <FieldLabel>Model name</FieldLabel>
            <TextInput
              autoFocus
              placeholder="e.g. Task, Comment, Invoice"
              value={newModelName}
              onChange={(e) => setNewModelName(e.currentTarget.value)}
              onKeyDown={(e) => {
                if (e.key === "Enter" && newModelName.trim() && !newModelError) {
                  e.preventDefault();
                  createModel();
                }
              }}
            />
            {!newModelError && (
              <FieldDescription>Starts with a letter; letters, numbers, and underscores only.</FieldDescription>
            )}
            <FieldError match={!!newModelError}>{newModelError}</FieldError>
          </Field>
          <Field>
            <FieldLabel>Load strategy</FieldLabel>
            <Select
              label="Load strategy"
              appearance="field"
              value={newModelStrategy}
              options={options(LOAD_STRATEGIES)}
              onValueChange={setNewModelStrategy}
            />
            <FieldDescription>Controls how clients hydrate rows of this model during bootstrap sync.</FieldDescription>
          </Field>
        </Modal>
      )}
    </div>
  );
}

function partition(config: PartitionConfig, name: string) {
  switch (config.strategy) {
    case "single":
      return "Single";
    case "hash":
      return `Hash × ${config.shardCount}`;
    case "syncGroup":
      return config.modelOverrides?.[name] ?? "Sync group";
    case "model":
      return config.mapping[name] ?? "core";
    case "field":
      return config.fields[name] ? `By ${config.fields[name]}` : "core";
  }
}

function Fields({ model }: { model: ModelSchema }) {
  return (
    <>
      {model.fields.map((f) => (
        <div key={f.name} data-field={f.name} {...stylex.props(s.row, s.line)}>
          <span {...stylex.props(s.mono, styles.field)}>{f.name}</span>
          <span {...stylex.props(s.muted, s.mono)}>{f.fieldType}</span>
          {f.indexed && <Badge>indexed</Badge>}
          {f.fullText && <Badge tone="info">fullText</Badge>}
          {f.lazy && <Badge>lazy</Badge>}
          {f.crdtCodec && <Badge mono>{f.crdtCodec}</Badge>}
        </div>
      ))}
      <CardBody xstyle={s.compact}>
        <span {...stylex.props(s.muted)}>{model.indexes.length ? "Indexes" : "No compound indexes"}</span>
        {model.indexes.map((i) => (
          <span key={i.name} {...stylex.props(s.mono)}>
            {i.name} ({i.fields.join(", ")})
          </span>
        ))}
      </CardBody>
    </>
  );
}

type Edge = { source: string; field: string; target: string; path: string; x: number; y: number };
function Graph(props: ConsolePageProps) {
  const grid = useRef<HTMLDivElement>(null);
  const [edges, setEdges] = useState<Edge[]>([]);
  const selected = modelName(props);
  useLayoutEffect(() => {
    const root = grid.current!;
    const nodes = Array.from(root.querySelectorAll<HTMLElement>("[data-model]"));
    const observer = new ResizeObserver(() => {
      const paths: Edge[] = [];
      for (const node of nodes) {
        for (const row of node.querySelectorAll<HTMLElement>("[data-field]")) {
          const field = row.dataset.field!;
          const dest = nodes.find((n) => `${n.dataset.model}Id`.toLowerCase() === field.toLowerCase());
          if (!dest) continue;
          // Run longer links through the grid gutters, clear of intervening cards.
          const sameColumn = dest.offsetLeft === node.offsetLeft;
          const right = sameColumn ? nodes.indexOf(dest) % 2 === 1 : dest.offsetLeft > node.offsetLeft;
          const start = node.offsetLeft + (right ? node.offsetWidth : 0);
          const top = row.offsetTop + row.offsetHeight / 2;
          const x = dest.offsetLeft + (sameColumn === right ? dest.offsetWidth : 0);
          const y = dest.offsetTop + 21;
          const long = Math.abs(x - start) > 37;
          const offset = (right ? 1 : -1) * (long ? 10 : 18);
          const lane = start + offset;
          const gutter = Math.max(node.offsetTop, dest.offsetTop) - 18;
          const via = long ? `V${gutter} H${x - offset}` : "";
          paths.push({
            source: node.dataset.model!,
            field,
            target: dest.dataset.model!,
            x,
            y,
            path: `M${start} ${top} H${lane} ${via} V${y} H${x}`,
          });
        }
      }
      setEdges(paths);
    });
    observer.observe(root);
    nodes.forEach((n) => observer.observe(n));
    return () => observer.disconnect();
  }, [props.schema, props.partitions]);
  const connected = edges.filter((e) => e.source === selected || e.target === selected);
  return (
    <Card>
      <CardHeader xstyle={s.wrap}>
        <div {...stylex.props(s.row)}>
          <Table2 size={15} />
          {selected}
          <span {...stylex.props(s.muted)}>{connected.length} inferred relationships</span>
        </div>
        <Button size="sm" onClick={() => props.onNavigate("data", { model: selected })}>
          Data Explorer <ArrowUpRight size={13} />
        </Button>
      </CardHeader>
      <div ref={grid} {...stylex.props(styles.grid)}>
        {Object.values(props.schema.models).map((m) => (
          <Card
            data-model={m.name}
            key={m.name}
            role="button"
            tabIndex={0}
            aria-pressed={selected === m.name}
            aria-label={`Select ${m.name}`}
            xstyle={[styles.node, selected === m.name && styles.selected]}
            onClick={() => props.onSelectModel(m.name)}
            onKeyDown={(e) => {
              if (e.key === "Enter" || e.key === " ") {
                e.preventDefault();
                props.onSelectModel(m.name);
              }
            }}
          >
            <CardHeader xstyle={[s.row, selected === m.name && s.active]}>
              <strong {...stylex.props(styles.field)}>{m.name}</strong>
              <Badge>{m.loadStrategy}</Badge>
              {props.partitions.strategy !== "single" && (
                <Badge mono tone="accent">
                  {partition(props.partitions, m.name)}
                </Badge>
              )}
            </CardHeader>
            <Fields model={m} />
          </Card>
        ))}
        <svg aria-hidden="true" {...stylex.props(styles.links)}>
          {edges.map((e) => (
            <g key={`${e.source}.${e.field}`} {...stylex.props(styles.edge, connected.includes(e) && styles.highlight)}>
              <path d={e.path} stroke="currentColor" strokeWidth="1.5" fill="none" />
              <circle cx={e.x} cy={e.y} r="3" fill="currentColor" />
            </g>
          ))}
        </svg>
      </div>
      {connected.length > 0 && (
        <CardBody xstyle={s.row}>
          {connected.map((e) => (
            <Badge key={`${e.source}.${e.field}`} mono>
              {e.source}.{e.field} → {e.target}
            </Badge>
          ))}
        </CardBody>
      )}
    </Card>
  );
}

function Changes({ diff }: { diff: SchemaChange[] }) {
  return (
    <div {...stylex.props(s.compact)}>
      {diff.map((d) => (
        <div key={d.path} {...stylex.props(s.row)}>
          <Badge tone={d.kind === "add" ? "success" : d.kind === "change" ? "warning" : "danger"}>{d.kind}</Badge>
          <span {...stylex.props(s.mono)}>{d.path}</span>
          {d.breaking && <Badge tone="danger">Breaking</Badge>}
          {typeof d.before === "object" || typeof d.after === "object" ? (
            <Collapsible>
              <CollapsibleTrigger render={<Button size="sm" variant="ghost" />}>Details</CollapsibleTrigger>
              <CollapsiblePanel>
                <CodeBlock language="JSON" code={json({ before: d.before, after: d.after })} />
              </CollapsiblePanel>
            </Collapsible>
          ) : (
            <span {...stylex.props(s.mono, s.muted)}>
              {[d.before, d.after]
                .filter((v) => v !== undefined)
                .map((v) => JSON.stringify(v))
                .join(" → ")}
            </span>
          )}
        </div>
      ))}
    </div>
  );
}

function History(props: ConsolePageProps) {
  const versions = useControlResource(useControlSync().schemaVersions, async () => (await api.schemaVersions(props.project.id)).versions);
  return (
    <>
      <Card>
        <CardHeader xstyle={s.wrap}>
          Index & segment migration
          <Select
            label="Workspace"
            appearance="pill"
            options={workspaceOptions(props)}
            value={props.workspaceId}
            onValueChange={props.onSelectWorkspace}
          />
        </CardHeader>
        <CardBody>
          {props.workspaceId ? (
            <Migration key={props.workspaceId} {...props} />
          ) : (
            "Select a workspace to view progress."
          )}
        </CardBody>
      </Card>
      {versions.status}
      {versions.data?.length === 0 && <EmptyState title="No versions published" />}
      {versions.data?.map((v) => (
        <Card key={v.version}>
          <CardHeader>
            <Badge tone="accent" mono>
              v{v.version}
            </Badge>
            <span {...stylex.props(s.muted)}>{date(v.createdAt)}</span>
          </CardHeader>
          <CardBody xstyle={s.stack}>
            <Changes diff={v.diff} />
            <Collapsible>
              <CollapsibleTrigger render={<Button size="sm" variant="ghost" icon={<Code2 size={13} />} />}>
                View TypeScript schema (v{v.version})
              </CollapsibleTrigger>
              <CollapsiblePanel>
                <CodeBlock language="TypeScript" code={formatSchemaTs(v.schema, v.version)} lineNumbers maxHeight={340} />
              </CollapsiblePanel>
            </Collapsible>
          </CardBody>
        </Card>
      ))}
    </>
  );
}

function Migration({ project, workspaceId }: ConsolePageProps) {
  const { data: m, status } = useLoad(() => api.migrationStatus(project.id, workspaceId), 5000);
  return (
    <div {...stylex.props(s.compact)}>
      {status}
      {m && (
        <>
          <div {...stylex.props(s.row)}>
            <Badge dot tone={m.needsBackfill ? "warning" : "success"}>
              {m.needsBackfill ? "Backfill required" : "Up to date"}
            </Badge>
            {m.totalSegments - m.outdatedSegments} / {m.totalSegments} segments current · Manifest v
            {m.manifestSchemaVersion} · Schema v{m.schemaVersion}
          </div>
          {!!m.outdatedSegmentIds.length && (
            <CodeBlock language="Outdated segments" code={m.outdatedSegmentIds.join("\n")} />
          )}
        </>
      )}
    </div>
  );
}

function Editor(
  props: ConsolePageProps & {
    draft: string;
    setDraft: (value?: string) => void;
    onOpenBuilder: (draft: SchemaDescriptor) => void;
    onApplied: () => void;
  },
) {
  const { draft, setDraft } = props;
  const save = useAction();
  let preview: { parsed?: SchemaDescriptor; diff?: SchemaChange[]; error?: string };
  try {
    const parsed = parseSchemaTs(draft);
    preview = { parsed, diff: diffSchema(props.schema, parsed) };
  } catch (e) {
    preview = { error: message(e) };
  }
  const diff = (save.error instanceof CloudApiError && save.error.diff) || preview.diff;
  const parsed = preview.parsed;
  return (
    <div {...stylex.props(styles.tsGrid)}>
      <Card>
        <CardHeader xstyle={s.wrap}>
          <div {...stylex.props(s.row)}>
            <strong>models.ts</strong>
            <Badge mono>TypeScript</Badge>
          </div>
          <div {...stylex.props(s.row)}>
            <Button
              size="sm"
              variant="ghost"
              icon={<Sparkles size={13} />}
              disabled={!parsed}
              onClick={() => parsed && setDraft(formatSchemaTs(parsed, props.schemaVersion || 1))}
            >
              Format
            </Button>
            <CopyButton value={draft} label="Copy" />
          </div>
        </CardHeader>
        <CardBody xstyle={s.stack}>
          <Field invalid={!!preview.error}>
            <FieldLabel>Syncbase Model Classes</FieldLabel>
            <CodeEditor
              aria-label="Syncbase Model Classes"
              language="ts"
              rows={24}
              minHeight={420}
              value={draft}
              onValueChange={(v) => {
                save.clear();
                setDraft(v);
              }}
            />
            <FieldDescription>
              Declare classes with <code>@model(&#123; name, loadStrategy, indexes &#125;)</code>,{" "}
              <code>@field(&#123; indexed, fullText, lazy &#125;)</code>, and <code>@crdtField(yjsCodec)</code>.
              Client-only decorators like <code>@belongsTo</code> and <code>@hasMany</code> are ignored when syncing the
              server schema.
            </FieldDescription>
          </Field>
        </CardBody>
      </Card>
      <Card>
        <CardHeader xstyle={s.wrap}>
          <span>Changes from v{props.schemaVersion}</span>
          <div {...stylex.props(s.row)}>
            <Button size="sm" onClick={() => { save.clear(); setDraft(undefined); }}>Reset</Button>
            <Button size="sm" disabled={!parsed} onClick={() => parsed && props.onOpenBuilder(parsed)}>
              Open in Builder
            </Button>
            <Button
              variant="primary"
              disabled={!diff?.length || !parsed || save.busy}
              onClick={() =>
                parsed &&
                save.run(async () => {
                  await api.updateSchema(props.project.id, parsed);
                  props.onApplied();
                  await props.onRefreshProject();
                }, "Schema published")
              }
            >
              Publish schema
            </Button>
          </div>
        </CardHeader>
        <CardBody xstyle={s.stack}>
          {save.alert}
          {preview.error && <Alert tone="danger" title="Invalid TypeScript schema" description={preview.error} />}
          {diff?.some((d) => d.breaking) && (
            <Alert
              tone="warning"
              title="Breaking changes require a migration"
              description="You can publish additive changes separately."
            />
          )}
          {diff && (diff.length ? <Changes diff={diff} /> : <span {...stylex.props(s.muted)}>No changes</span>)}
        </CardBody>
      </Card>
    </div>
  );
}

const styles = stylex.create({
  item: { justifyContent: "flex-start", overflow: "hidden" },
  field: { marginRight: "auto", overflow: "hidden", textOverflow: "ellipsis" },
  fieldList: {
    borderWidth: 1,
    borderStyle: "solid",
    borderColor: color.border,
    borderRadius: radius.md,
    overflow: "hidden",
  },
  fieldRow: { justifyContent: "space-between", backgroundColor: color.canvas },
  fieldMeta: { minWidth: 160 },
  fieldToggles: { display: "flex", alignItems: "center", gap: 12, flexWrap: "wrap" },
  toggleSlot: { display: "inline-flex", alignItems: "center", minWidth: 92 },
  lockSlot: { display: "inline-flex", alignItems: "center", justifyContent: "center", width: 24 },
  addBox: {
    padding: 14,
    borderWidth: 1,
    borderStyle: "solid",
    borderColor: color.border,
    borderRadius: radius.md,
    backgroundColor: color.sunken,
  },
  togglesRow: { gap: 16 },
  grid: {
    position: "relative",
    display: "grid",
    alignItems: "start",
    gridTemplateColumns: "repeat(auto-fill,minmax(min(100%, 276px),1fr))",
    gap: 36,
    padding: 24,
    backgroundColor: color.sunken,
    backgroundImage: `radial-gradient(${color.borderStrong} 0.8px, transparent 0.8px)`,
    backgroundSize: "14px 14px",
  },
  links: { position: "absolute", inset: 0, width: "100%", height: "100%", pointerEvents: "none" },
  edge: { color: color.textFaint },
  highlight: { color: color.accent },
  node: {
    cursor: "pointer",
    borderColor: { default: color.borderStrong, ":hover": color.borderFocus },
    outlineColor: color.borderFocus,
  },
  selected: { borderColor: color.accent },
  tsGrid: {
    display: "grid",
    gridTemplateColumns: { default: "minmax(0, 1.45fr) minmax(0, 1fr)", "@media (max-width: 960px)": "minmax(0, 1fr)" },
    gap: 14,
    alignItems: "start",
  },
  tsEditor: {
    minHeight: 420,
    lineHeight: 1.6,
    tabSize: 2,
    whiteSpace: "pre",
    overflowX: "auto",
  },
});
