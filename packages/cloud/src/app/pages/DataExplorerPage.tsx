import { Button as BaseButton } from "@base-ui/react/button";
import * as stylex from "@stylexjs/stylex";
import type { ScalarValue } from "@syncbase/client";
import {
  Alert,
  Badge,
  Button,
  DataTable,
  EmptyState,
  Menu,
  MenuContent,
  MenuItem,
  MenuTrigger,
  Select,
  SplitPane,
  Switch,
  TextInput,
  useToast,
  type DataTableColumn,
} from "@syncbase/ui";
import { color, radius } from "@syncbase/ui/tokens.stylex";
import {
  Check,
  ChevronDown,
  Download,
  ListFilter,
  PanelRightOpen,
  Plus,
  RefreshCw,
  Search,
  Shield,
  Table,
  Upload,
  X,
} from "lucide-react";
import { useCallback, useEffect, useMemo, useState } from "react";
import { formatRows } from "../../shared/rows.ts";
import type { EndUser, FieldSchema, ImportRow, ModelSchema, QueryCursor, QueryResult, SortField } from "../../shared/types.ts";
import { api } from "../api.ts";
import type { ConsolePageProps } from "../context.ts";
import { message, ModelBadges, Status, ui, useResource } from "../lib/common.tsx";
import { cell, type Clause, filterFor, NoModels, pagination, parseValue, QueryControls } from "../lib/query.tsx";
import { DeleteRows, ImportRows, RowEditor } from "../lib/RowEditor.tsx";
import { useWorkspaceQuery, useWorkspaceSync } from "../lib/workspace-sync.ts";

const INLINE_SCALAR_TYPES = new Set<FieldSchema["fieldType"]>(["string", "number", "boolean"]);

export function DataExplorerPage(page: ConsolePageProps) {
  const [search, setSearch] = useState("");
  const [impersonation, setImpersonation] = useState<{ projectId: string; userId: string }>({
    projectId: page.project.id,
    userId: "",
  });
  const usersRes = useResource(() => api.users(page.project.id), [page.project.id]);
  const users = usersRes.data?.users ?? [];
  const impersonateUserId = impersonation.projectId === page.project.id ? impersonation.userId : "";

  const models = Object.values(page.schema.models);
  const active = models.find((m) => m.name === page.selectedModel) ?? models[0];
  const paused = page.project.paused || page.workspaces.find(w => w.id === page.workspaceId)?.paused;
  const user = users.find(u => u.id === impersonateUserId);
  const membership = user?.memberships.find(m => m.workspaceId === page.workspaceId);
  const denied = !!impersonateUserId && (!!user?.disabled || !membership);
  const sync = useWorkspaceSync({
    projectId: page.project.id, workspaceId: page.workspaceId, schema: page.schema, schemaVersion: page.schemaVersion,
    impersonateUserId, syncGroups: membership?.syncGroups,
  }, !!active && !paused && !denied);
  // Membership edits close the socket. Refresh the banner and discard the old replica even
  // when the new membership no longer permits an upgrade. Retry on reconnect after an outage.
  const reloadUsers = usersRes.reload;
  useEffect(() => {
    if (!impersonateUserId || !sync.session) return;
    if (sync.connection === "disconnected") void reloadUsers();
    return sync.session.transport.onConnectionState?.(state => { if (state === "connected") void reloadUsers(); });
  }, [sync.session, sync.connection, impersonateUserId, reloadUsers]);
  if (!active) return <NoModels connect={page.onOpenConnect} />;

  const visible = models.filter((m) => m.name.toLowerCase().includes(search.toLowerCase()));

  return (
    <SplitPane
      xstyle={ui.grow}
      sidebarWidth={214}
      sidebar={
        <>
          <div {...stylex.props(styles.mobile, ui.pad)}>
            <Select
              label="Model"
              appearance="field"
              value={active.name}
              onValueChange={page.onSelectModel}
              options={models.map((m) => ({ value: m.name, label: m.name, hint: m.loadStrategy }))}
            />
          </div>
          <div {...stylex.props(ui.stack, styles.side)}>
            <div {...stylex.props(ui.row, ui.between)}>
              <strong>Models</strong>
              <Badge>{models.length}</Badge>
            </div>
            <TextInput
              icon={<Search size={14} />}
              aria-label="Search models"
              placeholder="Search models"
              value={search}
              onChange={(e) => setSearch(e.target.value)}
            />
            {visible.map((m) => (
              <BaseButton
                key={m.name}
                aria-pressed={active === m}
                {...stylex.props(ui.stack, styles.model, active === m && styles.active)}
                onClick={() => page.onSelectModel(m.name)}
              >
                <span {...stylex.props(ui.row, ui.mono)}>
                  <Table size={14} />
                  <strong {...stylex.props(ui.clip)}>{m.name}</strong>
                </span>
                <ModelBadges model={m} />
              </BaseButton>
            ))}
            {!visible.length && <span {...stylex.props(ui.muted)}>No matching models</span>}
          </div>
        </>
      }
    >
      {paused ? (
        <EmptyState
          title="Data access paused"
          action={
            <Button onClick={() => page.onNavigate(page.project.paused ? "settings" : "workspaces")}>
              Manage {page.project.paused ? "project" : "workspace"}
            </Button>
          }
        />
      ) : (
        <Rows
          key={`${sync.session?.clientId}/${active.name}/${impersonateUserId}`}
          model={active}
          sync={sync}
          denied={denied}
          workspace={page.workspaceId}
          users={users}
          impersonateUserId={impersonateUserId}
          onImpersonate={(userId) => setImpersonation({ projectId: page.project.id, userId })}
        />
      )}
    </SplitPane>
  );
}

interface InlineEdit {
  rowId: string;
  field: FieldSchema;
  draft: string;
  saving: boolean;
}

interface RowsProps {
  sync: ReturnType<typeof useWorkspaceSync>;
  denied: boolean;
  workspace: string;
  model: ModelSchema;
  users: EndUser[];
  impersonateUserId: string;
  onImpersonate: (userId: string) => void;
}

function Rows(props: RowsProps) {
  const { sync, denied, workspace, model, users, impersonateUserId, onImpersonate } = props;
  const { session, connection, syncError, headSeq } = sync;
  const target = session && { session, workspace, model };
  const connected = connection === "connected" && !syncError;
  const toast = useToast();
  const [search, setSearch] = useState("");
  const [quick, setQuick] = useState("");
  const [filtersOpen, setFiltersOpen] = useState(false);
  const [draft, setDraft] = useState<Clause[]>([]);
  const [filters, setFilters] = useState<Clause[]>([]);
  const [sort, setSort] = useState<SortField[]>([]);
  const [cursors, setCursors] = useState<QueryCursor[]>([]);
  const [selected, setSelected] = useState(new Set<string>());
  const [dialog, setDialog] = useState<"import" | { row?: string } | { ids: string[] }>();
  const [editing, setEditing] = useState<InlineEdit | null>(null);
  const close = () => setDialog(undefined);
  const fullText = model.fields.find((f) => f.fullText);

  function changePage(stack: QueryCursor[]) {
    setCursors(stack);
    setSelected(new Set());
    setEditing(null);
  }

  useEffect(() => {
    const timer = setTimeout(() => {
      if (search !== quick) {
        setQuick(search);
        changePage([]);
      }
    }, 250);
    return () => clearTimeout(timer);
  }, [search, quick]);

  const query = useCallback(
    () => ({
      model: model.name,
      filter: filterFor(model, filters, quick),
      sort,
      limit: 50,
      includeTotal: true,
      after: cursors.at(-1),
    }),
    [model, filters, quick, sort, cursors],
  );
  const { data, error, loading, reload, server } = useWorkspaceQuery(session, query);

  async function download(format: "csv" | "json") {
    if (!session) return;
    try {
      const rows: ImportRow[] = [];
      let after: QueryCursor | undefined;
      do {
        const page = await session.transport.remoteQuery({ model: model.name, limit: 500, after });
        for (const { id, fields, row } of page.hits) rows.push({ model: model.name, id, fields, row, syncGroups: row?.syncGroups ?? [] });
        after = page.hasNext ? page.nextCursor : undefined;
      } while (after);
      const link = document.createElement("a");
      link.href = URL.createObjectURL(new Blob([formatRows(rows, format === "csv")]));
      link.download = `${model.name}.${format}`;
      link.click();
      setTimeout(() => URL.revokeObjectURL(link.href), 1000);
    } catch (error) { toast({ title: message(error), tone: "danger" }); }
  }

  const primary = sort[0];
  function order(next: SortField[]) {
    setSort(next);
    changePage([]);
  }
  function refresh() {
    setSelected(new Set());
    setEditing(null);
    void reload();
  }

  async function commitInlineEdit() {
    if (!session || !editing || editing.saving) return;
    let parsedValue: ScalarValue;
    try {
      if (editing.field.fieldType === "boolean") {
        parsedValue = editing.draft === "true";
      } else if (editing.field.fieldType === "number") {
        parsedValue = editing.draft.trim() === "" ? null : parseValue("number", editing.draft);
      } else {
        parsedValue = editing.draft;
      }
    } catch (e) {
      toast({ title: `${editing.field.name}: ${message(e)}`, tone: "danger" });
      return;
    }

    setEditing((prev) => (prev ? { ...prev, saving: true } : null));
    try {
      await session.mutate([{ op: "patch", model: model.name, id: editing.rowId, fields: { [editing.field.name]: parsedValue } }]);
      toast({ title: `Updated ${editing.field.name}`, tone: "success" });
    } catch (e) {
      toast({ title: message(e), tone: "danger" });
    } finally {
      setEditing(null);
    }
  }

  const impersonatedUser = users.find((u) => u.id === impersonateUserId) ?? null;
  const membership = impersonatedUser?.memberships.find(m => m.workspaceId === workspace);

  const userOptions = useMemo(
    () => [
      { value: "", label: "Preview as: Admin" },
      ...users.map((u) => {
        const membership = u.memberships.find((m) => m.workspaceId === workspace);
        const hint = u.disabled ? "Disabled" : membership?.roles.join(", ") || undefined;
        return { value: u.id, label: `Preview as: ${u.email}`, hint };
      }),
    ],
    [users, workspace],
  );

  const tableColumns: DataTableColumn<QueryResult["hits"][number]>[] = [
    {
      id: "_id",
      header: "Row ID",
      sortable: true,
      cell: (h) => (
        <Button
          size="sm"
          variant="ghost"
          xstyle={styles.idButton}
          aria-label={`Inspect row ${h.id}`}
          title={`Inspect row ${h.id}`}
          onClick={() => setDialog({ row: h.id })}
        >
          <span {...stylex.props(ui.clip, ui.mono, styles.id)}>{h.id}</span>
          <PanelRightOpen size={12} />
        </Button>
      ),
    },
    ...model.fields.map((f): DataTableColumn<QueryResult["hits"][number]> => {
        const editable = connected && INLINE_SCALAR_TYPES.has(f.fieldType);
        return {
          id: f.name,
          header: f.name,
          sortable: f.fieldType !== "crdt",
          cell: (h) => {
            const rawValue = h.fields[f.name];
            const isEditing = editing?.rowId === h.id && editing.field.name === f.name;
            if (isEditing && editing) {
              return (
                <div
                  {...stylex.props(ui.row, ui.tight, styles.inlineWrap)}
                  onDoubleClick={(e) => e.stopPropagation()}
                  onKeyDown={(e) => {
                    if (e.key === "Escape") {
                      e.preventDefault();
                      setEditing(null);
                    } else if (e.key === "Enter") {
                      e.preventDefault();
                      void commitInlineEdit();
                    }
                  }}
                >
                  {f.fieldType === "boolean" ? (
                    <Switch
                      size="sm"
                      aria-label={`Edit ${f.name}`}
                      disabled={editing.saving}
                      checked={editing.draft === "true"}
                      label={editing.draft === "true" ? "true" : "false"}
                      onCheckedChange={(checked) =>
                        setEditing((prev) => (prev ? { ...prev, draft: String(checked) } : null))
                      }
                    />
                  ) : (
                    <TextInput
                      autoFocus
                      aria-label={`Edit ${f.name}`}
                      type={f.fieldType === "number" ? "number" : "text"}
                      step={f.fieldType === "number" ? "any" : undefined}
                      disabled={editing.saving}
                      xstyle={styles.inlineInput}
                      value={editing.draft}
                      onChange={(e) => {
                        const val = e.currentTarget.value;
                        setEditing((prev) => (prev ? { ...prev, draft: val } : null));
                      }}
                    />
                  )}
                  <Button
                    size="sm"
                    variant="primary"
                    iconOnly
                    disabled={editing.saving}
                    aria-label="Save cell"
                    onClick={() => void commitInlineEdit()}
                  >
                    <Check size={12} />
                  </Button>
                  <Button
                    size="sm"
                    variant="ghost"
                    iconOnly
                    disabled={editing.saving}
                    aria-label="Cancel edit"
                    onClick={() => setEditing(null)}
                  >
                    <X size={12} />
                  </Button>
                </div>
              );
            }
            if (!editable) return cell(rawValue, f);
            return (
              <div
                {...stylex.props(styles.editableCell)}
                title="Double-click to edit"
                onDoubleClick={() =>
                  setEditing({
                    rowId: h.id,
                    field: f,
                    draft: f.fieldType === "boolean" ? String(rawValue === true) : rawValue == null ? "" : String(rawValue),
                    saving: false,
                  })
                }
              >
                {cell(rawValue, f)}
              </div>
            );
          },
        };
      }),
    {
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
    },
  ];

  return (
    <div {...stylex.props(styles.rows)}>
      <div {...stylex.props(ui.stack, ui.pad, ui.inset)}>
        <div {...stylex.props(ui.row, ui.wrap)}>
          <h1 {...stylex.props(ui.heading, ui.clip)}>{model.name}</h1>
          <Badge mono>{workspace}</Badge>
          <span {...stylex.props(ui.grow)} />
          <Select
            label="Preview as"
            appearance="pill"
            value={impersonateUserId}
            options={userOptions}
            onValueChange={(nextUserId) => {
              onImpersonate(nextUserId);
              changePage([]);
            }}
          />
          <Button disabled={!connected} variant="ghost" icon={<Upload size={14} />} onClick={() => setDialog("import")}>
            Import
          </Button>
          <Menu>
            <MenuTrigger disabled={!connected} render={<Button variant="ghost" icon={<Download size={14} />} />}>
              Export <ChevronDown size={12} />
            </MenuTrigger>
            <MenuContent align="end">
              {(["json", "csv"] as const).map((format) => (
                <MenuItem key={format} onClick={() => void download(format)}>
                  Export {format.toUpperCase()}
                </MenuItem>
              ))}
            </MenuContent>
          </Menu>
          <Button disabled={!connected} variant="primary" icon={<Plus size={15} />} onClick={() => setDialog({})}>
            Insert row
          </Button>
        </div>

        {impersonatedUser && (
          <Alert
            tone={denied ? "warning" : "info"}
            description={denied ? (impersonatedUser.disabled ? "This user is disabled." : "No membership in this workspace.") :
              `Roles: ${membership?.roles.join(", ") || "None"} · Sync groups: ${membership?.syncGroups.join(", ") || "Public only"} · Edits change real data.`}
            title={
              <span {...stylex.props(ui.row, ui.tight)}>
                <Shield size={14} />
                Previewing as {impersonatedUser.email}
              </span>
            }
            action={
              <Button
                size="sm"
                variant="ghost"
                onClick={() => {
                  onImpersonate("");
                  changePage([]);
                }}
              >
                Exit preview
              </Button>
            }
          />
        )}

        <div {...stylex.props(ui.row, ui.wrap)}>
          <TextInput
            icon={<Search size={14} />}
            xstyle={styles.search}
            aria-label="Quick search"
            placeholder={fullText ? `Search ${fullText.name}` : "Find by row ID"}
            value={search}
            onChange={(e) => setSearch(e.target.value)}
          />
          <Button
            icon={<ListFilter size={14} />}
            aria-expanded={filtersOpen}
            onClick={() => setFiltersOpen(!filtersOpen)}
          >
            Filter & sort{" "}
            {!!(filters.length + sort.length) && <Badge tone="accent">{filters.length + sort.length}</Badge>}
          </Button>
          {!!selected.size && (
            <Button variant="danger" onClick={() => setDialog({ ids: [...selected] })}>
              Delete selected ({selected.size})
            </Button>
          )}
          <span {...stylex.props(ui.grow)} />
          {!denied && <>
            <Badge dot tone={connected ? "success" : "warning"} title={`Sequence ${headSeq}`}>
              {connected ? "Live · Synced" : connection === "connecting" ? "Connecting…" : "Reconnecting"}
            </Badge>
            {session && <Badge>{server ? "Server pagination" : "Local engine"}</Badge>}
          </>}
          <Button aria-label="Refresh rows" iconOnly variant="ghost" disabled={loading} onClick={refresh}>
            <RefreshCw size={14} />
          </Button>
        </div>
        {filtersOpen && (
          <div {...stylex.props(ui.stack, ui.soft, ui.border, ui.pad)}>
            <QueryControls model={model} filters={draft} onFilter={setDraft} sort={sort} onSort={order} />
            <div {...stylex.props(ui.row, ui.end)}>
              <Button
                size="sm"
                variant="ghost"
                onClick={() => {
                  setDraft([]);
                  setFilters([]);
                  order([]);
                }}
              >
                Clear all
              </Button>
              <Button
                size="sm"
                variant="primary"
                onClick={() => {
                  setFilters(draft);
                  changePage([]);
                }}
              >
                Apply filters
              </Button>
            </div>
          </div>
        )}
      </div>
      {syncError && <Status error={syncError} />}
      {error ? (
        <Status error={error} reload={reload} />
      ) : (
        <DataTable
          label={model.name}
          columns={tableColumns}
          rows={data?.hits ?? []}
          getRowId={(h) => h.id}
          loading={loading && !denied && !syncError}
          selectedIds={selected}
          onSelectionChange={setSelected}
          sort={primary ? { column: primary.field, direction: primary.direction ?? "asc" } : null}
          onSortChange={(s) => order(s ? [{ field: s.column, direction: s.direction }] : [])}
          pagination={pagination(data, cursors, changePage)}
          emptyState={
            <EmptyState
              title={filters.length || quick ? "No matching rows" : "No rows on this page"}
              description={
                impersonatedUser
                  ? `No rows visible to ${impersonatedUser.email} under active access policies.`
                  : "Try another filter or insert a row."
              }
            />
          }
        />
      )}
      {target && (dialog === "import" ? (
        <ImportRows {...target} close={close} />
      ) : (
        dialog &&
        ("ids" in dialog ? (
          <DeleteRows target={target} ids={dialog.ids} close={close} done={() => { setSelected(new Set()); close(); }} />
        ) : (
          <RowEditor {...target} id={dialog.row} close={close} />
        ))
      ))}
    </div>
  );
}

const styles = stylex.create({
  side: { padding: 12, gap: 10, display: { default: "flex", "@media (max-width: 760px)": "none" } },
  mobile: { display: { default: "none", "@media (max-width: 760px)": "block" } },
  model: {
    gap: 8,
    padding: 10,
    borderRadius: radius.md,
    borderWidth: 0,
    cursor: "pointer",
    textAlign: "left",
    backgroundColor: { default: "transparent", ":hover": color.hover },
  },
  active: {
    backgroundColor: { default: color.selected, ":hover": color.accentSoft },
    boxShadow: `inset 2px 0 ${color.accent}`,
  },
  search: { width: "min(215px,100%)" },
  rows: { display: "flex", flexDirection: "column", minWidth: 0, minHeight: 0 },
  idButton: { maxWidth: 196, paddingInline: 6, justifyContent: "flex-start" },
  id: { maxWidth: 152 },
  editableCell: {
    cursor: "text",
    borderRadius: radius.sm,
    paddingBlock: 2,
    paddingInline: 4,
    marginBlock: -2,
    marginInline: -4,
    backgroundColor: { default: "transparent", ":hover": color.hover },
  },
  inlineWrap: { minWidth: 140 },
  inlineInput: { width: 150, minWidth: 110 },
});
