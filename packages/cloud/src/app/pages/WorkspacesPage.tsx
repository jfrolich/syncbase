import * as stylex from "@stylexjs/stylex";
import {
  Alert,
  Badge,
  Button,
  Card,
  CardBody,
  CardHeader,
  DataTable,
  Drawer,
  DrawerBody,
  DrawerContent,
  DrawerHeader,
  EmptyState,
  Field,
  FieldDescription,
  FieldError,
  FieldLabel,
  SegmentedControl,
  StatCard,
  Switch,
  Tabs,
  TextInput,
  useToast,
} from "@syncbase/ui";
import { ArrowUpRight, Camera, Download, GitBranch, Plus, RotateCcw, Search, Trash2 } from "lucide-react";
import { useMemo, useState } from "react";
import type { Snapshot } from "../../shared/types.ts";
import { api } from "../api.ts";
import type { ConsolePageProps } from "../context.ts";
import { bytes, Health, message, Modal, Status, timestamp, ui, useAction, useResource } from "../lib/common.tsx";
import { useControlResource, useControlSync } from "../lib/control-sync.tsx";

const WORKSPACE_SLUG_RE = /^[A-Za-z0-9][A-Za-z0-9_-]{0,63}$/;

export function WorkspacesPage(page: ConsolePageProps) {
  const [search, setSearch] = useState("");
  const [creating, setCreating] = useState(false);
  const [selected, setSelected] = useState<string>();
  const rows = page.workspaces.filter((w) => `${w.id} ${w.name}`.toLowerCase().includes(search.toLowerCase().trim()));
  return (
    <div {...stylex.props(ui.page)}>
      <div {...stylex.props(ui.stack)}>
        <div {...stylex.props(ui.row, ui.wrap, ui.between)}>
          <h1 {...stylex.props(ui.title)}>
            Workspaces <Badge>{page.workspaces.length}</Badge>
          </h1>
          <Button variant="primary" icon={<Plus size={15} />} onClick={() => setCreating(true)}>
            New workspace
          </Button>
        </div>
        <TextInput
          placeholder="Search by name or ID"
          aria-label="Search workspaces"
          icon={<Search size={14} />}
          xstyle={ui.search}
          value={search}
          onChange={(e) => setSearch(e.target.value)}
        />
        <DataTable
          label="Workspaces"
          xstyle={ui.border}
          rows={rows}
          getRowId={(w) => w.id}
          activeRowId={page.workspaceId}
          onRowClick={(w) => setSelected(w.id)}
          emptyState={<EmptyState title={search ? "No matching workspaces" : "No workspaces yet"} />}
          columns={[
            {
              id: "id",
              header: "Workspace ID",
              cell: (w) => <code>{w.id}</code>,
              compare: (a, b) => a.id.localeCompare(b.id),
            },
            { id: "name", header: "Name", cell: (w) => w.name, compare: (a, b) => a.name.localeCompare(b.name) },
            { id: "status", header: "Status", cell: (w) => <Health paused={w.paused} /> },
            {
              id: "created",
              header: "Created",
              cell: (w) => timestamp(w.createdAt),
              compare: (a, b) => a.createdAt - b.createdAt,
            },
            {
              id: "actions",
              header: "Actions",
              align: "right",
              cell: (w) => (
                <>
                  <Button size="sm" variant="ghost" onClick={() => setSelected(w.id)}>
                    Details
                  </Button>
                  <Button
                    size="sm"
                    variant="ghost"
                    disabled={w.paused}
                    onClick={() => page.onNavigate("data", { workspaceId: w.id })}
                  >
                    Explore <ArrowUpRight size={13} />
                  </Button>
                </>
              ),
            },
          ]}
        />
        {creating && <NewWorkspace page={page} close={() => setCreating(false)} />}
        {selected && page.workspaces.some(w => w.id === selected) && (
          <Details
            page={page}
            id={selected}
            onSelectWorkspace={(nextId) => setSelected(nextId)}
            close={() => setSelected(undefined)}
          />
        )}
      </div>
    </div>
  );
}

function NewWorkspace({ page, close }: { page: ConsolePageProps; close: () => void }) {
  const [id, setId] = useState("");
  const [name, setName] = useState("");
  const { busy, error, run } = useAction();
  return (
    <Modal title="New workspace" close={close}>
      <form
        {...stylex.props(ui.stack)}
        onSubmit={(e) => {
          e.preventDefault();
          void run(async () => {
            await api.createWorkspace(page.project.id, { id, name: name.trim() || undefined });
            await page.onRefreshProject();
            page.onSelectWorkspace(id);
            close();
          }, "Workspace created");
        }}
      >
        <Field>
          <FieldLabel>Workspace ID</FieldLabel>
          <TextInput
            value={id}
            required
            maxLength={64}
            pattern="[A-Za-z0-9][A-Za-z0-9_\-]*"
            placeholder="acme"
            onChange={(e) => setId(e.target.value)}
          />
          <FieldDescription>
            Start with a letter or digit. Use letters, digits, hyphens and underscores.
          </FieldDescription>
        </Field>
        <Field>
          <FieldLabel>Name (optional)</FieldLabel>
          <TextInput placeholder="Acme Inc." value={name} maxLength={128} onChange={(e) => setName(e.target.value)} />
        </Field>
        {error && <Status error={error} />}
        <Button variant="primary" type="submit" disabled={busy || !id}>
          Create workspace
        </Button>
      </form>
    </Modal>
  );
}

function Details({
  page,
  id,
  onSelectWorkspace,
  close,
}: {
  page: ConsolePageProps;
  id: string;
  onSelectWorkspace: (workspaceId: string) => void;
  close: () => void;
}) {
  const project = page.project.id;
  const {
    data: ws,
    error,
    reload,
  } = useResource(async () => (await api.workspace(project, id)).workspace, [project, page.project.configVersion, id]);
  const { snapshots: all } = useControlSync();
  const live = useMemo(() => all?.filter(s => s.workspaceId === id), [all, id]);
  const snapshots = useControlResource(live, async () => (await api.snapshots(project, id)).snapshots, [project, id]);
  const action = useAction();
  const [confirm, setConfirm] = useState("");
  const [tab, setTab] = useState<"partitions" | "snapshots">("partitions");
  const [cloning, setCloning] = useState(false);

  return (
    <Drawer
      open
      onOpenChange={(open) => {
        if (!open) close();
      }}
    >
      <DrawerContent width={980}>
        <DrawerHeader>Workspace · {id}</DrawerHeader>
        <DrawerBody>
          {!ws || error ? (
            <Status error={error} reload={reload} />
          ) : (
            <div {...stylex.props(ui.stack)}>
              <div {...stylex.props(ui.row, ui.between, ui.wrap)}>
                <div {...stylex.props(ui.row, ui.wrap)}>
                  <h2 {...stylex.props(ui.heading, ui.break)}>{ws.name}</h2>
                  <Health paused={ws.paused} />
                </div>
                <div {...stylex.props(ui.row, ui.wrap)}>
                  <Button
                    size="sm"
                    icon={<GitBranch size={14} />}
                    disabled={action.busy || ws.paused}
                    onClick={() => setCloning(true)}
                  >
                    Clone / Branch
                  </Button>
                  <Switch
                    label="Warm query cache"
                    checked={!!ws.warmReader}
                    disabled={action.busy}
                    onCheckedChange={(warmReader) =>
                      action.run(
                        async () => {
                          await api.updateWorkspace(project, id, { warmReader });
                          await reload();
                          await page.onRefreshProject();
                        },
                        warmReader ? "Warm query cache enabled" : "Warm query cache disabled",
                      )
                    }
                  />
                  <Switch
                    label="Pause workspace"
                    checked={ws.paused}
                    disabled={action.busy}
                    onCheckedChange={(paused) =>
                      action.run(
                        async () => {
                          await api.updateWorkspace(project, id, { paused });
                          await page.onRefreshProject();
                        },
                        paused ? "Workspace paused" : "Workspace resumed",
                      )
                    }
                  />
                </div>
              </div>
              {action.error && <Status error={action.error} />}
              <div {...stylex.props(ui.row, ui.wrap)}>
                <StatCard xstyle={ui.grow} label="Active connections" value={ws.activeConnections} />
                <StatCard
                  xstyle={ui.grow}
                  label="Partitions"
                  value={ws.partitions.length}
                  delta={<Badge mono>{page.partitions.strategy}</Badge>}
                />
                <StatCard
                  xstyle={ui.grow}
                  label="Hot Write Log"
                  value={ws.partitions.reduce((n, p) => n + p.hotEvents, 0)}
                  delta="events"
                />
              </div>
              <div {...stylex.props(ui.row, ui.wrap)}>
                <Button
                  disabled={action.busy}
                  onClick={() =>
                    action.run(async () => {
                      await api.compactWorkspace(project, id);
                      await reload();
                    }, "Compaction complete")
                  }
                >
                  Compact now
                </Button>
                {(["json", "csv"] as const).map((format) => (
                  <a
                    key={format}
                    {...stylex.props(ui.link, ui.row, ui.pad)}
                    href={api.exportUrl(project, id, { format })}
                    download={`${id}.${format}`}
                  >
                    <Download size={13} /> Export {format.toUpperCase()}
                  </a>
                ))}
              </div>
              <Tabs
                value={tab}
                onValueChange={setTab}
                tabs={[
                  {
                    value: "partitions",
                    label: (
                      <span {...stylex.props(ui.row, ui.tight)}>
                        Partitions <Badge>{ws.partitions.length}</Badge>
                      </span>
                    ),
                  },
                  {
                    value: "snapshots",
                    label: (
                      <span {...stylex.props(ui.row, ui.tight)}>
                        Snapshots & Backups
                        {snapshots.data && <Badge>{snapshots.data.length}</Badge>}
                      </span>
                    ),
                  },
                ]}
              />
              {tab === "partitions" ? (
                <DataTable
                  label="Partitions"
                  xstyle={ui.border}
                  rows={ws.partitions}
                  getRowId={(p) => p.partitionId}
                  emptyState={
                    <EmptyState title="No active partitions" description="Partitions appear after the first write." />
                  }
                  columns={[
                    { id: "partition", header: "Partition ID", cell: (p) => <code>{p.partitionId || "default"}</code> },
                    { id: "rows", header: "Rows", cell: (p) => p.rows },
                    { id: "head", header: "Head seq", cell: (p) => p.headSeq },
                    { id: "flushed", header: "Flushed seq", cell: (p) => p.flushedSeq },
                    { id: "hot", header: "Hot events", cell: (p) => p.hotEvents },
                    { id: "segments", header: "Segments", cell: (p) => p.segments },
                    {
                      id: "storage",
                      header: "Storage bytes",
                      cell: (p) => <span title={`${p.storageBytes} bytes`}>{bytes(p.storageBytes)}</span>,
                    },
                    { id: "generation", header: "Generation", cell: (p) => p.generation },
                    {
                      id: "maintenance",
                      header: "Next maintenance",
                      cell: (p) => (p.compactAt ? timestamp(p.compactAt) : "—"),
                    },
                  ]}
                />
              ) : (
                <SnapshotsSection
                  page={page}
                  workspaceId={id}
                  paused={ws.paused}
                  snapshots={snapshots.data}
                  loading={snapshots.loading}
                  error={snapshots.error}
                  reloadSnapshots={snapshots.reload}
                  reloadWorkspace={reload}
                  onSelectWorkspace={onSelectWorkspace}
                />
              )}
              {id !== "default" && (
                <Card>
                  <CardHeader>Delete workspace</CardHeader>
                  <CardBody xstyle={ui.stack}>
                    <Field>
                      <FieldLabel>
                        Type <code>{id}</code> to permanently delete this workspace and its data.
                      </FieldLabel>
                      <TextInput value={confirm} autoComplete="off" onChange={(e) => setConfirm(e.target.value)} />
                      <FieldDescription>This ID cannot be reused.</FieldDescription>
                    </Field>
                    <div>
                      <Button
                        disabled={action.busy || confirm !== id}
                        variant="danger"
                        onClick={() =>
                          action.run(async () => {
                            await api.deleteWorkspace(project, id);
                            close();
                            await page.onRefreshProject();
                          }, "Workspace deleted")
                        }
                      >
                        Delete workspace
                      </Button>
                    </div>
                  </CardBody>
                </Card>
              )}
            </div>
          )}
        </DrawerBody>
      </DrawerContent>
      {cloning && (
        <CloneWorkspaceDialog
          page={page}
          sourceId={id}
          close={() => setCloning(false)}
          onCloned={(targetId) => {
            setCloning(false);
            onSelectWorkspace(targetId);
          }}
        />
      )}
    </Drawer>
  );
}

function CloneWorkspaceDialog({
  page,
  sourceId,
  close,
  onCloned,
}: {
  page: ConsolePageProps;
  sourceId: string;
  close: () => void;
  onCloned: (targetId: string) => void;
}) {
  const toast = useToast();
  const [targetId, setTargetId] = useState("");
  const [targetName, setTargetName] = useState("");
  const [targetIdError, setTargetIdError] = useState<string>();
  const [busy, setBusy] = useState(false);
  const [error, setError] = useState("");

  async function handleSubmit() {
    const slug = targetId.trim();
    if (!slug) {
      setTargetIdError("Target workspace ID is required.");
      return;
    }
    if (!WORKSPACE_SLUG_RE.test(slug)) {
      setTargetIdError("Start with a letter or digit and use only letters, digits, hyphens, or underscores.");
      return;
    }
    if (slug === sourceId) {
      setTargetIdError("Target workspace ID must differ from the source workspace.");
      return;
    }
    setTargetIdError(undefined);
    setError("");
    setBusy(true);
    try {
      const result = await api.cloneWorkspace(page.project.id, sourceId, {
        targetId: slug,
        targetName: targetName.trim() || undefined,
      });
      toast({
        tone: "success",
        title: `Cloned to ${result.workspace.id}`,
        description: `Copied ${result.copiedRows.toLocaleString()} ${result.copiedRows === 1 ? "row" : "rows"} from ${sourceId}.`,
      });
      await page.onRefreshProject();
      page.onSelectWorkspace(result.workspace.id);
      onCloned(result.workspace.id);
    } catch (e) {
      setError(message(e));
    } finally {
      setBusy(false);
    }
  }

  return (
    <Modal title={`Clone / Branch · ${sourceId}`} close={close} width={460}>
      <form
        noValidate
        {...stylex.props(ui.stack)}
        onSubmit={(e) => {
          e.preventDefault();
          void handleSubmit();
        }}
      >
        <p {...stylex.props(ui.muted, styles.noMargin)}>
          Create an isolated branch workspace preloaded with a point-in-time copy of all rows from{" "}
          <code>{sourceId}</code>.
        </p>
        <Field invalid={!!targetIdError}>
          <FieldLabel>Target workspace ID</FieldLabel>
          <TextInput
            value={targetId}
            maxLength={64}
            placeholder="staging-acme"
            onChange={(e) => {
              setTargetId(e.currentTarget.value);
              if (targetIdError) setTargetIdError(undefined);
            }}
          />
          {!targetIdError && (
            <FieldDescription>
              Start with a letter or digit. Use letters, digits, hyphens, and underscores.
            </FieldDescription>
          )}
          <FieldError match={!!targetIdError}>{targetIdError}</FieldError>
        </Field>
        <Field>
          <FieldLabel>Display name (optional)</FieldLabel>
          <TextInput
            value={targetName}
            maxLength={128}
            placeholder="Staging Acme"
            onChange={(e) => setTargetName(e.currentTarget.value)}
          />
        </Field>
        {error && <Status error={error} />}
        <div {...stylex.props(ui.row, ui.end)}>
          <Button type="button" disabled={busy} onClick={close}>
            Cancel
          </Button>
          <Button variant="primary" type="submit" icon={<GitBranch size={14} />} disabled={busy}>
            {busy ? "Cloning…" : "Clone workspace"}
          </Button>
        </div>
      </form>
    </Modal>
  );
}

function SnapshotsSection({
  page,
  workspaceId,
  paused,
  snapshots,
  loading,
  error,
  reloadSnapshots,
  reloadWorkspace,
  onSelectWorkspace,
}: {
  page: ConsolePageProps;
  workspaceId: string;
  paused: boolean;
  snapshots?: Snapshot[];
  loading: boolean;
  error?: unknown;
  reloadSnapshots: () => Promise<void>;
  reloadWorkspace: () => Promise<void>;
  onSelectWorkspace: (workspaceId: string) => void;
}) {
  const [label, setLabel] = useState("");
  const [restoring, setRestoring] = useState<Snapshot>();
  const [deleting, setDeleting] = useState<Snapshot>();
  const create = useAction();

  return (
    <div {...stylex.props(ui.stack)}>
      <Card>
        <CardHeader>Create snapshot</CardHeader>
        <CardBody xstyle={ui.stack}>
          <form
            noValidate
            {...stylex.props(styles.snapshotForm)}
            onSubmit={(e) => {
              e.preventDefault();
              void create.run(async () => {
                await api.createSnapshot(page.project.id, workspaceId, {
                  label: label.trim() || undefined,
                });
                setLabel("");
                await reloadSnapshots();
              }, "Snapshot created");
            }}
          >
            <TextInput
              aria-label="Snapshot label"
              placeholder="Before migration"
              maxLength={128}
              value={label}
              xstyle={ui.grow}
              onChange={(e) => setLabel(e.currentTarget.value)}
            />
            <Button
              variant="primary"
              type="submit"
              icon={<Camera size={14} />}
              disabled={create.busy || paused}
            >
              {create.busy ? "Creating…" : "Create snapshot"}
            </Button>
          </form>
          <p {...stylex.props(ui.muted, styles.noMargin)}>
            Captures every row and CRDT field state in <code>{workspaceId}</code> for point-in-time recovery or
            branching.
          </p>
          {create.error && <Status error={create.error} />}
        </CardBody>
      </Card>

      {error ? (
        <Status error={error} reload={reloadSnapshots} />
      ) : loading && !snapshots ? (
        <Status />
      ) : (
        <DataTable
          label="Snapshots & Backups"
          xstyle={ui.border}
          rows={snapshots ?? []}
          getRowId={(s) => s.id}
          emptyState={
            <EmptyState
              title="No snapshots yet"
              description="Create a snapshot before running migrations or bulk imports."
            />
          }
          columns={[
            {
              id: "label",
              header: "Label",
              cell: (s) => (
                <div {...stylex.props(styles.snapLabel)}>
                  <span>{s.label || "Untitled snapshot"}</span>
                  <span {...stylex.props(ui.muted, ui.mono, ui.small)}>{s.id.slice(0, 8)}</span>
                </div>
              ),
              compare: (a, b) => (a.label || "").localeCompare(b.label || ""),
            },
            {
              id: "created",
              header: "Created",
              cell: (s) => timestamp(s.createdAt),
              compare: (a, b) => a.createdAt - b.createdAt,
            },
            {
              id: "schemaVersion",
              header: "Schema",
              cell: (s) => <Badge mono>v{s.schemaVersion}</Badge>,
              compare: (a, b) => a.schemaVersion - b.schemaVersion,
            },
            {
              id: "rows",
              header: "Rows",
              align: "right",
              cell: (s) => s.rows.toLocaleString(),
              compare: (a, b) => a.rows - b.rows,
            },
            {
              id: "size",
              header: "Size",
              align: "right",
              cell: (s) => <span title={`${s.sizeBytes} bytes`}>{bytes(s.sizeBytes)}</span>,
              compare: (a, b) => a.sizeBytes - b.sizeBytes,
            },
            {
              id: "actions",
              header: "Actions",
              align: "right",
              cell: (s) => (
                <div {...stylex.props(ui.row, ui.end)}>
                  <Button
                    size="sm"
                    variant="ghost"
                    icon={<RotateCcw size={13} />}
                    onClick={() => setRestoring(s)}
                  >
                    Restore
                  </Button>
                  <Button
                    size="sm"
                    variant="ghost"
                    icon={<Trash2 size={13} />}
                    onClick={() => setDeleting(s)}
                  >
                    Delete
                  </Button>
                </div>
              ),
            },
          ]}
        />
      )}

      {restoring && (
        <RestoreSnapshotDialog
          page={page}
          workspaceId={workspaceId}
          snapshot={restoring}
          close={() => setRestoring(undefined)}
          onRestored={async (restoredWorkspaceId, createdNew) => {
            setRestoring(undefined);
            if (createdNew) {
              await page.onRefreshProject();
              page.onSelectWorkspace(restoredWorkspaceId);
              onSelectWorkspace(restoredWorkspaceId);
            } else {
              await reloadWorkspace();
            }
          }}
        />
      )}

      {deleting && (
        <DeleteSnapshotDialog
          projectId={page.project.id}
          workspaceId={workspaceId}
          snapshot={deleting}
          close={() => setDeleting(undefined)}
          onDeleted={async () => {
            setDeleting(undefined);
            await reloadSnapshots();
          }}
        />
      )}
    </div>
  );
}

function RestoreSnapshotDialog({
  page,
  workspaceId,
  snapshot,
  close,
  onRestored,
}: {
  page: ConsolePageProps;
  workspaceId: string;
  snapshot: Snapshot;
  close: () => void;
  onRestored: (workspaceId: string, createdNew: boolean) => Promise<void>;
}) {
  const toast = useToast();
  const [mode, setMode] = useState<"current" | "new">("current");
  const [targetId, setTargetId] = useState("");
  const [targetName, setTargetName] = useState("");
  const [targetIdError, setTargetIdError] = useState<string>();
  const [busy, setBusy] = useState(false);
  const [error, setError] = useState("");

  async function handleSubmit() {
    if (mode === "new") {
      const slug = targetId.trim();
      if (!slug) {
        setTargetIdError("Target workspace ID is required.");
        return;
      }
      if (!WORKSPACE_SLUG_RE.test(slug)) {
        setTargetIdError("Start with a letter or digit and use only letters, digits, hyphens, or underscores.");
        return;
      }
      if (slug === workspaceId) {
        setTargetIdError("Choose a different ID to restore into a new workspace.");
        return;
      }
    }
    setTargetIdError(undefined);
    setError("");
    setBusy(true);
    try {
      const body =
        mode === "new"
          ? { targetWorkspaceId: targetId.trim(), targetWorkspaceName: targetName.trim() || undefined }
          : {};
      const result = await api.restoreSnapshot(page.project.id, workspaceId, snapshot.id, body);
      toast({
        tone: "success",
        title: `Restored into ${result.workspaceId}`,
        description: `Restored ${result.restoredRows.toLocaleString()} ${result.restoredRows === 1 ? "row" : "rows"} from snapshot.`,
      });
      await onRestored(result.workspaceId, mode === "new");
    } catch (e) {
      setError(message(e));
    } finally {
      setBusy(false);
    }
  }

  return (
    <Modal title="Restore snapshot" close={close} width={480}>
      <form
        noValidate
        {...stylex.props(ui.stack)}
        onSubmit={(e) => {
          e.preventDefault();
          void handleSubmit();
        }}
      >
        <div {...stylex.props(ui.row, ui.wrap)}>
          <strong>{snapshot.label || "Untitled snapshot"}</strong>
          <Badge mono>v{snapshot.schemaVersion}</Badge>
          <Badge>{snapshot.rows.toLocaleString()} rows</Badge>
          <span {...stylex.props(ui.muted, ui.small)}>{timestamp(snapshot.createdAt)}</span>
        </div>
        <Field>
          <FieldLabel>Restore destination</FieldLabel>
          <SegmentedControl
            label="Restore destination"
            value={mode}
            onValueChange={(next) => {
              setMode(next);
              setTargetIdError(undefined);
            }}
            options={[
              { value: "current", label: `Current (${workspaceId})` },
              { value: "new", label: "New workspace" },
            ]}
          />
        </Field>
        {mode === "current" ? (
          <Alert
            tone="warning"
            title={`Restore into current workspace (${workspaceId})`}
            description="Snapshot rows will be re-applied into this workspace, overwriting matching row IDs."
          />
        ) : (
          <>
            <Field invalid={!!targetIdError}>
              <FieldLabel>New workspace ID</FieldLabel>
              <TextInput
                value={targetId}
                maxLength={64}
                placeholder={`${workspaceId}-restored`}
                onChange={(e) => {
                  setTargetId(e.currentTarget.value);
                  if (targetIdError) setTargetIdError(undefined);
                }}
              />
              {!targetIdError && (
                <FieldDescription>
                  Start with a letter or digit. Use letters, digits, hyphens, and underscores.
                </FieldDescription>
              )}
              <FieldError match={!!targetIdError}>{targetIdError}</FieldError>
            </Field>
            <Field>
              <FieldLabel>Display name (optional)</FieldLabel>
              <TextInput
                value={targetName}
                maxLength={128}
                placeholder="Restored workspace"
                onChange={(e) => setTargetName(e.currentTarget.value)}
              />
            </Field>
          </>
        )}
        {error && <Status error={error} />}
        <div {...stylex.props(ui.row, ui.end)}>
          <Button type="button" disabled={busy} onClick={close}>
            Cancel
          </Button>
          <Button variant="primary" type="submit" icon={<RotateCcw size={14} />} disabled={busy}>
            {busy ? "Restoring…" : mode === "new" ? "Restore to new workspace" : `Restore into ${workspaceId}`}
          </Button>
        </div>
      </form>
    </Modal>
  );
}

function DeleteSnapshotDialog({
  projectId,
  workspaceId,
  snapshot,
  close,
  onDeleted,
}: {
  projectId: string;
  workspaceId: string;
  snapshot: Snapshot;
  close: () => void;
  onDeleted: () => Promise<void>;
}) {
  const action = useAction();
  return (
    <Modal title="Delete snapshot?" close={close} width={420}>
      <div {...stylex.props(ui.stack)}>
        <p {...stylex.props(ui.muted, styles.noMargin)}>
          Permanently delete snapshot <strong>{snapshot.label || snapshot.id}</strong> (
          {snapshot.rows.toLocaleString()} rows, {bytes(snapshot.sizeBytes)})? This action cannot be undone.
        </p>
        {action.error && <Status error={action.error} />}
        <div {...stylex.props(ui.row, ui.end)}>
          <Button type="button" disabled={action.busy} onClick={close}>
            Cancel
          </Button>
          <Button
            variant="danger"
            disabled={action.busy}
            onClick={() =>
              action.run(async () => {
                await api.deleteSnapshot(projectId, workspaceId, snapshot.id);
                await onDeleted();
              }, "Snapshot deleted")
            }
          >
            {action.busy ? "Deleting…" : "Delete snapshot"}
          </Button>
        </div>
      </div>
    </Modal>
  );
}

const styles = stylex.create({
  noMargin: { margin: 0 },
  snapshotForm: { display: "flex", alignItems: "center", gap: 8, flexWrap: "wrap" },
  snapLabel: { display: "flex", flexDirection: "column", gap: 2, minWidth: 0 },
});
