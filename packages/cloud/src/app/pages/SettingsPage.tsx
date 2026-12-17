import * as stylex from "@stylexjs/stylex";
import {
  Alert,
  Badge,
  Button,
  Card,
  CardBody,
  CardHeader,
  Checkbox,
  CodeBlock,
  DataTable,
  EmptyState,
  Switch,
} from "@syncbase/ui";
import { Plus, Trash2 } from "lucide-react";
import { useState } from "react";
import type { ApiResults, PartitionConfig, ProjectKey, Scope } from "../../shared/types.ts";
import { api } from "../api.ts";
import type { ConsolePageProps } from "../context.ts";
import { useControlResource, useControlSync } from "../lib/control-sync.tsx";
import {
  Choice,
  date,
  Input,
  json,
  Modal,
  options,
  Page,
  PageTabs,
  s,
  Tags,
  useAction,
} from "./part4/common.tsx";

export function SettingsPage(props: ConsolePageProps) {
  const [tab, setTab] = useState("General");
  return (
    <Page title="Project Settings">
      <PageTabs labels={["General", "API Keys", "Partitioning", "Danger Zone"]} value={tab} change={setTab} />
      <div key={props.project.id} {...stylex.props(s.stack, tab !== "API Keys" && s.section)}>
        {tab === "General" && <General {...props} />}
        {tab === "API Keys" && <Keys {...props} />}
        {tab === "Partitioning" && <PartitionForm key={json(props.partitions)} props={props} initial={props.partitions} />}
        {tab === "Danger Zone" && <DangerZone {...props} />}
      </div>
    </Page>
  );
}

function General({ project, onRefreshProject }: ConsolePageProps) {
  const [draftName, setName] = useState<string>();
  const [draftShards, setShards] = useState<string>();
  const name = draftName ?? project.name;
  const shards = draftShards ?? String(project.fanoutShards ?? 4);
  const [confirm, setConfirm] = useState(false);
  const save = useAction();
  const saveShards = useAction();
  const toggle = useAction();
  const parsedShards = Number(shards);
  const validShards = Number.isInteger(parsedShards) && parsedShards >= 1 && parsedShards <= 16;
  const action = project.paused ? "Resume" : "Pause";
  return (
    <>
      <Card>
        <CardHeader>
          Project details<Badge mono>Config v{project.configVersion}</Badge>
        </CardHeader>
        <CardBody xstyle={s.stack}>
          <Input label="Project name" value={name} change={setName} maxLength={128} />
          <div {...stylex.props(s.row, s.spread)}>
            <span {...stylex.props(s.muted)}>
              Project ID · <span {...stylex.props(s.mono)}>{project.id}</span>
            </span>
            <Button
              variant="primary"
              disabled={save.busy || !name.trim() || name.trim() === project.name}
              onClick={() =>
                save.run(async () => {
                  await api.updateProject(project.id, { name: name.trim() });
                  await onRefreshProject();
                  setName(undefined);
                }, "Project renamed")
              }
            >
              Save name
            </Button>
          </div>
          {save.alert}
        </CardBody>
      </Card>
      <Card>
        <CardHeader>
          Realtime scaling
          <Badge mono>{project.fanoutShards ?? 4} shards</Badge>
        </CardHeader>
        <CardBody xstyle={s.stack}>
          <Input
            label="Realtime fan-out shards (1–16)"
            hint="Distributes WebSocket connections per workspace with cross-shard awareness relay. Changing shard count reconnects active sockets."
            value={shards}
            change={setShards}
            type="number"
            min={1}
            max={16}
          />
          <div {...stylex.props(s.row, s.spread)}>
            <span {...stylex.props(s.muted)}>Applies to every workspace in this project.</span>
            <Button
              variant="secondary"
              disabled={saveShards.busy || !validShards || parsedShards === (project.fanoutShards ?? 4)}
              onClick={() =>
                saveShards.run(async () => {
                  await api.updateProject(project.id, { fanoutShards: parsedShards });
                  await onRefreshProject();
                  setShards(undefined);
                }, "Realtime shard count updated")
              }
            >
              Update shards
            </Button>
          </div>
          {saveShards.alert}
        </CardBody>
      </Card>
      <Card>
        <CardHeader>
          Project traffic
          <Badge dot tone={project.paused ? "warning" : "success"}>
            {project.paused ? "Paused" : "Active"}
          </Badge>
        </CardHeader>
        <CardBody>
          <Switch
            label="Accept project traffic"
            description="Applies to every workspace in this project."
            checked={!project.paused}
            onCheckedChange={() => {
              toggle.clear();
              setConfirm(true);
            }}
          />
        </CardBody>
      </Card>
      {confirm && (
        <Modal
          title={`${action} project traffic?`}
          close={() => setConfirm(false)}
          busy={toggle.busy}
          footer={
            <Button
              variant={project.paused ? "primary" : "danger"}
              disabled={toggle.busy}
              onClick={() =>
                toggle.run(
                  async () => {
                    await api.updateProject(project.id, { paused: !project.paused });
                    await onRefreshProject();
                    setConfirm(false);
                  },
                  project.paused ? "Traffic resumed" : "Traffic paused",
                )
              }
            >
              {action} traffic
            </Button>
          }
        >
          <Alert
            tone="warning"
            title={
              project.paused
                ? "Clients can reconnect to active workspaces."
                : "Clients will disconnect and sync requests will fail until you resume traffic."
            }
          />
          {toggle.alert}
        </Modal>
      )}
    </>
  );
}

type KeyAction = { type: "create" } | { type: "rotate" | "revoke"; key: ProjectKey };
function Keys(props: ConsolePageProps) {
  const keys = useControlResource(useControlSync().keys, async () => (await api.keys(props.project.id)).keys);
  const [action, setAction] = useState<KeyAction>();
  return (
    <>
      <div {...stylex.props(s.row, s.spread)}>
        <span {...stylex.props(s.muted)}>
          Only publishable keys belong in client apps. Keep scoped and secret keys on your server.
        </span>
        <Button variant="primary" icon={<Plus size={14} />} onClick={() => setAction({ type: "create" })}>
          Create API Key
        </Button>
      </div>
      {keys.status}
      {keys.data && (
        <DataTable
          label="API keys"
          rows={keys.data}
          getRowId={(k) => k.id}
          emptyState={<EmptyState title="No API keys" />}
          columns={[
            { id: "name", header: "Name", cell: (k) => k.name },
            {
              id: "kind",
              header: "Kind",
              cell: (k) => (
                <Badge tone={k.kind === "secret" ? "warning" : k.kind === "scoped" ? "info" : "neutral"}>
                  {k.kind}
                </Badge>
              ),
            },
            {
              id: "preview",
              header: "Preview",
              cell: (k) => <span {...stylex.props(s.mono, styles.preview)}>{k.preview}</span>,
            },
            {
              id: "scopes",
              header: "Scopes",
              cell: (k) => (
                <div {...stylex.props(s.row, styles.scopes)}>
                  {k.scopes.length ? <Tags values={k.scopes} /> : "None"}
                </div>
              ),
            },
            { id: "used", header: "Last used", cell: (k) => (k.lastUsedAt ? date(k.lastUsedAt) : "Never") },
            { id: "created", header: "Created", cell: (k) => date(k.createdAt) },
            {
              id: "actions",
              header: "Actions",
              cell: (k) => (
                <div {...stylex.props(s.row)}>
                  <Button size="sm" onClick={() => setAction({ type: "rotate", key: k })}>
                    Rotate
                  </Button>
                  <Button
                    size="sm"
                    variant="ghost"
                    xstyle={s.danger}
                    onClick={() => setAction({ type: "revoke", key: k })}
                  >
                    Revoke
                  </Button>
                </div>
              ),
            },
          ]}
        />
      )}
      {action && <KeyDialog action={action} props={props} refresh={keys.reload} close={() => setAction(undefined)} />}
    </>
  );
}

const scopes: Scope[] = ["projects:read", "projects:write", "data:read", "data:write", "tokens:mint"];
function KeyDialog({
  action,
  props,
  refresh,
  close,
}: {
  action: KeyAction;
  props: ConsolePageProps;
  refresh: () => void;
  close: () => void;
}) {
  const [kind, setKind] = useState<ProjectKey["kind"]>("scoped");
  const [name, setName] = useState("");
  const [selected, setSelected] = useState<Scope[]>([]);
  const [result, setResult] = useState<ApiResults["createKey"]>();
  const save = useAction();
  const title = action.type === "create" ? "Create API Key" : action.type === "rotate" ? "Rotate key" : "Revoke key";
  const invalid = action.type === "create" && (!name.trim() || (kind === "scoped" && !selected.length));
  function submit() {
    const id = props.project.id;
    return save.run(async () => {
      if (action.type === "revoke") await api.deleteKey(id, action.key.id);
      else
        setResult(
          action.type === "rotate"
            ? await api.rotateKey(id, action.key.id)
            : await api.createKey(id, { name: name.trim(), kind, scopes: kind === "scoped" ? selected : undefined }),
        );
      refresh();
      if (action.type === "revoke") close();
      await props.onRefreshProject();
    });
  }
  return (
    <Modal
      title={result ? result.key.name : title}
      busy={save.busy}
      close={close}
      footer={
        !result && (
          <Button
            variant={action.type === "create" ? "primary" : "danger"}
            disabled={invalid || save.busy}
            onClick={submit}
          >
            {title}
          </Button>
        )
      }
    >
      {result ? (
        <>
          <Alert
            tone="success"
            title={
              result.key.kind === "publishable"
                ? "Use this key with an end-user JWT."
                : "Copy this key now. It won’t be shown again."
            }
          />
          <CodeBlock language={result.key.kind} code={result.token} />
        </>
      ) : action.type === "create" ? (
        <>
          <Input label="Name" value={name} change={setName} maxLength={128} placeholder="Production backend" />
          <Choice
            label="Kind"
            items={options(["scoped", "secret", "publishable"] as const)}
            value={kind}
            change={setKind}
          />
          {kind === "scoped" ? (
            <div {...stylex.props(s.compact)}>
              Scopes
              {scopes.map((scope) => (
                <Checkbox
                  key={scope}
                  label={scope}
                  checked={selected.includes(scope)}
                  onCheckedChange={(checked) =>
                    setSelected(checked ? [...selected, scope] : selected.filter((v) => v !== scope))
                  }
                />
              ))}
            </div>
          ) : (
            <Alert
              tone={kind === "secret" ? "warning" : "info"}
              title={
                kind === "secret"
                  ? "Secret keys have all project scopes."
                  : "Publishable keys identify the project. Users still need to sign in."
              }
            />
          )}
        </>
      ) : (
        <Alert
          tone="warning"
          title={`${action.key.name} will stop working immediately.`}
          description={
            action.type === "rotate"
              ? "Replace the old key in all applications that use it."
              : "This permanently removes the key."
          }
        />
      )}
      {save.alert}
    </Modal>
  );
}

const descriptions = {
  single: "One partition orders all writes in each workspace.",
  hash: "Distribute rows across a fixed number of shards by row ID.",
  syncGroup: "Route by sync group. Optionally pin a model to a named partition.",
  model: "Route each model to a named partition. Unmapped models use core.",
  field:
    "Route by a string, number or boolean field. Set it on insert and keep it immutable. Unmapped models use core.",
};
function PartitionForm({ props, initial }: { props: ConsolePageProps; initial: PartitionConfig }) {
  const [saved, setSaved] = useState(initial);
  const [strategy, setStrategy] = useState(initial.strategy);
  const [count, setCount] = useState(initial.strategy === "hash" ? String(initial.shardCount) : "4");
  const [fields, setFields] = useState(initial.strategy === "field" ? initial.fields : {});
  const [mapping, setMapping] = useState(initial.strategy === "model" ? initial.mapping : {});
  const [overrides, setOverrides] = useState(initial.strategy === "syncGroup" ? (initial.modelOverrides ?? {}) : {});
  const save = useAction();
  const models = Object.values(props.schema.models);
  const byModel = strategy === "model" || strategy === "syncGroup";
  const map = strategy === "model" ? mapping : overrides;
  const setMap = strategy === "model" ? setMapping : setOverrides;
  const draft: PartitionConfig =
    strategy === "hash"
      ? { strategy, shardCount: +count }
      : strategy === "field"
        ? { strategy, fields }
        : strategy === "model"
          ? { strategy, mapping }
          : strategy === "syncGroup"
            ? { strategy, modelOverrides: Object.keys(overrides).length ? overrides : undefined }
            : { strategy };
  const invalid = strategy === "hash" && (!Number.isInteger(+count) || +count < 1 || +count > 128);
  function assign(map: Record<string, string>, name: string, value: string) {
    const next = { ...map };
    if (value) next[name] = value;
    else delete next[name];
    return next;
  }
  return (
    <>
      <Alert
        tone="warning"
        title="Choose a strategy before the first write."
        description="Partitioning applies to every workspace. Once any workspace has active partitions, changing ownership requires a data migration. A fresh workspace in the same project won’t reset this restriction."
      />
      <Card>
        <CardHeader>
          Write distribution<Badge mono>Current: {saved.strategy}</Badge>
        </CardHeader>
        <CardBody xstyle={s.stack}>
          <Choice
            label="Strategy"
            items={options(["single", "hash", "syncGroup", "model", "field"] as const)}
            value={strategy}
            change={(v) => {
              setStrategy(v);
              save.clear();
            }}
          />
          <span {...stylex.props(s.muted)}>{descriptions[strategy]}</span>
          {strategy === "hash" && <Input label="Shard count (1–128)" type="number" value={count} change={setCount} />}
          {(byModel || strategy === "field") && (
            <div {...stylex.props(s.form)}>
              {!models.length && "Add models to configure routing."}
              {models.map((m) =>
                byModel ? (
                  <Input
                    key={m.name}
                    label={m.name}
                    placeholder={strategy === "model" ? "core" : "No override"}
                    value={map[m.name] ?? ""}
                    change={(v) => setMap(assign(map, m.name, v))}
                  />
                ) : (
                  <Choice
                    key={m.name}
                    label={m.name}
                    items={[
                      { value: "", label: "Default (core)" },
                      ...options(
                        m.fields
                          .filter((f) => ["string", "number", "boolean"].includes(f.fieldType))
                          .map((f) => f.name),
                      ),
                    ]}
                    value={fields[m.name] ?? ""}
                    change={(v) => setFields(assign(fields, m.name, v))}
                  />
                ),
              )}
            </div>
          )}
          {save.alert}
          <div {...stylex.props(s.row, s.end)}>
            <Button
              variant="primary"
              disabled={invalid || save.busy || json(saved) === json(draft)}
              onClick={() =>
                save.run(async () => {
                  setSaved(await api.updatePartitions(props.project.id, draft));
                  await props.onRefreshProject();
                }, "Partitioning saved")
              }
            >
              Save partitioning
            </Button>
          </div>
        </CardBody>
      </Card>
    </>
  );
}

function DangerZone({ project, onProjectDeleted }: ConsolePageProps) {
  const [confirm, setConfirm] = useState(false);
  const [name, setName] = useState("");
  const remove = useAction();
  return (
    <Card>
      <CardHeader xstyle={s.danger}>Delete project</CardHeader>
      <CardBody xstyle={[s.row, s.spread]}>
        <span {...stylex.props(s.muted)}>Permanently remove this project and its workspaces, users and keys.</span>
        <Button
          variant="danger"
          icon={<Trash2 size={14} />}
          onClick={() => {
            remove.clear();
            setName("");
            setConfirm(true);
          }}
        >
          Delete Project
        </Button>
        {confirm && (
          <Modal
            title={`Delete ${project.name}?`}
            close={() => setConfirm(false)}
            busy={remove.busy}
            footer={
              <Button
                variant="danger"
                disabled={name !== project.name || remove.busy}
                onClick={() =>
                  remove.run(async () => {
                    await api.deleteProject(project.id);
                    await onProjectDeleted(project.id);
                  }, "Project deleted")
                }
              >
                Delete permanently
              </Button>
            }
          >
            <Alert tone="danger" title="This action cannot be undone." />
            <Input label={`Type ${project.name} to confirm`} autoComplete="off" value={name} change={setName} />
            {remove.alert}
          </Modal>
        )}
      </CardBody>
    </Card>
  );
}

const styles = stylex.create({
  preview: { display: "block", maxWidth: 210, whiteSpace: "normal" },
  scopes: { maxWidth: 230, minWidth: 140, gap: 4 },
});
