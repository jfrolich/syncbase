import * as stylex from "@stylexjs/stylex";
import {
  Alert,
  Badge,
  Button,
  Card,
  CardBody,
  CardHeader,
  CodeBlock,
  DataTable,
  Drawer,
  DrawerBody,
  DrawerContent,
  DrawerHeader,
  EmptyState,
  Select,
} from "@syncbase/ui";
import { Pause, Play, Radio, RefreshCw, Send } from "lucide-react";
import { useEffect, useState } from "react";
import type { MutationOp, RealtimeEvent, ServerBatch } from "../../shared/types.ts";
import { api } from "../api.ts";
import type { ConsolePageProps } from "../context.ts";
import {
  Choice,
  csvList,
  Input,
  json,
  JsonInput,
  modelName,
  NoModels,
  options,
  Page,
  s,
  Tags,
  useAction,
  useLoad,
  workspaceOptions,
} from "./part4/common.tsx";
import { exampleFields, exampleGroup } from "./part4/examples.ts";

export function RealtimePage(props: ConsolePageProps) {
  return (
    <Page
      title="Realtime Inspector"
      actions={
        <Select
          label="Workspace"
          appearance="pill"
          options={workspaceOptions(props)}
          value={props.workspaceId}
          onValueChange={props.onSelectWorkspace}
        />
      }
    >
      {props.workspaceId ? (
        <Inspector key={`${props.project.id}:${props.workspaceId}`} {...props} />
      ) : (
        <EmptyState title="Select a workspace to inspect realtime activity" />
      )}
    </Page>
  );
}

function duration(start: number) {
  const seconds = Math.max(0, Math.floor((Date.now() - start) / 1000));
  if (seconds < 60) return `${seconds}s`;
  const minutes = Math.floor(seconds / 60);
  return minutes < 60 ? `${minutes}m ${seconds % 60}s` : `${Math.floor(minutes / 60)}h ${minutes % 60}m`;
}

type Item = { batch: ServerBatch; event: ServerBatch["events"][number]; time: number };
function Inspector(props: ConsolePageProps) {
  const { project, workspaceId } = props;
  const clients = useLoad(() => api.connections(project.id, workspaceId), 5000);
  const [stream, setStream] = useState<"Connecting" | "Live" | "Paused" | "Disconnected">("Connecting");
  const [items, setItems] = useState<Item[]>([]);
  const [detail, setDetail] = useState<Item>();
  const [model, setModel] = useState("");
  const [op, setOp] = useState("");
  const connected = stream === "Connecting" || stream === "Live";
  useEffect(() => {
    if (!connected) return;
    const socket = new WebSocket(api.realtimeStreamUrl(project.id, workspaceId));
    socket.onopen = () => setStream("Live");
    socket.onclose = () => setStream("Disconnected");
    socket.onmessage = (e) => {
      const frame: RealtimeEvent = JSON.parse(e.data);
      if (frame.type !== "delta" || frame.workspaceId !== workspaceId) return;
      const time = Date.now();
      const arrivals = frame.batch.events.map((event) => ({ event, batch: frame.batch, time })).reverse();
      setItems((previous) => [...arrivals, ...previous].slice(0, 200));
    };
    return () => {
      socket.onmessage = socket.onopen = socket.onclose = null;
      socket.close();
    };
  }, [project.id, workspaceId, connected]);
  const visible = items.filter(({ event }) => (!model || event.op.model === model) && (!op || event.op.op === op));
  return (
    <>
      <Card>
        <CardHeader xstyle={s.wrap}>
          <div {...stylex.props(s.row)}>
            Active Connections<Badge>{clients.data?.connections.length ?? "…"}</Badge>
          </div>
          <Button size="sm" icon={<RefreshCw size={13} />} onClick={clients.refresh}>
            Refresh
          </Button>
        </CardHeader>
        {clients.status}
        {clients.data && (
          <DataTable
            label="Active connections"
            rows={clients.data.connections}
            xstyle={styles.clients}
            getRowId={(c) => `${c.shard}:${c.clientId}`}
            emptyState={<EmptyState title="No active clients" />}
            columns={[
              { id: "client", header: "Client ID", cell: (c) => <span {...stylex.props(s.mono)}>{c.clientId}</span> },
              { id: "user", header: "User ID", cell: (c) => <span {...stylex.props(s.mono)}>{c.userId}</span> },
              { id: "workspace", header: "Workspace", cell: (c) => c.workspaceId },
              { id: "shard", header: "Shard", cell: (c) => <Badge mono>{c.shard}</Badge> },
              {
                id: "groups",
                header: "Sync groups",
                cell: (c) => (
                  <div {...stylex.props(s.row)}>
                    <Tags values={c.syncGroups} />
                  </div>
                ),
              },
              {
                id: "duration",
                header: "Connected",
                cell: (c) => duration(c.connectedAt),
                compare: (a, b) => b.connectedAt - a.connectedAt,
              },
            ]}
          />
        )}
      </Card>
      <div {...stylex.props(s.pair)}>
        <Card>
          <CardHeader xstyle={s.wrap}>
            <div {...stylex.props(s.row)}>
              Live Delta Event Stream
              <Badge dot tone={stream === "Live" ? "success" : stream === "Disconnected" ? "danger" : "neutral"}>
                {stream}
              </Badge>
            </div>
            <Button
              size="sm"
              icon={connected ? <Pause size={12} /> : <Play size={12} />}
              onClick={() => setStream(connected ? "Paused" : "Connecting")}
            >
              {connected ? "Pause Stream" : "Connect"}
            </Button>
          </CardHeader>
          <CardBody xstyle={s.row}>
            <Select
              label="Filter model"
              value={model}
              appearance="pill"
              options={[{ value: "", label: "All models" }, ...options(Object.keys(props.schema.models))]}
              onValueChange={setModel}
            />
            <Select
              label="Filter operation"
              value={op}
              appearance="pill"
              options={[
                { value: "", label: "All operations" },
                ...options(["put", "patch", "delete", "crdtUpdate", "crdtCheckpoint", "command", "batch"]),
              ]}
              onValueChange={setOp}
            />
            <Button size="sm" variant="ghost" disabled={!items.length} onClick={() => setItems([])}>
              Clear
            </Button>
          </CardBody>
          {stream === "Disconnected" && (
            <Alert tone="warning" title="The stream closed. Connect to resume receiving events." />
          )}
          <div {...stylex.props(styles.feed)}>
            {!visible.length && (
              <EmptyState
                icon={<Radio size={18} />}
                title={items.length ? "No matching events" : connected ? "Waiting for deltas" : "Stream offline"}
                description="The latest 200 events appear here, newest first."
              />
            )}
            {visible.map((item) => (
              <Button
                variant="ghost"
                key={`${item.event.partitionId ?? item.batch.partitionId}:${item.event.seq}`}
                xstyle={styles.event}
                onClick={() => setDetail(item)}
              >
                <span {...stylex.props(s.muted, s.mono)}>{new Date(item.time).toLocaleTimeString()}</span>
                <Badge mono tone={item.event.op.op === "delete" ? "danger" : "accent"}>
                  {item.event.op.op}
                </Badge>
                <span {...stylex.props(s.mono)}>
                  {item.event.op.model} / {item.event.op.id}
                </span>
                <Badge mono>#{item.event.seq}</Badge>
              </Button>
            ))}
          </div>
        </Card>
        <Card>
          <CardHeader>Test Mutation Publisher</CardHeader>
          {modelName(props) ? <Publisher key={modelName(props)} {...props} /> : <NoModels props={props} />}
        </Card>
      </div>
      {detail && (
        <Drawer
          open
          onOpenChange={(open) => {
            if (!open) setDetail(undefined);
          }}
        >
          <DrawerContent width={600}>
            <DrawerHeader>Server batch · #{detail.event.seq}</DrawerHeader>
            <DrawerBody>
              <CodeBlock language="ServerBatch" code={json(detail.batch)} maxHeight="80vh" />
            </DrawerBody>
          </DrawerContent>
        </Drawer>
      )}
    </>
  );
}

function Publisher(props: ConsolePageProps) {
  const model = modelName(props);
  const schema = props.schema.models[model]!;
  const [op, setOp] = useState<"put" | "patch" | "delete">("put");
  const [id, setId] = useState(() => crypto.randomUUID() as string);
  const [fields, setFields] = useState(() => json(exampleFields(schema)));
  const [groups, setGroups] = useState("");
  const publish = useAction();
  function submit() {
    return publish.run(async () => {
      const syncGroups = csvList(groups);
      const mutation: MutationOp =
        op === "delete" ? { op, model, id } : { op, model, id, fields: JSON.parse(fields), syncGroups };
      if (mutation.op === "patch" && !syncGroups.length) delete mutation.syncGroups;
      const batch = await api.mutate(props.project.id, props.workspaceId, {
        mutations: [{ localSeq: 1, clientEventId: crypto.randomUUID(), op: mutation }],
      });
      if (batch.rejected.length) throw new Error(batch.rejected.map((r) => r.reason).join("; "));
    }, "Mutation committed");
  }
  return (
    <CardBody xstyle={s.stack}>
      <div {...stylex.props(s.form)}>
        <Choice
          label="Model"
          value={model}
          items={options(Object.keys(props.schema.models))}
          change={props.onSelectModel}
        />
        <Choice label="Operation" value={op} items={options(["put", "patch", "delete"] as const)} change={setOp} />
      </div>
      <Input label="Row ID" value={id} change={setId} />
      {op !== "delete" && (
        <>
          <JsonInput label="Fields JSON" value={fields} change={setFields} />
          <Input
            label="Sync groups"
            value={groups}
            change={setGroups}
            placeholder={exampleGroup(schema)}
            hint={
              op === "put"
                ? "Separate with commas. Blank makes the row public in this workspace."
                : "Leave blank to preserve existing groups."
            }
          />
        </>
      )}
      <Alert tone="warning" title={`This writes to ${props.workspaceId} as an administrator.`} />
      {publish.alert}
      <Button
        variant={op === "delete" ? "danger" : "primary"}
        icon={<Send size={14} />}
        disabled={publish.busy || !id.trim()}
        onClick={submit}
      >
        {op === "delete" ? "Delete row" : "Publish mutation"}
      </Button>
    </CardBody>
  );
}

const styles = stylex.create({
  clients: { maxHeight: 240 },
  feed: { maxHeight: 410, overflow: "auto" },
  event: {
    display: "flex",
    width: "100%",
    minHeight: 36,
    height: "auto",
    flexWrap: "wrap",
    justifyContent: "flex-start",
    whiteSpace: "normal",
    padding: "8px 14px",
    borderRadius: 0,
  },
});
