import * as stylex from "@stylexjs/stylex";
import { Alert, Badge, Button, Card, CardBody, CardHeader, CodeBlock, DataTable, EmptyState, TextInput } from "@syncbase/ui";
import { ExternalLink, Globe, Plus, Rocket, Trash2 } from "lucide-react";
import { type FormEvent, useState } from "react";
import type { Hosting } from "../../shared/types.ts";
import { api, CloudApiError } from "../api.ts";
import type { ConsolePageProps } from "../context.ts";
import { bytes, Modal, Status, timestamp, ui, useAction, useResource } from "../lib/common.tsx";
import { useControlSync } from "../lib/control-sync.tsx";

const CONFIG = (origin: string) => `{
  "url": ${JSON.stringify(origin)},
  "site": "site",
  "server": {
    "main": "src/server.ts",
    "objects": { "ROOM": "Room" },
    "compatibilityDate": "2026-12-07"
  }
}`;

export function HostingPage({ project }: ConsolePageProps) {
  const live = useControlSync();
  const { data, setData, error, reload } = useResource(() => api.hosting(project.id), [project.id, live.refreshVersion]);
  if (error instanceof CloudApiError && error.status === 501) return (
    <div {...stylex.props(ui.page)}><Card><EmptyState icon={<Rocket size={20} />} title="Hosting is off" description="Whoever runs this Syncbase Cloud has not set up a domain for hosted apps." /></Card></div>
  );
  if (!data) return <div {...stylex.props(ui.page)}><Status error={error} reload={reload} /></div>;
  const shared = { projectId: project.id, hosting: data, changed: setData, reload };
  return (
    <div {...stylex.props(ui.page)}>
      <div {...stylex.props(ui.stack)}>
        <div {...stylex.props(ui.row, ui.wrap, ui.between)}>
          <div {...stylex.props(ui.stack, ui.tight)}>
            <h1 {...stylex.props(ui.title)}>Hosting</h1>
            <p {...stylex.props(styles.lede)}>A site, server code or both, at an address of this project or on your own domain.</p>
          </div>
          {data.deployment && <Button icon={<ExternalLink size={14} />} onClick={() => window.open(data.url, "_blank", "noopener")}>Open app</Button>}
        </div>
        <Deployments {...shared} />
        <Address {...shared} />
        <Domains {...shared} />
        <Secrets {...shared} />
      </div>
    </div>
  );
}

interface Section { projectId: string; hosting: Hosting; changed: (hosting: Hosting) => void; reload: () => Promise<void> }

function Deployments({ projectId, hosting, reload }: Section) {
  const { busy, error, run } = useAction();
  if (!hosting.deployments.length) return (
    <Card>
      <CardHeader>Deploy your app</CardHeader>
      <CardBody xstyle={ui.stack}>
        <p {...stylex.props(styles.lede)}>Save this as syncbase.json, set SYNCBASE_SECRET_KEY to a secret key of this project, and run the command. Leave out <code>site</code> or <code>server</code> if you have only one of them. <a href="/hosting.md" target="_blank" rel="noreferrer" {...stylex.props(ui.link)}>Read the guide</a></p>
        <CodeBlock language="json" code={CONFIG(location.origin)} />
        <CodeBlock language="sh" code="bunx @syncbase/cli deploy" />
      </CardBody>
    </Card>
  );
  return (
    <div {...stylex.props(ui.stack, ui.tight)}>
      {error && <Alert tone="danger" title={error} />}
      <DataTable
        label="Deployments"
        xstyle={ui.border}
        rows={hosting.deployments}
        getRowId={d => d.id}
        columns={[
          { id: "created", header: "Deployed", cell: d => <div {...stylex.props(ui.row)}>{timestamp(d.createdAt)}{d.id === hosting.deployment && <Badge tone="success">Live</Badge>}</div> },
          { id: "content", header: "Content", cell: d => [d.files && `${d.files} ${d.files === 1 ? "file" : "files"}`, d.server && "server", d.objects.length && d.objects.join(", ")].filter(Boolean).join(" · ") },
          { id: "size", header: "Size", cell: d => bytes(d.sizeBytes) },
          { id: "actions", header: "Actions", align: "right", cell: d => d.id !== hosting.deployment && (
            <Button size="sm" variant="ghost" disabled={busy} onClick={() => void run(async () => { await api.activateDeployment(projectId, d.id); await reload(); }, "The app is back on this version")}>Make live</Button>
          ) },
        ]}
      />
    </div>
  );
}

function Address({ projectId, hosting, changed }: Section) {
  const { busy, error, run } = useAction();
  const [name, setName] = useState(hosting.name ?? "");
  const base = new URL(hosting.url).hostname.split(".").slice(1).join(".");
  return (
    <Card>
      <CardHeader>Address</CardHeader>
      <CardBody xstyle={ui.stack}>
        <form {...stylex.props(ui.row, ui.wrap)} onSubmit={(e: FormEvent) => { e.preventDefault(); void run(async () => changed(await api.updateHosting(projectId, { name: name.trim() || null })), "Address saved"); }}>
          <TextInput aria-label="Name" placeholder={projectId} value={name} onChange={e => setName(e.target.value)} xstyle={ui.auto} />
          <span {...stylex.props(ui.muted)}>.{base}</span>
          <Button type="submit" disabled={busy || (name.trim() || null) === hosting.name}>Save</Button>
        </form>
        {error && <Alert tone="danger" title={error} />}
      </CardBody>
    </Card>
  );
}

function Domains({ projectId, hosting, reload }: Section) {
  const { busy, error, run } = useAction();
  const [host, setHost] = useState("");
  const [removing, setRemoving] = useState<string | null>(null);
  return (
    <Card>
      <CardHeader>Your own domains</CardHeader>
      <CardBody xstyle={ui.stack}>
        {hosting.domains.map(d => (
          <div key={d.host} {...stylex.props(ui.stack, ui.tight)}>
            <div {...stylex.props(ui.row, ui.between)}>
              <div {...stylex.props(ui.row)}><Globe size={14} />{d.host}<Badge tone={d.verified ? "success" : "warning"}>{d.verified ? "Connected" : "Waiting for DNS"}</Badge></div>
              <div {...stylex.props(ui.row)}>
                {!d.verified && <Button size="sm" disabled={busy} onClick={() => void run(async () => { await api.verifyDomain(projectId, d.host); await reload(); }, `${d.host} is connected`)}>Check DNS</Button>}
                <Button size="sm" variant="ghost" iconOnly aria-label={`Remove ${d.host}`} onClick={() => setRemoving(d.host)}><Trash2 size={13} /></Button>
              </div>
            </div>
            {!d.verified && <CodeBlock language="text" code={d.records.map(r => `${r.type.padEnd(6)}${r.name}  ${r.value}`).join("\n")} />}
          </div>
        ))}
        <form {...stylex.props(ui.row, ui.wrap)} onSubmit={(e: FormEvent) => { e.preventDefault(); void run(async () => { await api.addDomain(projectId, { host }); setHost(""); await reload(); }); }}>
          <TextInput aria-label="Domain" placeholder="www.example.com" value={host} onChange={e => setHost(e.target.value)} xstyle={ui.auto} />
          <Button type="submit" icon={<Plus size={14} />} disabled={busy || !host.trim()}>Add domain</Button>
        </form>
        {error && <Alert tone="danger" title={error} />}
      </CardBody>
      {removing && (
        <Modal title={`Remove ${removing}?`} close={() => setRemoving(null)}>
          <p {...stylex.props(styles.lede)}>Visitors to this address no longer reach the app.</p>
          <div {...stylex.props(ui.row, ui.end)}>
            <Button onClick={() => setRemoving(null)}>Cancel</Button>
            <Button variant="danger" disabled={busy} onClick={() => void run(async () => { await api.removeDomain(projectId, removing); setRemoving(null); await reload(); })}>Remove domain</Button>
          </div>
        </Modal>
      )}
    </Card>
  );
}

function Secrets({ projectId, hosting, reload }: Section) {
  const { busy, error, run } = useAction();
  const [name, setName] = useState(""), [value, setValue] = useState("");
  return (
    <Card>
      <CardHeader>Secrets</CardHeader>
      <CardBody xstyle={ui.stack}>
        <p {...stylex.props(styles.lede)}>Your server code reads these from <code>env</code>. A saved value can be replaced, not read back.</p>
        {hosting.secrets.map(secret => (
          <div key={secret} {...stylex.props(ui.row, ui.between)}>
            <span {...stylex.props(ui.mono)}>{secret}</span>
            <Button size="sm" variant="ghost" iconOnly aria-label={`Remove ${secret}`} disabled={busy} onClick={() => void run(async () => { await api.updateHostingSecrets(projectId, { [secret]: null }); await reload(); }, `${secret} is removed`)}><Trash2 size={13} /></Button>
          </div>
        ))}
        <form {...stylex.props(ui.row, ui.wrap)} onSubmit={(e: FormEvent) => { e.preventDefault(); void run(async () => { await api.updateHostingSecrets(projectId, { [name.trim()]: value }); setName(""); setValue(""); await reload(); }, "Secret saved"); }}>
          <TextInput aria-label="Secret name" placeholder="API_KEY" value={name} onChange={e => setName(e.target.value)} xstyle={ui.auto} />
          <TextInput aria-label="Secret value" type="password" autoComplete="off" placeholder="Value" value={value} onChange={e => setValue(e.target.value)} xstyle={ui.auto} />
          <Button type="submit" disabled={busy || !name.trim() || !value}>Save secret</Button>
        </form>
        {error && <Alert tone="danger" title={error} />}
      </CardBody>
    </Card>
  );
}

const styles = stylex.create({ lede: { margin: 0, maxWidth: 640, lineHeight: 1.5 } });
