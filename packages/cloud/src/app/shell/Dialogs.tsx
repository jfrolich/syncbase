import * as stylex from "@stylexjs/stylex";
import {
  Alert,
  Badge,
  Button,
  Card,
  CardBody,
  CardHeader,
  Checkbox,
  Drawer,
  DrawerBody,
  DrawerContent,
  DrawerHeader,
  Field,
  FieldLabel,
  TextInput,
} from "@syncbase/ui";
import { useState } from "react";
import type { CreatedProject, Project, Scope } from "../../shared/types.ts";
import { api } from "../api.ts";
import { CopyButton, Modal, Status, timestamp, ui, useAction, useResource } from "../lib/common.tsx";

export function NewProject({ close, created }: { close: () => void; created: (result: CreatedProject) => void }) {
  const [name, setName] = useState("");
  const { busy, error, run } = useAction();
  return (
    <Modal
      title="New project"
      close={() => {
        if (!busy) close();
      }}
    >
      <form
        {...stylex.props(ui.stack)}
        onSubmit={(e) => {
          e.preventDefault();
          void run(async () => created(await api.createProject({ name: name.trim() })));
        }}
      >
        <Field>
          <FieldLabel>Project name</FieldLabel>
          <TextInput
            required
            maxLength={128}
            placeholder="Acme Support"
            value={name}
            onChange={(e) => setName(e.target.value)}
          />
        </Field>
        <div {...stylex.props(ui.muted)}>
          We’ll create a default workspace and show your project keys once. Have your secret manager ready.
        </div>
        {error && <Status error={error} />}
        <Button variant="primary" type="submit" disabled={busy || !name.trim()}>
          Create project
        </Button>
      </form>
    </Modal>
  );
}

export function Handoff({ project }: { project: Project }) {
  const prompt = `Read ${location.origin}/integration.md and integrate Syncbase project ${project.id} with this app. Use SYNCBASE_SECRET_KEY from the server environment. Inspect the existing configuration, then provision the schema, partitions and access policies at POST /v1/projects/${project.id}/provision. Verify a write and query in the app’s workspace. Keep secrets out of client code and logs.`;
  return (
    <div {...stylex.props(ui.stack, ui.tight)}>
      <div {...stylex.props(ui.row, ui.between, ui.wrap)}>
        <span>Agent handoff</span>
        <CopyButton label="Copy agent prompt" value={prompt} />
      </div>
      <pre {...stylex.props(ui.mono, ui.soft, ui.border, ui.break, ui.prompt)}>{prompt}</pre>
    </div>
  );
}

function Credential({ label, value }: { label: string; value: string }) {
  return (
    <div {...stylex.props(ui.stack, ui.tight)}>
      <div {...stylex.props(ui.row, ui.between)}>
        {label}
        <CopyButton label={`Copy ${label.toLowerCase()}`} value={value} />
      </div>
      <TextInput aria-label={label} xstyle={ui.mono} value={value} readOnly onFocus={(e) => e.target.select()} />
    </div>
  );
}

export function Connect({ close, project, keys }: { close: () => void; project: Project; keys?: CreatedProject }) {
  return (
    <Modal title={`Connect agent · ${project.name}`} width={580} close={close}>
      {keys ? (
        <>
          <Alert
            tone="warning"
            title="Save these credentials now"
            description="You won’t see the secrets again. Only the publishable key belongs in client code."
          />
          <Credential label="Secret key" value={keys.secretKey} />
          <Credential label="Publishable key" value={keys.publishableKey} />
          <Credential label="Signing secret" value={keys.signingSecret} />
        </>
      ) : (
        <div {...stylex.props(ui.muted)}>
          Use your saved secret key or create one in Settings. Store it as <code>SYNCBASE_SECRET_KEY</code> in your
          agent’s server environment. The prompt contains no secrets.
        </div>
      )}
      <Handoff project={project} />
      <div {...stylex.props(ui.row, ui.between)}>
        <a {...stylex.props(ui.link)} href="/integration.md" target="_blank" rel="noreferrer">
          Integration guide ↗
        </a>
        <Button variant="primary" onClick={close}>
          {keys ? "I’ve saved my keys" : "Done"}
        </Button>
      </div>
    </Modal>
  );
}

const scopes: Scope[] = ["projects:read", "projects:write", "data:read", "data:write", "tokens:mint"];
export function AccountDrawer({ close, email }: { close: () => void; email: string }) {
  const { data, error, reload } = useResource(() => Promise.all([api.sessions(), api.pats()]), []);
  const [name, setName] = useState("");
  const [selected, setSelected] = useState<Scope[]>(["projects:read"]);
  const [issued, setIssued] = useState<{ id: string; token: string }>();
  const action = useAction();
  return (
    <Drawer
      open
      onOpenChange={(v) => {
        if (!v && !action.busy) close();
      }}
    >
      <DrawerContent width={530}>
        <DrawerHeader>Account · {email}</DrawerHeader>
        <DrawerBody>
          <div {...stylex.props(ui.stack)}>
            {action.error && <Status error={action.error} />}
            {!data || error ? (
              <Status error={error} reload={reload} />
            ) : (
              <>
                <Card>
                  <CardHeader>Sessions</CardHeader>
                  <CardBody xstyle={ui.stack}>
                    {data[0].sessions.map((s) => (
                      <div key={s.id} {...stylex.props(ui.row, ui.between, ui.wrap)}>
                        <div>
                          {timestamp(s.createdAt)}
                          <div {...stylex.props(ui.muted)}>Expires {timestamp(s.expiresAt)}</div>
                        </div>
                        {s.current ? (
                          <Badge tone="success">Current session</Badge>
                        ) : (
                          <Button
                            size="sm"
                            disabled={action.busy}
                            onClick={() =>
                              action.run(async () => {
                                await api.revokeSession(s.id);
                                await reload();
                              }, "Session revoked")
                            }
                          >
                            Revoke
                          </Button>
                        )}
                      </div>
                    ))}
                  </CardBody>
                </Card>
                <Card>
                  <CardHeader>Personal access tokens</CardHeader>
                  <CardBody xstyle={ui.stack}>
                    {data[1].pats.map((p) => (
                      <div key={p.id} {...stylex.props(ui.row, ui.between)}>
                        <div {...stylex.props(ui.break)}>
                          {p.name}
                          <div {...stylex.props(ui.muted, ui.mono)}>{p.scopes.join(", ")}</div>
                        </div>
                        <Button
                          size="sm"
                          disabled={action.busy}
                          onClick={() =>
                            action.run(async () => {
                              await api.deletePat(p.id);
                              if (issued?.id === p.id) setIssued(undefined);
                              await reload();
                            }, "Token revoked")
                          }
                        >
                          Revoke
                        </Button>
                      </div>
                    ))}
                    {issued ? (
                      <>
                        <Credential label="One-time token" value={issued.token} />
                        <Button onClick={() => setIssued(undefined)}>I’ve saved my token</Button>
                      </>
                    ) : (
                      <>
                        <Field>
                          <FieldLabel>Token name</FieldLabel>
                          <TextInput
                            placeholder="Build pipeline"
                            value={name}
                            maxLength={128}
                            onChange={(e) => setName(e.target.value)}
                          />
                        </Field>
                        <div {...stylex.props(ui.row, ui.wrap, ui.mono)}>
                          {scopes.map((s) => (
                            <Checkbox
                              key={s}
                              label={s}
                              checked={selected.includes(s)}
                              onCheckedChange={(v) =>
                                setSelected(v ? [...selected, s] : selected.filter((x) => x !== s))
                              }
                            />
                          ))}
                        </div>
                        <Button
                          variant="primary"
                          disabled={!name.trim() || !selected.length || action.busy}
                          onClick={() =>
                            action.run(async () => {
                              const { pat, token } = await api.createPat({ name: name.trim(), scopes: selected });
                              setIssued({ id: pat.id, token });
                              setName("");
                              await reload();
                            })
                          }
                        >
                          Create token
                        </Button>
                      </>
                    )}
                  </CardBody>
                </Card>
              </>
            )}
          </div>
        </DrawerBody>
      </DrawerContent>
    </Drawer>
  );
}
