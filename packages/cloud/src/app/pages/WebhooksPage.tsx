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
  Drawer,
  DrawerBody,
  DrawerContent,
  DrawerFooter,
  DrawerHeader,
  EmptyState,
  Field,
  FieldDescription,
  FieldError,
  FieldLabel,
  Switch,
  TextInput,
  useToast,
} from "@syncbase/ui";
import { color, font, radius, text } from "@syncbase/ui/tokens.stylex";
import {
  ChevronDown,
  ChevronRight,
  Eye,
  EyeOff,
  History,
  Pencil,
  Plus,
  RefreshCw,
  Send,
  ShieldCheck,
  Trash2,
  Webhook as WebhookIcon,
} from "lucide-react";
import { type FormEvent, useId, useState } from "react";
import type { Webhook, WebhookDelivery, WebhookEvent } from "../../shared/types.ts";
import { api } from "../api.ts";
import type { ConsolePageProps } from "../context.ts";
import { CopyButton, Modal, Status, message, timestamp, ui, useAction, useResource } from "../lib/common.tsx";
import { useControlSync } from "../lib/control-sync.tsx";

const EVENT_OPTIONS: readonly { value: WebhookEvent; label: string; description: string }[] = [
  { value: "put", label: "Insert (put)", description: "New record created or replaced" },
  { value: "patch", label: "Update (patch)", description: "Existing record modified" },
  { value: "delete", label: "Delete (delete)", description: "Record removed" },
];

const SIGNATURE_SNIPPET = `// Header format: X-Syncbase-Signature: t=<ms>,v1=<hex>
const header = req.headers.get("x-syncbase-signature") ?? "";
const parts = Object.fromEntries(header.split(",").map((p) => p.split("=")));
const key = await crypto.subtle.importKey(
  "raw",
  new TextEncoder().encode(process.env.WEBHOOK_SECRET!),
  { name: "HMAC", hash: "SHA-256" },
  false,
  ["sign"],
);
const mac = await crypto.subtle.sign(
  "HMAC",
  key,
  new TextEncoder().encode(\`\${parts.t}.\${rawBody}\`),
);
const expected = [...new Uint8Array(mac)]
  .map((b) => b.toString(16).padStart(2, "0"))
  .join("");
const isValid = expected === parts.v1;`;

function eventTone(event: WebhookDelivery["event"]): "success" | "info" | "danger" | "accent" {
  if (event === "put") return "success";
  if (event === "patch") return "info";
  if (event === "delete") return "danger";
  return "accent";
}

function prettyPreview(raw: string): string {
  if (!raw) return "(empty)";
  try {
    return JSON.stringify(JSON.parse(raw), null, 2);
  } catch {
    return raw;
  }
}

function formatStatusLabel(delivery: Pick<WebhookDelivery, "status">): string {
  if (delivery.status === 0) return "ERR";
  if (delivery.status === 200) return "200 OK";
  return String(delivery.status);
}

export function WebhooksPage(props: ConsolePageProps) {
  const projectId = props.project.id;
  const toast = useToast();
  const live = useControlSync();
  // Names, workspace filters, signing details and custom headers stay on HTTP.
  const {
    data: details,
    setData: setWebhooks,
    loading,
    error,
    reload,
  } = useResource(async () => (await api.webhooks(projectId)).webhooks, [projectId, props.project.configVersion, live.refreshVersion]);
  const webhooks = live.webhooks && details ? details.flatMap(hook => {
    const meta = live.webhooks!.find(w => w.id === hook.id);
    return meta ? [{ ...hook, enabled: meta.enabled, models: meta.models, events: meta.events }] : [];
  }) : details;

  const [drawerMode, setDrawerMode] = useState<{ kind: "create" } | { kind: "edit"; webhook: Webhook } | null>(null);
  const [deliveriesTarget, setDeliveriesTarget] = useState<Webhook | null>(null);
  const [deleteTarget, setDeleteTarget] = useState<Webhook | null>(null);
  const [togglingId, setTogglingId] = useState<string | null>(null);
  const [testingId, setTestingId] = useState<string | null>(null);
  const [deliveriesVersion, setDeliveriesVersion] = useState(0);

  async function handleToggleEnabled(wh: Webhook, enabled: boolean) {
    setTogglingId(wh.id);
    try {
      const { webhook: updated } = await api.updateWebhook(projectId, wh.id, { enabled });
      setWebhooks((prev) => prev?.map((item) => (item.id === updated.id ? updated : item)));
      toast({
        tone: "success",
        title: enabled ? `Enabled "${wh.name}"` : `Disabled "${wh.name}"`,
      });
    } catch (err) {
      toast({ tone: "danger", title: message(err) });
    } finally {
      setTogglingId(null);
    }
  }

  async function handleSendTest(wh: Webhook) {
    setTestingId(wh.id);
    try {
      const { delivery } = await api.testWebhook(projectId, wh.id);
      setDeliveriesVersion((v) => v + 1);
      toast({
        tone: delivery.ok ? "success" : "danger",
        title: delivery.ok
          ? `Test delivered (${formatStatusLabel(delivery)} · ${delivery.durationMs}ms)`
          : `Test delivery failed (${formatStatusLabel(delivery)})`,
        description: delivery.ok ? wh.name : delivery.responsePreview || wh.url,
        action: {
          label: "View deliveries",
          onClick: () => setDeliveriesTarget(wh),
        },
      });
    } catch (err) {
      toast({ tone: "danger", title: message(err) });
    } finally {
      setTestingId(null);
    }
  }

  const list = webhooks ?? [];
  const history = list.find(wh => wh.id === deliveriesTarget?.id);

  return (
    <div {...stylex.props(ui.page)}>
      <div {...stylex.props(ui.stack)}>
        <div {...stylex.props(ui.row, ui.wrap, ui.between)}>
          <div {...stylex.props(ui.stack, ui.tight)}>
            <div {...stylex.props(ui.row)}>
              <h1 {...stylex.props(ui.title)}>Database Webhooks</h1>
              {webhooks && <Badge>{webhooks.length}</Badge>}
            </div>
            <p {...stylex.props(styles.subtitle)}>
              Send signed HTTP POST requests to your services whenever records are inserted, updated, or deleted.
            </p>
          </div>
          <Button variant="primary" icon={<Plus size={15} />} onClick={() => setDrawerMode({ kind: "create" })}>
            Create webhook
          </Button>
        </div>

        {error ? (
          <Status error={error} reload={reload} />
        ) : loading && !webhooks ? (
          <Status />
        ) : list.length === 0 ? (
          <div {...stylex.props(ui.stack)}>
            <Card>
              <EmptyState
                icon={<WebhookIcon size={20} />}
                title="No database webhooks yet"
                description="Trigger external workflows, sync downstream indexes, or send notifications in real time whenever data changes."
                action={
                  <Button
                    variant="primary"
                    icon={<Plus size={15} />}
                    onClick={() => setDrawerMode({ kind: "create" })}
                  >
                    Create webhook
                  </Button>
                }
              />
            </Card>
            <Card>
              <CardHeader>
                <div {...stylex.props(ui.row)}>
                  <ShieldCheck size={15} />
                  Verifying webhook signatures
                </div>
              </CardHeader>
              <CardBody xstyle={ui.stack}>
                <p {...stylex.props(styles.subtitle)}>
                  Every delivery includes an <code {...stylex.props(styles.inlineCode)}>X-Syncbase-Signature</code>{" "}
                  header formatted as <code {...stylex.props(styles.inlineCode)}>t=&lt;ms&gt;,v1=&lt;hex&gt;</code>,
                  signed with HMAC-SHA256 over <code {...stylex.props(styles.inlineCode)}>&lt;t&gt;.&lt;body&gt;</code>{" "}
                  using your webhook&apos;s signing secret.
                </p>
                <CodeBlock language="ts" code={SIGNATURE_SNIPPET} maxHeight={260} />
              </CardBody>
            </Card>
          </div>
        ) : (
          <DataTable
            label="Database webhooks"
            xstyle={ui.border}
            rows={list}
            getRowId={(wh) => wh.id}
            columns={[
              {
                id: "name",
                header: "Name",
                compare: (a, b) => a.name.localeCompare(b.name),
                cell: (wh) => (
                  <div {...stylex.props(styles.nameCell)}>
                    <span {...stylex.props(styles.nameText)}>{wh.name}</span>
                    <span {...stylex.props(styles.metaText)}>{timestamp(wh.createdAt)}</span>
                  </div>
                ),
              },
              {
                id: "url",
                header: "Target URL",
                compare: (a, b) => a.url.localeCompare(b.url),
                cell: (wh) => (
                  <span title={wh.url} {...stylex.props(styles.urlCell)}>
                    {wh.url}
                  </span>
                ),
              },
              {
                id: "triggers",
                header: "Triggers",
                cell: (wh) => (
                  <div {...stylex.props(styles.triggersCell)}>
                    <div {...stylex.props(styles.badgeGroup)}>
                      {wh.events.map((ev) => (
                        <Badge key={ev} mono tone={eventTone(ev)}>
                          {ev}
                        </Badge>
                      ))}
                    </div>
                    <div {...stylex.props(styles.badgeGroup)}>
                      {wh.models.length === 0 ? (
                        <Badge>All models</Badge>
                      ) : (
                        <>
                          {wh.models.slice(0, 2).map((m) => (
                            <Badge key={m} mono>
                              {m}
                            </Badge>
                          ))}
                          {wh.models.length > 2 && <Badge>+{wh.models.length - 2} models</Badge>}
                        </>
                      )}
                      {wh.workspaces.length === 0 ? (
                        <Badge>All workspaces</Badge>
                      ) : (
                        <>
                          {wh.workspaces.slice(0, 2).map((ws) => (
                            <Badge key={ws} mono tone="accent">
                              {ws}
                            </Badge>
                          ))}
                          {wh.workspaces.length > 2 && <Badge>+{wh.workspaces.length - 2} ws</Badge>}
                        </>
                      )}
                    </div>
                  </div>
                ),
              },
              {
                id: "enabled",
                header: "Enabled",
                cell: (wh) => (
                  <Switch
                    size="sm"
                    aria-label={`Enable ${wh.name}`}
                    checked={wh.enabled}
                    disabled={togglingId === wh.id}
                    onCheckedChange={(checked) => void handleToggleEnabled(wh, checked)}
                  />
                ),
              },
              {
                id: "actions",
                header: "Actions",
                align: "right",
                cell: (wh) => (
                  <div {...stylex.props(ui.row, ui.end)}>
                    <Button
                      size="sm"
                      variant="ghost"
                      icon={<Send size={13} />}
                      disabled={testingId === wh.id}
                      onClick={() => void handleSendTest(wh)}
                    >
                      {testingId === wh.id ? "Sending…" : "Send test"}
                    </Button>
                    <Button
                      size="sm"
                      variant="ghost"
                      icon={<History size={13} />}
                      onClick={() => setDeliveriesTarget(wh)}
                    >
                      Deliveries
                    </Button>
                    <Button
                      size="sm"
                      variant="ghost"
                      icon={<Pencil size={13} />}
                      onClick={() => setDrawerMode({ kind: "edit", webhook: wh })}
                    >
                      Edit
                    </Button>
                    <Button
                      size="sm"
                      variant="ghost"
                      icon={<Trash2 size={13} />}
                      aria-label={`Delete ${wh.name}`}
                      onClick={() => setDeleteTarget(wh)}
                    >
                      Delete
                    </Button>
                  </div>
                ),
              },
            ]}
          />
        )}

        {drawerMode && (
          <WebhookFormDrawer
            props={props}
            editing={drawerMode.kind === "edit" ? drawerMode.webhook : null}
            onClose={() => setDrawerMode(null)}
            onSaved={(saved) => {
              setWebhooks((prev) => {
                const current = prev ?? [];
                const exists = current.some((item) => item.id === saved.id);
                return exists
                  ? current.map((item) => (item.id === saved.id ? saved : item))
                  : [saved, ...current];
              });
              setDeliveriesTarget((prev) => (prev?.id === saved.id ? saved : prev));
              setDrawerMode(null);
            }}
          />
        )}

        {history && (
          <DeliveryHistoryDrawer
            key={`${projectId}:${history.id}`}
            projectId={projectId}
            webhook={history}
            refreshSignal={deliveriesVersion}
            onClose={() => setDeliveriesTarget(null)}
          />
        )}

        {deleteTarget && (
          <DeleteWebhookModal
            projectId={projectId}
            webhook={deleteTarget}
            onClose={() => setDeleteTarget(null)}
            onDeleted={(deletedId) => {
              setWebhooks((prev) => prev?.filter((item) => item.id !== deletedId));
              if (deliveriesTarget?.id === deletedId) setDeliveriesTarget(null);
              setDeleteTarget(null);
            }}
          />
        )}
      </div>
    </div>
  );
}

interface HeaderRow {
  id: number;
  key: string;
  value: string;
}

interface FormErrors {
  name?: string;
  url?: string;
  events?: string;
  headers?: string;
}

function validateClientUrl(raw: string): string | undefined {
  const trimmed = raw.trim();
  if (!trimmed) return "Endpoint URL is required";
  let parsed: URL;
  try {
    parsed = new URL(trimmed);
  } catch {
    return "Enter a valid http:// or https:// URL";
  }
  if (parsed.protocol !== "https:" && parsed.protocol !== "http:") {
    return "Endpoint URL must start with http:// or https://";
  }
  if (parsed.username !== "" || parsed.password !== "") {
    return "Endpoint URL must not include embedded credentials";
  }
  if (!parsed.hostname) {
    return "Endpoint URL must include a valid host";
  }
  return undefined;
}

function WebhookFormDrawer({
  props,
  editing,
  onClose,
  onSaved,
}: {
  props: ConsolePageProps;
  editing: Webhook | null;
  onClose: () => void;
  onSaved: (webhook: Webhook) => void;
}) {
  const formId = useId();
  const [name, setName] = useState(editing?.name ?? "");
  const [url, setUrl] = useState(editing?.url ?? "");
  const [enabled, setEnabled] = useState(editing?.enabled ?? true);
  const [events, setEvents] = useState<WebhookEvent[]>(editing?.events ?? ["put", "patch", "delete"]);
  const [models, setModels] = useState<string[]>(editing?.models ?? []);
  const [workspaces, setWorkspaces] = useState<string[]>(editing?.workspaces ?? []);
  const [clientsOnly, setClientsOnly] = useState(editing?.source === "client");
  const [batch, setBatch] = useState(editing?.batch ?? false);
  const [headerRows, setHeaderRows] = useState<HeaderRow[]>(() =>
    editing
      ? Object.entries(editing.headers).map(([key, value], index) => ({ id: index + 1, key, value }))
      : [],
  );
  const [nextRowId, setNextRowId] = useState(() => (editing ? Object.keys(editing.headers).length + 1 : 1));
  const [errors, setErrors] = useState<FormErrors>({});
  const [showSecret, setShowSecret] = useState(false);
  const action = useAction();

  const availableModels = Object.keys(props.schema.models);

  function toggleEvent(ev: WebhookEvent, checked: boolean) {
    setEvents((prev) => {
      const next = checked ? (prev.includes(ev) ? prev : [...prev, ev]) : prev.filter((item) => item !== ev);
      return next;
    });
    setErrors((prev) => (prev.events ? { ...prev, events: undefined } : prev));
  }

  function toggleModel(modelName: string, checked: boolean) {
    setModels((prev) =>
      checked ? (prev.includes(modelName) ? prev : [...prev, modelName]) : prev.filter((item) => item !== modelName),
    );
  }

  function toggleWorkspace(wsId: string, checked: boolean) {
    setWorkspaces((prev) =>
      checked ? (prev.includes(wsId) ? prev : [...prev, wsId]) : prev.filter((item) => item !== wsId),
    );
  }

  function addHeaderRow() {
    if (headerRows.length >= 16) return;
    setHeaderRows((prev) => [...prev, { id: nextRowId, key: "", value: "" }]);
    setNextRowId((n) => n + 1);
    setErrors((prev) => (prev.headers ? { ...prev, headers: undefined } : prev));
  }

  function updateHeaderRow(rowId: number, patch: Partial<Pick<HeaderRow, "key" | "value">>) {
    setHeaderRows((prev) => prev.map((row) => (row.id === rowId ? { ...row, ...patch } : row)));
    setErrors((prev) => (prev.headers ? { ...prev, headers: undefined } : prev));
  }

  function removeHeaderRow(rowId: number) {
    setHeaderRows((prev) => prev.filter((row) => row.id !== rowId));
    setErrors((prev) => (prev.headers ? { ...prev, headers: undefined } : prev));
  }

  function validate(): { valid: boolean; headers: Record<string, string> } {
    const nextErrors: FormErrors = {};
    const trimmedName = name.trim();
    if (!trimmedName) {
      nextErrors.name = "Webhook name is required";
    } else if (trimmedName.length > 80) {
      nextErrors.name = "Webhook name must be at most 80 characters";
    }

    const urlError = validateClientUrl(url);
    if (urlError) nextErrors.url = urlError;

    if (events.length === 0) {
      nextErrors.events = "Select at least one event";
    }

    const headerMap: Record<string, string> = {};
    const headerNameRe = /^[!#$%&'*+\-.^_`|~0-9A-Za-z]+$/;
    for (const row of headerRows) {
      const k = row.key.trim();
      const v = row.value;
      if (!k && !v) continue;
      if (!k) {
        nextErrors.headers = "Every custom header must have a header name";
        break;
      }
      if (!headerNameRe.test(k) || /[\r\n\0]/.test(row.key)) {
        nextErrors.headers = `Invalid header name "${k}"`;
        break;
      }
      if (/[\r\n\0]/.test(v)) {
        nextErrors.headers = `Header "${k}" value cannot contain line breaks`;
        break;
      }
      headerMap[k] = v;
    }

    setErrors(nextErrors);
    return {
      valid: Object.values(nextErrors).every((value) => value === undefined),
      headers: headerMap,
    };
  }

  function handleSubmit(event: FormEvent<HTMLFormElement>) {
    event.preventDefault();
    const result = validate();
    if (!result.valid) return;

    const payload = {
      name: name.trim(),
      url: url.trim(),
      enabled,
      events,
      models,
      workspaces,
      headers: result.headers,
      // One that is only for servers' changes was made over the API, and stays so.
      source: clientsOnly ? "client" as const : editing?.source === "server" ? "server" as const : "any" as const,
      batch,
    };

    void action.run(async () => {
      const response = editing
        ? await api.updateWebhook(props.project.id, editing.id, payload)
        : await api.createWebhook(props.project.id, payload);
      onSaved(response.webhook);
    }, editing ? "Webhook updated" : "Webhook created");
  }

  return (
    <Drawer
      open
      onOpenChange={(open) => {
        if (!open && !action.busy) onClose();
      }}
    >
      <DrawerContent width={560}>
        <DrawerHeader>{editing ? `Edit webhook · ${editing.name}` : "Create database webhook"}</DrawerHeader>
        <form id={formId} noValidate onSubmit={handleSubmit} {...stylex.props(styles.drawerForm)}>
          <DrawerBody xstyle={ui.stack}>
            <Field invalid={!!errors.name}>
              <FieldLabel>Name</FieldLabel>
              <TextInput
                value={name}
                maxLength={80}
                placeholder="Order notifications"
                onChange={(e) => {
                  setName(e.currentTarget.value);
                  if (errors.name) setErrors((prev) => ({ ...prev, name: undefined }));
                }}
              />
              <FieldError match={!!errors.name}>{errors.name}</FieldError>
            </Field>

            <Field invalid={!!errors.url}>
              <FieldLabel>Endpoint URL</FieldLabel>
              <TextInput
                type="url"
                value={url}
                placeholder="https://api.example.com/webhooks/syncbase"
                onChange={(e) => {
                  setUrl(e.currentTarget.value);
                  if (errors.url) setErrors((prev) => ({ ...prev, url: undefined }));
                }}
              />
              {!errors.url && (
                <FieldDescription>
                  Must be an http:// or https:// endpoint that accepts JSON POST payloads.
                </FieldDescription>
              )}
              <FieldError match={!!errors.url}>{errors.url}</FieldError>
            </Field>

            <Switch
              label="Enabled"
              description="Send HTTP deliveries as soon as matching mutations commit."
              checked={enabled}
              onCheckedChange={setEnabled}
            />

            <Switch
              label="Only changes by users"
              description="Leave out changes your own servers make with a project key."
              checked={clientsOnly}
              onCheckedChange={setClientsOnly}
            />

            <Switch
              label="Send changes in batches"
              description="One request carries up to 100 changes instead of one."
              checked={batch}
              onCheckedChange={setBatch}
            />

            <Field invalid={!!errors.events}>
              <FieldLabel>Events</FieldLabel>
              <div {...stylex.props(styles.checkboxGrid)}>
                {EVENT_OPTIONS.map((opt) => (
                  <Checkbox
                    key={opt.value}
                    label={opt.label}
                    checked={events.includes(opt.value)}
                    onCheckedChange={(checked) => toggleEvent(opt.value, checked)}
                  />
                ))}
              </div>
              <FieldError match={!!errors.events}>{errors.events}</FieldError>
            </Field>

            <Field>
              <FieldLabel>Models</FieldLabel>
              <FieldDescription>Leave all unchecked to trigger on every model.</FieldDescription>
              {availableModels.length === 0 ? (
                <span {...stylex.props(ui.muted)}>No models defined yet — webhook will trigger on all models.</span>
              ) : (
                <div {...stylex.props(styles.checkboxGrid)}>
                  {availableModels.map((modelName) => (
                    <Checkbox
                      key={modelName}
                      label={<code {...stylex.props(styles.inlineCode)}>{modelName}</code>}
                      checked={models.includes(modelName)}
                      onCheckedChange={(checked) => toggleModel(modelName, checked)}
                    />
                  ))}
                </div>
              )}
            </Field>

            <Field>
              <FieldLabel>Workspaces</FieldLabel>
              <FieldDescription>Leave all unchecked to trigger on every workspace.</FieldDescription>
              {props.workspaces.length === 0 ? (
                <span {...stylex.props(ui.muted)}>No workspaces available — webhook will match all workspaces.</span>
              ) : (
                <div {...stylex.props(styles.checkboxGrid)}>
                  {props.workspaces.map((ws) => (
                    <Checkbox
                      key={ws.id}
                      label={
                        <span>
                          {ws.name} <code {...stylex.props(styles.inlineCode)}>({ws.id})</code>
                        </span>
                      }
                      checked={workspaces.includes(ws.id)}
                      onCheckedChange={(checked) => toggleWorkspace(ws.id, checked)}
                    />
                  ))}
                </div>
              )}
            </Field>

            <Field invalid={!!errors.headers}>
              <div {...stylex.props(ui.row, ui.between)}>
                <FieldLabel>Custom HTTP headers</FieldLabel>
                <Button
                  type="button"
                  size="sm"
                  variant="ghost"
                  icon={<Plus size={13} />}
                  disabled={headerRows.length >= 16}
                  onClick={addHeaderRow}
                >
                  Add header
                </Button>
              </div>
              <FieldDescription>
                Optional headers sent with every delivery (up to 16). Signature headers cannot be overridden.
              </FieldDescription>
              {headerRows.length > 0 && (
                <div {...stylex.props(styles.headerList)}>
                  {headerRows.map((row) => (
                    <div key={row.id} {...stylex.props(styles.headerRow)}>
                      <TextInput
                        aria-label="Header name"
                        placeholder="X-Custom-Header"
                        value={row.key}
                        onChange={(e) => updateHeaderRow(row.id, { key: e.currentTarget.value })}
                      />
                      <TextInput
                        aria-label="Header value"
                        placeholder="Header value"
                        value={row.value}
                        onChange={(e) => updateHeaderRow(row.id, { value: e.currentTarget.value })}
                      />
                      <Button
                        type="button"
                        size="sm"
                        variant="ghost"
                        iconOnly
                        aria-label="Remove header"
                        onClick={() => removeHeaderRow(row.id)}
                      >
                        <Trash2 size={14} />
                      </Button>
                    </div>
                  ))}
                </div>
              )}
              <FieldError match={!!errors.headers}>{errors.headers}</FieldError>
            </Field>

            {editing && (
              <Card>
                <CardHeader>
                  <div {...stylex.props(ui.row)}>
                    <ShieldCheck size={14} />
                    Signing secret
                  </div>
                  <div {...stylex.props(ui.row)}>
                    <Button
                      type="button"
                      size="sm"
                      variant="ghost"
                      icon={showSecret ? <EyeOff size={13} /> : <Eye size={13} />}
                      onClick={() => setShowSecret((v) => !v)}
                    >
                      {showSecret ? "Hide" : "Reveal"}
                    </Button>
                    <CopyButton value={editing.secret} label="Copy" />
                  </div>
                </CardHeader>
                <CardBody xstyle={ui.stack}>
                  <code {...stylex.props(styles.secretBox)}>
                    {showSecret ? editing.secret : `whsec_${"•".repeat(32)}`}
                  </code>
                  <p {...stylex.props(styles.subtitle)}>
                    Verify <code {...stylex.props(styles.inlineCode)}>X-Syncbase-Signature: t=&lt;ms&gt;,v1=&lt;hex&gt;</code>{" "}
                    using HMAC-SHA256 over <code {...stylex.props(styles.inlineCode)}>&lt;t&gt;.&lt;rawBody&gt;</code>:
                  </p>
                  <CodeBlock language="ts" code={SIGNATURE_SNIPPET} maxHeight={200} />
                </CardBody>
              </Card>
            )}

            {action.error && <Alert tone="danger" title={action.error} />}
          </DrawerBody>

          <DrawerFooter>
            <Button type="button" disabled={action.busy} onClick={onClose}>
              Cancel
            </Button>
            <Button type="submit" variant="primary" disabled={action.busy}>
              {editing ? "Save changes" : "Create webhook"}
            </Button>
          </DrawerFooter>
        </form>
      </DrawerContent>
    </Drawer>
  );
}

function DeliveryHistoryDrawer({
  projectId,
  webhook,
  refreshSignal,
  onClose,
}: {
  projectId: string;
  webhook: Webhook;
  refreshSignal: number;
  onClose: () => void;
}) {
  const toast = useToast();
  const live = useControlSync();
  const recent = live.deliveries?.filter(d => d.webhookId === webhook.id) ?? [];
  const {
    data: deliveries,
    loading,
    error,
    reload,
  } = useResource(async () => (await api.webhookDeliveries(projectId, webhook.id)).deliveries, [
    projectId,
    webhook.id,
    refreshSignal,
    live.refreshVersion,
    recent.map(d => d.id).join(","),
  ]);

  const [expandedId, setExpandedId] = useState<string | null>(null);
  const testAction = useAction();

  function sendTestEvent() {
    void testAction.run(async () => {
      const { delivery } = await api.testWebhook(projectId, webhook.id);
      await reload();
      setExpandedId(delivery.id);
      toast({
        tone: delivery.ok ? "success" : "danger",
        title: delivery.ok
          ? `Test delivered (${formatStatusLabel(delivery)} · ${delivery.durationMs}ms)`
          : `Test delivery failed (${formatStatusLabel(delivery)})`,
      });
    });
  }

  const list = [
    ...recent.filter(d => !deliveries?.some(item => item.id === d.id)).map(d => ({ ...d, timestamp: d.createdAt })),
    ...(deliveries ?? []),
  ];

  return (
    <Drawer
      open
      onOpenChange={(open) => {
        if (!open) onClose();
      }}
    >
      <DrawerContent width={680}>
        <DrawerHeader>Deliveries · {webhook.name}</DrawerHeader>
        <DrawerBody xstyle={ui.stack}>
          <div {...stylex.props(ui.row, ui.wrap, ui.between)}>
            <span title={webhook.url} {...stylex.props(styles.urlFull)}>
              {webhook.url}
            </span>
            <div {...stylex.props(ui.row)}>
              <Button size="sm" icon={<RefreshCw size={13} />} disabled={loading} onClick={() => void reload()}>
                Refresh
              </Button>
              <Button
                size="sm"
                variant="primary"
                icon={<Send size={13} />}
                disabled={testAction.busy}
                onClick={sendTestEvent}
              >
                {testAction.busy ? "Sending…" : "Send test event"}
              </Button>
            </div>
          </div>

          {testAction.error && <Alert tone="danger" title={testAction.error} />}

          {error ? (
            <Status error={error} reload={reload} />
          ) : loading && !deliveries ? (
            <Status />
          ) : list.length === 0 ? (
            <Card>
              <EmptyState
                icon={<History size={18} />}
                title="No deliveries yet"
                description="Send a test event or commit a matching mutation to inspect delivery payloads and responses."
                action={
                  <Button
                    size="sm"
                    variant="primary"
                    icon={<Send size={13} />}
                    disabled={testAction.busy}
                    onClick={sendTestEvent}
                  >
                    Send test event
                  </Button>
                }
              />
            </Card>
          ) : (
            <div {...stylex.props(styles.deliveryList)}>
              {list.map((delivery) => {
                const expanded = expandedId === delivery.id;
                return (
                  <div key={delivery.id} {...stylex.props(styles.deliveryItem)}>
                    <button
                      type="button"
                      aria-expanded={expanded}
                      onClick={() => setExpandedId(expanded ? null : delivery.id)}
                      {...stylex.props(styles.deliverySummary)}
                    >
                      <span {...stylex.props(styles.chevron)}>
                        {expanded ? <ChevronDown size={14} /> : <ChevronRight size={14} />}
                      </span>
                      <Badge mono tone={delivery.ok ? "success" : "danger"}>
                        {formatStatusLabel(delivery)}
                      </Badge>
                      <Badge mono tone={eventTone(delivery.event)}>
                        {delivery.event}
                      </Badge>
                      {delivery.model && <Badge mono>{delivery.model}</Badge>}
                      {"changes" in delivery && <Badge mono>{delivery.changes} changes</Badge>}
                      <Badge mono tone="accent">
                        {delivery.workspaceId}
                      </Badge>
                      <span {...stylex.props(styles.deliveryMeta)}>
                        {delivery.durationMs}ms{"attempt" in delivery && ` · attempt ${delivery.attempt}`}
                      </span>
                      <span {...stylex.props(styles.deliveryTime)}>{timestamp(delivery.timestamp)}</span>
                    </button>
                    {expanded && "requestPreview" in delivery && (
                      <div {...stylex.props(styles.deliveryDetails)}>
                        <div {...stylex.props(ui.stack, ui.tight)}>
                          <span {...stylex.props(styles.previewLabel)}>Request payload</span>
                          <CodeBlock
                            language="json"
                            code={prettyPreview(delivery.requestPreview)}
                            maxHeight={220}
                          />
                        </div>
                        <div {...stylex.props(ui.stack, ui.tight)}>
                          <span {...stylex.props(styles.previewLabel)}>Response body</span>
                          <CodeBlock
                            language={delivery.status === 0 ? "error" : "text"}
                            code={prettyPreview(delivery.responsePreview)}
                            maxHeight={220}
                          />
                        </div>
                      </div>
                    )}
                  </div>
                );
              })}
            </div>
          )}
        </DrawerBody>
      </DrawerContent>
    </Drawer>
  );
}

function DeleteWebhookModal({
  projectId,
  webhook,
  onClose,
  onDeleted,
}: {
  projectId: string;
  webhook: Webhook;
  onClose: () => void;
  onDeleted: (id: string) => void;
}) {
  const action = useAction();

  return (
    <Modal title={`Delete "${webhook.name}"?`} close={onClose}>
      <p {...stylex.props(styles.subtitle)}>
        This webhook and its recorded delivery history will be permanently removed. Deliveries to{" "}
        <code {...stylex.props(styles.inlineCode)}>{webhook.url}</code> will stop immediately.
      </p>
      {action.error && <Alert tone="danger" title={action.error} />}
      <div {...stylex.props(ui.row, ui.end)}>
        <Button disabled={action.busy} onClick={onClose}>
          Cancel
        </Button>
        <Button
          variant="danger"
          disabled={action.busy}
          onClick={() =>
            void action.run(async () => {
              await api.deleteWebhook(projectId, webhook.id);
              onDeleted(webhook.id);
            }, "Webhook deleted")
          }
        >
          Delete webhook
        </Button>
      </div>
    </Modal>
  );
}

const styles = stylex.create({
  subtitle: {
    margin: 0,
    color: color.textMuted,
    fontSize: text.sm,
    lineHeight: 1.5,
  },
  inlineCode: {
    fontFamily: font.mono,
    fontSize: text.xs,
    color: color.textSecondary,
    backgroundColor: color.sunken,
    paddingInline: 5,
    paddingBlock: 1,
    borderRadius: radius.xs,
  },
  nameCell: {
    display: "flex",
    flexDirection: "column",
    gap: 2,
    paddingBlock: 4,
  },
  nameText: {
    color: color.text,
    fontWeight: 550,
  },
  metaText: {
    color: color.textMuted,
    fontSize: text.xs,
  },
  urlCell: {
    display: "inline-block",
    maxWidth: 280,
    overflow: "hidden",
    textOverflow: "ellipsis",
    verticalAlign: "bottom",
    fontFamily: font.mono,
    fontSize: text.xs,
    color: color.textSecondary,
  },
  urlFull: {
    fontFamily: font.mono,
    fontSize: text.xs,
    color: color.textSecondary,
    overflowWrap: "anywhere",
    flex: "1 1 220px",
    minWidth: 0,
  },
  triggersCell: {
    display: "flex",
    flexDirection: "column",
    gap: 4,
    paddingBlock: 4,
  },
  badgeGroup: {
    display: "flex",
    alignItems: "center",
    flexWrap: "wrap",
    gap: 4,
  },
  drawerForm: {
    display: "flex",
    flexDirection: "column",
    flexGrow: 1,
    minHeight: 0,
  },
  checkboxGrid: {
    display: "flex",
    flexWrap: "wrap",
    rowGap: 8,
    columnGap: 16,
    padding: "10px 12px",
    borderRadius: radius.md,
    borderWidth: 1,
    borderStyle: "solid",
    borderColor: color.border,
    backgroundColor: color.sunken,
  },
  headerList: {
    display: "flex",
    flexDirection: "column",
    gap: 8,
  },
  headerRow: {
    display: "grid",
    gridTemplateColumns: "1fr 1fr auto",
    gap: 8,
    alignItems: "center",
  },
  secretBox: {
    display: "block",
    padding: "8px 10px",
    borderRadius: radius.md,
    borderWidth: 1,
    borderStyle: "solid",
    borderColor: color.border,
    backgroundColor: color.sunken,
    fontFamily: font.mono,
    fontSize: text.xs,
    color: color.text,
    overflowWrap: "anywhere",
  },
  deliveryList: {
    display: "flex",
    flexDirection: "column",
    borderWidth: 1,
    borderStyle: "solid",
    borderColor: color.border,
    borderRadius: radius.lg,
    overflow: "hidden",
    backgroundColor: color.panel,
  },
  deliveryItem: {
    borderBottomWidth: 1,
    borderBottomStyle: "solid",
    borderBottomColor: color.border,
  },
  deliverySummary: {
    display: "flex",
    alignItems: "center",
    flexWrap: "wrap",
    gap: 8,
    width: "100%",
    padding: "10px 12px",
    borderWidth: 0,
    backgroundColor: { default: "transparent", ":hover": color.hover },
    color: color.text,
    fontFamily: font.sans,
    fontSize: text.sm,
    textAlign: "left",
    cursor: "pointer",
  },
  chevron: {
    display: "inline-flex",
    alignItems: "center",
    color: color.textMuted,
  },
  deliveryMeta: {
    fontFamily: font.mono,
    fontSize: text.xs,
    color: color.textMuted,
  },
  deliveryTime: {
    marginLeft: "auto",
    fontSize: text.xs,
    color: color.textMuted,
  },
  deliveryDetails: {
    display: "flex",
    flexDirection: "column",
    gap: 12,
    padding: "12px 14px 14px",
    backgroundColor: color.sunken,
    borderTopWidth: 1,
    borderTopStyle: "solid",
    borderTopColor: color.border,
  },
  previewLabel: {
    fontSize: text.xs,
    fontWeight: 550,
    color: color.textSecondary,
  },
});
