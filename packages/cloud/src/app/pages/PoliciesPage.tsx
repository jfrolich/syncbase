import * as stylex from "@stylexjs/stylex";
import {
  Alert,
  Badge,
  Button,
  Card,
  CardBody,
  CardHeader,
  Drawer,
  DrawerBody,
  DrawerContent,
  DrawerFooter,
  DrawerHeader,
  SegmentedControl,
  Select,
  Switch,
} from "@syncbase/ui";
import { color } from "@syncbase/ui/tokens.stylex";
import { Play, Plus, X } from "lucide-react";
import { useRef, useState } from "react";
import {
  policySchema,
  simulationSchema,
  type Policies,
  type PolicyOperation,
  type Predicate,
  type Verdict,
} from "../../shared/policies.ts";
import { api } from "../api.ts";
import type { ConsolePageProps } from "../context.ts";
import { useControlResource, useControlSync } from "../lib/control-sync.tsx";
import {
  Choice,
  csvList,
  Input,
  json,
  JsonInput,
  message,
  modelName,
  NoModels,
  options,
  Page,
  s,
  useAction,
  workspaceOptions,
} from "./part4/common.tsx";

const operations = ["put", "patch", "delete", "crdt", "command"] as const;
const predicates = [
  "allowAll",
  "denyAll",
  "requireAuth",
  "requireRole",
  "requireSyncGroup",
  "ownerFieldEqualsUser",
  "fieldEquals",
  "fieldImmutable",
  "all",
  "any",
] as const;
const fallback: Predicate = { type: "requireAuth" };

export function PoliciesPage(props: ConsolePageProps) {
  return <PolicyPanel key={props.project.id} {...props} />;
}

function PolicyPanel(props: ConsolePageProps) {
  const loaded = useControlResource(useControlSync().policies, () => api.policies(props.project.id));
  const [simulation, setSimulation] = useState(false);
  const [op, setOp] = useState<PolicyOperation>("put");
  return (
    <Page
      title="Access Policies"
      actions={
        <Button icon={<Play size={13} />} disabled={!modelName(props)} onClick={() => setSimulation(true)}>
          Test as user
        </Button>
      }
    >
      {loaded.status}
      {!modelName(props) ? (
        <NoModels props={props} />
      ) : (
        loaded.data && <PolicyEditor props={props} initial={loaded.data} op={op} setOp={setOp} />
      )}
      {simulation && <Simulator props={props} operation={op} close={() => setSimulation(false)} />}
    </Page>
  );
}

function describe(rule: Predicate): string {
  switch (rule.type) {
    case "requireRole":
      return `Role: ${rule.role}`;
    case "requireSyncGroup":
      return `Group: ${rule.group}`;
    case "ownerFieldEqualsUser":
      return `${rule.field} = user ID`;
    case "fieldImmutable":
      return `${rule.field} immutable`;
    case "fieldEquals":
      return `${rule.field} = ${JSON.stringify(rule.value)}`;
    case "all":
    case "any":
      return `${rule.type} (${rule.rules.map(describe).join(", ")})`;
    case "allowAll":
      return "Allow all";
    case "denyAll":
      return "Deny all";
    case "requireAuth":
      return "Signed in";
  }
}

function PolicyEditor({
  props,
  initial,
  op,
  setOp,
}: {
  props: ConsolePageProps;
  initial: Policies;
  op: PolicyOperation;
  setOp: (op: PolicyOperation) => void;
}) {
  const [edited, setDraft] = useState<Policies>();
  const [jsonMode, setJsonMode] = useState(false);
  const [text, setRaw] = useState<string>();
  const draft = edited ?? initial;
  const raw = jsonMode ? text ?? json(draft) : undefined;
  const saved = json(initial);
  const editor = useRef<HTMLDivElement>(null);
  const save = useAction();
  const name = modelName(props);
  let valid: Policies | undefined;
  let error;
  try {
    valid = policySchema.parse(raw === undefined ? draft : JSON.parse(raw));
  } catch (e) {
    error = message(e);
  }
  const policies = valid ?? draft;
  const current = policies[name] ?? { enforceSyncGroups: true, rules: {} };
  const fields = props.schema.models[name]!.fields.map((f) => f.name);
  function saveAll() {
    if (!valid) return;
    const payload = valid;
    return save.run(async () => {
      await api.updatePolicies(props.project.id, payload);
      await props.onRefreshProject();
      setDraft(value => value === edited ? undefined : value);
      setRaw(value => value === text ? undefined : value);
    }, "Policies saved");
  }
  return (
    <>
      <p {...stylex.props(s.muted)}>
        Reads require workspace access and a matching group on restricted rows. Writes also check the rule below. Unset
        rules require sign-in.
      </p>
      <div {...stylex.props(styles.columns)}>
        <div {...stylex.props(s.stack)}>
          {Object.keys(props.schema.models).map((model) => {
            const policy = policies[model] ?? { enforceSyncGroups: true, rules: {} };
            return (
              <Card key={model}>
                <CardHeader xstyle={s.wrap}>
                  <strong>{model}</strong>
                  <Switch
                    label="Enforce sync groups"
                    size="sm"
                    disabled={raw !== undefined}
                    checked={policy.enforceSyncGroups}
                    onCheckedChange={(enforceSyncGroups) =>
                      setDraft({ ...draft, [model]: { ...policy, enforceSyncGroups } })
                    }
                  />
                </CardHeader>
                {operations.map((operation) => {
                  const rule = policy.rules[operation] ?? fallback;
                  const active = name === model && op === operation;
                  return (
                    <Button
                      key={operation}
                      variant="ghost"
                      aria-pressed={active}
                      xstyle={[styles.rule, active && s.active]}
                      onClick={() => {
                        props.onSelectModel(model);
                        setOp(operation);
                        editor.current?.scrollIntoView({ block: "nearest" });
                      }}
                    >
                      <span {...stylex.props(s.mono)}>{operation}</span>
                      <Badge
                        xstyle={styles.summary}
                        tone={rule.type === "denyAll" ? "danger" : rule.type === "allowAll" ? "warning" : "neutral"}
                      >
                        {describe(rule)}
                      </Badge>
                    </Button>
                  );
                })}
              </Card>
            );
          })}
        </div>
        <Card ref={editor} xstyle={styles.editor}>
          <CardHeader xstyle={s.wrap}>
            {raw === undefined ? `${name} · ${op}` : "All policies"}
            <SegmentedControl
              label="Editor"
              value={raw === undefined ? "Visual" : "JSON"}
              options={options(["Visual", "JSON"])}
              onValueChange={(mode) => {
                if (mode === "JSON") setJsonMode(true);
                else if (valid) {
                  setDraft(json(valid) === saved ? undefined : valid);
                  setRaw(undefined);
                  setJsonMode(false);
                }
              }}
            />
          </CardHeader>
          <CardBody xstyle={s.stack}>
            {raw === undefined ? (
              <Builder
                rule={current.rules[op] ?? fallback}
                fields={fields}
                change={(rule) =>
                  setDraft({ ...draft, [name]: { ...current, rules: { ...current.rules, [op]: rule } } })
                }
              />
            ) : (
              <JsonInput label="Project policies" value={raw} change={setRaw} rows={16} />
            )}
            {error && (
              <Alert
                tone="danger"
                title="Invalid policy"
                description={
                  raw === undefined
                    ? "Complete each rule, including its role, group, field or value."
                    : `${error} Fix the JSON or discard changes to return to the visual editor.`
                }
              />
            )}
            {save.alert}
            <div {...stylex.props(s.row, s.spread)}>
              <Button
                variant="ghost"
                onClick={() => {
                  setRaw(undefined);
                  setJsonMode(false);
                  setDraft(undefined);
                  save.clear();
                }}
              >
                Discard changes
              </Button>
              <Button variant="primary" disabled={save.busy || !valid || json(valid) === saved} onClick={saveAll}>
                Save Policies
              </Button>
            </div>
            <span {...stylex.props(s.muted)}>
              Enforcement prevents clearing groups on restricted rows. Group membership checks always apply.
            </span>
          </CardBody>
        </Card>
      </div>
    </>
  );
}

function makeRule(type: Predicate["type"], field: string): Predicate {
  switch (type) {
    case "requireRole":
      return { type, role: "" };
    case "requireSyncGroup":
      return { type, group: "" };
    case "ownerFieldEqualsUser":
    case "fieldImmutable":
      return { type, field };
    case "fieldEquals":
      return { type, field, value: "" };
    case "all":
    case "any":
      return { type, rules: [fallback] };
    default:
      return { type };
  }
}

function Builder({
  rule,
  fields,
  change,
  remove,
}: {
  rule: Predicate;
  fields: string[];
  change: (r: Predicate) => void;
  remove?: () => void;
}) {
  return (
    <div {...stylex.props(s.stack)}>
      <div {...stylex.props(s.row)}>
        <div {...stylex.props(s.grow)}>
          <Select
            label="Predicate"
            appearance="field"
            options={options(predicates)}
            value={rule.type}
            onValueChange={(type) => change(makeRule(type, fields[0] ?? ""))}
          />
        </div>
        {remove && (
          <Button iconOnly variant="ghost" aria-label="Remove rule" onClick={remove}>
            <X size={14} />
          </Button>
        )}
      </div>
      {rule.type === "requireRole" && (
        <Input label="Role" value={rule.role} change={(role) => change({ ...rule, role })} />
      )}
      {rule.type === "requireSyncGroup" && (
        <Input label="Sync group" value={rule.group} change={(group) => change({ ...rule, group })} />
      )}
      {"field" in rule && (
        <Choice
          label="Model field"
          value={rule.field}
          items={options(fields)}
          change={(field) => change({ ...rule, field })}
        />
      )}
      {rule.type === "fieldEquals" && (
        <>
          <Choice
            label="Value type"
            items={options(["string", "number", "boolean", "null"])}
            value={rule.value === null ? "null" : typeof rule.value}
            change={(v) =>
              change({ ...rule, value: v === "null" ? null : v === "number" ? 0 : v === "boolean" ? true : "" })
            }
          />
          {typeof rule.value === "boolean" ? (
            <Choice
              label="Value"
              items={options(["true", "false"])}
              value={String(rule.value)}
              change={(v) => change({ ...rule, value: v === "true" })}
            />
          ) : (
            rule.value !== null && (
              <Input
                label="Value"
                type={typeof rule.value === "number" ? "number" : "text"}
                value={Number.isNaN(rule.value) ? "" : String(rule.value)}
                change={(v) => change({ ...rule, value: typeof rule.value === "number" ? (v ? +v : NaN) : v })}
              />
            )
          )}
        </>
      )}
      {"rules" in rule && (
        <div {...stylex.props(s.stack, styles.nested)}>
          {rule.rules.map((r, i) => (
            <Builder
              key={i}
              fields={fields}
              rule={r}
              change={(next) => change({ ...rule, rules: rule.rules.map((child, j) => (i === j ? next : child)) })}
              remove={
                rule.rules.length > 1
                  ? () => change({ ...rule, rules: rule.rules.filter((_, j) => i !== j) })
                  : undefined
              }
            />
          ))}
          <Button
            size="sm"
            icon={<Plus size={13} />}
            disabled={rule.rules.length >= 64}
            onClick={() => change({ ...rule, rules: [...rule.rules, fallback] })}
          >
            Add rule
          </Button>
        </div>
      )}
    </div>
  );
}

function Simulator({
  props,
  operation,
  close,
}: {
  props: ConsolePageProps;
  operation: PolicyOperation;
  close: () => void;
}) {
  const users = useControlResource(useControlSync().users, async () => (await api.users(props.project.id)).users);
  const [input, setInput] = useState({
    workspaceId: props.workspaceId,
    userId: "",
    roles: "",
    groups: "",
    model: modelName(props),
    op: operation,
    existing: "",
    fields: "{}",
    proposed: "",
  });
  const [result, setResult] = useState<{ input: typeof input; verdict: Verdict }>();
  const verdict = result?.input === input ? result.verdict : null;
  const test = useAction();
  function change(patch: Partial<typeof input>) {
    test.clear();
    setInput({ ...input, ...patch });
  }
  const directory = users.data ?? [];
  const user = directory.find((u) => u.id === input.userId);
  function fill(workspaceId: string, userId: string) {
    const m = directory.find((u) => u.id === userId)?.memberships.find((m) => m.workspaceId === workspaceId);
    change({ workspaceId, userId, roles: m?.roles.join(", ") ?? "", groups: m?.syncGroups.join(", ") ?? "" });
  }
  function simulate() {
    setResult(undefined);
    return test.run(async () => {
      const body = simulationSchema.parse({
        workspaceId: input.workspaceId,
        userId: input.userId.trim() || null,
        roles: csvList(input.roles),
        syncGroups: csvList(input.groups),
        model: input.model,
        op: input.op,
        existingRow: input.existing.trim() ? JSON.parse(input.existing) : undefined,
        proposedFields: input.fields.trim() ? JSON.parse(input.fields) : undefined,
        proposedSyncGroups: input.proposed.trim() ? JSON.parse(input.proposed) : undefined,
      });
      setResult({ input, verdict: await api.simulatePolicy(props.project.id, body) });
    });
  }
  return (
    <Drawer
      open
      onOpenChange={(open) => {
        if (!open) close();
      }}
    >
      <DrawerContent width={560}>
        <DrawerHeader>Test as user</DrawerHeader>
        <DrawerBody xstyle={s.stack}>
          <p {...stylex.props(s.muted)}>
            Test saved policies with hypothetical claims. This does not write data or check login status.
          </p>
          <div {...stylex.props(s.form)}>
            <Choice
              label="Workspace"
              items={workspaceOptions(props)}
              value={input.workspaceId}
              change={(id) => fill(id, input.userId)}
            />
            <Choice
              label="End user"
              items={[
                { value: "", label: "Custom identity" },
                ...directory.map((u) => ({ value: u.id, label: u.email })),
              ]}
              value={user?.id ?? ""}
              change={(id) => fill(input.workspaceId, id)}
            />
          </div>
          {users.status}
          {user && !user.memberships.some((m) => m.workspaceId === input.workspaceId) && (
            <Alert tone="warning" title="This user has no membership in this workspace." />
          )}
          <Input
            label="User ID"
            value={input.userId}
            change={(userId) => change({ userId })}
            placeholder="Leave blank for anonymous"
          />
          <div {...stylex.props(s.form)}>
            <Input
              label="Roles"
              value={input.roles}
              change={(roles) => change({ roles })}
              placeholder="editor, reviewer"
            />
            <Input
              label="Sync groups"
              value={input.groups}
              change={(groups) => change({ groups })}
              placeholder="team:one, team:two"
            />
            <Choice
              label="Model"
              items={options(Object.keys(props.schema.models))}
              value={input.model}
              change={(model) => change({ model })}
            />
            <Choice label="Operation" items={options(operations)} value={input.op} change={(op) => change({ op })} />
          </div>
          <JsonInput
            label="Existing row JSON (optional)"
            rows={3}
            placeholder={'{"fields": {}, "syncGroups": []}'}
            value={input.existing}
            change={(existing) => change({ existing })}
          />
          <div {...stylex.props(s.form)}>
            <JsonInput
              label="Proposed fields JSON"
              rows={3}
              value={input.fields}
              change={(fields) => change({ fields })}
            />
            <JsonInput
              label="Proposed sync groups JSON"
              rows={3}
              placeholder='["team:one"]'
              value={input.proposed}
              change={(proposed) => change({ proposed })}
            />
          </div>
          {test.alert}
          {verdict && (
            <div
              ref={(el) => {
                el?.scrollIntoView({ block: "nearest" });
              }}
              {...stylex.props(s.compact)}
            >
              <Alert
                tone={verdict.allowed ? "success" : "danger"}
                title={verdict.allowed ? "Allow" : "Deny"}
                description={!verdict.allowed && verdict.reason}
              />
              Evaluation Trace
              {verdict.trace.map((t) => (
                <div key={t.path} {...stylex.props(s.row, s.line)}>
                  <Badge tone={t.allowed ? "success" : "danger"}>{t.allowed ? "Pass" : "Fail"}</Badge>
                  <span {...stylex.props(s.mono)}>{t.path}</span>
                  {t.predicate}
                </div>
              ))}
            </div>
          )}
        </DrawerBody>
        <DrawerFooter>
          <Button variant="primary" disabled={test.busy || !input.workspaceId} onClick={simulate}>
            Simulate
          </Button>
        </DrawerFooter>
      </DrawerContent>
    </Drawer>
  );
}

const styles = stylex.create({
  columns: {
    display: "grid",
    gap: 16,
    alignItems: "start",
    gridTemplateColumns: { default: "minmax(0, 1fr) minmax(320px, 42%)", "@media (max-width: 960px)": "minmax(0,1fr)" },
  },
  editor: {
    position: { default: "sticky", "@media (max-width: 960px)": "static" },
    top: 0,
    maxHeight: "84vh",
    overflow: "auto",
  },
  rule: {
    width: "100%",
    height: "auto",
    minHeight: 36,
    padding: "7px 14px",
    justifyContent: "space-between",
    borderRadius: 0,
    flexWrap: "wrap",
  },
  summary: { whiteSpace: "normal", lineHeight: 1.5, height: "auto", minWidth: 0, overflowWrap: "anywhere" },
  nested: { paddingLeft: 12, borderLeftWidth: 2, borderLeftStyle: "solid", borderLeftColor: color.borderStrong },
});
