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
  DrawerFooter,
  DrawerHeader,
  EmptyState,
  Field,
  FieldDescription,
  FieldError,
  FieldLabel,
  Menu,
  MenuContent,
  MenuItem,
  MenuSeparator,
  MenuTrigger,
  Switch,
  TextInput,
} from "@syncbase/ui";
import { Ellipsis, Eye, EyeOff, Plus, Search } from "lucide-react";
import { useId, useState } from "react";
import type { ApiResults, AuthConfig, EndUser, JwksConfig, TokenResponse } from "../../shared/types.ts";
import { api } from "../api.ts";
import type { ConsolePageProps } from "../context.ts";
import { useControlResource, useControlSync } from "../lib/control-sync.tsx";
import {
  Choice,
  csvList,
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
  useLoad,
  workspaceOptions,
} from "./part4/common.tsx";

export function UsersAuthPage(props: ConsolePageProps) {
  const [tab, setTab] = useState("Users & Memberships");
  return (
    <Page title="End-User Auth">
      <PageTabs labels={["Users & Memberships", "Providers & JWT", "Built-in Auth"]} value={tab} change={setTab} />
      {tab === "Users & Memberships" ? (
        <Users key={props.project.id} {...props} />
      ) : (
        <Config key={props.project.id + tab} props={props} managed={tab === "Built-in Auth"} />
      )}
    </Page>
  );
}

type Action = { type: "edit"; user?: EndUser } | { type: "mint" | "delete"; user: EndUser };
function Users(props: ConsolePageProps) {
  const id = props.project.id;
  const users = useControlResource(useControlSync().users, async () => (await api.users(id)).users);
  const [query, setQuery] = useState("");
  const [action, setAction] = useState<Action>();
  const update = useAction();
  const close = () => {
    setAction(undefined);
    update.clear();
  };
  const done = () => {
    close();
    void users.reload();
  };
  const rows =
    users.data?.filter((u) =>
      [u.email, u.id, ...u.memberships.flatMap((m) => [m.workspaceId, ...m.roles, ...m.syncGroups])].some((v) =>
        v.toLowerCase().includes(query.trim().toLowerCase()),
      ),
    ) ?? [];
  return (
    <>
      <div {...stylex.props(s.row, s.spread)}>
        <TextInput
          icon={<Search size={14} />}
          aria-label="Search users"
          placeholder="Search email, ID, role or group"
          value={query}
          onChange={(e) => setQuery(e.currentTarget.value)}
        />
        <Button variant="primary" icon={<Plus size={14} />} onClick={() => setAction({ type: "edit" })}>
          Create User
        </Button>
      </div>
      {users.status}
      {action?.type !== "delete" && update.alert}
      {users.data && (
        <DataTable
          label="End users"
          rows={rows}
          getRowId={(u) => u.id}
          emptyState={
            <EmptyState
              title={query ? "No matching users" : "No users yet"}
              description="Create a user to assign workspace memberships."
            />
          }
          columns={[
            { id: "email", header: "Email", cell: (u) => u.email, compare: (a, b) => a.email.localeCompare(b.email) },
            {
              id: "status",
              header: "Status",
              cell: (u) => (
                <Badge dot tone={u.disabled ? "neutral" : "success"}>
                  {u.disabled ? "Disabled" : "Active"}
                </Badge>
              ),
            },
            {
              id: "memberships",
              header: "Workspaces · roles · sync groups",
              cell: (u) => (
                <div {...stylex.props(s.compact)}>
                  {!u.memberships.length && "None"}
                  {u.memberships.map((m) => (
                    <div key={m.workspaceId} {...stylex.props(s.row)}>
                      <Badge tone="accent" mono>
                        {m.workspaceId}
                      </Badge>
                      {m.roles.map((r) => (
                        <Badge key={r} tone="info">
                          {r}
                        </Badge>
                      ))}
                      <Tags values={m.syncGroups} />
                    </div>
                  ))}
                </div>
              ),
            },
            { id: "id", header: "User ID", cell: (u) => <span {...stylex.props(s.mono)}>{u.id}</span> },
            {
              id: "created",
              header: "Created",
              cell: (u) => date(u.createdAt),
              compare: (a, b) => a.createdAt - b.createdAt,
            },
            {
              id: "actions",
              header: "Actions",
              cell: (u) => (
                <Menu>
                  <MenuTrigger render={<Button variant="ghost" iconOnly aria-label={`Actions for ${u.email}`} />}>
                    <Ellipsis size={16} />
                  </MenuTrigger>
                  <MenuContent align="end">
                    <MenuItem onClick={() => setAction({ type: "edit", user: u })}>Edit / Memberships</MenuItem>
                    <MenuItem
                      disabled={u.disabled || !u.memberships.length}
                      onClick={() => setAction({ type: "mint", user: u })}
                    >
                      Mint Test JWT
                    </MenuItem>
                    <MenuItem
                      disabled={update.busy}
                      onClick={() =>
                        update.run(
                          async () => {
                            await api.updateUser(id, u.id, { disabled: !u.disabled });
                            void users.reload();
                          },
                          u.disabled ? "User enabled" : "User disabled",
                        )
                      }
                    >
                      {u.disabled ? "Enable" : "Disable"}
                    </MenuItem>
                    <MenuSeparator />
                    <MenuItem
                      danger
                      onClick={() => {
                        update.clear();
                        setAction({ type: "delete", user: u });
                      }}
                    >
                      Delete
                    </MenuItem>
                  </MenuContent>
                </Menu>
              ),
            },
          ]}
        />
      )}
      {action?.type === "edit" && <UserEditor props={props} user={action.user} done={done} close={close} />}
      {action?.type === "mint" && <Mint props={props} user={action.user} close={close} />}
      {action?.type === "delete" && (
        <Modal
          title="Delete user?"
          close={close}
          busy={update.busy}
          footer={
            <Button
              variant="danger"
              disabled={update.busy}
              onClick={() =>
                update.run(async () => {
                  await api.deleteUser(id, action.user.id);
                  done();
                }, "User deleted")
              }
            >
              Delete user
            </Button>
          }
        >
          This permanently removes {action.user.email}, their memberships and all active sessions.{update.alert}
        </Modal>
      )}
    </>
  );
}

function UserEditor({
  props,
  user,
  close,
  done,
}: {
  props: ConsolePageProps;
  user?: EndUser;
  close: () => void;
  done: () => void;
}) {
  const formId = useId();
  const [email, setEmail] = useState(user?.email ?? "");
  const [password, setPassword] = useState("");
  const [showPassword, setShowPassword] = useState(false);
  const [fieldErrors, setFieldErrors] = useState<{ email?: string; password?: string }>({});
  const [members, setMembers] = useState(() =>
    user
      ? user.memberships.map((m) => ({
          workspaceId: m.workspaceId,
          roles: m.roles.join(", "),
          syncGroups: m.syncGroups.join(", "),
        }))
      : props.workspaceId
        ? [{ workspaceId: props.workspaceId, roles: "", syncGroups: "" }]
        : [],
  );
  const available = workspaceOptions(props).filter((w) => !members.some((m) => m.workspaceId === w.value));
  const save = useAction();
  function submit() {
    const trimmedEmail = email.trim();
    const nextErrors: { email?: string; password?: string } = {};
    if (!trimmedEmail || !/^[^\s@]+@[^\s@]+\.[^\s@]+$/.test(trimmedEmail)) {
      nextErrors.email = "Enter a valid email address.";
    }
    if ((!user || password.length > 0) && password.length < 8) {
      nextErrors.password = "Password must be at least 8 characters.";
    }
    if (nextErrors.email || nextErrors.password) {
      setFieldErrors(nextErrors);
      return;
    }
    setFieldErrors({});
    const memberships = members.map((m) => ({
      workspaceId: m.workspaceId,
      roles: csvList(m.roles),
      syncGroups: csvList(m.syncGroups),
    }));
    return save.run(
      async () => {
        if (user)
          await api.updateUser(props.project.id, user.id, {
            email: trimmedEmail,
            password: password || undefined,
            memberships,
            revokeSessions: true,
          });
        else await api.createUser(props.project.id, { email: trimmedEmail, password, memberships });
        done();
      },
      user ? "User updated and sessions revoked" : "User created",
    );
  }
  return (
    <Drawer
      open
      onOpenChange={(open) => {
        if (!open && !save.busy) close();
      }}
    >
      <DrawerContent>
        <DrawerHeader>{user ? "Edit user & memberships" : "Create User"}</DrawerHeader>
        <DrawerBody xstyle={s.stack}>
          <form
            id={formId}
            noValidate
            onSubmit={(e) => {
              e.preventDefault();
              void submit();
            }}
            {...stylex.props(s.stack)}
          >
            <Input
              label="Email"
              type="email"
              placeholder="name@company.com"
              value={email}
              error={fieldErrors.email}
              change={(v) => {
                setEmail(v);
                if (fieldErrors.email) setFieldErrors((e) => ({ ...e, email: undefined }));
              }}
            />
            <Field invalid={!!fieldErrors.password}>
              <FieldLabel>{user ? "New password (optional)" : "Password"}</FieldLabel>
              <div {...stylex.props(styles.passwordWrap)}>
                <TextInput
                  type={showPassword ? "text" : "password"}
                  autoComplete="new-password"
                  placeholder="At least 8 characters"
                  value={password}
                  xstyle={styles.passwordInput}
                  onChange={(e) => {
                    const v = e.currentTarget.value;
                    setPassword(v);
                    if (fieldErrors.password) setFieldErrors((err) => ({ ...err, password: undefined }));
                  }}
                  onInput={(e) => {
                    const v = e.currentTarget.value;
                    setPassword(v);
                    if (fieldErrors.password) setFieldErrors((err) => ({ ...err, password: undefined }));
                  }}
                />
                <Button
                  type="button"
                  iconOnly
                  variant="ghost"
                  size="sm"
                  aria-label={showPassword ? "Hide password" : "Show password"}
                  onClick={() => setShowPassword(!showPassword)}
                  xstyle={styles.eye}
                >
                  {showPassword ? <EyeOff size={14} /> : <Eye size={14} />}
                </Button>
              </div>
              {!fieldErrors.password && (
                <FieldDescription>
                  {user
                    ? "Leave blank to keep the current password, or enter at least 8 characters."
                    : "Minimum 8 characters."}
                </FieldDescription>
              )}
              <FieldError match={!!fieldErrors.password}>{fieldErrors.password}</FieldError>
            </Field>
            <div {...stylex.props(s.row, s.spread)}>
              Memberships
              <Button
                type="button"
                size="sm"
                icon={<Plus size={13} />}
                disabled={!available.length}
                onClick={() => setMembers([...members, { workspaceId: available[0]!.value, roles: "", syncGroups: "" }])}
              >
                Add workspace
              </Button>
            </div>
            <p {...stylex.props(s.muted)}>Separate roles and sync groups with commas.</p>
            {members.map((m, i) => {
              const change = (patch: Partial<typeof m>) =>
                setMembers(members.map((row, j) => (i === j ? { ...row, ...patch } : row)));
              return (
                <Card key={m.workspaceId}>
                  <CardBody xstyle={s.stack}>
                    <Choice
                      label="Workspace"
                      value={m.workspaceId}
                      items={workspaceOptions(props).filter(
                        (w) => w.value === m.workspaceId || available.some((a) => a.value === w.value),
                      )}
                      change={(workspaceId) => change({ workspaceId })}
                    />
                    <Input
                      label="Roles"
                      value={m.roles}
                      change={(roles) => change({ roles })}
                      placeholder="editor, reviewer"
                    />
                    <Input
                      label="Sync groups"
                      value={m.syncGroups}
                      change={(syncGroups) => change({ syncGroups })}
                      placeholder="team:one, team:two"
                    />
                    <Button
                      type="button"
                      variant="ghost"
                      size="sm"
                      onClick={() => setMembers(members.filter((row) => row !== m))}
                    >
                      Remove membership
                    </Button>
                  </CardBody>
                </Card>
              );
            })}
            {user && <Alert tone="warning" title="Saving revokes all active sessions for this user." />}
            {save.alert}
          </form>
        </DrawerBody>
        <DrawerFooter>
          <Button type="button" disabled={save.busy} onClick={close}>
            Cancel
          </Button>
          <Button type="submit" form={formId} variant="primary" disabled={save.busy}>
            {save.busy ? "Saving…" : user ? "Save & revoke sessions" : "Create User"}
          </Button>
        </DrawerFooter>
      </DrawerContent>
    </Drawer>
  );
}

function Mint({ props, user, close }: { props: ConsolePageProps; user: EndUser; close: () => void }) {
  const ids = user.memberships.map((m) => m.workspaceId);
  const [workspaceId, setWorkspace] = useState(ids.includes(props.workspaceId) ? props.workspaceId : ids[0]!);
  const [result, setResult] = useState<TokenResponse>();
  const mint = useAction();
  const payload = result?.token.split(".")[1];
  const claims =
    payload &&
    JSON.parse(
      new TextDecoder().decode(
        Uint8Array.from(atob(payload.replaceAll("-", "+").replaceAll("_", "/")), (c) => c.charCodeAt(0)),
      ),
    );
  return (
    <Modal
      title={`Mint Test JWT · ${user.email}`}
      close={close}
      busy={mint.busy}
      footer={
        !result && (
          <Button
            variant="primary"
            disabled={mint.busy}
            onClick={() =>
              mint.run(async () => setResult(await api.mintUserToken(props.project.id, user.id, { workspaceId })))
            }
          >
            Mint Test JWT
          </Button>
        )
      }
    >
      {result ? (
        <>
          <Badge>Expires {date(result.expiresAt)}</Badge>
          <CodeBlock language="JWT" code={result.token} />
          <CodeBlock language="Decoded claims" code={json(claims)} />
        </>
      ) : (
        <Choice label="Workspace" items={options(ids)} value={workspaceId} change={setWorkspace} />
      )}
      {mint.alert}
    </Modal>
  );
}

function Config({ props, managed }: { props: ConsolePageProps; managed: boolean }) {
  // Signup and the unredacted issuer URL are only available over HTTP.
  const auth = useControlResource<AuthConfig>(undefined, () => api.authConfig(props.project.id), [props.project.configVersion]);
  const live = useControlSync().authConfig;
  const config = auth.data && live ? { ...auth.data, builtIn: live.builtinEnabled, tokenTtlSeconds: live.tokenTtlSeconds } : auth.data;
  return (
    <>
      {auth.status}
      {config && <AuthForm key={json(config)} props={props} config={config} managed={managed} />}
    </>
  );
}

const defaults = { userId: "sub", workspaceId: "workspaceId", roles: "roles", syncGroups: "syncGroups" };
function AuthForm({ props, config, managed }: { props: ConsolePageProps; config: AuthConfig; managed: boolean }) {
  const [builtIn, setBuiltIn] = useState(config.builtIn);
  const [signup, setSignup] = useState(config.signup);
  const [ttl, setTtl] = useState(String(config.tokenTtlSeconds));
  const [enabled, setEnabled] = useState(!!config.jwks);
  const [jwks, setJwks] = useState<JwksConfig>(config.jwks ?? { url: "", issuer: "", audience: "" });
  const [rotate, setRotate] = useState(false);
  const save = useAction();
  const keys = useLoad(async () =>
    managed ? ((await api.keys(props.project.id)).keys.find((k) => k.kind === "publishable")?.preview ?? "") : "",
  );
  function submit() {
    return save.run(async () => {
      const claims = Object.fromEntries(Object.entries(jwks.claims ?? {}).filter(([, value]) => value.trim()));
      await api.updateAuthConfig(
        props.project.id,
        managed
          ? { builtIn, signup: builtIn && signup }
          : { tokenTtlSeconds: Number(ttl), jwks: enabled ? { ...jwks, claims } : null },
      );
      await props.onRefreshProject();
    }, "Auth settings saved");
  }
  const invalid =
    !Number.isInteger(+ttl) ||
    +ttl < 60 ||
    +ttl > 86400 ||
    (enabled && (!/^https:\/\/.+/i.test(jwks.url) || !jwks.issuer || !jwks.audience));
  return (
    <div {...stylex.props(s.stack, s.section)}>
      {managed ? (
        <Card>
          <CardHeader>Managed sign-in</CardHeader>
          <CardBody xstyle={s.stack}>
            <Switch
              label="Enable managed email/password auth"
              checked={builtIn}
              onCheckedChange={setBuiltIn}
              description="Turning this off revokes managed login sessions."
            />
            <Switch
              label="Allow public user self-signup"
              disabled={!builtIn}
              checked={builtIn && signup}
              onCheckedChange={setSignup}
              description="New users join the default workspace without roles or sync groups."
            />
          </CardBody>
        </Card>
      ) : (
        <>
          <Card>
            <CardHeader xstyle={s.wrap}>
              Sync JWTs
              <Button size="sm" onClick={() => setRotate(true)}>
                Rotate Signing Secret
              </Button>
            </CardHeader>
            <CardBody>
              <Input
                type="number"
                label="Token TTL (seconds)"
                hint="60 to 86,400 seconds"
                value={ttl}
                change={setTtl}
              />
            </CardBody>
          </Card>
          <Card>
            <CardHeader xstyle={s.wrap}>
              External OIDC / JWKS provider
              <Switch label="Enabled" checked={enabled} onCheckedChange={setEnabled} />
            </CardHeader>
            <CardBody xstyle={s.stack}>
              {enabled ? (
                <>
                  <Input
                    label="JWKS URL"
                    placeholder="https://identity.example.org/.well-known/jwks.json"
                    value={jwks.url}
                    change={(url) => setJwks({ ...jwks, url })}
                  />
                  <div {...stylex.props(s.form)}>
                    {(["issuer", "audience"] as const).map((key) => (
                      <Input key={key} label={key} value={jwks[key]} change={(v) => setJwks({ ...jwks, [key]: v })} />
                    ))}
                  </div>
                  <p {...stylex.props(s.muted)}>
                    Map each claim to a dotted path, for example organization.roles. Leave blank to use the default.
                  </p>
                  <div {...stylex.props(s.form, styles.claims)}>
                    {Object.entries(defaults).map(([key, placeholder]) => (
                      <Input
                        key={key}
                        label={key}
                        placeholder={placeholder}
                        value={jwks.claims?.[key as keyof typeof defaults] ?? ""}
                        change={(v) => setJwks({ ...jwks, claims: { ...jwks.claims, [key]: v } })}
                      />
                    ))}
                  </div>
                </>
              ) : (
                <p {...stylex.props(s.muted)}>Enable to accept RS256 or ES256 tokens from an external issuer.</p>
              )}
            </CardBody>
          </Card>
          {rotate && <Rotation props={props} close={() => setRotate(false)} />}
        </>
      )}
      {save.alert}
      <div {...stylex.props(s.row, s.end)}>
        <Button variant="primary" disabled={save.busy || (!managed && invalid)} onClick={submit}>
          Save auth settings
        </Button>
      </div>
      {managed && (
        <>
          {keys.status}
          {["signup", "login", "refresh"].map((route) => (
            <CodeBlock
              key={route}
              language={`POST /v1/auth/${route}`}
              code={`await fetch("${location.origin}/v1/auth/${route}", {
  method: "POST",
  headers: { "Content-Type": "application/json", "X-Syncbase-Key": "${keys.data || "<publishableKey>"}" },
  body: JSON.stringify({ ${route === "refresh" ? "refreshToken" : route === "login" ? `email, password, workspaceId: ${JSON.stringify(props.workspaceId)}` : "email, password"} })
}).then(response => response.json());`}
            />
          ))}
        </>
      )}
    </div>
  );
}

function Rotation({ props, close }: { props: ConsolePageProps; close: () => void }) {
  const [grace, setGrace] = useState("300");
  const [result, setResult] = useState<ApiResults["rotate"]>();
  const rotate = useAction();
  return (
    <Modal
      title="Rotate signing secret"
      busy={rotate.busy}
      close={close}
      footer={
        !result && (
          <Button
            variant="danger"
            disabled={rotate.busy || !grace || !Number.isInteger(+grace) || +grace < 0 || +grace > 86400}
            onClick={() =>
              rotate.run(async () => {
                setResult(await api.rotateSigningSecret(props.project.id, { graceSeconds: +grace }));
                await props.onRefreshProject();
              })
            }
          >
            Rotate secret
          </Button>
        )
      }
    >
      {result ? (
        <>
          <Alert
            tone="warning"
            title="Copy this secret now. It won’t be shown again."
            description={`Previous secret expires ${date(result.graceUntil)}.`}
          />
          <CodeBlock language="Signing secret" code={result.signingSecret} />
        </>
      ) : (
        <>
          Current connections will close. Tokens signed with the old secret will stop working after the grace period.
          <Input
            label="Grace period (seconds)"
            type="number"
            hint="0 to 86,400 seconds"
            value={grace}
            change={setGrace}
          />
        </>
      )}
      {rotate.alert}
    </Modal>
  );
}

const styles = stylex.create({
  claims: { gridTemplateColumns: "repeat(auto-fit, minmax(min(100%, 160px), 1fr))" },
  passwordWrap: { position: "relative", display: "flex", alignItems: "center" },
  passwordInput: { width: "100%", paddingRight: 34 },
  eye: { position: "absolute", right: 4 },
});
