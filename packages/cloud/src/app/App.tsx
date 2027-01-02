import * as stylex from "@stylexjs/stylex";
import { Button, Card, CardBody, EmptyState } from "@syncbase/ui";
import { Plus } from "lucide-react";
import { lazy, Suspense, useCallback, useEffect, useMemo, useState } from "react";
import type { Account, CreatedProject, Project } from "../shared/types.ts";
import { api } from "./api.ts";
import type { ConsolePageProps, ConsoleRoute } from "./context.ts";
import { Brand, Status, ui, useResource } from "./lib/common.tsx";
import { ControlSyncProvider, useControlSync } from "./lib/control-sync.tsx";
import { OverviewPage } from "./pages/OverviewPage.tsx";
import { AccountDrawer, Connect, NewProject } from "./shell/Dialogs.tsx";
import { Navigation } from "./shell/Navigation.tsx";

const WorkspacesPage = lazy(() => import("./pages/WorkspacesPage.tsx").then((m) => ({ default: m.WorkspacesPage })));
const DataExplorerPage = lazy(() => import("./pages/DataExplorerPage.tsx").then((m) => ({ default: m.DataExplorerPage })));
const QueryWorkbenchPage = lazy(() => import("./pages/QueryWorkbenchPage.tsx").then((m) => ({ default: m.QueryWorkbenchPage })));
const SchemaPage = lazy(() => import("./pages/SchemaPage.tsx").then((m) => ({ default: m.SchemaPage })));
const StoragePage = lazy(() => import("./pages/StoragePage.tsx").then((m) => ({ default: m.StoragePage })));
const UsersAuthPage = lazy(() => import("./pages/UsersAuthPage.tsx").then((m) => ({ default: m.UsersAuthPage })));
const PoliciesPage = lazy(() => import("./pages/PoliciesPage.tsx").then((m) => ({ default: m.PoliciesPage })));
const RealtimePage = lazy(() => import("./pages/RealtimePage.tsx").then((m) => ({ default: m.RealtimePage })));
const HostingPage = lazy(() => import("./pages/HostingPage.tsx").then((m) => ({ default: m.HostingPage })));
const WebhooksPage = lazy(() => import("./pages/WebhooksPage.tsx").then((m) => ({ default: m.WebhooksPage })));
const LogsAdvisorsPage = lazy(() => import("./pages/LogsAdvisorsPage.tsx").then((m) => ({ default: m.LogsAdvisorsPage })));
const ApiDocsPage = lazy(() => import("./pages/ApiDocsPage.tsx").then((m) => ({ default: m.ApiDocsPage })));
const SettingsPage = lazy(() => import("./pages/SettingsPage.tsx").then((m) => ({ default: m.SettingsPage })));

const routes = {
  overview: OverviewPage,
  workspaces: WorkspacesPage,
  data: DataExplorerPage,
  query: QueryWorkbenchPage,
  schema: SchemaPage,
  storage: StoragePage,
  auth: UsersAuthPage,
  policies: PoliciesPage,
  realtime: RealtimePage,
  hosting: HostingPage,
  webhooks: WebhooksPage,
  logs: LogsAdvisorsPage,
  api: ApiDocsPage,
  settings: SettingsPage,
};
function readLocation() {
  const [projectId, workspaceId, page, model] = location.hash.slice(2).split("/");
  return {
    projectId,
    workspaceId,
    route: page && Object.hasOwn(routes, page) ? (page as ConsoleRoute) : ("overview" as const),
    model,
  };
}
function hash(project: string, workspace = "default", route: ConsoleRoute = "overview", model?: string | null) {
  return `#/${project}/${workspace}/${route}${model ? `/${model}` : ""}`;
}

type ConsoleProps = { account: Account; signOut: () => void };
export default function App({ account, signOut }: ConsoleProps) {
  const projects = useResource(async () => (await api.projects()).projects, []);
  const [path, setPath] = useState(readLocation);
  const [dialog, setDialog] = useState<"new" | "account" | "connect" | CreatedProject | null>(null);
  const close = () => setDialog(null);
  useEffect(() => {
    const update = () => setPath(readLocation());
    window.addEventListener("hashchange", update);
    return () => window.removeEventListener("hashchange", update);
  }, []);
  const active = projects.data?.find((p) => p.id === path.projectId) ?? projects.data?.[0];
  function switchProject(id: string) {
    location.hash = hash(id);
    setPath(readLocation());
  }
  if (projects.error || !projects.data) return <Status {...projects} />;
  return (
    <>
      {active ? (
        <ControlSyncProvider key={active.id} projectId={active.id}>
          <ProjectView
            id={active.id}
            account={account}
            signOut={signOut}
            projects={projects.data}
            path={path}
            switchProject={switchProject}
            newProject={() => setDialog("new")}
            manage={() => setDialog("account")}
            connect={() => setDialog("connect")}
            onProjectDeleted={async (id) => {
              const next = projects.data?.filter((p) => p.id !== id) ?? [];
              projects.setData(next);
              if (next[0]) switchProject(next[0].id);
              else history.replaceState(null, "", "/");
            }}
          />
        </ControlSyncProvider>
      ) : (
        <main {...stylex.props(ui.center)}>
          <Card>
            <CardBody xstyle={ui.stack}>
              <Brand />
              <EmptyState
                title="Create your first project"
                description="Start with an isolated workspace, then connect your coding agent to provision models and policies."
                action={
                  <Button variant="primary" icon={<Plus size={15} />} onClick={() => setDialog("new")}>
                    New project
                  </Button>
                }
              />
              <div {...stylex.props(ui.row, ui.between, ui.wrap)}>
                <Button variant="ghost" onClick={() => setDialog("account")}>
                  {account.email}
                </Button>
                <Button variant="ghost" onClick={signOut}>
                  Sign out
                </Button>
              </div>
            </CardBody>
          </Card>
        </main>
      )}
      {dialog === "new" && (
        <NewProject
          close={close}
          created={(result) => {
            projects.setData((old) => [...(old ?? []), result.project]);
            switchProject(result.project.id);
            setDialog(result);
          }}
        />
      )}
      {dialog === "account" && <AccountDrawer close={close} email={account.email} />}
      {dialog === "connect" && active && <Connect project={active} close={close} />}
      {dialog && typeof dialog === "object" && <Connect keys={dialog} project={dialog.project} close={close} />}
    </>
  );
}

function ProjectView(
  props: ConsoleProps & {
    id: string;
    projects: Project[];
    path: ReturnType<typeof readLocation>;
    switchProject: (id: string) => void;
    newProject: () => void;
    manage: () => void;
    connect: () => void;
    onProjectDeleted: ConsolePageProps["onProjectDeleted"];
  },
) {
  const { id, path, account, projects, onProjectDeleted } = props;
  const { project, workspaces, schema, schemaVersion, partitions, refresh } = useControlSync();
  const live = useMemo(() => project && workspaces && schema && schemaVersion !== undefined && partitions
    ? { project, workspaces, schema, schemaVersion, partitions } : undefined,
    [project, workspaces, schema, schemaVersion, partitions]);
  const { data, loading, reload, error } = useResource(async () => {
    const [{ project }, { workspaces }, schema, partitions] = await Promise.all([
      api.project(id),
      api.workspaces(id),
      api.schema(id),
      api.partitions(id),
    ]);
    return { project, workspaces, ...schema, partitions };
  }, [id], live);
  const refreshProject = useCallback(async () => {
    refresh();
    await reload();
  }, [refresh, reload]);
  const { route } = path;
  const workspaceId =
    data?.workspaces.find((w) => w.id === path.workspaceId)?.id ??
    data?.workspaces.find((w) => w.id === "default")?.id ??
    data?.workspaces[0]?.id ??
    "";
  const selectedModel = data && path.model && Object.hasOwn(data.schema.models, path.model) ? path.model : null;
  const canonical = data ? hash(id, workspaceId, route, selectedModel) : null;
  useEffect(() => {
    if (canonical && location.hash !== canonical) history.replaceState(null, "", canonical);
  }, [canonical]);
  if (!data) return <Status error={error} reload={reload} />;
  const page: ConsolePageProps = {
    ...data,
    account,
    projects: projects.map((p) => (p.id === id ? data.project : p)),
    workspaceId,
    selectedModel,
    onSelectModel: (model) => {
      location.hash = hash(id, workspaceId, route, model);
    },
    onSelectWorkspace: (ws) => {
      location.hash = hash(id, ws, route, selectedModel);
    },
    onNavigate: (next, opts) => {
      location.hash = hash(id, opts?.workspaceId ?? workspaceId, next, opts?.model ?? selectedModel);
    },
    onRefreshProject: refreshProject,
    onProjectDeleted,
    onOpenConnect: props.connect,
  };
  const Page = routes[route];
  return (
    <Navigation
      route={route}
      page={page}
      switchProject={props.switchProject}
      newProject={props.newProject}
      signOut={props.signOut}
      account={props.manage}
      refreshing={loading}
    >
      {error != null && <Status error={error} reload={reload} />}
      {!workspaceId && ["data", "query", "realtime"].includes(route) ? (
        <EmptyState
          title="No workspace"
          action={<Button onClick={() => page.onNavigate("workspaces")}>Manage workspaces</Button>}
        />
      ) : (
        <Suspense fallback={<Status />}>
          <Page {...page} />
        </Suspense>
      )}
    </Navigation>
  );
}
