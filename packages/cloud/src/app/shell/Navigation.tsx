import * as stylex from "@stylexjs/stylex";
import {
  AppShell,
  Avatar,
  Badge,
  Button,
  CommandPalette,
  Kbd,
  Menu,
  MenuContent,
  MenuItem,
  MenuSeparator,
  MenuTrigger,
  NavItem,
  PanelHeader,
  Select,
  SidebarBody,
  SidebarFooter,
  SidebarHeader,
  SidebarSection,
  SidebarToggle,
  Spinner,
  Tooltip,
  useCommandPaletteShortcut,
  useShell,
} from "@syncbase/ui";
import { color, text } from "@syncbase/ui/tokens.stylex";
import {
  Activity,
  BookOpen,
  Box,
  Check,
  ChevronsUpDown,
  Database,
  FolderKanban,
  HardDrive,
  KeyRound,
  Layers,
  LayoutDashboard,
  ListFilter,
  LogOut,
  Plus,
  RefreshCw,
  Rocket,
  Search,
  Settings,
  ShieldCheck,
  SquareTerminal,
  Table2 as TableIcon,
  Users,
  Webhook,
  Workflow,
  type LucideIcon,
} from "lucide-react";
import { useState, type ReactNode } from "react";
import type { ConsolePageProps, ConsoleRoute } from "../context.ts";
import { Brand, ui } from "../lib/common.tsx";
import { useControlSync } from "../lib/control-sync.tsx";

const pages: Record<ConsoleRoute, [string, LucideIcon]> = {
  overview: ["Overview", LayoutDashboard],
  workspaces: ["Workspaces", Layers],
  data: ["Data Explorer", TableIcon],
  query: ["Query Workbench", SquareTerminal],
  schema: ["Schema", Workflow],
  storage: ["Storage", HardDrive],
  auth: ["Auth & Users", Users],
  policies: ["Access Policies", ShieldCheck],
  realtime: ["Realtime", Activity],
  hosting: ["Hosting", Rocket],
  webhooks: ["Webhooks", Webhook],
  logs: ["Logs & Advisors", ListFilter],
  api: ["API & Agent Guide", BookOpen],
  settings: ["Settings", Settings],
};
const sections: Record<string, ConsoleRoute[]> = {
  Data: ["overview", "workspaces", "data", "query", "schema", "storage"],
  Access: ["auth", "policies"],
  Operations: ["hosting", "realtime", "webhooks", "logs", "api", "settings"],
};

interface NavigationProps {
  page: ConsolePageProps;
  route: ConsoleRoute;
  switchProject: (id: string) => void;
  newProject: () => void;
  account: () => void;
  signOut: () => void;
  refreshing: boolean;
  children: ReactNode;
}
function Sidebar({ page, route, switchProject, newProject, account, signOut }: NavigationProps) {
  const { closeSidebar } = useShell();
  return (
    <>
      <SidebarHeader>
        <Brand />
      </SidebarHeader>
      <SidebarBody>
        <div {...stylex.props(ui.stack, styles.switches)}>
          <Menu>
            <MenuTrigger
              render={
                <Button xstyle={styles.trigger} aria-label={`Project: ${page.project.name}`} icon={<Box size={15} />} />
              }
            >
              <span {...stylex.props(ui.clip, ui.grow)}>{page.project.name}</span>
              <ChevronsUpDown size={14} />
            </MenuTrigger>
            <MenuContent width={208}>
              {page.projects.map((p) => (
                <MenuItem
                  key={p.id}
                  icon={p.id === page.project.id ? <Check size={14} /> : <Box size={14} />}
                  onClick={() => {
                    closeSidebar();
                    switchProject(p.id);
                  }}
                >
                  {p.name}
                </MenuItem>
              ))}
              <MenuSeparator />
              <MenuItem
                icon={<Plus size={14} />}
                onClick={() => {
                  closeSidebar();
                  newProject();
                }}
              >
                New project
              </MenuItem>
            </MenuContent>
          </Menu>
          {page.workspaces.length ? (
            <Select
              label="Workspace"
              appearance="field"
              value={page.workspaceId}
              onValueChange={(id) => {
                page.onSelectWorkspace(id);
                closeSidebar();
              }}
              options={page.workspaces.map((w) => ({
                value: w.id,
                label: w.name + (w.paused ? " · Paused" : ""),
                icon: <Layers size={14} />,
                hint: w.id,
              }))}
            />
          ) : (
            <Button
              onClick={() => {
                closeSidebar();
                page.onNavigate("workspaces");
              }}
            >
              Create workspace
            </Button>
          )}
        </div>
        {Object.entries(sections).map(([title, routes]) => (
          <SidebarSection key={title} title={<span {...stylex.props(styles.section)}>{title}</span>}>
            {routes.map((key) => {
              const [label, Icon] = pages[key];
              return (
                <NavItem
                  key={key}
                  label={label}
                  active={key === route}
                  icon={<Icon size={15} strokeWidth={1.7} {...stylex.props(key === route && ui.accent)} />}
                  onClick={() => page.onNavigate(key)}
                />
              );
            })}
          </SidebarSection>
        ))}
      </SidebarBody>
      <SidebarFooter>
        <Menu>
          <MenuTrigger render={<Button variant="ghost" aria-label="Account menu" xstyle={styles.trigger} />}>
            <Avatar name={page.account.email} size={22} tint={color.accentFg} />
            <span {...stylex.props(ui.grow, ui.clip)}>{page.account.email}</span>
            <ChevronsUpDown size={14} />
          </MenuTrigger>
          <MenuContent side="top">
            <MenuItem
              icon={<KeyRound size={14} />}
              onClick={() => {
                closeSidebar();
                account();
              }}
            >
              Sessions & personal access tokens
            </MenuItem>
            <MenuSeparator />
            <MenuItem icon={<LogOut size={14} />} onClick={signOut}>
              Sign out
            </MenuItem>
          </MenuContent>
        </Menu>
      </SidebarFooter>
    </>
  );
}

export function Navigation(props: NavigationProps) {
  const { page, route, switchProject, refreshing } = props;
  const { ready, connection, headSeq } = useControlSync();
  const [open, setOpen] = useState(false);
  useCommandPaletteShortcut(() => {
    if (!document.querySelector('[role="dialog"][data-open]')) setOpen(true);
  });
  const workspace = page.workspaces.find((w) => w.id === page.workspaceId);
  return (
    <AppShell sidebarWidth={224} sidebar={<Sidebar {...props} />}>
      <PanelHeader>
        <SidebarToggle />
        <div {...stylex.props(ui.row, ui.grow)}>
          <div {...stylex.props(ui.row, ui.muted, styles.path)}>
            <span {...stylex.props(ui.clip)}>{page.project.name}</span> /{" "}
            {workspace && (
              <>
                <span {...stylex.props(ui.clip)}>{workspace.name}</span> /
              </>
            )}
          </div>
          <strong {...stylex.props(ui.clip, styles.label)}>{pages[route][0]}</strong>
        </div>
        {page.project.paused && <Badge tone="warning" xstyle={styles.full}>Paused</Badge>}
        <Badge mono xstyle={styles.full}>Schema v{page.schemaVersion}</Badge>
        <Badge dot role="status" xstyle={styles.sync} tone={ready ? "success" : "neutral"}
          title={ready ? `Project updates · sequence ${headSeq}` : "Use Refresh project for the latest updates"}>
          {ready ? "Live" : connection === "disconnected" ? "Offline" : "Connecting…"}
        </Badge>
        <Button variant="ghost" aria-label="Search console" onClick={() => setOpen(true)} icon={<Search size={15} />}>
          <span {...stylex.props(styles.full)}>Search</span>
          <Kbd xstyle={styles.full}>⌘ K</Kbd>
        </Button>
        <Tooltip content="Refresh project">
          <Button
            iconOnly
            variant="ghost"
            aria-label="Refresh project"
            disabled={refreshing}
            onClick={page.onRefreshProject}
          >
            {refreshing ? <Spinner /> : <RefreshCw size={14} />}
          </Button>
        </Tooltip>
        <Button
          variant="primary"
          icon={<SquareTerminal size={15} />}
          onClick={page.onOpenConnect}
          aria-label="Connect Agent"
        >
          Connect<span {...stylex.props(styles.full)}>Agent</span>
        </Button>
      </PanelHeader>
      {props.children}
      <CommandPalette
        open={open}
        onOpenChange={setOpen}
        placeholder="Jump to a page, project, workspace or model…"
        groups={[
          {
            label: "Pages",
            items: Object.values(sections)
              .flat()
              .map((key) => {
                const [label, Icon] = pages[key];
                return { id: key, label, icon: <Icon size={15} />, onSelect: () => page.onNavigate(key) };
              }),
          },
          {
            label: "Projects",
            items: page.projects.map((p) => ({
              id: p.id,
              label: p.name,
              keywords: [p.id],
              icon: <FolderKanban size={15} />,
              onSelect: () => switchProject(p.id),
            })),
          },
          {
            label: "Workspaces",
            items: page.workspaces.map((w) => ({
              id: w.id,
              label: w.name,
              keywords: [w.id],
              icon: <Layers size={15} />,
              onSelect: () => page.onSelectWorkspace(w.id),
            })),
          },
          {
            label: "Models",
            items: Object.keys(page.schema.models).map((model) => ({
              id: model,
              label: model,
              icon: <Database size={15} />,
              onSelect: () => page.onNavigate("data", { model }),
            })),
          },
        ]}
      />
    </AppShell>
  );
}
const styles = stylex.create({
  switches: { paddingInline: 5, gap: 8 },
  trigger: { height: 32, width: "100%", minWidth: 0, textAlign: "left" },
  section: {
    fontSize: text.xxs,
    textTransform: "uppercase",
    letterSpacing: "0.08em",
    fontWeight: 600,
    color: color.textMuted,
  },
  path: { display: { default: "flex", "@media (max-width: 940px)": "none" } },
  label: { fontWeight: 600, flexShrink: 0, maxWidth: "100%" },
  sync: { flexShrink: 0, whiteSpace: "nowrap" },
  full: { display: { default: "inline-flex", "@media (max-width: 660px)": "none" } },
});
