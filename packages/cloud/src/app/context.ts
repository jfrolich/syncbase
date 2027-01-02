import type { ControlSnapshotPayload } from "../shared/control-schema.ts";
import type { Account, Project } from "../shared/types.ts";

export type ConsoleRoute =
  | "overview"
  | "workspaces"
  | "data"
  | "query"
  | "schema"
  | "storage"
  | "auth"
  | "policies"
  | "realtime"
  | "hosting"
  | "webhooks"
  | "logs"
  | "api"
  | "settings";

export interface ConsolePageProps extends Pick<ControlSnapshotPayload, "project" | "workspaces" | "schema" | "schemaVersion" | "partitions"> {
  account: Account;
  projects: Project[];
  workspaceId: string;
  selectedModel: string | null;
  onSelectModel: (model: string | null) => void;
  onSelectWorkspace: (workspaceId: string) => void;
  onNavigate: (route: ConsoleRoute, opts?: { model?: string; workspaceId?: string }) => void;
  onRefreshProject: () => Promise<void>;
  onProjectDeleted: (projectId: string) => Promise<void>;
  onOpenConnect: () => void;
}
