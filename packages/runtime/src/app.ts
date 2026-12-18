import type { ModelClass, SchemaDescriptor } from "@syncbase/client";
import type { ScopeAuthorization } from "./scoped-room.ts";
import type { StreamCoalescingOptions } from "./fanout.ts";
import type { ProjectionTargets, SearchProjectionOptions } from "./search-projection.ts";
import type { WorkspaceSequencerOptions } from "./sequencer.ts";
import type { AuthenticatedUser } from "./worker.ts";

export interface SyncbaseApp extends Pick<WorkspaceSequencerOptions,
  "commands" | "serverCommands" | "policies" | "beforeWrite" | "crdtCompactors" | "durableReceipts" |
  "schemaVersion" | "minClientSchemaVersion" | "migrations" | "outbox"> {
  models?: ModelClass[];
  schema?: SchemaDescriptor;
  authorizeScope?(auth: AuthenticatedUser, key: string): ScopeAuthorization | Promise<ScopeAuthorization>;
  streamCoalescing?: StreamCoalescingOptions;
  searchProjection?: SearchProjectionOptions;
  projectionTargets?: ProjectionTargets;
  resolveQueryOnlyPartitions?(auth: AuthenticatedUser, model: string): string[] | Promise<string[]>;
  http?(request: Request, auth: AuthenticatedUser): Response | Promise<Response>;
}

export function defineSyncbaseApp(app: SyncbaseApp): SyncbaseApp {
  if (!app?.schema && !app?.models) throw new Error("Syncbase app requires models or schema");
  return app;
}
