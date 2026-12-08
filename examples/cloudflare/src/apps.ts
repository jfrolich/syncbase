import {
  type CommandDefinition,
  type ModelClass,
  type PendingMutation,
  type SchemaDescriptor,
  type SchemaLockfileLike,
  resolveSchema,
} from "@syncbase/client";
import { ORCHESTRATOR_COMMANDS, ORCHESTRATOR_MODELS } from "../../agent-orchestrator/src/shared/models.ts";
import orchestratorLockfile from "../../agent-orchestrator/syncbase.lock.json";
import { ISSUES_SEED_GROUPS, issuesSeedMutations } from "../../issues/server/seed.ts";
import { ISSUES_COMMANDS, ISSUES_MODELS } from "../../issues/src/shared/models.ts";
import issuesLockfile from "../../issues/syncbase.lock.json";
import { LINEAR_SEED_GROUPS, linearSeedMutations } from "../../linear/server/seed.ts";
import { LINEAR_COMMANDS, LINEAR_MODELS } from "../../linear/src/shared/models.ts";
import linearLockfile from "../../linear/syncbase.lock.json";
import { ORCHESTRATOR_GROUPS, orchestratorSeedMutations } from "./orchestrator-seed.ts";
import type { AppSlug } from "./rooms.ts";

/** Everything the generic room Worker and Durable Objects need to host one example app. */
export interface ExampleApp {
  slug: AppSlug;
  schema: SchemaDescriptor;
  commands: CommandDefinition<any>[];
  /** Models sent with the bootstrap; all others load per indexed slice. */
  instantModels: ReadonlySet<string>;
  /**
   * One workspace for everyone: `/<app>/` opens the week's shared room instead of a room per
   * visitor. `?new` still opens a private one.
   */
  sharedRoom?: boolean;
  defaultUser: string;
  /** Demo authorization: the sync groups a `?user=` name may read and write. */
  groupsFor(userId: string): string[];
  seedGroups: string[];
  seed(): PendingMutation[];
}

function defineApp(
  slug: AppSlug,
  models: ModelClass[],
  lockfile: SchemaLockfileLike,
  rest: Omit<ExampleApp, "slug" | "schema" | "instantModels">,
): ExampleApp {
  const { schema } = resolveSchema({ models, lockfile });
  const instantModels = new Set(
    Object.values(schema.models)
      .filter((m) => m.loadStrategy === "instant")
      .map((m) => m.name),
  );
  return { slug, schema, instantModels, ...rest };
}

export const APPS: Record<AppSlug, ExampleApp> = {
  issues: defineApp("issues", ISSUES_MODELS, issuesLockfile, {
    commands: ISSUES_COMMANDS,
    defaultUser: "alice",
    // `carol` only belongs to the design team, which shows sync-group filtering.
    groupsFor: (userId) => (userId === "carol" ? ["team:design"] : ISSUES_SEED_GROUPS),
    seedGroups: ISSUES_SEED_GROUPS,
    seed: issuesSeedMutations,
  }),
  linear: defineApp("linear", LINEAR_MODELS, linearLockfile, {
    commands: LINEAR_COMMANDS,
    sharedRoom: true,
    defaultUser: "jaap",
    groupsFor: () => LINEAR_SEED_GROUPS,
    seedGroups: LINEAR_SEED_GROUPS,
    seed: linearSeedMutations,
  }),
  orchestrator: defineApp("orchestrator", ORCHESTRATOR_MODELS, orchestratorLockfile, {
    commands: ORCHESTRATOR_COMMANDS,
    defaultUser: "jaap",
    groupsFor: () => ORCHESTRATOR_GROUPS,
    seedGroups: ORCHESTRATOR_GROUPS,
    seed: orchestratorSeedMutations,
  }),
};
