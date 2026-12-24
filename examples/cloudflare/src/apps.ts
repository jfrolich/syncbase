import { type BeforeWriteHook } from "@syncbase/cf";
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
import { CANVAS_SEED_GROUPS, canvasSeedMutations } from "../../canvas/server/seed.ts";
import { CANVAS_COMMANDS, CANVAS_MODELS } from "../../canvas/src/shared/models.ts";
import canvasLockfile from "../../canvas/syncbase.lock.json";
import { DOCS_SEED_GROUPS, docsGroupsFor, docsSeedMutations, docsWriteCheck } from "../../docs/server/seed.ts";
import { DOCS_COMMANDS, DOCS_MODELS } from "../../docs/src/shared/models.ts";
import docsLockfile from "../../docs/syncbase.lock.json";
import { LINEAR_SEED_GROUPS, linearSeedMutations } from "../../linear/server/seed.ts";
import { LINEAR_COMMANDS, LINEAR_MODELS, TEAM_IDS } from "../../linear/src/shared/models.ts";
import linearLockfile from "../../linear/syncbase.lock.json";
import { SPREADSHEET_SEED_GROUPS, spreadsheetSeedMutations } from "../../spreadsheet/server/seed.ts";
import { SPREADSHEET_COMMANDS, SPREADSHEET_MODELS } from "../../spreadsheet/src/shared/models.ts";
import spreadsheetLockfile from "../../spreadsheet/syncbase.lock.json";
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
  /** Optional write policy run by the room sequencer before committing a mutation. */
  beforeWrite?: BeforeWriteHook;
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
  linear: defineApp("linear", LINEAR_MODELS, linearLockfile, {
    commands: LINEAR_COMMANDS,
    sharedRoom: true,
    defaultUser: "jaap",
    // `carol` only belongs to the design team, which demonstrates sync-group filtering.
    groupsFor: (userId) => (userId === "carol" ? [`team:${TEAM_IDS.des}`] : LINEAR_SEED_GROUPS),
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
  canvas: defineApp("canvas", CANVAS_MODELS, canvasLockfile, {
    commands: CANVAS_COMMANDS,
    defaultUser: "ada",
    groupsFor: () => CANVAS_SEED_GROUPS,
    seedGroups: CANVAS_SEED_GROUPS,
    seed: canvasSeedMutations,
  }),
  docs: defineApp("docs", DOCS_MODELS, docsLockfile, {
    commands: DOCS_COMMANDS,
    defaultUser: "alice",
    groupsFor: docsGroupsFor,
    beforeWrite: ({ userId, op }) => {
      const verdict = docsWriteCheck(userId, op);
      return verdict === true ? { ok: true } : { ok: false, reason: `forbidden: ${verdict}` };
    },
    seedGroups: DOCS_SEED_GROUPS,
    seed: docsSeedMutations,
  }),
  spreadsheet: defineApp("spreadsheet", SPREADSHEET_MODELS, spreadsheetLockfile, {
    commands: SPREADSHEET_COMMANDS,
    defaultUser: "jaap",
    groupsFor: () => SPREADSHEET_SEED_GROUPS,
    seedGroups: SPREADSHEET_SEED_GROUPS,
    seed: spreadsheetSeedMutations,
  }),
};
