import type { MutationOp, RowState } from "./types.ts";

export interface CommandDefinition<TPayload = unknown> {
  readonly name: string;
  readonly model: string;
  /**
   * Deterministic command expansion executed optimistically on clients AND
   * authoritatively on the Sequencer. Returning primitive ops (`put`, `patch`,
   * `delete`, `crdtUpdate`) guarantees replay preserves user intent.
   */
  readonly apply: (ctx: {
    model: string;
    id: string;
    current: RowState | null;
    payload: TPayload;
  }) => MutationOp[];
}

/**
 * Define a named semantic command shared between client optimistic replay and
 * server authoritative execution (e.g. `incrementVotes`, `reorderIssue`).
 */
export function defineCommand<TPayload = unknown>(
  def: CommandDefinition<TPayload>,
): CommandDefinition<TPayload> {
  return def;
}
