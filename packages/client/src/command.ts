import type { MutationOp, RowState } from "./types.ts";

export interface CommandDefinition<TPayload = unknown> {
  readonly name: string;
  readonly model: string;
  readonly serverOnly?: boolean;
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
  /**
   * Optional preview on a host-backed store (RFC 0004 section 6.5): run on the main thread
   * against the row this tab shows (`current`: the cached row with this tab's unacknowledged
   * writes applied) when the command is written, its `put`, `patch` and `delete` ops shown
   * at once by the patch layer, like a field edit, until the host acknowledges the command
   * (whose effect is in the host's rows by then). It never changes which rows a query
   * returns. Usually `apply` itself; it must be a function of the row and the payload.
   * Without it a command shows nothing until the host's update.
   */
  readonly preview?: (ctx: {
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
  def: CommandDefinition<TPayload> | (Omit<CommandDefinition<TPayload>, "apply"> & { serverOnly: true }),
): CommandDefinition<TPayload> {
  // The engine replays the preview while offline, but queues the original command.
  return "apply" in def && !def.serverOnly ? def : { ...def, apply: def.preview ?? (() => []) };
}
