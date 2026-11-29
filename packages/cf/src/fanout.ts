import {
  type AwarenessFrame,
  type PendingMutation,
  type ServerBatch,
  decodeWire,
  encodeWire,
  isSyncbaseBinary,
} from "@syncbase/client";
import type { DurableObjectStateLike, HibernatableWebSocket } from "./bindings.ts";
import type { FanoutTarget } from "./sequencer.ts";

export interface SocketAttachment {
  clientId: string;
  userId: string;
  syncGroups: string[];
  subscriptions: number[];
  /** True when the client speaks compact `SBW1` binary WebSocket frames. */
  binary?: boolean;
  /** Client schema version declared in the `hello` handshake. */
  schemaVersion?: number;
}

export interface SequencerRpcClient {
  commitBatch(params: {
    userId: string;
    syncGroups: string[];
    mutations: PendingMutation[];
    clientSchemaVersion?: number;
  }): Promise<ServerBatch>;
}

export interface WorkspaceFanoutOptions {
  /** Server schema version advertised during WebSocket handshake (default: 1). */
  schemaVersion?: number;
  /** Minimum client schema version permitted on WebSockets (default: 1). */
  minClientSchemaVersion?: number;
}

interface BufferedWrite {
  socket: HibernatableWebSocket;
  userId: string;
  syncGroups: string[];
  mutations: PendingMutation[];
  clientSchemaVersion?: number;
}

/**
 * Fan-out Durable Object holding hibernated WebSockets for a workspace shard.
 *
 * Responsibilities:
 * 1. Filters incoming delta batches from Sequencer by each socket's `syncGroups`
 *    and active FNV-1a 30-bit `subscriptions`.
 * 2. Relays ephemeral awareness frames (rich-text cursors, selections, typing)
 *    between sockets without touching the Sequencer or WAL.
 * 3. Adaptive write batching: forwards mutations immediately when idle (0 ms added
 *    latency) and coalesces concurrent writes arriving while an RPC is in flight
 *    into a single batched Sequencer RPC (multiplying effective throughput >10x).
 */
export class WorkspaceFanout implements FanoutTarget {
  private readonly _ctx: DurableObjectStateLike;
  private readonly _sequencer: SequencerRpcClient;
  private readonly _sockets = new Set<HibernatableWebSocket>();
  private readonly _schemaVersion: number;
  private readonly _minClientSchemaVersion: number;

  private _inFlight = false;
  private _writeQueue: BufferedWrite[] = [];
  /** Metric: total RPCs sent to Sequencer (useful for verifying batch coalescing). */
  public sequencerRpcCount = 0;

  constructor(
    ctx: DurableObjectStateLike,
    sequencer: SequencerRpcClient,
    options?: WorkspaceFanoutOptions,
  ) {
    this._ctx = ctx;
    this._sequencer = sequencer;
    this._schemaVersion = Math.max(1, options?.schemaVersion ?? 1);
    this._minClientSchemaVersion = Math.max(
      1,
      Math.min(this._schemaVersion, options?.minClientSchemaVersion ?? 1),
    );
  }

  acceptClient(ws: HibernatableWebSocket, initialAttachment: SocketAttachment): void {
    this._ctx.acceptWebSocket?.(ws);
    ws.serializeAttachment(initialAttachment);
    this._sockets.add(ws);
  }

  onWebSocketClose(ws: HibernatableWebSocket): void {
    this._sockets.delete(ws);
  }

  async onWebSocketMessage(
    ws: HibernatableWebSocket,
    raw: string | ArrayBuffer | Uint8Array,
  ): Promise<void> {
    const att = this.readAttachment(ws);
    let isBinaryFrame = false;
    let msg:
      | { type: "hello"; subscriptions?: number[]; schemaVersion?: number }
      | { type: "subscribe"; subscriptions: number[] }
      | { type: "mutate"; mutations: Array<PendingMutation & { op: any }> }
      | { type: "awareness"; frame: AwarenessFrame & { payload: number[] | Uint8Array } };

    if (raw instanceof ArrayBuffer || raw instanceof Uint8Array) {
      const u8 = raw instanceof Uint8Array ? raw : new Uint8Array(raw);
      if (isSyncbaseBinary(u8)) {
        isBinaryFrame = true;
        msg = decodeWire(u8);
      } else {
        msg = JSON.parse(new TextDecoder().decode(u8));
      }
    } else {
      msg = JSON.parse(raw);
    }

    if (isBinaryFrame && !att.binary) {
      att.binary = true;
      ws.serializeAttachment(att);
    }

    if (msg.type === "hello" || msg.type === "subscribe") {
      if (msg.subscriptions) {
        att.subscriptions = [...msg.subscriptions];
      }
      if (msg.type === "hello" && msg.schemaVersion !== undefined) {
        att.schemaVersion = msg.schemaVersion;
        if (msg.schemaVersion < this._minClientSchemaVersion) {
          const payload = {
            type: "upgrade_required",
            serverSchemaVersion: this._schemaVersion,
            minClientSchemaVersion: this._minClientSchemaVersion,
            reason: `Client schema v${msg.schemaVersion} is below minimum supported v${this._minClientSchemaVersion}`,
          };
          ws.send(att.binary ? encodeWire(payload) : JSON.stringify(payload));
          ws.close(4426, "upgrade_required");
          this._sockets.delete(ws);
          return;
        }
      }
      ws.serializeAttachment(att);
      return;
    }

    if (msg.type === "awareness") {
      // Relay immediately to all other sockets in this Fan-out DO sharing any sync group.
      const senderGroups = new Set(att.syncGroups);
      const payloadU8 =
        msg.frame.payload instanceof Uint8Array
          ? msg.frame.payload
          : new Uint8Array(msg.frame.payload);
      const binaryFrame: Uint8Array | null = null;
      let cachedBin: Uint8Array | null = binaryFrame;
      let cachedJson: string | null = null;

      for (const peer of this.allSockets()) {
        if (peer === ws) continue;
        const peerAtt = this.readAttachment(peer);
        if (
          senderGroups.size === 0 ||
          peerAtt.syncGroups.some((g) => senderGroups.has(g))
        ) {
          if (peerAtt.binary) {
            cachedBin ??= encodeWire({
              type: "awareness",
              frame: { ...msg.frame, payload: payloadU8 },
            });
            peer.send(cachedBin);
          } else {
            cachedJson ??= JSON.stringify({
              type: "awareness",
              frame: { ...msg.frame, payload: Array.from(payloadU8) },
            });
            peer.send(cachedJson);
          }
        }
      }
      return;
    }

    if (msg.type === "mutate") {
      const mutations = msg.mutations.map((m) => {
        if (m.op?.op === "crdtUpdate" && !(m.op.update instanceof Uint8Array)) {
          return { ...m, op: { ...m.op, update: new Uint8Array(m.op.update) } };
        }
        return m;
      });
      this._writeQueue.push({
        socket: ws,
        userId: att.userId,
        syncGroups: att.syncGroups,
        mutations,
        clientSchemaVersion: att.schemaVersion,
      });
      await this.pumpWriteQueue();
    }
  }

  /**
   * Dynamically revoke sync groups for a connected user: removes the revoked groups
   * from their WebSocket attachments immediately and pushes a `revoke` frame so the
   * client purges cached rows from memory & OPFS.
   */
  async revokeSyncGroups(userId: string, removedGroups: string[]): Promise<number> {
    const removed = new Set(removedGroups);
    let notified = 0;
    for (const ws of this.allSockets()) {
      const att = this.readAttachment(ws);
      if (att.userId !== userId) continue;
      const next = att.syncGroups.filter((g) => !removed.has(g));
      if (next.length !== att.syncGroups.length) {
        att.syncGroups = next;
        ws.serializeAttachment(att);
        const payload = { type: "revoke", removedGroups };
        ws.send(att.binary ? encodeWire(payload) : JSON.stringify(payload));
        notified++;
      }
    }
    return notified;
  }

  /** Called by the Sequencer DO when new events are committed. */
  async broadcastDelta(
    batch: ServerBatch,
    eventSubHashes: Record<number, number[]>,
  ): Promise<void> {
    for (const ws of this.allSockets()) {
      const att = this.readAttachment(ws);
      const allowedGroups = new Set(att.syncGroups);
      const subSet = new Set(att.subscriptions);

      const matching = batch.events.filter((ev) => {
        const opGroups =
          "syncGroups" in ev.op && Array.isArray(ev.op.syncGroups) ? ev.op.syncGroups : [];
        if (opGroups.length > 0 && !opGroups.some((g) => allowedGroups.has(g))) {
          return false;
        }
        if (subSet.size > 0) {
          const hashes = eventSubHashes[ev.seq];
          if (hashes && hashes.length > 0 && !hashes.some((h) => subSet.has(h))) {
            return false;
          }
        }
        return true;
      });

      if (matching.length > 0) {
        if (att.binary) {
          ws.send(
            encodeWire({
              type: "delta",
              batch: {
                events: matching,
                rejected: [],
                headSeq: batch.headSeq,
              },
            }),
          );
        } else {
          ws.send(
            JSON.stringify({
              type: "delta",
              batch: {
                events: matching.map(serializeCommittedEvent),
                rejected: [],
                headSeq: batch.headSeq,
              },
            }),
          );
        }
      }
    }
  }

  /**
   * Adaptive pipelined group commit:
   * - Idle: flushes immediately (0 ms delay).
   * - Busy: any writes arriving while an RPC is in flight coalesce into the next
   *   single Sequencer RPC grouped by caller identity.
   */
  private async pumpWriteQueue(): Promise<void> {
    if (this._inFlight) return;
    this._inFlight = true;
    try {
      while (this._writeQueue.length > 0) {
        const pending = this._writeQueue.splice(0, this._writeQueue.length);

        // Coalesce entries sharing the same userId + clientSchemaVersion into one RPC batch.
        const byUser = new Map<
          string,
          {
            userId: string;
            syncGroups: string[];
            mutations: PendingMutation[];
            clientSchemaVersion?: number;
            ownerByEventId: Map<string, HibernatableWebSocket>;
          }
        >();

        for (const item of pending) {
          const gk = `${item.userId}\x1f${item.clientSchemaVersion ?? ""}`;
          let group = byUser.get(gk);
          if (!group) {
            group = {
              userId: item.userId,
              syncGroups: item.syncGroups,
              mutations: [],
              ...(item.clientSchemaVersion !== undefined
                ? { clientSchemaVersion: item.clientSchemaVersion }
                : {}),
              ownerByEventId: new Map(),
            };
            byUser.set(gk, group);
          }
          for (const m of item.mutations) {
            group.mutations.push(m);
            group.ownerByEventId.set(m.clientEventId, item.socket);
          }
        }

        for (const group of byUser.values()) {
          this.sequencerRpcCount++;
          const res = await this._sequencer.commitBatch({
            userId: group.userId,
            syncGroups: group.syncGroups,
            mutations: group.mutations,
            ...(group.clientSchemaVersion !== undefined
              ? { clientSchemaVersion: group.clientSchemaVersion }
              : {}),
          });
          // Route any per-event rejections directly to the originating socket.
          for (const rej of res.rejected) {
            const owner = group.ownerByEventId.get(rej.clientEventId);
            if (!owner) continue;
            const ownerAtt = this.readAttachment(owner);
            const payload = {
              type: "delta",
              batch: {
                events: [],
                rejected: [rej],
                headSeq: res.headSeq,
              },
            };
            owner.send(ownerAtt.binary ? encodeWire(payload) : JSON.stringify(payload));
          }
        }
      }
    } finally {
      this._inFlight = false;
    }
  }

  private allSockets(): HibernatableWebSocket[] {
    if (this._ctx.getWebSockets) {
      return this._ctx.getWebSockets();
    }
    return Array.from(this._sockets);
  }

  private readAttachment(ws: HibernatableWebSocket): SocketAttachment {
    const raw = ws.deserializeAttachment() as SocketAttachment | null;
    return (
      raw ?? {
        clientId: "",
        userId: "anonymous",
        syncGroups: [],
        subscriptions: [],
      }
    );
  }
}

function serializeCommittedEvent(ev: ServerBatch["events"][number]): unknown {
  if (ev.op.op === "crdtUpdate") {
    return { ...ev, op: { ...ev.op, update: Array.from(ev.op.update) } };
  }
  if (ev.op.op === "crdtCheckpoint") {
    return { ...ev, op: { ...ev.op, checkpoint: Array.from(ev.op.checkpoint) } };
  }
  return ev;
}
