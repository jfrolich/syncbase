import {
  type AwarenessFrame,
  type CrdtRelayFrame,
  type MutationOp,
  type PendingMutation,
  type ServerBatch,
  decodeWire,
  encodeWire,
  isSyncbaseBinary,
} from "@syncbase/client";
import type { DurableObjectStateLike, HibernatableWebSocket } from "./bindings.ts";
import type { CommitBatchEntry, CrdtMergeFn } from "./sequencer.ts";

export interface CrdtCoalescerOptions {
  /** Merge functions keyed by `"Model.field"` or `"*"` wildcard. */
  compactors: Record<string, CrdtMergeFn>;
  /** How long to buffer updates for a `(model, id, field)` before committing one merged op (default: 200 ms). */
  flushIntervalMs?: number;
  /** Flush a key immediately once this many raw CRDT updates accumulate (default: 50). */
  maxBufferedUpdates?: number;
  /**
   * - `"per-doc"` (default): merge concurrent updates from multiple users editing the same
   *   `(model, id, field)` with matching syncGroups into one Sequencer op.
   * - `"per-user"`: keep separate buckets per `(model, id, field, userId)` when strict
   *   per-user `beforeWrite` attribution is required.
   */
  coalesceScope?: "per-doc" | "per-user";
}

export interface CoalescedCrdtCommit<TOwner = unknown> {
  userId: string;
  syncGroups: string[];
  mutation: PendingMutation;
  ownersByEventId: Map<string, TOwner>;
  rawUpdateCount: number;
}

interface CrdtBucket<TOwner> {
  key: string;
  model: string;
  id: string;
  field: string;
  userId: string;
  userSyncGroups: string[];
  opSyncGroups?: string[];
  partition?: string;
  firstLocalSeq: number;
  updates: Uint8Array[];
  eventIds: string[];
  ownersByEventId: Map<string, TOwner>;
  timer: ReturnType<typeof setTimeout> | null;
}

export interface CrdtCoalescerStats {
  rawUpdatesReceived: number;
  mergedUpdatesEmitted: number;
  rawBytesReceived: number;
  mergedBytesEmitted: number;
  bufferedKeys: number;
}

/**
 * Pre-Sequencer CRDT delta coalescer.
 *
 * Collapses high-frequency commutative `crdtUpdate` bursts on `(model, id, field)`
 * into a single merged `crdtUpdate` mutation carrying `coalescedClientEventIds`,
 * cutting Sequencer write load 10–100x on hot collaborative documents.
 */
export class DocumentCrdtCoalescer<TOwner = unknown> {
  private readonly _compactors: Record<string, CrdtMergeFn>;
  private readonly _flushIntervalMs: number;
  private readonly _maxBufferedUpdates: number;
  private readonly _scope: "per-doc" | "per-user";
  private readonly _onFlush: (commit: CoalescedCrdtCommit<TOwner>) => Promise<void> | void;
  private readonly _buckets = new Map<string, CrdtBucket<TOwner>>();
  private _pendingFlushes = new Set<Promise<void>>();

  private _rawUpdatesReceived = 0;
  private _mergedUpdatesEmitted = 0;
  private _rawBytesReceived = 0;
  private _mergedBytesEmitted = 0;

  constructor(
    options: CrdtCoalescerOptions,
    onFlush: (commit: CoalescedCrdtCommit<TOwner>) => Promise<void> | void,
  ) {
    this._compactors = options.compactors;
    this._flushIntervalMs = options.flushIntervalMs ?? 200;
    this._maxBufferedUpdates = Math.max(1, options.maxBufferedUpdates ?? 50);
    this._scope = options.coalesceScope ?? "per-doc";
    this._onFlush = onFlush;
  }

  get stats(): CrdtCoalescerStats {
    return {
      rawUpdatesReceived: this._rawUpdatesReceived,
      mergedUpdatesEmitted: this._mergedUpdatesEmitted,
      rawBytesReceived: this._rawBytesReceived,
      mergedBytesEmitted: this._mergedBytesEmitted,
      bufferedKeys: this._buckets.size,
    };
  }

  /** True when `op` is a `crdtUpdate` with a configured merge function. */
  canCoalesce(op: MutationOp): boolean {
    if (op.op !== "crdtUpdate") return false;
    return Boolean(this.findMerger(op.model, op.field));
  }

  /**
   * Buffer a `crdtUpdate` mutation for coalescing. Returns `false` if no merger is
   * configured for this `(model, field)` so the caller can forward it directly.
   */
  enqueue(params: {
    userId: string;
    syncGroups: string[];
    mutation: PendingMutation;
    owner?: TOwner;
  }): boolean {
    const op = params.mutation.op;
    if (op.op !== "crdtUpdate") return false;
    if (!this.findMerger(op.model, op.field)) return false;

    const opGroupSig = op.syncGroups ? [...op.syncGroups].sort().join(",") : "";
    const document = `${op.model}\x1f${op.id}\x1f${op.field}\x1f${op.partition ?? ""}`;
    const key =
      this._scope === "per-user"
        ? `${document}\x1f${params.userId}\x1f${opGroupSig}`
        : `${document}\x1f${opGroupSig}`;

    let bucket = this._buckets.get(key);
    if (!bucket) {
      bucket = {
        key,
        model: op.model,
        id: op.id,
        field: op.field,
        userId: params.userId,
        userSyncGroups: [...params.syncGroups],
        opSyncGroups: op.syncGroups ? [...op.syncGroups] : undefined,
        partition: op.partition,
        firstLocalSeq: params.mutation.localSeq,
        updates: [],
        eventIds: [],
        ownersByEventId: new Map(),
        timer: null,
      };
      this._buckets.set(key, bucket);
    } else if (this._scope === "per-doc") {
      // Preserve the union of caller syncGroups only when opSyncGroups already constrains access,
      // or intersect user syncGroups so merging across users never escalates row access.
      const incomingSet = new Set(params.syncGroups);
      bucket.userSyncGroups = bucket.userSyncGroups.filter((g) => incomingSet.has(g));
    }

    const updateBytes =
      op.update instanceof Uint8Array ? op.update : new Uint8Array(op.update as number[]);
    bucket.updates.push(updateBytes);
    this._rawUpdatesReceived++;
    this._rawBytesReceived += updateBytes.byteLength;

    const ids = params.mutation.coalescedClientEventIds?.length
      ? [params.mutation.clientEventId, ...params.mutation.coalescedClientEventIds]
      : [params.mutation.clientEventId];
    for (const cid of ids) {
      if (!bucket.eventIds.includes(cid)) {
        bucket.eventIds.push(cid);
      }
      if (params.owner !== undefined) {
        bucket.ownersByEventId.set(cid, params.owner);
      }
    }

    if (bucket.updates.length >= this._maxBufferedUpdates) {
      void this.flushKey(key);
    } else if (!bucket.timer && this._flushIntervalMs > 0) {
      bucket.timer = setTimeout(() => {
        void this.flushKey(key);
      }, this._flushIntervalMs);
    }

    return true;
  }

  /** Merge and emit one buffered document field immediately. */
  async flushKey(key: string): Promise<boolean> {
    const bucket = this._buckets.get(key);
    if (!bucket) return false;
    this._buckets.delete(key);
    if (bucket.timer) {
      clearTimeout(bucket.timer);
      bucket.timer = null;
    }

    const merge = this.findMerger(bucket.model, bucket.field)!;
    const mergedBytes =
      bucket.updates.length === 1 ? bucket.updates[0]! : merge(bucket.updates);

    this._mergedUpdatesEmitted++;
    this._mergedBytesEmitted += mergedBytes.byteLength;

    const primaryEventId = bucket.eventIds[0]!;
    const mutation: PendingMutation = {
      localSeq: bucket.firstLocalSeq,
      clientEventId: primaryEventId,
      op: {
        op: "crdtUpdate",
        model: bucket.model,
        id: bucket.id,
        field: bucket.field,
        update: mergedBytes,
        ...(bucket.opSyncGroups ? { syncGroups: bucket.opSyncGroups } : {}),
        ...(bucket.partition !== undefined ? { partition: bucket.partition } : {}),
      },
      ...(bucket.eventIds.length > 1 ? { coalescedClientEventIds: [...bucket.eventIds] } : {}),
    };

    const p = Promise.resolve(
      this._onFlush({
        userId: bucket.userId,
        syncGroups: bucket.userSyncGroups,
        mutation,
        ownersByEventId: bucket.ownersByEventId,
        rawUpdateCount: bucket.updates.length,
      }),
    );
    this._pendingFlushes.add(p);
    try {
      await p;
    } finally {
      this._pendingFlushes.delete(p);
    }
    return true;
  }

  /** Flush all buffered CRDT keys and wait for all flush callbacks to finish. */
  async flushAll(): Promise<number> {
    const keys = Array.from(this._buckets.keys());
    await Promise.all(keys.map((k) => this.flushKey(k)));
    if (this._pendingFlushes.size > 0) {
      await Promise.all(Array.from(this._pendingFlushes));
    }
    return keys.length;
  }

  /** Cancel any armed flush timers (call on DO shutdown/test cleanup). */
  dispose(): void {
    for (const bucket of this._buckets.values()) {
      if (bucket.timer) {
        clearTimeout(bucket.timer);
        bucket.timer = null;
      }
    }
    this._buckets.clear();
  }

  private findMerger(model: string, field: string): CrdtMergeFn | undefined {
    return this._compactors[`${model}.${field}`] ?? this._compactors["*"];
  }
}

export interface DocumentCrdtRoomAttachment {
  clientId: string;
  userId: string;
  syncGroups: string[];
  binary?: boolean;
}

export interface DocumentCrdtRoomSequencer {
  commitBatch(params: CommitBatchEntry): Promise<ServerBatch>;
  commitMultiUserBatch?(entries: CommitBatchEntry[]): Promise<ServerBatch>;
}

/**
 * Dedicated per-document Durable Object controller for hot collaborative CRDT docs.
 *
 * - Relays raw CRDT updates (`crdtRelay`) and ephemeral awareness frames to all peers
 *   in the document room with 0 ms added latency.
 * - Merges typing bursts locally via `DocumentCrdtCoalescer` and flushes one collapsed
 *   CRDT delta to the Workspace Sequencer every `flushIntervalMs` (or on room empty /
 *   `maxBufferedUpdates`), offloading hot documents from the Workspace Sequencer DO.
 */
export class DocumentCrdtRoom {
  readonly documentKey: string;
  private readonly _ctx: DurableObjectStateLike;
  private readonly _sequencer: DocumentCrdtRoomSequencer;
  private readonly _sockets = new Set<HibernatableWebSocket>();
  private readonly _coalescer: DocumentCrdtCoalescer<HibernatableWebSocket>;
  public sequencerRpcCount = 0;

  constructor(
    documentKey: string,
    ctx: DurableObjectStateLike,
    sequencer: DocumentCrdtRoomSequencer,
    options: CrdtCoalescerOptions,
  ) {
    this.documentKey = documentKey;
    this._ctx = ctx;
    this._sequencer = sequencer;
    this._coalescer = new DocumentCrdtCoalescer<HibernatableWebSocket>(
      options,
      async (commit) => {
        this.sequencerRpcCount++;
        const entry: CommitBatchEntry = {
          userId: commit.userId,
          syncGroups: commit.syncGroups,
          mutations: [commit.mutation],
        };
        const res = this._sequencer.commitMultiUserBatch
          ? await this._sequencer.commitMultiUserBatch([entry])
          : await this._sequencer.commitBatch(entry);

        for (const rej of res.rejected) {
          const owner = commit.ownersByEventId.get(rej.clientEventId);
          if (!owner) continue;
          const att = this.readAttachment(owner);
          const payload = {
            type: "delta",
            batch: { events: [], rejected: [rej], headSeq: res.headSeq },
          };
          owner.send(att.binary ? encodeWire(payload) : JSON.stringify(payload));
        }
      },
    );
  }

  get stats(): CrdtCoalescerStats {
    return this._coalescer.stats;
  }

  acceptClient(ws: HibernatableWebSocket, attachment: DocumentCrdtRoomAttachment): void {
    this._ctx.acceptWebSocket?.(ws);
    ws.serializeAttachment(attachment);
    this._sockets.add(ws);
  }

  async onWebSocketClose(ws: HibernatableWebSocket): Promise<void> {
    this._sockets.delete(ws);
    const att = this.readAttachment(ws);
    const stillHere = this.allSockets().some((peer) => {
      if (peer === ws) return false;
      const p = this.readAttachment(peer);
      return p.clientId === att.clientId && p.userId === att.userId;
    });
    if (att.clientId && !stillHere) {
      this.relayToPeers(ws, att.syncGroups, {
        type: "awareness",
        frame: {
          kind: "gone",
          channel: "",
          clientId: "",
          userId: att.userId,
          connectionId: att.clientId,
          payload: new Uint8Array(0),
          timestampMs: Date.now(),
        },
      });
    }
    if (this.allSockets().length === 0) {
      await this._coalescer.flushAll();
    }
  }

  async onWebSocketMessage(
    ws: HibernatableWebSocket,
    raw: string | ArrayBuffer | Uint8Array,
  ): Promise<void> {
    const att = this.readAttachment(ws);
    let isBinary = false;
    let msg:
      | { type: "mutate"; mutations: Array<PendingMutation & { op: any }> }
      | { type: "awareness"; frame: AwarenessFrame & { payload: number[] | Uint8Array } };

    if (raw instanceof ArrayBuffer || raw instanceof Uint8Array) {
      const u8 = raw instanceof Uint8Array ? raw : new Uint8Array(raw);
      if (isSyncbaseBinary(u8)) {
        isBinary = true;
        msg = decodeWire(u8);
      } else {
        msg = JSON.parse(new TextDecoder().decode(u8));
      }
    } else {
      msg = JSON.parse(raw);
    }

    if (isBinary && !att.binary) {
      att.binary = true;
      ws.serializeAttachment(att);
    }

    if (msg.type === "awareness") {
      // Only the server reports a closed connection.
      if (msg.frame.kind === "gone") return;
      const payloadU8 =
        msg.frame.payload instanceof Uint8Array
          ? msg.frame.payload
          : new Uint8Array(msg.frame.payload);
      this.relayToPeers(ws, att.syncGroups, {
        type: "awareness",
        // Who a frame is from comes from the socket, not from what the client wrote in it.
        frame: { ...msg.frame, payload: payloadU8, userId: att.userId, connectionId: att.clientId },
      });
      return;
    }

    if (msg.type === "mutate") {
      const directMutations: PendingMutation[] = [];
      for (const rawMut of msg.mutations) {
        const mut: PendingMutation =
          rawMut.op?.op === "crdtUpdate" && !(rawMut.op.update instanceof Uint8Array)
            ? { ...rawMut, op: { ...rawMut.op, update: new Uint8Array(rawMut.op.update) } }
            : rawMut;

        if (mut.op.op === "crdtUpdate" && this._coalescer.canCoalesce(mut.op)) {
          // 1. Relay immediately to peers in the room for 0 ms collaborative feel.
          const relayFrame: CrdtRelayFrame = {
            model: mut.op.model,
            id: mut.op.id,
            field: mut.op.field,
            update: mut.op.update,
            clientId: att.clientId,
            userId: att.userId,
            syncGroups: mut.op.syncGroups,
            timestampMs: Date.now(),
          };
          this.relayToPeers(ws, mut.op.syncGroups ?? att.syncGroups, {
            type: "crdtRelay",
            frame: relayFrame,
          });
          // 2. Buffer for coalesced commit to Workspace Sequencer.
          this._coalescer.enqueue({
            userId: att.userId,
            syncGroups: att.syncGroups,
            mutation: mut,
            owner: ws,
          });
        } else {
          directMutations.push(mut);
        }
      }

      if (directMutations.length > 0) {
        this.sequencerRpcCount++;
        const entry: CommitBatchEntry = {
          userId: att.userId,
          syncGroups: att.syncGroups,
          mutations: directMutations,
        };
        const res = this._sequencer.commitMultiUserBatch
          ? await this._sequencer.commitMultiUserBatch([entry])
          : await this._sequencer.commitBatch(entry);
        for (const rej of res.rejected) {
          const payload = {
            type: "delta",
            batch: { events: [], rejected: [rej], headSeq: res.headSeq },
          };
          ws.send(att.binary ? encodeWire(payload) : JSON.stringify(payload));
        }
      }
    }
  }

  async flush(): Promise<number> {
    return this._coalescer.flushAll();
  }

  dispose(): void {
    this._coalescer.dispose();
  }

  private relayToPeers(
    sender: HibernatableWebSocket,
    allowedGroups: string[],
    payload:
      | { type: "awareness"; frame: AwarenessFrame }
      | { type: "crdtRelay"; frame: CrdtRelayFrame },
  ): void {
    const groupSet = new Set(allowedGroups);
    let cachedBin: Uint8Array | null = null;
    let cachedJson: string | null = null;

    for (const peer of this.allSockets()) {
      if (peer === sender) continue;
      const peerAtt = this.readAttachment(peer);
      if (groupSet.size > 0 && !peerAtt.syncGroups.some((g) => groupSet.has(g))) {
        continue;
      }
      if (peerAtt.binary) {
        cachedBin ??= encodeWire(payload);
        peer.send(cachedBin);
      } else {
        if (!cachedJson) {
          if (payload.type === "awareness") {
            cachedJson = JSON.stringify({
              type: "awareness",
              frame: { ...payload.frame, payload: Array.from(payload.frame.payload) },
            });
          } else {
            cachedJson = JSON.stringify({
              type: "crdtRelay",
              frame: { ...payload.frame, update: Array.from(payload.frame.update) },
            });
          }
        }
        peer.send(cachedJson);
      }
    }
  }

  private allSockets(): HibernatableWebSocket[] {
    if (this._ctx.getWebSockets) {
      return this._ctx.getWebSockets();
    }
    return Array.from(this._sockets);
  }

  private readAttachment(ws: HibernatableWebSocket): DocumentCrdtRoomAttachment {
    const raw = ws.deserializeAttachment() as DocumentCrdtRoomAttachment | null;
    return raw ?? { clientId: "", userId: "anonymous", syncGroups: [] };
  }
}
