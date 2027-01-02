import {
  type AwarenessFrame,
  type CommittedEvent,
  type PartitionCursorMap,
  type PendingMutation,
  type Eviction,
  type RowKey,
  type RowState,
  type RustWasmModule,
  type SchemaDescriptor,
  type ServerBatch,
  type StreamRelayFrame,
  decodeWire,
  encodeWire,
  isSyncbaseBinary,
} from "@syncbase/client";
import type { DurableObjectStateLike, HibernatableWebSocket } from "./bindings.ts";
import { RustEngine } from "./rust-engine.ts";
import { loadDefaultWasmModule } from "./wasm-codec.ts";
import type { FanoutBus } from "./host-adapters.ts";
import type { CommitBatchEntry, FanoutTarget } from "./sequencer.ts";
import type { RequestResult } from "./commit-pipeline.ts";
import { approxBytes, clientEvents, DeltaFold, estimateEventBytes } from "./pack.ts";
import { resolveEffectiveGroups, validSyncGroups } from "./sync-groups.ts";
import { scopeAclAllows, stampScopeOp, type ScopeAcl } from "./commit-pipeline.ts";

export interface SocketAttachment {
  streamRelay?: boolean;
  readOnly?: boolean;
  scopeAuthorized?: boolean;
  clientId: string;
  userId: string;
  syncGroups: string[];
  /** Server-granted workspace-wide reads, including groups created after the handshake. */
  allSyncGroups?: boolean;
  /** When the user's credentials end (`AuthenticatedUser.expiresAt`). */
  expiresAt?: number;
  subscriptions: number[];
  /** True when the client speaks compact `SBW1` binary WebSocket frames. */
  binary?: boolean;
  /** Client schema version declared in the `hello` handshake or WS query string. */
  schemaVersion?: number;
  /** Highest global seq sent to this socket (used as `prevSeq` for dropped-frame gap detection). */
  lastSentSeq?: number;
  /** Highest per-partition seqs sent to this socket (used as `prevPartitionSeqs`). */
  lastSentPartitionSeqs?: PartitionCursorMap;
}

export interface SequencerRpcClient {
  getHeadSeq?(groups: string[]): Promise<import("@syncbase/client").SyncHead>;
  commitBatch(params: CommitBatchEntry): Promise<ServerBatch>;
  /**
   * Optional multi-user coalesced commit RPC. When implemented (e.g. by
   * `WorkspaceSequencer` or `PartitionedWorkspaceSequencer`), `WorkspaceFanout`
   * collapses concurrent writes from ALL active users into a single Sequencer RPC.
   */
  commitMultiUserBatch?(entries: CommitBatchEntry[]): Promise<ServerBatch>;
  /** Every partition's hot rows (`WorkspaceSequencer.readHotSnapshot`). Without it there is no hot-row mirror. */
  readHotSnapshot?(): Promise<HotSnapshot[]>;
}

/** A partition's (`""` without any) unflushed rows, whole and with tombstones, as of `headSeq`. */
export interface HotSnapshot {
  partitionId: string;
  headSeq: number;
  rows: Array<{ key: RowKey; row: RowState }>;
}

export interface WorkspaceFanoutOptions {
  scope?: {
    key: string;
    acl(): ScopeAcl;
    updateAcl?(acl: ScopeAcl): void;
  };
  /**
   * Optional adaptive linger window (ms) under sustained load:
   * - When idle, the first write still flushes immediately (0 ms added latency).
   * - Once busy, subsequent batches may linger up to `adaptiveLingerMs` (or until
   *   `maxBatchMutations` is reached) to gather more concurrent users into one RPC.
   * Default: 0 (immediate pipelined coalescing while RPC is in flight).
   */
  adaptiveLingerMs?: number;
  /** Flush the write queue early when queued mutations reach this count (default: 500). */
  maxBatchMutations?: number;
  /** Maximum committed events retained in the Fan-out hot-tail ring buffer (default: 2000). */
  hotTailMaxEvents?: number;
  /** About how many bytes of them, over all partitions (default: 2 MB). Older ones come from the sequencer. */
  hotTailMaxBytes?: number;
  /** Optional schema enabling Fan-out hot-row mirroring for offloaded bootstrap reads (needs `readHotSnapshot`). */
  schema?: SchemaDescriptor;
  /**
   * About how many bytes the hot-row mirror takes, rows and then events (default: 2 MB). Past this
   * it is dropped and read again. While the rows alone are more, the sequencer answers those reads.
   */
  hotRowsMaxBytes?: number;
  /** The WASM module of the hot-row mirror's engine (default: loaded once, `loadDefaultWasmModule`). */
  wasm?: RustWasmModule;
  /** Server schema version advertised during WebSocket handshake (default: 1). */
  schemaVersion?: number;
  /** Minimum client schema version permitted on WebSockets (default: 1). */
  minClientSchemaVersion?: number;
}

export interface FanoutDeltaLookupResult {
  hit: boolean;
  batch?: ServerBatch;
}

export interface FanoutHotRowsLookupResult {
  warm: boolean;
  rows: Array<{ key: RowKey; row: RowState }>;
}

interface HttpWaiter {
  /** The connection the writes came from, when its host answers it from the result (Cloud). */
  socket?: HibernatableWebSocket;
  eventIds: Set<string>;
  resolve: (batch: ServerBatch) => void;
  reject: (err: unknown) => void;
}

interface BufferedWrite {
  socket?: HibernatableWebSocket;
  httpWaiter?: HttpWaiter;
  userId: string;
  syncGroups: string[];
  mutations: PendingMutation[];
  clientSchemaVersion?: number;
}

interface HotTailStream {
  coveredFromSeq: number;
  /** Last missing sequence. A live socket behind it must repair even if the next event is filtered. */
  repairThrough?: number;
  headSeq: number;
  events: CommittedEvent[];
  bytes: number;
}

/**
 * Fan-out Durable Object holding hibernated WebSockets for a workspace shard.
 *
 * Responsibilities:
 * 1. Filters incoming delta batches from Sequencer by each socket's `syncGroups`
 *    and active FNV-1a 30-bit `subscriptions`.
 * 2. Relays ephemeral awareness frames between sockets without touching the Sequencer or WAL.
 * 3. Cross-user adaptive write batching: forwards mutations immediately when idle
 *    (0 ms added latency) and coalesces concurrent writes across ALL active users
 *    (both WebSocket & HTTP `submitMutations`) into a single `commitMultiUserBatch` RPC.
 * 4. Hot-tail delta & hot-row mirror offloading `/sync/delta` and hot overlays from
 *    the Sequencer DO.
 */
export class WorkspaceFanout implements FanoutTarget {
  private readonly scope?: WorkspaceFanoutOptions["scope"];
  private readonly _ctx: Partial<DurableObjectStateLike>;
  private readonly _sequencer: SequencerRpcClient;
  private readonly _sockets = new Set<HibernatableWebSocket>();
  private readonly _adaptiveLingerMs: number;
  private readonly _maxBatchMutations: number;
  private readonly _hotTailMaxEvents: number;
  private readonly _hotTailMaxBytes: number;
  private readonly _hotRowsMaxBytes: number;
  private readonly _schemaVersion: number;
  private readonly _minClientSchemaVersion: number;
  /**
   * The hot-row mirror, by partition ("" without any), so that an ID two partitions share has both
   * rows: rows-only engines (no postings; they serve no queries). The first read after a start or a
   * gap fills it from the sequencer, and relayed batches keep it up. It is dropped after
   * `hotTailMaxEvents` events or `hotRowsMaxBytes`: the sequencer has flushed most of its rows by then.
   */
  private _mirror?: HotRowMirror;
  private _mirrorFill?: Promise<void>;
  private _disposed = false;
  private readonly _hotRowSchema?: SchemaDescriptor;
  private _hotRowWasm?: RustWasmModule | Promise<RustWasmModule>;

  /**
   * Cross-user write pump:
   *
   * ```
   * idle --write--> committing --queue empty--> idle
   * committing --more writes, adaptive linger--> lingering --timer | queue full | dispose--> committing
   * ```
   * Writes arriving while `committing` wait for the running loop; a full queue
   * or `dispose()` wakes a `lingering` pump early instead of stranding it.
   */
  private _pump:
    | { status: "idle" }
    | { status: "committing" }
    | { status: "lingering"; wake: () => void } = { status: "idle" };
  private _writeQueue: BufferedWrite[] = [];
  private _queuedMutationCount = 0;
  /**
   * Connections a commit failed for. Their clients connect again and send every unconfirmed
   * write in its order, so no later write of the old connection may commit before that.
   */
  private readonly _failedSockets = new WeakSet<HibernatableWebSocket>();

  // Hot-tail mirror keyed by partitionId (or "" for single-sequencer workspaces).
  private readonly _hotStreams = new Map<string, HotTailStream>();
  // Overflow store for socket attachments that exceed Cloudflare's 2,048-byte
  // WebSocket `serializeAttachment` cap (persisted in DO SQLite when available).
  private readonly _attachmentOverflow = new Map<string, SocketAttachment>();
  private _attachmentOverflowTableReady = false;

  /** Metric: total RPCs sent to Sequencer (useful for verifying batch coalescing). */
  public sequencerRpcCount = 0;
  /** Metric: total mutations forwarded through the cross-user write queue. */
  public coalescedMutationCount = 0;

  constructor(
    ctx: Partial<DurableObjectStateLike>,
    sequencer: SequencerRpcClient,
    options?: WorkspaceFanoutOptions,
  ) {
    this._ctx = ctx;
    this.scope = options?.scope;
    this._sequencer = sequencer;
    this._adaptiveLingerMs = Math.max(0, options?.adaptiveLingerMs ?? 0);
    this._maxBatchMutations = Math.max(1, options?.maxBatchMutations ?? 500);
    this._hotTailMaxEvents = Math.max(0, options?.hotTailMaxEvents ?? 2000);
    this._hotTailMaxBytes = Math.max(0, options?.hotTailMaxBytes ?? 2 << 20);
    this._hotRowsMaxBytes = Math.max(0, options?.hotRowsMaxBytes ?? 2 << 20);
    this._schemaVersion = Math.max(1, options?.schemaVersion ?? 1);
    this._minClientSchemaVersion = Math.max(
      1,
      Math.min(this._schemaVersion, options?.minClientSchemaVersion ?? 1),
    );

    this._hotRowSchema = options?.schema;
    this._hotRowWasm = options?.wasm;
  }

  acceptClient(ws: HibernatableWebSocket, initialAttachment: SocketAttachment): void {
    this._ctx.acceptWebSocket?.(ws);
    if (!validSyncGroups(initialAttachment.syncGroups)) {
      ws.close(1008, "invalid sync groups");
      return;
    }
    this.writeAttachment(ws, initialAttachment);
    this._sockets.add(ws);
  }

  onWebSocketClose(ws: HibernatableWebSocket): void {
    this._sockets.delete(ws);
    const att = this.readAttachment(ws);
    this.deleteAttachmentOverflow(ws);
    if (!att.clientId) return;
    // A client that reconnected before the old socket was seen to close is still here.
    const others = this.allSockets().filter((peer) => peer !== ws);
    if (
      others.some((peer) => {
        const p = this.readAttachment(peer);
        return p.clientId === att.clientId && p.userId === att.userId;
      })
    ) {
      return;
    }
    this.relayAwareness(ws, att.syncGroups, {
      kind: "gone",
      channel: "",
      clientId: "",
      userId: att.userId,
      connectionId: att.clientId,
      payload: new Uint8Array(0),
      timestampMs: Date.now(),
    });
  }

  /**
   * Submit mutations from an HTTP endpoint (`/sync/mutate`) through this Fan-out DO's
   * cross-user coalescing write queue so HTTP writes benefit from batching too.
   */
  /** With `socket`, the result also acknowledges the writes whose events that connection does not get. */
  submitMutations(params: CommitBatchEntry, socket?: HibernatableWebSocket): Promise<ServerBatch> {
    if (params.mutations.length === 0) {
      return Promise.resolve({ events: [], rejected: [], headSeq: this.currentHeadSeq() });
    }
    return new Promise<ServerBatch>((resolve, reject) => {
      const eventIds = new Set(params.mutations.map(m => m.clientEventId));
      const write = {
        httpWaiter: { eventIds, resolve, reject, socket },
        userId: params.userId,
        syncGroups: params.syncGroups,
        mutations: params.mutations,
        clientSchemaVersion: params.clientSchemaVersion,
      };
      this.enqueueWrite(write);
      void this.schedulePump();
    });
  }

  async onWebSocketMessage(
    ws: HibernatableWebSocket,
    raw: string | ArrayBuffer | Uint8Array,
  ): Promise<void> {
    const att = this.readAttachment(ws);
    if (this.closeExpired(ws, att)) return;
    let isBinaryFrame = false;
    let msg:
      | {
          type: "hello";
          syncGroups?: string[];
          capabilities?: string[];
          ackId?: number;
          subscriptions?: number[];
          schemaVersion?: number;
          lastSeq?: number;
          partitionSeqs?: PartitionCursorMap;
        }
      | { type: "subscribe"; subscriptions: number[]; ackId?: number }
      | { type: "mutate"; mutations: Array<PendingMutation & { op: any }> }
      | { type: "awareness"; frame: AwarenessFrame & { payload: number[] | Uint8Array } };

    let parsed: unknown;
    try {
      if (raw instanceof ArrayBuffer || raw instanceof Uint8Array) {
        const u8 = raw instanceof Uint8Array ? raw : new Uint8Array(raw);
        if (isSyncbaseBinary(u8)) {
          isBinaryFrame = true;
          parsed = decodeWire(u8);
        } else {
          parsed = JSON.parse(new TextDecoder().decode(u8));
        }
      } else {
        parsed = JSON.parse(raw);
      }
    } catch {
      return;
    }

    if (!parsed || typeof parsed !== "object" || Array.isArray(parsed)) {
      return;
    }
    msg = parsed as typeof msg;

    if (isBinaryFrame && !att.binary) {
      att.binary = true;
      this.writeAttachment(ws, att);
    }

    if (msg.type === "hello" || msg.type === "subscribe") {
      if (Array.isArray(msg.subscriptions)) {
        const clean: number[] = [];
        for (const h of msg.subscriptions) {
          if (typeof h === "number" && Number.isFinite(h)) {
            clean.push(h >>> 0);
          }
        }
        att.subscriptions = clean;
      }
      if (msg.type === "hello") {
        if (msg.syncGroups !== undefined) {
          if (!validSyncGroups(msg.syncGroups)) {
            ws.close(1008, "invalid sync groups");
            return;
          }
          att.syncGroups = resolveEffectiveGroups(att.syncGroups, msg.syncGroups, att.allSyncGroups);
          att.allSyncGroups = false;
        }
        if (this.scope && !scopeAclAllows(this.scope.acl(), att.syncGroups)) {
          ws.close(1008, "scope revoked");
          return;
        }
        att.streamRelay = msg.capabilities?.includes("stream_relay");
        if (typeof msg.lastSeq === "number" && Number.isFinite(msg.lastSeq)) {
          att.lastSentSeq = msg.lastSeq;
        }
        if (msg.partitionSeqs && typeof msg.partitionSeqs === "object" && !Array.isArray(msg.partitionSeqs)) {
          const cleanMap: PartitionCursorMap = {};
          for (const [k, v] of Object.entries(msg.partitionSeqs)) {
            if (typeof v === "number" && Number.isFinite(v)) cleanMap[k] = v;
          }
          att.lastSentPartitionSeqs = cleanMap;
        }
      }
      if (msg.type === "hello" && typeof msg.schemaVersion === "number" && Number.isFinite(msg.schemaVersion)) {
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
      this.writeAttachment(ws, att);
      if (msg.type === "hello" && this._sequencer.getHeadSeq) {
        try {
          const groups = att.syncGroups;
          const head = await this._sequencer.getHeadSeq(groups);
          // A broadcast or subscribe can run while the owner RPC is outstanding.
          const current = this.readAttachment(ws);
          if (current.syncGroups.length !== groups.length || current.syncGroups.some((g, i) => g !== groups[i])) {
            ws.close(1012, "authorization changed");
            return;
          }
          current.lastSentSeq = Math.max(current.lastSentSeq ?? 0, head.headSeq);
          for (const [pid, n] of Object.entries(head.partitionSeqs ?? {})) {
            const seqs = current.lastSentPartitionSeqs ??= {};
            seqs[pid] = Math.max(seqs[pid] ?? 0, n);
          }
          this.writeAttachment(ws, current);
          // Which of the groups it asked for the user has: a client drops the rows of the others.
          const payload = { type: "hello_ack", ...head, ackId: msg.ackId, syncGroups: groups, capabilities: ["stream_relay"] };
          ws.send(current.binary ? encodeWire(payload) : JSON.stringify(payload));
        } catch {
          ws.close(1012, "owner unavailable");
        }
      }
      // The set is in force for every event fanned out from now on: a client that fetches a
      // slice after this answer misses none of its events (RFC 0004 section 8.9).
      if (msg.type === "subscribe" && typeof msg.ackId === "number" && Number.isFinite(msg.ackId)) {
        // Without a `hello_ack` this answers the hello.
        const payload = { type: "subscribed", ackId: msg.ackId, ...(this._sequencer.getHeadSeq ? { capabilities: ["hello_ack"] } : { capabilities: [], syncGroups: att.syncGroups }) };
        ws.send(att.binary ? encodeWire(payload) : JSON.stringify(payload));
      }
      return;
    }

    if (msg.type === "awareness") {
      if (!msg.frame || typeof msg.frame !== "object") return;
      // Only the server reports a closed connection.
      if (msg.frame.kind === "gone") return;
      const rawPayload = msg.frame.payload;
      if (!(rawPayload instanceof Uint8Array) && !Array.isArray(rawPayload)) return;
      this.relayAwareness(ws, att.syncGroups, {
        ...msg.frame,
        payload:
          rawPayload instanceof Uint8Array
            ? rawPayload
            : new Uint8Array(rawPayload),
        // Who a frame is from comes from the socket, not from what the client wrote in it.
        userId: att.userId,
        connectionId: att.clientId,
      });
      return;
    }

    if (msg.type === "mutate") {
      if (!Array.isArray(msg.mutations)) return;
      const valid = msg.mutations.filter(
        (m): m is PendingMutation & { op: any } =>
          Boolean(m) &&
          typeof m === "object" &&
          typeof m.clientEventId === "string" &&
          Boolean(m.op) &&
          typeof m.op === "object" &&
          typeof m.op.op === "string",
      );
      if (valid.length === 0) return;
      if (att.readOnly) {
        const rejected = valid.map(m => ({ clientEventId: m.clientEventId, reason: "forbidden: read-only scope" }));
        const reply = { type: "delta", batch: { headSeq: 0, events: [], rejected } };
        ws.send(att.binary ? encodeWire(reply) : JSON.stringify(reply));
        return;
      }
      const normalized = valid.map((m) => {
        if (m.op?.op === "crdtUpdate" && !(m.op.update instanceof Uint8Array)) {
          return { ...m, op: { ...m.op, update: new Uint8Array(Array.isArray(m.op.update) ? m.op.update : []) } };
        }
        return m;
      });

      this.enqueueWrite({
        socket: ws,
        userId: att.userId,
        syncGroups: att.syncGroups,
        mutations: normalized,
        clientSchemaVersion: att.schemaVersion,
      });
      await this.schedulePump();
    }
  }

  /** Cancel the adaptive linger timer cleanly. */
  dispose(): void {
    // Cut a linger short so its queued writes still commit and HTTP waiters settle.
    if (this._pump.status === "lingering") this._pump.wake();
    this._disposed = true;
    this.dropMirror();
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
        this.writeAttachment(ws, att);
        const payload = { type: "revoke", removedGroups };
        ws.send(att.binary ? encodeWire(payload) : JSON.stringify(payload));
        notified++;
      }
    }
    return notified;
  }

  /**
   * End a user's live connections: their clients drop the rows of every group they had. A scope's
   * client stays away (4403); the workspace's connects again with the groups the app asked for, and
   * `authenticate` decides which rows come back. Returns how many sockets closed.
   */
  disconnectUser(userId: string): number {
    let closed = 0;
    for (const ws of this.allSockets()) {
      const att = this.readAttachment(ws);
      if (att.userId !== userId) continue;
      const frame = this.scope
        ? { type: "scope_revoked", scopeKey: this.scope.key, reason: "access_revoked" }
        : { type: "revoke", removedGroups: "all" };
      try { ws.send(att.binary ? encodeWire(frame) : JSON.stringify(frame)); } catch { /* disconnected */ }
      try { ws.close(4403, "access_revoked"); closed++; } catch { /* disconnected */ }
      this._sockets.delete(ws);
    }
    return closed;
  }

  /** Called by the Sequencer DO when new events are committed. */
  async broadcastDelta(batch: ServerBatch): Promise<void> {
    if (batch.events.length === 0 && batch.durableSeq !== undefined) {
      this.broadcastDurableSeq(batch.durableSeq);
      return;
    }
    this.recordHotTail(batch);
    for (const part of frameParts(batch)) this.sendDelta(part);
  }

  private sendDelta(batch: ServerBatch): void {
    const touchedPids = new Set(Object.keys(batch.partitionSeqs ?? {}));
    if (batch.partitionId) touchedPids.add(batch.partitionId);
    const isPartitioned = Boolean(batch.partitionId || batch.partitionSeqs);
    const boundary = Math.max(batch.prevSeq ?? 0, this._hotStreams.get("")?.repairThrough ?? 0);
    const boundaries = [...touchedPids].map(pid => [pid,
      Math.max(batch.prevPartitionSeqs?.[pid] ?? 0, this._hotStreams.get(pid)?.repairThrough ?? 0)] as const);

    const viewOf = this.batchViews(batch);
    // Most sockets get the same frame. Only some are kept: each may have a cursor of its own.
    const frames = new Map<string, string | Uint8Array>();
    for (const ws of this.allSockets()) {
      const att = this.readAttachment(ws);
      const view = viewOf(att);
      const { events, evictedKeys } = view;
      // A shard may miss a visible commit and then receive only filtered events.
      // Deliver the gap on the first one: the bus won't repeat its prevSeq.
      const missing = isPartitioned
        ? boundaries.some(([pid, prev]) => prev > (att.lastSentPartitionSeqs?.[pid] ?? 0))
        : boundary > (att.lastSentSeq ?? 0);
      if (!events.length && !evictedKeys.length && !missing) continue;
      let prevPartitionSeqs: PartitionCursorMap | undefined;
      if (isPartitioned) {
        const prevMap = att.lastSentPartitionSeqs ?? {};
        const nextMap = { ...prevMap };
        prevPartitionSeqs = {};
        for (const [pid, prev] of boundaries) {
          prevPartitionSeqs[pid] = Math.max(prevMap[pid] ?? 0, prev);
          const nextSeq = batch.partitionSeqs?.[pid] ?? batch.headSeq;
          nextMap[pid] = Math.max(nextMap[pid] ?? 0, nextSeq);
        }
        att.lastSentPartitionSeqs = nextMap;
      }

      // `batch.prevSeq`: the sender knows the stream skipped events before this batch.
      const prevSeq = Math.max(att.lastSentSeq ?? 0, boundary);
      att.lastSentSeq = Math.max(prevSeq, batch.headSeq);
      this.writeAttachment(ws, att);

      const key = JSON.stringify([view.id, !!att.binary, prevPartitionSeqs ?? prevSeq]);
      let frame = frames.get(key);
      if (!frame) {
        const outBatch: ServerBatch = {
          events,
          ...(evictedKeys.length ? { evictedKeys } : {}),
          rejected: [],
          headSeq: batch.headSeq,
          ...(prevPartitionSeqs ? { prevPartitionSeqs } : { prevSeq }),
          ...(batch.partitionId ? { partitionId: batch.partitionId } : {}),
          ...(batch.partitionSeqs ? { partitionSeqs: batch.partitionSeqs } : {}),
          ...(batch.durableSeq !== undefined ? { durableSeq: batch.durableSeq } : {}),
        };
        frame = att.binary
          ? encodeWire({ type: "delta", batch: outBatch })
          : JSON.stringify({ type: "delta", batch: { ...outBatch, events: events.map(serializeCommittedEvent) } });
        if (frames.size < MAX_SHARED_FRAMES) frames.set(key, frame);
      }
      try {
        ws.send(frame);
      } catch {
        // A socket closing at the same moment must not stop the others hearing; it resyncs
        // when it reconnects.
      }
    }
  }

  /**
   * What each socket sees of a batch. That depends only on the socket's groups and slices that the
   * batch names, so sockets that agree on those share one view, whatever else they follow.
   */
  private batchViews(batch: ServerBatch): (att: SocketAttachment) => BatchView {
    const views = new Map<string, BatchView>();
    const view = (key: string, make: () => Omit<BatchView, "id">) => {
      let held = views.get(key);
      if (!held) views.set(key, held = { id: views.size, ...make() });
      return held;
    };
    const groups = new Set<string>();
    const hashes = new Set<number>();
    for (const { routes } of batch.events) for (const { before, after } of routes ?? []) {
      for (const side of [before, after]) {
        for (const g of side?.groups ?? []) groups.add(g);
        for (const h of side?.hashes ?? []) hashes.add(h);
      }
    }
    const scope = this.scope;
    return (att) => {
      if (att.scopeAuthorized && scope) {
        const acl = scope.acl();
        if (!scopeAclAllows(acl, att.syncGroups)) return view("none", () => ({ events: [], evictedKeys: [] }));
        const syncGroups = acl.public ? [] : acl.syncGroups;
        return view("scope", () => ({ evictedKeys: [],
          events: clientEvents(batch.events).map(ev => ({ ...ev, syncGroups, op: stampScopeOp(ev.op, syncGroups) })) }));
      }
      const seen = att.allSyncGroups ? null : att.syncGroups.filter(g => groups.has(g)).sort();
      const slices = att.subscriptions.length ? att.subscriptions.filter(h => hashes.has(h)).sort((a, b) => a - b) : null;
      return view(JSON.stringify([seen, slices]), () => {
        const folds = new Map<string, DeltaFold>();
        for (const ev of batch.events) {
          const pid = ev.partitionId ?? batch.partitionId ?? "";
          let fold = folds.get(pid);
          if (!fold) folds.set(pid, fold = new DeltaFold(att.allSyncGroups ? undefined : att.syncGroups, 0, att));
          fold.push(ev);
        }
        return { events: [...folds.values()].flatMap(fold => fold.events),
          evictedKeys: [...folds].flatMap(([pid, fold]) => fold.evictions(pid)) };
      });
    };
  }

  /**
   * Speculative relay: a watermark-only batch. Every socket hears it, with
   * `headSeq: 0` so it never moves a cursor past events still on their way.
   */
  private broadcastDurableSeq(durableSeq: number): void {
    let cachedBin: Uint8Array | null = null;
    let cachedJson: string | null = null;
    const payload = { type: "delta", batch: { events: [], rejected: [], headSeq: 0, durableSeq } };
    for (const ws of this.allSockets()) {
      try {
        if (this.readAttachment(ws).binary) {
          cachedBin ??= encodeWire(payload);
          ws.send(cachedBin);
        } else {
          cachedJson ??= JSON.stringify(payload);
          ws.send(cachedJson);
        }
      } catch {
        // A socket closing at the same moment must not stop the others hearing.
      }
    }
  }

  /**
   * Receive this workspace's committed batches from a `FanoutBus` (an owner
   * in another process) and broadcast them to the sockets held here. Returns
   * a function that detaches. A batch that fails to broadcast is dropped;
   * clients repair the gap through `prevSeq` and `/sync/delta`.
   */
  attachFanoutBus(bus: FanoutBus, workspaceKey: string): () => void {
    let tail: Promise<void> = Promise.resolve();
    /** Last seq received over the bus (`null` before the first batch). */
    let lastSeq: number | null = null;
    return bus.subscribe(workspaceKey, (message) => {
      if (this.scope && message.scopeAcl) {
        this.scope.updateAcl?.(message.scopeAcl);
        this.kickUnauthorizedSockets(this.scope.acl());
      }
      if (this.scope && message.scopeDeleted) {
        this.kickAllSockets(4410, "scope_deleted", { type: "scope_revoked", scopeKey: this.scope.key, reason: "scope_deleted" });
        return;
      }
      if (message.streamRelay) return this.broadcastStreamRelay(message.streamRelay);
      if (message.scopeAcl && !message.batch.events.length) return;
      const { batch } = message;
      const partitionId = batch.events[0]?.partitionId;
      // The first batch, or one that does not follow the previous one (a push
      // was lost, or the owner changed): sockets behind it must catch up, so
      // they are told where the stream really was before this batch.
      const skipped = batch.events.length > 0 && (lastSeq === null || batch.firstSeq !== lastSeq + 1);
      if (batch.events.length > 0) lastSeq = batch.lastSeq;
      const run = tail.then(() =>
        this.broadcastDelta(
          {
            events: batch.events,
            rejected: [],
            headSeq: batch.lastSeq,
            ...(skipped && !partitionId ? { prevSeq: batch.firstSeq - 1 } : {}),
            ...(skipped && partitionId ? { prevPartitionSeqs: { [partitionId]: batch.firstSeq - 1 } } : {}),
            ...(partitionId ? { partitionId, partitionSeqs: { [partitionId]: batch.lastSeq } } : {}),
            ...(message.durableSeq !== undefined ? { durableSeq: message.durableSeq } : {}),
          },
        ),
      );
      tail = run.catch(() => {});
      return run;
    });
  }

  /**
   * Tell every socket that has been sent less than `headSeq` that the stream
   * is at `headSeq`: the client sees a `prevSeq` gap and catches up through
   * `/sync/delta`. For a shard that just joined a stream (events committed
   * between a client's bootstrap and the shard's registration were never
   * pushed here) and to repair a lost push on a quiet workspace.
   */
  announceHead(headSeq: number): number {
    let nudged = 0;
    for (const ws of this.allSockets()) {
      const att = this.readAttachment(ws);
      if ((att.lastSentSeq ?? 0) >= headSeq) continue;
      att.lastSentSeq = headSeq;
      this.writeAttachment(ws, att);
      const payload = { type: "delta", batch: { events: [], rejected: [], headSeq: 0, prevSeq: headSeq } };
      try {
        ws.send(att.binary ? encodeWire(payload) : JSON.stringify(payload));
        nudged++;
      } catch {
        // Closing: it resyncs when it reconnects.
      }
    }
    return nudged;
  }

  broadcastStreamRelay(frame: StreamRelayFrame): void {
    const msg = { type: "streamRelay", frame };
    for (const ws of this.allSockets()) {
      const att = this.readAttachment(ws);
      if (att.streamRelay && att.scopeAuthorized && this.scope?.key === frame.scopeKey && scopeAclAllows(this.scope.acl(), att.syncGroups)) {
        try { ws.send(att.binary ? encodeWire(msg) : JSON.stringify(msg)); } catch { /* disconnected */ }
      }
    }
  }

  kickUnauthorizedSockets(acl: ScopeAcl): number {
    return this.kickAllSockets(4403, "access_revoked", { type: "scope_revoked", scopeKey: this.scope?.key, reason: "access_revoked" }, acl);
  }

  kickAllSockets(code: number, reason: string, frame?: unknown, keep?: ScopeAcl): number {
    let count = 0;
    for (const ws of this.allSockets()) {
      const att = this.readAttachment(ws);
      if (keep && scopeAclAllows(keep, att.syncGroups)) continue;
      if (frame) try { ws.send(att.binary ? encodeWire(frame) : JSON.stringify(frame)); } catch { /* disconnected */ }
      try { ws.close(code, reason); count++; } catch { /* disconnected */ }
      this._sockets.delete(ws);
    }
    return count;
  }

  /** Close every socket held here, so clients reconnect and resync (e.g. after the owner changed). */
  closeAllSockets(code = 1012, reason = "owner changed"): number {
    let closed = 0;
    for (const ws of this.allSockets()) {
      try {
        ws.close(code, reason);
        closed++;
      } catch {
        // Already closing.
      }
      this._sockets.delete(ws);
    }
    return closed;
  }

  /** Sockets currently held by this shard. */
  get socketCount(): number {
    return this.allSockets().length;
  }

  /**
   * Serve `/sync/delta` directly from this Fan-out DO's hot-tail mirror without
   * hitting the Sequencer DO whenever the requested cursor falls within the
   * mirrored ring buffer. Returns `{ hit: false }` when cold or evicted so the
   * Edge Worker can fall back cleanly to the Sequencer.
   */
  readDelta(
    afterSeq: number,
    syncGroups: string[],
    options: import("@syncbase/client").DeltaOptions = {},
  ): FanoutDeltaLookupResult {
    if (options.through || this._hotTailMaxEvents === 0 || this._hotStreams.size === 0) {
      return { hit: false };
    }

    const partitionSeqs = options.partitionSeqs && { ...options.partitionSeqs };
    const events: CommittedEvent[] = [];
    const evictedKeys: Eviction[] = [];
    let headSeq = afterSeq;
    let hasMore = false;
    for (const [pid, cursor] of Object.entries(partitionSeqs ?? { "": afterSeq })) {
      const stream = this._hotStreams.get(pid);
      if (!stream || cursor < stream.coveredFromSeq || cursor > stream.headSeq) return { hit: false };
      if (options.limit && events.length >= options.limit) { hasMore = true; break; }
      const fold = new DeltaFold(syncGroups, cursor, { subscriptions: options.subscriptions,
        limit: options.limit ? options.limit - events.length : undefined });
      for (const ev of stream.events) {
        if (fold.full) break;
        fold.push(ev);
      }
      events.push(...fold.events);
      evictedKeys.push(...fold.evictions(pid));
      headSeq = fold.lastSeq;
      if (partitionSeqs) partitionSeqs[pid] = headSeq;
      if (headSeq < stream.headSeq) { hasMore = true; break; }
    }
    if (partitionSeqs) headSeq = Math.max(0, ...Object.values(partitionSeqs));
    return {
      hit: true,
      batch: {
        events,
        rejected: [],
        headSeq,
        ...(partitionSeqs ? { partitionSeqs } : {}),
        rebootstrapRequired: false,
        hasMore,
        ...(evictedKeys.length > 0 ? { evictedKeys } : {}),
      },
    };
  }

  /**
   * Serve hot rows mirrored on this Fan-out DO (when configured with `schema`) so
   * `/sync/bootstrap` can avoid hitting the Sequencer DO.
   */
  async readHotRows(syncGroups: string[], model?: string): Promise<FanoutHotRowsLookupResult> {
    if (!this._mirror) await (this._mirrorFill ??= this.fillMirror().finally(() => { this._mirrorFill = undefined; }));
    if (!this._mirror || this._mirror.tooLarge) return { warm: false, rows: [] };
    const allowed = new Set(syncGroups);
    const rows: Array<{ key: RowKey; row: RowState }> = [];
    for (const item of [...this._mirror.parts.values()].flatMap(({ engine }) => engine.exportConfirmedRows(true))) {
      if (model && item.key.model !== model) continue;
      const isAllowed =
        item.row.syncGroups.length === 0 || item.row.syncGroups.some((g) => allowed.has(g));
      if (isAllowed) {
        rows.push(item);
      } else {
        rows.push({
          key: item.key,
          row: {
            fields: {},
            deletedAt: item.row.deletedAt,
            recreatedSeq: item.row.recreatedSeq ?? 0,
            syncGroupsSeq: item.row.syncGroupsSeq ?? 0,
            syncGroups: [...item.row.syncGroups],
            updatedSeq: item.row.updatedSeq,
            ...(item.row.partition !== undefined && { partition: item.row.partition }),
          },
        });
      }
    }
    return { warm: true, rows };
  }

  /** Start the mirror from the sequencer's rows and the events that came while they were read. */
  private async fillMirror(): Promise<void> {
    if (!this._hotRowSchema || !this._hotTailMaxEvents || !this._sequencer.readHotSnapshot) return;
    const mirror: HotRowMirror = { parts: new Map(), events: 0, bytes: 0 };
    try {
      const [wasm, snapshots] = await Promise.all([this._hotRowWasm ??= loadDefaultWasmModule(), this._sequencer.readHotSnapshot()]);
      mirror.bytes = approxBytes(snapshots);
      if (mirror.bytes > this._hotRowsMaxBytes) {
        // Not read again for each reader, but once as much has changed as it may hold.
        mirror.tooLarge = true;
        mirror.bytes = 0;
      } else for (const { partitionId, headSeq, rows } of snapshots) {
        const engine = new RustEngine(wasm, this._hotRowSchema);
        mirror.parts.set(partitionId, { engine, headSeq });
        engine.setRowsOnly(true);
        // A mirror of rows the sequencer owns: nothing reopens it.
        engine.setUnlogged(true);
        await engine.hydrateRows(rows, headSeq);
      }
    } catch {
      // The reader asks the sequencer itself, and hears what is wrong from it.
      return freeMirror(mirror);
    }
    if (this._disposed) return freeMirror(mirror);
    this._mirror = mirror;
    if (mirror.tooLarge) return;
    for (const [pid, { events, headSeq }] of this._hotStreams) this.advanceMirror(pid, events, headSeq);
  }

  /** Take a partition's events up to `headSeq`. Without one of them the mirror would show old rows as new. */
  private advanceMirror(pid: string, events: CommittedEvent[], headSeq: number): void {
    const mirror = this._mirror;
    if (!mirror) return;
    const overfull = () => mirror.events > this._hotTailMaxEvents || mirror.bytes > this._hotRowsMaxBytes;
    const count = (evs: CommittedEvent[]) => {
      mirror.events += evs.length;
      for (const ev of evs) mirror.bytes += estimateEventBytes(ev);
    };
    if (mirror.tooLarge) {
      count(events);
      if (overfull()) this.dropMirror();
      return;
    }
    const part = mirror.parts.get(pid);
    const fresh = events.filter(ev => ev.seq > (part?.headSeq ?? 0));
    if (!fresh.length && headSeq <= (part?.headSeq ?? 0)) return;
    count(fresh);
    if (!part || fresh[0]?.seq !== part.headSeq + 1 || fresh.at(-1)!.seq < headSeq || overfull()) return this.dropMirror();
    part.engine.applyCommitted({ events: fresh, rejected: [], headSeq, ...(pid ? { partitionId: pid } : {}) });
    part.headSeq = headSeq;
  }

  private dropMirror(): void {
    if (this._mirror) freeMirror(this._mirror);
    this._mirror = undefined;
  }

  private recordHotTail(batch: ServerBatch): void {
    // A mirror cannot confirm a speculative prefix. Repair from the owner instead.
    if (batch.durableSeq !== undefined && batch.durableSeq < batch.headSeq) {
      this._hotStreams.clear();
      this.dropMirror();
      return;
    }
    const grouped = new Map<string, CommittedEvent[]>();
    // Even a disabled mirror needs a contiguous live boundary for gap detection.
    {
      for (const ev of batch.events) {
        const pid = ev.partitionId ?? batch.partitionId ?? "";
        let list = grouped.get(pid);
        if (!list) {
          list = [];
          grouped.set(pid, list);
        }
        list.push(ev);
      }

      for (const pid of Object.keys(batch.partitionSeqs ?? {})) {
        if (!grouped.has(pid)) grouped.set(pid, []);
      }
      if (grouped.size === 0 && batch.headSeq > 0) {
        const pid = batch.partitionId ?? "";
        grouped.set(pid, []);
      }

      for (const [pid, events] of grouped) {
        let stream = this._hotStreams.get(pid);
        if (!stream) {
          const start = Math.max(0, (events[0]?.seq ?? 1) - 1);
          stream = {
            coveredFromSeq: start,
            headSeq: start,
            repairThrough: start || undefined,
            events: [],
            bytes: 0,
          };
          this._hotStreams.set(pid, stream);
        }
        for (const ev of events) {
          if (ev.seq > stream.headSeq + 1) {
            stream.events.length = stream.bytes = 0;
            stream.coveredFromSeq = ev.seq - 1;
            stream.repairThrough = ev.seq - 1;
          }
          if (ev.seq > stream.headSeq) {
            stream.events.push(ev);
            stream.bytes += estimateEventBytes(ev);
            stream.headSeq = ev.seq;
          }
        }
        const batchHead =
          (pid && batch.partitionSeqs?.[pid]) || (pid === (batch.partitionId ?? "") ? batch.headSeq : 0);
        if (batchHead > stream.headSeq) {
          stream.events.length = stream.bytes = 0;
          stream.coveredFromSeq = batchHead;
          stream.repairThrough = batchHead;
          stream.headSeq = batchHead;
        }
        this.advanceMirror(pid, events, stream.headSeq);
        let dropCount = Math.max(0, stream.events.length - this._hotTailMaxEvents);
        const maxBytes = this._hotTailMaxBytes / this._hotStreams.size;
        for (let i = 0; i < stream.events.length && (i < dropCount || stream.bytes > maxBytes); i++) {
          stream.bytes -= estimateEventBytes(stream.events[i]!);
          dropCount = Math.max(dropCount, i + 1);
        }
        if (dropCount) {
          const dropped = stream.events.splice(0, dropCount);
          const lastDropped = dropped[dropped.length - 1];
          if (lastDropped && lastDropped.seq > stream.coveredFromSeq) {
            stream.coveredFromSeq = lastDropped.seq;
          }
        }
      }
    }
  }

  /** Relay immediately to every other socket that shares a sync group with the sender. */
  private relayAwareness(
    sender: HibernatableWebSocket,
    senderGroupList: string[],
    frame: AwarenessFrame,
  ): void {
    const senderGroups = new Set(senderGroupList);
    let cachedBin: Uint8Array | null = null;
    let cachedJson: string | null = null;

    for (const peer of this.allSockets()) {
      if (peer === sender) continue;
      const peerAtt = this.readAttachment(peer);
      if (senderGroups.size > 0 && !peerAtt.syncGroups.some((g) => senderGroups.has(g))) {
        continue;
      }
      try {
        if (peerAtt.binary) {
          cachedBin ??= encodeWire({ type: "awareness", frame });
          peer.send(cachedBin);
        } else {
          cachedJson ??= JSON.stringify({
            type: "awareness",
            frame: { ...frame, payload: Array.from(frame.payload) },
          });
          peer.send(cachedJson);
        }
      } catch {
        // A peer that is closing at the same moment must not stop the others hearing.
      }
    }
  }

  private enqueueWrite(item: BufferedWrite): void {
    this._writeQueue.push(item);
    this._queuedMutationCount += item.mutations.length;
  }

  private async schedulePump(): Promise<void> {
    switch (this._pump.status) {
      case "idle":
        return this.pumpWriteQueue();
      case "committing":
        // The running loop picks the new writes up after its current RPC.
        return;
      case "lingering":
        if (this._queuedMutationCount >= this._maxBatchMutations) this._pump.wake();
        return;
    }
  }

  /** Wait up to `adaptiveLingerMs` for more writes; `wake()` ends the wait early. */
  private linger(): Promise<void> {
    return new Promise<void>((resolve) => {
      const wake = () => {
        clearTimeout(timer);
        if (this._pump.status === "lingering") this._pump = { status: "committing" };
        resolve();
      };
      const timer = setTimeout(wake, this._adaptiveLingerMs);
      this._pump = { status: "lingering", wake };
    });
  }

  /**
   * Cross-user adaptive pipelined group commit:
   * - Idle: flushes immediately (0 ms delay).
   * - Busy: any writes arriving from ANY user while an RPC is in flight (and optionally
   *   during `adaptiveLingerMs`) coalesce into ONE `commitMultiUserBatch` Sequencer RPC.
   */
  private async pumpWriteQueue(): Promise<void> {
    if (this._pump.status !== "idle") return;
    this._pump = { status: "committing" };
    try {
      let batchesSentThisBurst = 0;
      while (this._writeQueue.length > 0) {
        // Under sustained load, optionally linger briefly to gather more concurrent users
        // while keeping the very first write of an idle burst at 0 ms latency.
        if (
          batchesSentThisBurst > 0 &&
          this._adaptiveLingerMs > 0 &&
          this._queuedMutationCount < this._maxBatchMutations
        ) {
          await this.linger();
        }

        const pending = this._writeQueue.splice(0, this._writeQueue.length).filter((item) => {
          const socket = item.socket ?? item.httpWaiter?.socket;
          if (!socket || !this._failedSockets.has(socket)) return true;
          item.httpWaiter?.reject(new Error("an earlier write of the connection failed"));
          return false;
        });
        this._queuedMutationCount = 0;
        if (pending.length === 0) continue;

        // Keep each caller's identity and reply channel intact inside the group commit.
        const entries = pending.map(({ userId, syncGroups, mutations, clientSchemaVersion }) => {
          this.coalescedMutationCount += mutations.length;
          return { userId, syncGroups, mutations, clientSchemaVersion, requestId: crypto.randomUUID() };
        });
        batchesSentThisBurst++;
        try {
          if (this._sequencer.commitMultiUserBatch) {
            this.sequencerRpcCount++;
            const res = await this._sequencer.commitMultiUserBatch(entries);
            const own = resultsByRequest(res);
            for (const [i, entry] of entries.entries()) this.routeSubmission(pending[i]!, own(entry.requestId));
          } else {
            for (const [i, entry] of entries.entries()) {
              this.sequencerRpcCount++;
              this.routeSubmission(pending[i]!, resultsByRequest(await this._sequencer.commitBatch(entry))(entry.requestId));
            }
          }
        } catch (err) {
          for (const item of pending) {
            item.httpWaiter?.reject(err);
            const socket = item.socket ?? item.httpWaiter?.socket;
            if (!socket || this._failedSockets.has(socket)) continue;
            this._failedSockets.add(socket);
            try { socket.close(1012, "commit failed"); } catch { /* disconnected */ }
          }
        }
      }
    } finally {
      this._pump = { status: "idle" };
    }
  }

  private routeSubmission(item: BufferedWrite, res: ServerBatch) {
    const owners = new Map<string, HibernatableWebSocket>();
    if (item.socket) for (const m of item.mutations) owners.set(m.clientEventId, item.socket);
    this.routeBatchResults(res, owners, item.httpWaiter ? [item.httpWaiter] : []);
  }

  /** Whether `broadcastDelta` sends a connection nothing of an event (asked once per event, in commit order). */
  private hiddenEvents() {
    const folds = new Map<HibernatableWebSocket, Map<string, DeltaFold>>();
    return (ws: HibernatableWebSocket, ev: CommittedEvent): boolean => {
      const att = this.readAttachment(ws);
      if (att.scopeAuthorized) return !clientEvents([ev]).length;
      let own = folds.get(ws);
      if (!own) folds.set(ws, own = new Map());
      const pid = ev.partitionId ?? "";
      let fold = own.get(pid);
      if (!fold) own.set(pid, fold = new DeltaFold(att.allSyncGroups ? undefined : att.syncGroups, 0, att));
      const sent = fold.events.length;
      fold.push(ev);
      return fold.events.length === sent;
    };
  }

  private routeBatchResults(
    res: ServerBatch,
    ownerByEventId: Map<string, HibernatableWebSocket>,
    waiters: HttpWaiter[],
  ): void {
    // Route per-event rejections directly to originating WebSocket clients.
    // Use headSeq: 0 so a rejection-only reply never advances the client's sync
    // cursor past undelivered committed events.
    for (const rej of res.rejected) {
      const owner = ownerByEventId.get(rej.clientEventId);
      if (!owner) continue;
      const ownerAtt = this.readAttachment(owner);
      const payload = {
        type: "delta",
        batch: {
          events: [],
          rejected: [rej],
          headSeq: 0,
        },
      };
      try { owner.send(ownerAtt.binary ? encodeWire(payload) : JSON.stringify(payload)); } catch { /* disconnected */ }
    }

    // Route idempotent retry acknowledgements back to originating sockets so
    // pending mutations whose original broadcast was lost or rebootstrapped drain cleanly.
    // A commit its sender's filter hides from it (a command that only changed rows outside its
    // slices) has no event to confirm it either. One it does get confirms the write as its result
    // shows; an acknowledgement that overtook it would show the row as it was before the write.
    const hides = this.hiddenEvents();
    const ackedIds = new Set(res.ackedClientEventIds);
    for (const ev of res.events) {
      const id = ev.clientEventId;
      const owner = id && ownerByEventId.get(id);
      if (owner && hides(owner, ev)) ackedIds.add(id);
      else if (id) ackedIds.delete(id);
    }
    if (ackedIds.size > 0) {
      const acksByOwner = new Map<HibernatableWebSocket, string[]>();
      for (const cid of ackedIds) {
        const owner = ownerByEventId.get(cid);
        if (!owner) continue;
        let list = acksByOwner.get(owner);
        if (!list) {
          list = [];
          acksByOwner.set(owner, list);
        }
        list.push(cid);
      }
      for (const [owner, cids] of acksByOwner) {
        const ownerAtt = this.readAttachment(owner);
        const payload = {
          type: "delta",
          batch: {
            events: [],
            rejected: [],
            ackedClientEventIds: cids,
            headSeq: 0,
          },
        };
        try { owner.send(ownerAtt.binary ? encodeWire(payload) : JSON.stringify(payload)); } catch { /* disconnected */ }
      }
    }

    // Resolve any HTTP `/sync/mutate` callers waiting on their slice of the coalesced batch.
    for (const w of waiters) {
      const matchedRejected = res.rejected.filter((r) => w.eventIds.has(r.clientEventId));
      const acked = res.ackedClientEventIds?.filter(id => w.eventIds.has(id)) ?? [];
      // What a command wrote reaches its caller through the filtered stream only.
      const matchedEvents = res.events.filter(({ clientEventId: id }) => id && w.eventIds.has(id) && !acked.includes(id));
      if (w.socket) for (const ev of matchedEvents) if (hides(w.socket, ev)) acked.push(ev.clientEventId!);
      if (!matchedEvents.length && (acked.length || matchedRejected.length)) {
        w.resolve({ events: [], rejected: matchedRejected, ...(acked.length && { ackedClientEventIds: acked }), headSeq: 0 });
        continue;
      }
      w.resolve({
        events: matchedEvents.map(({ routes: _, ...ev }) => ev),
        rejected: matchedRejected,
        ...(acked.length && { ackedClientEventIds: acked }),
        headSeq: res.headSeq,
        ...(res.partitionId ? { partitionId: res.partitionId } : {}),
        ...(res.partitionSeqs ? { partitionSeqs: res.partitionSeqs } : {}),
        ...(res.durableSeq !== undefined ? { durableSeq: res.durableSeq } : {}),
      });
    }
  }

  private currentHeadSeq(): number {
    let max = 0;
    for (const s of this._hotStreams.values()) {
      if (s.headSeq > max) max = s.headSeq;
    }
    return max;
  }

  /** The sockets whose users may still hear from this workspace. */
  private allSockets(): HibernatableWebSocket[] {
    const sockets = this._ctx.getWebSockets?.() ?? Array.from(this._sockets);
    return sockets.filter((ws) => !this.closeExpired(ws, this.readAttachment(ws)));
  }

  /** Checked before every frame in either direction, so an idle socket needs no timer and can hibernate. */
  private closeExpired(ws: HibernatableWebSocket, att: SocketAttachment): boolean {
    if (att.expiresAt === undefined || att.expiresAt > Date.now()) return false;
    try { ws.close(4401, "token expired"); } catch { /* already closing */ }
    this._sockets.delete(ws);
    return true;
  }

  private ensureOverflowTable(): void {
    const sql = this._ctx?.storage?.sql;
    if (!sql || this._attachmentOverflowTableReady) return;
    sql.exec("CREATE TABLE IF NOT EXISTS sb_ws_attachments (k TEXT PRIMARY KEY, json TEXT NOT NULL)");
    this._attachmentOverflowTableReady = true;
  }

  private overflowKeyOf(ws: HibernatableWebSocket): string | null {
    const raw = ws.deserializeAttachment() as { __sbOverflow?: unknown } | null;
    return raw && typeof raw === "object" && typeof raw.__sbOverflow === "string"
      ? raw.__sbOverflow
      : null;
  }

  private writeAttachment(ws: HibernatableWebSocket, att: SocketAttachment): void {
    const prevKey = this.overflowKeyOf(ws);
    try {
      ws.serializeAttachment(att);
      if (prevKey) this.clearOverflowKey(prevKey);
      return;
    } catch {
      // Attachment exceeded Cloudflare's 2,048-byte `serializeAttachment` cap:
      // store the full attachment in DO SQLite (hibernation-safe) and keep a tiny pointer on the socket.
    }
    const key = prevKey ?? `${att.clientId || "ws"}:${crypto.randomUUID()}`;
    const copy: SocketAttachment = {
      ...att,
      syncGroups: [...att.syncGroups],
      subscriptions: [...att.subscriptions],
      ...(att.lastSentPartitionSeqs ? { lastSentPartitionSeqs: { ...att.lastSentPartitionSeqs } } : {}),
    };
    this._attachmentOverflow.set(key, copy);
    const sql = this._ctx?.storage?.sql;
    if (sql) {
      this.ensureOverflowTable();
      sql.exec(
        "INSERT OR REPLACE INTO sb_ws_attachments (k, json) VALUES (?, ?)",
        key,
        JSON.stringify(copy),
      );
    }
    ws.serializeAttachment({ __sbOverflow: key });
  }

  private clearOverflowKey(key: string): void {
    this._attachmentOverflow.delete(key);
    const sql = this._ctx?.storage?.sql;
    if (sql) {
      this.ensureOverflowTable();
      sql.exec("DELETE FROM sb_ws_attachments WHERE k = ?", key);
    }
  }

  private deleteAttachmentOverflow(ws: HibernatableWebSocket): void {
    const key = this.overflowKeyOf(ws);
    if (key) this.clearOverflowKey(key);
  }

  private readAttachment(ws: HibernatableWebSocket): SocketAttachment {
    const raw = ws.deserializeAttachment() as (SocketAttachment & { __sbOverflow?: string }) | null;
    if (raw && typeof raw === "object" && typeof raw.__sbOverflow === "string") {
      const cached = this._attachmentOverflow.get(raw.__sbOverflow);
      if (cached) return cached;
      const sql = this._ctx?.storage?.sql;
      if (sql) {
        this.ensureOverflowTable();
        const row = sql
          .exec<{ json: string }>("SELECT json FROM sb_ws_attachments WHERE k = ?", raw.__sbOverflow)
          .toArray()[0];
        if (row) {
          try {
            const parsed = JSON.parse(row.json) as SocketAttachment;
            this._attachmentOverflow.set(raw.__sbOverflow, parsed);
            return parsed;
          } catch {
            // Fall through to default empty attachment.
          }
        }
      }
    }
    return (
      (raw && !raw.__sbOverflow ? raw : null) ?? {
        clientId: "",
        userId: "anonymous",
        syncGroups: [],
        subscriptions: [],
      }
    );
  }
}

/** Events a live frame carries at most, as in the native servers. */
const MAX_FRAME_EVENTS = 500;
const MAX_SHARED_FRAMES = 64;

interface HotRowMirror {
  parts: Map<string, { engine: RustEngine; headSeq: number }>;
  /** What it took since it was filled. */
  events: number;
  bytes: number;
  /** The sequencer's rows did not fit: there are no `parts`. */
  tooLarge?: boolean;
}

interface BatchView { id: number; events: CommittedEvent[]; evictedKeys: Eviction[] }

/** A commit group in frames of a bounded size, each up to the last of its own events. */
function frameParts(batch: ServerBatch): ServerBatch[] {
  const parts: ServerBatch[] = [];
  let from = 0;
  for (; batch.events.length - from > MAX_FRAME_EVENTS; from += MAX_FRAME_EVENTS) {
    const events = batch.events.slice(from, from + MAX_FRAME_EVENTS);
    const partitionSeqs: PartitionCursorMap = {};
    for (const ev of events) {
      const pid = ev.partitionId ?? batch.partitionId;
      if (pid) partitionSeqs[pid] = Math.max(partitionSeqs[pid] ?? 0, ev.seq);
    }
    parts.push({ ...batch, events, headSeq: events.reduce((max, ev) => Math.max(max, ev.seq), 0),
      ...(batch.partitionId || batch.partitionSeqs ? { partitionSeqs } : {}) });
  }
  parts.push(from ? { ...batch, events: batch.events.slice(from) } : batch);
  return parts;
}

/** The part of a group commit's result that is each request's own: all of it without `requestResults`. */
function resultsByRequest(res: ServerBatch & { requestResults?: RequestResult[] }): (requestId: string) => ServerBatch {
  if (!res.requestResults) return () => res;
  const own = new Map<string, ServerBatch & { ackedClientEventIds: string[] }>();
  const of = (requestId: string) => {
    let batch = own.get(requestId);
    if (!batch) own.set(requestId, batch = { ...res, events: [], rejected: [], ackedClientEventIds: [] });
    return batch;
  };
  const owners = new Map<string | undefined, Map<number, string>>();
  for (const { requestId, partitionId, seqs, rejected, ackedClientEventIds } of res.requestResults) {
    const batch = of(requestId);
    batch.rejected.push(...rejected);
    batch.ackedClientEventIds.push(...ackedClientEventIds);
    let bySeq = owners.get(partitionId);
    if (!bySeq) owners.set(partitionId, bySeq = new Map());
    for (const seq of seqs) bySeq.set(seq, requestId);
  }
  for (const ev of res.events) {
    const requestId = owners.get(ev.partitionId)?.get(ev.seq);
    if (requestId !== undefined) of(requestId).events.push(ev);
  }
  return of;
}

/** Its memory is the engines', which no garbage collection gives back. */
function freeMirror({ parts }: HotRowMirror): void {
  for (const { engine } of parts.values()) engine.free();
}

function serializeOpForJson(op: CommittedEvent["op"]): unknown {
  if (op.op === "crdtUpdate") {
    return { ...op, update: Array.from(op.update) };
  }
  if (op.op === "crdtCheckpoint") {
    return { ...op, checkpoint: Array.from(op.checkpoint) };
  }
  if (op.op === "batch") {
    return { ...op, ops: op.ops.map(serializeOpForJson) };
  }
  return op;
}

function serializeCommittedEvent(ev: ServerBatch["events"][number]): unknown {
  return { ...ev, op: serializeOpForJson(ev.op) };
}
