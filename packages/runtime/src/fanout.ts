import {
  type AwarenessFrame,
  type CommittedEvent,
  type CrdtRelayFrame,
  type PartitionCursorMap,
  type PendingMutation,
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
import {
  type CrdtCoalescerOptions,
  type CrdtCoalescerStats,
  DocumentCrdtCoalescer,
} from "./crdt-coalescer.ts";
import type { CommitBatchEntry, FanoutTarget, RowEviction } from "./sequencer.ts";
import type { RequestResult } from "./commit-pipeline.ts";
import { DeltaFold } from "./pack.ts";
import { streamChange, type StreamMutation, scopeAclAllows, stampScopeOp, type ScopeAcl } from "./commit-pipeline.ts";

export interface SocketAttachment {
  streamV2?: boolean;
  readOnly?: boolean;
  scopeAuthorized?: boolean;
  clientId: string;
  userId: string;
  syncGroups: string[];
  /** Server-granted workspace-wide reads, including groups created after the handshake. */
  allSyncGroups?: boolean;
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
}

export interface FanoutCrdtCoalescingOptions extends CrdtCoalescerOptions {
  /**
   * Relay raw CRDT deltas immediately to peer sockets on this Fan-out DO for 0 ms
   * collaborative typing before the coalesced delta commits on the Sequencer (default: true).
   */
  relayPeersImmediately?: boolean;
}

export interface StreamCoalescingOptions {
  fields: string[];
  flushIntervalMs?: number;
  maxBufferedPatches?: number;
}

export interface WorkspaceFanoutOptions {
  scope?: {
    key: string;
    acl(): ScopeAcl;
    head(): number;
    forwardStream?(entry: CommitBatchEntry): Promise<ServerBatch>;
    relay?(frame: StreamRelayFrame): void;
    updateAcl?(acl: ScopeAcl): void;
  };
  streamCoalescing?: StreamCoalescingOptions;
  maxMutationsPerBatch?: number;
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
  /** Optional schema enabling Fan-out hot-row mirroring for offloaded bootstrap/partial reads. */
  schema?: SchemaDescriptor;
  /** The WASM module of the hot-row mirror's engine (default: loaded once, `loadDefaultWasmModule`). */
  wasm?: RustWasmModule;
  /** Optional pre-Sequencer CRDT delta coalescing + immediate peer relay. */
  crdtCoalescing?: FanoutCrdtCoalescingOptions;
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
  eventIds: Set<string>;
  resolve: (batch: ServerBatch) => void;
  reject: (err: unknown) => void;
}

interface BufferedWrite {
  streamWaiters?: HttpWaiter[];
  socket?: HibernatableWebSocket;
  ownersByEventId?: Map<string, HibernatableWebSocket>;
  httpWaiter?: HttpWaiter;
  userId: string;
  syncGroups: string[];
  mutations: PendingMutation[];
  clientSchemaVersion?: number;
}

class StreamPatchCoalescer {
  private admission = Promise.resolve();
  private disposed?: Error;
  private readonly buckets = new Map<string, { streamId: number; write: BufferedWrite; timer: ReturnType<typeof setTimeout> }>();
  private seq = 0;

  constructor(private options: StreamCoalescingOptions, private scope: NonNullable<WorkspaceFanoutOptions["scope"]>,
    private emit: (write: BufferedWrite) => void, private relay: (frame: StreamRelayFrame, sender?: HibernatableWebSocket) => void) {}

  enqueue(write: BufferedWrite, clientId: string): Promise<void> {
    // Keep barriers and timers behind any in-flight authorization.
    const admitted = this.admission.then(() => this.admit(write, clientId));
    this.admission = admitted.catch(() => {});
    return admitted;
  }

  private async admit(write: BufferedWrite, clientId: string) {
    if (this.disposed) throw this.disposed;
    const mutation = write.mutations[0]!;
    const op = mutation.op;
    if (op.op !== "patch" || op.syncGroups !== undefined || !Object.keys(op.fields).length ||
        !Object.entries(op.fields).every(([k, v]) => typeof v === "string" && this.options.fields.includes(`${op.model}.${k}`))) {
      // A command can touch any row. Put the entire preceding burst in the FIFO first.
      this.drainBuckets();
      this.emit(write);
      return;
    }
    const ids = [...new Set([mutation.clientEventId, ...mutation.coalescedClientEventIds ?? []])];
    const fields = Object.keys(op.fields).sort();
    const key = JSON.stringify([op.model, op.id, write.userId, write.syncGroups, write.clientSchemaVersion, fields]);
    for (const [other, pending] of this.buckets) {
      const prior = pending.write.mutations[0]!.op;
      if (other !== key && prior.op === "patch" && prior.model === op.model && prior.id === op.id &&
          fields.some(field => Object.hasOwn(prior.fields, field))) this.drain(other);
    }
    let bucket = this.buckets.get(key);
    let streamId: number | undefined;
    const approved = new Map<string, string>();
    const probe: StreamMutation = { ...mutation, op: { ...op, fields: { ...op.fields } },
      [streamChange]: { fields, streamId: bucket?.streamId, preview(id, values) {
        streamId = id;
        for (const field of fields) {
          const value = values[field];
          if (typeof value === "string") approved.set(field, value);
        }
      } } };
    const result = await new Promise<ServerBatch>((resolve, reject) => this.emit({ ...write, mutations: [probe],
      httpWaiter: { eventIds: new Set(ids), resolve, reject } }));
    if (this.disposed) throw this.disposed;
    if (streamId === undefined) {
      // Rejections and retries went directly to the originating socket.
      write.httpWaiter?.resolve(result);
      return;
    }
    if (!bucket) {
      const closing: StreamMutation = { ...mutation, coalescedClientEventIds: [],
        [streamChange]: { fields, streamId } };
      bucket = {
        streamId,
        timer: setTimeout(() => {
          this.admission = this.admission.then(() => { if (this.buckets.get(key) === bucket) this.drain(key); });
        }, this.options.flushIntervalMs ?? 250),
        write: { ...write, socket: undefined, httpWaiter: undefined, streamWaiters: [], ownersByEventId: new Map(),
          mutations: [closing] },
      };
      this.buckets.set(key, bucket);
    }
    const merged = bucket.write.mutations[0]!;
    // Revalidate the last original patch at commit; never feed a rewrite through the hook twice.
    merged.op = op;
    for (const id of ids) {
      merged.coalescedClientEventIds!.push(id);
      if (write.socket) bucket.write.ownersByEventId!.set(id, write.socket);
    }
    if (write.httpWaiter) bucket.write.streamWaiters!.push(write.httpWaiter);
    for (const [field, value] of approved) {
      this.relay({ scopeKey: this.scope.key, model: op.model, id: op.id, userId: write.userId, clientId,
        field, value, timestampMs: Date.now(), streamId: bucket.streamId, streamSeq: ++this.seq }, write.socket);
    }
    if (merged.coalescedClientEventIds!.length >= (this.options.maxBufferedPatches ?? 50)) this.drain(key);
  }

  private drain(key: string): void {
    const bucket = this.buckets.get(key)!;
    this.buckets.delete(key);
    clearTimeout(bucket.timer);
    this.emit(bucket.write);
  }

  flush(socket?: HibernatableWebSocket): Promise<void> {
    return this.admission = this.admission.then(() => this.drainBuckets(socket));
  }

  private drainBuckets(socket?: HibernatableWebSocket): void {
    for (const [key, b] of this.buckets) {
      if (!socket || [...b.write.ownersByEventId!.values()].includes(socket)) this.drain(key);
    }
  }

  dispose(reason: string): void {
    this.disposed = new Error(reason);
    for (const b of this.buckets.values()) {
      clearTimeout(b.timer);
      for (const w of b.write.streamWaiters!) w.reject(this.disposed);
    }
    this.buckets.clear();
  }
}

interface HotTailStream {
  coveredFromSeq: number;
  /** Last missing sequence. A live socket behind it must repair even if the next event is filtered. */
  repairThrough?: number;
  headSeq: number;
  events: CommittedEvent[];
}

/**
 * Fan-out Durable Object holding hibernated WebSockets for a workspace shard.
 *
 * Responsibilities:
 * 1. Filters incoming delta batches from Sequencer by each socket's `syncGroups`
 *    and active FNV-1a 30-bit `subscriptions`.
 * 2. Relays ephemeral awareness frames (and optional immediate `crdtRelay` deltas)
 *    between sockets without touching the Sequencer or WAL.
 * 3. Cross-user adaptive write batching: forwards mutations immediately when idle
 *    (0 ms added latency) and coalesces concurrent writes across ALL active users
 *    (both WebSocket & HTTP `submitMutations`) into a single `commitMultiUserBatch` RPC.
 * 4. Optional pre-Sequencer CRDT coalescing collapsing typing bursts 10–100x.
 * 5. Hot-tail delta & hot-row mirror offloading `/sync/delta` and hot overlays from
 *    the Sequencer DO.
 */
export class WorkspaceFanout implements FanoutTarget {
  private readonly stream?: StreamPatchCoalescer;
  private readonly scope?: WorkspaceFanoutOptions["scope"];
  private pumping?: Promise<void>;
  private readonly _ctx: Partial<DurableObjectStateLike>;
  private readonly _sequencer: SequencerRpcClient;
  private readonly _sockets = new Set<HibernatableWebSocket>();
  private readonly _adaptiveLingerMs: number;
  private readonly _maxBatchMutations: number;
  private readonly streamBatchLimit: number;
  private readonly _hotTailMaxEvents: number;
  private readonly _relayCrdtImmediately: boolean;
  private readonly _schemaVersion: number;
  private readonly _minClientSchemaVersion: number;
  private readonly _crdtCoalescer?: DocumentCrdtCoalescer<HibernatableWebSocket>;
  /**
   * The hot-row mirror: a rows-only Rust engine (no postings; it serves no queries) that folds
   * every relayed batch, opened with the first one.
   */
  private _hotRowEngine: Promise<RustEngine> | null = null;
  private _hotRowEngineReady: RustEngine | null = null;
  private readonly _hotRowSchema?: SchemaDescriptor;
  private readonly _hotRowWasm?: RustWasmModule;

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

  // Hot-tail mirror keyed by partitionId (or "" for single-sequencer workspaces).
  private readonly _hotStreams = new Map<string, HotTailStream>();
  private _hotRowMirrorWarm = false;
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
    if (options?.streamCoalescing && this.scope) {
      this.stream = new StreamPatchCoalescer(options.streamCoalescing, this.scope, write => {
        this.enqueueWrite(write);
        void this.schedulePump();
      }, (frame, sender) => {
        this.broadcastStreamRelay(frame, sender);
        this.scope?.relay?.(frame);
      });
    }
    this._sequencer = sequencer;
    this._adaptiveLingerMs = Math.max(0, options?.adaptiveLingerMs ?? 0);
    this._maxBatchMutations = Math.max(1, options?.maxBatchMutations ?? 500);
    this.streamBatchLimit = Math.max(0, options?.maxMutationsPerBatch ?? 500);
    this._hotTailMaxEvents = Math.max(0, options?.hotTailMaxEvents ?? 2000);
    this._relayCrdtImmediately = options?.crdtCoalescing?.relayPeersImmediately ?? true;
    this._schemaVersion = Math.max(1, options?.schemaVersion ?? 1);
    this._minClientSchemaVersion = Math.max(
      1,
      Math.min(this._schemaVersion, options?.minClientSchemaVersion ?? 1),
    );

    this._hotRowSchema = options?.schema;
    this._hotRowWasm = options?.wasm;

    if (options?.crdtCoalescing) {
      this._crdtCoalescer = new DocumentCrdtCoalescer<HibernatableWebSocket>(
        options.crdtCoalescing,
        async (commit) => {
          this.enqueueWrite({
            ownersByEventId: commit.ownersByEventId,
            userId: commit.userId,
            syncGroups: commit.syncGroups,
            mutations: [commit.mutation],
          });
          await this.schedulePump();
        },
      );
    }
  }

  get crdtStats(): CrdtCoalescerStats | null {
    return this._crdtCoalescer ? this._crdtCoalescer.stats : null;
  }

  acceptClient(ws: HibernatableWebSocket, initialAttachment: SocketAttachment): void {
    this._ctx.acceptWebSocket?.(ws);
    this.writeAttachment(ws, initialAttachment);
    this._sockets.add(ws);
  }

  onWebSocketClose(ws: HibernatableWebSocket): void {
    this.stream?.flush(ws);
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

  private streamOverflow(mutations: PendingMutation[]) {
    return mutations.slice(this.streamBatchLimit).flatMap(m =>
      [...new Set([m.clientEventId, ...m.coalescedClientEventIds ?? []])].map(clientEventId =>
        ({ clientEventId, reason: `batch limit exceeded (max ${this.streamBatchLimit})` })));
  }

  /**
   * Submit mutations from an HTTP endpoint (`/sync/mutate`) through this Fan-out DO's
   * cross-user coalescing write queue so HTTP writes benefit from batching too.
   */
  submitMutations(params: CommitBatchEntry): Promise<ServerBatch> {
    if (this.stream && params.mutations.length > this.streamBatchLimit) {
      const rejected = this.streamOverflow(params.mutations);
      return this.submitMutations({ ...params, mutations: params.mutations.slice(0, this.streamBatchLimit) })
        .then(batch => ({ ...batch, rejected: [...batch.rejected, ...rejected] }));
    }
    if (this.stream && params.mutations.length > 1) {
      return Promise.all(params.mutations.map(m => this.submitMutations({ ...params, mutations: [m] }))).then(parts => ({
        ...parts.at(-1)!, events: [...new Map(parts.flatMap(p => p.events).map(e => [e.seq, e])).values()],
        rejected: parts.flatMap(p => p.rejected), ackedClientEventIds: parts.flatMap(p => p.ackedClientEventIds ?? []),
      }));
    }
    if (params.mutations.length === 0) {
      return Promise.resolve({ events: [], rejected: [], headSeq: this.currentHeadSeq() });
    }
    return new Promise<ServerBatch>((resolve, reject) => {
      const eventIds = new Set<string>();
      for (const m of params.mutations) {
        eventIds.add(m.clientEventId);
        if (m.coalescedClientEventIds) {
          for (const cid of m.coalescedClientEventIds) eventIds.add(cid);
        }
      }
      const write = {
        httpWaiter: { eventIds, resolve, reject },
        userId: params.userId,
        syncGroups: params.syncGroups,
        mutations: params.mutations,
        clientSchemaVersion: params.clientSchemaVersion,
      };
      if (this.stream) {
        void this.stream.enqueue(write, "http").catch(reject);
        return;
      }
      this.enqueueWrite(write);
      void this.schedulePump();
    });
  }

  async onWebSocketMessage(
    ws: HibernatableWebSocket,
    raw: string | ArrayBuffer | Uint8Array,
  ): Promise<void> {
    const att = this.readAttachment(ws);
    let isBinaryFrame = false;
    let msg:
      | {
          type: "hello";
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
        att.streamV2 = msg.capabilities?.includes("stream_v2");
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
      if (msg.type === "hello" && (this._sequencer.getHeadSeq || this.scope)) {
        try {
          const head = this._sequencer.getHeadSeq ? await this._sequencer.getHeadSeq(att.syncGroups) : { headSeq: this.scope!.head() };
          // A broadcast or subscribe can run while the owner RPC is outstanding.
          const current = this.readAttachment(ws);
          current.lastSentSeq = Math.max(current.lastSentSeq ?? 0, head.headSeq);
          for (const [pid, n] of Object.entries(head.partitionSeqs ?? {})) {
            const seqs = current.lastSentPartitionSeqs ??= {};
            seqs[pid] = Math.max(seqs[pid] ?? 0, n);
          }
          this.writeAttachment(ws, current);
          const payload = { type: "hello_ack", ...head, ackId: msg.ackId, capabilities: ["stream_v2"] };
          ws.send(current.binary ? encodeWire(payload) : JSON.stringify(payload));
        } catch {
          ws.close(1012, "owner unavailable");
        }
      }
      // The set is in force for every event fanned out from now on: a client that fetches a
      // slice after this answer misses none of its events (RFC 0004 section 8.9).
      if (msg.type === "subscribe" && typeof msg.ackId === "number" && Number.isFinite(msg.ackId)) {
        const payload = { type: "subscribed", ackId: msg.ackId, capabilities: this._sequencer.getHeadSeq || this.scope ? ["hello_ack"] : [] };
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
        const rejected = valid.flatMap(m => [...new Set([m.clientEventId, ...m.coalescedClientEventIds ?? []])].map(clientEventId => ({ clientEventId, reason: "forbidden: read-only scope" })));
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

      const stream = this.stream;
      if (stream) {
        const rejected = this.streamOverflow(normalized);
        if (rejected.length) {
          const reply = { type: "delta", batch: { headSeq: 0, events: [], rejected } };
          ws.send(att.binary ? encodeWire(reply) : JSON.stringify(reply));
        }
        await Promise.all(normalized.slice(0, this.streamBatchLimit).map(mut => stream.enqueue({ socket: ws, userId: att.userId,
          syncGroups: att.syncGroups, mutations: [mut], clientSchemaVersion: att.schemaVersion }, att.clientId)));
        return;
      }
      if (this.scope?.forwardStream) {
        // The owner coalesces these frames. Its next barrier must reach it before this one commits.
        const batch = await this.scope.forwardStream({ userId: att.userId, syncGroups: att.syncGroups,
          mutations: normalized, clientSchemaVersion: att.schemaVersion });
        const owners = new Map<string, HibernatableWebSocket>();
        for (const m of normalized) {
          owners.set(m.clientEventId, ws);
          for (const id of m.coalescedClientEventIds ?? []) owners.set(id, ws);
        }
        this.routeBatchResults(batch, owners, []);
        return;
      }
      const directMutations: PendingMutation[] = [];
      for (const mut of normalized) {
        if (
          this._crdtCoalescer &&
          mut.op.op === "crdtUpdate" &&
          this._crdtCoalescer.canCoalesce(mut.op)
        ) {
          if (this._relayCrdtImmediately) {
            this.relayCrdtToPeers(ws, att, {
              model: mut.op.model,
              id: mut.op.id,
              field: mut.op.field,
              update: mut.op.update,
              clientId: att.clientId,
              userId: att.userId,
              syncGroups: mut.op.syncGroups,
              timestampMs: Date.now(),
            });
          }
          this._crdtCoalescer.enqueue({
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
        this.enqueueWrite({
          socket: ws,
          userId: att.userId,
          syncGroups: att.syncGroups,
          mutations: directMutations,
          clientSchemaVersion: att.schemaVersion,
        });
        await this.schedulePump();
      }
    }
  }

  /** Flush any buffered CRDT deltas immediately into the Sequencer write queue and await commit. */
  async flushCrdtBuffers(): Promise<void> {
    if (!this._crdtCoalescer) return;
    await this._crdtCoalescer.flushAll();
    if (this._writeQueue.length > 0) {
      await this.pumpWriteQueue();
    }
  }

  /** Cancel timers (adaptive linger & CRDT flush timers) cleanly. */
  dispose(reason = "owner unavailable"): void {
    this.stream?.dispose(reason);
    // Cut a linger short so its queued writes still commit and HTTP waiters settle.
    if (this._pump.status === "lingering") this._pump.wake();
    this._crdtCoalescer?.dispose();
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

  /** Called by the Sequencer DO when new events are committed. */
  async broadcastDelta(
    batch: ServerBatch,
    eventSubHashes: Record<number, number[]>,
    evictionsBySeq?: Record<number, RowEviction[]>,
  ): Promise<void> {
    if (batch.events.length === 0 && batch.durableSeq !== undefined) {
      this.broadcastDurableSeq(batch.durableSeq);
      return;
    }
    await this.recordHotTail(batch);
    const touchedPids = new Set(Object.keys(batch.partitionSeqs ?? {}));
    if (batch.partitionId) touchedPids.add(batch.partitionId);
    const isPartitioned = Boolean(batch.partitionId || batch.partitionSeqs);
    const boundary = Math.max(batch.prevSeq ?? 0, this._hotStreams.get("")?.repairThrough ?? 0);
    const boundaries = [...touchedPids].map(pid => [pid,
      Math.max(batch.prevPartitionSeqs?.[pid] ?? 0, this._hotStreams.get(pid)?.repairThrough ?? 0)] as const);

    for (const ws of this.allSockets()) {
      const att = this.readAttachment(ws);
      const matching: CommittedEvent[] = [];
      const evictedKeys: RowKey[] = [];
      const folds = new Map<string, DeltaFold>();
      for (const ev of batch.events) {
        if (att.scopeAuthorized && this.scope) {
          const acl = this.scope.acl();
          if (!scopeAclAllows(acl, att.syncGroups)) continue;
          const syncGroups = acl.public ? [] : acl.syncGroups;
          const { routes: _, ...event } = ev;
          matching.push({ ...event, syncGroups, op: stampScopeOp(ev.op, syncGroups) });
          continue;
        }
        const pid = ev.partitionId ?? batch.partitionId ?? "";
        let fold = folds.get(pid);
        if (!fold) folds.set(pid, fold = new DeltaFold(att.allSyncGroups ? undefined : att.syncGroups, 0, att));
        if (!ev.routes) {
          const eviction = evictionsBySeq?.[ev.seq]?.[0];
          const hashes = eventSubHashes[ev.seq];
          if (!eviction && att.subscriptions.length && hashes?.length && !hashes.some(h => att.subscriptions.includes(h))) continue;
          fold.push(eviction ? { ...ev, removedSyncGroups: eviction.removedFromGroups } : ev);
        } else fold.push(ev);
      }
      for (const fold of folds.values()) {
        matching.push(...fold.events);
        evictedKeys.push(...fold.evictedKeys);
      }
      // A shard may miss a visible commit and then receive only filtered events.
      // Deliver the gap on the first one: the bus won't repeat its prevSeq.
      const missing = isPartitioned
        ? boundaries.some(([pid, prev]) => prev > (att.lastSentPartitionSeqs?.[pid] ?? 0))
        : boundary > (att.lastSentSeq ?? 0);
      if (matching.length || evictedKeys.length || missing) {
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

        const outBatch: ServerBatch = {
          events: matching,
          ...(evictedKeys.length ? { evictedKeys } : {}),
          rejected: [],
          headSeq: batch.headSeq,
          ...(!isPartitioned ? { prevSeq } : {}),
          ...(prevPartitionSeqs ? { prevPartitionSeqs } : {}),
          ...(batch.partitionId ? { partitionId: batch.partitionId } : {}),
          ...(batch.partitionSeqs ? { partitionSeqs: batch.partitionSeqs } : {}),
          ...(batch.durableSeq !== undefined ? { durableSeq: batch.durableSeq } : {}),
        };
        try {
          if (att.binary) {
            ws.send(encodeWire({ type: "delta", batch: outBatch }));
          } else {
            ws.send(
              JSON.stringify({
                type: "delta",
                batch: {
                  ...outBatch,
                  events: matching.map(serializeCommittedEvent),
                },
              }),
            );
          }
        } catch {
          // A socket closing at the same moment must not stop the others hearing; it resyncs
          // when it reconnects.
          continue;
        }
      }
    }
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
          batch.subHashesBySeq ?? {},
          batch.evictionsBySeq,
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

  async flushStreamBuffers(): Promise<void> {
    await this.stream?.flush();
    await this.pumping;
  }

  broadcastStreamRelay(frame: StreamRelayFrame, sender?: HibernatableWebSocket): void {
    const msg = { type: "streamRelay", frame };
    for (const ws of this.allSockets()) {
      const att = this.readAttachment(ws);
      if (ws !== sender && att.streamV2 && att.scopeAuthorized && this.scope && scopeAclAllows(this.scope.acl(), att.syncGroups)) {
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
    const evictedKeys: RowKey[] = [];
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
      if (fold.legacy) return { hit: false };
      events.push(...fold.events);
      evictedKeys.push(...fold.evictedKeys);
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
   * `/sync/bootstrap` and `/sync/partial` can avoid hitting the Sequencer DO.
   */
  readHotRows(syncGroups: string[], model?: string): FanoutHotRowsLookupResult {
    const engine = this._hotRowEngineReady;
    if (!engine || !this._hotRowMirrorWarm) {
      return { warm: false, rows: [] };
    }
    const allowed = new Set(syncGroups);
    const rows: Array<{ key: RowKey; row: RowState }> = [];
    for (const item of engine.exportConfirmedRows(true)) {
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
          },
        });
      }
    }
    return { warm: true, rows };
  }

  /**
   * Seed the hot-tail mirror (e.g. after Fan-out DO wake) so offloaded delta reads
   * can serve immediately from `coveredFromSeq`.
   */
  seedHotTail(coveredFromSeq: number, partitionId = ""): void {
    const existing = this._hotStreams.get(partitionId);
    if (!existing) {
      this._hotStreams.set(partitionId, {
        coveredFromSeq,
        headSeq: coveredFromSeq,
        events: [],
      });
    }
  }

  private async recordHotTail(batch: ServerBatch): Promise<void> {
    // A mirror cannot confirm a speculative prefix. Repair from the owner instead.
    if (batch.durableSeq !== undefined && batch.durableSeq < batch.headSeq) {
      this._hotStreams.clear();
      this._hotRowMirrorWarm = false;
      return;
    }
    // Even a disabled mirror needs a contiguous live boundary for gap detection.
    {
      const grouped = new Map<string, CommittedEvent[]>();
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
          };
          this._hotStreams.set(pid, stream);
        }
        for (const ev of events) {
          if (ev.seq > stream.headSeq + 1) {
            stream.events.length = 0;
            stream.coveredFromSeq = ev.seq - 1;
            stream.repairThrough = ev.seq - 1;
          }
          if (ev.seq > stream.headSeq) {
            stream.events.push(ev);
            stream.headSeq = ev.seq;
          }
        }
        const batchHead =
          (pid && batch.partitionSeqs?.[pid]) || (pid === (batch.partitionId ?? "") ? batch.headSeq : 0);
        if (batchHead > stream.headSeq) {
          stream.events.length = 0;
          stream.coveredFromSeq = batchHead;
          stream.repairThrough = batchHead;
          stream.headSeq = batchHead;
        }
        if (stream.events.length > this._hotTailMaxEvents) {
          const dropCount = stream.events.length - this._hotTailMaxEvents;
          const dropped = stream.events.splice(0, dropCount);
          const lastDropped = dropped[dropped.length - 1];
          if (lastDropped && lastDropped.seq > stream.coveredFromSeq) {
            stream.coveredFromSeq = lastDropped.seq;
          }
        }
      }
    }

    if (this._hotRowSchema && batch.events.length > 0) {
      const engine = await (this._hotRowEngine ??= this.openHotRowEngine(this._hotRowSchema));
      await engine.applyServerBatch(batch);
      this._hotRowMirrorWarm = !Array.from(this._hotStreams.values()).some(s => s.repairThrough !== undefined);
    }
  }

  private async openHotRowEngine(schema: SchemaDescriptor): Promise<RustEngine> {
    const engine = new RustEngine(this._hotRowWasm ?? (await loadDefaultWasmModule()), schema);
    engine.setRowsOnly(true);
    // A mirror of rows the sequencer owns: nothing reopens it.
    engine.setUnlogged(true);
    this._hotRowEngineReady = engine;
    return engine;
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

  private relayCrdtToPeers(
    sender: HibernatableWebSocket,
    senderAtt: SocketAttachment,
    frame: CrdtRelayFrame,
  ): void {
    const groups = new Set(frame.syncGroups?.length ? frame.syncGroups : senderAtt.syncGroups);
    let cachedBin: Uint8Array | null = null;
    let cachedJson: string | null = null;

    for (const peer of this.allSockets()) {
      if (peer === sender) continue;
      const peerAtt = this.readAttachment(peer);
      if (groups.size > 0 && !peerAtt.syncGroups.some((g) => groups.has(g))) {
        continue;
      }
      if (peerAtt.binary) {
        cachedBin ??= encodeWire({ type: "crdtRelay", frame });
        peer.send(cachedBin);
      } else {
        cachedJson ??= JSON.stringify({
          type: "crdtRelay",
          frame: { ...frame, update: Array.from(frame.update) },
        });
        peer.send(cachedJson);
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
        this.pumping = this.pumpWriteQueue();
        await this.pumping;
        return;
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

        const pending = this._writeQueue.splice(0, this._writeQueue.length);
        this._queuedMutationCount = 0;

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
            for (const [i, entry] of entries.entries()) this.routeSubmission(pending[i]!, entry.requestId, res);
          } else {
            for (const [i, entry] of entries.entries()) {
              this.sequencerRpcCount++;
              this.routeSubmission(pending[i]!, entry.requestId, await this._sequencer.commitBatch(entry));
            }
          }
        } catch (err) {
          const failed = new Set<HibernatableWebSocket>();
          for (const item of pending) {
            item.httpWaiter?.reject(err);
            for (const waiter of item.streamWaiters ?? []) waiter.reject(err);
            if (item.socket) failed.add(item.socket);
            for (const socket of item.ownersByEventId?.values() ?? []) failed.add(socket);
          }
          for (const socket of failed) {
            try { socket.close(1012, "commit failed"); } catch { /* disconnected */ }
          }
        }
      }
    } finally {
      this._pump = { status: "idle" };
    }
  }

  private routeSubmission(item: BufferedWrite, requestId: string, res: ServerBatch & { requestResults?: RequestResult[] }) {
    const results = res.requestResults?.filter(r => r.requestId === requestId);
    const owners = new Map(item.ownersByEventId);
    if (item.socket) for (const m of item.mutations) {
      for (const id of [m.clientEventId, ...m.coalescedClientEventIds ?? []]) owners.set(id, item.socket);
    }
    const waiters = item.httpWaiter ? [item.httpWaiter] : item.streamWaiters ?? [];
    if (!results) return this.routeBatchResults(res, owners, waiters);
    const events = res.events.filter(e => results.some(r => r.partitionId === e.partitionId && r.seqs.includes(e.seq)));
    this.routeBatchResults({ ...res, events, rejected: results.flatMap(r => r.rejected),
      ackedClientEventIds: results.flatMap(r => r.ackedClientEventIds) }, owners, waiters);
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
    if (res.ackedClientEventIds && res.ackedClientEventIds.length > 0) {
      const acksByOwner = new Map<HibernatableWebSocket, string[]>();
      for (const cid of res.ackedClientEventIds) {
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
      const matchedEvents = res.events.filter(
        (ev) =>
          (ev.clientEventId && w.eventIds.has(ev.clientEventId)) ||
          Boolean(ev.coalescedClientEventIds?.some((cid) => w.eventIds.has(cid))),
      );
      const matchedRejected = res.rejected.filter((r) => w.eventIds.has(r.clientEventId));
      const acked = res.ackedClientEventIds?.filter(id => w.eventIds.has(id));
      if (!matchedEvents.length && (acked?.length || matchedRejected.length)) {
        w.resolve({ events: [], rejected: matchedRejected, ...(acked?.length && { ackedClientEventIds: acked }), headSeq: 0 });
        continue;
      }
      w.resolve({
        events: matchedEvents.map(({ routes: _, ...ev }) => ev),
        rejected: matchedRejected,
        ...(acked?.length && { ackedClientEventIds: acked }),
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

  private allSockets(): HibernatableWebSocket[] {
    if (this._ctx.getWebSockets) {
      return this._ctx.getWebSockets();
    }
    return Array.from(this._sockets);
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
