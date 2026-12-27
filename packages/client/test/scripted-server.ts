/**
 * A scripted sync server for host tests (RFC 0004 Phase 2b): the server's
 * state is a Rust engine of its own; a test decides when writes it received
 * are committed or rejected, when batches are delivered or dropped (a
 * sequence gap), when the connection drops, when the log is trimmed (a
 * rebootstrap), and whether the workspace is partitioned (per-partition
 * cursors).
 *
 * `transport()` is the `SyncTransport` of one host: bootstrap, catch-up
 * deltas (paged), partial loads, live batches and rejects, acknowledgements of
 * writes it already committed. Catch-ups and live batches carry what the
 * client's sync groups and its subscriptions let through, by the runtime's
 * own filter (`DeltaFold`).
 */
import {
  type AnswerHead,
  type BootstrapResult,
  type CommandDefinition,
  type CommittedEvent,
  type ConnectionState,
  type MutationOp,
  type OpfsDirectoryHandleLike,
  type OpfsFileHandleLike,
  type PartialLoadRequest,
  type PartialLoadResult,
  type PartitionCursorMap,
  type PendingMutation,
  type RowKey,
  type RowState,
  type SyncHead,
  type RustWasmEngineInstance,
  type RustWasmModule,
  type SchemaDescriptor,
  type SyncGroups,
  type ServerBatch,
  type SyncTransport,
  commandApply,
  decodeRow,
  decodeRows,
  isRowDeleted,
  opToRustJson,
} from "../src/index.ts";
import { queryResultFromFrame } from "../src/engine-binding.ts";
import { fromWireAggregateResult, toWireQuerySpec, type AggregateResult, type QueryResult, type QuerySpec, type WireAggregateResult } from "../src/query-types.ts";
import { buildFullRowSyncOp, computeRowSubHashes } from "../../runtime/src/commit-pipeline.ts";
import { DeltaFold } from "../../runtime/src/pack.ts";

const visibleTo = (groups: readonly string[], allowed: ReadonlySet<string>) => groups.length === 0 || groups.some((g) => allowed.has(g));

export class ScriptedServer {
  readonly engine: RustWasmEngineInstance;
  seq = 0;
  readonly log: CommittedEvent[] = [];
  /** The row each event of `log` names, after it (`null`: deleted). */
  readonly rowAfter: Array<RowState | null> = [];
  /** Catch-up below this seq is gone: a client behind it must bootstrap again. */
  trimmedBelow = 0;
  /** Committed client event ids -> seq (dedup of re-sent writes). */
  readonly committed = new Map<string, number>();
  readonly rejected = new Set<string>();
  /** Writes received and not processed, in arrival order (with the groups of the connection that sent them). */
  readonly inbox: Array<PendingMutation & { senderGroups?: string[] }> = [];
  /** Every write received, with its submission count. */
  readonly submissions = new Map<string, number>();
  readonly transports = new Set<ScriptedTransport>();
  /** The groups each connection got, and what a revoke left it, in order: only these change what a client may read. */
  readonly givenGroups: string[][] = [];
  /** Partitioned workspace: partition ids (events of a row go to `partitionOf`). */
  readonly partitions: string[] | null;
  readonly partitionSeqs: PartitionCursorMap = {};
  /** Of this log: a server that starts over is another `ScriptedServer`. */
  dataId: string = crypto.randomUUID();
  get dataIds() {
    return Object.fromEntries((this.partitions ?? [""]).map((p) => [p, this.dataId + p]));
  }
  /** Fail the next connect / fetches (an outage). */
  down = false;
  /** The sync groups the user has (`null`: it may read every group). */
  access: Set<string> | null;
  /** Answer a hello as a server that cannot read its head does (Syncbase Cloud). */
  headless = false;
  private readonly commands = new Map<string, CommandDefinition<any>>();

  /**
   * A command expanded against the server's rows, as the runtime's commit pipeline does (its
   * events carry primitive ops: a client with part of the rows never re-runs a command); null
   * when it produces nothing (rejected).
   */
  private expand(op: MutationOp): MutationOp | null {
    if (op.op !== "command") return op;
    const def = this.commands.get(op.name);
    if (!def) return null;
    const bytes = this.engine.get(op.model, op.id);
    const ops = def.apply({ model: op.model, id: op.id, current: bytes ? decodeRow(bytes) : null, payload: op.payload });
    // Like the partition router, reject a command spanning two owners.
    if (ops.length === 0 || ops.some(o => this.partitionOf(o) !== this.partitionOf(op))) return null;
    const groups = (op as { syncGroups?: string[] }).syncGroups;
    if (ops.length === 1) {
      const one = ops[0]! as MutationOp & { syncGroups?: string[] };
      return groups && groups.length > 0 && !(one.syncGroups && one.syncGroups.length > 0) ? ({ ...one, syncGroups: groups } as MutationOp) : one;
    }
    return { op: "batch", model: op.model, id: op.id, ops, ...(groups && groups.length > 0 ? { syncGroups: groups } : {}) } as MutationOp;
  }

  constructor(
    wasm: RustWasmModule,
    readonly schema: SchemaDescriptor,
    commands: ReadonlyArray<CommandDefinition<any>> = [],
    opts: { partitions?: string[]; access?: string[] } = {},
  ) {
    this.access = opts.access ? new Set(opts.access) : null;
    this.engine = new wasm.WasmEngine(JSON.stringify(schema));
    for (const c of commands) {
      this.engine.registerCommand!(c.name, commandApply(c));
      this.commands.set(c.name, c);
    }
    this.partitions = opts.partitions ?? null;
    for (const p of this.partitions ?? []) this.partitionSeqs[p] = 0;
  }

  /** What happens before the server authorizes one of its next HTTP answers, `answers` answers from now. */
  readonly between: Array<{ answers: number; run: () => void }> = [];
  /** A group the next HTTP answer is given without, though the user has it. */
  lapse: string | null = null;

  /** The groups one HTTP answer covers. */
  private authorize(groups: SyncGroups): string[] {
    for (const b of this.between.splice(0)) {
      if (b.answers-- > 0) this.between.push(b);
      else b.run();
    }
    const given = this.given(groups).filter((g) => g !== this.lapse);
    this.lapse = null;
    return given;
  }

  /** Every answer says which groups it covers. */
  private covers(asked: SyncGroups, given: string[]): { syncGroups?: string[] } {
    return this.access || asked === "all" ? { syncGroups: given } : {};
  }

  /** Those of `groups` the user has. */
  given(groups: SyncGroups): string[] {
    if (groups === "all") return [...this.access ?? new Set(this.live().flatMap((r) => r.row.syncGroups))].sort();
    return groups.filter((g) => !this.access || this.access.has(g));
  }

  /** What of the log a client gets that asked for `asked` and was given `given`. */
  fold(asked: SyncGroups, given: string[], options: { subscriptions?: number[]; limit?: number }): DeltaFold {
    return new DeltaFold(asked === "all" && !this.access ? undefined : given, 0, options);
  }

  /** `schema`: of the app's build that connects (it may lack a model, or hold one partially that the server's schema has whole). */
  transport(schema = this.schema): ScriptedTransport {
    const t = new ScriptedTransport(this, schema);
    this.transports.add(t);
    return t;
  }

  row(key: RowKey): RowState | null {
    const b = this.engine.get(key.model, key.id);
    return b ? decodeRow(b) : null;
  }

  /** The live rows as of the last commit. */
  private live(): Array<{ key: RowKey; row: RowState }> {
    return (this._live ??= decodeRows(this.engine.exportConfirmedRows!(false)).filter((r) => !isRowDeleted(r.row)));
  }
  private _live: Array<{ key: RowKey; row: RowState }> | null = null;

  /** Ids of the live rows of `model`. */
  rowIds(model: string): string[] {
    return this.live()
      .filter((r) => r.key.model === model)
      .map((r) => r.key.id);
  }

  /** A scalar field of a row as the server has it. */
  field(model: string, id: string, name: string): unknown {
    const f = this.row({ model, id })?.fields[name];
    return f?.kind === "scalar" ? f.value : undefined;
  }

  /** Live rows visible to `groups`. */
  rows(groups: readonly string[]): Array<{ key: RowKey; row: RowState }> {
    const allowed = new Set(groups);
    return this.live().filter((r) => visibleTo(r.row.syncGroups, allowed));
  }

  partitionOf(key: RowKey): string | undefined {
    if (!this.partitions) return undefined;
    const k = `${key.model}\u0000${key.id}`;
    let h = 0;
    for (const c of k) h = (h * 31 + c.charCodeAt(0)) >>> 0;
    return this.partitions[h % this.partitions.length]!;
  }

  /** Commit events (another client's writes, or received ones) and deliver them live. */
  commit(ops: Array<Pick<CommittedEvent, "op"> & { clientEventId?: string | null }>): ServerBatch[] {
    const batches: ServerBatch[] = [];
    const events: CommittedEvent[] = [];
    for (const { op: written, clientEventId } of ops) {
      const op = this.expand(written);
      if (!op) continue;
      const pid = this.partitionOf(op);
      const seq = pid ? ++this.partitionSeqs[pid]! : ++this.seq;
      const prims = op.op === "batch" ? op.ops : [op];
      const rows = new Map(prims.map((o) => [`${o.model}\u0000${o.id}`, { key: { model: o.model, id: o.id }, prev: this.row(o) }]));
      this._live = null;
      this.engine.applyServerBatch(
        JSON.stringify({ events: [{ seq, partitionId: pid, clientEventId: clientEventId ?? null, op: opToRustJson(op) }],
          rejected: [], headSeq: seq, partitionSeqs: pid ? { [pid]: seq } : undefined }),
      );
      const ev = this.route({ seq, clientEventId: clientEventId ?? null, op, ...(pid ? { partitionId: pid } : {}) }, prims, [...rows.values()]);
      if (clientEventId) this.committed.set(clientEventId, seq);
      this.log.push(ev);
      const row = this.row(op);
      this.rowAfter.push(row && !isRowDeleted(row) ? row : null);
      events.push(ev);
    }
    // One commit call is one batch per connection (as a sequencer flushes a group of writes).
    for (const t of this.transports) {
      const b = t.batchFor(events);
      if (b) batches.push(b);
    }
    return batches;
  }

  /**
   * The event with the groups and subscriptions of each row it changed, before and after, as the
   * runtime's commit pipeline records them (`finishEvent`): a row that gained a group goes out whole.
   */
  private route(ev: CommittedEvent, prims: MutationOp[], rows: Array<{ key: RowKey; prev: RowState | null }>): CommittedEvent {
    const routes: NonNullable<CommittedEvent["routes"]> = [];
    const ops: MutationOp[] = [];
    let syncGroups: string[] | undefined;
    for (const { key: { model, id }, prev } of rows) {
      const raw = this.row({ model, id });
      const live = raw && !isRowDeleted(raw) ? raw : null;
      const hashes = (row: RowState | null) => computeRowSubHashes(this.schema, model, id, row);
      const before = prev && !isRowDeleted(prev) ? { groups: prev.syncGroups, hashes: hashes(prev) } : null;
      const groups = live?.syncGroups ?? before?.groups ?? raw?.syncGroups ?? [];
      const after = { groups, hashes: hashes(live ?? prev) };
      const full = live && prev ? buildFullRowSyncOp(model, id, live, groups, "put")! : null;
      const gained = full && (!before || (before.groups.length > 0 && (groups.length === 0 || groups.some((g) => !before.groups.includes(g)))));
      routes.push({ model, id, before, after, ...(full && !gained && after.hashes.some((h) => !before!.hashes.includes(h)) && { full }) });
      const own = model === ev.op.model && id === ev.op.id;
      if (own && groups.length > 0) syncGroups = groups;
      if (gained) {
        ops.push(...(full.op === "batch" ? full.ops : [full]));
        // An empty group list on a put keeps the old groups.
        if (groups.length === 0 && prev!.syncGroups.length > 0) ops.push({ op: "patch", model, id, fields: {}, syncGroups: [] });
        continue;
      }
      for (const op of prims) {
        if (op.model !== model || op.id !== id) continue;
        ops.push(!own && groups.length > 0 && op.syncGroups === undefined ? { ...op, syncGroups: [...groups] } : op);
      }
    }
    const op = ev.op.op !== "batch" && ops.length === 1 ? ops[0]! : { op: "batch" as const, model: ev.op.model, id: ev.op.id, ops, ...(syncGroups && { syncGroups }) };
    return { ...ev, op, routes, ...(syncGroups && { syncGroups: [...syncGroups] }) };
  }

  /** Process received writes: commit (or reject, by `decide`) each in order; re-sent ones are acknowledged. */
  process(decide: (m: PendingMutation) => "commit" | "reject" | "keep" = () => "commit", limit = Infinity): void {
    const todo = this.inbox.splice(0, limit);
    const rest = this.inbox.splice(0);
    for (const m of todo) {
      if (this.committed.has(m.clientEventId)) {
        for (const t of this.transports) t.ack(m.clientEventId);
        continue;
      }
      if (this.rejected.has(m.clientEventId)) {
        for (const t of this.transports) t.reject(m.clientEventId, "denied");
        continue;
      }
      const d = this.authorized(m) && this.expand(m.op) ? decide(m) : "reject";
      if (d === "keep") {
        this.inbox.push(m);
        continue;
      }
      if (d === "reject") {
        this.rejected.add(m.clientEventId);
        for (const t of this.transports) t.reject(m.clientEventId, "denied");
        continue;
      }
      this.commit([{ op: m.op, clientEventId: m.clientEventId }]);
    }
    this.inbox.push(...rest);
  }

  receive(m: PendingMutation[], senderGroups: string[]): void {
    for (const x of m) {
      this.submissions.set(x.clientEventId, (this.submissions.get(x.clientEventId) ?? 0) + 1);
      this.inbox.push({ ...x, senderGroups: [...senderGroups] });
    }
  }

  /** Whether a write lands in groups its sender may write (a write into another group is rejected). */
  private authorized(m: PendingMutation & { senderGroups?: string[] }): boolean {
    const allowed = new Set(m.senderGroups ?? []);
    const op = m.op as MutationOp & { syncGroups?: string[] };
    // The groups the row ends up in (a put without groups keeps the row's, the engine's rule).
    const own = op.syncGroups && (op.op !== "put" || op.syncGroups.length > 0) ? op.syncGroups : null;
    const target = own ?? this.row({ model: op.model, id: op.id })?.syncGroups ?? [];
    return visibleTo(target, allowed);
  }

  /** Catch-up after `lastSeq` (or the partition cursors) for `groups`, up to `through`. */
  delta(lastSeq: number, groups: SyncGroups, opts: { limit?: number; partitionSeqs?: PartitionCursorMap; subscriptions?: number[]; through?: SyncHead } = {}): ServerBatch {
    const given = this.authorize(groups);
    const covers = this.covers(groups, given);
    const { limit = 250, subscriptions, through } = opts;
    const fold = () => this.fold(groups, given, { subscriptions });
    if (this.partitions) {
      const cursors = opts.partitionSeqs ?? {};
      const behind = this.partitions.filter((p) => (cursors[p] ?? 0) < this.trimmedBelow && (cursors[p] ?? 0) < this.partitionSeqs[p]!);
      if (behind.length > 0) return { events: [], rejected: [], headSeq: 0, rebootstrapRequired: true, rebootstrapPartitions: behind, ...covers };
      const end = Object.fromEntries(this.partitions.map((p) => [p, Math.min(this.partitionSeqs[p]!, through ? through.partitionSeqs?.[p] ?? 0 : Infinity)]));
      const folds = new Map(this.partitions.map((p) => [p, fold()]));
      const next: PartitionCursorMap = { ...cursors };
      let left = limit;
      for (const ev of this.log) {
        const p = ev.partitionId!;
        if (ev.seq <= (cursors[p] ?? 0) || ev.seq > end[p]!) continue;
        if (left-- === 0) break;
        next[p] = ev.seq;
        folds.get(p)!.push(ev);
      }
      const hasMore = left < 0;
      if (!hasMore) for (const p of this.partitions) next[p] = Math.max(next[p] ?? 0, end[p]!);
      const evictedKeys = [...folds].flatMap(([p, f]) => f.evictions(p));
      return { events: [...folds.values()].flatMap((f) => f.events), rejected: [], headSeq: 0, partitionSeqs: next, hasMore, ...covers, ...(evictedKeys.length > 0 && { evictedKeys }) };
    }
    if (lastSeq < this.trimmedBelow) return { events: [], rejected: [], headSeq: this.seq, rebootstrapRequired: true, ...covers };
    const end = Math.min(this.seq, through?.headSeq ?? Infinity);
    const page = this.log.filter((ev) => ev.seq > lastSeq && ev.seq <= end).slice(0, limit + 1);
    const hasMore = page.length > limit;
    if (hasMore) page.pop();
    const f = fold();
    for (const ev of page) f.push(ev);
    const evictedKeys = f.evictions();
    return { events: f.events, rejected: [], headSeq: hasMore ? page.at(-1)!.seq : end, hasMore, ...covers, ...(evictedKeys.length > 0 && { evictedKeys }) };
  }

  bootstrap(groups: SyncGroups, schema = this.schema): BootstrapResult {
    const given = this.authorize(groups);
    const rows = this.rows(given).filter((r) => schema.models[r.key.model]?.loadStrategy === "instant");
    const { dataIds } = this;
    const syncGroups = this.covers(groups, given);
    if (this.partitions) return { rows, headSeq: 0, partitionSeqs: { ...this.partitionSeqs }, dataIds, ...syncGroups };
    return { rows, headSeq: this.seq, dataIds, ...syncGroups };
  }

  /** One answer to several requests, as `POST /sync/partial/batch` gives it. */
  partials(reqs: PartialLoadRequest[]): PartialLoadResult[] {
    const given = this.authorize(reqs[0]?.syncGroups ?? []);
    return reqs.map((r) => this.partial(r, given));
  }

  partial(req: PartialLoadRequest, given = this.authorize(req.syncGroups)): PartialLoadResult {
    const covers = this.covers(req.syncGroups, given);
    const rows = this.rows(given).filter((r) => {
      if (r.key.model !== req.model) return false;
      if (req.indexName === "id") return r.key.id === req.keyValue;
      const f = r.row.fields[req.indexName];
      return f?.kind === "scalar" && String(f.value) === req.keyValue;
    });
    if (this.partitions) return { rows, firstSeq: 0, partitionSeqs: { ...this.partitionSeqs }, ...covers };
    return { rows, firstSeq: this.seq, ...covers };
  }

  /** The groups `POST /sync/query` and `/sync/aggregate` answer for, as the engine's filter and as the answer names them. */
  queryGroups(groups: SyncGroups): { filter: string; head: SyncHead & { syncGroups?: string[] } } {
    const given = this.authorize(groups);
    return {
      filter: JSON.stringify({ syncGroups: given, subscriptions: [] }),
      head: { headSeq: this.seq, ...(this.partitions && { partitionSeqs: { ...this.partitionSeqs } }), ...this.covers(groups, given) },
    };
  }
}

type Listener<T> = (v: T) => void;
type ConnectParams = Pick<Parameters<SyncTransport["connect"]>[0], "syncGroups" | "lastSeq" | "partitionSeqs" | "subscriptions" | "repair" | "drained">;

/** One host's connection to the scripted server. */
export class ScriptedTransport implements SyncTransport {
  connected = false;
  groups: string[] = [];
  /** The server sends only what this set names (all of it when empty). */
  subscriptions: number[] = [];
  /** Drop the next live batch (the client sees a sequence gap with the one after). */
  dropNext = 0;
  /**
   * A batch was dropped and the client has not fetched a catch-up or bootstrap since: it is
   * behind until it sees the gap (on a partitioned workspace, with the next batch of that partition).
   */
  gapOpen = false;
  /** Batches not delivered yet (held), in order. */
  readonly held: ServerBatch[] = [];
  holding = false;
  /** Last seq (or partition cursors) delivered live on this connection. */
  private lastSent = 0;
  private lastSentP: PartitionCursorMap = {};
  private everConnected = false;
  /** The client's current connection (0: it closed it, so nothing reconnects until it connects again). */
  private attempt = 0;
  private attempts = 0;
  readonly batches = new Set<Listener<ServerBatch>>();
  readonly conn = new Set<Listener<ConnectionState>>();
  readonly revokes = new Set<Listener<SyncGroups>>();
  /** Calls made, for "no row crosses the main thread" accounting. */
  readonly calls = { bootstrap: 0, delta: 0, partial: 0, connect: 0, sent: 0, query: 0 };
  /** Hold `remoteQuery` answers until `releaseQueries` (a slow server). */
  holdQueries = false;
  private readonly heldQueries: Array<() => void> = [];

  /**
   * As `WebSocketSyncTransport`: the server answers the hello with its head and the groups the
   * user has, the client repairs up to that head, and what the server sent meanwhile follows. So
   * does every reconnect.
   */
  private params: ConnectParams | null = null;
  /** The hello was answered and the repair runs: what the server sends waits here. */
  private greeted: { socket: AbortController; buffer: ServerBatch[] } | null = null;

  constructor(readonly server: ScriptedServer, readonly schema = server.schema) {}

  private async greet(params: ConnectParams, attempt: number): Promise<void> {
    const socket = new AbortController();
    const open = (this.greeted = { socket, buffer: [] });
    this.groups = this.server.given(params.syncGroups);
    this.subscriptions = params.subscriptions;
    this.server.givenGroups.push(this.groups);
    const { headless } = this.server;
    this.lastSent = headless ? params.lastSeq : this.server.seq;
    this.lastSentP = { ...headless ? params.partitionSeqs : this.server.partitionSeqs };
    try {
      const { dataIds, partitions } = this.server;
      await params.repair?.([...this.groups], headless ? undefined : { headSeq: partitions ? 0 : this.lastSent, ...(partitions && { partitionSeqs: { ...this.lastSentP } }), dataIds }, socket.signal);
      do {
        for (const b of open.buffer.splice(0)) this.deliver(b);
        await params.drained?.(socket.signal);
      } while (open.buffer.length > 0);
      socket.signal.throwIfAborted();
      if (this.attempt !== attempt) throw new Error("connection cancelled");
    } catch (err) {
      if (this.greeted === open) this.greeted = null;
      throw err;
    }
    this.greeted = null;
    this.socket = socket;
    this.gapOpen = false;
    this.connected = true;
    this.everConnected = true;
    for (const l of this.conn) l("connected");
  }
  private socket: AbortController | null = null;

  async connect(params: ConnectParams): Promise<void> {
    this.calls.connect++;
    const attempt = (this.attempt = ++this.attempts);
    this.greeted?.socket.abort();
    await Promise.resolve();
    if (this.attempt !== attempt) throw new Error("connection cancelled");
    if (this.server.down) throw new Error("server unreachable");
    this.params = params;
    return this.greet(params, attempt);
  }

  disconnect(): void {
    this.attempt = 0;
    this.drop();
  }

  /** The server drops the connection; `restore` reopens it (a reconnect: the client catches up). */
  drop(): void {
    this.greeted?.socket.abort();
    this.greeted = null;
    if (!this.connected) return;
    this.socket?.abort();
    this.held.length = 0;
    this.connected = false;
    for (const l of this.conn) l("disconnected");
  }

  restore(): void {
    // A server that is down takes no connection (`serverDown` restores once it is up).
    if (this.connected || this.greeted || !this.everConnected || !this.attempt || this.server.down) return;
    const attempt = this.attempt;
    // A repair that failed starts over, as a socket that closed does.
    void this.greet(this.params!, attempt).catch(() => setTimeout(() => this.attempt === attempt && this.restore(), 1));
  }

  async sendMutations(m: PendingMutation[]): Promise<void> {
    if (!this.connected) return;
    this.calls.sent += m.length;
    this.server.receive(m, this.groups);
  }

  async updateSubscriptions(subscriptions: number[]): Promise<void> {
    if (this.params) this.params = { ...this.params, subscriptions };
    this.subscriptions = subscriptions;
  }

  async fetchBootstrap(groups: SyncGroups): Promise<BootstrapResult> {
    this.calls.bootstrap++;
    this.gapOpen = false;
    await Promise.resolve();
    if (this.server.down) throw new Error("server unreachable");
    return structuredClone(this.server.bootstrap(groups, this.schema));
  }

  async fetchDelta(lastSeq: number, groups: SyncGroups, opts?: Parameters<ScriptedServer["delta"]>[2]): Promise<ServerBatch> {
    this.calls.delta++;
    this.gapOpen = false;
    await Promise.resolve();
    if (this.server.down) throw new Error("server unreachable");
    return structuredClone(this.server.delta(lastSeq, groups, opts));
  }

  async fetchPartial(req: PartialLoadRequest): Promise<PartialLoadResult> {
    this.calls.partial++;
    await Promise.resolve();
    if (this.server.down) throw new Error("server unreachable");
    return structuredClone(this.server.partial(req));
  }

  async fetchPartialBatch(reqs: PartialLoadRequest[]): Promise<PartialLoadResult[]> {
    this.calls.partial++;
    await Promise.resolve();
    if (this.server.down) throw new Error("server unreachable");
    return structuredClone(this.server.partials(reqs));
  }

  /** `POST /sync/query`: the server's rows of `opts.syncGroups` (the connection's groups without). */
  async remoteQuery(spec: QuerySpec, _schemaVersion?: number, opts?: { syncGroups?: SyncGroups }): Promise<QueryResult & AnswerHead> {
    this.calls.query++;
    await Promise.resolve();
    if (this.holdQueries) await new Promise<void>((r) => this.heldQueries.push(r));
    if (this.server.down) throw new Error("server unreachable");
    const { filter, head } = this.server.queryGroups(opts?.syncGroups ?? this.groups);
    const frame = this.server.engine.query!(JSON.stringify(toWireQuerySpec(spec)), filter);
    return { ...structuredClone(queryResultFromFrame(frame)), ...head };
  }

  /** `POST /sync/aggregate`, as `remoteQuery`. */
  async remoteAggregate(spec: QuerySpec, _schemaVersion?: number, opts?: { syncGroups?: SyncGroups }): Promise<AggregateResult & AnswerHead> {
    this.calls.query++;
    await Promise.resolve();
    if (this.server.down) throw new Error("server unreachable");
    const { filter, head } = this.server.queryGroups(opts?.syncGroups ?? this.groups);
    const json = this.server.engine.aggregateJson!(JSON.stringify(toWireQuerySpec(spec)), filter);
    return { ...fromWireAggregateResult(JSON.parse(json) as WireAggregateResult), ...head };
  }

  /** Answer the held `remoteQuery` calls (as the server is now). */
  releaseQueries(): void {
    this.holdQueries = false;
    for (const r of this.heldQueries.splice(0)) r();
  }

  sendAwareness(): void {}
  onServerBatch(l: Listener<ServerBatch>) {
    this.batches.add(l);
    return () => this.batches.delete(l);
  }
  onAwareness() {
    return () => {};
  }
  onConnectionState(l: Listener<ConnectionState>) {
    this.conn.add(l);
    return () => this.conn.delete(l);
  }
  onRevoke(l: Listener<SyncGroups>) {
    this.revokes.add(l);
    return () => this.revokes.delete(l);
  }

  /** `"all"`: the server ends the connection, as `disconnectUser` does. */
  revoke(groups: SyncGroups): void {
    if (groups === "all") {
      if (!this.connected && !this.greeted) return;
      this.server.givenGroups.push([]);
      for (const l of this.revokes) l(groups);
      return this.disconnect();
    }
    for (const g of groups) this.server.access?.delete(g);
    // A closed socket cannot deliver a live revoke frame.
    if (!this.connected && !this.greeted) return;
    this.groups = this.groups.filter((g) => !groups.includes(g));
    this.server.givenGroups.push(this.groups);
    for (const l of this.revokes) l(groups);
  }

  /**
   * The live batch this connection gets for committed events (null: not connected, or none
   * of them for it). Partitioned: one partition's events carry `partitionId`, several partitions'
   * carry `partitionSeqs`; `prevPartitionSeqs` names the cursors this connection had. The writes
   * of the events it gets nothing of are acknowledged, as the runtime's fanout does.
   */
  batchFor(evs: CommittedEvent[]): ServerBatch | null {
    if (!this.connected && !this.greeted) return null;
    const folds = new Map<string, DeltaFold>();
    const hidden: string[] = [];
    for (const ev of evs) {
      const pid = ev.partitionId ?? "";
      let fold = folds.get(pid);
      if (!fold) folds.set(pid, (fold = this.server.fold(this.params!.syncGroups, this.groups, this)));
      const shown = fold.events.length;
      fold.push(ev);
      if (fold.events.length === shown && ev.clientEventId) hidden.push(ev.clientEventId);
    }
    const events = [...folds.values()].flatMap((f) => f.events);
    const evictedKeys = [...folds].flatMap(([pid, f]) => f.evictions(pid));
    let b: ServerBatch | null = null;
    if (events.length > 0 || evictedKeys.length > 0) {
      const batch = { events, rejected: [], ...(evictedKeys.length > 0 && { evictedKeys }) };
      const heads = Object.fromEntries([...folds].map(([pid, f]) => [pid, f.lastSeq]));
      if (this.server.partitions) {
        const prevPartitionSeqs = Object.fromEntries(Object.keys(heads).map((p) => [p, this.lastSentP[p] ?? 0]));
        Object.assign(this.lastSentP, heads);
        const [pid, ...more] = Object.keys(heads);
        b = more.length === 0 ? { ...batch, headSeq: heads[pid!]!, partitionId: pid, prevPartitionSeqs } : { ...batch, headSeq: 0, partitionSeqs: heads, prevPartitionSeqs };
      } else {
        b = { ...batch, headSeq: heads[""]!, prevSeq: this.lastSent };
        this.lastSent = heads[""]!;
      }
      this.emit(b);
    }
    for (const cid of hidden) this.ack(cid);
    return b;
  }

  // Acknowledgements and rejects carry no cursor (`headSeq: 0`), as the runtime's fanout sends them.
  ack(cid: string): void {
    if (!this.connected && !this.greeted) return;
    this.emit({ events: [], rejected: [], headSeq: 0, ackedClientEventIds: [cid] });
  }

  reject(cid: string, reason: string): void {
    if (!this.connected && !this.greeted) return;
    this.emit({ events: [], rejected: [{ clientEventId: cid, reason }], headSeq: 0 });
  }

  private emit(b: ServerBatch): void {
    if (this.dropNext > 0 && b.events.length > 0) {
      this.dropNext--;
      this.gapOpen = true;
      return;
    }
    if (this.greeted) {
      this.greeted.buffer.push(b);
      return;
    }
    if (this.holding) {
      this.held.push(b);
      return;
    }
    this.deliver(b);
  }

  private deliver(b: ServerBatch): void {
    const copy = structuredClone(b);
    for (const l of this.batches) l(copy);
  }

  release(): void {
    this.holding = false;
    for (const b of this.held.splice(0)) for (const l of this.batches) l(structuredClone(b));
  }
}

/** `opfs` as one host sees it: after `kill`, no write or removal reaches it, or ends. */
export function killable(opfs: OpfsDirectoryHandleLike): { root: OpfsDirectoryHandleLike; kill(): void } {
  let dead = false;
  const alive = async <T>(run: () => Promise<T>): Promise<T> => (dead ? new Promise<T>(() => {}) : run());
  const dir = (d: OpfsDirectoryHandleLike): OpfsDirectoryHandleLike => ({
    getDirectoryHandle: async (name, opts) => dir(await d.getDirectoryHandle(name, opts)),
    getFileHandle: async (name, opts) => {
      const f = await d.getFileHandle(name, opts);
      return {
        getFile: () => f.getFile!(),
        async createWritable() {
          const w = await f.createWritable!();
          return { write: (data) => alive(() => w.write(data)), close: () => alive(() => w.close()) };
        },
      };
    },
    removeEntry: (name, opts) => alive(() => d.removeEntry(name, opts)),
    keys: () => d.keys!(),
  });
  return { root: dir(opfs), kill: () => void (dead = true) };
}

/** An in-memory OPFS root (`keys` / `del`: a test wipes the replica and keeps the pending file). */
export function memoryOpfs(beforeWrite?: (name: string) => Promise<void>): OpfsDirectoryHandleLike {
  const files = new Map<string, Uint8Array>();
  const dir = (prefix: string): OpfsDirectoryHandleLike => ({
    async getDirectoryHandle(name) {
      return dir(`${prefix}${name}/`);
    },
    async getFileHandle(name, opts) {
      const key = `${prefix}${name}`;
      if (!opts?.create && !files.has(key)) throw new DOMException(`Not found: ${key}`, "NotFoundError");
      const handle: OpfsFileHandleLike = {
        async createWritable() {
          return {
            async write(d: Uint8Array) {
              if (beforeWrite) await beforeWrite(name);
              files.set(key, new Uint8Array(d));
            },
            async close() {},
          };
        },
        async getFile() {
          const b = files.get(key) ?? new Uint8Array();
          return { async arrayBuffer() { return b.slice().buffer; } };
        },
      };
      return handle;
    },
    async removeEntry(name) {
      const t = `${prefix}${name}`;
      for (const k of [...files.keys()]) if (k === t || k.startsWith(`${t}/`)) files.delete(k);
    },
    async *keys() {
      const names = new Set<string>();
      for (const k of files.keys()) if (k.startsWith(prefix)) names.add(k.slice(prefix.length).split("/")[0]!);
      yield* names;
    },
  });
  return Object.assign(dir(""), { keys: () => [...files.keys()], del: (k: string) => void files.delete(k), get: (k: string) => files.get(k) });
}
