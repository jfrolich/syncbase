/**
 * A scripted sync server for host tests (RFC 0004 Phase 2b): the server's
 * state is a Rust engine of its own; a test decides when writes it received
 * are committed or rejected, when batches are delivered or dropped (a
 * sequence gap), when the connection drops, when the log is trimmed (a
 * rebootstrap), and whether the workspace is partitioned (per-partition
 * cursors, cross-partition row moves).
 *
 * `transport()` is the `SyncTransport` of one host: bootstrap, catch-up
 * deltas (paged, filtered by sync groups, evictions for rows that left
 * them), partial loads, live batches and rejects, acknowledgements of
 * writes it already committed.
 */
import {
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
  type RustWasmEngineInstance,
  type RustWasmModule,
  type SchemaDescriptor,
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

interface LogEvent extends CommittedEvent {
  /** Row groups after the event (who sees it). */
  groups: string[];
  /** Row groups before it (a row that left a client's groups is evicted there). */
  before: string[];
  /** The row after the event, whole (what a client whose groups it just entered gets). */
  whole: MutationOp | null;
  key: RowKey;
}

const visibleTo = (groups: readonly string[], allowed: ReadonlySet<string>) => groups.length === 0 || groups.some((g) => allowed.has(g));

export class ScriptedServer {
  readonly engine: RustWasmEngineInstance;
  seq = 0;
  readonly log: LogEvent[] = [];
  /** Catch-up below this seq is gone: a client behind it must bootstrap again. */
  trimmedBelow = 0;
  /** Committed client event ids -> seq (dedup of re-sent writes). */
  readonly committed = new Map<string, number>();
  readonly rejected = new Set<string>();
  /** The model of every write rejected so far, in order (tests compare its length across a step). */
  readonly rejectedModels: string[] = [];
  /** Writes received and not processed, in arrival order (with the groups of the connection that sent them). */
  readonly inbox: Array<PendingMutation & { senderGroups?: string[] }> = [];
  /** Every write received, with its submission count. */
  readonly submissions = new Map<string, number>();
  readonly transports = new Set<ScriptedTransport>();
  /** Partitioned workspace: partition ids (events of a row go to `partitionOf`). */
  readonly partitions: string[] | null;
  readonly partitionSeqs: PartitionCursorMap = {};
  /** Per-row partition (moves change it). */
  readonly rowPartition = new Map<string, string>();
  /** Fail the next connect / fetches (an outage). */
  down = false;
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
    if (ops.length === 0) return null;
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
    opts: { partitions?: string[] } = {},
  ) {
    this.engine = new wasm.WasmEngine(JSON.stringify(schema));
    for (const c of commands) {
      this.engine.registerCommand!(c.name, commandApply(c));
      this.commands.set(c.name, c);
    }
    this.partitions = opts.partitions ?? null;
    for (const p of this.partitions ?? []) this.partitionSeqs[p] = 0;
  }

  transport(): ScriptedTransport {
    const t = new ScriptedTransport(this);
    this.transports.add(t);
    return t;
  }

  /** A put of the row's current scalar state (a row entering a client's groups arrives whole). */
  wholeRow(key: RowKey): MutationOp | null {
    const row = this.row(key);
    if (!row || isRowDeleted(row)) return null;
    const fields: Record<string, unknown> = {};
    for (const [f, v] of Object.entries(row.fields)) if (v.kind === "scalar") fields[f] = v.value;
    return { op: "put", model: key.model, id: key.id, fields, syncGroups: [...row.syncGroups] } as MutationOp;
  }

  row(key: RowKey): RowState | null {
    const b = this.engine.get(key.model, key.id);
    return b ? decodeRow(b) : null;
  }

  /** Ids of the live rows of `model`. */
  rowIds(model: string): string[] {
    return decodeRows(this.engine.exportConfirmedRows!(false))
      .filter((r) => r.key.model === model && !isRowDeleted(r.row))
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
    return decodeRows(this.engine.exportConfirmedRows!(false)).filter((r) => !isRowDeleted(r.row) && visibleTo(r.row.syncGroups, allowed));
  }

  private partitionOf(key: RowKey): string | undefined {
    if (!this.partitions) return undefined;
    const k = `${key.model}\u0000${key.id}`;
    let p = this.rowPartition.get(k);
    if (!p) {
      let h = 0;
      for (const c of k) h = (h * 31 + c.charCodeAt(0)) >>> 0;
      p = this.partitions[h % this.partitions.length]!;
      this.rowPartition.set(k, p);
    }
    return p;
  }

  /** Commit events (another client's writes, or received ones) and deliver them live. */
  commit(ops: Array<Pick<CommittedEvent, "op" | "fieldStreamFence" | "rowStreamFences"> & { clientEventId?: string | null }>): ServerBatch[] {
    const batches: ServerBatch[] = [];
    const events: LogEvent[] = [];
    for (const { op: written, clientEventId, fieldStreamFence, rowStreamFences } of ops) {
      const op = this.expand(written);
      if (!op) continue;
      const key = { model: op.model, id: op.id };
      const before = this.row(key)?.syncGroups ?? [];
      const pid = this.partitionOf(key);
      const seq = pid ? ++this.partitionSeqs[pid]! : ++this.seq;
      const engineSeq = ++this.engineSeq;
      this.engine.applyServerBatch(
        JSON.stringify({ events: [{ seq: engineSeq, fieldStreamFence, rowStreamFences, clientEventId: clientEventId ?? null, op: opToRustJson(op) }], rejected: [], headSeq: engineSeq }),
      );
      const after = this.row(key);
      const ev: LogEvent = {
        seq,
        fieldStreamFence,
        rowStreamFences,
        clientEventId: clientEventId ?? null,
        op: this.stamp(op),
        groups: after?.syncGroups ?? [],
        before,
        key,
        whole: this.wholeRow(key),
        ...(pid ? { partitionId: pid } : {}),
      };
      if (clientEventId) this.committed.set(clientEventId, seq);
      this.log.push(ev);
      events.push(ev);
    }
    // One commit call is one batch per connection (as a sequencer flushes a group of writes).
    for (const t of this.transports) {
      const b = t.batchFor(events);
      if (b) batches.push(b);
    }
    return batches;
  }

  /** The engine's own cursor (partition seqs map onto it in commit order). */
  private engineSeq = 0;

  /**
   * An expanded command's ops on other rows carry those rows' groups after the event, as the
   * runtime's commit pipeline stamps them, so each goes only where its row is visible.
   */
  private stamp(op: MutationOp): MutationOp {
    if (op.op !== "batch") return op;
    const ops = op.ops.map((o) => {
      if ((o.model === op.model && o.id === op.id) || ((o as { syncGroups?: string[] }).syncGroups?.length ?? 0) > 0) return o;
      const groups = this.row({ model: o.model, id: o.id })?.syncGroups ?? [];
      return groups.length > 0 ? ({ ...o, syncGroups: [...groups] } as MutationOp) : o;
    });
    return { ...op, ops };
  }

  /**
   * Move a row to another partition (partitioned workspaces): a delete in the source partition
   * and a put in the destination, delivered in the order `destFirst` says.
   */
  move(key: RowKey, destFirst: boolean): void {
    if (!this.partitions) return;
    const row = this.row(key);
    if (!row || isRowDeleted(row)) return;
    const from = this.partitionOf(key)!;
    const to = this.partitions.find((p) => p !== from)!;
    const fields: Record<string, unknown> = {};
    for (const [f, v] of Object.entries(row.fields)) if (v.kind === "scalar") fields[f] = v.value;
    const put = { op: "put", model: key.model, id: key.id, fields, syncGroups: [...row.syncGroups] } as MutationOp;
    const del = { op: "delete", model: key.model, id: key.id } as MutationOp;
    const k = `${key.model}\u0000${key.id}`;
    // Engine state: the row ends up live (as the destination put leaves it).
    const delEv = this.commitIn(from, del, false);
    this.rowPartition.set(k, to);
    const putEv = this.commitIn(to, put, true);
    const order = destFirst ? [putEv, delEv] : [delEv, putEv];
    // The two partitions' streams are independent: two batches, in either order.
    for (const ev of order) for (const t of this.transports) t.batchFor([ev]);
  }

  private commitIn(pid: string, op: MutationOp, apply: boolean): LogEvent {
    const key = { model: op.model, id: op.id };
    const before = this.row(key)?.syncGroups ?? [];
    const seq = ++this.partitionSeqs[pid]!;
    if (apply) {
      const engineSeq = ++this.engineSeq;
      // The put re-creates the row over its old state (as a move leaves it: live, same fields).
      this.engine.applyServerBatch(JSON.stringify({ events: [{ seq: engineSeq, clientEventId: null, op: opToRustJson(op) }], rejected: [], headSeq: engineSeq }));
    }
    const after = this.row(key);
    const ev: LogEvent = { seq, clientEventId: null, op, groups: after?.syncGroups ?? [], before, key, whole: this.wholeRow(key), partitionId: pid };
    this.log.push(ev);
    return ev;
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
        this.rejectedModels.push(m.op.model);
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
        this.rejectedModels.push(m.op.model);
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

  /** Catch-up after `lastSeq` (or the partition cursors) for `groups`. */
  delta(lastSeq: number, groups: readonly string[], opts: { limit?: number; partitionSeqs?: PartitionCursorMap }): ServerBatch {
    const allowed = new Set(groups);
    const limit = opts.limit ?? 250;
    if (this.partitions) {
      const cursors = opts.partitionSeqs ?? {};
      const behind = this.partitions.filter((p) => (cursors[p] ?? 0) < this.trimmedBelow && (cursors[p] ?? 0) < this.partitionSeqs[p]!);
      if (behind.length > 0) return { events: [], rejected: [], headSeq: 0, rebootstrapRequired: true, rebootstrapPartitions: behind };
      const events: CommittedEvent[] = [];
      const evicted: RowKey[] = [];
      const next: PartitionCursorMap = { ...cursors };
      for (const ev of this.log) {
        if (!ev.partitionId || ev.seq <= (cursors[ev.partitionId] ?? 0)) continue;
        if (events.length >= limit) break;
        next[ev.partitionId] = ev.seq;
        const shown = shownTo(ev, allowed);
        if (shown) events.push(shown);
        if (!visibleTo(ev.groups, allowed) && visibleTo(ev.before, allowed)) evicted.push(ev.key);
      }
      const more = this.log.some((ev) => ev.partitionId && ev.seq > (next[ev.partitionId] ?? 0));
      for (const p of this.partitions) if (!more) next[p] = this.partitionSeqs[p]!;
      return { events, rejected: [], headSeq: 0, partitionSeqs: next, hasMore: more, ...(evicted.length > 0 ? { evictedKeys: evicted } : {}) };
    }
    if (lastSeq < this.trimmedBelow) return { events: [], rejected: [], headSeq: this.seq, rebootstrapRequired: true };
    const after = this.log.filter((ev) => ev.seq > lastSeq);
    const page = after.slice(0, limit);
    const events = page.map((ev) => shownTo(ev, allowed)).filter((ev): ev is CommittedEvent => ev !== null);
    const evicted = page.filter((ev) => !visibleTo(ev.groups, allowed) && visibleTo(ev.before, allowed)).map((ev) => ev.key);
    const hasMore = after.length > page.length;
    const head = hasMore ? page[page.length - 1]!.seq : this.seq;
    return { events, rejected: [], headSeq: head, hasMore, ...(evicted.length > 0 ? { evictedKeys: evicted } : {}) };
  }

  bootstrap(groups: readonly string[]): BootstrapResult {
    const rows = this.rows(groups).filter((r) => this.schema.models[r.key.model]?.loadStrategy === "instant");
    if (this.partitions) return { rows, headSeq: 0, partitionSeqs: { ...this.partitionSeqs } };
    return { rows, headSeq: this.seq };
  }

  partial(req: PartialLoadRequest): PartialLoadResult {
    const rows = this.rows(req.syncGroups).filter((r) => {
      if (r.key.model !== req.model) return false;
      if (req.indexName === "id") return r.key.id === req.keyValue;
      const f = r.row.fields[req.indexName];
      return f?.kind === "scalar" && String(f.value) === req.keyValue;
    });
    if (this.partitions) return { rows, firstSeq: 0, partitionSeqs: { ...this.partitionSeqs } };
    return { rows, firstSeq: this.seq };
  }
}

/**
 * The event as a client gets it: whole when the row just entered its groups; a delete when it
 * changed a row the server holds deleted (a client that bootstrapped after the delete has no
 * tombstone, and a patch on a row it lacks would create one; the engine's rule: only a put
 * re-creates a row).
 */
function entering(ev: LogEvent, wasVisible: boolean): CommittedEvent {
  if (ev.op.op === "put" || ev.op.op === "delete") return strip(ev);
  const del = { op: "delete", model: ev.key.model, id: ev.key.id } as MutationOp;
  if (!ev.whole) {
    // A command on a row the server holds deleted still changed other rows: those ops stay.
    const rest = ev.op.op === "batch" ? ev.op.ops.filter((o) => o.model !== ev.key.model || o.id !== ev.key.id) : [];
    return { ...strip(ev), op: rest.length > 0 ? ({ op: "batch", model: ev.key.model, id: ev.key.id, ops: [del, ...rest] } as MutationOp) : del };
  }
  if (wasVisible) return strip(ev);
  // A batch (an expanded command): the target row whole, then its changes to other rows.
  if (ev.op.op === "batch") {
    const rest = ev.op.ops.filter((o) => o.model !== ev.key.model || o.id !== ev.key.id);
    return { ...strip(ev), op: { ...ev.op, ops: [ev.whole, ...rest] } as MutationOp };
  }
  return { ...strip(ev), op: ev.whole };
}

/**
 * The event as a client allowed `allowed` gets it (`null`: not at all), as the runtime's
 * `eventForGroups` sends it: a command's ops on other rows go only where those rows are visible
 * (a client that sees only such a row gets those ops alone), and the command's own row as
 * `entering` says.
 */
function shownTo(ev: LogEvent, allowed: ReadonlySet<string>): CommittedEvent | null {
  const own = visibleTo(ev.groups, allowed);
  if (ev.op.op !== "batch") return own ? entering(ev, visibleTo(ev.before, allowed)) : null;
  const primary = ev.op;
  const mine = (o: MutationOp) => o.model === primary.model && o.id === primary.id;
  const others = primary.ops.filter((o) => !mine(o) && visibleTo((o as { syncGroups?: string[] }).syncGroups ?? [], allowed));
  if (own) {
    const restricted: LogEvent = { ...ev, op: { ...primary, ops: primary.ops.filter((o) => mine(o) || others.includes(o)) } };
    return entering(restricted, visibleTo(ev.before, allowed));
  }
  if (others.length === 0) return null;
  return { seq: ev.seq, clientEventId: ev.clientEventId, op: { ...primary, ops: others }, ...(ev.partitionId ? { partitionId: ev.partitionId } : {}) };
}

/** The event as a fanout sends it: with the row's effective groups after it (`CommittedEvent.syncGroups`). */
function strip(ev: LogEvent): CommittedEvent {
  return {
    seq: ev.seq,
    fieldStreamFence: ev.fieldStreamFence,
    rowStreamFences: ev.rowStreamFences,
    clientEventId: ev.clientEventId,
    op: ev.op,
    ...(ev.groups.length > 0 ? { syncGroups: [...ev.groups] } : {}),
    ...(ev.partitionId ? { partitionId: ev.partitionId } : {}),
  };
}

type Listener<T> = (v: T) => void;

/** One host's connection to the scripted server. */
export class ScriptedTransport implements SyncTransport {
  connected = false;
  groups: string[] = [];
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
  readonly batches = new Set<Listener<ServerBatch>>();
  readonly conn = new Set<Listener<ConnectionState>>();
  readonly reconnects = new Set<() => void>();
  readonly revokes = new Set<Listener<string[]>>();
  readonly evicts = new Set<(keys: RowKey[], seq?: number) => void>();
  /** Calls made, for "no row crosses the main thread" accounting. */
  readonly calls = { bootstrap: 0, delta: 0, partial: 0, connect: 0, sent: 0, query: 0 };
  /** Hold `remoteQuery` answers until `releaseQueries` (a slow server). */
  holdQueries = false;
  private readonly heldQueries: Array<() => void> = [];

  constructor(readonly server: ScriptedServer) {}

  async connect(params: { syncGroups: string[]; lastSeq: number; partitionSeqs?: PartitionCursorMap }): Promise<void> {
    this.calls.connect++;
    await Promise.resolve();
    if (this.server.down) throw new Error("server unreachable");
    this.groups = [...params.syncGroups];
    // The stream starts at the client's cursor: what was committed after it (between the
    // client's catch-up and this connect) comes first, as a server's connect catch-up.
    const missed = this.server.partitions
      ? this.server.log.filter((ev) => ev.partitionId && ev.seq > (params.partitionSeqs?.[ev.partitionId] ?? 0))
      : this.server.log.filter((ev) => ev.seq > params.lastSeq);
    this.lastSent = this.server.partitions ? this.server.seq : params.lastSeq;
    this.lastSentP = this.server.partitions ? { ...(params.partitionSeqs ?? {}) } : { ...this.server.partitionSeqs };
    const was = this.everConnected;
    this.connected = true;
    this.everConnected = true;
    for (const l of this.conn) l("connected");
    if (missed.length > 0) this.batchFor(missed);
    if (was) for (const l of this.reconnects) l();
  }

  disconnect(): void {
    if (!this.connected) return;
    this.connected = false;
    for (const l of this.conn) l("disconnected");
  }

  /** The server drops the connection; `restore` reopens it (a reconnect: the client catches up). */
  drop(): void {
    this.disconnect();
  }

  restore(): void {
    // A server that is down takes no connection (`serverDown` restores once it is up).
    if (this.connected || !this.everConnected || this.server.down) return;
    this.lastSent = this.server.seq;
    this.lastSentP = { ...this.server.partitionSeqs };
    this.connected = true;
    for (const l of this.conn) l("connected");
    for (const l of this.reconnects) l();
  }

  async sendMutations(m: PendingMutation[]): Promise<void> {
    if (!this.connected) return;
    this.calls.sent += m.length;
    this.server.receive(m, this.groups);
  }

  async updateSubscriptions(): Promise<void> {}

  async fetchBootstrap(groups: string[]): Promise<BootstrapResult> {
    this.calls.bootstrap++;
    this.gapOpen = false;
    await Promise.resolve();
    if (this.server.down) throw new Error("server unreachable");
    return structuredClone(this.server.bootstrap(groups));
  }

  async fetchDelta(lastSeq: number, groups: string[], opts?: { limit?: number; partitionSeqs?: PartitionCursorMap }): Promise<ServerBatch> {
    this.calls.delta++;
    this.gapOpen = false;
    await Promise.resolve();
    if (this.server.down) throw new Error("server unreachable");
    return structuredClone(this.server.delta(lastSeq, groups, opts ?? {}));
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
    return reqs.map((r) => structuredClone(this.server.partial(r)));
  }

  /** `POST /sync/query`: the server's rows of `opts.syncGroups` (the connection's groups without). */
  async remoteQuery(spec: QuerySpec, _schemaVersion?: number, opts?: { syncGroups?: string[] }): Promise<QueryResult & { headSeq: number }> {
    this.calls.query++;
    await Promise.resolve();
    if (this.holdQueries) await new Promise<void>((r) => this.heldQueries.push(r));
    if (this.server.down) throw new Error("server unreachable");
    const filter = JSON.stringify({ syncGroups: opts?.syncGroups ?? this.groups, subscriptions: [] });
    const frame = this.server.engine.query!(JSON.stringify(toWireQuerySpec(spec)), filter);
    return { ...structuredClone(queryResultFromFrame(frame)), headSeq: this.server.seq };
  }

  /** `POST /sync/aggregate`, as `remoteQuery`. */
  async remoteAggregate(spec: QuerySpec, _schemaVersion?: number, opts?: { syncGroups?: string[] }): Promise<AggregateResult & { headSeq: number }> {
    this.calls.query++;
    await Promise.resolve();
    if (this.server.down) throw new Error("server unreachable");
    const filter = JSON.stringify({ syncGroups: opts?.syncGroups ?? this.groups, subscriptions: [] });
    const json = this.server.engine.aggregateJson!(JSON.stringify(toWireQuerySpec(spec)), filter);
    return { ...fromWireAggregateResult(JSON.parse(json) as WireAggregateResult), headSeq: this.server.seq };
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
  onReconnect(l: () => void) {
    this.reconnects.add(l);
    return () => this.reconnects.delete(l);
  }
  onRevoke(l: Listener<string[]>) {
    this.revokes.add(l);
    return () => this.revokes.delete(l);
  }
  onEvict(l: (keys: RowKey[], seq?: number) => void) {
    this.evicts.add(l);
    return () => this.evicts.delete(l);
  }

  revoke(groups: string[]): void {
    this.groups = this.groups.filter((g) => !groups.includes(g));
    for (const l of this.revokes) l(groups);
  }

  /**
   * The live batch this connection gets for committed events (null: not connected, or none
   * visible). A row that left the client's groups is evicted there; one that entered them
   * arrives whole (a put of its current state). Partitioned: one partition's events carry
   * `partitionId`, several partitions' carry `partitionSeqs`; `prevPartitionSeqs` names the
   * cursors this connection had.
   */
  batchFor(evs: LogEvent[]): ServerBatch | null {
    if (!this.connected) return null;
    const allowed = new Set(this.groups);
    const events: CommittedEvent[] = [];
    const evicted: RowKey[] = [];
    const touched = new Set<string>();
    let last = 0;
    for (const ev of evs) {
      const visible = visibleTo(ev.groups, allowed);
      const wasVisible = visibleTo(ev.before, allowed);
      const shown = shownTo(ev, allowed);
      // Not this client's: nothing is sent (`prevSeq` names the last batch this connection got).
      if (!shown && !wasVisible) continue;
      if (ev.partitionId) touched.add(ev.partitionId);
      last = Math.max(last, ev.seq);
      if (!visible && wasVisible) evicted.push(ev.key);
      if (shown) events.push(shown);
    }
    if (events.length === 0 && evicted.length === 0) return null;
    const extra = evicted.length > 0 ? { evictedKeys: evicted } : {};
    let b: ServerBatch;
    if (touched.size > 0) {
      const prev: PartitionCursorMap = {};
      for (const p of touched) prev[p] = this.lastSentP[p] ?? 0;
      for (const ev of evs) if (ev.partitionId && touched.has(ev.partitionId)) this.lastSentP[ev.partitionId] = Math.max(this.lastSentP[ev.partitionId] ?? 0, ev.seq);
      if (touched.size === 1) {
        const pid = [...touched][0]!;
        b = { events, rejected: [], headSeq: this.lastSentP[pid]!, partitionId: pid, prevPartitionSeqs: prev, ...extra };
      } else {
        const seqs: PartitionCursorMap = {};
        for (const p of touched) seqs[p] = this.lastSentP[p]!;
        b = { events, rejected: [], headSeq: 0, partitionSeqs: seqs, prevPartitionSeqs: prev, ...extra };
      }
    } else {
      const prevSeq = this.lastSent;
      this.lastSent = last;
      b = { events, rejected: [], headSeq: last, prevSeq, ...extra };
    }
    this.emit(b);
    return b;
  }

  // Acknowledgements and rejects carry no cursor (`headSeq: 0`), as the runtime's fanout sends them.
  ack(cid: string): void {
    if (!this.connected) return;
    this.emit({ events: [], rejected: [], headSeq: 0, ackedClientEventIds: [cid] });
  }

  reject(cid: string, reason: string): void {
    if (!this.connected) return;
    this.emit({ events: [], rejected: [{ clientEventId: cid, reason }], headSeq: 0 });
  }

  private emit(b: ServerBatch): void {
    if (this.dropNext > 0 && b.events.length > 0) {
      this.dropNext--;
      this.gapOpen = true;
      return;
    }
    if (this.holding) {
      this.held.push(b);
      return;
    }
    const copy = structuredClone(b);
    for (const l of this.batches) l(copy);
  }

  release(): void {
    this.holding = false;
    for (const b of this.held.splice(0)) for (const l of this.batches) l(structuredClone(b));
  }
}

/** An in-memory OPFS root (`keys` / `del`: a test wipes the replica and keeps the pending file). */
export function memoryOpfs(): OpfsDirectoryHandleLike {
  const files = new Map<string, Uint8Array>();
  const dir = (prefix: string): OpfsDirectoryHandleLike => ({
    async getDirectoryHandle(name) {
      return dir(`${prefix}${name}/`);
    },
    async getFileHandle(name, opts) {
      const key = `${prefix}${name}`;
      if (!opts?.create && !files.has(key)) throw new Error(`Not found: ${key}`);
      const handle: OpfsFileHandleLike = {
        async createWritable() {
          return { async write(d: Uint8Array) { files.set(key, new Uint8Array(d)); }, async close() {} };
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
