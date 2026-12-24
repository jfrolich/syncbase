/**
 * A scripted sync server for host tests (RFC 0004 Phase 2b): the server's
 * state is a Rust engine of its own; a test decides when writes it received
 * are committed or rejected, when batches are delivered or dropped (a
 * sequence gap), when the connection drops, when the log is trimmed (a
 * rebootstrap), and whether the workspace is partitioned (per-partition
 * cursors).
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
  /** Fail the next connect / fetches (an outage). */
  down = false;
  /** The sync groups the user has (`null`: all). With it, transports work as `WebSocketSyncTransport`: see `ScriptedTransport.repairsOnConnect`. */
  readonly access: Set<string> | null;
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
  private authorize(groups: readonly string[]): string[] {
    for (const b of this.between.splice(0)) {
      if (b.answers-- > 0) this.between.push(b);
      else b.run();
    }
    const given = this.given(groups).filter((g) => g !== this.lapse);
    this.lapse = null;
    return given;
  }

  /** Every answer says which groups it covers. */
  private covers(given: string[]): { syncGroups?: string[] } {
    return this.access ? { syncGroups: given } : {};
  }

  /** Those of `groups` the user has. */
  given(groups: readonly string[]): string[] {
    return groups.filter((g) => !this.access || this.access.has(g));
  }

  /** `schema`: of the app's build that connects (it may lack a model, or hold one partially that the server's schema has whole). */
  transport(schema = this.schema): ScriptedTransport {
    const t = new ScriptedTransport(this, schema);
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
    const events: LogEvent[] = [];
    for (const { op: written, clientEventId } of ops) {
      const op = this.expand(written);
      if (!op) continue;
      const key = { model: op.model, id: op.id };
      const before = this.row(key)?.syncGroups ?? [];
      const pid = this.partitionOf(key);
      const seq = pid ? ++this.partitionSeqs[pid]! : ++this.seq;
      this._live = null;
      this.engine.applyServerBatch(
        JSON.stringify({ events: [{ seq, partitionId: pid, clientEventId: clientEventId ?? null, op: opToRustJson(op) }],
          rejected: [], headSeq: seq, partitionSeqs: pid ? { [pid]: seq } : undefined }),
      );
      const after = this.row(key);
      const ev: LogEvent = {
        seq,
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
      // As the runtime's fanout: a write whose event the connection does not get is acknowledged.
      for (const ev of events) if (ev.clientEventId && !shownTo(ev, new Set(t.groups))) t.ack(ev.clientEventId);
    }
    return batches;
  }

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

  /** Catch-up after `lastSeq` (or the partition cursors) for `groups`. */
  delta(lastSeq: number, groups: readonly string[], opts: { limit?: number; partitionSeqs?: PartitionCursorMap }): ServerBatch {
    const given = this.authorize(groups);
    const covers = this.covers(given);
    const allowed = new Set(given);
    const limit = opts.limit ?? 250;
    if (this.partitions) {
      const cursors = opts.partitionSeqs ?? {};
      const behind = this.partitions.filter((p) => (cursors[p] ?? 0) < this.trimmedBelow && (cursors[p] ?? 0) < this.partitionSeqs[p]!);
      if (behind.length > 0) return { events: [], rejected: [], headSeq: 0, rebootstrapRequired: true, rebootstrapPartitions: behind, ...covers };
      const events: CommittedEvent[] = [];
      const evicted: NonNullable<ServerBatch["evictedKeys"]> = [];
      const next: PartitionCursorMap = { ...cursors };
      for (const ev of this.log) {
        if (!ev.partitionId || ev.seq <= (cursors[ev.partitionId] ?? 0)) continue;
        if (events.length >= limit) break;
        next[ev.partitionId] = ev.seq;
        const shown = shownTo(ev, allowed);
        if (shown) events.push(shown);
        if (visibleTo(ev.groups, allowed)) giveBack(evicted, ev);
        else if (visibleTo(ev.before, allowed)) evicted.push({ ...ev.key, partitionId: ev.partitionId, seq: ev.seq });
      }
      const more = this.log.some((ev) => ev.partitionId && ev.seq > (next[ev.partitionId] ?? 0));
      for (const p of this.partitions) if (!more) next[p] = this.partitionSeqs[p]!;
      return { events, rejected: [], headSeq: 0, partitionSeqs: next, hasMore: more, ...covers, ...(evicted.length > 0 ? { evictedKeys: evicted } : {}) };
    }
    if (lastSeq < this.trimmedBelow) return { events: [], rejected: [], headSeq: this.seq, rebootstrapRequired: true, ...covers };
    const after = this.log.filter((ev) => ev.seq > lastSeq);
    const page = after.slice(0, limit);
    const events = page.map((ev) => shownTo(ev, allowed)).filter((ev): ev is CommittedEvent => ev !== null);
    const evicted: NonNullable<ServerBatch["evictedKeys"]> = [];
    for (const ev of page) {
      if (visibleTo(ev.groups, allowed)) giveBack(evicted, ev);
      else if (visibleTo(ev.before, allowed)) evicted.push(ev.key);
    }
    const hasMore = after.length > page.length;
    const head = hasMore ? page[page.length - 1]!.seq : this.seq;
    return { events, rejected: [], headSeq: head, hasMore, ...covers, ...(evicted.length > 0 ? { evictedKeys: evicted } : {}) };
  }

  bootstrap(groups: readonly string[], schema = this.schema): BootstrapResult {
    const given = this.authorize(groups);
    const rows = this.rows(given).filter((r) => schema.models[r.key.model]?.loadStrategy === "instant");
    const syncGroups = this.covers(given);
    if (this.partitions) return { rows, headSeq: 0, partitionSeqs: { ...this.partitionSeqs }, ...syncGroups };
    return { rows, headSeq: this.seq, ...syncGroups };
  }

  /** One answer to several requests, as `POST /sync/partial/batch` gives it. */
  partials(reqs: PartialLoadRequest[]): PartialLoadResult[] {
    const given = this.authorize(reqs[0]?.syncGroups ?? []);
    return reqs.map((r) => this.partial(r, given));
  }

  partial(req: PartialLoadRequest, given = this.authorize(req.syncGroups)): PartialLoadResult {
    const covers = this.covers(given);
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
  queryGroups(groups: readonly string[]): { filter: string; covers: { syncGroups?: string[] } } {
    const given = this.authorize(groups);
    return { filter: JSON.stringify({ syncGroups: given, subscriptions: [] }), covers: this.covers(given) };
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

/** A row a page took away and gave back is not evicted (`DeltaFold` in the runtime). */
function giveBack(evicted: NonNullable<ServerBatch["evictedKeys"]>, { key, partitionId }: LogEvent): void {
  const at = evicted.findIndex((k) => k.model === key.model && k.id === key.id && k.partitionId === partitionId);
  if (at >= 0) evicted.splice(at, 1);
}

/**
 * The event as a client allowed `allowed` gets it (`null`: not at all), as the runtime's
 * `DeltaFold` sends it: a command's ops on other rows go only where those rows are visible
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
    clientEventId: ev.clientEventId,
    op: ev.op,
    ...(ev.groups.length > 0 ? { syncGroups: [...ev.groups] } : {}),
    ...(ev.partitionId ? { partitionId: ev.partitionId } : {}),
  };
}

type Listener<T> = (v: T) => void;
type ConnectParams = Pick<Parameters<SyncTransport["connect"]>[0], "syncGroups" | "lastSeq" | "partitionSeqs" | "repair" | "drained">;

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
  /** The client's current connection (0: it closed it, so nothing reconnects until it connects again). */
  private attempt = 0;
  private attempts = 0;
  readonly batches = new Set<Listener<ServerBatch>>();
  readonly conn = new Set<Listener<ConnectionState>>();
  readonly reconnects = new Set<() => void>();
  readonly revokes = new Set<Listener<string[]>>();
  /** Calls made, for "no row crosses the main thread" accounting. */
  readonly calls = { bootstrap: 0, delta: 0, partial: 0, connect: 0, sent: 0, query: 0 };
  /** Hold `remoteQuery` answers until `releaseQueries` (a slow server). */
  holdQueries = false;
  private readonly heldQueries: Array<() => void> = [];

  /**
   * On a server with `access` the transport works as `WebSocketSyncTransport`: the server answers
   * the hello with its head and the groups the user has, the client repairs up to that head, and
   * what the server sent meanwhile follows. So does every reconnect.
   */
  readonly repairsOnConnect: boolean;
  private params: ConnectParams | null = null;
  /** The hello was answered and the repair runs: what the server sends waits here. */
  private greeted: { socket: AbortController; buffer: ServerBatch[] } | null = null;

  constructor(readonly server: ScriptedServer, readonly schema = server.schema) {
    this.repairsOnConnect = server.access !== null;
  }

  private async greet(params: ConnectParams, attempt: number): Promise<void> {
    const socket = new AbortController();
    const open = (this.greeted = { socket, buffer: [] });
    this.groups = this.server.given(params.syncGroups);
    this.server.givenGroups.push(this.groups);
    this.lastSent = this.server.seq;
    this.lastSentP = { ...this.server.partitionSeqs };
    try {
      await params.repair?.(this.server.partitions ? { headSeq: 0, partitionSeqs: { ...this.lastSentP } } : { headSeq: this.lastSent }, socket.signal, [...this.groups]);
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
    if (this.repairsOnConnect) {
      this.params = params;
      return this.greet(params, attempt);
    }
    this.groups = [...params.syncGroups];
    this.server.givenGroups.push(this.groups);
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
    this.attempt = 0;
    this.drop();
  }

  /** The server drops the connection; `restore` reopens it (a reconnect: the client catches up). */
  drop(): void {
    this.greeted?.socket.abort();
    this.greeted = null;
    if (!this.connected) return;
    this.socket?.abort();
    if (this.repairsOnConnect) this.held.length = 0;
    this.connected = false;
    for (const l of this.conn) l("disconnected");
  }

  restore(): void {
    // A server that is down takes no connection (`serverDown` restores once it is up).
    if (this.connected || !this.everConnected || !this.attempt || this.server.down) return;
    if (this.repairsOnConnect) {
      if (this.greeted) return;
      const attempt = this.attempt;
      // A repair that failed starts over, as a socket that closed does.
      void this.greet(this.params!, attempt).catch(() => setTimeout(() => this.attempt === attempt && this.restore(), 1));
      return;
    }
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
    return structuredClone(this.server.bootstrap(groups, this.schema));
  }

  async fetchDelta(lastSeq: number, groups: string[], opts?: { limit?: number; partitionSeqs?: PartitionCursorMap }): Promise<ServerBatch> {
    this.calls.delta++;
    this.gapOpen = false;
    await Promise.resolve();
    if (this.server.down) throw new Error("server unreachable");
    const page = this.server.delta(lastSeq, groups, opts ?? {});
    return structuredClone({ ...page, events: page.events.filter((ev) => this.knows(ev.op)), ...(page.evictedKeys && { evictedKeys: page.evictedKeys.filter((k) => this.knows(k)) }) });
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
  async remoteQuery(spec: QuerySpec, _schemaVersion?: number, opts?: { syncGroups?: string[] }): Promise<QueryResult & { headSeq: number }> {
    this.calls.query++;
    await Promise.resolve();
    if (this.holdQueries) await new Promise<void>((r) => this.heldQueries.push(r));
    if (this.server.down) throw new Error("server unreachable");
    const { filter, covers } = this.server.queryGroups(opts?.syncGroups ?? this.groups);
    const frame = this.server.engine.query!(JSON.stringify(toWireQuerySpec(spec)), filter);
    return { ...structuredClone(queryResultFromFrame(frame)), headSeq: this.server.seq, ...covers };
  }

  /** `POST /sync/aggregate`, as `remoteQuery`. */
  async remoteAggregate(spec: QuerySpec, _schemaVersion?: number, opts?: { syncGroups?: string[] }): Promise<AggregateResult & { headSeq: number }> {
    this.calls.query++;
    await Promise.resolve();
    if (this.server.down) throw new Error("server unreachable");
    const { filter, covers } = this.server.queryGroups(opts?.syncGroups ?? this.groups);
    const json = this.server.engine.aggregateJson!(JSON.stringify(toWireQuerySpec(spec)), filter);
    return { ...fromWireAggregateResult(JSON.parse(json) as WireAggregateResult), headSeq: this.server.seq, ...covers };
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

  /** The build that connected has the row's model: it subscribes to no other. */
  private knows({ model }: { model: string }): boolean {
    return model in this.schema.models;
  }

  revoke(groups: string[]): void {
    for (const g of groups) this.server.access?.delete(g);
    // A closed socket cannot deliver a live revoke frame.
    if (!this.connected && !this.greeted) return;
    this.groups = this.groups.filter((g) => !groups.includes(g));
    this.server.givenGroups.push(this.groups);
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
    if (!this.connected && !this.greeted) return null;
    const allowed = new Set(this.groups);
    const events: CommittedEvent[] = [];
    const evicted: NonNullable<ServerBatch["evictedKeys"]> = [];
    const touched = new Set<string>();
    let last = 0;
    for (const ev of evs) {
      const visible = visibleTo(ev.groups, allowed);
      const wasVisible = visibleTo(ev.before, allowed);
      if (!this.knows(ev.key)) continue;
      const shown = shownTo(ev, allowed);
      // Not this client's: nothing is sent (`prevSeq` names the last batch this connection got).
      if (!shown && !wasVisible) continue;
      if (ev.partitionId) touched.add(ev.partitionId);
      last = Math.max(last, ev.seq);
      if (visible) giveBack(evicted, ev);
      else if (wasVisible) evicted.push(ev.partitionId ? { ...ev.key, partitionId: ev.partitionId, seq: ev.seq } : ev.key);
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
      if (!opts?.create && !files.has(key)) throw new Error(`Not found: ${key}`);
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
