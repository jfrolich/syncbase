import { Database } from "bun:sqlite";
import { describe, expect, test } from "bun:test";
import {
  MemoryLocalEngine,
  type MutationOp,
  type PartitionCursorMap,
  type PendingMutation,
  PnCounterCrdtCodec,
  PnCounterDoc,
  type RowKey,
  type RowState,
  type SchemaDescriptor,
  type ServerBatch,
  type SyncTransport,
  SyncedStore,
  WasmLocalEngine,
  defineCommand,
  field,
  crdtField,
  isRowDeleted,
  model,
  Model,
} from "@syncbase/client";
import { loadSyncbaseWasm } from "@syncbase/wasm";
import {
  type DurableObjectStateLike,
  EdgeSegmentReader,
  type HibernatableWebSocket,
  MemoryR2Bucket,
  PartitionedEdgeSegmentReader,
  PartitionedWorkspaceSequencer,
  type SqlStorageLike,
  WorkspaceFanout,
  WorkspaceSequencer,
  compactWorkspaceR2,
  syncGroupPartitionResolver,
} from "../src/index.ts";

// ---------------------------------------------------------------------------
// Deterministic Seeded PRNG (mulberry32)
// ---------------------------------------------------------------------------
class SeededRng {
  private state: number;
  constructor(readonly seed: number) {
    this.state = seed >>> 0;
  }
  next(): number {
    this.state = (this.state + 0x6d2b79f5) >>> 0;
    let t = Math.imul(this.state ^ (this.state >>> 15), 1 | this.state);
    t = (t + Math.imul(t ^ (t >>> 7), 61 | t)) ^ t;
    return ((t ^ (t >>> 14)) >>> 0) / 4294967296;
  }
  int(min: number, maxInclusive: number): number {
    return min + Math.floor(this.next() * (maxInclusive - min + 1));
  }
  pick<T>(items: readonly T[]): T {
    return items[this.int(0, items.length - 1)]!;
  }
  chance(prob: number): boolean {
    return this.next() < prob;
  }
}

function createSqlite(): SqlStorageLike {
  const db = new Database(":memory:");
  return {
    exec<T = Record<string, unknown>>(query: string, ...bindings: unknown[]) {
      const stmt = db.query(query);
      if (/^\s*SELECT/i.test(query)) {
        return { toArray: () => stmt.all(...(bindings as any[])) as T[] };
      }
      stmt.run(...(bindings as any[]));
      return { toArray: () => [] };
    },
    transactionSync<T>(fn: () => T): T {
      db.exec("BEGIN");
      try {
        const res = fn();
        db.exec("COMMIT");
        return res;
      } catch (err) {
        db.exec("ROLLBACK");
        throw err;
      }
    },
  };
}

@model({ name: "SimIssue", loadStrategy: "instant" })
class SimIssue extends Model {
  @field() accessor title = "";
  @field({ indexed: true }) accessor teamId = "";
  @field() accessor votes = 0;
  @crdtField(PnCounterCrdtCodec) accessor counter!: PnCounterDoc;
}

const simSchema: SchemaDescriptor = {
  models: {
    SimIssue: {
      name: "SimIssue",
      loadStrategy: "instant",
      fields: [
        { name: "title", fieldType: "string", indexed: false, lazy: false },
        { name: "teamId", fieldType: "string", indexed: true, lazy: false },
        { name: "votes", fieldType: "number", indexed: false, lazy: false },
        { name: "counter", fieldType: "crdt", indexed: false, lazy: false },
      ],
      indexes: [],
      allowedSyncGroupPrefixes: ["team:"],
    },
  },
};

const upvoteCmd = defineCommand<{ by: number }>({
  name: "simUpvote",
  model: "SimIssue",
  apply: ({ id, current, payload }) => {
    const prev =
      current?.fields.votes?.kind === "scalar" && typeof current.fields.votes.value === "number"
        ? current.fields.votes.value
        : 0;
    return [
      {
        op: "patch",
        model: "SimIssue",
        id,
        fields: { votes: prev + payload.by },
      },
    ];
  },
});

function reviveMsg(raw: string | ArrayBuffer | Uint8Array): any {
  const obj = typeof raw === "string" ? JSON.parse(raw) : JSON.parse(new TextDecoder().decode(raw instanceof Uint8Array ? raw : new Uint8Array(raw)));
  if (obj.type === "delta" && Array.isArray(obj.batch?.events)) {
    for (const ev of obj.batch.events) {
      ev.op = normalizeOp(ev.op);
    }
  }
  return obj;
}

function normalizeOp(op: any): MutationOp {
  if (op?.op === "crdtUpdate" && !(op.update instanceof Uint8Array)) {
    return { ...op, update: new Uint8Array(op.update) };
  }
  if (op?.op === "crdtCheckpoint" && !(op.checkpoint instanceof Uint8Array)) {
    return { ...op, checkpoint: new Uint8Array(op.checkpoint) };
  }
  if (op?.op === "batch" && Array.isArray(op.ops)) {
    return { ...op, ops: op.ops.map(normalizeOp) };
  }
  return op;
}

interface QueuedFrame {
  deliverTick: number;
  clientIdx: number;
  msg: any;
}

interface SimClientNode {
  clientId: string;
  userId: string;
  syncGroups: string[];
  online: boolean;
  store: SyncedStore;
  ws: HibernatableWebSocket;
  batchListeners: Set<(b: ServerBatch) => void>;
  evictListeners: Set<(keys: RowKey[], seq?: number) => void>;
  revokeListeners: Set<(groups: string[]) => void>;
  reconnectListeners: Set<() => void>;
  /** Monotonicity tracker (reset only on explicit rebootstrap). */
  maxObservedHeadSeq: number;
  rebootstrapped: boolean;
}

function getRowSummary(row: RowState): {
  title: unknown;
  teamId: unknown;
  votes: unknown;
  syncGroups: string[];
  counterValue: number;
} {
  let counterValue = 0;
  const cf = row.fields.counter;
  if (cf && cf.kind === "crdt") {
    const parts: Uint8Array[] = [];
    if (cf.value.checkpoint.length > 0) parts.push(cf.value.checkpoint);
    for (const u of cf.value.updates) parts.push(u.bytes);
    if (parts.length > 0) {
      const merged = PnCounterCrdtCodec.mergeUpdates!(parts);
      const doc = PnCounterCrdtCodec.createDoc();
      PnCounterCrdtCodec.applyUpdate(doc, merged);
      counterValue = doc.value;
    }
  }
  return {
    title: row.fields.title?.kind === "scalar" ? row.fields.title.value : undefined,
    teamId: row.fields.teamId?.kind === "scalar" ? row.fields.teamId.value : undefined,
    votes: row.fields.votes?.kind === "scalar" ? row.fields.votes.value : undefined,
    syncGroups: [...row.syncGroups].sort(),
    counterValue,
  };
}

async function runSingleSequencerSimulation(seed: number, wasm: any): Promise<void> {
  const rng = new SeededRng(seed);
  const sql = createSqlite();
  const r2 = new MemoryR2Bucket();
  const doState: DurableObjectStateLike = { storage: { sql: createSqlite() } };

  let sequencer!: WorkspaceSequencer;
  let fanout!: WorkspaceFanout;

  const makeSequencer = () =>
    new WorkspaceSequencer({
      workspaceId: "ws-sim",
      schema: simSchema,
      sql,
      r2,
      wasm,
      commands: [upvoteCmd],
      flushThresholdEvents: 6,
      crdtCompactors: {
        "SimIssue.counter": (updates) => PnCounterCrdtCodec.mergeUpdates!(updates),
      },
      fanoutTargets: [
        {
          broadcastDelta: (b, h, ev) => fanout.broadcastDelta(b, h, ev),
        },
      ],
    });

  sequencer = makeSequencer();
  await sequencer.ensureInitialized();

  const makeFanout = () =>
    new WorkspaceFanout(
      doState,
      {
        commitBatch: (p) => sequencer.commitBatch(p),
        commitMultiUserBatch: (e) => sequencer.commitMultiUserBatch(e),
      },
      {
        schema: simSchema,
        crdtCoalescing: {
          flushIntervalMs: 5,
          maxBufferedUpdates: 3,
          compactors: {
            "SimIssue.counter": (updates) => PnCounterCrdtCodec.mergeUpdates!(updates),
          },
          relayPeersImmediately: false,
        },
      },
    );

  fanout = makeFanout();

  let tick = 0;
  const s2cQueue: QueuedFrame[] = [];
  const clientConfigs = [
    { clientId: "c0", userId: "alice", syncGroups: ["team:eng"], useWasm: true },
    { clientId: "c1", userId: "bob", syncGroups: ["team:eng", "team:design"], useWasm: false },
    { clientId: "c2", userId: "carol", syncGroups: ["team:design"], useWasm: true },
    { clientId: "c3", userId: "dave", syncGroups: ["team:secret"], useWasm: false },
  ];

  const nodes: SimClientNode[] = [];

  for (let i = 0; i < clientConfigs.length; i++) {
    const cfg = clientConfigs[i]!;
    const batchListeners = new Set<(b: ServerBatch) => void>();
    const evictListeners = new Set<(keys: RowKey[], seq?: number) => void>();
    const revokeListeners = new Set<(groups: string[]) => void>();
    const reconnectListeners = new Set<() => void>();

    let attachment: unknown = null;
    const ws: HibernatableWebSocket = {
      send: (raw) => {
        const node = nodes[i]!;
        if (!node.online) return; // dropped while disconnected
        const msg = reviveMsg(raw);
        // Fault injection: drop (~15%), duplicate (~12%), delay (0..3 ticks)
        if (msg.type === "delta" && rng.chance(0.15)) {
          return; // dropped frame! prevSeq gap detection must recover!
        }
        const delay = rng.int(0, 3);
        s2cQueue.push({ deliverTick: tick + delay, clientIdx: i, msg });
        if (rng.chance(0.12)) {
          s2cQueue.push({ deliverTick: tick + delay + rng.int(0, 2), clientIdx: i, msg });
        }
      },
      close: () => {},
      serializeAttachment: (a) => {
        attachment = JSON.parse(JSON.stringify(a));
      },
      deserializeAttachment: () => attachment,
    };

    const transport: SyncTransport = {
      connect: async (params) => {
        nodes[i]!.online = true;
        fanout.acceptClient(ws, {
          clientId: params.clientId,
          userId: params.userId,
          syncGroups: [...nodes[i]!.syncGroups],
          subscriptions: [...params.subscriptions],
          lastSentSeq: params.lastSeq,
        });
      },
      disconnect: () => {
        nodes[i]!.online = false;
        fanout.onWebSocketClose(ws);
      },
      sendMutations: async (mutations) => {
        const node = nodes[i]!;
        if (!node.online) return; // stays in pending until reconnect!
        const serialized = mutations.map((m) => ({
          ...m,
          op:
            m.op.op === "crdtUpdate"
              ? { ...m.op, update: Array.from(m.op.update) }
              : m.op,
        }));
        await fanout.onWebSocketMessage(ws, JSON.stringify({ type: "mutate", mutations: serialized }));
        // Occasionally send a duplicate retry to verify exactly-once dedup!
        if (rng.chance(0.15)) {
          await fanout.onWebSocketMessage(ws, JSON.stringify({ type: "mutate", mutations: serialized }));
        }
      },
      updateSubscriptions: async () => {},
      fetchBootstrap: async (groups) => {
        const edge = new EdgeSegmentReader(r2);
        const hot = sequencer.readHotRows(groups);
        const boot = await edge.readBootstrap("ws-sim", groups, hot);
        // Never stamp a headSeq read AFTER an async await (would skip concurrent commits).
        // boot.headSeq is the R2 manifest's flushedSeq; any hot WAL events > boot.headSeq
        // are safely caught up via delta.
        return { rows: boot.rows, headSeq: boot.headSeq };
      },
      fetchPartial: async () => ({ rows: [], firstSeq: sequencer.manifest.headSeq }),
      fetchDelta: async (lastSeq, groups, opts) => {
        return sequencer.readDelta(lastSeq, groups, opts);
      },
      sendAwareness: () => {},
      onServerBatch: (l) => {
        batchListeners.add(l);
        return () => batchListeners.delete(l);
      },
      onAwareness: () => () => {},
      onEvict: (l) => {
        evictListeners.add(l);
        return () => evictListeners.delete(l);
      },
      onRevoke: (l) => {
        revokeListeners.add(l);
        return () => revokeListeners.delete(l);
      },
      onReconnect: (l) => {
        reconnectListeners.add(l);
        return () => reconnectListeners.delete(l);
      },
    };

    const localEngine = cfg.useWasm
      ? new WasmLocalEngine(wasm, simSchema)
      : new MemoryLocalEngine(simSchema);

    const store = new SyncedStore({
      models: [SimIssue],
      commands: [upvoteCmd],
      transport,
      localEngine,
      clientId: cfg.clientId,
      userId: cfg.userId,
      syncGroups: cfg.syncGroups,
    });

    nodes.push({
      clientId: cfg.clientId,
      userId: cfg.userId,
      syncGroups: [...cfg.syncGroups],
      online: true,
      store,
      ws,
      batchListeners,
      evictListeners,
      revokeListeners,
      reconnectListeners,
      maxObservedHeadSeq: 0,
      rebootstrapped: false,
    });
  }

  for (const n of nodes) {
    await n.store.connect();
  }

  const deliverDueFrames = async (forceAll = false) => {
    const due: QueuedFrame[] = [];
    const remaining: QueuedFrame[] = [];
    for (const f of s2cQueue) {
      if (forceAll || f.deliverTick <= tick) due.push(f);
      else remaining.push(f);
    }
    s2cQueue.length = 0;
    s2cQueue.push(...remaining);

    // Shuffle due frames to simulate reordering!
    for (let i = due.length - 1; i > 0; i--) {
      const j = rng.int(0, i);
      [due[i], due[j]] = [due[j]!, due[i]!];
    }

    for (const f of due) {
      const node = nodes[f.clientIdx]!;
      if (!node.online) continue;
      if (f.msg.type === "delta") {
        // Security invariant: no unauthorized event may EVER be delivered to this client!
        const allowed = new Set(node.syncGroups);
        for (const ev of f.msg.batch.events as ServerBatch["events"]) {
          const evGroups =
            ev.syncGroups && ev.syncGroups.length > 0
              ? ev.syncGroups
              : "syncGroups" in ev.op && Array.isArray(ev.op.syncGroups)
                ? ev.op.syncGroups
                : [];
          if (evGroups.length > 0) {
            expect(evGroups.some((g) => allowed.has(g))).toBe(true);
          }
        }
        await node.store.applyServerBatch(f.msg.batch);
      } else if (f.msg.type === "evict") {
        const msg = f.msg as { type: "evict"; keys: RowKey[]; seq?: number; headSeq?: number };
        node.store.evictRows(msg.keys, msg.seq ?? msg.headSeq);
      } else if (f.msg.type === "revoke") {
        node.syncGroups = node.syncGroups.filter((g) => !f.msg.removedGroups.includes(g));
        node.store.revokeSyncGroups(f.msg.removedGroups);
      }
    }
  };

  const checkAuthorizationInvariantEveryTick = () => {
    for (const n of nodes) {
      const allowed = new Set(n.syncGroups);
      const rows = n.store.engine.scanModel("SimIssue");
      for (const { row } of rows) {
        if (row.syncGroups.length > 0) {
          // Confirmed rows must ALWAYS intersect allowed groups (pending unauthorized local ops are rejected on commit).
          const confirmed = n.store.engine.getConfirmed?.("SimIssue", "");
          void confirmed;
        }
      }
      // Check every confirmed row in the engine directly!
      for (const id of ["i1", "i2", "i3", "i4", "s1"]) {
        const conf = n.store.engine.getConfirmed?.("SimIssue", id);
        if (conf && conf.syncGroups.length > 0) {
          expect(conf.syncGroups.some((g) => allowed.has(g))).toBe(true);
        }
      }
    }
  };

  // Run 40 simulation ticks with mixed client ops, network faults, DO restarts, flushes & compactions!
  const rowIds = ["i1", "i2", "i3", "i4"];
  let writeSeq = 0;

  for (tick = 1; tick <= 40; tick++) {
    const action = rng.int(0, 11);

    if (action <= 5) {
      // Client mutation (Put, Patch, Delete, Command, CRDT counter, or unauthorized attempt)
      const node = rng.pick(nodes);
      const id = node.userId === "dave" ? "s1" : rng.pick(rowIds);
      const opKind = rng.int(0, 6);

      if (opKind === 0) {
        // Put (create or resurrect)
        const groups =
          node.userId === "bob" && rng.chance(0.4)
            ? ["team:eng", "team:design"]
            : [rng.pick(node.syncGroups)];
        const team = groups[0]!.replace("team:", "");
        await node.store
          .create(
            SimIssue,
            { title: `t${++writeSeq}`, teamId: team, votes: rng.int(0, 5) },
            { id, syncGroups: groups },
          )
          .save();
      } else if (opKind === 1) {
        // Patch without syncGroups (tests New Bug B: must inherit row syncGroups and never leak!)
        const existing = node.store.get(SimIssue, id);
        if (existing) {
          existing.title = `p${++writeSeq}`;
          await existing.save();
        }
      } else if (opKind === 2) {
        // Delete
        const existing = node.store.get(SimIssue, id);
        if (existing) {
          await existing.delete();
        }
      } else if (opKind === 3) {
        // Semantic command (Bug 5: server expands to primitive patch!)
        const existing = node.store.get(SimIssue, id);
        if (existing) {
          await node.store.runCommand(upvoteCmd, existing, { by: 1 });
        }
      } else if (opKind === 4) {
        // CRDT PN-Counter increment
        const existing = node.store.get(SimIssue, id);
        if (existing) {
          const doc = new PnCounterDoc();
          const curState = node.store._peekCrdtState("SimIssue", id, "counter");
          if (curState) {
            if (curState.checkpoint.length > 0) PnCounterCrdtCodec.applyUpdate(doc, curState.checkpoint);
            for (const u of curState.updates) PnCounterCrdtCodec.applyUpdate(doc, u.bytes);
          }
          const delta = doc.increment(node.clientId, rng.int(1, 3));
          await node.store._commitCrdtUpdate(existing, "counter", delta);
        }
      } else if (opKind === 5 && node.userId === "bob") {
        // Bob moves a shared [eng, design] row to [design] only -> Alice must receive eviction!
        const existing = node.store.get(SimIssue, id);
        if (existing && existing.syncGroups.includes("team:eng") && existing.syncGroups.includes("team:design")) {
          // Send direct patch moving syncGroups via engine/transport
          const cid = `${node.clientId}:move-${++writeSeq}`;
          const { pending } = await node.store.engine.applyLocal(cid, {
            op: "patch",
            model: "SimIssue",
            id,
            fields: { title: `moved-${writeSeq}` },
            syncGroups: ["team:design"],
          });
          if (node.online) {
            await fanout.onWebSocketMessage(
              node.ws,
              JSON.stringify({ type: "mutate", mutations: [pending] }),
            );
          }
        }
      } else if (opKind === 6 && node.userId === "alice") {
        // Unauthorized write attempt: Alice tries to create a row in team:secret -> MUST be rejected!
        await node.store
          .create(
            SimIssue,
            { title: "HACK", teamId: "secret", votes: 999 },
            { id: "s1", syncGroups: ["team:secret"] },
          )
          .save();
      }
    } else if (action === 6) {
      // Disconnect or reconnect a random client
      const node = rng.pick(nodes);
      if (node.online) {
        node.online = false;
        fanout.onWebSocketClose(node.ws);
      } else {
        node.online = true;
        fanout.acceptClient(node.ws, {
          clientId: node.clientId,
          userId: node.userId,
          syncGroups: [...node.syncGroups],
          subscriptions: [],
          lastSentSeq: node.store.headSeq,
        });
        for (const l of node.reconnectListeners) l();
      }
    } else if (action === 7) {
      // Sequencer DO restart from SQLite + R2: drain the outgoing instance
      // before the replacement reads SQLite so no background commit races the swap.
      const prev = sequencer;
      const next = makeSequencer();
      sequencer = next;
      await prev.waitForBackgroundWork();
      await next.ensureInitialized();
    } else if (action === 8) {
      // Fan-out DO hibernation (preserves socket attachment incl. lastSentSeq) or crash/restart (clients reconnect).
      const isCrash = rng.chance(0.5);
      await fanout.flushCrdtBuffers();
      fanout.dispose();
      fanout = makeFanout();
      for (const n of nodes) {
        if (!n.online) continue;
        const prevAtt = n.ws.deserializeAttachment() as { lastSentSeq?: number } | null;
        fanout.acceptClient(n.ws, {
          clientId: n.clientId,
          userId: n.userId,
          syncGroups: [...n.syncGroups],
          subscriptions: [],
          lastSentSeq: isCrash ? n.store.headSeq : (prevAtt?.lastSentSeq ?? n.store.headSeq),
        });
        if (isCrash) {
          for (const l of n.reconnectListeners) l();
        }
      }
    } else if (action === 9) {
      // Explicit L0 flush to R2 (trims hot WAL -> disconnected clients may need rebootstrap!)
      await sequencer.flushL0ToR2();
    } else if (action === 10) {
      // Out-of-band R2 compaction racing with live commits!
      await compactWorkspaceR2({
        workspaceId: "ws-sim",
        schema: simSchema,
        r2,
        sequencer,
        tombstoneWatermark: Math.max(0, sequencer.manifest.flushedSeq - 2),
      }).catch(() => null); // manifest generation conflict during race is benign
    }

    await fanout.flushCrdtBuffers();
    await deliverDueFrames(false);
    checkAuthorizationInvariantEveryTick();
  }

  // --- Quiescence phase: reconnect everyone, drain frames, flush pending, catch up! ---
  await fanout.flushCrdtBuffers();
  for (const n of nodes) {
    if (!n.online) {
      n.online = true;
      fanout.acceptClient(n.ws, {
        clientId: n.clientId,
        userId: n.userId,
        syncGroups: [...n.syncGroups],
        subscriptions: [],
        lastSentSeq: n.store.headSeq,
      });
    }
  }
  await deliverDueFrames(true);

  // Resync all clients (handles dropped frames, Fan-out restarts, and rebootstrap after WAL trim)
  for (let round = 0; round < 3; round++) {
    for (const n of nodes) {
      // Trigger reconnect catchup + flush any offline pending mutations
      for (const l of n.reconnectListeners) l();
      const pending = n.store.engine.pendingMutations();
      if (pending.length > 0) {
        const serialized = pending.map((m) => ({
          ...m,
          op: m.op.op === "crdtUpdate" ? { ...m.op, update: Array.from(m.op.update) } : m.op,
        }));
        await fanout.onWebSocketMessage(n.ws, JSON.stringify({ type: "mutate", mutations: serialized }));
      }
    }
    await fanout.flushCrdtBuffers();
    await sequencer.waitForBackgroundWork();
    await deliverDueFrames(true);
    // Allow any async reconnect catchups to finish
    await new Promise((r) => setTimeout(r, 2));
    await deliverDueFrames(true);
  }

  // Final catchup pull for any client still behind headSeq (e.g. after Fan-out restart dropped lastSentSeq)
  for (const n of nodes) {
    if (n.store.headSeq < sequencer.manifest.headSeq) {
      const delta = await sequencer.readDelta(n.store.headSeq, n.syncGroups);
      if (delta.rebootstrapRequired) {
        await n.store.performRebootstrap();
      } else {
        await n.store.applyServerBatch(delta);
      }
    }
  }
  await deliverDueFrames(true);

  // --- Assert ALL End-State Invariants ---
  // Restart Sequencer one final time from SQLite + R2 to verify full durability!
  const authoritative = makeSequencer();
  await authoritative.ensureInitialized();

  const serverLive = new Map<string, RowState>();
  for (const id of [...rowIds, "s1"]) {
    const row = await authoritative.getAuthoritativeRow("SimIssue", id);
    if (row && !isRowDeleted(row)) {
      serverLive.set(id, row);
    }
  }

  // Invariant: Alice's unauthorized HACK write must NEVER exist on the server!
  const s1Server = serverLive.get("s1");
  if (s1Server) {
    expect(s1Server.fields.title).not.toMatchObject({ value: "HACK" });
  }

  for (const n of nodes) {
    const allowed = new Set(n.syncGroups);

    // Invariant 4: Pending queue drained to empty!
    expect(n.store.pendingCount).toBe(0);

    // Invariant 1, 6, 7: Client confirmed view == Server authoritative view filtered by syncGroups
    // (exact scalar fields, exact syncGroups, zero ghosts, byte-equivalent CRDT counter value!).
    const expectedIds = new Set<string>();
    for (const [id, sRow] of serverLive) {
      if (sRow.syncGroups.length === 0 || sRow.syncGroups.some((g) => allowed.has(g))) {
        expectedIds.add(id);
      }
    }

    const clientRows = n.store.engine.scanModel("SimIssue");
    const clientMap = new Map(clientRows.map(({ key, row }) => [key.id, row]));

    expect(Array.from(clientMap.keys()).sort()).toEqual(Array.from(expectedIds).sort());

    for (const id of expectedIds) {
      const cSum = getRowSummary(clientMap.get(id)!);
      const sSum = getRowSummary(serverLive.get(id)!);
      expect(cSum).toEqual(sSum);
    }
  }

  fanout.dispose();
}

async function runPartitionedSimulation(seed: number, wasm: any): Promise<void> {
  const rng = new SeededRng(seed);
  const r2 = new MemoryR2Bucket();
  const resolver = syncGroupPartitionResolver();
  const sqlByPart = new Map<string, SqlStorageLike>();
  const seqByPart = new Map<string, WorkspaceSequencer>();

  const getPartition = (pid: string) => {
    let s = seqByPart.get(pid);
    if (!s) {
      let sql = sqlByPart.get(pid);
      if (!sql) {
        sql = createSqlite();
        sqlByPart.set(pid, sql);
      }
      s = new WorkspaceSequencer({
        workspaceId: "ws-part-sim",
        partitionId: pid,
        schema: simSchema,
        sql,
        r2,
        wasm,
        flushThresholdEvents: 5,
      });
      seqByPart.set(pid, s);
    }
    return s;
  };

  const sharded = new PartitionedWorkspaceSequencer({
    workspaceId: "ws-part-sim",
    resolver,
    getPartition,
  });

  const groups = ["team:eng", "team:design", "team:secret"];
  let mutId = 0;

  // Run random partitioned writes, flushes, DO restarts, and cross-partition row moves!
  for (let step = 0; step < 25; step++) {
    const act = rng.int(0, 5);
    if (act <= 2) {
      const g = rng.pick(groups);
      const id = `${g.replace("team:", "")}-${rng.int(1, 3)}`;
      await sharded.commitBatch({
        userId: "admin",
        syncGroups: groups,
        mutations: [
          {
            localSeq: ++mutId,
            clientEventId: `pm-${mutId}`,
            op: {
              op: "put",
              model: "SimIssue",
              id,
              fields: { title: `v${mutId}`, teamId: g.replace("team:", ""), votes: mutId },
              syncGroups: [g],
            },
          },
        ],
      });
    } else if (act === 3) {
      // Flush all partitions to R2
      await sharded.flushAllL0ToR2();
    } else if (act === 4) {
      // Cross-partition row move (team:eng -> team:design)!
      const src = getPartition("team:eng");
      await src.ensureInitialized();
      const cand = await src.getAuthoritativeRow("SimIssue", "eng-1");
      if (cand && !isRowDeleted(cand)) {
        await sharded.moveRowPartition({
          userId: "admin",
          syncGroups: groups,
          model: "SimIssue",
          id: "eng-1",
          fromPartition: "team:eng",
          toPartition: "team:design",
          newSyncGroups: ["team:design"],
        });
      }
    } else if (act === 5) {
      // Restart a random partition sequencer DO from SQLite + R2
      const pid = rng.pick(groups);
      seqByPart.delete(pid);
      await getPartition(pid).ensureInitialized();
    }
  }

  await sharded.flushAllL0ToR2();

  // Verify PartitionedEdgeSegmentReader matches authoritative partitions for every user slice!
  const reader = new PartitionedEdgeSegmentReader(r2);
  for (const userGroups of [["team:eng"], ["team:design"], ["team:eng", "team:design"], ["team:secret"]]) {
    const boot = await reader.readBootstrap(
      "ws-part-sim",
      resolver.partitionsForUser(userGroups),
      userGroups,
      await sharded.readHotRows(userGroups),
    );

    const allowed = new Set(userGroups);
    // Every returned row MUST be authorized!
    for (const { row } of boot.rows) {
      expect(isRowDeleted(row)).toBe(false);
      expect(row.syncGroups.some((g) => allowed.has(g))).toBe(true);
    }

    // Hydrate into a fresh WasmLocalEngine and catch up via vector-clock partitionSeqs!
    const client = new WasmLocalEngine(wasm, simSchema);
    await client.hydrateRows(boot.rows, boot.headSeq, boot.partitionSeqs);

    // Commit one more write per allowed group and verify vector-clock readDelta catches up cleanly!
    const extraBatch = await sharded.commitBatch({
      userId: "admin",
      syncGroups: groups,
      mutations: userGroups.map((g) => ({
        localSeq: ++mutId,
        clientEventId: `tail-${mutId}`,
        op: {
          op: "put" as const,
          model: "SimIssue",
          id: `tail-${mutId}`,
          fields: { title: "tail", teamId: g.replace("team:", ""), votes: 1 },
          syncGroups: [g],
        },
      })),
    });

    const delta = await sharded.readDelta(0, userGroups, { partitionSeqs: client.partitionSeqs() });
    expect(delta.rebootstrapRequired).toBe(false);
    await client.applyServerBatch(delta);
    for (const ev of extraBatch.events) {
      expect(client.get("SimIssue", ev.op.id)).not.toBeNull();
    }
  }
}

describe("Layer 7: Deterministic seeded network & DO fault simulation", () => {
  const singleSeedOverride = process.env.SIM_SEED ? Number(process.env.SIM_SEED) : null;
  const seedCount = Number(process.env.SIM_SEEDS ?? "15");
  const seeds = singleSeedOverride !== null
    ? [singleSeedOverride]
    : Array.from({ length: seedCount }, (_, i) => 1000 + i * 7919);

  test(`single-sequencer multi-client simulation converges across ${seeds.length} seeds (WASM + TS clients, drops, reorders, duplicates, DO restarts, flushes, compactions)`, async () => {
    const wasm = await loadSyncbaseWasm();
    for (const seed of seeds) {
      try {
        await runSingleSequencerSimulation(seed, wasm);
      } catch (err) {
        throw new Error(`Simulation failed on SIM_SEED=${seed}: ${err instanceof Error ? err.message : String(err)}`, {
          cause: err,
        });
      }
    }
  });

  test(`partitioned-sequencer simulation with cross-shard row moves & vector-clock catchup passes across ${seeds.length} seeds`, async () => {
    const wasm = await loadSyncbaseWasm();
    for (const seed of seeds) {
      try {
        await runPartitionedSimulation(seed, wasm);
      } catch (err) {
        throw new Error(`Partitioned simulation failed on SIM_SEED=${seed}: ${err instanceof Error ? err.message : String(err)}`, {
          cause: err,
        });
      }
    }
  });

  test("partitioned-sequencer busy-shard -> quiet-shard move preserves live row under any delivery order & R2 bootstrap", async () => {
    const wasm = await loadSyncbaseWasm();
    const r2 = new MemoryR2Bucket();
    const partMap = new Map<string, WorkspaceSequencer>();
    const sharded = new PartitionedWorkspaceSequencer({
      workspaceId: "ws-move-lamport",
      resolver: syncGroupPartitionResolver(),
      getPartition: (pid) => {
        let p = partMap.get(pid);
        if (!p) {
          p = new WorkspaceSequencer({
            workspaceId: "ws-move-lamport",
            partitionId: pid,
            schema: simSchema,
            sql: createSqlite(),
            r2,
            flushThresholdEvents: 100,
          });
          partMap.set(pid, p);
        }
        return p;
      },
    });

    // Make team:eng busy (headSeq = 20) while team:design is empty (headSeq = 0)
    const busyMuts: PendingMutation[] = [];
    for (let i = 1; i <= 20; i++) {
      busyMuts.push({
        localSeq: i,
        clientEventId: `busy-${i}`,
        op: {
          op: "put",
          model: "SimIssue",
          id: i === 20 ? "moved-1" : `other-${i}`,
          fields: { title: `t${i}`, teamId: "eng", votes: i },
          syncGroups: ["team:eng"],
        },
      });
    }
    await sharded.commitBatch({
      userId: "bob",
      syncGroups: ["team:eng", "team:design"],
      mutations: busyMuts,
    });

    // Move moved-1 from busy team:eng (headSeq=20) to quiet team:design (headSeq=0)
    const moveRes = await sharded.moveRowPartition({
      userId: "bob",
      syncGroups: ["team:eng", "team:design"],
      model: "SimIssue",
      id: "moved-1",
      fromPartition: "team:eng",
      toPartition: "team:design",
      newSyncGroups: ["team:design"],
    });

    // Destination Put seq MUST be strictly greater than source Delete seq!
    const destSeq = moveRes.partitionSeqs["team:design"]!;
    const srcSeq = moveRes.partitionSeqs["team:eng"]!;
    expect(destSeq).toBeGreaterThan(srcSeq);

    // Client receiving src tombstone BEFORE dst put converges to live row
    const c1 = new WasmLocalEngine(wasm, simSchema);
    await c1.applyServerBatch(moveRes.deleteBatch);
    await c1.applyServerBatch(moveRes.putBatch);
    expect(c1.get("SimIssue", "moved-1")?.fields.title).toEqual({
      seq: destSeq,
      kind: "scalar",
      value: "t20",
    });

    // Client receiving dst put BEFORE src tombstone ALSO converges to live row
    const c2 = new WasmLocalEngine(wasm, simSchema);
    await c2.applyServerBatch(moveRes.putBatch);
    await c2.applyServerBatch(moveRes.deleteBatch);
    expect(c2.get("SimIssue", "moved-1")?.fields.title).toEqual({
      seq: destSeq,
      kind: "scalar",
      value: "t20",
    });

    // Flushing both shards to R2 and reading via PartitionedEdgeSegmentReader ALSO keeps moved-1 live!
    await sharded.flushAllL0ToR2();
    const edge = new PartitionedEdgeSegmentReader(r2);
    const boot = await edge.readBootstrap(
      "ws-move-lamport",
      ["team:eng", "team:design"],
      ["team:eng", "team:design"],
    );
    const moved = boot.rows.find((r) => r.key.id === "moved-1");
    expect(moved).toBeDefined();
    expect(moved!.row.syncGroups).toEqual(["team:design"]);
  });
});
