import { Database } from "bun:sqlite";
import { describe, expect, test } from "bun:test";
import {
  type MutationOp,
  type PartitionCursorMap,
  type ConnectionState,
  type PendingMutation,
  PnCounterCrdtCodec,
  PnCounterDoc,
  type RowKey,
  type RowState,
  type SchemaDescriptor,
  type ServerBatch,
  type SyncTransport,
  SyncedStore,
  defineCommand,
  field,
  crdtField,
  isRowDeleted,
  model,
  Model,
} from "@syncbase/client";
import { loadSyncbaseWasm } from "@syncbase/wasm";
import { emittingTransport, hostStore } from "./host-helpers.ts";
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
import { rid } from "../../client/test/rid.ts";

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
  /** The store's engine host (RFC 0004 Phase 2b): it runs the sync loop. */
  tab: ReturnType<typeof hostStore>;
  ws: HibernatableWebSocket;
  batchListeners: Set<(b: ServerBatch) => void>;
  revokeListeners: Set<(groups: string[]) => void>;
  /** Opens a connection from a cursor: the client repairs and sends its waiting writes again. */
  open(lastSentSeq: number): Promise<void>;
  drop(): void;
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

  // Ends the running sequencer, as the process of a Durable Object does: what it still had to do never happens.
  let kill = () => {};
  const makeSequencer = () => {
    let dead = false;
    kill = () => { dead = true; };
    const alive = <A extends unknown[], R>(run: (...args: A) => R) => (...args: A) => {
      if (dead) throw new Error("the sequencer was restarted");
      return run(...args);
    };
    return new WorkspaceSequencer({
      workspaceId: "ws-sim",
      schema: simSchema,
      sql: { exec: alive(sql.exec), transactionSync: alive(sql.transactionSync!) } as SqlStorageLike,
      r2,
      wasm,
      commands: [upvoteCmd],
      flushThresholdEvents: 6,
      crdtCompactors: {
        "SimIssue.counter": (updates) => PnCounterCrdtCodec.mergeUpdates!(updates),
      },
      fanoutTargets: [
        {
          broadcastDelta: (b) => fanout.broadcastDelta(b),
        },
      ],
    });
  };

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
      },
    );

  fanout = makeFanout();

  let tick = 0;
  const s2cQueue: QueuedFrame[] = [];
  const clientConfigs = [
    { clientId: "c0", userId: "alice", syncGroups: ["team:eng"] },
    { clientId: "c1", userId: "bob", syncGroups: ["team:eng", "team:design"] },
    { clientId: "c2", userId: "carol", syncGroups: ["team:design"] },
    { clientId: "c3", userId: "dave", syncGroups: ["team:secret"] },
  ];

  const nodes: SimClientNode[] = [];

  for (let i = 0; i < clientConfigs.length; i++) {
    const cfg = clientConfigs[i]!;
    const batchListeners = new Set<(b: ServerBatch) => void>();
    const revokeListeners = new Set<(groups: string[]) => void>();
    const stateListeners = new Set<(state: ConnectionState) => void>();
    const state = (s: ConnectionState) => stateListeners.forEach((l) => l(s));
    let params: Parameters<SyncTransport["connect"]>[0];
    const drop = () => {
      if (!nodes[i]!.online) return;
      nodes[i]!.online = false;
      fanout.onWebSocketClose(ws);
      state("disconnected");
    };
    const open = async (lastSentSeq: number) => {
      nodes[i]!.online = true;
      // A connection has an object of its own, as on every server.
      const socket: HibernatableWebSocket = { ...connection, close: () => { if (ws === socket) drop(); } };
      nodes[i]!.ws = ws = socket;
      fanout.acceptClient(ws, {
        clientId: params.clientId,
        userId: params.userId,
        syncGroups: [...nodes[i]!.syncGroups],
        subscriptions: [...params.subscriptions],
        lastSentSeq,
      });
      await params.repair!([...nodes[i]!.syncGroups]);
      await params.drained!();
      if (nodes[i]!.online) state("connected");
    };

    let attachment: unknown = null;
    const connection: HibernatableWebSocket = {
      send: (raw) => {
        const node = nodes[i]!;
        if (!node.online) return; // dropped while disconnected
        const msg = reviveMsg(raw);
        // Fault injection: drop (~15%, not in the quiescence phase), duplicate (~12%), delay (0..3 ticks)
        if (msg.type === "delta" && tick <= 40 && rng.chance(0.15)) {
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
    let ws = connection;

    const transport: SyncTransport = {
      connect: (p) => {
        params = p;
        return open(p.lastSeq);
      },
      disconnect: drop,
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
        const hot = sequencer.readHotRows(groups as string[]);
        const boot = await edge.readBootstrap("ws-sim", groups as string[], hot);
        // Never stamp a headSeq read AFTER an async await (would skip concurrent commits).
        // boot.headSeq is the R2 manifest's flushedSeq; any hot WAL events > boot.headSeq
        // are safely caught up via delta.
        return { rows: boot.rows, headSeq: boot.headSeq, dataIds: (await sequencer.getHeadSeq()).dataIds };
      },
      fetchPartial: async () => ({ rows: [], firstSeq: sequencer.manifest.headSeq }),
      fetchDelta: async (lastSeq, groups, opts) => {
        return sequencer.readDelta(lastSeq, groups as string[], opts);
      },
      sendAwareness: () => {},
      onServerBatch: (l) => {
        batchListeners.add(l);
        return () => batchListeners.delete(l);
      },
      onAwareness: () => () => {},
      onRevoke: (l) => {
        revokeListeners.add(l);
        return () => revokeListeners.delete(l);
      },
      onConnectionState: (l) => {
        stateListeners.add(l);
        return () => stateListeners.delete(l);
      },
    };

    // A host-backed store: the host's sync loop takes the frames.
    const tab = hostStore({
      models: [SimIssue],
      commands: [upvoteCmd],
      transport,
      clientId: cfg.clientId,
      userId: cfg.userId,
      syncGroups: cfg.syncGroups,
    });
    const store = tab.store;

    nodes.push({
      clientId: cfg.clientId,
      userId: cfg.userId,
      syncGroups: [...cfg.syncGroups],
      online: true,
      store,
      tab,
      ws,
      batchListeners,
      revokeListeners,
      open,
      drop,
      maxObservedHeadSeq: 0,
      rebootstrapped: false,
    });
  }

  for (const n of nodes) {
    await n.store.connect();
    await n.tab.settled();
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
        for (const l of node.batchListeners) l(f.msg.batch);
      } else if (f.msg.type === "revoke") {
        node.syncGroups = node.syncGroups.filter((g) => !f.msg.removedGroups.includes(g));
        for (const l of node.revokeListeners) l(f.msg.removedGroups);
      }
      await node.tab.settled();
    }
  };

  const checkAuthorizationInvariantEveryTick = () => {
    for (const n of nodes) {
      const allowed = new Set(n.syncGroups);
      // Check every confirmed row in the host's engine directly!
      for (const id of [rid("i1"), rid("i2"), rid("i3"), rid("i4"), rid("s1")]) {
        const conf = n.tab.confirmed("SimIssue", id);
        if (conf && conf.syncGroups.length > 0) {
          expect(conf.syncGroups.some((g) => allowed.has(g))).toBe(true);
        }
      }
    }
  };

  // Run 40 simulation ticks with mixed client ops, network faults, DO restarts, flushes & compactions!
  const rowIds = [rid("i1"), rid("i2"), rid("i3"), rid("i4")];
  let writeSeq = 0;

  for (tick = 1; tick <= 40; tick++) {
    const action = rng.int(0, 11);

    if (action <= 5) {
      // Client mutation (Put, Patch, Delete, Command, CRDT counter, or unauthorized attempt)
      const node = rng.pick(nodes);
      const id = node.userId === "dave" ? rid("s1") : rng.pick(rowIds);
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
        const existing = await node.store.load(SimIssue, id);
        if (existing) {
          existing.title = `p${++writeSeq}`;
          await existing.save();
        }
      } else if (opKind === 2) {
        // Delete
        const existing = await node.store.load(SimIssue, id);
        if (existing) {
          await existing.delete();
        }
      } else if (opKind === 3) {
        // Semantic command (Bug 5: server expands to primitive patch!)
        const existing = await node.store.load(SimIssue, id);
        if (existing) {
          await node.store.runCommand(upvoteCmd, existing, { by: 1 });
        }
      } else if (opKind === 4) {
        // CRDT PN-Counter increment
        const existing = await node.store.load(SimIssue, id);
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
        const existing = await node.store.load(SimIssue, id);
        if (existing && existing.syncGroups.includes("team:eng") && existing.syncGroups.includes("team:design")) {
          // Send direct patch moving syncGroups via engine/transport
          // A raw write through the tab's port: the host applies it and sends it upstream.
          const cid = `${node.clientId}:move-${++writeSeq}`;
          node.store.cache!.client.mutate(
            {
              op: "patch",
              model: "SimIssue",
              id,
              fields: { title: `moved-${writeSeq}` },
              syncGroups: ["team:design"],
            },
            { clientEventId: cid },
          );
          await node.tab.settled();
        }
      } else if (opKind === 6 && node.userId === "alice") {
        // Unauthorized write attempt: Alice tries to create a row in team:secret -> MUST be rejected!
        await node.store
          .create(
            SimIssue,
            { title: "HACK", teamId: "secret", votes: 999 },
            { id: rid("s1"), syncGroups: ["team:secret"] },
          )
          .save();
      }
    } else if (action === 6) {
      // Disconnect or reconnect a random client
      const node = rng.pick(nodes);
      if (node.online) node.drop();
      else void node.open(node.tab.headSeq);
    } else if (action === 7) {
      // Sequencer DO restart from SQLite + R2, with no flush half done. A write on its way to the
      // old instance fails, and its client connects and sends it again.
      await sequencer.waitForBackgroundWork();
      kill();
      sequencer = makeSequencer();
      await sequencer.ensureInitialized();
    } else if (action === 8) {
      // Fan-out DO hibernation (preserves socket attachment incl. lastSentSeq) or crash/restart (clients reconnect).
      const isCrash = rng.chance(0.5);
      fanout.dispose();
      fanout = makeFanout();
      for (const n of nodes) {
        if (!n.online) continue;
        if (isCrash) {
          n.drop();
          void n.open(n.tab.headSeq);
          continue;
        }
        const prevAtt = n.ws.deserializeAttachment() as { lastSentSeq?: number } | null;
        fanout.acceptClient(n.ws, {
          clientId: n.clientId,
          userId: n.userId,
          syncGroups: [...n.syncGroups],
          subscriptions: [],
          lastSentSeq: prevAtt?.lastSentSeq ?? n.tab.headSeq,
        });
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

    await deliverDueFrames(false);
    checkAuthorizationInvariantEveryTick();
  }

  // --- Quiescence phase: reconnect everyone, drain frames, flush pending, catch up! ---
  for (const n of nodes) {
    if (!n.online) await n.open(n.tab.headSeq);
  }
  await deliverDueFrames(true);

  // Resync all clients (handles dropped frames, Fan-out restarts, and rebootstrap after WAL trim)
  for (let round = 0; round < 3; round++) {
    for (const n of nodes) {
      // Trigger reconnect catchup; the host sends its pending writes again on the new connection.
      n.drop();
      await n.open(n.tab.headSeq);
      await n.tab.settled();
    }
    await sequencer.waitForBackgroundWork();
    await deliverDueFrames(true);
    // Allow any async reconnect catchups to finish
    await new Promise((r) => setTimeout(r, 2));
    await deliverDueFrames(true);
  }

  // Final catchup pull for any client still behind headSeq (e.g. after Fan-out restart dropped lastSentSeq)
  for (const n of nodes) {
    if (n.tab.headSeq < sequencer.manifest.headSeq) {
      const delta = await sequencer.readDelta(n.tab.headSeq, n.syncGroups);
      if (delta.rebootstrapRequired) {
        await n.store.performRebootstrap();
      } else {
        for (const l of n.batchListeners) l(delta);
      }
      await n.tab.settled();
    }
  }
  await deliverDueFrames(true);

  // --- Assert ALL End-State Invariants ---
  // Restart Sequencer one final time from SQLite + R2 to verify full durability!
  const authoritative = makeSequencer();
  await authoritative.ensureInitialized();

  const serverLive = new Map<string, RowState>();
  for (const id of [...rowIds, rid("s1")]) {
    const row = await authoritative.getAuthoritativeRow("SimIssue", id);
    if (row && !isRowDeleted(row)) {
      serverLive.set(id, row);
    }
  }

  // Invariant: Alice's unauthorized HACK write must NEVER exist on the server!
  const s1Server = serverLive.get(rid("s1"));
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

    const clientRows = n.tab.confirmedRows("SimIssue");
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

  // A connected client of two of the groups, whose host names the partition of each write. It
  // misses some batches and gets others twice. IDs `clash-*` are used in every partition.
  const mine = ["team:design", "team:eng"];
  const link = emittingTransport();
  let open = false;
  let onState = (_state: "connected" | "disconnected") => {};
  link.transport.onConnectionState = (listener) => {
    onState = listener;
    return () => {};
  };
  link.transport.connect = async (params) => {
    open = true;
    await params.repair!(params.syncGroups as string[], await sharded.getHeadSeq(mine));
    await params.drained!();
    onState("connected");
  };
  link.transport.disconnect = () => {
    open = false;
    onState("disconnected");
  };
  link.transport.fetchBootstrap = async (allowed) => ({
    ...await new PartitionedEdgeSegmentReader(r2).readBootstrap("ws-part-sim", mine, allowed as string[], await sharded.readHotRows(allowed as string[])),
    dataIds: (await sharded.getHeadSeq(mine)).dataIds,
  });
  link.transport.fetchPartial = (req) => new PartitionedEdgeSegmentReader(r2).readPartial({ ...req, syncGroups: req.syncGroups as string[], workspaceId: "ws-part-sim",
    partitionIds: mine, schema: simSchema, tail: (m, pids) => sharded.readTail(m, pids) });
  link.transport.fetchDelta = (after, allowed, opts) => sharded.readDelta(after, allowed as string[], opts);
  // As the fan-out does: each batch says how far the source was before it, whatever the client got.
  const sent: PartitionCursorMap = {};
  const deliver = (batch: ServerBatch, { drop = 0, twice = 0 } = {}) => {
    const events = batch.events.filter((ev) => mine.includes(ev.partitionId!));
    if (events.length === 0) return;
    const prevPartitionSeqs: PartitionCursorMap = {};
    for (const [pid, seq] of Object.entries(batch.partitionSeqs ?? {})) {
      prevPartitionSeqs[pid] = Math.max(sent[pid] ?? 0, (events.find((ev) => ev.partitionId === pid)?.seq ?? 1) - 1);
      sent[pid] = Math.max(sent[pid] ?? 0, seq);
    }
    for (const { op } of events) ids.add(op.id);
    if (rng.chance(drop) || !open) return;
    for (let i = rng.chance(twice) ? 2 : 1; i > 0; i--) link.emit({ ...batch, events, rejected: [], prevPartitionSeqs });
  };
  const faults = { drop: 0.2, twice: 0.2 };
  const ids = new Set<string>();
  const committing = new Set<Promise<void>>();
  link.transport.sendMutations = async (mutations) => {
    for (const { op } of mutations) expect(mine).toContain(op.partition!);
    const commit = sharded.commitBatch({ userId: "me", syncGroups: mine, mutations });
    const done = commit.then(() => void committing.delete(done));
    committing.add(done);
    const { rejected, ackedClientEventIds, ...batch } = await commit;
    deliver({ ...batch, rejected: [] });
    if (rejected.length || ackedClientEventIds?.length) link.emit({ events: [], rejected, headSeq: 0, ...(ackedClientEventIds && { ackedClientEventIds }) });
  };
  const live = hostStore({ models: [SimIssue], transport: link.transport, syncGroups: mine, partitions: resolver, retryBaseDelayMs: 1 });
  const warn = console.warn;
  console.warn = () => {};
  try {
    await live.store.connect();

    // Run random partitioned writes, flushes, DO restarts, and rejected changes of owner!
    for (let step = 0; step < 40; step++) {
      const act = rng.int(0, 9);
      if (act >= 6) {
        const held = live.confirmedRows("SimIssue");
        const row = rng.chance(0.7) && held.length > 0 ? await live.store.load(SimIssue, rng.pick(held).key.id) : null;
        if (!row) {
          const g = rng.pick(mine);
          await live.store.create(SimIssue, { title: `c${step}`, teamId: g.slice(5), votes: step }, { id: rid(`own-${step}`), syncGroups: [g] }).save();
        } else if (rng.chance(0.2)) {
          await row.delete();
        } else {
          row.title = `edit-${row.teamId}-${step}`;
          await row.save();
        }
        if (rng.chance(0.7)) await live.settled();
      } else if (act <= 2) {
        const g = rng.pick(groups);
        const clash = rng.chance(0.4);
        const id = rid(clash ? `clash-${rng.int(1, 2)}` : `${g.replace("team:", "")}-${rng.int(1, 3)}`);
        if (clash && rng.chance(0.2)) {
          deliver(await sharded.commitBatch({ userId: "admin", syncGroups: groups, mutations: [
            { localSeq: ++mutId, clientEventId: `pm-${mutId}`, op: { op: "delete", partition: g, model: "SimIssue", id } }] }), faults);
          continue;
        }
        deliver(await sharded.commitBatch({
          userId: "admin",
          syncGroups: groups,
          mutations: [
            {
              localSeq: ++mutId,
              clientEventId: `pm-${mutId}`,
              op: {
                op: "put",
                partition: g,
                model: "SimIssue",
                id,
                // A put of a row that is there may name some of its fields.
                fields: { title: `v${mutId}`, teamId: g.replace("team:", ""), ...(clash && rng.chance(0.4) ? {} : { votes: mutId }) },
                syncGroups: [g],
              },
            },
          ],
        }), faults);
      } else if (act === 3) {
        // Flush all partitions to R2
        await sharded.flushAllL0ToR2();
      } else if (act === 4) {
        const src = getPartition("team:eng");
        await src.ensureInitialized();
        const cand = await src.getAuthoritativeRow("SimIssue", rid("eng-1"));
        if (cand && !isRowDeleted(cand)) {
          const conflict = await sharded.commitBatch({ userId: "admin", syncGroups: groups, mutations: [{
            clientEventId: `foreign-${step}`, localSeq: ++mutId,
            op: { op: "patch", partition: "team:eng", model: "SimIssue", id: rid("eng-1"), fields: {}, syncGroups: ["team:design"] },
          }] });
          // The connected client may have deleted the row meanwhile.
          const still = await src.getAuthoritativeRow("SimIssue", rid("eng-1"));
          if (still && !isRowDeleted(still)) expect(conflict.rejected[0]?.reason).toBe("immutable_partition_key");
          expect(conflict.rejected).toHaveLength(1);
        }
      } else if (act === 5) {
        // Restart a random partition sequencer DO from SQLite + R2
        const pid = rng.pick(groups);
        // One instance at a time: none of its writes is under way.
        while (committing.size > 0) await Promise.all(committing);
        seqByPart.delete(pid);
        await getPartition(pid).ensureInitialized();
      }
    }

    const until = async (done: () => boolean) => {
      for (let i = 0; i < 200 && !done(); i++) {
        await live.settled();
        if (i > 20) await new Promise((r) => setTimeout(r, 2)); // A reconnect.
      }
    };
    await until(() => live.store.hostSyncStatus!.pending === 0);
    // One more write in each of its partitions shows the client what it missed.
    for (const g of mine) {
      deliver(await sharded.commitBatch({ userId: "admin", syncGroups: groups, mutations: [{ localSeq: ++mutId, clientEventId: `pm-${mutId}`,
        op: { op: "put", partition: g, model: "SimIssue", id: rid(`last-${g}`), fields: { title: "last", teamId: g.slice(5), votes: 0 }, syncGroups: [g] } }] }));
    }
    const { partitionSeqs } = await sharded.getHeadSeq(mine);
    await until(() => !live.store.hostSyncStatus!.error && mine.every((g) => live.confirmed("SimIssue", rid(`last-${g}`))));
    const status = live.store.hostSyncStatus!;
    expect(status).toMatchObject({ error: null, pending: 0 });
    // A snapshot's rows can be ahead of its cursor.
    for (const g of mine) expect(live.store.partitionSeqs[g]!).toBeLessThanOrEqual(partitionSeqs![g]!);
    const shown = new Map(live.confirmedRows("SimIssue").map((r) => [r.key.id, r.row]));
    const stored = new Map<string, Array<[string, RowState]>>();
    for (const g of mine) {
      for (const id of ids) {
        const row = await getPartition(g).getAuthoritativeRow("SimIssue", id);
        if (!row || isRowDeleted(row)) continue;
        expect(`team:${row.fields.teamId!.value}`).toBe(g);
        stored.set(id, [...(stored.get(id) ?? []), [g, row]]);
      }
    }
    for (const [id, row] of shown) {
      // Every row is one partition's row whole, whatever the other one did.
      const [from, truth] = stored.get(id)!.find(([g]) => g === row.partition)!;
      expect({ id, from, fields: row.fields }).toEqual({ id, from, fields: truth.fields });
    }
    for (const [id, rows] of stored) {
      // The hidden row of a clash stays out until its next put when the shown one was deleted.
      if (![rid("clash-1"), rid("clash-2")].includes(id) || rows.length === 2) expect([id, shown.get(id)?.partition]).toEqual([id, rows[0]![0]]);
      if (rows.length === 2) {
        expect(status.idClashes?.map((c) => [c.key.id, c.shown, c.hidden])).toContainEqual([id, ...mine]);
      }
    }
  } finally {
    console.warn = warn;
    live.dispose();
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

    // A fresh host-backed store bootstraps them, then catches up via vector-clock partitionSeqs!
    const up = emittingTransport({ rows: boot.rows, headSeq: boot.headSeq, partitionSeqs: boot.partitionSeqs });
    const client = hostStore({ models: [SimIssue], transport: up.transport, syncGroups: userGroups });
    await client.store.connect();
    await client.settled();
    expect(client.store.partitionSeqs).toEqual(
      Object.fromEntries(Object.entries(boot.partitionSeqs ?? {}).filter(([, seq]) => seq > 0)),
    );

    // Commit one more write per allowed group and verify vector-clock readDelta catches up cleanly!
    const extraBatch = await sharded.commitBatch({
      userId: "admin",
      syncGroups: groups,
      mutations: userGroups.map((g) => ({
        localSeq: ++mutId,
        clientEventId: `tail-${mutId}`,
        op: {
          op: "put" as const,
          partition: g,
          model: "SimIssue",
          id: rid(`tail-${mutId}`),
          fields: { title: "tail", teamId: g.replace("team:", ""), votes: 1 },
          syncGroups: [g],
        },
      })),
    });

    const delta = await sharded.readDelta(0, userGroups, { partitionSeqs: client.store.partitionSeqs });
    expect(delta.rebootstrapRequired).toBe(false);
    up.emit(delta);
    await client.settled();
    for (const ev of extraBatch.events) {
      expect(client.confirmed("SimIssue", ev.op.id)).not.toBeNull();
    }
    client.dispose();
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

  test(`partitioned-sequencer simulation with immutable partition keys & vector-clock catchup passes across ${seeds.length} seeds`, async () => {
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
});
