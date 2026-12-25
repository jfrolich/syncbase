/**
 * RFC 0002 Wave 3: a multi-node hot WAL (`walStore`) behind the output gate,
 * speculative relay with the `durableSeq` watermark, fencing, the fan-out
 * bus, and the Phase 3 gaps of the partitioned reader and worker.
 */

import { loadSyncbaseWasm } from "@syncbase/wasm";
import { describe, expect, test } from "bun:test";
import { autorun } from "@syncbase/reactive";
import {
  Model,
  type ConnectionState,
  type PendingMutation,
  type RustWasmModule,
  createInProcessHost,
  type ServerBatch,
  SyncedStore,
  type SyncTransport,
  buildSchemaDescriptor,
  field,
  model,
} from "@syncbase/client";
import {
  EdgeSegmentReader,
  FaultInjectingObjectStore,
  type HibernatableWebSocket,
  InProcessFanoutBus,
  type ManifestV2,
  MemoryObjectStore,
  ObjectEpochWalStore,
  PartitionedEdgeSegmentReader,
  PartitionedWorkspaceSequencer,
  type R2BucketLike,
  WalFencedError,
  WorkspaceFanout,
  WorkspaceSequencer,
  compactLeveledOnce,
  createSyncbaseWorker,
  epochWalDir,
  objectStoreAsR2Bucket,
  segmentObjectKey,
  syncGroupPartitionResolver,
  workspaceStoragePrefix,
  createWasmSegmentCodec,
} from "../src/index.ts";
import { at, bunSqlite, entry, put, schema as issueSchema, uniqueTag } from "./phase3-helpers.ts";
import { deferred, listing, tick } from "./wal-test-helpers.ts";
import { rid } from "../../client/test/rid.ts";

@model({ name: "Note", loadStrategy: "instant" })
class Note extends Model {
  @field() accessor text = "";
}

const WS = "ws-spec";
const PREFIX = workspaceStoragePrefix(WS);
const GROUPS = ["team:all"];
const schema = buildSchemaDescriptor([Note]);
const wasm = await loadSyncbaseWasm();
const codec = createWasmSegmentCodec(wasm);

async function until(cond: () => boolean, what: string, timeoutMs = 2_000): Promise<void> {
  const start = Date.now();
  while (!cond()) {
    if (Date.now() - start > timeoutMs) throw new Error(`timed out waiting for ${what}`);
    await tick(2);
  }
}

/** A shared bucket whose WAL batch PUTs can be held back, like a slow or partitioned object store. */
function makeBucket() {
  const inner = new MemoryObjectStore();
  let gate: ReturnType<typeof deferred<void>> | null = null;
  let waiting = 0;
  const store = new FaultInjectingObjectStore(inner, {
    delayMs: (op, key) => (op === "put" && gate !== null && /\/wal\/e\d+\/\d+\.sbwal$/.test(key) ? 1 : 0),
    sleep: async () => {
      waiting++;
      try {
        await gate?.promise;
      } finally {
        waiting--;
      }
    },
  });
  return {
    inner,
    store,
    /** The same bucket as another process sees it: its writes are never held back. */
    direct: new FaultInjectingObjectStore(inner),
    /** WAL PUTs issued from now on wait for `unblockWal()`. */
    blockWal() {
      gate ??= deferred<void>();
    },
    unblockWal() {
      const g = gate;
      gate = null;
      g?.resolve();
    },
    get blockedPuts() {
      return waiting;
    },
  };
}

interface Owner {
  sequencer: WorkspaceSequencer;
  fanout: WorkspaceFanout;
  fencedCalls: number;
}

function makeOwner(
  bucket: ReturnType<typeof makeBucket>,
  epoch: number,
  options: Partial<ConstructorParameters<typeof WorkspaceSequencer>[0]> = {},
  store: FaultInjectingObjectStore = bucket.store,
): Owner {
  const owner = { fencedCalls: 0 } as Owner;
  owner.sequencer = new WorkspaceSequencer({
    workspaceId: WS,
    schema,
    objectStore: store,
    segmentCodec: codec,
    flushThresholdEvents: 1_000_000,
    flushThresholdBytes: 0,
    walStore: new ObjectEpochWalStore(store, PREFIX, { retryBaseDelayMs: 1 }),
    ownerEpoch: epoch,
    speculativeRelay: true,
    fanoutTargets: [{ broadcastDelta: (b) => owner.fanout.broadcastDelta(b) }],
    onFenced: () => {
      owner.fencedCalls++;
    },
    ...options,
  });
  owner.fanout = new WorkspaceFanout({ storage: { sql: bunSqlite() } }, owner.sequencer, { hotTailMaxEvents: 0 });
  return owner;
}

function reviveBatch(raw: string | ArrayBuffer | Uint8Array): { type: string; batch: ServerBatch } {
  return JSON.parse(typeof raw === "string" ? raw : new TextDecoder().decode(raw as Uint8Array));
}

/** A client on a socket of whichever owner `server.current` points at. */
function makeClient(server: { current: Owner; r2: R2BucketLike }, userId: string) {
  const batchListeners = new Set<(b: ServerBatch) => void>();
  const stateListeners = new Set<(state: ConnectionState) => void>();
  const received: ServerBatch[] = [];
  let online = false;
  let attachment: unknown = null;
  let attachedTo: Owner | null = null;
  let params: Parameters<SyncTransport["connect"]>[0] | null = null;
  const ws: HibernatableWebSocket = {
    send: (raw) => {
      if (!online) return;
      const msg = reviveBatch(raw);
      if (msg.type !== "delta") return;
      received.push(msg.batch);
      for (const l of batchListeners) l(msg.batch);
    },
    close: () => {},
    serializeAttachment: (a) => {
      attachment = JSON.parse(JSON.stringify(a));
    },
    deserializeAttachment: () => attachment,
  };
  const state = (s: ConnectionState) => stateListeners.forEach((l) => l(s));
  const attach = async () => {
    attachedTo = server.current;
    attachedTo.fanout.acceptClient(ws, {
      clientId: params!.clientId,
      userId,
      syncGroups: GROUPS,
      subscriptions: [],
      lastSentSeq: params!.lastSeq,
    });
    online = true;
    await params!.repair!(GROUPS);
    await params!.drained!();
    state("connected");
  };
  const transport: SyncTransport = {
    connect: async (p) => {
      params = p;
      await attach();
    },
    disconnect: () => {
      online = false;
      attachedTo?.fanout.onWebSocketClose(ws);
    },
    sendMutations: async (mutations: PendingMutation[]) => {
      if (!online || !attachedTo) return;
      await attachedTo.fanout
        .onWebSocketMessage(ws, JSON.stringify({ type: "mutate", mutations }))
        .catch(() => {}); // a dead owner: the mutation stays pending
    },
    updateSubscriptions: async () => {},
    fetchBootstrap: async (groups) => {
      const seq = server.current.sequencer;
      const hot = await seq.withDurableSnapshot(() => seq.readHotRows(groups as string[]));
      const boot = await new EdgeSegmentReader(server.r2, codec).readBootstrap(WS, groups as string[], hot);
      return { rows: boot.rows, headSeq: boot.headSeq };
    },
    fetchPartial: async () => ({ rows: [], firstSeq: 0 }),
    fetchDelta: (lastSeq, groups, opts) => server.current.sequencer.readDelta(lastSeq, groups as string[], opts),
    sendAwareness: () => {},
    onServerBatch: (l) => {
      batchListeners.add(l);
      return () => batchListeners.delete(l);
    },
    onAwareness: () => () => {},
    onConnectionState: (l) => {
      stateListeners.add(l);
      return () => stateListeners.delete(l);
    },
  };
  // A host-backed store (RFC 0004 Phase 2b): the host runs the sync loop and the speculative relay.
  const host = createInProcessHost({ models: [Note], wasm: wasm as unknown as RustWasmModule, transport, opfsOptions: { getOpfsRoot: async () => null } });
  const store = new SyncedStore({ models: [Note], host, userId, syncGroups: GROUPS, clientId: `client-${userId}` });
  // A mounted list of the notes: the tab's cache keeps them current (what `texts()` reads).
  autorun(() => void store.all(Note));
  return {
    store,
    host,
    received,
    /** The row as the tab shows it (asks the host for it once; reads the cache after). */
    get(id: string): Note | undefined {
      const m = store.get(Note, id);
      if (!m) void store.load(Note, id).catch(() => {});
      return m;
    },
    /** The connection drops (the owner died): nothing more arrives or is sent. */
    drop() {
      online = false;
      attachedTo?.fanout.onWebSocketClose(ws);
      attachedTo = null;
      state("disconnected");
    },
    /** Reconnect to the current owner, as `WebSocketSyncTransport` does after a backoff. */
    reconnect: () => void attach(),
    texts(): string[] {
      return store
        .all(Note)
        .map((n) => n.text)
        .sort();
    },
  };
}

function setup(options: Partial<ConstructorParameters<typeof WorkspaceSequencer>[0]> = {}) {
  const bucket = makeBucket();
  const server = { current: makeOwner(bucket, 1, options), r2: objectStoreAsR2Bucket(bucket.store) };
  return { bucket, server };
}

async function rootManifest(bucket: ReturnType<typeof makeBucket>): Promise<ManifestV2> {
  return JSON.parse(await (await bucket.inner.get(`${PREFIX}/manifest.json`))!.text()) as ManifestV2;
}

describe("RFC 0002: speculative relay and the durableSeq watermark", () => {
  test("collaborators get a batch before its WAL PUT resolves; the author holds the mutation until durableSeq covers it", async () => {
    const { bucket, server } = setup();
    const author = makeClient(server, "alice");
    const reader = makeClient(server, "bob");
    await author.store.connect();
    await reader.store.connect();
    const seq = server.current.sequencer;

    bucket.blockWal();
    const note = author.store.create(Note, { text: "fast" }, { id: rid("n1"), syncGroups: GROUPS });
    await note.save();
    await until(() => reader.get(rid("n1")) !== undefined, "the collaborator to see the note");

    // The PUT has not landed: nothing is in the WAL directory, yet both clients show the note.
    expect(bucket.blockedPuts).toBe(1);
    expect(await listing(bucket.inner, epochWalDir(PREFIX, 1))).toEqual({});
    expect(reader.get(rid("n1"))?.text).toBe("fast");
    expect(seq.manifest.headSeq).toBe(1);
    expect(seq.durableSeq).toBe(0);
    expect(reader.store.headSeq).toBe(1);
    expect(reader.store.durableSeq).toBe(0);
    expect(reader.received.at(-1)).toMatchObject({ headSeq: 1, durableSeq: 0 });
    // The engine counts the write as committed, but the store keeps it for a replay.
    await until(() => author.store.provisionalMutationCount === 1, "the author to hold its mutation");
    expect(author.store.pendingCount).toBe(0);
    expect(author.store.durableSeq).toBe(0);
    // A delta read says the same: the event is there, above the watermark.
    expect(await seq.readDelta(0, GROUPS)).toMatchObject({ headSeq: 1, durableSeq: 0 });

    bucket.unblockWal();
    await until(() => author.store.provisionalMutationCount === 0, "the author to release its mutation");
    await until(() => reader.store.durableSeq === 1, "the collaborator to see the watermark");
    expect(seq.durableSeq).toBe(1);
    expect(author.store.durableSeq).toBe(1);
    expect(reader.received.at(-1)).toEqual({ events: [], rejected: [], headSeq: 0, durableSeq: 1 });
    expect(Object.keys(await listing(bucket.inner, epochWalDir(PREFIX, 1)))).toEqual(["0000000001.sbwal"]);
    expect((await seq.readDelta(0, GROUPS)).durableSeq).toBeUndefined();

    author.store.dispose();
    reader.store.dispose();
  });

  test("several pipelined batches: the watermark advances in order and one batch of acks covers them", async () => {
    const { bucket, server } = setup();
    const author = makeClient(server, "alice");
    const reader = makeClient(server, "bob");
    await author.store.connect();
    await reader.store.connect();

    bucket.blockWal();
    for (let i = 1; i <= 3; i++) {
      await author.store.create(Note, { text: `p${i}` }, { id: rid(`p${i}`), syncGroups: GROUPS }).save();
    }
    await until(() => reader.texts().length === 3, "three provisional notes");
    expect(bucket.blockedPuts).toBe(3); // pipelined, not serialized
    expect(author.store.provisionalMutationCount).toBe(3);
    expect(reader.store.durableSeq).toBe(0);

    bucket.unblockWal();
    await until(() => reader.store.durableSeq === 3 && author.store.provisionalMutationCount === 0, "durableSeq 3");
    const marks = reader.received.filter((b) => b.events.length === 0).map((b) => b.durableSeq!);
    expect(marks).toEqual([...marks].sort((a, b) => a - b));
    expect(marks.at(-1)).toBe(3);

    author.store.dispose();
    reader.store.dispose();
  });

  test("owner dies before the WAL PUT lands: collaborators roll back, the author resends, nothing is lost and no ghost survives", async () => {
    const { bucket, server } = setup();
    const old = server.current;
    const author = makeClient(server, "alice");
    const reader = makeClient(server, "bob");
    await author.store.connect();
    await reader.store.connect();

    // Durable before the fault.
    await author.store.create(Note, { text: "durable" }, { id: rid("n1"), syncGroups: GROUPS }).save();
    await until(() => reader.store.durableSeq === 1 && author.store.provisionalMutationCount === 0, "n1 durable");

    // Relayed, never made durable.
    bucket.blockWal();
    await author.store.create(Note, { text: "in flight" }, { id: rid("n2"), syncGroups: GROUPS }).save();
    await until(() => reader.get(rid("n2")) !== undefined, "the provisional note on the collaborator");
    expect(reader.texts()).toEqual(["durable", "in flight"]);
    expect(reader.store.headSeq).toBe(2);
    expect(reader.store.durableSeq).toBe(1);
    expect(author.store.provisionalMutationCount).toBe(1);

    // The owner is gone: its sockets drop, its PUT is still on the wire.
    author.drop();
    reader.drop();

    // A new owner (another process, so its own connection to the bucket) takes over with the next epoch.
    const next = makeOwner(bucket, 2, {}, bucket.direct);
    await next.sequencer.ensureInitialized();
    expect(next.sequencer.manifest.headSeq).toBe(1);
    // The fencing contract: the recovered batch is in a segment and a pack, in
    // the same manifest that carries the new epoch, and epoch 1 is sealed at its first gap.
    const root = await rootManifest(bucket);
    expect(root.epoch).toBe(2);
    expect(root.flushedSeq).toBe(1);
    expect(root.l0).toHaveLength(1);
    const e1 = await listing(bucket.inner, epochWalDir(PREFIX, 1));
    expect(e1["0000000002.sbwal"]).toBe(0); // the seal
    expect(e1["0000000001.floor"]).toBeGreaterThan(0); // batch 1 was consolidated, not lost
    expect(e1["0000000001.sbwal"]).toBeUndefined();

    // Someone else writes on the new owner: seq 2 now means something else than what the clients saw.
    server.current = next;
    const other = makeClient(server, "carol");
    await other.store.connect();
    await other.store.create(Note, { text: "after takeover" }, { id: rid("n3"), syncGroups: GROUPS }).save();
    await until(() => next.sequencer.durableSeq === 2, "n3 durable on the new owner");

    // The collaborator comes back first: its provisional event is gone, the new seq 2 is there.
    reader.reconnect();
    await until(() => reader.get(rid("n3")) !== undefined && reader.get(rid("n2")) === undefined, "the collaborator to roll back");
    expect(reader.texts()).toEqual(["after takeover", "durable"]);
    expect(reader.store.headSeq).toBe(2);

    // The author comes back: it rolls back too, then sends the held mutation again.
    author.reconnect();
    await until(() => next.sequencer.manifest.headSeq === 3, "the author's write to commit on the new owner");
    const all = ["after takeover", "durable", "in flight"];
    await until(() => author.texts().length === 3 && reader.texts().length === 3 && other.texts().length === 3, "all clients to converge");
    expect(author.texts()).toEqual(all);
    expect(reader.texts()).toEqual(all);
    expect(other.texts()).toEqual(all);
    await until(() => author.store.pendingCount === 0 && author.store.provisionalMutationCount === 0, "the author to drain");
    for (const c of [author, reader, other]) expect(c.store.headSeq).toBe(3);
    // The same write, the same client event id, committed exactly once.
    const delta = await next.sequencer.readDelta(1, GROUPS);
    expect(delta.events.map((e) => e.op.id)).toEqual([rid("n3"), rid("n2")]);

    // The old owner's PUT finally reaches the store: the seal turns it away.
    expect(old.fencedCalls).toBe(0);
    bucket.unblockWal();
    await until(() => old.sequencer.fenced, "the old owner to notice it is fenced");
    expect(old.fencedCalls).toBe(1);
    await expect(
      old.sequencer.commitBatch({
        userId: "alice",
        syncGroups: GROUPS,
        mutations: [{ localSeq: 1, clientEventId: "zombie-1", op: { op: "put", model: "Note", id: "z", fields: { text: "zombie" }, syncGroups: GROUPS } }],
      }),
    ).rejects.toBeInstanceOf(WalFencedError);
    expect(old.fencedCalls).toBe(1);
    // Neither its flush nor anything else of it reaches the manifest.
    await expect(old.sequencer.flushL0ToR2()).rejects.toBeInstanceOf(WalFencedError);
    expect((await rootManifest(bucket)).epoch).toBe(2);

    // A fresh client sees exactly the three notes.
    const fresh = makeClient(server, "dave");
    await fresh.store.connect();
    expect(fresh.texts()).toEqual(all);

    for (const c of [author, reader, other, fresh]) c.store.dispose();
  });

  test("the write did land: the new owner recovers it and acknowledges the author's resend instead of applying it twice", async () => {
    const { bucket, server } = setup();
    const author = makeClient(server, "alice");
    await author.store.connect();
    await author.store.create(Note, { text: "one" }, { id: rid("n1"), syncGroups: GROUPS }).save();
    await until(() => author.store.provisionalMutationCount === 0, "n1 durable");

    // The author's connection drops between the relay and the watermark, but the PUT made it.
    const seq = server.current.sequencer;
    const origBroadcast = server.current.fanout.broadcastDelta.bind(server.current.fanout);
    server.current.fanout.broadcastDelta = async (batch) => {
      if (batch.events.length === 0) return; // the watermark is lost with the connection
      await origBroadcast(batch);
    };
    await author.store.create(Note, { text: "two" }, { id: rid("n2"), syncGroups: GROUPS }).save();
    await until(() => seq.durableSeq === 2, "n2 durable on the old owner");
    expect(author.store.provisionalMutationCount).toBe(1);
    author.drop();

    const next = makeOwner(bucket, 2);
    await next.sequencer.ensureInitialized();
    expect(next.sequencer.manifest.headSeq).toBe(2);
    server.current = next;
    author.reconnect();
    await until(() => author.store.pendingCount === 0 && author.store.provisionalMutationCount === 0 && author.texts().length === 2, "the author to settle");
    expect(author.texts()).toEqual(["one", "two"]);
    expect(next.sequencer.manifest.headSeq).toBe(2); // no second commit

    author.store.dispose();
  });

  test("without speculativeRelay the output gate holds the ack and the broadcast until the WAL PUT resolves", async () => {
    const { bucket, server } = setup({ speculativeRelay: false });
    const reader = makeClient(server, "bob");
    await reader.store.connect();
    const seq = server.current.sequencer;

    bucket.blockWal();
    let acked: ServerBatch | null = null;
    const commit = seq
      .commitBatch({
        userId: "alice",
        syncGroups: GROUPS,
        mutations: [{ localSeq: 1, clientEventId: "g-1", op: { op: "put", model: "Note", id: rid("g1"), fields: { text: "gated" }, syncGroups: GROUPS } }],
      })
      .then((b) => (acked = b));
    await until(() => bucket.blockedPuts === 1, "the WAL PUT to start");
    await tick(20);
    expect(acked).toBeNull();
    expect(reader.received).toHaveLength(0);
    expect(reader.get(rid("g1"))).toBeUndefined();
    // Not visible to delta readers either, and a durable snapshot waits for it.
    expect(await seq.readDelta(0, GROUPS)).toMatchObject({ events: [], headSeq: 0 });
    let snapshotHead = -1;
    const snapshot = seq.withDurableSnapshot(() => (snapshotHead = seq.manifest.headSeq));
    await tick(5);
    expect(snapshotHead).toBe(-1);

    bucket.unblockWal();
    await commit;
    await snapshot;
    expect(snapshotHead).toBe(1);
    expect(acked!.headSeq).toBe(1);
    expect(acked!.durableSeq).toBeUndefined();
    await until(() => reader.get(rid("g1")) !== undefined, "the broadcast after durability");
    expect(reader.received[0]!.durableSeq).toBeUndefined();
    expect(reader.store.durableSeq).toBe(reader.store.headSeq);

    reader.store.dispose();
  });

  test("readDurableTail answers at once with the rows as of durableSeq while WAL appends are in flight", async () => {
    // Appends of the batches in `held` wait until released, each on its own.
    const held = new Map<number, ReturnType<typeof deferred<void>>>();
    const started = deferred<void>();
    const bucket = makeBucket();
    const wal = new ObjectEpochWalStore(bucket.store, PREFIX, { retryBaseDelayMs: 1 });
    const append = wal.append.bind(wal);
    wal.append = async (epoch, batchNum, batch) => {
      if (batchNum === 2) started.resolve();
      await held.get(batchNum)?.promise;
      return append(epoch, batchNum, batch);
    };
    const seq = makeOwner(bucket, 1, { speculativeRelay: false, walStore: wal }).sequencer;
    const note = (cid: string, op: Record<string, unknown>) => ({ localSeq: 1, clientEventId: cid, op: { model: "Note", syncGroups: GROUPS, ...op } as never });
    const [a, b, c] = [rid("a"), rid("b"), rid("c")] as const;
    const commit = (...mutations: ReturnType<typeof note>[]) => seq.commitBatch({ userId: "alice", syncGroups: GROUPS, mutations });
    const rows = async () => {
      const tail = (await seq.readDurableTail("Note"))[""]!;
      return {
        headSeq: tail.headSeq,
        rows: Object.fromEntries(tail.rows.map((r) => [r.key.id, r.row.deletedAt === null ? r.row.fields.text?.value : "deleted"])),
      };
    };
    await commit(note("a1", { op: "put", id: rid("a"), fields: { text: "one" } }), note("c1", { op: "put", id: rid("c"), fields: { text: "keep" } }));
    const durable = await rows();
    expect(durable).toEqual({ headSeq: 2, rows: { [a]: "one", [c]: "keep" } });

    held.set(2, deferred<void>());
    held.set(3, deferred<void>());
    let acked = 0;
    // Batch 2 changes a row of the tail, adds one and deletes one; batch 3 changes a row again.
    const first = commit(
      note("a2", { op: "patch", id: rid("a"), fields: { text: "two" } }),
      note("b1", { op: "put", id: rid("b"), fields: { text: "new" } }),
      note("c2", { op: "delete", id: rid("c") }),
    ).then(() => acked++);
    const second = commit(note("a3", { op: "patch", id: rid("a"), fields: { text: "three" } })).then(() => acked++);
    await started.promise;

    // Not held up by the appends, and none of their rows show.
    const during = await Promise.race([rows(), tick(50).then(() => "blocked" as const)]);
    expect(during).toEqual(durable);
    expect(await seq.readDurableTail("Note")).toBe(await seq.readDurableTail("Note"));
    // Ordinary tail reads must also stop at the last published commit.
    const live = (await seq.readTail("Note"))[""]!;
    expect(live.headSeq).toBe(2);
    expect(live.rows.find((r) => r.key.id === rid("a"))!.row.fields.text?.value).toBe("one");
    expect(acked).toBe(0);

    // Batch 2 lands: its rows show; batch 3's change of `a` still does not. A reader holding
    // the rows before is handed only the rows batch 2 wrote, as of batch 2.
    const beforeRows = (await seq.readDurableTail("Note"))[""]!.rows;
    held.get(2)!.resolve();
    await first;
    expect(seq.durableSeq).toBe(5);
    expect(await rows()).toEqual({ headSeq: 5, rows: { [a]: "two", [b]: "new", [c]: "deleted" } });
    const text = (r: { row: { deletedAt: number | null; fields: Record<string, { value?: unknown }> } }) =>
      r.row.deletedAt === null ? r.row.fields.text?.value : "deleted";
    const afterTwo = (await seq.readDurableTail("Note"))[""]!;
    expect(afterTwo.delta?.base).toBe(beforeRows);
    expect(Object.fromEntries(afterTwo.delta!.upserts.map((r) => [r.key.id, text(r)]))).toEqual({ [a]: "two", [b]: "new", [c]: "deleted" });

    held.get(3)!.resolve();
    await second;
    expect(await rows()).toEqual({ headSeq: 6, rows: { [a]: "three", [b]: "new", [c]: "deleted" } });
    const afterThree = (await seq.readDurableTail("Note"))[""]!;
    expect(afterThree.delta?.base).toBe(afterTwo.rows);
    expect(afterThree.delta!.upserts.map((r) => [r.key.id, text(r)])).toEqual([[rid("a"), "three"]]);
  });

  test("consolidation only ever covers durable events, and trims the epoch WAL behind a floor marker", async () => {
    const { bucket, server } = setup();
    const seq = server.current.sequencer;
    const commitNote = (name: string) =>
      seq.commitBatch({
        userId: "alice",
        syncGroups: GROUPS,
        mutations: [{ localSeq: 1, clientEventId: `c-${name}`, op: { op: "put", model: "Note", id: rid(name), fields: { text: name }, syncGroups: GROUPS } }],
      });
    await commitNote("a");
    await until(() => seq.durableSeq === 1, "a durable");

    bucket.blockWal();
    await commitNote("b"); // speculative: returns at once
    let flushed = false;
    const flush = seq.flushL0ToR2().then(() => (flushed = true));
    await tick(20);
    expect(flushed).toBe(false); // waits for batch 2 instead of writing it into a segment early
    expect((await rootManifest(bucket)).flushedSeq).toBe(0);
    bucket.unblockWal();
    await flush;

    const root = await rootManifest(bucket);
    expect(root).toMatchObject({ epoch: 1, flushedSeq: 2 });
    expect(await listing(bucket.inner, epochWalDir(PREFIX, 1))).toEqual({ "0000000002.floor": expect.any(Number) });

    // A wake at the next epoch finds nothing to recover and keeps the data.
    const next = makeOwner(bucket, 2);
    await next.sequencer.ensureInitialized();
    expect(next.sequencer.manifest).toMatchObject({ headSeq: 2, flushedSeq: 2 });
    expect((await rootManifest(bucket)).epoch).toBe(2);
    // Dedup survives the consolidation without DO SQLite.
    const again = await next.sequencer.commitBatch({
      userId: "alice",
      syncGroups: GROUPS,
      mutations: [{ localSeq: 1, clientEventId: "c-a", op: { op: "put", model: "Note", id: rid("a"), fields: { text: "again" }, syncGroups: GROUPS } }],
    });
    expect(again.events).toEqual([]);
    expect(again.ackedClientEventIds).toEqual(["c-a"]);
  });

  test("committed batches and watermarks reach a fan-out shard in another process through the FanoutBus", async () => {
    const bucket = makeBucket();
    const bus = new InProcessFanoutBus();
    const owner = makeOwner(bucket, 1, { fanoutBus: bus, fanoutTargets: [] });
    const server = { current: owner, r2: objectStoreAsR2Bucket(bucket.store) };
    // The remote shard: its own WorkspaceFanout, fed only by the bus.
    const shard: Owner = {
      sequencer: owner.sequencer,
      fanout: new WorkspaceFanout({ storage: { sql: bunSqlite() } }, owner.sequencer, { hotTailMaxEvents: 0 }),
      fencedCalls: 0,
    };
    const detach = shard.fanout.attachFanoutBus(bus, PREFIX);
    const remote = makeClient({ current: shard, r2: server.r2 }, "bob");
    await remote.store.connect();

    bucket.blockWal();
    await owner.sequencer.commitBatch({
      userId: "alice",
      syncGroups: GROUPS,
      mutations: [{ localSeq: 1, clientEventId: "bus-1", op: { op: "put", model: "Note", id: rid("b1"), fields: { text: "over the bus" }, syncGroups: GROUPS } }],
    });
    await until(() => remote.get(rid("b1")) !== undefined, "the delta over the bus");
    expect(remote.store.durableSeq).toBe(0);
    bucket.unblockWal();
    await until(() => remote.store.durableSeq === 1, "the watermark over the bus");

    detach();
    await owner.sequencer.commitBatch({
      userId: "alice",
      syncGroups: GROUPS,
      mutations: [{ localSeq: 1, clientEventId: "bus-2", op: { op: "put", model: "Note", id: rid("b2"), fields: { text: "unheard" }, syncGroups: GROUPS } }],
    });
    await owner.sequencer.waitForBackgroundWork();
    await tick(5);
    expect(remote.get(rid("b2"))).toBeUndefined();
    remote.store.dispose();
  });
});

describe("RFC 0002 Phase 3 gaps: partitioned reader and worker", () => {
  const P_WS = "ws-part";
  const resolver = syncGroupPartitionResolver();
  const partPrefix = (pid: string) => workspaceStoragePrefix(P_WS, pid);

  function partitioned(store: MemoryObjectStore, options: Partial<ConstructorParameters<typeof WorkspaceSequencer>[0]> = {}) {
    const parts = new Map<string, WorkspaceSequencer>();
    const router = new PartitionedWorkspaceSequencer({
      workspaceId: P_WS,
      resolver,
      getPartition: (pid) => {
        let seq = parts.get(pid);
        if (!seq) {
          seq = new WorkspaceSequencer({
            workspaceId: P_WS,
            partitionId: pid,
            schema: issueSchema,
            sql: bunSqlite(),
            objectStore: store,
            segmentCodec: codec,
            flushThresholdEvents: 1_000_000,
            flushThresholdBytes: 0,
            ...options,
          });
          parts.set(pid, seq);
        }
        return seq;
      },
    });
    return { router, parts };
  }

  test("PartitionedEdgeSegmentReader reloads the manifests once when a compaction deleted a segment it was about to read", async () => {
    const store = new MemoryObjectStore();
    const { router, parts } = partitioned(store);
    for (let round = 0; round < 3; round++) {
      for (const team of ["team:a", "team:b"]) {
        await router.commitBatch(
          entry(uniqueTag("pe"), Array.from({ length: 4 }, (_, i) => at(team, put(rid(`${team}-${round}-${i}`), { title: `r${round}`, votes: i, teamId: "eng" }, [team])))),
        );
      }
      await router.flushAllL0ToR2();
    }
    const prefixA = partPrefix("team:a");
    const stale = await (await store.get(`${prefixA}/manifest.json`))!.text();
    // Without a checkpoint (lifetime 0) the compaction deletes its inputs at once.
    await compactLeveledOnce({ store, prefix: prefixA, schema: issueSchema, codec, force: true, options: { checkpointLifetimeMs: 0 } });
    for (const s of (JSON.parse(stale) as ManifestV2).l0) {
      expect(await store.head(segmentObjectKey(prefixA, s.id))).toBeNull();
    }
    await parts.get("team:a")!.refreshManifest();

    // A reader that got partition a's manifest just before the compaction swapped it.
    let staleReads = 0;
    const racing = (): R2BucketLike => {
      let first = true;
      return {
        async get(key, options) {
          if (key === `${prefixA}/manifest.json` && first) {
            first = false;
            staleReads++;
            return { key, size: stale.length, arrayBuffer: async () => new TextEncoder().encode(stale).buffer as ArrayBuffer, text: async () => stale };
          }
          return store.get(key, options) as ReturnType<R2BucketLike["get"]>;
        },
        put: (k, v) => store.put(k, v) as ReturnType<R2BucketLike["put"]>,
        delete: (k) => store.delete(k),
      };
    };
    const parts2 = ["team:a", "team:b"];
    const reader = new PartitionedEdgeSegmentReader(racing(), codec);
    const boot = await reader.readBootstrap(P_WS, parts2, parts2);
    expect(boot.rows).toHaveLength(24);
    expect(reader.manifestReloads).toBe(1);
    expect(boot.partitionSeqs).toEqual({ "team:a": 12, "team:b": 12 });

    const partialReader = new PartitionedEdgeSegmentReader(racing(), codec);
    const partial = await partialReader.readPartial({ workspaceId: P_WS, partitionIds: parts2, model: "Issue", indexName: "teamId", keyValue: "eng", syncGroups: parts2, schema: issueSchema });
    expect(partial.rows).toHaveLength(24);
    expect(partialReader.manifestReloads).toBe(1);
    expect(staleReads).toBe(2);

    // No race: no reload. A segment that is simply gone is skipped, as before.
    const calm = new PartitionedEdgeSegmentReader(store, codec);
    expect((await calm.readBootstrap(P_WS, parts2, parts2)).rows).toHaveLength(24);
    expect(calm.manifestReloads).toBe(0);
    const live = JSON.parse(await (await store.get(`${partPrefix("team:b")}/manifest.json`))!.text()) as ManifestV2;
    await store.delete(segmentObjectKey(partPrefix("team:b"), live.l0[0]!.id));
    const gone = new PartitionedEdgeSegmentReader(store, codec);
    expect((await gone.readBootstrap(P_WS, parts2, parts2)).rows).toHaveLength(20);
    expect(gone.manifestReloads).toBe(0);
  });

  test("worker /sync/delta catches a partition that fell behind up from its packs instead of forcing a bootstrap", async () => {
    const store = new MemoryObjectStore();
    // The partition sequencers never serve from packs themselves here (factor 0).
    const { router } = partitioned(store, { catchUpFactor: 0 });
    const groups = ["team:a", "team:b"];
    const commit = (team: string, id: string, title: string) =>
      router.commitBatch(entry(uniqueTag("pw"), [at(team, put(id, { title, votes: 1, teamId: "eng" }, [team]))], groups));
    for (let i = 0; i < 6; i++) await commit("team:a", rid(`a${i}`), `a ${i}`);
    await commit("team:b", rid("b0"), "b 0");
    await router.flushAllL0ToR2();
    await commit("team:a", rid("a-hot"), "hot tail of a"); // seq 7 of partition a, unflushed
    await commit("team:b", rid("b1"), "b 1"); // seq 2 of partition b, unflushed

    const worker = (overrides: Record<string, unknown> = {}) =>
      createSyncbaseWorker<undefined>({
        schema: issueSchema,
        authenticate: async () => ({ workspaceId: P_WS, userId: "alice", syncGroups: groups }),
        getR2: () => objectStoreAsR2Bucket(store),
        getObjectStore: () => store,
        getSequencer: () => router,
        resolvePartitions: (auth) => resolver.partitionsForUser(auth.syncGroups),
        upgradeToFanout: async () => new Response(null, { status: 400 }),
        segmentCodec: codec,
        catchUpFactor: 1_000,
        ...overrides,
      });
    // Behind partition a's consolidation (cursor 2 < flushedSeq 6), level with partition b's.
    const cursors = encodeURIComponent(JSON.stringify({ "team:a": 2, "team:b": 1 }));
    const req = () => new Request(`http://edge/sync/delta?lastSeq=0&partitionSeqs=${cursors}`);

    // What the sequencers alone answer: partition a must re-bootstrap.
    const raw = await router.readDelta(0, groups, { partitionSeqs: { "team:a": 2, "team:b": 1 } });
    expect(raw.rebootstrapRequired).toBe(true);
    expect(raw.rebootstrapPartitions).toEqual(["team:a"]);

    const res = (await (await worker().fetch(req(), undefined)).json()) as ServerBatch;
    expect(res.rebootstrapRequired).toBe(false);
    expect(res.rebootstrapPartitions).toBeUndefined();
    expect(res.partitionSeqs).toEqual({ "team:a": 7, "team:b": 2 });
    const byPartition = (pid: string) => res.events.filter((e) => e.partitionId === pid).map((e) => e.seq);
    expect(byPartition("team:a")).toEqual([3, 4, 5, 6, 7]); // packs 3..6, then the hot tail
    expect(byPartition("team:b")).toEqual([2]); // answered by its sequencer, untouched
    expect(res.events.find((e) => e.partitionId === "team:a" && e.seq === 7)?.op.id).toBe(rid("a-hot"));

    // Switched off, or past the cutoff: the client is told to bootstrap, as before.
    const off = (await (await worker({ packCatchUp: false }).fetch(req(), undefined)).json()) as ServerBatch;
    expect(off.rebootstrapRequired).toBe(true);
    const tooFar = (await (await worker({ catchUpFactor: 0 }).fetch(req(), undefined)).json()) as ServerBatch;
    expect(tooFar.rebootstrapRequired).toBe(true);
    expect(tooFar.rebootstrapPartitions).toEqual(["team:a"]);
  });
});
