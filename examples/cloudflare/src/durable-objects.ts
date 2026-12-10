/**
 * The two Durable Object classes behind every example room.
 *
 * Call graph (one direction per edge, no cycles that wait on each other):
 *
 *   Worker ──▶ RoomFanoutDO      WebSocket upgrade
 *   Worker ──▶ RoomSequencerDO   hot rows, delta, HTTP mutations, stats
 *   RoomFanoutDO ──▶ RoomSequencerDO   one coalesced commit per burst of writes
 *   RoomSequencerDO ──▶ RoomFanoutDO   broadcast, sent after the commit has returned
 *
 * Neither object polls. The sequencer owns the room's only alarm, which is always
 * one-shot: either a maintenance pass armed by a commit, or the room's expiry. A
 * WebSocket-only fan-out object hibernates between messages. Only the sequencer of a
 * pinned workspace runs a timer: it stays in memory for ten minutes after a request
 * (`KeepWarm`).
 */
import {
  type MutationOp,
  type RowKey,
  type RowState,
  SYNCBASE_BINARY_MIME,
  type ServerBatch,
  decodeWire,
  encodeWire,
} from "@syncbase/client";
import {
  type CommitBatchEntry,
  type CompactionSliceBudget,
  type CompactionSliceCheckpoint,
  type HibernatableWebSocket,
  MANIFEST_FORMAT_VERSION,
  type RowEviction,
  type TailSnapshot,
  WorkspaceFanout,
  WorkspaceSequencer,
  createWasmSegmentCodec,
} from "@syncbase/cf";
import { initSyncbaseWasmSync } from "@syncbase/wasm";
// Workers bundle a static `.wasm` import as a compiled `WebAssembly.Module`.
import wasmModule from "@syncbase/wasm/syncbase_wasm_bg.wasm";
import { APPS, type ExampleApp } from "./apps.ts";
import type { DurableObjectNamespaceLike, DurableObjectStateFull, DurableObjectStubLike, Env } from "./cf-types.ts";
import { type AppSlug, type PinnedRoom, isSharedRoom, parseRoomIdentity, pinnedRoom, roomExpiresAt, roomIdentity, roomObject, workspaceId } from "./rooms.ts";

export const ROOM_HEADER = "x-sb-room";

/** The Durable Object of a room (`identity`: `roomIdentity`) in one of the two namespaces. */
export function roomStub(namespace: DurableObjectNamespaceLike, identity: string): DurableObjectStubLike {
  const { name, locationHint } = roomObject(identity);
  return namespace.get(namespace.idFromName(name), locationHint ? { locationHint } : undefined);
}
/** A room stops accepting writes after this many events, so an abandoned script cannot grow it forever. */
export const MAX_ROOM_EVENTS = 20_000;
/** A shared workspace takes a week of everyone's edits (typing is many small events). */
export const MAX_SHARED_ROOM_EVENTS = 500_000;
/**
 * A pinned workspace takes this many events on top of what was uploaded. It is never reset, and
 * nothing here compacts it (see `compactSlice`): every flush adds a segment and an index file that
 * reads then have to look at, and this bounds them (40 with the flush threshold below).
 */
export const MAX_PINNED_ROOM_EVENTS = 20_000;
/**
 * Parsed segment footers the sequencer of a pinned workspace keeps. An edit reads the footers of
 * the segments that may hold its row, and a Durable Object has 128 MB: the codec's default (2,048
 * footers) would hold every footer of the Jira workspace (358 segments).
 */
const PINNED_CACHED_FOOTERS = 32;
const FLUSH_THRESHOLD_EVENTS = 50;
/** A pinned workspace is not compacted here (see `compactSlice`), so it flushes less often. */
const PINNED_FLUSH_THRESHOLD_EVENTS = 500;
/**
 * Compact as soon as a flush adds a second segment. Posting lists skip tombstones, so until a
 * delete is merged into the segment that holds the row, an index read still finds the old row.
 */
const COMPACT_AT_SEGMENTS = 2;
const MAINTENANCE_DELAY_MS = 10_000;
const CONTINUATION_DELAY_MS = 100;
/** Output segment and index file caps tuned for a 128 MB Durable Object (~8-12 MB peak per merge). */
const DO_MAX_SEGMENT_BYTES = 4 * 1024 * 1024;
const DO_MAX_INDEX_FILE_BYTES = 4 * 1024 * 1024;
/** Work budget per alarm so arbitrarily large workspaces stay within DO subrequest and CPU limits. */
const DO_COMPACTION_SLICE: CompactionSliceBudget = {
  maxBytes: 16 * 1024 * 1024,
  maxRequests: 200,
};
/** Small demo rooms compact eagerly to one segment; larger workspaces follow standard leveled fan-in. */
const SMALL_ROOM_BYTES = 4 * 1024 * 1024;
const COMPACTION_CHECKPOINT_KEY = "compaction_checkpoint";

export function getWasm() {
  return initSyncbaseWasmSync(wasmModule as unknown as WebAssembly.Module);
}

export function wireResponse(payload: unknown, status = 200): Response {
  return new Response(encodeWire(payload), { status, headers: { "content-type": SYNCBASE_BINARY_MIME } });
}

export async function readWire<T>(source: Request | Response): Promise<T> {
  return decodeWire<T>(new Uint8Array(await source.arrayBuffer()));
}

/** How long the objects of a pinned workspace stay in memory after their last request. */
const PINNED_WARM_MS = 10 * 60_000;

/**
 * Stay in memory for `ms` after the last call. A Durable Object without WebSockets is removed
 * from memory ten seconds after its last request, and with it everything it decoded: the reader
 * of a pinned workspace then starts with empty caches, and its sequencer takes half a second to
 * start, which every query waits for (it asks the sequencer for the unflushed rows). A pending
 * timer keeps an object in memory, billed as time in memory at 128 MB.
 */
export class KeepWarm {
  private until = 0;
  private timer: ReturnType<typeof setTimeout> | null = null;

  constructor(private readonly ms = PINNED_WARM_MS) {}

  touch(): void {
    this.until = Date.now() + this.ms;
    if (this.timer) return;
    const tick = () => {
      this.timer = Date.now() < this.until ? setTimeout(tick, 20_000) : null;
    };
    this.timer = setTimeout(tick, 20_000);
  }
}

interface RoomIdentity {
  app: AppSlug;
  room: string;
  name: string;
  /** Infinity for a pinned room. */
  expiresAt: number;
  /** A workspace uploaded to the bucket (`pinnedRoom`): not reset, compacted or expired here. */
  pinned: PinnedRoom | null;
}

/**
 * A Durable Object does not reliably know its own name, so the Worker sends it
 * with every request and the object stores it for wake-ups that carry no
 * request (alarms, hibernated WebSocket messages).
 */
class IdentityStore {
  private cached: RoomIdentity | null = null;

  constructor(private readonly ctx: DurableObjectStateFull) {}

  get(request?: Request): RoomIdentity | null {
    if (this.cached) return this.cached;
    const sql = this.ctx.storage.sql;
    sql.exec("CREATE TABLE IF NOT EXISTS room_meta (k TEXT PRIMARY KEY, v TEXT NOT NULL)");
    let name = request?.headers.get(ROOM_HEADER) ?? null;
    if (name) {
      sql.exec("INSERT OR IGNORE INTO room_meta (k, v) VALUES ('identity', ?)", name);
    } else {
      name = sql.exec<{ v: string }>("SELECT v FROM room_meta WHERE k = 'identity'").toArray()[0]?.v ?? null;
    }
    const parsed = name ? parseRoomIdentity(name) : null;
    const pinned = parsed ? pinnedRoom(parsed.app, parsed.room) : null;
    const expiresAt = pinned ? Number.POSITIVE_INFINITY : parsed ? roomExpiresAt(parsed.room) : null;
    if (!name || !parsed || expiresAt === null) return null;
    this.cached = { ...parsed, name, expiresAt, pinned };
    return this.cached;
  }

  forget(): void {
    this.cached = null;
  }
}

interface SequencerRuntime {
  app: ExampleApp;
  sequencer: WorkspaceSequencer;
  codec: ReturnType<typeof createWasmSegmentCodec>;
}

export class RoomSequencerDO {
  private readonly identity: IdentityStore;
  private runtime: Promise<SequencerRuntime> | null = null;
  /** True between arming a maintenance alarm and running it (best effort: lost on eviction, which is harmless). */
  private maintenanceArmed = false;
  private readonly counters = { commits: 0, broadcasts: 0, alarms: 0, compactions: 0 };
  private readonly warm = new KeepWarm();

  constructor(
    private readonly ctx: DurableObjectStateFull,
    private readonly env: Env,
  ) {
    this.identity = new IdentityStore(ctx);
  }

  private getRuntime(id: RoomIdentity): Promise<SequencerRuntime> {
    if (!this.runtime) {
      // Concurrent first requests share one start; a failed start is retried by the next request.
      this.runtime = this.start(id).catch((err) => {
        this.runtime = null;
        throw err;
      });
    }
    return this.runtime;
  }

  private async start(id: RoomIdentity): Promise<SequencerRuntime> {
    const app = APPS[id.app];
    const wasm = getWasm();
    // A demo room is small, and 1 KB blocks show how little a read of one row fetches. A pinned
    // workspace is large: its segments have the default 16 KB blocks, or their footers (an entry
    // per block) would be megabytes each.
    const codec = createWasmSegmentCodec(wasm, id.pinned ? { maxCachedFooters: PINNED_CACHED_FOOTERS } : { blockSize: 1024 });
    const fanout = roomStub(this.env.FANOUT, id.name);
    const storage = this.ctx.storage;
    const wsId = workspaceId(id.app, id.room);

    // A room this object served before starts over (it seeds again) when its data cannot be used:
    // the demo R2 bucket was wiped out-of-band, or a build with another manifest format wrote it
    // (the runtime refuses such a manifest, and every request of the room would fail until it
    // expired). A client that was ahead of the new room bootstraps again.
    const hasManifestTable =
      storage.sql
        .exec<{ name: string }>("SELECT name FROM sqlite_master WHERE type = 'table' AND name = 'sb_manifest'")
        .toArray().length > 0;
    if (hasManifestTable && !id.pinned) {
      const row = storage.sql.exec<{ json: string }>("SELECT json FROM sb_manifest WHERE id = 1").toArray()[0];
      const saved = row ? (JSON.parse(row.json) as { flushedSeq?: number }) : null;
      const stored = await this.env.SEGMENTS.get(`workspaces/${wsId}/manifest.json`);
      const format = stored ? ((JSON.parse(await stored.text()) as { formatVersion?: unknown }).formatVersion ?? null) : null;
      const otherFormat = stored !== null && format !== MANIFEST_FORMAT_VERSION;
      if (otherFormat || (stored === null && (saved?.flushedSeq ?? 0) > 0)) {
        if (otherFormat) {
          console.warn("room reset: manifest format", format, "expected", MANIFEST_FORMAT_VERSION, id.name);
          await this.deleteObjects(id);
          // Clients of the old room reconnect, and bootstrap again from the new one.
          await fanout.fetch("https://fanout/close-all", { method: "POST", headers: { [ROOM_HEADER]: id.name } }).catch(() => null);
        }
        await storage.deleteAll();
        storage.sql.exec("CREATE TABLE IF NOT EXISTS room_meta (k TEXT PRIMARY KEY, v TEXT NOT NULL)");
        storage.sql.exec("INSERT OR IGNORE INTO room_meta (k, v) VALUES ('identity', ?)", id.name);
      }
    }

    let maxSeq = isSharedRoom(id.room) ? MAX_SHARED_ROOM_EVENTS : MAX_ROOM_EVENTS;
    const sequencer: WorkspaceSequencer = new WorkspaceSequencer({
      workspaceId: wsId,
      schema: app.schema,
      sql: {
        exec: (query, ...bindings) => storage.sql.exec(query, ...bindings),
        transactionSync: (fn) => storage.transactionSync(fn),
      },
      r2: this.env.SEGMENTS,
      wasm,
      segmentCodec: codec,
      commands: app.commands,
      flushThresholdEvents: id.pinned ? PINNED_FLUSH_THRESHOLD_EVENTS : FLUSH_THRESHOLD_EVENTS,
      // Flushes and broadcasts run after the commit has answered, kept alive by waitUntil.
      flushMode: "background",
      fanoutMode: "background",
      waitUntil: (p) => this.ctx.waitUntil(p),
      rateLimitPerSec: 120,
      maxMutationsPerBatch: 200,
      beforeWrite: (ctx) => {
        if (sequencer.manifest.headSeq >= maxSeq) {
          return { ok: false, reason: "This demo room is full. Add ?new to the example's address for a fresh one." };
        }
        return app.beforeWrite ? app.beforeWrite(ctx) : { ok: true };
      },
      fanoutTargets: [
        {
          broadcastDelta: async (batch, hashes, evictions) => {
            this.counters.broadcasts++;
            const res = await fanout.fetch("https://fanout/broadcast", {
              method: "POST",
              headers: { "content-type": SYNCBASE_BINARY_MIME, [ROOM_HEADER]: id.name },
              body: encodeWire({ batch, hashes, evictions }),
            });
            if (!res.ok) throw new Error(`fan-out broadcast failed: ${res.status}`);
          },
        },
      ],
    });
    await sequencer.ensureInitialized();

    if (id.pinned) {
      // Seeding an empty one would write a manifest where the uploaded one belongs.
      if (sequencer.manifest.headSeq === 0) throw new Error(`pinned workspace ${wsId} is not in the bucket`);
      // The head it was uploaded with, kept from the first start: visitors add to that.
      storage.sql.exec("INSERT OR IGNORE INTO room_meta (k, v) VALUES ('pinned_base_seq', ?)", String(sequencer.manifest.headSeq));
      const base = Number(storage.sql.exec<{ v: string }>("SELECT v FROM room_meta WHERE k = 'pinned_base_seq'").toArray()[0]!.v);
      maxSeq = base + MAX_PINNED_ROOM_EVENTS;
      const seeded = storage.sql.exec("SELECT v FROM room_meta WHERE k = 'pinned_seeded'").toArray().length > 0;
      if (id.pinned.shared && !seeded) {
        // The app's shared workspace: the demo's own teams next to the uploaded ones. Once: the
        // seed's event ids are fixed, so a start that failed after the commit cannot apply it twice.
        const batch = await sequencer.commitBatch({ userId: "system", syncGroups: app.seedGroups, mutations: app.seed() });
        if (batch.rejected.length > 0) console.error("seed rejected", id.name, batch.rejected.slice(0, 3));
        storage.sql.exec("INSERT OR IGNORE INTO room_meta (k, v) VALUES ('pinned_seeded', '1')");
      }
      return { app, sequencer, codec };
    }
    if (sequencer.manifest.headSeq === 0) {
      // Seed events carry fixed client event ids, so a retried start cannot apply them twice.
      const seeded = await sequencer.commitBatch({
        userId: "system",
        syncGroups: app.seedGroups,
        mutations: app.seed(),
      });
      if (seeded.rejected.length > 0) {
        console.error("seed rejected", id.name, seeded.rejected.slice(0, 3));
      }
      await sequencer.flushL0ToR2();
    }
    if ((await storage.getAlarm()) === null) {
      await storage.setAlarm(id.expiresAt);
    }
    return { app, sequencer, codec };
  }

  private coloName: Promise<string> | null = null;
  /** The Cloudflare location this object runs in (it stays where its first request came from). */
  private colo(): Promise<string> {
    this.coloName ??= fetch("https://www.cloudflare.com/cdn-cgi/trace")
      .then((r) => r.text())
      .then((t) => /^colo=(.+)$/m.exec(t)?.[1] ?? "?")
      .catch(() => "?");
    return this.coloName;
  }

  /** After a commit: arm one maintenance alarm once a flush has added a segment. */
  private async armMaintenance(id: RoomIdentity, rt: SequencerRuntime): Promise<void> {
    if (this.maintenanceArmed || id.pinned) return;
    if (rt.sequencer.manifest.segments.length < COMPACT_AT_SEGMENTS) return;
    this.maintenanceArmed = true;
    await this.ctx.storage.setAlarm(Date.now() + MAINTENANCE_DELAY_MS);
  }

  private loadCompactionCheckpoint(): CompactionSliceCheckpoint | null {
    const sql = this.ctx.storage.sql;
    sql.exec("CREATE TABLE IF NOT EXISTS room_meta (k TEXT PRIMARY KEY, v TEXT NOT NULL)");
    const row = sql
      .exec<{ v: string }>("SELECT v FROM room_meta WHERE k = ?", COMPACTION_CHECKPOINT_KEY)
      .toArray()[0];
    if (!row) return null;
    try {
      return JSON.parse(row.v) as CompactionSliceCheckpoint;
    } catch {
      return null;
    }
  }

  private saveCompactionCheckpoint(checkpoint: CompactionSliceCheckpoint | null): void {
    const sql = this.ctx.storage.sql;
    sql.exec("CREATE TABLE IF NOT EXISTS room_meta (k TEXT PRIMARY KEY, v TEXT NOT NULL)");
    if (checkpoint) {
      sql.exec("INSERT OR REPLACE INTO room_meta (k, v) VALUES (?, ?)", COMPACTION_CHECKPOINT_KEY, JSON.stringify(checkpoint));
    } else {
      sql.exec("DELETE FROM room_meta WHERE k = ?", COMPACTION_CHECKPOINT_KEY);
    }
  }

  /** Run one bounded, resumable compaction slice (rows or index). */
  private async compactSlice(id: RoomIdentity, rt: SequencerRuntime) {
    // A pinned workspace holds gigabytes, far more than a Durable Object's memory and time.
    if (id.pinned) return null;
    const resume = this.loadCompactionCheckpoint();
    if (!resume) await rt.sequencer.flushL0ToR2();
    const segs = rt.sequencer.manifest.segments;
    if (!resume && segs.length < 2) return null;
    const totalBytes = segs.reduce((n, s) => n + s.byteSize, 0);
    const smallRoom = totalBytes < SMALL_ROOM_BYTES;
    const res = await rt.sequencer.compactStep({
      slice: DO_COMPACTION_SLICE,
      ...(resume ? { resume } : {}),
      // Eagerly collapse small demo rooms to one segment; large workspaces use standard leveled fan-in
      // and tiered index merges, never rewriting the whole index on maintenance alarms.
      force: !resume && smallRoom,
      forceIndex: false,
      rowOptions: { maxSegmentBytes: DO_MAX_SEGMENT_BYTES },
      indexOptions: { maxFileBytes: DO_MAX_INDEX_FILE_BYTES },
    });
    this.saveCompactionCheckpoint(res.status === "in_progress" ? res.checkpoint : null);
    if (res.status === "compacted" || res.status === "in_progress") {
      this.counters.compactions++;
    }
    return res;
  }

  /**
   * The room's single alarm. It is one-shot in both roles:
   * - maintenance (armed by a commit): run one bounded compaction slice, re-arming
   *   shortly if more slices/steps remain, otherwise put the expiry alarm back;
   * - expiry: delete the room. Nothing is armed afterwards.
   */
  async alarm(): Promise<void> {
    this.counters.alarms++;
    const id = this.identity.get();
    if (!id || id.pinned) return;
    if (Date.now() >= id.expiresAt) {
      await this.wipe(id);
      return;
    }
    this.maintenanceArmed = false;
    let needsContinuation = false;
    try {
      const res = await this.compactSlice(id, await this.getRuntime(id));
      needsContinuation = res !== null && (res.status === "in_progress" || res.moreDue);
    } catch (err) {
      // Clear any broken checkpoint so a later commit can start fresh cleanly.
      this.saveCompactionCheckpoint(null);
      // Swallowed on purpose: a thrown alarm is retried by the platform, and the next commit re-arms it anyway.
      console.error("maintenance failed", id.name, err);
    }
    if (needsContinuation) {
      this.maintenanceArmed = true;
      await this.ctx.storage.setAlarm(Math.min(Date.now() + CONTINUATION_DELAY_MS, id.expiresAt));
    } else {
      await this.ctx.storage.setAlarm(id.expiresAt);
    }
  }

  /** Delete every object of the room in the bucket. */
  private async deleteObjects(id: RoomIdentity): Promise<void> {
    const prefix = `workspaces/${workspaceId(id.app, id.room)}/`;
    let cursor: string | undefined;
    do {
      const page = await this.env.SEGMENTS.list({ prefix, cursor, limit: 500 });
      if (page.objects.length > 0) await this.env.SEGMENTS.delete(page.objects.map((o) => o.key));
      cursor = page.truncated ? page.cursor : undefined;
    } while (cursor);
  }

  private async wipe(id: RoomIdentity): Promise<void> {
    if (id.pinned) return;
    await this.deleteObjects(id);
    const fanout = roomStub(this.env.FANOUT, id.name);
    await fanout
      .fetch("https://fanout/close-all", { method: "POST", headers: { [ROOM_HEADER]: id.name } })
      .catch(() => null);
    this.runtime = null;
    this.identity.forget();
    await this.ctx.storage.deleteAlarm();
    await this.ctx.storage.deleteAll();
  }

  async fetch(request: Request): Promise<Response> {
    const id = this.identity.get(request);
    if (!id) return new Response("Unknown room", { status: 400 });
    if (Date.now() >= id.expiresAt) return new Response("Room expired", { status: 410 });
    if (this.env.TEST_HOOKS === "1" && new URL(request.url).pathname === "/expire-now") {
      await this.wipe(id);
      return new Response("wiped");
    }
    if (this.env.TEST_HOOKS === "1" && new URL(request.url).pathname === "/older-format-now") {
      // As if an older build had written the room: its manifest names another format, and the
      // next request starts the room again.
      const key = `workspaces/${workspaceId(id.app, id.room)}/manifest.json`;
      const stored = await this.env.SEGMENTS.get(key);
      if (!stored) return new Response("no manifest", { status: 409 });
      await this.env.SEGMENTS.put(key, JSON.stringify({ ...(JSON.parse(await stored.text()) as object), formatVersion: MANIFEST_FORMAT_VERSION - 1 }));
      this.runtime = null;
      return new Response("older");
    }
    if (id.pinned) this.warm.touch();
    const rt = await this.getRuntime(id);
    const { sequencer } = rt;
    const url = new URL(request.url);

    if (request.method === "POST" && (url.pathname === "/commit" || url.pathname === "/commit-multi")) {
      this.counters.commits++;
      const batch =
        url.pathname === "/commit"
          ? await sequencer.commitBatch(await readWire<CommitBatchEntry>(request))
          : await sequencer.commitMultiUserBatch(await readWire<CommitBatchEntry[]>(request));
      await this.armMaintenance(id, rt);
      return wireResponse(batch);
    }
    if (url.pathname === "/hot") {
      return wireResponse(sequencer.readHotRows(groupsParam(url), url.searchParams.get("model") ?? undefined));
    }
    if (url.pathname === "/tail") {
      return wireResponse(await sequencer.readTail(url.searchParams.get("model") ?? ""));
    }
    if (url.pathname === "/delta") {
      const limit = Number(url.searchParams.get("limit") ?? "0");
      return wireResponse(
        await sequencer.readDelta(Number(url.searchParams.get("lastSeq") ?? "0"), groupsParam(url), {
          ...(limit > 0 ? { limit } : {}),
        }),
      );
    }
    if (url.pathname === "/row") {
      const row = await sequencer.getAuthoritativeRow(
        url.searchParams.get("model") ?? "",
        url.searchParams.get("id") ?? "",
      );
      return wireResponse({ row });
    }
    if (url.pathname === "/stats") {
      return Response.json({
        colo: await this.colo(),
        manifest: sequencer.manifest,
        walSize: sequencer.walSize,
        engine: sequencer.engineBackend,
        alarmAt: await this.ctx.storage.getAlarm(),
        expiresAt: id.expiresAt,
        counters: this.counters,
      });
    }
    if (url.pathname === "/compact" && request.method === "POST") {
      const compacted = await this.compactSlice(id, rt);
      if (compacted && (compacted.status === "in_progress" || compacted.moreDue)) {
        this.maintenanceArmed = true;
        await this.ctx.storage.setAlarm(Math.min(Date.now() + CONTINUATION_DELAY_MS, id.expiresAt));
      }
      return Response.json({ compacted, manifest: sequencer.manifest });
    }
    return new Response("Not Found", { status: 404 });
  }
}

function groupsParam(url: URL): string[] {
  return (url.searchParams.get("syncGroups") ?? "").split(",").filter(Boolean);
}

/** RPC client for a room's sequencer, used by the Worker and by the fan-out object. */
export function sequencerClient(env: Env, identity: string) {
  const stub = roomStub(env.SEQUENCER, identity);
  const call = async (path: string, init?: RequestInit): Promise<Response> => {
    const res = await stub.fetch(`https://sequencer${path}`, {
      ...init,
      headers: { ...(init?.headers as Record<string, string> | undefined), [ROOM_HEADER]: identity },
    });
    if (!res.ok) throw new Error(`sequencer ${path} failed: ${res.status} ${await res.text()}`);
    return res;
  };
  const post = (path: string, payload: unknown) =>
    call(path, {
      method: "POST",
      headers: { "content-type": SYNCBASE_BINARY_MIME },
      body: encodeWire(payload),
    });
  return {
    async commitBatch(entry: CommitBatchEntry): Promise<ServerBatch> {
      return readWire<ServerBatch>(await post("/commit", entry));
    },
    async commitMultiUserBatch(entries: CommitBatchEntry[]): Promise<ServerBatch> {
      return readWire<ServerBatch>(await post("/commit-multi", entries));
    },
    async readDelta(afterSeq: number, syncGroups: string[], options?: { limit?: number }): Promise<ServerBatch> {
      const qs = new URLSearchParams({ lastSeq: String(afterSeq), syncGroups: syncGroups.join(",") });
      if (options?.limit) qs.set("limit", String(options.limit));
      return readWire<ServerBatch>(await call(`/delta?${qs}`));
    },
    async readHotRows(syncGroups: string[], model?: string): Promise<Array<{ key: RowKey; row: RowState }>> {
      const qs = new URLSearchParams({ syncGroups: syncGroups.join(",") });
      if (model) qs.set("model", model);
      return readWire<Array<{ key: RowKey; row: RowState }>>(await call(`/hot?${qs}`));
    },
    async readTail(model: string): Promise<Record<string, TailSnapshot>> {
      return readWire<Record<string, TailSnapshot>>(await call(`/tail?${new URLSearchParams({ model })}`));
    },
    async row(model: string, id: string): Promise<RowState | null> {
      const qs = new URLSearchParams({ model, id });
      return (await readWire<{ row: RowState | null }>(await call(`/row?${qs}`))).row;
    },
    async stats(): Promise<Record<string, unknown>> {
      return (await call("/stats")).json();
    },
    async compact(): Promise<unknown> {
      return (await call("/compact", { method: "POST" })).json();
    },
  };
}

export type SequencerClient = ReturnType<typeof sequencerClient>;

export class RoomFanoutDO {
  private readonly identity: IdentityStore;
  private fanout: WorkspaceFanout | null = null;
  private readonly counters = { broadcasts: 0, messages: 0 };

  constructor(
    private readonly ctx: DurableObjectStateFull,
    private readonly env: Env,
  ) {
    this.identity = new IdentityStore(ctx);
  }

  /** Built on first use, also after hibernation, where the constructor runs without a request. */
  private getFanout(request?: Request): WorkspaceFanout | null {
    if (this.fanout) return this.fanout;
    const id = this.identity.get(request);
    if (!id) return null;
    const sequencer = sequencerClient(this.env, roomIdentity(id.app, id.room));
    this.fanout = new WorkspaceFanout(this.ctx, {
      commitBatch: (entry) => sequencer.commitBatch(entry),
      commitMultiUserBatch: (entries) => sequencer.commitMultiUserBatch(entries),
    });
    return this.fanout;
  }

  async fetch(request: Request): Promise<Response> {
    const url = new URL(request.url);
    const fanout = this.getFanout(request);
    if (!fanout) return new Response("Unknown room", { status: 400 });

    if (url.pathname === "/broadcast" && request.method === "POST") {
      this.counters.broadcasts++;
      const { batch, hashes, evictions } = await readWire<{
        batch: ServerBatch;
        hashes: Record<number, number[]>;
        evictions?: Record<number, RowEviction[]>;
      }>(request);
      // Only pushes to sockets and records the hot tail: it never calls the sequencer back.
      await fanout.broadcastDelta(batch, hashes, evictions);
      return new Response("ok");
    }
    if (url.pathname === "/close-all" && request.method === "POST") {
      for (const ws of this.ctx.getWebSockets()) ws.close(4410, "room expired");
      return new Response("ok");
    }
    if (url.pathname === "/drop-sockets" && request.method === "POST") {
      // Test hook (the Worker only routes here with TEST_HOOKS set): 1012 is "service restart".
      for (const ws of this.ctx.getWebSockets()) ws.close(1012, "dropped for a test");
      return new Response("ok");
    }
    if (url.pathname === "/stats") {
      return Response.json({
        sockets: this.ctx.getWebSockets().length,
        sequencerRpcCount: fanout.sequencerRpcCount,
        coalescedMutationCount: fanout.coalescedMutationCount,
        counters: this.counters,
      });
    }
    if (request.headers.get("upgrade")?.toLowerCase() === "websocket") {
      const pair = new (globalThis as unknown as { WebSocketPair: new () => Record<string, unknown> }).WebSocketPair();
      const [client, server] = Object.values(pair) as [unknown, HibernatableWebSocket];
      fanout.acceptClient(server, {
        clientId: url.searchParams.get("clientId")?.slice(0, 64) ?? crypto.randomUUID(),
        userId: request.headers.get("x-sb-user") ?? "anonymous",
        syncGroups: (request.headers.get("x-sb-groups") ?? "").split(",").filter(Boolean),
        subscriptions: [],
      });
      return new Response(null, { status: 101, webSocket: client } as ResponseInit);
    }
    return new Response("Not Found", { status: 404 });
  }

  async webSocketMessage(ws: HibernatableWebSocket, message: string | ArrayBuffer): Promise<void> {
    this.counters.messages++;
    const fanout = this.getFanout();
    if (!fanout) return;
    try {
      await fanout.onWebSocketMessage(ws, message);
    } catch (err) {
      // A malformed frame or a failed commit must not take the other sockets down.
      console.error("fan-out message failed", err);
    }
  }

  async webSocketClose(ws: HibernatableWebSocket, code: number, reason: string): Promise<void> {
    this.getFanout()?.onWebSocketClose(ws);
    try {
      // 1005/1006 are reserved and cannot be echoed back.
      ws.close(code === 1005 || code === 1006 ? 1000 : code, reason);
    } catch {
      // Already closed.
    }
  }

  async webSocketError(ws: HibernatableWebSocket): Promise<void> {
    this.getFanout()?.onWebSocketClose(ws);
  }
}

/** Helper for server-side writers (the hosted demo agent): one commit of plain ops. */
export function toMutations(prefix: string, ops: MutationOp[]) {
  return ops.map((op, i) => ({
    localSeq: i + 1,
    clientEventId: `${prefix}-${crypto.randomUUID()}`,
    op,
  }));
}
