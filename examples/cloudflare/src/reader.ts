/**
 * The read side of the sync protocol for one room: bootstrap, queries and partial loads, which
 * read the room's segments and index in R2 with the room's unflushed rows from its sequencer.
 *
 * A demo room is small and short-lived: the Worker answers its reads itself, with the caches of
 * whichever isolate the request reached. A pinned workspace is large (a million issues), and a
 * query of it is fast only where its index and its segments' footers are at hand: its reads go
 * to one Durable Object (`RoomReaderDO`) that keeps them, in memory and on its disk.
 */
import { SYNCBASE_BINARY_MIME, encodeWire } from "@syncbase/client";
import {
  EdgeIndexCaches,
  type EdgeRootObject,
  EdgeSegmentReader,
  MemoryLevelsManifestCache,
  MemorySegmentBlockCache,
  type ObjectRange,
  type R2BucketLike,
  SqlPageCache,
  createEdgeCachedR2,
  createSyncbaseWorker,
  createWasmSegmentCodec,
  headSeqWithHotRows,
  dataIdsOf,
  readInstantBootstrap,
} from "@syncbase/cf";
import { APPS, type ExampleApp } from "./apps.ts";
import type { DurableObjectNamespaceLike, DurableObjectStateFull, Env } from "./cf-types.ts";
import { KeepWarm, ROOM_HEADER, getWasm, readWire, roomStub, sequencerClient, wireResponse } from "./durable-objects.ts";
import { parseRoomIdentity, pinnedRoom, workspaceId } from "./rooms.ts";

export const USER_HEADER = "x-sb-user";

/** R2 reads made by this isolate, shown in the Issues example's engine panel. */
export const r2Reads = { range: 0, full: 0, bytes: 0 };

/**
 * What one sync request waited for, sent back as its `server-timing` header (the browser's
 * network panel shows it): reads from the bucket and calls to the room's sequencer.
 */
interface RequestIo {
  reads: number;
  bytes: number;
  /** Time with at least one read in flight, and the most reads in flight at once. */
  readMs: number;
  inFlight: number;
  maxInFlight: number;
  since: number;
  slowestReadMs: number;
  sequencerCalls: number;
  sequencerMs: number;
  /** Lookups in the colo's cache (`caches.default`), how many found their range, and the time with one in flight. */
  cacheLookups: number;
  cacheHits: number;
  cacheMs: number;
  cacheInFlight: number;
  cacheSince: number;
  /** Ranges answered from a reader object's disk (`RoomReaderDO`). */
  diskHits: number;
}

const newRequestIo = (): RequestIo => ({
  reads: 0,
  bytes: 0,
  readMs: 0,
  inFlight: 0,
  maxInFlight: 0,
  since: 0,
  slowestReadMs: 0,
  sequencerCalls: 0,
  sequencerMs: 0,
  cacheLookups: 0,
  cacheHits: 0,
  cacheMs: 0,
  cacheInFlight: 0,
  cacheSince: 0,
  diskHits: 0,
});

/**
 * The sync request whose cache lookups are being counted: the one that started last. Requests of
 * one isolate interleave, so under load a lookup may count for a neighbour; a request alone
 * counts exactly its own.
 */
let cacheIo: RequestIo | null = null;
let cacheTimed = false;

/** Count and time lookups in the colo's cache, once per isolate. */
function timeEdgeCache(): void {
  const cache = (globalThis as { caches?: { default?: Cache } }).caches?.default;
  if (cacheTimed || !cache) return;
  cacheTimed = true;
  const match = cache.match.bind(cache);
  cache.match = async (...args: Parameters<Cache["match"]>) => {
    const io = cacheIo;
    if (io && io.cacheInFlight++ === 0) io.cacheSince = Date.now();
    try {
      const hit = await match(...args);
      if (io) {
        io.cacheLookups++;
        if (hit) io.cacheHits++;
      }
      return hit;
    } finally {
      if (io && --io.cacheInFlight === 0) io.cacheMs += Date.now() - io.cacheSince;
    }
  };
}

/** The request's bindings and its `RequestIo`: the sync worker's callbacks only get the bindings. */
type RequestEnv = Env & { io?: RequestIo; identity?: string };

export function countingR2(bucket: R2BucketLike, io?: RequestIo): R2BucketLike {
  return {
    async get(key, options) {
      const start = Date.now();
      if (io && io.inFlight++ === 0) io.since = start;
      if (io) io.maxInFlight = Math.max(io.maxInFlight, io.inFlight);
      try {
        const obj = await bucket.get(key, options);
        if (obj) {
          if (options?.range) r2Reads.range++;
          else r2Reads.full++;
          const { offset, length, suffix } = options?.range ?? {};
          const bytes = suffix ?? length ?? Math.max(0, obj.size - (offset ?? 0));
          r2Reads.bytes += bytes;
          if (io) {
            io.reads++;
            io.bytes += bytes;
          }
        }
        return obj;
      } finally {
        if (io) {
          const now = Date.now();
          io.slowestReadMs = Math.max(io.slowestReadMs, now - start);
          if (--io.inFlight === 0) io.readMs += now - io.since;
        }
      }
    },
    put: (key, value, options) => bucket.put(key, value, options),
    delete: (key) => bucket.delete(key),
  };
}

/** Ranges one loader object reads per call: as many as an object reads from the bucket at once. */
const LOADER_READS = 6;
/**
 * Loader objects a reader spreads its reads over, in turn. Few enough that a visitor's queries
 * keep them in memory (`LOADER_WARM_MS`): a loader that has to start adds 0.3 s to its reads.
 */
const LOADERS = 16;
const LOADER_WARM_MS = 60_000;

/**
 * Range reads of a bucket, spread over loader objects (`RangeLoaderDO`).
 *
 * A Durable Object reads six ranges from R2 at a time, all its requests together (measured: 36
 * reads of 16 KB took 0.7 to 1.2 s in one object, and as long as six concurrent requests to one
 * object; spread over six objects, 0.2 s). A first page of the Jira workspace reads about 60
 * ranges, and a view asks ten queries at once: in the reader alone that was 100 rounds. The
 * reader hands the ranges asked for in one turn of the event loop to loaders, six each.
 */
function fannedOut(bucket: R2BucketLike, loaders: DurableObjectNamespaceLike, options: { direct: boolean } = { direct: true }): R2BucketLike {
  type Pending = { key: string; offset: number; length: number; resolve: (obj: Awaited<ReturnType<R2BucketLike["get"]>>) => void; reject: (err: unknown) => void };
  let pending: Pending[] = [];
  let next = 0;
  // Reads this object makes itself: a few ranges are read faster here than through a loader.
  let direct = 0;
  const readHere = (p: Pending) => {
    direct++;
    bucket
      .get(p.key, { range: { offset: p.offset, length: p.length } })
      .then(p.resolve, p.reject)
      .finally(() => direct--);
  };
  const load = async (group: Pending[]): Promise<Array<Uint8Array | null>> => {
    const stub = loaders.get(loaders.idFromName(`loader-${next++ % LOADERS}`), { locationHint: LOADER_LOCATION });
    const res = await stub.fetch("https://loader/ranges", {
      method: "POST",
      headers: { "content-type": SYNCBASE_BINARY_MIME },
      body: encodeWire(group.map((p) => ({ key: p.key, offset: p.offset, length: p.length }))),
    });
    if (!res.ok) throw new Error(`range loader failed: ${res.status} ${await res.text()}`);
    return readWire<Array<Uint8Array | null>>(res);
  };
  const flush = () => {
    const batch = pending;
    pending = [];
    // `direct: false` (the background fill): never here, where its megabytes would take the
    // connections a query's few reads use.
    if (options.direct && direct + batch.length <= LOADER_READS) return batch.forEach(readHere);
    for (let i = 0; i < batch.length; i += LOADER_READS) {
      const group = batch.slice(i, i + LOADER_READS);
      load(group).then(
        (parts) =>
          group.forEach((p, j) => {
            const bytes = parts[j];
            if (!bytes) return p.resolve(null);
            // Its own buffer: the decoded answer's ranges share one.
            const own = bytes.slice();
            p.resolve({ key: p.key, size: own.byteLength, arrayBuffer: async () => own.buffer as ArrayBuffer, text: async () => new TextDecoder().decode(own) });
          }),
        (err) => group.forEach((p) => p.reject(err)),
      );
    }
  };
  return {
    get(key, options) {
      const { offset, length } = options?.range ?? {};
      // A whole object (a manifest) or a suffix: read here.
      if (offset === undefined || length === undefined) return bucket.get(key, options);
      return new Promise((resolve, reject) => {
        if (pending.push({ key, offset, length, resolve, reject }) === 1) queueMicrotask(flush);
      });
    },
    put: (key, value, options) => bucket.put(key, value, options),
    delete: (key) => bucket.delete(key),
  };
}

/** Where loaders are created: where the bucket is. */
const LOADER_LOCATION = "weur";

/**
 * Reads byte ranges from the bucket for a reader object (`fannedOut`). It keeps nothing.
 *
 * It answers with its headers at once and the bytes when they are read: a call that waits for
 * its headers takes one of the reader's six connections, and the reader has many loaders to call.
 */
export class RangeLoaderDO {
  private readonly warm = new KeepWarm(LOADER_WARM_MS);

  constructor(
    private readonly ctx: DurableObjectStateFull,
    private readonly env: Env,
  ) {}

  async fetch(request: Request): Promise<Response> {
    this.warm.touch();
    const ranges = await readWire<Array<{ key: string; offset: number; length: number }>>(request);
    const { readable, writable } = new TransformStream<Uint8Array, Uint8Array>();
    const writer = writable.getWriter();
    this.ctx.waitUntil(
      Promise.all(
        ranges.map(async (r) => {
          const obj = await this.env.SEGMENTS.get(r.key, { range: { offset: r.offset, length: r.length } });
          return obj ? new Uint8Array(await obj.arrayBuffer()) : null;
        }),
      ).then(
        async (parts) => {
          await writer.write(encodeWire(parts));
          await writer.close();
        },
        // The reader's read of the body fails, and with it the queries that asked for these ranges.
        (err) => writer.abort(err),
      ),
    );
    return new Response(readable, { headers: { "content-type": SYNCBASE_BINARY_MIME } });
  }
}

/** A sequencer client whose reads of the tail count toward the request's `RequestIo`. */
function timedSequencer(env: RequestEnv, identity: string) {
  const client = sequencerClient(env, identity);
  const io = env.io;
  if (!io) return client;
  return {
    ...client,
    async readTail(model: string) {
      const start = Date.now();
      try {
        return await client.readTail(model);
      } finally {
        io.sequencerCalls++;
        io.sequencerMs += Date.now() - start;
      }
    },
  };
}

function withServerTiming(res: Response, io: RequestIo, started: number, host: string): Response {
  // A WebSocket upgrade's response cannot be copied.
  if (res.status === 101) return res;
  const headers = new Headers(res.headers);
  headers.set(
    "server-timing",
    [
      `total;dur=${Date.now() - started}`,
      `r2;dur=${io.readMs};desc="${io.reads} reads, ${Math.round(io.bytes / 1024)} KB, ${io.maxInFlight} at once, slowest ${io.slowestReadMs} ms"`,
      `cache;dur=${io.cacheMs};desc="${io.cacheHits} of ${io.cacheLookups} lookups found"`,
      `disk;desc="${io.diskHits} ranges"`,
      `sequencer;dur=${io.sequencerMs};desc="${io.sequencerCalls} calls"`,
      `host;desc="${host}"`,
    ].join(", "),
  );
  return new Response(res.body, { status: res.status, statusText: res.statusText, headers });
}

let codec: ReturnType<typeof createWasmSegmentCodec> | null = null;
export function getCodec() {
  // Created on first use: instantiating WASM in global scope would count against Worker startup time.
  codec ??= createWasmSegmentCodec(getWasm(), { blockSize: 1024 });
  return codec;
}

/** The room a request was routed to; both headers are set by this Worker, never taken from the client. */
function requestRoom(request: Request): { app: ExampleApp; room: string; identity: string; userId: string } | null {
  const identity = request.headers.get(ROOM_HEADER);
  const parsed = identity ? parseRoomIdentity(identity) : null;
  if (!identity || !parsed) return null;
  const app = APPS[parsed.app];
  return { app, room: parsed.room, identity, userId: request.headers.get(USER_HEADER) ?? app.defaultUser };
}

/**
 * The sync groups a user of a room may read and write. A demo room's come from its app (the name
 * in `?user=` picks them). A pinned workspace's are its teams, as `workspace.json` lists them:
 * the file `load.ts` wrote, uploaded as `pinned/<workspaceId>/workspace.json` (outside the
 * workspace's own prefix, which only the engine writes), and the app's seed teams when it is the
 * app's shared workspace.
 */
const pinnedGroups = new Map<string, Promise<string[]>>();

export function roomGroups(env: Env, app: ExampleApp, room: string, userId: string): Promise<string[]> | string[] {
  const pinned = pinnedRoom(app.slug, room);
  if (!pinned) return app.groupsFor(userId);
  let groups = pinnedGroups.get(pinned.workspaceId);
  if (!groups) {
    groups = (async () => {
      const obj = await env.SEGMENTS.get(`pinned/${pinned.workspaceId}/workspace.json`);
      if (!obj) throw new Error(`pinned workspace ${pinned.workspaceId} has no workspace.json`);
      const uploaded = (JSON.parse(await obj.text()) as { syncGroups: string[] }).syncGroups;
      return pinned.shared ? [...new Set([...uploaded, ...app.seedGroups])] : uploaded;
    })();
    pinnedGroups.set(pinned.workspaceId, groups);
    // A failed read is tried again by the next request.
    groups.catch(() => pinnedGroups.delete(pinned.workspaceId));
  }
  return groups;
}


function jsonWithBytes(payload: unknown): Response {
  return new Response(
    JSON.stringify(payload, (_k, v) => (v instanceof Uint8Array ? { __u8: Array.from(v) } : v)),
    { headers: { "content-type": "application/json" } },
  );
}

/** A sync request as the Worker routes it on: its path below the room, and the room and user in headers only it sets. */
export function syncRequest(request: Request, path: string, identity: string, userId: string): Request {
  const url = new URL(request.url);
  url.searchParams.set("user", userId);
  const headers = new Headers(request.headers);
  headers.set(ROOM_HEADER, identity);
  headers.set(USER_HEADER, userId);
  return new Request(new URL(path + url.search, "https://sync.internal"), new Request(request, { headers }));
}

/** The requests of a room that only read it: what a pinned workspace's reader object answers. */
export function isSyncRead(path: string): boolean {
  return ["/sync/bootstrap", "/sync/query", "/sync/aggregate", "/sync/explain", "/sync/partial", "/sync/partial-batch"].includes(path);
}

/** What a reader reads per step to keep on its disk, and per request to the bucket. */
const FILL_STEP_BYTES = 4 * 1024 * 1024;
const FILL_REQUEST_BYTES = 2 * 1024 * 1024;
/** Ranges a fill step looks at: it asks the disk which pages of each it holds. */
const FILL_STEP_RANGES = 64;

/**
 * The sync protocol of the example rooms with one set of caches: the Worker has one per isolate,
 * a reader object has its own, and keeps the workspace's objects on its disk (`pages`).
 */
export class SyncHost {
  private readonly caches: EdgeIndexCaches;
  private readonly workers = new Map<string, ReturnType<typeof createSyncbaseWorker<Env>>>();
  private readonly started = Date.now();
  private requests = 0;

  constructor(
    private readonly options: {
      /** Shown in `server-timing`: which kind of host answered. */
      name: string;
      /** The exact byte ranges queries asked for, in memory (default: 24 MB). */
      blocks?: MemorySegmentBlockCache;
      /**
       * A small cache on this host's disk, in pages, that ranges are read through. What every
       * query reads is read into it in the background (`fill`): the index, then the segments'
       * footers. Rows are read from the bucket.
       */
      pages?: SqlPageCache;
      /** Read ranges through loader objects (`fannedOut`): for a host that is a Durable Object. */
      loaders?: DurableObjectNamespaceLike;
      /**
       * Lookups in the colo's cache a request may make. A first page of the Jira workspace makes
       * about 60 reads, and one from the colo's cache takes a tenth of one from the bucket;
       * Workers Paid allows 1,000 subrequests a request. A host with `blocks` on disk needs none.
       */
      edgeCacheCalls: number;
    },
  ) {
    this.caches = new EdgeIndexCaches({
      levels: new MemoryLevelsManifestCache(),
      ...(options.blocks ? { blocks: options.blocks } : {}),
      // A read of `manifest.json` took a query 130 to 220 ms. Rooms compact with the default
      // checkpoint lifetime (15 minutes), and a pinned workspace is not compacted.
      rootMaxAgeMs: 5 * 60_000,
      ...(options.pages ? { onRoot: (prefix, objects) => this.keepNear(prefix, objects) } : {}),
    });
    this.bucketOf = (env) => (this.fanned ??= options.loaders ? fannedOut(env.SEGMENTS, options.loaders) : env.SEGMENTS);
  }

  private fanned: R2BucketLike | null = null;
  /** The bucket as this host reads it. */
  private readonly bucketOf: (env: Env) => R2BucketLike;
  /** The bucket as a request reads it: through the pages on disk, its reads of the bucket counted. */
  private r2(env: RequestEnv): R2BucketLike {
    const bucket = countingR2(this.bucketOf(env), env.io);
    return this.options.pages?.through(bucket) ?? bucket;
  }

  /** What the disk keeps, in the order it is read, and how many of the ranges are on it (counted from the first). */
  private wanted: { signature: string; ranges: ObjectRange[]; held: number; ended?: boolean } = { signature: "", ranges: [], held: 0 };
  private filling: Promise<void> | null = null;
  private fillBucket: R2BucketLike | null = null;
  private env: Env | null = null;

  /**
   * A storage root's manifest was read: its live objects are the ones paged on disk, and their
   * index files and segment footers are kept there, read in the background. Every query reads
   * the index, most read some segments' footers before their rows: with both at hand a query
   * never asked before reads only its rows from the bucket, in one round.
   */
  private keepNear(prefix: string, objects: readonly EdgeRootObject[]): void {
    const pages = this.options.pages!;
    pages.setObjects(`${prefix}/`, new Map(objects.map((o) => [o.key, o.byteSize])));
    const signature = `${prefix} ${objects.length} ${objects.at(-1)?.key ?? ""} ${objects.reduce((n, o) => n + o.byteSize, 0)}`;
    if (signature !== this.wanted.signature) {
      const ranges = [
        ...objects.filter((o) => o.kind === "index").map((o) => ({ key: o.key, offset: 0, length: o.byteSize })),
        ...objects.filter((o) => o.kind === "segment").map((o) => ({ key: o.key, ...o.footer })),
      ];
      this.wanted = { signature, ranges, held: 0 };
    }
    // A fill that ended without holding everything tries once more per manifest read (`rootMaxAgeMs`).
    this.wanted.ended = false;
    this.fill();
  }

  /** Read what the disk is to keep and lacks, a step at a time, with a turn of the event loop for queries between steps. */
  private fill(): void {
    const { pages, loaders } = this.options;
    const env = this.env;
    if (!pages || !env || this.filling || this.wanted.ended || this.wanted.held >= this.wanted.ranges.length) return;
    const bucket = (this.fillBucket ??= loaders ? fannedOut(env.SEGMENTS, loaders, { direct: false }) : env.SEGMENTS);
    this.filling = (async () => {
      for (;;) {
        const wanted = this.wanted;
        if (wanted.held >= wanted.ranges.length) return;
        const before = pages.byteSize;
        const step = await pages.fill(bucket, wanted.ranges.slice(wanted.held, wanted.held + FILL_STEP_RANGES), {
          budgetBytes: FILL_STEP_BYTES,
          requestBytes: FILL_REQUEST_BYTES,
        });
        wanted.held += step.ranges;
        // No room for the rest, or a step that kept nothing (an object the bucket no longer has,
        // a disk that takes no more): the fill ends until the manifest is read again, and
        // queries read the rest from the bucket.
        if (step.full || (step.ranges === 0 && pages.byteSize <= before)) {
          wanted.ended = true;
          return;
        }
        await new Promise((resolve) => setTimeout(resolve, 0));
      }
    })()
      // A read failed: the next request starts it again.
      .catch((err) => console.error("reader fill stopped", err))
      .finally(() => {
        this.filling = null;
      });
  }

  /** What is on this host's disk, for `server-timing`. */
  private get onDisk(): string {
    const pages = this.options.pages;
    if (!pages) return "";
    const mb = (n: number) => Math.round(n / (1024 * 1024));
    return `, disk ${mb(pages.byteSize)} MB${this.filling ? ", filling" : ""}`;
  }

  private workerFor(app: ExampleApp) {
    let worker = this.workers.get(app.slug);
    if (!worker) {
      worker = createSyncbaseWorker<Env>({
        schema: app.schema,
        segmentCodec: getCodec(),
        edgeCacheCallsPerRequest: this.options.edgeCacheCalls,
        indexCaches: this.caches,
        async authenticate(request, env) {
          const ctx = requestRoom(request);
          if (!ctx) return null;
          // Demo authorization: the name in `?user=` picks the sync groups. A real app verifies a JWT here.
          return {
            workspaceId: workspaceId(ctx.app.slug, ctx.room),
            userId: ctx.userId,
            syncGroups: await roomGroups(env, ctx.app, ctx.room, ctx.userId),
          };
        },
        getR2: (env: RequestEnv) => this.r2(env),
        // The request's room: `createSyncbaseWorker` hands over only the workspace id.
        getSequencer: (env: RequestEnv) => timedSequencer(env, env.identity ?? ""),
        async upgradeToFanout(request, env, auth) {
          const ctx = requestRoom(request);
          if (!ctx) return new Response("Unknown room", { status: 400 });
          const headers = new Headers(request.headers);
          headers.set(USER_HEADER, auth.userId);
          headers.set("x-sb-groups", auth.syncGroups.join(","));
          const stub = roomStub(env.FANOUT, ctx.identity);
          return stub.fetch(new Request(request, { headers }));
        },
      });
      this.workers.set(app.slug, worker);
    }
    return worker;
  }

  /** Answer a request made with `syncRequest`. */
  async fetch(request: Request, env: Env): Promise<Response> {
    const ctx = requestRoom(request);
    if (!ctx) return new Response("Unknown room", { status: 400 });
    const io = newRequestIo();
    const started = Date.now();
    timeEdgeCache();
    cacheIo = io;
    this.env = env;
    // After a failed read, or a start with a manifest kept from before.
    this.fill();
    const diskBefore = this.options.pages?.hits ?? 0;
    const requestEnv: RequestEnv = { ...env, io, identity: ctx.identity };
    const res =
      new URL(request.url).pathname === "/sync/bootstrap" && request.method === "GET"
        ? await this.bootstrap(request, requestEnv, ctx)
        : await this.workerFor(ctx.app).fetch(request, requestEnv);
    // Requests of one host interleave: under load a range may count for a neighbour.
    io.diskHits = (this.options.pages?.hits ?? 0) - diskBefore;
    const age = Math.round((started - this.started) / 1000);
    return withServerTiming(res, io, started, `${this.options.name}, up ${age} s, request ${++this.requests}${this.onDisk}`);
  }

  /** Bootstrap carries only `instant` models; `partial` models load per indexed slice on first read. */
  private async bootstrap(request: Request, env: RequestEnv, ctx: NonNullable<ReturnType<typeof requestRoom>>): Promise<Response> {
    const { app, room } = ctx;
    const ws = workspaceId(app.slug, room);
    const seq = timedSequencer(env, ctx.identity);
    const groups = await roomGroups(env, app, room, ctx.userId);
    const reader = new EdgeSegmentReader(
      createEdgeCachedR2(this.r2(env), { maxCacheCalls: this.options.edgeCacheCalls }),
      getCodec(),
      { levelsCache: this.caches.levels, indexCaches: this.caches },
    );
    const wholeStore = async () => {
      // The ID before the rows, as in `readInstantBootstrap`.
      const ids = await dataIdsOf(() => seq.getHeadSeq());
      const hotRows = await seq.readHotRows(groups);
      const boot = await reader.readBootstrap(ws, groups, hotRows);
      return {
        rows: boot.rows.filter((r) => app.instantModels.has(r.key.model)),
        headSeq: headSeqWithHotRows(boot.headSeq, hotRows),
        schemaVersion: boot.schemaVersion,
        ...ids,
      };
    };
    // A demo room is small enough to read whole. A pinned workspace is not (a million issues):
    // its instant models are read one query each, through the index.
    const payload = pinnedRoom(app.slug, room)
      ? await readInstantBootstrap({
          reader,
          workspaceId: ws,
          schema: app.schema,
          syncGroups: groups,
          tail: (model) => seq.readTail(model),
          head: () => seq.getHeadSeq(),
          fallback: () => Promise.reject(new Error("the pinned workspace's index is not ready")),
        })
      : await wholeStore();
    if ((request.headers.get("accept") ?? "").includes(SYNCBASE_BINARY_MIME)) return wireResponse(payload);
    return jsonWithBytes(payload);
  }
}

/**
 * Bytes a reader object may keep on its disk: room for the index and the segments' footers of a
 * workspace far larger than the Jira one, whose are 180 MB in pages (a million issues). Only
 * those are kept, never rows, so the disk holds what the workspace needs and not this much. A
 * Durable Object's disk holds 10 GB and is billed by the gigabyte.
 */
const READER_DISK_BYTES = 7 * 1024 * 1024 * 1024;

/**
 * The reader of one pinned workspace: every bootstrap, query and partial load of it, from every
 * visitor, is answered here, next to the bucket.
 *
 * Why one object: a query is fast when what it reads is at hand. The Worker runs in many
 * isolates, each with its own memory, so the same query took 20 ms in one that had answered it
 * before and a second in one that had not. Here there is one set of caches, and what every
 * query reads is on this object's disk (`SqlPageCache`): the workspace's index and its segments'
 * footers, read in the background. A read from the bucket is a round trip of 100 ms or more, and
 * a query never asked before made four in a row (index keys, posting lists, segment footers,
 * rows); with the first three on disk it makes one, for its rows.
 *
 * It holds nothing that is not in the bucket: deleting it loses only time.
 */
export class RoomReaderDO {
  private readonly host: SyncHost;
  private readonly warm = new KeepWarm();

  constructor(
    ctx: DurableObjectStateFull,
    private readonly env: Env,
  ) {
    const pages = new SqlPageCache(ctx.storage.sql, { maxBytes: READER_DISK_BYTES });
    this.host = new SyncHost({ name: "reader object", pages, blocks: new MemorySegmentBlockCache(16 * 1024 * 1024), loaders: env.LOADER, edgeCacheCalls: 0 });
  }

  async fetch(request: Request): Promise<Response> {
    this.warm.touch();
    return this.host.fetch(request, this.env);
  }
}
