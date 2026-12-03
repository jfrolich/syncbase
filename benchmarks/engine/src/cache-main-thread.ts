/**
 * Main-thread cost of the cache (RFC 0004 Phase 2, section 10.1): a host-backed
 * `SyncedStore` on the main thread, `serveSyncbaseHost` in a real Bun Worker
 * (`worker-latency-worker.ts`), issues of about 1 KB.
 *
 *   bun benchmarks/engine/src/cache-main-thread.ts [--label rfc0004-phase2]
 *
 * Runs at 5,000 and 50,000 loaded rows (each in its own Worker) and measures,
 * on the main thread, the synchronous time of handling the host's update
 * messages (decode, cache, patch layer, reactions of the mounted views):
 * 1. a 50-row update: one server batch changing a field of the 50 rows a
 *    mounted list shows (each row rendered: an autorun reading its fields);
 * 2. a 2,500-row update: one batch changing every row of a 2,500-row result,
 *    of which a virtualized list renders 50;
 * 3. a field edit: `issue.title = x; issue.save()` (the synchronous part, in
 *    the patch layer), and the host's acknowledgement update;
 * plus, per update, rows decoded and model objects created or hydrated (the
 * counting test: equal at 5k and 50k), and the main thread's heap with the
 * two views mounted. Writes `results/<label>.json` and `.md`.
 */
import { writeFileSync } from "node:fs";
import path from "node:path";
import { heapSize } from "bun:jsc";
import { autorun } from "../../../packages/reactive/src/index.ts";
import { Model, SyncedStore, field, model, type SharedPortLike } from "../../../packages/client/src/index.ts";

const arg = (n: string, d: string) => {
  const i = process.argv.indexOf(`--${n}`);
  return i >= 0 ? process.argv[i + 1]! : d;
};
const label = arg("label", "rfc0004-phase2");
const RUNS = Number(arg("runs", "30"));

@model({ name: "Issue", loadStrategy: "instant", indexes: [{ name: "team_status", fields: ["teamId", "status"] }], allowedSyncGroupPrefixes: ["team:"] })
class Issue extends Model {
  @field({ fullText: true }) accessor title = "";
  @field() accessor body = "";
  @field({ indexed: true }) accessor teamId = "";
  @field({ indexed: true }) accessor status = "";
  @field({ indexed: true }) accessor priority = 0;
  @field({ indexed: true }) accessor assigneeId = "";
}

const pct = (xs: number[], q: number) => +[...xs].sort((a, b) => a - b)[Math.min(xs.length - 1, Math.floor(xs.length * q))]!.toFixed(3);
const sum = (xs: number[]) => ({ p50: pct(xs, 0.5), p95: pct(xs, 0.95), max: pct(xs, 1) });

async function run(rows: number) {
  const worker = new Worker(new URL("./worker-latency-worker.ts", import.meta.url).href);
  const benchWaiters = new Map<number, (d: any) => void>();
  let benchId = 1;
  let ready!: () => void;
  const readyP = new Promise<void>((r) => (ready = r));
  const listeners = new Set<(ev: { data: unknown }) => void>();
  /** Main-thread time spent on the host's messages since the last `take()`. */
  let busy = 0;
  let messages = 0;
  worker.addEventListener("message", (ev: MessageEvent) => {
    const d = ev.data as any;
    if (d && typeof d === "object" && "bench" in d) {
      if (d.bench === "ready") ready();
      else benchWaiters.get(d.id)?.(d);
      return;
    }
    const t = performance.now();
    for (const l of listeners) l({ data: d });
    busy += performance.now() - t;
    messages++;
  });
  const port: SharedPortLike = {
    postMessage: (d, tr) => worker.postMessage(d, (tr ?? []) as Transferable[]),
    addEventListener: (_t, l) => listeners.add(l),
    removeEventListener: (_t, l) => listeners.delete(l),
  };
  const bench = (msg: Record<string, unknown>): Promise<any> => {
    const id = benchId++;
    return new Promise((r) => {
      benchWaiters.set(id, r);
      worker.postMessage({ ...msg, id });
    });
  };
  const take = () => {
    const out = { ms: busy, messages };
    busy = 0;
    messages = 0;
    return out;
  };
  await readyP;
  const load = await bench({ bench: "load", rows });

  /** Live heap of the main thread (after a full collection). */
  const liveHeap = () => {
    Bun.gc(true);
    return heapSize();
  };
  const heap0 = liveHeap();
  const store = new SyncedStore({ models: [Issue], host: { connect: () => port, dbName: "bench" } });
  const cache = () => store.cache!;
  const counters = () => ({ decoded: cache().client.rowsDecoded, created: cache().stats.modelsCreated, hydrated: cache().stats.modelsHydrated });
  const delta = (a: ReturnType<typeof counters>) => {
    const b = counters();
    return { decoded: b.decoded - a.decoded, created: b.created - a.created, hydrated: b.hydrated - a.hydrated };
  };

  // A 50-row list, each row rendered; a 2,500-row result, 50 rows of it rendered.
  const top = store.query(Issue).orderBy("priority").orderBy("title").limit(50);
  const big = store.query(Issue).orderBy("assigneeId").limit(2500);
  const renders = { list: 0, rows: 0, big: 0 };
  const rowStops = new Map<string, () => void>();
  const renderRows = (items: Issue[], prefix: string) => {
    for (const it of items) {
      const k = prefix + it.id;
      if (rowStops.has(k)) continue;
      rowStops.set(
        k,
        autorun(() => {
          void it.title;
          void it.status;
          void it.priority;
          renders.rows++;
        }),
      );
    }
  };
  const stopTop = autorun(() => {
    const items = top.all();
    renders.list++;
    queueMicrotask(() => renderRows(items, "top:"));
  });
  const stopBig = autorun(() => {
    const items = big.all();
    renders.big++;
    queueMicrotask(() => renderRows(items.slice(0, 50), "big:"));
  });
  for (let i = 0; i < 50 && (top.all().length < 50 || big.all().length < 2500); i++) {
    await store.settled();
    await new Promise((r) => setTimeout(r, 5));
  }
  await store.settled();
  await new Promise((r) => setTimeout(r, 0));
  const firstLoad = take();
  const heapMounted = liveHeap();
  const topIds = top.all().map((i) => i.id);
  const bigIds = big.all().map((i) => i.id);
  if (topIds.length !== 50 || bigIds.length !== 2500) throw new Error(`views not loaded: ${topIds.length} ${bigIds.length}`);

  const measure = async (name: string, f: (n: number) => Promise<void>) => {
    const ms: number[] = [];
    let counts = { decoded: 0, created: 0, hydrated: 0 };
    let msgs = 0;
    for (let n = 0; n < RUNS + 5; n++) {
      const c = counters();
      take();
      await f(n);
      const t = take();
      const d = delta(c);
      if (n >= 5) {
        ms.push(t.ms);
        counts = { decoded: Math.max(counts.decoded, d.decoded), created: Math.max(counts.created, d.created), hydrated: Math.max(counts.hydrated, d.hydrated) };
        msgs = Math.max(msgs, t.messages);
      }
    }
    return { ...sum(ms), ...counts, messages: msgs };
  };

  // 1. A field of the 50 rendered rows.
  const rowRenders0 = renders.rows;
  const u50 = await measure("update50", (n) => bench({ bench: "patchIds", ids: topIds, field: "body", value: `b${n}` }));
  const rowRendersPer50 = (renders.rows - rowRenders0) / (RUNS + 5);
  // Titles of the 50 rendered rows (each row re-renders).
  const u50t = await measure("update50title", (n) => bench({ bench: "patchIds", ids: topIds, field: "title", value: `t${n}` }));
  // 2. Every row of the 2,500-row result (50 of them rendered).
  const u2500 = await measure("update2500", (n) => bench({ bench: "patchIds", ids: bigIds, field: "title", value: `x${n}` }));
  // 3. A field edit: synchronous part and the acknowledgement.
  const editSync: number[] = [];
  const target = top.all()[3]!;
  const edit = await measure("editAck", async (n) => {
    const t = performance.now();
    target.title = `e${n}`;
    const p = target.save();
    editSync.push(performance.now() - t);
    await p;
    await store.settled();
  });
  const heapAfter = liveHeap();
  const instances = cache().instanceCount();
  const held = cache().client.rowCount;
  stopTop();
  stopBig();
  for (const s of rowStops.values()) s();
  store.dispose();
  worker.terminate();
  return {
    rows,
    loadMs: +load.ms.toFixed(1),
    firstLoadMainThreadMs: +firstLoad.ms.toFixed(2),
    update50Body: u50,
    update50Title: u50t,
    rowRendersPer50RowBodyUpdate: rowRendersPer50,
    update2500: u2500,
    fieldEditSync: sum(editSync.slice(5)),
    fieldEditAck: edit,
    heapMB: { beforeStore: +(heap0 / 1e6).toFixed(1), viewsMounted: +(heapMounted / 1e6).toFixed(1), afterRuns: +(heapAfter / 1e6).toFixed(1) },
    cachedInstances: instances,
    heldRows: held,
  };
}

const results = [];
for (const rows of [5000, 50000]) {
  process.stderr.write(`rows ${rows}...\n`);
  results.push(await run(rows));
}
const dir = path.join(import.meta.dir, "../results");
writeFileSync(path.join(dir, `${label}.json`), JSON.stringify({ label, bun: Bun.version, results }, null, 2) + "\n");
const row = (name: string, get: (r: (typeof results)[number]) => unknown) => `| ${name} | ${results.map((r) => String(get(r))).join(" | ")} |`;
const ms = (x: { p50: number; p95: number; max: number }) => `${x.p50} / ${x.p95} / ${x.max} ms`;
const cnt = (x: { decoded: number; created: number; hydrated: number }) => `${x.decoded} / ${x.created} / ${x.hydrated}`;
const md = [
  `# Main-thread cache: ${label}`,
  "",
  `A host-backed \`SyncedStore\` on the main thread, \`serveSyncbaseHost\` in a Bun ${Bun.version} Worker, issues of about 1 KB. Times are the main thread's synchronous handling of the host's update messages (decode, cache, patch layer, reactions of the mounted views), p50 / p95 / max over ${RUNS} runs. Counts are rows decoded / model objects created / model objects hydrated per update (the largest). Chrome is not measured (Phase 3).`,
  "",
  `| measurement | ${results.map((r) => `${r.rows} rows`).join(" | ")} |`,
  `| --- | ${results.map(() => "---").join(" | ")} |`,
  row("50-row update, field not rendered (body)", (r) => ms(r.update50Body)),
  row("50-row update, counts", (r) => cnt(r.update50Body)),
  row("50-row update, rendered field (title)", (r) => ms(r.update50Title)),
  row("50-row update (title), counts", (r) => cnt(r.update50Title)),
  row("2,500-row update (50 rendered)", (r) => ms(r.update2500)),
  row("2,500-row update, counts", (r) => cnt(r.update2500)),
  row("field edit, synchronous (patch layer)", (r) => ms(r.fieldEditSync)),
  row("field edit, acknowledgement update", (r) => ms(r.fieldEditAck)),
  row("field edit ack, counts", (r) => cnt(r.fieldEditAck)),
  row("first load of both views (main thread)", (r) => `${r.firstLoadMainThreadMs} ms`),
  row("main-thread heap after GC: before store / views mounted / after runs", (r) => `${r.heapMB.beforeStore} / ${r.heapMB.viewsMounted} / ${r.heapMB.afterRuns} MB`),
  row("rows held / model instances", (r) => `${r.heldRows} / ${r.cachedInstances}`),
  "",
].join("\n");
writeFileSync(path.join(dir, `${label}.md`), md);
console.log(md);
process.exit(0);
