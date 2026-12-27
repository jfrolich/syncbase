/**
 * A browser host killed at every storage operation. `killSweep` runs one session of the app
 * (`SCENARIOS`), copies the storage after every operation, opens each copy as the next session
 * would, and says what is wrong with it: before it reaches the server it holds exactly the rows
 * the server had at the saved cursors for the saved sync groups, then exactly the rows the server
 * has for the user, and an edit made offline arrives once. After a kill around a clear another user
 * may come too, who gets no row or edit of the first one. `opfs-kill.fuzz.ts` runs all of them.
 */
import { loadSyncbaseWasm } from "@syncbase/wasm";
import {
  Model,
  OpfsWorkerHost,
  SyncedStore,
  buildSchemaDescriptor,
  createInProcessHost,
  decodeRows,
  encodeRows,
  field,
  isRowDeleted,
  model,
  type CommittedEvent,
  type MutationOp,
  type OpfsDirectoryHandleLike,
  type OpfsFileHandleLike,
  type RowKey,
  type RowState,
  type RustWasmModule,
} from "../src/index.ts";
import { rid } from "./rid.ts";
import { ScriptedServer } from "./scripted-server.ts";

/** A step of the storage: after a truncate, before a write, half way through it, after its flush, after a removal. A hook that throws makes it fail. */
export type StorageOp = "truncate" | "write" | "half" | "flush" | "remove";

/**
 * Simulates Chrome/Safari Dedicated Worker OPFS (`createSyncAccessHandle`): `onOp` sees every
 * step, to fail it or to copy `files` (contents are replaced, never changed in place). With
 * `slowRemove` other files are written while one is deleted.
 */
export function createSyncAccessOpfs(files = new Map<string, Uint8Array>(), slowRemove = false): {
  root: OpfsDirectoryHandleLike;
  files: Map<string, Uint8Array>;
  setFault: (hook: ((fileKey: string, op: StorageOp) => void) | null) => void;
} {
  let hook: ((fileKey: string, op: StorageOp) => void) | null = null;
  const get = (key: string) => files.get(key) ?? new Uint8Array(0);

  function makeDir(prefix: string): OpfsDirectoryHandleLike {
    return {
      async getDirectoryHandle(name) {
        return makeDir(`${prefix}${name}/`);
      },
      async getFileHandle(name, opts) {
        const key = `${prefix}${name}`;
        if (!files.has(key)) {
          if (!opts?.create) throw new DOMException(`Not found: ${key}`, "NotFoundError");
          files.set(key, new Uint8Array(0));
        }
        const handle: OpfsFileHandleLike = {
          async createSyncAccessHandle() {
            return {
              getSize: () => get(key).byteLength,
              truncate(size: number) {
                const next = new Uint8Array(size);
                next.set(get(key).subarray(0, size));
                files.set(key, next);
                hook?.(key, "truncate");
              },
              read(buf: ArrayBufferView, opts?: { at?: number }) {
                const dst = new Uint8Array(buf.buffer, buf.byteOffset, buf.byteLength);
                const slice = get(key).subarray(opts?.at ?? 0, (opts?.at ?? 0) + dst.byteLength);
                dst.set(slice);
                return slice.byteLength;
              },
              write(buf: ArrayBufferView, opts?: { at?: number }) {
                hook?.(key, "write");
                const at = opts?.at ?? 0;
                const src = new Uint8Array(buf.buffer, buf.byteOffset, buf.byteLength);
                for (const part of [src.subarray(0, src.byteLength >> 1), src]) {
                  const next = new Uint8Array(Math.max(get(key).byteLength, at + part.byteLength));
                  next.set(get(key));
                  next.set(part, at);
                  files.set(key, next);
                  if (part !== src) hook?.(key, "half");
                }
                return src.byteLength;
              },
              flush: () => hook?.(key, "flush"),
              close() {},
            };
          },
        };
        return handle;
      },
      async removeEntry(name) {
        const target = `${prefix}${name}`;
        if (slowRemove) await new Promise((r) => setTimeout(r, 1));
        for (const k of [...files.keys()]) if (k === target || k.startsWith(`${target}/`)) files.delete(k);
        hook?.(target, "remove");
      },
      async *keys() {
        yield* new Set([...files.keys()].filter((k) => k.startsWith(prefix)).map((k) => k.slice(prefix.length).split("/")[0]!));
      },
    };
  }

  return { root: makeDir(""), files, setFault: (next) => void (hook = next) };
}

@model({ name: "Team", loadStrategy: "instant" })
class Team extends Model {
  @field() accessor title = "";
}
@model({ name: "Session", loadStrategy: "instant" })
class Session extends Model {
  @field() accessor title = "";
}
@model({ name: "Issue", loadStrategy: "partial" })
class Issue extends Model {
  @field({ indexed: true }) accessor teamId = "";
  @field() accessor title = "";
}
@model({ name: "Message", scope: { kind: "session", parent: "Session", foreignKey: "sessionId" } })
class Message extends Model {
  @field({ indexed: true }) accessor sessionId = "";
  @field() accessor title = "";
}
/** What an update of the app brings: a new instant model, and a partial one made instant. */
@model({ name: "Note", loadStrategy: "instant" })
class Note extends Model {
  @field() accessor title = "";
}
@model({ name: "Tag", loadStrategy: "partial" })
class PartialTag extends Model {
  @field({ indexed: true }) accessor teamId = "";
  @field() accessor title = "";
}
@model({ name: "Tag", loadStrategy: "instant" })
class InstantTag extends Model {
  @field({ indexed: true }) accessor teamId = "";
  @field() accessor title = "";
}
const models = [Team, Session, Issue, Message, PartialTag];
const updated = [Team, Session, Issue, Message, Note, InstantTag];
const schema = buildSchemaDescriptor(updated);
/** The app's build that runs: `updated` from the update of `new models` on. */
const build = (scenario: string, schemaVersion: number) => (scenario === "new models" && schemaVersion === 2 ? updated : models);
const wasm = (await loadSyncbaseWasm()) as unknown as RustWasmModule;

const DB = "kill";
const SESSION = rid("session");
const SCOPE = `session:${SESSION}`;
const LIST = { model: "Issue", indexName: "teamId", keyValue: "eng" };
/** Version 2 marks the edit it migrates: one migrated twice shows. */
const migrations = [{ fromVersion: 1, toVersion: 2, up: (row: any) => row,
  upOp: (op: MutationOp) => op.op === "put" ? { ...op, fields: { ...op.fields, title: `${op.fields.title}+` } } : op }];

export const SCENARIOS = ["first load", "rebootstrap", "server started over", "server started over and got ahead", "group lost", "group gained", "group lost and gained", "migration", "new models",
  "clear", "clear in a first load", "clear in a rebootstrap"] as const;
export interface KillCase {
  scenario: (typeof SCENARIOS)[number];
  partitions?: boolean;
  /** With a model that syncs in a scope of its own. */
  scoped?: boolean;
  slowRemove?: boolean;
}

interface World {
  workspace: ScriptedServer;
  scope: ScriptedServer | null;
  /** The servers before they started over with an empty log. */
  old?: World;
}

const put = (model: string, name: string, syncGroups: string[], fields: Record<string, unknown> = {}) =>
  ({ op: { op: "put", model, id: rid(name), fields: { title: name, ...fields }, syncGroups } as MutationOp });
const patch = (model: string, name: string, title: string) => ({ op: { op: "patch", model, id: rid(name), fields: { title } } as MutationOp });
const del = (model: string, name: string) => ({ op: { op: "delete", model, id: rid(name) } as MutationOp });

/** The server as it was after the events `keep` takes (all by default), with another life from there. `access`: the groups the user has. */
function fork(srv: ScriptedServer, keep: (ev: CommittedEvent) => boolean = () => true, access: Iterable<string> | null = srv.access): ScriptedServer {
  const next = new ScriptedServer(wasm, schema, [], { ...(srv.partitions && { partitions: srv.partitions }), ...(access && { access: [...access] }) });
  for (const { op, clientEventId } of srv.log.filter(keep)) next.commit([{ op, clientEventId }]);
  next.trimmedBelow = srv.trimmedBelow;
  next.dataId = srv.dataId;
  return next;
}

/** Rows as text, by key: what two replicas of the same state agree on. */
function shown(rows: Array<{ key: RowKey; row: RowState }>): Map<string, string> {
  return new Map(rows.filter(({ row }) => !isRowDeleted(row) && !row.incomplete).map(({ key, row }) =>
    [`${key.model} ${row.fields.title?.kind === "scalar" ? row.fields.title.value : "?"} ${key.id}`, JSON.stringify([...row.syncGroups].sort())]));
}

function difference(got: Map<string, string>, want: Map<string, string>): string[] {
  return [
    ...[...want].filter(([k, v]) => got.get(k) !== v).map(([k]) => `lacks ${k}`),
    ...[...got].filter(([k, v]) => want.get(k) !== v).map(([k]) => `shows ${k}`),
  ];
}

const only = (rows: Map<string, string>, keep: (model: string) => boolean) => new Map([...rows].filter(([k]) => keep(k.split(" ")[0]!)));

function open(world: World, root: OpfsDirectoryHandleLike, schemaVersion: number, models: ReturnType<typeof build>, userId = "u") {
  const schema = buildSchemaDescriptor(models);
  const offline = new ScriptedServer(wasm, schema);
  offline.down = true;
  const host = createInProcessHost({
    schema, wasm, dbName: DB, transport: world.workspace.transport(schema), schemaVersion, migrations,
    retryBaseDelayMs: 1, bootstrapChunkRows: 3, scopeDetachMs: 0,
    createScopeTransport: () => {
      const scope = world.scope;
      if (!scope) return offline.transport();
      return Object.assign(scope.transport(), { fetchBootstrap: async (groups: string[]) => ({ rows: scope.rows(groups), headSeq: scope.seq }) });
    },
    opfsOptions: { getOpfsRoot: async () => root, idleFlushMs: 0, autoFlushThreshold: 2, compactAtSegments: 3 },
  });
  const store = new SyncedStore({ userId, models, schemaVersion, host: { connect: host.connect, dbName: DB, upstream: true }, syncGroups: ["g:1", "g:2", "g:3"] });
  const settle = async () => {
    for (let i = 0; i < 3; i++) {
      await host.settled();
      await store.settled();
    }
  };
  /** What the app does as it opens. */
  const start = async () => {
    await store.connect();
    await settle();
    await host.host.sync.loadPartial([LIST]);
    if (world.scope) {
      store.attachScope(SCOPE);
      for (let i = 0; i < 50 && store.scopeStatus(SCOPE).state !== "live"; i++) await settle();
    }
    await settle();
  };
  const process = async () => {
    world.workspace.process();
    await settle();
  };
  const close = () => {
    store.dispose();
    host.host.dispose();
  };
  return { host, store, settle, start, process, close, opfs: () => host.host.opfsHost! };
}

const isInstant = (m: string) => m === "Team" || m === "Session";
/** Models an update made instant: here whole only after the next load. */
const isNew = (m: string) => m === "Note" || m === "Tag";

/** Why the replica of an open session is not what the server has for the user. */
function wrongOnline({ workspace, scope }: World, host: OpfsWorkerHost): string[] {
  const got = shown(decodeRows(host.engine!.exportConfirmedRows!(false)));
  const all = shown(workspace.rows([...workspace.access!]));
  const eng = shown(workspace.partial({ ...LIST, syncGroups: [...workspace.access!], schemaVersion: 1 }).rows);
  const instant = (m: string) => isInstant(m) || (isNew(m) && host.schemaJson!.includes('"Note"'));
  return [
    ...difference(only(got, instant), only(all, instant)),
    ...difference(only(got, (m) => m === "Issue"), eng).filter((d) => !(d.startsWith("shows") && all.has(d.slice(6)))),
    ...(scope ? difference(only(got, (m) => m === "Message"), shown(scope.rows([]))) : []),
  ];
}

/** Why a replica nothing has reached yet is not a state the server had, for the groups and cursors it was saved with. */
function wrongOffline(world: World, host: OpfsWorkerHost): string[] {
  const got = shown(decodeRows(host.engine!.exportConfirmedRows!(false)));
  if (!host.syncGroups) return difference(got, new Map());
  const of = (rows: Map<string, string>, wrong: typeof wrongWorkspace) =>
    [world, ...(world.old ? [world.old] : [])].map((w) => wrong(w, host, rows)).sort((a, b) => a.length - b.length)[0]!;
  return [...of(only(got, (m) => m !== "Message"), wrongWorkspace), ...of(only(got, (m) => m === "Message"), wrongRoom)];
}

function wrongWorkspace({ workspace }: World, host: OpfsWorkerHost, got: Map<string, string>): string[] {
  const then = fork(workspace, (ev) => ev.seq <= (ev.partitionId ? host.partitionSeqs[ev.partitionId] ?? 0 : host.workspaceCursor), host.syncGroups!);
  const all = shown(then.rows(host.syncGroups!));
  const list = host.engine!.holdsSlice(LIST.model, LIST.indexName, LIST.keyValue);
  const eng = shown(then.partial({ ...LIST, syncGroups: host.syncGroups!, schemaVersion: 1 }).rows);
  return [
    ...difference(only(got, isInstant), only(all, isInstant)),
    ...difference(only(got, isNew), only(all, isNew)).filter((d) => d.startsWith("shows")),
    // Rows of a list whose load had not ended are there without it.
    ...difference(only(got, (m) => m === "Issue"), list ? eng : new Map()).filter((d) => list || !eng.has(d.slice(6))),
  ];
}

function wrongRoom({ scope }: World, host: OpfsWorkerHost, got: Map<string, string>): string[] {
  const cursor = host.scopeSeqs[SCOPE];
  if (!scope || cursor === undefined) return difference(got, new Map());
  // A lost group sets the room's cursor to 0: its rows, of any earlier moment, stay on screen until the next snapshot.
  if (cursor === 0) return scope.log.map(({ seq }) => difference(got, shown(fork(scope, (ev) => ev.seq <= seq).rows([]))).filter((d) => d.startsWith("shows"))).sort((a, b) => a.length - b.length)[0]!;
  return difference(got, shown(fork(scope, (ev) => ev.seq <= cursor).rows([])));
}

interface Kill {
  after: string;
  files: Map<string, Uint8Array>;
  /** The app was told its data is cleared. */
  cleared?: boolean;
  /** How much of each server's log there was. */
  logs: [number, number];
}

/** The storage and the servers as the session under test finds them, with an edit made offline. */
async function prepare({ scenario, partitions, scoped }: KillCase) {
  const workspace = new ScriptedServer(wasm, schema, [], { access: ["g:1", "g:2"], ...(partitions && { partitions: ["p0", "p1"] }) });
  workspace.commit([put("Session", "session", ["g:1"])]);
  workspace.commit([put("Team", "all", []), ...["g:1", "g:2", "g:3"].flatMap((g) => [0, 1, 2, 3].map((i) => put("Team", `${g}-${i}`, [g])))]);
  workspace.commit(["g:1", "g:2", "g:3"].flatMap((g) => [0, 1, 2].map((i) => put("Issue", `${g}-i${i}`, [g], { teamId: i === 2 ? "des" : "eng" }))));
  workspace.commit([put("Note", "note", []), put("Note", "g:3-note", ["g:3"]), put("Tag", "tag", ["g:1"], { teamId: "eng" })]);
  let scope: ScriptedServer | null = null;
  if (scoped) {
    scope = new ScriptedServer(wasm, schema);
    scope.commit([0, 1, 2].map((i) => put("Message", `m${i}`, [], { sessionId: SESSION })));
  }
  const world: World = { workspace, scope };
  const disk = createSyncAccessOpfs();
  const before = open(world, disk.root, 1, models);
  if (!scenario.endsWith("first load")) {
    await before.start();
    await before.opfs().flushL0();
  }
  workspace.down = true;
  for (const t of workspace.transports) t.drop();
  if (scenario.endsWith("first load")) await before.store.connect().catch(() => {});
  await before.store.create(Team, { title: "mine" }, { id: rid("mine"), syncGroups: ["g:1"] }).save();
  await before.opfs().savePending();
  before.close();
  workspace.transports.clear();
  scope?.transports.clear();
  workspace.down = false;
  // While the app was closed.
  workspace.commit([patch("Team", "g:1-0", "changed"), del("Team", "g:1-1"), put("Team", "new", ["g:1"]), patch("Issue", "g:1-i0", "changed"), del("Issue", "g:1-i1")]);
  scope?.commit([patch("Message", "m0", "changed"), del("Message", "m1")]);
  if (scenario.startsWith("server started over")) {
    world.old = { workspace, scope };
    world.workspace = new ScriptedServer(wasm, schema, [], { access: ["g:1", "g:2"], ...(partitions && { partitions: ["p0", "p1"] }) });
    world.workspace.commit([put("Session", "session", ["g:1"]), ...["all", "again"].map((t) => put("Team", t, [])), put("Team", "g:1-0", ["g:2"]),
      ...["g:1-2", "g:1-3"].map((t) => put("Team", t, ["g:1"])), put("Issue", "g:1-i0", ["g:1"], { teamId: "eng" })]);
    if (scope) {
      world.scope = new ScriptedServer(wasm, schema);
      world.scope.commit([put("Message", "m2", [], { sessionId: SESSION })]);
    }
    // Only its data ID tells it from the server before.
    if (scenario.endsWith("ahead")) for (const [now, then] of [[world.workspace, workspace], [world.scope, scope]] as const) {
      while (now && now.log.length <= then!.log.length * 2) now.commit([patch(now === world.scope ? "Message" : "Team", now === world.scope ? "m2" : ["all", "again", "g:1-2"][now.log.length % 3]!, `busy ${now.log.length}`)]);
    }
  }
  if (scenario.endsWith("rebootstrap")) workspace.trimmedBelow = partitions ? Math.max(...Object.values(workspace.partitionSeqs)) : workspace.seq;
  if (scenario.startsWith("group lost")) workspace.access!.delete("g:2");
  if (scenario.startsWith("group") && scenario.endsWith("gained")) workspace.access!.add("g:3");
  return { world, files: disk.files };
}

const clone = ({ workspace, scope, old }: World): World => ({ workspace: fork(workspace), scope: scope && fork(scope), ...(old && { old }) });

/**
 * The session under test on a copy of `files`: it opens, syncs, sends the edit, sees a live change,
 * and saves over and over meanwhile. A `clear` scenario clears its data once: with an unsent edit
 * after the sync, or while it loads, `rows` rows in. `cleared` runs once the app was told so.
 */
async function session(world: World, files: Map<string, Uint8Array>, { scenario, slowRemove }: KillCase, onOp: (key: string, op: StorageOp, files: Map<string, Uint8Array>) => void, cleared = () => {}, rows = 6) {
  const disk = createSyncAccessOpfs(new Map(files), slowRemove);
  disk.setFault((key, op) => onOp(key, op, disk.files));
  const app = open(world, disk.root, versionOf(scenario), build(scenario, versionOf(scenario)));
  let ended = false;
  const saving = (async () => {
    while (!ended) {
      await app.host.host.opfsHost?.flushL0().catch(() => {});
      await new Promise((r) => setTimeout(r, 0));
    }
  })();
  const clear = async () => {
    // On storage with no room at all the clear cannot be saved, and the app hears so.
    await app.store.clearPersistence().then(cleared, (err: Error) => { if (err.message !== "Quota exceeded") throw err; });
    await app.store.connect();
  };
  if (scenario.startsWith("clear in")) {
    void app.store.connect().catch(() => {});
    const loaded = () => decodeRows(app.host.host.opfsHost?.engine?.exportConfirmedRows!(false) ?? encodeRows([])).filter(({ key }) => key.model === "Team").length;
    for (let i = 0; i < 1_000 && loaded() < rows; i++) await new Promise((r) => setImmediate(r));
    await clear();
  }
  await app.start();
  await app.process();
  if (scenario === "clear") {
    app.store.disconnect();
    await app.settle();
    await app.store.create(Team, { title: "secret" }, { id: rid("secret"), syncGroups: ["g:1"] }).save();
    await clear();
    await app.start();
    await app.process();
  }
  world.workspace.commit([patch("Team", "g:1-2", "live"), patch("Issue", "g:1-i0", "live")]);
  await app.settle();
  ended = true;
  await saving;
  // A save that fails is made up for by the next one.
  for (let i = 0; i < 2; i++) await app.opfs().flushL0().catch(() => {});
  const wrong = wrongOnline(world, app.opfs());
  const error = app.opfs().storageError;
  app.close();
  return { disk, wrong, error };
}

const versionOf = (scenario: KillCase["scenario"]) => (scenario === "migration" || scenario === "new models" ? 2 : 1);

/** The servers as they were at the kill. */
function atKill(kill: Kill, world: World): World {
  const cut = (srv: ScriptedServer, n: number) => {
    const log = new Set<CommittedEvent>(srv.log.slice(0, n));
    return fork(srv, (ev) => log.has(ev));
  };
  return { ...world, workspace: cut(world.workspace, kill.logs[0]), scope: world.scope && cut(world.scope, kill.logs[1]) };
}

/** Open a killed session's storage as another user, who is refused or gets nothing of the first one. */
async function reopenAsNext(kill: Kill, world: World, scenario: KillCase["scenario"]): Promise<string[]> {
  const then = atKill(kill, world);
  // Shares a group with the first user, so the server takes that user's edits from this one.
  then.workspace.access = new Set(["g:1", "g:3"]);
  const problems: string[] = [];
  const offline = new OpfsWorkerHost(wasm, { getOpfsRoot: async () => createSyncAccessOpfs(new Map(kill.files)).root, idleFlushMs: 0 });
  await offline.init(JSON.stringify(schema), DB);
  if (offline.claim("v")) {
    problems.push(...difference(shown(decodeRows(offline.engine!.exportConfirmedRows!(false))), new Map()).map((d) => `offline: ${d}`));
    if (offline.liveWrites().length > 0) problems.push(`offline: ${offline.liveWrites().length} edits of the first user`);
  }
  await offline.idle();

  const known = then.workspace.log.length;
  const app = open(then, createSyncAccessOpfs(new Map(kill.files)).root, 1, build(scenario, 1), "v");
  await app.store.connect().catch(async (err: unknown) => {
    if ((err as { code?: string }).code !== "other-user") throw err;
    await app.store.clearPersistence();
  });
  await app.start();
  await app.process();
  problems.push(...wrongOnline(then, app.opfs()).map((d) => `online: ${d}`));
  problems.push(...then.workspace.log.slice(known).map(({ op }) => `sent ${JSON.stringify(op)}`));
  problems.push(...(app.store.hostSyncStatus?.droppedWrites ?? []).map(({ op }) => `reported ${JSON.stringify(op)}`));
  app.close();
  return problems;
}

/** Open a killed session's storage: offline first, then as the app does, twice. */
async function reopen(kill: Kill, world: World, scenario: KillCase["scenario"]): Promise<string[]> {
  const schemaVersion = versionOf(scenario);
  const models = build(scenario, schemaVersion);
  const then = atKill(kill, world);
  const problems: string[] = [];
  const offline = async (when: string, files: Map<string, Uint8Array>) => {
    const host = new OpfsWorkerHost(wasm, { getOpfsRoot: async () => createSyncAccessOpfs(new Map(files)).root, idleFlushMs: 0, schemaVersion, migrations });
    await host.init(JSON.stringify(buildSchemaDescriptor(models)), DB);
    problems.push(...wrongOffline(then, host).map((d) => `${when}: ${d}`));
    // Only a first load has no replica yet, or one after a clear. Before it is online, one saved by the
    // app without a new model is not complete.
    const clears = scenario.startsWith("clear");
    if (when !== "offline" ? !host.complete : !host.syncGroups && !clears && scenario !== "first load") problems.push(`${when}: no replica`);
    if (kill.cleared && [...host.liveWrites(), ...then.workspace.log].some(({ op }) => op.id === rid("secret"))) problems.push(`${when}: an edit came back after the clear`);
    const mine = host.liveWrites().map((p) => p.op.op === "put" ? p.op.fields.title : p.op.op);
    const settled = then.workspace.log.some((ev) => ev.op.id === rid("mine"));
    const want = schemaVersion === 2 ? "mine+" : "mine";
    if (!clears) if (mine.length > 1 || (mine.length === 0 ? !settled : mine[0] !== want)) problems.push(`${when}: waiting edits ${JSON.stringify(mine)}`);
    await host.idle();
  };
  await offline("offline", kill.files);

  // The server went on: a stale cursor or list shows.
  then.workspace.commit([patch("Team", "g:1-3", "later"), del("Team", "all"), put("Issue", "later", ["g:1"], { teamId: "eng" })]);
  then.scope?.commit([patch("Message", "m2", "later")]);
  const disk = createSyncAccessOpfs(new Map(kill.files));
  const app = open(then, disk.root, schemaVersion, models);
  await app.start();
  await app.process();
  problems.push(...wrongOnline(then, app.opfs()).map((d) => `online: ${d}`));
  const arrived = then.workspace.log.filter((ev) => ev.op.id === rid("mine")).length;
  if (arrived !== 1 && !(scenario.startsWith("clear") && arrived === 0)) problems.push(`online: the edit arrived ${arrived} times`);
  await app.opfs().flushL0();
  await app.opfs().orphansSwept();
  const named = Object.keys(JSON.parse(new TextDecoder().decode(disk.files.get(`syncbase-${DB}/manifest.json`))).files).length;
  const stored = [...disk.files.keys()].filter((k) => k.includes("/objects/")).length;
  if (named !== stored) problems.push(`${stored} object files, the manifest names ${named}`);
  app.close();
  await offline("offline again", disk.files);
  return problems;
}

/**
 * Kill one session after each of its storage operations (every `every`-th). With `full`, also
 * run it again on storage that is full from the nth write on, and on storage where only the nth
 * write fails, for every n. Returns how many sessions were reopened and what was wrong.
 */
export async function killSweep(kase: KillCase, { every = 1, full = false } = {}): Promise<{ kills: number; problems: string[] }> {
  const { world, files } = await prepare(kase);
  const problems: string[] = [];
  const note = (where: string, found: string[]) => {
    if (found.length > 0) problems.push(`${where}: ${found.join("; ")}`);
  };
  const logs = (w: World): [number, number] => [w.workspace.log.length, w.scope?.log.length ?? 0];

  const kills: Kill[] = [{ after: "nothing", files, logs: logs(world) }];
  let writes = 0;
  const first = clone(world);
  let cleared = false;
  const ended = await session(first, files, kase, (key, op, now) => {
    if (op === "write") writes++;
    else kills.push({ after: `${op} ${key}`, files: new Map(now), cleared, logs: logs(first) });
  }, () => void (cleared = true));
  note("the session itself", ended.wrong);
  let reopened = 0;
  for (let i = 0; i < kills.length; i += every) {
    reopened++;
    const where = `killed at ${i} of ${kills.length}, after ${kills[i]!.after}`;
    note(where, await reopen(kills[i]!, first, kase.scenario));
    if (kase.scenario.startsWith("clear")) note(`${where}, then another user`, await reopenAsNext(kills[i]!, first, kase.scenario));
  }
  for (const once of full ? [false, true] : []) {
    for (let n = 1; n <= writes; n++) {
      let at = 0;
      const w = clone(world);
      const { disk, wrong, error } = await session(w, files, kase, (_key, op) => {
        if (op === "write" && (++at === n || (at > n && !once))) throw new DOMException("Quota exceeded", "QuotaExceededError");
      });
      const where = `storage ${once ? "failing at" : "full from"} write ${n} of ${writes}`;
      reopened++;
      note(where, [...wrong, ...(at >= n && !once !== (error !== null) ? [`storageError is ${error}`] : []), ...await reopen({ after: "", files: disk.files, logs: logs(w) }, w, kase.scenario)]);
    }
  }
  return { kills: reopened, problems };
}
