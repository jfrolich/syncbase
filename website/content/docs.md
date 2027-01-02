---
title: syncbase API reference
description: Complete reference for the syncbase sync engine — models, store, queries, mutations, commands, CRDT fields, overlays, presence, React bindings, authorization, the Cloudflare server and the self-hosted multi-node cluster.
version: 0.0.20
---

# syncbase API reference

> This document is written to be read by people and by coding agents. The same content is served as plain Markdown at [`/docs.md`](/docs.md); an index for LLM tooling lives at [`/llms.txt`](/llms.txt). Every code block is complete enough to copy.

syncbase is a local-first sync engine. Your app reads and writes a local replica of the data it is allowed to see; one sequencer per workspace orders every write; fan-out servers push the result to every connected client — browser tabs, phones and agents — in milliseconds.

**Status:** `0.0.20`, pre-release. APIs below match the source in `packages/*` at this version. Breaking changes are possible before `1.0`.

## Packages

| Package | Purpose |
| --- | --- |
| `@syncbase/client` | Models, decorators, `SyncedStore`, queries, commands, CRDT codecs, transports, persistence |
| `@syncbase/react` | `SyncbaseProvider`, `useModel`, `useCollection`, `useQuery`, `useReactive`, `useCrdt`, `useAwareness`, DevTools |
| `@syncbase/reactive` | The reactive core: `Signal`, `Computed`, `Reaction`, `batch`, `untrack` (no external signal library) |
| `@syncbase/runtime` | Host-neutral server core: `WorkspaceSequencer`, `WorkspaceFanout`, `createSyncbaseWorker`, manifest v2, leveled compaction, delta packs, WAL stores (`FollowerWalStore`, `ObjectEpochWalStore`), `NodeLeaseCoordinator`, JWT auth, write policies |
| `@syncbase/cf` | Cloudflare host: re-exports `@syncbase/runtime` for Workers and Durable Objects |
| `@syncbase/wasm` | Precompiled engine for browsers and Workers. It needs WebAssembly SIMD (Chrome 91, Firefox 89, Safari 16.4 or later). Installed with `@syncbase/client`, which loads it |
| `@syncbase/schema` | Language-neutral schema DSL, `schema.ir.json`, breaking-change diffing, codegen |
| `@syncbase/node` | Bun host: `createClusterSyncbaseServer` (multi-node), `createStandaloneSyncbaseServer`, `S3ObjectStore`, `FileSystemObjectStore` |
| `@syncbase/react-native` | React Native bridge (MMKV/AsyncStorage persistence, AppState/NetInfo) |
| `@syncbase/vite` | Vite plugin: Stage 3 decorators in Rollup/esbuild builds, ES-module workers |
| `@syncbase/cli` | `syncbase serve`, `diagnose`, `gc`, `lock`, `codegen`, `diff`, `migrate`, `inspect`, `token`, and `deploy`, `secrets` and `domains` for [Syncbase Cloud hosting](#syncbase-cloud-hosting) |
| Swift / Kotlin | UniFFI bindings to the same engine (`packages/swift`, `packages/kotlin`), for Apple silicon Macs, iOS, and 64-bit ARM Android |

The packages are compiled ES modules with type declarations. They run in browsers, in Workers, under Bun and under Node (22.3 or later for loading the engine from disk); `@syncbase/node` and `@syncbase/cli` use Bun's own APIs and need Bun.

`@syncbase/cf` is `export * from "@syncbase/runtime"`: every server symbol below can be imported from either. `@syncbase/node` and `@syncbase/cli` depend on `@syncbase/runtime` directly and never load Cloudflare code.

## Mental model

Five facts explain the whole system.

1. **Every client holds a replica.** The engine runs in a dedicated Worker (WASM) and persists immutable segments plus a WAL to OPFS. Reads are synchronous memory reads.
2. **Every write is optimistic.** A mutation is applied to a local *overlay* on top of confirmed state, rendered immediately and queued for the server.
3. **One sequencer orders everything.** Each workspace has one owner: a Sequencer Durable Object on Cloudflare, or the replica that holds the workspace's ownership record in a self-hosted cluster. It validates writes, runs commands authoritatively, assigns a monotonically increasing `seq` and appends to its WAL.
4. **Fan-out pushes, filtered.** Fan-out Durable Objects (or cluster replicas) hold the WebSockets and forward each committed batch only to clients whose *sync groups* and *subscriptions* match.
5. **Clients rebase.** When a server batch arrives the client drops its overlay, applies the batch in `seq` order, removes confirmed mutations and replays the rest. Intent is preserved because commands are replayed, not their results.

```
client  write ──▶ overlay ──▶ render (0 ms)
          │
          └──▶ fan-out DO ──▶ sequencer DO  (validate · command · seq · WAL)
                                   │
          ◀── delta (seq n) ◀──────┘    flush ──▶ R2 segments ──▶ compactor
client  drop overlay · apply seq n · replay pending
```

## Quickstart

### 1. Install

```bash
bun add @syncbase/client @syncbase/react
bun add -d @syncbase/vite @syncbase/cli
```

`@syncbase/client` brings the engine (`@syncbase/wasm`) with it. An agent or a script that renders nothing needs only `@syncbase/client`.

Models use TypeScript Stage 3 decorators (no `experimentalDecorators`). With Vite, add the plugin.

```ts
// vite.config.ts
import { defineConfig } from "vite";
import react from "@vitejs/plugin-react";
import syncbase from "@syncbase/vite";

export default defineConfig({ plugins: [react(), syncbase()] });
```

### 2. Define models

```ts
// models.ts
import { Model, model, field, belongsTo, hasMany, type ReactiveCollection } from "@syncbase/client";

/** The first team. Every row ID is a UUID. */
export const TEAM_ID = "5f0c6c1e-8a1b-4d43-9c55-2e7f3a90b6d1";

@model({ name: "Team" })
export class Team extends Model {
  @field() accessor name = "";
  @hasMany(() => Issue, { foreignKey: "teamId" }) accessor issues!: ReactiveCollection<Issue>;
}

@model({
  name: "Issue",
  loadStrategy: "partial",
  syncGroups: (i: Issue) => [`team:${i.teamId}`],
})
export class Issue extends Model {
  @field({ indexed: true }) accessor teamId = "";
  @field({ fullText: true }) accessor title = "";
  @field({ enumValues: ["todo", "doing", "done"] }) accessor status = "todo";
  @field({ default: () => 0 }) accessor priority = 0;
  @belongsTo(() => Team) accessor team: Team | undefined;
}

export const MODELS = [Team, Issue];
```

### 3. Run a server

For development, one command serves the models at `http://localhost:8080` from a folder on disk (it needs [Bun](https://bun.sh)). The second prints a token for a user; put it in `.env.local` as `VITE_SYNCBASE_TOKEN`.

```bash
bunx syncbase serve --schema src/models.ts --jwt-secret dev-secret
bunx syncbase token --secret dev-secret --user alice --workspace default --groups team:5f0c6c1e-8a1b-4d43-9c55-2e7f3a90b6d1
```

In production the server is a [Cloudflare Worker](#server-cloudflare) or [your own replicas](#server-multi-node-self-hosted), and your backend issues the tokens (see [Authorization](#authorization)).

### 4. Create a store and connect

The engine runs in a worker that every tab of the app shares. The worker entry is two lines:

```ts
// syncbase.worker.ts
import { serveSyncbaseHost } from "@syncbase/client";
import { MODELS } from "./models";

serveSyncbaseHost({ models: MODELS });
```

```ts
// store.ts
import { createBrowserSyncbase } from "@syncbase/client";
import { MODELS, TEAM_ID } from "./models";

export const { store } = createBrowserSyncbase({
  models: MODELS,
  // Keep the URL inline so the bundler emits the worker.
  worker: (kind, name) =>
    kind === "shared"
      ? new SharedWorker(new URL("./syncbase.worker.ts", import.meta.url), { type: "module", name })
      : new Worker(new URL("./syncbase.worker.ts", import.meta.url), { type: "module", name }),
  baseUrl: "http://localhost:8080",
  token: import.meta.env.VITE_SYNCBASE_TOKEN,
  userId: "alice",
  syncGroups: [`team:${TEAM_ID}`],
});

await store.connect(); // opens what an earlier visit saved, loads or catches up, then stays live
```

### 5. Render

```tsx
// App.tsx
import { Suspense } from "react";
import { SyncbaseProvider, useQuery } from "@syncbase/react";
import { Issue, Team, TEAM_ID } from "./models";
import { store } from "./store";

function IssueList({ team }: { team: Team }) {
  return (
    <section>
      <h2>{team.name}</h2>
      <button onClick={() => void store.create(Issue, { teamId: team.id, title: "New issue" }).save()}>
        New issue
      </button>
      <ul>
        {/* `team.issues` is an array; a slice still loading suspends briefly, then renders [] until it arrives */}
        {team.issues.map((issue) => (
          <li key={issue.id} onClick={() => { issue.status = "done"; void issue.save(); }}>
            {issue.title} — {issue.status}
          </li>
        ))}
      </ul>
    </section>
  );
}

function Teams() {
  const teams = useQuery((s) => s.all(Team));
  if (teams.length === 0) {
    return (
      <button onClick={() => void store.create(Team, { name: "Engineering" }, { id: TEAM_ID }).save()}>
        New team
      </button>
    );
  }
  return teams.map((team) => <IssueList key={team.id} team={team} />);
}

export const App = () => (
  <SyncbaseProvider store={store}>
    <Suspense fallback={null}><Teams /></Suspense>
  </SyncbaseProvider>
);
```

Open the app in two browsers: a team or an issue made in one shows in the other. `issue.save()` re-renders immediately, sends a field-level patch, and every other client viewing that issue updates within one round trip to the edge.

## Models

A model is a class that extends `Model` and is registered with `@model`. Schema is extracted at runtime from the decorators — no codegen is required for TypeScript apps.

### Schema lockfile

Decorators cannot see TypeScript types at runtime. `syncbase lock` reads them with the type checker and writes the schema to `syncbase.lock.json`, which you commit:

```bash
syncbase lock src/models.ts           # write syncbase.lock.json; refuses a breaking change without a new schemaVersion
syncbase lock src/models.ts --check   # CI: fail when the lockfile is out of date
```

Give the store and the worker entry the lockfile and they take the schema and `schemaVersion` from it:

```ts
import lockfile from "./syncbase.lock.json";

createBrowserSyncbase({ models: MODELS, lockfile, worker, baseUrl, userId });
serveSyncbaseHost({ models: MODELS, lockfile, commands });   // syncbase.worker.ts
```

A model's `scope` can be an object literal or a `const` variable set to one, also an imported one. `syncbase lock` fails when it cannot read the scope from the source.

A model class whose fields, indexes or load strategy no longer match the lockfile throws at startup with `Run 'syncbase lock'`. A change of type alone is only caught by `--check`.

A browser replica is saved with a hash of its schema. One saved under another schema of the same `schemaVersion`, such as before an index was added, is rebuilt from its rows when it is opened.

### `@model(options)`

| Option | Type | Default | Meaning |
| --- | --- | --- | --- |
| `name` | `string` | class name | Stable model name on the wire and in storage. Set it explicitly; minifiers rename classes. |
| `loadStrategy` | `"instant" \| "partial" \| "placeholder" \| "explicit" \| "local"` | `"instant"` | When rows are loaded. See below. |
| `indexes` | `{ name: string; fields: string[] }[]` | `[]` | Extra indexes over one or more fields. `store.where(Model, name, encodeCompositeIndexKey([…]))` and `GET /sync/partial` read one of its slices by key, a value per field, and live updates follow that slice like one of an indexed field. |
| `syncGroups` | `(row) => string[]` | — | Computes the sync groups a row belongs to. Authorization and routing derive from this. |
| `syncMode` | `"sync" \| "query-only" \| "server-only"` | `"sync"` | `query-only` rows are only for [server search](#serving-scopes-and-search). `server-only` rows [never leave the server](#server-only-models). |
| `syncGroupTemplates` | `string[]` | `[]` | Declarative form of `syncGroups`, e.g. `["team:{teamId}"]`: each `{field}` is replaced by the row's value. Schema extraction and diffing read it too. `syncGroups` wins when both are set. |
| `allowedSyncGroupPrefixes` | `string[]` | `[]` | Restrict which group prefixes a row may carry. |

**Load strategies**

- `instant` (the default) — loaded with the bootstrap, so every query is answered on the device. Right for most models; change it for a table too large to download whole.
- `partial` — for large tables (issues, messages, events): queries ask the server for an answer over the model's rows in the caller's sync groups, using `/sync/query` or `/sync/aggregate`. The client keeps the returned rows and evaluates ordinary row queries locally, so your own writes show at once, also offline. It asks again when server changes can affect the answer. Counts and totals start from the server's number and adjust for changes the client sees; grouped aggregates and pages sorted by `_score` keep the server's answer until refreshed. A collection (`team.issues`, `store.where(Issue, "teamId", id)`) is a row query too: a page that `loadMore()` grows. Row queries without `.limit(n)` read the first 100 rows (`DEFAULT_PAGE_SIZE`); counts and aggregates cover all matches. Queries do not download the model or a whole indexed slice. See [How partial queries run](#how-partial-queries-run) for exceptions and refresh behavior.
- `placeholder`, `explicit` — loaded only when your code asks.
- `local` — never synced; lives only in this client. For rows that live only on the server, see [Server-only models](#server-only-models).

### Server-only models

Use `syncMode: "server-only"` for data that belongs with your rows but that clients may not see or do not need. Examples are a key, or bookkeeping such as a retry count or the last event a job processed:

```ts
@model({
  name: "SessionSecret",
  syncMode: "server-only",
  scope: { kind: "session", parent: "Session", foreignKey: "sessionId" },
})
class SessionSecret extends Model {
  @field({ indexed: true }) accessor sessionId = "";
  @field() accessor apiKey = "";
}
```

**No client receives a row of it, whatever its sync groups say.** Rows without groups stay hidden too. Bootstrap, live updates and delta leave the rows out, and partial loads and queries answer `unknown model`. A client that declares the model finds no rows.

- **Write it** in a [server command](#server-commands), an outbox handler's `ctx.commit` or `commitTrusted`, in one commit with other rows if you like. A direct client write or a shared command fails with `forbidden: server-only model`. A client can still call a server command whose `model` is server-only. If the row has sync groups, the caller must be in one of them.
- **Read it** with `ctx.getRow(model, id)` in a server command or [outbox handler](#transactional-outbox), and with `ctx.query(spec)` in a handler. A search projector gets its rows too, so leave them out of the documents it returns.
- **Segment it** with a `scope` or with sync groups. With a `scope`, the rows live in that session's scope and are deleted with it. Without one, `ctx.query({ model: "Note" }, { syncGroups: ["session:42"] })` reads the rows in that group and the rows in no group.

What a server command returns in `reject(reason)`, or copies to a field of another model, does reach clients. The model's name and fields are in the schema, which your app's bundle contains. Leave out `loadStrategy`.

Choose this when you add the model. Changing an existing model to `server-only` breaks schema compatibility. It does not remove rows from devices that have them, and a device that catches up can still receive changes from before.

The native server runs no server commands, so it refuses to start with a schema that has a server-only model. Syncbase Cloud does not accept `syncMode` in a schema yet.

### `@field(options)`

Works on `accessor` fields (recommended) and on plain class fields.

```ts
@field() accessor title = "";
@field({ default: () => Date.now() }) accessor createdAt = Date.now();
@field<string[]>({ default: () => [] }) accessor labels: string[] = [];
```

| Option | Type | Default | Meaning |
| --- | --- | --- | --- |
| `type` | `"string" \| "number" \| "boolean" \| "bytes" \| "json"` | from the initial value | Stored value type. `syncbase lock` and `syncbase serve` read it from the field's TypeScript type; `@model` reads it from the field's initial value (or `default`): a number, boolean, `Uint8Array`, or object/array makes it `number`, `boolean`, `bytes`, or `json`, and `""`, `undefined` or `null` makes it `string`. Name it only when the initial value does not show the type, such as `accessor score: number \| null = null`. |
| `indexed` | `boolean` | `false` | Build a posting-list index. Required for `where()` slices and `hasMany` foreign keys. |
| `fullText` | `boolean` | `false` | Tokenize into full-text postings (`__ft:<field>`). Enables `query().search()`. |
| `lazy` | `boolean` | `false` | Value is fetched on first read instead of with the row. |
| `optional` | `boolean` | `false` | Field may be absent. |
| `enumValues` | `readonly string[]` | — | Allowed values. |
| `default` | `() => T` | — | Default for new rows. |

Every field is merged **per field, last-writer-wins** by `seq`. Two clients editing different fields of the same row never conflict.

### Relations

```ts
@belongsTo(() => Team, { foreignKey: "teamId" }) accessor team: Team | undefined;
@hasMany(() => Issue, { foreignKey: "teamId" }) accessor issues!: ReactiveCollection<Issue>;
```

- `belongsTo(target, { foreignKey?, indexed?, load?: "lazy" | "eager" })` resolves the parent from the store. Reading an unhydrated lazy parent suspends.
- `hasMany(target, { foreignKey, load?: "partial" | "instant", pageSize?, orderBy? })` returns a `ReactiveCollection` backed by the target's index on `foreignKey`: a page of `pageSize` rows (default 100) in `orderBy` order (a field, or `[field, "desc"]`; default by id).

### `@crdtField(codec, { lazy? })`

Declares a field whose value is a CRDT document. See [CRDT fields](#crdt-fields).

### Instance API

| Member | Description |
| --- | --- |
| `id: string` | Primary key, a UUID (generated if not given). See [Row IDs](#row-ids). |
| `save(): Promise<this>` | Persist changed fields. A new model emits a `put`; an existing one emits a `patch` of only dirty fields. |
| `delete(): Promise<void>` | Tombstone the row. A later `put` can recreate it; `patch` and CRDT updates do not resurrect it. |
| `isNew`, `isDirty`, `isDeleted` | Lifecycle flags (reactive). |
| `lifecycle` | `"new" \| "persisted" \| "deleted"`. |
| `syncGroups: string[]` | Groups this row belongs to. |

### Row IDs

**Every row ID is a UUID**, of any version, written in lowercase with dashes. A new row gets a random one. When the app must know an ID in advance, make it with `stableId`, which always gives the same UUID for the same parts:

```ts
import { generateId, stableId } from "@syncbase/client";

store.create(Issue, { title: "New issue" });                     // a random UUID
store.create(Settings, {}, { id: stableId(team.id, "settings") }); // one settings row per team
const id = generateId();                                         // a random UUID to use before you create the row
```

`stableId` needs no network and no `await`. Each part is one version 5 UUID step, so `stableId("a", "bc")` and `stableId("ab", "c")` differ. In Python, `stableId(a, b)` is `uuid5(uuid5(UUID("25286c22-77b8-567f-adba-dbbb90bf29d6"), a), b)`. Anyone who knows the parts can work out the ID, so never use it as a secret.

The client throws on any other ID before it shows or saves the write. When a command produces one locally, the host rejects the whole command, so nothing of it shows. Every server also checks each write, including the ones that commands, `beforeWrite` and trusted code produce, and rejects it with `invalid row ID '…': it must be a UUID, lowercase and with dashes`. Keep a readable name, slug or external key in an indexed field. In Swift, call `UUID().uuidString.lowercased()`, because `uuidString` is uppercase. In Kotlin, `UUID.randomUUID().toString()` is already lowercase.

### On-demand scopes

Keep the list of sessions in the workspace. Give each session its own sync source for the messages that readers open together:

```ts
@model({ name: "Message", scope: { kind: "session", parent: "Session", foreignKey: "sessionId" } })
class Message extends Model {
  @field({ indexed: true }) accessor sessionId = "";
  @field() accessor text = "";
}

const release = store.attachScope(`session:${session.id}`);
const messages = await store.where(Message, "sessionId", session.id).load();
// When the screen closes:
release();
```

Register the workspace `Session` model too. All models of one kind must share a single workspace parent and use an indexed string foreign key. The kind matches `[a-z][a-z0-9_-]{0,31}`. Parent IDs are [row IDs](#row-ids): immutable and never reused. A row ID must be unique across scopes, as generated ones are. Do not change the foreign key or mix sources in a batch. Scoped models default to `partial`; query-only models default to `explicit`. Neither supports `instant`, and a model cannot be both. A scoped model can be [`server-only`](#server-only-models). Changing a model's source breaks schema compatibility.

`store.scopeStatus(key)` reports `state` and `error`. States are `detached`, `bootstrapping`, `catchingUp`, `live`, `error`, `evicting` and `revoked`. React's `useScope(Message, id)` or `useScope("session", id)` holds a lease until unmount and returns the status. Watching a collection on the scope foreign key holds a lease automatically. A read that suspends holds one for up to 30 seconds after it loads, so the scope is still open when its view mounts. A one-shot `.load()` releases its lease after loading. When a scope fails to load, `state` is `error` and the host retries, first within 250 ms and then at growing intervals of up to 30 seconds. A collection that is being read keeps waiting meanwhile and shows its rows once a retry succeeds; `.load()` rejects with the error. The host shares one socket per scope across tabs. `scopeDetachMs` defaults to 15,000; `maxCachedScopes` defaults to 32. Eviction skips open scopes, pending writes and drafts. Revocation also purges detached data and discards edits for that scope.

#### Large scopes

Opening a scope loads all its rows, whatever `loadStrategy` says. That suits a session of a few hundred messages. For a scope that keeps growing, such as a chat channel, load a model in parts:

```ts
@model({ name: "Post", scope: { kind: "channel", parent: "Channel", foreignKey: "channelId", load: "partial" } })
class Post extends Model {
  @field({ indexed: true }) accessor channelId = "";
  @field({ type: "number", indexed: true }) accessor at = 0;
}

const release = store.attachScope(`channel:${channel.id}`);
const newest = store.query(Post).where("channelId", channel.id).orderBy("at", "desc").limit(50);
```

The scope then opens without the rows of `Post`, and with those of its other models. The server answers each query that names the scope (`where` on the foreign key) while the scope is attached, and its rows stay on the device. Raise `limit` for older ones. Every change in the scope still arrives, also of rows that are not loaded: a change alone shows nothing, until a query loads the row. A query that does not name the scope, and `store.load(Post, id)`, read only what is on the device. When a scope has to load again, for example because its log no longer reaches back far enough, the loaded rows leave and the queries on screen are asked again.

Adding or removing `load` is a compatible schema change. Deploy the server first: an older one ignores the request and sends all rows. An older client keeps getting all rows.

When a follower tab reloads or closes, it releases its BroadcastChannel leases on `pagehide` unless the browser keeps the page in its back/forward cache. A watched `@hasMany` collection becomes empty on revocation without suspending again. Use `useScope` to distinguish revocation from an empty session.

To run a command on a row this tab has not loaded, name its scope: `store.runCommand(cmd, messageId, payload, { scopeKey: "session:<id>" })`. Without it the call rejects, because the ID alone does not say which scope the row is in.

A live scope has the full authorized session. A local query without a session constraint sees only cached scopes. Use a query-only projection for organization-wide search.

## Store

A `SyncedStore` is what the app reads and writes: models, queries and the cache of rows it shows. The engine behind it, with the saved local copy, the commands and the connections to the server, runs in an **engine host**: a worker in a browser, the same process elsewhere.

### `createBrowserSyncbase(options)`

Returns `{ store, mode, dispose }` for a browser tab. The host runs in the app's worker, a `SharedWorker` where the browser has one; otherwise the tab elected leader runs it in a dedicated worker and the other tabs reach it through that tab.

| Option | Type | Description |
| --- | --- | --- |
| `models` | `ModelClass[]` | All model classes. Required. |
| `worker` | `(kind, name) => Worker \| SharedWorker` | Constructs the worker entry, a module that calls `serveSyncbaseHost`. Required. See the [Quickstart](#4-create-a-store-and-connect). |
| `baseUrl` | `string` | The sync server. Required. |
| `token` | `string \| (() => string \| Promise<string>)` | The client's JWT, or a function that gets one from your backend. See [Token renewal](#token-renewal). |
| `userId` | `string` | The ID of the signed-in user. Required: the local copy belongs to this user, and the server refuses a token of another one. An app without sign-in passes one fixed ID. See [Sign out and switch users](#sign-out-and-switch-users). |
| `syncGroups` | `string[] \| "all"` | Groups this client subscribes to. Must be a subset of what its token grants. Without any, the client gets public rows only. `"all"` asks for every group the user has. For a Syncbase Cloud admin that includes groups that appear later. A tab that asks for `"all"` keeps every row, whatever groups the other tabs name. A user who gets a group while connected gets its rows on the next connection; `setSyncGroups("all")` makes one now. |
| `lockfile` | `syncbase.lock.json` | The schema lockfile. The store takes its schema and `schemaVersion` from it; give the worker entry the same one. |
| `dbName` | `string` | Name of the saved local copy and of the shared worker (default `syncbase-<userId>`). |
| `schemaVersion` | `number` | This client's schema version (default: the lockfile's, else `1`). |
| `maxCachedModels` | `number` | Rows a tab keeps beyond those its live queries show (default `5000`). |
| `dehydrateAfterMs` | `number` | How long a query nobody watches keeps its result (default `30000`). |
| `onUpgradeRequired` | `(info) => void` | Called when the server or the host needs another schema version (HTTP 426). |
| `onReject` | `(reject) => void` | Called when the host or the server refuses one of this store's writes. |

### `serveSyncbaseHost(options)` and `createInProcessHost(options)`

`serveSyncbaseHost` is the whole worker entry. `createInProcessHost` makes a host in the current process, for agents, scripts and tests: pass it as `host` to `new SyncedStore`. See [Agents](#agents).

| Option | Type | Description |
| --- | --- | --- |
| `models` | `ModelClass[]` | All model classes (or `schema`, or a `lockfile`). |
| `lockfile` | `syncbase.lock.json` | The schema lockfile, the same one the store is given. |
| `commands` | `CommandDefinition[]` | Semantic commands. They run in the host. |
| `partitions` | `PartitionResolver` | The server's resolver, when it splits the workspace by sync group, field or your own rule. See [Writing to a split workspace](#writing-to-a-split-workspace). |
| `schemaVersion` | `number` | The app's schema version (default: the lockfile's, else `1`). |
| `migrations` | `MigrationRegistry \| Migration[]` | Forward migrations for a local copy and pending writes saved by an older version. |
| `dbName` | `string` | Name of the saved local copy. |
| `transport` | `SyncTransport` | `createInProcessHost` only: `WebSocketSyncTransport`, or `InMemorySyncTransport` for tests. Omit for a local-only store. The worker gets its connection from `createBrowserSyncbase`. |
| `loadWasm` | `() => Promise<module>` | The engine. `serveSyncbaseHost` loads `@syncbase/wasm` itself; give `createInProcessHost` `loadSyncbaseWasm` from `@syncbase/wasm`. |

### `new SyncedStore(options)`

`createBrowserSyncbase` calls this for you. Outside a browser:

| Option | Type | Description |
| --- | --- | --- |
| `models` | `ModelClass[]` | All model classes. Required. |
| `host` | engine host | From `createInProcessHost(...)`. Required. |
| `userId` | `string` | As above. Required. |
| `lockfile`, `clientId`, `syncGroups`, `schemaVersion`, `maxCachedModels`, `dehydrateAfterMs`, `onUpgradeRequired`, `onReject` | | As above. `clientId` is a stable id for this replica, generated if omitted. |

### Methods

| Method | Description |
| --- | --- |
| `connect(): Promise<void>` | Open the saved local copy, then load or catch up and stay live. Reconnects with backoff. Offline with a saved copy it resolves too. Rejects with a `SavedDataError` when the copy is [another user's](#sign-out-and-switch-users), or when the browser [cannot read it](#when-the-browser-cannot-read-the-copy). |
| `disconnect()` / `dispose()` | Close the connection / release everything. |
| `restoreLocal(): Promise<boolean>` | Open the saved local copy without touching the network. `true` when an earlier visit left one, so the app can render from it while `connect()` catches up. `connect()` calls it itself. |
| `flushPersistence()` / `clearPersistence()` | Force a write to disk (rejects when the browser could not save) / wipe local data, unsent edits and [drafts](#overlays) included, whoever's they are. See [Sign out and switch users](#sign-out-and-switch-users). |
| `create(Model, fields?, { id?, syncGroups? })` | New unsaved instance bound to the store. Call `save()`. |
| `get(Model, id)` | Synchronous lookup. Returns `undefined` if not loaded. For a row of a [scope](#on-demand-scopes) it also asks the local engine, so a reactive read runs again, and a later call returns the row, once the scope has loaded it. |
| `getSuspense(Model, id)` | Like `get`, but loads by id and throws the promise for `<Suspense>`. |
| `all(Model)` | All hydrated rows of a model (reactive). |
| `where(Model, field, value, { pageSize?, orderBy? })` | Cached `ReactiveCollection` for an indexed equality slice: a page of its rows. Registers a server subscription while watched. |
| `query(Model)` | Fluent query builder. See [Queries](#queries). |
| `aggregate(Model, spec, { filter?, overlay? }?)` | Reactive grouped aggregate over local rows; does not request missing rows itself. See [Grouped aggregates](#grouped-aggregates). |
| `explain(Model, spec?, { analyze?, overlay? }?)` | Asynchronous local query plan; `spec` omits `model`. `analyze: true` also executes it. |
| `remoteQuery(spec)`, `remoteAggregate(spec)`, `remoteExplain(spec, { analyze? }?)` | One-shot server reads over authorized rows. Require an upstream transport. See [Server queries and explain](#server-queries-and-explain). |
| `runCommand(cmd, target, payload, { partition?, scopeKey? }?)` | Run a semantic command. See [Commands](#commands). In a [split workspace](#writing-to-a-split-workspace), `partition` says where an unloaded `target` is. `scopeKey` does so for a row of a [scope](#on-demand-scopes). |
| `files.upload`, `files.download`, `files.signedUrl`, `files.delete` | Transfer files and create expiring links. See [Files](#files). |
| `createOverlay`, `applyLocalToOverlay`, `promoteOverlay`, `discardOverlay`, `listOverlays` | Named drafts. See [Overlays](#overlays). |
| `setAwareness(channel, bytes \| null)`, `awareness(channel)`, `pauseAwareness()`, `resumeAwareness()` | Ephemeral presence. See [Presence](#presence). |
| `setSyncGroups(groups)`, `revokeSyncGroups(groups)` | Change subscriptions; revoked rows are purged locally. |
| `getDiagnostics()` | `{ connectionState, headSeq, pendingCount, hydratedModels, activeSubscriptions, … }`. |

### Reactive properties

`connectionState` (`"disconnected" | "connecting" | "connected"`), `pendingCount`, `headSeq`, `syncGroups`, `upgradeRequired`, `hostSyncStatus` (the host's cursors and error, `storageError`, `clearId` (names the last wipe of the local data), plus up to 100 each of `idClashes` and `droppedWrites`). Reading them inside `useQuery` or `useReactive` re-renders on change.

`hostSyncStatus.storageError` is set while the browser does not save, for example because its storage is full. Edits still apply and still reach the server, but an edit the server has not confirmed is lost if the app closes. The next save that succeeds writes everything and clears the field.

### Sign out and switch users

The local copy belongs to the user whose store opened it first. A store with another `userId` gets nothing of it, online or offline: `connect()` and `restoreLocal()` reject with a `SavedDataError` whose `code` is `"other-user"`, its queries stay pending, and its writes are refused. This holds for a second tab, and for the next start of the app. The default `dbName` contains the `userId`, so each user of a browser has a copy; with one `dbName` for all users, the next one is refused until the copy is wiped. Wipe it when a user signs out:

```ts
await store.clearPersistence();
store.dispose();
// Next user: a new store with their userId.
```

A refused store may call it too, for example after the app asked whether to delete the last user's unsent edits. Await it before you make the store of the next user.

A wipe takes every tab offline and empties it, and deletes edits that were not sent. Nothing loads until a tab calls `connect()`, and the user of that tab then owns the new copy. Every other tab stays out until the app calls its `connect()` too. Until then its queries and loads by id wait, its writes are refused (`onReject`), and whatever else it asks rejects with the code `"cleared"`, also a `connect()`, a load or a `remoteQuery` it started before the wipe. Once another user owns the copy, the code is `"other-user"`.

`clearPersistence()` rejects when the browser does not delete a file or save that the data was wiped. Call it again. It also rejects when an open tab with another version of the app keeps the copy (`hostSyncStatus.localDatabaseUnavailable`), because the copy is still there: ask the user to close that tab and reload.

### When the browser cannot read the copy

The browser can fail to read whose copy it is, or the unsent edits in it, for example because a worker of a closed tab still has a file open. The app waits a second for such a file. After that nothing opens: `connect()` and `restoreLocal()` reject with a `SavedDataError` whose `code` is `"unreadable"`, and `hostSyncStatus.error` says so. The copy stays as it is, and queries and edits of the open tab wait. Call `connect()` again to try again, for example from a button. If it keeps failing, `clearPersistence()` deletes the copy with the unsent edits in it, so ask the user first.

```ts
try {
  await store.connect();
} catch (err) {
  if (err instanceof SavedDataError && err.code === "unreadable") showRetry();
  else throw err;
}
```

The app does not go on without the copy, because edits made then would reach the server first, and the older ones in the copy would overwrite them later. A private window of Firefox or Safari has no storage at all. There the app works without a copy and saves nothing.

## Files

Upload the bytes once and save the returned `id` in a string field on a model. Other clients sync the id and fetch the file only when they need it. `store.files` uses the same server and credentials as the browser store or `WebSocketSyncTransport`. File transfers require a network connection and never enter the offline mutation queue.

```ts
// selectedFile is a File from a file input. Add @field() accessor attachmentId = "" to Issue.
const file = await store.files.upload(selectedFile, { syncGroups: [`team:${issue.teamId}`] });
issue.attachmentId = file.id;
await issue.save();

// On another client in the same group:
const blob = await store.files.download(issue.attachmentId);
```

`upload(body, { name?, contentType?, syncGroups?, signal?, size? })` accepts a `File`, `Blob`, `ArrayBuffer`, `Uint8Array`, or a `ReadableStream`. A file over 16 MiB goes in parts, so a proxy's limit on one request does not limit the file. Give a stream its `size` in bytes if you know it: without one it can have 4 GiB at most. It returns `{ id, name, contentType, size, syncGroups }`, with size in bytes. The name and MIME type default to those of the file, falling back to `file` and `application/octet-stream`. `download(id, signal?)` returns a `Blob`. `delete(id, signal?)` removes the file. Each signal is an `AbortSignal`.

When the server rejects a request, the promise rejects with a `FileTransferError`. Check `error.status` for the HTTP status, for example `413` for an oversized file.

**Files are private to the uploader by default.** To share a file, pass groups the uploader holds. Downloading or creating a link requires access to the same workspace and, for shared files, at least one of those groups. Only the uploader can delete a file they can still read. Changing a row's groups or deleting a row doesn't change or delete the file. Call `await store.files.delete(id)` when the last reference is gone.

**Signed links** let a browser fetch a file without sending a sync token. Any reader can create a link. Store the file id and request a fresh URL when needed:

```ts
const url = await store.files.signedUrl(issue.attachmentId, { expiresInSeconds: 300 });
```

`signedUrl(id, { expiresInSeconds?, signal? })` returns a URL served by Syncbase. It defaults to five minutes and accepts whole seconds from 1 to 3600. Use it in an `<img>` for PNG, JPEG, GIF, WebP or AVIF. Syncbase serves other types as downloads.

**Part of a file** is what a `GET` with a `Range` header answers, such as `Range: bytes=0-1023`, with a token or a signed link. A video player needs that to start before all of a video is there, and to jump in it. One range per request: a request for several gets the whole file. So does one for a file that was joined from parts before 0.0.13, which has no `Accept-Ranges` header.

Anyone with the URL can read that one file until the link expires or the file is deleted, even if the person who created the link loses group access. Use `download` instead when every request must check current permissions.

**Enable files on the server** by setting a positive per-upload byte limit. Zero or omitted disables all file routes. A file is streamed to and from the bucket and is never in memory whole. An upload without a `Content-Length`, such as `curl -T -`, is stored in pieces of 8 MiB, and one piece at a time is in memory. One that is cut off or goes over the limit leaves no file. Cloudflare refuses a request larger than your zone's plan allows, 100 MB on Free and Pro. To send a larger file over plain HTTP, upload its parts as files, then `POST /sync/files?name=…&part=<id>&part=<id>` with an empty body. An upload that is cut off can leave parts behind, as private files of the uploader. Keep the bucket private and give every replica the same configuration.

- Cloudflare: pass `maxFileBytes: 10 * 1024 * 1024` to `createSyncbaseWorker` for 10 MiB. It uses `getR2(env)`. In the Cloudflare template, set `SYNCBASE_MAX_FILE_BYTES = "10485760"` under `[vars]`.
- Self-hosted: pass `--max-file-bytes 10485760` to `syncbase serve`, or set `maxFileBytes` on `createClusterSyncbaseServer` or `createStandaloneSyncbaseServer`. Both use the existing S3-compatible object store, or the local directory without S3.

The Cloudflare template and `syncbase serve` use the configured JWT secret to sign file links. For custom servers, provide `getFileSigningSecret: (env) => env.FILE_SIGNING_SECRET` on the Worker or `fileSigningSecret` on the Bun server. Use the same secret on all replicas. Without a signing secret, authenticated transfers still work, but signed links are disabled.

## Queries

### One winner per group

`QuerySpec.distinctBy` and `.distinctBy("sessionId")` return the first row per group in query order, with row ID as the final tie-breaker. The engine resolves newer versions across partitions before picking winners and applies the cursor, offset and limit afterwards. `.count()` and `includeTotal` count groups before paging. Changing `distinctBy` invalidates the cursor. Missing values and null form one group. Integer and float keys have separate tags in the engine.

Use a non-CRDT field or `_id`. `_score`, aggregates and JavaScript `.filter(fn)` predicates cannot be combined with `distinctBy`. Exact grouping reads all candidates and allows up to 100,000 groups by default. Use reactive grouped queries on complete local sources (instant models or live scopes). For example, to search all sessions remotely, declare a `SessionSearchEntry` model with `syncMode: "query-only"`, a `sessionId` field and a full-text field:

```ts
const results = await store.query(SessionSearchEntry).search("checkout")
  .orderBy("_score", "desc").distinctBy("sessionId").limit(20).remotePage();
```

### Filtering, sorting and paging

```ts
const urgent = store
  .query(Issue)
  .where("teamId", team.id)          // first string equality on an indexed field: the slice whose changes the client follows
  .whereIn("status", ["todo", "doing"])
  .whereRange("priority", { gte: 2 })
  .search("checkout crash")          // every token must match (fullText fields)
  .orderBy("priority", "desc")
  .orderBy("createdAt")              // tie-breaker
  .limit(20)
  .all({ suspend: true });
```

| Method | Description |
| --- | --- |
| `where(field, value)`, `whereNe(field, value)` | Equality / inequality. On a `partial` model the first string equality on an indexed field names the slice whose changes the client follows, without downloading the slice. Without one it follows the model's changes in the client's sync groups. |
| `whereIn(field, values)`, `whereNotIn(field, values)` | Membership / exclusion. |
| `whereRange(field, { gt?, gte?, lt?, lte? })` | Numeric or lexicographic range. |
| `whereExists(field)`, `wherePrefix(field, prefix)` | Present and non-null / case-sensitive string prefix. |
| `whereExpr(expr)`, `whereNot(expr)` | Add a `FilterExpr` / its negation. Repeated filter methods combine with AND. |
| `filter(fn)` | Client-only predicate over live models, after the declarative query. On a `partial` model it sees one page of the other clauses' matches (100 rows, or `offset + limit` if more), so prefer `where*`. Cannot combine with `after`, aggregates or remote reads. |
| `search(text, fields?)` | Case-insensitive token matching on `fullText` fields, substring matching elsewhere. Without `fields`, searches string / JSON fields. With several fields, each term must occur in at least one. |
| `orderBy(field, direction?, nulls?)` | Sort; defaults to `"asc"`, `"last"`. Repeat for tie-breakers; `_id` ascending breaks remaining ties. `_score` is BM25 relevance. |
| `offset(n)`, `limit(n)` | Paging. A query of a `partial` model without `limit` reads the first 100 rows (`DEFAULT_PAGE_SIZE`). |
| `after(cursor)`, `withTotal(include = true)` | Keyset paging / request a pre-pagination match count. Pass `page().nextCursor` to a new query with the same model, filter and sort. |
| `page({ suspend? })` | `{ items, total?, hasNext, nextCursor?, scores? }`; `items` are live models, `scores` maps ids to BM25 scores. |
| `all({ suspend? })`, `first({ suspend? })`, `count({ suspend? })` | Execute. With `suspend: true` a query the host has not answered yet throws its promise. On a `partial` model `all()` is one page: use `page()` for `hasNext` and the cursor. |
| `aggregate(spec, { suspend? }?)` | Reactive grouped aggregate over matching rows, ignoring row sort, offset and limit. Rejects `after(cursor)`. |
| `inOverlay(name)` | Read a named local draft; `null` restores the optimistic view. |
| `toSpec()` | Return the declarative `QuerySpec` used by the builder. JS predicates are not part of it. |
| `explain({ analyze? }?)` | Asynchronous local plan for `toSpec()`; optionally execute it too. |
| `remotePage()`, `remoteAggregate(spec)`, `remoteExplain({ analyze? }?)` | One-shot server reads. Return raw results rather than live models; reject JS predicates and local overlays. `remoteAggregate` also rejects `after`. |

Queries are reactive: read them inside `useQuery` or `useReactive` to re-render when their results change. The same query engine runs locally and at the edge over indexed segments and unflushed rows. A `QuerySpec` reads one model; there are no joins or SQL interface.

`count()` ignores row offset, limit and cursor when the query is declarative. With `filter(fn)`, both `count()` and `page().total` count only the matches the predicate saw, which is one page on a partial model.

### Declarative QuerySpec

`QuerySpec` is the serializable contract behind the builder and server APIs. Import it and `FilterExpr` from `@syncbase/client`; values use ordinary JavaScript strings, numbers, booleans, null, bytes and JSON objects.

```ts
import type { QuerySpec } from "@syncbase/client";

const spec: QuerySpec = {
  model: "Issue",
  filter: {
    type: "and",
    clauses: [
      { type: "eq", field: "teamId", value: team.id },
      { type: "or", clauses: [
        { type: "range", field: "priority", gte: 2 },
        { type: "eq", field: "status", value: "doing" },
      ] },
      { type: "not", clause: { type: "eq", field: "status", value: "done" } },
    ],
  },
  sort: [{ field: "priority", direction: "desc" }, { field: "_id" }],
  select: ["_id", "title", "priority"],
  limit: 20,
  includeTotal: true,
};
const page = await store.remoteQuery(spec);
const next = page.nextCursor
  ? await store.remoteQuery({ ...spec, after: page.nextCursor })
  : undefined;
```

| Field | Meaning |
| --- | --- |
| `model` | Model name, required. |
| `filter` | `FilterExpr`: `all`; `eq` / `ne` with `field, value`; `in` / `notIn` with `field, values`; `range` with `field, gt?, gte?, lt?, lte?`; `exists` with `field`; `prefix` with `field, prefix`; `text` with `field?, query, prefix?`; `and` / `or` with `clauses`; `not` with `clause`. Each expression has a `type` tag. Omit for all rows. |
| `sort` | Array of `{ field, direction?, nulls? }`, including virtual `_id` and `_score`. Defaults are ascending and nulls last. |
| `limit`, `offset`, `after` | Page size, skipped rows, or a `QueryCursor` returned by the previous page. Cursors bind to the model, filter and sort; keep them unchanged when continuing. |
| `includeTotal` | Include the match count before pagination. Defaults to `false`. |
| `select` | Project scalar fields into each hit's `fields` (`_id` allowed). Omit to also receive the full `RowState` in `hit.row`. |
| `aggregate` | An `AggregateSpec` for an aggregate request. |

For search-as-you-type, use `{ type: "text", field: "title", query: "checkout cr", prefix: true }` in `filter` or `whereExpr(...)`. On a `fullText` field the trailing word matches token prefixes; earlier words match whole tokens. Sort by `{ field: "_score", direction: "desc" }` for BM25 relevance. The trailing prefix term contributes no BM25 score. A `prefix` filter instead matches the start of the entire string and is case-sensitive.

### Grouped aggregates

Use `store.query(Model).aggregate(aggregateSpec)` for reactive grouped results. On a partial model, the builder can request a server aggregate over unloaded rows; see [How partial queries run](#how-partial-queries-run) for local-only cases. `store.aggregate(Model, aggregateSpec, { filter?, overlay? })` is also reactive, but does not request missing rows itself; use it when local rows are the intended scope, such as a fully loaded model or a named draft. Use `remoteAggregate` for an explicit one-shot server aggregate.

```ts
import type { AggregateSpec } from "@syncbase/client";

const byStatus: AggregateSpec = {
  groups: [{ name: "status", field: "status", form: "value" }],
  measures: [
    { name: "issues", kind: "countAll" },
    { name: "prioritySum", kind: "sum", field: "priority" },
  ],
  having: { type: "range", field: "issues", gte: 2 },
  orderBy: [{ field: "issues", direction: "desc" }],
  limit: 10,
};
const result = store
  .query(Issue)
  .where("teamId", team.id)
  .aggregate(byStatus);
// Read named values from each group's `columns` object.
```

`groups` is optional: omit it for one aggregate across all matching rows. Each group key names an output column and a source field. `form: "value"` groups by its value; `"expand"` groups by JSON array elements; `"bucket"` adds `bucket: "hour" | "day" | "week" | "month"` to group timestamps into UTC time buckets.

`measures` is required. Each measure has `name`, `kind` (`countAll`, `count`, `sum`, `avg`, `min` or `max`) and a source `field` except for `countAll`. `elements: true` expands JSON arrays for `count`, `sum` and `avg`. `having` filters output column names with a `FilterExpr`; `orderBy` sorts those columns; `limit` caps returned groups. The result is `{ groups: [{ columns }], totalGroups, hasNext }`.

### Server queries and explain

`store.remoteQuery(spec)` and `.remoteAggregate({ ...spec, aggregate })` run once over all authorized rows of the model, including rows the client has never loaded. The edge executes the query over object-store segments and hot rows, using indexes and cached range reads. These calls require an upstream transport; they do not create reactive subscriptions or include unsent local writes and drafts.

`remoteQuery` returns `{ hits, total?, hasNext, nextCursor?, headSeq }`. Each hit has `id`, `fields`, an optional text `score`, and a full `row` when `select` is omitted. `remoteAggregate` returns the aggregate result plus `headSeq`. The builder's `.remotePage()` calls `store.remoteQuery(query.toSpec())`; `.remoteAggregate(aggregateSpec)` sends its filter and aggregate without row paging.

`await store.explain(Issue, specWithoutModel, { analyze: true })` reports the local engine's plan and execution. `await store.remoteExplain(spec, { analyze: true })` runs it on the server and adds `headSeq`. Omit `analyze` for a dry plan. Reports include the lowered filter, residual predicates, selection strategy, score terms, I/O statistics and execution counts. The builder also has `.explain()` and `.remoteExplain()`.

### How partial queries run

With the built-in transport, a live query of an incompletely loaded `partial` model sends its declarative `QuerySpec` to `POST /sync/query` (or `/sync/aggregate` for groups). The server evaluates it across the model's rows in the caller's sync groups, narrowed to the replica's subscribed groups. This scope includes rows the client has not loaded; indexes avoid reading every row when possible.

For ordinary row queries, the host merges the answer's full rows into the local replica, then runs the query locally with optimistic writes. Your edits can move rows into or out of the page immediately, also offline. Counts and totals combine the server's answer with match-count changes the engine sees. Grouped aggregates keep the server's groups; pages sorted by `_score` keep the server's ranking because local BM25 statistics cover only part of the data. Those two results wait for another server answer rather than recomputing optimistically.

The host follows the first indexed string-equality slice, or the model if the query names no slice. When it receives a server batch, it asks again if rows were added, deleted or evicted, or a patch touches a filter or sort field. An aggregate refreshes for any change to its model; text search without a field can also refresh for any field change. Other patches update local row values without re-fetching the answer. Server answers are re-fetched, not incrementally maintained views.

A list never gets shorter or empty while an answer is on its way. The client asks for five rows more than the page shows, so when a row leaves, the next one usually moves up at once. When more rows leave, the page keeps its rows until the server sent the ones that follow, for at most two seconds. After that, or offline, the page is short or empty. Your own edits and deletes always show at once, and rows you lost access to leave at once.

Until the first answer, a query stays pending unless it can show saved rows. Model-wide row queries and text searches may show local matches first, except when requesting a total or sorting by `_score`. A named-overlay query or a query with its own sync filter runs only on local rows. `store.aggregate(...)` does not attach the builder's partial-model subscription, so it does not request missing rows itself. A fully loaded slice also runs locally. Custom transports without server-query support fall back to loading named slices; they do not load an entire model for a model-wide query.

### Ordering lists

Give a user-ordered list (tasks, cards, pages, rows) a fractional index: an indexed string field holding a key from `fractionalKeyBetween(prevKey, nextKey)`. Never store an integer position. Inserting or moving one item then writes one field on that item, while an integer position renumbers its neighbours, and two clients renumbering at once leave duplicates and gaps.

```ts
import { fractionalKeyBetween } from "@syncbase/client";

@model({ name: "Task", loadStrategy: "partial", indexes: [{ name: "list_order", fields: ["listId", "sortKey"] }] })
export class Task extends Model {
  @field({ indexed: true }) accessor listId = "";
  @field({ indexed: true }) accessor sortKey = "";
  @field() accessor title = "";
}

const tasks = store.query(Task).where("listId", list.id).orderBy("sortKey").all({ suspend: true });

// Append: after the last key. Prepend: fractionalKeyBetween(null, tasks[0]?.sortKey ?? null).
await store.create(Task, { listId: list.id, title, sortKey: fractionalKeyBetween(tasks.at(-1)?.sortKey ?? null, null) }).save();

// Move `task` between tasks[i - 1] and tasks[i] (both may be missing at the ends).
task.sortKey = fractionalKeyBetween(tasks[i - 1]?.sortKey ?? null, tasks[i]?.sortKey ?? null);
await task.save();
```

Keys compare as plain strings, so `orderBy`, `whereRange` and compound indexes ending in the key page through the list in order. They follow David Greenspan's fractional indexing: `a0`, `a1`, … with `Zz` before `a0`, so appending or prepending keeps keys a few characters long. Each key also takes a random place in its gap, so two clients inserting into the same gap at once get different keys (1 in 65,536 still collide); add a second `orderBy`, such as `createdAt`, as a tie-breaker.

`fractionalKeysBetween(prev, next, n)` returns `n` evenly spaced keys, to insert several items at once or seed a list. Pass `{ jitter: false }` to either function for repeatable keys, such as a seed that must be the same on every server. Swift has the same functions as `FractionalOrder.keyBetween` and `FractionalOrder.keysBetween`.

To order a small set held by one parent, such as the stacking order of shapes on a board, use a `FractionalOrderCrdtCodec` field on the parent instead (see [CRDT fields](#crdt-fields)): `doc.moveBetween(itemId, afterId, beforeId)` and `doc.orderedIds()`.

### `ReactiveCollection<T>`

A collection is paged: it holds the first `pageSize` rows of its list (default `DEFAULT_PAGE_SIZE`, 100) in its `orderBy` order, never the whole list, so a relation with a million rows costs one page. It is a `ReadonlyArray<T>` of the loaded rows: `length`, indexes, `map`, `filter`, iteration and the other array reads behave like `items`.

| Member | Description |
| --- | --- |
| `items` | The loaded rows; suspends if the first page is not loaded. |
| `current` | Rows loaded so far; never suspends. |
| `count` | Rows in the whole collection, also those not loaded (`length` counts the loaded ones). |
| `hasMore` | Whether rows follow the loaded ones. |
| `loadMore(rows?): Promise<void>` | Load the next page. The rows shown stay until the larger page is in. |
| `isHydrated` | Whether the first page is loaded. |
| `load(): Promise<T[]>` | Load the first page explicitly (outside React). |
| `sort(fn)` | A sorted copy of the loaded rows. |

```tsx
const issues = useCollection(team.issues);
// issues.map(...), then:
{issues.hasMore && <button onClick={() => issues.loadMore()}>Show more ({issues.length} of {issues.count})</button>}
```

A page is a query like any other: on a `partial` model the server answers it and the client keeps its rows; your own writes move rows in and out of the page at once. For a filtered, sorted or grouped list, use `store.query(...)` with a `limit`.

In a React render, a first page that is still loading suspends for up to `COLLECTION_SUSPEND_MS` (150 ms), then renders the rows in memory (`[]` on a first load) and renders again when the load ends: a fast load never paints an empty list, and a slow one never holds the screen.

A watched collection holds a server subscription (an FNV-1a hash of `(model, index, key)`). When nothing watches it for `dehydrateAfterMs`, the tab frees its result and may free its rows. The host keeps the rows on the device and keeps following them, so the list opens again without a fetch, also offline.

The host removes no row while the app runs, except when the server deletes it or takes away access, or when you call `store.evictRows`. The replica is trimmed once, when the app starts and no other tab is open: it keeps the 200 lists and the 1,000 followed rows used most recently. A row that a kept list holds, or that has an unsent write, always stays.

A client also follows each row of a `partial` model it writes, by ID, even when no loaded slice holds the row. This includes the rows a command changes when the client runs it. The server's confirmation and later changes by others then reach it. Rows you load by ID are followed too.

## Mutations

### Field edits

```ts
const issue = store.create(Issue, { teamId: team.id, title: "Checkout crashes on Safari" });
await issue.save();            // put

issue.status = "doing";
issue.priority = 3;
await issue.save();            // patch { status, priority }

await issue.delete();          // tombstone
```

`save()` resolves once the write is in the local overlay and queued — not when the server confirms. The UI never waits for the network. Server rejections (validation, authorization) remove the write on the next rebase and the view reverts.

### Commands

A command is a named, deterministic function that turns a payload plus the current row into primitive ops. It runs **optimistically on the client** and **authoritatively on the sequencer**, and is replayed — not its result — when the client rebases. Use commands whenever the new value depends on the old one.

```ts
import { defineCommand } from "@syncbase/client";

export const recordUsage = defineCommand<{ tokens: number }>({
  name: "recordUsage",
  model: "AgentRun",
  apply: ({ model, id, current, payload }) => {
    const prev = current?.fields.tokensUsed?.kind === "scalar"
      ? Number(current.fields.tokensUsed.value ?? 0) : 0;
    return [{ op: "patch", model, id, fields: { tokensUsed: prev + payload.tokens } }];
  },
});

serveSyncbaseHost({ models, commands: [recordUsage] });   // syncbase.worker.ts: commands run in the host

await store.runCommand(recordUsage, run, { tokens: 1840 });
```

Ten agents calling `recordUsage` concurrently produce the correct sum. Ten agents writing `run.tokensUsed = x` produce one winner.

`apply` must be pure and deterministic: no clocks, randomness or I/O. It returns any of these ops:

```ts
type MutationOp =
  | { op: "put";         model; id; fields; syncGroups }
  | { op: "patch";       model; id; fields; syncGroups? }
  | { op: "delete";      model; id; syncGroups? }
  | { op: "crdtUpdate";  model; id; field; update: Uint8Array }
  | { op: "command";     name; model; id; payload }
  | { op: "batch";       model; id; ops: MutationOp[] };   // atomic multi-row
```

The server must register the same command definitions (see [Server](#server-cloudflare)). For cross-platform apps, declare commands in `@syncbase/schema` instead (`cmd.increment`, `cmd.set`, `cmd.setAdd`, `cmd.setRemove`, `cmd.append`) and generate handlers for every language.

### Server commands

Use `serverOnly: true` when a decision needs a trusted identity or rows outside the client's copy. Register the declaration with the client host. It queues the command offline, optionally shows a pure `preview` and replaces it with the server result. Keep the implementation in a separate server module.

```ts
// commands.ts
import { defineCommand } from "@syncbase/client";
export const claim = defineCommand({ name: "claim", model: "Issue", serverOnly: true });
```

```ts
// server.ts
import { defineServerCommand, defineSyncbaseApp } from "@syncbase/runtime";
import { Issue } from "./models";

const claim = defineServerCommand({
  name: "claim", model: "Issue",
  execute({ current, model, id, userId, reject }) {
    if (!current) return reject("missing issue");
    if (current.fields.assignee?.value) return reject("already claimed");
    return { mutations: [{ op: "patch", model, id, fields: { assignee: userId } }] };
  },
});

export default defineSyncbaseApp({
  models: [Issue], serverCommands: [claim],
  policies: { Issue: { serverOnlyFields: ["assignee"] } },
  http: (_request, auth) => new Response(auth.userId),
});
```

Run `syncbase serve --server server.ts --jwt-secret "$SYNCBASE_JWT_SECRET"` on Bun. The default export supplies `models` or `schema`, shared `commands`, `serverCommands`, policies and optional authenticated HTTP routes outside `/sync/`. The same definition works with `createCloudflareSyncbase` below. A server definition takes precedence over a shared command of the same name.

`execute(ctx)` runs inside the source's transaction. It can read `current`, `payload`, `workspaceId`, `partitionId`, `scopeKey`, `scopeId`, `nowMs`, `userId`, `userSyncGroups` and `trusted`. **Do not perform external I/O.** `await ctx.getRow(model, id)` is a trusted read within this source, even outside the caller's groups. Authorize any data you derive from it. Return a primitive mutation array or `{ mutations, outbox?, abortLanes? }`, never nested batches or commands. Set related rows' groups explicitly. They may include groups the caller does not hold, so this is where to share a row with, say, an audit group. A scope stamps its own ACL on every operation. For sharded workspaces, give each sequencer the resolver as `partitions`.

`ModelWritePolicy` restricts direct writes with `serverOnly`, `serverOnlyFields`, `allowPut`, `allowPatch`, `allowDelete`, `allowCrdt`, `allowCommand` and `beforeWrite`. The sequencer validates primitives after migration and hook rewrites. Authorized server expansions and `commitTrusted` bypass client policies, but still respect tombstones and source boundaries. Only trusted server calls, including job-bound commands, can run an `internalOnly` command. A wire flag cannot grant trust.

### Durable receipts

Registering server commands or configuring `outbox` enables durable receipts. Set `durableReceipts: true` to opt shared commands in independently. For each source, the sequencer keys receipts by caller, trust namespace and `clientEventId`. Reuse that ID for the same logical request to recover an accepted outcome. Changing an accepted request yields `receipt_conflict`, unless the retry comes from another client schema version: a migration may have rewritten the saved command, so its ID alone confirms it. **A rejection leaves no receipt.** It changed nothing, so a retry with the same ID runs validation again and can succeed once the cause is gone. A caller that sees the command's event is confirmed by that event, so its preview gives way to the result in one step. Otherwise it receives an explicit acknowledgement. A receipt with `headSeq: 0` never moves the sync cursor.

The owner keeps receipts that belong to no outbox job for `receiptRetentionMs` (7 days), and at most the newest `maxRetainedReceipts` (10,000) per workspace, partition or scope. It drops older ones when a later command commits. **A retry that arrives after its receipt is gone runs as a new command.** Raise the limits if clients can stay offline longer with an unanswered command or if a source commits more than 10,000 commands in that time, or make the command safe to repeat, for example by checking `current` first. Each receipt takes about 200 bytes of memory and, on a cluster, of every snapshot.

Once a source keeps receipts it always does. Commands from before then have only the deduplication entry of their event. The owner acknowledges a retry of one by its ID, without comparing the request.

Each coalesced group commits once. Commands see earlier accepted changes; a rejected command rolls back only its own changes. Other readers see the previous state until storage succeeds. An ambiguous append or failed publication stops the owner so recovery can replay durable state. `speculativeRelay` is incompatible with server commands and durable receipts. Commits serialize through the durability round trip; fan-out groups concurrent submissions to amortize it.

**After a change to what a model indexes, its search index has to be built again,** and queries of that model fail with a 503, `index-building`, until it is. Those of other models keep answering, also from servers that still run the version before. A new model needs no build. A new `schemaVersion` changes every model. Set `autoCompaction: true` on the app or the standalone server to build it when a workspace or scope wakes, and to compact after flushes. A cluster does this by default. Without it, call `compactIndex()` yourself.

SQLite adapters must provide `transactionSync`. One transaction writes the domain log (`sb_wal`), receipts (`sb_receipts`), jobs (`sb_outbox`) and source identity and clock (`sb_meta`). Standalone Bun uses `synchronous = FULL` by default. `sqliteSynchronous: "NORMAL"` opts into weaker power-loss durability.

The first receipt or job moves a source from the v3 to the v4 WAL and manifest. On a cluster, the owner first consolidates the v3 history, then publishes a v4 manifest with `flushedCommitPosition` initialized to `flushedSeq`. `domainSeq` counts public events; `commitPosition` counts transactions, including commands with no row change and job transitions. Recovery stops on gaps or conflicts. The manifest publishes the domain cut and immutable `txstate` snapshot of receipts and jobs together. Only domain events reach replication clients.

### Transactional outbox

Use the outbox when a successful command must trigger an external action. The owner commits the job with the command, then runs its handler outside the transaction. An emit-only command can return `mutations: []` and still receives a durable acknowledgement. An internal command paired with `commitAndAck` can also return no changes.

```ts
import {
  defineOutboxHandler, defineServerCommand, defineSyncbaseApp,
} from "@syncbase/node";

const queueBuild = defineServerCommand({
  name: "queueBuild", model: "Build",
  execute({ model, id, current, reject }) {
    if (current?.fields.state?.value !== "approved") {
      reject("approval required");
    }
    return {
      mutations: [{ op: "patch", model, id, fields: { state: "queued" } }],
      outbox: [{ id, topic: "build", payload: { buildId: id } }],
    };
  },
});
const build = defineOutboxHandler<{ buildId: string }>({
  topic: "build",
  async run(job, ctx) {
    // The application supplies a provider that deduplicates this key.
    const key = JSON.stringify([ctx.workspaceId, ctx.scopeKey, job.id]);
    await provider.enqueue(job.payload.buildId, { key, signal: ctx.signal });
    return { kind: "ack" };
  },
});
export default defineSyncbaseApp({
  models: [Build], serverCommands: [queueBuild],
  outbox: { handlers: [build] },
});
```

Give each obligation an immutable ID unique within its workspace or scope. Repeating the same ID, topic, version (default 1) and JSON payload does nothing. Changing any content under that ID rejects the command with `outbox_id_conflict`. The owner checks `maxOutboxPayloadBytes` (64 KiB) and `maxOutboxSnapshotBytes` (4 MiB of active and dead jobs) before admitting new jobs. It truncates errors to `maxLastErrorBytes` (2 KiB). Completed jobs drop their payloads. The owner prunes completed IDs and their job receipts together on outbox writes, subject to `outboxDoneRetentionMs` (24 hours) and `maxRetainedDoneIds` (10,000). Never reuse an ID after that window.

The snapshot budget reserves space for future lease tokens, deadlines and the maximum width of `leaseEpoch`, `attempts` and `restarts`. If you lower the cap below the existing reservations, the owner lets those jobs drain without growing the backlog. New jobs must fit the new cap. Error text can be shorter than `maxLastErrorBytes` or absent if its JSON encoding would exceed the remaining budget. After a failed claim the runner waits at least one second before retrying.

Set `deliverAt` to an epoch time in milliseconds and `lane` to serialize related work. The runner orders ready jobs by deadline, transaction position and emission order. Delayed retries and missing handlers let other ready jobs proceed. Default concurrency is 4 per workspace and 16 per scope. `abortLanes` signals only attempts already running locally when the command commits. Check application generations before applying results, since cancellation is best effort.

### Handler leases and retries

The handler reads its source through `ctx.getRow` and `ctx.query`. Call `ctx.heartbeat()` before the lease expires (default `leaseMs: 60000`). Use `ctx.commit({ operationId, mutations })` for intermediate writes and `ctx.commitAndAck({ command: { name, id, payload } })` to write and settle atomically. Either method takes primitive mutations or a command.

In a scope, call `await ctx.stream("Message", id, "text", draft, expectedBaseSeq)` with the full draft string to preview an existing row. Save the row's original `updatedSeq` and pass it as `expectedBaseSeq` across retries. The owner checks it under the commit lock and rejects a mismatch with `stream_closed` before sending anything. If you omit this argument or reread the version on retry, a delayed job can preview on a row that another command already cancelled. Commit the final value or cancellation to that row. A private ack alone leaves the row unchanged.

Keep operation IDs stable across attempts. The terminal default is `terminal`. A matching receipt recovers the original result even after expiry. Changed input yields `receipt_conflict`; a stale attempt without a receipt gets `LeaseLostError`. Rejected writes throw. The first settlement wins. Call `ack`, `nack` or `deadLetter` on the context, or return an `ack`, `nack` or `dead` outcome. Returning nothing without settling retries as `outbox_unsettled`. The optional `onReport` hook receives misuse after settlement and every job that becomes a dead letter, as `outbox_dead: <topic>: <lastError>` with the thrown error as its `cause`.

Each job starts with three counters at zero:

- `leaseEpoch` increases on every claim, including reclaims. Stream previews use it to order drafts across handler invocations.
- `attempts` counts failures settled with a nack. The runner dead-letters the job at `maxAttempts` (default 5). Retry delays start at one second and double after each counted failure up to 60 seconds.
- `restarts` counts expired leases. The runner dead-letters the job at `restartLimit` (default 5). A graceful drain leaves all three counters unchanged until the next claim.

**Define `onDead` when a row waits for the job.** The runner calls it when it gives up on a job, for any reason: `maxAttempts`, `restartLimit`, a permanent error, a `dead` outcome or an interrupted job without `onInterrupted`. The write it returns commits in the same transaction that makes the job a dead letter, so the row cannot stay "running" after its job died.

```ts
defineOutboxHandler<{ turnId: string }>({
  topic: "turn",
  run: runTurn,
  onDead: job => ({
    command: { name: "failTurn", id: job.payload.turnId, payload: { error: job.lastError } },
  }),
});
```

`onDead(job, { workspaceId, scopeKey, scopeId })` is synchronous and returns a command, primitive mutations or nothing. It can run more than once for one death, so keep side effects out of it; the command can emit a new job for them. If it throws or its write is rejected, `onReport` receives the reason and the job still becomes a dead letter, without the write. A replayed dead letter that dies again calls it again.

Use `ctx.nack({ deliverAt, countAttempt: false })` to honor a provider's retry deadline. Neither this deferral nor an ambiguous handoff to `onInterrupted` uses a failure retry or increases backoff.

**A lease protects Syncbase writes only.** Default `replay: "safe"` can repeat external calls. Give the provider a stable correlation ID before dispatch. Saving a returned handle alone leaves a crash window. For nonrepeatable calls use `replay: "unsafe"` and reconcile in `onInterrupted`. Expiry, graceful drain or an ambiguous failure sends unsafe work there instead of rerunning it. Without that handler it becomes a dead letter. Deployments can tighten the stored policy but cannot weaken it. `classifyError` returns `retry`, `permanent` or `ambiguous`; unclassified throws default to retry for safe jobs and ambiguous for unsafe jobs.

**Pass `latest: true` when a scope keeps a summary of itself in the workspace**, such as the status a sidebar shows. A lane runs one job at a time, but a job that waits to be tried again lets the next one go first, so an old status can arrive after a new one:

```ts
defineOutboxHandler<{ status: string }>({
  topic: "status",
  async run(job, ctx) {
    await ctx.workspace!.commitCommand({
      idempotencyKey: job.id, name: "setStatus", id: ctx.scopeId!, payload: job.payload, latest: true,
    });
    return { kind: "ack" };
  },
});
```

The workspace then runs the command only if no later job of the same scope ran the same command on the same row. A late one succeeds and changes nothing, so its job is acknowledged. Because it is skipped whole, each payload must be a complete replacement: do not use `latest` for an increment, or for a value that only one of the jobs carries. The workspace knows the order from its [receipts](#durable-receipts), so a job that arrives after the receipt of the later one is gone runs again.

Without `latest`, `commitCommand` runs every job's command once, in the order they arrive. The idempotency key includes the workspace and scope. Have the parent ignore closed sessions by returning `[]`.

For detached work, persist the correlation ID before an early webhook can arrive. Model approvals as rows and resume with a command. Close the parent first and emit a parent-owned cleanup job carrying the external handle. `destroyScope()` stops local handlers and fences writes; remote cancellation and storage cleanup can finish later.

### Remote workers

Let a signed-in client run a scope's jobs when the work belongs on its machine, such as an agent on someone's own computer. Give the handler `remote` instead of `run`:

```ts
defineOutboxHandler<{ host: string }>({
  topic: "local-turn", leaseMs: 30_000,
  remote: {
    allow: (worker, job) => worker.userId === job.payload.host,
    commands: ["progress", "finishTurn"],
  },
  onDead: job => ({ command: { name: "finishTurn", id: job.id, payload: { error: job.lastError } } }),
});
```

The server stores and leases these jobs and never runs them. A job waits until a worker claims it, however long that takes. The worker does:

```ts
import { RemoteJobClient } from "@syncbase/client";

const jobs = new RemoteJobClient({ baseUrl, token, userId });
const job = await jobs.claim("session:<id>", "local-turn"); // null when none is ready
if (job) {
  await job.stream("Message", messageId, "text", draft, updatedSeq);
  await job.commit("step-1", { name: "progress", id, payload });
  await job.commitAndAck({ name: "finishTurn", id, payload });
}
```

`claim` returns the first ready job of the topic that `allow` accepts, one per lane. There is no push: claim when a synced row shows that work waits, and after a reconnect. Remote jobs do not count toward `concurrency`.

`RemoteJob` sends heartbeats by itself and retries a commit or settlement while the lease holds. Its `signal` aborts with the reason `"aborted"` when a command ends the lane through `abortLanes`, which the worker hears on its next call, or `"lost"` when the lease is gone. After `"aborted"` it still holds the lease, so it can save what it has. `close()` lets go without settling.

**`commands` is what a worker can do with the server's trust.** They run as trusted commands, `internalOnly` ones too, so check their payload as you would a client's. Primitive mutations are refused. `allow` is asked again on every call. Restarts, `maxAttempts`, `restartLimit`, receipts and `onDead` work as for any handler. `remote` works in scopes only.

### Outbox recovery and administration

Cloudflare shares one alarm per source across flushing, search, deletion and work. No fourth Durable Object is needed. [Your own object in a scope](#your-own-object-in-a-scope) uses the same alarm. If SQLite commits but the owner cannot apply the transaction in memory, Cloudflare keeps a fallback alarm and aborts the object. Standalone Bun closes the failed owner's sockets and replaces it. At startup it resumes the scopes with unfinished work. It reports a scope database it cannot open through `onReport` and retries it every 30 seconds, without holding back the others. In-flight maintenance cannot publish SQLite state for a failed or retired owner. SQLite head updates never move backward. On open, the owner raises a stale head to the highest surviving WAL sequence. Standalone startup discovers pending jobs, running leases and unfinished scope deletions from SQLite, even when a deleted scope has no jobs.

Bun clusters write conditional `_sb_work/` markers before the WAL and reconcile cold work at startup and every 30 seconds. If another owner flushes during takeover, recovery reloads both the domain rows and private transaction state from the new manifest. Configure `clusterSecret` for trusted cross-node projections. Missing topic versions stay pending and get another wake within five minutes. The Rust server does not run handlers.

Supply `outbox.authorizeAdmin(principal, { workspaceId, scopeKey })` to allow server-side operator calls. They default to denied and have no client sync route. Use the owning sequencer or scope's `outboxRunner` (or the source DO's RPC methods):

- `listOutbox({ status, topic, lane, limit, cursor }, principal)` returns `{ jobs, cursor }` including leases, errors, `leaseEpoch`, `attempts`, `restarts` and `missingHandler`. All filters are optional.
- `replayDeadLetter(id, { mode: "reconcile" }, principal)` keeps the ID and all three counters and routes unsafe work to reconciliation. `mode: "fresh"` creates a new ID and resets the counters. It can repeat external work.
- `purgeDeadLetter(id, principal)` drops the payload and retains the ID for the deduplication window.

## CRDT fields

LWW is right for most fields and wrong for text that several writers edit at once. A `@crdtField` stores an opaque CRDT document; updates are binary deltas that merge commutatively and are never overwritten. If a schema change turns a plain field into a `@crdtField`, the first CRDT write replaces the plain value, and updates older than that value stay replaced.

```ts
import * as Y from "yjs";
import { crdtField, createYjsCodec, type CrdtFieldController } from "@syncbase/client";

const yjs = createYjsCodec(Y);

@model({ name: "ChatMessage", loadStrategy: "partial" })
export class ChatMessage extends Model {
  @field({ indexed: true }) accessor runId = "";
  @crdtField(yjs) accessor body!: CrdtFieldController<Y.Doc>;
}

// An agent streams tokens while a human edits the same message.
const text = message.body.doc.getText("body");
for await (const token of llm.stream(prompt)) text.insert(text.length, token);
```

Local edits on `controller.doc` are captured automatically (via the codec's `onLocalUpdate`), sent as `crdtUpdate` ops, committed like any other write, and compacted into checkpoints. The server rejects a CRDT update or checkpoint for a field the schema does not declare with `@crdtField` (`invalid CRDT field`).

The codec's update is opaque bytes to the server. The native server and the engine in clients check them for the codecs they merge: they reject an update or checkpoint of a counter, a set, an order or a Yjs document that its codec cannot read (`invalid CRDT update`, `invalid CRDT checkpoint`), and the other writes of its request go in. The web client's engine leaves Yjs updates to Yjs. The TypeScript server accepts any bytes, and so does every server for your own codecs.

Bytes that cannot be merged never block a flush or a compaction, whatever server or version stored them. The field then keeps its checkpoint and all of its updates as they are, so nothing is lost, but it is no longer compacted. Readers get the damaged update too, and a codec that throws for it throws in the client's `controller`.

A plain write never replaces a document. The server rejects a `put` or `patch` that names a CRDT field, also with `null` (`invalid write`). A `put` that leaves the field out keeps the document. Both checks also cover what batches, commands, `beforeWrite` and trusted writes produce. The client throws before it shows such a write, so create the row first and then edit `controller.doc`.

**Built-in codecs** (also understood by the engine's compactor): `createYjsCodec(Y)` (rich text, Yjs-compatible), `FractionalOrderCrdtCodec` (ordering a small set, see [Ordering lists](#ordering-lists)), `PnCounterCrdtCodec` (counters), `LwwSetCrdtCodec` (sets), `SimpleTextCrdtCodec`.

**Custom codecs** implement:

```ts
interface CrdtCodec<TDoc> {
  readonly name: string;
  createDoc(): TDoc;
  applyUpdate(doc: TDoc, update: Uint8Array): void;
  encodeState(doc: TDoc): Uint8Array;
  mergeUpdates(updates: Uint8Array[]): Uint8Array;
  onLocalUpdate?(doc: TDoc, listener: (update: Uint8Array) => void): () => void;
}
```

`CrdtFieldController<TDoc>`: `doc`, `version` (reactive), `peekDoc()`, `commitUpdate(bytes)`, `encodeSnapshot()`.

## Overlays

An overlay is a named, private layer of pending writes on top of confirmed state — a draft, a sandbox, a branch. It shares the confirmed base without copying it, is invisible to the live view, and is promoted or discarded as a unit. This is the primitive for **agent proposals that a human approves**.

```ts
store.createOverlay("agent:triage");

for (const issue of untriaged) {
  await store.applyLocalToOverlay("agent:triage", {
    op: "patch", model: "Issue", id: issue.id,
    fields: { priority: score(issue), status: "todo" },
  });
}

// A person reviews the diff, then either ships it to the server…
await store.promoteOverlay("agent:triage");
// …or drops it in O(1), confirmed state untouched.
store.discardOverlay("agent:triage");
```

| Method | Description |
| --- | --- |
| `createOverlay(name, { fromOptimistic? })` | New overlay. `fromOptimistic: true` starts from the current optimistic view instead of confirmed state. |
| `applyLocalToOverlay(name, op)` | Apply any `MutationOp` (including commands) into the overlay only. |
| `promoteOverlay(name)` | Move its writes into the live overlay and send them to the server. |
| `discardOverlay(name): boolean` | Drop it. |
| `listOverlays(): string[]` | Active overlays. |

Overlays live in memory. `clearPersistence()` drops them without a report, because their writes were not to be sent yet.

## Presence

Awareness is ephemeral state on a channel — cursors, selections, "agent is reading file X". It travels through fan-out DOs only, is never persisted and never reaches the sequencer.

```ts
const enc = new TextEncoder();
store.setAwareness(`run:${run.id}`, enc.encode(JSON.stringify({ step: "running tests" })));

for (const peer of store.awareness(`run:${run.id}`).values()) {
  // { channel, clientId, userId, payload: Uint8Array, timestampMs }
}

store.setAwareness(`run:${run.id}`, null); // leave the channel
```

Each client has at most one state per channel; a new `setAwareness` replaces it. `awareness(channel)` is a reactive map of the clients that have state on the channel right now, this client included.

| Situation | What happens |
|---|---|
| A client starts reading a channel | It asks, and clients with state on the channel send it again. No state is kept on the server. |
| `setAwareness(channel, null)`, or the component that called `useAwareness().setAwareness` unmounts | The state is removed for everyone. |
| The page is closed or navigated away | The client leaves every channel (`pauseAwareness()` on `pagehide`, wired by `createBrowserSyncbase`). |
| The connection closes for any reason | The fan-out DO tells the other clients, which drop every state that came through that connection. |
| The client reconnects | It sends its states again and asks for the others'. |

`userId` on a frame is set by the server from the connection, so a client cannot publish presence under another user's name. `clientId` identifies the sending store; several tabs can share one connection. There are no heartbeats or timers, so an idle channel costs nothing. The one case that is not instant: a connection that dies without closing (a phone going into a tunnel) is only removed once the server sees the socket close.

Frames are relayed to every connection that shares a sync group with the sender, not per channel, so keep payloads small and throttle fast-changing state (the Yjs adapter below sends at most one update per 50 ms).

### Editor cursors (Yjs awareness)

`createYjsAwareness(store, channel, doc)` exposes a channel through the Yjs `Awareness` interface that editor bindings expect, for a `@crdtField(yjsCodec)` document. No Yjs provider or second connection is involved.

```tsx
import { useCrdt, useYjsAwareness } from "@syncbase/react";
import { Collaboration } from "@tiptap/extension-collaboration";
import { CollaborationCaret } from "@tiptap/extension-collaboration-caret";

const { doc } = useCrdt<Y.Doc>(issue, "description");
const awareness = useYjsAwareness(`doc:${issue.id}`, doc); // null on the first render

const editor = useEditor({
  extensions: [
    StarterKit.configure({ undoRedo: false, trailingNode: false }),
    Collaboration.configure({ document: doc, field: "body" }),
    CollaborationCaret.configure({ provider: { awareness }, user: { name, color } }),
  ],
}, [doc, awareness]);
```

States are keyed by Yjs client id. `awareness.userIdOf(clientID)` is the user the server saw the state come from; the `user` object inside a state is whatever the sender wrote. Outside React, call `awareness.destroy()` when the editor goes away. Turn off Tiptap's `trailingNode`: it appends a paragraph on load, which makes opening a document a write.

The macOS Docs example (`examples/docs/macos`) runs the same Tiptap body editor in a local `WKWebView`. Its Swift client carries both `DocPage.body` updates and `docs-page:<pageId>` awareness frames. The WebView needs no separate connection. Private Writing Assistant previews are read-only and do not broadcast selections.

## React

All bindings use React 19 concurrent hooks (`useState` + `startTransition` + `use(promise)`) and return tracking snapshot proxies with per-row `===` structural sharing — no `observer()` HOC required.

```tsx
import {
  SyncbaseProvider, useSyncbase,
  useModel, useCollection, useQuery, useReactive, useCrdt, useAwareness, useYjsAwareness, SyncbaseDevTools,
} from "@syncbase/react";
```

| API | Description |
| --- | --- |
| `<SyncbaseProvider store>` | Provides the store. |
| `useSyncbase()` | Returns the store. |
| `useModel(Model, id, { suspense = true })` | One row by id (or `useModel(instance)` to isolate a heavy child component's subscriptions). Returns a tracking snapshot proxy. |
| `useCollection(collection, { suspense = true })` | The loaded page of a `ReactiveCollection`, e.g. `team.issues` or `store.where(...)`, as tracking snapshot proxies with `React.memo` structural sharing; the array carries `count`, `hasMore` and `loadMore()`. A relation of a tracked model (`run.steps`) needs no hook. |
| `useQuery(store => expr)` | Any reactive expression, e.g. a `store.query(…).all()`, wrapping returned models in tracking proxies. |
| `useReactive(() => expr)` | Subscribe to standalone `@syncbase/reactive` signals/computeds without `<SyncbaseProvider>`. |
| `useCrdt(model, field)` | `{ doc, controller, version }`; re-renders on local and remote updates. |
| `useAwareness(channel)` | `{ peers, setAwareness }`. Leaves the channel on unmount. |
| `useYjsAwareness(channel, doc)` | A Yjs `Awareness` for editor cursors on a Yjs CRDT field. See [Editor cursors](#editor-cursors-yjs-awareness). |
| `<SyncbaseDevTools />` | Inspector for overlay, pending ops, subscriptions and connection. |

Read fields, `@belongsTo`, `@hasMany`, and `@crdtField` properties directly in JSX — dependencies are tracked automatically, and unchanged rows keep their `===` proxy identity so `React.memo` children skip re-rendering. Mutate directly (`issue.status = "done"; issue.save()`) inside event handlers or effects; mutating during render throws a `TypeError` to keep render pure. Remote sync updates and `runInTransition` invalidations schedule on React transitions so live deltas never flash `<Suspense>` fallbacks during navigation; concurrent unhydrated partial reads within the same microtask batch automatically into a single `POST /sync/partial-batch` request.

## Agents

An agent is a client like any other: it gets a token with the sync groups it may see, creates a `SyncedStore` with the same models, and writes through the same API. Outside a browser the engine runs in the agent's own process.

```ts
// agent.ts — runs in Bun as it is, and in Node once compiled (Node does not run decorators)
import { SyncedStore, WebSocketSyncTransport, createInProcessHost } from "@syncbase/client";
import { loadSyncbaseWasm } from "@syncbase/wasm";
import { MODELS, recordUsage, AgentRun, AgentStep } from "./models";

const host = createInProcessHost({
  models: MODELS,
  commands: [recordUsage],
  loadWasm: loadSyncbaseWasm,
  transport: new WebSocketSyncTransport({ baseUrl: SYNC_URL, token: AGENT_TOKEN }),
});
const store = new SyncedStore({ models: MODELS, userId: "agent:reviewer", syncGroups: [`proj:${projectId}`], host });
await store.connect();

const run = await store.query(AgentRun).where("projectId", projectId).first({ suspend: false });
run.status = "running";
await run.save();

await store.create(AgentStep, { runId: run.id, projectId, kind: "tool", summary: "bun test" }).save();
await store.runCommand(recordUsage, run, { tokens: 1840, costCents: 2.1 });
```

Guidelines for agents writing to syncbase:

- **Write fields, not rows.** Set only the fields you mean to change, then `save()`; other writers' fields survive.
- **Use commands for read-modify-write.** Counters and appends belong in a command.
- **Order lists with fractional keys.** A reorder writes one `fractionalKeyBetween` key on the moved row, never integer positions (see [Ordering lists](#ordering-lists)).
- **Stream text into CRDT fields.** Never rewrite a long string field token by token.
- **Propose in an overlay** when a human should approve; promote on approval.
- **Publish presence** on a channel so people can see what you are doing.
- **Scope the token.** Give each agent only the sync groups its task needs.

## Authorization

Authorization is routing. Every row carries `syncGroups` (for example `user:alice`, `team:eng`, `proj:42`). A client receives exactly the rows where its groups intersect the row's groups — in bootstrap, partial loads and live deltas.

### Tokens

Clients authenticate with an HS256 JWT:

```ts
interface SyncbaseJwtClaims {
  sub: string;          // user or agent id
  workspaceId: string;  // one sequencer per workspace
  syncGroups: string[]; // what this principal may read and write
  roles?: string[];
  iat?: number;
  exp?: number;
}
```

```ts
import { signSyncbaseToken } from "@syncbase/cf";
const token = await signSyncbaseToken(
  { sub: "agent:reviewer", workspaceId: "acme", syncGroups: ["proj:42"] },
  env.JWT_SECRET,
  { expiresInSeconds: 3600 },
);
```

Or from the CLI: `syncbase token --secret $JWT_SECRET --user alice --workspace acme --groups team:eng,user:alice --ttl 3600`.

The token is sent as `Authorization: Bearer <jwt>` or `?token=<jwt>` on the WebSocket URL.

**The token must be of the user the client names.** Clients send their `userId` with every request to `/sync/`: as `?user=<id>`, or else in the header `x-user`, where every UTF-8 byte outside `!` to `~`, and `%`, is written as `%XX`. All servers answer 401 when the token is of someone else, so a browser that kept the last user's session cannot fill this user's copy or send their edits. This also checks the user that your own `authenticate` returns: its `userId` must be the one your client passes. A request that names nobody is accepted. Tabs share one connection, so the server sees the token of the tab that gave it; the browser compares the `userId` of every other tab.

### Token renewal

A connection ends when its token's `exp` passes: the server closes the WebSocket with code 4401, and writes sent after that are not committed. Give the TypeScript client a function to go on with a new token:

```ts
token: async () => (await fetch("/api/sync-token")).text(),
```

The client calls it when a connection opens and when the server answers 401. An answer may take 10 seconds. With `createBrowserSyncbase` all tabs of a user share one connection, and the first tab that answers gives the token. After `clearPersistence()` only tabs that called `connect()` since are asked. Writes made in between wait and are sent on the new connection. With a fixed `token` string, the client keeps its rows and unsent writes but cannot connect again.

The Swift client takes the function as `tokenProvider`. The Kotlin client takes a fixed `token` only.

A custom `authenticate` sets the end of a connection with `expiresAt`, in milliseconds since 1970. `createJwtAuthenticator` does this for you. On Cloudflare the server checks the time before each message in or out, so an idle connection can stay open past it but carries nothing.

### Removing access

A token is valid until its `exp`, so keep tokens short. To end access sooner on Cloudflare, make `authenticate` refuse the user (or stop giving the groups), then end their open connections:

```ts
const syncbase = createCloudflareSyncbase(app, options);
await syncbase.revokeAccess(env, { workspaceId: "acme", userId: "alice" });
await syncbase.revokeAccess(env, { workspaceId: "acme", userId: "bob", syncGroups: ["team:eng"] });
```

The first call ends all of Alice's connections to the workspace and its scopes. The second takes one group from Bob's. The clients delete the rows they may no longer see. If `authenticate` still accepts the user, their client connects again.

### Syncbase Cloud project updates

When the dashboard says **Live**, each open tab follows project changes from other tabs, API clients and coding agents. Schema and policy editors keep unsaved drafts. Use **Reset** or **Discard changes** to return to the latest published version. While connecting or offline, **Refresh project** reads from the HTTP API.

Each project has a reserved, read-only `__control` workspace. It never appears in the workspace picker or application routes. `/api/projects/:projectId/control/sync/:action` accepts the owner's same-origin developer session, an owner PAT with `projects:read`, or a key for that project with `projects:read`. The supported actions are `bootstrap`, `delta`, `query`, `aggregate`, `explain`, `migration-status` and `ws`. HTTP mutations return 403 and a WebSocket mutation closes the connection with code 4403.

Grant `projects:read` only to trusted developers and services. The replica includes settings, workspaces, schemas and versions, partitions, policies, user emails and memberships, public auth settings, masked key metadata, bucket and snapshot metadata, webhooks, the latest 20 deliveries per webhook and 200 log entries. Credentials, webhook headers and payloads, file contents and snapshot data stay out of the replica. Sign-in and project changes still use the HTTP API. Each replica row holds the item's own ID or name, such as a workspace's `acme`, in its `key` field, and its row ID is `stableId(model, key)`.

### Syncbase Cloud hosting

A Syncbase Cloud project can host the app that uses its data: static files such as a landing page, server code, or both, at `<name>.<hosting domain>` or on your own domain. Server code is a Worker module and can have Durable Objects with SQLite storage, alarms and WebSockets. List them in `syncbase.json`:

```json
{
  "url": "https://your.syncbase.cloud",
  "name": "acme",
  "site": "site",
  "server": { "main": "src/server.ts", "objects": { "ROOM": "Room" }, "compatibilityDate": "2026-12-07" }
}
```

```sh
syncbase secrets import .env   # the server reads them from env
syncbase deploy                # needs SYNCBASE_SECRET_KEY
syncbase domains add www.example.com
```

A deployment goes live only after its code has started once, and the last 20 are kept to go back to. The guide at `/hosting.md` of a Syncbase Cloud has the rules for files, domains and limits, the API, and how it differs from a Worker of your own.

### Syncbase Cloud Data Explorer

The dashboard connects to `/api/projects/:projectId/workspaces/:workspaceId/sync/:action` with the project owner's same-origin developer session, a PAT or a scoped project key. `bootstrap`, `partial`, `partial-batch`, `delta`, `query`, `aggregate`, `explain` and `migration-status` require `data:read`. `ws` and `mutate` require both `data:read` and `data:write`. Admin mode sees all workspace groups and bypasses model write policies.

**Preview as user** inserts `/as/:userId` before `/sync`. The server uses that member's saved groups and roles for reads and writes. Disabled users and non-members see no rows, including public rows, and cannot write or open a socket. **Preview edits affect real data.** A rejected edit rolls back and shows the policy reason. CRDT controls apply immediately, independently of **Save changes**.

The Explorer keeps an in-memory replica for the current workspace, schema and identity. It queries the first page of instant models with up to 2,000 visible rows locally. Other models, larger sets and subsequent cursor pages use server queries and refresh on live changes. Switching identity discards the replica.

Importing a file and restoring a snapshot check every row ID first. One ID that is not a [UUID](#row-ids) fails the request with HTTP 400, before any row is written.

### Write policies

The sequencer rejects writes to rows outside the writer's groups and writes that assign groups the writer does not hold. **The same rule covers what `beforeWrite` returns**: a hook cannot add a group the caller lacks. It also covers the `syncGroups` of a `batch`. They go to the row the batch names or, when the batch does not write that row, to each row it writes without groups of its own. `beforeWrite` sees them on those writes. Such a write fails with `cannot assign sync group`. **Nor can a client clear the groups of a row that has some**: everyone could then read and change it. Such a write fails with `cannot clear the sync groups`. A put with `syncGroups: []` keeps the row's groups, and a new row may still be public. Use a [server command](#server-commands) or `commitTrusted` to assign other groups or to make a row public. The native server has neither, so there a private row stays private.

These policies limit writes only. To keep rows from being read, use a [server-only model](#server-only-models).

**A `beforeWrite` hook must have no side effects.** It runs before the commit is durable, and the commit can still fail or be retried after it. Send email, call another service or charge a card from an [outbox job](#transactional-outbox) instead.

Add per-model rules with `createPolicyBeforeWriteHook`:

```ts
import { createPolicyBeforeWriteHook, getScalarField } from "@syncbase/cf";

const beforeWrite = createPolicyBeforeWriteHook({
  Issue: {
    allowDelete: ({ userId, currentRow }) =>
      getScalarField(currentRow, "creatorId") === userId || "only the creator can delete",
  },
  ApprovalGate: {
    allowPatch: ({ userId }) => !userId.startsWith("agent:") || "agents cannot approve",
  },
});
```

Each rule receives `{ workspaceId, userId, userSyncGroups, op, currentRow, clientEventId }` and returns `true` to allow, or `false` / a string reason to reject. Rules: `allowPut`, `allowPatch`, `allowDelete`, `allowCrdt`, `allowCommand`.

### Serving scopes and search

`authorizeScope(auth, scopeKey, env)` must check that the parent still exists and the caller can open it. Return `{ allowed: true, acl: { aclSeq, syncGroups }, readOnly?, cold? }` or `{ allowed: false }`. Increment `aclSeq` for every access change and send `updateScopeAcl` to the owner. Empty groups **deny everyone** unless `public: true`. The owner checks the current ACL instead of the groups stored on historical rows. Set `cold: true` only when the hot log has flushed: bootstrap, partial and query reads then use object storage alone.

`createSyncbaseWorker` takes `getScope` and `upgradeToScope` for a `SyncScope` per workspace and key. Forward WebSocket events and alarms to the scope. The scoped route prefix is `/sync/scopes/${encodeURIComponent(scopeKey)}` with `/ws`, `/bootstrap`, `/delta`, `/mutate`, `/partial`, `/partial-batch`, `/query`, `/aggregate`, `/explain` and `/jobs` (see [Remote workers](#remote-workers)). `/bootstrap` is streamed: the Worker merges the segments block by block and never holds the whole scope. Segments that wait for a schema migration are migrated as they are read. It is still put together in memory first for a client from before 0.0.19 that asks for `SBW1`, and while segments wait for a hand-written migration that doesn't say [`keepsKeys`](#schema-codegen-and-migrations). `WebSocketSyncTransport` accepts it as `syncPathPrefix`. A limited delta with `hasMore` covers only the returned events. `scope_revoked` or close codes 4403 and 4410 stop retries. `deleteScope` fences the owner, records an external tombstone (HTTP 410), emits the terminal search delete, then sweeps after a 15-minute grace period by default.

Host protocol 3 keeps older tabs from rebinding to a SharedWorker that uses the new preview format. Reload those tabs. Scope, workspace and partition cursors remain separate. A host discards an OPFS replica saved in another layout, takes fresh snapshots and reapplies the pending local edits.

On Cloudflare, the scope uses the earliest pending deadline for the single Durable Object alarm. Call `scope.onAlarm()` to service both consolidation and projection. It consolidates only once the write-ahead log has reached its threshold. On a Node cluster, only a completed handoff allows cold reads. If a flush fails, the next owner recovers the write-ahead log.

Node clusters record unfinished deletions under `scope-deletions/` outside the scope prefix. Keep this prefix in the shared object store. Startup and non-dry-run manifest GC resume terminal search delivery and the remaining grace period, even without another client request. A late authorized request still returns 410 and can resume an interrupted deletion. The sink must tolerate repeat delivery.

Client patches use the ordinary FIFO commit path over HTTP and WebSockets. The owner checks retries before enforcing `maxMutationsPerBatch`, then applies authorization, field policies and `beforeWrite`. Client patches never generate previews.

Only a scoped outbox handler with a live lease can send `streamRelay` previews. Authorized scope subscribers opt in with `capabilities: ["stream_relay"]` in `hello`. A preview carries `{ scopeKey, model, id, field, value, baseSeq, attempt, streamSeq }`. The wire field `attempt` carries `job.leaseEpoch`. The TypeScript client requires `baseSeq` to match the confirmed row's scope sequence. For each field at that version it accepts only increasing `(attempt, streamSeq)` pairs. The first preview on lease 2 supersedes the seventh on lease 1 even if `job.attempts` is still zero. Use one job per field and row version because lease epochs are local to each job.

Any durable change to that row clears all its previews, including a delete or a change inside a multi-row command. Older previews cannot override the new row, even after restart. Previews and their ordering history live only in memory and disappear on detach. The Swift client shows them in a scope opened with `openScope` (see `packages/swift/README.md`). Clients without the capability, including Kotlin, receive durable changes only.

In Swift, give each workspace its own `storageDirectory` to persist scope rows, cursors and pending writes. `openScope` reads the saved scope before the network replies. `closeScope` releases memory after pending writes settle, leaving the scope on disk. The 500 scopes opened last stay there, and any with unsent writes; an older one loads from the server when it is opened. On macOS a second running copy of the app that opens the same `storageDirectory` gets `SyncbaseError.inUse`. On restart, `connect()` resumes unsent writes even for scopes the app hasn't reopened. `clear()` forgets all scopes. When a deletion or revocation reaches the workspace while a scope is closed, use `try client.forgetScope(key)` to discard that scope, including pending writes.

Call `client.reconnectNow()` in Swift when the device wakes or its network changes. It ends the backoff of a lost connection, also of the open scopes. One that seems open is asked for an answer: without one in 0.3 seconds a second connection is tried beside it, and the first that answers stays. Use `reconnectNow(lost: true)` when the old connections are likely gone, such as after a long suspension or on another network: they are made again without asking. A JWT from `tokenProvider` whose `exp` has passed is renewed before the next connection or request.

`try await client.syncScope(key)` brings a closed Swift scope up to date on disk with one HTTP catch-up and no socket. `keepsRowsInMemory: true` in `SyncbaseClientConfig` moves all engine work off the main thread: reads answer from memory, and writes show a moment after they return (see `packages/swift/README.md`).

For a Swift collection already held by ID, keep a `client.trackChanges()` tracker per reader. Call `take()` initially and on changes to `client.revision`, then apply it without suspending. `reset` calls for a local snapshot on first use, replica replacement or clear. Otherwise `rows[model]` maps each affected ID to `.refresh` (use `try client.readRow(model, id)` and remove it if absent) or `.preview(fields)` (replace the displayed strings directly). Repeated updates coalesce. This tracks the local replica, not membership in a filtered or limited query. See `packages/swift/README.md` for an example.

For search, supply `searchProjection.projector` to turn changed rows into `{ upserts, deletes }`, with stable unique document IDs (each a [UUID](#row-ids)), and `searchProjection.sink.emit` to durably enqueue events. The default debounce is 2 seconds. Route a scope consistently to one search partition and deliver events to `SearchProjectionIngestor.applyBatch`. Configure `projectionTargets` as a map from kind to `{ model, scopeIdField }[]` on Node. The cluster's `ingestSearchProjection(workspaceId, partition, events)` routes to the partition owner. Standalone servers take `(partition, events)`. Set `resolveQueryOnlyPartitions` to the authorized partition IDs, such as `["_search"]`, for workspace query, aggregate and explain requests. An empty array returns no results; omitting the resolver returns HTTP 400. Never include search partitions in ordinary workspace sync.

Use one `SearchProjectionIngestor` per partition owner. Node resumes unfinished work when it opens the partition. In a Durable Object, use `DoSqliteProjectionStateStore` with the sequencer's SQLite storage and await `ingestor.resume()` on wake and alarm before serving reads. Acknowledge queue deliveries only after `applyBatch` resolves.

Each `partitionSeqs` entry is the head the answer was read at in that partition, unflushed writes included. `headSeq` is the maximum of those heads.

**Search is eventually consistent**, including ACL changes and deletions. Check the current parent ACL again when opening a result. The projection consumer handles retries, out-of-order documents and interrupted ACL rewrites. Do not put content requiring immediate revocation into an asynchronous projection.

## Server (Cloudflare)

The server is a stateless Worker, an R2 bucket and three Durable Object classes. The `SCOPE` binding is optional for apps without scopes.

| Component | Role |
| --- | --- |
| Edge Worker | Authenticates, serves bootstrap, partial loads and declarative queries / aggregates / explain over R2 segments + hot rows through cached range reads, routes sockets. |
| `WorkspaceFanout` DO | Hibernated WebSockets, sync-group and subscription filtering, presence, cross-user write batching. |
| `WorkspaceSequencer` DO | One per workspace. Manifest + hot WAL in DO SQLite, validation, commands, `seq`, flushes L0 segments to R2. |
| `ScopeDO` | One `SyncScope` per scope with an independent owner, log and sockets. |
| Compactor | Cron. Merges segments, folds CRDT updates, prunes tombstones, atomically swaps the manifest. |

The template in `templates/cloudflare` is complete. Its shape:

```ts
import { DurableObject } from "cloudflare:workers";
import { createCloudflareSyncbase, createJwtAuthenticator, type CloudflareBindings } from "@syncbase/cf";
import { initSyncbaseWasmSync } from "@syncbase/wasm";
import wasmModule from "@syncbase/wasm/syncbase_wasm_bg.wasm";
import app from "./server";

interface Env extends CloudflareBindings { JWT_SECRET: string }
const host = createCloudflareSyncbase<Env>(app, {
  DurableObject, wasm: initSyncbaseWasmSync(wasmModule),
  authenticate: createJwtAuthenticator({ getSecret: env => env.JWT_SECRET }),
});
export const { SequencerDO, FanoutDO, ScopeDO } = host;
export default { fetch: host.fetch, scheduled: host.scheduled };
```

```toml
# wrangler.toml
name = "syncbase-edge"
main = "src/index.ts"
compatibility_date = "2026-01-01"
compatibility_flags = ["nodejs_compat"]

[[r2_buckets]]
binding = "SYNCBASE_R2"
bucket_name = "syncbase-segments"

[[durable_objects.bindings]]
name = "SEQUENCER"
class_name = "SequencerDO"

[[durable_objects.bindings]]
name = "FANOUT"
class_name = "FanoutDO"

[[durable_objects.bindings]]
name = "SCOPE"
class_name = "ScopeDO"

[[migrations]]
tag = "v1"
new_sqlite_classes = ["SequencerDO", "FanoutDO", "ScopeDO"]
```

```bash
wrangler r2 bucket create syncbase-segments
wrangler secret put JWT_SECRET
wrangler deploy
```

### Upgrade from `ScopedRoomDO`

Up to `0.0.16` the class of a scope was `ScopedRoomDO`, with the binding `SCOPED_ROOM`. An app that has it deployed exports `ScopeDO` instead, changes the binding, and renames the class in a new migration with its own next tag:

```toml
[[durable_objects.bindings]]
name = "SCOPE"
class_name = "ScopeDO"

[[migrations]]
tag = "v2"
renamed_classes = [{ from = "ScopedRoomDO", to = "ScopeDO" }]
```

**Use `renamed_classes`, not `new_sqlite_classes`:** Cloudflare then keeps the data of every scope, and a new class would start empty. Keep the earlier migrations as they are. Without the `SCOPE` binding the scope routes answer 404. Requests to scopes can fail for a few seconds during this deploy, and Cloudflare cannot roll back to a version from before it.

These names changed too:

| Before | Now |
| --- | --- |
| `ScopedSyncRoom`, `ScopedRoomClient` | `SyncScope`, `ScopeClient` |
| `getScopeRoom` of `createSyncbaseWorker` | `getScope` |
| `server.scopeRoom()` on Bun | `server.getScope()` |
| `deleteScope({ room })` | `deleteScope({ scope })` |
| The `room` option of `createCloudflareSyncbase`, `ctx.room` | `scopeObject`, `ctx.scopeObject` |
| `RoomHost`, `RoomObject`, `RoomStorage` | `ScopeHost`, `ScopeObject`, `ScopeStorage` |

### Your own object in a scope

A scope often has something beside its rows that must not sync: the sandbox its agent works in, a connection, a key. Give `createCloudflareSyncbase` a `scopeObject` option and every `ScopeDO` makes one object of yours, in the same Durable Object:

```ts
import { RpcTarget } from "cloudflare:workers";
import type { ScopeHost, ScopeObject } from "@syncbase/cf";

class Sandbox extends RpcTarget implements ScopeObject {
  #host: ScopeHost<Env>;
  constructor(host: ScopeHost<Env>) { super(); this.#host = host; }
  async run(command: string) {
    const id = await this.#host.storage.get<string>("sandbox") ?? await startSandbox();
    await this.#host.storage.put("sandbox", id);
    await this.#host.wakeAt(Date.now() + 5 * 60_000);
    return runIn(id, command);
  }
  async wake() { /* Nobody used it for five minutes: put it to sleep. */ }
  async destroy() { /* The scope is deleted: end the sandbox. */ }
}

const host = createCloudflareSyncbase<Env>(app, { DurableObject, wasm, authenticate, scopeObject: host => new Sandbox(host) });
```

- **Reach it** as `ctx.scopeObject` in the scope's [outbox handlers](#transactional-outbox), without a call to another object. It is `unknown` there, so cast it to your class. If the class extends `RpcTarget`, other Workers code calls it as `env.SCOPE.getByName(JSON.stringify([workspaceId, scopeKey])).scopeObject.run("ls")`. **RPC exposes every public method of the class**, so keep internal ones `#private`.
- **`host`** has `env`, `workspaceId`, `scopeKey`, `storage` and `wakeAt`. `storage` has `get`, `put`, `delete` and `list`, is private to the server and never syncs. Its writes are not part of a commit: use a command for what must change together with a row.
- **`wakeAt(time)`** calls `wake()` at that time, also if the object was evicted by then. There is one time per scope: a new one replaces it and `null` cancels it. It shares the Durable Object's only alarm with Syncbase, so never call `ctx.storage.setAlarm` yourself. If `wake()` throws, it is called again after a second, then after longer waits up to a minute.
- **`destroy()`** runs when the scope is deleted, after its jobs were told to stop. `destroyScope()` waits for it, fails if it throws, and tries again by itself. After it succeeds the storage is emptied, and a later `put` throws `scope_deleted`.
- **Make it cheap to construct** and do nothing in the constructor: it is made each time the Durable Object starts, also for a message on a socket. Its memory is gone after an eviction or hibernation.

### `createSyncbaseWorker(config)`

| Option | Description |
| --- | --- |
| `schema` | `SchemaDescriptor` from `buildSchemaDescriptor(models)`. |
| `authenticate(request, env)` | Returns `{ workspaceId, userId, syncGroups, expiresAt? }` or `null`. |
| `getR2(env)` | The segment bucket. |
| `maxFileBytes?` | Enable [Files](#files) on that bucket with a per-upload byte limit. |
| `getFileSigningSecret?(env)` | Return the server-side secret for signed file links. |
| `getSequencer(env, workspaceId)` | Client for the sequencer DO (`commitBatch`, `readDelta`, `readHotRows`). Give it `getHeadSeq` too: the bootstrap then says which data its rows are of (`dataIds`). Without it, a new client loads twice. |
| `getFanout?(env, workspaceId, shard)` | Enables write coalescing and hot-tail reads from fan-out. |
| `upgradeToFanout(request, env, auth, shard)` | Hands the WebSocket to a fan-out DO. |
| `hotReadSource?` | `"fanout-preferred"` (default with fan-out), `"sequencer"`, or `"r2-only"`. |
| `resolvePartitions?(auth)` | Partition ids for sharded workspaces (`PartitionedWorkspaceSequencer`). |
| `schemaVersion?`, `minClientSchemaVersion?`, `migrations?` | Version negotiation and on-read migrations. |

## Server (Multi-node & Self-hosted)

`@syncbase/node` runs the same sequencer, fan-out and storage format on Bun as a cluster of identical replicas over one shared object-store bucket. The bucket is the only shared state: there is no external database and no ZooKeeper or etcd. All coordination is conditional writes (`If-None-Match: *`, `If-Match`) on a handful of small objects. The design is RFC 0002 (`docs/rfcs/0002-stateless-workers-wal-cas.md`).

### Single-owner architecture

Each workspace has exactly one owner replica at a time. The owner runs the workspace's `WorkspaceSequencer`; every other replica forwards commits to it and can still terminate WebSockets and serve cold reads from segments.

| Object | Written | Contents |
| --- | --- | --- |
| `nodes/<nodeId>.json` | Renewed with `If-Match` every 5 s (`leaseRenewIntervalMs`), 15 s TTL (`leaseTtlMs`) | One lease per replica: `{ nodeId, ownerUrl, expiresAt }`. The cost is O(nodes), whether a replica owns 1 workspace or 10,000. |
| `own.json` (per workspace) | CAS only on activation or takeover, never renewed | `{ nodeId, ownerUrl, epoch }`. A takeover raises `epoch`, which fences the previous owner's WAL. |

- **Fail-stop.** A replica that cannot renew its node lease drops every workspace, answers `503` and calls `onLeaseLost`. Restart the process: every start gets a new node id, a sealed id is never reused.
- **Failover.** A workspace whose owner's lease expired is claimed by the next replica that needs it. `isNodeAlive` (default: a short probe of the node's health endpoint after a request to it failed) and `markNodeDead(nodeId)` take over without waiting for the TTL. The new owner seals the old owner's log, recovers every acknowledged batch and makes it durable under the new epoch before serving.
- **Idle workspaces cost nothing.** A workspace nobody used for `idleEvictMs` (default 60 s) is released by its owner.

**Routing reads no object in the steady state.** Any replica accepts any request, so a plain round-robin load balancer is enough:

1. A workspace the replica owns is served locally.
2. A workspace with a cached remote owner is forwarded there. The entry lives `remoteCacheTtlMs` (default 10 s) and every answer from the owner renews it.
3. Otherwise the request goes to the replica that rendezvous hashing picks from an in-memory snapshot of the live nodes (reloaded every `peerRefreshMs`, default 1 s). All replicas pick the same one without talking to each other.
4. A replica asked for a workspace another replica owns answers `409 { error: "not-owner", ownerUrl }`. The sender follows that hint once, and only after that reads `own.json`.

### WAL modes

A commit is acknowledged only once its batch is durable. `walMode` selects where:

| `walMode` | Durable when | Bucket writes | Use for |
| --- | --- | --- | --- |
| `"follower"` (default) | The batch is on the owner's disk and fsynced by `followerQuorum` (default 1) other replicas: ~15–25 ms across hosts | One bundle PUT per replica per flush window (`bundleFlushIntervalMs`, default 100 ms), packing the frames of all its workspaces into `nodes/<nodeId>/bundles/<seq>.sbwal` | Replicas with a local disk (VMs, Kubernetes, Fly). |
| `"epoch"` | One conditional PUT (`If-None-Match: *`) of `wal/e<epoch>/<batch>.sbwal` succeeded | One PUT per batch; concurrent commits share a batch | Diskless replicas (ephemeral containers). The commit pays an object-store write, 220–400 ms on a managed store. |

- **Follower mode on a single replica** has no peer to fsync on: on a `FileSystemObjectStore` it appends to a local WAL under `<root>/.sb-local-wal` (fsynced per group commit; `localWalFsync: false` disables `fdatasync`), and bundles follow on the bundler's timer; on a remote object store it falls back to waiting for the bundle upload (bucket durability).
- **Epoch mode** (`ObjectEpochWalStore`) keeps no state outside the bucket. A takeover writes a 0-byte seal into the old epoch's first free slot, so a paused owner's next write fails its `If-None-Match: *` and it stops.
- **`speculativeRelay: true`** fans a batch out to subscribers before its WAL append is durable. Each `ServerBatch` then carries `durableSeq`; clients treat events above it as provisional and roll them back if the owner fails before they become durable. The committing client is still acknowledged only after durability.

### `syncbase serve`

The CLI runs one replica without host code. Start the same command on every machine:

```bash
syncbase serve --schema src/models.ts --jwt-secret "$SYNCBASE_JWT_SECRET" \
  --s3-bucket my-bucket --s3-endpoint https://<account>.r2.cloudflarestorage.com \
  --advertise http://10.0.0.5:8080 --cluster-secret "$SYNCBASE_CLUSTER_SECRET"
```

| Flag | Environment | Meaning |
| --- | --- | --- |
| `--mode cluster\|standalone` | — | Cluster replica (default), or a single-workspace server (`--workspace <id>`, default `default`). |
| `--schema <path>` | — | Choose this or `--server`. A file of `@model` classes, a `defineSchema` module, or `syncbase.lock.json`. `defineCommand` handlers exported by a TypeScript module are registered; a lockfile serves no commands. |
| `--server <path>` | — | Module with a default `defineSyncbaseApp` export. See [Server commands](#server-commands). |
| `--port`, `--hostname` | `PORT`, `HOST` | Default `8080` on `0.0.0.0`. |
| `--advertise <url>` | `SYNCBASE_ADVERTISE_URL` | Address the other replicas reach this one at. Default `http://<hostname>:<port>`; required for a multi-host deployment (the CLI warns when it would advertise `0.0.0.0`). |
| `--data-dir <dir>` | `SYNCBASE_DATA_DIR` | Local scratch space: follower frames and the segment block cache. Default `.syncbase-data`. |
| `--wal-mode follower\|epoch` | `SYNCBASE_WAL_MODE` | Default `follower`. |
| `--s3-bucket`, `--s3-endpoint`, `--s3-region`, `--s3-access-key`, `--s3-secret-key`, `--s3-prefix` | `S3_BUCKET`, `S3_ENDPOINT`, `AWS_REGION`, `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY`, `S3_PREFIX` | The shared bucket. A bucket needs an endpoint and both keys; the region defaults to `auto`. |
| `--object-dir <dir>` | — | Without a bucket: objects in a directory (default `<data-dir>/objects`), shared by replicas on one machine. |
| `--max-file-bytes <n>` | `SYNCBASE_MAX_FILE_BYTES` | Enable [Files](#files) with a per-upload byte limit. Off by default. |
| `--skip-store-probe` | — | Start without the capability probe (see [Object stores](#object-stores)). |
| `--jwt-secret <secret>` | `SYNCBASE_JWT_SECRET` | HS256 tokens, as minted by `syncbase token`. |
| `--dev-auth` | — | Trust `x-user` / `x-workspace` / `x-groups` headers or `?user=&workspace=&groups=`. Local development only. |
| `--cluster-secret <secret>` | `SYNCBASE_CLUSTER_SECRET` | Sent on, and required for, every replica-to-replica request. |
| `--cluster-peers <urls>` | `SYNCBASE_CLUSTER_PEERS` | Comma-separated addresses of other replicas, when known up front. Replicas also find each other through the node leases. |
| `--node-name <name>` | `SYNCBASE_NODE_NAME` | Prefix of the node id. |
| `--idle-evict-ms`, `--gc-interval-ms` | — | `0` turns either off. |
| `--checkpoint-lifetime-ms <n>` | — | How long the objects a compaction replaced stay for running reads (default 15 minutes; `0`: deleted at once). See [Garbage collection](#garbage-collection-and-tombstones). |
| `--gc-wal-seals dry-run\|delete\|off`, `--gc-wal-seals-min-age-ms` | — | What garbage collection does with WAL seals older than the age (default 7 days): log how many there are (default), delete them, or not look. See [Garbage collection](#garbage-collection-and-tombstones). |
| `--key-prefix-mode plain\|hashed` | — | `hashed` spreads workspaces over hash-prefixed keys. |

Flags win over environment variables. One of `--jwt-secret` and `--dev-auth` is required, and they exclude each other. `syncbase serve --help` prints the full list.

| Exit code | When |
| --- | --- |
| `0` | `SIGTERM` or `SIGINT`: the replica drains (consolidates, hands every workspace back, seals its bundle log, deletes its node lease) and exits. |
| `1` | Bad flags, an unreadable schema, a failed capability probe, or a failed drain. |
| `3` | The node lease was lost. The replica has already stopped serving; let the supervisor (systemd, Docker, Kubernetes) restart it. |

### `createClusterSyncbaseServer(options)`

The same replica from code:

```ts
import { createClusterSyncbaseServer, S3ObjectStore } from "@syncbase/node";
import { createJwtAuthenticator, probeObjectStoreCapabilities } from "@syncbase/runtime";
import { MODELS, recordUsage } from "./models";

const objectStore = new S3ObjectStore({
  endpoint: process.env.S3_ENDPOINT!,
  bucket: process.env.S3_BUCKET!,
  region: "auto",
  accessKeyId: process.env.AWS_ACCESS_KEY_ID!,
  secretAccessKey: process.env.AWS_SECRET_ACCESS_KEY!,
});
await probeObjectStoreCapabilities(objectStore); // throws ObjectStoreCapabilityError

const jwt = createJwtAuthenticator<undefined>({ getSecret: () => process.env.SYNCBASE_JWT_SECRET! });

const server = await createClusterSyncbaseServer({
  models: MODELS,                       // or `schema`: a ready SchemaDescriptor
  commands: [recordUsage],
  objectStore,
  dataDir: "/var/lib/syncbase",
  authenticate: (req) => jwt(req, undefined),
  port: 8080,
  advertiseUrl: "http://10.0.0.5:8080",
  clusterSecret: process.env.SYNCBASE_CLUSTER_SECRET,
  walMode: "follower",
  onLeaseLost: () => process.exit(3),
});

process.once("SIGTERM", async () => {
  await server.stop({ release: true }); // drain and hand workspaces back
  process.exit(0);
});
```

| Option | Default | Description |
| --- | --- | --- |
| `models` / `schema`, `commands` | — | The app's `@model` classes or a schema descriptor, and its command definitions. |
| `objectStore` | — | Shared by every replica. Required. |
| `dataDir` | — | Local scratch space of this replica. Required. |
| `authenticate(req)` | — | Returns `{ workspaceId, userId, syncGroups, expiresAt? }` or `null`. Required. |
| `port`, `hostname`, `advertiseUrl`, `nodeName`, `clusterPeers`, `clusterSecret` | — | As the `syncbase serve` flags. |
| `walMode`, `followerQuorum`, `bundleFlushIntervalMs` | `"follower"`, `1`, `100` | See [WAL modes](#wal-modes). |
| `speculativeRelay` | `false` | Relay before durability, with `durableSeq`. |
| `autoCompaction` | `true` | Leveled compaction after flushes, in a background worker thread on `FileSystemObjectStore` (or in the owner's thread otherwise); pass `LeveledCompactionOptions` to tune it. `false`: [compact elsewhere](#compaction-outside-the-owner). |
| `tombstoneRetentionMs` | 30 days | How long delete markers stay in segments. `null`: forever. |
| `checkpointLifetimeMs` | 15 min | How long the objects a compaction replaced stay readable. `0`: deleted at once. |
| `blockCache` | `DiskSegmentBlockCache` in `<dataDir>/block-cache` | Cache of immutable segment blocks and footers for foreground reads; compaction and garbage collection add nothing to it. `null`: none. |
| `gcIntervalMs`, `gcGraceMs` | 60 s, 10 min | Background garbage collection: how often, and the minimum age of what it deletes. |
| `gc`, `onGc(result)` | — | Per-resource garbage collection policies, and a callback with the result of every background pass. See [Garbage collection](#garbage-collection-and-tombstones). |
| `leaseRenewIntervalMs`, `leaseTtlMs`, `idleEvictMs`, `remoteCacheTtlMs`, `peerRefreshMs` | 5 s, 15 s, 60 s, 10 s, 1 s | Ownership and routing timers. |
| `isNodeAlive(nodeId, ownerUrl)`, `onLeaseLost(reason)` | — | Health hook for fast failover; fail-stop callback. |
| `durableReceipts`, `receiptRetentionMs`, `maxRetainedReceipts` | `false`, 7 days, 10,000 | See [Durable receipts](#durable-receipts). |
| `beforeWrite`, `schemaVersion`, `minClientSchemaVersion`, `migrations`, `rateLimitPerSec`, `onMetric` | — | Same meaning as on Cloudflare. |

The returned server exposes `url`, `port`, `nodeId`, `walMode`, `ownedWorkspaceIds()`, `sequencer(workspaceId)`, `socketCount(workspaceId)`, `runGc()`, `gcPolicies`, `evictIdle()`, `markNodeDead(nodeId)`, `stop({ release })` and `close()` (a crash-like stop that releases nothing).

For one workspace on one machine, `createStandaloneSyncbaseServer({ workspaceId, models, dataDir, authenticate, objectStore? })` (or `syncbase serve --mode standalone`) keeps the WAL in disk SQLite and needs no lease.

### Object stores

The bucket must implement, and actually enforce:

- atomic create-if-absent: `PUT` with `If-None-Match: *`,
- atomic compare-and-swap: `PUT` with `If-Match: <etag>`,
- read-after-write consistency,
- `ListObjectsV2` with `start-after` and `LastModified` (garbage collection ages objects by it),
- HTTP `Range` reads.

Some S3-compatible stores accept the conditional headers and silently ignore them. On such a store two replicas both win an ownership claim and one manifest swap overwrites another, with no error anywhere, so acknowledged writes are lost.

`If-Match` on `DELETE` is optional. The cluster uses it to remove the `_sb_work/` markers of sources without outbox work. On a store that ignores it, the markers stay: one small object for each source that ever had a job.

| Use | Stores |
| --- | --- |
| Production | **AWS S3**, **Cloudflare R2**, **Tigris**: managed stores that document conditional writes. |
| Local development and CI | **RustFS** (`rustfs/rustfs`, one binary or one container). The live suite (capability probe, store conformance, 3-replica clusters in both WAL modes) runs against `rustfs/rustfs:1.0.7` in CI. |
| Anything else (Garage, Backblaze B2, DigitalOcean Spaces, …) | Not qualified. Run `syncbase diagnose` first; a store that ignores a condition is rejected. |

**Capability probe.** `probeObjectStoreCapabilities(store)` writes one small object under `probe/` and checks in order: a conditional create on the absent key succeeds, a second one is refused, an `If-Match` update with the current etag succeeds, one with a stale etag is refused, and a read of bytes 8–23 returns exactly those 16 bytes. The object is deleted afterwards. The first failed check throws `ObjectStoreCapabilityError` with `capability` set to `"conditional-create"`, `"conditional-update"` or `"range-read"`.

`syncbase serve` runs the probe whenever it is given an S3 bucket, before it binds a port or writes a node lease, and exits `1` if it fails. `--skip-store-probe` starts without it. `syncbase diagnose` runs the probe alone, with the same `--s3-*` flags and environment variables (or `--object-dir`), and exits `0` when the store passes:

```bash
# Local RustFS: one container, path-style addressing
docker run -p 9000:9000 -e RUSTFS_ACCESS_KEY=rustfsadmin -e RUSTFS_SECRET_KEY=rustfsadmin rustfs/rustfs:1.0.7

export S3_ENDPOINT=http://127.0.0.1:9000 S3_BUCKET=syncbase-dev AWS_REGION=us-east-1
export AWS_ACCESS_KEY_ID=rustfsadmin AWS_SECRET_ACCESS_KEY=rustfsadmin

syncbase diagnose        # after creating the bucket
# syncbase diagnose: ok: s3://syncbase-dev honors If-None-Match: *, If-Match and Range (… ms)

syncbase serve --schema src/models.ts --dev-auth --port 8080 --advertise http://127.0.0.1:8080
syncbase serve --schema src/models.ts --dev-auth --port 8081 --advertise http://127.0.0.1:8081 --data-dir .syncbase-data-2
```

The probe sends sequential requests. That concurrent conditional writes have exactly one winner is checked by the store conformance suite in CI.

### Garbage collection and tombstones

Every replica collects garbage in the background, one policy per resource:

| Resource | What goes |
| --- | --- |
| `segments` | Unreferenced `segments/` objects of the workspaces the replica owns. The outputs of a compactor running elsewhere are left to that compactor. |
| `manifests` | Unreferenced levels manifests (`manifests/<id>.json`), and expired compaction checkpoints with the segments, index files and levels objects they kept. Those go as soon as the checkpoint expired, whatever their age. |
| `index` | Unreferenced search index files (`index/`) and index levels objects (`manifests/idx-*.json`). |
| `wal` | `walMode: "epoch"`: WAL files of epochs below the manifest epoch, and files past a seal. |
| `deadNodeBundles` | `walMode: "follower"`: the bundle log and lease of a dead node, once its log is sealed and every workspace in it has consolidated past its frames. |
| `expiredLeases` | `walMode: "epoch"`: the lease records of crashed nodes. |
| `walSeals` | The 0-byte seals takeovers leave behind: of WAL epochs below the manifest epoch, and of bundle logs that were pruned. |

Each policy has four settings:

| Setting | Default | Meaning |
| --- | --- | --- |
| `enabled` | `true` | `false`: the resource is never swept. |
| `minAgeMs` | `gcGraceMs` (10 minutes); `walSeals`: 7 days | Only older objects are deleted. The default is longer than any flush, compaction or takeover may take between uploading an object and naming it in the manifest. |
| `intervalMs` | `gcIntervalMs` (60 s) | How often the replica sweeps the resource (`0`: only `server.runGc()` does). Resources with the same interval are swept in one pass. |
| `dryRun` | `false`; `walSeals`: `true` | Delete nothing and report the keys in `wouldDelete`. |

```ts
const server = await createClusterSyncbaseServer({
  // ...
  gcIntervalMs: 60_000, // every resource, unless it sets its own
  gc: {
    index: { minAgeMs: 60 * 60_000 }, // a reindex of a large workspace takes longer than 10 minutes
    wal: { intervalMs: 10 * 60_000 },
    expiredLeases: { enabled: false },
  },
  onGc: (result) => metrics.count("gc.deleted", result.segmentsDeleted.length),
});

// One pass now. Every result lists, per resource, what was deleted and what a dry run found.
const report = await server.runGc({ dryRun: true });
report.resources.segments.wouldDelete; // keys
```

A fenced replica deletes nothing, and a replica waits for its own flushes and compactions before it sweeps a workspace. `packs/` is never touched.

A dry run changes nothing in the store: it deletes no object and removes no checkpoint from a manifest. When a sweep of `manifests` removes an expired checkpoint while `segments` or `index` is off or a dry run, what the checkpoint kept of those stays, unreferenced, for a later sweep of that resource.

**WAL seals.** A seal is what stops a replica that was paused, not killed, from acknowledging a write after another replica took its workspaces over: it fails the conditional write into the sealed slot. Garbage collection therefore only reports the seals that are older than 7 days and no longer mark the end of a log anyone reads; `syncbase serve` logs how many it found. Deleting them is a decision about the deployment: if no replica process can come back after `minAgeMs` (a supervisor that kills what it stops, no VM snapshots restored into the cluster), turn it on with `gc: { walSeals: { dryRun: false } }` or `--gc-wal-seals delete`. `gcGraceMs` and `runGc({ graceMs })` never apply to seals.

**From outside a server.** `syncbase gc` sweeps a whole store once, including workspaces no replica has loaded, and prints the same per-resource report as JSON. It takes the `--s3-*` flags (or `--object-dir`) and `--wal-mode` of `syncbase serve`:

```bash
syncbase gc                                  # dry run: what is older than a day and unreferenced
syncbase gc --only segments,index --apply    # delete it
syncbase gc --apply --delete-wal-seals       # also the seals older than 7 days
```

Without `--apply` nothing is deleted and no manifest is written. It has no way to wait for a running server's consolidation, so its `--min-age-ms` defaults to one day. The outputs of the compactor a workspace names are never taken from outside, whatever their age. The same sweep is `runGc(store, { walMode, dryRun, minAgeMs, gc })` in `@syncbase/runtime`.

A compaction does not delete the objects it replaces. Its manifest swap adds a checkpoint that keeps them for `checkpointLifetimeMs` (default 15 minutes), so a query or bootstrap that loaded `manifest.json` before the compaction still finds every object it names. The next compaction or `runGc` removes an expired checkpoint and deletes what it kept. Set the lifetime above your longest read plus the clock skew between hosts; `0` deletes at once, and a read that misses an object starts over on the new manifest. Outside the cluster server (Durable Objects), a `WorkspaceSequencer` does the same at every compaction, and `sequencer.reclaimCheckpoints()` does it on demand. `createCheckpoint(store, prefix, { name })`, `readCheckpoint` and `releaseCheckpoint` (`@syncbase/runtime`) pin a whole manifest until you release it.

Deleted rows leave a tombstone in segments. Compaction drops a tombstone once it is older than `tombstoneRetentionMs` (default 30 days) and the merge writes into the bottom level for its key range, so a delete can never be undone by an older segment. Delta packs keep every delete event, so catch-up is unaffected.

### Compaction outside the owner

Compaction (rows and the search index) is fenced by its own `manifest.compactorEpoch`, not by the owner's `epoch`, so it does not have to run where commits run. Turn the embedded compactor off (`autoCompaction: false` on `createClusterSyncbaseServer`, or leave it unset on a `WorkspaceSequencer`) and run a `WorkspaceCompactor` per workspace in another process, worker or Durable Object:

```ts
import { WorkspaceCompactor, workspaceStoragePrefix } from "@syncbase/runtime";

const compactor = new WorkspaceCompactor({
  store,                                        // the same object store
  prefix: workspaceStoragePrefix(workspaceId),
  schema,                                       // and the schema, version and migrations the owners run
  compaction: { maxSegmentBytes: 8 * 1024 * 1024 },
  onFenced: () => stopThisWorker(),
});

await compactor.compact();        // every row and index step that is due; call it on a timer or an alarm
await compactor.sweepOrphans();   // unreferenced objects, including what its own crashed steps left
```

- The first call claims the workspace by raising `compactorEpoch`. A compactor that claimed earlier is fenced: its step in flight deletes its outputs, and every later call throws `CompactorFencedError`. Start a new `WorkspaceCompactor` to claim again.
- Owners are not involved. Consolidations and owner takeovers that land during a step are kept: the step's swap is rebased onto them.
- A compactor that crashes leaves objects no manifest names. The next one starts from the manifest; the sweep removes the rest.
- Run one compactor per workspace. If the embedded one is also on, whichever claimed last compacts and the other stops; a sequencer that was fenced compacts again once it is recreated, or when `sequencer.compactLeveled()` is called, which claims for the sequencer.
- A compactor whose `schemaVersion` is behind the workspace's refuses to run. Deploy compactors together with the owners.

## Wire protocol

| Endpoint | Method | Purpose |
| --- | --- | --- |
| `/sync/ws` | GET (upgrade) | Live socket: mutations up; batches, presence, revocations down. |
| `/sync/bootstrap` | GET | Initial load of `instant` models for the caller's groups, from R2 segments + hot rows. |
| `/sync/partial` | GET | Load one indexed slice `(model, index, key)`. |
| `/sync/partial-batch` | POST | Load multiple indexed slices coalesced within one microtask tick. |
| `/sync/query` | POST | Declarative `QuerySpec` over authorized model rows in segments + hot rows; returns hits, paging and `headSeq`. |
| `/sync/aggregate` | POST | `QuerySpec` with required `aggregate`; returns groups, `totalGroups`, `hasNext` and `headSeq`. |
| `/sync/explain` | POST | Query plan; `analyze: true` also executes it and reports I/O and row counts. |
| `/sync/delta` | GET, POST | Catch up from `lastSeq`. |
| `/sync/mutate` | POST | Submit mutations over HTTP (coalesced by fan-out). |
| `/sync/files` | POST | Raw body with `Content-Type`, with or without `Content-Length`, optional `name` and repeated `syncGroup` query parameters. Returns JSON (201), or 413 over the limit. |
| `/sync/files/:id` | GET, DELETE | Download the bytes as an attachment, or with `Range` a part of them (206, or 416 when it is outside the file), or delete the file (204). Missing and unreadable files both return 404. |
| `/sync/files/:id/sign` | POST | With optional `expiresInSeconds`, returns `{ link }` for a reader. |
| `/sync/files/:id?link=…` | GET | Read with a signed link instead of a sync token, also with `Range`. Invalid or expired links return 403. |

The declarative POST routes accept JSON `{ spec: QuerySpec, syncGroups?, analyze? }`, with ordinary JavaScript-valued filters. `syncGroups` can narrow the caller's authorized groups, never expand them. `analyze` applies to explain.

On the TypeScript Worker, Node and native servers, bootstrap, delta, partial reads and WebSocket routing use the intersection of authenticated and requested groups. Pass `syncGroups` as a comma-separated query parameter on GET requests and as an array in `hello` and each `partial-batch` request item. Omitting it keeps all memberships. An empty list requests only public rows, for every caller. **Every answer that carries rows names the groups it covers in `syncGroups`**: bootstrap, delta, each partial load, query and aggregate. For a scoped route those are the reader's narrowed groups, though the scope's ACL decides what it reads. A Syncbase Cloud secret key or developer session may read every group: it gets the groups it names, also those no row has yet, and all groups when it omits `syncGroups`. An answer to it then names the groups of the whole workspace, also when a query reads one partition.

**Sync group names must be non-empty and cannot contain commas.** `syncGroups=A,B` requests two groups. Use `[]` (`syncGroups=` in a URL) for public rows only. Both `[""]` and `["A,B"]` are invalid. Scoped reads check the current scope ACL against the narrowed groups, including each batch item and each query, aggregate or explain request. If any item lacks access, the server rejects the whole batch with HTTP 403.

Frames are binary `SBW1` by default (`binary: false` on the transport selects JSON). A server batch carries the committed events in `seq` order and the `clientEventId`s it confirmed or rejected. The server sends a commit group of more than 500 events as several batches, so that applying it does not hold up the client's queries. Clients detect gaps through `prevSeq` and catch up with `/sync/delta`. A list in `SBW1` starts with its length, or is open-ended so that a server can stream it: the tag `0x0a`, the values, then `0x0b`. A server sends open-ended lists only to a client that accepts `application/x-syncbase-bin;stream=1`. When a connection's subscriptions hide everything its own write changed, the server sends the write's ID in `ackedClientEventIds` instead of an event. To receive the row too, subscribe to `(model, "id", rowId)` before sending the write.

Apply each live `delta` or HTTP page as one change: apply its events, remove the rows of `evictedKeys` (each entry has the `seq` of the event that took the row away), and save its `headSeq` and any `partitionSeqs` together. A row that leaves and returns within that page stays present. A newly visible row arrives in full. While `hasMore` is true, request another page even if `events` is empty. Reject a page that claims more without advancing a cursor. A partition missing from an existing vector starts at zero, regardless of the scalar head. Drop its rows and cursor when access ends.

`GET /sync/delta` accepts `lastSeq`, `limit`, optional JSON `partitionSeqs`, and optional `subscriptions` (comma-separated numeric hashes). A set too large for a URL goes in the body of a `POST` instead, as `{ subscriptions: number[] }`; the other options stay in the URL. Hashes narrow delivery per row, including inside batches. They never grant access. Bootstrap each newly subscribed slice separately. An event carries the hashes of the indexes its server knew when it committed, so load a slice again after you add its index. If history lacks the old and new routing information, `rebootstrapRequired: true` means replace the replica from a fresh snapshot.

On reconnect, `hello_ack` supplies a durable target. Pass its `{ headSeq, partitionSeqs? }` as JSON in `through` to finish HTTP repair at that point even while writes continue. Drain buffered live frames before sending pending edits. The 10-second handshake deadline (`handshakeTimeoutMs`) starts when the socket is created and covers connecting, the acknowledgement, deltas and the buffer drain together. It pauses while a snapshot or slices load. Clients cancel the attempt and reconnect on timeout or if buffered frames exceed 1 MiB. A server that cannot read the current head, such as Syncbase Cloud, answers the `ackId: 0` probe with `subscribed` without the `hello_ack` capability, which selects ordinary HTTP catch-up. A cluster shard that cannot reach its owner closes with code `1012`.

**A client notices a server that lost its data.** Each server gives its data a random ID when it creates it, one per partition on a split workspace. `hello_ack` and the bootstrap response carry it in `dataIds`, by partition ID (`""` without partitions). The client saves the ID with its rows. Say Alice's laptop has five changes from a server whose disk is then wiped, and Bob writes five new ones. Both servers are at change 5, but the ID differs, so Alice's client loads everything again instead of keeping her old rows. Her unsent edits stay. A scope has an ID of its own. Syncbase Cloud sends no `hello_ack` and so no ID. A server restored from an old backup keeps its ID, so a client notices that only while the server has fewer changes than the client.

A failed gap repair during the drain restarts the handshake before the client reports a connection. Even a filtered first broadcast signals a missed prefix. Each delta and point read has a 10-second deadline. A snapshot or slice load has no total limit and fails when no data arrives for `handshakeTimeoutMs`. React Native's `fetch` cannot report partial data, so there a load gets six times that long in all. A custom `SyncTransport` must fail stalled `fetchBootstrap` and `fetchPartial` calls itself, and can implement `whileLoading` to pause its own connection deadline. Closing or replacing a socket cancels its requests. If repair fails after connection, the TypeScript host drops queued successors and reconnects with bounded backoff from the last applied cursor. It needs no further broadcast to retry.

**A request that fails for the moment is sent again.** The clients repeat a slice load, a query and the download, signing or deletion of a file for up to 10 seconds after a `429`, `502`, `503`, `504` or a lost connection, and wait at least as long as `Retry-After` asks. An upload is repeated only after a `429` or `503`, where the server did not take it: after another failure it may have arrived, and would be stored twice. A live query goes on asking for as long as it is open. Any other error, such as a `400`, is reported at once, and so is every failure while the device is offline. A custom `SyncTransport` takes part by throwing `SyncHttpError` with the `status` and `retryAfterMs`. On Cloudflare, a request whose Durable Object restarts gets such a `503`.

**A connection that keeps ending is retried less and less often.** A write the server cannot commit, for example because its storage fails, ends the connection, and the client sends the write again on the next one. Each wait is about twice the one before, up to 5 seconds in the TypeScript client and 16 in the Swift and Kotlin ones. It is short again once the server confirms a write or a connection has lasted 30 seconds. Up to half of each wait is taken off at random, so the clients of a restarted server do not all come back at once. Until then `hostSyncStatus.error` (`lastError` in Swift and Kotlin) holds the reason the server gave, such as `commit failed`, also while a new connection is open. A custom `SyncTransport` passes it as the second argument of its `onConnectionState` listeners.

**The server confirms the reader's groups on every connect.** `hello_ack`, the `subscribed` answer and the bootstrap response carry `syncGroups`: those of the requested groups the reader has. The client removes the rows of every other group it held, lists unsent edits on them in `droppedWrites`, and loads the replica again when it lacks the rows of a confirmed group. This covers access that changed while the app was closed. An offline client cannot know that access ended, so it keeps showing the saved rows until it connects. A custom `SyncTransport` calls `repair(syncGroups, target?, signal?)` with the confirmed groups on every connection, before it delivers live batches, also when it reopens one by itself. One that reopens connections implements `onConnectionState`, because the client sends its waiting edits after each `connected`. Every later answer with rows names its groups too, in the same field. If it covers fewer groups than the client holds, the client drops that answer and reconnects, so one wrong answer removes nothing. A load that got such an answer waits for the new connection. After `disconnect()` no connection comes, so the load fails and tells the app to connect.

The saved replica is always a complete one. A first load is saved once it has finished. A client replacing its snapshot keeps the old copy on disk until the new one is complete, then switches with one write. If the app closes in between, it reopens with the old copy, or starts the first load again. Pending edits are kept either way.

After a replacement snapshot, the client checks every target cursor again, even on the first scope attach. It fetches the missing prefix or reconnects if repair stalls. Before it replaces a snapshot, a client fetches its loaded slices and followed rows again; the Swift client also fetches the rows of the pages it loaded. If that fails, it keeps the replica it has and tries again. A failed first `store.load` never blocks the socket.

The host fetches any missing base rows before applying a page. A failed or canceled read leaves all edits, evictions and cursors on that page unapplied, even after reopening OPFS. A row that the server takes away while a list or page is on its way stays out of that answer, and the other rows go in. So a list finishes loading however often rows leave. Only a clear, a lost group or a replacement snapshot makes the client fetch again.

When sync groups change, the TypeScript host cancels the old connection, discards queued frames and stale replies, and retries reads under the new groups. The host processes `setSyncGroups` calls in order. A shrink saves the purge and the narrower coverage together. If the browser cannot save it, the rows leave the screen but stay on disk until a later save succeeds, and `hostSyncStatus.storageError` says so. Only a snapshot establishes coverage for a new group. A fresh `hello_ack` determines which partitions remain authorized. If a partition disappears the host replaces the replica; otherwise it retains the existing cursors.

Partial loads preserve field clocks without advancing replication cursors. Partitioned responses carry `evictedKeys: [{ model, id, partitionId, seq }]`, others the same without `partitionId`. Every client checks each eviction against its own cursor, row owner and row clock. A row loaded at A:70 survives A:6 and B:1001 evictions but leaves at A:71.

### Writing to a split workspace

`PartitionedWorkspaceSequencer` splits one workspace over several sequencers. How you split it decides what a write must say:

- With `hashPartitionResolver` or `modelPartitionResolver`, the row's key gives its partition. Writes stay as they are.
- With `syncGroupPartitionResolver` or your own resolver, **every write names its partition** (`op.partition`), except to models listed in `fixedByKey`.

Give the host the server's resolver, and it names the partition for you:

```ts
// syncbase.worker.ts
import { serveSyncbaseHost, syncGroupPartitionResolver } from "@syncbase/client";
serveSyncbaseHost({ models: MODELS, commands, partitions: syncGroupPartitionResolver() });

// In the app
const task = store.create(Task, { title: "Ship it" }, { syncGroups: ["team:a"] });
await task.save();                                             // "team:a", from the new row's data
task.title = "Shipped";
await task.save();                                             // "team:a", from the loaded row
await store.runCommand(archive, id, {}, { partition: "team:a" }); // only an ID: you name it
```

A write to an ID the host does not hold fails with `partition_required` until you name the partition or load the row. On the server, set `op.partition` on each mutation you pass to `commitBatch`, and `partition` on the command that finishes an outbox job. Give a sequencer that a router reaches over RPC the same resolver as its `partitions` option, so it can check each write.

With either kind of split, the server accepts a write only from a caller whose `partitionsForUser` includes the partition. It looks nothing up and stores nothing extra to route a write. It rejects:

| Reason | When |
| --- | --- |
| `partition_required` | The write names no partition. Give the client's host `partitions`. |
| `forbidden` | The caller cannot access that partition. |
| `cross-partition write` | A new row's data gives another partition. |
| `immutable_partition_key` | The edit would move the row to another partition. |
| `row_not_in_partition` | That partition has no such row. |

To move a row, create it under a new ID in the target partition, then delete the old one. These are two separate commits.

**IDs must be unique across the whole workspace.** The partition says where a write goes and is not part of a row's identity. Generated IDs are unique. If you make them with `stableId`, do not reuse one in another partition, even after deleting the row. The server does not check that an ID is unique.

If two partitions do hold a live row with the same ID, sync continues and every other row still applies. Clients and merged server queries show the row of the partition whose name sorts first. Fields of the two rows never mix, and an edit goes to the partition of the row on screen. The host logs a warning and lists the clash in `store.hostSyncStatus.idClashes` as `{ key, shown, hidden }`. Swift and Kotlin list it in `client.idClashes`. To repair it, copy one row to a new ID and delete the original. If you delete the row that is shown, the other one appears after its next `put` or the next time it loads. The TypeScript host then reads the whole row from the server. In Swift and Kotlin, a `put` that names only some fields shows only those until the row loads again. A merged server query hides the second row without reporting it, so a client that only queries a partial model may not see the warning. A client that loaded slices of a partial model compares only the rows it receives: when the row of the first partition is outside those slices, the client shows the second row, although a server query returns neither.

The host saves each pending edit with its partition and its place in the queue, so edits made before a restart are sent before newer ones. When it cannot put a saved edit back after a restart, for example because the app no longer has the command, the edit is no longer valid, or the app went back to an older schema version or lacks a migration, it removes the edit from the saved queue, logs a warning, and lists it in `store.hostSyncStatus.droppedWrites` with the reason. A dropped edit is never sent later, so while the storage is full it is listed only once the saved queue is written again. The same list holds edits that a wipe of the local data dropped, and those the server had not confirmed when their row left the client because the app gave up a sync group (`setSyncGroups`), the server took one away, or the app called `evictRows`. If only the row moved out of the client's groups or was deleted, its edits stay queued while the row is hidden, and the server accepts or rejects them as usual. An edit that only moves a row into a group the user lost is dropped, and the row stays as it was. A rejection goes to `onReject` in the tab that made the edit. If that tab was closed, the rejected edit is listed in `droppedWrites` too. Only the user who made an edit finds it in the list. Syncbase Cloud keeps its own directory and fills in the partition of each write itself. A write to Cloud may name it too, and gets `cross-partition write` when the directory says otherwise.

`syncGroupPartitionResolver` routes a row to its first group unless a model override applies. A reader who belongs only to a later group can miss the row. Use a single-partition workspace or `SyncScope` for multi-group or public rows. In Syncbase Cloud, changing `fanoutShards` with `field` or `syncGroup` partitioning returns HTTP 409 because it would remap existing owner records.

The native server (`blood/server`) advertises `unsupported_command_host` in `hello_ack` and rejects command mutations with that reason. It has no v4 manifests and no outbox. `--rate-limit-per-sec <n>` (or `SYNCBASE_RATE_LIMIT_PER_SEC`) refuses the mutations of a user beyond `n` per second in a workspace with `rate limit exceeded`, as `rateLimitPerSec` does on the other servers. The default 0 sets no limit. It refuses to open a data directory whose WAL another version wrote.

## Schema, codegen and migrations

For apps that span TypeScript, Swift and Kotlin, declare the schema once with `@syncbase/schema`:

```ts
// schema.ts
import { defineSchema, f, m, cmd } from "@syncbase/schema";

export default defineSchema({
  version: 2,
  models: {
    Issue: m.model({
      loadStrategy: "partial",
      syncGroups: ["team:{teamId}"],
      fields: {
        teamId: f.ref("Team"),
        title: f.string(),
        status: f.enum(["todo", "doing", "done"]),
        votes: f.int(),
      },
      crdt: { body: f.crdt("yjs") },
    }),
  },
  commands: {
    vote: cmd.for("Issue", { payload: { by: f.int() }, op: cmd.increment("votes", "by") }),
  },
});
```

```bash
syncbase codegen schema.ts --out gen --targets ir,ts,swift,kotlin,rust
syncbase diff gen/schema.ir.json schema.ts     # fails CI on breaking changes
syncbase migrate ./data --schema schema.ts --apply
syncbase inspect ./data                         # dump WAL and segments
```

Codegen emits TypeScript `@model` classes, Swift `@Observable` types, Kotlin `StateFlow` models and Rust schema metadata from one canonical `schema.ir.json`. Migrations (`mig.step(from, to, [...])`, where `to` is higher than `from`) run forward on persisted client replicas, on pending writes, and on read for server segments not yet compacted. A hand-written `up` that returns a new key must give it a [UUID row ID](#row-ids); any other ID fails the migration, and the stored data stays as it was. The key `up` receives is a copy, so changing it in place has no effect.

Give a hand-written migration `keepsKeys: true` when its `up` never returns another key. The server then migrates old segments block by block as it reads them. Without it, a row can have come from anywhere, so until compaction has rewritten the old segments, opening a scope loads all of it into memory and looking up a row loads whole segments. An `up` that says `keepsKeys` and returns another key fails the migration. Migrations of `mig.step` don't need this, also when they rename a model.

## Storage engine

- **Segments (`SBSEG001`)** — immutable, block-based files: data blocks sorted by `(model, id)` with per-field `(seq, value)` entries, tombstones, sync groups and CRDT state; posting-list index blocks; a directory, footer and 32-byte trailer with CRC32. A lookup needs a few HTTP range reads (on R2) or file reads (on OPFS) and under 1 MB of memory.
- **One format everywhere** — the same segments live in R2 and in the browser's OPFS. A cold client bootstraps by range-reading cacheable, immutable files from the edge.
- **Manifest v2** — `manifest.json` is a small live root (`epoch`, `compactorEpoch`, `flushedSeq`, the recent `l0` segments, a `levels` pointer, `tombstoneWatermark`, `schemaVersion`, and on a cluster the `dataId`) swapped with `If-Match` CAS. All compacted L1+ segments are listed in an immutable `manifests/<id>.json`, rewritten only by compaction. Normal commits never touch the manifest.
- **Consolidation** — when the hot WAL reaches ~256 KB (or an event cap) the owner writes one L0 segment and one delta pack, CAS-swaps the manifest, then trims the WAL.
- **Leveled compaction** — automatic. Segments are capped at ~16 MB (`maxSegmentBytes`). Once `l0` holds 8 segments they are merged with only the L1 segments whose key range overlaps; deeper levels compact the same way. A step is a block-streaming k-way merge: each input is range-read in 256 KB read-ahead windows (`readAheadBytes`) and never loaded whole, and an output is uploaded in 5 MB parts while it is written, so memory is bounded by `k` windows plus two parts, whatever the segment size. With `crdtCompactors`, rows with CRDT updates pass through your functions one at a time. That takes a store with `upload` (R2, S3 and the file store have it; on another, the output is in memory whole). A process that dies during an upload leaves its parts behind: R2 removes them after seven days, and on S3 you need a lifecycle rule that aborts incomplete multipart uploads. The merge resolves per-field LWW, folds CRDT updates into checkpoints, rebuilds postings and prunes tombstones past the retention window at the bottom level only.
- **Per-segment migrations** — after a schema change, outdated segments are rewritten one at a time, block by block, in the level they are already in, with one manifest swap. Rows pass through your migration one at a time, and outputs are uploaded in parts as in any other step. Rows that get a new key, also by a model rename, are sorted in runs of 4 MB and then merged into the deepest level. Until then rows are migrated on read.
- **Lazy row read-through** — a sequencer does not load its workspace on wake. It reads the rows a write touches on demand (key Bloom filter, range read, LRU) and folds them with the hot WAL, so memory does not grow with workspace size. What it keeps is limited in rows and in bytes: 20,000 loaded rows or about 8 MB (`maxLoadedRows`, `maxLoadedBytes`), and an LRU of 2,000 or about 4 MB (`rowCacheSize`, `rowCacheBytes`). Each fan-out shard keeps the last 2,000 events or about 2 MB to answer catch-ups (`hotTailMaxEvents`, `hotTailMaxBytes`); what is older comes from the sequencer. Its optional copy of the sequencer's unflushed rows holds about 2 MB (`hotRowsMaxBytes`): past that it is read again, and while those rows are more than that, the sequencer answers those reads. Idempotency keys are stored as `__sb_dedup` system rows in the same segments, expired by compaction and never sent to clients.
- **Delta packs** — every consolidation also writes `packs/<lastSeq>-<firstSeq>.sbpack`: the consolidated events in `seq` order with a footer index. Packs are kept forever and found by listing with `startAfter`, not through the manifest. Catching up reads six at a time, and one of up to 256 KB in a single request. A page ends early with `hasMore` once it holds about 8 MB or takes longer than 4 seconds, so a client moves on also with large rows or slow storage. A client behind the hot WAL catches up from packs while `packBytes + walBytes <= visibleSegmentBytes × catchUpFactor` (default `1.0`); past that cutoff the server answers `rebootstrapRequired` and the client bootstraps from segments instead.
- **One layout on every host** — Durable Objects and self-hosted clusters write the same `manifest.json`, `manifests/`, `segments/` and `packs/`. Only the hot WAL differs: DO SQLite, follower fsync, or `wal/e<epoch>/` objects.
- **Traits** — `ObjectStore` and `WalStore` keep the engine independent of the host.

Verified with proptest state machines against brute-force oracles, crash-consistency tests that fail the k-th write and require recovery to a step boundary, deterministic network simulation, and Quint specifications of flush and compaction CAS.

## Limits

| Limit | Value |
| --- | --- |
| Storage per workspace sequencer (Cloudflare) | 10 GB (SQLite Durable Object). It holds only `headSeq` and the hot WAL; rows live in segments in the bucket. |
| Max row value | 8 MB. One write holds up to 256 KB by default (`maxMutationBytes`), and 1 MB on Syncbase Cloud. |
| Sequencer throughput | ~1,000 requests/s per DO; fan-out batches many writes into one request. Shard large workspaces with `PartitionedWorkspaceSequencer`. |
| Segment size | Capped at ~16 MB (`maxSegmentBytes`); a single row larger than the cap gets its own segment. |
| Tombstone retention | 30 days (`tombstoneRetentionMs`), then dropped at the bottom level. Delta packs keep every event. |
| Memory per Worker isolate | 128 MB (run a `WorkspaceCompactor` in an isolate of its own if compaction leaves too little of it for the rest) |

## Not yet

syncbase is honest about what it does not do at `0.1`:

- No SQL interface or joins: each declarative `QuerySpec` reads one model, locally or at the edge, including grouped aggregates.
- No server-side incremental view maintenance: partial-query answers are re-fetched when relevant changes arrive. `filter(fn)` runs only on the client and sees one page on partial models.
- No Postgres or CDC ingest; syncbase is the database of record.
- No declarative permission language; policies are code.
- Server hosts are Cloudflare Workers and Bun (standalone or multi-node cluster). The cluster is verified against RustFS in CI; the live suite has not yet been run against AWS S3 or Cloudflare R2 themselves.
