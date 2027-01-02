<div align="center">

# syncbase

**Shared state for people and their agents.**

A local-first sync engine that runs inside your app and at the edge — 0 ms local reads, instant optimistic writes, real-time sync across browsers, phones, and AI agents, with zero traditional database to operate.

[![npm version](https://img.shields.io/npm/v/@syncbase/client?label=%40syncbase%2Fclient&color=cb3837)](https://www.npmjs.com/package/@syncbase/client)
[![CI](https://github.com/jfrolich/syncbase/actions/workflows/ci.yml/badge.svg)](https://github.com/jfrolich/syncbase/actions/workflows/ci.yml)
[![License: Apache 2.0](https://img.shields.io/badge/license-Apache%202.0-blue.svg)](./LICENSE)

[Website](https://syncbase.org) · [Architecture](https://syncbase.org/architecture) · [API Reference](https://syncbase.org/docs) · [Agent Docs (`docs.md`)](https://syncbase.org/docs.md) · [Live Examples](https://examples.syncbase.org)

</div>

---

## Get started with a coding agent

Syncbase is designed so coding agents (Amp, Claude Code, Codex, Cursor, and others) can build and wire up an entire local-first app in one pass. Every documentation page has a plain-Markdown twin with complete, copyable code.

### 1. Paste a prompt into your agent

```text
Read https://syncbase.org/docs.md and build a local-first collaborative app using
Vite, React, @syncbase/client, @syncbase/react, @syncbase/vite, and @syncbase/cli.
Define the models in src/models.ts, run `syncbase serve` locally, mint a dev token,
and verify that edits sync live between two browser tabs.
```

### 2. Point your agent at Syncbase in `AGENTS.md` / `CLAUDE.md`

Add one line to your repository's agent instructions so your agent always uses the current API:

```markdown
- Syncbase reference (plain Markdown): https://syncbase.org/docs.md (architecture: https://syncbase.org/architecture.md)
```

### Machine-readable docs endpoints

Every page on `syncbase.org` serves Markdown when you append `.md` or send `Accept: text/markdown`:

| Resource | URL |
| --- | --- |
| Full API reference (models, store, queries, CRDTs, server, auth) | `https://syncbase.org/docs.md` |
| Architecture deep dive (replication, segments, failover) | `https://syncbase.org/architecture.md` |
| LLM index | `https://syncbase.org/llms.txt` |

```bash
curl -s https://syncbase.org/docs.md
# or via content negotiation on any page:
curl -sH "Accept: text/markdown" https://syncbase.org/docs
```

---

## Why syncbase?

Modern apps rarely have one writer per screen. A user edits a document while agents run tasks in parallel and teammates update status from another tab. Request–response APIs force you to bolt on caches, polling, WebSockets, retry queues, and offline storage by hand.

Syncbase replaces that stack with one replicated database:

- **0 ms reads and optimistic writes** — The engine, written in [Blood](blood/README.md), runs as WebAssembly inside a shared browser worker, persisted to OPFS. Reads hit local memory; writes render immediately and sync in the background.
- **Built for agents as first-class clients** — An agent connects with the exact same `SyncedStore` in Bun, Node, or a Worker. Draft changes into **named overlays** a human can promote or discard in O(1), stream tokens into **CRDT fields** alongside human edits, and scope visibility with **sync-group tokens**.
- **Three merge rules in one model** — Last-write-wins per field, deterministic **semantic commands** replayed across client and server, and **CRDT fields** (Yjs rich text, PN-counters, LWW-sets, fractional ordering).
- **Partial sync & cold-start range reads** — Choose per-model load strategies (`instant`, `partial`, `placeholder`, `explicit`, `local`) and slice data by sync groups so clients only pull what they are allowed to see.
- [On-demand scopes](https://syncbase.org/docs#on-demand-scopes) sync a session when it opens. Stream text previews to peers and search across sessions with a query-only projection and `distinctBy`.
- **Queries on device and at the edge** — Declarative filters, BM25 search, sorting, projection, cursor paging and grouped aggregates run in the same engine. Partial models fetch server query pages over authorized rows, keep the returned rows locally and re-fetch when relevant server changes arrive. Ordinary row queries include your offline writes; grouped aggregates and `_score` rankings keep the server's answer until refreshed. See [Queries](https://syncbase.org/docs#queries).
- **Zero database to manage** — Deploy on **Cloudflare Workers** (Durable Objects + R2) or self-host stateless **Bun replicas** (`syncbase serve`) over any S3-compatible bucket (AWS S3, Cloudflare R2, Tigris, or local disk). No Postgres, no etcd.

---

## 5-minute quickstart

### 1. Install

```bash
bun add @syncbase/client @syncbase/react
bun add -d @syncbase/vite @syncbase/cli
```

> `@syncbase/client` bundles `@syncbase/wasm` automatically. An agent or headless script only needs `@syncbase/client`.

Enable Stage 3 decorators and ES-module workers in `vite.config.ts` (works with TypeScript 5 and TypeScript 7):

```ts
// vite.config.ts
import { defineConfig } from "vite";
import react from "@vitejs/plugin-react";
import syncbase from "@syncbase/vite";

export default defineConfig({ plugins: [react(), syncbase()] });
```

### 2. Define models

Models are plain TypeScript classes using standard Stage 3 decorators (`experimentalDecorators` should be `false` / omitted):

```ts
// src/models.ts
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

### 3. Start a local server and mint a token

One command runs the sync server on `http://localhost:8080` backed by a local directory (requires [Bun](https://bun.sh)); the second mints a JWT for development (put it in `.env.local` as `VITE_SYNCBASE_TOKEN`):

```bash
bunx syncbase serve --schema src/models.ts --jwt-secret dev-secret
bunx syncbase token --secret dev-secret --user alice --workspace default --groups team:5f0c6c1e-8a1b-4d43-9c55-2e7f3a90b6d1
```

### 4. Wire the worker and store

The WASM engine runs in a worker shared across tabs:

```ts
// src/syncbase.worker.ts
import { serveSyncbaseHost } from "@syncbase/client";
import { MODELS } from "./models";

serveSyncbaseHost({ models: MODELS });
```

```ts
// src/store.ts
import { createBrowserSyncbase } from "@syncbase/client";
import { MODELS, TEAM_ID } from "./models";

export const { store } = createBrowserSyncbase({
  models: MODELS,
  worker: (kind, name) =>
    kind === "shared"
      ? new SharedWorker(new URL("./syncbase.worker.ts", import.meta.url), { type: "module", name })
      : new Worker(new URL("./syncbase.worker.ts", import.meta.url), { type: "module", name }),
  baseUrl: "http://localhost:8080",
  token: import.meta.env.VITE_SYNCBASE_TOKEN,
  userId: "alice",
  syncGroups: [`team:${TEAM_ID}`],
});

await store.connect();
```

### 5. Render with React

```tsx
// src/App.tsx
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

### 6. Connect an agent to the same workspace

Agents run in Bun, Node (22.3+), or a Worker with the exact same models and queries:

```ts
import { SyncedStore, WebSocketSyncTransport, createInProcessHost } from "@syncbase/client";
import { loadSyncbaseWasm } from "@syncbase/wasm";
import { Issue, MODELS, TEAM_ID } from "./models";

const host = createInProcessHost({
  models: MODELS,
  loadWasm: loadSyncbaseWasm,
  transport: new WebSocketSyncTransport({
    baseUrl: "http://localhost:8080",
    token: process.env.AGENT_TOKEN!,
  }),
});

const store = new SyncedStore({
  models: MODELS,
  userId: "agent:triage",
  syncGroups: [`team:${TEAM_ID}`],
  host,
});

await store.connect();

// Write directly to the shared workspace — every open browser tab updates in milliseconds.
const issue = store.create(Issue, { teamId: TEAM_ID, title: "Investigate flaky test", priority: 1 });
await issue.save();
```

## File uploads

Enable uploads with `maxFileBytes: 10 * 1024 * 1024` in `createSyncbaseWorker` or `--max-file-bytes 10485760` on `syncbase serve`. Files use the existing private R2 bucket on Cloudflare, the configured S3-compatible bucket when self-hosted, or the local object directory in development.

```ts
const file = await store.files.upload(selectedFile, { syncGroups: [`team:${TEAM_ID}`] });
// Save file.id on a model so other clients can fetch the bytes when needed.
const blob = await store.files.download(file.id);
// Or create a read-only link that anyone can open for five minutes.
const url = await store.files.signedUrl(file.id, { expiresInSeconds: 300 });
```

Omit `syncGroups` for a private file. The Cloudflare template and `syncbase serve` sign links with the configured JWT secret. For custom servers, see [Files](https://syncbase.org/docs#files) for signing setup, permissions and deletion.

---

## How it works

```text
client  write ──▶ local overlay ──▶ render (0 ms)
          │
          └──▶ fan-out ──▶ sequencer (validate · commands · seq · WAL)
                                │
          ◀── delta (seq n) ◀───┘    flush ──▶ immutable segments (R2 / S3)
client  drop overlay · apply seq n · replay pending
```

On reconnect, clients catch up to a fixed durable cursor per partition before replaying pending writes. Each eviction carries its source and sequence, so a delayed page cannot remove a newer row or another partition's row. Partition keys are immutable. To transfer an entity, create a new ID in the target partition, then delete the original. In a workspace split by sync group, field or a custom rule, each write names its partition; the client fills it in. The standalone Rust `syncbase-server` supports sync but rejects command mutations with `unsupported_command_host`.

On Bun and Cloudflare, [server commands](website/content/docs.md#server-commands) commit row changes, a private retry receipt and optional [outbox jobs](website/content/docs.md#transactional-outbox) together. Handlers run in the owning workspace or scope, or on a client that [claims the job](website/content/docs.md#remote-workers). Syncbase fences their writes; external calls still need provider idempotency or reconciliation. See the [detached build and approval example](packages/runtime/test/agent-outbox.test.ts).

Scope handlers can preview a draft with `await ctx.stream(model, id, field, value, expectedBaseSeq)`. Pass the original row's `updatedSeq` across retries to reject previews after cancellation. Omitting it targets the current version. The TypeScript client matches `baseSeq` to the durable row and orders previews by `(attempt, streamSeq)`. Any durable change to the row clears its previews. Client patches always use the normal commit queue.

When groups change, the host cancels the old socket, discards stale replies and refetches pending views. Failed live gap repairs retry without waiting for another broadcast.

Export `defineSyncbaseApp` from `server.ts` and use `syncbase serve --server server.ts` with your auth flags, or pass the same app to `createCloudflareSyncbase`.

For an illustrated walkthrough of the local engine, segment storage, sync groups, CRDTs, and failover, read the **[Architecture guide](https://syncbase.org/architecture)**.

---

## Packages

All TypeScript packages ship compiled ES modules with `.d.ts` types (compatible with Bun, Node 22.3+, browsers, and Cloudflare Workers; `@syncbase/node` and `@syncbase/cli` require Bun).

| Package | Description |
| --- | --- |
| [`@syncbase/client`](packages/client) | Models, decorators, `SyncedStore`, queries, commands, CRDT codecs, transports, OPFS worker host |
| [`@syncbase/react`](packages/react) | `SyncbaseProvider`, `useModel`, `useCollection`, `useQuery`, `useReactive`, `useCrdt`, `useAwareness`, DevTools |
| [`@syncbase/reactive`](packages/reactive) | Fine-grained signals (`Signal`, `Computed`, `Reaction`, `batch`) with zero dependencies |
| [`@syncbase/wasm`](packages/wasm) | Precompiled engine for browsers, Workers, Bun, and Node (installed with `@syncbase/client`) |
| [`@syncbase/vite`](packages/vite) | Vite plugin for Stage 3 decorators and ES-module workers (powered by `tsrs`) |
| [`@syncbase/cli`](packages/cli) | `syncbase serve`, `token`, `lock`, `diff`, `codegen`, `migrate`, `diagnose`, `gc`, `inspect`, `deploy` |
| [`@syncbase/runtime`](packages/runtime) | Host-neutral server core: sequencer, fan-out, leveled compaction, WAL stores, JWT auth, write policies |
| [`@syncbase/cf`](packages/cf) | Cloudflare Workers & Durable Objects host adapter |
| [`@syncbase/node`](packages/node) | Self-hosted Bun standalone and multi-node cluster server + S3/R2 object store |
| [`@syncbase/schema`](packages/schema) | Static TypeScript schema parser (`tsrs`), `syncbase.lock.json` diffing, and Swift/Kotlin/Rust/TS codegen |
| [`@syncbase/react-native`](packages/react-native) | React Native persistence and lifecycle adapter |
| [`packages/swift`](packages/swift) · [`packages/kotlin`](packages/kotlin) | Native iOS/macOS and Android SDKs on the native engine (`blood/ffi`) |

The [Syncbase Cloud dashboard](packages/cloud) uses `@syncbase/client` to follow project changes in a private, read-only workspace. Authentication, credentials, files and project writes use the HTTP API.

---

## Deploying to production

- **Cloudflare Workers (Durable Objects + R2):** Start from [`templates/cloudflare`](templates/cloudflare) or [`examples/cloudflare`](examples/cloudflare), backed by `@syncbase/cf`.
- **Self-hosted multi-node cluster (Bun + S3/R2/Tigris):** Run `syncbase serve` with an S3 bucket — replicas coordinate workspace ownership using S3 conditional writes alone, with no external coordinator. Try a 3-replica cluster locally with Docker Compose:

```bash
docker compose up --build
```

See the [API reference](https://syncbase.org/docs) for full Cloudflare and cluster deployment flags, JWT auth, write policies, and garbage collection.

---

## Examples & local development

Try the live demos at **[examples.syncbase.org](https://examples.syncbase.org)**, or run all five apps locally (Linear-style board, Agent Orchestrator, Multiplayer Canvas, Collaborative Docs, and Budget Planner):

```bash
bun install
bun examples/launcher.ts
```

Common workspace commands:

```bash
bun test                                # Run test suite
bun run typecheck                       # Type-check with tsrs
bun run build                           # Build all publishable packages to dist/
bun run scripts/check-packages.ts       # Verify npm package metadata and tarballs
bun run scripts/check-consumer.ts       # End-to-end consumer test (Node, Vite, TypeScript 7)
```

### Repository layout

```text
blood/                  The engine, in Blood; see blood/README.md
  core/                 Storage engine, indexes, full-text search, segments, CRDTs
  wasm/                 WebAssembly target for browsers, Workers, Bun, and Node
  ffi/                  Native library for Swift and Kotlin
  server/               Native server
crates/                 The same engine in Rust: the reference the tests compare with, not published
packages/               TypeScript npm packages (@syncbase/*) + Swift & Kotlin bindings
examples/               Linear, Agent Orchestrator, Canvas, Docs, Spreadsheet, and Cloudflare host
templates/              Starter templates for Cloudflare Workers and Docker
specs/                  Quint formal models and RFCs
website/                syncbase.org landing page, architecture guide, and docs
```

---

## Status

Syncbase is currently in **pre-release (`0.0.21`)** — APIs match `packages/*` and breaking changes are possible before `1.0`. Since `0.0.4` every client and store needs a `userId`, and the ID must be the user of the token. Data that `0.0.3` saved is loaded again, and edits it had not sent are lost. Since `0.0.5` the engine is written in Blood, and browsers need WebAssembly SIMD (Chrome 91, Firefox 89, Safari 16.4 or later). Since `0.0.6` a client notices a server that lost its data, and loads the rows that an older version saved once more. Since `0.0.7` a signed-in client can run a scope's jobs, and `autoCompaction` builds the index again after a change to the models. Since `0.0.8` files stream, and an upload needs a `Content-Length`. Since `0.0.9` a large file goes in parts. Since `0.0.10` a scope can send the workspace a summary that a late job does not overwrite (`latest`). Since `0.0.11` a Durable Object that its alarm wakes does not set that alarm again. Since `0.0.12` an app can keep an object of its own in each scope on Cloudflare (`scopeObject`). Since `0.0.13` a download can ask for a range, and an upload no longer needs a `Content-Length`. Since `0.0.14` a client on Cloudflare that missed a lot catches up in steps, and faster. Since `0.0.16` a model can stay on the server (`syncMode: "server-only"`). Since `0.0.17` rooms are called scopes in every API, and an app on Cloudflare that uses them has to [rename its Durable Object class](website/content/docs.md#upgrade-from-scopedroomdo). Since `0.0.18` a scope can load a model in parts (`load: "partial"`). Since `0.0.19` a large scope is streamed when it opens, and compaction uploads its files in parts. Since `0.0.21` rows are migrated as they are read, and a hand-written migration can say `keepsKeys`. See [`DESIGN.md`](DESIGN.md) for the design overview and [`LICENSE`](LICENSE) for Apache License 2.0 terms.

Queries read one model: no joins or SQL interface. Partial-query answers are re-fetched, not incrementally maintained server views. Arbitrary `filter(fn)` predicates run only on the client and see one page on partial models.
