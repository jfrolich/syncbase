# Syncbase Cloud

Hosted multi-tenant Syncbase platform: the Sync API gateway, control plane, [coding-agent integration guide](integration.md), and the developer console built with StyleX and Base UI (`@syncbase/ui`).

## Development and verification

From the repository root, run `bun install`, then:

```sh
bun run --cwd packages/cloud build   # Vite + StyleX production build into dist/
bun run --cwd packages/cloud dev     # build console and start local gateway on :8787
bun run --cwd packages/cloud dev:web # Vite HMR dev server on :5190 proxied to :8787
bun run typecheck
bun run test packages/cloud/test packages/ui/test
bun run --cwd packages/cloud e2e
bunx wrangler@4 deploy --dry-run -c packages/cloud/wrangler.jsonc
```

The E2E script bundles the real gateway and Wasm module, starts isolated local storage, and exercises HTTP and WebSocket sync, warm query readers, cross-shard awareness, AuthN/AuthZ, and compaction without production credentials. Before deploying to a target account, create the `syncbase-cloud-segments` bucket once and optionally configure `placement` (colocated with the bucket) and a custom domain route in `wrangler.jsonc`.

## Console contract

Send same-origin JSON. `ApiInputs` and `ApiResults` name request and response shapes; `ApiError` describes a failed request. All timestamps are Unix milliseconds. `parseSchema` normalizes shorthand descriptors and `diffSchema` compares normalized versions. `policySchema` and `simulationSchema` parse the AST and simulator input; `evaluatePolicy` returns a `Verdict` with trace paths. Native `QuerySpec`, `QueryResult`, `AggregateResult`, `ExplainReport`, `RowState`, `PendingMutation`, `ServerBatch` and `WorkspaceMigrationStatus` come from the existing SDK and runtime. Binary values use `{ "__u8": [0, 255] }` in JSON.

| Path | Method and body | Response |
| --- | --- | --- |
| `/api/auth/register`, `/api/auth/login` | POST `{email,password}` (8+ characters) | `{account}` and a 30-day secure session cookie |
| `/api/auth/me`, `/api/auth/logout` | GET me, POST logout | `{account}`, `{ok:true}` |
| `/api/auth/sessions`, `/api/auth/pats` | GET, DELETE `?id=...`; POST pats `{name,scopes}` | `{sessions}`, `{pats}`, `{ok:true}`, `{pat,token}` |
| `/api/projects` or `/projects` | GET, POST `{name}` | `{projects}`, `CreatedProject` including one-time secrets |
| `/api/projects/:id` | GET, PATCH `{name?,paused?}`, DELETE | `{project}` or `{ok:true}` |

Below, paths are relative to `/api/projects/:id`. The dashboard uses the cookie. Server automation uses a bearer PAT or Project Secret Key. `projects:read` covers management reads and simulation; `projects:write` covers changes. Key management, signing-secret rotation and project deletion require a developer session or full Project Secret Key. User changes additionally require `tokens:mint`. Explorer reads and the read-only realtime stream require `data:read`; writes and imports require `data:write`.

| Path | Method and body | Response |
| --- | --- | --- |
| `/overview`, `/advisors`, `/logs` | GET; logs accept `LogFilters` as query parameters | `Overview`, `{advisors}`, `{logs}` newest first, exclusive `before` |
| `/keys` | GET, POST `{name,kind?,scopes?}` | `{keys}` or `{key,token}`. Default kind is `scoped` |
| `/keys/:keyId/rotate`, `/keys/:keyId` | POST rotate, DELETE key | `{key,token}`, `{ok:true}` |
| `/schema`, `/schema/versions` | GET, POST schema descriptor; GET versions | `{schema,schemaVersion}`, `{versions}` newest first |
| `/partitions`, `/policies` | GET, PUT full replacement | `PartitionConfig`, `Policies` keyed by model |
| `/policies/simulate` | POST `Simulation` | `{allowed,reason,trace}` using saved rules |
| `/auth/config`, `/auth/signing-secret/rotate` | GET, PUT partial `AuthConfig`; POST `{graceSeconds?}` | `AuthConfig`, `{signingSecret,graceUntil}` (default grace 300 seconds) |
| `/auth/users`, `/auth/users/:uid` | GET, POST `{email,password,memberships}`; PATCH `{email?,password?,memberships?,disabled?,revokeSessions?}`, DELETE | `{users}`, `{user}` or `{ok:true}`. Edits invalidate sessions |
| `/auth/users/:uid/token` | POST `{workspaceId?}` | `TokenResponse` without a refresh token |
| `/hosting`, `/hosting/*` | See [Hosting an app](hosting.md#api) | `Hosting`, `{deployment,url}`, `{missing}`, `{secrets}`, `{domain}` or `{ok:true}` |
| `/realtime/connections`, `/realtime/stream` | GET, WebSocket respectively; optional `?workspaceId=...` | `{connections}` or read-only `RealtimeEvent` frames. Stream defaults to `default` |
| `/workspaces`, `/workspaces/:ws` | GET, POST `{id,name?}`; GET, PATCH `{name?,paused?}`, DELETE | `{workspaces}`, `{workspace: WorkspaceDetail}` or `{ok:true}` |
| `/control/sync/:action` | `projects:read` for `bootstrap`, `delta`, `query`, `aggregate`, `explain`, `migration-status`, `ws` | Read-only project replica. HTTP `mutate` returns 403; socket writes close with 4403. |

The dashboard loads project metadata over HTTP and subscribes to all 11 instant models in the internal `__control` workspace. Each project serializes its own diffs, advancing the revision after the last batch. The first read catches up missing revisions without a migration. Control reads and maintenance never generate project logs. The replica keeps the newest 200 logs and 20 deliveries per webhook. `projects:read` grants access to user emails and memberships, but the replica excludes tokens, signing material, passwords, webhook headers and delivery payloads. Use the existing HTTP endpoints for authentication, writes, files, older history and private details.

Under `/workspaces/:ws`, POST `/query`, `/aggregate`, `/explain` with a `QuerySpec` and `/mutate` with `{mutations}`. They run through the sync gateway. Use `after: nextCursor` when `hasNext` is true. Check `rejected` even after HTTP 200. GET `/rows/:model/:rowId` for `{row}` with field sequences and CRDT metadata. POST `/compact` returns `{partitions}` after a maintenance slice. GET `/migration-status` reports pending segment upgrades.

The Data Explorer uses the SDK routes listed below at `/workspaces/:ws/sync` (trusted admin) or `/workspaces/:ws/as/:userId/sync` (the member's saved roles and sync groups). Both require `data:read` and additionally `data:write` for `ws` and `mutate`. Disabled users and non-members get empty reads and no write or socket access. Preview edits, including imports and immediate CRDT updates, commit to the real workspace. Exports follow the selected identity. The in-memory replica answers first-page queries for instant models up to 2,000 visible rows. Other pages refresh from the server on matching live changes.

GET `/export?model=Message&format=csv` or omit both parameters for all models as `{rows}`. POST `/import` with that JSON or `text/csv` using `model,id,fields,syncGroups,row` columns. The last three columns contain JSON. Import replays writes and returns `{imported,rejected}`. It assigns new sequences, does not preserve history, and is not atomic across batches. Import and export buffer the snapshot in memory.

## Application traffic

- GET or POST `/v1/projects/:id/provision` with a server key. POST accepts any subset of `schema`, `policies` and `partitions`. Safe additions advance the immutable schema history. Breaking edits return 409 with `diff`. A changed index can temporarily return a retryable 503 while maintenance rebuilds it.
- POST `/v1/tokens` or `/v1/projects/:id/tokens` with `TokenRequest` and `tokens:mint`. Use a publishable key and the resulting bearer JWT for sync. A server key can use trusted sync directly with `X-Workspace-Id` (default `default`). Trusted requests bypass model predicates. Keep write and token scopes off public clients.
- External issuers use `AuthConfig.jwks` with `url`, `issuer`, `audience` and optional dotted `claims` paths for `userId`, `workspaceId`, `syncGroups`, `roles`. Keys cache for five minutes. Built-in auth starts disabled. POST `/v1/auth/signup` or `/v1/auth/login` with credentials and `X-Syncbase-Key` set to the publishable key. Login accepts `workspaceId`. POST `/v1/auth/refresh` or `/v1/auth/logout` with `{refreshToken}`. Refresh consumes the old session.
- `/sync` and `/p/:publishableKey/sync` expose GET `bootstrap`, `partial`, `delta`, `migration-status`, WebSocket `ws`, and POST `partial-batch`, `query`, `aggregate`, `explain`, `mutate`. The verified token selects the workspace. A row with no groups is visible throughout that workspace. Otherwise reads require a shared group. Writes require current-row access and membership in every assigned group. Unspecified predicates require authentication. `enforceSyncGroups` defaults to true and also prevents clearing restricted groups.

## Hosting apps

[The guide for customers](hosting.md) is served at `/hosting.md`. Hosting is off, and its API answers 501, until you give the Worker a domain for it:

1. Take a domain that is not the console's, nor a parent of it. Hosted code sets cookies and runs scripts there.
2. Add it to Cloudflare as a zone, with originless records for `*` and `cname` (`AAAA 100::`), and routes `*.<domain>/*` and `*/*` to this Worker in that zone.
3. Set the variable `HOSTING_DOMAIN` to the domain. Hosted code needs Workers Paid for the `LOADER` binding.
4. For customers' own domains, turn on Cloudflare for SaaS in that zone with `cname.<domain>` as fallback origin, and set the secrets `HOSTING_ZONE_ID` and `HOSTING_ZONE_TOKEN` (a token with SSL and Certificates: Edit for that zone). Without them a verified domain works once you route it to the Worker yourself.

A request for a hosted address never reaches the console or the API. Files come from the bucket through the edge cache. Server code runs in an isolate of its own (a Dynamic Worker), with only its secrets and a binding whose props name its project. Each of its objects runs as a facet inside an `AppDO`, with a database of its own in there. Facets can't set alarms, so `app-host.ts` keeps the alarm as a row beside the object's data, and `AppDO` wakes the object for it. It also looks at that row within a minute whenever the object is in use, so an alarm survives a crash between the two. The project holds a directory of its objects to delete them with it.

Cloudflare bills each hosted server as one Dynamic Worker per day it is used and per version, beside its requests and processor time.

## Runtime boundaries

Account and project records are separate from the data path. The gateway caches config, workspace lookups and validated sessions for up to five seconds. Management writes clear the local cache. Pass the returned `X-Syncbase-Config-Version` on subsequent requests to bypass older config in another isolate. WebSocket upgrades always refresh config. Membership changes send group revocations and close affected sockets. Key changes disconnect existing sockets on rotation and deletion.

Each workspace starts with a unique storage generation. Choose `single`, `hash`, `model`, `syncGroup` or `field` before the first write. A field rule such as `{strategy:"field",fields:{Message:"sessionId",AgentEvent:"sessionId"}}` gives each scalar session value a separate sequencer. A sharded directory tracks ownership for patches, deletes and row inspection. Keep partition values immutable and non-sensitive because they appear in cursor maps. Exact field filters target one partition. Unconstrained reads merge active partitions. Partition changes after activation require a data migration; deleted workspace IDs cannot be reused.

Each sequencer commits locally and schedules background flush, fan-out and resumable maintenance. Four realtime shards mirror deltas, coalesce writes and host hibernating sockets. Awareness stays on the selected shard. CRDT peer frames follow successful authorization and commit, so a denied edit never reaches peers. The gateway shares index and manifest caches across requests, but includes project, workspace and generation in their identity. `Server-Timing` separates cache, segment, sequencer and fan-out work. Overview uses live partition statistics and the most recent 2,000 log entries. Storage counts live row segment bytes, not billing usage.
