# Syncbase Cloud integration

Use the same origin as this guide. Send JSON unless a route says otherwise. Keep the Project Secret Key and signing secret on the server. Give browser and mobile clients only a Publishable Key and a short-lived user token. Never put a secret key in a URL.

1. Register or log in at `/api/auth/register` or `/api/auth/login` with `{ "email": "you@example.org", "password": "a long unique password" }`. Use the session cookie or a scoped Personal Access Token as a bearer credential for `GET /projects` and `POST /projects` (`{"name":"Support"}`). Save the returned secrets immediately.
2. With `Authorization: Bearer <secretKey>`, POST the following to `/v1/projects/<projectId>/provision`. GET the same path to inspect it. Omit unchanged sections. Repeating the same input is safe. Add fields and indexes freely. Breaking changes return 409 with a diff. Choose partitioning before writing data.

```json
{
  "schema":{"models":{"Message":{"loadStrategy":"instant","fields":[{"name":"sessionId","fieldType":"string","indexed":true},{"name":"body","fieldType":"string","fullText":true}],"allowedSyncGroupPrefixes":["team:"]}}},
  "partitions":{"strategy":"field","fields":{"Message":"sessionId"}},
  "policies":{"Message":{"enforceSyncGroups":true,"rules":{"put":{"type":"requireRole","role":"editor"},"patch":{"type":"denyAll"},"delete":{"type":"denyAll"}}}}
}
```

3. Each Project starts with Workspace `default`. Create another with `POST /api/projects/<projectId>/workspaces` and `{"id":"acme"}`. A Workspace is a customer boundary. Each Partition has an independent Hot Write Log. Every row ID is a UUID, lowercase and with dashes, unique throughout a Workspace. Other IDs are rejected. Also treat the partition field as immutable.
4. After authenticating your user, POST `{"userId":"u1","workspaceId":"acme","syncGroups":["team:one"],"roles":["editor"]}` to `/v1/tokens` with the server key. Derive memberships on the server. Never trust roles sent by a client. Alternatively configure an external issuer or enable built-in login in Project settings. Use `X-Syncbase-Key: <publishableKey>` with `/v1/auth/signup` and `/v1/auth/login` (email and password), then `/v1/auth/refresh` or `/v1/auth/logout` with `{"refreshToken":"..."}`. Signup grants no roles or groups in the default Workspace.
5. Use `new WebSocketSyncTransport({ baseUrl: origin + '/p/' + publishableKey, token, userId })` from `@syncbase/client`. The Swift client takes the same `baseURL`, and as `schemaJSON` the `schema` that GET `/v1/projects/<projectId>/provision` returns: the short form above leaves out what it needs. For direct HTTP use `X-Syncbase-Key: <publishableKey>` plus `Authorization: Bearer <token>`. Trusted server requests can use the secret key and `X-Workspace-Id`. Empty row groups mean **public within the Workspace**. Set group prefixes and test policies before inviting users.

POST `/sync/mutate`:

```json
{"mutations":[{"localSeq":1,"clientEventId":"unique-event-id","op":{"op":"put","model":"Message","id":"0190a5b2-7c1e-7d3a-9f10-3b6a5c2d8e4f","fields":{"sessionId":"s1","body":"First reply"},"syncGroups":["team:one"]}}]}
```

Check `rejected` even on HTTP 200. One write can hold 1 MB and one request 500 writes or 8 MB (more is refused with 413): put larger values in Blob Storage. Add `"ifSeq":<seq>` beside `op` to commit only if the row has not changed after that `seq` (of the event or webhook you last saw), or `"ifSeq":0` only if there is no row. Otherwise the write is rejected with a reason that starts with `conflict:`.

POST `/sync/query` with `{"model":"Message","filter":{"type":"text","field":"body","query":"reply"},"limit":50}`. Pass `nextCursor` as `after` on the next page. POST the same query to `/sync/explain` with `analyze:true`, or include `aggregate.measures` for `/sync/aggregate`. The SDK manages `/sync/bootstrap`, `/sync/partial`, `/sync/partial-batch`, `/sync/delta` and `/sync/ws`. Check `/sync/migration-status` during reindexing. Retry a temporary 503 after the Sync Engine finishes rebuilding indexes.

6. Fetch the generated OpenAPI 3.1 schema at `GET /v1/projects/<projectId>/openapi.json` (with the server key). Manage Blob Storage buckets (`GET/POST /api/projects/<projectId>/storage/buckets`, object upload/download/signed URLs under `/api/projects/<projectId>/workspaces/<ws>/storage/<bucket>/...`, and public reads at `/v1/storage/public/<projectId>/<ws>/<bucket>/<key>`), Database Webhooks (`GET/POST /api/projects/<projectId>/webhooks`, see below), Workspace Snapshots (`GET/POST /api/projects/<projectId>/workspaces/<ws>/snapshots`, `POST .../<snapId>/restore`), and Workspace Cloning (`POST /api/projects/<projectId>/workspaces/<ws>/clone`) from the console or API.
7. A project can also host the app itself: a site, server code or both. Read `/hosting.md` at this origin.

## Webhooks

A webhook reports committed puts, patches and deletes, also those of imports, clones and restored snapshots. Use it to act on what users change, such as calling another service.

- **Every change arrives at least once.** It is stored with its commit and sent again until your endpoint answers with a 2xx status, with waits of 1 second up to 5 minutes. A change can arrive twice, so skip a change `id` you already handled.
- **Changes of one Partition arrive in commit order.** The next request waits for the answer to the last one. A change you never accept therefore holds up those after it. Answer 2xx for one you want to skip, and answer within 15 seconds: store the work and do it later.
- **After 3 days a change expires.** The next request then has `"gap":true`: read the rows again. Switching a webhook off drops what waited for it.
- `"batch":true` sends up to 100 changes in one request: `{"id":"...","type":"batch","projectId":"...","workspaceId":"acme","model":"Message","timestamp":0,"changes":[...]}`. Use it when a Workspace changes often. `model` is empty when the changes are of several models.
- `"source":"client"` leaves out changes made with a project key, so your server does not hear its own writes. `"server"` sends only those, and `"any"` is the default.

A change looks like this. `fields` has what the write set, not the whole row:

```json
{"id":"9f2c...","type":"patch","projectId":"...","workspaceId":"acme","model":"Message","timestamp":1767225600000,"actor":{"type":"client","userId":"u1"},"record":{"id":"0190a5b2-7c1e-7d3a-9f10-3b6a5c2d8e4f","seq":42,"fields":{"body":"Edited"},"syncGroups":["team:one"]}}
```

Check `X-Syncbase-Signature: t=<ms>,v1=<hex>` before you trust a request: `v1` is the HMAC-SHA256 of `<t>.<raw body>` with the webhook's `secret`, and `t` is when this attempt was sent.
