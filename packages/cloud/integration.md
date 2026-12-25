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
5. Use `new WebSocketSyncTransport({ baseUrl: origin + '/p/' + publishableKey, token, userId })` from `@syncbase/client`. For direct HTTP use `X-Syncbase-Key: <publishableKey>` plus `Authorization: Bearer <token>`. Trusted server requests can use the secret key and `X-Workspace-Id`. Empty row groups mean **public within the Workspace**. Set group prefixes and test policies before inviting users.

POST `/sync/mutate`:

```json
{"mutations":[{"localSeq":1,"clientEventId":"unique-event-id","op":{"op":"put","model":"Message","id":"0190a5b2-7c1e-7d3a-9f10-3b6a5c2d8e4f","fields":{"sessionId":"s1","body":"First reply"},"syncGroups":["team:one"]}}]}
```

Check `rejected` even on HTTP 200. POST `/sync/query` with `{"model":"Message","filter":{"type":"text","field":"body","query":"reply"},"limit":50}`. Pass `nextCursor` as `after` on the next page. POST the same query to `/sync/explain` with `analyze:true`, or include `aggregate.measures` for `/sync/aggregate`. The SDK manages `/sync/bootstrap`, `/sync/partial`, `/sync/partial-batch`, `/sync/delta` and `/sync/ws`. Check `/sync/migration-status` during reindexing. Retry a temporary 503 after the Sync Engine finishes rebuilding indexes.

6. Fetch the generated OpenAPI 3.1 schema at `GET /v1/projects/<projectId>/openapi.json` (with the server key). Manage Blob Storage buckets (`GET/POST /api/projects/<projectId>/storage/buckets`, object upload/download/signed URLs under `/api/projects/<projectId>/workspaces/<ws>/storage/<bucket>/...`, and public reads at `/v1/storage/public/<projectId>/<ws>/<bucket>/<key>`), Database Webhooks (`GET/POST /api/projects/<projectId>/webhooks`, HMAC signed via `X-Syncbase-Signature: t=<ms>,v1=<hex>`), Workspace Snapshots (`GET/POST /api/projects/<projectId>/workspaces/<ws>/snapshots`, `POST .../<snapId>/restore`), and Workspace Cloning (`POST /api/projects/<projectId>/workspaces/<ws>/clone`) from the console or API.
