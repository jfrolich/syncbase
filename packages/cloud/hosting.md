# Hosting an app on Syncbase Cloud

A project can host the app that uses its data: a folder of files, such as a landing page or a web app, server code, or both at one address. Server code is a [Worker](https://developers.cloudflare.com/workers/) and can have [Durable Objects](https://developers.cloudflare.com/durable-objects/), so what you know of those holds here, except for what [differs](#what-differs).

## Deploy

Save this as `syncbase.json`:

```json
{
  "url": "https://the.address.of.this.guide",
  "name": "acme",
  "site": "site",
  "server": { "main": "src/server.ts", "objects": { "ROOM": "Room" }, "compatibilityDate": "2026-12-07" }
}
```

```sh
export SYNCBASE_SECRET_KEY=sb_sec_...       # a key with projects:read and projects:write
bunx @syncbase/cli secrets import .env      # or: secrets set API_KEY < key.txt
bunx @syncbase/cli deploy
```

The CLI bundles `main` with everything it imports, uploads the files Syncbase Cloud doesn't have yet, and prints the address: `https://<name>.<hosting domain>`, or the project ID in place of a name. Leave out `site` or `server` if you have only one of them.

- **The code is started once before it goes live.** If it throws, doesn't parse or lacks a class that `objects` names, the deployment is refused with the reason, and the app stays as it was.
- **A deployment is live within seconds.** Objects that are at work get up to five seconds to finish, then start again with the new code and their stored data. New secrets restart them in the same way.
- **The last 20 deployments are kept.** Go back to one on the Hosting page, or with `POST /api/projects/<projectId>/hosting/deployments/<id>/activate`. It brings back files and code, not stored data.

## Files

A file is served at its path. `/about` also finds `about.html` or `about/index.html`. Files go before server code, and what is no file goes to the server. Without a server, `404.html` answers with status 404, or `index.html` with status 200 when `"spa": true`. Files whose name starts with a dot are not uploaded, except in `.well-known`.

Browsers ask each time whether a file changed. Name folders whose file names change with their content in `"immutable": ["assets/"]` to have those kept for a year.

## Server code

```ts
import { DurableObject } from "cloudflare:workers";

export class Room extends DurableObject {
  async say(text: string) {
    this.ctx.storage.sql.exec("CREATE TABLE IF NOT EXISTS said (text TEXT)");
    this.ctx.storage.sql.exec("INSERT INTO said VALUES (?)", text);
    await this.ctx.storage.setAlarm(Date.now() + 60_000);
  }
  async alarm() { /* a minute later */ }
}
export default {
  async fetch(request: Request, env: Env) {
    await env.ROOM.getByName("lobby").say("hello");
    return new Response("said");
  },
};
```

`env` holds the project's secrets as text, and a namespace for each entry of `objects`: the binding, and the class your code exports. An object's data belongs to its binding and name, so you can rename the class.

To use the project's data, give the server a server key and the address of this Syncbase Cloud as secrets, and call the API as any other server does. A [webhook](integration.md#webhooks) can point at the app's own address, and brings the changes people make to it.

`console` output and uncaught errors are in the project's logs under `app`. A visitor sees only that the app ran into a problem.

### What differs

- `fetch` of the default export is the only entry point. Use an alarm in place of a cron trigger, and a WebSocket or `fetch` to an object as usual.
- `env` has no other bindings, such as KV, R2 or queues. Store files in the project's Blob Storage.
- An alarm that fails is tried again after 2 seconds, then after twice as long each time up to an hour, until it succeeds. Cloudflare gives up after six times.
- The ID of an object is `n:` and its name, or `u:` and a random part for `newUniqueId()`. Object placement can't be chosen: `jurisdiction` and `locationHint` are not there.

## Your own domain

```sh
bunx @syncbase/cli domains add www.example.com
```

Create the two DNS records it prints, then run `domains verify www.example.com`. The TXT record proves that the domain is yours. Whoever controls its DNS decides which project it belongs to, also when another project had it before. For a domain without a subdomain, use a DNS service that takes a CNAME (or ALIAS) there.

## Limits

| Limit | Value |
| --- | --- |
| Files in a deployment | 5,000, each up to 25 MB |
| Server code | 10 MB, 500 modules |
| Processor time | 30 seconds per request or alarm |
| Data of one object | 10 GB |
| Secrets | 100, each up to 8,192 characters |
| Domains | 20 |

## API

Paths are under `/api/projects/<projectId>/hosting`, with a key that has `projects:read` to read and `projects:write` to change.

| Path | Method and body | Response |
| --- | --- | --- |
| `` | GET, PATCH `{name}` | The address, deployments, names of secrets, and domains with the DNS records they need |
| `/deployments` | POST `{files?, spa?, server?}` | `{deployment, url}`, or `{missing}` with the hashes to upload first. Nothing changes then |
| `/files/<sha256>` | PUT the file | `{ok:true}` |
| `/deployments/<id>/activate` | POST | `{deployment, url}` |
| `/secrets` | PATCH `{NAME: "value"}`, or `null` to remove one | `{secrets}`, their names |
| `/domains` | POST `{host}` | `{domain}` |
| `/domains/<host>/verify`, `/domains/<host>` | POST, DELETE | `{domain}`, `{ok:true}` |

`files` maps a path to `{hash, type, immutable?}`. `server` is `{main, modules, objects?, compatibilityDate, compatibilityFlags?}`, where `modules` maps the names of `.js`, `.mjs`, `.json`, `.txt` and `.wasm` modules to their hashes.
