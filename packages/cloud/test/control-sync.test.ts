import { expect, test } from "bun:test";
import { diffControlRows } from "../src/server/control-sync.ts";
import { CONTROL_SCHEMA, controlRowsToState, controlSnapshotToRows, type ControlSnapshotPayload } from "../src/shared/control-schema.ts";
import { parseSchema } from "../src/shared/schema.ts";

const schema = parseSchema({ models: { Note: { fields: [{ name: "text", fieldType: "string" }] } } });
const snapshot: ControlSnapshotPayload = {
  project: { id: "p", name: "Test", paused: false, schemaVersion: 7, configVersion: 9, fanoutShards: 2, createdAt: 1 },
  controlRevision: 42, schema, schemaVersion: 7, partitions: { strategy: "hash", shardCount: 4 },
  schemaVersions: [{ version: 7, createdAt: 2, schema, diff: [{ kind: "add", path: "Note", breaking: false }] }],
  authConfig: { builtinEnabled: true, tokenTtlSeconds: 900, issuer: "issuer", audience: "audience",
    jwksUrl: "https://example.org/keys", claimMap: { roles: "custom.roles" } },
  policies: { Note: { enforceSyncGroups: true, rules: { put: { type: "requireRole", role: "editor" } } } },
  workspaces: [{ id: "w", name: "West", paused: true, warmReader: false, createdAt: 3 }],
  webhooks: [{ id: "h", url: "https://example.org/hook", models: ["Note"], enabled: true, events: ["put"], createdAt: 4 }],
  deliveries: [{ id: "d", webhookId: "h", event: "put", model: "Note", workspaceId: "w", status: 503, ok: false, durationMs: 16, error: "HTTP 503", createdAt: 5 }],
  buckets: [{ name: "photos", public: false, allowedMimeTypes: ["image/png"], maxFileSizeBytes: 4096, createdAt: 6 }],
  snapshots: [{ id: "s", workspaceId: "w", label: "Backup", schemaVersion: 7, rows: 3, sizeBytes: 143, createdAt: 7 }],
  users: [{ id: "u", email: "a@example.org", name: "Alice", disabled: false, createdAt: 8,
    memberships: [{ workspaceId: "w", roles: ["editor"], syncGroups: ["blue"] }] }],
  keys: [{ id: "k", name: "Job", kind: "scoped", scopes: ["projects:read"], preview: "sb_sec_…123456", createdAt: 9, lastUsedAt: null }],
  logs: [{ id: "l", timestamp: 10, category: "webhook", level: "warn", workspaceId: "w", status: 503, durationMs: 16, message: "Webhook put Note" }],
};

test("all eleven instant models round-trip independently of row order", () => {
  const rows = controlSnapshotToRows(snapshot);
  expect(rows).toHaveLength(11);
  expect(rows.map<string>(r => r.model).sort()).toEqual(Object.keys(CONTROL_SCHEMA.models).sort());
  for (const row of rows) {
    const model = CONTROL_SCHEMA.models[row.model]!;
    expect(model.loadStrategy).toBe("instant");
    expect(Object.keys(row.fields).sort()).toEqual(model.fields.map(f => f.name).sort());
    for (const field of model.fields) expect<string>(typeof Reflect.get(row.fields, field.name)).toBe(field.fieldType);
  }
  expect(controlRowsToState(rows.reverse())).toEqual(snapshot);
  expect(controlRowsToState([])).toBeUndefined();
});

test("runtime credentials, previews, delivery bodies and sessions cannot enter control sync", () => {
  const dirty = {
    ...snapshot, signingSecret: "private-signing-key", previous: { secret: "old-signing-key" },
    authConfig: { ...snapshot.authConfig, signingSecret: "auth-signing-key", jwksUrl: "https://example.org/keys?token=jwks-token" },
    webhooks: [{ ...snapshot.webhooks[0]!, secret: "whsec_dontcopy", headers: { authorization: "Bearer header-token" }, url: "https://example.org/hook?token=webhook-token" }],
    deliveries: [{ ...snapshot.deliveries[0]!, requestPreview: "private-request", responsePreview: "private-response" }],
    keys: [{ ...snapshot.keys[0]!, digest: "key-digest", token: "sb_sec_plaintext", preview: "sb_pub_p_unmasked" }],
    users: [{ ...snapshot.users[0]!, passwordHash: "pbkdf2-hash", session: { token: "user-session" } }],
    sessions: [{ token: "developer-session" }],
  };
  const wire = JSON.stringify([CONTROL_SCHEMA, controlSnapshotToRows(dirty)]);
  for (const secret of ["private-signing-key", "old-signing-key", "auth-signing-key", "jwks-token", "whsec_dontcopy", "header-token",
    "webhook-token", "private-request", "private-response", "key-digest", "sb_sec_plaintext", "sb_pub_p_unmasked", "pbkdf2-hash",
    "user-session", "developer-session", "signingSecret", "passwordHash", "digest"]) expect(wire).not.toContain(secret);
});

test("projection puts only changed rows, removes stale rows and advances the revision last", () => {
  const before = controlSnapshotToRows(snapshot);
  expect(diffControlRows(before, structuredClone(before).reverse())).toEqual([]);
  const after = controlSnapshotToRows({ ...snapshot, controlRevision: 43, buckets: [], workspaces: [{ ...snapshot.workspaces[0]!, name: "East" }] });
  expect(diffControlRows(before, after).map(({ op, model, id }) => [op, model, id])).toEqual([
    ["put", "ControlWorkspace", "w"], ["delete", "ControlBucket", "photos"], ["put", "ControlProject", "p"],
  ]);
});
