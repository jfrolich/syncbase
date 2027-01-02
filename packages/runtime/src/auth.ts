import { validSyncGroups, type MutationOp, type RowState } from "@syncbase/client";
import { CLEARED_GROUPS, clearsSyncGroups } from "./commit-pipeline.ts";
import type { BeforeWriteHook, WriteHookContext } from "./sequencer.ts";
import type { AuthenticatedUser } from "./worker.ts";

export interface SyncbaseJwtClaims {
  sub: string;
  workspaceId: string;
  syncGroups: string[];
  roles?: string[];
  iat?: number;
  exp?: number;
}

const enc = new TextEncoder();
const dec = new TextDecoder();

function base64UrlEncode(bytes: Uint8Array): string {
  let bin = "";
  for (let i = 0; i < bytes.length; i++) bin += String.fromCharCode(bytes[i]!);
  return btoa(bin).replace(/\+/g, "-").replace(/\//g, "_").replace(/=+$/g, "");
}

function base64UrlDecode(str: string): Uint8Array<ArrayBuffer> {
  const padded = str.replace(/-/g, "+").replace(/_/g, "/") + "=".repeat((4 - (str.length % 4)) % 4);
  const bin = atob(padded);
  const buf = new ArrayBuffer(bin.length);
  const out = new Uint8Array(buf);
  for (let i = 0; i < bin.length; i++) out[i] = bin.charCodeAt(i);
  return out;
}

async function importHmacKey(secret: string): Promise<CryptoKey> {
  return crypto.subtle.importKey(
    "raw",
    enc.encode(secret),
    { name: "HMAC", hash: "SHA-256" },
    false,
    ["sign", "verify"],
  );
}

// Separate from JWT signing even when the server uses the same key. A file link
// is never a sync credential and carries no user identity or group grants.
function fileLinkInput(id: string, payload: string) {
  return enc.encode(`syncbase:file:get:v1:${id}:${payload}`);
}

export async function signFileLink(id: string, workspaceId: string, expiresAtMs: number, secret: string): Promise<string> {
  const payload = base64UrlEncode(enc.encode(JSON.stringify({ workspaceId, expiresAtMs })));
  const signature = await crypto.subtle.sign("HMAC", await importHmacKey(secret), fileLinkInput(id, payload));
  return `${payload}.${base64UrlEncode(new Uint8Array(signature))}`;
}

/** Return the workspace for this file only, until the expiry instant. */
export async function verifyFileLink(id: string, link: string, secret: string): Promise<string | null> {
  const parts = link.split(".");
  const [payload, signature] = parts;
  if (parts.length !== 2 || !payload || !signature || !/^[\w-]{43}$/.test(signature)) return null;
  const bytes = base64UrlDecode(signature);
  if (base64UrlEncode(bytes) !== signature) return null;
  const valid = await crypto.subtle.verify("HMAC", await importHmacKey(secret), bytes, fileLinkInput(id, payload));
  if (!valid) return null;
  const { workspaceId, expiresAtMs } = JSON.parse(dec.decode(base64UrlDecode(payload)));
  return expiresAtMs > Date.now() ? workspaceId : null;
}

/**
 * Mint an HS256 JWT using WebCrypto (works in Cloudflare Workers, Bun, Node, browsers).
 */
export async function signSyncbaseToken(
  claims: SyncbaseJwtClaims,
  secret: string,
  options?: { expiresInSeconds?: number },
): Promise<string> {
  const now = Math.floor(Date.now() / 1000);
  const payload: SyncbaseJwtClaims = {
    ...claims,
    iat: claims.iat ?? now,
    exp: claims.exp ?? (options?.expiresInSeconds ? now + options.expiresInSeconds : undefined),
  };
  const headerB64 = base64UrlEncode(enc.encode(JSON.stringify({ alg: "HS256", typ: "JWT" })));
  const payloadB64 = base64UrlEncode(enc.encode(JSON.stringify(payload)));
  const signingInput = `${headerB64}.${payloadB64}`;
  const key = await importHmacKey(secret);
  const sig = await crypto.subtle.sign("HMAC", key, enc.encode(signingInput));
  return `${signingInput}.${base64UrlEncode(new Uint8Array(sig))}`;
}

/**
 * Verify an HS256 Syncbase JWT using WebCrypto constant-time HMAC verification.
 * Returns `null` on invalid signature, malformed token, or expired `exp`.
 */
export async function verifySyncbaseToken(
  token: string,
  secret: string,
  nowSeconds = Math.floor(Date.now() / 1000),
): Promise<SyncbaseJwtClaims | null> {
  const parts = token.split(".");
  if (parts.length !== 3) return null;
  const [headerB64, payloadB64, sigB64] = parts as [string, string, string];
  try {
    const header = JSON.parse(dec.decode(base64UrlDecode(headerB64))) as { alg?: unknown } | null;
    if (!header || typeof header !== "object" || header.alg !== "HS256") return null;

    const key = await importHmacKey(secret);
    const sigBytes = base64UrlDecode(sigB64);
    const valid = await crypto.subtle.verify(
      "HMAC",
      key,
      sigBytes,
      enc.encode(`${headerB64}.${payloadB64}`),
    );
    if (!valid) return null;

    const claims = JSON.parse(dec.decode(base64UrlDecode(payloadB64))) as Record<string, unknown> | null;
    if (
      !claims ||
      typeof claims !== "object" ||
      typeof claims.sub !== "string" ||
      claims.sub.length === 0 ||
      typeof claims.workspaceId !== "string" ||
      claims.workspaceId.length === 0 ||
      !validSyncGroups(claims.syncGroups)
    ) {
      return null;
    }
    if (claims.exp !== undefined) {
      if (typeof claims.exp !== "number" || !Number.isFinite(claims.exp) || claims.exp < nowSeconds) {
        return null;
      }
    }
    if (claims.roles !== undefined) {
      if (!Array.isArray(claims.roles) || !claims.roles.every((r) => typeof r === "string")) {
        return null;
      }
    }
    return claims as unknown as SyncbaseJwtClaims;
  } catch {
    return null;
  }
}

/**
 * Whom a request says it is from: the `user` parameter, or else the header `x-user`, UTF-8 in which
 * every byte outside `!` to `~`, and `%`, is written `%XX`. `undefined`: it names nobody; `null`: the
 * header cannot be read.
 */
export function namedUser(request: Request): string | null | undefined {
  const param = new URL(request.url).searchParams.get("user");
  if (param !== null) return param;
  const header = request.headers.get("x-user");
  if (header === null) return undefined;
  if (!/^[ -~]*$/.test(header)) return null;
  try {
    return decodeURIComponent(header);
  } catch {
    return null;
  }
}

/**
 * The authenticated user, or `null` when a sync request names another one: the browser then holds the
 * data of someone else, and would show this user's rows to them or send their writes as this user's.
 */
export function asNamed(request: Request, user: AuthenticatedUser | null): AuthenticatedUser | null {
  const name = namedUser(request);
  return !user || user.allSyncGroups || name === undefined || name === user.userId ? user : null;
}

/**
 * Create a production `authenticate(request, env)` callback for `createSyncbaseWorker`
 * reading a Bearer token from `Authorization: Bearer <jwt>` or `?token=<jwt>` (for WebSockets).
 */
export function createJwtAuthenticator<TEnv>(options: {
  getSecret(env: TEnv): string;
  /** Optional hook to check live revocation or augment sync groups from a DB/KV. */
  resolveUser?(claims: SyncbaseJwtClaims, env: TEnv): Promise<AuthenticatedUser | null>;
}) {
  return async (request: Request, env: TEnv): Promise<AuthenticatedUser | null> => {
    const authHeader = request.headers.get("authorization");
    let token = authHeader?.startsWith("Bearer ") ? authHeader.slice(7).trim() : null;
    if (!token) {
      token = new URL(request.url).searchParams.get("token");
    }
    if (!token) return null;

    const claims = await verifySyncbaseToken(token, options.getSecret(env));
    if (!claims) return null;

    // `exp` is the last second in which `verifySyncbaseToken` takes the token.
    const expiresAt = claims.exp === undefined ? undefined : (Math.floor(claims.exp) + 1) * 1000;
    if (options.resolveUser) {
      const user = await options.resolveUser(claims, env);
      return user && { expiresAt, ...user };
    }
    return {
      expiresAt,
      workspaceId: claims.workspaceId,
      userId: claims.sub,
      syncGroups: claims.syncGroups,
    };
  };
}

export interface ModelWritePolicy {
  serverOnly?: boolean;
  serverOnlyFields?: readonly string[];
  beforeWrite?: BeforeWriteHook;
  allowPut?(ctx: WriteHookContext): boolean | string | Promise<boolean | string>;
  allowPatch?(ctx: WriteHookContext): boolean | string | Promise<boolean | string>;
  allowDelete?(ctx: WriteHookContext): boolean | string | Promise<boolean | string>;
  allowCrdt?(ctx: WriteHookContext): boolean | string | Promise<boolean | string>;
  allowCommand?(ctx: WriteHookContext): boolean | string | Promise<boolean | string>;
}

/**
 * Declarative row-level authorization hook for `WorkspaceSequencer`.
 * Automatically enforces sync-group membership on target rows AND on any newly
 * assigned `op.syncGroups`, then runs per-model ACL policies.
 */
export function createPolicyBeforeWriteHook(
  policies: Record<string, ModelWritePolicy>,
  options?: { enforceSyncGroups?: boolean },
): BeforeWriteHook {
  const enforceGroups = options?.enforceSyncGroups ?? true;

  return async (ctx) => {
    const policy = policies[ctx.op.model];
    const rewrite = await policy?.beforeWrite?.(ctx);
    if (rewrite && !rewrite.ok) return rewrite;
    if (rewrite?.op) {
      const { op } = rewrite;
      if (op.model !== ctx.op.model || op.id !== ctx.op.id || op.op !== ctx.op.op) return { ok: false, reason: "invalid hook target" };
      ctx = { ...ctx, op };
    }
    const { op, currentRow, userSyncGroups } = ctx;

    if (enforceGroups) {
      if (
        currentRow &&
        currentRow.syncGroups.length > 0 &&
        !currentRow.syncGroups.some((g) => userSyncGroups.has(g))
      ) {
        return { ok: false, reason: "forbidden: caller lacks sync-group access to existing row" };
      }
      const opGroups = getOpSyncGroups(op);
      if (opGroups.length > 0 && !opGroups.every((g) => userSyncGroups.has(g))) {
        return { ok: false, reason: "forbidden: caller cannot assign unauthorized sync groups" };
      }
      if (!ctx.allSyncGroups && currentRow && clearsSyncGroups(op, currentRow)) return { ok: false, reason: CLEARED_GROUPS };
    }

    if (!policy) return { ok: true };
    if (op.op !== "command" && policy.serverOnly) return { ok: false, reason: "forbidden: server-only model" };
    if (policy.serverOnlyFields?.some(field =>
      ("fields" in op && Object.hasOwn(op.fields, field)) || ("field" in op && op.field === field))) {
      return { ok: false, reason: "forbidden: server-only field" };
    }

    let verdict: boolean | string | undefined;
    switch (op.op) {
      case "put":
        verdict = await policy.allowPut?.(ctx);
        break;
      case "patch":
        verdict = await policy.allowPatch?.(ctx);
        break;
      case "delete":
        verdict = await policy.allowDelete?.(ctx);
        break;
      case "crdtUpdate":
      case "crdtCheckpoint":
        verdict = await policy.allowCrdt?.(ctx);
        break;
      case "command":
        verdict = await policy.allowCommand?.(ctx);
        break;
    }

    if (verdict === false) {
      return { ok: false, reason: `forbidden: policy denied ${op.op} on ${op.model}` };
    }
    if (typeof verdict === "string") {
      return { ok: false, reason: verdict };
    }
    return rewrite ?? { ok: true };
  };
}

function getOpSyncGroups(op: MutationOp): string[] {
  return "syncGroups" in op && Array.isArray(op.syncGroups) ? op.syncGroups : [];
}

/** Helper to read a scalar field from a `RowState` inside write policies. */
export function getScalarField<T = unknown>(row: RowState | null, field: string): T | undefined {
  const entry = row?.fields[field];
  return entry?.kind === "scalar" ? (entry.value as T) : undefined;
}
