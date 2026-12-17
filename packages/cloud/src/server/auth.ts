import { signSyncbaseToken, verifySyncbaseToken, type SyncbaseJwtClaims } from "@syncbase/cf";
import { z } from "zod";
import { label, workspaceId } from "../shared/schema.ts";
import type { JwksConfig, TokenRequest, TokenResponse } from "../shared/types.ts";
import { id } from "./http.ts";
import type { Runtime } from "./platform.ts";

const encoder = new TextEncoder();
const hex = (buffer: ArrayBuffer) => Array.from(new Uint8Array(buffer), n => n.toString(16).padStart(2, "0")).join("");
export async function digest(value: string) {
  return hex(await crypto.subtle.digest("SHA-256", encoder.encode(value)));
}
export async function passwordHash(password: string, salt = id()) {
  let input = encoder.encode(password);
  for (let round = 0; round < 6; round++) {
    const key = await crypto.subtle.importKey("raw", input, "PBKDF2", false, ["deriveBits"]);
    input = new Uint8Array(await crypto.subtle.deriveBits({ name: "PBKDF2", salt: encoder.encode(`${salt}:${round}`), iterations: 100_000, hash: "SHA-256" }, key, 256));
  }
  return { salt, hash: hex(input.buffer) };
}
export type Password = Awaited<ReturnType<typeof passwordHash>>;
export async function matches(password: string, stored?: Password) {
  const result = await passwordHash(password, stored?.salt);
  if (!stored) return false;
  let diff = 0;
  for (let i = 0; i < result.hash.length; i++) diff |= result.hash.charCodeAt(i) ^ stored.hash.charCodeAt(i);
  return diff === 0;
}

const groups = z.array(label).max(256);
export const membership = z.object({ workspaceId, roles: groups.default([]), syncGroups: groups.default([]) });
export const mintRequest = membership.extend({ userId: label, expiresInSeconds: z.int().min(1).max(86400).optional() });
export const authConfig = z.strictObject({
  builtIn: z.boolean(), signup: z.boolean(), tokenTtlSeconds: z.int().min(60).max(86400),
  jwks: z.strictObject({
    url: z.url({ protocol: /^https$/, hostname: z.regexes.domain }), issuer: z.string().min(1), audience: label,
    claims: z.partialRecord(z.enum(["userId", "workspaceId", "roles", "syncGroups"]), label).optional(),
  }).nullable(),
});
type Claims = SyncbaseJwtClaims & { sid?: string; exp: number };
export async function mint(runtime: Runtime, input: TokenRequest, sid?: string): Promise<TokenResponse> {
  const exp = Math.floor(Date.now() / 1000) + (input.expiresInSeconds ?? runtime.auth.tokenTtlSeconds);
  const claims: Claims = { sub: input.userId, workspaceId: input.workspaceId, syncGroups: input.syncGroups, roles: input.roles, exp, sid };
  return { token: await signSyncbaseToken(claims, runtime.signingSecret), expiresAt: exp * 1000 };
}

const keySets = new Map<string, { until: number; keys: (JsonWebKey & { kid: string })[] }>();
function decode(part: string) {
  return Uint8Array.from(atob(part.replaceAll("-", "+").replaceAll("_", "/")), c => c.charCodeAt(0));
}
function claim(body: Record<string, unknown>, path: string) {
  let value: unknown = body;
  for (const k of path.split(".")) {
    if (!value || typeof value !== "object" || !Object.hasOwn(value, k)) return;
    value = (value as Record<string, unknown>)[k];
  }
  return value;
}
async function verifyOidc(token: string, config: JwksConfig, now: number, load: typeof fetch) {
  const [head, payload, signature, ...extra] = token.split(".");
  if (!head || !payload || !signature || extra.length) return null;
  const { alg, kid } = JSON.parse(new TextDecoder().decode(decode(head)));
  if ((alg !== "RS256" && alg !== "ES256") || typeof kid !== "string") return null;
  const body = JSON.parse(new TextDecoder().decode(decode(payload)));
  if (body.iss !== config.issuer || !(Array.isArray(body.aud) ? body.aud : [body.aud]).includes(config.audience)) return null;
  if (body.nbf !== undefined && (!Number.isFinite(body.nbf) || body.nbf > now)) return null;
  let set = keySets.get(config.url);
  if (!set || set.until <= now) {
    const res = await load(config.url, { redirect: "error", signal: AbortSignal.timeout(4000) });
    if (!res.ok) return null;
    const { keys } = await res.json() as { keys: (JsonWebKey & { kid: string })[] };
    if (!Array.isArray(keys) || keys.length > 100) return null;
    set = { keys, until: now + 300 };
    if (keySets.size >= 128) keySets.delete(keySets.keys().next().value!);
    keySets.set(config.url, set);
  }
  const jwk = set.keys.find(k => k.kid === kid && (!k.use || k.use === "sig") && (!k.alg || k.alg === alg));
  if (!jwk || (alg === "ES256" ? jwk.kty !== "EC" || jwk.crv !== "P-256" : jwk.kty !== "RSA")) return null;
  const algorithm = alg === "ES256" ? { name: "ECDSA", namedCurve: "P-256", hash: "SHA-256" } : { name: "RSASSA-PKCS1-v1_5", hash: "SHA-256" };
  const key = await crypto.subtle.importKey("jwk", jwk, algorithm, false, ["verify"]);
  if (!await crypto.subtle.verify(algorithm, key, decode(signature), encoder.encode(`${head}.${payload}`))) return null;
  const map = config.claims;
  return { sub: claim(body, map?.userId ?? "sub"), workspaceId: claim(body, map?.workspaceId ?? "workspaceId"),
    roles: claim(body, map?.roles ?? "roles") ?? [], syncGroups: claim(body, map?.syncGroups ?? "syncGroups") ?? [], exp: body.exp };
}
const claimsSchema = membership.extend({ sub: label, exp: z.int(), sid: label.optional() });
export async function verifyToken(token: string, runtime: Pick<Runtime, "signingSecret" | "previous" | "auth">, now = Date.now(), load = fetch): Promise<Claims | null> {
  try {
    const seconds = Math.floor(now / 1000);
    let claims = await verifySyncbaseToken(token, runtime.signingSecret, seconds);
    if (!claims && runtime.previous && now < runtime.previous.until) claims = await verifySyncbaseToken(token, runtime.previous.secret, seconds);
    const parsed = claimsSchema.safeParse(claims ?? (runtime.auth.jwks && await verifyOidc(token, runtime.auth.jwks, seconds, load)));
    return parsed.success && parsed.data.exp > seconds ? parsed.data : null;
  } catch { return null; }
}
