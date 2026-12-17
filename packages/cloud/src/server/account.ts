import { DurableObject } from "cloudflare:workers";
import { z } from "zod";
import type { AccessToken, Account, Session } from "../shared/types.ts";
import { label } from "../shared/schema.ts";
import { digest, matches, passwordHash, type Password } from "./auth.ts";
import { disconnectControlReader } from "./control-sync.ts";
import { ApiFailure, check, credentials, found, id, ok, permit, requireAuth, respond, scope, secret } from "./http.ts";
import { Records, scopes, type Principal } from "./platform.ts";

type StoredSession = Omit<Session, "current"> & { digest: string };
const lifetime = 30 * 86400;
function cookie(value: string) {
  return `__Host-sb=${value}; Path=/; Max-Age=${value ? lifetime : 0}; Secure; HttpOnly; SameSite=Strict`;
}
export class AccountDO extends DurableObject {
  private db = new Records(this.ctx);
  authenticate(hash: string): Principal | null {
    const account = this.db.get<Account>("account");
    if (!account) return null;
    const session = this.db.get<StoredSession>(`session:${hash}`);
    if (session && session.expiresAt > Date.now()) return { accountId: account.id, sessionId: session.id, expiresAt: session.expiresAt, scopes };
    const pat = this.db.get<AccessToken>(`pat:${hash}`);
    if (!pat) return null;
    this.db.set(`pat:${hash}`, { ...pat, lastUsedAt: Date.now() });
    return { accountId: account.id, keyId: pat.id, scopes: pat.scopes };
  }
  projects() { return this.db.list<string>("project:"); }
  private disconnectReaders(credentialId: string) {
    this.ctx.waitUntil(Promise.all(this.projects().map(projectId => disconnectControlReader(this.env, projectId, credentialId))));
  }
  link(projectId: string, active: boolean) {
    if (active) this.db.set(`project:${projectId}`, projectId);
    else this.db.remove(`project:${projectId}`);
  }
  async handle(action: string, body: unknown, hash: string, target?: string) {
    return respond(async () => {
      if (action === "POST register" || action === "POST login") {
        const { email, password } = credentials.parse(body);
        const accountId = await digest(email);
        if (action === "POST register") {
          check(this.env.ALLOW_REGISTRATION === "true", 403, "Registration is currently closed");
          const stored = await passwordHash(password);
          check(!this.db.get("account"), 409, "Account already exists");
          this.db.set("account", { email, id: accountId, createdAt: Date.now() });
          this.db.set("password", stored);
        } else requireAuth(await matches(password, this.db.get<Password>("password")));
        const token = `${accountId}.${secret()}`;
        const key = await digest(token);
        this.db.set(`session:${key}`, { id: id(), digest: key, createdAt: Date.now(), expiresAt: Date.now() + lifetime * 1000 });
        return Response.json({ account: this.db.get("account") }, { headers: { "set-cookie": cookie(token) } });
      }
      const principal = this.authenticate(hash);
      requireAuth(principal);
      if (action === "GET me") return Response.json({ account: this.db.get("account") });
      permit(principal.sessionId);
      if (action === "POST logout") {
        this.db.remove(`session:${hash}`);
        this.disconnectReaders(principal.sessionId);
        return Response.json({ ok: true }, { headers: { "set-cookie": cookie("") } });
      }
      if (action === "GET sessions" || action === "DELETE sessions") {
        const sessions = this.db.list<StoredSession>("session:").filter(s => s.expiresAt > Date.now());
        if (action === "GET sessions") return Response.json({ sessions: sessions.map(({ digest, ...s }) => ({ ...s, current: digest === hash })) });
        const revoked = found(sessions.find(s => s.id === target));
        this.db.remove(`session:${revoked.digest}`);
        this.disconnectReaders(revoked.id);
        return ok();
      }
      if (action === "GET pats") return Response.json({ pats: this.db.list("pat:") });
      if (action === "POST pats") {
        const input = z.object({ name: label, scopes: z.array(scope).min(1) }).parse(body);
        const token = `sb_pat_${principal.accountId}_${secret()}`;
        const key = await digest(token);
        const pat: AccessToken = { ...input, id: id(), createdAt: Date.now(), lastUsedAt: null };
        this.db.set(`pat:${key}`, pat);
        this.db.set(`lookup:${pat.id}`, key);
        return Response.json({ pat, token });
      }
      if (action === "DELETE pats") {
        this.db.remove(`pat:${found(this.db.get<string>(`lookup:${target}`))}`);
        this.db.remove(`lookup:${target}`);
        this.disconnectReaders(found(target));
        return ok();
      }
      throw new ApiFailure(404, "Not found");
    });
  }
}
