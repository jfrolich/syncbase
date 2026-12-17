import { z } from "zod";
import { workspaceId } from "../shared/schema.ts";
import type { EndUser, Membership } from "../shared/types.ts";
import { digest, matches, membership, mint, passwordHash, type Password } from "./auth.ts";
import { ApiFailure, check, credentials, found, id, ok, permit, requireAuth, secret } from "./http.ts";
import type { DirectoryEntry, Records, Runtime } from "./platform.ts";

const memberships = z.array(membership).refine(ms => new Set(ms.map(m => m.workspaceId)).size === ms.length);
const update = credentials.partial().extend({ disabled: z.boolean().optional(), memberships: memberships.optional(), revokeSessions: z.boolean().optional() });
interface Login { id: string; uid: string; workspaceId: string; expiresAt: number; hash?: string }

export class Directory {
  constructor(private db: Records, private disconnect: (user: EndUser, next?: EndUser, sid?: string) => Promise<void>, private changed: () => void) {}
  private user(uid: string) { return this.db.get<EndUser>(`user:${uid}`); }
  get(uid: string) { return this.user(uid); }
  private validate(ms: Membership[]) {
    for (const m of ms) check(this.db.get(`ws:${m.workspaceId}`), 400, "Unknown workspace");
  }
  private async create(body: unknown, admin: boolean) {
    const { email, password } = credentials.parse(body);
    const ms = admin ? z.object({ memberships }).parse(body).memberships : [{ workspaceId: "default", roles: [], syncGroups: [] }];
    const hash = await passwordHash(password);
    this.validate(ms);
    check(!this.db.get(`email:${email}`), 409, "Email already registered");
    const user: EndUser = { id: id(), createdAt: Date.now(), email, memberships: ms, disabled: false };
    this.db.set(`email:${email}`, user.id);
    this.db.set(`password:${user.id}`, hash);
    this.db.set(`user:${user.id}`, user);
    this.changed();
    return user;
  }
  valid(sid: string, uid: string, ws: string) {
    const session = this.db.get<Login>(`login:${uid}:${sid}`);
    return !!session && session.expiresAt > Date.now() && session.workspaceId === ws;
  }
  private remove(session: Login) {
    this.db.remove(`login:${session.uid}:${session.id}`);
    if (session.hash) this.db.remove(`refresh:${session.hash}`);
  }
  revokeLogins() {
    for (const session of this.db.list<Login>("login:")) if (session.hash) this.remove(session);
  }
  private async issue(runtime: Runtime, uid: string, ws?: string, test = false) {
    const refreshToken = test ? undefined : secret();
    const hash = refreshToken && await digest(refreshToken);
    const user = this.user(uid);
    requireAuth(user && !user.disabled);
    const m = ws ? user.memberships.find(m => m.workspaceId === ws) : user.memberships[0];
    permit(m && this.db.get<DirectoryEntry>(`ws:${m.workspaceId}`)?.paused === false);
    const session: Login = { id: id(), uid, workspaceId: m.workspaceId, expiresAt: Date.now() + (test ? runtime.auth.tokenTtlSeconds : 2592000) * 1000, hash };
    this.db.set(`login:${uid}:${session.id}`, session);
    if (hash) this.db.set(`refresh:${hash}`, session);
    return Response.json({ ...await mint(runtime, { ...m, userId: uid }, session.id), refreshToken, user });
  }
  async public(runtime: Runtime, action: string, body: unknown) {
    permit(runtime.auth.builtIn && !runtime.project.paused);
    if (action === "refresh" || action === "logout") {
      const { refreshToken } = z.object({ refreshToken: z.string() }).parse(body);
      const session = this.db.get<Login>(`refresh:${await digest(refreshToken)}`);
      requireAuth(session && session.expiresAt > Date.now());
      this.remove(session);
      const user = found(this.user(session.uid));
      await this.disconnect(user, user, session.id);
      return action === "logout" ? ok() : this.issue(runtime, user.id, session.workspaceId);
    }
    if (action === "signup") {
      permit(runtime.auth.signup);
      return this.issue(runtime, (await this.create(body, false)).id);
    }
    if (action === "login") {
      const { email, password } = credentials.parse(body);
      const uid = this.db.get<string>(`email:${email}`);
      const stored = this.db.get<Password>(`password:${uid}`);
      requireAuth(await matches(password, stored) && uid && this.db.get<Password>(`password:${uid}`)?.hash === stored?.hash);
      return this.issue(runtime, uid, z.object({ workspaceId: workspaceId.optional() }).parse(body).workspaceId);
    }
    throw new ApiFailure(404, "Not found");
  }
  async admin(runtime: Runtime, method: string, uid: string | undefined, action: string | undefined, body: unknown) {
    if (!uid && method === "GET") return Response.json({ users: this.db.list("user:") });
    if (!uid && method === "POST") return Response.json({ user: await this.create(body, true) });
    check(uid, 404, "Not found");
    if (action === "token" && method === "POST") return this.issue(runtime, uid, z.object({ workspaceId: workspaceId.optional() }).parse(body).workspaceId, true);
    check(method === "PATCH" || method === "DELETE", 405, "Method not allowed");
    const patch = update.parse(body);
    const hash = patch.password ? await passwordHash(patch.password) : null;
    const previous = found(this.user(uid));
    let user: EndUser | undefined;
    if (method === "DELETE") {
      this.db.remove(`email:${previous.email}`);
      this.db.remove(`password:${uid}`);
      this.db.remove(`user:${uid}`);
    } else {
      user = { ...previous, email: patch.email ?? previous.email, disabled: patch.disabled ?? previous.disabled, memberships: patch.memberships ?? previous.memberships };
      this.validate(user.memberships);
      if (user.email !== previous.email) {
        check(!this.db.get(`email:${user.email}`), 409, "Email already registered");
        this.db.remove(`email:${previous.email}`);
        this.db.set(`email:${user.email}`, uid);
      }
      if (hash) this.db.set(`password:${uid}`, hash);
      this.db.set(`user:${uid}`, user);
    }
    this.changed();
    for (const session of this.db.list<Login>(`login:${uid}:`)) this.remove(session);
    await this.disconnect(previous, user);
    return user ? Response.json({ user }) : ok();
  }
}
