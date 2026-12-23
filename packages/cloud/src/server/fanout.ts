import { DurableObject } from "cloudflare:workers";
import { WorkspaceFanout, responseJson, type CommitBatchEntry, type HibernatableWebSocket, type RowEviction } from "@syncbase/cf";
import { decodeWire, encodeWire, isSyncbaseBinary, type DeltaOptions } from "@syncbase/client";
import type { Connection, ServerBatch } from "../shared/types.ts";
import { check, found, id, permit } from "./http.ts";
import { Records, shardNames, type EngineConfig, type Identity } from "./platform.ts";
import { commit } from "./router.ts";
import { wasm } from "./storage.ts";
import { dispatchBatchWebhooks } from "./webhooks.ts";

type Socket = HibernatableWebSocket;
export interface Client extends Connection { identity: Identity; inspector?: boolean; binary?: boolean; readOnly?: boolean }
declare const WebSocketPair: new () => { 0: unknown; 1: Socket };

export class FanoutDO extends DurableObject {
  private db = new Records(this.ctx);
  private config = this.db.get<EngineConfig>("config");
  private fanout?: WorkspaceFanout;
  private clients = new WeakMap<Socket, Client>();
  private heads = new Map<string, number>();
  private complete = true;

  register(pid: string) { this.db.set(`partition:${pid}`, pid); }
  partitions() { return this.db.list<string>("partition:"); }
  locate(key: string, claim?: string): string | undefined {
    const row = `owner:${key}`;
    const previous = this.db.get<string>(row);
    if (!previous && claim) this.db.set(row, claim);
    return previous ?? claim;
  }
  configure(c: EngineConfig) {
    permit(!this.db.get("deleted"));
    if (this.config && this.config.version >= c.version) return;
    if (this.config?.schemaVersion !== c.schemaVersion) {
      this.fanout?.dispose();
      this.fanout = undefined;
      this.heads.clear();
      this.complete = true;
    }
    this.db.set("config", c);
    this.config = c;
  }
  private client(ws: Socket) {
    const cached = this.clients.get(ws);
    if (cached) return cached;
    const client = found(this.db.get<Client>(this.ctx.getTags(ws)[1]!));
    this.clients.set(ws, client);
    return client;
  }
  private live(tag: string) {
    return this.ctx.getWebSockets(tag).filter(ws => {
      if (this.client(ws).identity.expiresAt > Date.now()) return true;
      ws.close(4401, "Session expired");
      return false;
    });
  }
  private get() {
    const c = found(this.config);
    return this.fanout ??= new WorkspaceFanout({
      storage: this.ctx.storage, getWebSockets: () => this.live("sync"), waitUntil: p => this.ctx.waitUntil(p),
    }, {
      commitBatch: entry => commit(this.env, this.config!, [entry]),
      commitMultiUserBatch: entries => commit(this.env, this.config!, entries),
    }, { wasm: wasm(), schema: c.schema, schemaVersion: c.schemaVersion, adaptiveLingerMs: 2 });
  }
  async submit(c: EngineConfig, identity: Identity, entry: CommitBatchEntry, socket?: Socket): Promise<ServerBatch> {
    this.configure(c);
    check(Array.isArray(entry.mutations) && entry.mutations.length <= 500);
    const groups = new Set(entry.syncGroups);
    const mutations = entry.mutations.map(({ clientEventId, localSeq, op }) => {
      check(typeof clientEventId === "string" && clientEventId.length > 0 && clientEventId.length <= 256);
      if (identity.trusted && Array.isArray(op.syncGroups)) for (const g of op.syncGroups) groups.add(g);
      return { clientEventId, localSeq, op };
    });
    // Only a server merges writes. Every ID the request names gets an answer, and nothing commits.
    if (entry.mutations.some(m => m.coalescedClientEventIds?.length)) {
      const ids = new Set(entry.mutations.flatMap(m => [m.clientEventId, ...m.coalescedClientEventIds ?? []]));
      return { events: [], headSeq: 0, rejected: Array.from(ids, clientEventId => ({ clientEventId, reason: "coalescedClientEventIds is not accepted from a client: send each write on its own" })) };
    }
    // Authenticated role sets must stay separate even for two tokens for the same user.
    const batch = await this.get().submitMutations({ userId: JSON.stringify(identity), syncGroups: [...groups], mutations, clientSchemaVersion: entry.clientSchemaVersion }, socket);
    if (!identity.trusted) batch.events = batch.events.filter(e => !e.syncGroups?.length || e.syncGroups.some(g => groups.has(g)));
    return batch;
  }
  async broadcast(c: EngineConfig, batch: ServerBatch, hashes: Record<number, number[]>, evictions?: Record<number, RowEviction[]>) {
    this.configure(c);
    const pid = batch.partitionId ?? "";
    if (batch.events[0]?.seq !== (this.heads.get(pid) ?? 0) + 1) this.complete = false;
    this.heads.set(pid, batch.headSeq);
    for (const ws of this.live("tap")) {
      try { ws.send(responseJson({ type: "delta", workspaceId: c.workspaceId, batch })); }
      catch { ws.close(1011, "Stream interrupted"); }
    }
    await this.get().broadcastDelta(batch, hashes, evictions);
  }
  delta(after: number, groups: string[], opts: DeltaOptions) {
    if (!this.fanout || !this.complete) return { hit: false };
    return this.fanout.readDelta(after, groups, opts);
  }
  hot(groups: string[], model?: string) {
    if (!this.fanout || !this.complete || this.partitions().some(p => !this.heads.has(p))) return { warm: false, rows: [] };
    return this.fanout.readHotRows(groups, model);
  }
  listConnections(): Connection[] {
    return this.live("sync").map(ws => {
      const { userId, clientId, connectedAt, workspaceId, shard, syncGroups } = this.client(ws);
      return { userId, clientId, connectedAt, workspaceId, shard, syncGroups };
    });
  }
  async disconnect(uid?: string, removed: string[] = [], sid?: string) {
    if (uid && removed.length && this.config) await this.get().revokeSyncGroups(uid, removed);
    for (const ws of this.ctx.getWebSockets()) {
      const client = this.client(ws);
      if ((!uid || client.userId === uid) && (!sid || client.identity.sessionId === sid)) {
        client.identity.expiresAt = 0;
        ws.close(4401, "Access changed");
      }
    }
  }
  async erase() {
    await this.disconnect();
    this.config = undefined;
    this.fanout?.dispose();
    this.fanout = undefined;
    await this.ctx.storage.deleteAll();
    this.db = new Records(this.ctx);
    this.db.set("deleted", true);
  }
  async fetch(request: Request) {
    const client: Client = JSON.parse(decodeURIComponent(found(request.headers.get("x-connection"))));
    const pair = new WebSocketPair();
    const ws = pair[1];
    const key = `client:${id()}`;
    this.ctx.acceptWebSocket(ws, [client.inspector ? "tap" : "sync", key]);
    this.db.set(key, client);
    this.clients.set(ws, client);
    if (!client.inspector) this.get().acceptClient(ws, { clientId: client.clientId, syncGroups: client.syncGroups,
      allSyncGroups: client.identity.trusted, userId: client.userId, subscriptions: [] });
    const alarm = await this.ctx.storage.getAlarm();
    if (!alarm || alarm > client.identity.expiresAt) await this.ctx.storage.setAlarm(client.identity.expiresAt);
    return new Response(null, { status: 101, webSocket: pair[0] } as ResponseInit);
  }
  async alarm() {
    const expiry = Math.min(...[...this.live("sync"), ...this.live("tap")].map(ws => this.client(ws).identity.expiresAt));
    if (Number.isFinite(expiry)) await this.ctx.storage.setAlarm(expiry);
  }
  // Relay only accepted updates, with the authoritative row groups rather than
  // the sender's proposed groups. Never speculate through a denied write.
  private relay(sender: Socket, client: Client, batch: ServerBatch) {
    for (const { op, syncGroups } of batch.events) {
      if (op.op !== "crdtUpdate") continue;
      const frame = { model: op.model, id: op.id, field: op.field, update: op.update, syncGroups,
        clientId: client.clientId, userId: client.userId, timestampMs: Date.now() };
      for (const peer of this.live("sync")) {
        if (peer === sender) continue;
        const recipient = this.client(peer);
        if (syncGroups?.length && !syncGroups.some(g => recipient.syncGroups.includes(g))) continue;
        try {
          peer.send(recipient.binary ? encodeWire({ type: "crdtRelay", frame }) :
            JSON.stringify({ type: "crdtRelay", frame: { ...frame, update: Array.from(op.update) } }));
        } catch { peer.close(1011, "Stream interrupted"); }
      }
    }
  }
  /** Deliver an already-authenticated awareness frame relayed from a peer shard. */
  relayAwareness(frame: Record<string, unknown>, senderGroups: string[]) {
    const payload = Array.isArray(frame.payload) ? new Uint8Array(frame.payload as number[]) : frame.payload instanceof Uint8Array ? frame.payload : new Uint8Array();
    const binFrame = { ...frame, payload };
    const jsonFrame = { ...frame, payload: Array.from(payload) };
    let cachedBin: Uint8Array | undefined;
    let cachedJson: string | undefined;
    for (const peer of this.live("sync")) {
      const recipient = this.client(peer);
      if (senderGroups.length && recipient.syncGroups.length && !senderGroups.some(g => recipient.syncGroups.includes(g))) continue;
      try {
        if (recipient.binary) peer.send((cachedBin ??= encodeWire({ type: "awareness", frame: binFrame })));
        else peer.send((cachedJson ??= JSON.stringify({ type: "awareness", frame: jsonFrame })));
      } catch { peer.close(1011, "Stream interrupted"); }
    }
  }
  private fanoutAwareness(client: Client, frame: Record<string, unknown>) {
    const c = this.config;
    if (!c || c.fanoutShards <= 1) return;
    const peers = shardNames(c).filter(name => name.split(":").at(-1) !== client.shard);
    if (!peers.length) return;
    this.ctx.waitUntil(Promise.allSettled(peers.map(name => this.env.FANOUT.getByName(name).relayAwareness(frame, client.syncGroups))));
  }
  async webSocketMessage(ws: Socket, raw: string | ArrayBuffer) {
    try {
      const client = this.client(ws);
      if (client.inspector || client.identity.expiresAt <= Date.now()) return ws.close(4401, "Read only or expired");
      const bytes = typeof raw === "string" ? undefined : new Uint8Array(raw);
      const binary = bytes && isSyncbaseBinary(bytes);
      const message = binary ? decodeWire<{ type: string; mutations?: CommitBatchEntry["mutations"]; frame?: Record<string, unknown> }>(bytes) : JSON.parse(typeof raw === "string" ? raw : new TextDecoder().decode(raw));
      if (client.readOnly && message.type !== "hello" && message.type !== "subscribe") return ws.close(4403, "Read only");
      if (binary && !client.binary) {
        client.binary = true;
        this.db.set(this.ctx.getTags(ws)[1]!, client);
      }
      if (message.type === "awareness") {
        await this.get().onWebSocketMessage(ws, raw);
        const f = message.frame;
        if (f && typeof f === "object" && f.kind !== "gone" && (f.payload instanceof Uint8Array || Array.isArray(f.payload))) {
          const payload = f.payload instanceof Uint8Array ? Array.from(f.payload) : f.payload;
          this.fanoutAwareness(client, { ...f, payload, userId: client.userId, connectionId: client.clientId });
        }
        return;
      }
      if (message.type !== "mutate") return await this.get().onWebSocketMessage(ws, raw);
      const config = found(this.config);
      const batch = await this.submit(config, client.identity, { userId: client.userId, syncGroups: client.syncGroups, mutations: message.mutations ?? [] }, ws);
      if (config.hasWebhooks && batch.events.length) {
        const control = this.env.PROJECT.getByName(config.projectId);
        this.ctx.waitUntil(control.listWebhooks().then(list => dispatchBatchWebhooks(list, config.projectId, config.workspaceId, batch,
          delivery => control.recordWebhookDelivery(delivery))));
      }
      this.relay(ws, client, batch);
      if (batch.rejected.length || batch.ackedClientEventIds?.length) {
        const frame = { type: "delta", batch: { events: [], headSeq: 0, rejected: batch.rejected, ackedClientEventIds: batch.ackedClientEventIds } };
        ws.send(client.binary ? encodeWire(frame) : JSON.stringify(frame));
      }
    } catch { ws.close(4400, "Unable to process message"); }
  }
  webSocketClose(ws: Socket) {
    const [tag, key] = this.ctx.getTags(ws);
    const client = key ? this.clients.get(ws) ?? this.db.get<Client>(key) : undefined;
    if (tag === "sync" && this.config) {
      this.get().onWebSocketClose(ws);
      if (client) this.fanoutAwareness(client, { kind: "gone", userId: client.userId, connectionId: client.clientId, payload: [] });
    }
    if (key) this.db.remove(key);
    this.clients.delete(ws);
    ws.close(1000, "Closed");
  }
  webSocketError(ws: Socket) { this.webSocketClose(ws); }
}
