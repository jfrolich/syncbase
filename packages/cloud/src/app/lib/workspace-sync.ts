import {
  createInProcessHost, fromWireCursor, isRowDeleted, modelSubscriptionHash, rowIdError, SharedPortClient, WebSocketSyncTransport,
  type ConnectionState, type LiveHostClient, type MutationOp, type QueryResult, type QuerySpec, type RowState,
  type RustWasmModule, type SchemaDescriptor, type SyncTransport, type WireQueryCursor,
} from "@syncbase/client";
import { useEffect, useMemo, useState } from "react";
import { api, CloudApiError } from "../api.ts";

interface Workspace {
  projectId: string;
  workspaceId: string;
  schema: SchemaDescriptor;
  schemaVersion: number;
  impersonateUserId: string;
  syncGroups?: string[];
}

interface Status {
  connection: ConnectionState;
  headSeq: number;
  syncError: string | null;
}

type Transport = SyncTransport & Required<Pick<SyncTransport, "remoteQuery">>;

let wasm: Promise<RustWasmModule> | undefined;
function loadWasm() {
  // A second identity can open while the first one's Wasm is still loading.
  return wasm ??= import("@syncbase/wasm").then(async m => await m.loadSyncbaseWasm() as unknown as RustWasmModule)
    .catch(error => { wasm = undefined; throw error; });
}

function bytes(value: unknown) {
  if (value && typeof value === "object" && "__u8" in value && Array.isArray(value.__u8)) return new Uint8Array(value.__u8);
  throw Error("Invalid byte array");
}

export function openReplica(config: Pick<Workspace, "schema" | "schemaVersion" | "impersonateUserId" | "syncGroups">,
  transport: Transport, status: (value: Status) => void) {
  const { schema, schemaVersion, impersonateUserId } = config;
  const replica = createInProcessHost({
    schema, schemaVersion, transport, loadWasm,
    opfsOptions: { getOpfsRoot: async () => null },
  });
  const client = replica.connectClient();
  const port = new SharedPortClient({ port: client.port });
  port.beforePost = () => client.flush();
  const clientId = crypto.randomUUID();
  let closed = false;
  let connected = false;
  const stopStatus = port.onSyncStatus(s => {
    if (s.connection === "connected") connected = true;
    status({ connection: connected || s.error ? s.connection : "connecting", headSeq: s.headSeq, syncError: s.upgradeRequired?.reason ?? s.error });
  });
  async function connect() {
    // The host subscribes to instant models. Paged models also need deltas, including confirmations.
    const paged = Object.values(schema.models).filter(m => m.loadStrategy !== "instant");
    await port.updateSubscriptions(paged.map(m => modelSubscriptionHash(m.name)));
    if (closed) return;
    await port.sync({ kind: "connect", params: { clientId, userId: impersonateUserId || "server", syncGroups: config.syncGroups ?? [], schemaVersion } });
    // The gateway starts streaming at upgrade, so catch up across the bootstrap/upgrade gap.
    if (!closed) replica.host.sync.onReconnect();
  }
  void connect().catch(error => {
    if (!closed) status({ connection: "disconnected", headSeq: 0, syncError: error instanceof Error ? error.message : String(error) });
  });
  function close() {
    closed = true;
    stopStatus();
    client.dispose();
    port.disconnect();
    replica.host.dispose();
  }
  return { client, clientId, close, connected: () => !closed && replica.host.connectionState === "connected" };
}

export function openWorkspace(config: Workspace, transport: Transport, status: (value: Status) => void) {
  const { schema, projectId, workspaceId, impersonateUserId } = config;
  const replica = openReplica(config, transport, status);
  const { client, clientId } = replica;
  const pending = new Map<number, (error?: string) => void>();
  // A local acknowledgment only means the optimistic view changed. Wait for the server verdict.
  const stopWrites = client.onUpdate(({ confirmed }, { rejects }) => {
    for (const seq of confirmed ?? []) {
      pending.get(seq)?.();
      pending.delete(seq);
    }
    for (const { localSeq, error } of rejects) {
      pending.get(localSeq)?.(error);
      pending.delete(localSeq);
    }
  });

  async function mutate(ops: MutationOp[]) {
    const errors = new Set<string>();
    // Import and the hex input use the JSON representation. The live engine needs real bytes.
    for (const op of ops) {
      const invalid = rowIdError(op.id);
      if (invalid) throw Error(invalid);
      if (op.op !== "put" && op.op !== "patch") continue;
      for (const field of schema.models[op.model]?.fields ?? []) {
        const value = op.fields[field.name];
        if (field.fieldType === "bytes" && value != null && !(value instanceof Uint8Array)) op.fields[field.name] = bytes(value);
      }
    }
    for (let i = 0; i < ops.length; i += 100) {
      if (!replica.connected()) throw Error("Reconnect before editing this workspace.");
      const results = await Promise.all(ops.slice(i, i + 100).map(op => new Promise<string | undefined>(resolve => {
        const seq = client.mutate(op, { clientEventId: crypto.randomUUID() });
        pending.set(seq, resolve);
      })));
      for (const result of results) if (result) errors.add(result);
    }
    if (errors.size) throw Error([...errors].join("; "));
  }

  async function readRow(model: string, id: string) {
    // The legacy row endpoint is trusted. Preview must also scope ID lookups and duplicate checks.
    if (impersonateUserId) {
      const result = await transport.remoteQuery({ model, filter: { type: "eq", field: "_id", value: id }, limit: 1 });
      return result.hits[0]?.row;
    }
    try {
      const { row } = await api.row(projectId, workspaceId, model, id);
      for (const entry of Object.values(row.fields)) {
        if (entry.kind !== "crdt") continue;
        entry.value.checkpoint = bytes(entry.value.checkpoint);
        for (const update of entry.value.updates) update.bytes = bytes(update.bytes);
      }
      return isRowDeleted(row) ? undefined : row;
    } catch (e) {
      if (e instanceof CloudApiError && e.status === 404) return undefined;
      throw e;
    }
  }

  function close() {
    stopWrites();
    for (const resolve of pending.values()) resolve("Workspace session closed");
    pending.clear();
    replica.close();
  }
  return { client, clientId, transport, schema, mutate, readRow, close };
}
export type WorkspaceSession = ReturnType<typeof openWorkspace>;

export function useWorkspaceSync({ projectId, workspaceId, schema, schemaVersion, impersonateUserId, syncGroups }: Workspace, enabled: boolean) {
  const config = useMemo(() => ({ projectId, workspaceId, schema, schemaVersion, impersonateUserId, syncGroups }),
    [projectId, workspaceId, schema, schemaVersion, impersonateUserId, syncGroups, enabled]);
  const [state, setState] = useState<Status & { config: Workspace; session?: WorkspaceSession }>();
  useEffect(() => {
    if (!enabled) { setState(undefined); return; }
    const preview = impersonateUserId ? `/as/${encodeURIComponent(impersonateUserId)}` : "";
    const baseUrl = `${location.origin}/api/projects/${projectId}/workspaces/${encodeURIComponent(workspaceId)}${preview}`;
    const transport = new WebSocketSyncTransport({ baseUrl, schemaVersion, autoReconnect: true });
    // A remote page fetched before the first upgrade could miss a change while opening the socket.
    let ready = false;
    const session = openWorkspace(config, transport, status => {
      ready ||= status.connection === "connected";
      setState({ ...status, config, session: ready ? session : undefined });
    });
    return session.close;
  }, [config, enabled]);
  // Never render the previous identity's replica while React is switching effects.
  return enabled && state?.config === config ? state : {
    connection: "connecting" as const, headSeq: 0, syncError: null, session: undefined,
  };
}

function watchRemote<T>(transport: Transport, model: string, load: () => Promise<T>, publish: (value: T) => void,
  fail: (error: unknown) => void, id?: string) {
  let version = 0;
  let timer: ReturnType<typeof setTimeout> | undefined;
  function refresh() {
    const request = ++version;
    void load().then(value => { if (request === version) publish(value); }, error => { if (request === version) fail(error); });
  }
  function schedule() {
    if (id) return refresh();
    clearTimeout(timer);
    timer = setTimeout(refresh, 150);
  }
  const matches = (key: { model: string; id: string }) => key.model === model && (!id || key.id === id);
  const batch = transport.onServerBatch(b => {
    if (b.events.some(({ op }) => matches(op) || (op.op === "batch" && op.ops.some(matches))) || b.evictedKeys?.some(matches)) schedule();
  });
  const evict = transport.onEvict?.(keys => { if (keys.some(matches)) schedule(); });
  const reconnect = transport.onReconnect?.(refresh);
  refresh();
  return () => { version++; clearTimeout(timer); batch(); evict?.(); reconnect?.(); };
}

function localPage(client: LiveHostClient, model: string, sub: number): QueryResult | undefined {
  const page = client.result(sub);
  if (!page) return;
  if (page.error) throw Error(page.error);
  const hits = (page.ids ?? []).map(id => {
    const row = client.row(model, id)!;
    const fields = Object.fromEntries(Object.entries(row.fields).flatMap(([name, entry]) =>
      entry.kind === "scalar" ? [[name, entry.value]] : []));
    return { id, row, fields };
  });
  return { hits, total: page.total, hasNext: !!page.hasNext, nextCursor: page.nextCursor ? fromWireCursor(page.nextCursor as WireQueryCursor) : undefined };
}

export function useWorkspaceQuery(session: WorkspaceSession | undefined, query: () => QuerySpec) {
  const [state, set] = useState<{ data?: QueryResult; error?: unknown; server: boolean }>({ server: false });
  const [revision, bump] = useState(0);
  useEffect(() => {
    set({ server: false });
    if (!session) return;
    const { client, schema, transport } = session;
    let spec: QuerySpec;
    try { spec = query(); } catch (error) { set({ server: false, error }); return; }
    const { model } = spec;
    const remote = () => {
      set({ server: true });
      return watchRemote(transport, model, () => transport.remoteQuery(spec),
        data => set({ data, server: true }), error => set({ error, server: true }));
    };
    if (spec.after || schema.models[model]?.loadStrategy !== "instant") return remote();
    const count = client.subscribe({ mode: "count", spec: { model } });
    let rows: number | undefined;
    let stopRemote: (() => void) | undefined;
    const stop = client.onUpdate((_, event) => {
      if (event.more) return;
      const size = client.result(count);
      if (size?.error) return set({ error: size.error, server: false });
      if (!size) return;
      if ((size.count ?? 0) > 2000) {
        if (rows !== undefined) client.unsubscribe(rows);
        rows = undefined;
        stopRemote ??= remote();
      } else {
        stopRemote?.();
        stopRemote = undefined;
        rows ??= client.subscribe({ mode: "rows", spec });
        try {
          const data = localPage(client, model, rows);
          if (data) set({ data, server: false });
        } catch (error) { set({ error, server: false }); }
      }
    });
    return () => {
      stop();
      stopRemote?.();
      client.unsubscribe(count);
      if (rows !== undefined) client.unsubscribe(rows);
    };
  }, [session, query, revision]);
  return { ...state, loading: !state.data && !state.error, reload: () => bump(n => n + 1) };
}

export function useWorkspaceRow(session: WorkspaceSession, model: string, id?: string) {
  const [row, setRow] = useState<RowState | null>();
  const [error, setError] = useState<unknown>();
  const [refreshing, setRefreshing] = useState(false);
  const [revision, bump] = useState(0);
  useEffect(() => {
    setError(undefined);
    if (!id) return;
    const { client, transport, schema } = session;
    if (schema.models[model]?.loadStrategy !== "instant") {
      // A second PN increment based on the same replica state would merge as a duplicate.
      return watchRemote(transport, model, () => {
        setRefreshing(true);
        return session.readRow(model, id);
      }, value => {
        setRefreshing(false);
        setError(undefined);
        setRow(value ?? null);
      }, setError, id);
    }
    const sub = client.subscribe({ mode: "get", spec: { model }, ids: [id] });
    const stop = client.onUpdate((_, event) => {
      const result = client.result(sub);
      if (event.more || !result) return;
      if (result.error) return setError(result.error);
      const value = client.row(model, id);
      setRow(value && !isRowDeleted(value) ? value : null);
    });
    return () => { stop(); client.unsubscribe(sub); };
  }, [session, model, id, revision]);
  return { data: id ? row : null, refreshing, error: error ?? (id && row === null ? "Row deleted or no longer visible." : null), reload: () => bump(n => n + 1) };
}
