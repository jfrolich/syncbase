import { WebSocketSyncTransport, type ConnectionState } from "@syncbase/client";
import { createContext, useContext, useEffect, useReducer, useState, type ReactNode } from "react";
import {
  CONTROL_SCHEMA, CONTROL_SCHEMA_VERSION, controlRow, controlRowsToState, type ControlRow, type ControlSnapshotPayload,
} from "../../shared/control-schema.ts";
import { Status, useResource } from "./common.tsx";
import { openReplica } from "./workspace-sync.ts";

interface SyncStatus {
  connection: ConnectionState;
  headSeq: number;
}
type ControlSync = SyncStatus & Partial<ControlSnapshotPayload> & {
  ready: boolean;
  refreshVersion: number;
  refresh: () => void;
};
const initial: SyncStatus = { connection: "connecting", headSeq: 0 };
const Control = createContext<ControlSync>({ ...initial, ready: false, refreshVersion: 0, refresh: () => {} });
export const useControlSync = () => useContext(Control);

export function ControlSyncProvider({ projectId, children }: { projectId: string; children: ReactNode }) {
  const [status, setStatus] = useState(initial);
  const [state, setState] = useState<ControlSnapshotPayload>();
  const [refreshVersion, refresh] = useReducer(n => n + 1, 0);
  useEffect(() => {
    const transport = new WebSocketSyncTransport({
      baseUrl: `${location.origin}/api/projects/${projectId}/control`, schemaVersion: CONTROL_SCHEMA_VERSION, autoReconnect: true,
    });
    const { client, close } = openReplica({
      schema: CONTROL_SCHEMA, schemaVersion: CONTROL_SCHEMA_VERSION, impersonateUserId: "reader",
    }, transport, ({ connection, headSeq, syncError }) => {
      setStatus({ connection: syncError ? "disconnected" : connection, headSeq });
    });
    const subscriptions = Object.keys(CONTROL_SCHEMA.models).map(model => ({
      model, sub: client.subscribe({ mode: "rows", spec: { model } }),
    }));
    const stop = client.onUpdate((_, event) => {
      if (event.more) return;
      const rows: ControlRow[] = [];
      for (const { sub, model } of subscriptions) {
        const page = client.result(sub);
        if (!page || page.error) return;
        for (const id of page.ids ?? []) {
          const row = client.row(model, id);
          if (!row) return;
          rows.push(controlRow(model, row));
        }
      }
      const next = controlRowsToState(rows);
      if (!next) return;
      setState(previous => {
        if (previous?.controlRevision === next.controlRevision) return previous;
        // A new log entry must not reopen the Explorer's replica or refetch the overview.
        if (previous?.schemaVersion === next.schemaVersion) next.schema = previous.schema;
        if (previous?.project.configVersion === next.project.configVersion) {
          next.project = previous.project;
          next.partitions = previous.partitions;
          next.workspaces = previous.workspaces;
        }
        return next;
      });
    });
    return () => {
      stop();
      for (const { sub } of subscriptions) client.unsubscribe(sub);
      close();
    };
  }, [projectId]);
  const ready = status.connection === "connected" && state?.project.id === projectId;
  return (
    <Control.Provider value={{ ...(ready && state), ...status, ready, refreshVersion, refresh }}>
      {children}
    </Control.Provider>
  );
}

/** Retain the last good value while switching between local subscriptions and HTTP. */
export function useControlResource<T>(live: T | undefined, load: () => Promise<T>, deps: readonly unknown[] = []) {
  const { refreshVersion } = useControlSync();
  const resource = useResource(load, [refreshVersion, ...deps], live);
  const status = resource.data === undefined ? <Status error={resource.error} reload={resource.reload} /> : null;
  return { ...resource, status };
}
