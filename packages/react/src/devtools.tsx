import { useEffect, useState } from "react";
import type { StoreDiagnostics } from "@syncbase/client";
import { useSyncbase } from "./index.tsx";

export interface SyncbaseDevToolsProps {
  /** Initial expanded state (default: false — shows compact floating pill). */
  defaultOpen?: boolean;
}

/**
 * Floating React DevTools inspector for Syncbase stores.
 * Toggle with `Cmd+Shift+S` (or `Ctrl+Shift+S`) or click the bottom-right pill.
 * Inspects connection state, OPFS/IDB backend, `headSeq`, pending queue, active
 * subscriptions, sync groups, and hydrated model counts.
 */
/** Under this width the closed pill is only its status dot: it would cover an app's controls. */
const NARROW = "(max-width: 639px)";

function useNarrow(): boolean {
  const [narrow, setNarrow] = useState(() => typeof matchMedia === "function" && matchMedia(NARROW).matches);
  useEffect(() => {
    if (typeof matchMedia !== "function") return;
    const mq = matchMedia(NARROW);
    const on = () => setNarrow(mq.matches);
    on();
    mq.addEventListener?.("change", on);
    return () => mq.removeEventListener?.("change", on);
  }, []);
  return narrow;
}

export function SyncbaseDevTools({ defaultOpen = false }: SyncbaseDevToolsProps) {
  const store = useSyncbase();
  const [open, setOpen] = useState(defaultOpen);
  const narrow = useNarrow();
  const [diag, setDiag] = useState<StoreDiagnostics>(() => store.getDiagnostics());
  const [flash, setFlash] = useState<string>("");

  useEffect(() => {
    const onKey = (e: KeyboardEvent) => {
      if ((e.metaKey || e.ctrlKey) && e.shiftKey && e.key.toLowerCase() === "s") {
        e.preventDefault();
        setOpen((v) => !v);
      }
    };
    window.addEventListener("keydown", onKey);
    return () => window.removeEventListener("keydown", onKey);
  }, []);

  useEffect(() => {
    const tick = () => setDiag(store.getDiagnostics());
    tick();
    const id = setInterval(tick, open ? 500 : 2000);
    return () => clearInterval(id);
  }, [store, open]);

  const statusColor =
    diag.connectionState === "connected"
      ? "#22c55e"
      : diag.connectionState === "connecting"
        ? "#f59e0b"
        : "#ef4444";

  if (!open && narrow) {
    return (
      <button
        type="button"
        onClick={() => setOpen(true)}
        aria-label={`Open Syncbase DevTools (sync ${diag.connectionState}, head ${diag.headSeq})`}
        title="Open Syncbase DevTools"
        style={{
          position: "fixed",
          right: 6,
          bottom: "calc(6px + env(safe-area-inset-bottom, 0px))",
          zIndex: 9999,
          width: 18,
          height: 18,
          padding: 0,
          borderRadius: 999,
          border: "1px solid rgba(148,163,184,0.3)",
          background: "rgba(15,23,42,0.7)",
          display: "flex",
          alignItems: "center",
          justifyContent: "center",
          cursor: "pointer",
        }}
      >
        <span style={{ width: 7, height: 7, borderRadius: "50%", background: statusColor, display: "inline-block" }} />
      </button>
    );
  }

  if (!open) {
    return (
      <button
        type="button"
        onClick={() => setOpen(true)}
        title="Open Syncbase DevTools (Cmd+Shift+S)"
        style={{
          position: "fixed",
          right: 12,
          bottom: 12,
          zIndex: 9999,
          display: "flex",
          alignItems: "center",
          gap: 6,
          padding: "5px 10px",
          borderRadius: 999,
          border: "1px solid rgba(148,163,184,0.3)",
          background: "rgba(15,23,42,0.92)",
          color: "#e2e8f0",
          fontSize: 11,
          fontFamily: "ui-monospace, SFMono-Regular, Menlo, monospace",
          cursor: "pointer",
          boxShadow: "0 6px 20px rgba(0,0,0,0.4)",
        }}
      >
        <span
          style={{
            width: 7,
            height: 7,
            borderRadius: "50%",
            background: statusColor,
            display: "inline-block",
          }}
        />
        <span>SB #{diag.headSeq}</span>
        {diag.pendingCount > 0 && (
          <span style={{ color: "#f59e0b" }}>({diag.pendingCount} pending)</span>
        )}
      </button>
    );
  }

  return (
    <div
      style={{
        position: "fixed",
        right: 12,
        bottom: 12,
        zIndex: 9999,
        width: 310,
        maxWidth: "calc(100vw - 24px)",
        borderRadius: 10,
        border: "1px solid rgba(148,163,184,0.3)",
        background: "rgba(9,11,16,0.96)",
        color: "#e2e8f0",
        fontSize: 11.5,
        fontFamily: "ui-monospace, SFMono-Regular, Menlo, monospace",
        boxShadow: "0 12px 32px rgba(0,0,0,0.55)",
        overflow: "hidden",
      }}
    >
      <div
        style={{
          display: "flex",
          alignItems: "center",
          justifyContent: "space-between",
          padding: "8px 10px",
          borderBottom: "1px solid rgba(148,163,184,0.2)",
          background: "rgba(30,41,59,0.5)",
        }}
      >
        <span style={{ display: "flex", alignItems: "center", gap: 6, fontWeight: 600 }}>
          <span
            style={{
              width: 8,
              height: 8,
              borderRadius: "50%",
              background: statusColor,
              display: "inline-block",
            }}
          />
          Syncbase DevTools
        </span>
        <button
          type="button"
          onClick={() => setOpen(false)}
          style={{
            border: "none",
            background: "transparent",
            color: "#94a3b8",
            cursor: "pointer",
            fontSize: 13,
          }}
        >
          ✕
        </button>
      </div>

      <div style={{ padding: 10, display: "flex", flexDirection: "column", gap: 6 }}>
        <Row label="State" value={`${diag.connectionState} · ${diag.persistenceBackend}`} />
        <Row label="Head Seq" value={`#${diag.headSeq} (schema v${diag.schemaVersion})`} />
        <Row label="Pending" value={String(diag.pendingCount)} />
        <Row label="Subs" value={String(diag.activeSubscriptions)} />
        <Row label="Groups" value={(diag.syncGroups === "all" ? "all" : diag.syncGroups.join(", ")) || "—"} />

        <div style={{ borderTop: "1px solid rgba(148,163,184,0.18)", paddingTop: 6 }}>
          <div style={{ color: "#94a3b8", marginBottom: 4 }}>Hydrated Models</div>
          <div style={{ display: "flex", flexWrap: "wrap", gap: 4 }}>
            {Object.entries(diag.hydratedModels).map(([name, count]) => (
              <span
                key={name}
                style={{
                  background: "rgba(56,189,248,0.12)",
                  border: "1px solid rgba(56,189,248,0.28)",
                  borderRadius: 4,
                  padding: "1px 6px",
                  fontSize: 10.5,
                }}
              >
                {name}: {count}
              </span>
            ))}
          </div>
        </div>

        <div style={{ display: "flex", gap: 6, marginTop: 4 }}>
          <button
            type="button"
            onClick={async () => {
              await store.flushPersistence();
              setFlash("Flushed OPFS");
              setTimeout(() => setFlash(""), 1500);
            }}
            style={btnStyle}
          >
            Flush Cache
          </button>
          <button
            type="button"
            onClick={async () => {
              await store.clearPersistence();
              void store.connect().catch(() => {});
              setFlash("Cleared local cache");
              setTimeout(() => setFlash(""), 1500);
            }}
            style={btnStyle}
          >
            Clear Cache
          </button>
        </div>
        {flash && <div style={{ color: "#38bdf8", fontSize: 10.5 }}>{flash}</div>}
      </div>
    </div>
  );
}

function Row({ label, value }: { label: string; value: string }) {
  return (
    <div style={{ display: "flex", justifyContent: "space-between", gap: 8 }}>
      <span style={{ color: "#94a3b8" }}>{label}</span>
      <span style={{ textAlign: "right", wordBreak: "break-all" }}>{value}</span>
    </div>
  );
}

const btnStyle: React.CSSProperties = {
  flex: 1,
  padding: "5px 6px",
  borderRadius: 5,
  border: "1px solid rgba(148,163,184,0.3)",
  background: "rgba(30,41,59,0.7)",
  color: "#e2e8f0",
  fontSize: 11,
  cursor: "pointer",
};
