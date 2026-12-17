import * as stylex from "@stylexjs/stylex";
import { Alert, Badge, Button, Dialog, DialogContent, DialogTitle, EmptyState, Spinner, useToast } from "@syncbase/ui";
import { color, font, radius, text } from "@syncbase/ui/tokens.stylex";
import { Copy, X } from "lucide-react";
import { useCallback, useEffect, useRef, useState, type ReactNode } from "react";
import type { ModelSchema } from "../../shared/types.ts";

export const ui = stylex.create({
  page: {
    flexGrow: 1,
    minHeight: 0,
    overflow: "auto",
    padding: { default: 20, "@media (max-width: 760px)": 12 },
    fontVariantNumeric: "tabular-nums",
  },
  row: { display: "flex", alignItems: "center", gap: 8, minWidth: 0 },
  wrap: { flexWrap: "wrap" },
  end: { justifyContent: "flex-end" },
  between: { justifyContent: "space-between" },
  grow: { flexGrow: 1, minWidth: 0 },
  stack: { display: "flex", flexDirection: "column", gap: 16, minWidth: 0 },
  tight: { gap: 6 },
  pad: { padding: 14 },
  muted: { color: color.textMuted, fontSize: text.sm, lineHeight: 1.5 },
  small: { fontSize: text.xs },
  mono: { fontFamily: font.mono, fontSize: text.sm },
  title: { fontWeight: 600, fontSize: text.xxl, letterSpacing: "-0.03em", margin: 0 },
  heading: { fontSize: text.xl, fontWeight: 600, letterSpacing: "-0.02em", margin: 0 },
  accent: { color: color.accentFg },
  link: { color: color.textSecondary, textDecoration: { default: "none", ":hover": "underline" }, fontWeight: 500 },
  clip: { minWidth: 0, whiteSpace: "nowrap", overflow: "hidden", textOverflow: "ellipsis" },
  break: { overflowWrap: "anywhere", whiteSpace: "pre-wrap" },
  border: {
    borderWidth: 1,
    borderStyle: "solid",
    borderColor: color.border,
    borderRadius: radius.lg,
    overflow: "hidden",
  },
  inset: { boxShadow: `inset 0 -1px ${color.border}` },
  soft: { backgroundColor: color.sunken },
  auto: { width: "auto", maxWidth: "100%" },
  modal: { overflow: "auto", padding: 20 },
  prompt: { padding: 12, margin: 0, lineHeight: 1.55 },
  search: { width: "min(100%, 260px)" },
  center: {
    display: "grid",
    placeItems: "center",
    backgroundColor: color.canvas,
    color: color.text,
    minHeight: "100dvh",
    padding: 16,
  },
  brand: { fontSize: text.lg, fontWeight: 650, letterSpacing: "-0.03em" },
});

export function Brand() {
  return (
    <div {...stylex.props(ui.row, ui.brand)}>
      <img alt="" src="/favicon.svg" width={24} height={24} />
      Syncbase <Badge>Cloud</Badge>
    </div>
  );
}

export const timestamp = (time: number) =>
  new Date(time).toLocaleString(undefined, {
    month: "short",
    day: "numeric",
    year: "numeric",
    hour: "2-digit",
    minute: "2-digit",
    second: "2-digit",
  });
export function bytes(n: number) {
  const units = ["B", "KiB", "MiB", "GiB", "TiB"];
  const i = Math.min(units.length - 1, Math.floor(Math.log(Math.max(n, 1)) / Math.log(1024)));
  return `${+(n / 1024 ** i).toFixed(1)} ${units[i]}`;
}
export const message = (error: unknown) => (error instanceof Error ? error.message : String(error));

export function useResource<T>(load: () => Promise<T>, deps: readonly unknown[], live?: T) {
  const [data, setData] = useState<T>();
  const [error, setError] = useState<unknown>();
  const [loading, setLoading] = useState(true);
  const request = useRef(0);
  const reload = useCallback(async () => {
    const key = ++request.current;
    setLoading(true);
    setError(undefined);
    try {
      const result = await load();
      if (key === request.current) setData(result);
    } catch (e) {
      if (key === request.current) setError(e);
    } finally {
      if (key === request.current) setLoading(false);
    }
  }, deps);
  useEffect(() => {
    if (live === undefined) void reload();
    else {
      setData(live);
      setError(undefined);
      setLoading(false);
    }
    return () => {
      request.current++;
    };
  }, [reload, live]);
  return { data: live ?? data, setData, loading, error, reload };
}

export function useAction() {
  const [busy, setBusy] = useState(false);
  const [error, setError] = useState("");
  const toast = useToast();
  async function run(action: () => Promise<void>, success?: string) {
    setBusy(true);
    setError("");
    try {
      await action();
      if (success) toast({ tone: "success", title: success });
    } catch (e) {
      setError(message(e));
    } finally {
      setBusy(false);
    }
  }
  return { busy, error, run };
}

export function Status({ error, reload }: { error?: unknown; reload?: () => void }) {
  if (error)
    return (
      <Alert
        title={message(error)}
        tone="danger"
        action={
          reload && (
            <Button size="sm" onClick={reload}>
              Retry
            </Button>
          )
        }
      />
    );
  return <EmptyState title={<Spinner />} />;
}

export function Modal({
  title,
  close,
  children,
  width = 420,
}: {
  title: string;
  close: () => void;
  children: ReactNode;
  width?: number;
}) {
  return (
    <Dialog
      open
      onOpenChange={(open) => {
        if (!open) close();
      }}
    >
      <DialogContent width={width} xstyle={[ui.stack, ui.modal]}>
        <div {...stylex.props(ui.row, ui.between)}>
          <DialogTitle xstyle={ui.heading}>{title}</DialogTitle>
          <Button iconOnly variant="ghost" aria-label="Close" onClick={close}>
            <X size={16} />
          </Button>
        </div>
        {children}
      </DialogContent>
    </Dialog>
  );
}

export function CopyButton({ value, label }: { value: string; label: string }) {
  const toast = useToast();
  async function copy() {
    try {
      await navigator.clipboard.writeText(value);
      toast({ title: "Copied to clipboard", tone: "success" });
    } catch {
      toast({ title: "Clipboard unavailable. Select and copy the text manually.", tone: "danger" });
    }
  }
  return (
    <Button size="sm" icon={<Copy size={13} />} onClick={copy}>
      {label}
    </Button>
  );
}

export function Health({ paused }: { paused: boolean }) {
  return (
    <Badge dot tone={paused ? "warning" : "success"}>
      {paused ? "Paused" : "Active"}
    </Badge>
  );
}
export function ModelBadges({ model }: { model: ModelSchema }) {
  const indexes = model.indexes.length + model.fields.filter((f) => f.indexed).length;
  return (
    <div {...stylex.props(ui.row, ui.tight, ui.wrap)}>
      <Badge tone="accent">{model.loadStrategy}</Badge>
      <Badge>
        {model.fields.length} {model.fields.length === 1 ? "field" : "fields"}
      </Badge>
      {!!indexes && (
        <Badge>
          {indexes} {indexes === 1 ? "index" : "indexes"}
        </Badge>
      )}
      {model.fields.some((f) => f.fullText) && <Badge tone="info">FTS</Badge>}
      {model.fields.some((f) => f.fieldType === "crdt") && <Badge tone="success">CRDT</Badge>}
    </div>
  );
}
