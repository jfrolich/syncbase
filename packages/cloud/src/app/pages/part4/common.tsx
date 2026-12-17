import * as stylex from "@stylexjs/stylex";
import {
  Alert,
  Badge,
  Button,
  CodeEditor,
  Dialog,
  DialogContent,
  DialogTitle,
  EmptyState,
  Field,
  FieldDescription,
  FieldError,
  FieldLabel,
  Select,
  Spinner,
  Tabs,
  TextInput,
  useToast,
  type SelectOption,
} from "@syncbase/ui";
import { color, font, text } from "@syncbase/ui/tokens.stylex";
import { type ComponentProps, type ReactNode, useEffect, useState } from "react";
import { ZodError } from "zod";
import type { ConsolePageProps } from "../../context.ts";
import { CloudApiError } from "../../api.ts";

export const s = stylex.create({
  page: {
    minWidth: 0,
    minHeight: 0,
    flex: 1,
    overflow: "auto",
    padding: { default: 20, "@media (max-width: 760px)": 12 },
    fontSize: text.md,
    color: color.text,
    fontVariantNumeric: "tabular-nums",
    overflowWrap: "anywhere",
  },
  title: { margin: 0, fontSize: text.xxl, fontWeight: 600, letterSpacing: "-0.03em" },
  stack: { display: "flex", flexDirection: "column", gap: 14, minWidth: 0 },
  compact: { display: "flex", flexDirection: "column", gap: 7, minWidth: 0 },
  row: { display: "flex", alignItems: "center", flexWrap: "wrap", gap: 8, minWidth: 0 },
  spread: { justifyContent: "space-between" },
  end: { justifyContent: "flex-end" },
  grow: { flex: "1 1 160px", minWidth: 0 },
  wrap: { flexWrap: "wrap" },
  form: {
    display: "grid",
    gap: 14,
    gridTemplateColumns: "repeat(auto-fit, minmax(min(100%, 195px), 1fr))",
    alignItems: "end",
  },
  pair: {
    display: "grid",
    gap: 14,
    gridTemplateColumns: "repeat(auto-fit, minmax(min(100%, 375px), 1fr))",
    alignItems: "start",
  },
  section: { maxWidth: 820 },
  tabs: { overflowX: "auto", whiteSpace: "nowrap", paddingBlock: 4, paddingInline: 4 },
  muted: { color: color.textMuted, fontSize: text.sm, lineHeight: 1.55, margin: 0 },
  mono: { fontFamily: font.mono, fontSize: text.sm, overflowWrap: "anywhere" },
  json: {
    height: "auto",
    resize: "vertical",
    paddingBlock: 9,
    backgroundColor: color.sunken,
    fontFamily: font.mono,
    fontSize: text.sm,
  },
  dialog: { padding: 18, overflow: "auto", overflowWrap: "anywhere" },
  line: {
    borderBottomWidth: 1,
    borderBottomStyle: "solid",
    borderBottomColor: color.border,
    paddingBlock: 9,
    paddingInline: 14,
  },
  table: { maxHeight: "60vh" },
  active: { backgroundColor: color.accentSoft, color: color.accentFg },
  danger: { color: color.danger },
});

export function Page({ title, actions, children }: { title: string; actions?: ReactNode; children: ReactNode }) {
  return (
    <section {...stylex.props(s.page)}>
      <div {...stylex.props(s.stack)}>
        <div {...stylex.props(s.row, s.spread)}>
          <h1 {...stylex.props(s.title)}>{title}</h1>
          {actions}
        </div>
        {children}
      </div>
    </section>
  );
}

export function options<T extends string>(values: readonly T[]) {
  return values.map((value) => ({ value, label: value }));
}

export function PageTabs({ labels, value, change }: { labels: string[]; value: string; change: (v: string) => void }) {
  return <Tabs xstyle={s.tabs} value={value} onValueChange={change} tabs={options(labels)} />;
}

export function Input({
  label,
  value,
  change,
  hint,
  error,
  ...rest
}: { label: string; value: string; change: (v: string) => void; hint?: string; error?: string } & Omit<
  ComponentProps<typeof TextInput>,
  "value"
>) {
  return (
    <Field invalid={!!error}>
      <FieldLabel>{label}</FieldLabel>
      <TextInput
        {...rest}
        value={value}
        onChange={(e) => change(e.currentTarget.value)}
        onInput={(e) => change(e.currentTarget.value)}
      />
      {hint && !error && <FieldDescription>{hint}</FieldDescription>}
      <FieldError match={!!error}>{error}</FieldError>
    </Field>
  );
}

export function Choice<T extends string>({
  label,
  value,
  change,
  items,
}: {
  label: string;
  value: T;
  change: (v: T) => void;
  items: readonly SelectOption<T>[];
}) {
  return (
    <Field>
      <FieldLabel>{label}</FieldLabel>
      <Select
        label={label}
        appearance="field"
        options={items}
        value={value}
        onValueChange={change}
        placeholder="Select…"
      />
    </Field>
  );
}

export function JsonInput({
  label,
  value,
  change,
  rows = 7,
  placeholder,
}: {
  label: string;
  value: string;
  change: (v: string) => void;
  rows?: number;
  placeholder?: string;
}) {
  return (
    <Field>
      <FieldLabel>{label}</FieldLabel>
      <CodeEditor
        aria-label={label}
        language="json"
        value={value}
        onValueChange={change}
        rows={rows}
        placeholder={placeholder}
      />
    </Field>
  );
}

export function Modal({
  title,
  close,
  children,
  busy,
  footer,
}: {
  title: string;
  close: () => void;
  children: ReactNode;
  busy?: boolean;
  footer?: ReactNode;
}) {
  return (
    <Dialog
      open
      disablePointerDismissal={!footer}
      onOpenChange={(open) => {
        if (!open && !busy) close();
      }}
    >
      <DialogContent xstyle={[s.dialog, s.stack]}>
        <DialogTitle>{title}</DialogTitle>
        {children}
        <div {...stylex.props(s.row, s.end)}>
          <Button disabled={busy} onClick={close}>
            {footer ? "Cancel" : "Done"}
          </Button>
          {footer}
        </div>
      </DialogContent>
    </Dialog>
  );
}

export function workspaceOptions({ workspaces }: ConsolePageProps) {
  return workspaces.map((w) => ({ value: w.id, label: w.id === w.name ? w.name : `${w.name} (${w.id})` }));
}

export function modelName({ selectedModel, schema }: ConsolePageProps) {
  return selectedModel && Object.hasOwn(schema.models, selectedModel)
    ? selectedModel
    : (Object.keys(schema.models)[0] ?? "");
}

export function NoModels({ props }: { props: ConsolePageProps }) {
  return (
    <EmptyState
      title="No models yet"
      description="Add a model in Edit Schema JSON to get started."
      action={<Button onClick={() => props.onNavigate("schema")}>Open schema</Button>}
    />
  );
}

export function Tags({ values }: { values: string[] }) {
  return values.map((v, i) => (
    <Badge mono key={i}>
      {v}
    </Badge>
  ));
}

export const json = (value: unknown) => JSON.stringify(value, null, 2);
export const csvList = (value: string) =>
  value
    .split(",")
    .map((v) => v.trim())
    .filter(Boolean);
export const date = (value: number) => new Date(value).toLocaleString();

export function message(error: unknown) {
  if (error instanceof ZodError)
    return error.issues.map((i) => `${i.path.join(".") || "Input"}: ${i.message}`).join("; ");
  if (error instanceof CloudApiError) return `${error.status} · ${error.message}`;
  return error instanceof Error ? error.message : String(error);
}

export function useAction() {
  const toast = useToast();
  const [busy, setBusy] = useState(false);
  const [error, setError] = useState<unknown>();
  async function run(action: () => Promise<void>, success?: string) {
    setBusy(true);
    setError(undefined);
    try {
      await action();
      if (success) toast({ title: success, tone: "success" });
    } catch (e) {
      setError(e);
    } finally {
      setBusy(false);
    }
  }
  return {
    run,
    busy,
    error,
    clear: () => setError(undefined),
    alert: error ? <Alert tone="danger" title={message(error)} /> : null,
  };
}

// The caller keys the owning panel by project (and workspace for workspace reads).
export function useLoad<T>(load: () => Promise<T>, pollMs?: number) {
  const [data, setData] = useState<T>();
  const [error, setError] = useState<unknown>();
  const [revision, setRevision] = useState(0);
  const refresh = () => setRevision((n) => n + 1);
  useEffect(() => {
    let current = true;
    let timer: ReturnType<typeof setTimeout>;
    async function read() {
      try {
        const result = await load();
        if (current) {
          setData(result);
          setError(undefined);
        }
      } catch (e) {
        if (current) setError(e);
      }
      if (current && pollMs) timer = setTimeout(read, pollMs);
    }
    void read();
    return () => {
      current = false;
      clearTimeout(timer);
    };
  }, [revision, pollMs]);
  const status = error ? (
    <Alert tone="danger" title={message(error)} action={<Button onClick={refresh}>Retry</Button>} />
  ) : data === undefined ? (
    <Spinner />
  ) : null;
  return { data, refresh, status };
}
