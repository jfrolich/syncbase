import * as stylex from "@stylexjs/stylex";
import type { CrdtFieldState, ScalarValue } from "@syncbase/client";
import {
  Badge,
  Button,
  Collapsible,
  CollapsiblePanel,
  CollapsibleTrigger,
  DataTable,
  Drawer,
  DrawerBody,
  DrawerContent,
  DrawerFooter,
  DrawerHeader,
  Field,
  FieldDescription,
  FieldLabel,
  SegmentedControl,
  Switch,
  TextArea,
  TextInput,
  useToast,
} from "@syncbase/ui";
import { ChevronDown, Copy, X } from "lucide-react";
import { useState } from "react";
import { parseRows } from "../../shared/rows.ts";
import type { ModelSchema, MutationOp, RowState } from "../../shared/types.ts";
import { message, Modal, Status, ui, useAction } from "./common.tsx";
import { inspectCrdt } from "./crdt.ts";
import { EXAMPLE_ID } from "../pages/part4/examples.ts";
import { byteArray, bytePreview, parseValue } from "./query.tsx";
import { useWorkspaceRow, type WorkspaceSession } from "./workspace-sync.ts";

interface Target {
  session: WorkspaceSession;
  workspace: string;
  model: ModelSchema;
}
interface EditorProps extends Target {
  id?: string;
  close: () => void;
}

export function RowEditor(props: EditorProps) {
  const { id, model, session, close } = props;
  const { data, error, reload, refreshing } = useWorkspaceRow(session, model.name, id);
  return (
    <Drawer
      open
      onOpenChange={(open) => {
        if (!open) close();
      }}
    >
      <DrawerContent width={540}>
        <DrawerHeader>
          {id ? "Row inspector" : "Insert row"} · {model.name}
        </DrawerHeader>
        {data === undefined || error ? <Status error={error} reload={reload} /> : <Editor {...props} row={data} refreshing={refreshing} />}
      </DrawerContent>
    </Drawer>
  );
}

function Editor(props: EditorProps & { row: RowState | null; refreshing: boolean }) {
  const { model, row, close, session } = props;
  const [id, setId] = useState(() => props.id ?? crypto.randomUUID());
  const [changes, setChanges] = useState<Record<string, string>>({});
  const [groupDraft, setGroups] = useState<string[]>();
  const groups = groupDraft ?? row?.syncGroups ?? [];
  const [tag, setTag] = useState("");
  const [confirm, setConfirm] = useState(false);
  const { busy, error, run } = useAction();
  const pending = tag.trim() ? Array.from(new Set([...groups, tag.trim()])) : groups;
  function add() {
    setGroups(pending);
    setTag("");
  }

  async function write(duplicate: boolean) {
    const put = duplicate || !row;
    const fields: Record<string, ScalarValue> = {};
    const key = { model: model.name, id: duplicate ? crypto.randomUUID() : id };
    const updates: MutationOp[] = [];
    for (const { name, fieldType } of model.fields) {
      const original = row?.fields[name];
      if (original?.kind === "crdt" && duplicate) {
        const { checkpoint, updates: tail } = original.value;
        if (byteArray(checkpoint)?.length)
          updates.push({ ...key, op: "crdtCheckpoint", field: name, checkpoint, coveredSeq: 0 });
        for (const { bytes } of tail) updates.push({ ...key, op: "crdtUpdate", field: name, update: bytes });
      }
      if (fieldType === "crdt") continue;
      const input = changes[name];
      if (input === undefined) {
        if (duplicate && original?.kind === "scalar") fields[name] = original.value;
        if (!row && fieldType === "boolean") fields[name] = false;
        continue;
      }
      try {
        fields[name] = input === "" && fieldType !== "string" ? null : parseValue(fieldType, input);
      } catch (e) {
        throw Error(`${name}: ${message(e)}`);
      }
    }
    if (!row && await session.readRow(model.name, id)) throw Error("That row ID is in use. Choose a different ID.");
    const op: MutationOp = put
      ? { ...key, op: "put", fields, syncGroups: pending }
      : { ...key, op: "patch", fields, syncGroups: pending === row.syncGroups ? undefined : pending };
    await session.mutate([op, ...updates]);
    close();
  }

  return (
    <>
      <DrawerBody>
        <div {...stylex.props(ui.stack)}>
          <Field>
            <FieldLabel>Row ID</FieldLabel>
            <TextInput
              xstyle={ui.mono}
              readOnly={!!row}
              value={id}
              maxLength={512}
              onChange={(e) => setId(e.target.value)}
            />
          </Field>
          {model.fields.map(({ name, fieldType, crdtCodec }) => {
            const entry = row?.fields[name];
            const initial = entry?.value;
            const value =
              changes[name] ??
              (initial == null ? "" : fieldType === "json" ? JSON.stringify(initial, null, 2) : String(initial));
            const change = (next: string) => setChanges({ ...changes, [name]: next });
            return (
              <Field key={name}>
                <div {...stylex.props(ui.row, ui.between)}>
                  <FieldLabel>{name}</FieldLabel>
                  <Badge mono>{crdtCodec ?? fieldType}</Badge>
                </div>
                {fieldType === "crdt" ? (row ? (
                  <CrdtEditor kind={crdtCodec!} name={name} refreshing={props.refreshing} state={entry?.kind === "crdt" ? entry.value : undefined}
                    clientId={session.clientId} save={update => session.mutate([{ op: "crdtUpdate", model: model.name, id, field: name, update }])} />
                ) : <FieldDescription>Insert this row to start editing.</FieldDescription>
                ) : fieldType === "bytes" && row ? (
                  <code>{bytePreview(initial)}</code>
                ) : fieldType === "boolean" ? (
                  <Switch
                    aria-label={name}
                    checked={value === "true"}
                    onCheckedChange={(v) => change(String(v))}
                    label={value || "false"}
                  />
                ) : fieldType === "json" ? (
                  <TextArea
                    aria-label={name}
                    appearance="field"
                    rows={4}
                    xstyle={[ui.mono, styles.multiline]}
                    value={value}
                    onChange={(e) => change(e.target.value)}
                  />
                ) : (
                  <TextInput
                    aria-label={name}
                    type={fieldType === "number" ? "number" : "text"}
                    step={fieldType === "number" ? "any" : undefined}
                    placeholder={fieldType === "bytes" ? "Hex bytes, e.g. 0a ff" : "Unset"}
                    value={value}
                    onChange={(e) => change(e.target.value)}
                  />
                )}
              </Field>
            );
          })}
          <Field>
            <FieldLabel>Sync groups</FieldLabel>
            <div {...stylex.props(ui.row, ui.wrap)}>
              {groups.map((g) => (
                <Button
                  key={g}
                  size="sm"
                  aria-label={`Remove ${g}`}
                  onClick={() => setGroups(groups.filter((v) => v !== g))}
                >
                  {g}
                  <X size={12} />
                </Button>
              ))}
            </div>
            <div {...stylex.props(ui.row)}>
              <TextInput
                placeholder="Add group"
                value={tag}
                onChange={(e) => setTag(e.target.value)}
                onKeyDown={(e) => {
                  if (e.key === "Enter") {
                    e.preventDefault();
                    add();
                  }
                }}
              />
              <Button onClick={add} disabled={!tag.trim()}>
                Add
              </Button>
            </div>
            <FieldDescription>
              {model.allowedSyncGroupPrefixes.length > 0 && (
                <>
                  Allowed prefixes: <code>{model.allowedSyncGroupPrefixes.join(", ")}</code>
                  <br />
                </>
              )}
              Without groups, everyone in this workspace can read the row.
            </FieldDescription>
          </Field>
          {row && (
            <Collapsible>
              <CollapsibleTrigger render={<Button variant="ghost" />}>
                Per-field LWW metadata · seq {row.updatedSeq}
                <ChevronDown size={14} />
              </CollapsibleTrigger>
              <CollapsiblePanel>
                <DataTable
                  label="Field metadata"
                  rows={Object.entries(row.fields)}
                  getRowId={([name]) => name}
                  columns={[
                    { id: "name", header: "Field", cell: ([name]) => <code>{name}</code> },
                    { id: "kind", header: "Kind", cell: ([, f]) => <Badge>{f.kind}</Badge> },
                    { id: "seq", header: "Seq", cell: ([, f]) => f.seq },
                  ]}
                />
              </CollapsiblePanel>
            </Collapsible>
          )}
        </div>
      </DrawerBody>
      {error && <Status error={error} />}
      <DrawerFooter xstyle={ui.wrap}>
        {row && (
          <>
            <Button variant="danger" disabled={busy} onClick={() => setConfirm(true)}>
              Delete
            </Button>
            <Button disabled={busy} icon={<Copy size={14} />} onClick={() => run(() => write(true), "Row duplicated")}>
              Duplicate
            </Button>
          </>
        )}
        <span {...stylex.props(ui.grow)} />
        <Button
          variant="primary"
          disabled={busy || !id.trim()}
          onClick={() => run(() => write(false), row ? "Row saved" : "Row inserted")}
        >
          {row ? "Save changes" : "Insert row"}
        </Button>
      </DrawerFooter>
      {confirm && (
        <DeleteRows target={props} ids={[id]} close={() => setConfirm(false)} done={close} />
      )}
    </>
  );
}

function CrdtEditor({ kind, name, clientId, state, refreshing, save }: {
  kind: string; name: string; clientId: string; state?: CrdtFieldState; refreshing: boolean; save: (update: Uint8Array) => Promise<void>;
}) {
  const [draft, setDraft] = useState<string>();
  const [original, setOriginal] = useState<string>();
  const { busy: saving, error, run } = useAction();
  const busy = saving || refreshing;
  function submit(change: () => Uint8Array) {
    void run(async () => {
      await save(change());
      setDraft(undefined);
      setOriginal(undefined);
    });
  }
  function controls() {
    const doc = inspectCrdt(kind, state);
    if (doc.kind === "metadata") return <FieldDescription>Yjs roots: {doc.roots.join(", ")} · Read only</FieldDescription>;
    if (doc.kind === "yrs") {
      const stale = original !== undefined && original !== doc.value;
      return <>
        <TextArea appearance="field" rows={3} xstyle={styles.multiline} aria-label={name} disabled={busy}
          value={draft ?? doc.value} onChange={e => { setDraft(e.target.value); setOriginal(original ?? doc.value); }} />
        <div {...stylex.props(ui.row, ui.between)}>
          <span {...stylex.props(ui.muted)}>Y.Text · {doc.key}</span>
          {stale ? <Button size="sm" onClick={() => { setDraft(undefined); setOriginal(undefined); }}>Load newer text</Button> :
            <Button size="sm" disabled={busy || draft === undefined || draft === doc.value}
              onClick={() => submit(() => doc.edit(draft!))}>Apply text</Button>}
        </div>
      </>;
    }
    if (doc.kind === "pn_counter") {
      const increment = (by: number) => submit(() => doc.increment(clientId, by));
      return <div {...stylex.props(ui.row, ui.wrap)}>
        <Button size="sm" disabled={busy} onClick={() => increment(-1)}>−1</Button>
        <strong {...stylex.props(ui.mono)}>{doc.value}</strong>
        <Button size="sm" disabled={busy} onClick={() => increment(1)}>+1</Button>
        <TextInput type="number" aria-label={`${name} delta`} xstyle={styles.delta} placeholder="Delta" value={draft ?? ""}
          disabled={busy} onChange={e => setDraft(e.target.value)} />
        <Button size="sm" disabled={busy || !Number(draft) || !Number.isFinite(Number(draft))} onClick={() => increment(Number(draft))}>Apply</Button>
      </div>;
    }
    const item = draft?.trim() ?? "";
    return <>
      <div {...stylex.props(ui.row, ui.wrap, ui.tight)}>
        {doc.items.map((value, index) => doc.kind === "lww_set" ? (
          <Button key={value} size="sm" disabled={busy} aria-label={`Remove ${value}`} onClick={() => submit(() => doc.remove(value))}>
            {value}<X size={12} />
          </Button>
        ) : <Badge key={value}>{index + 1}. {value}</Badge>)}
        {!doc.items.length && <span {...stylex.props(ui.muted)}>No items</span>}
      </div>
      <div {...stylex.props(ui.row)}>
        <TextInput aria-label={`${name} item`} placeholder="New item" disabled={busy} value={draft ?? ""} onChange={e => setDraft(e.target.value)} />
        <Button size="sm" disabled={busy || !item} onClick={() => submit(() => doc.kind === "lww_set" ? doc.add(item) : doc.append(item))}>
          {doc.kind === "lww_set" ? "Add" : "Append"}
        </Button>
      </div>
    </>;
  }
  let content;
  try { content = controls(); } catch { content = <Status error="Cannot decode this field." />; }
  return (
    <div {...stylex.props(ui.stack, ui.tight, ui.soft, ui.pad, ui.border)}>
      {content}
      {error && <Status error={error} />}
      <span {...stylex.props(ui.muted, ui.small)}>
        Changes apply immediately · {state?.updates.length ?? 0} {state?.updates.length === 1 ? "update" : "updates"} · Checkpoint {state?.checkpointCoveredSeq ?? 0}
      </span>
      {kind === "yrs" && state && <Collapsible>
        <CollapsibleTrigger render={<Button size="sm" variant="ghost" />}>Inspect updates <ChevronDown size={12} /></CollapsibleTrigger>
        <CollapsiblePanel>
          <div {...stylex.props(ui.mono, ui.break)}>Checkpoint: {bytePreview(state.checkpoint)}
            {state.updates.map(({ seq, bytes }, i) => <div key={i}>Seq {seq}: {bytePreview(bytes)}</div>)}
          </div>
        </CollapsiblePanel>
      </Collapsible>}
    </div>
  );
}

export function DeleteRows({
  target,
  ids,
  close,
  done,
}: {
  target: Target;
  ids: string[];
  close: () => void;
  done: () => void;
}) {
  const toast = useToast();
  const { busy, error, run } = useAction();
  return (
    <Modal title={`Delete ${ids.length} ${ids.length === 1 ? "row" : "rows"}?`} close={close}>
      <div {...stylex.props(ui.break)}>
        This removes {ids.slice(0, 3).join(", ")}
        {ids.length > 3 ? "…" : ""} from {target.model.name} in {target.workspace}.
      </div>
      {error && <Status error={error} />}
      <Button
        variant="danger"
        disabled={busy}
        onClick={() =>
          run(async () => {
            // An optimistic delete can unmount the inspector before the verdict arrives.
            try {
              await target.session.mutate(ids.map((id) => ({ id, model: target.model.name, op: "delete" })));
            } catch (error) {
              toast({ title: message(error), tone: "danger" });
              throw error;
            }
            done();
          }, "Deletion complete")
        }
      >
        Confirm deletion
      </Button>
    </Modal>
  );
}

export function ImportRows({ model, workspace, session, close }: EditorProps) {
  const [format, setFormat] = useState<"json" | "csv">("json");
  const [input, setInput] = useState("");
  const [summary, setSummary] = useState("");
  const { busy, error, run } = useAction();
  return (
    <Modal title={`Import into ${workspace}`} width={540} close={close}>
      <SegmentedControl
        value={format}
        onValueChange={setFormat}
        options={[
          { value: "json", label: "JSON" },
          { value: "csv", label: "CSV" },
        ]}
      />
      <div {...stylex.props(ui.muted)}>Rows target the model in each record. Existing IDs may be overwritten.</div>
      <input
        type="file"
        accept=".json,.csv"
        aria-label="Choose import file"
        onChange={(e) => {
          const file = e.target.files?.[0];
          if (file)
            void run(async () => {
              setInput(await file.text());
              setFormat(file.name.endsWith(".csv") ? "csv" : "json");
            });
        }}
      />
      <TextArea
        appearance="field"
        aria-label="Import data"
        xstyle={[ui.mono, styles.multiline]}
        rows={9}
        value={input}
        onChange={(e) => {
          setInput(e.target.value);
          setSummary("");
        }}
        placeholder={
          format === "json"
            ? `[{"model":"${model.name}","id":"${EXAMPLE_ID}","fields":{},"syncGroups":[]}]`
            : "model,id,fields,syncGroups"
        }
      />
      {summary && <div role="status">{summary}</div>}
      {error && <Status error={error} />}
      <Button
        variant="primary"
        disabled={busy || !input.trim()}
        onClick={() =>
          run(async () => {
            setSummary("");
            const ops = parseRows(input, format === "csv");
            await session.mutate(ops);
            setSummary(`${ops.filter(op => op.op === "put").length} imported`);
          }, "Import complete")
        }
      >
        Import rows
      </Button>
    </Modal>
  );
}
const styles = stylex.create({
  multiline: { height: "auto", paddingBlock: 6, resize: "vertical" },
  delta: { width: 100 },
});
