import * as stylex from "@stylexjs/stylex";
import {
  Badge,
  Button,
  Card,
  CardBody,
  CardHeader,
  CodeBlock,
  DataTable,
  Drawer,
  DrawerBody,
  DrawerContent,
  DrawerHeader,
  EmptyState,
  SegmentedControl,
  Switch,
  useToast,
} from "@syncbase/ui";
import { Copy, Download, RefreshCw } from "lucide-react";
import { useEffect, useState } from "react";
import { filterLogs } from "../../shared/logs.ts";
import type { LogEntry, LogFilters } from "../../shared/types.ts";
import { api } from "../api.ts";
import type { ConsolePageProps } from "../context.ts";
import { useControlSync } from "../lib/control-sync.tsx";
import {
  Choice,
  date,
  Input,
  json,
  options,
  Page,
  PageTabs,
  s,
  useAction,
  useLoad,
  workspaceOptions,
} from "./part4/common.tsx";

export function LogsAdvisorsPage(props: ConsolePageProps) {
  const [tab, setTab] = useState("Logs Explorer");
  return (
    <Page title="Logs & Advisors">
      <PageTabs labels={["Logs Explorer", "Security & Performance Advisors"]} value={tab} change={setTab} />
      {tab === "Logs Explorer" ? (
        <Explorer key={props.project.id} {...props} />
      ) : (
        <Advisors key={props.project.id} {...props} />
      )}
    </Page>
  );
}

function Explorer(props: ConsolePageProps) {
  const [workspaceId, setWorkspace] = useState("");
  const [category, setCategory] = useState<LogEntry["category"] | "all">("all");
  const [level, setLevel] = useState<LogEntry["level"] | "all">("all");
  const [status, setStatus] = useState("");
  const [user, setUser] = useState("");
  const [search, setSearch] = useState("");
  const [tail, setTail] = useState(true);
  const filters: LogFilters = {
    workspaceId: workspaceId || undefined,
    category: category === "all" ? undefined : category,
    level: level === "all" ? undefined : level,
    status: status ? Number(status) : undefined,
    userId: user.trim() || undefined,
    search: search.trim(),
    limit: 100,
  };
  return (
    <>
      <div {...stylex.props(s.form, styles.filters)}>
        <Choice
          label="Workspace"
          value={workspaceId}
          items={[{ value: "", label: "All workspaces" }, ...workspaceOptions(props)]}
          change={setWorkspace}
        />
        <Choice
          label="Category"
          value={category}
          items={options(["all", "sync", "query", "auth", "policy", "compaction", "storage", "webhook", "app", "admin"] as const)}
          change={setCategory}
        />
        <Choice
          label="Level"
          value={level}
          items={options(["all", "info", "warn", "error"] as const)}
          change={setLevel}
        />
        <Input label="Status code" type="number" value={status} change={setStatus} placeholder="Any" />
        <Input label="User ID" value={user} change={setUser} placeholder="Any user" />
        <Input label="Search" type="search" value={search} change={setSearch} placeholder="Search messages" />
      </div>
      <LogResults key={json(filters)} id={props.project.id} filters={filters} tail={tail} setTail={setTail} />
    </>
  );
}

function LogResults({
  id,
  filters,
  tail,
  setTail,
}: {
  id: string;
  filters: LogFilters;
  tail: boolean;
  setTail: (v: boolean) => void;
}) {
  const [rows, setRows] = useState<LogEntry[]>([]);
  const [more, setMore] = useState(false);
  const [detail, setDetail] = useState<LogEntry>();
  const { logs: live, refreshVersion } = useControlSync();
  const latest = useLoad(() => api.logs(id, filters), tail && !live ? 3000 : undefined);
  const older = useAction();
  useEffect(() => {
    if (refreshVersion) latest.refresh();
  }, [refreshVersion]);
  useEffect(() => {
    if (!tail || !live) return;
    const recent = filterLogs(live, filters);
    setRows(previous => Array.from(new Map([...recent, ...previous].map(l => [l.id, l])).values()).slice(0, 2000));
    // Hydrate user and cache details in one request after a burst of live events.
    const timer = setTimeout(latest.refresh, 250);
    return () => clearTimeout(timer);
  }, [live, tail]);
  useEffect(() => {
    if (!latest.data) return;
    const logs = latest.data.logs;
    setRows(previous => Array.from(new Map([...previous, ...logs].map(l => [l.id, l])).values())
      .sort((a, b) => b.timestamp - a.timestamp).slice(0, 2000));
    if (rows.length <= logs.length || logs.length < filters.limit!) setMore(logs.length === filters.limit);
  }, [latest.data]);
  function loadOlder() {
    return older.run(async () => {
      const { logs } = await api.logs(id, { ...filters, before: rows.at(-1)!.timestamp });
      setRows((previous) => [...previous, ...logs]);
      setMore(logs.length === filters.limit);
    });
  }
  return (
    <>
      <div {...stylex.props(s.row, s.spread)}>
        <div {...stylex.props(s.row)}>
          <Switch
            label="Live Tail"
            description={tail && !live ? "Every 3 seconds" : undefined}
            checked={tail}
            onCheckedChange={setTail}
          />
          <Button icon={<RefreshCw size={13} />} onClick={latest.refresh}>
            Refresh
          </Button>
        </div>
        <div {...stylex.props(s.row)}>
          <span {...stylex.props(s.muted)}>{rows.length} entries</span>
          {(["json", "csv"] as const).map((format) => (
            <Button
              key={format}
              disabled={!rows.length}
              icon={<Download size={13} />}
              onClick={() => download(rows, format)}
            >
              Export {format.toUpperCase()}
            </Button>
          ))}
        </div>
      </div>
      {latest.status}
      {older.alert}
      {latest.data && (
        <DataTable
          xstyle={s.table}
          label="Project logs"
          rows={rows}
          getRowId={(r) => r.id}
          onRowClick={setDetail}
          activeRowId={detail?.id}
          emptyState={<EmptyState title="No matching logs" description="Try a different filter or enable Live Tail." />}
          columns={[
            {
              id: "time",
              header: "Time",
              cell: (r) => (
                <span title={date(r.timestamp)} {...stylex.props(s.mono)}>
                  {new Date(r.timestamp).toLocaleTimeString()}
                </span>
              ),
            },
            {
              id: "level",
              header: "Level",
              cell: (r) => (
                <Badge dot tone={r.level === "error" ? "danger" : r.level === "warn" ? "warning" : "neutral"}>
                  {r.level}
                </Badge>
              ),
            },
            { id: "category", header: "Category", cell: (r) => <Badge mono>{r.category}</Badge> },
            {
              id: "status",
              header: "Status",
              cell: (r) => (
                <Badge tone={r.status >= 500 ? "danger" : r.status >= 400 ? "warning" : "success"} mono>
                  {r.status}
                </Badge>
              ),
            },
            { id: "message", header: "Message", cell: (r) => <div {...stylex.props(styles.message)}>{r.message}</div> },
            { id: "workspace", header: "Workspace", cell: (r) => r.workspaceId ?? "–" },
            {
              id: "user",
              header: "User",
              cell: (r) => (
                <span title={r.userId} {...stylex.props(s.mono, styles.user)}>
                  {r.userId ?? "–"}
                </span>
              ),
            },
            {
              id: "duration",
              header: "Duration",
              align: "right",
              cell: (r) => (r.durationMs == null ? "–" : `${r.durationMs.toFixed(1)} ms`),
            },
            {
              id: "cache",
              header: "Cache · Segs",
              align: "right",
              cell: (r) => (
                <span title="Cache hits / lookups · segment reads" {...stylex.props(s.mono)}>
                  {`${r.cacheHits ?? "–"}/${r.cacheLookups ?? "–"} · ${r.segmentReads ?? "–"}`}
                </span>
              ),
            },
          ]}
        />
      )}
      {more && (
        <Button disabled={older.busy} onClick={loadOlder}>
          Load older
        </Button>
      )}
      {detail && (
        <Drawer
          open
          onOpenChange={(open) => {
            if (!open) setDetail(undefined);
          }}
        >
          <DrawerContent width={540}>
            <DrawerHeader>Log detail</DrawerHeader>
            <DrawerBody xstyle={s.stack}>
              <strong {...stylex.props(styles.message)}>{detail.message}</strong>
              <span {...stylex.props(s.muted)}>
                {date(detail.timestamp)} · {detail.category} · {detail.status}
              </span>
              <div {...stylex.props(s.row)}>
                <Badge>
                  Edge Cache: {detail.cacheHits ?? "–"} / {detail.cacheLookups ?? "–"}
                </Badge>
                <Badge>Segment reads: {detail.segmentReads ?? "–"}</Badge>
              </div>
              <CodeBlock language="JSON" code={json(detail)} maxHeight="65vh" />
            </DrawerBody>
          </DrawerContent>
        </Drawer>
      )}
    </>
  );
}

function download(rows: LogEntry[], format: "json" | "csv") {
  const columns = [
    "id",
    "timestamp",
    "category",
    "level",
    "status",
    "workspaceId",
    "userId",
    "message",
    "durationMs",
    "cacheHits",
    "cacheLookups",
    "segmentReads",
  ] as const;
  const csv = () =>
    [
      columns.join(","),
      ...rows.map((row) =>
        columns
          .map((key) => {
            const value = String(row[key] ?? "");
            const safe = /^\s*[=+@-]/.test(value) ? `'${value}` : value;
            return `"${safe.replaceAll('"', '""')}"`;
          })
          .join(","),
      ),
    ].join("\r\n");
  const link = document.createElement("a");
  const isCsv = format === "csv";
  link.href = URL.createObjectURL(
    new Blob([isCsv ? csv() : json(rows)], { type: isCsv ? "text/csv" : "application/json" }),
  );
  link.download = `syncbase-logs.${format}`;
  link.click();
  setTimeout(() => URL.revokeObjectURL(link.href), 1000);
}

function Advisors({ project }: ConsolePageProps) {
  const { data, status, refresh } = useLoad(() => api.advisors(project.id));
  const [category, setCategory] = useState("all");
  const toast = useToast();
  const visible = data?.advisors.filter((a) => category === "all" || category === a.category);
  async function copy(prompt: string) {
    try {
      await navigator.clipboard.writeText(prompt);
      toast({ tone: "success", title: "Agent prompt copied" });
    } catch {
      toast({ tone: "danger", title: "Could not copy the prompt" });
    }
  }
  return (
    <>
      <div {...stylex.props(s.row, s.spread)}>
        <SegmentedControl
          label="Advisor category"
          value={category}
          onValueChange={setCategory}
          options={[
            { value: "all", label: "All" },
            { value: "security", label: "Security" },
            { value: "performance", label: "Performance" },
          ]}
        />
        <Button icon={<RefreshCw size={14} />} onClick={refresh}>
          Refresh
        </Button>
      </div>
      {status}
      {visible?.length === 0 && (
        <EmptyState title="No recommendations" description="No issues found for the selected category." />
      )}
      {["security", "performance"].map((group) => {
        const entries = visible?.filter((a) => a.category === group);
        return entries?.length ? (
          <Card key={group}>
            <CardHeader>
              {group === "security" ? "Security" : "Performance"}
              <Badge>{entries.length}</Badge>
            </CardHeader>
            {entries.map((a) => (
              <CardBody key={a.id} xstyle={[s.row, s.spread, s.line]}>
                <div {...stylex.props(s.compact, s.grow)}>
                  <div {...stylex.props(s.row)}>
                    <Badge tone={a.severity === "warning" ? "warning" : "info"}>{a.severity}</Badge>
                    {a.title}
                  </div>
                  <span {...stylex.props(s.muted)}>{a.detail}</span>
                </div>
                <Button icon={<Copy size={14} />} onClick={() => copy(a.agentPrompt)}>
                  Copy prompt for coding agent
                </Button>
              </CardBody>
            ))}
          </Card>
        ) : null;
      })}
    </>
  );
}

const styles = stylex.create({
  filters: { gridTemplateColumns: "repeat(auto-fit,minmax(min(100%, 146px),1fr))", gap: 10 },
  user: { display: "block", maxWidth: 96, overflow: "hidden", textOverflow: "ellipsis" },
  message: { whiteSpace: "normal", minWidth: 120, overflowWrap: "anywhere", paddingBlock: 4 },
});
