import { Button as BaseButton } from "@base-ui/react/button";
import * as stylex from "@stylexjs/stylex";
import { Alert, Badge, Button, Card, CardBody, CardHeader, DataTable, EmptyState, StatCard } from "@syncbase/ui";
import { color, font, radius, shadow, text } from "@syncbase/ui/tokens.stylex";
import {
  Activity,
  Archive,
  ArrowUpRight,
  BarChart3,
  ChevronRight,
  Database,
  Gauge,
  HardDrive,
  Layers,
  Radio,
  Rows3,
  Table,
  Webhook,
  Zap,
} from "lucide-react";
import { useEffect, useState } from "react";
import type { PartitionConfig, TelemetryPoint } from "../../shared/types.ts";
import { api } from "../api.ts";
import type { ConsolePageProps } from "../context.ts";
import { bytes, CopyButton, Health, ModelBadges, Status, timestamp, ui, useResource } from "../lib/common.tsx";
import { useControlSync } from "../lib/control-sync.tsx";
import { Handoff } from "../shell/Dialogs.tsx";

function rule(config: PartitionConfig, name: string) {
  switch (config.strategy) {
    case "field":
      return config.fields[name] ? `By ${config.fields[name]}` : "core";
    case "model":
      return config.mapping[name] ?? "core";
    case "hash":
      return `${config.shardCount} shards`;
    case "syncGroup":
      return config.modelOverrides?.[name] ?? "By sync group";
    case "single":
      return "Single partition";
  }
}

function Onboarding({ project, onRefreshProject }: ConsolePageProps) {
  const [failed, setFailed] = useState(false);
  const { ready } = useControlSync();
  useEffect(() => {
    if (ready) return;
    let active = true;
    const timer = setInterval(async () => {
      if (document.hidden) return;
      try {
        const { schema } = await api.schema(project.id);
        if (!active) return;
        setFailed(false);
        if (Object.keys(schema.models).length) await onRefreshProject();
      } catch {
        if (active) setFailed(true);
      }
    }, 4000);
    return () => {
      active = false;
      clearInterval(timer);
    };
  }, [project.id, onRefreshProject, ready]);
  return (
    <Card xstyle={styles.onboarding}>
      <CardBody xstyle={ui.stack}>
        <div {...stylex.props(ui.row, ui.between, ui.wrap)}>
          <h2 {...stylex.props(ui.heading)}>Ready for your coding agent</h2>
          <div {...stylex.props(ui.row)}>
            {!ready && <Badge dot tone={failed ? "warning" : "success"}>
              {failed ? "Retrying" : "Auto-checking"}
            </Badge>}
            <Button size="sm" onClick={onRefreshProject}>
              Check for schema
            </Button>
          </div>
        </div>
        <div {...stylex.props(ui.muted)}>
          Set <code>SYNCBASE_SECRET_KEY</code> in your server environment, then paste this prompt into your coding
          agent. Models will appear here automatically.
        </div>
        <Handoff project={project} />
      </CardBody>
    </Card>
  );
}

function bucketLabel(ts: number) {
  return new Date(ts).toLocaleTimeString(undefined, { hour: "2-digit", minute: "2-digit" });
}

function ActivityChart({ series }: { series: TelemetryPoint[] }) {
  const totalRequests = series.reduce((sum, p) => sum + p.requests, 0);
  const totalErrors = series.reduce((sum, p) => sum + p.errors, 0);
  const weightedLatency = series.reduce((sum, p) => sum + p.avgLatencyMs * Math.max(p.requests, 1), 0);
  const activeWeight = series.reduce((sum, p) => sum + (p.requests > 0 ? p.requests : 0), 0);
  const meanLatency = activeWeight > 0 ? Math.round(weightedLatency / activeWeight) : 0;

  const width = 520;
  const height = 160;
  const padTop = 14;
  const padBottom = 22;
  const padX = 8;
  const plotW = width - padX * 2;
  const plotH = height - padTop - padBottom;
  const maxReq = Math.max(1, ...series.map((p) => p.requests));
  const maxLatency = Math.max(1, ...series.map((p) => p.avgLatencyMs));
  const step = series.length > 0 ? plotW / series.length : plotW;
  const barW = Math.max(4, Math.min(26, step * 0.62));

  const latencyPoints = series
    .map((point, index) => {
      const cx = padX + step * index + step / 2;
      const cy = padTop + plotH - (point.avgLatencyMs / maxLatency) * plotH;
      return `${cx.toFixed(1)},${cy.toFixed(1)}`;
    })
    .join(" ");

  const firstBucket = series[0];
  const midBucket = series[Math.floor(series.length / 2)];
  const lastBucket = series[series.length - 1];

  return (
    <Card>
      <CardHeader>
        <span {...stylex.props(ui.row)}>
          <Activity size={15} /> Requests & Errors
        </span>
        <div {...stylex.props(ui.row, ui.tight, ui.wrap)}>
          <Badge mono>{totalRequests.toLocaleString()} req</Badge>
          <Badge mono tone={totalErrors > 0 ? "danger" : "neutral"}>
            {totalErrors.toLocaleString()} err
          </Badge>
          <Badge mono tone="info">
            {activeWeight > 0 ? `${meanLatency} ms avg` : "—"}
          </Badge>
        </div>
      </CardHeader>
      <CardBody xstyle={styles.chartBody}>
        {!series.length || totalRequests === 0 ? (
          <EmptyState
            title="No traffic recorded yet"
            description="Request volume, error bars, and average latency trends will appear here once requests arrive."
          />
        ) : (
          <div {...stylex.props(ui.stack, ui.tight)}>
            <svg
              role="img"
              aria-label="Requests, errors, and average latency over time"
              viewBox={`0 0 ${width} ${height}`}
              {...stylex.props(styles.svg)}
            >
              {[0, 0.5, 1].map((fraction) => {
                const y = padTop + plotH * fraction;
                return (
                  <line
                    key={fraction}
                    x1={padX}
                    x2={width - padX}
                    y1={y}
                    y2={y}
                    strokeDasharray={fraction === 1 ? undefined : "3 3"}
                    {...stylex.props(styles.gridLine)}
                  />
                );
              })}
              {series.map((point, index) => {
                const x = padX + step * index + (step - barW) / 2;
                const reqH = point.requests > 0 ? Math.max(2, (point.requests / maxReq) * plotH) : 0;
                const errH = point.errors > 0 ? Math.max(2, (point.errors / maxReq) * plotH) : 0;
                const label = `${bucketLabel(point.bucket)} · ${point.requests.toLocaleString()} req · ${point.errors.toLocaleString()} err · ${Math.round(point.avgLatencyMs)} ms avg`;
                return (
                  <g key={point.bucket}>
                    <title>{label}</title>
                    {reqH > 0 && (
                      <rect
                        x={x}
                        y={padTop + plotH - reqH}
                        width={barW}
                        height={reqH}
                        rx={2.5}
                        {...stylex.props(styles.reqBar)}
                      />
                    )}
                    {errH > 0 && (
                      <rect
                        x={x}
                        y={padTop + plotH - errH}
                        width={barW}
                        height={errH}
                        rx={2.5}
                        {...stylex.props(styles.errBar)}
                      />
                    )}
                  </g>
                );
              })}
              {series.length > 1 && (
                <polyline
                  fill="none"
                  strokeWidth={2}
                  strokeLinejoin="round"
                  strokeLinecap="round"
                  points={latencyPoints}
                  {...stylex.props(styles.latencyLine)}
                />
              )}
              {series.map((point, index) => {
                if (point.avgLatencyMs <= 0) return null;
                const cx = padX + step * index + step / 2;
                const cy = padTop + plotH - (point.avgLatencyMs / maxLatency) * plotH;
                return <circle key={`dot-${point.bucket}`} cx={cx} cy={cy} r={2.5} {...stylex.props(styles.latencyDot)} />;
              })}
              {firstBucket && (
                <text x={padX} y={height - 4} textAnchor="start" {...stylex.props(styles.axisText)}>
                  {bucketLabel(firstBucket.bucket)}
                </text>
              )}
              {midBucket && series.length > 2 && (
                <text x={width / 2} y={height - 4} textAnchor="middle" {...stylex.props(styles.axisText)}>
                  {bucketLabel(midBucket.bucket)}
                </text>
              )}
              {lastBucket && series.length > 1 && (
                <text x={width - padX} y={height - 4} textAnchor="end" {...stylex.props(styles.axisText)}>
                  {bucketLabel(lastBucket.bucket)}
                </text>
              )}
            </svg>
            <div {...stylex.props(ui.row, ui.between, ui.wrap, ui.small, ui.muted)}>
              <div {...stylex.props(ui.row, ui.wrap)}>
                <span {...stylex.props(ui.row, ui.tight)}>
                  <span {...stylex.props(styles.swatch, styles.swatchAccent)} /> Requests
                </span>
                <span {...stylex.props(ui.row, ui.tight)}>
                  <span {...stylex.props(styles.swatch, styles.swatchDanger)} /> Errors
                </span>
                <span {...stylex.props(ui.row, ui.tight)}>
                  <span {...stylex.props(styles.swatch, styles.swatchLatency)} /> Avg latency (peak{" "}
                  {Math.round(maxLatency)} ms)
                </span>
              </div>
              <span {...stylex.props(ui.mono)}>Peak {maxReq.toLocaleString()} req/bucket</span>
            </div>
          </div>
        )}
      </CardBody>
    </Card>
  );
}

function ModelDistributionChart({
  modelNames,
  modelCounts,
  onSelectModel,
}: {
  modelNames: string[];
  modelCounts?: Record<string, number>;
  onSelectModel: (model: string) => void;
}) {
  const names = Array.from(new Set([...modelNames, ...Object.keys(modelCounts ?? {})]));
  const items = names
    .map((name) => ({ name, count: modelCounts?.[name] ?? 0 }))
    .sort((a, b) => b.count - a.count || a.name.localeCompare(b.name));
  const total = items.reduce((sum, item) => sum + item.count, 0);
  const maxCount = Math.max(1, ...items.map((item) => item.count));

  return (
    <Card>
      <CardHeader>
        <span {...stylex.props(ui.row)}>
          <BarChart3 size={15} /> Rows by Model
        </span>
        <Badge mono>{total.toLocaleString()} rows</Badge>
      </CardHeader>
      <CardBody xstyle={styles.chartBody}>
        {!items.length ? (
          <EmptyState title="No models yet" description="Provision a schema to visualize row counts by model." />
        ) : (
          <div {...stylex.props(styles.barList)}>
            {items.map((item) => {
              const widthPct = item.count > 0 ? Math.max(3, Math.round((item.count / maxCount) * 100)) : 0;
              const share = total > 0 ? `${Math.round((item.count / total) * 100)}%` : "0%";
              return (
                <BaseButton
                  key={item.name}
                  {...stylex.props(styles.barRow)}
                  onClick={() => onSelectModel(item.name)}
                >
                  <div {...stylex.props(ui.row, ui.between)}>
                    <span {...stylex.props(ui.mono, ui.clip)}>{item.name}</span>
                    <span {...stylex.props(ui.row, ui.tight, ui.small, ui.muted)}>
                      <span {...stylex.props(ui.mono)}>{item.count.toLocaleString()}</span>
                      <span>({share})</span>
                      <ChevronRight size={13} />
                    </span>
                  </div>
                  <svg
                    role="presentation"
                    viewBox="0 0 100 8"
                    preserveAspectRatio="none"
                    {...stylex.props(styles.barTrack)}
                  >
                    <rect x={0} y={0} width={100} height={8} rx={4} {...stylex.props(styles.barBg)} />
                    {widthPct > 0 && (
                      <rect x={0} y={0} width={widthPct} height={8} rx={4} {...stylex.props(styles.reqBar)} />
                    )}
                  </svg>
                </BaseButton>
              );
            })}
          </div>
        )}
      </CardBody>
    </Card>
  );
}

export function OverviewPage(props: ConsolePageProps) {
  const { project, workspaces, schema, partitions, schemaVersion, onNavigate } = props;
  const models = Object.values(schema.models);
  const live = useControlSync();
  const activity = live.logs?.find(l => l.category === "sync" || l.category === "compaction");
  const { data, error, reload } = useResource(() => api.overview(project.id),
    [project.id, project.configVersion, live.refreshVersion, activity?.id]);
  const latency = data?.latency;
  const storageBuckets = live.buckets?.length ?? data?.storageBuckets ?? 0;
  const webhooksCount = live.webhooks?.length ?? data?.webhooksCount ?? 0;
  const snapshotsCount = live.snapshots?.length ?? data?.snapshotsCount ?? 0;

  return (
    <div {...stylex.props(ui.page)}>
      <div {...stylex.props(ui.stack)}>
        <div {...stylex.props(ui.row, ui.wrap)}>
          <h1 {...stylex.props(ui.title, ui.break)}>{project.name}</h1>
          <Health paused={project.paused} />
          <Badge mono>Schema v{schemaVersion}</Badge>
        </div>
        {!models.length && <Onboarding {...props} />}
        {error != null && <Status error={error} reload={reload} />}
        {data ? (
          <>
            <div {...stylex.props(styles.metrics)}>
              <StatCard
                label="Workspaces"
                value={workspaces.length.toLocaleString()}
                meta={`${workspaces.filter((w) => !w.paused).length} active`}
                icon={<Layers size={15} />}
              />
              <StatCard
                label="Total rows"
                value={data.rows.toLocaleString()}
                meta={`${data.writes.toLocaleString()} writes`}
                icon={<Rows3 size={15} />}
              />
              <StatCard
                label="Active connections"
                value={data.activeConnections.toLocaleString()}
                meta="Realtime Fan-out"
                icon={<Radio size={15} />}
              />
              <StatCard
                label="Edge Cache hit rate"
                value={data.edgeCacheHitRate === null ? "—" : `${(100 * data.edgeCacheHitRate).toFixed(1)}%`}
                meta="Recent lookups"
                icon={<Zap size={15} />}
              />
              <StatCard
                label="Segment Storage"
                value={bytes(data.storageBytes)}
                meta={`${data.segments.toLocaleString()} segments`}
                icon={<Database size={15} />}
              />
              <StatCard
                label="Latency"
                value={latency ? `${latency.p50} / ${latency.p95} / ${latency.p99}` : "—"}
                meta="p50 / p95 / p99 · ms"
                icon={<Gauge size={15} />}
              />
            </div>

            <div {...stylex.props(styles.services)}>
              <BaseButton {...stylex.props(styles.serviceCard)} onClick={() => onNavigate("storage")}>
                <div {...stylex.props(ui.row, ui.between)}>
                  <span {...stylex.props(ui.row, styles.serviceTitle)}>
                    <HardDrive size={15} /> Storage
                  </span>
                  <ChevronRight size={14} {...stylex.props(styles.serviceChevron)} />
                </div>
                <div {...stylex.props(ui.row, ui.wrap)}>
                  <strong {...stylex.props(styles.serviceCount)}>{storageBuckets.toLocaleString()}</strong>
                  <span {...stylex.props(ui.muted)}>{storageBuckets === 1 ? "bucket" : "buckets"}</span>
                </div>
                <span {...stylex.props(ui.muted, ui.small)}>Workspace blob buckets, previews & signed URLs</span>
              </BaseButton>
              <BaseButton {...stylex.props(styles.serviceCard)} onClick={() => onNavigate("webhooks")}>
                <div {...stylex.props(ui.row, ui.between)}>
                  <span {...stylex.props(ui.row, styles.serviceTitle)}>
                    <Webhook size={15} /> Webhooks
                  </span>
                  <ChevronRight size={14} {...stylex.props(styles.serviceChevron)} />
                </div>
                <div {...stylex.props(ui.row, ui.wrap)}>
                  <strong {...stylex.props(styles.serviceCount)}>{webhooksCount.toLocaleString()}</strong>
                  <span {...stylex.props(ui.muted)}>{webhooksCount === 1 ? "webhook" : "webhooks"}</span>
                </div>
                <span {...stylex.props(ui.muted, ui.small)}>Configure change-event endpoints & inspect deliveries</span>
              </BaseButton>
              <BaseButton {...stylex.props(styles.serviceCard)} onClick={() => onNavigate("workspaces")}>
                <div {...stylex.props(ui.row, ui.between)}>
                  <span {...stylex.props(ui.row, styles.serviceTitle)}>
                    <Archive size={15} /> Snapshots
                  </span>
                  <ChevronRight size={14} {...stylex.props(styles.serviceChevron)} />
                </div>
                <div {...stylex.props(ui.row, ui.wrap)}>
                  <strong {...stylex.props(styles.serviceCount)}>{snapshotsCount.toLocaleString()}</strong>
                  <span {...stylex.props(ui.muted)}>{snapshotsCount === 1 ? "backup" : "backups"}</span>
                </div>
                <span {...stylex.props(ui.muted, ui.small)}>Point-in-time workspace snapshots & branching</span>
              </BaseButton>
            </div>

            <div {...stylex.props(styles.charts)}>
              <ActivityChart series={data.timeSeries ?? []} />
              <ModelDistributionChart
                modelNames={models.map((m) => m.name)}
                modelCounts={data.modelCounts}
                onSelectModel={(model) => onNavigate("data", { model })}
              />
            </div>
          </>
        ) : (
          !error && <Status />
        )}
        {!!data?.advisors.length && (
          <div {...stylex.props(ui.stack, ui.tight)}>
            <div {...stylex.props(ui.row, ui.between)}>
              <strong>Advisors</strong>
              <Button size="sm" variant="ghost" onClick={() => onNavigate("logs")}>
                View all advisors <ArrowUpRight size={13} />
              </Button>
            </div>
            {data.advisors.slice(0, 2).map((a) => (
              <Alert
                key={a.id}
                xstyle={ui.wrap}
                tone={a.severity}
                title={a.title}
                description={a.detail}
                action={<CopyButton value={a.agentPrompt} label="Copy agent fix prompt" />}
              />
            ))}
          </div>
        )}
        <div {...stylex.props(styles.summaries)}>
          <Card>
            <CardHeader>
              <span {...stylex.props(ui.row)}>
                <Table size={15} /> Models & data <Badge>{models.length}</Badge>
              </span>
              <Button size="sm" variant="ghost" onClick={() => onNavigate("schema")}>
                Schema <ChevronRight size={13} />
              </Button>
            </CardHeader>
            <div {...stylex.props(styles.list)}>
              {models.length ? (
                models.map((m) => {
                  const rowCount = data?.modelCounts?.[m.name];
                  return (
                    <BaseButton
                      key={m.name}
                      {...stylex.props(styles.model)}
                      onClick={() => onNavigate("data", { model: m.name })}
                    >
                      <div {...stylex.props(ui.row, ui.between)}>
                        <span {...stylex.props(ui.row, ui.tight, ui.clip)}>
                          <strong {...stylex.props(ui.mono, ui.clip)}>{m.name}</strong>
                          {rowCount !== undefined && (
                            <Badge mono>
                              {rowCount.toLocaleString()} {rowCount === 1 ? "row" : "rows"}
                            </Badge>
                          )}
                        </span>
                        <span {...stylex.props(ui.row, ui.small, ui.muted)}>
                          {rule(partitions, m.name)} <ChevronRight size={13} />
                        </span>
                      </div>
                      <ModelBadges model={m} />
                    </BaseButton>
                  );
                })
              ) : (
                <EmptyState title="No models yet" description="Provision your schema to start exploring data." />
              )}
            </div>
          </Card>
          <Card>
            <CardHeader>
              <span {...stylex.props(ui.row)}>
                <Activity size={15} /> Workspace health
              </span>
              <Button size="sm" variant="ghost" onClick={() => onNavigate("workspaces")}>
                Manage <ChevronRight size={13} />
              </Button>
            </CardHeader>
            <div {...stylex.props(styles.list)}>
              {workspaces.map((w) => (
                <div {...stylex.props(ui.row, ui.pad, ui.inset)} key={w.id}>
                  <div {...stylex.props(ui.grow)}>
                    <div {...stylex.props(ui.clip)}>{w.name}</div>
                    <div {...stylex.props(ui.muted, ui.mono, ui.clip)}>{w.id}</div>
                  </div>
                  <Health paused={w.paused} />
                  <Button
                    variant="ghost"
                    iconOnly
                    aria-label={`Explore ${w.name}`}
                    onClick={() => onNavigate(w.paused ? "workspaces" : "data", { workspaceId: w.id })}
                  >
                    <ArrowUpRight size={15} />
                  </Button>
                </div>
              ))}
              {!workspaces.length && <EmptyState title="No workspaces" />}
            </div>
          </Card>
        </div>
        <Card xstyle={styles.activity}>
          <CardHeader>
            Recent activity
            <Button size="sm" variant="ghost" onClick={() => onNavigate("logs")}>
              Logs & Advisors <ChevronRight size={13} />
            </Button>
          </CardHeader>
          <DataTable
            label="Recent activity"
            rows={live.logs?.slice(0, 10) ?? data?.recentLogs ?? []}
            getRowId={(l) => l.id}
            emptyState={<EmptyState title="No recent activity" />}
            columns={[
              {
                id: "time",
                header: "Time",
                cell: (l) => <span {...stylex.props(ui.muted)}>{timestamp(l.timestamp)}</span>,
              },
              { id: "category", header: "Category", cell: (l) => <Badge>{l.category}</Badge> },
              {
                id: "status",
                header: "Status",
                cell: (l) => (
                  <Badge mono tone={l.status >= 500 ? "danger" : l.status >= 400 ? "warning" : "success"}>
                    {l.status}
                  </Badge>
                ),
              },
              { id: "message", header: "Event", cell: (l) => <span {...stylex.props(ui.mono)}>{l.message}</span> },
              { id: "workspace", header: "Workspace", cell: (l) => l.workspaceId ?? "—" },
              {
                id: "duration",
                header: "Duration",
                align: "right",
                cell: (l) => (l.durationMs == null ? "—" : `${l.durationMs} ms`),
              },
            ]}
          />
        </Card>
      </div>
    </div>
  );
}
const styles = stylex.create({
  onboarding: { borderColor: color.borderFocus },
  metrics: {
    display: "grid",
    gridTemplateColumns: {
      default: "repeat(6,minmax(0,1fr))",
      "@media (max-width: 1350px)": "repeat(3,minmax(0,1fr))",
      "@media (max-width: 610px)": "repeat(2,minmax(0,1fr))",
    },
    gap: 10,
  },
  services: {
    display: "grid",
    gridTemplateColumns: {
      default: "repeat(3,minmax(0,1fr))",
      "@media (max-width: 820px)": "minmax(0,1fr)",
    },
    gap: 10,
  },
  serviceCard: {
    display: "flex",
    flexDirection: "column",
    justifyContent: "flex-start",
    alignItems: "stretch",
    gap: 6,
    textAlign: "left",
    width: "100%",
    padding: "12px 14px",
    borderRadius: radius.lg,
    borderWidth: 1,
    borderStyle: "solid",
    borderColor: color.border,
    backgroundColor: { default: color.raised, ":hover": color.hover },
    color: color.text,
    cursor: "pointer",
    boxShadow: { default: shadow.card, ":focus-visible": shadow.focus },
  },
  serviceTitle: { fontSize: text.md, fontWeight: 600, color: color.text },
  serviceCount: { fontSize: text.xl, fontWeight: 650, letterSpacing: "-0.02em", color: color.text },
  serviceChevron: { color: color.textMuted },
  charts: {
    display: "grid",
    gridTemplateColumns: {
      default: "minmax(0,1.35fr) minmax(0,1fr)",
      "@media (max-width: 960px)": "minmax(0,1fr)",
    },
    gap: 16,
  },
  chartBody: { padding: 14 },
  svg: { width: "100%", height: "auto", display: "block", overflow: "visible" },
  gridLine: { stroke: color.border, strokeWidth: 1 },
  reqBar: { fill: color.accent },
  errBar: { fill: color.danger },
  latencyLine: { stroke: color.warning },
  latencyDot: { fill: color.warning },
  axisText: { fill: color.textMuted, fontSize: 10, fontFamily: font.mono },
  swatch: { width: 8, height: 8, borderRadius: radius.full, display: "inline-block" },
  swatchAccent: { backgroundColor: color.accent },
  swatchDanger: { backgroundColor: color.danger },
  swatchLatency: { backgroundColor: color.warning },
  barList: { display: "flex", flexDirection: "column", gap: 6, maxHeight: 220, overflow: "auto" },
  barRow: {
    display: "flex",
    flexDirection: "column",
    gap: 5,
    width: "100%",
    padding: "7px 8px",
    borderWidth: 0,
    borderRadius: radius.sm,
    backgroundColor: { default: "transparent", ":hover": color.hover },
    color: color.text,
    cursor: "pointer",
    textAlign: "left",
    boxShadow: { default: "none", ":focus-visible": shadow.focus },
  },
  barTrack: { width: "100%", height: 7, display: "block" },
  barBg: { fill: color.sunken },
  summaries: {
    display: "grid",
    gridTemplateColumns: { default: "minmax(0,1.3fr) minmax(0,1fr)", "@media (max-width: 960px)": "minmax(0,1fr)" },
    gap: 16,
  },
  list: { maxHeight: 305, overflow: "auto" },
  model: {
    backgroundColor: { default: "transparent", ":hover": color.hover },
    cursor: "pointer",
    width: "100%",
    display: "grid",
    gridTemplateColumns: "minmax(0,1fr)",
    gap: 7,
    borderWidth: 0,
    boxShadow: { default: `inset 0 -1px ${color.border}`, ":focus-visible": shadow.focus },
    padding: "12px 14px",
    borderRadius: radius.xs,
  },
  activity: { overflow: "hidden" },
});
