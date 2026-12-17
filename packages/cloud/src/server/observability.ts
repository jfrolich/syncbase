import type { Advisor, LogEntry, Overview, Provision, TelemetryPoint, WorkspaceDetail } from "../shared/types.ts";

export function advisors(config: Provision, workspaces: WorkspaceDetail[] = []): Advisor[] {
  const result: Advisor[] = [];
  for (const [name, model] of Object.entries(config.schema.models)) {
    const policy = config.policies[name];
    if (!policy || !policy.enforceSyncGroups || Object.values(policy.rules).some(p => p.type === "allowAll")) {
      result.push({ id: `access:${name}`, category: "security", severity: "warning", title: `Review ${name} writes`,
        detail: "Some writes may only require workspace access and group membership.",
        agentPrompt: `Review ${name} permissions. Require ownership or an editor role for writes and simulate both allowed and denied updates before publishing.` });
    }
    if (model.loadStrategy === "partial" && !model.indexes.length && !model.fields.some(f => f.indexed || f.fullText)) {
      result.push({ id: `index:${name}`, category: "performance", severity: "info", title: `Index ${name} lookups`,
        detail: "This partially loaded model has no secondary index.", agentPrompt: `Inspect ${name} query plans and add an index for the most common filter.` });
    }
  }
  if (config.partitions.strategy === "single" && workspaces.some(w => w.partitions.some(p => p.hotEvents > 100 || p.headSeq >= 10000))) {
    result.push({ id: "partition", category: "performance", severity: "info", title: "Review write distribution",
      detail: "All writes in a workspace share a single partition.", agentPrompt: "Measure the busiest models and plan a migration to independent partitions." });
  }
  const totalRows = workspaces.reduce((sum, w) => sum + w.partitions.reduce((n, p) => n + p.rows, 0), 0);
  if (totalRows >= 5000 && Object.values(config.schema.models).some(m => m.loadStrategy === "instant")) {
    result.push({ id: "load-strategy", category: "performance", severity: "warning", title: "Large instant bootstrap",
      detail: "Workspaces hold thousands of rows with instant-loaded models.",
      agentPrompt: "Switch high-volume models from loadStrategy 'instant' to 'partial' and add secondary indexes for common queries." });
  }
  for (const w of workspaces) {
    if (w.partitions.some(p => p.segments >= 12)) {
      result.push({ id: `compact:${w.id}`, category: "performance", severity: "info", title: `Compact workspace ${w.id}`,
        detail: "Multiple uncompacted segments can increase query read amplification.",
        agentPrompt: `Trigger compaction on workspace ${w.id} and inspect query plans with /sync/explain.` });
    }
  }
  return result;
}
function bucketSeries(logs: LogEntry[], count = 12): TelemetryPoint[] {
  if (!logs.length) return [];
  let min = logs[0]!.timestamp;
  let max = min;
  for (const l of logs) {
    if (l.timestamp < min) min = l.timestamp;
    if (l.timestamp > max) max = l.timestamp;
  }
  const span = Math.max(max - min, count * 60_000);
  const step = Math.max(1000, Math.ceil(span / count));
  const start = max - step * (count - 1);
  const acc = Array.from({ length: count }, (_, i) => ({
    bucket: start + i * step,
    requests: 0,
    errors: 0,
    durSum: 0,
    durCount: 0,
  }));
  for (const l of logs) {
    const idx = Math.max(0, Math.min(count - 1, Math.floor((l.timestamp - start) / step)));
    const b = acc[idx]!;
    b.requests++;
    if (l.status >= 400 || l.level === "error") b.errors++;
    if (typeof l.durationMs === "number") {
      b.durSum += l.durationMs;
      b.durCount++;
    }
  }
  return acc.map(b => ({
    bucket: b.bucket,
    requests: b.requests,
    errors: b.errors,
    avgLatencyMs: b.durCount ? Math.round(b.durSum / b.durCount) : 0,
  }));
}
export function overview(
  config: Provision,
  workspaces: WorkspaceDetail[],
  logs: LogEntry[],
  extras: { modelCounts?: Record<string, number>; storageBuckets?: number; webhooksCount?: number; snapshotsCount?: number } = {},
): Overview {
  const partitions = workspaces.flatMap(w => w.partitions);
  const sum = (key: "rows" | "segments" | "headSeq" | "storageBytes") => partitions.reduce((n, p) => n + p[key], 0);
  const times = logs.flatMap(l => l.durationMs ?? []).sort((a, b) => a - b);
  const percentile = (p: number) => times[Math.ceil(times.length * p) - 1]!;
  const lookups = logs.reduce((n, l) => n + (l.cacheLookups ?? 0), 0);
  return {
    workspaces: workspaces.length, rows: sum("rows"), writes: sum("headSeq"), segments: sum("segments"), storageBytes: sum("storageBytes"),
    activeConnections: workspaces.reduce((n, w) => n + w.activeConnections, 0),
    edgeCacheHitRate: lookups ? logs.reduce((n, l) => n + (l.cacheHits ?? 0), 0) / lookups : null,
    latency: times.length ? { p50: percentile(.5), p95: percentile(.95), p99: percentile(.99) } : null,
    recentLogs: logs.slice(0, 10), advisors: advisors(config, workspaces).slice(0, 5),
    timeSeries: bucketSeries(logs),
    modelCounts: extras.modelCounts,
    storageBuckets: extras.storageBuckets,
    webhooksCount: extras.webhooksCount,
    snapshotsCount: extras.snapshotsCount,
  };
}
