import type { LogEntry, LogFilters } from "./types.ts";

export function filterLogs(logs: LogEntry[], f: LogFilters) {
  const search = f.search?.toLowerCase();
  return logs.filter(l => (!f.before || l.timestamp < f.before) &&
    (["category", "level", "workspaceId", "userId", "status"] as const).every(k => f[k] === undefined || f[k] === l[k]) &&
    (!search || l.message.toLowerCase().includes(search)))
    .slice(0, Math.max(1, Math.min(500, f.limit ?? 100)));
}
