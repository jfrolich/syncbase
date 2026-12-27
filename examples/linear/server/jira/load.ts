/**
 * Stage 2 of the Jira import: builds a Linear demo workspace from the extracted issues
 * (`extract.ts`) and stores it on disk, the way a server writes it to object storage.
 *
 *   bun examples/linear/server/jira/load.ts <issues.ndjson> <out dir> [--issues 1000000] [--comments 20]
 *
 * Teams are the largest Jira projects, added until the workspace has `--issues` issues. Each
 * issue keeps its Jira key, title, description (as rich text), status, priority, story points,
 * labels and components, assignee and up to `--comments` comments. The most used sprints become
 * cycles and the most used fix versions projects. Anonymised users get made-up names.
 *
 * Writes `<out>/store` (segments, as `FileSystemObjectStore`) and `<out>/workspace.json`; the dev
 * server serves it with `LINEAR_WORKSPACE=<out>`.
 */

import { Database } from "bun:sqlite";
import { createReadStream, mkdirSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import path from "node:path";
import * as Y from "yjs";
import { type MutationOp, type PendingMutation, type RustWasmModule, buildSchemaDescriptor, stableId } from "@syncbase/client";
import { RustEngine, type SqlStorageLike, WorkspaceSequencer, compactIndexUntilDone, createWasmSegmentCodec, workspaceStoragePrefix } from "@syncbase/cf";
import { FileSystemObjectStore } from "@syncbase/node";
import { loadSyncbaseWasm } from "@syncbase/wasm";
import type { LinearPriority, LinearStatus } from "../../src/shared/models.ts";
import { LINEAR_MODELS } from "../../src/shared/models.ts";
import { DESCRIPTION_FRAGMENT, writeRichText } from "../../src/shared/rich-text.ts";
import { linearSeedMutations, rankKey } from "../seed.ts";
import type { JiraIssue } from "./types.ts";

export const JIRA_WORKSPACE_ID = "linear-jira-2";

/** `workspace.json`: what the dev server needs to serve the workspace. */
export interface JiraWorkspaceInfo {
  workspaceId: string;
  syncGroups: string[];
  teams: Array<{ id: string; key: string; name: string; repo: string; issues: number }>;
  issues: number;
  comments: number;
  users: number;
  loadMs: number;
  source: string;
}

const COMMIT_MUTATIONS = 500;
const MAX_CYCLES = 8;
const MAX_PROJECTS = 12;
const MAX_USERS = 5_000;
const RESTART_EVERY_ISSUES = 25_000;
const CHUNK_ISSUES = 150_000;
const PLAN_FILE = "plan.json";
const COLORS = ["#5e6ad2", "#e5484d", "#26b5ce", "#30a46c", "#f2994a", "#bb87fc", "#e57fbe", "#f2c94c", "#4cb782", "#eb5757"];
const FIRST = ["Ada", "Ben", "Chloe", "Dev", "Elena", "Femi", "Grace", "Hugo", "Ines", "Jonas", "Kai", "Lena", "Marco", "Nora", "Omar", "Priya", "Quinn", "Rosa", "Sam", "Tara", "Umar", "Vera", "Wei", "Xena", "Yusuf", "Zoe", "Aiko", "Bruno", "Carla", "Diego", "Emma", "Farah", "Goran", "Hana", "Ivan", "Julia", "Kofi", "Lucia", "Mateo", "Nina", "Oskar", "Paula", "Rafael", "Sofia", "Tomas", "Uma", "Viktor", "Willa", "Yara", "Zane"];
const LAST = ["Abara", "Berg", "Costa", "Dubois", "Eriksen", "Fischer", "Garcia", "Haddad", "Ito", "Jansen", "Kowalski", "Larsen", "Moreau", "Nakamura", "Okafor", "Petrov", "Quist", "Rossi", "Silva", "Tanaka", "Ueda", "Varga", "Weber", "Xu", "Yilmaz", "Zhang", "Andersen", "Bianchi", "Chen", "Dimitrov", "Evans", "Ferreira", "Gupta", "Horvat", "Ivanova", "Jung", "Kim", "Lopez", "Meyer", "Novak", "Olsen", "Park", "Reyes", "Schmidt", "Torres", "Ulrich", "Vos", "Walsh", "Young", "Zimmer"];

function hash32(value: string): number {
  let h = 0x811c9dc5;
  for (let i = 0; i < value.length; i++) h = Math.imul(h ^ value.charCodeAt(i), 0x01000193);
  return h >>> 0;
}

function memorySql(): SqlStorageLike {
  const db = new Database(":memory:");
  return {
    exec<T = Record<string, unknown>>(query: string, ...bindings: unknown[]) {
      const stmt = db.query(query);
      if (/^\s*SELECT/i.test(query)) return { toArray: () => stmt.all(...(bindings as any[])) as T[] };
      stmt.run(...(bindings as any[]));
      return { toArray: () => [] };
    },
    transactionSync<T>(fn: () => T): T {
      return db.transaction(fn)();
    },
  };
}

/** One issue per line. Split on `\n` only: Bun's `node:readline` also breaks lines at U+2028, which JSON leaves unescaped. */
async function* readLines(file: string): AsyncGenerator<string> {
  const decoder = new TextDecoder();
  let rest = "";
  for await (const chunk of createReadStream(file, { highWaterMark: 1 << 22 })) {
    const lines = (rest + decoder.decode(chunk as Buffer, { stream: true })).split("\n");
    rest = lines.pop()!;
    for (const line of lines) if (line) yield line;
  }
  if (rest) yield rest;
}

/** Team IDs by name: every line asks for one. */
const teamIdsByName = new Map<string, string>();
function teamIdOf(i: Pick<JiraIssue, "repo" | "projectKey">): string {
  const name = `${i.repo}-${i.projectKey}`.toLowerCase();
  const id = teamIdsByName.get(name) ?? stableId(name);
  teamIdsByName.set(name, id);
  return id;
}

/** The team of an issue line without parsing it: `extract.ts` writes `repo`, `key` and `projectKey` first. */
function teamOfLine(line: string): string {
  const m = /^\{"repo":"([^"]*)","key":"[^"]*","projectKey":"([^"]*)"/.exec(line);
  return m ? teamIdOf({ repo: m[1]!, projectKey: m[2]! }) : "";
}

/** Jira resolutions that mean the work was done; any other resolution is a cancel. */
const DONE_RESOLUTION = /fix|done|resolv|implement|complete|deliver|release/i;

export function linearStatus(i: Pick<JiraIssue, "status" | "statusCategory" | "resolution">): LinearStatus {
  if (i.statusCategory === "done") return !i.resolution || DONE_RESOLUTION.test(i.resolution) ? "done" : "canceled";
  if (i.statusCategory === "indeterminate") return /review|verif|test|qa|feedback/i.test(i.status) ? "in_review" : "in_progress";
  return /^(to ?do|selected|ready|reopened|accepted|confirmed|committed)/i.test(i.status) ? "todo" : "backlog";
}

export function linearPriority(p: string | null): LinearPriority {
  if (!p) return 0;
  if (/blocker|highest|urgent|^p0|^p1/i.test(p)) return 1;
  if (/critical|high|^p2/i.test(p)) return 2;
  if (/major|medium|normal|^p3/i.test(p)) return 3;
  if (/minor|low|trivial|^p4|^p5/i.test(p)) return 4;
  return 0;
}

/** Jira wiki markup to the Markdown subset the rich-text editor reads (`writeRichText`). */
export function jiraToMarkdown(s: string): string {
  return s
    .replace(/\r\n?/g, "\n")
    .replace(/\{(code|noformat|quote|panel)(:[^}]*)?\}/g, "")
    .replace(/^[ \t]*#+[ \t]+/gm, "1. ")
    .replace(/^[ \t]*h([1-6])\.[ \t]*/gm, (_, n: string) => `${"#".repeat(Math.min(3, Number(n)))} `)
    .replace(/^[ \t]*[*-]+[ \t]+/gm, "- ")
    .replace(/\{\{([^}\n]+)\}\}/g, "`$1`")
    .replace(/\n{3,}/g, "\n\n")
    .trim();
}

function richText(markdown: string): Uint8Array {
  const doc = new Y.Doc();
  writeRichText(doc.getXmlFragment(DESCRIPTION_FRAGMENT), markdown);
  return Y.encodeStateAsUpdate(doc);
}

function dateLabel(ms: number): string {
  return ms ? new Date(ms).toLocaleDateString("en-US", { month: "short", day: "numeric", year: "numeric" }) : "";
}

function arg(name: string, fallback: number): number {
  const at = process.argv.indexOf(`--${name}`);
  return at > 0 ? Number(process.argv[at + 1]) : fallback;
}

/** What every loader process needs: the teams, and the ids that users, sprints and fix versions map to. */
interface Plan {
  teams: JiraWorkspaceInfo["teams"];
  maxComments: number;
  /** User UUID to `User` id. */
  users: Record<string, string>;
  /** `<repo>:<sprint id>` to `Cycle` id. */
  cycles: Record<string, string>;
  /** `<team id>:<fix version>` to `Project` id. */
  versions: Record<string, string>;
}

/** Passes 1 and 2: the teams, then their users, sprints and fix versions by use; and the rows they become. */
async function makePlan(input: string, targetIssues: number, maxComments: number): Promise<{ plan: Plan; global: MutationOp[] }> {
  const projects = new Map<string, Plan["teams"][number]>();
  for await (const line of readLines(input)) {
    const i = JSON.parse(line) as JiraIssue;
    const id = teamIdOf(i);
    const p = projects.get(id) ?? { id, key: i.projectKey, name: i.projectName, repo: i.repo, issues: 0 };
    p.issues++;
    projects.set(id, p);
  }
  const teams: Plan["teams"] = [];
  let selected = 0;
  for (const p of [...projects.values()].sort((a, b) => b.issues - a.issues)) {
    if (selected >= targetIssues) break;
    teams.push(p);
    selected += p.issues;
  }
  const teamIds = new Set(teams.map((t) => t.id));
  console.error(`[jira] ${teams.length} teams, ${selected} issues: ${teams.map((t) => `${t.key} ${t.issues}`).join(", ")}`);

  const userUse = new Map<string, number>();
  const sprintUse = new Map<string, { name: string; state: string; startDate: number; teams: Map<string, number>; issues: number }>();
  type VersionUse = { team: string; version: string; issues: number; done: number };
  const versionUse = new Map<string, VersionUse>();
  for await (const line of readLines(input)) {
    if (!teamIds.has(teamOfLine(line))) continue;
    const i = JSON.parse(line) as JiraIssue;
    const team = teamIdOf(i);
    if (i.assignee) userUse.set(i.assignee, (userUse.get(i.assignee) ?? 0) + 3);
    for (const c of i.comments.slice(0, maxComments)) if (c.author) userUse.set(c.author, (userUse.get(c.author) ?? 0) + 1);
    for (const s of i.sprints) {
      const key = `${i.repo}:${s.id}`;
      const u = sprintUse.get(key) ?? { name: s.name, state: s.state, startDate: s.startDate, teams: new Map(), issues: 0 };
      u.issues++;
      u.teams.set(team, (u.teams.get(team) ?? 0) + 1);
      sprintUse.set(key, u);
    }
    for (const v of i.fixVersions) {
      const key = `${team}:${v}`;
      const u = versionUse.get(key) ?? { team, version: v, issues: 0, done: 0 };
      u.issues++;
      if (i.statusCategory === "done") u.done++;
      versionUse.set(key, u);
    }
  }
  const users = [...userUse.entries()].sort((a, b) => b[1] - a[1]).slice(0, MAX_USERS).map(([uuid]) => uuid);
  const cycles = [...sprintUse.entries()].sort((a, b) => b[1].issues - a[1].issues).slice(0, MAX_CYCLES);
  const perTeam = new Map<string, number>();
  const versions: Array<[string, VersionUse]> = [];
  for (const [key, v] of [...versionUse.entries()].sort((a, b) => b[1].issues - a[1].issues)) {
    if (versions.length >= MAX_PROJECTS) break;
    if ((perTeam.get(v.team) ?? 0) >= 2) continue;
    perTeam.set(v.team, (perTeam.get(v.team) ?? 0) + 1);
    versions.push([key, v]);
  }

  // The workspace's teams, users, cycles and projects: visible to every member (no sync group).
  const global: MutationOp[] = [
    ...linearSeedMutations()
      .map((m) => m.op)
      .filter((op) => op.op === "put" && op.model === "User"),
    ...teams.map((t): MutationOp => {
      const color = COLORS[hash32(t.id) % COLORS.length]!;
      return { op: "put", model: "Team", id: t.id, fields: { name: t.name, key: t.key, icon: t.key[0]!, color }, syncGroups: [] };
    }),
    ...users.map((uuid): MutationOp => {
      const h = hash32(uuid);
      const first = FIRST[h % FIRST.length]!;
      const last = LAST[(h >>> 8) % LAST.length]!;
      const fields = { name: `${first} ${last}`, handle: `${first}.${last}.${uuid.slice(0, 4)}`.toLowerCase(), color: COLORS[(h >>> 16) % COLORS.length]! };
      return { op: "put", model: "User", id: stableId(uuid), fields, syncGroups: [] };
    }),
    ...cycles.map(([, s], k): MutationOp => {
      const teamId = [...s.teams.entries()].sort((a, b) => b[1] - a[1])[0]![0];
      const fields = { name: s.name, teamId, rangeLabel: dateLabel(s.startDate), active: s.state.toUpperCase() === "ACTIVE" };
      return { op: "put", model: "Cycle", id: stableId("cycle", String(k)), fields, syncGroups: [] };
    }),
    ...versions.map(([key, v], k): MutationOp => {
      const team = projects.get(v.team)!;
      const fields = { name: `${team.key} ${v.version}`, status: v.done / v.issues > 0.9 ? "Completed" : "In Progress", color: COLORS[hash32(key) % COLORS.length]!, targetDate: "" };
      return { op: "put", model: "Project", id: stableId("project", String(k)), fields, syncGroups: [] };
    }),
  ];
  const plan: Plan = {
    teams,
    maxComments,
    users: Object.fromEntries(users.map((uuid) => [uuid, stableId(uuid)])),
    cycles: Object.fromEntries(cycles.map(([key], k) => [key, stableId("cycle", String(k))])),
    versions: Object.fromEntries(versions.map(([key], k) => [key, stableId("project", String(k))])),
  };
  return { plan, global };
}

/**
 * Commits mutations through a `WorkspaceSequencer` over the workspace's store, as a server does.
 *
 * The sequencer evicts loaded rows after each consolidation once it holds `maxLoadedRows`, which
 * dominates a long load; a higher limit and a restart every 25k issues (about 90k rows with their
 * comments: a new engine over the same WAL and store, as a Durable Object restart does) keep it
 * fast (benchmarks/search/README.md). Larger consolidations and no delta packs (nobody catches up
 * from this history) make it faster still and the store smaller.
 */
async function openWriter(outDir: string, name: string) {
  const store = new FileSystemObjectStore(path.join(outDir, "store"));
  const schema = buildSchemaDescriptor(LINEAR_MODELS);
  const wasm = await loadSyncbaseWasm();
  const codec = createWasmSegmentCodec(wasm);
  const sql = memorySql();
  let engine!: RustEngine;
  const open = () => {
    engine = new RustEngine(wasm as unknown as RustWasmModule, schema);
    return new WorkspaceSequencer({ workspaceId: JIRA_WORKSPACE_ID, schema, sql, objectStore: store, r2: store, wasm, engine, segmentCodec: codec, autoCompaction: true, maxLoadedRows: 100_000, flushThresholdEvents: 5_000, flushThresholdBytes: 4 << 20, deltaPacks: false });
  };
  let seq = open();
  let localSeq = 0;
  const pending: PendingMutation[] = [];
  const pendingGroups = new Set<string>();
  const commit = async () => {
    if (pending.length === 0) return;
    const res = await seq.commitBatch({ userId: "jira-import", syncGroups: [...pendingGroups], mutations: pending.splice(0) });
    if (res.rejected?.length) throw new Error(`rejected: ${JSON.stringify(res.rejected[0])}`);
    pendingGroups.clear();
  };
  return {
    store,
    schema,
    codec,
    get sequencer() {
      return seq;
    },
    async push(op: MutationOp, group?: string) {
      // Ids must be unique across processes: the store keeps committed ids for deduplication.
      pending.push({ localSeq: ++localSeq, clientEventId: `jira-${name}-${localSeq}`, op });
      if (group) pendingGroups.add(group);
      if (pending.length >= COMMIT_MUTATIONS) await commit();
    },
    async restart() {
      await commit();
      await seq.waitForBackgroundWork();
      engine.raw.free?.();
      seq = open();
    },
    /** Write everything to the store: a later process opens it from there, with an empty WAL. */
    async flush() {
      await commit();
      await seq.flushL0ToR2();
      await seq.waitForBackgroundWork();
      engine.raw.free?.();
    },
  };
}

/** Pass 3 for the `from`-th to `to`-th issue of the plan's teams, in one process (`--chunk`). */
async function loadChunk(input: string, outDir: string, from: number, to: number) {
  const plan = JSON.parse(readFileSync(path.join(outDir, PLAN_FILE), "utf8")) as Plan;
  const teamIds = new Set(plan.teams.map((t) => t.id));
  const w = await openWriter(outDir, String(from));
  let index = -1;
  let issues = 0;
  let comments = 0;
  for await (const line of readLines(input)) {
    if (!teamIds.has(teamOfLine(line))) continue;
    if (++index < from) continue;
    if (index >= to) break;
    const i = JSON.parse(line) as JiraIssue;
    const teamId = teamIdOf(i);
    const id = stableId(`${i.repo}-${i.key}`.toLowerCase());
    const group = `team:${teamId}`;
    const syncGroups = [group];
    const cycleId = i.sprints.map((s) => plan.cycles[`${i.repo}:${s.id}`]).find(Boolean) ?? "";
    const projectId = i.fixVersions.map((v) => plan.versions[`${teamId}:${v}`]).find(Boolean) ?? "";
    const fields = {
      identifier: i.key,
      title: i.summary || i.key,
      status: linearStatus(i),
      priority: linearPriority(i.priority),
      estimate: i.storyPoints ? Math.max(0, Math.min(21, Math.round(i.storyPoints))) : 0,
      // Recently updated issues first; issues made in the demo go above them.
      sortKey: rankKey(Math.max(0, 4_000_000_000 - Math.floor(i.updated / 1000))),
      labels: [...new Set([...i.labels, ...i.components])].slice(0, 4),
      teamId,
      assigneeId: (i.assignee && plan.users[i.assignee]) || "",
      cycleId,
      projectId,
    };
    await w.push({ op: "put", model: "Issue", id, fields, syncGroups }, group);
    const markdown = jiraToMarkdown(i.description);
    if (markdown) await w.push({ op: "crdtUpdate", model: "Issue", id, field: "description", update: richText(markdown), syncGroups }, group);
    for (const [k, c] of i.comments.slice(0, plan.maxComments).entries()) {
      const comment = { issueId: id, teamId, authorId: (c.author && plan.users[c.author]) || "", body: c.body, createdAt: c.created };
      await w.push({ op: "put", model: "Comment", id: stableId(id, `c${k}`), fields: comment, syncGroups }, group);
      comments++;
    }
    if (++issues % RESTART_EVERY_ISSUES === 0) await w.restart();
  }
  await w.flush();
  console.log(JSON.stringify({ issues, comments }));
}

async function main() {
  if (process.argv[2] === "--chunk") {
    const [input, outDir, from, to] = process.argv.slice(3);
    return loadChunk(input!, outDir!, Number(from), Number(to));
  }
  const [input, outDir] = process.argv.slice(2).filter((a, k, all) => !a.startsWith("--") && !all[k - 1]?.startsWith("--"));
  if (!input || !outDir) throw new Error("usage: load.ts <issues.ndjson> <out dir> [--issues N] [--comments N]");
  const started = performance.now();
  const { plan, global } = await makePlan(input, arg("issues", 1_000_000), arg("comments", 20));

  rmSync(outDir, { recursive: true, force: true });
  mkdirSync(outDir, { recursive: true });
  writeFileSync(path.join(outDir, PLAN_FILE), JSON.stringify(plan));
  const first = await openWriter(outDir, "global");
  for (const op of global) await first.push(op);
  await first.flush();

  // Pass 3 in processes of `CHUNK_ISSUES` issues each: a process's memory grows with what it has
  // loaded, so a million issues do not fit in a few GB in one process.
  const selected = plan.teams.reduce((n, t) => n + t.issues, 0);
  let issues = 0;
  let comments = 0;
  for (let from = 0; from < selected; from += CHUNK_ISSUES) {
    const child = Bun.spawn([process.execPath, import.meta.path, "--chunk", input, outDir, String(from), String(from + CHUNK_ISSUES)], { stdout: "pipe", stderr: "inherit" });
    const out = await new Response(child.stdout).text();
    if ((await child.exited) !== 0) throw new Error(`loading issues ${from}+ failed`);
    const done = JSON.parse(out) as { issues: number; comments: number };
    issues += done.issues;
    comments += done.comments;
    console.error(`[jira] ${issues} issues, ${comments} comments, ${Math.round((performance.now() - started) / 1000)} s`);
  }

  // Compact what the processes wrote, as the server does in the background.
  const last = await openWriter(outDir, "compact");
  await last.sequencer.ensureInitialized();
  for (let k = 0; k < 8; k++) {
    const res = await last.sequencer.compactLeveled();
    if (!res.some((r) => r.status === "compacted")) break;
  }
  await last.sequencer.waitForBackgroundWork();
  await compactIndexUntilDone({ store: last.store, prefix: workspaceStoragePrefix(JIRA_WORKSPACE_ID), schema: last.schema, codec: last.codec, options: { force: true, checkpointLifetimeMs: 0 } });

  rmSync(path.join(outDir, PLAN_FILE));
  const info: JiraWorkspaceInfo = {
    workspaceId: JIRA_WORKSPACE_ID,
    syncGroups: plan.teams.map((t) => `team:${t.id}`),
    teams: plan.teams,
    issues,
    comments,
    users: Object.keys(plan.users).length,
    loadMs: Math.round(performance.now() - started),
    source: "The Public Jira Dataset (Montgomery, Lüders, Maalej, MSR 2022), CC BY 4.0, https://zenodo.org/records/15719919",
  };
  writeFileSync(path.join(outDir, "workspace.json"), JSON.stringify(info, null, 2));
  console.error(`[jira] done: ${issues} issues, ${comments} comments, ${info.users} users in ${Math.round(info.loadMs / 1000)} s`);
}

if (import.meta.main) await main();
