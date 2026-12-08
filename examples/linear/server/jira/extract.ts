/**
 * Stage 1 of the Jira import: reads the Public Jira Dataset's MongoDB archive and writes one
 * small JSON line per issue, with only the fields the Linear demo uses.
 *
 *   bun examples/linear/server/jira/extract.ts <mongodump-JiraReposAnon.archive> <issues.ndjson>
 *
 * The dataset: Montgomery, Lüders, Maalej, "An Alternative Issue Tracking Dataset of Public Jira
 * Repositories", MSR 2022. CC BY 4.0, https://zenodo.org/records/15719919 (user names and keys
 * are replaced by UUIDs).
 */

import { createWriteStream } from "node:fs";
import type { Document } from "bson";
import { readMongoArchive } from "./archive.ts";
import type { JiraIssue, JiraSprint } from "./types.ts";

/** Custom field ids per Jira instance (`0. DataDefinition/jira_field_information.json`). */
const CUSTOM_FIELDS: Record<string, { sprint: string; storyPoints: string[]; epic: string }> = {
  Apache: { sprint: "customfield_12310921", storyPoints: ["customfield_12310293"], epic: "customfield_12311120" },
  Hyperledger: { sprint: "customfield_10004", storyPoints: ["customfield_10002"], epic: "customfield_10006" },
  IntelDAOS: { sprint: "customfield_10020", storyPoints: ["customfield_10026", "customfield_10016"], epic: "customfield_10014" },
  JFrog: { sprint: "customfield_10805", storyPoints: ["customfield_14600"], epic: "customfield_10806" },
  Jira: { sprint: "customfield_11930", storyPoints: ["customfield_10623", "customfield_10571", "customfield_10653"], epic: "customfield_12931" },
  JiraEcosystem: { sprint: "customfield_10880", storyPoints: ["customfield_10133", "customfield_19406"], epic: "customfield_12180" },
  Mojang: { sprint: "customfield_11601", storyPoints: [], epic: "customfield_11602" },
  MongoDB: { sprint: "customfield_10557", storyPoints: ["customfield_10555"], epic: "customfield_10857" },
  Qt: { sprint: "customfield_10302", storyPoints: ["customfield_10183"], epic: "customfield_10400" },
  RedHat: { sprint: "customfield_12310940", storyPoints: ["customfield_12310243"], epic: "customfield_12311140" },
  Sakai: { sprint: "customfield_10020", storyPoints: ["customfield_10026", "customfield_10016"], epic: "customfield_10014" },
  SecondLife: { sprint: "customfield_10671", storyPoints: ["customfield_10163"], epic: "customfield_10871" },
  Sonatype: { sprint: "customfield_11001", storyPoints: ["customfield_10132"], epic: "customfield_11500" },
  Spring: { sprint: "customfield_10480", storyPoints: ["customfield_10142"], epic: "customfield_10680" },
};

const MAX_DESCRIPTION = 4_000;
const MAX_COMMENT = 2_000;

/** The UUID the anonymised dataset put in place of a user (`<<|author_key|<uuid>|>>`). */
function userId(user: Document | null | undefined): string | null {
  const key = typeof user?.key === "string" ? user.key : typeof user?.name === "string" ? user.name : null;
  if (!key) return null;
  return /\|([0-9a-f-]{36})\|/.exec(key)?.[1] ?? key;
}

const time = (s: unknown) => (typeof s === "string" ? Date.parse(s.replace(/([+-]\d\d)(\d\d)$/, "$1:$2")) || 0 : 0);
const clip = (s: unknown, max: number) => (typeof s === "string" ? (s.length > max ? `${s.slice(0, max)}…` : s) : "");

/** Sprints are objects or GreenHopper strings: `…Sprint@1a2b[id=12,rapidViewId=3,state=CLOSED,name=Sprint 21,startDate=…]`. */
function sprints(value: unknown): JiraSprint[] {
  if (!Array.isArray(value)) return [];
  return value.flatMap((v): JiraSprint[] => {
    if (v && typeof v === "object") {
      const o = v as Document;
      return o.name ? [{ id: String(o.id ?? o.name), name: String(o.name), state: String(o.state ?? ""), startDate: time(o.startDate) }] : [];
    }
    if (typeof v !== "string") return [];
    const attr = (k: string) => new RegExp(`[\\[,]${k}=([^,\\]]*)`).exec(v)?.[1] ?? "";
    const name = attr("name");
    return name ? [{ id: attr("id") || name, name, state: attr("state"), startDate: time(attr("startDate")) }] : [];
  });
}

function storyPoints(fields: Document, ids: string[]): number | null {
  for (const id of ids) {
    const v = Number(fields[id]);
    if (fields[id] != null && Number.isFinite(v)) return v;
  }
  return null;
}

function normalize(repo: string, doc: Document): JiraIssue | null {
  const f = doc.fields as Document | undefined;
  if (!f || typeof doc.key !== "string" || !f.project) return null;
  const custom = CUSTOM_FIELDS[repo];
  return {
    repo,
    key: doc.key,
    projectKey: String(f.project.key),
    projectName: String(f.project.name),
    summary: clip(f.summary, 500),
    description: clip(f.description, MAX_DESCRIPTION),
    status: String(f.status?.name ?? ""),
    statusCategory: String(f.status?.statusCategory?.key ?? ""),
    resolution: f.resolution?.name ? String(f.resolution.name) : null,
    priority: f.priority?.name ? String(f.priority.name) : null,
    type: String(f.issuetype?.name ?? ""),
    labels: Array.isArray(f.labels) ? f.labels.map(String) : [],
    components: Array.isArray(f.components) ? f.components.map((c: Document) => String(c.name)) : [],
    assignee: userId(f.assignee),
    reporter: userId(f.reporter),
    created: time(f.created),
    updated: time(f.updated),
    fixVersions: Array.isArray(f.fixVersions) ? f.fixVersions.map((v: Document) => String(v.name)) : [],
    sprints: custom ? sprints(f[custom.sprint]) : [],
    storyPoints: custom ? storyPoints(f, custom.storyPoints) : null,
    epic: custom && typeof f[custom.epic] === "string" ? f[custom.epic] : null,
    comments: (Array.isArray(f.comments) ? f.comments : []).map((c: Document) => ({
      author: userId(c.author),
      created: time(c.created),
      body: clip(c.body, MAX_COMMENT),
    })),
  };
}

async function main() {
  const [input, output] = process.argv.slice(2);
  if (!input || !output) throw new Error("usage: extract.ts <mongodump archive> <issues.ndjson>");
  const out = createWriteStream(output);
  const counts: Record<string, number> = {};
  const started = performance.now();
  let n = 0;
  for await (const { collection, doc } of readMongoArchive(input)) {
    const issue = normalize(collection, doc);
    if (!issue) continue;
    counts[collection] = (counts[collection] ?? 0) + 1;
    if (!out.write(`${JSON.stringify(issue)}\n`)) await new Promise((r) => out.once("drain", r));
    if (++n % 100_000 === 0) console.error(`[extract] ${n} issues, ${Math.round((performance.now() - started) / 1000)} s`);
  }
  await new Promise((r) => out.end(r));
  console.error(`[extract] ${n} issues in ${Math.round((performance.now() - started) / 1000)} s`, counts);
}

await main();
