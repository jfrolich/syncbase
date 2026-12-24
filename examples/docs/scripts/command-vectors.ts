// Runs the docs example's commands (the JS `apply` the server runs) on a fixed
// set of rows and payloads and writes what they return to
// `command-vectors.json`. Native clients run their own port of each command
// and test it against these vectors, so a port that drifts from the JS fails
// its tests instead of flickering in the app.
//
//   bun scripts/command-vectors.ts           # rewrite command-vectors.json
//   bun scripts/command-vectors.ts --check   # fail when it is out of date
import { type RowState, stableId } from "@syncbase/client";
import { DOCS_COMMANDS } from "../src/shared/models.ts";

/** A case: command name, model, id, target row's plain field values (`null`: no row), and payload. */
type Case = [name: string, model: string, id: string, current: Record<string, unknown> | null, payload: unknown];

const draftPage = {
  spaceId: stableId("handbook"),
  parentId: stableId("welcome"),
  syncGroup: "space:handbook",
  title: "Your first week",
  status: "draft",
  revision: 0,
  publishedBy: "",
  publishedAt: 0,
  updatedBy: "priya",
  updatedAt: 1_700_000_000_000,
};

const openComment = {
  pageId: stableId("welcome"),
  syncGroup: "space:handbook",
  authorId: "bob",
  body: "Could we link the buddy program?",
  resolved: false,
  resolvedBy: "",
  createdAt: 1_700_000_000_000,
};

const CASES: Case[] = [
  // publishPage: draft -> rev 1, published -> rev 2, archived -> published, missing revision / null row.
  ["publishPage", "DocPage", stableId("first-week"), draftPage, { by: "alice", at: 1_765_000_000_000 }],
  ["publishPage", "DocPage", stableId("welcome"), { ...draftPage, status: "published", revision: 1, publishedBy: "priya" }, { by: "bob", at: 1_765_000_001_000 }],
  ["publishPage", "DocPage", stableId("old-doc"), { ...draftPage, status: "archived", revision: 4 }, { by: "alice", at: 1_765_000_002_000 }],
  ["publishPage", "DocPage", stableId("no-rev"), { spaceId: stableId("handbook"), title: "Fresh" }, { by: "alice", at: 1_765_000_003_000 }],
  ["publishPage", "DocPage", stableId("null-rev"), { ...draftPage, revision: null }, { by: "alice", at: 1_765_000_004_000 }],
  ["publishPage", "DocPage", stableId("missing"), null, { by: "alice", at: 1_765_000_005_000 }],

  // toggleCommentResolved: open -> resolved, resolved -> reopened, missing field, null row.
  ["toggleCommentResolved", "DocComment", stableId("welcome", "c1"), openComment, { by: "alice" }],
  ["toggleCommentResolved", "DocComment", stableId("welcome", "c1"), { ...openComment, resolved: true, resolvedBy: "alice" }, { by: "bob" }],
  ["toggleCommentResolved", "DocComment", stableId("welcome", "c2"), { pageId: stableId("welcome"), body: "No resolved field" }, { by: "alice" }],
  ["toggleCommentResolved", "DocComment", stableId("welcome", "c3"), { ...openComment, resolved: null }, { by: "bob" }],
  ["toggleCommentResolved", "DocComment", stableId("missing-c"), null, { by: "alice" }],
];

/** The row a command reads, as the engine hands it to `apply`. */
function rowState(fields: Record<string, unknown>): RowState {
  return {
    fields: Object.fromEntries(Object.entries(fields).map(([k, value]) => [k, { seq: 1, kind: "scalar" as const, value: value as never }])),
    deletedAt: null,
    syncGroups: ["space:handbook"],
    updatedSeq: 1,
  };
}

const vectors = CASES.map(([name, model, id, current, payload]) => {
  const def = DOCS_COMMANDS.find((c) => c.name === name)!;
  const ops = def.apply({ model, id, current: current ? rowState(current) : null, payload: payload as never });
  return { name, model, id, current, payload, ops };
});

const out = `${JSON.stringify({ generatedBy: "examples/docs/scripts/command-vectors.ts", vectors }, null, 2)}\n`;
const path = new URL("../command-vectors.json", import.meta.url);
if (process.argv.includes("--check")) {
  const file = Bun.file(path);
  if (!(await file.exists()) || (await file.text()) !== out) {
    console.error("command-vectors.json is out of date: run `bun run --cwd examples/docs vectors`");
    process.exit(1);
  }
} else {
  await Bun.write(path, out);
  console.log(`wrote ${vectors.length} vectors`);
}
