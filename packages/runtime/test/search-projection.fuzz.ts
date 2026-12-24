import { expect, test } from "bun:test";
import { MemoryObjectStore, WorkspaceSequencer, SearchProjectionIngestor, ObjectProjectionStateStore, type SearchProjectionEvent } from "../src/index.ts";
import { bunSqlite } from "./phase3-helpers.ts";
import { common, docs, targets, source } from "./scope-helpers.ts";
import { rid } from "../../client/test/rid.ts";

test("duplicated, shuffled deliveries converge to the newest doc and ACL unless terminal", async () => {
  const objectStore = new MemoryObjectStore();
  const sequencer = new WorkspaceSequencer({ ...common, objectStore, sql: bunSqlite(), partitionId: "_search" });
  const open = (epoch: number) => new SearchProjectionIngestor({ sequencer, targets, stateStore: new ObjectProjectionStateStore(objectStore, "p", epoch) });
  const events: SearchProjectionEvent[] = [];
  const expected = new Map<string, string>();
  for (let n = 0; n < 100; n++) {
    const id = `team${n}`, scopeKey = `session:${id}`;
    const count = n === 0 ? 405 : 1 + Math.floor(Math.random() * 6);
    const first = docs(1, count, id);
    events.push(first, first, docs(3, 1, id, 2), { ...source, kind: "aclUpdate", scopeKey, aclSeq: 3, scopeSyncGroups: ["team:3"] });
    if (n && Math.random() < 0.35) events.push({ ...source, scopeKey, kind: "scopeDelete", sourceSeq: 4 });
    else for (let i = 0; i < count; i++) expected.set(rid(`${id}-${i}`), i ? "1" : "3");
  }
  for (let i = events.length - 1; i > 0; i--) {
    const j = Math.floor(Math.random() * (i + 1));
    [events[i], events[j]] = [events[j]!, events[i]!];
  }
  let owner = open(1);
  for (let offset = 0; offset < events.length; offset += 13) {
    if (offset === 208) owner = open(2);
    await owner.applyBatch(events.slice(offset, offset + 13));
  }
  for (const { key, row } of sequencer.readHotRows(undefined, "Doc")) {
    if (row.deletedAt) continue;
    expect(row.syncGroups).toEqual(["team:3"]);
    expect(row.fields.title?.value).toEqual(expected.get(key.id));
    expected.delete(key.id);
  }
  expect(expected.size).toBe(0);
}, 30000);
