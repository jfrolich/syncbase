import { expect, test } from "bun:test";
import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { RemoteJobClient, type RemoteJob } from "@syncbase/client";
import { MemoryObjectStore } from "@syncbase/runtime";
import { acl, scoped } from "../../runtime/test/scope-helpers.ts";
import { entry } from "../../runtime/test/phase3-helpers.ts";
import { createStandaloneSyncbaseServer } from "../src/index.ts";
import { rid } from "../../client/test/rid.ts";

const model = "Issue", id = rid("issue"), scope = "session:eng";

test("a client on another machine runs a scope's jobs over HTTP", async () => {
  const dataDir = mkdtempSync(join(tmpdir(), "sb-remote-"));
  const server = await createStandaloneSyncbaseServer({ workspaceId: "org", schema: scoped, dataDir, objectStore: new MemoryObjectStore(), port: 0,
    authenticate: request => { const userId = request.headers.get("authorization")?.slice(7); return userId ? { workspaceId: "org", userId, syncGroups: acl.syncGroups } : null; },
    authorizeScope: () => ({ allowed: true, acl }),
    serverCommands: [
      { name: "start", model, execute: ({ payload }) => ({ mutations: [{ op: "put", model, id, fields: { teamId: "eng", title: "" }, syncGroups: [] }],
        outbox: [{ id: String(payload), topic: "turn", lane: "agent", payload: {} }] }) },
      { name: "stop", model, execute: () => ({ mutations: [{ op: "patch", model, id, fields: { title: "stopping" } }], abortLanes: ["agent"] }) },
      { name: "finish", model, internalOnly: true, execute: ({ payload }) => [{ op: "patch", model, id, fields: { title: String(payload) } }] },
    ],
    outbox: { handlers: [{ topic: "turn", leaseMs: 1000, remote: { allow: worker => worker.userId === "alice", commands: ["finish"] } }] } });
  const jobs: RemoteJob[] = [];
  try {
    const source = server.getScope(scope, acl), run = (name: string, payload: unknown) => source.commitBatch(entry(`${name}-${payload}`, [{ op: "command", model, id, name, payload }]));
    const title = async () => (await source.sequencer.getAuthoritativeRow(model, id))?.fields.title?.value;
    const worker = (userId: string) => new RemoteJobClient({ baseUrl: server.url, token: userId });
    const claim = async () => {
      for (const until = Date.now() + 10_000; Date.now() < until; await Bun.sleep(5)) {
        const job = await worker("alice").claim(scope, "turn");
        if (job) { jobs.push(job); return job; }
      }
      throw new Error("no job to claim");
    };
    await run("start", "one");
    expect(await worker("bob").claim(scope, "turn")).toBeNull();
    const first = await claim();
    // Longer than the lease: the heartbeat keeps it.
    await Bun.sleep(1100);
    expect(first.signal.aborted).toBe(false);
    await first.stream(model, id, "title", "a word");
    await run("stop", 1);
    for (const until = Date.now() + 5000; !first.signal.aborted && Date.now() < until;) await Bun.sleep(5);
    expect(first.signal.reason).toBe("aborted");
    await first.commitAndAck({ name: "finish", id, payload: "stopped" });
    expect(await title()).toBe("stopped");

    // The machine sleeps past its lease, and another attempt takes over.
    await run("start", "two");
    const asleep = await claim();
    asleep.close();
    const again = await claim();
    expect(again.record).toMatchObject({ id: "two", leaseEpoch: 2, restarts: 1 });
    await expect(asleep.commitAndAck({ name: "finish", id, payload: "late" })).rejects.toMatchObject({ reason: "lease_lost" });
    expect(asleep.signal.reason).toBe("lost");
    await again.commitAndAck({ name: "finish", id, payload: "done" });
    expect(await title()).toBe("done");
  } finally { for (const job of jobs) job.close(); server.close(); rmSync(dataDir, { recursive: true, force: true }); }
});
