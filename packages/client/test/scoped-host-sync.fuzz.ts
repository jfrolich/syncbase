import { test, expect } from "bun:test";
import { setup, Message, row, key } from "./scoped-helpers.ts";

test("two tabs share a source across offline opens, eviction, streaming, log trim and revocation", async () => {
  for (let run = 0; run < 10; run++) {
    const { store, scope, workspace, host, tab, wait, stream, settle } = await setup(undefined, run % 2);
    const second = tab();
    await second.connect();
    const leases: Array<() => void> = [];
    let value = "initial";
    for (let step = 1; step <= 30; step++) {
      const action = Math.floor(Math.random() * 5);
      let streamId: number | undefined;
      if (!leases.length || action === 0) {
        leases.push((Math.random() < .5 ? store : second).attachScope(key));
        await wait("live");
      } else if (action === 1) {
        leases.pop()!();
        if (!leases.length) await wait("detached");
      } else if (action === 2) {
        streamId = scope.seq + 1;
        scope.commit([{ fieldStreamFence: { text: { streamId, state: "open" } }, op: { op: "patch", ...row, fields: {} } }]);
        await settle();
        await store.load(Message, "m");
        stream(1, "preview", streamId);
        await settle();
        expect((await store.load(Message, "m"))?.text).toBe("preview");
      } else if (action === 3) {
        while (leases.length) leases.pop()!();
        await wait("detached");
        scope.down = true;
        const release = store.attachScope(key);
        await wait("error");
        release();
        await wait("detached");
        scope.down = false;
      }
      value = `step-${step}`;
      scope.commit([{
        fieldStreamFence: streamId ? { text: { streamId, state: "closed" } } : undefined,
        op: { op: "patch", ...row, fields: { text: value } },
      }]);
      if (!leases.length && Math.random() < .5) scope.trimmedBelow = scope.seq;
      await settle();
      if (leases.length) expect((await store.load(Message, "m"))?.text).toBe(value);
    }
    store.attachScope(key);
    await wait("live");
    expect((await second.load(Message, "m"))?.text).toBe(value);
    workspace.commit([{ op: { op: "delete", model: "Session", id: "a" } }]);
    await wait("revoked");
    expect(await second.load(Message, "m")).toBeUndefined();
    host.host.dispose();
  }
}, 30000);
