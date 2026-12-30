import { afterEach, expect, test } from "bun:test";
import { SyncbaseFiles } from "../src/index.ts";

const real = globalThis.fetch;
afterEach(() => { globalThis.fetch = real; });

/** Files of a server that gives these answers, a status or no connection, and then the file. */
function files(...answers: Array<[status: number, headers?: Record<string, string>] | "offline">) {
  const at: number[] = [];
  globalThis.fetch = (async () => {
    at.push(performance.now());
    const next = answers.shift();
    if (next === "offline") throw new TypeError("fetch failed");
    return next ? new Response(null, { status: next[0], headers: next[1] }) : Response.json({ id: "f", size: 1 });
  }) as unknown as typeof fetch;
  return { files: new SyncbaseFiles({ baseUrl: "http://x" }), at };
}

test("a file read is sent again after a failure that passes, not after a refusal", async () => {
  const flaky = files([502], "offline");
  expect((await flaky.files.download("f")).size).toBeGreaterThan(0);
  expect(flaky.at.length).toBe(3);
  const refused = files([404]);
  await expect(refused.files.download("f")).rejects.toMatchObject({ status: 404 });
  expect(refused.at.length).toBe(1);
});

test("an upload waits as long as a busy server asks, and is not repeated when it may have arrived", async () => {
  const busy = files([503, { "retry-after": "1" }]);
  expect((await busy.files.upload(new Uint8Array(1))).id).toBe("f");
  expect(busy.at[1]! - busy.at[0]!).toBeGreaterThan(990);
  for (const lost of [[502], "offline"] as const) {
    const { files: f, at } = files(lost as [number] | "offline");
    await expect(f.upload(new Uint8Array(1))).rejects.toThrow();
    expect(at.length).toBe(1);
  }
});

test("an aborted transfer stops waiting", async () => {
  const { files: f, at } = files([503, { "retry-after": "5" }]), stop = new AbortController();
  const read = f.download("f", stop.signal);
  setTimeout(() => stop.abort(new Error("closed")), 20);
  await expect(read).rejects.toThrow("closed");
  expect(at.length).toBe(1);
});
