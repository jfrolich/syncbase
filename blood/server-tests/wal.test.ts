/** The format of the log: binary records, the JSON records of older logs, torn tails and corrupt records. */
import { expect, setDefaultTimeout, test } from "bun:test";
import { mkdirSync, readdirSync, readFileSync, statSync, writeFileSync } from "node:fs";
import path from "node:path";
import { exactText, type Json, Log, tempDir } from "./client";

setDefaultTimeout(60_000);

/** What a binary record begins with; its last byte is the version. */
const MAGIC = "SBE\x04";
/** A log is zero-filled ahead of its records, so many bytes at a time. */
const PREALLOCATED = 4 << 20;

const files = (root: string) => readdirSync(path.join(root, "wal")).sort().map((f) => path.join(root, "wal", f));

/** One event of every op kind, with every optional part set somewhere. */
function everyKind(): Json[] {
  const fields = {
    b: { t: "Bool", v: true }, f: { t: "F64", v: 2.5 }, i: { t: "I64", v: -(1n << 60n) }, j: { t: "Json", v: '{"a":[1]}' },
    n: { t: "Null" }, s: { t: "String", v: "tëxt \u0001" }, y: { t: "Bytes", v: [0, 255, 7] },
  };
  const row = { model: "M", id: "1" };
  const ops = [
    { op: "put", ...row, fields, sync_groups: ["a", "b"] },
    { op: "patch", ...row, fields, sync_groups: null },
    { op: "delete", model: "M", id: "2", sync_groups: [] },
    { op: "crdtUpdate", ...row, field: "doc", update: [1, 2, 3], sync_groups: ["a"] },
    { op: "crdtCheckpoint", ...row, field: "doc", checkpoint: Array(300).fill(9), covered_seq: 2n ** 64n - 1n, sync_groups: null },
    { op: "command", name: "bump", ...row, payload: { t: "I64", v: 3 }, sync_groups: null },
    { op: "batch", ...row, ops: [{ op: "delete", model: "N", id: "x", sync_groups: null }], sync_groups: ["a"] },
  ];
  return ops.map((op, i) => ({ seq: i + 1, clientEventId: i % 2 === 0 ? `c${i}` : null, op, ...(i === 1 ? { syncGroups: ["a"], partitionId: "p" } : {}) }));
}

/** `u32 length | u32 CRC | payload`. */
function record(payload: Uint8Array): Buffer {
  const head = Buffer.alloc(8);
  head.writeUInt32LE(payload.length);
  head.writeUInt32LE(Bun.hash.crc32(payload), 4);
  return Buffer.concat([head, payload]);
}

test("binary records give back every op and whom it is for", async () => {
  await using dir = tempDir("roundtrip");
  const events = everyKind();
  const groups = { after: ["b"], routes: [{ model: "M", id: "1", before: { groups: ["a"], hashes: [1] }, after: { groups: ["b"], hashes: [2] }, full: events[0].op }] };
  {
    await using log = new Log(dir.path);
    await log.stage(2, groups);
    await log.append(events.slice(0, 3));
    await log.append(events.slice(3));
    await log.sync();
  }
  // A reopen reads them back as written (a fresh process: nothing cached).
  await using log = new Log(dir.path);
  expect(await log.read(0)).toEqual(events);
  expect(await log.read(5)).toEqual(events.slice(5));
  const history = await log.history(0);
  expect(history[1]!.groups).toEqual(groups);
  expect(history[0]!.groups).toEqual({ after: [], routes: [] });
  // The records are binary, and the file is zero-filled ahead of them.
  const bytes = readFileSync(files(dir.path)[0]!);
  expect(bytes.toString("latin1", 8, 12)).toBe(MAGIC);
  expect(bytes.length).toBe(PREALLOCATED);
});

test("JSON logs still read, and new appends go binary", async () => {
  await using dir = tempDir("legacy");
  const events = everyKind(), older = (part: Json[]) => record(Buffer.from(exactText(part)));
  mkdirSync(path.join(dir.path, "wal"));
  writeFileSync(path.join(dir.path, "wal", `${"1".padStart(20, "0")}.wal`), Buffer.concat([older(events.slice(0, 4)), older(events.slice(4, 6))]));
  {
    await using log = new Log(dir.path);
    expect(await log.read(0)).toEqual(events.slice(0, 6));
    // JSON records do not say whom they are for.
    expect((await log.history(0)).filter((x) => x.groups)).toEqual([]);
    await log.append(events.slice(6));
    await log.sync();
  }
  await using log = new Log(dir.path);
  expect(await log.read(0)).toEqual(events);
  expect(files(dir.path)).toHaveLength(2);
  expect(readFileSync(files(dir.path)[1]!).toString("latin1", 8, 12)).toBe(MAGIC);
});

test("a binary record of another version is refused and kept", async () => {
  await using dir = tempDir("version");
  {
    await using log = new Log(dir.path);
    await log.append(everyKind());
  }
  const file = files(dir.path)[0]!, bytes = readFileSync(file), payload = bytes.subarray(8, 8 + bytes.readUInt32LE());
  payload[3] = 2;
  bytes.set(record(payload));
  writeFileSync(file, bytes);
  await using log = new Log(dir.path);
  await expect(log.read(0)).rejects.toThrow("the log failed");
  expect(readFileSync(file).equals(bytes)).toBe(true);
});

test("torn tails are cut, and corrupt older records refused", async () => {
  await using dir = tempDir("torn");
  const events = everyKind();
  {
    await using log = new Log(dir.path);
    for (const event of events.slice(0, 3)) await log.append([event]);
    await log.sync();
  }
  const file = files(dir.path)[0]!, bytes = readFileSync(file);
  const next = (at: number) => at + 8 + bytes.readUInt32LE(at);
  const second = next(0), third = next(second), end = next(third);

  // A crash mid-append: the third record's payload half written, zeros after it.
  writeFileSync(file, Buffer.from(bytes).fill(0, third + 8 + ((end - third - 8) >> 1), end));
  {
    await using log = new Log(dir.path);
    expect(await log.read(0)).toEqual(events.slice(0, 2));
    expect(statSync(file).size).toBe(third);
    // The next append starts a new file, and the log reads on across both.
    await log.append(events.slice(3, 4));
    await log.sync();
  }
  {
    await using log = new Log(dir.path);
    expect((await log.read(0)).map((e) => e.seq)).toEqual([1, 2, 4]);
  }

  // A flipped bit in a record of a file that is not the newest one: an error, never a silent cut.
  const corrupt = readFileSync(file);
  corrupt[second + 12]! ^= 0x40;
  writeFileSync(file, corrupt);
  await using log = new Log(dir.path);
  await expect(log.read(0)).rejects.toThrow("the log failed");
  // Its bytes are left as they were for whoever repairs it.
  expect(readFileSync(file).equals(corrupt)).toBe(true);
});

test("a corrupt newest record is cut like a torn one", async () => {
  await using dir = tempDir("crc");
  const events = everyKind();
  {
    await using log = new Log(dir.path, false);
    await log.append(events.slice(0, 2));
    await log.append(events.slice(2));
  }
  const file = files(dir.path)[0]!, bytes = readFileSync(file);
  // Without fsync nothing is zero-filled: the file ends at its last record.
  const first = 8 + bytes.readUInt32LE();
  expect(bytes.length).toBeGreaterThan(first);
  bytes[bytes.length - 1]! ^= 1;
  writeFileSync(file, bytes);
  await using log = new Log(dir.path, false);
  expect(await log.read(0)).toEqual(events.slice(0, 2));
  expect(statSync(file).size).toBe(first);
});
