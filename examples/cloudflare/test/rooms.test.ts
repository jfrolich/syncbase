import { expect, test } from "bun:test";
import { schemaFingerprint } from "@syncbase/client";
import { APPS } from "../src/apps.ts";
import { ROOM_GENERATION, isSharedRoom, newRoomId, parseRoomIdentity, pinnedRoom, roomExpiresAt, roomObject, roomState, sharedPinnedRoom, sharedRoomId, workspaceId } from "../src/rooms.ts";
test("the shared workspace is one room per UTC week, starting on Monday", () => {
  const at = (iso: string) => Date.parse(iso);
  expect(sharedRoomId(at("2026-12-02T10:00:00Z"))).toBe("20261130-2-shared"); // Wednesday
  expect(sharedRoomId(at("2026-11-30T00:00:00Z"))).toBe("20261130-2-shared"); // Monday 00:00
  expect(sharedRoomId(at("2026-12-06T23:59:59Z"))).toBe("20261130-2-shared"); // Sunday
  expect(sharedRoomId(at("2026-12-07T00:00:00Z"))).toBe("20261207-2-shared");
  expect(sharedRoomId(at("2027-01-01T12:00:00Z"))).toBe("20261228-2-shared"); // across a year
  expect(roomState("20261130-2-shared", at("2026-12-06T23:59:59Z"))).toBe("ok");
  expect(roomState("20261130-2-shared", at("2026-12-07T12:00:00Z"))).toBe("ok"); // one day of overlap
  expect(roomState("20261130-2-shared", at("2026-12-08T00:00:00Z"))).toBe("expired");
  expect(roomExpiresAt("20261130-2-shared")).toBe(at("2026-12-08T00:00:00Z"));
  expect(isSharedRoom("20261130-2-shared")).toBe(true);
  expect(isSharedRoom(newRoomId())).toBe(false);
});

test("a pinned room is a fixed name of one app, with the workspace it was uploaded as", () => {
  expect(pinnedRoom("linear", "jira-2")).toMatchObject({ app: "linear", workspaceId: "linear-jira-2", shared: true });
  // It is the Linear example's shared workspace; the other apps have none.
  expect(sharedPinnedRoom("linear")).toBe("jira-2");
  expect(sharedPinnedRoom("canvas")).toBeNull();
  expect(workspaceId("linear", "jira-2")).toBe("linear-jira-2");
  expect(parseRoomIdentity("linear:jira-2")).toEqual({ app: "linear", room: "jira-2" });
  // The name means nothing in another app, and an object's own properties only.
  expect(pinnedRoom("canvas", "jira-2")).toBeNull();
  expect(parseRoomIdentity("canvas:jira-2")).toBeNull();
  expect(pinnedRoom("linear", "constructor")).toBeNull();
  expect(workspaceId("linear", "20261207-2-shared")).toBe("ex-linear-20261207-2-shared");
});

test("a room with a location has Durable Objects of its own name, created there", () => {
  // A location hint only applies when an object is created, so the name carries it.
  expect(roomObject("linear:jira-2")).toEqual({ name: "linear:jira-2@weur", locationHint: "weur" });
  expect(roomObject("linear:20261207-2-shared")).toEqual({ name: "linear:20261207-2-shared" });
  expect(roomObject("canvas:jira-2")).toEqual({ name: "canvas:jira-2" });
});

test("rooms of an earlier generation are over, so a visit starts a fresh one", () => {
  const now = Date.parse("2026-12-27T12:00:00Z");
  expect(roomState(newRoomId(now), now)).toBe("ok");
  expect(roomState("20261227-0n0hqfbm2o", now)).toBe("expired");
  expect(roomState("20261221-shared", now)).toBe("expired");
  expect(roomState("jira", now)).toBe("expired");
  // Their objects still know when to delete the data.
  expect(roomExpiresAt("20261227-0n0hqfbm2o")).toBe(Date.parse("2027-01-04T00:00:00Z"));
});

test("a changed schema or sync group comes with a new generation of rooms", () => {
  // On a mismatch: raise ROOM_GENERATION, build and upload the Jira workspace under a new name
  // when Linear's changed (README, "The pinned Jira workspace"), then update this list.
  const apps = Object.values(APPS).map((app) => [app.slug, schemaFingerprint(JSON.stringify([app.schema, app.seedGroups]))]);
  expect({ generation: ROOM_GENERATION, ...Object.fromEntries(apps) }).toEqual({
    generation: 2,
    linear: "mpkpku",
    orchestrator: "19a69kq",
    canvas: "kbmirt",
    docs: "1lq5hyh",
    spreadsheet: "1wuh78l",
  });
});
