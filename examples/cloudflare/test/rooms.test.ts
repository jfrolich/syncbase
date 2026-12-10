import { expect, test } from "bun:test";
import { isSharedRoom, newRoomId, parseRoomIdentity, pinnedRoom, roomExpiresAt, roomObject, roomState, sharedPinnedRoom, sharedRoomId, workspaceId } from "../src/rooms.ts";
test("the shared workspace is one room per UTC week, starting on Monday", () => {
  const at = (iso: string) => Date.parse(iso);
  expect(sharedRoomId(at("2026-12-02T10:00:00Z"))).toBe("20261130-shared"); // Wednesday
  expect(sharedRoomId(at("2026-11-30T00:00:00Z"))).toBe("20261130-shared"); // Monday 00:00
  expect(sharedRoomId(at("2026-12-06T23:59:59Z"))).toBe("20261130-shared"); // Sunday
  expect(sharedRoomId(at("2026-12-07T00:00:00Z"))).toBe("20261207-shared");
  expect(sharedRoomId(at("2027-01-01T12:00:00Z"))).toBe("20261228-shared"); // across a year
  expect(roomState("20261130-shared", at("2026-12-06T23:59:59Z"))).toBe("ok");
  expect(roomState("20261130-shared", at("2026-12-07T12:00:00Z"))).toBe("ok"); // one day of overlap
  expect(roomState("20261130-shared", at("2026-12-08T00:00:00Z"))).toBe("expired");
  expect(roomExpiresAt("20261130-shared")).toBe(at("2026-12-08T00:00:00Z"));
  expect(isSharedRoom("20261130-shared")).toBe(true);
  expect(isSharedRoom(newRoomId())).toBe(false);
});

test("a pinned room is a fixed name of one app, with the workspace it was uploaded as", () => {
  expect(pinnedRoom("linear", "jira")).toMatchObject({ app: "linear", workspaceId: "linear-demo", shared: true });
  // It is the Linear example's shared workspace; the other apps have none.
  expect(sharedPinnedRoom("linear")).toBe("jira");
  expect(sharedPinnedRoom("canvas")).toBeNull();
  expect(workspaceId("linear", "jira")).toBe("linear-demo");
  expect(parseRoomIdentity("linear:jira")).toEqual({ app: "linear", room: "jira" });
  // The name means nothing in another app, and an object's own properties only.
  expect(pinnedRoom("canvas", "jira")).toBeNull();
  expect(parseRoomIdentity("canvas:jira")).toBeNull();
  expect(pinnedRoom("linear", "constructor")).toBeNull();
  expect(workspaceId("linear", "20261207-shared")).toBe("ex-linear-20261207-shared");
});

test("a room with a location has Durable Objects of its own name, created there", () => {
  // A location hint only applies when an object is created, so the name carries it.
  expect(roomObject("linear:jira")).toEqual({ name: "linear:jira@weur", locationHint: "weur" });
  expect(roomObject("linear:20261207-shared")).toEqual({ name: "linear:20261207-shared" });
  expect(roomObject("canvas:jira")).toEqual({ name: "canvas:jira" });
});
