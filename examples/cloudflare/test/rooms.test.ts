import { expect, test } from "bun:test";
import { isSharedRoom, roomExpiresAt, roomState, sharedRoomId, newRoomId } from "../src/rooms.ts";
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
