import { stableId } from "../src/index.ts";

/**
 * A row ID for a test, from a short name: `rid("t1")` is `74310000-0000-0000-0000-000000000000`,
 * the name in hex. IDs sort as their names do. A name over 16 bytes gives a `stableId`, which does not.
 */
export function rid(name: string): string {
  const bytes = new TextEncoder().encode(name);
  if (bytes.length > 16) return stableId(name);
  const hex = Array.from(bytes, (byte) => byte.toString(16).padStart(2, "0")).join("").padEnd(32, "0");
  return `${hex.slice(0, 8)}-${hex.slice(8, 12)}-${hex.slice(12, 16)}-${hex.slice(16, 20)}-${hex.slice(20)}`;
}
