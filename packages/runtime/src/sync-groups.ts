export { validSyncGroups } from "@syncbase/client";

/** Omission means all memberships. An explicit empty request means public rows only. */
export function resolveEffectiveGroups(authenticated: readonly string[], requested?: readonly string[]): string[] {
  if (requested === undefined) return [...authenticated];
  const allowed = new Set(authenticated);
  return requested.filter(group => allowed.has(group));
}

export function requestedSyncGroups(url: URL): string[] | undefined {
  const value = url.searchParams.get("syncGroups");
  return value === null ? undefined : value === "" ? [] : value.split(",");
}
