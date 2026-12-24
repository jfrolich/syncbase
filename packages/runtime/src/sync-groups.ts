export { validSyncGroups } from "@syncbase/client";

/**
 * The groups a read or a socket covers. Omission means all memberships. An explicit empty request
 * means public rows only. A caller that may read every group (`all`) gets the groups it names, also
 * those no row has yet, and `authenticated` when it names none.
 */
export function resolveEffectiveGroups(authenticated: readonly string[], requested?: readonly string[], all = false): string[] {
  if (all && requested?.length) return [...requested];
  if (all || requested === undefined) return [...authenticated];
  const allowed = new Set(authenticated);
  return requested.filter(group => allowed.has(group));
}

export function requestedSyncGroups(url: URL): string[] | undefined {
  const value = url.searchParams.get("syncGroups");
  return value === null ? undefined : value === "" ? [] : value.split(",");
}
