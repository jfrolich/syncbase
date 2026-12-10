/**
 * Who can read and write what. A space is a sync group; a person holds the groups of the spaces
 * they belong to. The server gives a connection exactly these groups, so rows of other spaces
 * never reach the device and writes to them are refused by the sequencer.
 */

export const SPACE_GROUPS = {
  handbook: "space:handbook",
  eng: "space:eng",
  exec: "space:exec",
} as const;

export type SpaceGroup = (typeof SPACE_GROUPS)[keyof typeof SPACE_GROUPS];

/** Every sync group the docs workspace uses (what the seed writes into). */
export const ALL_SPACE_GROUPS: SpaceGroup[] = [SPACE_GROUPS.handbook, SPACE_GROUPS.eng, SPACE_GROUPS.exec];

export interface Person {
  handle: string;
  name: string;
  role: string;
  /** One line for the switcher: what this person can open. */
  access: string;
  color: string;
  groups: SpaceGroup[];
  /** Whether the user switcher offers this person. */
  persona: boolean;
}

export const PEOPLE: Person[] = [
  {
    handle: "alice",
    name: "Alice Okafor",
    role: "Admin",
    access: "All spaces",
    color: "#5e6ad2",
    groups: [...ALL_SPACE_GROUPS],
    persona: true,
  },
  {
    handle: "bob",
    name: "Bob Lindqvist",
    role: "Engineering",
    access: "Handbook + Engineering",
    color: "#2f9e66",
    groups: [SPACE_GROUPS.handbook, SPACE_GROUPS.eng],
    persona: true,
  },
  {
    handle: "carol",
    name: "Carol Mendes",
    role: "Guest",
    access: "Handbook only",
    color: "#d9822b",
    groups: [SPACE_GROUPS.handbook],
    persona: true,
  },
  // Authors of seeded content who are not offered as personas.
  { handle: "dmitri", name: "Dmitri Vale", role: "Engineering", access: "", color: "#26b5ce", groups: [], persona: false },
  { handle: "priya", name: "Priya Raman", role: "People Ops", access: "", color: "#e5484d", groups: [], persona: false },
  { handle: "assistant", name: "Writing Assistant", role: "AI", access: "", color: "#8b5cf6", groups: [], persona: false },
];

export const PERSONAS = PEOPLE.filter((p) => p.persona);
export const DEFAULT_USER = "alice";

export function personOf(handle: string): Person {
  return (
    PEOPLE.find((p) => p.handle === handle) ?? {
      handle,
      name: handle ? handle[0]!.toUpperCase() + handle.slice(1) : "Someone",
      role: "Guest",
      access: "Handbook only",
      color: "#8a8f98",
      groups: [SPACE_GROUPS.handbook],
      persona: false,
    }
  );
}

/** Whether `handle` may edit pages (guests read and comment only). */
export function canEditPages(handle: string): boolean {
  return personOf(handle).role !== "Guest";
}

/**
 * The write rule on top of sync groups: a guest may add comments and nothing else. `true` allows
 * the write; a string is the reason it is refused. The server runs this on every write.
 */
export function docsWriteCheck(userId: string, op: { op: string; model: string }): true | string {
  // `system` is the server itself (the seed).
  if (userId === "system" || canEditPages(userId)) return true;
  if (op.model === "DocComment" && op.op === "put") return true;
  return "guests can read and comment, but not edit pages";
}

/**
 * The sync groups a connection of `userId` gets. An unknown user is a guest: the public handbook
 * only. The dev server and the Cloudflare host both call this, so the rule is the same in both.
 */
export function docsGroupsFor(userId: string): string[] {
  const person = PEOPLE.find((p) => p.handle === userId && p.persona);
  return person ? [...person.groups] : [SPACE_GROUPS.handbook];
}
