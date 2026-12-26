/** Every kill of `opfs-kill.ts`: each scenario with and without partitions and a scoped model, killed after every storage operation, and on storage that is full from, or fails at, every write. */
import { expect, spyOn, test } from "bun:test";
import { SCENARIOS, killSweep, type KillCase } from "./opfs-kill.ts";

// A client does not notice that a partitioned server started over.
const cases: Array<[string, KillCase]> = SCENARIOS.flatMap((scenario) => (scenario === "server started over" ? [false] : [false, true]).flatMap((partitions) => [false, true].map((scoped) =>
  [`${scenario}${partitions ? ", partitioned" : ""}${scoped ? ", with a scoped model" : ""}`, { scenario, partitions, scoped }])));
// A clear saves whose the data is while it deletes the edits: either may be done first.
for (const scenario of SCENARIOS) if (scenario.startsWith("clear")) cases.push([`${scenario}, on a disk that deletes slowly`, { scenario, slowRemove: true }]);

test.each(cases)("killed during a %s", async (_name, kase) => {
  const warn = spyOn(console, "warn").mockImplementation(() => {});
  try {
    const { kills, problems } = await killSweep(kase, { full: true });
    expect(problems).toEqual([]);
    expect(kills).toBeGreaterThan(30);
  } finally {
    warn.mockRestore();
  }
}, 60_000);
