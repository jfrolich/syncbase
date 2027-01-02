/**
 * Deterministic, seeded generator of `Issue` rows for the search benchmark.
 *
 * - `title`: 5-12 words, `description`: 30-200 words, both drawn from one
 *   Zipfian vocabulary (`VOCAB_SIZE` pseudo-words, exponent `ZIPF_S`).
 * - `teamId`: one of `TEAM_COUNT` teams (mildly skewed), sync group `team:<teamId>`.
 * - `status`: one of `STATUSES` (skewed).
 *
 * Every row is a pure function of `(seed, index)`, so a run can regenerate any
 * row without storing it. Words are lowercase ASCII letters separated by
 * single spaces, so the engine's `word` tokenizer yields exactly the words.
 */

import type { ModelSchema, SchemaDescriptor } from "../../../packages/client/src/index.ts";

export const GENERATOR_VERSION = 1;
export const DEFAULT_SEED = 0x5eed_0003;
export const VOCAB_SIZE = 50_000;
export const ZIPF_S = 1.07;
export const TEAM_COUNT = 20;
export const STATUSES = ["backlog", "todo", "in_progress", "in_review", "done", "canceled"] as const;
const STATUS_WEIGHTS = [0.15, 0.2, 0.1, 0.05, 0.45, 0.05];
export const MODEL = "Issue";

export const ISSUE_MODEL: ModelSchema = {
  name: MODEL,
  loadStrategy: "instant",
  fields: [
    { name: "title", fieldType: "string", indexed: false, lazy: false, fullText: true },
    { name: "description", fieldType: "string", indexed: false, lazy: false, fullText: true },
    { name: "teamId", fieldType: "string", indexed: true, lazy: false },
    { name: "status", fieldType: "string", indexed: true, lazy: false },
  ],
  indexes: [],
  allowedSyncGroupPrefixes: [],
};

export const SCHEMA: SchemaDescriptor = { models: { [MODEL]: ISSUE_MODEL } };

export interface IssueRow {
  id: string;
  title: string;
  description: string;
  teamId: string;
  status: string;
  syncGroups: string[];
}

/** splitmix32-style hash: a well-mixed u32 from a u32. */
function mix32(x: number): number {
  x = (x + 0x9e3779b9) | 0;
  x = Math.imul(x ^ (x >>> 16), 0x85ebca6b);
  x = Math.imul(x ^ (x >>> 13), 0xc2b2ae35);
  return (x ^ (x >>> 16)) >>> 0;
}

/** mulberry32 PRNG: `next()` in [0, 1). */
export class Rng {
  private s: number;
  constructor(seed: number) {
    this.s = seed >>> 0;
  }
  nextU32(): number {
    let t = (this.s = (this.s + 0x6d2b79f5) | 0);
    t = Math.imul(t ^ (t >>> 15), t | 1);
    t ^= t + Math.imul(t ^ (t >>> 7), t | 61);
    return (t ^ (t >>> 14)) >>> 0;
  }
  next(): number {
    return this.nextU32() / 4294967296;
  }
  int(min: number, maxInclusive: number): number {
    return min + Math.floor(this.next() * (maxInclusive - min + 1));
  }
}

const ONSETS = ["b", "c", "d", "f", "g", "h", "j", "k", "l", "m", "n", "p", "r", "s", "t", "v", "w", "z", "br", "st"];
const NUCLEI = ["a", "e", "i", "o", "u"];
const SYLLABLES = ONSETS.flatMap((o) => NUCLEI.map((n) => o + n)); // 100

/**
 * The pseudo-word of Zipf rank `rank` (0 = most frequent). Distinct ranks
 * give distinct words: frequent ranks get 1-2 syllables, rarer ranks more,
 * through a mixed-radix code with a fixed final consonant per length.
 */
export function wordOf(rank: number): string {
  // Lengths: 1 syllable for ranks [0,100), 2 for the next 10k, 3 beyond.
  let n = rank;
  let syllables: number;
  if (n < 100) syllables = 1;
  else if (n < 100 + 10_000) {
    syllables = 2;
    n -= 100;
  } else {
    syllables = 3;
    n -= 10_100;
  }
  // Scramble within the length class so adjacent ranks do not look alike.
  const span = syllables === 1 ? 100 : syllables === 2 ? 10_000 : 1_000_000;
  n = scramble(n, span);
  let out = "";
  for (let i = 0; i < syllables; i++) {
    out += SYLLABLES[n % 100]!;
    n = Math.floor(n / 100);
  }
  // A suffix per length class keeps classes disjoint ("ba" vs "baba...").
  return out + (syllables === 1 ? "" : syllables === 2 ? "n" : "x");
}

/** A bijection on [0, span) (span = 100^k): affine map with an odd multiplier coprime to 2 and 5. */
function scramble(n: number, span: number): number {
  return Number((BigInt(n) * 7_919n + 13n) % BigInt(span));
}

/** Zipf sampler over ranks [0, size) with exponent `s`, by inverse CDF. */
export class Zipf {
  readonly cdf: Float64Array;
  constructor(size: number, s: number) {
    this.cdf = new Float64Array(size);
    let sum = 0;
    for (let r = 0; r < size; r++) {
      sum += 1 / Math.pow(r + 1, s);
      this.cdf[r] = sum;
    }
    for (let r = 0; r < size; r++) this.cdf[r]! /= sum;
  }
  sample(u: number): number {
    const cdf = this.cdf;
    let lo = 0;
    let hi = cdf.length - 1;
    while (lo < hi) {
      const mid = (lo + hi) >>> 1;
      if (cdf[mid]! < u) lo = mid + 1;
      else hi = mid;
    }
    return lo;
  }
}

/** Team `i` (0-based) id. */
export const teamId = (i: number) => `team-${String(i).padStart(2, "0")}`;
export const teamGroup = (team: string) => `team:${team}`;
export const ALL_TEAM_GROUPS = Array.from({ length: TEAM_COUNT }, (_, i) => teamGroup(teamId(i)));

/** Team weights: team i has weight 1/(i+2), so the largest team is about 5x the smallest. */
const TEAM_CDF = (() => {
  const w = Array.from({ length: TEAM_COUNT }, (_, i) => 1 / (i + 2));
  const total = w.reduce((a, b) => a + b, 0);
  let acc = 0;
  return w.map((x) => (acc += x / total));
})();
const STATUS_CDF = (() => {
  let acc = 0;
  return STATUS_WEIGHTS.map((x) => (acc += x));
})();

function pickCdf(cdf: readonly number[], u: number): number {
  for (let i = 0; i < cdf.length; i++) if (u < cdf[i]!) return i;
  return cdf.length - 1;
}

export const rowId = (i: number) => `00000000-0000-0000-0000-${String(i).padStart(12, "0")}`;

/** Generates rows and, as a side effect, exact per-rank document frequencies. */
export class IssueGenerator {
  readonly seed: number;
  readonly zipf: Zipf;
  readonly words: string[];
  /** Number of rows whose `description` contains rank `r`. */
  readonly descriptionDf: Uint32Array;
  /** Number of rows whose `description` contains rank `r`, per team index. */
  readonly descriptionDfByTeam: Uint32Array[];
  /** Rows per team index. */
  readonly teamRows: Uint32Array;
  private readonly seen: Int32Array;

  constructor(seed = DEFAULT_SEED) {
    this.seed = seed;
    this.zipf = new Zipf(VOCAB_SIZE, ZIPF_S);
    this.words = Array.from({ length: VOCAB_SIZE }, (_, r) => wordOf(r));
    this.descriptionDf = new Uint32Array(VOCAB_SIZE);
    this.descriptionDfByTeam = Array.from({ length: TEAM_COUNT }, () => new Uint32Array(VOCAB_SIZE));
    this.teamRows = new Uint32Array(TEAM_COUNT);
    this.seen = new Int32Array(VOCAB_SIZE).fill(-1);
  }

  /** Row `i`. Call each index once, in order, for the frequency counters to be exact. */
  row(i: number): IssueRow {
    const rng = new Rng(mix32(this.seed ^ mix32(i)));
    const team = pickCdf(TEAM_CDF, rng.next());
    const status = STATUSES[pickCdf(STATUS_CDF, rng.next())]!;
    const titleLen = rng.int(5, 12);
    const title: string[] = [];
    for (let k = 0; k < titleLen; k++) title.push(this.words[this.zipf.sample(rng.next())]!);
    const descLen = rng.int(30, 200);
    const desc: string[] = [];
    const dfTeam = this.descriptionDfByTeam[team]!;
    for (let k = 0; k < descLen; k++) {
      const r = this.zipf.sample(rng.next());
      desc.push(this.words[r]!);
      if (this.seen[r] !== i) {
        this.seen[r] = i;
        this.descriptionDf[r]!++;
        dfTeam[r]!++;
      }
    }
    this.teamRows[team]!++;
    const tid = teamId(team);
    return {
      id: rowId(i),
      title: title.join(" "),
      description: desc.join(" "),
      teamId: tid,
      status,
      syncGroups: [teamGroup(tid)],
    };
  }
}
