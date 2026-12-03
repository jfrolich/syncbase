import { createHash } from "node:crypto";
import { readFileSync } from "node:fs";
import path from "node:path";

export const BENCH_DIR = path.resolve(import.meta.dir, "..");
/** Workspaces built by `load.ts` (`SB_BENCH_CACHE_DIR` to keep them elsewhere, e.g. next to a baseline). */
export const CACHE_DIR = process.env.SB_BENCH_CACHE_DIR ? path.resolve(process.env.SB_BENCH_CACHE_DIR) : path.join(BENCH_DIR, ".cache");
export const RESULTS_DIR = path.join(BENCH_DIR, "results");
export const WORKSPACE_ID = "ws-search-bench";
const WASM_FILE = path.resolve(BENCH_DIR, "../../packages/wasm/pkg/syncbase_wasm_bg.wasm");

export const cacheDirFor = (rows: number) => path.join(CACHE_DIR, String(rows));
export const storeDirFor = (rows: number) => path.join(cacheDirFor(rows), "store");

/** Hash of the committed WASM bundle: a cached store built by another bundle is rebuilt. */
export function wasmBundleHash(): string {
  return createHash("sha256").update(readFileSync(WASM_FILE)).digest("hex").slice(0, 16);
}

export interface WorkspaceMeta {
  rows: number;
  generatorVersion: number;
  seed: number;
  vocabSize: number;
  zipfS: number;
  wasmBundleHash: string;
  workspaceId: string;
  commitSize: number;
  /** `WorkspaceSequencer` `maxLoadedRows` override (`SB_BENCH_MAX_LOADED_ROWS`), `null` = default. */
  maxLoadedRows: number | null;
  /** Sequencer restart interval in rows (`SB_BENCH_RESTART_EVERY_ROWS`), `null` = never. */
  restartEveryRows: number | null;
  restarts: number;
  /** UTF-8 bytes of all titles and descriptions (ASCII, so string length). */
  textBytes: number;
  loadMs: number;
  loadPeakRssBytes: number;
  flushes: number;
  compactions: number;
  compactionErrors: string[];
  remainingHotEvents: number;
  teams: Array<{ teamId: string; rows: number }>;
  /** `words[rank]`. */
  words: string[];
  /** Exact number of rows whose description contains `words[rank]`. */
  descriptionDf: number[];
  /** Same, per team index. */
  descriptionDfByTeam: number[][];
}
