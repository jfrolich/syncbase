import type { FilterExpr, SyncedStore } from "@syncbase/client";
import { DocPage } from "../shared/models.ts";

const SEARCH_FIELDS = ["title", "summary", "bodyText"] as const;

/**
 * Every word must be a word of the title, summary or body, and the word being typed the start
 * of one (`onb` finds "onboarding"). Answered from the full-text postings on this device.
 */
export function searchQuery(store: SyncedStore, input: string) {
  const words = input.trim().split(/\s+/).filter(Boolean);
  const filter: FilterExpr = {
    type: "and",
    clauses: words.map((word, i) => ({
      type: "or",
      clauses: SEARCH_FIELDS.map((field) => ({ type: "text", field, query: word, prefix: i === words.length - 1 })),
    })),
  };
  return store.query(DocPage).whereExpr(filter).orderBy("_score", "desc").orderBy("updatedAt", "desc").limit(20);
}
