import * as stylex from "@stylexjs/stylex";
import { useQuery } from "@syncbase/react";
import { DialogContent, Kbd } from "@syncbase/ui";
import { color, font, radius, text } from "@syncbase/ui/tokens.stylex";
import { CornerDownLeft, HardDrive, Search } from "lucide-react";
import { Fragment, type ReactNode, Suspense, useDeferredValue, useLayoutEffect, useRef, useState } from "react";
import { DocPage, type Space } from "../shared/models.ts";
import { searchQuery } from "./search.ts";

export function SearchPalette({ spaces, onOpen }: { spaces: Space[]; onOpen: (id: string) => void }) {
  const [input, setInput] = useState("");
  const [cursor, setCursor] = useState(0);
  const typedAt = useRef(new Map<string, number>());
  const deferred = useDeferredValue(input);
  const ids = useRef<string[]>([]);

  return (
    <DialogContent placement="top" width={640} aria-label="Search pages" xstyle={s.dialog}>
      <div {...stylex.props(s.inputRow)}>
        <Search size={17} strokeWidth={2} {...stylex.props(s.faint)} />
        <input
          autoFocus
          value={input}
          placeholder="Search titles, summaries and page text…"
          aria-label="Search"
          onChange={(e) => {
            typedAt.current.set(e.target.value, performance.now());
            setInput(e.target.value);
            setCursor(0);
          }}
          onKeyDown={(e) => {
            if (e.key === "ArrowDown") {
              e.preventDefault();
              setCursor((c) => Math.min(c + 1, ids.current.length - 1));
            } else if (e.key === "ArrowUp") {
              e.preventDefault();
              setCursor((c) => Math.max(c - 1, 0));
            } else if (e.key === "Enter" && ids.current[cursor]) {
              e.preventDefault();
              onOpen(ids.current[cursor]!);
            }
          }}
          {...stylex.props(s.input)}
        />
        <Kbd>Esc</Kbd>
      </div>
      <Suspense fallback={<div {...stylex.props(s.empty)}>Searching…</div>}>
        <Results input={deferred} cursor={cursor} setCursor={setCursor} spaces={spaces} onOpen={onOpen} typedAt={typedAt.current} ids={ids} />
      </Suspense>
    </DialogContent>
  );
}

function Results({
  input,
  cursor,
  setCursor,
  spaces,
  onOpen,
  typedAt,
  ids,
}: {
  input: string;
  cursor: number;
  setCursor: (n: number) => void;
  spaces: Space[];
  onOpen: (id: string) => void;
  typedAt: Map<string, number>;
  ids: { current: string[] };
}) {
  const q = input.trim();
  const results = useQuery((st) => (q ? searchQuery(st, q).all() : st.query(DocPage).orderBy("updatedAt", "desc").limit(6).all()));
  ids.current = results.map((r) => r.id);
  const [elapsed, setElapsed] = useState<number | null>(null);
  // From the keystroke to these results on screen, measured once per query.
  useLayoutEffect(() => {
    const started = typedAt.get(input);
    if (started === undefined) return;
    typedAt.delete(input);
    setElapsed(performance.now() - started);
  }, [input]);
  const words = q.toLowerCase().split(/\s+/).filter(Boolean);

  return (
    <>
      <div {...stylex.props(s.groupLabel)}>{q ? "Pages" : "Recently updated"}</div>
      <div role="listbox" aria-label="Results" {...stylex.props(s.list)}>
        {results.length === 0 && <div {...stylex.props(s.empty)}>No pages match “{q}”</div>}
        {results.map((page, i) => {
          const space = spaces.find((sp) => sp.id === page.spaceId);
          const snippet = q ? snippetOf(page, words) : page.summary;
          return (
            <div
              key={page.id}
              role="option"
              aria-selected={i === cursor}
              onPointerMove={() => setCursor(i)}
              onClick={() => onOpen(page.id)}
              {...stylex.props(s.item, i === cursor && s.itemActive)}
            >
              <span {...stylex.props(s.itemIcon)}>{page.icon}</span>
              <span {...stylex.props(s.itemMain)}>
                <span {...stylex.props(s.itemTitle)}>{highlight(page.title || "Untitled", words)}</span>
                {snippet && <span {...stylex.props(s.itemSnippet)}>{highlight(snippet, words)}</span>}
              </span>
              <span {...stylex.props(s.itemSpace)}>{space?.name}</span>
              {i === cursor && <CornerDownLeft size={13} {...stylex.props(s.faint)} />}
            </div>
          );
        })}
      </div>
      <div {...stylex.props(s.footer)}>
        <HardDrive size={12} />
        <span>
          {q ? `${results.length} ${results.length === 1 ? "match" : "matches"}` : "Full-text index"} · searched on this device
          {q && elapsed !== null ? ` in ${elapsed < 1 ? elapsed.toFixed(1) : Math.round(elapsed)} ms` : ""}
        </span>
        <span {...stylex.props(s.footerKeys)}>
          <Kbd>↑</Kbd>
          <Kbd>↓</Kbd> to move <Kbd>↵</Kbd> to open
        </span>
      </div>
    </>
  );
}

/** The line of the summary or body that mentions the query, cut around the first match. */
function snippetOf(page: DocPage, words: string[]): string {
  const lines = [page.summary, ...page.bodyText.split("\n")];
  const line = lines.find((l) => words.some((w) => l.toLowerCase().includes(w))) ?? page.summary;
  const at = Math.max(0, ...words.map((w) => line.toLowerCase().indexOf(w)).filter((i) => i >= 0).slice(0, 1));
  if (line.length <= 110 || at < 40) return line;
  return `…${line.slice(at - 30)}`;
}

function highlight(value: string, words: string[]): ReactNode {
  if (words.length === 0) return value;
  const pattern = new RegExp(`(${words.map((w) => w.replace(/[.*+?^${}()|[\]\\]/g, "\\$&")).join("|")})`, "gi");
  return value.split(pattern).map((part, i) =>
    i % 2 === 1 ? (
      <mark key={i} {...stylex.props(s.mark)}>
        {part}
      </mark>
    ) : (
      <Fragment key={i}>{part}</Fragment>
    ),
  );
}

const s = stylex.create({
  dialog: { padding: 0, overflow: "hidden" },
  faint: { color: color.textFaint, flexShrink: 0 },
  inputRow: {
    display: "flex",
    alignItems: "center",
    gap: 10,
    height: 54,
    paddingInline: 16,
    borderBottomWidth: 1,
    borderBottomStyle: "solid",
    borderBottomColor: color.border,
  },
  input: {
    flexGrow: 1,
    minWidth: 0,
    borderWidth: 0,
    backgroundColor: "transparent",
    color: color.text,
    fontFamily: font.sans,
    fontSize: text.xl,
    outline: "none",
    "::placeholder": { color: color.textFaint },
  },
  groupLabel: { paddingTop: 10, paddingInline: 16, paddingBottom: 4, color: color.textFaint, fontSize: text.xs, fontWeight: 500 },
  list: { display: "flex", flexDirection: "column", maxHeight: "min(420px, 55vh)", overflowY: "auto", paddingInline: 6, paddingBottom: 6 },
  empty: { paddingBlock: 28, color: color.textMuted, fontSize: text.md, textAlign: "center" },
  item: {
    display: "flex",
    alignItems: "center",
    gap: 12,
    minHeight: 50,
    paddingBlock: 7,
    paddingInline: 10,
    borderRadius: radius.md,
    cursor: "pointer",
  },
  itemActive: { backgroundColor: color.active },
  itemIcon: { width: 22, flexShrink: 0, fontSize: 17, textAlign: "center" },
  itemMain: { display: "flex", flexDirection: "column", gap: 2, flexGrow: 1, minWidth: 0 },
  itemTitle: { color: color.text, fontSize: text.lg, fontWeight: 500 },
  itemSnippet: {
    color: color.textMuted,
    fontSize: text.sm,
    lineHeight: 1.45,
    overflow: "hidden",
    textOverflow: "ellipsis",
    whiteSpace: "nowrap",
  },
  itemSpace: {
    display: { default: "block", "@media (max-width: 560px)": "none" },
    flexShrink: 0,
    color: color.textFaint,
    fontSize: text.xs,
  },
  mark: { borderRadius: 3, backgroundColor: color.warningSoft, color: "inherit", boxShadow: `0 0 0 1px ${color.warningSoft}`, fontWeight: 600 },
  footer: {
    display: "flex",
    alignItems: "center",
    gap: 6,
    height: 36,
    paddingInline: 16,
    borderTopWidth: 1,
    borderTopStyle: "solid",
    borderTopColor: color.border,
    backgroundColor: color.sunken,
    color: color.textMuted,
    fontSize: text.xs,
  },
  footerKeys: {
    display: { default: "inline-flex", "@media (max-width: 560px)": "none" },
    alignItems: "center",
    gap: 4,
    marginLeft: "auto",
  },
});
