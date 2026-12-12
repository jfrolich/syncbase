import * as stylex from "@stylexjs/stylex";
import { type LwwSetDoc, fractionalKeyBetween } from "@syncbase/client";
import { useCrdt, useQuery, useReactive, useSyncbase, useYjsAwareness } from "@syncbase/react";
import {
  Avatar,
  Button,
  Menu,
  MenuContent,
  MenuGroup,
  MenuLabel,
  MenuTrigger,
  PanelHeader,
  ScrollArea,
  Select,
  type SelectOption,
  SidebarToggle,
  Spinner,
  Tooltip,
} from "@syncbase/ui";
import { color, font, motion, radius, shadow, text } from "@syncbase/ui/tokens.stylex";
import {
  ArrowRight,
  Check,
  ChevronDown,
  ChevronRight,
  Eye,
  FilePlus2,
  GitCompareArrows,
  MessageSquare,
  Plus,
  RotateCcw,
  Sparkles,
  Wifi,
  WifiOff,
  X,
} from "lucide-react";
import { Suspense, useEffect, useRef, useState } from "react";
import type * as Y from "yjs";
import { personOf } from "../shared/access.ts";
import { ASSISTANT_ACTIONS, type AssistantAction, type Change, type Proposal, proposeEdits } from "../shared/assistant.ts";
import { DocComment, DocPage, type PageStatus, type Space, publishPage, toggleCommentResolved } from "../shared/models.ts";
import { bodyHeadings, bodyPlainText } from "../shared/rich-text.ts";
import { notify } from "./toast.tsx";
import { DetailMenuItem } from "./DetailMenuItem.tsx";
import { RichTextEditor } from "./RichText.tsx";

/** A staged assistant proposal: its edits live in the named overlay `overlay` until accepted. */
export interface ActiveProposal {
  pageId: string;
  overlay: string;
  phase: "drafting" | "ready";
  label: string;
  proposal?: Proposal;
}

/** Connection state for the header toggle. */
function useConnection() {
  const store = useSyncbase();
  return useReactive(() => ({ state: store.connectionState, pending: store.pendingCount }));
}

const MOBILE = "@media (max-width: 760px)";

const STATUS_TINT: Record<PageStatus, string> = { draft: "#d9822b", published: "#2f9e66", archived: "#8a8f98" };
const STATUS_OPTIONS: SelectOption<PageStatus>[] = (["draft", "published", "archived"] as const).map((v) => ({
  value: v,
  label: v[0]!.toUpperCase() + v.slice(1),
  icon: <StatusDot status={v} />,
}));

function StatusDot({ status }: { status: PageStatus }) {
  return <span {...stylex.props(s.statusDot, dyn.bg(STATUS_TINT[status]))} />;
}

function timeAgo(ts: number): string {
  const sec = Math.max(1, Math.round((Date.now() - ts) / 1000));
  if (sec < 60) return "just now";
  const m = Math.round(sec / 60);
  if (m < 60) return `${m}m ago`;
  const h = Math.round(m / 60);
  if (h < 24) return `${h}h ago`;
  return `${Math.round(h / 24)}d ago`;
}

const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));

export function PageView({
  page,
  pages,
  spaces,
  userId,
  canEdit,
  readers,
  active,
  setActive,
  onOpen,
  onCreateChild,
  onSearch,
}: {
  page: DocPage;
  pages: DocPage[];
  spaces: Space[];
  userId: string;
  canEdit: boolean;
  readers: string[];
  active: ActiveProposal | null;
  setActive: (next: ActiveProposal | null) => void;
  onOpen: (id: string) => void;
  onCreateChild: () => void;
  onSearch: () => void;
}) {
  const store = useSyncbase();
  const [commentsOpen, setCommentsOpen] = useState(() => window.innerWidth > 1180);
  const previewing = active?.phase === "ready" ? active.overlay : null;
  // The page as the proposal would leave it: the same query, read in the named overlay.
  const proposed = useQuery((st) =>
    previewing ? st.query(DocPage).inOverlay(previewing).whereExpr({ type: "eq", field: "_id", value: page.id }).first({ suspend: false }) : undefined,
  );
  const shown = proposed ?? page;
  const changed = (field: "title" | "summary" | "status") => previewing !== null && proposed !== undefined && proposed[field] !== page[field];
  const proposedTags = active?.proposal?.changes.flatMap((c) => (c.kind === "tags" ? c.added : [])) ?? [];
  const space = spaces.find((sp) => sp.id === page.spaceId);
  const children = pages.filter((p) => p.parentId === page.id && p.spaceId === page.spaceId);
  const openComments = useQuery((st) => st.query(DocComment).where("pageId", page.id).where("resolved", false).limit(0).count({ suspend: false }));
  const editable = canEdit && !previewing;

  const touch = () => {
    page.updatedBy = userId;
    page.updatedAt = Date.now();
  };

  const runAssistant = async (action: AssistantAction) => {
    if (active) store.discardOverlay(active.overlay);
    const meta = ASSISTANT_ACTIONS.find((a) => a.key === action)!;
    const overlay = `assistant:${page.id}:${Date.now().toString(36)}`;
    setActive({ pageId: page.id, overlay, phase: "drafting", label: meta.label });
    const comments = store.query(DocComment).where("pageId", page.id).limit(100);
    await store.preload(comments);
    const input = {
      id: page.id,
      title: page.title,
      summary: page.summary,
      bodyText: bodyPlainText(page.body.doc),
      headings: bodyHeadings(page.body.doc),
      status: page.status,
      revision: page.revision,
      tags: page.tags.doc.values(),
      spaceId: page.spaceId,
      syncGroup: page.syncGroup,
    };
    const proposal = proposeEdits(action, input, {
      openComments: comments.all().filter((c) => !c.resolved).map((c) => c.id),
      by: userId,
      at: Date.now(),
      newPageId: `${page.id}-followup-${Date.now().toString(36)}`,
      // The follow-up goes after the page's last subpage.
      newPageSortKey: fractionalKeyBetween(children.at(-1)?.sortKey || null, null),
    });
    await sleep(700);
    // A private draft on top of what this device shows: nobody else sees it until it is promoted.
    store.createOverlay(overlay, { fromOptimistic: true });
    for (const op of proposal.ops) await store.applyLocalToOverlay(overlay, op);
    setActive({ pageId: page.id, overlay, phase: "ready", label: meta.label, proposal });
  };

  const accept = async () => {
    if (!active?.proposal) return;
    const { overlay, proposal } = active;
    setActive(null);
    await store.promoteOverlay(overlay);
    notify(proposal.newPageId ? "Follow-up page created" : `Applied ${proposal.changes.length} ${proposal.changes.length === 1 ? "change" : "changes"}`);
  };
  const discard = () => {
    if (active) store.discardOverlay(active.overlay);
    setActive(null);
  };

  const ancestors: DocPage[] = [];
  for (let p = pages.find((x) => x.id === page.parentId); p && ancestors.length < 5; p = pages.find((x) => x.id === p!.parentId)) ancestors.unshift(p);

  return (
    <>
      <PanelHeader xstyle={s.header}>
        <SidebarToggle />
        <nav aria-label="Breadcrumb" {...stylex.props(s.crumbs)}>
          <span {...stylex.props(s.crumb, s.crumbHideMobile)}>
            {space?.icon} {space?.name}
          </span>
          {ancestors.map((a) => (
            <span key={a.id} {...stylex.props(s.crumbHideMobile, s.crumbGroup)}>
              <ChevronRight size={12} {...stylex.props(s.crumbSep)} />
              <button type="button" onClick={() => onOpen(a.id)} {...stylex.props(s.crumbLink)}>
                {a.title || "Untitled"}
              </button>
            </span>
          ))}
          <ChevronRight size={12} {...stylex.props(s.crumbSep, s.crumbHideMobile)} />
          <span {...stylex.props(s.crumbCurrent)}>{shown.title || "Untitled"}</span>
        </nav>
        <div {...stylex.props(s.headerActions)}>
          {readers.length > 0 && (
            <div {...stylex.props(s.readers)} aria-label="Also reading">
              {readers.slice(0, 4).map((h) => (
                <Tooltip key={h} content={`${personOf(h).name} is reading`}>
                  <span {...stylex.props(s.readerRing, dyn.ring(personOf(h).color))}>
                    <Avatar name={personOf(h).name} tint={personOf(h).color} size={22} />
                  </span>
                </Tooltip>
              ))}
            </div>
          )}
          {!canEdit && (
            <span {...stylex.props(s.viewOnly)}>
              <Eye size={13} /> <span {...stylex.props(s.labelHideMobile)}>View only</span>
            </span>
          )}
          <ConnectionToggle />
          <Tooltip content={commentsOpen ? "Hide comments" : "Show comments"}>
            <Button
              variant="ghost"
              size="md"
              aria-pressed={commentsOpen}
              icon={<MessageSquare size={15} strokeWidth={1.8} />}
              onClick={() => setCommentsOpen((o) => !o)}
              xstyle={commentsOpen && s.pressed}
            >
              {openComments > 0 ? openComments : null}
            </Button>
          </Tooltip>
          <Menu>
            <MenuTrigger
              disabled={!canEdit}
              title={canEdit ? "Writing assistant" : "Guests can't edit pages"}
              render={<Button variant="secondary" size="md" icon={<Sparkles size={14} {...stylex.props(s.sparkle)} />} />}
            >
              <span {...stylex.props(s.labelHideMobile)}>Assistant</span>
              <ChevronDown size={13} {...stylex.props(s.faint)} />
            </MenuTrigger>
            <MenuContent align="end" width={300}>
              <MenuGroup>
                <MenuLabel>Propose edits for review</MenuLabel>
                {ASSISTANT_ACTIONS.map((a) => (
                  <DetailMenuItem
                    key={a.key}
                    icon={a.key === "followup" ? <FilePlus2 size={15} /> : <Sparkles size={15} />}
                    label={a.label}
                    detail={a.description}
                    onClick={() => void runAssistant(a.key)}
                  />
                ))}
              </MenuGroup>
            </MenuContent>
          </Menu>
        </div>
      </PanelHeader>

      <div {...stylex.props(s.body)}>
        <div {...stylex.props(s.column)}>
        <ScrollArea xstyle={s.scroll}>
          <article {...stylex.props(s.article)}>
            <div {...stylex.props(s.pageIcon)}>{shown.icon}</div>
            <textarea
              rows={1}
              value={shown.title}
              readOnly={!editable}
              placeholder="Untitled"
              aria-label="Title"
              onChange={(e) => {
                page.title = e.target.value.replace(/\n/g, "");
                touch();
                void page.save();
              }}
              className={`${stylex.props(s.title, changed("title") && s.proposedField).className ?? ""} docs-autosize`}
            />
            <div {...stylex.props(s.summaryWrap, changed("summary") && s.proposedField)}>
              {changed("summary") && <span {...stylex.props(s.proposedBadge)}>Proposed</span>}
              <textarea
                rows={1}
                value={shown.summary}
                readOnly={!editable}
                placeholder={editable ? "Add a one-line summary…" : ""}
                aria-label="Summary"
                onChange={(e) => {
                  page.summary = e.target.value.replace(/\n/g, " ");
                  touch();
                  void page.save();
                }}
                className={`${stylex.props(s.summary).className ?? ""} docs-autosize`}
              />
            </div>

            <div {...stylex.props(s.meta)}>
              <span {...stylex.props(changed("status") && s.proposedChip)}>
                {editable ? (
                  <Select
                    appearance="pill"
                    label="Status"
                    value={shown.status}
                    options={STATUS_OPTIONS}
                    onValueChange={(v) => {
                      if (v === "published") void store.runCommand(publishPage, page, { by: userId, at: Date.now() });
                      else {
                        page.status = v;
                        touch();
                        void page.save();
                      }
                    }}
                  />
                ) : (
                  <span {...stylex.props(s.statusPill)}>
                    {STATUS_OPTIONS.find((o) => o.value === shown.status)?.icon}
                    {STATUS_OPTIONS.find((o) => o.value === shown.status)?.label}
                  </span>
                )}
              </span>
              {shown.revision > 0 && <span {...stylex.props(s.metaText)}>rev {shown.revision}</span>}
              <span {...stylex.props(s.metaDivider)} />
              <Tags page={page} editable={editable} proposed={proposedTags} />
              <span {...stylex.props(s.metaText, s.metaEnd)}>
                Edited by {personOf(page.updatedBy || page.createdBy).name.split(" ")[0]} · {timeAgo(page.updatedAt)}
              </span>
            </div>

            <div {...stylex.props(s.rule)} />
            <BodyEditor page={page} userId={userId} editable={editable} touch={touch} />

            {(children.length > 0 || canEdit) && (
              <section {...stylex.props(s.subpages)}>
                <div {...stylex.props(s.subpagesTitle)}>Subpages</div>
                <div {...stylex.props(s.cards)}>
                  {children.map((c) => (
                    <button key={c.id} type="button" onClick={() => onOpen(c.id)} {...stylex.props(s.card, c.id === active?.proposal?.newPageId && s.cardProposed)}>
                      <span {...stylex.props(s.cardIcon)}>{c.icon}</span>
                      <span {...stylex.props(s.cardMain)}>
                        <span {...stylex.props(s.cardTitle)}>{c.title || "Untitled"}</span>
                        <span {...stylex.props(s.cardSummary)}>{c.summary || "No summary yet"}</span>
                      </span>
                      <ArrowRight size={14} {...stylex.props(s.faint)} />
                    </button>
                  ))}
                  {canEdit && !previewing && (
                    <button type="button" onClick={onCreateChild} {...stylex.props(s.card, s.cardAdd)}>
                      <Plus size={15} />
                      <span>Add subpage</span>
                    </button>
                  )}
                </div>
              </section>
            )}
          </article>
        </ScrollArea>
          {active && <ProposalBar active={active} onAccept={() => void accept()} onDiscard={discard} />}
        </div>

        {commentsOpen && (
          <aside aria-label="Comments" {...stylex.props(s.drawer)}>
            <Suspense fallback={<div {...stylex.props(s.drawerEmpty)}>Loading comments…</div>}>
              <Comments page={page} userId={userId} canResolve={canEdit} overlay={previewing} onClose={() => setCommentsOpen(false)} />
            </Suspense>
          </aside>
        )}
      </div>
    </>
  );
}

/* ───────────────────────────── Editor ────────────────────────────── */

function BodyEditor({ page, userId, editable, touch }: { page: DocPage; userId: string; editable: boolean; touch: () => void }) {
  const { doc } = useCrdt<Y.Doc>(page, "body");
  // Carets and selections travel on an awareness channel per page.
  const awareness = useYjsAwareness(`docs-page:${page.id}`, doc);
  const person = personOf(userId);
  const timer = useRef<ReturnType<typeof setTimeout> | null>(null);
  useEffect(() => () => {
    if (timer.current) clearTimeout(timer.current);
  }, []);

  // The search index reads `bodyText`: keep it in step with what this person types.
  const onLocalChange = () => {
    if (timer.current) clearTimeout(timer.current);
    timer.current = setTimeout(() => {
      const textNow = bodyPlainText(doc);
      if (textNow === page.bodyText) return;
      page.bodyText = textNow;
      touch();
      void page.save();
    }, 600);
  };

  if (!awareness) return <div {...stylex.props(s.editorPlaceholder)} />;
  return <RichTextEditor doc={doc} awareness={awareness} user={{ name: person.name.split(" ")[0]!, color: person.color }} editable={editable} onLocalChange={onLocalChange} />;
}

/* ────────────────────────────── Tags ─────────────────────────────── */

function Tags({ page, editable, proposed }: { page: DocPage; editable: boolean; proposed: string[] }) {
  const { doc } = useCrdt<LwwSetDoc>(page, "tags");
  const tags = doc.values();
  const [adding, setAdding] = useState(false);
  const [draft, setDraft] = useState("");
  const add = () => {
    const tag = draft.trim().toLowerCase().replace(/\s+/g, "-");
    // An add and a concurrent remove of another tag both survive: the set is a CRDT.
    if (tag) doc.add(tag);
    setDraft("");
    setAdding(false);
  };
  return (
    <span {...stylex.props(s.tags)}>
      {tags.map((tag) => (
        <span key={tag} {...stylex.props(s.tag)}>
          #{tag}
          {editable && (
            <button type="button" aria-label={`Remove ${tag}`} onClick={() => doc.remove(tag)} {...stylex.props(s.tagRemove)}>
              <X size={10} strokeWidth={2.5} />
            </button>
          )}
        </span>
      ))}
      {proposed
        .filter((t) => !tags.includes(t))
        .map((tag) => (
          <span key={`p-${tag}`} {...stylex.props(s.tag, s.tagProposed)}>
            + #{tag}
          </span>
        ))}
      {editable &&
        (adding ? (
          <input
            autoFocus
            value={draft}
            placeholder="tag"
            aria-label="New tag"
            onChange={(e) => setDraft(e.target.value)}
            onBlur={add}
            onKeyDown={(e) => {
              if (e.key === "Enter") add();
              if (e.key === "Escape") setAdding(false);
            }}
            {...stylex.props(s.tagInput)}
          />
        ) : (
          <button type="button" onClick={() => setAdding(true)} {...stylex.props(s.tagAdd)}>
            <Plus size={11} /> Tag
          </button>
        ))}
    </span>
  );
}

/* ──────────────────────────── Comments ───────────────────────────── */

function Comments({
  page,
  userId,
  canResolve,
  overlay,
  onClose,
}: {
  page: DocPage;
  userId: string;
  canResolve: boolean;
  overlay: string | null;
  onClose: () => void;
}) {
  const store = useSyncbase();
  // While a proposal is previewed this reads the overlay: comments it resolves show resolved.
  const comments = useQuery((st) => st.query(DocComment).inOverlay(overlay).where("pageId", page.id).orderBy("createdAt").limit(100).all());
  const [body, setBody] = useState("");
  const [showResolved, setShowResolved] = useState(false);
  const open = comments.filter((c) => !c.resolved);
  const resolved = comments.filter((c) => c.resolved);

  const submit = async () => {
    const trimmed = body.trim();
    if (!trimmed) return;
    setBody("");
    await store
      .create(DocComment, { pageId: page.id, syncGroup: page.syncGroup, authorId: userId, body: trimmed, createdAt: Date.now() }, { syncGroups: [page.syncGroup] })
      .save();
  };

  const item = (c: DocComment) => {
    const author = personOf(c.authorId);
    return (
      <div key={c.id} {...stylex.props(s.comment, c.resolved && s.commentResolved)}>
        <Avatar name={author.name} tint={author.color} size={22} />
        <div {...stylex.props(s.commentMain)}>
          <div {...stylex.props(s.commentMeta)}>
            <span {...stylex.props(s.commentAuthor)}>{author.name.split(" ")[0]}</span>
            <span>{timeAgo(c.createdAt)}</span>
            {canResolve && !overlay && (
              <Tooltip content={c.resolved ? "Reopen" : "Resolve"}>
                <button
                  type="button"
                  aria-label={c.resolved ? "Reopen comment" : "Resolve comment"}
                  onClick={() => void store.runCommand(toggleCommentResolved, c, { by: userId })}
                  {...stylex.props(s.resolve, c.resolved && s.resolveOn)}
                >
                  {c.resolved ? <RotateCcw size={12} /> : <Check size={13} strokeWidth={2.2} />}
                </button>
              </Tooltip>
            )}
          </div>
          <div {...stylex.props(s.commentBody)}>{c.body}</div>
          {c.resolved && c.resolvedBy && <div {...stylex.props(s.resolvedBy)}>Resolved by {personOf(c.resolvedBy).name.split(" ")[0]}</div>}
        </div>
      </div>
    );
  };

  return (
    <>
      <div {...stylex.props(s.drawerHeader)}>
        <span {...stylex.props(s.drawerTitle)}>Comments</span>
        <span {...stylex.props(s.drawerCount)}>{open.length} open</span>
        <Button variant="ghost" size="sm" iconOnly aria-label="Close comments" onClick={onClose} xstyle={s.drawerClose}>
          <X size={14} />
        </Button>
      </div>
      <ScrollArea xstyle={s.drawerScroll}>
        <div {...stylex.props(s.drawerList)}>
          {open.length === 0 && <div {...stylex.props(s.drawerEmpty)}>No open comments. Everything is resolved.</div>}
          {open.map(item)}
          {resolved.length > 0 && (
            <button type="button" onClick={() => setShowResolved((v) => !v)} {...stylex.props(s.resolvedToggle)}>
              <ChevronRight size={12} {...stylex.props(s.chevron, showResolved && s.chevronOpen)} />
              {resolved.length} resolved
            </button>
          )}
          {showResolved && resolved.map(item)}
        </div>
      </ScrollArea>
      <form
        {...stylex.props(s.composer)}
        onSubmit={(e) => {
          e.preventDefault();
          void submit();
        }}
      >
        <textarea
          rows={2}
          value={body}
          placeholder="Add a comment…"
          aria-label="New comment"
          onChange={(e) => setBody(e.target.value)}
          onKeyDown={(e) => {
            if (e.key === "Enter" && (e.metaKey || e.ctrlKey)) {
              e.preventDefault();
              void submit();
            }
          }}
          className={`${stylex.props(s.composerInput).className ?? ""} docs-autosize`}
        />
        <div {...stylex.props(s.composerFoot)}>
          <span {...stylex.props(s.composerHint)}>⌘↵ to send</span>
          <Button type="submit" size="sm" variant="primary" disabled={!body.trim()}>
            Comment
          </Button>
        </div>
      </form>
    </>
  );
}

/* ─────────────────────────── Proposal bar ────────────────────────── */

function ProposalBar({ active, onAccept, onDiscard }: { active: ActiveProposal; onAccept: () => void; onDiscard: () => void }) {
  const [compare, setCompare] = useState(true);
  const proposal = active.proposal;
  const count = proposal?.changes.length ?? 0;
  return (
    <div {...stylex.props(s.bar)} role="region" aria-label="Assistant proposal">
      {proposal && compare && count > 0 && (
        <div {...stylex.props(s.diff)}>
          {proposal.changes.map((c, i) => (
            <ChangeRow key={i} change={c} />
          ))}
        </div>
      )}
      <div {...stylex.props(s.barRow)}>
        <span {...stylex.props(s.barIcon)}>{proposal ? <Sparkles size={15} /> : <Spinner size={14} />}</span>
        <span {...stylex.props(s.barText)}>
          <span {...stylex.props(s.barTitle)}>{proposal ? (count > 0 ? "Previewing assistant proposal" : "Nothing to change") : `${active.label}…`}</span>
          <span {...stylex.props(s.barSub)}>
            {proposal
              ? count > 0
                ? `${count} ${count === 1 ? "change" : "changes"} in a private overlay · only you see them`
                : "This page already looks good."
              : "Drafting edits in a private overlay"}
          </span>
        </span>
        {proposal && count > 0 && (
          <Button variant="ghost" size="md" icon={<GitCompareArrows size={14} />} aria-pressed={compare} onClick={() => setCompare((v) => !v)} xstyle={[s.barGhost, s.labelHideMobileBtn]}>
            <span {...stylex.props(s.labelHideMobile)}>Compare</span>
          </Button>
        )}
        <Button variant="ghost" size="md" onClick={onDiscard} xstyle={s.barGhost}>
          {proposal && count > 0 ? "Discard" : "Close"}
        </Button>
        {proposal && count > 0 && (
          <Button variant="primary" size="md" icon={<Check size={14} />} onClick={onAccept}>
            Accept
          </Button>
        )}
      </div>
    </div>
  );
}

function ChangeRow({ change }: { change: Change }) {
  return (
    <div {...stylex.props(s.change)}>
      <span {...stylex.props(s.changeLabel)}>{change.label}</span>
      <span {...stylex.props(s.changeBody)}>
        {change.kind === "field" && (
          <>
            {change.before && <span {...stylex.props(s.before)}>{change.before}</span>}
            <span {...stylex.props(s.after)}>{change.after}</span>
          </>
        )}
        {change.kind === "tags" && (
          <span {...stylex.props(s.changeTags)}>
            {change.added.map((t) => (
              <span key={t} {...stylex.props(s.tag, s.tagProposed)}>
                + #{t}
              </span>
            ))}
          </span>
        )}
        {change.kind === "comments" && (
          <span {...stylex.props(s.after)}>
            Resolve {change.count} open {change.count === 1 ? "comment" : "comments"}
          </span>
        )}
        {change.kind === "page" && (
          <>
            <span {...stylex.props(s.after)}>🧭 {change.title}</span>
            <span {...stylex.props(s.outline)}>{change.outline.join(" · ")}</span>
          </>
        )}
      </span>
    </div>
  );
}

/* ─────────────────────────── Connection ──────────────────────────── */

function ConnectionToggle() {
  const store = useSyncbase();
  const { pending } = useConnection();
  const [offline, setOffline] = useState(false);
  const toggle = async () => {
    if (offline) {
      setOffline(false);
      await store.connect();
    } else {
      store.disconnect();
      setOffline(true);
    }
  };
  return (
    <Tooltip content={offline ? "Reconnect: queued edits replay in order" : "Go offline: edits keep working and queue up"}>
      <button type="button" onClick={() => void toggle()} aria-pressed={offline} {...stylex.props(s.conn, offline && s.connOff)}>
        {offline ? <WifiOff size={13} /> : <Wifi size={13} />}
        <span {...stylex.props(s.labelHideMobile)}>{offline ? (pending > 0 ? `Offline · ${pending} queued` : "Offline") : "Online"}</span>
      </button>
    </Tooltip>
  );
}

/* ────────────────────────────── Styles ───────────────────────────── */

const rise = stylex.keyframes({
  from: { opacity: 0, transform: "translate(-50%, 10px)" },
  to: { opacity: 1, transform: "translate(-50%, 0)" },
});

const dyn = stylex.create({
  bg: (tint: string) => ({ backgroundColor: tint }),
  ring: (tint: string) => ({ boxShadow: `0 0 0 2px ${color.panel}, 0 0 0 3.5px ${tint}` }),
});

const s = stylex.create({
  header: { gap: 6 },
  faint: { color: color.textFaint },
  sparkle: { color: "#8b5cf6" },
  pressed: { backgroundColor: color.active, color: color.text },
  labelHideMobile: { display: { default: "inline", [MOBILE]: "none" } },
  labelHideMobileBtn: {},
  crumbs: { display: "flex", alignItems: "center", gap: 4, flexGrow: 1, minWidth: 0, overflow: "hidden", whiteSpace: "nowrap", fontSize: text.md },
  crumb: { color: color.textMuted, flexShrink: 0 },
  crumbGroup: { display: { default: "inline-flex", [MOBILE]: "none" }, alignItems: "center", gap: 4, minWidth: 0 },
  crumbHideMobile: { display: { default: "inline-flex", [MOBILE]: "none" } },
  crumbSep: { color: color.textFaint, flexShrink: 0 },
  crumbLink: {
    appearance: "none",
    padding: 0,
    borderWidth: 0,
    backgroundColor: "transparent",
    color: { default: color.textMuted, ":hover": color.text },
    cursor: "pointer",
    overflow: "hidden",
    textOverflow: "ellipsis",
    maxWidth: 180,
  },
  crumbCurrent: { color: color.text, fontWeight: 500, overflow: "hidden", textOverflow: "ellipsis", minWidth: 0 },
  headerActions: { display: "flex", alignItems: "center", gap: 6, flexShrink: 0 },
  readers: { display: "flex", alignItems: "center", marginRight: 4 },
  readerRing: { display: "inline-flex", borderRadius: radius.full, marginLeft: -4 },
  viewOnly: {
    display: "inline-flex",
    alignItems: "center",
    gap: 5,
    height: 24,
    paddingInline: 8,
    borderRadius: radius.full,
    backgroundColor: color.warningSoft,
    color: color.warning,
    fontSize: text.xs,
    fontWeight: 600,
  },
  conn: {
    appearance: "none",
    display: "inline-flex",
    alignItems: "center",
    gap: 6,
    height: 26,
    paddingInline: 9,
    borderWidth: 0,
    borderRadius: radius.full,
    backgroundColor: { default: "transparent", ":hover": color.hover },
    color: { default: color.success, ":hover": color.success },
    fontSize: text.xs,
    fontWeight: 600,
    cursor: "pointer",
  },
  connOff: { backgroundColor: { default: color.warningSoft, ":hover": color.warningSoft }, color: { default: color.warning, ":hover": color.warning } },

  body: { position: "relative", display: "flex", flexGrow: 1, minHeight: 0 },
  column: { position: "relative", display: "flex", flexDirection: "column", flexGrow: 1, minWidth: 0 },
  scroll: { flexGrow: 1, minHeight: 0 },
  article: {
    width: "100%",
    maxWidth: 760,
    marginInline: "auto",
    paddingTop: { default: 56, [MOBILE]: 28 },
    paddingInline: { default: 48, [MOBILE]: 20 },
    paddingBottom: 200,
  },
  pageIcon: { fontSize: { default: 44, [MOBILE]: 36 }, lineHeight: 1, marginBottom: 14 },
  title: {
    display: "block",
    width: "100%",
    padding: 0,
    marginInline: -4,
    paddingInline: 4,
    borderWidth: 0,
    borderRadius: radius.md,
    backgroundColor: "transparent",
    color: color.text,
    fontFamily: font.sans,
    fontSize: { default: 34, [MOBILE]: 27 },
    fontWeight: 700,
    letterSpacing: "-0.025em",
    lineHeight: 1.18,
    resize: "none",
    outline: "none",
    "::placeholder": { color: color.textFaint },
  },
  summaryWrap: { position: "relative", marginTop: 10, marginInline: -10, paddingBlock: 4, paddingInline: 10, borderRadius: radius.lg },
  summary: {
    display: "block",
    width: "100%",
    padding: 0,
    borderWidth: 0,
    backgroundColor: "transparent",
    color: color.textMuted,
    fontFamily: font.sans,
    fontSize: { default: 17, [MOBILE]: 15.5 },
    lineHeight: 1.55,
    letterSpacing: "-0.005em",
    resize: "none",
    outline: "none",
    "::placeholder": { color: color.textFaint },
  },
  proposedField: {
    backgroundColor: color.accentSoft,
    boxShadow: `inset 3px 0 0 ${color.accent}`,
  },
  proposedBadge: {
    position: "absolute",
    top: -9,
    right: 10,
    paddingInline: 6,
    paddingBlock: 1,
    borderRadius: radius.full,
    backgroundColor: color.accent,
    color: "#fff",
    fontSize: text.xxs,
    fontWeight: 600,
    letterSpacing: "0.02em",
  },
  proposedChip: { display: "inline-flex", borderRadius: radius.full, boxShadow: `0 0 0 2px ${color.accent}` },
  meta: { display: "flex", alignItems: "center", flexWrap: "wrap", gap: 8, marginTop: 18, rowGap: 8 },
  metaText: { color: color.textFaint, fontSize: text.sm, fontVariantNumeric: "tabular-nums" },
  metaEnd: { marginLeft: "auto" },
  metaDivider: { width: 1, height: 14, backgroundColor: color.border },
  statusDot: { display: "inline-block", width: 8, height: 8, borderRadius: radius.full },
  statusPill: {
    display: "inline-flex",
    alignItems: "center",
    gap: 6,
    height: 24,
    paddingInline: 9,
    borderRadius: radius.full,
    boxShadow: `inset 0 0 0 1px ${color.border}`,
    color: color.textSecondary,
    fontSize: text.sm,
    fontWeight: 500,
  },
  tags: { display: "inline-flex", alignItems: "center", flexWrap: "wrap", gap: 5 },
  tag: {
    display: "inline-flex",
    alignItems: "center",
    gap: 3,
    height: 22,
    paddingInline: 8,
    borderRadius: radius.full,
    backgroundColor: color.hover,
    color: color.textSecondary,
    fontSize: text.xs,
    fontWeight: 500,
  },
  tagProposed: {
    backgroundColor: color.accentSoft,
    color: color.accentFg,
    boxShadow: `inset 0 0 0 1px ${color.borderFocus}`,
    borderStyle: "dashed",
  },
  tagRemove: {
    appearance: "none",
    display: "inline-flex",
    padding: 1,
    marginRight: -3,
    borderWidth: 0,
    borderRadius: radius.full,
    backgroundColor: { default: "transparent", ":hover": color.active },
    color: color.textFaint,
    cursor: "pointer",
  },
  tagAdd: {
    appearance: "none",
    display: "inline-flex",
    alignItems: "center",
    gap: 3,
    height: 22,
    paddingInline: 7,
    borderWidth: 0,
    borderRadius: radius.full,
    backgroundColor: { default: "transparent", ":hover": color.hover },
    color: color.textFaint,
    fontSize: text.xs,
    cursor: "pointer",
  },
  tagInput: {
    width: 90,
    height: 22,
    paddingInline: 8,
    borderWidth: 0,
    borderRadius: radius.full,
    backgroundColor: color.raised,
    boxShadow: `0 0 0 1px ${color.borderFocus}`,
    color: color.text,
    fontSize: text.xs,
    outline: "none",
  },
  rule: { height: 1, marginTop: 22, marginBottom: 26, backgroundColor: color.border },
  editorPlaceholder: { minHeight: 200 },
  subpages: { marginTop: 48 },
  subpagesTitle: { marginBottom: 10, color: color.textFaint, fontSize: text.xs, fontWeight: 600, textTransform: "uppercase", letterSpacing: "0.06em" },
  cards: { display: "grid", gridTemplateColumns: { default: "repeat(2, minmax(0, 1fr))", [MOBILE]: "minmax(0, 1fr)" }, gap: 8 },
  card: {
    appearance: "none",
    display: "flex",
    alignItems: "center",
    gap: 12,
    minHeight: 60,
    padding: 12,
    borderWidth: 0,
    borderRadius: radius.lg,
    backgroundColor: { default: color.raised, ":hover": color.hover },
    boxShadow: `inset 0 0 0 1px ${color.border}`,
    color: color.text,
    textAlign: "left",
    cursor: "pointer",
    transitionProperty: "background-color",
    transitionDuration: motion.fast,
  },
  cardProposed: { backgroundColor: color.accentSoft, boxShadow: `inset 0 0 0 1px ${color.borderFocus}` },
  cardAdd: { justifyContent: "center", gap: 6, color: color.textMuted, fontSize: text.md, boxShadow: `inset 0 0 0 1px ${color.border}`, borderStyle: "dashed" },
  cardIcon: { fontSize: 20 },
  cardMain: { display: "flex", flexDirection: "column", gap: 2, flexGrow: 1, minWidth: 0 },
  cardTitle: { fontSize: text.md, fontWeight: 600, overflow: "hidden", textOverflow: "ellipsis", whiteSpace: "nowrap" },
  cardSummary: { color: color.textMuted, fontSize: text.xs, overflow: "hidden", textOverflow: "ellipsis", whiteSpace: "nowrap" },

  drawer: {
    display: "flex",
    flexDirection: "column",
    width: { default: 320, [MOBILE]: "100%" },
    flexShrink: 0,
    borderLeftWidth: 1,
    borderLeftStyle: "solid",
    borderLeftColor: color.border,
    backgroundColor: color.panel,
    position: { default: "relative", "@media (max-width: 1000px)": "absolute" },
    top: 0,
    right: 0,
    bottom: 0,
    zIndex: 5,
    boxShadow: { default: "none", "@media (max-width: 1000px)": shadow.dialog },
  },
  drawerHeader: { display: "flex", alignItems: "center", gap: 8, height: 44, paddingInline: 16, flexShrink: 0 },
  drawerTitle: { fontSize: text.md, fontWeight: 600 },
  drawerCount: { color: color.textFaint, fontSize: text.xs },
  drawerClose: { marginLeft: "auto" },
  drawerScroll: { flexGrow: 1, minHeight: 0 },
  drawerList: { display: "flex", flexDirection: "column", gap: 2, paddingInline: 8, paddingBottom: 12 },
  drawerEmpty: { padding: 16, color: color.textMuted, fontSize: text.sm, lineHeight: 1.5 },
  comment: { display: "flex", gap: 10, padding: 8, borderRadius: radius.lg, backgroundColor: { default: "transparent", ":hover": color.hover } },
  commentResolved: { opacity: 0.6 },
  commentMain: { display: "flex", flexDirection: "column", gap: 3, flexGrow: 1, minWidth: 0 },
  commentMeta: { display: "flex", alignItems: "center", gap: 6, color: color.textFaint, fontSize: text.xs },
  commentAuthor: { color: color.text, fontSize: text.sm, fontWeight: 600 },
  commentBody: { color: color.textSecondary, fontSize: text.md, lineHeight: 1.5, overflowWrap: "anywhere" },
  resolvedBy: { color: color.success, fontSize: text.xs, fontWeight: 500 },
  resolve: {
    appearance: "none",
    display: "inline-flex",
    alignItems: "center",
    justifyContent: "center",
    width: 22,
    height: 22,
    marginLeft: "auto",
    padding: 0,
    borderWidth: 0,
    borderRadius: radius.full,
    backgroundColor: { default: "transparent", ":hover": color.successSoft },
    color: { default: color.textFaint, ":hover": color.success },
    cursor: "pointer",
  },
  resolveOn: { color: color.textMuted },
  resolvedToggle: {
    appearance: "none",
    display: "flex",
    alignItems: "center",
    gap: 4,
    marginTop: 8,
    paddingBlock: 6,
    paddingInline: 8,
    borderWidth: 0,
    backgroundColor: "transparent",
    color: color.textMuted,
    fontSize: text.xs,
    fontWeight: 500,
    cursor: "pointer",
  },
  chevron: { transitionProperty: "transform", transitionDuration: motion.base },
  chevronOpen: { transform: "rotate(90deg)" },
  composer: {
    display: "flex",
    flexDirection: "column",
    gap: 8,
    margin: 12,
    padding: 10,
    borderRadius: radius.lg,
    backgroundColor: color.raised,
    boxShadow: shadow.button,
    flexShrink: 0,
  },
  composerInput: {
    width: "100%",
    minHeight: 40,
    maxHeight: 160,
    padding: 0,
    borderWidth: 0,
    backgroundColor: "transparent",
    color: color.text,
    fontFamily: font.sans,
    fontSize: text.md,
    lineHeight: 1.5,
    resize: "none",
    outline: "none",
    "::placeholder": { color: color.textFaint },
  },
  composerFoot: { display: "flex", alignItems: "center", justifyContent: "space-between" },
  composerHint: { color: color.textFaint, fontSize: text.xxs },

  bar: {
    position: "absolute",
    left: "50%",
    bottom: { default: 22, [MOBILE]: 12 },
    zIndex: 10,
    width: "min(660px, calc(100% - 24px))",
    borderRadius: radius.xl,
    backgroundColor: color.overlay,
    boxShadow: shadow.dialog,
    overflow: "hidden",
    transform: "translateX(-50%)",
    animationName: rise,
    animationDuration: "220ms",
    animationTimingFunction: motion.ease,
  },
  barRow: { display: "flex", alignItems: "center", gap: 6, padding: 10, paddingLeft: 14 },
  barIcon: {
    display: "inline-flex",
    alignItems: "center",
    justifyContent: "center",
    width: 30,
    height: 30,
    flexShrink: 0,
    borderRadius: radius.lg,
    backgroundImage: "linear-gradient(135deg, rgba(139,92,246,0.18), rgba(94,106,210,0.18))",
    color: "#8b5cf6",
  },
  barText: { display: "flex", flexDirection: "column", gap: 1, flexGrow: 1, minWidth: 0, marginLeft: 4 },
  barTitle: { color: color.text, fontSize: text.md, fontWeight: 600, whiteSpace: "nowrap", overflow: "hidden", textOverflow: "ellipsis" },
  barSub: { color: color.textMuted, fontSize: text.xs, whiteSpace: "nowrap", overflow: "hidden", textOverflow: "ellipsis" },
  barGhost: { color: color.textSecondary },
  diff: {
    display: "flex",
    flexDirection: "column",
    gap: 2,
    maxHeight: "40vh",
    overflowY: "auto",
    padding: 8,
    borderBottomWidth: 1,
    borderBottomStyle: "solid",
    borderBottomColor: color.border,
    backgroundColor: color.sunken,
  },
  change: { display: "grid", gridTemplateColumns: { default: "96px minmax(0, 1fr)", [MOBILE]: "minmax(0, 1fr)" }, gap: 6, padding: 8 },
  changeLabel: { color: color.textFaint, fontSize: text.xs, fontWeight: 600, textTransform: "uppercase", letterSpacing: "0.05em", paddingTop: 2 },
  changeBody: { display: "flex", flexDirection: "column", gap: 4, minWidth: 0, fontSize: text.md, lineHeight: 1.5 },
  changeTags: { display: "flex", flexWrap: "wrap", gap: 5 },
  before: { color: color.textMuted, textDecorationLine: "line-through", textDecorationColor: color.danger, backgroundColor: color.dangerSoft, borderRadius: radius.xs, paddingInline: 3 },
  after: { color: color.text, backgroundColor: color.successSoft, borderRadius: radius.xs, paddingInline: 3, alignSelf: "flex-start" },
  outline: { color: color.textMuted, fontSize: text.sm },
});
