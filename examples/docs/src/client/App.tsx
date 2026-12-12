import * as stylex from "@stylexjs/stylex";
import { type SyncedStore, createBrowserSyncbase, fractionalKeyBetween } from "@syncbase/client";
import { SyncbaseProvider, useAwareness, useQuery, useSyncbase } from "@syncbase/react";
import {
  AppShell,
  Avatar,
  BootScreen,
  Dialog,
  EmptyState,
  Kbd,
  Menu,
  MenuContent,
  MenuGroup,
  MenuItem,
  MenuLabel,
  MenuSeparator,
  MenuTrigger,
  SidebarBody,
  SidebarFooter,
  SidebarHeader,
  useShell,
} from "@syncbase/ui";
import { color, motion, radius, shadow, text } from "@syncbase/ui/tokens.stylex";
import { Check, ChevronRight, ExternalLink, Lock, Plus, Search, ShieldCheck, Users } from "lucide-react";
import { type ReactNode, useEffect, useMemo, useState } from "react";
import { BrowserRouter } from "react-router";
import lockfile from "../../syncbase.lock.json";
import { ALL_SPACE_GROUPS, DEFAULT_USER, PERSONAS, canEditPages, docsGroupsFor, personOf } from "../shared/access.ts";
import { DOCS_MODELS, DocPage, Space } from "../shared/models.ts";
import { DetailMenuItem } from "./DetailMenuItem.tsx";
import { type ActiveProposal, PageView } from "./PageView.tsx";
import { Toasts, notify } from "./toast.tsx";
import { APP_BASE, ROOM_SUFFIX, urlForUser, usePageRoute } from "./routes.ts";
import { SearchPalette } from "./SearchPalette.tsx";

const SERVER_URL =
  (import.meta as { env?: Record<string, string> }).env?.VITE_DOCS_URL ??
  (window.location.port === "5183" ? "http://127.0.0.1:8893" : `${window.location.origin}${APP_BASE}`);

/* ─────────────────────────────── App ─────────────────────────────── */

export function App() {
  const [userId] = useState(() => new URLSearchParams(window.location.search).get("user") ?? DEFAULT_USER);
  const [ready, setReady] = useState(false);
  const { store, dispose } = useMemo(
    () =>
      createBrowserSyncbase({
        models: DOCS_MODELS,
        lockfile,
        worker: (kind, name) =>
          kind === "shared"
            ? new SharedWorker(new URL("./syncbase.worker.ts", import.meta.url), { type: "module", name })
            : new Worker(new URL("./syncbase.worker.ts", import.meta.url), { type: "module", name }),
        baseUrl: SERVER_URL,
        userId,
        // The same rule the server applies: a space you are not in never reaches this device.
        syncGroups: docsGroupsFor(userId),
        dbName: `docs-${userId}${ROOM_SUFFIX}`,
        onReject: (rej) => notify(`Change not saved: ${rej.error.replace(/^forbidden: /, "")}`),
      }),
    [userId],
  );

  useEffect(() => {
    let cancelled = false;
    void store.restoreLocal().then((restored) => {
      if (restored && !cancelled) setReady(true);
    });
    void store.connect().then(() => {
      if (!cancelled) setReady(true);
    });
    (window as unknown as { __syncbase?: SyncedStore }).__syncbase = store;
    return () => {
      cancelled = true;
      dispose();
    };
  }, [store, dispose]);

  if (!ready) return <BootScreen label="Opening your workspace" />;
  return (
    <SyncbaseProvider store={store}>
      <BrowserRouter basename={APP_BASE || "/"}>
        <Workspace userId={userId} />
      </BrowserRouter>
      <Toasts />
    </SyncbaseProvider>
  );
}

function Workspace({ userId }: { userId: string }) {
  const store = useSyncbase();
  const { pageId, openPage } = usePageRoute();
  const spaces = useQuery((st) => st.query(Space).orderBy("sortKey").all());
  const pages = useQuery((st) => st.query(DocPage).orderBy("sortKey").limit(500).all());
  const [active, setActive] = useState<ActiveProposal | null>(null);
  // While a proposal is previewed the tree reads the overlay, so a drafted subpage shows in place.
  const overlayPages = useQuery((st) =>
    active?.phase === "ready" ? st.query(DocPage).inOverlay(active.overlay).orderBy("sortKey").limit(500).all({ suspend: false }) : null,
  );
  const treePages = overlayPages && overlayPages.length > 0 ? overlayPages : pages;
  const [paletteOpen, setPaletteOpen] = useState(false);

  // Who is reading what: one awareness channel for the workspace, `{ pageId }` per client.
  const { peers, setAwareness } = useAwareness("docs-presence");
  useEffect(() => {
    setAwareness(pageId ? new TextEncoder().encode(JSON.stringify({ pageId })) : null);
  }, [pageId, setAwareness]);
  const readers = useMemo(() => {
    const byPage = new Map<string, string[]>();
    for (const peer of peers) {
      if (peer.userId === userId || peer.payload.byteLength === 0) continue;
      try {
        const { pageId: at } = JSON.parse(new TextDecoder().decode(peer.payload)) as { pageId?: string };
        if (!at) continue;
        const list = byPage.get(at) ?? [];
        if (!list.includes(peer.userId)) list.push(peer.userId);
        byPage.set(at, list);
      } catch {}
    }
    return byPage;
  }, [peers, userId]);

  useEffect(() => {
    const onKey = (e: KeyboardEvent) => {
      if ((e.metaKey || e.ctrlKey) && e.key.toLowerCase() === "k") {
        e.preventDefault();
        setPaletteOpen((o) => !o);
      }
    };
    window.addEventListener("keydown", onKey);
    return () => window.removeEventListener("keydown", onKey);
  }, []);

  // No page in the URL: open the first page of the first space.
  const first = spaces.length > 0 ? pages.find((p) => p.spaceId === spaces[0]!.id && !p.parentId) : undefined;
  useEffect(() => {
    if (!pageId && first) void openPage(first.id, { replace: true });
  }, [pageId, first?.id]);

  const page = pages.find((p) => p.id === pageId) ?? (pageId && overlayPages?.find((p) => p.id === pageId)) ?? undefined;
  const canEdit = canEditPages(userId);

  const createPage = async (spaceId: string, parentId = "") => {
    const space = spaces.find((sp) => sp.id === spaceId);
    if (!space) return;
    const siblings = pages.filter((p) => p.spaceId === spaceId && p.parentId === parentId);
    const created = store.create(
      DocPage,
      {
        spaceId,
        parentId,
        syncGroup: space.syncGroup,
        title: "",
        icon: "📄",
        createdBy: userId,
        updatedBy: userId,
        updatedAt: Date.now(),
        sortKey: fractionalKeyBetween(siblings.at(-1)?.sortKey || null, null),
      },
      { syncGroups: [space.syncGroup] },
    );
    await created.save();
    void openPage(created.id);
  };

  return (
    <Dialog open={paletteOpen} onOpenChange={setPaletteOpen}>
      <AppShell
        sidebarWidth={264}
        sidebar={
          <Sidebar
            userId={userId}
            spaces={spaces}
            pages={treePages}
            livePageIds={new Set(pages.map((p) => p.id))}
            currentId={pageId}
            readers={readers}
            canEdit={canEdit}
            onOpen={(id) => void openPage(id)}
            onCreate={(spaceId) => void createPage(spaceId)}
            onSearch={() => setPaletteOpen(true)}
          />
        }
      >
        {page ? (
          <PageView
            key={page.id}
            page={page}
            pages={treePages}
            spaces={spaces}
            userId={userId}
            canEdit={canEdit}
            readers={readers.get(page.id) ?? []}
            active={active?.pageId === page.id ? active : null}
            setActive={setActive}
            onOpen={(id) => void openPage(id)}
            onCreateChild={() => void createPage(page.spaceId, page.id)}
            onSearch={() => setPaletteOpen(true)}
          />
        ) : pageId && pages.length > 0 ? (
          <NotShared userId={userId} />
        ) : (
          <EmptyState title="Loading pages…" />
        )}
      </AppShell>
      {paletteOpen && (
        <SearchPalette
          spaces={spaces}
          onOpen={(id) => {
            setPaletteOpen(false);
            void openPage(id);
          }}
        />
      )}
    </Dialog>
  );
}

function NotShared({ userId }: { userId: string }) {
  const person = personOf(userId);
  return (
    <EmptyState
      icon={<Lock size={22} strokeWidth={1.5} />}
      title="This page isn't shared with you"
      description={`${person.name} (${person.role}) can open ${person.access.toLowerCase()}. Pages of other spaces never reach this device, so there is nothing here to show.`}
    />
  );
}

/* ───────────────────────────── Sidebar ───────────────────────────── */

function Sidebar({
  userId,
  spaces,
  pages,
  livePageIds,
  currentId,
  readers,
  canEdit,
  onOpen,
  onCreate,
  onSearch,
}: {
  userId: string;
  spaces: Space[];
  pages: DocPage[];
  livePageIds: Set<string>;
  currentId: string | null;
  readers: Map<string, string[]>;
  canEdit: boolean;
  onOpen: (id: string) => void;
  onCreate: (spaceId: string) => void;
  onSearch: () => void;
}) {
  const { closeSidebar } = useShell();
  const [collapsed, setCollapsed] = useState<Set<string>>(new Set());
  const hiddenSpaces = ALL_SPACE_GROUPS.length - spaces.length;
  const children = useMemo(() => {
    const map = new Map<string, DocPage[]>();
    for (const p of pages) {
      const key = `${p.spaceId}/${p.parentId}`;
      map.set(key, [...(map.get(key) ?? []), p]);
    }
    return map;
  }, [pages]);

  const open = (id: string) => {
    onOpen(id);
    closeSidebar();
  };
  const toggle = (id: string) =>
    setCollapsed((prev) => {
      const next = new Set(prev);
      if (next.has(id)) next.delete(id);
      else next.add(id);
      return next;
    });

  const renderTree = (spaceId: string, parentId: string, depth: number): ReactNode =>
    (children.get(`${spaceId}/${parentId}`) ?? []).map((p) => {
      const kids = children.get(`${spaceId}/${p.id}`) ?? [];
      const isOpen = !collapsed.has(p.id);
      const here = readers.get(p.id) ?? [];
      const proposed = !livePageIds.has(p.id);
      return (
        <div key={p.id}>
          <div
            role="treeitem"
            aria-selected={p.id === currentId}
            aria-expanded={kids.length > 0 ? isOpen : undefined}
            tabIndex={0}
            onClick={() => open(p.id)}
            onKeyDown={(e) => {
              if (e.key === "Enter") open(p.id);
            }}
            {...stylex.props(s.row, p.id === currentId && s.rowActive, proposed && s.rowProposed, dyn.indent(`${4 + depth * 14}px`))}
          >
            <button
              type="button"
              aria-label={isOpen ? "Collapse" : "Expand"}
              tabIndex={-1}
              onClick={(e) => {
                e.stopPropagation();
                toggle(p.id);
              }}
              {...stylex.props(s.chevron, kids.length === 0 && s.chevronHidden)}
            >
              <ChevronRight size={12} strokeWidth={2.2} {...stylex.props(s.chevronIcon, isOpen && s.chevronOpen)} />
            </button>
            <span {...stylex.props(s.rowIcon)}>{p.icon}</span>
            <span {...stylex.props(s.rowLabel)}>{p.title || "Untitled"}</span>
            {proposed && <span {...stylex.props(s.proposedTag)}>proposed</span>}
            {here.length > 0 && (
              <span {...stylex.props(s.rowPeers)}>
                {here.slice(0, 3).map((h) => (
                  <span key={h} title={`${personOf(h).name} is here`} {...stylex.props(s.peerDot, dyn.bg(personOf(h).color))} />
                ))}
              </span>
            )}
          </div>
          {kids.length > 0 && isOpen && renderTree(spaceId, p.id, depth + 1)}
        </div>
      );
    });

  return (
    <>
      <SidebarHeader>
        <span {...stylex.props(s.logo)}>A</span>
        <span {...stylex.props(s.workspaceName)}>Acme Docs</span>
      </SidebarHeader>
      <div {...stylex.props(s.searchWrap)}>
        <button type="button" onClick={onSearch} {...stylex.props(s.searchButton)}>
          <Search size={14} strokeWidth={2} />
          <span {...stylex.props(s.searchLabel)}>Search pages</span>
          <Kbd>⌘K</Kbd>
        </button>
      </div>
      <SidebarBody>
        {spaces.map((space) => (
          <section key={space.id} role="tree" aria-label={space.name} {...stylex.props(s.space)}>
            <div {...stylex.props(s.spaceTitle)}>
              <span {...stylex.props(s.spaceIcon)}>{space.icon}</span>
              <span {...stylex.props(s.spaceName)}>{space.name}</span>
              {space.visibility !== "public" && (
                <span title={space.visibility === "private" ? "Private: leadership only" : "Team members only"} {...stylex.props(s.spaceLock)}>
                  {space.visibility === "private" ? <Lock size={11} /> : <Users size={11} />}
                </span>
              )}
              {canEdit && (
                <button type="button" aria-label={`New page in ${space.name}`} onClick={() => onCreate(space.id)} {...stylex.props(s.spaceAdd)}>
                  <Plus size={13} />
                </button>
              )}
            </div>
            {renderTree(space.id, "", 0)}
          </section>
        ))}
        {hiddenSpaces > 0 && (
          <div {...stylex.props(s.accessNote)}>
            <ShieldCheck size={14} strokeWidth={1.75} {...stylex.props(s.accessIcon)} />
            <span>
              <strong {...stylex.props(s.accessStrong)}>
                {hiddenSpaces} {hiddenSpaces === 1 ? "space" : "spaces"} not shared with you.
              </strong>{" "}
              Their pages never sync to this device{canEdit ? "" : ", and guests can comment but not edit"}.
            </span>
          </div>
        )}
      </SidebarBody>
      <SidebarFooter>
        <UserSwitcher userId={userId} />
      </SidebarFooter>
    </>
  );
}

function UserSwitcher({ userId }: { userId: string }) {
  const person = personOf(userId);
  const other = PERSONAS.find((p) => p.handle !== userId) ?? PERSONAS[0]!;
  return (
    <Menu>
      <MenuTrigger render={<button type="button" {...stylex.props(s.userButton)} />}>
        <Avatar name={person.name} tint={person.color} size={24} />
        <span {...stylex.props(s.userText)}>
          <span {...stylex.props(s.userName)}>{person.name}</span>
          <span {...stylex.props(s.userRole)}>
            {person.role} · {person.access}
          </span>
        </span>
      </MenuTrigger>
      <MenuContent side="top" width={264}>
        <MenuGroup>
          <MenuLabel>View the workspace as</MenuLabel>
          {PERSONAS.map((p) => (
            <DetailMenuItem
              key={p.handle}
              icon={<Avatar name={p.name} tint={p.color} size={20} />}
              label={`${p.name.split(" ")[0]} · ${p.role}`}
              detail={p.access}
              trailing={p.handle === userId ? <Check size={14} {...stylex.props(s.personaCheck)} /> : null}
              onClick={() => {
                if (p.handle !== userId) window.location.assign(urlForUser(p.handle));
              }}
            />
          ))}
        </MenuGroup>
        <MenuSeparator />
        <MenuItem icon={<ExternalLink size={14} />} onClick={() => window.open(urlForUser(other.handle), "_blank")}>
          Open as {other.name.split(" ")[0]} in a new tab
        </MenuItem>
      </MenuContent>
    </Menu>
  );
}

/* ────────────────────────────── Styles ───────────────────────────── */

const dyn = stylex.create({
  indent: (pad: string) => ({ paddingLeft: pad }),
  bg: (tint: string) => ({ backgroundColor: tint }),
});

const s = stylex.create({
  logo: {
    display: "inline-flex",
    alignItems: "center",
    justifyContent: "center",
    width: 22,
    height: 22,
    borderRadius: radius.md,
    backgroundImage: "linear-gradient(135deg, #6d79e0, #a855f7)",
    color: "#fff",
    fontSize: 12,
    fontWeight: 700,
  },
  workspaceName: { fontSize: text.md, fontWeight: 600, letterSpacing: "-0.01em" },
  searchWrap: { paddingInline: 8, paddingBottom: 10, flexShrink: 0 },
  searchButton: {
    appearance: "none",
    display: "flex",
    alignItems: "center",
    gap: 8,
    width: "100%",
    height: 30,
    paddingInline: 9,
    borderWidth: 0,
    borderRadius: radius.md,
    backgroundColor: { default: color.raised, ":hover": color.panel },
    boxShadow: shadow.button,
    color: color.textMuted,
    fontSize: text.md,
    cursor: "pointer",
    transitionProperty: "background-color",
    transitionDuration: motion.fast,
  },
  searchLabel: { flexGrow: 1, textAlign: "left" },
  space: { display: "flex", flexDirection: "column", gap: 1 },
  spaceTitle: {
    display: "flex",
    alignItems: "center",
    gap: 7,
    height: 26,
    paddingInline: 8,
    color: color.textMuted,
    fontSize: text.xs,
    fontWeight: 600,
    letterSpacing: "0.01em",
  },
  spaceIcon: { fontSize: 12 },
  spaceName: { flexGrow: 1, minWidth: 0, overflow: "hidden", textOverflow: "ellipsis", whiteSpace: "nowrap" },
  spaceLock: { display: "inline-flex", color: color.textFaint },
  spaceAdd: {
    appearance: "none",
    display: "inline-flex",
    alignItems: "center",
    justifyContent: "center",
    width: 20,
    height: 20,
    padding: 0,
    borderWidth: 0,
    borderRadius: radius.sm,
    backgroundColor: { default: "transparent", ":hover": color.hover },
    color: { default: color.textFaint, ":hover": color.text },
    cursor: "pointer",
  },
  row: {
    display: "flex",
    alignItems: "center",
    gap: 5,
    height: 28,
    paddingRight: 8,
    borderRadius: radius.md,
    backgroundColor: { default: "transparent", ":hover": color.hover },
    color: { default: color.textSecondary, ":hover": color.text },
    fontSize: text.md,
    fontWeight: 500,
    cursor: "pointer",
    outline: "none",
    boxShadow: { default: null, ":focus-visible": shadow.focus },
    userSelect: "none",
  },
  rowActive: { backgroundColor: { default: color.active, ":hover": color.active }, color: color.text },
  rowProposed: { color: color.accentFg, fontStyle: "italic", backgroundColor: { default: color.accentSoft, ":hover": color.accentSoft } },
  chevron: {
    appearance: "none",
    display: "inline-flex",
    alignItems: "center",
    justifyContent: "center",
    width: 16,
    height: 16,
    flexShrink: 0,
    padding: 0,
    borderWidth: 0,
    borderRadius: radius.xs,
    backgroundColor: { default: "transparent", ":hover": color.active },
    color: color.textFaint,
    cursor: "pointer",
  },
  chevronHidden: { visibility: "hidden" },
  chevronIcon: { transitionProperty: "transform", transitionDuration: motion.base },
  chevronOpen: { transform: "rotate(90deg)" },
  rowIcon: { width: 18, flexShrink: 0, fontSize: 14, textAlign: "center" },
  rowLabel: { flexGrow: 1, minWidth: 0, overflow: "hidden", textOverflow: "ellipsis", whiteSpace: "nowrap" },
  proposedTag: { fontSize: text.xxs, fontStyle: "normal", fontWeight: 600, textTransform: "uppercase", letterSpacing: "0.04em" },
  rowPeers: { display: "inline-flex", gap: 2 },
  peerDot: { width: 7, height: 7, borderRadius: radius.full, boxShadow: `0 0 0 1.5px ${color.canvas}` },
  accessNote: {
    display: "flex",
    gap: 8,
    marginInline: 4,
    padding: 10,
    borderRadius: radius.lg,
    backgroundColor: color.hover,
    color: color.textMuted,
    fontSize: text.xs,
    lineHeight: 1.5,
  },
  accessIcon: { flexShrink: 0, marginTop: 1, color: color.success },
  accessStrong: { color: color.textSecondary, fontWeight: 600 },
  userButton: {
    appearance: "none",
    display: "flex",
    alignItems: "center",
    gap: 9,
    width: "100%",
    padding: 6,
    borderWidth: 0,
    borderRadius: radius.lg,
    backgroundColor: { default: "transparent", ":hover": color.hover },
    color: color.text,
    textAlign: "left",
    cursor: "pointer",
  },
  userText: { display: "flex", flexDirection: "column", minWidth: 0, gap: 1 },
  userName: { fontSize: text.md, fontWeight: 600 },
  userRole: { color: color.textMuted, fontSize: text.xs, overflow: "hidden", textOverflow: "ellipsis", whiteSpace: "nowrap" },
  personaCheck: { flexShrink: 0, marginTop: 3, color: color.accentFg },
});
