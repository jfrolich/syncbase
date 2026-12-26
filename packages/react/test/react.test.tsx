import { afterEach, beforeEach, describe, expect, test } from "bun:test";
import { StrictMode, Suspense, act, memo, startTransition, useLayoutEffect, useState } from "react";
import { createRoot } from "react-dom/client";
import { renderToReadableStream } from "react-dom/server";
import {
  type CrdtFieldController,
  type InMemoryServerBackend,
  InMemorySyncHub,
  Model,
  type PartialLoadRequest,
  type ReactiveCollection,
  type RustWasmModule,
  type SyncTransport,
  createInProcessHost,
  SimpleTextCrdtCodec,
  type SimpleTextDoc,
  SyncedStore,
  belongsTo,
  buildSchemaDescriptor,
  crdtField,
  field,
  hasMany,
  model,
} from "@syncbase/client";
import { SuspenseResource, runInTransition, signal } from "@syncbase/reactive";
import { loadSyncbaseWasm } from "../../wasm/src/index.ts";
import { ServerEngine } from "../../client/test/server-engine.ts";
import { installMinimalDom } from "./minimal-dom.ts";
import {
  COLLECTION_SUSPEND_MS,
  SyncbaseProvider,
  useCollection,
  useCrdt,
  useModel,
  useQuery,
  useReactive,
} from "../src/index.tsx";
import { rid } from "../../client/test/rid.ts";

@model({ name: "User", loadStrategy: "partial" })
class User extends Model {
  @field() accessor name = "";
}

@model({ name: "Team", loadStrategy: "instant" })
class Team extends Model {
  @field() accessor name = "";
  @hasMany(() => Todo, { foreignKey: "teamId" }) accessor todos!: ReactiveCollection<Todo>;
}

@model({ name: "Todo", loadStrategy: "partial" })
class Todo extends Model {
  @field() accessor title = "";
  @field() accessor done = false;
  @field({ indexed: true }) accessor teamId = "";
  @field({ indexed: true }) accessor assigneeId = "";
  @belongsTo(() => User, { foreignKey: "assigneeId", load: "lazy" })
  accessor assignee!: User | undefined;
  @crdtField(SimpleTextCrdtCodec) accessor body!: CrdtFieldController<SimpleTextDoc>;

  get displayLabel(): string {
    return `${this.title} (${this.done ? "done" : "open"})`;
  }
}

const wasm = (await loadSyncbaseWasm()) as unknown as RustWasmModule;

/**
 * Every store here reads an in-process engine host through its cache (RFC 0004): rows and
 * query results come from the host one message hop later, so tests preload what a route
 * loader would, and wait for the host (`store.settled()`) where a write's effect on other
 * queries is checked.
 */
function hostStore(transport?: SyncTransport): SyncedStore {
  const host = createInProcessHost({
    models: [User, Team, Todo],
    wasm,
    ...(transport ? { transport } : {}),
    opfsOptions: { getOpfsRoot: async () => null },
  });
  return new SyncedStore({ userId: "u", models: [User, Team, Todo], host });
}

async function renderStreamToString(element: React.ReactElement): Promise<string> {
  const stream = await renderToReadableStream(element);
  await stream.allReady;
  return await new Response(stream).text();
}

/**
 * React warns "A component was suspended by an uncached promise" when a replay passes `use` a
 * different thenable at a position an earlier pass used: every suspension must be on a stable
 * promise, and a component waiting for two reads in turn must keep each at its own position
 * (`suspendWithPromise`). Any such warning fails the test that caused it.
 */
let uncachedWarnings: string[] = [];
const consoleError = console.error;
beforeEach(() => {
  uncachedWarnings = [];
  console.error = (...args: unknown[]) => {
    const msg = args.map(String).join(" ");
    if (msg.includes("uncached promise")) uncachedWarnings.push(msg);
    consoleError(...args);
  };
});
afterEach(() => {
  console.error = consoleError;
  expect(uncachedWarnings, "React warned about an uncached promise").toEqual([]);
});

describe("@syncbase/react with React 19 Suspense (zero observer())", () => {
  test("plain components with useModel() and useCollection() suspend while partial slice hydrates and resolve with data", async () => {
    const schema = buildSchemaDescriptor([User, Team, Todo]);
    const serverEngine = new ServerEngine(schema);
    await serverEngine.applyServerBatch({
      headSeq: 2,
      rejected: [],
      events: [
        {
          seq: 1,
          clientEventId: null,
          op: { op: "put", model: "Team", id: rid("eng"), fields: { name: "Engineering" }, syncGroups: [] },
        },
        {
          seq: 2,
          clientEventId: null,
          op: {
            op: "put",
            model: "Todo",
            id: rid("t1"),
            fields: { title: "Ship Suspense", teamId: rid("eng") },
            syncGroups: [],
          },
        },
      ],
    });

    const backend: InMemoryServerBackend = {
      async submitMutations() {
        return { events: [], rejected: [], headSeq: 2 };
      },
      async fetchBootstrap() {
        return { rows: serverEngine.scanModel("Team"), headSeq: 2 };
      },
      async fetchPartial({ model: m, indexName, keyValue }) {
        await new Promise((r) => setTimeout(r, 15));
        return { rows: serverEngine.scanIndex(m, indexName, keyValue), firstSeq: 2 };
      },
      async fetchDelta() {
        return { events: [], rejected: [], headSeq: 2 };
      },
    };

    const hub = new InMemorySyncHub(backend);
    const store = hostStore(hub.createTransport());
    await store.connect();
    const team = (await store.load(Team, rid("eng")))!;

    // 1. Plain component using `useModel` and reading `team.todos.items` directly (no observer()).
    function TodoList({ teamId }: { teamId: string }) {
      const t = useModel(Team, teamId)!;
      return (
        <ul>
          {t.todos.items.map((todo) => (
            <li key={todo.id}>{todo.title}</li>
          ))}
        </ul>
      );
    }

    // 2. Explicit hook-based component using `useCollection()` + `useQuery()`.
    function HookTodoCount({ team: t }: { team: Team }) {
      const items = useCollection(t.todos);
      const teamName = useQuery((s) => s.get(Team, t.id)?.name ?? "");
      return (
        <div>
          {teamName}:{items.length}
        </div>
      );
    }

    const html = await renderStreamToString(
      <SyncbaseProvider store={store}>
        <Suspense fallback={<span>Loading...</span>}>
          <TodoList teamId={rid("eng")} />
          <HookTodoCount team={team} />
        </Suspense>
      </SyncbaseProvider>,
    );

    expect(html).toContain("Ship Suspense");
    expect(html).toContain("Engineering");
    expect(html).toContain("1");
  });

  test("a slice that loads slowly suspends briefly, then renders an empty list until its rows arrive", async () => {
    const dom = installMinimalDom();
    try {
      const schema = buildSchemaDescriptor([User, Team, Todo]);
      const serverEngine = new ServerEngine(schema);
      await serverEngine.applyServerBatch({
        headSeq: 3,
        rejected: [],
        events: [
          { seq: 1, clientEventId: null, op: { op: "put", model: "Team", id: rid("eng"), fields: { name: "Engineering" }, syncGroups: [] } },
          { seq: 2, clientEventId: null, op: { op: "put", model: "Todo", id: rid("t1"), fields: { title: "Alpha", teamId: rid("eng") }, syncGroups: [] } },
          { seq: 3, clientEventId: null, op: { op: "put", model: "Todo", id: rid("t2"), fields: { title: "Beta", teamId: rid("eng") }, syncGroups: [] } },
        ],
      });
      let releaseFetch!: () => void;
      const fetched = new Promise<void>((r) => (releaseFetch = r));
      const backend: InMemoryServerBackend = {
        async submitMutations() {
          return { events: [], rejected: [], headSeq: 3 };
        },
        async fetchBootstrap() {
          return { rows: serverEngine.scanModel("Team"), headSeq: 3 };
        },
        async fetchPartial({ model: m, indexName, keyValue }) {
          await fetched;
          return { rows: serverEngine.scanIndex(m, indexName, keyValue), firstSeq: 3 };
        },
        async fetchDelta() {
          return { events: [], rejected: [], headSeq: 3 };
        },
      };
      const store = hostStore(new InMemorySyncHub(backend).createTransport());
      await store.connect();
      const team = (await store.load(Team, rid("eng")))!;

      // Reads the relation through a tracked model, no collection hook.
      function ProxyList() {
        const t = useModel(team);
        return <b>proxy:{t.todos.map((x) => x.title).join(",")}</b>;
      }
      function HookList() {
        const items = useCollection(team.todos);
        return <i>hook:{items.map((x) => x.title).join(",")}</i>;
      }

      const container = dom.document.createElement("div");
      const root = createRoot(container as unknown as Element);
      await act(async () => {
        root.render(
          <SyncbaseProvider store={store}>
            <Suspense fallback={<span>Loading...</span>}>
              <ProxyList />
              <HookList />
            </Suspense>
          </SyncbaseProvider>,
        );
      });
      expect(container.textContent).toBe("Loading...");

      // Past the limit with the slice still loading: empty lists, not the fallback.
      await act(async () => {
        await new Promise((r) => setTimeout(r, COLLECTION_SUSPEND_MS + 25));
      });
      expect(container.textContent).toBe("proxy:hook:");

      await act(async () => {
        releaseFetch();
        await new Promise((r) => setTimeout(r, 10));
        await store.settled();
      });
      expect(container.textContent).toBe("proxy:Alpha,Betahook:Alpha,Beta");

      await act(async () => root.unmount());
    } finally {
      dom.cleanup();
    }
  });

  test("useCollection() renders a page: its count is the whole list's, and loadMore() adds rows without emptying the list", async () => {
    const dom = installMinimalDom();
    try {
      const store = hostStore();
      await store.create(Team, { name: "Core" }, { id: rid("core") }).save();
      for (let i = 0; i < 7; i++) await store.create(Todo, { title: `T${i}`, teamId: rid("core") }, { id: rid(`t${i}`) }).save();
      await store.create(Todo, { title: "other team", teamId: "ops" }, { id: rid("x") }).save();
      const todos = store.where(Todo, "teamId", rid("core"), { pageSize: 3, orderBy: ["title", "desc"] });
      await todos.load();

      const screens: string[] = [];
      let more: (() => Promise<void>) | null = null;
      function List() {
        const items = useCollection(todos);
        more = () => items.loadMore();
        const screen = `${items.map((t) => t.title).join(",")} | ${items.length} of ${items.count}${items.hasMore ? " +" : ""}`;
        screens.push(screen);
        return <p>{screen}</p>;
      }
      const container = dom.document.createElement("div");
      const root = createRoot(container as unknown as Element);
      await act(async () => {
        root.render(
          <SyncbaseProvider store={store}>
            <Suspense fallback={<span>Loading...</span>}>
              <List />
            </Suspense>
          </SyncbaseProvider>,
        );
      });
      expect(container.textContent).toBe("T6,T5,T4 | 3 of 7 +");

      const from = screens.length;
      await act(async () => {
        await more!();
        await store.settled();
      });
      expect(container.textContent).toBe("T6,T5,T4,T3,T2,T1 | 6 of 7 +");
      // Between the click and the larger page: the first page, never an empty or pending list.
      for (const sc of screens.slice(from)) expect(["T6,T5,T4 | 3 of 7 +", "T6,T5,T4,T3,T2,T1 | 6 of 7 +"]).toContain(sc);

      await act(async () => {
        await more!();
        await store.settled();
      });
      expect(container.textContent).toBe("T6,T5,T4,T3,T2,T1,T0 | 7 of 7");

      // A row created in the list shows in its place and counts.
      await act(async () => {
        await store.create(Todo, { title: "T9", teamId: rid("core") }, { id: rid("t9") }).save();
        await store.settled();
      });
      expect(container.textContent).toBe("T9,T6,T5,T4,T3,T2,T1,T0 | 8 of 8");
      await act(async () => root.unmount());
      store.dispose();
    } finally {
      dom.cleanup();
    }
  });

  test("useCrdt() renders live CRDT document text", async () => {
    const store = hostStore();
    const todo = store.create(Todo, { title: "Doc", teamId: rid("eng") }, { id: rid("d1") });
    await todo.save();
    todo.body.doc.append("c1", "Rich text works", 1);

    function DocViewer({ item }: { item: Todo }) {
      const { doc } = useCrdt<SimpleTextDoc>(item, "body");
      return <article>{doc.toString()}</article>;
    }

    const html = await renderStreamToString(
      <SyncbaseProvider store={store}>
        <DocViewer item={todo} />
      </SyncbaseProvider>,
    );
    expect(html).toContain("Rich text works");
  });

  test("startTransition + Suspense holds previous UI without flashing fallback, even when remote deltas arrive mid-transition", async () => {
    const dom = installMinimalDom();
    try {
      const schema = buildSchemaDescriptor([User, Team, Todo]);
      const serverEngine = new ServerEngine(schema);
      await serverEngine.applyServerBatch({
        headSeq: 4,
        rejected: [],
        events: [
          { seq: 1, clientEventId: null, op: { op: "put", model: "Team", id: rid("eng"), fields: { name: "Engineering" }, syncGroups: [] } },
          { seq: 2, clientEventId: null, op: { op: "put", model: "Team", id: "design", fields: { name: "Design" }, syncGroups: [] } },
          { seq: 3, clientEventId: null, op: { op: "put", model: "Todo", id: rid("t1"), fields: { title: "Ship Suspense", teamId: rid("eng") }, syncGroups: [] } },
          { seq: 4, clientEventId: null, op: { op: "put", model: "Todo", id: rid("t2"), fields: { title: "Design Icons", teamId: "design" }, syncGroups: [] } },
        ],
      });

      let releaseDesignFetch!: () => void;
      const designFetchBlocked = new Promise<void>((r) => {
        releaseDesignFetch = r;
      });

      const backend: InMemoryServerBackend = {
        async submitMutations() {
          return { events: [], rejected: [], headSeq: 4 };
        },
        async fetchBootstrap() {
          return { rows: serverEngine.scanModel("Team"), headSeq: 4 };
        },
        async fetchPartial({ model: m, indexName, keyValue }) {
          if (keyValue === "design") {
            await designFetchBlocked;
          }
          return { rows: serverEngine.scanIndex(m, indexName, keyValue), firstSeq: 4 };
        },
        async fetchDelta() {
          return { events: [], rejected: [], headSeq: 4 };
        },
      };

      const hub = new InMemorySyncHub(backend);
      const store = hostStore(hub.createTransport());
      await store.connect();
      // Pre-hydrate rid("eng") so initial mount renders immediately.
      await (await store.load(Team, rid("eng")))!.todos.load();

      let fallbackCommits = 0;
      function Fallback() {
        useLayoutEffect(() => {
          fallbackCommits++;
        }, []);
        return <span>FALLBACK</span>;
      }

      // Plain component — NO observer()!
      let visibleTodoProxy: Todo | null = null;
      function TeamTodos({ teamId }: { teamId: string }) {
        const team = useModel(Team, teamId)!;
        const items = team.todos.items;
        if (teamId === rid("eng") && items[0]) visibleTodoProxy = items[0];
        return (
          <section>
            <h1>{team.name}</h1>
            <ul>
              {items.map((t) => (
                <li key={t.id}>{t.title}</li>
              ))}
            </ul>
          </section>
        );
      }

      let setSelectedTeam!: (id: string) => void;
      function App() {
        const [teamId, setTeamId] = useState(rid("eng"));
        setSelectedTeam = setTeamId;
        return (
          <SyncbaseProvider store={store}>
            <Suspense fallback={<Fallback />}>
              <TeamTodos teamId={teamId} />
            </Suspense>
          </SyncbaseProvider>
        );
      }

      const container = dom.document.createElement("div");
      const root = createRoot(container as unknown as Element);

      await act(async () => {
        root.render(<App />);
      });
      expect(container.textContent).toContain("Engineering");
      expect(container.textContent).toContain("Ship Suspense");
      expect(fallbackCommits).toBe(0);

      // Navigate to unhydrated "design" inside startTransition -> must keep rid("eng") visible!
      await act(async () => {
        startTransition(() => {
          setSelectedTeam("design");
        });
      });
      expect(container.textContent).toContain("Engineering");
      expect(container.textContent).not.toContain("FALLBACK");
      expect(fallbackCommits).toBe(0);

      // Mutating a still-visible rendered snapshot proxy in an event handler while the
      // transition is suspended MUST NOT falsely trigger the render-purity guard!
      await act(async () => {
        visibleTodoProxy!.title = "Ship Suspense (edited mid-transition)";
        await visibleTodoProxy!.save();
      });
      expect(container.textContent).not.toContain("FALLBACK");
      expect(fallbackCommits).toBe(0);

      // Push a live remote WebSocket delta touching the SAME component while transition is in flight!
      // With transition-priority useState + startTransition, the fallback MUST NOT mount or flash.
      // It arrives at the host's connection; the host applies it and the tab gets a live update.
      await act(async () => {
        hub._broadcast({
          headSeq: 5,
          rejected: [],
          events: [
            {
              seq: 5,
              clientEventId: null,
              op: { op: "patch", model: "Todo", id: rid("t1"), fields: { title: "Ship Suspense v2" } },
            },
          ],
        });
        await store.settled();
      });
      expect(container.textContent).not.toContain("FALLBACK");
      expect(fallbackCommits).toBe(0);

      // Now resolve the "design" partial fetch -> transitions directly to Design without any fallback flash!
      await act(async () => {
        releaseDesignFetch();
        await store.where(Todo, "teamId", "design").load();
        await store.settled();
      });
      expect(container.textContent).toContain("Design");
      expect(container.textContent).toContain("Design Icons");
      expect(fallbackCommits).toBe(0);

      await act(async () => {
        root.unmount();
      });
    } finally {
      dom.cleanup();
    }
  });

  test("runInTransition signal updates hold Suspense fallback and StrictMode keeps subscriptions alive", async () => {
    const dom = installMinimalDom();
    try {
      const schema = buildSchemaDescriptor([User, Team, Todo]);
      const serverEngine = new ServerEngine(schema);
      await serverEngine.applyServerBatch({
        headSeq: 4,
        rejected: [],
        events: [
          { seq: 1, clientEventId: null, op: { op: "put", model: "Team", id: rid("eng"), fields: { name: "Eng" }, syncGroups: [] } },
          { seq: 2, clientEventId: null, op: { op: "put", model: "Team", id: "ops", fields: { name: "Ops" }, syncGroups: [] } },
          { seq: 3, clientEventId: null, op: { op: "put", model: "Todo", id: rid("t1"), fields: { title: "Eng Task", teamId: rid("eng") }, syncGroups: [] } },
          { seq: 4, clientEventId: null, op: { op: "put", model: "Todo", id: rid("t2"), fields: { title: "Ops Task", teamId: "ops" }, syncGroups: [] } },
        ],
      });

      let releaseOps!: () => void;
      const opsGate = new Promise<void>((r) => {
        releaseOps = r;
      });
      const backend: InMemoryServerBackend = {
        async submitMutations() {
          return { events: [], rejected: [], headSeq: 4 };
        },
        async fetchBootstrap() {
          return { rows: serverEngine.scanModel("Team"), headSeq: 4 };
        },
        async fetchPartial({ model: m, indexName, keyValue }) {
          if (keyValue === "ops") await opsGate;
          return { rows: serverEngine.scanIndex(m, indexName, keyValue), firstSeq: 4 };
        },
        async fetchDelta() {
          return { events: [], rejected: [], headSeq: 4 };
        },
      };

      const hub = new InMemorySyncHub(backend);
      const store = hostStore(hub.createTransport());
      await store.connect();
      await (await store.load(Team, rid("eng")))!.todos.load();

      // Store-driven selection signal updated via runInTransition -> must NOT flash Suspense fallback!
      const selectedTeam = signal(rid("eng"));
      let fallbackCommits = 0;
      function LoadingFallback() {
        useLayoutEffect(() => {
          fallbackCommits++;
        }, []);
        return <span>LOADING</span>;
      }

      function SignalDrivenView() {
        const team = useQuery((s) => s.get(Team, selectedTeam.get())!);
        const items = team.todos.items;
        return <div>{`${team.name}:${items.map((i) => i.title).join(",")}`}</div>;
      }

      // Also verify SuspenseResource.preload() transitioning idle -> pending during render
      // never triggers synchronous observer invalidations mid-render.
      let resolveRes!: (v: string) => void;
      const res = new SuspenseResource(() => new Promise<string>((r) => (resolveRes = r)));
      let statusRenders = 0;
      function StatusBadge() {
        statusRenders++;
        const status = useReactive(() => res.status);
        return <span>{status}</span>;
      }

      const container = dom.document.createElement("div");
      const root = createRoot(container as unknown as Element);

      await act(async () => {
        root.render(
          <StrictMode>
            <SyncbaseProvider store={store}>
              <StatusBadge />
              <Suspense fallback={<LoadingFallback />}>
                <SignalDrivenView />
              </Suspense>
            </SyncbaseProvider>
          </StrictMode>,
        );
      });
      expect(container.textContent).toContain("Eng:Eng Task");
      expect(fallbackCommits).toBe(0);

      // Calling res.preload() (same path as read() during render) must not synchronously re-render StatusBadge.
      const rendersBeforePreload = statusRenders;
      res.preload();
      expect(res.status).toBe("pending");
      expect(statusRenders).toBe(rendersBeforePreload);

      // Settling res notifies StatusBadge cleanly.
      await act(async () => {
        resolveRes("done");
        await Promise.resolve();
      });
      expect(container.textContent).toContain("ready");

      // Local urgent optimistic edit still updates immediately after StrictMode double-mount!
      await act(async () => {
        const t1 = store.get(Todo, rid("t1"))!;
        t1.title = "Eng Task Edited";
        await t1.save();
      });
      expect(container.textContent).toContain("Eng:Eng Task Edited");

      // Transition-priority signal navigation holds previous screen without flashing fallback.
      await act(async () => {
        runInTransition(() => selectedTeam.set("ops"));
      });
      expect(container.textContent).toContain("Eng:Eng Task Edited");
      expect(container.textContent).not.toContain("LOADING");
      expect(fallbackCommits).toBe(0);

      // Even while a transition is suspended, mutating a visible model in an event handler succeeds!
      await act(async () => {
        const t1 = store.get(Todo, rid("t1"))!;
        t1.title = "Eng Task Edited 2";
        await t1.save();
      });

      await act(async () => {
        releaseOps();
        await store.where(Todo, "teamId", "ops").load();
        await store.settled();
      });
      expect(container.textContent).toContain("Ops:Ops Task");
      expect(fallbackCommits).toBe(0);

      await act(async () => {
        root.unmount();
      });
    } finally {
      dom.cleanup();
    }
  });

  test("tracking Proxy preserves React.memo structural sharing, tracks @belongsTo & custom getters, blocks render mutations, and allows direct mutations in handlers", async () => {
    const dom = installMinimalDom();
    try {
      const store = hostStore();
      const alice = store.create(User, { name: "Alice" }, { id: rid("u1") });
      const bob = store.create(User, { name: "Bob" }, { id: rid("u2") });
      await alice.save();
      await bob.save();

      const team = store.create(Team, { name: "Core" }, { id: rid("core") });
      await team.save();
      const t1 = store.create(Todo, { title: "Alpha", done: false, teamId: rid("core"), assigneeId: rid("u1") }, { id: rid("t1") });
      const t2 = store.create(Todo, { title: "Beta", done: false, teamId: rid("core"), assigneeId: rid("u2") }, { id: rid("t2") });
      await t1.save();
      await t2.save();
      // A route loader's preload: the list's first result is cached before the first render.
      await team.todos.load();

      const rowRenders: Record<string, number> = { [rid("t1")]: 0, [rid("t2")]: 0 };
      let capturedSnapshot: Todo | null = null;
      let renderMutationError: unknown = null;
      let attemptChildRenderMutation = false;

      // Plain React.memo component — NO observer(), NO useRelation()!
      const TodoRow = memo(function TodoRow({ todo }: { todo: Todo }) {
        rowRenders[todo.id] = (rowRenders[todo.id] ?? 0) + 1;
        if (todo.id === rid("t1")) {
          capturedSnapshot = todo;
          if (attemptChildRenderMutation) {
            try {
              todo.title = "Illegal during render";
            } catch (err) {
              renderMutationError = err;
            }
          }
        }
        return (
          <li>
            {todo.displayLabel} — {todo.assignee?.name ?? "none"}
          </li>
        );
      });

      function TodoList() {
        const items = useCollection(team.todos, { suspense: false });
        return (
          <ul>
            {items.map((todo) => (
              <TodoRow key={todo.id} todo={todo} />
            ))}
          </ul>
        );
      }

      const container = dom.document.createElement("div");
      const root = createRoot(container as unknown as Element);

      attemptChildRenderMutation = true;
      await act(async () => {
        root.render(
          <SyncbaseProvider store={store}>
            <TodoList />
          </SyncbaseProvider>,
        );
      });
      attemptChildRenderMutation = false;

      // Direct mutation DURING render MUST throw to keep render pure!
      expect(renderMutationError).toBeInstanceOf(TypeError);
      expect(String(renderMutationError)).toMatch(/Cannot mutate Syncbase model "Todo".*during render/);

      expect(container.textContent).toContain("Alpha (open) — Alice");
      expect(container.textContent).toContain("Beta (open) — Bob");
      expect(rowRenders).toEqual({ [rid("t1")]: 1, [rid("t2")]: 1 });

      // Direct mutation on t2 outside render re-renders ONLY t2 (t1 is skipped by React.memo ===)!
      await act(async () => {
        t2.title = "Beta v2";
        t2.done = true;
        await t2.save();
      });
      expect(container.textContent).toContain("Beta v2 (done) — Bob");
      expect(rowRenders).toEqual({ [rid("t1")]: 1, [rid("t2")]: 2 });

      // Mutating Alice's name (2 hops away via t1.assignee.name) MUST still re-render t1
      // even though t1 was skipped by React.memo on the previous render!
      await act(async () => {
        alice.name = "Alicia";
        await alice.save();
      });
      expect(container.textContent).toContain("Alpha (open) — Alicia");
      expect(rowRenders).toEqual({ [rid("t1")]: 2, [rid("t2")]: 2 });

      // Direct mutation on the rendered snapshot Proxy in an event handler works cleanly,
      // reflects immediately on reads inside the same handler, and saves to the store!
      await act(async () => {
        capturedSnapshot!.title = "Alpha v2";
        expect(capturedSnapshot!.title).toBe("Alpha v2");
        expect(capturedSnapshot!.isDirty).toBe(true);
        await capturedSnapshot!.save();
      });
      expect(container.textContent).toContain("Alpha v2 (open) — Alicia");
      expect(rowRenders).toEqual({ [rid("t1")]: 3, [rid("t2")]: 2 });

      // Direct mutation during a hook-calling component's own render also throws!
      let ownRenderErr: unknown = null;
      function ImpureComponent() {
        const todo = useModel(Todo, rid("t1"), { suspense: false })!;
        try {
          todo.title = "Impure";
        } catch (err) {
          ownRenderErr = err;
        }
        return <span>{todo.title}</span>;
      }
      await act(async () => {
        root.render(
          <SyncbaseProvider store={store}>
            <ImpureComponent />
          </SyncbaseProvider>,
        );
      });
      expect(ownRenderErr).toBeInstanceOf(TypeError);
      expect(String(ownRenderErr)).toMatch(/Cannot mutate Syncbase model "Todo".*during render/);
      expect(container.textContent).toBe("Alpha v2");

      await act(async () => {
        root.unmount();
      });
    } finally {
      dom.cleanup();
    }
  });

  test("useModel(instance) isolates heavy child re-renders and useModel(Class, id) is O(1) per-row", async () => {
    const dom = installMinimalDom();
    try {
      const store = hostStore();
      const team = store.create(Team, { name: "Core" }, { id: rid("core") });
      await team.save();
      const t1 = store.create(Todo, { title: "One", teamId: rid("core") }, { id: rid("t1") });
      const t2 = store.create(Todo, { title: "Two", teamId: rid("core") }, { id: rid("t2") });
      await t1.save();
      await t2.save();
      await team.todos.load();

      let listRenders = 0;
      let t1ChildRenders = 0;
      let t2ChildRenders = 0;
      let singleRowRenders = 0;

      const IsolatedRow = memo(function IsolatedRow({ todo }: { todo: Todo }) {
        const liveTodo = useModel(todo);
        if (liveTodo.id === rid("t1")) t1ChildRenders++;
        if (liveTodo.id === rid("t2")) t2ChildRenders++;
        return <li>{liveTodo.title}</li>;
      });

      function IsolatedList() {
        listRenders++;
        const items = useCollection(team.todos, { suspense: false });
        // Parent ONLY reads `item.id` (immutable), never mutable fields!
        return (
          <ul>
            {items.map((item) => (
              <IsolatedRow key={item.id} todo={item} />
            ))}
          </ul>
        );
      }

      function SingleTodoWatcher() {
        singleRowRenders++;
        const item = useModel(Todo, rid("t1"), { suspense: false });
        return <span>{item?.title}</span>;
      }

      const container = dom.document.createElement("div");
      const root = createRoot(container as unknown as Element);

      await act(async () => {
        root.render(
          <SyncbaseProvider store={store}>
            <IsolatedList />
            <SingleTodoWatcher />
          </SyncbaseProvider>,
        );
      });

      expect(listRenders).toBe(1);
      expect(t1ChildRenders).toBe(1);
      expect(t2ChildRenders).toBe(1);
      expect(singleRowRenders).toBe(1);

      // Mutating t2.title MUST NOT re-render IsolatedList, IsolatedRow(t1), or SingleTodoWatcher(t1)!
      await act(async () => {
        t2.title = "Two Updated";
        await t2.save();
      });

      expect(container.textContent).toContain("Two Updated");
      expect(listRenders).toBe(1);
      expect(t1ChildRenders).toBe(1);
      expect(t2ChildRenders).toBe(2);
      expect(singleRowRenders).toBe(1);

      // A row outside the list (the host's update names no result of this screen): no re-render.
      await act(async () => {
        await store.create(Todo, { title: "Elsewhere", teamId: "other" }, { id: rid("t3") }).save();
        await store.settled();
      });
      expect(listRenders).toBe(1);
      expect(t1ChildRenders + t2ChildRenders + singleRowRenders).toBe(4);

      // A row enters the list: the list re-renders once, the rows it had keep their objects
      // (memo holds), so they do not re-render (RFC 0004 section 10.1).
      await act(async () => {
        await store.create(Todo, { title: "Three", teamId: rid("core") }, { id: rid("t4") }).save();
        await store.settled();
      });
      expect(container.textContent).toContain("Three");
      expect(listRenders).toBe(2);
      expect(t1ChildRenders).toBe(1);
      expect(t2ChildRenders).toBe(2);
      expect(singleRowRenders).toBe(1);

      await act(async () => {
        root.unmount();
      });
    } finally {
      dom.cleanup();
    }
  });

  test("per-tick microtask batching collapses N sibling Suspense partial fetches into 1 fetchPartialBatch call", async () => {
    const dom = installMinimalDom();
    try {
      const schema = buildSchemaDescriptor([User, Team, Todo]);
      const serverEngine = new ServerEngine(schema);
      await serverEngine.applyServerBatch({
        headSeq: 7,
        rejected: [],
        events: [
          { seq: 1, clientEventId: null, op: { op: "put", model: "Team", id: rid("eng"), fields: { name: "Engineering" }, syncGroups: [] } },
          { seq: 2, clientEventId: null, op: { op: "put", model: "User", id: rid("u1"), fields: { name: "Alice" }, syncGroups: [] } },
          { seq: 3, clientEventId: null, op: { op: "put", model: "User", id: rid("u2"), fields: { name: "Bob" }, syncGroups: [] } },
          { seq: 4, clientEventId: null, op: { op: "put", model: "User", id: rid("u3"), fields: { name: "Carol" }, syncGroups: [] } },
          { seq: 5, clientEventId: null, op: { op: "put", model: "Todo", id: rid("t1"), fields: { title: "A", teamId: rid("eng"), assigneeId: rid("u1") }, syncGroups: [] } },
          { seq: 6, clientEventId: null, op: { op: "put", model: "Todo", id: rid("t2"), fields: { title: "B", teamId: rid("eng"), assigneeId: rid("u2") }, syncGroups: [] } },
          { seq: 7, clientEventId: null, op: { op: "put", model: "Todo", id: rid("t3"), fields: { title: "C", teamId: rid("eng"), assigneeId: rid("u3") }, syncGroups: [] } },
        ],
      });

      let singleCalls = 0;
      const batchCalls: PartialLoadRequest[][] = [];

      const backend: InMemoryServerBackend = {
        async submitMutations() {
          return { events: [], rejected: [], headSeq: 7 };
        },
        async fetchBootstrap() {
          return { rows: serverEngine.scanModel("Team"), headSeq: 7 };
        },
        async fetchPartial({ model: m, indexName, keyValue }) {
          singleCalls++;
          return { rows: serverEngine.scanIndex(m, indexName, keyValue), firstSeq: 7 };
        },
        async fetchPartialBatch(requests) {
          batchCalls.push(requests);
          return requests.map((r) => ({
            rows: serverEngine.scanIndex(r.model, r.indexName, r.keyValue),
            firstSeq: 7,
          }));
        },
        async fetchDelta() {
          return { events: [], rejected: [], headSeq: 7 };
        },
      };

      const hub = new InMemorySyncHub(backend);
      const store = hostStore(hub.createTransport());
      await store.connect();
      // Pre-load the team's todos (1 single call); Users u1, u2, u3 are NOT loaded yet!
      await (await store.load(Team, rid("eng")))!.todos.load();
      expect(singleCalls).toBe(1);
      expect(batchCalls.length).toBe(0);

      // Each sibling row suspends inside its own Suspense boundary while reading lazy `todo.assignee`!
      function AssigneeLabel({ todo }: { todo: Todo }) {
        return <span>{`${todo.title}:${todo.assignee?.name ?? "?"}`}</span>;
      }

      function Board() {
        const team = useModel(Team, rid("eng"))!;
        const todos = useCollection(team.todos);
        return (
          <div>
            {todos.map((t) => (
              <Suspense key={t.id} fallback={<span>…</span>}>
                <AssigneeLabel todo={t} />
              </Suspense>
            ))}
          </div>
        );
      }

      const container = dom.document.createElement("div");
      const root = createRoot(container as unknown as Element);

      await act(async () => {
        root.render(
          <SyncbaseProvider store={store}>
            <Board />
          </SyncbaseProvider>,
        );
      });

      expect(container.textContent).toContain("A:Alice");
      expect(container.textContent).toContain("B:Bob");
      expect(container.textContent).toContain("C:Carol");
      // All 3 sibling lazy `@belongsTo` fetches collapsed into ONE batched RPC!
      expect(singleCalls).toBe(1);
      expect(batchCalls.length).toBe(1);
      expect(batchCalls[0]!.map((r) => `${r.model}:${r.keyValue}`).sort()).toEqual([
        `User:${rid("u1")}`,
        `User:${rid("u2")}`,
        `User:${rid("u3")}`,
      ]);

      await act(async () => {
        root.unmount();
      });
    } finally {
      dom.cleanup();
    }
  });
});

