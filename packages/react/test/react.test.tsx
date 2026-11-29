import { describe, expect, test } from "bun:test";
import { StrictMode, Suspense, act, startTransition, useLayoutEffect, useState } from "react";
import { createRoot } from "react-dom/client";
import { renderToReadableStream } from "react-dom/server";
import {
  type CrdtFieldController,
  type InMemoryServerBackend,
  InMemorySyncHub,
  MemoryLocalEngine,
  Model,
  type ReactiveCollection,
  SimpleTextCrdtCodec,
  type SimpleTextDoc,
  SyncedStore,
  buildSchemaDescriptor,
  crdtField,
  field,
  hasMany,
  model,
} from "@syncbase/client";
import { SuspenseResource, runInTransition, signal } from "@syncbase/reactive";
import {
  SyncbaseProvider,
  observer,
  useCollection,
  useCrdt,
  useQuery,
} from "../src/index.tsx";

@model({ name: "Team", loadStrategy: "instant" })
class Team extends Model {
  @field() accessor name = "";
  @hasMany(() => Todo, { foreignKey: "teamId" }) accessor todos!: ReactiveCollection<Todo>;
}

@model({ name: "Todo", loadStrategy: "partial" })
class Todo extends Model {
  @field() accessor title = "";
  @field({ indexed: true }) accessor teamId = "";
  @crdtField(SimpleTextCrdtCodec) accessor body!: CrdtFieldController<SimpleTextDoc>;
}

async function renderStreamToString(element: React.ReactElement): Promise<string> {
  const stream = await renderToReadableStream(element);
  await stream.allReady;
  return await new Response(stream).text();
}

describe("@syncbase/react with React 19 Suspense", () => {
  test("observer() and useCollection() suspend while partial slice hydrates and resolve with data", async () => {
    const schema = buildSchemaDescriptor([Team, Todo]);
    const serverEngine = new MemoryLocalEngine(schema);
    await serverEngine.applyServerBatch({
      headSeq: 2,
      rejected: [],
      events: [
        {
          seq: 1,
          clientEventId: null,
          op: { op: "put", model: "Team", id: "eng", fields: { name: "Engineering" }, syncGroups: [] },
        },
        {
          seq: 2,
          clientEventId: null,
          op: {
            op: "put",
            model: "Todo",
            id: "t1",
            fields: { title: "Ship Suspense", teamId: "eng" },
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
    const store = new SyncedStore({ models: [Team, Todo], transport: hub.createTransport() });
    await store.connect();
    const team = store.get(Team, "eng")!;

    // 1. Linear/MobX-style observer() component reading `team.todos.items` directly.
    const ObservedTodoList = observer(({ team: t }: { team: Team }) => (
      <ul>
        {t.todos.items.map((todo) => (
          <li key={todo.id}>{todo.title}</li>
        ))}
      </ul>
    ));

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
          <ObservedTodoList team={team} />
          <HookTodoCount team={team} />
        </Suspense>
      </SyncbaseProvider>,
    );

    expect(html).toContain("Ship Suspense");
    expect(html).toContain("Engineering");
    expect(html).toContain("1");
  });

  test("useCrdt() renders live CRDT document text", async () => {
    const store = new SyncedStore({ models: [Team, Todo] });
    const todo = store.create(Todo, { title: "Doc", teamId: "eng" }, { id: "d1" });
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
      const schema = buildSchemaDescriptor([Team, Todo]);
      const serverEngine = new MemoryLocalEngine(schema);
      await serverEngine.applyServerBatch({
        headSeq: 4,
        rejected: [],
        events: [
          { seq: 1, clientEventId: null, op: { op: "put", model: "Team", id: "eng", fields: { name: "Engineering" }, syncGroups: [] } },
          { seq: 2, clientEventId: null, op: { op: "put", model: "Team", id: "design", fields: { name: "Design" }, syncGroups: [] } },
          { seq: 3, clientEventId: null, op: { op: "put", model: "Todo", id: "t1", fields: { title: "Ship Suspense", teamId: "eng" }, syncGroups: [] } },
          { seq: 4, clientEventId: null, op: { op: "put", model: "Todo", id: "t2", fields: { title: "Design Icons", teamId: "design" }, syncGroups: [] } },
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
      const store = new SyncedStore({ models: [Team, Todo], transport: hub.createTransport() });
      await store.connect();
      // Pre-hydrate "eng" so initial mount renders immediately.
      await store.get(Team, "eng")!.todos.load();

      let fallbackCommits = 0;
      function Fallback() {
        useLayoutEffect(() => {
          fallbackCommits++;
        }, []);
        return <span>FALLBACK</span>;
      }

      const TeamTodos = observer(({ teamId }: { teamId: string }) => {
        const team = store.get(Team, teamId)!;
        const items = team.todos.items;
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
      });

      let setSelectedTeam!: (id: string) => void;
      function App() {
        const [teamId, setTeamId] = useState("eng");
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

      // Navigate to unhydrated "design" inside startTransition -> must keep "eng" visible!
      await act(async () => {
        startTransition(() => {
          setSelectedTeam("design");
        });
      });
      expect(container.textContent).toContain("Engineering");
      expect(container.textContent).not.toContain("FALLBACK");
      expect(fallbackCommits).toBe(0);

      // Push a live remote WebSocket delta touching the SAME component while transition is in flight!
      // With useSyncExternalStore this forced SyncLane and flashed <Fallback />; with transition-priority
      // useState + startTransition, the fallback MUST NOT mount or flash.
      await act(async () => {
        await store.applyServerBatch({
          headSeq: 5,
          rejected: [],
          events: [
            {
              seq: 5,
              clientEventId: null,
              op: { op: "patch", model: "Todo", id: "t1", fields: { title: "Ship Suspense v2" } },
            },
          ],
        });
      });
      expect(container.textContent).not.toContain("FALLBACK");
      expect(fallbackCommits).toBe(0);

      // Now resolve the "design" partial fetch -> transitions directly to Design without any fallback flash!
      await act(async () => {
        releaseDesignFetch();
        await Promise.resolve();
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
      const schema = buildSchemaDescriptor([Team, Todo]);
      const serverEngine = new MemoryLocalEngine(schema);
      await serverEngine.applyServerBatch({
        headSeq: 4,
        rejected: [],
        events: [
          { seq: 1, clientEventId: null, op: { op: "put", model: "Team", id: "eng", fields: { name: "Eng" }, syncGroups: [] } },
          { seq: 2, clientEventId: null, op: { op: "put", model: "Team", id: "ops", fields: { name: "Ops" }, syncGroups: [] } },
          { seq: 3, clientEventId: null, op: { op: "put", model: "Todo", id: "t1", fields: { title: "Eng Task", teamId: "eng" }, syncGroups: [] } },
          { seq: 4, clientEventId: null, op: { op: "put", model: "Todo", id: "t2", fields: { title: "Ops Task", teamId: "ops" }, syncGroups: [] } },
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
      const store = new SyncedStore({ models: [Team, Todo], transport: hub.createTransport() });
      await store.connect();
      await store.get(Team, "eng")!.todos.load();

      // Store-driven selection signal updated via runInTransition -> must NOT flash Suspense fallback!
      const selectedTeam = signal("eng");
      let fallbackCommits = 0;
      function LoadingFallback() {
        useLayoutEffect(() => {
          fallbackCommits++;
        }, []);
        return <span>LOADING</span>;
      }

      const SignalDrivenView = observer(() => {
        const team = store.get(Team, selectedTeam.get())!;
        const items = team.todos.items;
        return <div>{`${team.name}:${items.map((i) => i.title).join(",")}`}</div>;
      });

      // Also verify SuspenseResource.preload() transitioning idle -> pending during render
      // never triggers synchronous observer invalidations mid-render.
      let resolveRes!: (v: string) => void;
      const res = new SuspenseResource(() => new Promise<string>((r) => (resolveRes = r)));
      let statusRenders = 0;
      const StatusBadge = observer(() => {
        statusRenders++;
        return <span>{res.status}</span>;
      });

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
        const t1 = store.get(Todo, "t1")!;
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

      await act(async () => {
        releaseOps();
        await Promise.resolve();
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
});

/** Minimal in-process DOM shim sufficient for real `react-dom/client` `createRoot` + `act` tests. */
function installMinimalDom() {
  class NodeMock {
    nodeType: number;
    nodeName: string;
    childNodes: NodeMock[] = [];
    parentNode: NodeMock | null = null;
    ownerDocument: DocMock;
    constructor(type: number, name: string, doc: DocMock) {
      this.nodeType = type;
      this.nodeName = name;
      this.ownerDocument = doc;
    }
    get firstChild(): NodeMock | null {
      return this.childNodes[0] ?? null;
    }
    get nextSibling(): NodeMock | null {
      if (!this.parentNode) return null;
      const i = this.parentNode.childNodes.indexOf(this);
      return this.parentNode.childNodes[i + 1] ?? null;
    }
    appendChild(c: NodeMock) {
      if (c.parentNode) c.parentNode.removeChild(c);
      c.parentNode = this;
      this.childNodes.push(c);
      return c;
    }
    insertBefore(c: NodeMock, ref: NodeMock | null) {
      if (!ref) return this.appendChild(c);
      if (c.parentNode) c.parentNode.removeChild(c);
      c.parentNode = this;
      const i = this.childNodes.indexOf(ref);
      this.childNodes.splice(i, 0, c);
      return c;
    }
    removeChild(c: NodeMock) {
      const i = this.childNodes.indexOf(c);
      if (i >= 0) this.childNodes.splice(i, 1);
      c.parentNode = null;
      return c;
    }
    get textContent(): string {
      return this.childNodes.map((c) => c.textContent).join("");
    }
    set textContent(v: string) {
      this.childNodes = [];
      if (v) this.appendChild(this.ownerDocument.createTextNode(String(v)));
    }
  }
  class TextMock extends NodeMock {
    nodeValue: string;
    constructor(text: string, doc: DocMock) {
      super(3, "#text", doc);
      this.nodeValue = String(text);
    }
    override get textContent() {
      return this.nodeValue;
    }
    override set textContent(v: string) {
      this.nodeValue = String(v);
    }
  }
  class ElemMock extends NodeMock {
    tagName: string;
    style: Record<string, string> = {};
    attributes = new Map<string, string>();
    constructor(tag: string, doc: DocMock) {
      super(1, tag.toUpperCase(), doc);
      this.tagName = tag.toUpperCase();
    }
    setAttribute(k: string, v: string) {
      this.attributes.set(k, String(v));
    }
    removeAttribute(k: string) {
      this.attributes.delete(k);
    }
    addEventListener() {}
    removeEventListener() {}
    get namespaceURI() {
      return "http://www.w3.org/1999/xhtml";
    }
  }
  interface DocMock {
    nodeType: number;
    documentElement: ElemMock;
    body: ElemMock;
    activeElement: null;
    defaultView: typeof globalThis;
    createElement(tag: string): ElemMock;
    createTextNode(t: string): TextMock;
    createComment(t: string): NodeMock;
    addEventListener(): void;
    removeEventListener(): void;
  }

  const doc: DocMock = {
    nodeType: 9,
    documentElement: null as unknown as ElemMock,
    body: null as unknown as ElemMock,
    activeElement: null,
    defaultView: globalThis,
    createElement(tag: string) {
      return new ElemMock(tag, doc);
    },
    createTextNode(t: string) {
      return new TextMock(t, doc);
    },
    createComment() {
      return new NodeMock(8, "#comment", doc);
    },
    addEventListener() {},
    removeEventListener() {},
  };
  doc.documentElement = new ElemMock("html", doc);
  doc.body = new ElemMock("body", doc);

  const g = globalThis as Record<string, unknown>;
  const prev = {
    window: g.window,
    document: g.document,
    HTMLIFrameElement: g.HTMLIFrameElement,
    IS_REACT_ACT_ENVIRONMENT: g.IS_REACT_ACT_ENVIRONMENT,
  };
  g.window = globalThis;
  g.document = doc;
  g.HTMLIFrameElement = class {};
  g.IS_REACT_ACT_ENVIRONMENT = true;

  return {
    document: doc,
    cleanup() {
      for (const [k, v] of Object.entries(prev)) {
        if (v === undefined) delete g[k];
        else g[k] = v;
      }
    },
  };
}
